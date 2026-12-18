"""A BigQuery client for the proof steps of phase 68 in the plan harness.

The plan harness's uv shim installs it in place of google.cloud.bigquery.Client
in the two Python steps of deploy/phases/release-proof.sh (their code carries
the RELEASE_PROOF_CLIENT marker) and in the anchor's load, which the shim runs
from the anchor checkout. The scratch tables live in one JSON file next to the
harness's call log, so the anchor's process sees what phase 68's made. Every
call is appended to the call log (U11_LOG).

What it answers, as BigQuery does:
- the job history: one row, refused for its bytes under a cap below its
  estimate (1265631232 bytes, a live project's on 2026-12-16);
- a SELECT bills 10 MiB for every table it names and is refused for its
  bytes (reason bytesBilledLimitExceeded) above its cap; a script's cap holds
  for the whole script, as the first live launch read it, or for each
  statement with the fault cap_per_statement;
- CREATE TABLE ... LIKE copies the live table's columns; ADD and DROP COLUMN
  change the copy, and one statement may add or drop several columns;
- a load whose schema lacks a column of the table, or names one the table
  lacks, is refused with "Provided Schema does not match Table".

The live raw entities_asset_group_asset has the anchor's columns, and this
release's four once phase 68's live script (the harness's bq log) added them.

PROOF_FAULT (comma-separated) changes an answer: jobs_refused, jobs_error,
cap_single_runs, cap_single_error, cap_per_statement, cap_script_error,
first_load_taken, anchor_load_other, anchor_second_load, readd_refused,
readd_rate_limited, live_extra_column.

The proof paces its changes of the copy with time.sleep; install() replaces it
with a wait that is logged (proof_wait) and not slept.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import sys
import threading
import time
from typing import Any

from google.api_core.exceptions import BadRequest, Forbidden, InternalServerError, NotFound, TooManyRequests
from google.cloud import bigquery

ROOT = Path(__file__).resolve().parents[3]
MINIMUM = 10 * 1024 * 1024
JOBS_ESTIMATE = 1265631232
SOURCE = "entities_asset_group_asset"


def _faults() -> set[str]:
    return {fault for fault in os.environ.get("PROOF_FAULT", "").split(",") if fault}


# One lock for the append and every read of the call log, and one write call
# for each line: a reader on another thread then never parses a line that is
# still being written (the dry-run fake of the plan harness does the same).
_LOG_LOCK = threading.Lock()


def _log(entry: dict[str, Any]) -> None:
    line = (json.dumps(entry) + "\n").encode()
    with _LOG_LOCK:
        fd = os.open(os.environ["U11_LOG"], os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
        try:
            while line:
                line = line[os.write(fd, line):]
        finally:
            os.close(fd)


def _log_entries() -> list[dict[str, Any]]:
    with _LOG_LOCK:
        text = Path(os.environ["U11_LOG"]).read_text(encoding="utf-8")
    return [json.loads(line) for line in text.splitlines()]


def _state_path() -> Path:
    return Path(os.environ["U11_LOG"]).with_name("proof-state.json")


def _state() -> dict[str, Any]:
    path = _state_path()
    return json.loads(path.read_text()) if path.exists() else {"tables": {}, "adds": {}, "loads": {}}


def _save(state: dict[str, Any]) -> None:
    _state_path().write_text(json.dumps(state))


def _added() -> list[str]:
    sys.path.insert(0, str(ROOT / "deploy/lib"))
    from rollback_release import ADDED_COLUMNS

    return [column for role, table, column, _ in ADDED_COLUMNS if role == "raw" and table == SOURCE]


def anchor_columns() -> list[str]:
    """The anchor's columns of the live table: this release's spec less its four."""
    from pmax_pack.schema import RAW_TABLES

    added = _added()
    return [field.name for field in RAW_TABLES[SOURCE].fields if field.name not in added]


def _adds_last_column(script: str) -> bool:
    """Whether the script's ALTER TABLE of the live table adds this release's last column."""
    return any(_added()[-1] in re.findall(r"ADD COLUMN IF NOT EXISTS (\w+)", clauses)
               for clauses in re.findall(rf"{SOURCE}` (ADD COLUMN IF NOT EXISTS [^;]*);", script))


def live_columns() -> list[str]:
    columns = anchor_columns()
    calls = _log_entries()
    if any(call["command"] == "bq" and call["args"] and _adds_last_column(call["args"][-1]) for call in calls):
        columns += _added()
    if "live_extra_column" in _faults():
        columns.append("extra_live_column")
    return columns


def _table(ref: str, columns: list[str], rows: int) -> Any:
    table = bigquery.Table(ref, schema=[bigquery.SchemaField(name, "STRING") for name in columns])
    table._properties["numRows"] = str(rows)
    return table


class _Job:
    def __init__(self, rows: list[dict[str, Any]] | None = None, error: Exception | None = None,
                 output_rows: int | None = None):
        self.rows, self.error, self.output_rows = rows or [], error, output_rows

    def result(self, timeout: float | None = None) -> list[dict[str, Any]]:
        if self.error is not None:
            raise self.error
        return self.rows


def _bytes_refused(cap: int, bill: int) -> BadRequest:
    return BadRequest(f"Query exceeded limit for bytes billed: {cap}. {bill} or higher required.",
                      errors=[{"reason": "bytesBilledLimitExceeded"}])


class FakeProofClient:
    def __init__(self, project: str | None = None, location: str | None = None):
        self.project, self.location = project, location
        _log({"command": "proof_client", "args": [project, location]})

    def query(self, sql: str, job_config: Any = None) -> _Job:
        faults = _faults()
        cap = job_config.maximum_bytes_billed
        _log({"command": "proof_sql", "args": [sql], "cap": cap, "labels": job_config.labels,
              "cache": job_config.use_query_cache, "location": self.location})
        if "INFORMATION_SCHEMA.JOBS" in sql:
            if "jobs_refused" in faults:
                raise Forbidden("Access Denied: Project: User does not have bigquery.jobs.listAll permission")
            if "jobs_error" in faults:
                raise InternalServerError("backend error")
            if cap < JOBS_ESTIMATE:
                raise BadRequest(f"Query exceeded limit for bytes billed: {cap}. {JOBS_ESTIMATE} or higher required.",
                                 errors=[{"reason": "bytesBilledLimitExceeded"}])
            return _Job([{"job_id": "fixture-job"}])
        parts = [part.strip() for part in sql.split(";") if part.strip()]
        selects = [part for part in parts if part.startswith("SELECT")]
        if selects:
            bills = [MINIMUM * len(re.findall(r"FROM `[^`]+`", part)) for part in selects]
            if len(selects) == 1:
                if "cap_single_error" in faults:
                    raise InternalServerError("backend error")
                if bills[0] > cap and "cap_single_runs" not in faults:
                    raise _bytes_refused(cap, bills[0])
            else:
                if "cap_script_error" in faults:
                    raise InternalServerError("backend error")
                bill = max(bills) if "cap_per_statement" in faults else sum(bills)
                if bill > cap:
                    raise _bytes_refused(cap, bill)
            return _Job([{"total": 1}])
        state = _state()
        tables = state["tables"]
        adds = [part for part in parts if " ADD COLUMN " in part]
        if adds:
            ref = re.match(r"ALTER TABLE `([^`]+)`", adds[0])[1]
            state["adds"][ref] = state["adds"].get(ref, 0) + 1
            if "readd_refused" in faults and state["adds"][ref] == 2:
                _save(state)
                raise BadRequest("injected refusal of the second ADD COLUMN")
            if "readd_rate_limited" in faults and state["adds"][ref] == 2:
                _save(state)
                raise TooManyRequests("Exceeded rate limits: too many table update operations for this table",
                                      errors=[{"reason": "rateLimitExceeded"}])
        for part in parts:
            if match := re.fullmatch(r"CREATE OR REPLACE TABLE `([^`]+)` .* AS SELECT 1 AS x", part, re.S):
                tables[match[1]] = {"columns": ["x"], "rows": 1}
            elif match := re.fullmatch(r"CREATE TABLE `([^`]+)` LIKE `([^`]+)` OPTIONS .*", part, re.S):
                if match[2].rsplit(".", 1)[-1] != SOURCE:
                    raise AssertionError("unexpected LIKE source: " + match[2])
                tables[match[1]] = {"columns": live_columns(), "rows": 0}
                state["adds"].pop(match[1], None)
                state["loads"].pop(match[1], None)
            elif match := re.fullmatch(r"DROP TABLE IF EXISTS `([^`]+)`", part):
                tables.pop(match[1], None)
            elif match := re.fullmatch(r"ALTER TABLE `([^`]+)` (ADD COLUMN IF NOT EXISTS \w+ .+)", part, re.S):
                # One statement may add several columns, comma-separated.
                columns = tables[match[1]]["columns"]
                for added in re.findall(r"ADD COLUMN IF NOT EXISTS (\w+)", match[2]):
                    if added not in columns:
                        columns.append(added)
            elif match := re.fullmatch(
                    r"ALTER TABLE `([^`]+)` (DROP COLUMN IF EXISTS \w+(?:, DROP COLUMN IF EXISTS \w+)*)", part):
                # One statement may drop several columns, comma-separated.
                columns = tables[match[1]]["columns"]
                for dropped in re.findall(r"DROP COLUMN IF EXISTS (\w+)", match[2]):
                    if dropped in columns:
                        columns.remove(dropped)
            else:
                raise AssertionError("unexpected proof statement: " + part)
        _save(state)
        return _Job()

    def get_table(self, ref: Any) -> Any:
        ref = str(ref)
        project, dataset, table = ref.split(".")
        if dataset == "pmax_raw" and table == SOURCE:
            return _table(ref, live_columns(), 0)
        tables = _state()["tables"]
        if ref not in tables:
            raise NotFound(ref)
        return _table(ref, tables[ref]["columns"], tables[ref]["rows"])

    def load_table_from_file(self, file: Any, destination: str, job_config: Any = None, rewind: bool = False) -> _Job:
        faults = _faults()
        if rewind:
            file.seek(0)
        rows = sum(1 for line in file.read().splitlines() if line.strip())
        ref = destination.split("$", 1)[0]
        names = [field.name for field in job_config.schema]
        _log({"command": "proof_load", "args": [destination], "schema": names,
              "write": job_config.write_disposition, "location": self.location})
        state = _state()
        if ref not in state["tables"]:
            return _Job(error=NotFound(ref))
        number = state["loads"][ref] = state["loads"].get(ref, 0) + 1
        columns = state["tables"][ref]["columns"]
        project, dataset, table = ref.split(".")
        mismatch = f"Provided Schema does not match Table {project}:{dataset}.{table}."
        missing = [column for column in columns if column not in names]
        extra = [name for name in names if name not in columns]
        error: Exception | None = None
        if number == 1 and "anchor_load_other" in faults:
            error = InternalServerError("backend error")
        elif number == 2 and "anchor_second_load" in faults:
            error = BadRequest(f"{mismatch} Field {names[0]} has changed type from INTEGER to STRING")
        elif number == 1 and "first_load_taken" in faults:
            error = None
        elif missing:
            error = BadRequest(f"{mismatch} Field {missing[0]} is missing in new schema")
        elif extra:
            error = BadRequest(f"{mismatch} Cannot add fields (field: {extra[0]})")
        if error is None:
            state["tables"][ref]["rows"] = rows
        _save(state)
        return _Job(error=error, output_rows=rows)

    def delete_table(self, ref: Any, not_found_ok: bool = False) -> None:
        state = _state()
        state["tables"].pop(str(ref), None)
        _save(state)


def _logged_wait(seconds: float) -> None:
    _log({"command": "proof_wait", "args": [seconds]})


def install() -> None:
    bigquery.Client = FakeProofClient
    time.sleep = _logged_wait


def install_anchor(checkout: str) -> None:
    """The anchor's process: the fake client, and, when the anchor checkout is
    this release's own source standing in for the anchor, the anchor's spec of
    the table, which ends before this release's four columns."""
    bigquery.Client = FakeProofClient
    if Path(checkout).resolve() != ROOT:
        return
    from pmax_pack import schema

    added = _added()
    spec = schema.RAW_TABLES[SOURCE]
    spec.fields = [field for field in spec.fields if field.name not in added]
