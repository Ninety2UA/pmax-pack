#!/usr/bin/env python3
"""The anchor load proof: the anchor's own load still lands after a rollback.

A rollback drops the four policy columns this release adds to raw
entities_asset_group_asset, and the anchor's loader then sends its own,
shorter schema again. BigQuery refuses a load whose schema lacks a column the
table has, so phase 68 proves, before it changes any live schema, that the
anchor's partition load lands on a table shaped as the rollback leaves it.
deploy/phases/release-proof.sh runs it as the operator, impersonation off, and
it writes in the config's parity scratch dataset only:

1. an empty copy of the live table in the scratch dataset (CREATE TABLE ...
   LIKE, which reads the live table's metadata only), with a 24 hour expiry;
2. this release's ADD COLUMN IF NOT EXISTS statement on the copy, one statement
   for the four columns, as phase 68 sends it;
3. the anchor's partition load of a few synthetic rows, from the verified
   anchor checkout in an isolated environment (its own virtual environment and
   bytecode cache under the launch's work directory, no env file, no Ads
   credential, impersonation off): taken, or refused for the schema, and any
   other error fails the proof;
4. the rollback's DROP COLUMN statement on the copy, one statement for the
   four columns;
5. the anchor's load again, which must land; then the copy's row count and
   column list are read back;
6. the four columns added once more, as a second upgrade adds them, which must
   succeed; then the copy is dropped.

BigQuery takes five metadata updates of a table in ten seconds: a DDL
statement and a load job that writes the table each count, and the first step
is two statements. So every step from 2 on that changes the copy, the drop on
the way out of a failed proof included, starts ten seconds or more after the
previous one finished, and the proof takes a minute or more.

Only then is anchor-load-proof-<image key>-<bindings hash>.json created, with
an exclusive create, never appended to or replaced. It names the candidate's
image, the anchor's image and source commit, the project, the raw dataset, the
scratch dataset and table, the column list proved (the live table's columns
less this release's) and a fingerprint of those columns' types and modes and
of the table's partitioning and clustering, with the evidence of each step.
The hash of those bindings is part of the name, so a launch whose bindings
differ (on another day too) runs the proof again and writes a file of its own;
a launch with the same bindings reads the file, compares each binding and the
evidence, and sends no load. A file of that name that holds other bindings, or
evidence short of a pass, or a link in its place, is not trusted and stops the
phase: it cannot be replaced.

Run as `anchor_load_proof.py anchor-load ...` in the anchor's environment, this
file is the driver of step 3 and 5: it imports only the standard library at the
top and the anchor's own pmax_pack inside the function, and calls the anchor's
load_rows, the entity partition load its flush_staged sends, with the anchor's
raw spec of the table.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import time
from typing import Any, Callable

SOURCE_TABLE = "entities_asset_group_asset"
COPY_TABLE = "pmax_anchor_load_proof"
# DDL bills nothing; the cap only bounds a statement gone wrong.
PROOF_CAP = 104857600
SYNTHETIC_ROWS = 3
# BigQuery allows five metadata updates of a table in ten seconds; each change
# of the copy after the first starts this long after the previous one finished.
PACE_SECONDS = 10.0
RATE_LIMIT = "Exceeded rate limits"
SCHEMA_REFUSAL = "Provided Schema does not match Table"
TAKEN = "taken"
REFUSED = "refused for the schema"
FAILED = "failed"
# The caller's uv and virtualenv settings that would point the anchor's run at
# another environment, project or env file (phase 88's anchor rebuild drops
# the same).
_DROPPED_ENV = ("PYTHONPATH", "UV_PROJECT_ENVIRONMENT", "UV_NO_SYNC", "UV_NO_PROJECT", "UV_ENV_FILE",
                "UV_PYTHON", "UV_WORKING_DIR", "VIRTUAL_ENV")
BT = "`"


class ProofStop(Exception):
    """A proof step that stops phase 68, with the reason it prints."""


def added_columns() -> list[tuple[str, str]]:
    """(column, type) of this release's raw columns on the source table."""
    from rollback_release import ADDED_COLUMNS

    return [(column, kind) for role, table, column, kind in ADDED_COLUMNS
            if role == "raw" and table == SOURCE_TABLE]


def statements(project: str, raw: str, scratch: str) -> dict[str, str]:
    """The proof's statements, by step. Every target is the scratch copy."""
    source = f"{BT}{project}.{raw}.{SOURCE_TABLE}{BT}"
    copy = f"{BT}{project}.{scratch}.{COPY_TABLE}{BT}"
    columns = added_columns()
    return {
        "create": (f"DROP TABLE IF EXISTS {copy};\nCREATE TABLE {copy} LIKE {source} OPTIONS "
                   "(expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR));\n"),
        # This release's add, one statement for the four columns as phase 68
        # sends it: BigQuery allows five metadata updates of a table in ten
        # seconds.
        "add": f"ALTER TABLE {copy} "
               + ", ".join(f"ADD COLUMN IF NOT EXISTS {column} {kind}" for column, kind in columns) + ";\n",
        # The rollback's drop: one statement for the four columns, as
        # rollback_inventory.py writes it for the live table.
        "drop_columns": f"ALTER TABLE {copy} "
                        + ", ".join(f"DROP COLUMN IF EXISTS {column}" for column, _ in columns) + ";\n",
        "drop": f"DROP TABLE IF EXISTS {copy};\n",
    }


def anchor_command(*, checkout: str, work_dir: str, deploy_lib: str, project: str, location: str,
                   dataset: str, day: date, run_id: str, env: str) -> list[str]:
    """The anchor's load, run from its checkout with its locked dependencies in
    an environment of its own, as phase 88 runs the anchor's rebuild."""
    unset = [word for name in _DROPPED_ENV for word in ("-u", name)]
    return ["env", *unset,
            f"UV_PROJECT_ENVIRONMENT={work_dir}/proof-anchor-venv",
            "CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT=",
            f"GOOGLE_ADS_CONFIGURATION_FILE_PATH={work_dir}/proof-no-ads-credential",
            "uv", "run", "--project", checkout, "--frozen", "--no-dev", "--exact", "--no-env-file",
            "python", "-I", "-X", f"pycache_prefix={work_dir}/proof-anchor-pycache",
            f"{deploy_lib}/anchor_load_proof.py", "anchor-load",
            "--project", project, "--location", location, "--dataset", dataset, "--table", COPY_TABLE,
            "--day", day.isoformat(), "--run-id", run_id, "--env", env]


def run_anchor(command: list[str]) -> dict[str, Any]:
    """Run the anchor's load and read the outcome its driver prints last."""
    result = subprocess.run(command, capture_output=True, text=True, stdin=subprocess.DEVNULL, check=False)
    lines = [line for line in result.stdout.splitlines() if line.strip()]
    try:
        outcome = json.loads(lines[-1]) if lines else None
    except ValueError:
        outcome = None
    if result.returncode != 0 or not isinstance(outcome, dict):
        tail = " ".join((result.stderr or result.stdout).split()[-40:])
        raise ProofStop(f"the anchor's load did not run (exit {result.returncode}): {tail}")
    return outcome


def _field_layout(field: Any) -> dict[str, Any]:
    """A schema field's name, type and mode, and its subfields'."""
    return {"name": field.name, "type": field.field_type, "mode": field.mode or "NULLABLE",
            "fields": [_field_layout(sub) for sub in (field.fields or ())]}


def layout_fingerprint(table: Any, columns: list[str]) -> str:
    """The sha256 of what the anchor's load meets on the live table: the
    proved columns with their types and modes, and the table's partitioning
    and clustering. A change of any of them proves again."""
    partitioning = getattr(table, "time_partitioning", None)
    ranges = getattr(table, "range_partitioning", None)
    layout = {
        "columns": [_field_layout(field) for field in table.schema if field.name in columns],
        "time_partitioning": None if partitioning is None else {
            "type": partitioning.type_, "field": partitioning.field},
        "range_partitioning": None if ranges is None else {
            "field": ranges.field, "start": ranges.range_.start, "end": ranges.range_.end,
            "interval": ranges.range_.interval},
        "clustering": list(getattr(table, "clustering_fields", None) or []),
    }
    return hashlib.sha256(json.dumps(layout, sort_keys=True).encode()).hexdigest()


def bindings(*, image: str, anchor_image: str, anchor_commit: str, project: str, raw: str, scratch: str,
             columns: list[str], layout: str) -> dict[str, Any]:
    """What a proof record stands for. A launch with other values proves again."""
    return {"candidate_image": image, "anchor_image": anchor_image, "anchor_source_commit": anchor_commit,
            "project": project, "raw_dataset": raw, "source_table": SOURCE_TABLE,
            "scratch_dataset": scratch, "scratch_table": COPY_TABLE, "columns": list(columns),
            "layout_sha256": layout}


def image_key(image: str) -> str:
    return image.rsplit("@", 1)[-1].replace(":", "-")


def record_path(records: Path, values: dict[str, Any]) -> Path:
    digest = hashlib.sha256(json.dumps(values, sort_keys=True).encode()).hexdigest()[:16]
    return records / f"anchor-load-proof-{image_key(values['candidate_image'])}-{digest}.json"


def _short_of_a_pass(record: dict[str, Any], values: dict[str, Any]) -> list[str]:
    """The evidence a passed proof records that ``record`` lacks: each step's
    outcome, the rows and the anchor's columns read back from the copy, the
    re-add, and who proved it on which day and when."""
    def stamp(value: Any) -> bool:
        try:
            return isinstance(value, str) and datetime.fromisoformat(value).tzinfo is not None
        except ValueError:
            return False

    def day(value: Any) -> bool:
        try:
            return isinstance(value, str) and date.fromisoformat(value).isoformat() == value
        except ValueError:
            return False

    checks = {
        "passed": record.get("passed") is True,
        "first_load": record.get("first_load") in (TAKEN, REFUSED),
        "first_load_message": isinstance(record.get("first_load_message"), str),
        "second_load": record.get("second_load") == TAKEN,
        "rows_read_back": type(record.get("rows_read_back")) is int and record["rows_read_back"] == SYNTHETIC_ROWS,
        "anchor_load_columns": record.get("anchor_load_columns") == values["columns"],
        "readded": record.get("readded") is True,
        "operator": isinstance(record.get("operator"), str) and bool(record["operator"].strip()),
        "run_day": day(record.get("run_day")),
        "proved_at": stamp(record.get("proved_at")),
    }
    return [name for name, held in checks.items() if not held]


def trusted(path: Path, values: dict[str, Any]) -> bool:
    """True when the record at ``path`` holds exactly these bindings and the
    whole evidence of a pass; False when there is none. Any other record, and
    a link in its place, stops the phase: it is not trusted, and the
    exclusive create cannot replace it."""
    if path.is_symlink():
        raise ProofStop(f"the anchor load proof record {path} is a link; it is not trusted. "
                        "Move it aside and relaunch, which proves again.")
    if not path.exists():
        return False
    try:
        record = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        record = None
    if not isinstance(record, dict):
        raise ProofStop(f"the anchor load proof record {path} is unreadable; it is not trusted. "
                        "Move it aside and relaunch, which proves again.")
    differing = sorted(name for name, value in values.items() if record.get(name) != value)
    differing += _short_of_a_pass(record, values)
    if differing:
        raise ProofStop(f"the anchor load proof record {path} does not hold this launch's "
                        f"{', '.join(differing)}; it is not trusted. Move it aside and relaunch, which proves again.")
    return True


def write_once(path: Path, record: dict[str, Any]) -> None:
    """Create ``path`` with the whole record, or fail when it exists."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(record, stream, indent=2, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
            os.chmod(temporary, 0o600)
            os.link(temporary, path)
        except FileExistsError:
            raise ProofStop(f"the anchor load proof record {path} appeared during the proof; "
                            "it is not replaced") from None
        finally:
            temporary.unlink(missing_ok=True)


def _reasons(exc: Exception) -> set[str]:
    return {str(error.get("reason", "")) for error in (getattr(exc, "errors", None) or [])
            if isinstance(error, dict)}


def refused_as_invalid(exc: Exception) -> bool:
    """True when BigQuery refused the statement itself (400, reason invalid
    or invalidQuery or none given), not for a rate limit, a quota, a backend
    error or anything else that says nothing about the statement."""
    from google.api_core.exceptions import BadRequest

    reasons = _reasons(exc) - {""}
    return (isinstance(exc, BadRequest) and RATE_LIMIT not in str(exc)
            and reasons <= {"invalid", "invalidQuery"})


def _query(client: Any, sql: str, labels: dict[str, str]) -> None:
    from google.cloud import bigquery

    config = bigquery.QueryJobConfig(maximum_bytes_billed=PROOF_CAP, labels=dict(labels))
    client.query(sql, job_config=config).result()


def prove(config: Any, *, day: date, image: str, anchor_image: str, anchor_commit: str, checkout: str,
          work_dir: str, deploy_lib: str, records: Path, plan: bool, operator: str = "",
          client: Any = None, load: Callable[[list[str]], dict[str, Any]] = run_anchor,
          wait: Callable[[float], None] | None = None, clock: Callable[[], float] | None = None) -> Path | None:
    """Prove the anchor's load, or find this launch's proof; return its record.

    ``wait`` and ``clock`` pace the changes of the copy (time.sleep and
    time.monotonic, looked up at the call, unless given)."""
    from pmax_pack.labels import job_labels

    project, location = config.deployment.project, config.deployment.bigquery_location
    raw, scratch = config.datasets.raw, config.datasets.parity_scratch
    run_id = f"ladder-68-{day.isoformat()}"
    labels = job_labels(run_id, config.env, "ladder-68")
    sql = statements(project, raw, scratch)
    command = anchor_command(checkout=checkout, work_dir=work_dir, deploy_lib=deploy_lib, project=project,
                             location=location, dataset=scratch, day=day, run_id=run_id, env=config.env)
    heading = "PLAN" if plan else "PROOF"
    copy = f"{project}.{scratch}.{COPY_TABLE}"

    def say(text: str) -> None:
        print(f"{heading}  ANCHOR LOAD PROOF  {text}", flush=True)

    say(f"the anchor's load on a copy of {project}.{raw}.{SOURCE_TABLE} in {scratch} only, as the operator, "
        "impersonation off; skipped when this launch's record exists with the same candidate image, anchor "
        "image and source commit, project, raw and scratch tables, column list and the columns' types, modes, "
        "partitioning and clustering, and every step's evidence of a pass")
    say(f"1 copy, 24 hour expiry, cap {PROOF_CAP}: {' '.join(sql['create'].split())}")
    say(f"each step from 2 on that changes the copy, and the copy's drop after a failed step, waits until "
        f"{PACE_SECONDS:g} s have passed since the previous one finished: BigQuery takes five metadata "
        "updates of a table in ten seconds")
    say(f"2 add this release's columns: {' '.join(sql['add'].split())}")
    say(f"3 the anchor's load of {SYNTHETIC_ROWS} rows into {copy}${day:%Y%m%d}: taken or {REFUSED}; "
        "any other error fails the proof")
    if plan:
        print("PLAN  " + shlex.join(command), flush=True)
    say(f"4 the rollback's columns dropped: {' '.join(sql['drop_columns'].split())}")
    say("5 the anchor's load again, which must land; the copy's row count and column list read back")
    if plan:
        print("PLAN  " + shlex.join(command), flush=True)
    say(f"6 the columns added once more, which must succeed: {' '.join(sql['add'].split())}")
    say(f"7 the copy dropped: {' '.join(sql['drop'].split())}")
    if plan:
        print(f"PLAN  create {records}/anchor-load-proof-{image_key(image)}-<bindings hash>.json once, "
              "after every step passed; phase 68 changes no live schema without it", flush=True)
        return None

    from google.api_core.exceptions import NotFound

    if not operator.strip():
        raise ProofStop("the operator's account is not known, so a proof could not name who made it")
    if client is None:
        from google.cloud import bigquery

        client = bigquery.Client(project=project, location=location)
    try:
        live = client.get_table(f"{project}.{raw}.{SOURCE_TABLE}")
    except NotFound:
        raise ProofStop(f"the live table {project}.{raw}.{SOURCE_TABLE} does not exist") from None
    added = [column for column, _ in added_columns()]
    columns = [field.name for field in live.schema if field.name not in added]
    values = bindings(image=image, anchor_image=anchor_image, anchor_commit=anchor_commit, project=project,
                      raw=raw, scratch=scratch, columns=columns, layout=layout_fingerprint(live, columns))
    path = record_path(records, values)
    if trusted(path, values):
        say(f"kept: {path} holds this launch's bindings; no load is sent")
        return path
    if Path(work_dir, "proof-no-ads-credential").exists():
        raise ProofStop("the absent credential path exists")

    wait = wait or time.sleep
    clock = clock or time.monotonic
    finished: float | None = None

    def paced(change: Callable[[], Any]) -> Any:
        """Run one change of the copy once PACE_SECONDS have passed since
        the previous one finished, refused or not."""
        nonlocal finished
        if finished is not None:
            remaining = PACE_SECONDS - (clock() - finished)
            if remaining > 0:
                wait(remaining)
        try:
            return change()
        finally:
            finished = clock()

    def step(name: str, statement: str) -> None:
        try:
            paced(lambda: _query(client, statement, labels))
        except Exception as exc:  # noqa: BLE001 - every failure stops the proof
            raise ProofStop(f"{name} failed: {type(exc).__name__}: {exc}") from None

    created = False
    try:
        step("the copy", sql["create"])
        created = True
        step("the added columns on the copy", sql["add"])
        first = paced(lambda: load(command))
        if first.get("outcome") not in (TAKEN, REFUSED):
            raise ProofStop(f"the anchor's first load failed for another reason than the schema: "
                            f"{first.get('message', first)}")
        say(f"first load: {first['outcome']}")
        step("the rollback's column drop on the copy", sql["drop_columns"])
        second = paced(lambda: load(command))
        if second.get("outcome") != TAKEN:
            raise ProofStop(f"the anchor's load on the rolled-back copy did not land: "
                            f"{second.get('outcome')}: {second.get('message', second)}")
        table = client.get_table(copy)
        landed = [field.name for field in table.schema]
        rows = int(table.num_rows or 0)
        # The anchor's own columns, as its driver reports them, against the copy's.
        sent = second.get("columns")
        if landed != columns or sent != landed or rows != SYNTHETIC_ROWS or second.get("rows") != SYNTHETIC_ROWS:
            raise ProofStop(f"the rolled-back copy holds {rows} row(s) and the columns {landed}, and the anchor "
                            f"sent {second.get('rows')} row(s) with the columns {sent}; the proof needs "
                            f"{SYNTHETIC_ROWS} rows and the columns {columns} on both sides")
        say(f"second load: {TAKEN}, {rows} row(s) read back with the columns {', '.join(landed)}")
        try:
            paced(lambda: _query(client, sql["add"], labels))
        except Exception as exc:  # noqa: BLE001 - a refused re-add is a finding for review
            if refused_as_invalid(exc):
                raise ProofStop(f"adding this release's columns again was refused, so a second upgrade would "
                                f"fail; the plan returns to review: {exc}") from None
            # A rate limit, a quota or a backend error says nothing about the statement.
            raise ProofStop(f"adding this release's columns again was refused with {type(exc).__name__}: {exc}; "
                            "that error does not show whether a second upgrade could add them") from None
        readded = [field.name for field in client.get_table(copy).schema]
        if readded != columns + added:
            raise ProofStop(f"after the second add the copy holds {readded}, not {columns + added}")
        step("the copy's drop", sql["drop"])
        created = False
    finally:
        if created:
            try:
                paced(lambda: _query(client, sql["drop"], labels))
            except Exception as exc:  # noqa: BLE001 - it expires in 24 hours
                say(f"the copy could not be dropped; it expires in 24 hours ({exc})")
    write_once(path, {**values, "passed": True, "run_day": day.isoformat(), "first_load": first["outcome"],
                      "first_load_message": str(first.get("message", "")), "second_load": TAKEN,
                      "rows_read_back": rows, "anchor_load_columns": list(sent),
                      "readded": True, "operator": operator,
                      "proved_at": datetime.now(timezone.utc).isoformat()})
    say(f"passed; recorded {path}")
    return path


def synthetic_rows(fields: Any, day: date, count: int) -> list[dict[str, Any]]:
    """Rows that fit a raw spec, every partition column on ``day``."""
    def value(field: Any, number: int) -> Any:
        if field.mode == "REPEATED":
            return []
        kind = field.field_type
        if kind in ("INT64", "INTEGER"):
            return number
        if kind in ("FLOAT64", "FLOAT", "NUMERIC", "BIGNUMERIC"):
            return 0
        if kind in ("BOOL", "BOOLEAN"):
            return False
        if kind == "STRING":
            return "anchor-load-proof"
        if kind == "DATE":
            return day.isoformat()
        if kind == "TIMESTAMP":
            return f"{day.isoformat()}T00:00:00Z"
        if kind in ("RECORD", "STRUCT"):
            return {sub.name: value(sub, number) for sub in field.fields}
        raise SystemExit(f"anchor load proof: no synthetic value for {field.name} {kind}")
    return [{field.name: value(field, number) for field in fields} for number in range(1, count + 1)]


def anchor_load(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="anchor_load_proof.py anchor-load")
    for name in ("--project", "--location", "--dataset", "--table", "--day", "--run-id", "--env"):
        parser.add_argument(name, required=True)
    args = parser.parse_args(argv)
    day = date.fromisoformat(args.day)
    from google.cloud import bigquery
    from pmax_pack.loader import load_rows
    from pmax_pack.schema import RAW_TABLES

    spec = RAW_TABLES[SOURCE_TABLE]
    rows = synthetic_rows(spec.fields, day, SYNTHETIC_ROWS)
    client = bigquery.Client(project=args.project, location=args.location)
    outcome, message = TAKEN, ""
    try:
        load_rows(client, f"{args.project}.{args.dataset}.{args.table}", rows, spec.fields, day,
                  "WRITE_TRUNCATE", partition_field=spec.partition_field,
                  clustering_fields=list(spec.clustering_fields or []) or None,
                  run_id=args.run_id, env=args.env, stage="ladder-68")
    except Exception as exc:  # noqa: BLE001 - the caller judges every outcome
        outcome = REFUSED if SCHEMA_REFUSAL in str(exc) else FAILED
        message = str(exc)
    print(json.dumps({"outcome": outcome, "message": message, "rows": len(rows),
                      "columns": [field.name for field in spec.fields]}), flush=True)
    return 0


def main(argv: list[str]) -> int:
    if argv[:1] == ["anchor-load"]:
        return anchor_load(argv[1:])
    raise SystemExit("usage: anchor_load_proof.py anchor-load --project P --location L --dataset D "
                     "--table T --day YYYY-MM-DD --run-id R --env E")


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
