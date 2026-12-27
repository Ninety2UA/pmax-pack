#!/usr/bin/env python3
"""This release's reads of BigQuery for its proof steps on the ladder.

Phases 00, 68, 75, 85, 88, 89 and 95 call them through deploy/phases/release-proof.sh.
The driver binds phase 85's validation with ``review-bind`` after a live phase 85.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
from typing import Any, Callable, NamedTuple

# One INFORMATION_SCHEMA view bills at least 10 MiB; 100 MiB leaves room, as
# phase 88's checks do.
READ_CAP = 104857600
# Every read of the job history (INFORMATION_SCHEMA.JOBS), in phases 00, 68,
# 75 and 88 and in the re-checks, takes this cap: BigQuery refuses a read on
# its estimate before it runs, and the estimate of this view grows with the
# project's jobs over the UTC day whatever window the read filters on. On
# 2026-12-16 the same one-row read was refused under 100 MiB for an estimate
# of 116 MiB, passed under 1 GiB, and hours later was refused under 1 GiB for
# an estimate of 1.18 GiB; each run billed about 20 MiB. 10 GiB is the scan cap
# the ladder already uses for its large reads.
JOBS_READ_CAP = 10737418240
STATEMENT_MINIMUM = 10 * 1024 * 1024
SINGLE_CAP = STATEMENT_MINIMUM // 2
SCRIPT_CAP = STATEMENT_MINIMUM + STATEMENT_MINIMUM // 2
CAP_TEST_TABLES = ("pmax_cap_test_a", "pmax_cap_test_b")
PER_STATEMENT = "per statement"
PER_SCRIPT = "per script"
BT = "`"
AS_OPERATOR = ("env", "CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT=")


class ProofStop(Exception):
    """A proof step that stops the phase, with the reason it prints."""


def _q(project: str, dataset: str, table: str) -> str:
    return f"{BT}{project}.{dataset}.{table}{BT}"


def _jobs_view(project: str, location: str) -> str:
    """The project's job history, with the project and the region of the
    BigQuery location in front."""
    return f"{BT}{project}{BT}.{BT}region-{location.lower()}{BT}.INFORMATION_SCHEMA.JOBS"


def job_history_sql(project: str, location: str) -> str:
    """One row of the project's job history."""
    return (f"SELECT job_id FROM {_jobs_view(project, location)} "
            "WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY) LIMIT 1")


def cap_test_sql(project: str, scratch: str) -> dict[str, str]:
    """The statements of the cap test, by step."""
    first, second = (_q(project, scratch, table) for table in CAP_TEST_TABLES)
    expiry = "OPTIONS (expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR))"
    return {
        "create": "".join(f"CREATE OR REPLACE TABLE {table} {expiry} AS SELECT 1 AS x;\n"
                          for table in (first, second)),
        "single": f"SELECT SUM(x) AS total FROM {first}",
        "script": f"SELECT SUM(x) AS total FROM {first};\nSELECT SUM(x) AS total FROM {second};\n",
        "drop": "".join(f"DROP TABLE IF EXISTS {table};\n" for table in (first, second)),
    }


def _config(cap: int, labels: dict[str, str], *, cache: bool = True) -> Any:
    from google.cloud import bigquery

    return bigquery.QueryJobConfig(maximum_bytes_billed=cap, labels=dict(labels), use_query_cache=cache)


def _rows(client: Any, sql: str, cap: int, labels: dict[str, str], *, cache: bool = True) -> list[Any]:
    return list(client.query(sql, job_config=_config(cap, labels, cache=cache)).result())


def bytes_refused(exc: BaseException) -> bool:
    """Whether BigQuery refused a job for its byte cap (bytesBilledLimitExceeded)."""
    errors = getattr(exc, "errors", None) or []
    if any(isinstance(error, dict) and error.get("reason") == "bytesBilledLimitExceeded" for error in errors):
        return True
    return "exceeded limit for bytes billed" in str(exc).lower()


_ESTIMATE_REFUSED = re.compile(r"exceeded limit for bytes billed:?\s*(\d+)\.?\s*(\d+) or higher required",
                               re.IGNORECASE)


def reads_job_history(sql: str) -> bool:
    """Whether a statement reads the project's job history."""
    return ".INFORMATION_SCHEMA.JOBS" in sql


def job_history_refusal(answer: str) -> str | None:
    """For a job history read BigQuery refused for its bytes, the reason with
    BigQuery's estimate and the cap; None for any other answer."""
    match = _ESTIMATE_REFUSED.search(answer)
    if match is None:
        return None
    return (f"the job history read was refused for its bytes: BigQuery estimated {match[2]} bytes for "
            f"INFORMATION_SCHEMA.JOBS, above the cap of {match[1]}; the estimate grows with the project's jobs, "
            "and the read bills far less")


def access_refused(exc: BaseException) -> bool:
    from google.api_core.exceptions import Forbidden

    errors = getattr(exc, "errors", None) or []
    return isinstance(exc, Forbidden) or any(
        isinstance(error, dict) and error.get("reason") == "accessDenied" for error in errors)


def read_job_history(client: Any, project: str, location: str, labels: dict[str, str]) -> int:
    """Read one row of the job history; a refused read stops the phase."""
    try:
        return len(_rows(client, job_history_sql(project, location), JOBS_READ_CAP, labels))
    except Exception as exc:  # noqa: BLE001 - every failure stops the phase
        if bytes_refused(exc) and (reason := job_history_refusal(str(exc))) is not None:
            raise ProofStop(reason) from None
        if access_refused(exc):
            raise ProofStop("the job history read was refused; the operator needs bigquery.jobs.listAll "
                            f"on the project to read INFORMATION_SCHEMA.JOBS ({exc})") from None
        raise ProofStop(f"the job history read failed: {exc}") from None


# On-demand BigQuery bills at least 10 MiB for every table a statement reads and
# refuses a job whose bill is above its cap before it runs (reason
# bytesBilledLimitExceeded). Google's pages do not say whether a cap applies to
# each statement of a script or to the script as a whole, and the first live
# launch of this release read it per script. This release judges and derives
# every script's cap on the script's total, the sum of its statements' bills,
# which a cap also holds when it applies per statement, so either reading lets
# the launch go on. The test still reads which, and the launch records and
# prints it; a test that cannot tell stops the phase. A cached answer bills
# nothing, so the cache is off for the two reads that tell.
def cap_test(client: Any, project: str, scratch: str, labels: dict[str, str]) -> str:
    """Run the cap test and return how a cap applies to a script."""
    sql = cap_test_sql(project, scratch)
    _rows(client, sql["create"], READ_CAP, labels)
    try:
        try:
            _rows(client, sql["single"], SINGLE_CAP, labels, cache=False)
        except Exception as exc:  # noqa: BLE001 - only a refusal for bytes counts
            if not bytes_refused(exc):
                raise ProofStop(f"the cap test cannot tell: one statement under a cap of {SINGLE_CAP} "
                                f"failed for another reason ({exc})") from None
        else:
            raise ProofStop(f"the cap test cannot tell: one statement that bills {STATEMENT_MINIMUM} ran under "
                            f"a cap of {SINGLE_CAP}, so a script that runs would not show how a cap applies")
        try:
            _rows(client, sql["script"], SCRIPT_CAP, labels, cache=False)
        except Exception as exc:  # noqa: BLE001 - only a refusal for bytes counts
            if bytes_refused(exc):
                return PER_SCRIPT
            raise ProofStop(f"the cap test cannot tell: the script of two statements failed for another "
                            f"reason ({exc})") from None
        return PER_STATEMENT
    finally:
        # The tables expire after 24 hours, so a failed drop only delays that.
        try:
            _rows(client, sql["drop"], READ_CAP, labels)
        except Exception as exc:  # noqa: BLE001 - the result above stands
            print(f"PROOF  CAP TEST  the drop of the two tables failed; they expire in 24 hours ({exc})",
                  flush=True)


def write_cap_record(path: Path, *, image: str, day: date, reading: str) -> None:
    """Replace the cap test record of this image with this launch's reading."""
    _write_json(path, {"image_digest": image, "run_day": day.isoformat(), "reading": reading,
                       "single_statement_cap": SINGLE_CAP, "script_cap": SCRIPT_CAP,
                       "statement_minimum_bytes": STATEMENT_MINIMUM,
                       "tested_at": datetime.now(timezone.utc).isoformat()})


def reading_block(reading: str) -> list[str]:
    """The lines the phase prints for the cap test's result."""
    lines = [f"CAP TEST  reading: a byte cap applies {reading}"]
    if reading == PER_SCRIPT:
        lines.append("CAP TEST  a cap bounds the whole script; this release derives and judges every script "
                     "(the family E swap and each script step) on its total, once per script")
    else:
        lines.append("CAP TEST  a cap bounds each statement of a script; a script's total is at least its "
                     "largest statement, so a cap this release derives on the total holds")
    lines.append("CAP TEST  every cap is judged on its total: the sum of its statements' bills, its floor the "
                 "sum of their floors")
    return lines


def before_migration(config: Any, *, day: date, image: str, records: Path, plan: bool,
                     client: Any = None) -> str | None:
    """The job-history read and the cap test, as phase 68 runs them before the
    proof. Returns the cap reading, or None in plan mode. Either reading is
    recorded and printed and lets the phase go on, since every script's cap is
    derived and judged on its total; a test that cannot tell stops it."""
    from pmax_pack.labels import job_labels

    project = config.deployment.project
    location = config.deployment.bigquery_location
    scratch = config.datasets.parity_scratch
    labels = job_labels(f"ladder-68-{day.isoformat()}", config.env, "ladder-68")
    sql = cap_test_sql(project, scratch)
    heading = "PLAN" if plan else "PROOF"
    print(f"{heading}  JOB HISTORY  one row, in {location}, as the operator, cap {JOBS_READ_CAP}: "
          f"{job_history_sql(project, location)}", flush=True)
    print(f"{heading}  CAP TEST  two small tables in {scratch}, 24 hour expiry, cap {READ_CAP}: "
          f"{' '.join(sql['create'].split())}", flush=True)
    print(f"{heading}  CAP TEST  one statement under a cap of {SINGLE_CAP}, below the {STATEMENT_MINIMUM} it "
          f"bills, must be refused for its bytes: {sql['single']}", flush=True)
    print(f"{heading}  CAP TEST  one script of two statements under a cap of {SCRIPT_CAP}: it runs, "
          f"{PER_STATEMENT}; refused for its bytes, {PER_SCRIPT}; anything else stops phase 68: "
          f"{' '.join(sql['script'].split())}", flush=True)
    print(f"{heading}  CAP TEST  then drop both: {' '.join(sql['drop'].split())}", flush=True)
    path = records / f"cap-test-{image_key(image)}.json"
    if plan:
        print(f"PLAN  write the cap reading to {path}", flush=True)
        return None
    if client is None:
        from google.cloud import bigquery

        client = bigquery.Client(project=project, location=location)
    rows = read_job_history(client, project, location, labels)
    print(f"PROOF  JOB HISTORY  readable ({rows} row)", flush=True)
    reading = cap_test(client, project, scratch, labels)
    write_cap_record(path, image=image, day=day, reading=reading)
    for line in reading_block(reading):
        print(line, flush=True)
    print(f"PROOF  cap reading recorded: {path}", flush=True)
    return reading


# Phase 00, on an upgrade, before any launch changes the project: the two
# things the proof needs from the operator, checked before phases 10 to 65 can
# write. Phases 68 and 75 check them again.
PREFLIGHT_LABEL_STAGE = "ladder-00"
# How bq and BigQuery word a refused read (permission or authentication), as
# deploy.sh's answer_refused reads a CLI answer.
REFUSED_ANSWER = re.compile(r"(HTTP ?Error|HTTP|status|code|error)[^a-z0-9]{0,3}40[13]([^0-9]|$)|PERMISSION_DENIED|"
                            r"UNAUTHENTICATED|access denied|permission denied|does not have permission",
                            re.IGNORECASE)


def job_history_command(project: str, location: str, env: str, run_label: str) -> list[str]:
    """Phase 68's read of one row of the job history as a bq command: as the
    operator with impersonation off, under the same cap."""
    return _bq_read(project, location, env, run_label, PREFLIGHT_LABEL_STAGE, job_history_sql(project, location),
                    max_rows=1, cap=JOBS_READ_CAP)


def before_any_write(config: Any, *, day: date, records: Path, plan: bool,
                     run: Callable[..., Any] = subprocess.run) -> None:
    """Phase 00 of an upgrade: the source characterization list, read as
    strictly as phase 75 reads it, and one row of the job history, read as
    phase 68 reads it. The list is local, so a plan reads it too; a plan
    prints the read of the job history and does not run it."""
    from pmax_pack.labels import label_value

    path = records / CHARACTERIZATION_LIST
    counted = read_characterization(path)
    print(f"CHECK  source characterization list {path}: read, {len(counted)} source, account and day "
          f"{'entry' if len(counted) == 1 else 'entries'}", flush=True)
    project = config.deployment.project
    command = job_history_command(project, config.deployment.bigquery_location, config.env,
                                  label_value(f"ladder-00-{day.isoformat()}"))
    if plan:
        print("PLAN  " + bash_words(command), flush=True)
        print("PLAN  printed only, run on the launch: the job history read above; a refused or failed read "
              "stops phase 00", flush=True)
        return
    result = run(command, capture_output=True, text=True, stdin=subprocess.DEVNULL, check=False)
    if result.returncode != 0:
        answer = " ".join(f"{result.stdout} {result.stderr}".split())
        if (reason := job_history_refusal(answer)) is not None:
            raise ProofStop(f"{reason} ({answer[-400:]})")
        if REFUSED_ANSWER.search(answer):
            raise ProofStop("the job history read was refused; the operator needs bigquery.jobs.listAll on the "
                            f"project to read INFORMATION_SCHEMA.JOBS ({answer[-400:]})")
        raise ProofStop(f"the job history read failed (exit {result.returncode}): {answer[-400:]}")
    rows = _read_rows(result.stdout, "job history")
    print(f"PROOF  JOB HISTORY  readable as the operator ({len(rows)} row)", flush=True)


def image_key(image: str) -> str:
    """The record key of an image, as deploy.sh's image_record_key makes it."""
    return image.rsplit("@", 1)[-1].replace(":", "-")


RUN_TAG = re.compile(r"[a-z0-9-]{1,22}")


def candidate_rebuild_sql(project: str, ops: str) -> str:
    """The last exit row and the publish result of each run whose id ends with
    the tag (@run_tag), from the ledger's partitions since an hour before the
    execution started (@started_at). Two runs with the tag give two rows.
    Phase 88 reads its dry run and its candidate's twin rebuild with it."""
    runs, stages = _q(project, ops, "runs"), _q(project, ops, "stages")
    since = "event_ts >= TIMESTAMP_SUB(TIMESTAMP(@started_at), INTERVAL 1 HOUR)"
    tagged = "ENDS_WITH(run_id, CONCAT('-', @run_tag))"
    return (f"WITH exited AS (SELECT run_id, status, image_digest, mode, CAST(as_of_date AS STRING) AS as_of "
            f"FROM {runs} "
            f"WHERE event = 'EXITED' AND {since} AND {tagged} "
            "QUALIFY ROW_NUMBER() OVER (PARTITION BY run_id ORDER BY event_ts DESC) = 1), "
            f"publish AS (SELECT run_id, status AS publish_status FROM {stages} "
            f"WHERE stage = 'publish' AND status != 'STARTED' AND {since} AND {tagged} "
            "QUALIFY ROW_NUMBER() OVER (PARTITION BY run_id ORDER BY event_ts DESC) = 1) "
            "SELECT exited.run_id, exited.status, exited.image_digest, exited.mode, exited.as_of, "
            "publish.publish_status "
            "FROM exited LEFT JOIN publish USING (run_id)")


def _tagged_row(rows: Any, *, tag: str, what: str, day: date) -> dict[str, Any]:
    """The one ledger row of the run phase 88 started with TAG: a rebuild of
    DAY, whose run id is the one the job makes of that execution, rebuild-,
    the day, the start stamp and the tag. A run id of another day or command
    that ends with the tag is not that run."""
    if not RUN_TAG.fullmatch(tag):
        raise ProofStop(f"the {what}'s tag {tag!r} does not survive the run id")
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise ProofStop(f"the {what}'s ledger read is not a list of rows")
    if len(rows) != 1:
        raise ProofStop(f"the ledger holds {len(rows)} runs tagged {tag}, not the one {what} phase 88 started")
    row = rows[0]
    run_id = row.get("run_id")
    if not isinstance(run_id, str) or not run_id.endswith("-" + tag):
        raise ProofStop(f"the ledger row {run_id!r} does not carry the tag {tag}")
    if not re.fullmatch(rf"rebuild-{day.isoformat()}-\d{{8}}-\d{{12}}-{re.escape(tag)}", run_id):
        raise ProofStop(f"the ledger row {run_id!r} is not the rebuild of {day.isoformat()} that the {what} "
                        f"tagged {tag} started")
    return row


def check_dry_run(rows: Any, *, image: str, tag: str, day: date) -> str:
    """The run id of phase 88's dry run on the live marts, when its one
    tagged ledger row is a SUCCESS of a rebuild of the run day by the
    candidate's image. A dry run that finds the lease held ends SKIPPED and
    its execution still exits 0."""
    row = _tagged_row(rows, tag=tag, what="dry run", day=day)
    run_id = row["run_id"]
    checks = (
        (row.get("status") == "SUCCESS",
         f"ended {row.get('status')!r}, not SUCCESS (a SKIPPED dry run found the lease held and checked nothing)"),
        (row.get("mode") == "rebuild", f"is a {row.get('mode')!r} run, not a rebuild"),
        (row.get("as_of") == day.isoformat(), f"has the as_of {row.get('as_of')!r}, not the run day {day.isoformat()}"),
        (row.get("image_digest") == image, f"ran the image {row.get('image_digest')!r}, not the candidate {image}"),
    )
    for passed, reason in checks:
        if not passed:
            raise ProofStop(f"the dry run {run_id} {reason}")
    return run_id


def check_candidate_rebuild(rows: Any, *, image: str, tag: str, day: date) -> str:
    """The run id of the candidate's twin rebuild, when its one tagged ledger
    row, whose run id names a rebuild of DAY, is a SUCCESS of the candidate's
    image whose publish succeeded."""
    row = _tagged_row(rows, tag=tag, what="twin rebuild", day=day)
    run_id = row["run_id"]
    checks = (
        (row.get("status") == "SUCCESS",
         f"ended {row.get('status')!r}, not SUCCESS (a SKIPPED rebuild found the twin's lease held "
         "and did not rebuild the twin)"),
        (row.get("mode") == "rebuild", f"is a {row.get('mode')!r} run, not a rebuild"),
        (row.get("image_digest") == image, f"ran the image {row.get('image_digest')!r}, not the candidate {image}"),
        (row.get("publish_status") == "SUCCESS",
         f"has the publish result {row.get('publish_status')!r}, not SUCCESS"),
    )
    for passed, reason in checks:
        if not passed:
            raise ProofStop(f"the candidate's twin rebuild {run_id} {reason}")
    return run_id


# Phase 75: the population run of this launch, its evidence and its live check.
#
# Two private files beside the records hold what no launch can read itself.
# Neither is written by an agent with real values; the tests use fixtures.
#   source-characterization-rows.json  the rows the source characterization
#       counted per source, account and day, written once by the operator:
#       {"<breakdown table>": {"<account id>": {"<YYYY-MM-DD>": <rows>}}}
#       An empty object says it counted none. Without the file the step stops.
#   source-review-findings.json  the operator's finding for a source, account
#       and day that returned rows once and none in a launch:
#       {"<breakdown table>": {"<account id>": {"<YYYY-MM-DD>":
#           {"rows": <rows he read from the source>, "finding": "<text>",
#            "run_id": "<the run id of the launch that counted none>"}}}}
#       A finding resolves that one observation: from it on his rows are the
#       reference for that source, account and day, in place of the
#       characterization and the observations up to it, and an observation
#       after it that counts rows is a reference again. The file is optional.
#       A finding may name only a launch that counted none there, inside its
#       window (an account that launch did not resolve counted none, as the
#       source check counted it); one naming a launch that counted rows there,
#       or a day outside that launch's window, stops the step.
# Each file is read strictly: an account id in its decimal form, a day as
# YYYY-MM-DD, and no key twice.
#
# One file beside them, written by phase 75, holds the source history of the
# upgrade, every candidate's observations since the anchor:
#   source-history-<anchor key>.json  {"anchor_digest": ..., "entries": [...]}
# It is apart from the population evidence of an image, which later phases
# reuse as proof of a launch: a replacement candidate starts a new image and
# its own evidence, and keeps the upgrade's source history. Each evidence
# entry names the anchor of its upgrade. Phase 75 writes the observation into
# the history before the evidence entry, once per run id, and first takes in
# every saved evidence entry of the upgrade, of any candidate, that the
# history lacks: a launch cut between the two writes, or a lost history,
# loses no observation.

POPULATION_LABEL_STAGE = "ladder-75"
CHARACTERIZATION_LIST = "source-characterization-rows.json"
SOURCE_FINDINGS = "source-review-findings.json"
DAY_KEY = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
ACCOUNT_KEY = re.compile(r"[1-9][0-9]*")
# The checker refuses a --raw-as-of its own clock has not reached; T comes
# from BigQuery's clock, so the local clock may trail it by this much.
CLOCK_WAIT_SECONDS = 30
TASK_TIMEOUT_SECONDS = 3600
# The memory budget: 1.5 GiB of the job's 2 GiB.
MEMORY_BUDGET_BYTES = 1536 * 1024 * 1024
CAP_BAND = (2, 20)
# Below this bill a cap of up to 20 times it (2060 MiB) costs cents at
# on-demand prices, so it is no runaway. It is 2 GiB over 20, rounded up to
# whole MiB, so a 2 GiB cap fits under it.
UPPER_BAND_REFERENCE_MIN_BYTES = 103 * 1024 * 1024
# bq prints 100 rows unless --max_rows says otherwise; a read that returns this
# many rows may have been cut and is refused.
MAX_ROWS = 1000000
# The reads of phase 75 and the re-checks of real tables and the clock read at
# most fifteen tables each; 1 GiB covers their 10 MiB minimum each with room.
# A read of the job history takes JOBS_READ_CAP instead.
POPULATION_READ_CAP = 1073741824
TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%E6SZ"

# Statements that bill nothing on demand: the transaction keywords and the
# DDL of a table or view. The history may name no billed bytes for them.
NONBILLING_STATEMENTS = frozenset({"BEGIN_TRANSACTION", "COMMIT_TRANSACTION", "ROLLBACK_TRANSACTION",
                                   "CREATE_TABLE", "CREATE_VIEW", "DROP_TABLE", "DROP_VIEW", "ALTER_TABLE"})
BILLED = "billed"
SOURCE_WITHOUT_ROWS = "source without rows"
BILLED_NOTHING = "ran and billed nothing"
NO_JOB = "ran no job"


class Finding(NamedTuple):
    """The operator's finding for one source, account and day: the rows he
    read and the run id of the observation it resolves."""

    rows: int
    run_id: str


class Drill(NamedTuple):
    """What phase 75's drill started: its start and its two runs."""

    phase_started_at: str
    owner_run_id: str
    owner_execution: str
    contender_run_id: str
    contender_execution: str


class Judged(NamedTuple):
    """One manifest step or the swap, by its class."""

    step: str
    kind: str
    cap: int
    sources: tuple[str, ...]
    category: str | None
    measured: int | None
    passed: bool
    reason: str
    floor: int = 0


def _drill_match() -> str:
    return ("(ENDS_WITH(run_id, CONCAT('-', @owner_run_id)) "
            "OR ENDS_WITH(run_id, CONCAT('-', @contender_run_id)))")


def winner_sql(project: str, ops: str) -> str:
    """The last exit row of each run of this drill, with its first start and
    its publish result, from the ledger since an hour before the drill started
    by the operator's clock, which may run ahead of the job's; the drill's
    suffix in each run id leaves out every earlier run."""
    runs, stages = _q(project, ops, "runs"), _q(project, ops, "stages")
    since = "event_ts >= TIMESTAMP_SUB(TIMESTAMP(@phase_started_at), INTERVAL 1 HOUR)"
    return (
        "WITH exited AS (SELECT run_id, status, mode, image_digest, credential_fingerprint, report_uri, "
        "CAST(as_of_date AS STRING) AS as_of, CAST(window_start AS STRING) AS window_start, "
        "CAST(window_end AS STRING) AS window_end, "
        "ARRAY_TO_STRING(ARRAY(SELECT CAST(account AS STRING) FROM UNNEST(accounts_resolved) AS account), ',') "
        f"AS accounts, FORMAT_TIMESTAMP('{TIMESTAMP_FORMAT}', event_ts, 'UTC') AS finished_at FROM {runs} "
        f"WHERE event = 'EXITED' AND {since} AND {_drill_match()} "
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY run_id ORDER BY event_ts DESC) = 1), "
        f"started AS (SELECT run_id, FORMAT_TIMESTAMP('{TIMESTAMP_FORMAT}', MIN(event_ts), 'UTC') AS started_at "
        f"FROM {runs} WHERE event = 'STARTED' AND {since} AND {_drill_match()} GROUP BY run_id), "
        f"publish AS (SELECT run_id, status AS publish_status FROM {stages} "
        f"WHERE stage = 'publish' AND status != 'STARTED' AND {since} AND {_drill_match()} "
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY run_id ORDER BY event_ts DESC) = 1) "
        "SELECT exited.*, started.started_at, publish.publish_status "
        "FROM exited LEFT JOIN started USING (run_id) LEFT JOIN publish USING (run_id)")


def clock_sql() -> str:
    """BigQuery's own time."""
    return f"SELECT FORMAT_TIMESTAMP('{TIMESTAMP_FORMAT}', CURRENT_TIMESTAMP(), 'UTC') AS t"


def coverage_sql(project: str, raw: str) -> str:
    """The winner's coverage rows of the fetch window."""
    return ("SELECT table_name, CAST(account_id AS STRING) AS account_id, CAST(date AS STRING) AS day, row_count "
            f"FROM {_q(project, raw, 'breakdown_coverage')} "
            "WHERE run_id = @run_id AND date BETWEEN @window_start AND @window_end")


def asset_links_sql(project: str, raw: str) -> str:
    """The winner's asset link rows of the run day that carry a policy summary."""
    return ("SELECT COUNTIF(policy_summary_collected) AS collected "
            f"FROM {_q(project, raw, 'entities_asset_group_asset')} "
            "WHERE snapshot_date = @as_of AND run_id = @run_id")


def table_rows_sql(project: str, reporting: str, tables: tuple[str, ...]) -> str:
    """The row count of each published table."""
    return " UNION ALL ".join(f"SELECT '{table}' AS table_name, COUNT(*) AS row_count "
                              f"FROM {_q(project, reporting, table)}" for table in tables)


def population_jobs_sql(project: str, location: str) -> str:
    """The run's jobs from the project's job history: every job whose id
    starts with the run's prefix, the statements of each script by their
    parent, and the run's load jobs by its label."""
    view = _jobs_view(project, location)
    return (
        "WITH run_jobs AS (SELECT job_id, parent_job_id, job_type, statement_type, state, "
        "error_result.reason AS error_reason, cache_hit, total_bytes_billed, "
        "TIMESTAMP_DIFF(end_time, creation_time, MILLISECOND) AS elapsed_ms, "
        "(SELECT label.value FROM UNNEST(labels) AS label WHERE label.key = 'run_id') AS run_label "
        f"FROM {view} WHERE creation_time BETWEEN TIMESTAMP_SUB(TIMESTAMP(@started_at), INTERVAL 1 HOUR) "
        "AND TIMESTAMP(@t)) "
        "SELECT job_id, parent_job_id, job_type, statement_type, state, error_reason, cache_hit, "
        "total_bytes_billed, elapsed_ms FROM run_jobs "
        "WHERE STARTS_WITH(job_id, @job_prefix) "
        "OR parent_job_id IN (SELECT job_id FROM run_jobs WHERE STARTS_WITH(job_id, @job_prefix)) "
        "OR (job_type = 'LOAD' AND run_label = @run_label)")


def stages_sql(project: str, ops: str) -> str:
    """The last finished row of the run's extract and load stages."""
    return ("SELECT stage, status, detail "
            f"FROM {_q(project, ops, 'stages')} "
            "WHERE run_id = @run_id AND stage IN ('extract', 'load') AND status != 'STARTED' "
            "AND event_ts >= TIMESTAMP(@started_at) "
            "QUALIFY ROW_NUMBER() OVER (PARTITION BY stage ORDER BY event_ts DESC) = 1")


def _moment(text: Any, what: str) -> datetime:
    try:
        moment = datetime.fromisoformat(str(text).replace("Z", "+00:00"))
    except ValueError:
        raise ProofStop(f"{what} {text!r} is not a time") from None
    if moment.tzinfo is None:
        raise ProofStop(f"{what} {text!r} names no zone")
    return moment.astimezone(timezone.utc)


def _iso(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _count(value: Any, what: str) -> int:
    if isinstance(value, bool):
        raise ProofStop(f"{what} {value!r} is not a count")
    try:
        number = int(str(value))
    except (TypeError, ValueError):
        raise ProofStop(f"{what} {value!r} is not a count") from None
    if number < 0:
        raise ProofStop(f"{what} {value!r} is not a count")
    return number


def _flag(value: Any) -> bool:
    return value is True or str(value).lower() == "true"


def find_winner(rows: Any, drill: Drill) -> dict[str, Any]:
    """The one run of this drill with a SUCCESS exit row, and its execution.
    Each run is told apart by the drill's suffix its run id ends with."""
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise ProofStop("the drill's ledger read is not a list of rows")
    roles = ((drill.owner_run_id, drill.owner_execution), (drill.contender_run_id, drill.contender_execution))
    found = []
    for row in rows:
        run_id = row.get("run_id")
        matches = [execution for tag, execution in roles
                   if isinstance(run_id, str) and run_id.endswith("-" + tag)]
        if len(matches) != 1:
            raise ProofStop(f"the ledger row {run_id!r} carries neither run id of this drill")
        found.append((row, matches[0]))
    winners = [(row, execution) for row, execution in found if row.get("status") == "SUCCESS"]
    if len(found) > 2 or len(winners) != 1:
        raise ProofStop(f"of the drill's runs ({drill.owner_run_id}, {drill.contender_run_id}) "
                        f"{len(winners)} have a SUCCESS exit row, not exactly one")
    row, execution = winners[0]
    return {**row, "execution": execution}


def check_winner(winner: dict[str, Any], *, image: str, fingerprint: str, day: date) -> None:
    """The winner ran the candidate with the pinned credential, as a run of
    the launch's day whose publish succeeded."""
    run_id = winner["run_id"]
    checks = (
        (winner.get("mode") == "run", f"is a {winner.get('mode')!r} run, not a run"),
        (winner.get("image_digest") == image,
         f"ran the image {winner.get('image_digest')!r}, not the candidate {image}"),
        (bool(fingerprint) and winner.get("credential_fingerprint") == fingerprint,
         f"ran with the credential fingerprint {winner.get('credential_fingerprint')!r}, "
         f"not the pinned {fingerprint!r}"),
        (winner.get("publish_status") == "SUCCESS",
         f"has the publish result {winner.get('publish_status')!r}, not SUCCESS"),
        (isinstance(winner.get("report_uri"), str) and winner["report_uri"].startswith("gs://"),
         "names no report"),
    )
    for passed, reason in checks:
        if not passed:
            raise ProofStop(f"the drill's winner {run_id} {reason}")
    if winner.get("as_of") != day.isoformat():
        moved = winner.get("as_of") == (day + timedelta(days=1)).isoformat()
        cause = (" UTC midnight passed between phase 25 and the winner's start, so the run published for the new "
                 "day; start the launch again, and it takes the new day" if moved else "")
        raise ProofStop(f"the drill's winner {run_id} has the as_of {winner.get('as_of')!r}, not the launch's run day "
                        f"{day.isoformat()}.{cause}")


def check_report(text: str, *, run_id: str, day: date) -> None:
    """The winner's report is a passing report of that run."""
    lines = text.splitlines()
    summary = re.search(r"^Summary: (\d+) hard failure\(s\)", text, re.M)
    checks = (
        (lines[:1] == ["# PASS: Validation report"], "it is not a PASS report"),
        (summary is not None and summary.group(1) == "0", "it does not show 0 hard failures"),
        (f"- Run ID: `{run_id}`" in lines, f"it is not run {run_id}"),
        ("- Mode: `run`" in lines, "it is not a run"),
        (f"- As of: `{day.isoformat()}`" in lines, f"its as_of is not {day.isoformat()}"),
        ("- Dry run: no" in lines, "it is a dry run"),
    )
    for passed, reason in checks:
        if not passed:
            raise ProofStop(f"the winner's report is not its passing report: {reason}")


def window_days(start: date, end: date) -> list[str]:
    return [(start + timedelta(days=offset)).isoformat() for offset in range((end - start).days + 1)]


def check_window(start: date, end: date, *, day: date, reporting_window_days: int) -> None:
    """The winner's fetch window is the one a run of the day fetches: the run
    day and the configured reporting window before it. A reversed or narrower
    window would leave days of the source check unread."""
    if start > end:
        raise ProofStop(f"the winner's fetch window {start} to {end} is reversed")
    expected = day - timedelta(days=reporting_window_days)
    if (start, end) != (expected, day):
        raise ProofStop(f"the winner's fetch window {start} to {end} is not the window a run of {day} fetches, "
                        f"{expected} to {day} (the run day and reporting_window_days {reporting_window_days} "
                        "before it)")


def coverage_counts(rows: Any, *, tables: tuple[str, ...], accounts: list[str],
                    start: date, end: date) -> dict[str, dict[str, dict[str, int]]]:
    """The rows per table, account and day of the fetch window; a table,
    account or day without coverage from the winner refuses."""
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise ProofStop("the coverage read is not a list of rows")
    days = window_days(start, end)
    day_set = set(days)
    counts: dict[str, dict[str, dict[str, int]]] = {t: {a: {} for a in accounts} for t in tables}
    for row in rows:
        table, account, day = row.get("table_name"), str(row.get("account_id")), row.get("day")
        if table not in counts or account not in counts[table] \
                or not isinstance(day, str) or day not in day_set:
            raise ProofStop(f"the winner's coverage holds a row outside the fetch window: {table}, {account}, {day}")
        if day in counts[table][account]:
            raise ProofStop(f"the winner's coverage holds two rows for {table}, {account}, {day}")
        counts[table][account][day] = _count(row.get("row_count"),
                                             f"the coverage row count of {table}, {account}, {day}")
    missing = [(table, account, day) for table in tables for account in accounts for day in days
               if day not in counts[table][account]]
    if missing:
        shown = "; ".join(", ".join(item) for item in missing[:5])
        raise ProofStop(f"{len(missing)} table, account and day of the fetch window {start} to {end} have no "
                        f"coverage from the winner: {shown}")
    return counts


def _unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    seen: dict[str, Any] = {}
    for key, value in pairs:
        if key in seen:
            raise ProofStop(f"it names the key {key!r} twice")
        seen[key] = value
    return seen


def _load_json(path: Path, what: str, *, unique: bool = False) -> Any:
    """A local record, never read through a link: a link can put another
    launch's file, or one outside the records folder, in its place. With
    ``unique`` a key named twice in one object refuses, where JSON keeps the
    last one silently."""
    if path.is_symlink():
        raise ProofStop(f"the {what} {path} is a link; a record is read only as a file of its own")
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ProofStop(f"the {what} {path} cannot be read: {exc}") from None
    try:
        return json.loads(text, object_pairs_hook=_unique_keys if unique else None)
    except json.JSONDecodeError as exc:
        raise ProofStop(f"the {what} {path} cannot be read: {exc}") from None
    except ProofStop as exc:
        raise ProofStop(f"the {what} {path} cannot be read: {exc}") from None


def _source_tree(value: Any, where: Any, leaf: Callable[[Any, str], Any]) -> dict[tuple[str, str, str], Any]:
    """A source -> account -> day tree, flattened, each leaf read by ``leaf``.
    An account id is taken only in its decimal form and a day only as
    YYYY-MM-DD, the forms the coverage read gives: a key in another form would
    match no observation and leave its source unchecked."""
    from pmax_pack.schema import BREAKDOWN_TABLES

    if not isinstance(value, dict):
        raise ProofStop(f"{where} is not an object of sources")
    flat = {}
    for source, accounts in value.items():
        if source not in BREAKDOWN_TABLES or not isinstance(accounts, dict):
            raise ProofStop(f"{where} names {source!r}, not a breakdown table with its accounts")
        for account, days in accounts.items():
            if not isinstance(account, str) or not ACCOUNT_KEY.fullmatch(account) or not isinstance(days, dict):
                raise ProofStop(f"{where} names the account {account!r}, not an account id in its decimal form "
                                "with its days")
            for day, rows in days.items():
                canonical = isinstance(day, str) and DAY_KEY.fullmatch(day) is not None
                try:
                    canonical = canonical and date.fromisoformat(day).isoformat() == day
                except ValueError:
                    canonical = False
                if not canonical:
                    raise ProofStop(f"{where} names {day!r}, not a day in the form YYYY-MM-DD")
                key = (source, account, day)
                if key in flat:
                    raise ProofStop(f"{where} names {source}, {account}, {day} twice")
                flat[key] = leaf(rows, f"{where}: {source}, {account}, {day}")
    return flat


def read_characterization(path: Path) -> dict[tuple[str, str, str], int]:
    """The rows the source characterization counted, from its private list."""
    if not path.is_file():
        raise ProofStop(f"the source characterization list {path} is missing; the operator writes it once, "
                        "as {\"<breakdown table>\": {\"<account id>\": {\"<YYYY-MM-DD>\": <rows>}}}, "
                        "from the characterization record ({} when it counted none)")
    return _source_tree(_load_json(path, "source characterization list", unique=True), path,
                        lambda rows, what: _count(rows, f"the rows of {what}"))


def read_findings(path: Path) -> dict[tuple[str, str, str], Finding]:
    """The operator's findings: for each source, account and day the rows he
    read and the observation it resolves."""
    if not path.exists() and not path.is_symlink():
        return {}

    def leaf(entry: Any, what: str) -> Finding:
        if (not isinstance(entry, dict) or not isinstance(entry.get("finding"), str)
                or not entry["finding"].strip()):
            raise ProofStop(f"{what} needs \"rows\", a written \"finding\" and the \"run_id\" it resolves")
        run_id = entry.get("run_id")
        if not isinstance(run_id, str) or not run_id.strip():
            raise ProofStop(f"{what} names no \"run_id\": a finding resolves the observation of one launch, the "
                            "run id of the launch that counted none")
        return Finding(_count(entry.get("rows"), f"the rows of {what}"), run_id)

    return _source_tree(_load_json(path, "operator's findings", unique=True), path, leaf)


def source_lapses(now: dict[str, dict[str, dict[str, int]]], *, start: date, end: date,
                  characterization: dict[tuple[str, str, str], int], earlier: list[dict[str, Any]],
                  findings: dict[tuple[str, str, str], Finding]) -> list[str]:
    """Each source, account and day inside the window that counted rows in
    the characterization or an earlier observation of the upgrade, or in the
    operator's finding, and counts none now. The observations count in their
    order: a finding replaces the reference of the observation it resolves
    and of everything before it, and an observation after it that counts
    rows is a reference again. A finding that names no observation of this
    upgrade resolves nothing here. A finding that names one resolves only a
    source, account and day that launch holds with a count of zero; one that
    names a launch that counted rows there, one that holds no count there (an
    account it did not resolve, so it never observed a zero), or a day outside its
    window, refuses."""
    days = set(window_days(start, end))
    reference: dict[tuple[str, str, str], tuple[int, str]] = {}

    def keep(key: tuple[str, str, str], rows: int, where: str) -> None:
        if key[2] in days and rows > reference.get(key, (0, ""))[0]:
            reference[key] = (rows, where)

    for key, rows in characterization.items():
        keep(key, rows, "the source characterization")
    observations: list[tuple[str, str, dict[tuple[str, str, str], int]]] = []
    for number, entry in enumerate(earlier, 1):
        if not isinstance(entry, dict):
            raise ProofStop(f"observation {number} of the source history is not an entry")
        run_id = entry.get("run_id")
        if any(run_id == seen for seen, _, _ in observations):
            raise ProofStop(f"the source history names the run {run_id!r} twice")
        observations.append((run_id, f"the launch of {entry.get('run_day')} ({run_id})",
                             _source_tree(entry.get("rows"), f"the source history's observation {number}",
                                          lambda rows, what: _count(rows, f"the rows of {what}"))))
    observed = {run_id: (where, counted) for run_id, where, counted in observations}
    resolving: dict[str, list[tuple[tuple[str, str, str], int]]] = {}
    for key, finding in sorted(findings.items()):
        if finding.run_id not in observed:
            continue
        source, account, day = key
        where, counted = observed[finding.run_id]
        if day not in {cell[2] for cell in counted if cell[0] == source}:
            raise ProofStop(f"the operator's finding for {source}, account {account}, {day} names {where}, whose "
                            f"fetch window does not hold {day}: a finding names the run id of the launch that "
                            "counted none there, as the stop printed it")
        if key not in counted:
            raise ProofStop(f"the operator's finding for {source}, account {account}, {day} names {where}, which "
                            "holds no count for that account and day: it did not resolve the account, so it counted "
                            "no none there. Remove the finding and launch again with the account in the config's "
                            "accounts; a finding names the run id that launch's stop prints. Report it if the "
                            "account stays out of the config")
        if counted[key] > 0:
            raise ProofStop(f"the operator's finding for {source}, account {account}, {day} names {where}, which "
                            f"counted {counted[key]} rows there: a finding names the run id of the launch that "
                            "counted none there, as the stop printed it")
        resolving.setdefault(finding.run_id, []).append((key, finding.rows))
    for run_id, where, counted in observations:
        for key, rows in counted.items():
            keep(key, rows, where)
        for key, rows in resolving.get(run_id, []):
            if key[2] in days:
                reference[key] = (rows, f"the operator's finding on {where}")
    lapses = []
    for (source, account, day), (rows, where) in sorted(reference.items()):
        if rows > 0 and now.get(source, {}).get(account, {}).get(day, 0) == 0:
            lapses.append(f"{source}, account {account}, {day}: {rows} rows in {where}, none now")
    return lapses


def _evidence_entries(path: Path, image: str, missing_message: str) -> list[Any]:
    """The entries of this image's population evidence: a list of at least one."""
    if not path.is_file():
        raise ProofStop(missing_message)
    document = _load_json(path, "population evidence")
    entries = document.get("entries") if isinstance(document, dict) else None
    if not isinstance(entries, list) or not entries or document.get("image_digest") != image:
        raise ProofStop(f"the population evidence {path} is not this image's list of entries")
    return entries


def check_generation(generation: str) -> str:
    """The active ladder generation, as phase 25 prepared it."""
    if not isinstance(generation, str) or not re.fullmatch(r"[a-f0-9]{32}", generation):
        raise ProofStop(f"the ladder generation {generation!r} is not the one phase 25 prepared")
    return generation


def append_evidence(path: Path, *, image: str, entry: dict[str, Any]) -> list[dict[str, Any]]:
    """Append this launch's entry; return the entries before it. Every entry
    stays, of every generation of the image: the source check reads them all."""
    if path.exists() or path.is_symlink():
        document = _load_json(path, "population evidence")
        if (not isinstance(document, dict) or document.get("image_digest") != image
                or not isinstance(document.get("entries"), list)):
            raise ProofStop(f"the population evidence {path} is not this image's list of entries")
    else:
        document = {"image_digest": image, "entries": []}
    earlier = list(document["entries"])
    document["entries"].append(entry)
    _write_json(path, document)
    return earlier


def source_history_path(records: Path, anchor: str) -> Path:
    """The source history of the upgrade from ANCHOR, the image before it."""
    return records / f"source-history-{image_key(anchor)}.json"


# What an observation of the source history says about its run; a run held
# twice must agree on all of it.
OBSERVATION_FIELDS = ("run_day", "image_digest", "generation", "started_at", "rows")


def population_observations(records: Path, anchor: str) -> list[dict[str, Any]]:
    """The entries of every image's population evidence in RECORDS that name
    the upgrade from ANCHOR, as observations of its source history. An entry
    that names no anchor fits no upgrade's history and refuses: passing over
    it would lose its observation."""
    observations = []
    for path in sorted(records.glob("population-evidence-*.json")):
        document = _load_json(path, "population evidence")
        if (not isinstance(document, dict) or not isinstance(document.get("image_digest"), str)
                or not isinstance(document.get("entries"), list)):
            raise ProofStop(f"the population evidence {path} is not an image's list of entries")
        for number, entry in enumerate(document["entries"], 1):
            named = entry.get("anchor_digest") if isinstance(entry, dict) else None
            if not isinstance(named, str) or not named:
                raise ProofStop(f"entry {number} of the population evidence {path} names no anchor_digest, so it "
                                "fits the source history of no upgrade; report it and edit neither file")
            if named == anchor:
                observations.append({"run_day": entry.get("run_day"), "run_id": entry.get("run_id"),
                                     "image_digest": document["image_digest"], "generation": entry.get("generation"),
                                     "started_at": entry.get("started_at"), "rows": entry.get("rows"),
                                     "recorded_at": entry.get("recorded_at")})
    return observations


def append_source_history(path: Path, *, anchor: str, entry: dict[str, Any],
                          saved: list[dict[str, Any]] = ()) -> list[dict[str, Any]]:
    """Write this launch's observation into the upgrade's source history and
    return the observations before it, of every candidate of the upgrade, in
    the order their runs started. Each run is held once: the observations
    SAVED in the upgrade's population evidence that the history lacks are
    taken in first, a run held again must agree with what the history holds,
    and a run already held is not added twice."""
    if path.exists() or path.is_symlink():
        document = _load_json(path, "source history")
        if (not isinstance(document, dict) or document.get("anchor_digest") != anchor
                or not isinstance(document.get("entries"), list)):
            raise ProofStop(f"the source history {path} is not the list of observations of the upgrade from {anchor}")
    else:
        document = {"anchor_digest": anchor, "entries": []}
    held: dict[str, dict[str, Any]] = {}
    for number, item in enumerate(document["entries"], 1):
        run_id = item.get("run_id") if isinstance(item, dict) else None
        if not isinstance(run_id, str) or not run_id.strip():
            raise ProofStop(f"observation {number} of the source history {path} names no run id")
        if run_id in held:
            raise ProofStop(f"the source history {path} names the run {run_id} twice")
        held[run_id] = item
    for item in [*saved, entry]:
        run_id = item.get("run_id")
        if not isinstance(run_id, str) or not run_id.strip():
            raise ProofStop(f"an observation for the source history {path} names no run id")
        known = held.setdefault(run_id, item)
        differing = [field for field in OBSERVATION_FIELDS if known.get(field) != item.get(field)]
        if differing:
            raise ProofStop(f"the source history {path} and the population evidence disagree on the run {run_id} "
                            f"({', '.join(differing)}); report it and edit neither file")
    entries = sorted(held.values(),
                     key=lambda item: _moment(item.get("started_at"), f"the start of the run {item.get('run_id')} "
                                                                       f"in the source history {path}"))
    if entries != document["entries"]:
        document["entries"] = entries
        _write_json(path, document)
    return entries[:next(number for number, item in enumerate(entries) if item.get("run_id") == entry["run_id"])]


def _write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(value, stream, indent=2, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)


def wait_for_clock(t: datetime, *, now: Callable[[], datetime], sleep: Callable[[float], None],
                   limit: int = CLOCK_WAIT_SECONDS) -> float:
    """Wait until the local UTC clock has passed T, at most ``limit`` seconds;
    return how long. A clock further behind refuses."""
    ahead = (t - now()).total_seconds()
    if ahead > limit:
        raise ProofStop(f"the local UTC clock is {ahead:.0f} seconds behind BigQuery's T {_iso(t)}, more than "
                        f"the {limit} seconds this step waits; the number checker refuses a time its own clock "
                        "has not reached. Set this machine's clock and start the launch again")
    waited = 0.0
    while True:
        ahead = (t - now()).total_seconds()
        if ahead < 0:
            return waited
        pause = min(ahead + 0.1, 1.0)
        sleep(pause)
        waited += pause
        if waited > limit + 1:
            raise ProofStop(f"the local UTC clock did not pass BigQuery's T {_iso(t)} within {limit} seconds")


def new_steps(manifest: Any, anchor_manifest: Path) -> list[Any]:
    """The candidate's manifest steps the anchor's manifest does not have,
    by the reading of the anchor's manifest the twin proof's check shares."""
    from pmax_pack.retention import anchor_step_names

    try:
        names = anchor_step_names(anchor_manifest)
    except ValueError as exc:
        raise ProofStop(str(exc).removeprefix("retention: ")) from None
    return [step for step in manifest.steps if step.name not in names]


QUALIFIED_TABLE = re.compile(r"`[A-Za-z0-9_-]+\.[A-Za-z0-9_]+\.([A-Za-z0-9_]+)`")


def rendered_steps(manifest: Any) -> dict[str, str]:
    """Each manifest step's SQL as the runner renders it, its macros
    expanded, for a run of a fixed day on the default datasets: what a step
    reads is a table its rendered SQL names, never a word of its template."""
    from pmax_pack.config import DEFAULT_COHORT_DAYS, DEFAULT_REPORTING_WINDOW_DAYS, Datasets, Tolerances
    from pmax_pack.runner import render

    day = date(2026, 1, 31)
    config = SimpleNamespace(deployment=SimpleNamespace(project="fixture-project"), datasets=Datasets(),
                             cohort_days=list(DEFAULT_COHORT_DAYS),
                             reporting_window_days=DEFAULT_REPORTING_WINDOW_DAYS, storage="window",
                             tolerances=Tolerances())
    ctx = SimpleNamespace(as_of=day, run_id="fixture-read",
                          window_start=day - timedelta(days=DEFAULT_REPORTING_WINDOW_DAYS))
    return {step.name: render(step, config, ctx) for step in manifest.steps}


def statement_tables(sql: str, views: dict[str, frozenset[str]] | None = None) -> list[frozenset[str]]:
    """The tables each statement of a rendered script names, by table name,
    the transaction keywords left out; a view stands for the tables it reads."""
    from pmax_pack.statements import TRANSACTION_KEYWORDS, statements

    found = []
    for statement in statements(sql):
        if statement.upper() in TRANSACTION_KEYWORDS:
            continue
        tables: set[str] = set()
        for name in QUALIFIED_TABLE.findall(statement):
            tables |= (views or {}).get(name, {name})
        found.append(frozenset(tables))
    return found


def submits_script(sql: str) -> bool:
    """Whether a rendered step runs as a script: the runner submits a step's
    whole rendered SQL as one job, and BigQuery runs a job of more than one
    statement as a script, a parent job (statement type SCRIPT) with a child
    job for each statement. The split is the runner's own."""
    from pmax_pack.statements import statements

    return len(statements(sql)) > 1


def manifest_reads(manifest: Any) -> dict[str, list[frozenset[str]]]:
    """Each step's statements, each as the tables it names; a view step's
    own name and a DDL step's own table are left out of its reads."""
    rendered = rendered_steps(manifest)
    views: dict[str, frozenset[str]] = {}
    for step in manifest.steps:
        if step.kind == "view":
            views[step.name] = frozenset().union(*statement_tables(rendered[step.name], views)) - {step.name}
    reads = {}
    for step in manifest.steps:
        own = {step.name} if step.kind in ("ddl", "view") else set()
        reads[step.name] = [tables - own for tables in statement_tables(rendered[step.name], views)]
    return reads


def bill_floor(reads: list[frozenset[str]]) -> int:
    """The least a step bills on demand, one job: 10 MiB for each table a
    statement reads and 10 MiB for any statement, summed over the statements
    of a script, since a byte cap bounds the whole script. A step of one
    statement has that statement's floor."""
    return STATEMENT_MINIMUM * max(1, sum(max(1, len(tables)) for tables in reads))


def swap_reads() -> list[frozenset[str]]:
    """The tables each statement of the family E swap script names, on a
    landing table for each breakdown table and the coverage."""
    from pmax_pack import loader
    from pmax_pack.schema import BREAKDOWN_COVERAGE, BREAKDOWN_TABLES

    landing = {table: f"fixture-project.pmax_parity_scratch._pmax_landing_{table}"
               for table in (*BREAKDOWN_TABLES, BREAKDOWN_COVERAGE)}
    sql = loader.family_e_swap_sql(project="fixture-project", dataset="pmax_raw", tables=BREAKDOWN_TABLES,
                                   landing=landing, coverage_landing=landing[BREAKDOWN_COVERAGE],
                                   accounts=["1"], window_mode=True)
    return statement_tables(sql)


def step_sources(manifest: Any, reads: dict[str, list[frozenset[str]]] | None = None) -> dict[str, tuple[str, ...]]:
    """The breakdown tables each step reads: named in its rendered SQL, or
    read through a marts table a build step makes from them."""
    from pmax_pack.schema import BREAKDOWN_TABLES

    reads = reads if reads is not None else manifest_reads(manifest)
    words = {step.name: frozenset().union(*reads[step.name]) for step in manifest.steps}
    builds = {step.name[len("build_"):]: step.name for step in manifest.steps
              if step.kind == "table" and step.name.startswith("build_")}
    found: dict[str, frozenset[str]] = {}

    def sources(name: str, seen: frozenset[str]) -> frozenset[str]:
        if name in found:
            return found[name]
        direct = set(words[name]) & set(BREAKDOWN_TABLES)
        for table in words[name] & set(builds):
            builder = builds[table]
            if builder != name and builder not in seen:
                direct |= sources(builder, seen | {name})
        found[name] = frozenset(direct)
        return found[name]

    return {step.name: tuple(sorted(sources(step.name, frozenset()))) for step in manifest.steps}


def _step_of(job_id: str, base: str) -> str | None:
    """The step a job id names: pmax_<run>_<step>_<suffix>; the client's
    suffix holds no underscore, and a bare run prefix names no step."""
    if not job_id.startswith(base):
        return None
    rest = job_id[len(base):]
    return rest.rsplit("_", 1)[0] if "_" in rest else None


def judge_steps(steps: list[SimpleNamespace], jobs: list[dict[str, Any]], *, run_id: str,
                empty_sources: set[str], inventory: Callable[[str], str | None]) -> list[Judged]:
    """Put each step into its class and judge it by its class's rule.

    A script is a parent job (statement type SCRIPT) whose statements carry
    its id as their parent: the parent and every statement must have ended
    without an error. A byte cap bounds the whole script, so a script is
    judged on its total, once per script: the sum of its statements' bills,
    the parent left out so nothing counts twice. A statement the query cache
    answered bills nothing and is left out. A job outside a script is judged
    on its own bill, and a step with several scripts or jobs on the largest
    of their totals.
    The read must hold a step's statements whole before a total is
    judged: no job id twice, every statement's script in the read, a
    step whose rendered SQL is a script (``step.script``) with its script,
    and each script's billed bytes present
    and the sum of its statements' (the SCRIPT row of the job history holds
    the summary of its child jobs). A script without billed bytes leaves
    unknown whether the read holds every statement, and fails its step.
    ``inventory`` reads a DDL step's table and returns why it does not have
    the manifest's layout, or None when it does."""
    from pmax_pack.labels import label_value

    base = f"pmax_{label_value(run_id)}_"
    owned: dict[str, list[dict[str, Any]]] = {}
    for job in jobs:
        parent = job.get("parent_job_id")
        step = _step_of(job["job_id"], base) if not parent else _step_of(parent, base)
        if step is not None:
            owned.setdefault(step, []).append(job)
    judged = []
    for step in steps:
        mine = owned.get(step.name, [])
        empty = bool(step.sources) and all(source in empty_sources for source in step.sources)

        def verdict(category: str | None, measured: int | None, passed: bool, reason: str) -> Judged:
            return Judged(step.name, step.kind, step.cap, step.sources, category, measured, passed, reason,
                          getattr(step, "floor", 0))

        if not mine:
            if step.kind != "ddl":
                judged.append(verdict(None, None, False, "ran no job, and only a DDL step may"))
                continue
            problem = inventory(step.name)
            judged.append(verdict(NO_JOB, None, problem is None,
                                  "its table has the manifest's layout" if problem is None else problem))
            continue
        twice = sorted(job_id for job_id, count in Counter(job["job_id"] for job in mine).items() if count > 1)
        if twice:
            judged.append(verdict(None, None, False, f"the job history names the job {twice[0]} twice: a read "
                                  "that doubles a statement is no reading"))
            continue
        failed = [job for job in mine if job.get("state") != "DONE" or job.get("error_reason")]
        if failed:
            job = failed[0]
            what = "the script" if job.get("statement_type") == "SCRIPT" else "a statement"
            judged.append(verdict(None, None, False, f"{what} {job['job_id']} ended "
                                  f"{job.get('state')!r} with the error {job.get('error_reason')!r}"))
            continue
        parents = {job["job_id"] for job in mine if job.get("statement_type") == "SCRIPT"}
        strays = [job for job in mine if job.get("parent_job_id") and job["parent_job_id"] not in parents]
        if strays:
            judged.append(verdict(None, None, False, f"the statement {strays[0]['job_id']} names the script "
                                  f"{strays[0]['parent_job_id']}, which the job history does not hold as a "
                                  "script: the statement is no reading without it"))
            continue
        if getattr(step, "script", step.kind == "script") and not parents:
            judged.append(verdict(None, None, False, "ran no script job, so its statements cannot be told complete"))
            continue
        orphans = [parent for parent in parents
                   if not any(job.get("parent_job_id") == parent for job in mine)]
        if orphans:
            judged.append(verdict(None, None, False, f"the script {orphans[0]} has no statements in the job history"))
            continue
        unreconciled = _unreconciled_script(mine, parents)
        if unreconciled:
            judged.append(verdict(None, None, False, unreconciled))
            continue
        # One bill for each job outside a script and one total for each script.
        bills: dict[str, int] = {}
        unbilled = []
        for job in mine:
            if job["job_id"] in parents or _flag(job.get("cache_hit")):
                continue
            key = job.get("parent_job_id") or job["job_id"]
            if job.get("total_bytes_billed") is not None:
                bills[key] = bills.get(key, 0) + _count(job["total_bytes_billed"],
                                                        f"the billed bytes of {job['job_id']}")
            elif step.kind in ("ddl", "view") or job.get("statement_type") in NONBILLING_STATEMENTS:
                bills.setdefault(key, 0)
            else:
                unbilled.append(job["job_id"])
        measured = max(bills.values(), default=0)
        measured_script = any(bills[key] == measured for key in parents & bills.keys())
        if unbilled and not empty:
            judged.append(verdict(None, None, False, f"the job {unbilled[0]} ran uncached and the job history "
                                  "names no billed bytes for it; a missing reading is no zero"))
        elif measured == 0 and not unbilled:
            judged.append(verdict(BILLED_NOTHING, None, True, "its cap is not judged, unmeasured"))
        elif empty:
            judged.append(verdict(SOURCE_WITHOUT_ROWS, None, True,
                                  "keeps its provisional cap, unmeasured until a night with rows"))
        else:
            judged.append(billed_verdict(step, measured, script=measured_script))
    return judged


def _unreconciled_script(mine: list[dict[str, Any]], parents: set[str]) -> str | None:
    """Why the read cannot be told to hold every statement of a script, or
    None: the script's billed bytes, the summary of its child jobs, must be
    present and the sum of its uncached statements' (a cached one bills
    nothing, a statement with no figure counts 0). Less misses statements,
    more holds statements that are not the script's, none leaves it unknown."""
    for parent in sorted(parents):
        job = next(job for job in mine if job["job_id"] == parent)
        if job.get("total_bytes_billed") is None:
            return (f"the script {parent} names no billed bytes in the job history: whether the read holds "
                    "every statement is unknown")
        total = _count(job["total_bytes_billed"], f"the billed bytes of {parent}")
        children = sum(_count(child.get("total_bytes_billed") or 0, f"the billed bytes of {child['job_id']}")
                       for child in mine if child.get("parent_job_id") == parent and not _flag(child.get("cache_hit")))
        if children < total:
            return (f"the statements of the script {parent} in the job history bill {children}, less than the "
                    f"{total} the script billed: the read misses statements")
        if children > total:
            return (f"the statements of the script {parent} in the job history bill {children}, more than the "
                    f"{total} the script billed: the read holds statements that are not the script's")
    return None


def billed_verdict(step: SimpleNamespace, measured: int, *, script: bool | None = None) -> Judged:
    """A billed step: its cap between 2 and 20 times its bill, a script's
    total once per script. `script` says whether the bill is a script's
    total; unsaid, the step's own kind does."""
    low, high = CAP_BAND
    floor = getattr(step, "floor", 0)
    # On demand every statement bills at least 10 MiB for each table it reads,
    # so a bill at its floor (summed over a script's statements) counts
    # tables, not data: it is judged on the lower
    # bound alone. Above the floor the upper bound judges the cap against the
    # larger of the bill, the floor and UPPER_BAND_REFERENCE_MIN_BYTES, so a
    # small account cannot fail a cap of up to 2 GiB as too loose. A cap below
    # twice the bill always fails.
    at_floor = measured <= floor
    basis = max(measured, floor, UPPER_BAND_REFERENCE_MIN_BYTES)
    passed = low * measured <= step.cap and (at_floor or step.cap <= high * basis)
    if script is None:
        script = getattr(step, "script", step.kind == "script")
    what = "the script's total" if script else "its bill"
    reason = f"cap {step.cap} is {step.cap / measured:.1f} times {what} {measured}"
    if at_floor:
        reason += (f", no more than its floor of {floor} (10 MiB for each table each statement reads), "
                   f"so only the lower bound of {low} times is judged")
    elif basis > measured:
        reason += f"; the upper bound is judged against the reference bill {basis}"
    if not passed:
        reason += f", outside {low} to {high} times" if not at_floor else f", below {low} times"
    return Judged(step.name, step.kind, step.cap, step.sources, BILLED, measured, passed, reason, floor)


def judge_durations(*, started_at: datetime, finished_at: datetime,
                    jobs: list[dict[str, Any]]) -> tuple[list[str], list[str]]:
    """The winning execution, from its start to its completion, inside half
    the task timeout; each load finished, and inside the loader's timeout."""
    from pmax_pack.loader import DEFAULT_LOAD_TIMEOUT_SECONDS

    lines, failures = [], []
    seconds = (finished_at - started_at).total_seconds()
    limit = TASK_TIMEOUT_SECONDS / 2
    lines.append(f"DURATION  the winning execution took {seconds:.0f} s from its start to its completion; "
                 f"limit {limit:.0f} s (half the task timeout)")
    if seconds > limit:
        failures.append(f"the winning execution took {seconds:.0f} s, more than half the task timeout "
                        f"({limit:.0f} s)")
    loads = [job for job in jobs if job.get("job_type") == "LOAD"]
    unfinished = [job for job in loads if job.get("state") != "DONE" or job.get("error_reason")
                  or job.get("elapsed_ms") is None]
    if not loads:
        failures.append("the job history shows no load job of the run; every run loads its coverage")
    elif unfinished:
        job = unfinished[0]
        ended = "no end time" if job.get("elapsed_ms") is None else "an end time"
        failures.append(f"the load job {job.get('job_id')} did not finish with success: state "
                        f"{job.get('state')!r}, error {job.get('error_reason')!r}, {ended} in the job history; "
                        "an unfinished load is no load of zero seconds")
    else:
        longest = max(_count(job["elapsed_ms"], "a load's duration") for job in loads) / 1000
        lines.append(f"DURATION  {len(loads)} load jobs, the longest {longest:.0f} s; "
                     f"limit {DEFAULT_LOAD_TIMEOUT_SECONDS} s (the loader's timeout)")
        if longest > DEFAULT_LOAD_TIMEOUT_SECONDS:
            failures.append(f"a load job took {longest:.0f} s, more than the loader's "
                            f"{DEFAULT_LOAD_TIMEOUT_SECONDS} s")
    return lines, failures


MEMORY_GROUP = "memory group ("


def judge_memory(rows: Any) -> tuple[list[str], list[str]]:
    """The larger of the extract and load stage peaks inside the budget. A
    peak above the budget fails from any source. A figure that is not the
    container's memory group sees less than the group does, so one inside the
    budget proves nothing of it: the measured proof is then the stress test
    in its container."""
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise ProofStop("the stage read is not a list of rows")
    by_stage = {row.get("stage"): row for row in rows}
    lines, failures, peaks = [], [], {}
    for stage in ("extract", "load"):
        row = by_stage.get(stage)
        if row is None or row.get("status") != "SUCCESS":
            failures.append(f"the run's {stage} stage has no SUCCESS record")
            continue
        try:
            memory = json.loads(row.get("detail") or "{}").get("memory")
        except (json.JSONDecodeError, AttributeError):
            memory = None
        if not isinstance(memory, dict) or not isinstance(memory.get("source"), str):
            failures.append(f"the run's {stage} stage recorded no memory peak")
            continue
        peaks[stage] = (_count(memory.get("peak_bytes"), f"the {stage} memory peak"), memory["source"])
        lines.append(f"MEMORY  {stage}: {peaks[stage][0]} bytes, from {peaks[stage][1]}")
    if failures:
        return lines, failures
    largest = max(peak for peak, _ in peaks.values())
    grouped = all(source.startswith(MEMORY_GROUP) for _, source in peaks.values())
    over = [stage for stage, (peak, _) in peaks.items() if peak > MEMORY_BUDGET_BYTES]
    if over:
        failures += [f"the {stage} stage's memory group peak is above the budget of {MEMORY_BUDGET_BYTES} bytes"
                     if peaks[stage][1].startswith(MEMORY_GROUP) else
                     f"the {stage} stage's peak of {peaks[stage][0]} bytes from {peaks[stage][1]}, which sees less "
                     f"than the memory group, is above the budget of {MEMORY_BUDGET_BYTES} bytes"
                     for stage in over]
    elif grouped:
        lines.append(f"MEMORY  the larger peak {largest} bytes is inside the budget of {MEMORY_BUDGET_BYTES} bytes")
    else:
        lines.append(f"MEMORY  the larger peak {largest} bytes is inside the budget of {MEMORY_BUDGET_BYTES} bytes "
                     "on a figure that is not the container's memory group and sees less than it: a lower bound "
                     "of the run's memory, not its measure; the measured proof is "
                     "scripts/stress_breakdown_extract.py run in its Linux container")
    return lines, failures


def _bq_read(project: str, location: str, env: str, run_label: str, stage: str, sql: str, *params: str,
             max_rows: int = MAX_ROWS, cap: int | None = None) -> list[str]:
    """A read as the operator, with impersonation off, under the phase's
    labels: a read of the job history under JOBS_READ_CAP, any other under
    POPULATION_READ_CAP unless ``cap`` says otherwise."""
    if cap is None:
        cap = JOBS_READ_CAP if reads_job_history(sql) else POPULATION_READ_CAP
    return [*AS_OPERATOR, "bq", "--headless=true",
            f"--project_id={project}", f"--location={location}",
            "--format=json", "query", "--use_legacy_sql=false", f"--max_rows={max_rows}",
            f"--maximum_bytes_billed={cap}", "--label=app:pmax", f"--label=env:{env}",
            f"--label=run_id:{run_label}", f"--label=stage:{stage}",
            *(f"--parameter={param}" for param in params), sql]


def _bq_query(config: Any, day: date, sql: str, *params: str, max_rows: int = MAX_ROWS) -> list[str]:
    from pmax_pack.labels import label_value

    return _bq_read(config.deployment.project, config.deployment.bigquery_location, config.env,
                    label_value("ladder-75-" + day.isoformat()), POPULATION_LABEL_STAGE, sql, *params,
                    max_rows=max_rows)


def _bq_show(location: str, ref: str) -> list[str]:
    project, dataset, table = ref.split(".")
    return [*AS_OPERATOR, "bq", "--headless=true",
            f"--project_id={project}", f"--location={location}", "--format=json",
            "show", f"{project}:{dataset}.{table}"]


def bash_words(command: list[str]) -> str:
    """The command as bash words, as the ladder's print_command shows one: an
    argument with a single quote in it in $'...' form, which
    scripts/lint_plan_commands.py reads back."""
    words = []
    for arg in command:
        if re.fullmatch(r"[A-Za-z0-9_@%+=:,./-]+", arg):
            words.append(arg)
        elif "'" not in arg and "\\" not in arg and "\n" not in arg:
            words.append(f"'{arg}'")
        else:
            escaped = arg.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n")
            words.append(f"$'{escaped}'")
    return " ".join(words)


def run_command(command: list[str]) -> str:
    """Run one read and return what it printed; a failure stops the step."""
    result = subprocess.run(command, capture_output=True, text=True, stdin=subprocess.DEVNULL, check=False)
    if result.returncode != 0:
        shown = shlex.join(command[len(AS_OPERATOR):len(AS_OPERATOR) + 3])
        answer = " ".join(f"{result.stdout} {result.stderr}".split())
        if command and reads_job_history(command[-1]) and (reason := job_history_refusal(answer)) is not None:
            raise ProofStop(f"{shown} ... {reason} (exit {result.returncode})")
        raise ProofStop(f"{shown} ... failed (exit {result.returncode}): "
                        f"{result.stderr.strip()[-400:]}")
    return result.stdout


def _read_rows(output: str, what: str) -> list[dict[str, Any]]:
    try:
        rows = json.loads(output) if output.strip() else []
    except json.JSONDecodeError:
        raise ProofStop(f"the {what} read is not JSON") from None
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise ProofStop(f"the {what} read is not a list of rows")
    if len(rows) >= MAX_ROWS:
        raise ProofStop(f"the {what} read reached --max_rows={MAX_ROWS} and may be cut")
    return rows


def _reader(plan: bool, run: Callable[[list[str]], str]) -> Callable[[list[str]], str]:
    """A read that a plan prints and a launch runs."""
    def read(command: list[str]) -> str:
        if plan:
            print("PLAN  " + bash_words(command), flush=True)
            return ""
        return run(command)
    return read


def _new_step_caps(manifest: Any, anchor_manifest: Path) -> list[SimpleNamespace]:
    """The candidate's new steps, each with its sources, its cap, the
    floor of its bill (summed over a script's statements) and whether its
    rendered SQL runs as a script, read from the SQL and never from the
    manifest's kind."""
    from pmax_pack.ledger import DEFAULT_MAXIMUM_BYTES_BILLED

    reads = manifest_reads(manifest)
    sources = step_sources(manifest, reads)
    rendered = rendered_steps(manifest)
    return [SimpleNamespace(name=step.name, kind=step.kind, sources=sources[step.name],
                            cap=step.maximum_bytes_billed or DEFAULT_MAXIMUM_BYTES_BILLED,
                            floor=bill_floor(reads[step.name]), script=submits_script(rendered[step.name]))
            for step in new_steps(manifest, anchor_manifest)]


def swap_step() -> SimpleNamespace:
    """The family E swap as a step: its own cap, the one its submission and
    its dry run use, and the floor of its total, the sum of its statements'."""
    from pmax_pack.loader import FAMILY_E_SWAP_MAXIMUM_BYTES_BILLED, SWAP_FAMILY_E
    from pmax_pack.schema import BREAKDOWN_TABLES

    return SimpleNamespace(name=SWAP_FAMILY_E, kind="script", sources=tuple(BREAKDOWN_TABLES),
                           cap=FAMILY_E_SWAP_MAXIMUM_BYTES_BILLED, floor=bill_floor(swap_reads()),
                           script=True)


def _layout_inventory(layouts: dict[str, tuple[str, Any]], read: Callable[[list[str]], str], location: str,
                      unknown: str) -> Callable[[str], str | None]:
    """The inventory judge_steps takes: a DDL step's table read with bq show."""
    def inventory(name: str) -> str | None:
        if name not in layouts:
            return unknown
        ref, expected = layouts[name]
        try:
            shown = read(_bq_show(location, ref))
        except ProofStop as exc:
            return f"bq show did not describe {ref}: {exc}"
        return _layout_problem(shown, expected, ref)
    return inventory


EXECUTION_TIMES_FORMAT = "value(status.startTime,status.completionTime)"


def execution_times_command(project: str, region: str, execution: str) -> list[str]:
    """The start and the completion of one execution of the job, as Cloud Run
    recorded them: the whole execution, its preparation before the first
    ledger row included."""
    return [*AS_OPERATOR, "gcloud", "run", "jobs", "executions", "describe", execution, f"--project={project}",
            f"--region={region}", f"--format={EXECUTION_TIMES_FORMAT}", "--quiet"]


def execution_times(output: str, execution: str) -> tuple[datetime, datetime]:
    """The start and the completion an execution describe printed."""
    fields = output.split()
    if len(fields) != 2:
        raise ProofStop(f"the execution {execution} names no start and completion time: {output.strip()!r}")
    started, completed = (_moment(field, f"the execution {execution}'s time") for field in fields)
    if completed < started:
        raise ProofStop(f"the execution {execution} completed at {_iso(completed)}, before its start {_iso(started)}")
    return started, completed


def published_tables() -> tuple[str, ...]:
    """The published tables, by the release's named reporting list."""
    from rollback_release import reporting_ddl_steps

    return tuple(reporting_ddl_steps())


# The fields of phase 70's run record, for the run that published.
PUBLISHED_FIELDS = ("run_id", "report_uri", "status", "credential_fingerprint", "image_digest", "mode", "started_at",
                    "finished_at")


def published_run(config: Any, *, day: date, image: str, fingerprint: str, records: Path, drill: Drill, plan: bool,
                  published: Path | None, read: Callable[[list[str]], str],
                  say: Callable[[str], None]) -> dict[str, Any] | None:
    """Phase 75, on every route: the winner of the drill is the run whose rows
    the live tables hold. Its ledger row and its report pass their checks, and
    its record is what the signed review names. ``published`` receives the
    sha256 of the record, which phases 85 and 95 of the launch ask for.
    Returns the winner, or None in plan mode."""
    project, ops = config.deployment.project, config.datasets.ops
    record_path = records / f"published-run-evidence-{image_key(image)}.json"
    winner_read = _bq_query(config, day, winner_sql(project, ops), f"phase_started_at:TIMESTAMP:{drill.phase_started_at}",
                            f"owner_run_id::{drill.owner_run_id}", f"contender_run_id::{drill.contender_run_id}",
                            max_rows=3)
    if plan:
        read(winner_read)
        say(f"require exactly one SUCCESS of {drill.owner_run_id} and {drill.contender_run_id}: a run of "
            f"{image}, the pinned credential, publish SUCCESS, as_of {day.isoformat()}")
        read([*AS_OPERATOR, "gcloud", "storage", "cat",
              "gs://<the winner's report_uri>", f"--project={project}", "--quiet"])
        say("require the winner's report to be a PASS report of that run with 0 hard failures")
        say(f"write that run to {record_path}, the run the signed review names")
        return None
    if not fingerprint:
        raise ProofStop("the pinned credential fingerprint is not set")
    winner = find_winner(_read_rows(read(winner_read), "drill ledger"), drill)
    check_winner(winner, image=image, fingerprint=fingerprint, day=day)
    run_id = winner["run_id"]
    report = read([*AS_OPERATOR, "gcloud", "storage", "cat",
                   winner["report_uri"], f"--project={project}", "--quiet"])
    check_report(report, run_id=run_id, day=day)
    for field, what in (("started_at", "the winner's start"), ("finished_at", "the winner's exit")):
        winner[field] = _iso(_moment(winner.get(field), what))
    say(f"WINNER  {run_id} (execution {winner['execution']}): SUCCESS of {image}, the pinned credential, "
        f"publish SUCCESS, a PASS report, as_of {day.isoformat()}")
    _write_json(record_path, {field: winner[field] for field in PUBLISHED_FIELDS})
    if published is not None:
        published.write_text(file_sha256(record_path) + "\n", encoding="utf-8")
    return winner


def after_lease_drill(config: Any, *, day: date, image: str, fingerprint: str, records: Path, drill: Drill,
                      anchor_manifest: Path | None, checker: Path, config_path: str, plan: bool, generation: str,
                      anchor: str = "", region: str = "", exports: Path | None = None,
                      published: Path | None = None,
                      run: Callable[[list[str]], str] = run_command,
                      check: Callable[[list[str]], int] | None = None,
                      now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
                      sleep: Callable[[float], None] = time.sleep, manifest: Any = None) -> dict[str, Any] | None:
    """Phase 75's proof of the population run, in the order of the ladder.
    Returns what it exports to the later phases, or None in plan mode."""
    import pmax_pack
    from pmax_pack.loader import SWAP_FAMILY_E
    from pmax_pack.labels import label_value
    from pmax_pack.runner import load_manifest
    from pmax_pack.schema import BREAKDOWN_TABLES

    project = config.deployment.project
    location = config.deployment.bigquery_location
    region = region or config.deployment.region
    raw, ops, reporting = config.datasets.raw, config.datasets.ops, config.datasets.reporting
    tables = published_tables()
    evidence_path = records / f"population-evidence-{image_key(image)}.json"
    history_path = source_history_path(records, anchor or "<anchor digest>")
    block: list[str] = []
    heading = "PLAN" if plan else "PROOF"

    def say(line: str) -> None:
        block.append(line)
        print(f"{heading}  POPULATION  {line}", flush=True)

    read = _reader(plan, run)

    if not plan:
        check_generation(generation)
        if anchor_manifest is None:
            raise ProofStop("an upgrade names its anchor checkout, whose manifest tells the new steps")
        if not anchor or any(character.isspace() for character in anchor):
            raise ProofStop("the anchor digest is not set; phase 00 of an upgrade reads it from rollback-anchor.txt, "
                            "and the source history of the upgrade is kept under it")
    winner = published_run(config, day=day, image=image, fingerprint=fingerprint, records=records, drill=drill,
                           plan=plan, published=published, read=read, say=say)
    if winner is None:
        read(_bq_query(config, day, clock_sql(), max_rows=2))
        read(_bq_query(config, day, coverage_sql(project, raw), "run_id::<winner run id>",
                       "window_start:DATE:<window_start>", "window_end:DATE:<window_end>"))
        read(_bq_query(config, day, asset_links_sql(project, raw), "run_id::<winner run id>",
                       f"as_of:DATE:{day.isoformat()}", max_rows=2))
        read(_bq_query(config, day, table_rows_sql(project, reporting, tables), max_rows=len(tables) + 1))
        say(f"require the winner's fetch window to be {day.isoformat()} and the {config.reporting_window_days} "
            "days before it; refuse a table, account or day of the window without coverage")
        say(f"write the observation to {history_path} once per run id, with every saved entry of the "
            f"upgrade's population evidence it lacks, then append the entry to {evidence_path}; the source "
            f"check against {records / CHARACTERIZATION_LIST}, the upgrade's earlier observations and "
            f"{records / SOURCE_FINDINGS}")
        say(f"wait until the local UTC clock has passed T, at most {CLOCK_WAIT_SECONDS} seconds")
        print("PLAN  " + bash_words(_checker_command(checker, config_path, location, day,
                                                     "<T>", "<winner run id>")), flush=True)
        read(_bq_query(config, day, population_jobs_sql(project, location), "started_at:TIMESTAMP:<started_at>",
                       "t:TIMESTAMP:<T>", "job_prefix::pmax_<winner run id>_", "run_label::<winner run id>"))
        read(_bq_query(config, day, stages_sql(project, ops), "run_id::<winner run id>",
                       "started_at:TIMESTAMP:<started_at>", max_rows=3))
        read(execution_times_command(project, region, "<the winner's execution>"))
        say(f"judge each new step and {SWAP_FAMILY_E}: cap {CAP_BAND[0]} to {CAP_BAND[1]} times its bill, "
            "a script's total once per script, or its class's rule; a DDL step that ran no job is read "
            "with bq show")
        say(f"durations: the winning execution from its start to its completion inside "
            f"{TASK_TIMEOUT_SECONDS // 2} s, each load finished and inside the loader's timeout; "
            f"memory: the larger stage peak inside {MEMORY_BUDGET_BYTES} bytes")
        say("export POPULATION_RUN_ID, POPULATION_T and POPULATION_TABLE_ROWS to the later phases")
        return None

    manifest = manifest or load_manifest(Path(pmax_pack.__file__).parent / "manifest.yaml")

    run_id = winner["run_id"]
    finished_at = _moment(winner["finished_at"], "the winner's exit")
    started_at = _moment(winner["started_at"], "the winner's start")

    [clock] = _read_rows(read(_bq_query(config, day, clock_sql(), max_rows=2)), "clock") or [{}]
    t = _moment(clock.get("t"), "BigQuery's time")
    if t < finished_at:
        raise ProofStop(f"BigQuery's time {_iso(t)} is before the winner's exit {_iso(finished_at)}")
    try:
        start, end = date.fromisoformat(winner["window_start"]), date.fromisoformat(winner["window_end"])
    except (KeyError, TypeError, ValueError):
        raise ProofStop("the winner's row names no fetch window") from None
    check_window(start, end, day=day, reporting_window_days=config.reporting_window_days)
    accounts = [account for account in str(winner.get("accounts") or "").split(",") if account]
    if not accounts:
        raise ProofStop("the winner's row names no resolved account")
    coverage = _read_rows(read(_bq_query(config, day, coverage_sql(project, raw), f"run_id::{run_id}",
                                    f"window_start:DATE:{start}", f"window_end:DATE:{end}")), "coverage")
    counts = coverage_counts(coverage, tables=BREAKDOWN_TABLES, accounts=accounts, start=start, end=end)
    [links] = _read_rows(read(_bq_query(config, day, asset_links_sql(project, raw), f"run_id::{run_id}",
                                   f"as_of:DATE:{day.isoformat()}", max_rows=2)), "asset link") or [{}]
    collected = _count(links.get("collected"), "the asset link rows with a policy summary")
    table_rows = {row.get("table_name"): _count(row.get("row_count"), f"the rows of {row.get('table_name')}")
                  for row in _read_rows(read(_bq_query(config, day, table_rows_sql(project, reporting, tables),
                                                  max_rows=len(tables) + 1)), "table count")}
    if sorted(table_rows) != sorted(tables):
        raise ProofStop(f"the table count read names {sorted(table_rows)}, not the {len(tables)} published tables")
    say(f"T  {_iso(t)}, after the winner's exit {_iso(finished_at)}")
    totals = {table: sum(sum(days.values()) for days in counts[table].values()) for table in BREAKDOWN_TABLES}
    say("COVERAGE  every table, account and day of " + f"{start} to {end}: "
        + ", ".join(f"{table} {totals[table]}" for table in BREAKDOWN_TABLES))

    entry = {"run_day": day.isoformat(), "run_id": run_id, "execution": winner["execution"],
             "generation": generation, "started_at": _iso(started_at),
             "as_of": winner["as_of"], "report_uri": winner["report_uri"], "rows": counts,
             "asset_links_with_policy_summary": collected, "t": _iso(t), "table_rows": table_rows,
             "recorded_at": _iso(datetime.now(timezone.utc)), "anchor_digest": anchor}
    # The observation and the entry below record a run that succeeded and
    # published, written before this launch's source check, number check and
    # caps. A launch that one of them ends keeps both: later launches read
    # them as the observation of a successful run, never as a passed launch.
    # The observation comes first, so a launch cut between the two writes
    # keeps it; one cut before it left an entry the next launch takes in.
    observed = append_source_history(history_path, anchor=anchor, entry={
        "run_day": day.isoformat(), "run_id": run_id, "image_digest": image, "generation": generation,
        "started_at": entry["started_at"], "rows": counts, "recorded_at": entry["recorded_at"]},
        saved=population_observations(records, anchor))
    say(f"HISTORY  observation {len(observed) + 1} of the upgrade from {anchor} in {history_path}, with every "
        "saved entry of the upgrade's population evidence")
    earlier = append_evidence(evidence_path, image=image, entry=entry)
    say(f"EVIDENCE  entry {len(earlier) + 1} appended to {evidence_path}: the winner's successful run, "
        "recorded before this launch's source check, number check and caps, and kept when one of them ends "
        f"the launch; {collected} asset link rows with a policy summary")

    lapses = source_lapses(counts, start=start, end=end,
                           characterization=read_characterization(records / CHARACTERIZATION_LIST),
                           earlier=observed, findings=read_findings(records / SOURCE_FINDINGS))
    if lapses:
        for lapse in lapses:
            say(f"SOURCE  {lapse}")
        raise ProofStop(
            f"{len(lapses)} source, account and day returned rows once and none now; this ends the launch for "
            f"the operator's review. He reads each source for that account and day and writes his finding into "
            f"{records / SOURCE_FINDINGS} as {{\"<source>\": {{\"<account id>\": {{\"<YYYY-MM-DD>\": "
            f"{{\"rows\": <rows read>, \"finding\": \"<text>\", \"run_id\": \"{run_id}\"}}}}}}}}; the next launch "
            "takes it as the reference, until a later launch counts rows there again")
    say("SOURCE  every source, account and day that counted rows before counts rows now")

    waited = wait_for_clock(t, now=now, sleep=sleep)
    say(f"CLOCK  the local clock passed T after {waited:.0f} s of waiting")

    command = _checker_command(checker, config_path, location, day, _iso(t), run_id)
    print("RUN  " + bash_words(command), flush=True)
    code = (check or _run_checker)(command)
    if code != 0:
        raise ProofStop(f"the live number check of the fourteen tables failed (exit {code})")
    say(f"CHECK  the live {len(tables)} tables pass the number checker at --raw-as-of {_iso(t)} "
        f"with --expect-run-id {run_id}")

    jobs = _read_rows(read(_bq_query(config, day, population_jobs_sql(project, location),
                                f"started_at:TIMESTAMP:{_iso(started_at)}", f"t:TIMESTAMP:{_iso(t)}",
                                f"job_prefix::pmax_{label_value(run_id)}_", f"run_label::{label_value(run_id)}")),
                 "job history")
    steps = [*_new_step_caps(manifest, anchor_manifest), swap_step()]
    inventory = _layout_inventory(_ddl_layouts(manifest, config, day), read, location,
                                  "it is no table this release adds, so no inventory read stands for it")
    empty = {table for table, rows in totals.items() if rows == 0}
    judged = judge_steps(steps, jobs, run_id=run_id, empty_sources=empty, inventory=inventory)
    for item in judged:
        say(f"CAP  {item.step}: {item.category or 'no class'}, "
            f"{'passes' if item.passed else 'FAILS'}: {item.reason}")
    stage_rows = _read_rows(read(_bq_query(config, day, stages_sql(project, ops), f"run_id::{run_id}",
                                      f"started_at:TIMESTAMP:{_iso(started_at)}", max_rows=3)), "stage")
    execution_start, execution_end = execution_times(
        read(execution_times_command(project, region, winner["execution"])), winner["execution"])
    # The execution holds the run's preparation before its first ledger row;
    # the earlier start and the later end of the two stand against a skew of
    # the two clocks.
    duration_lines, duration_failures = judge_durations(started_at=min(execution_start, started_at),
                                                        finished_at=max(execution_end, finished_at), jobs=jobs)
    memory_lines, memory_failures = judge_memory(stage_rows)
    for line in duration_lines + memory_lines:
        say(line)
    failures = [f"{item.step}: {item.reason}" for item in judged if not item.passed]
    failures += duration_failures + memory_failures
    if failures:
        raise ProofStop("the caps, timings or memory of the population run do not pass: " + "; ".join(failures)
                        + ". A cap outside its band is set again in a replacement candidate; a job history read that "
                        "misses, doubles or contradicts a statement is read again by launching again")

    exported = {"POPULATION_RUN_ID": run_id, "POPULATION_T": _iso(t),
                "POPULATION_TABLE_ROWS": json.dumps(table_rows, sort_keys=True, separators=(",", ":"))}
    if exports is not None:
        exports.write_text("".join(value + "\n" for value in exported.values()), encoding="utf-8")
    say(f"EXPORT  POPULATION_RUN_ID={run_id} POPULATION_T={_iso(t)} "
        f"POPULATION_TABLE_ROWS={exported['POPULATION_TABLE_ROWS']}")
    return exported


def _checker_command(checker: Path, config_path: str, location: str, day: date, t: str, run_id: str,
                     *, twin: bool = False) -> list[str]:
    return [*AS_OPERATOR, "uv", "run", "python", str(checker),
            "--config", config_path, *(["--twin"] if twin else []), "--location", location,
            "--as-of", day.isoformat(), "--raw-as-of", t, "--expect-run-id", run_id]


def _run_checker(command: list[str]) -> int:
    return subprocess.run(command, stdin=subprocess.DEVNULL, check=False).returncode


def _ddl_layouts(manifest: Any, config: Any, day: date) -> dict[str, tuple[str, Any]]:
    """The ref and the manifest's layout of each table this release adds, as
    phase 68 checks them."""
    import create_added_tables
    from pmax_pack.runner import render

    ctx = SimpleNamespace(as_of=day, window_start=day - timedelta(days=config.reporting_window_days),
                          run_id="population-check")
    try:
        items = create_added_tables.checked_schema(manifest, config, ctx, render)
    except SystemExit as exc:
        raise ProofStop(str(exc)) from None
    return {item.step.name: (item.ref, item.layout) for item in items}


def _layout_problem(output: str, expected: Any, ref: str) -> str | None:
    """Why the table bq show described lacks the manifest's layout, or None."""
    import create_added_tables
    from google.cloud import bigquery

    try:
        table = bigquery.Table.from_api_repr(json.loads(output))
    except (json.JSONDecodeError, KeyError, TypeError, ValueError):
        return f"bq show gave no table for {ref}"
    live = create_added_tables.live_layout(table)
    return None if live == expected else f"{ref} exists with another layout than the manifest's"


# Phase 88: the twin proof.
#
# The diff ignores run ids, which is why each snapshot is checked for its own
# run first; without the eight names it would compare every table either side
# holds and report the six the anchor does not write as missing. Each step
# writes its result into the rehearsal record under "proof" before it goes on
# or stops, and src/pmax_pack/retention.py check_release_proof reads the whole
# object.

TWIN_STAGE = "ladder-88"
SNAPSHOT_FILE = "snapshot.duckdb"


class Twin(NamedTuple):
    """Where phase 88's reads go and the labels they carry, from its shell."""

    project: str
    location: str
    env: str
    run_label: str


def _twin_read(twin: Twin, sql: str, *params: str, max_rows: int = MAX_ROWS) -> list[str]:
    return _bq_read(twin.project, twin.location, twin.env, twin.run_label, TWIN_STAGE, sql, *params,
                    max_rows=max_rows)


def anchor_tables() -> tuple[str, ...]:
    """The published tables the anchor writes: the eight the diff compares."""
    from rollback_release import ANCHOR_REPORTING_DDL

    return tuple(ANCHOR_REPORTING_DDL)


def check_population_exports(path: Path, *, image: str, day: date, run_id: str, t: str,
                             table_rows: str) -> dict[str, Any]:
    """The last entry of the population evidence, when it is the run phase 75
    of this launch exported: its run day, run id, T and table counts."""
    if not (run_id and t and table_rows):
        raise ProofStop("POPULATION_RUN_ID, POPULATION_T and POPULATION_TABLE_ROWS are not all set; phase 75 of "
                        "this launch exports them, and phase 88 takes them from no record")
    try:
        counts = json.loads(table_rows)
    except json.JSONDecodeError:
        raise ProofStop("POPULATION_TABLE_ROWS is not a JSON object of table counts") from None
    last = _evidence_entries(path, image, f"the population evidence {path} is missing")[-1]
    if not isinstance(last, dict):
        raise ProofStop(f"the last entry of {path} is not an entry")
    for field, ours in (("run_day", day.isoformat()), ("run_id", run_id), ("t", t), ("table_rows", counts)):
        if last.get(field) != ours:
            raise ProofStop(f"the last entry of {path} names the {field} {last.get(field)!r}, not this launch's "
                            f"{ours!r}: phase 75 of this launch did not write it")
    return last


def _twin_diff_command(twin_diff: Path, *args: str) -> list[str]:
    return [*AS_OPERATOR, "uv", "run", "python", str(twin_diff), *args]


def snapshot_command(twin_diff: Path, config_path: str, out: Path, tables: tuple[str, ...]) -> list[str]:
    """A snapshot of the twin's published tables, named one by one."""
    return _twin_diff_command(twin_diff, "snapshot", "--config", config_path, "--twin", "--out", str(out),
                              "--tables", *tables)


def diff_command(twin_diff: Path, a: Path, b: Path, tables: tuple[str, ...]) -> list[str]:
    """The diff of two snapshots on these tables only, with no expectation file."""
    return _twin_diff_command(twin_diff, "diff", str(a), str(b), "--tables", *tables)


def file_sha256(path: Path) -> str:
    import hashlib

    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def snapshot_run_ids(path: Path, tables: tuple[str, ...]) -> dict[str, list[str | None]]:
    """The run ids each table of a snapshot holds (none for an empty table)."""
    import duckdb

    found: dict[str, list[str | None]] = {}
    try:
        with duckdb.connect(str(path), read_only=True) as con:
            columns: dict[str, set[str]] = {}
            for table, column in con.execute("SELECT table_name, column_name FROM duckdb_columns() "
                                             "WHERE schema_name = 'main'").fetchall():
                columns.setdefault(table, set()).add(column)
            for table in tables:
                if table not in columns:
                    raise ProofStop(f"the snapshot {path} holds no table {table}")
                if "run_id" not in columns[table]:
                    raise ProofStop(f"the snapshot's {table} has no run_id column")
                quoted = '"' + table.replace('"', '""') + '"'
                ids = [row[0] for row in con.execute(f"SELECT DISTINCT run_id FROM {quoted}").fetchall()]
                found[table] = sorted(ids, key=lambda value: (value is None, str(value)))
    except duckdb.Error as exc:
        raise ProofStop(f"the snapshot {path} cannot be read: {exc}") from None
    return found


def check_run_ids(found: dict[str, list[str | None]], run_id: str, what: str) -> list[str]:
    """Every table of the snapshot is of this one run; an empty table holds none."""
    other = {table: ids for table, ids in found.items() if any(value != run_id for value in ids)}
    if other:
        shown = "; ".join(f"{table} ({', '.join(str(value) for value in ids)})" for table, ids in other.items())
        raise ProofStop(f"{what} holds tables of another run than {run_id}: {shown}")
    return sorted(table for table, ids in found.items() if not ids)


def update_proof(record: Path, values: dict[str, Any]) -> dict[str, Any]:
    """Merge ``values`` into the rehearsal record's proof object."""
    document = _load_json(record, "rehearsal record")
    if not isinstance(document, dict):
        raise ProofStop(f"the rehearsal record {record} is not an object")
    proof = document.get("proof") if isinstance(document.get("proof"), dict) else {}
    proof.update(values)
    document["proof"] = proof
    _write_json(record, document)
    return proof


def judge_twin_caps(twin_judged: list[Judged], population_judged: list[Judged]) -> list[Judged]:
    """The twin rebuild's steps, each billed one judged on the larger of its
    two readings: the population run's and the twin rebuild's. A step that
    failed, ran no job or reads only sources without rows keeps the twin's
    own verdict by its class's rule. The population run's reread must be
    whole: a step it lacks, or one it failed before any class (a job missing,
    failed, doubled or without its script), fails the twin's step rather
    than drop out of the comparison."""
    reread = {item.step: item for item in population_judged}
    population = {item.step: item.measured for item in population_judged if item.category == BILLED}
    judged = []
    for item in twin_judged:
        other = population.get(item.step)
        mine = reread.get(item.step)
        if item.passed and (mine is None or mine.category is None):
            why = "it names no verdict for the step" if mine is None else mine.reason
            judged.append(item._replace(category=None, measured=None, passed=False,
                                        reason=f"the population run's reread in the job history is incomplete: "
                                               f"{why}"))
        elif item.category in (BILLED, BILLED_NOTHING) and (item.measured or other):
            step = SimpleNamespace(name=item.step, kind=item.kind, cap=item.cap, sources=item.sources,
                                   floor=item.floor)
            judged.append(billed_verdict(step, max(item.measured or 0, other or 0)))
        else:
            judged.append(item)
    return judged


def after_candidate_rebuild(config: Any, *, twin: Twin, day: date, image: str, records: Path, record: Path,
                            population_run_id: str, population_t: str, population_rows: str,
                            candidate_run_id: str, started_at: str, anchor_manifest: Path | None,
                            checker: Path, twin_diff: Path, config_path: str, work: Path, plan: bool,
                            run: Callable[[list[str]], str] = run_command,
                            check: Callable[[list[str]], int] | None = None,
                            manifest: Any = None) -> dict[str, Any] | None:
    """Phase 88's proof after the candidate's twin rebuild, in the ladder's
    order. Returns the proof object, or None in plan mode."""
    from pmax_pack.labels import label_value

    tables = published_tables()
    evidence_path = records / f"population-evidence-{image_key(image)}.json"
    out = work / "release-proof-88" / "candidate"
    heading = "PLAN" if plan else "PROOF"

    def say(line: str) -> None:
        print(f"{heading}  TWIN  {line}", flush=True)

    read = _reader(plan, run)

    shown_run = "<the candidate rebuild's run id>" if plan else candidate_run_id
    shown_t = "<POPULATION_T>" if plan else population_t
    snapshot = snapshot_command(twin_diff, config_path, out, tables)
    checker_run = _checker_command(checker, config_path, twin.location, day, shown_t, shown_run, twin=True)
    clock = _twin_read(twin, clock_sql(), max_rows=2)
    if plan:
        say(f"require the last entry of {evidence_path} to be POPULATION_RUN_ID, POPULATION_T and "
            f"POPULATION_TABLE_ROWS of this launch, of the run day {day.isoformat()}")
        print("PLAN  " + bash_words(snapshot), flush=True)
        say(f"require every one of the {len(tables)} twin tables to be of the candidate rebuild's run")
        print("PLAN  " + bash_words(checker_run), flush=True)
        read(clock)
        for label, start, end in (("<POPULATION_RUN_ID>", "<POPULATION_T minus the task timeout>", shown_t),
                                  ("<the candidate rebuild's run id>", "<the candidate rebuild's start>", "<now>")):
            read(_twin_read(twin, population_jobs_sql(twin.project, twin.location), f"started_at:TIMESTAMP:{start}",
                            f"t:TIMESTAMP:{end}", f"job_prefix::pmax_{label}_", f"run_label::{label}"))
        say(f"judge each new step of the twin rebuild: a billed step on the larger of its two readings, cap "
            f"{CAP_BAND[0]} to {CAP_BAND[1]} times its bill, a script's total once per script; a DDL step that "
            "ran no job is read in the twin with bq show")
        say(f"write the proof into {record}")
        return None

    import pmax_pack
    from pmax_pack.runner import load_manifest
    from pmax_pack.schema import BREAKDOWN_TABLES

    entry = check_population_exports(evidence_path, image=image, day=day, run_id=population_run_id,
                                     t=population_t, table_rows=population_rows)
    say(f"POPULATION  {population_run_id} at T {population_t}, the last entry of {evidence_path}")
    update_proof(record, {"image_digest": image, "run_day": day.isoformat(),
                          "population_run_id": population_run_id, "population_t": population_t,
                          "candidate_rebuild_run_id": candidate_run_id})

    print("RUN  " + bash_words(snapshot), flush=True)
    run(snapshot)
    snapshot_file = out / SNAPSHOT_FILE
    if not snapshot_file.is_file():
        raise ProofStop(f"the snapshot of the candidate's twin tables wrote no {snapshot_file}")
    update_proof(record, {"candidate_snapshot": {"path": str(snapshot_file), "sha256": file_sha256(snapshot_file),
                                                 "tables": list(tables)}})
    empty = check_run_ids(snapshot_run_ids(snapshot_file, tables), candidate_run_id,
                          "the snapshot of the candidate's twin tables")
    say(f"SNAPSHOT  {len(tables)} twin tables of {candidate_run_id}"
        + (f"; empty: {', '.join(empty)}" if empty else ""))

    print("RUN  " + bash_words(checker_run), flush=True)
    code = (check or _run_checker)(checker_run)
    update_proof(record, {"checker": {"passed": code == 0, "tables": list(tables), "exit": code}})
    if code != 0:
        raise ProofStop(f"the number check of the twin's {len(tables)} tables failed (exit {code})")
    say(f"CHECK  the twin's {len(tables)} tables pass the number checker at --raw-as-of {population_t} "
        f"with --expect-run-id {candidate_run_id}")

    if anchor_manifest is None:
        raise ProofStop("an upgrade names its anchor checkout, whose manifest tells the new steps")
    manifest = manifest or load_manifest(Path(pmax_pack.__file__).parent / "manifest.yaml")
    [now] = _read_rows(read(clock), "clock") or [{}]
    end = _moment(now.get("t"), "BigQuery's time")
    t = _moment(population_t, "the population run's T")

    def jobs(run_id: str, start: datetime, until: datetime) -> list[dict[str, Any]]:
        label = label_value(run_id)
        return _read_rows(read(_twin_read(twin, population_jobs_sql(twin.project, twin.location),
                                          f"started_at:TIMESTAMP:{_iso(start)}", f"t:TIMESTAMP:{_iso(until)}",
                                          f"job_prefix::pmax_{label}_", f"run_label::{label}")), "job history")

    steps = _new_step_caps(manifest, anchor_manifest)
    rows = entry.get("rows") if isinstance(entry.get("rows"), dict) else {}
    empty_sources = {table for table in BREAKDOWN_TABLES
                     if not sum(sum(days.values()) for days in (rows.get(table) or {}).values())}
    from manifest_dry_run import twin_config

    inventory = _layout_inventory(_ddl_layouts(manifest, twin_config(config), day), read, twin.location,
                                  "it is no table this release adds, so no read of the twin stands for it")

    # The population run ended inside half the task timeout before T.
    population = judge_steps(steps, jobs(population_run_id, t - timedelta(seconds=TASK_TIMEOUT_SECONDS), t),
                             run_id=population_run_id, empty_sources=empty_sources, inventory=lambda name: None)
    rebuild = judge_steps(steps, jobs(candidate_run_id, _moment(started_at, "the candidate rebuild's start"), end),
                          run_id=candidate_run_id, empty_sources=empty_sources, inventory=inventory)
    judged = judge_twin_caps(rebuild, population)
    for item in judged:
        say(f"CAP  {item.step}: {item.category or 'no class'}, {'passes' if item.passed else 'FAILS'}: {item.reason}")
    failures = [f"{item.step}: {item.reason}" for item in judged if not item.passed]
    caps = {"passed": not failures, "run_id": candidate_run_id,
            "steps": {item.step: {"class": item.category, "measured": item.measured, "passed": item.passed}
                      for item in judged}}
    proof = update_proof(record, {"caps": caps})
    if failures:
        raise ProofStop("the caps of the candidate's twin rebuild do not pass: " + "; ".join(failures)
                        + ". A cap outside its band is set again in a replacement candidate; a job history read that "
                        "misses, doubles or contradicts a statement is read again by launching again")
    say(f"CAPS  {len(judged)} new steps of {candidate_run_id} pass by their class")
    return proof


def after_anchor_rebuild(*, record: Path, anchor_run_id: str, twin_diff: Path, config_path: str, work: Path,
                         plan: bool, run: Callable[[list[str]], str] = run_command,
                         check: Callable[[list[str]], int] | None = None) -> dict[str, Any] | None:
    """Phase 88's proof after the anchor's twin rebuild and before the twin is
    restored. Returns the proof object, or None in plan mode."""
    eight = anchor_tables()
    candidate_dir, out = work / "release-proof-88" / "candidate", work / "release-proof-88" / "anchor"
    snapshot = snapshot_command(twin_diff, config_path, out, eight)
    diff = diff_command(twin_diff, candidate_dir, out, eight)
    heading = "PLAN" if plan else "PROOF"

    def say(line: str) -> None:
        print(f"{heading}  TWIN  {line}", flush=True)

    if plan:
        print("PLAN  " + bash_words(snapshot), flush=True)
        say(f"require every one of the {len(eight)} tables the anchor writes to be of the anchor rebuild's run")
        print("PLAN  " + bash_words(diff), flush=True)
        say(f"pass only when the diff finds the {len(eight)} tables equal to the candidate's (exit 0)")
        return None

    document = _load_json(record, "rehearsal record")
    proof = document.get("proof") if isinstance(document, dict) else None
    candidate = proof.get("candidate_snapshot") if isinstance(proof, dict) else None
    if not isinstance(candidate, dict) or not candidate.get("path"):
        raise ProofStop("the rehearsal record holds no snapshot of the candidate's twin tables")
    candidate_file = Path(candidate["path"])
    if candidate_file != candidate_dir / SNAPSHOT_FILE or not candidate_file.is_file() \
            or file_sha256(candidate_file) != candidate.get("sha256"):
        raise ProofStop(f"the candidate's snapshot {candidate_file} is not the one the proof recorded")
    if not set(eight) < set(candidate.get("tables") or ()):
        raise ProofStop("the candidate's snapshot does not hold every table the anchor writes")
    update_proof(record, {"anchor_rebuild_run_id": anchor_run_id,
                          "diff": {"passed": False, "tables": list(eight)}})

    print("RUN  " + bash_words(snapshot), flush=True)
    run(snapshot)
    snapshot_file = out / SNAPSHOT_FILE
    if not snapshot_file.is_file():
        raise ProofStop(f"the snapshot of the anchor's twin tables wrote no {snapshot_file}")
    update_proof(record, {"anchor_snapshot": {"path": str(snapshot_file), "sha256": file_sha256(snapshot_file),
                                              "tables": list(eight)}})
    try:
        empty = check_run_ids(snapshot_run_ids(snapshot_file, eight), anchor_run_id,
                              "the snapshot of the tables the anchor wrote")
    except ProofStop as exc:
        update_proof(record, {"diff": {"passed": False, "tables": list(eight), "reason": str(exc)}})
        raise
    say(f"SNAPSHOT  {len(eight)} twin tables of {anchor_run_id}" + (f"; empty: {', '.join(empty)}" if empty else ""))

    print("RUN  " + bash_words(diff), flush=True)
    code = (check or _run_checker)(diff)
    reason = {0: None, 1: "the diff found differences"}.get(code, f"the diff could not run (exit {code})")
    proof = update_proof(record, {"diff": {"passed": code == 0, "tables": list(eight), "exit": code,
                                           **({"reason": reason} if reason else {})}})
    if code != 0:
        raise ProofStop(f"the twin diff of the {len(eight)} tables the anchor writes against the candidate's: "
                        f"{reason}")
    say(f"DIFF  the {len(eight)} tables the anchor writes equal the candidate's")
    return proof


# Phases 85, 89 and 95: the re-check before the stop and before each live action.
#
# Between phase 75's live check and the resume the ladder itself publishes
# nothing, but a run or a live rebuild started by hand takes the live lease,
# which nothing of the ladder holds then, and can end before phase 89; a
# publish on the same day leaves every date equal. The runs this launch tags
# after T are phase 88's three: the dry run on the live marts (d88-), the
# candidate's twin rebuild (c88-) and the anchor's twin rebuild (a88-), each a
# run that writes STARTED and EXITED rows to the ledger. Phase 70's run (p70-)
# and the drill's two runs end before T; phase 90's probe writes no ledger row.
# The step narrows the gap to the seconds between its read and the action; the
# operator's rule covers those: until the launch has ended nobody starts a
# run, a rebuild, a backfill or a checkpoint reset against the project by hand,
# and no second ladder runs.
#
# The ledger since T must then hold exactly those three runs, each by the full
# run id phase 88 proved (it hands them on in the ladder's shell): the dry run
# a SUCCESS of a rebuild of the run day, as phase 88 required it, and the two
# twin rebuilds the runs its proof names. A read that lacks one of them, or
# finds one without its exit row, is read again a bounded number of times and
# then refuses; a run that is not one of them refuses at once.

RECHECK_TAG_PREFIXES = ("d88-", "c88-", "a88-")
RECHECK_ROLES = {"d88-": "the dry run", "c88-": "the candidate's twin rebuild", "a88-": "the anchor's twin rebuild"}
RECHECK_READS = 3
RECHECK_WAIT_SECONDS = 10
JOB_IMAGE_FORMAT = "value(spec.template.spec.template.spec.containers[0].image)"


def publication_sql(project: str, reporting: str, tables: tuple[str, ...]) -> str:
    """Per published table: its rows, the rows and kinds of its run ids and of
    its as_of days, and the one run id and as_of it holds."""
    return " UNION ALL ".join(
        f"SELECT '{table}' AS table_name, COUNT(*) AS row_count, COUNT(run_id) AS run_rows, "
        "COUNT(DISTINCT run_id) AS run_ids, MIN(run_id) AS run_id, COUNT(as_of) AS as_of_rows, "
        "COUNT(DISTINCT as_of) AS as_of_days, CAST(MIN(as_of) AS STRING) AS as_of "
        f"FROM {_q(project, reporting, table)}" for table in tables)


def ledger_since_sql(project: str, ops: str) -> str:
    """Every run with a ledger row at or after @t, with its first such row
    and the status, mode and as_of of its last exit row since (none while it
    has not exited)."""
    runs = _q(project, ops, "runs")
    return (f"WITH since AS (SELECT run_id, MIN(event_ts) AS first_ts FROM {runs} "
            "WHERE event_ts >= TIMESTAMP(@t) GROUP BY run_id), "
            "exited AS (SELECT run_id, status, mode, CAST(as_of_date AS STRING) AS as_of "
            f"FROM {runs} WHERE event = 'EXITED' AND event_ts >= TIMESTAMP(@t) "
            "QUALIFY ROW_NUMBER() OVER (PARTITION BY run_id ORDER BY event_ts DESC) = 1) "
            f"SELECT since.run_id, FORMAT_TIMESTAMP('{TIMESTAMP_FORMAT}', since.first_ts, 'UTC') AS first_event, "
            "exited.status, exited.mode, exited.as_of FROM since LEFT JOIN exited USING (run_id)")


def job_image_command(project: str, region: str) -> list[str]:
    return [*AS_OPERATOR, "gcloud", "run", "jobs", "describe",
            "pmax-pack-daily", f"--project={project}", f"--region={region}", f"--format={JOB_IMAGE_FORMAT}",
            "--quiet"]


def recheck_tags(tags: list[str]) -> list[str]:
    """The tags of the runs this launch started after T: one of each kind."""
    kinds = {prefix: [tag for tag in tags if tag.startswith(prefix)] for prefix in RECHECK_TAG_PREFIXES}
    if any(len(found) != 1 for found in kinds.values()) or len(tags) != len(RECHECK_TAG_PREFIXES) \
            or not all(RUN_TAG.fullmatch(tag) for tag in tags):
        raise ProofStop("the re-check needs the tags phase 88 of this launch gave its dry run, its candidate "
                        f"rebuild and the anchor's rebuild (one each of {', '.join(RECHECK_TAG_PREFIXES)}), "
                        f"not {tags!r}; phase 88 of this launch sets them in the ladder's shell")
    return tags


def recheck_runs(tags: list[str], run_ids: list[str]) -> dict[str, str]:
    """The full run id phase 88 proved for each tag, by run id: one each,
    distinct, ending with its own tag."""
    found: dict[str, str] = {}
    for tag in recheck_tags(tags):
        matching = [run_id for run_id in run_ids if isinstance(run_id, str) and run_id.endswith("-" + tag)]
        if len(matching) != 1:
            raise ProofStop(f"the re-check needs the full run id phase 88 of this launch proved for "
                            f"{RECHECK_ROLES[tag[:4]]} ({tag}), not {matching or 'none'}; phase 88 sets it in the "
                            "ladder's shell")
        found[matching[0]] = tag
    if len(run_ids) != len(found):
        raise ProofStop(f"the re-check takes the three run ids phase 88 of this launch proved, not {run_ids!r}")
    return found


def judge_ledger(ledger: list[dict[str, Any]], *, runs: dict[str, str],
                 day: date) -> tuple[list[str], list[str]]:
    """Why the ledger since T is not exactly the three runs phase 88 proved
    (failures), and what a read made too early may still lack (incomplete):
    a proved run without its row, or without its exit row."""
    failures, incomplete, seen = [], [], set()
    for row in ledger:
        other = row.get("run_id")
        if other not in runs:
            tagged = isinstance(other, str) and any(other.endswith("-" + tag) for tag in runs.values())
            failures.append(f"the run {other!r} has a ledger row since T (first at {row.get('first_event')}) and "
                            + ("carries a tag of this launch but is not the run phase 88 proved" if tagged
                               else "is no run this launch started"))
            continue
        if other in seen:
            failures.append(f"the ledger read names the run {other} twice")
            continue
        seen.add(other)
        tag = runs[other]
        role = RECHECK_ROLES[tag[:4]]
        if row.get("status") is None:
            incomplete.append(f"{role} {other} has no exit row in the ledger since T")
            continue
        if row.get("status") != "SUCCESS" or row.get("mode") != "rebuild":
            failures.append(f"{role} {other} ended {row.get('status')!r} as a {row.get('mode')!r} run, not a "
                            "SUCCESS of a rebuild")
        if tag.startswith(("d88-", "c88-")) and row.get("as_of") != day.isoformat():
            failures.append(f"{role} {other} has the as_of {row.get('as_of')!r}, not the run day {day.isoformat()}")
    for other, tag in runs.items():
        if other not in seen:
            incomplete.append(f"{RECHECK_ROLES[tag[:4]]} {other} has no row in the ledger since T")
    return failures, incomplete


def judge_recheck(*, job_image: str, publication: list[dict[str, Any]], image: str, day: date, run_id: str,
                  table_rows: dict[str, int]) -> list[str]:
    """Why the publication is not the one phase 75 of this launch checked."""
    failures = []
    if job_image != image:
        failures.append(f"the job runs the image {job_image or 'none'!r}, not the candidate {image}")
    found = {row.get("table_name"): row for row in publication}
    if sorted(found) != sorted(table_rows) or len(found) != len(publication):
        failures.append(f"the publication read names {sorted(found)}, not the fourteen tables phase 75 counted")
    for table, expected in sorted(table_rows.items()):
        row = found.get(table)
        if row is None:
            continue
        rows = _count(row.get("row_count"), f"the rows of {table}")
        if expected == 0 and rows:
            failures.append(f"{table} was empty when phase 75 counted it and holds {rows} rows now")
            continue
        if rows != expected:
            failures.append(f"{table} holds {rows} rows, not the {expected} phase 75 counted")
        if not rows:
            continue
        if (_count(row.get("run_rows"), f"the run ids of {table}") != rows
                or _count(row.get("run_ids"), f"the run ids of {table}") != 1 or row.get("run_id") != run_id):
            failures.append(f"{table} carries the run {row.get('run_id')!r} "
                            f"({row.get('run_ids')} run ids), not the population run {run_id}")
        if (_count(row.get("as_of_rows"), f"the as_of rows of {table}") != rows
                or _count(row.get("as_of_days"), f"the as_of days of {table}") != 1
                or row.get("as_of") != day.isoformat()):
            failures.append(f"{table} carries the as_of {row.get('as_of')!r}, not the run day {day.isoformat()}")
    return failures


def _decoded_rows(output: str, what: str) -> list[dict[str, Any]]:
    """Rows of a read that must answer: blank output is no answer."""
    if not output.strip():
        raise ProofStop(f"the {what} read printed nothing, which is no answer")
    return _read_rows(output, what)


def recheck(config: Any, *, place: str, day: date, image: str, region: str, population_run_id: str,
            population_t: str, population_rows: str, tags: list[str], plan: bool, run_ids: list[str] = (),
            run: Callable[[list[str]], str] = run_command,
            sleep: Callable[[float], None] = time.sleep) -> None:
    """The re-check of phase PLACE (85, 89 or 95), before its stop or its live action."""
    from pmax_pack.labels import label_value

    project, location = config.deployment.project, config.deployment.bigquery_location
    tables = published_tables()

    def read_query(sql: str, *params: str, max_rows: int = MAX_ROWS) -> list[str]:
        return _bq_read(project, location, config.env, label_value(f"ladder-{place}-{day.isoformat()}"),
                        f"ladder-{place}", sql, *params, max_rows=max_rows)

    image_read = job_image_command(project, region)
    publication_read = read_query(publication_sql(project, config.datasets.reporting, tables),
                                  max_rows=len(tables) + 1)
    ledger_read = read_query(ledger_since_sql(project, config.datasets.ops),
                             f"t:TIMESTAMP:{population_t or '<T>'}")
    if plan:
        for command in (image_read, publication_read, ledger_read):
            print("PLAN  " + bash_words(command), flush=True)
        print(f"PLAN  RE-CHECK  require the job on {image}, each of the {len(tables)} live tables of the population "
              "run phase 75 exported, of the run day, with the rows it counted (an empty table still empty), and "
              f"in the ledger since T exactly the three runs phase 88 proved ({', '.join(RECHECK_TAG_PREFIXES)}), "
              "each by its full run id, the dry run a SUCCESS of a rebuild of the run day; a read that lacks one is "
              f"read again up to {RECHECK_READS} times, {RECHECK_WAIT_SECONDS} s apart", flush=True)
        return
    if not (population_run_id and population_t and population_rows):
        raise ProofStop("POPULATION_RUN_ID, POPULATION_T and POPULATION_TABLE_ROWS are not all set; phase 75 of "
                        "this launch exports them, and the re-check takes them from no record")
    _moment(population_t, "T")
    try:
        counts = json.loads(population_rows)
    except json.JSONDecodeError:
        raise ProofStop("POPULATION_TABLE_ROWS is not a JSON object of table counts") from None
    if not isinstance(counts, dict) or sorted(counts) != sorted(tables):
        raise ProofStop("POPULATION_TABLE_ROWS does not count the fourteen published tables")
    counts = {table: _count(value, f"the exported rows of {table}") for table, value in counts.items()}
    runs = recheck_runs(tags, list(run_ids))
    job_image = run(image_read).strip()
    publication = _read_rows(run(publication_read), "publication")
    failures = judge_recheck(job_image=job_image, publication=publication, image=image, day=day,
                             run_id=population_run_id, table_rows=counts)
    for attempt in range(1, RECHECK_READS + 1):
        ledger = _decoded_rows(run(ledger_read), "ledger")
        ledger_failures, incomplete = judge_ledger(ledger, runs=runs, day=day)
        if ledger_failures or not incomplete or attempt == RECHECK_READS:
            break
        print(f"PROOF  RE-CHECK  the ledger read {attempt} is incomplete ({'; '.join(incomplete)}); reading it "
              f"again in {RECHECK_WAIT_SECONDS} s", flush=True)
        sleep(RECHECK_WAIT_SECONDS)
    failures += ledger_failures + [f"{gap} after {RECHECK_READS} reads" for gap in incomplete]
    if failures:
        for failure in failures:
            print(f"PROOF  RE-CHECK  {failure}", flush=True)
        raise ProofStop("the publication is not the one phase 75 of this launch checked: " + "; ".join(failures)
                        + ". This ends the launch; start it again, and start nothing against the project by hand "
                        "until the resume")
    print(f"PROOF  RE-CHECK  the job runs {image}; the {len(tables)} live tables are the population run "
          f"{population_run_id} of {day.isoformat()} with the rows phase 75 counted; the ledger since "
          f"{population_t} holds exactly the {len(runs)} runs phase 88 proved", flush=True)


def _plain_file_bytes(path: Path, label: str) -> bytes:
    """The bytes of a regular file that is no link, read once; empty refuses."""
    if path.is_symlink():
        raise ProofStop(f"{label} {path} is a link")
    try:
        data = path.read_bytes()
    except OSError:
        raise ProofStop(f"{label} {path} is missing or unreadable") from None
    if not data:
        raise ProofStop(f"{label} {path} is empty")
    return data


def _bound_bytes(path: Path, label: str, sha256: str, otherwise: str) -> bytes:
    """The bytes of a plain file, once they have the sha256 this launch kept."""
    data = _plain_file_bytes(path, label)
    if hashlib.sha256(data).hexdigest() != sha256:
        raise ProofStop(f"{label} {path} {otherwise}")
    return data


def bind_review_validation(private: Path, record: Path) -> str:
    """After a live phase 85: the sha256 of the validation phase 85 wrote to
    its private file, once the persistent copy it made holds the same bytes.
    A link, a missing or empty file or other bytes refuse. The value stays in
    the launch's shell; phase 89 directly before the retention apply and phase
    95 read the persistent copy only against it, and phase 89 hands the apply
    a private copy of the bytes it verified."""
    written = _plain_file_bytes(private, "phase 85's private validation")
    copied = _plain_file_bytes(record, "the signed review validation")
    if copied != written:
        raise ProofStop(f"the signed review validation {record} is not the validation phase 85 wrote")
    return hashlib.sha256(written).hexdigest()


def read_review_validation(review: Path, *, image: str, review_sha256: str) -> dict[str, Any]:
    """The signed review validation, read once: its bytes have the sha256 the
    launch kept after phase 85 (``review_sha256``), and those same bytes are
    parsed and checked as phase 85's validated GO of this image."""
    return verified_review_bytes(review, image=image, review_sha256=review_sha256)[1]


def verified_review_bytes(review: Path, *, image: str, review_sha256: str) -> tuple[bytes, dict[str, Any]]:
    """The bytes of the signed review validation read once, and what they
    parse to, once ``read_review_validation``'s checks have passed."""
    from pmax_pack.retention import check_review_validation

    if not review_sha256:
        raise ProofStop("REVIEW_VALIDATION_SHA256 is not set; the launch keeps it after phase 85 validates "
                        "the signed review")
    data = _bound_bytes(review, "the signed review validation", review_sha256,
                        "is not the one phase 85 of this launch wrote: its sha256 differs")
    try:
        validation = json.loads(data.decode("utf-8"))
    except ValueError:
        raise ProofStop(f"the signed review validation {review} is not JSON") from None
    try:
        return data, check_review_validation(validation, digest=image)
    except ValueError as exc:
        raise ProofStop(str(exc).removeprefix("retention: ")) from None


def write_review_copy(path: Path, data: bytes) -> None:
    """Phase 89's private copy of the validation bytes it verified, which the
    retention apply reads in place of the persistent file: created only if
    nothing, not even a link, is at ``path``, with mode 0600."""
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    try:
        descriptor = os.open(path, flags, 0o600)
    except FileExistsError:
        raise ProofStop(f"the private copy {path} exists already; phase 89 writes it once") from None
    except OSError as exc:
        raise ProofStop(f"the private copy {path} cannot be created: {exc.strerror}") from None
    with os.fdopen(descriptor, "wb") as stream:
        os.fchmod(stream.fileno(), 0o600)
        stream.write(data)


def check_reviewed_run(review: Path, run_record: Path, *, image: str, review_sha256: str, record_sha256: str,
                       population_run_id: str | None) -> str:
    """The signed review names the run that published the live tables: the one
    in phase 75's record of this launch, byte for byte (``record_sha256``),
    with its start, and the population run of the launch (None on a first
    install, which has none). Both records are read once."""
    validation = read_review_validation(review, image=image, review_sha256=review_sha256)
    run_id = validation.get("run_id")
    if not record_sha256:
        raise ProofStop("PUBLISHED_RUN_RECORD_SHA256 is not set; phase 75 of this launch keeps it")
    record = json.loads(_bound_bytes(run_record, "phase 75's record of the published run", record_sha256,
                                     "is not the one this launch wrote: its sha256 differs"))
    if record["run_id"] != run_id or record["image_digest"] != image:
        raise ProofStop(f"the signed review names the run {run_id}, and the run that published is "
                        f"{record['run_id']} of {record['image_digest']}")
    reviewed_start = _moment(validation.get("recorded_run_started_at"), "the signed review's run start")
    started = _moment(record["started_at"], "the published run's start")
    if reviewed_start != started:
        raise ProofStop(f"the signed review names the start {_iso(reviewed_start)} for the run {run_id}, and "
                        f"phase 75 recorded {_iso(started)}")
    if population_run_id is not None and run_id != population_run_id:
        raise ProofStop(f"the signed review names the run {run_id}, and the population run phase 75 proved is "
                        f"{population_run_id or 'not set'}")
    return run_id


def before_resume(config: Any, *, record: Path, review: Path, run_record: Path, run_record_sha256: str,
                  verify_dataset: str, confirmed: str, record_sha256: str, review_sha256: str,
                  day: date, image: str, region: str, population_run_id: str, population_t: str,
                  population_rows: str, tags: list[str], plan: bool, run_ids: list[str] = (),
                  run: Callable[[list[str]], str] = run_command,
                  sleep: Callable[[float], None] = time.sleep) -> None:
    """Phase 95, before the Scheduler gets its retries and resumes: the
    rehearsal record, byte for byte the one phase 88 of this launch finalized (``record_sha256``,
    the sha256 phase 88 printed), its twin proof checked whole a third time
    with this launch's values, the signed review validation, byte for byte the
    one phase 85 of this launch wrote (``review_sha256``), and the run it
    names against the run that published, then the re-check."""
    from pmax_pack.retention import check_rehearsal_record

    if plan:
        print(f"PLAN  RESUME  require {record} to be the record phase 88 of this launch finalized, by its sha256, "
              "and to hold the twin proof of this launch's run day, population run and T, as phase 89 and the "
              "retention apply require it", flush=True)
        print(f"PLAN  RESUME  require {review} to be the validation phase 85 of this launch wrote, by its sha256, "
              f"and to name the run phase 75 of this launch recorded in {run_record} as the one that published",
              flush=True)
    else:
        if not record_sha256:
            raise ProofStop("REHEARSAL_RECORD_SHA256 is not set; phase 88 of this launch prints it for the record "
                            "it finalized")
        try:
            check_rehearsal_record(record, digest=image, verify_dataset=verify_dataset, confirmed=confirmed,
                                   anchor_required=True, run_day=day.isoformat(),
                                   population_run_id=population_run_id or None,
                                   population_t=population_t or None, record_sha256=record_sha256)
        except ValueError as exc:
            raise ProofStop("the phase-88 rehearsal record is not this launch's: "
                            + str(exc).removeprefix("retention: ")) from None
        reviewed = check_reviewed_run(review, run_record, image=image, review_sha256=review_sha256,
                                      record_sha256=run_record_sha256, population_run_id=population_run_id)
        print(f"PROOF  RESUME  the rehearsal record holds this launch's twin proof; the signed review names "
              f"{reviewed}, the run that published the live tables", flush=True)
    recheck(config, place="95", day=day, image=image, region=region, population_run_id=population_run_id,
            population_t=population_t, population_rows=population_rows, tags=tags, plan=plan, run_ids=run_ids,
            run=run, sleep=sleep)


def main(argv: list[str] | None = None) -> int:
    """The command line of phase 00's check of an upgrade's prerequisites,
    of phase 75's two steps after the lease drill, of phase
    88's steps after the candidate's and the anchor's twin rebuilds, of the
    driver's binding of phase 85's validation, and of the steps of phases 89
    and 95 before their live actions."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    population = commands.add_parser("population")
    published = commands.add_parser("published-run")
    for command in (population, published):
        for name in ("--config", "--run-day", "--image", "--records", "--phase-started-at", "--owner-run-id",
                     "--owner-execution", "--contender-run-id", "--contender-execution"):
            command.add_argument(name, required=True)
        command.add_argument("--fingerprint", default="")
        command.add_argument("--published", help="a file that receives the sha256 of the published run's record")
        command.add_argument("--plan", choices=("0", "1"), default="0")
    for name in ("--checker", "--region"):
        population.add_argument(name, required=True)
    population.add_argument("--generation", default="", help="the active ladder generation")
    population.add_argument("--anchor-checkout", default="")
    population.add_argument("--anchor-digest", default="", help="the image before the upgrade")
    population.add_argument("--exports")
    preflight = commands.add_parser("preflight")
    for name in ("--config", "--records", "--run-day"):
        preflight.add_argument(name, required=True)
    preflight.add_argument("--plan", choices=("0", "1"), default="0")
    sql = commands.add_parser("candidate-rebuild-sql")
    sql.add_argument("--project", required=True)
    sql.add_argument("--ops", required=True)
    check = commands.add_parser("candidate-rebuild-check")
    dry = commands.add_parser("dry-run-check")
    for command in (check, dry):
        command.add_argument("--rows", required=True, help="the ledger read, as bq prints it")
        command.add_argument("--image", required=True)
        command.add_argument("--tag", required=True)
        command.add_argument("--run-day", required=True)
    twin_args = ("--config", "--twin-diff", "--work", "--record")
    candidate = commands.add_parser("candidate-twin")
    for name in (*twin_args, "--project", "--location", "--env", "--run-label", "--run-day", "--image",
                 "--records", "--checker", "--candidate-run-id", "--started-at"):
        candidate.add_argument(name, required=True)
    for name in ("--population-run-id", "--population-t", "--population-rows", "--anchor-checkout"):
        candidate.add_argument(name, default="")
    candidate.add_argument("--plan", choices=("0", "1"), default="0")
    anchor = commands.add_parser("anchor-twin")
    for name in (*twin_args, "--anchor-run-id"):
        anchor.add_argument(name, required=True)
    anchor.add_argument("--failure", help="a file that receives the reason when the step stops")
    anchor.add_argument("--plan", choices=("0", "1"), default="0")
    live = {"recheck": commands.add_parser("recheck"), "resume-check": commands.add_parser("resume-check")}
    for name, command in live.items():
        for option in ("--config", "--place", "--run-day", "--image", "--region"):
            command.add_argument(option, required=True)
        for option in ("--population-run-id", "--population-t", "--population-rows"):
            command.add_argument(option, default="")
        command.add_argument("--tag", action="append", default=[], help="a tag of a run this launch started")
        command.add_argument("--run-id", action="append", default=[], dest="run_ids",
                             help="the full run id phase 88 proved for a tag")
        command.add_argument("--plan", choices=("0", "1"), default="0")
    for option in ("--record", "--review", "--run-record", "--verify-dataset", "--confirmed"):
        live["resume-check"].add_argument(option, required=True)
    live["resume-check"].add_argument("--run-record-sha256", default="",
                                      help="the sha256 phase 75 of the launch kept for the published run's record")
    live["resume-check"].add_argument("--record-sha256", default="",
                                      help="the sha256 phase 88 of the launch printed for its record")
    live["resume-check"].add_argument("--review-sha256", default="",
                                      help="the sha256 the launch kept for phase 85's validation")
    review_bind = commands.add_parser("review-bind")
    review_bind.add_argument("--private", required=True, help="the validation phase 85 wrote in the work folder")
    review_bind.add_argument("--record", required=True, help="the persistent copy phase 85 made of it")
    review_check = commands.add_parser("review-check")
    for option in ("--place", "--review", "--image"):
        review_check.add_argument(option, required=True)
    review_check.add_argument("--review-sha256", default="",
                              help="the sha256 the launch kept for phase 85's validation")
    review_check.add_argument("--run-record", default="",
                              help="phase 75's record of the published run, which the review has to name at place 95")
    review_check.add_argument("--run-record-sha256", default="",
                              help="the sha256 phase 75 of the launch kept for that record")
    review_check.add_argument("--copy", default="",
                              help="a new private file that receives the verified bytes")
    args = parser.parse_args(argv)
    if args.command in ("review-bind", "review-check"):
        return _review_main(args)
    if args.command in ("population", "published-run"):
        return _population_main(args)
    if args.command == "preflight":
        return _preflight_main(args)
    if args.command in live:
        return _live_main(args)
    if args.command in ("candidate-twin", "anchor-twin"):
        return _twin_main(args)
    if args.command == "candidate-rebuild-sql":
        print(candidate_rebuild_sql(args.project, args.ops))
        return 0
    what = "dry run" if args.command == "dry-run-check" else "candidate rebuild"
    try:
        rows = json.loads(args.rows) if args.rows.strip() else None
    except json.JSONDecodeError:
        rows = None
    if rows is None:
        print(f"phase 88: the {what}'s ledger read is not JSON", file=sys.stderr)
        return 1
    try:
        if args.command == "dry-run-check":
            run_id = check_dry_run(rows, image=args.image, tag=args.tag, day=date.fromisoformat(args.run_day))
        else:
            run_id = check_candidate_rebuild(rows, image=args.image, tag=args.tag,
                                             day=date.fromisoformat(args.run_day))
    except ProofStop as exc:
        print(f"phase 88: {exc}", file=sys.stderr)
        return 1
    print(run_id)
    return 0


def _twin_main(args: argparse.Namespace) -> int:
    from pmax_pack.config import load_config

    plan = args.plan == "1"
    common = {"twin_diff": Path(args.twin_diff).resolve(), "config_path": args.config,
              "work": Path(args.work), "record": Path(args.record), "plan": plan}
    try:
        if args.command == "candidate-twin":
            anchor = (Path(args.anchor_checkout) / "src/pmax_pack/manifest.yaml") if args.anchor_checkout else None
            after_candidate_rebuild(
                load_config(args.config), twin=Twin(args.project, args.location, args.env, args.run_label),
                day=date.fromisoformat(args.run_day), image=args.image, records=Path(args.records),
                population_run_id=args.population_run_id, population_t=args.population_t,
                population_rows=args.population_rows, candidate_run_id=args.candidate_run_id,
                started_at=args.started_at, anchor_manifest=anchor, checker=Path(args.checker).resolve(), **common)
        else:
            after_anchor_rebuild(anchor_run_id=args.anchor_run_id, **common)
    except ProofStop as exc:
        print(f"phase 88: {exc}", file=sys.stderr)
        if getattr(args, "failure", None):
            Path(args.failure).write_text(str(exc), encoding="utf-8")
        return 1
    return 0


def _live_main(args: argparse.Namespace) -> int:
    from pmax_pack.config import load_config

    common = dict(day=date.fromisoformat(args.run_day), image=args.image, region=args.region,
                  population_run_id=args.population_run_id, population_t=args.population_t,
                  population_rows=args.population_rows, tags=args.tag, run_ids=args.run_ids,
                  plan=args.plan == "1")
    try:
        config = load_config(args.config)
        if args.command == "recheck":
            recheck(config, place=args.place, **common)
        else:
            before_resume(config, record=Path(args.record), review=Path(args.review),
                          run_record=Path(args.run_record), run_record_sha256=args.run_record_sha256,
                          verify_dataset=args.verify_dataset,
                          confirmed=args.confirmed, record_sha256=args.record_sha256,
                          review_sha256=args.review_sha256, **common)
    except ProofStop as exc:
        print(f"phase {args.place}: {exc}", file=sys.stderr)
        return 1
    return 0


def _review_main(args: argparse.Namespace) -> int:
    try:
        if args.command == "review-bind":
            print(bind_review_validation(Path(args.private), Path(args.record)))
        elif args.place == "95":
            reviewed = check_reviewed_run(Path(args.review), Path(args.run_record), image=args.image,
                                          review_sha256=args.review_sha256, record_sha256=args.run_record_sha256,
                                          population_run_id=None)
            print(f"PROOF  RESUME  the signed review names {reviewed}, the run that published the live tables")
        else:
            data, _ = verified_review_bytes(Path(args.review), image=args.image, review_sha256=args.review_sha256)
            if args.copy:
                write_review_copy(Path(args.copy), data)
    except ProofStop as exc:
        place = "85" if args.command == "review-bind" else args.place
        print(f"phase {place}: {exc}", file=sys.stderr)
        return 1
    return 0


def _preflight_main(args: argparse.Namespace) -> int:
    from pmax_pack.config import load_config

    try:
        before_any_write(load_config(args.config), day=date.fromisoformat(args.run_day),
                         records=Path(args.records), plan=args.plan == "1")
    except ProofStop as exc:
        print(f"phase 00: {exc}", file=sys.stderr)
        return 1
    return 0


def _population_main(args: argparse.Namespace) -> int:
    from pmax_pack.config import load_config

    drill = Drill(args.phase_started_at, args.owner_run_id, args.owner_execution,
                  args.contender_run_id, args.contender_execution)
    plan = args.plan == "1"
    common = dict(day=date.fromisoformat(args.run_day), image=args.image, fingerprint=args.fingerprint,
                  records=Path(args.records), drill=drill, plan=plan,
                  published=Path(args.published) if args.published else None)
    try:
        if args.command == "published-run":
            published_run(load_config(args.config), read=_reader(plan, run_command), **common,
                          say=lambda line: print(f"{'PLAN' if plan else 'PROOF'}  PUBLISHED RUN  {line}", flush=True))
            return 0
        anchor = (Path(args.anchor_checkout) / "src/pmax_pack/manifest.yaml") if args.anchor_checkout else None
        after_lease_drill(load_config(args.config), **common, anchor_manifest=anchor,
                          checker=Path(args.checker).resolve(), config_path=args.config, generation=args.generation,
                          anchor=args.anchor_digest, region=args.region,
                          exports=Path(args.exports) if args.exports else None)
    except ProofStop as exc:
        print(f"phase 75: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
