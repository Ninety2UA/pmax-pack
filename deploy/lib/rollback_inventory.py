#!/usr/bin/env python3
"""What an upgrade left behind, read before a rollback to the anchor. Read only.

The rollback section of docs/migrations/v2.3.0.md runs this twice before the
anchor's ladder and once after it. It is run by the operator from this
release's product root, with impersonation off; a live read first proves the
Application Default Credentials are the operator's own user (the check
`pmax-pack retention --apply` makes). It sends only SELECTs on
INFORMATION_SCHEMA and on the published tables: no DDL, no DML, no load.

`inventory` prints:

- which of this release's four raw columns the asset link table holds, and
  whether its columns equal the anchor's raw spec (this release's spec less
  the four, which tests/unit/test_rollback_release.py holds to v2.2.0's);
- which tables of ADDED_TABLES exist;
- the partition expiry and table expiry of every table in the live raw and
  marts datasets and in the twin's marts dataset, as
  INFORMATION_SCHEMA.TABLE_OPTIONS holds them;
- the tables the anchor's retention preview expects to expire, live and on
  the twin, that are absent or carry another expiry. The anchor's preview
  reads an absent table as one without an expiry and prints an ALTER TABLE
  line for it; the inventory prints that line beside each absent table;
- the deploy and resume marks of the ladder continuation and the state of
  its generation (MARKS and GENERATION), read by deploy/deploy.sh's own
  continuation code (its read-only `records` action), so with every check a
  launch makes. A continuation that code refuses (a link, a cut or unreadable
  file, a state it does not accept), or one missing beside the records a
  prepared generation leaves, is unknown: the inventory prints
  `MARKS  unknown`, sends no read, writes no file and exits 1. A folder that
  never held a continuation prints its own `MARKS  none:` line;
- every retention and rehearsal-retention record of every candidate of this
  upgrade: the continuation's chain_candidates, its image and its deploy mark,
  less the anchor named in rollback-anchor.txt;
- one statement for each added table that exists and carries a partition
  expiry, live and on the twin, that clears it; on the twin, for each of the
  cohort tables phase 88 drops and rebuilds that exists without a partition
  expiry (a launch cut before its twin retention ran), the line the anchor's
  twin preview prints for it, which sets the anchor's own expiry; the
  statements of the raw schema step for the columns that exist: a new copy
  made by a query under a name no earlier copy has, the check of the copy
  against the table, and the drop, one statement for every column left; and
  the copies earlier attempts left, which are kept, with the columns of this
  release each holds;
- whether the copy and its check fit the runner's byte cap: the check names
  the table and the copy twice each. When they do not, or the table's size
  cannot be read, the files of the raw schema step are written empty and the
  inventory exits 1.

The retention statements come from the tables' real options, never from a
record. `pmax-pack retention --rollback` writes NULL for every table of a
record's original inventory, whatever its option was before; a record is kept
per image and seeded by its first apply only, so after a replacement
candidate the newest record can be empty while the tables still expire; and
phase 88 changes the twin before any phase 89 runs. Only an added table gets a
statement, so no table the anchor has is ever set to NULL here.

`published` prints, for each of the fourteen published tables (the anchor's
eight and the six this release adds), whether it exists, its rows, its run id
and its as_of, and the ledger's exit row of each run id it found. It exits 1
unless the anchor's eight are one publication: every table that holds rows
holds one run id and one as_of on every row, the same in all of them, at
least one table holds rows, and every other table is read and empty. With
--expect-run-id that run id must be the one.

`drill` prints the latest lease drill the anchor's phase 75 started at or
after --since: its owner and contender runs, which must carry the same
suffix, one a SUCCESS and the other a SKIPPED with its lease event, and the
winner's full run id, image, mode, day, publish result and report. The winner
must be a run of --image whose publish succeeded; its run id must have the
form the anchor gives a drill run, and the day it names must be its as_of;
its report must be the object the anchor writes for that run in the config's
report bucket. The read then downloads that object as the verified operator
(a download, nothing written) and requires it to be a passing report of the
run, by the checks phase 75 of this release makes on its own winner
(release_proof.check_report), and reads the anchor's eight tables as
`published` does: they must carry the winner's run id and its as_of. It
exits 1 when any of this does not hold, and reads nothing further after the
first part that fails.

`launch-day` prints the day the anchor's launch of step 5 runs for, after the
checks that launch would otherwise make only after the drop of step 4. Every
path it is given is absolute: the anchor's commands run from the rollback
clone and read the same variables. The clone's
deployments/<project>/deployment.yaml is a regular file with the bytes of this
release's record and names the pinned secret and a numeric version, as the
anchor's phase 30 parses it (anchor deploy/phases/30-secret.sh:15 and 79-83);
that phase checks it only outside plan mode, so step 2's plan read of the
launch passes without it. A launch that passed the anchor's phase 65 has
replaced the copy with the anchor's own record (anchor
deploy/phases/65-config.sh:54-67); on the next attempt the copy must be that
record, in the anchor's form, with the secret, version, project, region and
config URI of this release's record, which stays the baseline in this
release's folder, the image anchor_digest of rollback-anchor.txt and a time
later than this release's record. Any other difference is a stop. The
publication is read again, as `published`
reads it. On a `window` deployment, by the anchor's parser in the clone, the
day is the as_of the anchor's eight tables carry. On an `incremental` one it
is the current UTC day, the published as_of is no later, and the anchor's
history rebuild of that day must be one the anchor's rebuild accepts
(deploy/lib/anchor_config.py, history_route). It ends with `LAUNCH_DAY  <day>`
and exits 0, or with a stop and exits 1.

Usage:
    rollback_inventory.py launch-day --config PATH --records DIR --clone DIR --credential-file PATH
        --evidence DIR [--day YYYY-MM-DD] [--plan]
    rollback_inventory.py inventory --config PATH --records DIR [--day YYYY-MM-DD] [--sql-dir DIR] [--plan]
    rollback_inventory.py published --config PATH [--day YYYY-MM-DD] [--expect-run-id RUN_ID] [--plan]
    rollback_inventory.py drill --config PATH --since YYYY-MM-DDTHH:MM:SSZ --image IMAGE [--day YYYY-MM-DD] [--plan]
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timezone
import json
from pathlib import Path
import re
import subprocess
import sys
from typing import Any, Callable, Iterable

sys.path.insert(0, str(Path(__file__).resolve().parent))

import anchor_config  # noqa: E402
import create_added_tables  # noqa: E402
from release_proof import (  # noqa: E402
    POPULATION_READ_CAP, TIMESTAMP_FORMAT, ProofStop, check_report, image_key, publication_sql,
)
from rollback_release import (  # noqa: E402
    ADDED_COLUMNS, ADDED_TABLES, ANCHOR_REPORTING_DDL, RELEASE, reporting_ddl_steps,
)

SOURCE_TABLE = "entities_asset_group_asset"
# INFORMATION_SCHEMA reads bill at least 10 MiB each; 100 MiB leaves room.
READ_CAP = 104857600
# The publication read names every published table that exists, and BigQuery
# bills at least 10 MiB for each table a query reads, refusing a job whose cap
# is below that sum before it runs. It takes the cap phase 75 gives its reads
# of up to fifteen tables.
PUBLICATION_READ_CAP = POPULATION_READ_CAP
# The files --sql-dir holds. Each is written on every run, empty when there is
# nothing to run, so no file of an earlier run is left looking current.
SQL_FILES = ("retention-live", "retention-twin", "policy-copy", "policy-copy-check", "drop-columns")
# The files of the raw schema step, written empty when the copy or its check
# would not fit the runner's cap.
SCHEMA_FILES = ("policy-copy", "policy-copy-check", "drop-columns")
# The copies of the asset link table this route makes, in the snapshots
# dataset, each named by the UTC second of the inventory that wrote it.
COPY_PREFIX = f"{SOURCE_TABLE}__pre_rollback_"
# The cap of the runner every statement of the route goes through
# (docs/migrations/v2.3.0.md, Before you start), and the least BigQuery bills
# for each table a query names.
RUNNER_CAP = 10737418240
BILLING_MINIMUM = 10485760
# The check names the table and the copy twice each in its row comparisons,
# and once each in a row count, beside five column reads.
CHECK_TABLE_READS = 4
CHECK_SMALL_READS = 7
# The cohort tables phase 88 drops on the twin before the candidate's rebuild
# (deploy/phases/88-rehearsal.sh, COHORT_TABLES). The rebuild makes them again
# without a partition expiry, which its twin retention then sets.
TWIN_REBUILD_TABLES = ("int_lag_prefix_campaign", "int_lag_prefix_asset_group", "int_observation_cells",
                       "mart_cohort_campaign", "mart_cohort_asset_group", "mart_cohort_asset")
# The secret the anchor's phase 30 reads the pin of, when SECRET_NAME is
# unset (anchor deploy/phases/30-secret.sh:15); the route sets none.
SECRET_NAME = "pmax-google-ads"
# The paths launch-day is given, each of which a later step reads from the
# other clone.
LAUNCH_PATHS = ("config", "clone", "credential_file", "evidence")
# The run ids of the anchor's phase 75 drill end with ldo- (the owner) or ldc-
# (the contender) and the suffix both share: the operator's UTC second and a
# random number (anchor deploy/phases/75-lease-drill.sh:11-14).
DRILL_RUN = re.compile(r"-(ldo|ldc)-([0-9]{14})-([0-9]+)$")
DRILL_PATTERN = r"-(ldo|ldc)-[0-9]{14}-[0-9]+$"
# The whole run id the anchor gives a drill run: the command, the run's day,
# its UTC start to the microsecond and the drill's PMAX_RUN_ID, never cut at
# 63 characters (anchor src/pmax_pack/cli.py:291-299). A run's as_of is its
# day (anchor src/pmax_pack/cli.py:2168).
ANCHOR_RUN_ID = re.compile(r"run-([0-9]{4}-[0-9]{2}-[0-9]{2})-[0-9]{8}-[0-9]{12}-(?:ldo|ldc)-[0-9]{14}-[0-9]+")
_SINCE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z")
STAGE = "rollback-inventory"
LANDING_PREFIX = "_pmax_landing_"
OPTIONS = ("partition_expiration_days", "expiration_timestamp")
_NAME = re.compile(r"[A-Za-z0-9_-]+")
_RUN_ID = re.compile(r"[A-Za-z0-9_-]+")
BT = "`"
# The ladder's driver, whose continuation code the inventory runs to read the
# continuation, and the records only a prepared generation leaves: beside
# them a missing continuation was lost, not never written.
DRIVER = Path(__file__).resolve().parents[1] / "deploy.sh"
GENERATION_TRACES = ("observation-before-*.json", "image-build-*.json", "resume-evidence-*.json",
                     "previous-image.txt")


def _plain(*values: str) -> None:
    for value in values:
        if not isinstance(value, str) or not _NAME.fullmatch(value):
            raise SystemExit(f"rollback_inventory: not a plain identifier: {value!r}")


def _q(project: str, dataset: str, table: str) -> str:
    return f"{BT}{project}.{dataset}.{table}{BT}"


def added_columns() -> list[str]:
    return [column for role, table, column, _ in ADDED_COLUMNS if role == "raw" and table == SOURCE_TABLE]


def anchor_columns() -> list[str]:
    """The asset link table's columns in the anchor's raw spec: this
    release's spec less the columns it adds at the end."""
    from pmax_pack.schema import RAW_TABLES

    added = set(added_columns())
    return [field.name for field in RAW_TABLES[SOURCE_TABLE].fields if field.name not in added]


def added_tables(role: str) -> list[str]:
    return create_added_tables.added(role)


def added_reporting() -> list[str]:
    return added_tables("reporting")


def published_tables() -> list[str]:
    return list(reporting_ddl_steps())


def _read_json(path: Path) -> tuple[Any, str]:
    if path.is_symlink():
        return None, "a link, not read"
    try:
        return json.loads(path.read_text(encoding="utf-8")), ""
    except OSError:
        return None, "unreadable"
    except ValueError:
        return None, "not JSON"


def anchor_digest(records: Path) -> str | None:
    """anchor_digest of rollback-anchor.txt, or None when it has none."""
    path = records / "rollback-anchor.txt"
    if not path.is_file() or path.is_symlink():
        return None
    for line in path.read_text(encoding="utf-8").splitlines():
        key, separator, value = line.partition("=")
        if separator and key.strip() == "anchor_digest" and value.strip():
            return value.strip()
    return None


class RecordsUnknown(Exception):
    """The continuation cannot be read, so whether a mark is pending cannot be told."""


def driver_continuation_code() -> str:
    """The continuation code of deploy/deploy.sh, the program between
    <<'PY_LADDER' and PY_LADDER, as every launch runs it."""
    text = DRIVER.read_text(encoding="utf-8")
    opening = "<<'PY_LADDER'\n"
    start = text.index(opening) + len(opening)
    return text[start:text.index("\nPY_LADDER\n", start) + 1]


def ladder_state(records: Path, project: str, region: str) -> dict[str, Any] | None:
    """The continuation as the driver reads it (its read-only `records`
    action), or None when the folder never held one. Raises RecordsUnknown
    when the driver refuses it, and when it is missing beside a record that
    only a prepared generation leaves."""
    argv = [sys.executable, "-", "records", str(records), project, region, "", "", "0", "0", "", ""]
    result = subprocess.run(argv, input=driver_continuation_code(), capture_output=True, text=True, check=False)
    if result.returncode != 0:
        reason = result.stderr.strip().splitlines()
        raise RecordsUnknown(reason[-1] if reason else f"the driver's continuation code exited {result.returncode}")
    try:
        state = json.loads(result.stdout)
    except ValueError:
        raise RecordsUnknown("the driver's continuation code answered no state") from None
    if state is None:
        traces = sorted(item.name for pattern in GENERATION_TRACES for item in Path(records).glob(pattern))
        if traces:
            raise RecordsUnknown(f"ladder-continuation.json is missing beside {', '.join(traces)}, which only a "
                                 "prepared generation leaves")
    elif not isinstance(state, dict):
        raise RecordsUnknown("the driver's continuation code answered no state")
    return state


def candidates(records: Path, state: dict[str, Any] | None) -> tuple[list[str], str | None, list[str]]:
    """(candidate images, anchor image, notes): the images this upgrade
    deployed or bound, from the continuation, less the anchor."""
    anchor = anchor_digest(records)
    notes = []
    if anchor is None:
        notes.append("rollback-anchor.txt: missing or without anchor_digest")
    images: list[str] = []
    if state is None:
        notes.append("ladder-continuation.json: none recorded, so no candidate is known")
    else:
        mark = state.get("deploy_mark") or {}
        for image in (*state.get("chain_candidates", []), mark.get("image"), state.get("image_ref")):
            if isinstance(image, str) and image not in images:
                images.append(image)
    return [image for image in images if image != anchor], anchor, notes


def record_lines(path: Path) -> list[str]:
    """One record, as the operator reads it: what it seeded and each attempt."""
    if not path.exists() and not path.is_symlink():
        return [f"  {path.name}: none"]
    record, problem = _read_json(path)
    if problem or not isinstance(record, dict):
        return [f"  {path.name}: {problem or 'not an object'}"]
    inventory = record.get("original_inventory")
    attempts = record.get("attempts")
    tables = [entry.get("table") for entry in inventory if isinstance(entry, dict)] \
        if isinstance(inventory, list) else []
    lines = [f"  {path.name}: target {record.get('target_dataset') or 'live'}, "
             f"original inventory of {len(tables)} table(s)"
             + (f": {', '.join(str(table) for table in tables)}" if tables else "")]
    for attempt in attempts if isinstance(attempts, list) else []:
        if isinstance(attempt, dict):
            altered = attempt.get("tables_altered") if isinstance(attempt.get("tables_altered"), list) else []
            lines.append(f"    attempt {attempt.get('timestamp', '?')}: {attempt.get('status', '?')}, "
                         f"{len(altered)} table(s) altered")
    return lines


def pending_marks(state: dict[str, Any] | None) -> list[str]:
    """The deploy mark still pending and the resume mark of the continuation:
    each says an action on the Job or the Scheduler may have run unrecorded.
    Phase 00 of this release's ladder settles them from the Job and the
    Scheduler as they stand, which a rollback then changes."""
    if state is None:
        return []
    marks = []
    deploy = state.get("deploy_mark")
    if isinstance(deploy, dict) and deploy.get("state") == "pending":
        marks.append(f"a pending deploy mark of {deploy.get('image')}")
    resume = state.get("resume_mark")
    if resume is not None:
        marks.append(f"a resume mark of {resume.get('image')}")
    return marks


def generation_line(state: dict[str, Any]) -> str:
    """What became of the continuation's generation."""
    if state.get("abandoned"):
        status = f"abandoned on {state['abandoned']['anchor']} at {state['abandoned']['recorded_at']}"
    else:
        status = "completed" if state.get("completed") else "unfinished"
    return (f"GENERATION  {state.get('generation')}: {'an upgrade' if state.get('upgrade') else 'a first install'}, "
            f"image {state.get('image_ref') or 'none'}, {status}")


def records_report(config: Any, records: Path) -> tuple[list[str], bool]:
    """(the lines, whether the continuation could be read)."""
    try:
        state = ladder_state(records, config.deployment.project, config.deployment.region)
    except RecordsUnknown as unknown:
        return [f"RECORDS  {records}",
                f"MARKS  unknown: {unknown}: whether a deploy or resume mark is pending cannot be told; stop and "
                "report it, and change nothing"], False
    images, anchor, notes = candidates(records, state)
    lines = [f"RECORDS  {records}", f"  anchor: {anchor or 'unknown'}", *(f"  {note}" for note in notes)]
    if state is None:
        lines.append("MARKS  none: no ladder continuation is recorded in this folder, so no launch prepared a "
                     "generation here")
    else:
        marks = pending_marks(state)
        lines.append("MARKS  " + ("; ".join(marks) + ": settle them before the rollback changes the Job or the "
                                  "Scheduler" if marks else "none pending"))
        lines.append(generation_line(state))
    if not images:
        lines.append("  candidates of this upgrade: none found")
    for image in images:
        key = image_key(image)
        lines.append(f"  candidate {image}")
        for name in (f"retention-{key}.json", f"rehearsal-retention-{key}.json"):
            lines.extend("  " + line for line in record_lines(records / name))
    return lines, True


def datasets(config: Any) -> dict[str, str]:
    values = {"raw": config.datasets.raw, "marts": config.datasets.marts,
              "twin": config.datasets.marts_verify, "reporting": config.datasets.reporting,
              "ops": config.datasets.ops, "snapshots": config.datasets.snapshots}
    _plain(config.deployment.project, *values.values())
    return values


def columns_sql(project: str, raw: str) -> str:
    return (f"SELECT column_name FROM {_q(project, raw, 'INFORMATION_SCHEMA.COLUMNS')} "
            f"WHERE table_name = '{SOURCE_TABLE}' ORDER BY ordinal_position")


def tables_sql(project: str, dataset: str) -> str:
    return f"SELECT table_name FROM {_q(project, dataset, 'INFORMATION_SCHEMA.TABLES')}"


def options_sql(project: str, dataset: str) -> str:
    return (f"SELECT table_name, option_name, option_value FROM "
            f"{_q(project, dataset, 'INFORMATION_SCHEMA.TABLE_OPTIONS')} "
            f"WHERE option_name IN ({', '.join(repr(name) for name in OPTIONS)})")


def size_sql(project: str, raw: str) -> str:
    """The asset link table's logical bytes, what a query that reads all its
    columns is billed by, summed over its partitions."""
    return (f"SELECT COUNT(*) AS partitions, SUM(total_logical_bytes) AS logical_bytes FROM "
            f"{_q(project, raw, 'INFORMATION_SCHEMA.PARTITIONS')} WHERE table_name = '{SOURCE_TABLE}'")


def copy_columns_sql(project: str, snapshots: str) -> str:
    """The columns of this release each copy of the asset link table holds."""
    columns = ", ".join(f"'{column}'" for column in added_columns())
    return (f"SELECT table_name, column_name FROM {_q(project, snapshots, 'INFORMATION_SCHEMA.COLUMNS')} "
            f"WHERE STARTS_WITH(table_name, '{COPY_PREFIX}') AND column_name IN ({columns})")


def ledger_sql(project: str, ops: str, run_ids: list[str]) -> str:
    for run_id in run_ids:
        if not _RUN_ID.fullmatch(run_id):
            raise SystemExit(f"rollback_inventory: not a run id: {run_id!r}")
    names = ", ".join(f"'{run_id}'" for run_id in run_ids)
    return ("SELECT run_id, status, image_digest, report_uri, CAST(as_of_date AS STRING) AS as_of "
            f"FROM {_q(project, ops, 'runs')} WHERE event = 'EXITED' AND run_id IN ({names}) "
            "QUALIFY ROW_NUMBER() OVER (PARTITION BY run_id ORDER BY event_ts DESC) = 1")


# A reader takes one SELECT and, as a keyword, the cap it is sent under.
Reader = Callable[..., list[dict[str, Any]]]


def bigquery_reader(config: Any, day: date, operator: Callable[[], Any] | None = None) -> Reader:
    """Reads as the verified operator, impersonation off, each under a cap."""
    from google.cloud import bigquery
    from pmax_pack.labels import job_labels
    from pmax_pack.retention import verify_operator_credentials

    verified = (operator or verify_operator_credentials)()
    print(f"OPERATOR  {verified.principal}: user ADC, impersonation off", flush=True)
    client = bigquery.Client(project=config.deployment.project, location=config.deployment.bigquery_location,
                             credentials=verified.credentials)
    labels = job_labels(f"rollback-inventory-{day.isoformat()}", config.env, STAGE)

    def read(sql: str, cap: int = READ_CAP) -> list[dict[str, Any]]:
        job = bigquery.QueryJobConfig(maximum_bytes_billed=cap, labels=dict(labels))
        return [dict(row.items()) for row in client.query(sql, job_config=job).result()]
    return read


def checked(sql: str) -> str:
    """Every read is one SELECT; anything else is refused before it is sent."""
    if not sql.startswith("SELECT ") or ";" in sql:
        raise SystemExit("rollback_inventory: refused to send a statement that is not one SELECT")
    return sql


def _expiry(value: Any) -> float | None:
    if value is None or str(value).strip().upper() in ("", "NULL"):
        return None
    return float(value)


def read_inventory(config: Any, read: Reader) -> dict[str, Any]:
    names = datasets(config)
    project = config.deployment.project
    columns = [row["column_name"] for row in read(checked(columns_sql(project, names["raw"])))]
    tables = {role: {row["table_name"] for row in read(checked(tables_sql(project, names[role])))}
              for role in ("raw", "marts", "reporting", "twin", "snapshots")}
    options: dict[str, dict[str, dict[str, Any]]] = {}
    for role in ("raw", "marts", "twin"):
        found: dict[str, dict[str, Any]] = {}
        for row in read(checked(options_sql(project, names[role]))):
            if str(row["table_name"]).startswith(LANDING_PREFIX):
                continue
            found.setdefault(row["table_name"], {})[row["option_name"]] = row["option_value"]
        options[role] = found
    sizes = read(checked(size_sql(project, names["raw"])))
    size = sizes[0].get("logical_bytes") if sizes else None
    copy_columns: dict[str, list[str]] = {}
    for row in read(checked(copy_columns_sql(project, names["snapshots"]))):
        copy_columns.setdefault(row["table_name"], []).append(row["column_name"])
    return {"columns": columns, "tables": tables, "options": options,
            "source_bytes": None if size is None else int(size), "copy_columns": copy_columns}


def retention_statements(config: Any, inventory: dict[str, Any]) -> tuple[list[str], list[str]]:
    """(live, twin): one statement for each added table that exists and
    whose partition expiry is set, that clears it. Only added tables, so none
    the anchor has, and never one the table list does not hold."""
    names = datasets(config)
    project = config.deployment.project
    options = inventory["options"]

    def clear(role: str, dataset_role: str) -> list[str]:
        return [f"ALTER TABLE {_q(project, names[dataset_role], table)} SET OPTIONS "
                "(partition_expiration_days = NULL);"
                for table in added_tables(role)
                if table in inventory["tables"][dataset_role]
                and _expiry(options[dataset_role].get(table, {}).get("partition_expiration_days")) is not None]
    return [*clear("marts", "marts"), *clear("raw", "raw")], clear("marts", "twin")


def anchor_expiries(config: Any) -> dict[str, dict[str, int]]:
    """The tables the anchor's retention preview expects to expire, by
    dataset role ("raw", "marts", "twin"), with their days: this release's
    retention contract less the tables it adds. tests/unit/test_rollback_route.py
    holds it to the anchor's own contract."""
    from pmax_pack import cli, retention
    from pmax_pack.runner import load_manifest

    manifest = load_manifest(cli._MANIFEST_PATH)
    names = datasets(config)
    added = {table for _, table in ADDED_TABLES}
    found: dict[str, dict[str, int]] = {"raw": {}, "marts": {}, "twin": {}}
    for target, roles in ((None, {names["raw"]: "raw", names["marts"]: "marts"}),
                          (config.datasets.marts_verify, {names["twin"]: "twin"})):
        for table, days in retention.expected_retention(config, manifest, target).items():
            dataset, name = table.split(".")[1:]
            if days is not None and dataset in roles and name not in added and not name.startswith(LANDING_PREFIX):
                found[roles[dataset]][name] = days
    return found


def anchor_preview_line(project: str, dataset: str, table: str, days: int) -> str:
    """The line the anchor's preview prints for a table whose expiry is not
    DAYS (anchor src/pmax_pack/retention.py, _alter)."""
    return f"ALTER TABLE `{project}.{dataset}.{table}` SET OPTIONS (partition_expiration_days = {days});"


def anchor_tables(config: Any, inventory: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Per dataset role: the anchor's tables that should expire, those of
    them that are absent, those that exist with another expiry, and of those
    the ones a cut twin rebuild explains: on the twin, a cohort table phase 88
    drops and rebuilds, present and without a partition expiry. Every other
    difference is a stop."""
    found = {}
    for role, expected in anchor_expiries(config).items():
        absent = sorted(table for table in expected if table not in inventory["tables"][role])
        differ = sorted((table, expected[table], inventory["options"][role].get(table, {})
                         .get("partition_expiration_days"))
                        for table in expected if table in inventory["tables"][role]
                        and _expiry(inventory["options"][role].get(table, {})
                                    .get("partition_expiration_days")) != expected[table])
        repair = [table for table, _, value in differ
                  if role == "twin" and table in TWIN_REBUILD_TABLES and _expiry(value) is None]
        found[role] = {"expected": expected, "absent": absent, "differ": differ, "repair": repair}
    return found


def twin_repair_statements(config: Any, inventory: dict[str, Any]) -> list[str]:
    """For each twin table a cut rebuild left without its expiry, the line the
    anchor's twin preview prints for it: the anchor's own expiry, on a table
    that exists."""
    names = datasets(config)
    found = anchor_tables(config, inventory)["twin"]
    return [anchor_preview_line(config.deployment.project, names["twin"], table, found["expected"][table])
            for table in found["repair"]]


def anchor_tables_report(config: Any, inventory: dict[str, Any]) -> list[str]:
    names = datasets(config)
    project = config.deployment.project
    lines = ["ANCHOR'S TABLES  the tables the anchor's retention preview expects to expire"]
    for role, found in anchor_tables(config, inventory).items():
        lines.append(f"  {role} {project}.{names[role]}: {len(found['expected'])} expected, "
                     f"{len(found['absent'])} absent, {len(found['differ'])} with another expiry")
        for table in found["absent"]:
            line = anchor_preview_line(project, names[role], table, found["expected"][table])
            if role == "twin":
                lines.append(f"    {table}: absent from the twin, which is disposable: leave it. The anchor's twin "
                             f"preview reads it as a table without an expiry and prints this line for it: {line}")
            else:
                lines.append(f"    {table}: absent from the live dataset, where the anchor writes it: stop and "
                             f"report it. The anchor's preview prints this line for it: {line}")
        for table, expected, value in found["differ"]:
            if table in found["repair"]:
                line = anchor_preview_line(project, names[role], table, expected)
                lines.append(f"    {table}: no partition expiry, the anchor's is {expected}: phase 88 dropped and "
                             "rebuilt this twin cohort table, and its twin retention did not run after. "
                             f"retention-twin.sql sets the anchor's expiry with the line the anchor's twin preview "
                             f"prints for it: {line} Then run the inventory and both previews again")
                continue
            lines.append(f"    {table}: partition expiry {value if value is not None else 'none'}, the anchor's "
                         f"is {expected}: stop and report it")
    return lines


def copy_table(at: datetime) -> str:
    """The copy of the asset link table before its columns are dropped, named
    as the anchor's phase 25 names its snapshots (`__pre_upgrade_`), by the
    UTC second of the inventory that wrote it, so no copy takes an earlier
    copy's name."""
    return f"{COPY_PREFIX}{at.astimezone(timezone.utc):%Y%m%d_%H%M%S}"


def earlier_copies(inventory: dict[str, Any]) -> list[str]:
    """The copies earlier attempts left in the snapshots dataset, oldest first."""
    return sorted(table for table in inventory["tables"].get("snapshots", ()) if table.startswith(COPY_PREFIX))


def schema_statements(config: Any, inventory: dict[str, Any], at: datetime) -> dict[str, str]:
    """The raw schema step for the columns that exist: the copy, its check
    against the table, the drop. Empty when no column of this release is left.

    The copy is a query: BigQuery copies no table by `bq cp` or in the console
    once a column of it was dropped, and a query works before and after. It
    has no IF NOT EXISTS, so a copy of that name that exists already fails
    the statement instead of standing in for the new one. The check compares
    the copy with the table on the columns' names and types and on every row
    with how often it occurs, and names the four columns the copy must hold."""
    names = datasets(config)
    project = config.deployment.project
    present = [column for column in added_columns() if column in inventory["columns"]]
    if not present:
        return {}
    source = _q(project, names["raw"], SOURCE_TABLE)
    name = copy_table(at)
    copy = _q(project, names["snapshots"], name)
    columns = ", ".join(f"'{column}'" for column in present)

    def counted(table: str) -> str:
        return f"SELECT TO_JSON_STRING(t) AS row_json, COUNT(*) AS copies FROM {table} AS t GROUP BY row_json"

    def described(dataset: str, table: str) -> str:
        return (f"SELECT column_name, data_type FROM {_q(project, dataset, 'INFORMATION_SCHEMA.COLUMNS')} "
                f"WHERE table_name = '{table}'")

    def only(first: str, second: str) -> str:
        return f"(SELECT COUNT(*) FROM ({first} EXCEPT DISTINCT {second}))"
    copy_rows, source_rows = counted(copy), counted(source)
    copy_columns, source_columns = described(names["snapshots"], name), described(names["raw"], SOURCE_TABLE)
    check = (
        "SELECT *, (copy_rows = source_rows AND copy_only_rows = 0 AND source_only_rows = 0 "
        f"AND schema_differences = 0 AND policy_columns = {len(present)}) AS verified FROM (SELECT "
        f"(SELECT COUNT(*) FROM {copy}) AS copy_rows, (SELECT COUNT(*) FROM {source}) AS source_rows, "
        f"{only(copy_rows, source_rows)} AS copy_only_rows, {only(source_rows, copy_rows)} AS source_only_rows, "
        f"{only(copy_columns, source_columns)} + {only(source_columns, copy_columns)} AS schema_differences, "
        f"(SELECT COUNT(*) FROM ({copy_columns}) WHERE column_name IN ({columns})) AS policy_columns);\n")
    return {
        "policy-copy": f"CREATE TABLE {copy} AS SELECT * FROM {source};\n",
        "policy-copy-check": check,
        # One statement for every column left, never one per column, so no
        # cut or refusal can come between two of them.
        "drop-columns": f"ALTER TABLE {source} "
                        + ", ".join(f"DROP COLUMN IF EXISTS {column}" for column in present) + ";\n",
    }


def copy_fit(inventory: dict[str, Any]) -> tuple[list[str], bool]:
    """(the lines, whether the copy and its check fit the runner's cap). A
    query that reads every column of a table is billed by the table's logical
    bytes, and by at least BILLING_MINIMUM for each table it names. The copy
    reads the table once; the check reads the table and the copy twice each,
    and seven small reads beside them. Nothing to copy fits; a size that could
    not be read does not."""
    if not [column for column in added_columns() if column in inventory["columns"]]:
        return ["COPY SIZE  not needed: no column of this release is left"], True
    size = inventory.get("source_bytes")
    if size is None:
        return [f"COPY SIZE  {SOURCE_TABLE}: its size could not be read, so whether the copy of step 4 and its "
                "check fit the runner's cap cannot be told: stop and report it. Steps 3 and 4 have changed "
                "nothing, and the files of step 4 are written empty"], False
    table = max(size, BILLING_MINIMUM)
    copy = table
    check = CHECK_TABLE_READS * table + CHECK_SMALL_READS * BILLING_MINIMUM
    fits = copy <= RUNNER_CAP and check <= RUNNER_CAP
    line = (f"COPY SIZE  {SOURCE_TABLE}: {size} logical bytes; the copy bills up to {copy} bytes and its check, "
            f"which reads the table and the copy twice each, up to {check}, against the runner's cap of "
            f"{RUNNER_CAP}: ")
    if fits:
        return [line + "fits"], True
    return [line + "does not fit: stop and report it. Steps 3 and 4 have changed nothing, and the files of "
            "step 4 are written empty"], False


def inventory_report(config: Any, inventory: dict[str, Any], records: Path, at: datetime) -> tuple[list[str], dict[str, str]]:
    names = datasets(config)
    project = config.deployment.project
    lines = [f"ROLLBACK INVENTORY  {RELEASE} over the anchor; read only, no statement below has been sent"]
    columns = inventory["columns"]
    lines.append(f"RAW COLUMNS  {project}.{names['raw']}.{SOURCE_TABLE}")
    for column in added_columns():
        lines.append(f"  {column}: {'present' if column in columns else 'absent'}")
    anchor = anchor_columns()
    lines.append("  the columns equal the anchor's raw spec" if columns == anchor else
                 f"  the columns differ from the anchor's raw spec ({len(columns)} found, {len(anchor)} in the spec)")
    lines.append("ADDED TABLES")
    for role, table in ADDED_TABLES:
        where = "marts" if role == "view" else role
        lines.append(f"  {role} {project}.{names[where]}.{table}: "
                     f"{'exists' if table in inventory['tables'][where] else 'absent'}")
    lines.append("EXPIRY  as INFORMATION_SCHEMA.TABLE_OPTIONS holds it")
    added = {table for _, table in ADDED_TABLES}
    for role in ("raw", "marts", "twin"):
        found = inventory["options"][role]
        lines.append(f"  {role} {project}.{names[role]}: {len(found)} table(s) with an option")
        for table in sorted(found):
            values = ", ".join(f"{name}={found[table][name]}" for name in OPTIONS if name in found[table])
            mark = " (added by this release)" if table in added else ""
            lines.append(f"    {table}: {values}{mark}")
            if table in added and found[table].get("expiration_timestamp") is not None and role != "twin":
                lines.append(f"    {table}: a table expiry, which the anchor's never-expire guard refuses; "
                             "no statement below clears it, the operator decides")
    lines.extend(anchor_tables_report(config, inventory))
    lines.extend(records_report(config, records)[0])
    live, twin = retention_statements(config, inventory)
    repair = twin_repair_statements(config, inventory)
    size, fits = copy_fit(inventory)
    schema = schema_statements(config, inventory, at) if fits else {}
    sql = {"retention-live": "".join(f"{line}\n" for line in live),
           "retention-twin": "".join(f"{line}\n" for line in (*twin, *repair)), **schema}
    lines.append(f"RETENTION STATEMENTS  live: {len(live)}, twin: {len(twin)}; from the tables' real options")
    lines.extend(f"  {line}" for line in (*live, *twin))
    if repair:
        lines.append(f"TWIN REPAIR  {len(repair)} statement(s), in retention-twin.sql after the twin's: the anchor's "
                     "expiry on twin cohort tables a cut rebuild left without one")
        lines.extend(f"  {line}" for line in repair)
    lines.extend(size)
    lines.append("SCHEMA STATEMENTS" + ("" if schema else "  none: no column of this release is left" if fits
                                        else "  none written: the copy or its check does not fit, see COPY SIZE"))
    for name in SCHEMA_FILES:
        lines.extend(f"  {line}" for line in schema.get(name, "").splitlines())
    copies = earlier_copies(inventory)
    lines.append(f"EARLIER COPIES  {project}.{names['snapshots']}: "
                 + (", ".join(copies) + "; keep every one, never write over or drop one" if copies else "none"))
    held = inventory.get("copy_columns", {})
    for copy in copies:
        columns = [column for column in added_columns() if column in held.get(copy, ())]
        lines.append(f"  {copy}: " + (f"holds {', '.join(columns)}" if columns else "holds no column of this release"))
    return lines, {name: sql.get(name, "") for name in SQL_FILES}


def _count(row: dict[str, Any], key: str) -> int | None:
    """A count the publication read returned, or None when it holds none."""
    value = row.get(key)
    if isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def table_verdict(row: dict[str, Any] | None, exists: bool) -> tuple[str, tuple[Any, Any] | None]:
    """(what one of the anchor's tables shows, its (run id, as_of) or None).

    The kinds: "missing" (not in the table list), "unread" (listed, but the
    publication read returned no count for it), "empty" (listed and read with
    no rows), "mixed" (rows without a run id or an as_of, or more than one of
    either; COUNT(DISTINCT) leaves out NULLs, so the rows that carry one are
    counted against all rows) and "one" (one run id and one as_of on every row)."""
    if not exists:
        return "missing", None
    if row is None:
        return "unread", None
    counts = {key: _count(row, key) for key in ("row_count", "run_rows", "run_ids", "as_of_rows", "as_of_days")}
    if counts["row_count"] is None:
        return "unread", None
    if counts["row_count"] == 0:
        return "empty", None
    if (counts["run_rows"] != counts["row_count"] or counts["as_of_rows"] != counts["row_count"]
            or counts["run_ids"] != 1 or counts["as_of_days"] != 1
            or not row.get("run_id") or not row.get("as_of")):
        return "mixed", None
    return "one", (row["run_id"], str(row["as_of"]))


def publication_verdict(rows: dict[str, dict[str, Any]], existing: set[str],
                        expect_run_id: str | None = None, expect_as_of: str | None = None) -> tuple[bool, str]:
    """(the anchor's eight are one publication, the line that says so or why not).
    With EXPECT_RUN_ID or EXPECT_AS_OF the one run id or as_of must be that one."""
    verdicts = {table: table_verdict(rows.get(table), table in existing) for table in ANCHOR_REPORTING_DDL}
    problems = [f"{table} {kind}" for table, (kind, _) in verdicts.items() if kind in ("missing", "unread", "mixed")]
    pairs = {pair for kind, pair in verdicts.values() if kind == "one"}
    if not problems and len(pairs) == 1:
        (run_id, as_of), = pairs
        empty = sorted(table for table, (kind, _) in verdicts.items() if kind == "empty")
        if expect_run_id is not None and run_id != expect_run_id:
            return False, (f"the anchor's eight tables do not carry one run id and one as_of: they carry {run_id}, "
                           f"not {expect_run_id}")
        if expect_as_of is not None and as_of != expect_as_of:
            return False, (f"the anchor's eight tables do not carry one run id and one as_of: they carry the as_of "
                           f"{as_of}, not {expect_as_of}")
        return True, (f"the anchor's eight tables: one run id {run_id}, one as_of {as_of}"
                      + (f"; read and empty: {', '.join(empty)}" if empty else ""))
    if not problems and not pairs:
        problems.append("no table holds rows, so none names the run")
    if len(pairs) > 1:
        problems.append(f"the tables with rows name {len(pairs)} runs or days")
    return False, f"the anchor's eight tables do not carry one run id and one as_of: {'; '.join(problems)}"


def published_report(config: Any, read: Reader, expect_run_id: str | None = None) -> tuple[list[str], bool]:
    names = datasets(config)
    project = config.deployment.project
    existing = {row["table_name"] for row in read(checked(tables_sql(project, names["reporting"])))}
    tables = published_tables()
    present = [table for table in tables if table in existing]
    rows: dict[str, dict[str, Any]] = {}
    if present:
        publication = checked(publication_sql(project, names["reporting"], tuple(present)))
        rows = {row["table_name"]: row for row in read(publication, cap=PUBLICATION_READ_CAP)}
    added = set(added_reporting())
    lines = [f"PUBLISHED  {project}.{names['reporting']}"]
    run_ids: list[str] = []
    for table in tables:
        mark = " [added by this release: the anchor does not write it, stale from the rollback on]" \
            if table in added else ""
        kind, pair = table_verdict(rows.get(table), table in existing)
        row = rows.get(table, {})
        if kind == "missing":
            lines.append(f"  {table}: absent{mark}")
            continue
        if kind == "unread":
            lines.append(f"  {table}: exists, but the read returned no count for it{mark}")
            continue
        if kind == "empty":
            lines.append(f"  {table}: exists, empty: no rows, so no run id and no as_of{mark}")
            continue
        count = _count(row, "row_count")
        run_id = row.get("run_id")
        detail = "" if kind == "one" else (
            f" (mixed: {_count(row, 'run_rows')} rows with a run id, {_count(row, 'run_ids')} run id(s), "
            f"{_count(row, 'as_of_rows')} rows with an as_of, {_count(row, 'as_of_days')} as_of day(s))")
        lines.append(f"  {table}: exists, {count} rows, run id {run_id}, as_of {row.get('as_of')}{detail}{mark}")
        if isinstance(run_id, str) and _RUN_ID.fullmatch(run_id) and run_id not in run_ids:
            run_ids.append(run_id)
    single, verdict = publication_verdict(rows, existing, expect_run_id)
    lines.append(f"  {verdict}")
    lines.append(f"  the six tables this release added: {', '.join(sorted(added))}; "
                 "emptying one is the owner's decision")
    if run_ids:
        lines.append("RUNS  the ledger's exit row of each run id above")
        for row in read(checked(ledger_sql(project, names["ops"], run_ids))):
            lines.append(f"  {row.get('run_id')}: {row.get('status')}, image {row.get('image_digest')}, "
                         f"as_of {row.get('as_of')}, report {row.get('report_uri')}")
    return lines, single


def read_publication(config: Any, read: Reader) -> tuple[set[str], dict[str, dict[str, Any]]]:
    """The two reads `published` makes: the reporting table list, then the
    publication read of the published tables in it."""
    names = datasets(config)
    project = config.deployment.project
    existing = {row["table_name"] for row in read(checked(tables_sql(project, names["reporting"])))}
    present = [table for table in published_tables() if table in existing]
    rows: dict[str, dict[str, Any]] = {}
    if present:
        publication = checked(publication_sql(project, names["reporting"], tuple(present)))
        rows = {row["table_name"]: row for row in read(publication, cap=PUBLICATION_READ_CAP)}
    return existing, rows


# The record the anchor's phase 65 writes, one `key: value` line each in this
# order (anchor deploy/phases/65-config.sh:54-67), and the fields of it a
# launch after it must carry from this release's record: the secret pin and
# the deployment. The anchor writes its own image and time; it records the
# config object's current generation and the launching operator.
ANCHOR_RECORD_KEYS = ("deployed_at_utc", "project", "region", "config_uri", "config_generation", "image",
                      "sm_resource", "sm_version", "oauth_publishing_status", "operator")
KEPT_RECORD_FIELDS = ("sm_resource", "sm_version", "project", "region", "config_uri")
_RECORD_TIME = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z")
_RECORD_GENERATION = re.compile(r"'[0-9]+'")


def _record_fields(text: str) -> list[tuple[str, str]] | None:
    """Each line of a deployment record as (key, value), or None when the text
    is not whole `key: value` lines."""
    if not text.endswith("\n"):
        return None
    fields = []
    for line in text[:-1].split("\n"):
        key, separator, value = line.partition(": ")
        if not separator or not key or not value:
            return None
        fields.append((key, value))
    return fields


def anchor_record_report(source: Path, copy: Path, records: Path, project: str) -> tuple[str, bool] | None:
    """None when COPY is not in the form of the anchor's phase 65 record;
    otherwise (the line, whether it keeps this release's pin and deployment
    from SOURCE, names the anchor of rollback-anchor.txt and was written after
    SOURCE)."""
    import yaml

    try:
        text = copy.read_text(encoding="utf-8")
        parsed = yaml.safe_load(text)
    except (UnicodeDecodeError, yaml.YAMLError):
        return None
    fields = _record_fields(text)
    if fields is None or [key for key, _ in fields] != list(ANCHOR_RECORD_KEYS) or not isinstance(parsed, dict):
        return None
    record = dict(fields)
    if not _RECORD_TIME.fullmatch(record["deployed_at_utc"]) or \
            not _RECORD_GENERATION.fullmatch(record["config_generation"]):
        return None
    try:
        baseline = dict(_record_fields(source.read_text(encoding="utf-8")) or [])
    except UnicodeDecodeError:
        baseline = {}
    differences = [f"{key} {record[key]}, this release's record {baseline.get(key, 'none')}"
                   for key in KEPT_RECORD_FIELDS if record[key] != baseline.get(key)]
    if record["project"] == baseline.get("project") and record["project"] != project:
        differences.append(f"project {record['project']}, the config's {project}")
    if parsed.get("sm_resource") != SECRET_NAME or not str(parsed.get("sm_version", "")).isdigit():
        differences.append(f"not a pin of {SECRET_NAME} with a numeric version, as the anchor's phase 30 reads it")
    anchor = anchor_digest(records)
    if anchor is None:
        differences.append(f"no anchor_digest in {records / 'rollback-anchor.txt'} to hold its image to")
    elif record["image"] != anchor:
        differences.append(f"image {record['image']}, not anchor_digest {anchor} of rollback-anchor.txt")
    written, before = record["deployed_at_utc"], baseline.get("deployed_at_utc", "")
    if not _RECORD_TIME.fullmatch(before) or written <= before:
        differences.append(f"written at {written}, not after this release's record ({before or 'no time'})")
    if differences:
        return ("the record the anchor's phase 65 writes, without this release's pin and deployment or the "
                f"anchor's image: {'; '.join(differences)}"), False
    return (f"the record the anchor's phase 65 wrote at {written} on an earlier launch from this clone; it keeps "
            f"this release's pin, {SECRET_NAME} version {record['sm_version']}, its project, region and config "
            f"URI, and names the anchor {record['image']}"), True


def pin_report(records: Path, clone: Path, project: str) -> tuple[list[str], bool]:
    """Whether the rollback clone holds this release's deployment record, one
    the anchor's phase 30 accepts (anchor deploy/phases/30-secret.sh:68-83),
    or, after a launch that passed the anchor's phase 65, the anchor's record
    with this release's pin and deployment (anchor_record_report)."""
    import yaml

    source = records / "deployment.yaml"
    copy = clone / "deployments" / project / "deployment.yaml"
    head = f"PIN  {copy}"
    if copy.is_symlink() or not copy.is_file():
        return [f"{head}: missing or not a regular file; copy deployments/{project}/deployment.yaml into the "
                "rollback clone, as Before you start says"], False
    if source.is_symlink() or not source.is_file():
        return [f"{head}: not the bytes of {source}; copy it again"], False
    if source.read_bytes() != copy.read_bytes():
        # An earlier launch from the clone that passed the anchor's phase 65
        # replaced the copy with the anchor's own record.
        rewritten = anchor_record_report(source, copy, records, project)
        if rewritten is None:
            return [f"{head}: not the bytes of {source}, nor the record the anchor's phase 65 writes; "
                    "copy it again"], False
        line, passed = rewritten
        return [f"{head}: {line}"], passed
    try:
        record = yaml.safe_load(copy.read_text(encoding="utf-8"))
    except (UnicodeDecodeError, yaml.YAMLError):
        record = None
    if not isinstance(record, dict) or record.get("sm_resource") != SECRET_NAME:
        return [f"{head}: does not name the pinned secret {SECRET_NAME}"], False
    version = str(record.get("sm_version", ""))
    if not version.isdigit():
        return [f"{head}: does not hold a numeric pinned secret version"], False
    return [f"{head}: the bytes of this release's record; it pins {SECRET_NAME} version {version}"], True


def launch_day_report(args: Any, config: Any, read: Reader, at: datetime) -> tuple[list[str], str | None]:
    """(the lines launch-day prints, the launch day, or None for a stop; in
    plan mode "PLAN" once the checks that need no read pass)."""
    stop = "stop and report it: steps 3 and 4 have changed nothing"
    relative = [f"--{name.replace('_', '-')}" for name in LAUNCH_PATHS if not Path(getattr(args, name)).is_absolute()]
    if relative:
        return [f"LAUNCH DAY  not absolute: {', '.join(relative)}; the anchor's commands run from the rollback "
                "clone and read the same variables", stop], None
    clone = Path(args.clone)
    sources = [clone / "src/pmax_pack" / name for name in ("config.py", "extract.py")]
    if not clone.joinpath("deploy/deploy.sh").is_file() or not all(path.is_file() for path in sources):
        return [f"LAUNCH DAY  {clone} is not the rollback clone's product root", stop], None
    if not Path(args.credential_file).is_file():
        return [f"LAUNCH DAY  no credential file at {args.credential_file}", stop], None
    lines, pinned = pin_report(args.records, clone, config.deployment.project)
    if not pinned:
        return [*lines, stop], None
    anchor = anchor_config.anchor_parser(str(clone)).load_config(args.config, run_date=at.date())
    storage = getattr(anchor, "storage", "window")
    lines.append(f"LAUNCH DAY  storage {storage}, as the anchor's parser in the rollback clone reads {args.config}")
    existing, rows = read_publication(config, read)
    if args.plan:
        return [*lines, "PLAN  then LAUNCH_DAY: the published as_of on window; on incremental the current UTC day, "
                        "with the anchor's history rebuild of it"], "PLAN"
    single, verdict = publication_verdict(rows, existing)
    lines.append(f"  {verdict}")
    if not single:
        return [*lines, stop], None
    (_, as_of), = {pair for kind, pair in (table_verdict(rows.get(table), table in existing)
                                           for table in ANCHOR_REPORTING_DDL) if kind == "one"}
    if storage != "incremental":
        lines.append(f"  window: the anchor's phase 70 rebuilds the published day {as_of}")
        return [*lines, f"LAUNCH_DAY  {as_of}"], as_of
    today = at.astimezone(timezone.utc).date()
    if date.fromisoformat(as_of) > today:
        return [*lines, f"  incremental: the published as_of {as_of} is later than the current UTC day "
                        f"{today.isoformat()}", stop], None
    lines.append(f"  incremental: the current UTC day {today.isoformat()}, no earlier than the published as_of "
                 f"{as_of}; launch early enough that phase 70 ends before UTC midnight")
    accepted, route = anchor_config.history_route(str(clone), args.config, today)
    lines.append(f"  {route}")
    if not accepted:
        return [*lines, stop], None
    return [*lines, f"LAUNCH_DAY  {today.isoformat()}"], today.isoformat()


def drill_sql(project: str, ops: str, since: str) -> str:
    """The last exit row of every run of a phase 75 drill with a ledger row
    since an hour before SINCE by the operator's clock, which may run ahead of
    the job's, with its lease SKIPPED event and its publish result."""
    if not _SINCE.fullmatch(since):
        raise SystemExit(f"rollback_inventory: --since is not a UTC time of the form 2026-12-15T09:00:00Z: {since!r}")
    window = f"event_ts >= TIMESTAMP_SUB(TIMESTAMP('{since}'), INTERVAL 1 HOUR)"
    drill = f"REGEXP_CONTAINS(run_id, r'{DRILL_PATTERN}')"
    runs, events, stages = _q(project, ops, "runs"), _q(project, ops, "lease_events"), _q(project, ops, "stages")
    return ("SELECT run_id, status, mode, image_digest, report_uri, as_of, finished_at, "
            "IFNULL(lease_skipped, FALSE) AS lease_skipped, publish_status FROM "
            "(SELECT run_id, status, mode, image_digest, report_uri, CAST(as_of_date AS STRING) AS as_of, "
            f"FORMAT_TIMESTAMP('{TIMESTAMP_FORMAT}', event_ts, 'UTC') AS finished_at FROM {runs} "
            f"WHERE event = 'EXITED' AND {window} AND {drill} "
            "QUALIFY ROW_NUMBER() OVER (PARTITION BY run_id ORDER BY event_ts DESC) = 1) AS exited "
            f"LEFT JOIN (SELECT DISTINCT run_id, TRUE AS lease_skipped FROM {events} "
            f"WHERE event = 'SKIPPED' AND {window} AND {drill}) "
            "AS skipped USING (run_id) "
            f"LEFT JOIN (SELECT run_id, status AS publish_status FROM {stages} WHERE stage = 'publish' "
            f"AND status != 'STARTED' AND {window} AND {drill} "
            "QUALIFY ROW_NUMBER() OVER (PARTITION BY run_id ORDER BY event_ts DESC) = 1) AS publish USING (run_id)")


def _flag(value: Any) -> bool:
    return value is True or str(value).lower() == "true"


def anchor_run_day(run_id: Any) -> str | None:
    """The day a run id of the anchor's drill form names, or None when it is
    not of that form or the day is not a date written as YYYY-MM-DD."""
    match = ANCHOR_RUN_ID.fullmatch(run_id) if isinstance(run_id, str) else None
    if match is None:
        return None
    try:
        return match.group(1) if date.fromisoformat(match.group(1)).isoformat() == match.group(1) else None
    except ValueError:
        return None


def report_location(config: Any, run_id: str) -> str:
    """Where the anchor writes the report of RUN_ID: the config's report
    bucket, reports/, the deployment (the project) and the run id
    (anchor src/pmax_pack/report.py:221-223 and 662, src/pmax_pack/cli.py:1638)."""
    return f"gs://{config.buckets.report_bucket}/reports/{config.deployment.project}/{run_id}.md"


def latest_drill(rows: list[dict[str, Any]], since: str, image: str,
                 location: Callable[[str], str]) -> tuple[list[str], dict[str, Any] | None]:
    """(lines, the winner or None) of the latest drill started at or after
    SINCE (its suffix carries the operator's UTC second, the clock SINCE was
    read from): one owner and one contender, one a SUCCESS and one a SKIPPED
    with its lease event, whose winner is a run of IMAGE with a successful
    publish, a run id of the anchor's form whose day is its as_of, and the
    report LOCATION gives for its run id."""
    floor = since.replace("-", "").replace(":", "").replace("T", "")[:14]
    drills: dict[tuple[str, str], list[tuple[str, dict[str, Any]]]] = {}
    for row in rows:
        match = DRILL_RUN.search(str(row.get("run_id") or ""))
        if match and match.group(2) >= floor:
            drills.setdefault((match.group(2), match.group(3)), []).append((match.group(1), row))
    if not drills:
        return [f"DRILL  none started at or after {since}"], None
    key = max(drills)
    found = sorted(drills[key], key=lambda item: item[0], reverse=True)
    lines = [f"DRILL  suffix {key[0]}-{key[1]}, the latest of {len(drills)} since {since}"]
    for role, row in found:
        lines.append(f"  {'owner' if role == 'ldo' else 'contender'} {row.get('run_id')}: {row.get('status')}"
                     + (", lease SKIPPED" if _flag(row.get("lease_skipped")) else ""))
    roles = sorted(role for role, _ in found)
    winners = [row for _, row in found if row.get("status") == "SUCCESS"]
    skipped = [row for _, row in found if row.get("status") == "SKIPPED" and _flag(row.get("lease_skipped"))]
    if roles != ["ldc", "ldo"] or len(winners) != 1 or len(skipped) != 1:
        lines.append("  not one owner and one contender, one a SUCCESS and one a SKIPPED with its lease event")
        return lines, None
    winner = winners[0]
    run_id = str(winner.get("run_id"))
    lines.append(f"WINNER  {run_id}, image {winner.get('image_digest')}, mode {winner.get('mode')}, "
                 f"day {winner.get('as_of')}, publish {winner.get('publish_status')}, report {winner.get('report_uri')}")
    named = anchor_run_day(run_id)
    expected = location(run_id)
    problems = [reason for passed, reason in (
        (winner.get("image_digest") == image, f"its image is not {image}"),
        (winner.get("mode") == "run", "it is not a run"),
        (bool(winner.get("as_of")), "it names no day"),
        (winner.get("publish_status") == "SUCCESS", "its publish did not succeed"),
        (str(winner.get("report_uri") or "").startswith("gs://"), "it names no report"),
        (named is not None, "its run id is not of the form run-<day>-<start>-<ldo or ldc>-<suffix> the anchor "
                            "gives a drill run"),
        (named is None or named == str(winner.get("as_of")),
         f"its run id names the day {named}, not its as_of {winner.get('as_of')}"),
        (winner.get("report_uri") == expected, f"its report is not {expected}, the object the anchor writes for it"),
    ) if not passed]
    for problem in problems:
        lines.append(f"  the winner does not hold: {problem}")
    return lines, None if problems else winner


def winner_report(winner: dict[str, Any], location: str, fetch: Callable[[str], str]) -> tuple[list[str], bool]:
    """Downloads LOCATION, never a location the ledger names, and holds it to
    the checks of a passing report of the winner's run: PASS, 0 hard failures,
    its run id, mode run, not a dry run and its as_of."""
    run_id, as_of = str(winner["run_id"]), str(winner["as_of"])
    try:
        text = fetch(location)
    except Exception as exc:  # noqa: BLE001 - any failed download is a stop, said with its first line
        reason = (str(exc).splitlines() or [""])[0]
        return [f"REPORT  {location}: could not be read ({type(exc).__name__}: {reason})"], False
    try:
        check_report(text, run_id=run_id, day=date.fromisoformat(as_of))
    except ProofStop as exc:
        return [f"REPORT  {location}: {exc}"], False
    return [f"REPORT  {location}: PASS, 0 hard failures, run {run_id}, mode run, not a dry run, as of {as_of}"], True


def report_reader(config: Any, operator: Callable[[], Any] | None = None) -> Callable[[str], str]:
    """Downloads one report object as the verified operator, impersonation
    off, the check bigquery_reader makes: a download, nothing written."""
    def fetch(location: str) -> str:
        from google.cloud import storage
        from pmax_pack.retention import verify_operator_credentials

        bucket, separator, name = location.removeprefix("gs://").partition("/")
        if not location.startswith("gs://") or not separator or not bucket or not name:
            raise ValueError(f"not an object location: {location}")
        verified = (operator or verify_operator_credentials)()
        client = storage.Client(project=config.deployment.project, credentials=verified.credentials)
        return client.bucket(bucket).blob(name).download_as_text(encoding="utf-8")
    return fetch


def drill_report(config: Any, rows: list[dict[str, Any]], since: str, image: str, read: Reader,
                 fetch: Callable[[str], str]) -> tuple[list[str], bool]:
    """The drill, the winner's report, then the anchor's eight tables on the
    winner's run id and as_of. A part that fails ends the read there."""
    lines, winner = latest_drill(rows, since, image, lambda run_id: report_location(config, run_id))
    if winner is None:
        return lines, False
    report, passing = winner_report(winner, report_location(config, str(winner["run_id"])), fetch)
    lines.extend(report)
    if not passing:
        return lines, False
    existing, published = read_publication(config, read)
    single, verdict = publication_verdict(published, existing, str(winner["run_id"]), str(winner["as_of"]))
    lines.append(f"PUBLISHED  {verdict}")
    return lines, single


def plan_reader(sent: list[str]) -> Reader:
    """Plan mode: print each read, answer nothing, need no Google Cloud."""
    def read(sql: str, cap: int = READ_CAP) -> list[dict[str, Any]]:
        sent.append(sql)
        print(f"PLAN  read {sql}", flush=True)
        return []
    return read


def write_sql(directory: Path, files: dict[str, str]) -> None:
    """Every file of SQL_FILES, the ones with nothing to run empty."""
    directory.mkdir(parents=True, exist_ok=True)
    for name in SQL_FILES:
        text = files.get(name, "")
        (directory / f"{name}.sql").write_text(text, encoding="utf-8")
        print(f"WROTE  {directory / (name + '.sql')}" + ("" if text else ": empty, nothing to run"), flush=True)


def _print(lines: Iterable[str]) -> None:
    for line in lines:
        print(line, flush=True)


def main(argv: list[str], *, reader: Reader | None = None, operator: Callable[[], Any] | None = None,
         now: Callable[[], datetime] | None = None, fetch: Callable[[str], str] | None = None) -> int:
    at = (now or (lambda: datetime.now(timezone.utc)))()
    parser = argparse.ArgumentParser(prog="rollback_inventory.py")
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("inventory", "published", "drill", "launch-day"):
        command = sub.add_parser(name)
        command.add_argument("--config", required=True, help="the deployment's config file")
        command.add_argument("--day", default=at.astimezone(timezone.utc).date().isoformat())
        command.add_argument("--plan", action="store_true", help="print the reads; send none")
        if name == "inventory":
            command.add_argument("--records", required=True, type=Path, help="deployments/<project>")
            command.add_argument("--sql-dir", type=Path, help="write each list of statements to a file here")
        if name == "published":
            command.add_argument("--expect-run-id", help="the run id the anchor's eight tables must carry")
        if name == "launch-day":
            command.add_argument("--records", required=True, type=Path, help="deployments/<project>")
            command.add_argument("--clone", required=True, help="the rollback clone's product root, absolute")
            command.add_argument("--credential-file", required=True, help="the deployment's credential, absolute; "
                                 "never opened")
            command.add_argument("--evidence", required=True, help="the operator's evidence folder, absolute")
        if name == "drill":
            command.add_argument("--since", required=True, help="UTC time step 5 started, 2026-12-15T09:00:00Z")
            command.add_argument("--image", required=True, help="the image the winner must have run")
    args = parser.parse_args(argv)
    from pmax_pack.config import load_config

    config = load_config(args.config)
    day = date.fromisoformat(args.day)
    if args.command == "drill":
        sql = checked(drill_sql(config.deployment.project, datasets(config)["ops"], args.since))
        if not args.plan:
            # One check of the operator, for the ledger reads and the report's download.
            from functools import cache
            from pmax_pack.retention import verify_operator_credentials
            operator = cache(operator or verify_operator_credentials)
    if args.command == "inventory":
        # The continuation first: on one it cannot read, no credential is
        # checked, nothing is read and no file is written.
        continuation, known = records_report(config, args.records)
        if not known:
            _print(continuation)
            return 1
    if reader is None:
        reader = plan_reader([]) if args.plan else bigquery_reader(config, day, operator)
    if args.command == "launch-day":
        lines, launch_day = launch_day_report(args, config, reader, at)
        _print(lines)
        return 0 if launch_day else 1
    if args.command == "published":
        lines, single = published_report(config, reader, args.expect_run_id)
        _print(lines)
        return 0 if single or args.plan else 1
    if args.command == "drill":
        rows = reader(sql)
        if args.plan:
            where = report_location(config, "<the winner's run id>")
            print(f"PLAN  then download {where} as the operator, and read the anchor's eight tables as "
                  "published does", flush=True)
            return 0
        lines, bound = drill_report(config, rows, args.since, args.image, reader,
                                    fetch or report_reader(config, operator))
        _print(lines)
        return 0 if bound else 1
    inventory = read_inventory(config, reader)
    if args.plan:
        _print(continuation)
        print("PLAN  then one statement for each added table that exists and carries a partition expiry, live and "
              "on the twin, the anchor's expiry on twin cohort tables a cut rebuild left without one, and the raw "
              "schema statements for the columns that exist when the copy and its check fit the runner's cap",
              flush=True)
        return 0
    lines, files = inventory_report(config, inventory, args.records, at)
    _print(lines)
    if args.sql_dir is not None:
        write_sql(args.sql_dir, files)
    # Written empty above, the files of step 4 cannot be run; the exit says stop.
    return 0 if copy_fit(inventory)[1] else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
