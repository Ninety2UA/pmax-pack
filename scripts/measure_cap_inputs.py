#!/usr/bin/env python3
"""Gather what the byte caps of nine manifest steps are derived from. Read only.

Nine billed steps of this release still carry the caps they were first given:
the five breakdown mart builds, the asset approvals mart and three assertions
(STEPS). A cap bounds a script whole, so a cap is derived on the step's
total: four times its estimated bill, the sum over its statements, never
below its floor, 10 MiB for each table each statement reads (and at least
10 MiB a statement) summed the same way. This script gathers the inputs of that derivation from the
live project and writes them to a private record; it changes no cap.

    uv run python scripts/measure_cap_inputs.py --config CONFIG.yaml [--as-of YYYY-MM-DD] [--plan]

It renders each step through the runner's own `render` with the config and
the run context phase 68 uses (as_of, the reporting window before it), splits
it as the runner's dry run does (`dry_run_statements`), and then, as the
operator (user ADC, impersonation off, the check `pmax-pack retention
--apply` makes):

- dry-runs every statement: the bytes it would process on today's tables
  (free; an estimate for a clustered table is an upper bound, and a
  statement that reads a table the upgrade has not created yet gets no
  estimate, only the reason);
- reads the metadata of every table the statements read, a view expanded to
  its tables (free): whether it exists, rows, logical bytes, partitioning,
  clustering and columns;
- dry-runs one SELECT of each column of each table that exists, over each
  read range of its partition column (free): the size of every column a
  step can scan, as the window, the as_of day or the history up to as_of;
- reads INFORMATION_SCHEMA.PARTITIONS once per dataset those tables are in
  (billed, each capped at READ_CAP): rows and logical bytes per partition,
  the earliest and latest partition (history depth) and the partitions each
  read range covers.

Every job carries the pack's labels (stage `cap-inputs`) and a byte cap: the
billed reads READ_CAP each, the dry runs the pack's 10 GiB default, so a dry
run is never refused below a figure a step could bill. Before anything is
sent it prints the upper cost in bytes, the sum of the billed reads' caps.
`--plan` prints what would be sent and sends nothing.

The record goes to deployments/cap-inputs-<UTC date>/cap-inputs.json
(`--out` for another path), private and never published, and an existing
record is never overwritten. It names tables by dataset and table, without
the project. What the script prints is counts and step names only: no
project, account or figure of account data.
"""
from __future__ import annotations

import argparse
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sys
from types import SimpleNamespace
from typing import Any

PRODUCT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PRODUCT / "deploy" / "lib"))
import release_proof  # noqa: E402

# The steps whose caps were never derived from measured inputs.
STEPS = (
    "build_mart_placement", "build_mart_search_term", "build_mart_country", "build_mart_product",
    "build_mart_product_group", "build_mart_asset_approvals", "assert_breakdown_cost_bound",
    "assert_breakdown_not_loaded", "assert_asset_approvals_verified",
)
STAGE = "cap-inputs"
# The cap of each billed read: one INFORMATION_SCHEMA view bills at least
# 10 MiB, and the release proof's reads of one view use the same cap.
READ_CAP = release_proof.READ_CAP
RECORD = "cap-inputs.json"
RULE = ("cap = 4 x the estimated bill of the step, a script's total once per script, never below "
        "its floor of 10 MiB for each table each statement reads, summed over its statements")
QUALIFIED = re.compile(r"`([A-Za-z0-9_-]+)\.([A-Za-z0-9_]+)\.([A-Za-z0-9_]+)`")
DAY_PARTITION = re.compile(r"[0-9]{8}")
ADDRESS = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+")


def run_context(config: Any, day: date) -> SimpleNamespace:
    """The run context phase 68 renders with: the night of `day`."""
    return SimpleNamespace(as_of=day, window_start=day - timedelta(days=config.reporting_window_days),
                           run_id=f"{STAGE}-{day.isoformat()}")


def statement_refs(sql: str, views: dict[tuple[str, str], frozenset[tuple[str, str]]]
                   ) -> frozenset[tuple[str, str]]:
    """The (dataset, table) pairs one statement names; a view stands for
    the tables it reads, as the release proof counts them."""
    found: set[tuple[str, str]] = set()
    for _, dataset, table in QUALIFIED.findall(sql):
        found |= views.get((dataset, table), {(dataset, table)})
    return frozenset(found)


def measured_steps(manifest: Any, config: Any, ctx: Any) -> list[dict[str, Any]]:
    """Each of STEPS with its cap, floor and sources, and its statements as
    the runner's dry run splits them, each with the tables it reads."""
    from pmax_pack.runner import render
    from pmax_pack.statements import dry_run_statements

    views: dict[tuple[str, str], frozenset[tuple[str, str]]] = {}
    for step in manifest.steps:
        if step.kind == "view":
            own = (str(getattr(config.datasets, step.target_dataset)), step.name)
            views[own] = statement_refs(render(step, config, ctx), views) - {own}
    reads = release_proof.manifest_reads(manifest)
    sources = release_proof.step_sources(manifest, reads)
    by_name = {step.name: step for step in manifest.steps}
    found = []
    for name in STEPS:
        step = by_name[name]
        found.append({
            "name": name, "kind": step.kind, "cap": step.maximum_bytes_billed,
            "floor": release_proof.bill_floor(reads[name]), "sources": list(sources[name]),
            "statements": [{"number": number, "sql": sql, "tables": statement_refs(sql, views)}
                           for number, sql in dry_run_statements(render(step, config, ctx))],
        })
    return found


def read_tables(steps: list[dict[str, Any]]) -> list[tuple[str, str]]:
    return sorted(set().union(*(statement["tables"] for step in steps for statement in step["statements"])))


def scopes(config: Any, ctx: Any) -> dict[str, tuple[date | None, date]]:
    """The read ranges of a day-partitioned table: the build window, the
    published window, the as_of day, and the history up to as_of."""
    day = ctx.as_of
    return {"window": (ctx.window_start, day),
            "published": (day - timedelta(days=config.reporting_window_days), day - timedelta(days=1)),
            "as_of": (day, day), "history": (None, day)}


# The read ranges a column is sized over, by partition column: a fact table is
# read over the window, a snapshot table on the as_of day and over its history.
COLUMN_SCOPES = {"date": ("window",), "snapshot_date": ("as_of", "history")}


def partitions_sql(project: str, dataset: str, tables: Iterable[str]) -> str:
    names = ", ".join(f"'{table}'" for table in sorted(tables))
    return ("SELECT table_name, partition_id, total_rows, total_logical_bytes "
            f"FROM `{project}.{dataset}.INFORMATION_SCHEMA.PARTITIONS` WHERE table_name IN ({names})")


def billed_reads(project: str, tables: list[tuple[str, str]]) -> list[tuple[str, str, int]]:
    """Every billed read, as (dataset, sql, cap): one partition read per dataset."""
    datasets: dict[str, list[str]] = {}
    for dataset, table in tables:
        datasets.setdefault(dataset, []).append(table)
    return [(dataset, partitions_sql(project, dataset, names), READ_CAP) for dataset, names in sorted(datasets.items())]


def column_sql(project: str, dataset: str, table: str, column: str, field: str | None,
               scope: tuple[date | None, date] | None) -> str:
    sql = f"SELECT `{column}` FROM `{project}.{dataset}.{table}`"
    if scope is None or field is None:
        return sql
    first, last = scope
    if first is None:
        return sql + f" WHERE {field} <= DATE '{last.isoformat()}'"
    return sql + f" WHERE {field} BETWEEN DATE '{first.isoformat()}' AND DATE '{last.isoformat()}'"


def role_of(config: Any, dataset: str) -> str:
    """The config's name for a dataset, so the output names no dataset."""
    for name, value in vars(config.datasets).items():
        if value == dataset:
            return name
    return "another"


def default_out(now: datetime) -> Path:
    """The record's place, as the source characterization's was chosen: a
    folder of the UTC date under the private deployments folder."""
    return PRODUCT / "deployments" / f"cap-inputs-{now.astimezone(timezone.utc).date().isoformat()}" / RECORD


class Scrubber:
    """Takes the project, the accounts and any address out of a text."""

    def __init__(self, config: Any) -> None:
        self.project = str(config.deployment.project)
        accounts = {str(account) for account in config.accounts}
        if getattr(config, "mcc", None):
            accounts.add(str(config.mcc))
        self.accounts = sorted(accounts, key=len, reverse=True)

    def __call__(self, text: str) -> str:
        text = ADDRESS.sub("<address>", text).replace(self.project, "<project>")
        for account in self.accounts:
            text = text.replace(account, "<account>")
        return text


class Measurer:
    """Sends the dry runs and the billed reads through one client, each with
    the pack's labels, a byte cap and the job id prefix of this measurement."""

    def __init__(self, client: Any, labels: dict[str, str], prefix: str, scrub: Callable[[str], str]) -> None:
        self.client, self.labels, self.prefix, self.scrub = client, labels, prefix, scrub

    def _failure(self, exc: BaseException | None, errors: Any = None) -> dict[str, Any]:
        errors = errors if errors is not None else getattr(exc, "errors", None) or []
        reason = next((e.get("reason") for e in errors if isinstance(e, dict) and e.get("reason")), None)
        message = str(exc) if exc is not None else "; ".join(str(e.get("message", e)) for e in errors)
        return {"error_reason": reason, "error": self.scrub(message)[:600]}

    def dry_run(self, sql: str, params: dict[str, Any]) -> dict[str, Any]:
        from google.cloud import bigquery
        from pmax_pack.ledger import DEFAULT_MAXIMUM_BYTES_BILLED
        from pmax_pack.runner import _query_parameter

        used = {name: value for name, value in params.items() if re.search(rf"@{name}\b", sql)}
        config = bigquery.QueryJobConfig(
            dry_run=True, use_query_cache=False, use_legacy_sql=False,
            maximum_bytes_billed=DEFAULT_MAXIMUM_BYTES_BILLED, labels=dict(self.labels),
            query_parameters=[_query_parameter(name, value) for name, value in used.items()])
        try:
            job = self.client.query(sql, job_config=config, job_id_prefix=self.prefix)
        except Exception as exc:  # noqa: BLE001 - a refused dry run is recorded, not fatal
            return {"bytes_processed": None, **self._failure(exc)}
        if getattr(job, "errors", None):
            return {"bytes_processed": None, **self._failure(None, job.errors)}
        return {"bytes_processed": int(job.total_bytes_processed or 0)}

    def read(self, sql: str, cap: int) -> dict[str, Any]:
        from google.cloud import bigquery

        config = bigquery.QueryJobConfig(dry_run=False, use_query_cache=False, use_legacy_sql=False,
                                         maximum_bytes_billed=cap, labels=dict(self.labels))
        try:
            job = self.client.query(sql, job_config=config, job_id_prefix=self.prefix)
            rows = [dict(row.items()) for row in job.result()]
        except Exception as exc:  # noqa: BLE001 - a refused read is recorded, not fatal
            return {"rows": None, **self._failure(exc)}
        return {"rows": rows, "bytes_billed": getattr(job, "total_bytes_billed", None)}


def table_metadata(client: Any, project: str, dataset: str, table: str) -> dict[str, Any]:
    """What the table's metadata holds (free): None when it does not exist."""
    from google.api_core.exceptions import NotFound

    try:
        found = client.get_table(f"{project}.{dataset}.{table}")
    except NotFound:
        return {"exists": False}
    partitioning = getattr(found, "time_partitioning", None)
    return {"exists": True, "rows": found.num_rows, "logical_bytes": found.num_bytes,
            "partition_field": getattr(partitioning, "field", None) if partitioning else None,
            "partition_type": getattr(partitioning, "type_", None) if partitioning else None,
            "clustering": list(getattr(found, "clustering_fields", None) or []),
            "columns": [{"name": field.name, "type": field.field_type} for field in found.schema]}


def partition_summary(rows: list[dict[str, Any]], ranges: dict[str, tuple[date | None, date]]) -> dict[str, Any]:
    """History depth and, per read range, the partitions it covers."""
    days = []
    other = {"partitions": 0, "rows": 0, "logical_bytes": 0}
    for row in rows:
        rows_, size = int(row.get("total_rows") or 0), int(row.get("total_logical_bytes") or 0)
        pid = str(row["partition_id"])
        if DAY_PARTITION.fullmatch(pid):
            days.append((date(int(pid[:4]), int(pid[4:6]), int(pid[6:])), rows_, size))
        else:
            other = {"partitions": other["partitions"] + 1, "rows": other["rows"] + rows_,
                     "logical_bytes": other["logical_bytes"] + size}
    summary: dict[str, Any] = {
        "day_partitions": len(days),
        "earliest": min(days)[0].isoformat() if days else None,
        "latest": max(days)[0].isoformat() if days else None,
        "rows": sum(r for _, r, _ in days), "logical_bytes": sum(s for _, _, s in days),
        "not_a_day": other, "scopes": {}}
    for name, (first, last) in ranges.items():
        inside = [(r, s) for day, r, s in days if (first is None or day >= first) and day <= last]
        summary["scopes"][name] = {"first": first.isoformat() if first else None, "last": last.isoformat(),
                                   "partitions": len(inside), "rows": sum(r for r, _ in inside),
                                   "logical_bytes": sum(s for _, s in inside)}
    return summary


def columns_named(sql: str, columns: Iterable[str]) -> list[str]:
    return sorted(column for column in columns if re.search(rf"\b{re.escape(column)}\b", sql))


def _write_record(path: Path, record: dict[str, Any]) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        json.dump(record, handle, indent=2, sort_keys=True, default=str)
        handle.write("\n")


def main(argv: list[str] | None = None, *, client: Any = None, operator: Callable[[], Any] | None = None,
         now: Callable[[], datetime] | None = None) -> int:
    at = (now or (lambda: datetime.now(timezone.utc)))()
    parser = argparse.ArgumentParser(prog="measure_cap_inputs.py", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", required=True, type=Path, help="the deployment's validated config")
    parser.add_argument("--as-of", type=date.fromisoformat, default=at.astimezone(timezone.utc).date(),
                        help="the night whose reads are measured (default: today, UTC)")
    parser.add_argument("--out", type=Path, help=f"the record (default: deployments/cap-inputs-<UTC date>/{RECORD})")
    parser.add_argument("--workers", type=int, default=8, help="dry runs in flight, 1 to 32 (default 8)")
    parser.add_argument("--plan", action="store_true", help="print what would be sent; send nothing")
    args = parser.parse_args(argv)
    if not 1 <= args.workers <= 32:
        raise SystemExit("measure_cap_inputs: --workers must be from 1 to 32")

    import pmax_pack
    from pmax_pack.config import load_config
    from pmax_pack.labels import job_labels, label_value
    from pmax_pack.runner import load_manifest

    config = load_config(str(args.config))
    project = str(config.deployment.project)
    manifest = load_manifest(Path(pmax_pack.__file__).parent / "manifest.yaml")
    ctx = run_context(config, args.as_of)
    steps = measured_steps(manifest, config, ctx)
    tables = read_tables(steps)
    reads = billed_reads(project, tables)
    upper = sum(cap for _, _, cap in reads)
    out = args.out or default_out(at)
    statements = sum(len(step["statements"]) for step in steps)
    heading = "PLAN" if args.plan else "MEASURE"
    print(f"{heading}  {len(steps)} steps, {statements} statements, {len(tables)} tables read", flush=True)
    for step in steps:
        print(f"{heading}  STEP  {step['name']}: statements "
              f"{', '.join(str(s['number']) for s in step['statements'])}, cap {step['cap']}, "
              f"floor {step['floor']}", flush=True)
    print(f"{heading}  FREE  one dry run per statement, the metadata of each table, and one dry run per "
          "column of each table that exists and read range of its partition column", flush=True)
    for dataset, _, cap in reads:
        print(f"{heading}  BILLED  INFORMATION_SCHEMA.PARTITIONS of the {role_of(config, dataset)} dataset, "
              f"cap {cap}", flush=True)
    print(f"{heading}  upper cost: {upper} bytes billed, the sum of the caps of {len(reads)} billed reads",
          flush=True)
    if args.plan:
        print(f"PLAN  sends nothing; a run writes the record to {out}", flush=True)
        return 0
    if out.exists() or out.is_symlink():
        raise SystemExit(f"measure_cap_inputs: {out} exists; a record is never overwritten, pass --out")

    scrub = Scrubber(config)
    if client is None:
        from google.cloud import bigquery
        from pmax_pack.retention import verify_operator_credentials

        try:
            verified = (operator or verify_operator_credentials)()
        except ValueError as exc:
            raise SystemExit(f"measure_cap_inputs: {scrub(str(exc))}") from None
        print("OPERATOR  user ADC verified, impersonation off", flush=True)
        client = bigquery.Client(project=project, location=config.deployment.bigquery_location,
                                 credentials=verified.credentials)
    labels = job_labels(ctx.run_id, config.env, STAGE)
    measurer = Measurer(client, labels, f"pmax_{label_value(ctx.run_id)}_", scrub)
    params = {"as_of": ctx.as_of, "run_id": ctx.run_id}

    for index, step in enumerate(steps, 1):
        for statement in step["statements"]:
            statement["dry_run"] = measurer.dry_run(statement["sql"], params)
        print(f"DONE  statements dry-run: {index} of {len(steps)} steps", flush=True)

    meta = {(dataset, table): table_metadata(client, project, dataset, table) for dataset, table in tables}
    print(f"DONE  table metadata: {len(meta)} tables, {sum(m['exists'] for m in meta.values())} exist", flush=True)

    ranges = scopes(config, ctx)
    partitions: dict[tuple[str, str], dict[str, Any]] = {}
    billed = []
    for index, (dataset, sql, cap) in enumerate(reads, 1):
        result = measurer.read(sql, cap)
        billed.append({"dataset": dataset, "cap": cap, "bytes_billed": result.get("bytes_billed"),
                       **({k: result[k] for k in ("error_reason", "error")} if result["rows"] is None else {})})
        for (d, table), found in meta.items():
            if d != dataset or not found["exists"]:
                continue
            if result["rows"] is None:
                partitions[(d, table)] = {"read": "failed, see billed_reads"}
            else:
                partitions[(d, table)] = partition_summary(
                    [row for row in result["rows"] if row.get("table_name") == table], ranges)
        print(f"DONE  billed reads: {index} of {len(reads)}", flush=True)

    jobs = []
    for (dataset, table), found in meta.items():
        if not found["exists"]:
            continue
        field = found["partition_field"]
        names = (None, *COLUMN_SCOPES.get(field, ())) if found["partition_type"] == "DAY" else (None,)
        for column in found["columns"]:
            column["bytes"] = {}
            for name in names:
                sql = column_sql(project, dataset, table, column["name"], field, ranges[name] if name else None)
                jobs.append((column, name or "table", sql))
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        results = list(pool.map(lambda job: measurer.dry_run(job[2], {}), jobs))
    for (column, name, _), result in zip(jobs, results):
        column["bytes"][name] = result.get("bytes_processed")
        if result.get("bytes_processed") is None:
            column.setdefault("errors", {})[name] = result
    print(f"DONE  column dry runs: {len(jobs)}", flush=True)

    unestimated = 0
    for step in steps:
        for statement in step["statements"]:
            unestimated += statement["dry_run"]["bytes_processed"] is None
            sql = statement.pop("sql")
            statement["sha256"] = hashlib.sha256(sql.encode("utf-8")).hexdigest()
            statement["reads_star"] = bool(re.search(r"(?:\bSELECT|\.|,)\s*\*", sql))
            statement["columns_named"] = {
                f"{d}.{t}": columns_named(sql, (c["name"] for c in meta[(d, t)].get("columns", [])))
                for d, t in sorted(statement["tables"]) if meta[(d, t)]["exists"]}
            statement["tables"] = [f"{d}.{t}" for d, t in sorted(statement["tables"])]
    record = {
        "measured_at": at.astimezone(timezone.utc).isoformat(), "as_of": ctx.as_of.isoformat(),
        "window_start": ctx.window_start.isoformat(), "reporting_window_days": config.reporting_window_days,
        "env": config.env, "rule": RULE, "upper_cost_bytes": upper,
        "manifest_sha256": hashlib.sha256(Path(manifest.path).read_bytes()).hexdigest(),
        "notes": ["A dry run's bytes are an estimate on the tables as they are now; for a clustered table "
                  "BigQuery documents it as an upper bound.",
                  "A statement without an estimate reads a table that does not exist yet or was refused; "
                  "its reason is beside it, and the sizes of the tables it reads that exist are under tables.",
                  "columns_named lists the columns of a table whose names the statement text holds; a "
                  "statement that reads * of a table (reads_star) reads every column."],
        "steps": steps, "billed_reads": billed,
        "tables": {f"{d}.{t}": {**found, **({"partitions": partitions[(d, t)]} if (d, t) in partitions else {})}
                   for (d, t), found in meta.items()},
    }
    _write_record(out, record)
    print(f"DONE  {len(steps)} of {len(steps)} steps measured; {unestimated} of {statements} statements have "
          "no dry run estimate (reason in the record)", flush=True)
    print(f"WROTE  {out}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
