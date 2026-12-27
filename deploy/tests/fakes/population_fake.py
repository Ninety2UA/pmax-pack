"""The cloud of phase 75's population proof in the plan harness.

The plan harness's gcloud, bq and uv shims hand a call to ``answer`` when
U11_POPULATION names a scenario file (JSON). It answers the lease drill's two
executions, its count check, and every read of the step after it
(deploy/phases/release-proof.sh, deploy/lib/release_proof.py): the drill's
ledger rows, the winner's report, BigQuery's time, the coverage, the asset
link count, the published table counts, the job history, the stage records,
`bq show` of a table, and the number checker. Each answer follows the
scenario; ``answer`` returns None for a call it does not own, which the shim
then answers as before.

The scenario's keys, each optional:
  winner          "owner" or "contender": which run of the drill succeeds
  as_of_shift     days the winner's as_of lies after the run day
  image, fingerprint, publish_status, mode
                  the winner's ledger row (default: the launch's image and
                  the pinned fingerprint, SUCCESS, run)
  report          "pass" or "fail"
  accounts        the resolved accounts; window_days the days of the fetch
                  window before the run day (REPORTING_WINDOW_DAYS), which
                  ends on the run day as a run's window does
  window_end_shift
                  days the winner's window end lies before the run day
  rows            rows per table, account and day (default 4)
  zero            [table, account, day] triples with no rows
  empty_tables    tables without rows on every account and day
  uncovered       [table, account, day] triples without a coverage row
  t_offset        seconds BigQuery's clock is ahead of the local one (-2)
  run_seconds     the run's length in the ledger (1200); load_ms each load's
                  (30000); load_unfinished a load without an end time
  preparation_seconds
                  the execution's time before the run's first ledger row (30)
  exit_seconds    the time from the run's exit to BigQuery's time T (60)
  completion_seconds
                  the time from the run's exit to the execution's completion (5)
  checker_exit    the number checker's exit code (0)
  steps           step -> list of job specs, in place of the default jobs:
                  {"billed": bytes or null, "cache_hit": bool, "error": reason,
                   "children": [job specs]} (children make a script; a
                  script without "billed" bills the sum of its uncached
                  children, as the job history's SCRIPT row sums its child
                  jobs and a cached one bills nothing)
  memory          stage -> [peak bytes, source]
  layout_differs  DDL steps whose table bq show describes with another layout
  ddl_jobs        true: a DDL step runs one job that bills nothing, as on a
                  dataset where its table did not exist yet

By default every new step (in the candidate's manifest, not the anchor's)
bills a fifth of its cap in one job, a view bills nothing, a DDL step runs no
job, and the swap is a script of two statements. A new step whose rendered SQL
holds more than one statement runs, as the runner submits it, as one script
with a child job for each statement: a transaction keyword bills nothing and
every other statement a fifth of the step's cap. The rehearsal harness reads
the jobs and the tables of phase 88's twin rebuild through the same functions:
`bq show` of a table in the twin datasets answers the twin's layout.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace
from typing import Any

ROOT = Path(__file__).resolve().parents[3]
FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"
MEMORY_GROUP = "memory group (/sys/fs/cgroup/memory.peak)"
DEFAULT_ACCOUNTS = ["1234567890", "1234567891"]


def _scenario() -> dict[str, Any]:
    return json.loads(Path(os.environ["U11_POPULATION"]).read_text())


def _log(entry: dict[str, Any]) -> None:
    with open(os.environ["U11_LOG"], "a", encoding="utf-8") as stream:
        stream.write(json.dumps(entry) + "\n")


def _params(args: list[str]) -> dict[str, str]:
    found = {}
    for arg in args:
        if arg.startswith("--parameter="):
            name, _, rest = arg[len("--parameter="):].partition(":")
            found[name] = rest.partition(":")[2]
    return found


def _run_day() -> date:
    return date.fromisoformat(os.environ["RUN_DAY"])


def _window(scenario: dict[str, Any]) -> list[str]:
    day = _run_day()
    days = int(scenario.get("window_days", os.environ.get("REPORTING_WINDOW_DAYS", 90)))
    end = day - timedelta(days=int(scenario.get("window_end_shift", 0)))
    return [(day - timedelta(days=days - offset)).isoformat() for offset in range(days + 1)
            if day - timedelta(days=days - offset) <= end]


def run_id(tag: str, scenario: dict[str, Any]) -> str:
    as_of = _run_day() + timedelta(days=int(scenario.get("as_of_shift", 0)))
    return f"run-{as_of.isoformat()}-20260918-000000000000-{tag}"


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _t(scenario: dict[str, Any]) -> datetime:
    return _now() + timedelta(seconds=float(scenario.get("t_offset", -2)))


def _stamp(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime(FORMAT)


def run_times(scenario: dict[str, Any]) -> tuple[datetime, datetime, datetime, datetime]:
    """The winning execution's start, its run's start and exit, and the
    execution's completion, as a read made now dates them."""
    finished = _t(scenario) - timedelta(seconds=float(scenario.get("exit_seconds", 60)))
    started = finished - timedelta(seconds=float(scenario.get("run_seconds", 1200)))
    begun = started - timedelta(seconds=float(scenario.get("preparation_seconds", 30)))
    return begun, started, finished, finished + timedelta(seconds=float(scenario.get("completion_seconds", 5)))


def winner_rows(params: dict[str, str], scenario: dict[str, Any]) -> list[dict[str, Any]]:
    _, started, finished, _ = run_times(scenario)
    window = _window(scenario)
    rows = []
    for role, tag in (("owner", params["owner_run_id"]), ("contender", params["contender_run_id"])):
        won = role == scenario.get("winner", "owner")
        as_of = (_run_day() + timedelta(days=int(scenario.get("as_of_shift", 0)))).isoformat()
        rows.append({
            "run_id": run_id(tag, scenario), "status": "SUCCESS" if won else "SKIPPED",
            "mode": scenario.get("mode", "run") if won else "run",
            "image_digest": scenario.get("image", os.environ["IMAGE_REF"]),
            "credential_fingerprint": scenario.get("fingerprint", os.environ.get("PINNED_CREDENTIAL_FINGERPRINT")),
            "report_uri": f"gs://test-report-bucket/reports/test-pmax-project/{run_id(tag, scenario)}.md",
            "as_of": as_of, "window_start": window[0], "window_end": window[-1],
            "accounts": ",".join(scenario.get("accounts", DEFAULT_ACCOUNTS)),
            "finished_at": _stamp(finished), "started_at": _stamp(started),
            "publish_status": scenario.get("publish_status", "SUCCESS") if won else None,
        })
    return rows


def report(uri: str, scenario: dict[str, Any]) -> str:
    name = uri.rsplit("/", 1)[-1].removesuffix(".md")
    status = "PASS" if scenario.get("report", "pass") == "pass" else "FAIL"
    hard = 0 if status == "PASS" else 1
    return "\n".join([f"# {status}: Validation report", "",
                      f"Summary: {hard} hard failure(s), 0 warning(s); exit code {hard}.", "", "## Run", "",
                      f"- Run ID: `{name}`", "- Mode: `run`", "- Dry run: no",
                      f"- As of: `{name.split('-', 1)[1][:10]}`", ""])


def coverage(params: dict[str, str], scenario: dict[str, Any]) -> list[dict[str, Any]]:
    from pmax_pack.schema import BREAKDOWN_TABLES

    zero = {tuple(item) for item in scenario.get("zero", [])}
    uncovered = {tuple(item) for item in scenario.get("uncovered", [])}
    empty = set(scenario.get("empty_tables", []))
    rows = []
    for table in BREAKDOWN_TABLES:
        for account in scenario.get("accounts", DEFAULT_ACCOUNTS):
            for day in _window(scenario):
                if (table, account, day) in uncovered:
                    continue
                count = 0 if table in empty or (table, account, day) in zero else int(scenario.get("rows", 4))
                rows.append({"table_name": table, "account_id": account, "day": day, "row_count": str(count)})
    return rows


def _manifest() -> Any:
    sys.path.insert(0, str(ROOT / "src"))
    from pmax_pack.runner import load_manifest

    return load_manifest(ROOT / "src/pmax_pack/manifest.yaml")


def _new_steps() -> list[Any]:
    import yaml

    anchor = Path(os.environ["PMAX_ANCHOR_CHECKOUT"]) / "src/pmax_pack/manifest.yaml"
    names = {step["name"] for step in yaml.safe_load(anchor.read_text())["steps"]}
    return [step for step in _manifest().steps if step.name not in names]


def _job(job_id: str, spec: dict[str, Any], parent: str | None = None) -> list[dict[str, Any]]:
    children = spec.get("children")
    error = spec.get("error")
    if children and "billed" not in spec:
        spec = {**spec, "billed": sum(child.get("billed") or 0 for child in children
                                     if not child.get("cache_hit"))}
    row = {"job_id": job_id, "parent_job_id": parent, "job_type": "QUERY",
           "statement_type": "SCRIPT" if children else "SELECT", "state": "DONE",
           "error_reason": error, "cache_hit": None if children else ("true" if spec.get("cache_hit") else "false"),
           "total_bytes_billed": None if spec.get("billed", 0) is None else str(spec.get("billed", 0)),
           "elapsed_ms": "4000"}
    rows = [row]
    for number, child in enumerate(children or [], 1):
        rows += _job(f"script_job_{job_id[-8:]}_{number}", child, job_id)
    return rows


def _rendered() -> dict[str, str]:
    sys.path.insert(0, str(ROOT / "deploy/lib"))
    import release_proof

    return release_proof.rendered_steps(_manifest())


def jobs(params: dict[str, str], scenario: dict[str, Any]) -> list[dict[str, Any]]:
    from pmax_pack.ledger import DEFAULT_MAXIMUM_BYTES_BILLED
    from pmax_pack.statements import TRANSACTION_KEYWORDS, statements

    prefix = params["job_prefix"]
    specs: dict[str, list[dict[str, Any]]] = {}
    rendered = _rendered()
    for step in _new_steps():
        cap = step.maximum_bytes_billed or DEFAULT_MAXIMUM_BYTES_BILLED
        parts = statements(rendered[step.name])
        if step.kind == "view" or (step.kind == "ddl" and scenario.get("ddl_jobs")):
            specs[step.name] = [{"billed": 0}]
        elif step.kind != "ddl" and len(parts) > 1:
            specs[step.name] = [{"children": [{"billed": 0 if part.upper() in TRANSACTION_KEYWORDS else cap // 5}
                                              for part in parts]}]
        elif step.kind != "ddl":
            specs[step.name] = [{"billed": cap // 5}]
    from pmax_pack.loader import FAMILY_E_SWAP_MAXIMUM_BYTES_BILLED as swap

    specs["swap_family_e"] = [{"children": [{"billed": swap // 5}, {"billed": swap // 10}]}]
    specs.update(scenario.get("steps", {}))
    rows = []
    for step, entries in specs.items():
        for number, spec in enumerate(entries, 1):
            rows += _job(f"{prefix}{step}_0000aaaa-{number:04d}-4bbb-8ccc-00000000dddd", spec)
    # A bare run prefix names no step, as the coverage check's query does.
    rows += _job(f"{prefix}0000aaaa-0000-4bbb-8ccc-00000000eeee", {"billed": 10485760})
    for number in range(2):
        unfinished = number == 1 and scenario.get("load_unfinished")
        rows.append({"job_id": f"load-{number}", "parent_job_id": None, "job_type": "LOAD", "statement_type": None,
                     "state": "RUNNING" if unfinished else "DONE", "error_reason": None, "cache_hit": None,
                     "total_bytes_billed": None,
                     "elapsed_ms": None if unfinished else str(scenario.get("load_ms", 30000))})
    return rows


def execution_times(scenario: dict[str, Any]) -> str:
    """The winning execution's start and completion around its ledger rows."""
    begun, _, _, completed = run_times(scenario)
    return f"{_stamp(begun)}\t{_stamp(completed)}"


def stages(scenario: dict[str, Any]) -> list[dict[str, Any]]:
    memory = {"extract": [900 * 1024 * 1024, MEMORY_GROUP], "load": [700 * 1024 * 1024, MEMORY_GROUP],
              **scenario.get("memory", {})}
    return [{"stage": stage, "status": "SUCCESS",
             "detail": json.dumps({"duration_seconds": 300.0,
                                   **({"memory": {"peak_bytes": memory[stage][0], "source": memory[stage][1]}}
                                      if memory.get(stage) else {})})}
            for stage in ("extract", "load")]


def table_resource(ref: str, scenario: dict[str, Any]) -> dict[str, Any] | None:
    sys.path.insert(0, str(ROOT / "deploy/lib"))
    import create_added_tables
    from pmax_pack.config import load_config
    from pmax_pack.runner import render

    from dataclasses import replace

    config = load_config(os.environ["U11_CONFIG"])
    datasets = config.datasets
    twin = replace(config, datasets=replace(datasets, marts=datasets.marts_verify,
                                            reporting=datasets.reporting_verify))
    day = _run_day()
    ctx = SimpleNamespace(as_of=day, window_start=day - timedelta(days=90), run_id="fake")
    items = {item.ref: item for each in (config, twin)
             for item in create_added_tables.checked_schema(_manifest(), each, ctx, render)}
    item = items.get(ref)
    if item is None:
        return None
    layout = item.layout
    project, dataset, table = ref.split(".")
    resource: dict[str, Any] = {"tableReference": {"projectId": project, "datasetId": dataset, "tableId": table},
                                "type": layout.kind}
    if layout.view is not None:
        resource["view"] = {"query": layout.view}
        return resource

    def field(column: tuple) -> dict[str, Any]:
        name, kind, mode, subfields = column
        return {"name": name, "type": "RECORD" if kind == "STRUCT" else kind, "mode": mode,
                **({"fields": [field(sub) for sub in subfields]} if subfields else {})}

    columns = list(layout.columns)
    if item.step.name in scenario.get("layout_differs", []):
        columns = columns[:-1]
    resource["schema"] = {"fields": [field(column) for column in columns]}
    if layout.partition:
        resource["timePartitioning"] = {"type": layout.partition_type, "field": layout.partition}
    if layout.clustering:
        resource["clustering"] = {"fields": list(layout.clustering)}
    return resource


def _print(value: Any) -> int:
    print(json.dumps(value))
    return 0


def answer(tool: str, args: list[str]) -> int | None:
    scenario = _scenario()
    text = " ".join(args)
    if tool == "gcloud":
        # The drill's executions; any other (phase 90's probe) is the shim's.
        tags = [arg.rsplit("=", 1)[1] for arg in args if arg.startswith("--update-env-vars=PMAX_RUN_ID=")]
        if args[:3] == ["run", "jobs", "execute"] and tags:
            print(f"execution-{tags[0]}")
            return 0
        if args[:4] == ["run", "jobs", "executions", "describe"] and args[4].startswith("execution-"):
            if "--format=value(status.startTime,status.completionTime)" in args:
                print(execution_times(scenario))
            else:
                print("2026-09-18T01:00:00Z\t1\t0")
            return 0
        if args[:2] == ["storage", "cat"] and "/reports/" in args[2]:
            print(report(args[2], scenario))
            return 0
        return None
    if tool == "uv":
        if args[:2] == ["run", "python"] and len(args) > 2 and args[2].endswith("scripts/number_check.py"):
            code = int(scenario.get("checker_exit", 0))
            print(f"number check: fake, exit {code}")
            return code
        return None
    if tool != "bq":
        return None
    if "show" in args:
        ref = args[-1].replace(":", ".")
        resource = table_resource(ref, scenario)
        if resource is None:
            print(f"BigQuery error in show operation: Not found: Table {args[-1]}", file=sys.stderr)
            return 2
        return _print(resource)
    if "query" not in args:
        return None
    sql, params = args[-1], _params(args)
    if "success_runs" in sql:
        return _print([{"success_runs": "1", "skipped_runs": "1", "failed_runs": "0", "matched_runs": "2"}])
    if "SELECT run_id, status FROM" in sql and "owner_run_id" in params:
        return _print([{key: row[key] for key in ("run_id", "status")} for row in winner_rows(params, scenario)])
    if "publish_status" in sql and "owner_run_id" in params:
        return _print(winner_rows(params, scenario))
    if "CURRENT_TIMESTAMP()" in sql:
        moment = _t(scenario)
        _log({"command": "population_t", "args": [_stamp(moment)]})
        return _print([{"t": _stamp(moment)}])
    if "breakdown_coverage" in sql and "row_count" in sql:
        return _print(coverage(params, scenario))
    if "policy_summary_collected" in sql:
        return _print([{"collected": "7"}])
    # Phase 75's table counts; the re-check's publication read is the shim's.
    if "AS table_name, COUNT(*) AS row_count FROM" in sql:
        sys.path.insert(0, str(ROOT / "deploy/lib"))
        from rollback_release import reporting_ddl_steps

        return _print([{"table_name": table, "row_count": "10"} for table in reporting_ddl_steps()])
    if "INFORMATION_SCHEMA.JOBS" in sql and "job_prefix" in params:
        return _print(jobs(params, scenario))
    if "stage IN ('extract', 'load')" in sql:
        return _print(stages(scenario))
    return None
