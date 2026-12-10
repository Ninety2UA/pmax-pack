#!/usr/bin/env bash
# Phase 88 contracts with real ladder functions and isolated service shims.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
uv run python - "$ROOT" "$@" <<'PY'
from __future__ import annotations
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
import yaml

root = Path(os.environ.get("REHEARSAL_SOURCE_ROOT", sys.argv[1]))
sys.path.insert(0, str(root / "deploy/lib"))
import rollback_release  # noqa: E402


def inherited_environment(environ=None):
    """The caller's ladder inputs and gcloud properties never reach a case;
    the harness's own PMAX_TEST_* knobs do."""
    environ = os.environ if environ is None else environ
    return {key: value for key, value in environ.items()
            if not ((key.startswith("PMAX_") and not key.startswith("PMAX_TEST_"))
                    or key.startswith("CLOUDSDK_"))}
COHORT_TABLES = ["int_lag_prefix_campaign", "int_lag_prefix_asset_group", "int_observation_cells",
                 "mart_cohort_campaign", "mart_cohort_asset_group", "mart_cohort_asset"]
RETIRED = list(rollback_release.RETIRED_TABLES)
REFILL = rollback_release.refill_tables()
ADDED = rollback_release.twin_columns()
ANCHOR_DIGEST = "test-image@sha256:anchor"


def candidate_cohort_columns():
    """Read the candidate's ordered column names from its actual SQL schemas."""
    schemas = {}
    for table in COHORT_TABLES[:3]:
        source = (root / "src/pmax_pack/sql/int" / (table + "_ddl.sql")).read_text()
        schemas[table] = re.findall(r"\)\s+AS\s+([a-z_]+)", source)
    for table in COHORT_TABLES[3:]:
        source = (root / "src/pmax_pack/sql/ddl" / (table + ".sql")).read_text()
        schemas[table] = re.findall(r"\)\s+AS\s+([a-z_]+)", source)
    if set(schemas) != set(COHORT_TABLES) or any(
            len(columns) < 10 or columns.count("cohort_counting") != 1
            or columns[-1] != "cohort_counting" for columns in schemas.values()):
        raise AssertionError("fixture must model all six real candidate cohort schemas")
    return schemas


# The candidate's twin tables the rehearsal touches: the six cohort tables
# from their real DDL, the two tables the upgrade adds a column to (each
# added column last, as rollback_release.py requires), and the complete days.
CANDIDATE_COLUMNS = {
    **candidate_cohort_columns(),
    "int_entities_conversion_action": ["snapshot_date", "account_id", "conversion_action_id", "primary_for_goal"],
    "int_lookback_windows": ["account_id", "click_date", "window_source"],
    "int_complete_snapshot_days": ["account_id", "snapshot_date"],
}
# Twin tables an earlier rehearsal left behind, before the v2.2.0 columns.
PRE_V220_TWIN = {"int_entities_conversion_action": ["snapshot_date", "account_id", "conversion_action_id"],
                 "int_lookback_windows": ["account_id", "click_date"]}

ANCHOR_RUNNER = '''from pathlib import Path
from types import SimpleNamespace

TABLES = %r

def load_manifest(path):
    steps = []
    for table in TABLES:
        steps.append(SimpleNamespace(name=table, kind="ddl", maximum_bytes_billed=None))
        steps.append(SimpleNamespace(name="build_" + table, kind="table", maximum_bytes_billed=None))
    return SimpleNamespace(steps=steps)

def render(step, config, ctx):
    target = f"`{config.deployment.project}.{config.datasets.marts}.{step.name.removeprefix('build_')}`"
    if step.kind == "ddl":
        return f"CREATE TABLE IF NOT EXISTS {target}\\nPARTITION BY snapshot_date\\nAS\\nSELECT CAST(NULL AS DATE) AS snapshot_date LIMIT 0"
    return ("-- Rebuild " + step.name + "\\nBEGIN TRANSACTION;\\n"
            f"DELETE FROM {target} WHERE snapshot_date = @as_of;\\n"
            f"INSERT INTO {target} SELECT * FROM raw WHERE snapshot_date = @as_of;\\nCOMMIT TRANSACTION;")
''' % (REFILL,)


class RehearsalTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.work = Path(self.temp.name)
        self.bin = self.work / "bin"
        self.bin.mkdir()
        self.log = self.work / "calls.jsonl"
        self.schema = self.work / "schema.json"
        self.schema.write_text(json.dumps({}))
        self.refill = self.work / "refill.json"
        self.refill.write_text(json.dumps({}))
        self.candidate_schema = self.work / "candidate-schema.json"
        self.candidate_schema.write_text(json.dumps(CANDIDATE_COLUMNS))
        self.phase = self.work / "88-rehearsal.sh"
        shutil.copyfile(root / "deploy/phases/88-rehearsal.sh", self.phase)
        functions = re.findall(r"^\w+\(\) \{.*?^\}", (root / "deploy/deploy.sh").read_text(), re.M | re.S)
        self.functions = self.work / "functions.sh"
        self.functions.write_text("\n".join(functions))
        (self.work / "looker-probes.sh").write_text('''looker_probes() {
          printf 'looker retries=%s\\n' "${PMAX_LOOKER_RETRY_SECONDS:-unset}"
          [[ "${REHEARSAL_FAULT:-}" != looker ]] || return 1
          printf 'Looker probe evidence: %s/looker.json\\n' "$WORK_DIR"
        }
''')
        (self.work / "looker.json").write_text('{"status":"PASSED"}')
        self.anchor = self.work / "anchor"
        package = self.anchor / "src/pmax_pack"
        package.mkdir(parents=True)
        for name in ("__init__.py", "manifest.yaml", "cli.py"):
            (package / name).touch()
        (self.anchor / "pyproject.toml").touch()
        shutil.copyfile(root / "src/pmax_pack/config.py", package / "config.py")
        (package / "runner.py").write_text(ANCHOR_RUNNER)
        self.config = self.work / "config.yaml"
        self.config.write_text(yaml.safe_dump({
            "accounts": ["1234567890"], "storage": "window", "cohort_days": [1, 7, 30],
            "deployment": {"project": "test-pmax-project", "region": "europe-west1"},
            "buckets": {"config_bucket": "test-config", "report_bucket": "test-report"},
        }))
        records = self.work / "deployments/test-pmax-project"
        records.mkdir(parents=True)
        self.anchor_file = records / "rollback-anchor.txt"
        self.anchor_file.write_text("anchor_source_commit=" + "a" * 40 + "\nanchor_public_commit=" + "b" * 40
                                    + "\nanchor_digest=" + ANCHOR_DIGEST + "\n")
        # Phase 25 recorded the image the Job ran before phase 50 deployed the candidate.
        self.pointer = records / "previous-image.txt"
        self.pointer.write_text(ANCHOR_DIGEST + "\n")
        (self.work / "reports").mkdir()
        adc = self.work / "adc.json"
        adc.write_text(json.dumps({"type": "authorized_user"}))
        self.env = {
            **inherited_environment(), "PATH": f"{self.bin}:{os.environ['PATH']}",
            "REHEARSAL_REAL_UV": shutil.which("uv"), "REHEARSAL_LOG": str(self.log),
            "REHEARSAL_SCHEMA": str(self.schema), "GOOGLE_APPLICATION_CREDENTIALS": str(adc),
            "REHEARSAL_REFILL": str(self.refill), "REHEARSAL_LIB": str(root / "deploy/lib"),
            "REHEARSAL_SCRIPTS": str(root / "scripts"),
            "REHEARSAL_CANDIDATE_SCHEMA": str(self.candidate_schema),
            "REHEARSAL_ANCHOR": str(self.anchor),
            "REHEARSAL_COMPLETE_DAYS": "2026-09-16,2026-09-18",
            "ROOT": str(self.work), "WORK_DIR": str(self.work), "PLAN": "0", "UPGRADE": "1",
            "PROJECT": "test-pmax-project", "REGION": "europe-west1", "PMAX_ENV": "verify",
            "CONFIG_LOCAL": str(self.config), "CONFIG_URI": str(self.config),
            "RUN_DAY": "2026-09-18", "DATASET_MARTS": "pmax_marts", "DATASET_RAW": "pmax_raw",
            "DATASET_VERIFY": "pmax_marts_verify", "DATASET_REPORTING_VERIFY": "pmax_reporting_verify",
            "DATASET_REPORTING": "pmax_reporting",
            "STORAGE": "window",
            "REPORTING_WINDOW_DAYS": "90", "PMAX_RETENTION_CONFIRMED": "91",
            "IMAGE_REF": "test-image@sha256:test", "REVIEW_RECORDED": "1",
            "RUNTIME_SA": "runtime@example.test", "OPERATOR_IDENTITY": "operator@example.test",
            "PMAX_ANCHOR_CHECKOUT": str(self.anchor), "PMAX_ANCHOR_CONFIG": str(self.config),
            "REPORT_BUCKET": "test-report", "PHASE_ROOT": str(root / "deploy/phases"),
            # A non-EU value proves every rehearsal bq call follows the config.
            "BIGQUERY_LOCATION": "us-east4",
        }
        shim = r'''
import json, os, re, sys
from pathlib import Path
args = sys.argv[1:]
command = Path(sys.argv[0]).name
fault = os.environ.get("REHEARSAL_FAULT", "")
sys.path.insert(0, os.environ["REHEARSAL_LIB"])
import rollback_release
sys.path.insert(0, os.environ["REHEARSAL_SCRIPTS"])
import lint_plan_commands
RETIRED = list(rollback_release.RETIRED_TABLES)
REFILL = rollback_release.refill_tables()
ADDED = rollback_release.twin_columns()
TWIN = "test-pmax-project.pmax_marts_verify"
UV_KEYS = ("UV_PROJECT_ENVIRONMENT", "UV_NO_SYNC", "UV_NO_PROJECT", "UV_ENV_FILE", "UV_PYTHON",
           "UV_WORKING_DIR", "VIRTUAL_ENV")
def load(name):
    return json.loads(Path(os.environ[name]).read_text())
def save(name, value):
    Path(os.environ[name]).write_text(json.dumps(value))
def complete_days():
    return [day for day in os.environ["REHEARSAL_COMPLETE_DAYS"].split(",") if day]
def listed(name):
    return [item for item in os.environ.get(name, "").split(",") if item]
def raw_rows(kind, day):
    """Raw rows of one entity kind on one day: none for an empty kind or a gone day."""
    return 0 if kind in listed("REHEARSAL_RAW_EMPTY_KINDS") or day in listed("REHEARSAL_RAW_GONE_DAYS") else 3
# bq global flags come before the subcommand, as the bq reference states;
# the shim then files them after it so cases read one shape.
if command == "bq":
    global_flags = ("--headless=", "--project_id=", "--location=", "--format=")
    leading = []
    while args and args[0].startswith("--"):
        if not args[0].startswith(global_flags): raise SystemExit("unexpected bq global flag " + args[0])
        leading.append(args.pop(0))
    if any(arg.startswith(global_flags) for arg in args):
        raise SystemExit("bq global flag after the subcommand")
    args = args[:1] + leading + args[1:]
# A bq query with no positional statement reads it from stdin; record that
# text so tests can inspect statements that travel the stdin route.
stdin_text = None
positional = [a for a in args[1:] if not a.startswith("--")]
if command == "bq" and args[:1] == ["query"] and not positional and not sys.stdin.isatty():
    stdin_text = sys.stdin.read()
with open(os.environ["REHEARSAL_LOG"], "a") as stream:
    stream.write(json.dumps({"command": command, "args": args, "stdin": stdin_text,
        "config": os.environ.get("PMAX_CONFIG"),
        "impersonation": os.environ.get("CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT"),
        "ads_path": os.environ.get("GOOGLE_ADS_CONFIGURATION_FILE_PATH"),
        "run_id": os.environ.get("PMAX_RUN_ID"),
        "uv_env": {key: os.environ.get(key) for key in UV_KEYS},
        "pycache_prefix": os.environ.get("PYTHONPYCACHEPREFIX")}) + "\n")
text = " ".join(args)
if command == "git":
    if len(args) == 4 and args[0] == "-C" and args[2:] == ["rev-parse", "HEAD"]:
        print(("c" if fault == "commit" else "a") * 40); sys.exit(0)
    if len(args) == 4 and args[0] == "-C" and args[2:] == ["rev-parse", "HEAD:./"]:
        print("d" * 40); sys.exit(0)
    if args[0] == "-C" and args[2:] == ["status", "--porcelain", "--untracked-files=all"]:
        if fault == "dirty_anchor": print(" M src/pmax_pack/runner.py")
        if fault == "untracked_src": print("?? src/pmax_pack/injected.py")
        if fault == "untracked_deploy": print("?? deploy/injected.sh")
        if fault == "untracked_root": print("?? config-extra.yaml")
        sys.exit(0)
    raise SystemExit("unsupported git leaf")
if command == "uv":
    if os.environ.get("PMAX_RETENTION_CLI_ACCOUNT") and args[:3] == ["run", "python", "-"]:
        from unittest.mock import patch
        from types import SimpleNamespace
        source = sys.stdin.read()
        if "# RETENTION_ADC_PRINCIPAL" not in source:
            raise SystemExit("unexpected ADC resolver source")
        from google.oauth2.credentials import Credentials
        credentials = Credentials("test-token")
        credentials.refresh = lambda request: None
        response = SimpleNamespace(status_code=200, raise_for_status=lambda: None,
            json=lambda: {"email": "operator@example.test", "email_verified": "true"})
        with patch("google.auth.default", return_value=(credentials, "test-pmax-project")), \
                patch("requests.post", return_value=response):
            sys.argv = ["-", *args[3:]]
            exec(compile(source, "<retention-adc>", "exec"))
        sys.exit(0)
    if "pmax-pack" in args and "rebuild" in args:
        # The anchor release's own rebuild, as v2.1.0 behaves against the twin.
        if args[:2] != ["run", "--project"] or "--frozen" not in args:
            raise SystemExit("the anchor rebuild must run in the anchor checkout's locked environment")
        if Path(args[2]).resolve() != Path(os.environ["REHEARSAL_ANCHOR"]).resolve():
            raise SystemExit("the anchor rebuild runs outside the verified checkout")
        # Its own environment under WORK_DIR: a caller's uv or virtualenv
        # setting would sync into, or run from, the candidate's environment.
        own = str(Path(os.environ["WORK_DIR"], "rehearsal-anchor-venv"))
        if os.environ.get("UV_PROJECT_ENVIRONMENT") != own or any(
                os.environ.get(key) is not None for key in UV_KEYS if key != "UV_PROJECT_ENVIRONMENT") \
                or not {"--exact", "--no-env-file"} <= set(args[:args.index("pmax-pack")]):
            raise SystemExit("the anchor rebuild runs in the caller's uv environment")
        ads_path = os.environ.get("GOOGLE_ADS_CONFIGURATION_FILE_PATH", "/secrets/google-ads.yaml")
        if os.path.exists(ads_path): raise SystemExit("the anchor rebuild could read a credential")
        as_of = args[args.index("--as-of") + 1]
        if args[args.index("--target-dataset") + 1] != "pmax_marts_verify":
            raise SystemExit("the anchor rebuild leaves the twin")
        if "--allow-older-as-of" in args: raise SystemExit("the anchor rebuild overrides the older-as-of guard")
        if fault in ("interrupt_int", "interrupt_term"):
            import signal
            os.kill(int(os.environ["REHEARSAL_PHASE_PID"]),
                    signal.SIGINT if fault == "interrupt_int" else signal.SIGTERM)
        schema, refill = load("REHEARSAL_SCHEMA"), load("REHEARSAL_REFILL")
        for table, column, _ in ADDED:
            if column in schema.get(table, []):
                print(f"400 Inserted row has wrong column count; column {column} added by the upgrade "
                      f"is still on {table}", file=sys.stderr)
                sys.exit(1)
        # v2.1.0 has no assertion on the nine history tables: a skipped refill
        # passes its rebuild, so only phase 88's own check can catch it.
        hard = ["injected HARD assertion"] if fault == "anchor_hard" else []
        # The anchor writes its retired tables and its own as_of day.
        for table in RETIRED:
            if table in REFILL:
                if table not in schema: raise SystemExit("Not found: Table " + table)
                refill.setdefault(table, []).append(as_of)
            else:
                schema.setdefault(table, ["date"])
        save("REHEARSAL_SCHEMA", schema); save("REHEARSAL_REFILL", refill)
        Path(os.environ["WORK_DIR"], "anchor-ran").touch()
        # v2.1.0's run id (cli.py _run_id): the supplied PMAX_RUN_ID, as a
        # label value, keeps what fits in 63 characters after the stamp.
        from datetime import datetime, timezone
        base = "rebuild-" + as_of + "-" + datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S%f")
        supplied = re.sub(r"[^a-z0-9_-]", "-", os.environ.get("PMAX_RUN_ID", "").lower())[:63]
        run_id = f"{base}-{supplied[:63 - len(base) - 1]}" if supplied else base
        reported, printed = run_id, run_id
        if fault == "report_stale":
            # An earlier attempt's passing report of the same day.
            printed = reported = base + "-a88-0123456789abcdef"
        if fault == "report_other_run":
            reported = base + "-ladder-88-2026-09-18-x"
        status = "FAIL" if hard else "PASS"
        twin = "pmax_reporting" if fault == "report_live" else "pmax_reporting_verify"
        Path(os.environ["WORK_DIR"], "reports", printed + ".md").write_text(
            f"# {status}: Validation report\n\nSummary: {len(hard)} hard failure(s), 0 warning(s); "
            f"exit code {int(bool(hard))}.\n\n## Run\n\n- Run ID: `{reported}`\n"
            f"- Mode: `{'run' if fault == 'report_mode' else 'rebuild'}`\n"
            f"- Dry run: {'yes' if fault == 'report_dry_run' else 'no'}\n- As of: `{as_of}`\n"
            f"- Credential fingerprint: `not-used`\n\n## Row counts and freshness\n\n"
            f"| Table | Rows | Fresh through | Expected through | Result |\n|---|---:|---|---|---|\n"
            f"| int_performance_campaign | 10 | {as_of} | {as_of} | PASS |\n"
            f"| {twin}.campaign_truth | 10 | {as_of} | {as_of} | PASS |\n")
        if fault == "reporting_after":
            Path(os.environ["WORK_DIR"], "reporting-after").write_text("2026-09-17")
        print("rebuild log line")
        print(f"gs://test-report/reports/test-pmax-project/{printed}.md")
        if fault == "anchor_exit": sys.exit(2)
        sys.exit(1 if hard and fault != "anchor_hard" else 0)
    if "pmax-pack" in args:
        if "retention" not in args: raise SystemExit("forbidden whole anchor runtime")
        if fault == "retention": sys.exit(21)
        # The twin tables retention sees, so a case can prove what was
        # dropped before it ran.
        Path(os.environ["WORK_DIR"], "retention-saw-tables.json").write_text(
            json.dumps(sorted(load("REHEARSAL_SCHEMA"))))
        print("retention confirmation: " + os.environ["PMAX_RETENTION_CONFIRMED"])
        print("never-expire guard: PASS\ndataset default guard: PASS")
        if "--apply" in args:
            target = TWIN
            source = os.environ.get("REHEARSAL_TIME_TRAVEL_SOURCE", "metadata")
            hours = 72 if source == "metadata" else 168
            metadata = {"time_travel_hours": {target: hours},
                        "time_travel_hours_source": {target: source}}
            record = {"attempts": [{"status": "succeeded", **metadata}], **metadata}
            if os.environ.get("REHEARSAL_RECORD_SHAPE") == "legacy":
                record.pop("time_travel_hours")
                record.pop("time_travel_hours_source")
            elif os.environ.get("REHEARSAL_RECORD_SHAPE") == "prior_metadata":
                record["time_travel_hours"] = {target: 48}
                record["time_travel_hours_source"] = {target: "metadata"}
            Path(args[args.index("--record") + 1]).write_text(json.dumps(record))
        sys.exit(0)
    os.execv(os.environ["REHEARSAL_REAL_UV"], ["uv", *args])
if command == "gcloud":
    if args[:2] == ["auth", "print-access-token"]:
        print("test-token"); sys.exit(0)
    if args[:3] == ["config", "get", "account"]:
        print("runtime@example.test" if fault == "runtime_identity" else "operator@example.test"); sys.exit(0)
    # Phase 50 already deployed the candidate on the Job.
    if args[:3] == ["run", "jobs", "describe"] and "--format=value(spec.template.spec.template.spec.containers[0].image)" in args:
        print(os.environ["IMAGE_REF"]); sys.exit(0)
    # assert_ladder_idle: paused Scheduler, no lease, settled executions.
    if args[:3] == ["scheduler", "jobs", "describe"]:
        print("PAUSED"); sys.exit(0)
    if args[:3] == ["storage", "objects", "describe"] and args[3].endswith("/lease.json"):
        print("ERROR: 404 NotFoundException", file=sys.stderr); sys.exit(1)
    if args[:2] == ["storage", "cat"] and args[2].startswith("gs://test-report/reports/test-pmax-project/"):
        if "--project=test-pmax-project" not in args: raise SystemExit("report read without the project")
        report = Path(os.environ["WORK_DIR"], "reports", args[2].rsplit("/", 1)[1])
        if not report.exists(): print("ERROR: 404", file=sys.stderr); sys.exit(1)
        sys.stdout.write(report.read_text()); sys.exit(0)
    if args[:4] == ["run", "jobs", "executions", "list"]:
        if fault == "busy":
            print('[{"metadata":{"name":"running"},"status":{"succeededCount":0}}]')
        else:
            print('[{"metadata":{"name":"done"},"status":{"completionTime":"2026-09-18T00:00:00Z","succeededCount":1}}]')
        sys.exit(0)
    if args[:3] == ["run", "jobs", "execute"]:
        if not any(a.startswith("--args=rebuild,") for a in args): raise SystemExit("unsupported execute")
        if any(a == "--args=rebuild,--as-of,2026-09-18,--target-dataset,pmax_marts_verify" for a in args):
            schema = load("REHEARSAL_SCHEMA")
            for table, columns in load("REHEARSAL_CANDIDATE_SCHEMA").items():
                if schema.setdefault(table, columns) != columns:
                    raise SystemExit("candidate INSERT sees foreign-generation schema: " + table)
            save("REHEARSAL_SCHEMA", schema)
        sys.exit(0)
    raise SystemExit("unsupported gcloud leaf")
if command == "bq":
    if not args or args[0] != "query": raise SystemExit("unsupported bq leaf")
    # Real bq (absl flags) treats any argument that starts with "--" as a flag
    # and crashes on an unknown one, so a SQL text that opens with a comment
    # line can never travel as a positional argument (live crash 2026-09-28).
    if any(a.startswith("-- ") or a.startswith("--\n") for a in args[1:]):
        raise SystemExit("FATAL Flags parsing error: Unknown command line flag")
    sql = positional[-1] if positional else (stdin_text or "")
    # Raw is shared with the live job: phase 88 may read it, never write it.
    if "`test-pmax-project.pmax_marts." in sql or re.search(
            r"(?:DELETE FROM|INSERT INTO|MERGE(?: INTO)?|UPDATE|TRUNCATE TABLE|CREATE (?:OR REPLACE )?TABLE"
            r"(?: IF NOT EXISTS)?|DROP TABLE(?: IF EXISTS)?|ALTER TABLE)\s+`test-pmax-project\.pmax_raw\.", sql):
        raise SystemExit("a phase-88 statement writes a live dataset")
    # BigQuery refuses, before the job runs, a cap below 10 MiB per table read.
    refused = lint_plan_commands.bytes_cap_findings(sql, lint_plan_commands.bytes_cap(args))
    if refused:
        print("BigQuery error in query operation: " + refused[0]); sys.exit(1)
    if fault == "drop" and "DROP COLUMN IF EXISTS" in sql:
        print("BigQuery error in query operation: injected column drop refusal"); sys.exit(1)
    max_rows = next((int(a.split("=", 1)[1]) for a in args if a.startswith("--max_rows=")), 100)
    def emit(rows):
        # bq query prints at most --max_rows rows, 100 when the flag is absent
        # (bq help query), and drops the rest without an error.
        print(json.dumps(rows[:max_rows])); sys.exit(0)
    schema, refill = load("REHEARSAL_SCHEMA"), load("REHEARSAL_REFILL")
    if "INFORMATION_SCHEMA.TABLE_OPTIONS" in sql:
        import duckdb
        con = duckdb.connect()
        con.execute("CREATE TABLE table_options(table_name VARCHAR,option_name VARCHAR,option_value VARCHAR)")
        for name, days in re.findall(r"SELECT '([^']+)' AS table_name, (CAST\(NULL AS FLOAT64\)|\d+) AS expected_days", sql):
            if days.isdigit(): con.execute("INSERT INTO table_options VALUES (?, 'partition_expiration_days', ?)", [name, days])
        if fault == "options":
            con.execute("DELETE FROM table_options WHERE table_name='mart_cohort_asset'")
            con.execute("INSERT INTO table_options VALUES ('mart_cohort_asset','partition_expiration_days','12')")
        if fault == "protected":
            con.execute("INSERT INTO table_options VALUES ('mart_entities_campaign','partition_expiration_days','12')")
        # A retired table an earlier rehearsal left keeps its click-day option.
        for name in schema:
            if name in RETIRED:
                con.execute("INSERT INTO table_options VALUES (?, 'partition_expiration_days', '91')", [name])
        sql = re.sub(r"`[^`]+\.INFORMATION_SCHEMA.TABLE_OPTIONS`", "table_options", sql).replace("FLOAT64", "DOUBLE")
        result = con.execute(sql)
        names = [field[0] for field in result.description]
        rows = [dict(zip(names, row)) for row in result.fetchall()]
        # bq --format=json emits BOOL cells as strings; native bools remain a
        # supported alternate transport and mixed case exercises normalization.
        bool_shape = os.environ.get("REHEARSAL_BOOL_SHAPE", "bq")
        if bool_shape != "native":
            rows = [{key: (("TrUe" if value else "FaLsE") if bool_shape == "mixed" else str(value).lower())
                     if type(value) is bool else value for key, value in row.items()} for row in rows]
        if "REHEARSAL_BAD_BOOL" in os.environ:
            rows[0][os.environ["REHEARSAL_BAD_FIELD"]] = json.loads(os.environ["REHEARSAL_BAD_BOOL"])
        Path(os.environ["WORK_DIR"], "bq-options-result.json").write_text(json.dumps(rows))
        emit(rows)
    if "AS restored_columns" in sql:
        columns = re.search(r"IN \(([^)]*)\)\) AS restored_columns", sql).group(1)
        wanted = re.findall(r"'([a-z_]+)\.([a-z_]+)'", columns)
        tables = re.findall(r"'([a-z_]+)'", re.search(r"table_name IN \(([^)]*)\)\) AS retired_tables", sql).group(1))
        emit([{"restored_columns": str(sum(c in schema.get(t, []) for t, c in wanted)),
               "retired_tables": str(sum(t in schema for t in tables))}])
    if "AS reporting_date" in sql:
        if "`test-pmax-project.pmax_reporting_verify.campaign_truth`" not in sql: raise SystemExit("not the twin reporting")
        after = Path(os.environ["WORK_DIR"], "reporting-after")
        day = after.read_text() if after.exists() else "2026-09-01" if fault == "reporting_date" else "2026-09-18"
        emit([{"reporting_date": day}])
    if "AS snapshot_day" in sql:
        if fault == "days_malformed":
            print("not json"); sys.exit(0)
        bound = re.search(r"snapshot_date <= DATE '([0-9-]+)'", sql).group(1)
        days = [day for day in sorted(complete_days()) if day <= bound]
        if "AS snapshot_days" in sql:
            # One row: the days joined in date order, NULL when there are none.
            if "STRING_AGG(DISTINCT CAST(snapshot_date AS STRING), ',' ORDER BY CAST(snapshot_date AS STRING))" not in sql:
                raise SystemExit("unexpected snapshot-day aggregate")
            emit([{"snapshot_days": ",".join(days) or None}])
        emit([{"snapshot_day": day} for day in days])
    if "AS refillable_missing" in sql:
        # The rollback's step 2 rule over the tables the statement names (one account).
        first, last = re.search(r"snapshot_date BETWEEN DATE '([0-9-]+)' AND DATE '([0-9-]+)'", sql).groups()
        kinds = [kind for kind in rollback_release.ENTITY_KINDS
                 if f"`test-pmax-project.pmax_marts_verify.stg_entities_{kind}`" in sql]
        for kind in kinds:
            if "stg_entities_" + kind not in schema:
                print("BigQuery error in query operation: Not found: Table stg_entities_" + kind); sys.exit(2)
        def raw(kind, day):
            named = f"`test-pmax-project.pmax_raw.entities_{kind}`" in sql
            return raw_rows(kind, day) if named else 0
        refillable = gaps = 0
        for day in complete_days():
            if not first <= day <= last: continue
            for kind in kinds:
                if day in refill.get("stg_entities_" + kind, []): continue
                if raw(kind, day): refillable += 1
                elif not raw("customer", day): gaps += 1
        emit([{"refillable_missing": str(refillable), "raw_gaps": str(gaps)}])
    # GoogleSQL has no IF EXISTS before the table name on ADD or DROP COLUMN.
    if re.search(r"ALTER TABLE IF EXISTS `[^`]+` (?:ADD|DROP) COLUMN", sql):
        raise SystemExit("Syntax error: Expected keyword SET but got keyword ADD or DROP")
    if fault == "restore" and "ADD COLUMN IF NOT EXISTS" in sql and Path(os.environ["WORK_DIR"], "anchor-ran").exists():
        sys.exit(24)
    guard = (r"IF EXISTS \(SELECT 1 FROM `test-pmax-project\.pmax_marts_verify\.INFORMATION_SCHEMA\.TABLES` "
             r"WHERE table_name = '([a-z_]+)'\) THEN\s+ALTER TABLE `test-pmax-project\.pmax_marts_verify\.([a-z_]+)` "
             r"(ADD COLUMN IF NOT EXISTS ([a-z_]+) [A-Z0-9]+|DROP COLUMN IF EXISTS ([a-z_]+));\s+END IF;")
    for guarded, table, _, added, dropped in re.findall(guard, sql):
        if guarded != table: raise SystemExit("twin column guard checks another table: " + guarded)
        if table in schema:
            if added and added not in schema[table]: schema[table].append(added)
            if dropped: schema[table] = [column for column in schema[table] if column != dropped]
    sql = re.sub(guard, "", sql)
    for table in re.findall(r"DROP TABLE IF EXISTS `test-pmax-project\.pmax_marts_verify\.([a-z_]+)`", sql):
        schema.pop(table, None)
        refill.pop(table, None)
    for table in re.findall(r"CREATE TABLE IF NOT EXISTS `test-pmax-project\.pmax_marts_verify\.([a-z_]+)`", sql):
        schema.setdefault(table, ["snapshot_date"])
    day = next((a.split(":", 2)[2] for a in args if a.startswith("--parameter=as_of:DATE:")), None)
    for table in re.findall(r"DELETE FROM `test-pmax-project\.pmax_marts_verify\.([a-z_]+)` WHERE snapshot_date = @as_of", sql):
        if table not in schema: print("Not found: Table " + table, file=sys.stderr); sys.exit(2)
        if fault == "refill" and day == "2026-09-18":
            print("BigQuery error in query operation: injected refill refusal"); sys.exit(2)
        # One day of one table, as many rows as raw holds: none for an empty kind.
        if raw_rows(table.removeprefix("stg_entities_"), day):
            refill.setdefault(table, []).append(day)
        else:
            refill.setdefault(table, [])
    if "ALTER TABLE" in sql or "DROP COLUMN" in sql:
        raise SystemExit("unguarded twin column change: " + sql)
    save("REHEARSAL_SCHEMA", schema); save("REHEARSAL_REFILL", refill)
    print("[]"); sys.exit(0)
raise SystemExit("unexpected command")
'''
        for command in ("gcloud", "bq", "uv", "git"):
            path = self.bin / command
            path.write_text(f"#!{sys.executable}\n" + shim)
            path.chmod(0o755)

    def run_phase(self, **env):
        return subprocess.run(["bash", "-c", '''set -euo pipefail
          export REHEARSAL_PHASE_PID=$$
          source "$1"
          source "$2"
          printf 'record=%s\\n' "${REHEARSAL_RECORD:-unset}"
        ''', "bash", str(self.functions), str(self.phase)], env={**self.env, **env},
            text=True, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)

    def mutate(self, old, new, count=1):
        """Remove one part of phase 88 from the copy under test."""
        text = self.phase.read_text()
        self.assertEqual(text.count(old), count, old)
        self.phase.write_text(text.replace(old, new))

    def use_recorded_anchor_config_parser(self):
        """Exercise the recorded anchor's real fields and defaults when available."""
        product = Path(sys.argv[1])
        records = sorted((product / "deployments").glob("*/rollback-anchor.txt"))
        if not records:
            self.skipTest("recorded rollback anchor is unavailable")
        self.assertEqual(len(records), 1, "rehearsal fixture needs one recorded rollback anchor")
        match = re.search(r"^anchor_source_commit=([0-9a-fA-F]{7,40})$",
                          records[0].read_text(), re.M)
        self.assertIsNotNone(match, "recorded rollback anchor must name a source commit")
        repository = subprocess.run(
            ["git", "rev-parse", "--is-inside-work-tree"], cwd=product,
            check=False, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        if repository.returncode:
            self.skipTest("recorded rollback anchor repository metadata is unavailable")
        available = subprocess.run(
            ["git", "rev-parse", "--verify", "--quiet", match[1] + "^{commit}"],
            cwd=product, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        if available.returncode == 1:
            self.skipTest("recorded rollback anchor commit is unavailable in this repository")
        available.check_returncode()
        source = subprocess.run(
            ["git", "show", match[1] + ":products/pmax-performance-pack/src/pmax_pack/config.py"],
            cwd=product, check=True, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        (self.anchor / "src/pmax_pack/config.py").write_text(source.stdout)
        if "reporting_verify" not in source.stdout:
            # A recorded anchor older than v2.1.0 has no reporting twin, so its
            # rebuild would publish into live reporting: refused before mutation.
            result = self.run_phase()
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn("anchor config has no datasets.reporting_verify", result.stdout)
            self.assert_no_mutation()
            self.skipTest("the recorded anchor predates the reporting twin; refusal checked")

    def calls(self):
        return [json.loads(line) for line in self.log.read_text().splitlines()] if self.log.exists() else []

    @staticmethod
    def statement(call):
        """The SQL a bq call ran: its stdin when piped, else the last argument."""
        return call.get("stdin") or call["args"][-1]

    def record(self):
        return self.work / "deployments/test-pmax-project/rehearsal-evidence-sha256-test.json"

    def twin(self):
        return json.loads(self.schema.read_text())

    def anchor_rebuilds(self):
        return [c for c in self.calls() if c["command"] == "uv" and "rebuild" in c["args"]]

    def assert_no_mutation(self):
        for call in self.calls():
            self.assertNotIn(call["command"], ("bq",))
            self.assertNotIn("--apply", call["args"])
            self.assertNotIn("rebuild", call["args"])
            self.assertFalse(call["args"][:3] == ["run", "jobs", "execute"])

    def assert_twin_restored(self):
        self.assertEqual(self.twin(), CANDIDATE_COLUMNS)

    def test_every_complete_day_is_refilled_past_bqs_default_100_rows(self):
        # The fake bq prints at most 100 rows by default, as bq does; a twin
        # with 101 complete days must still have all 101 listed and refilled.
        from datetime import date, timedelta
        days = [(date(2026, 9, 18) - timedelta(days=offset)).isoformat() for offset in range(100, -1, -1)]
        result = self.run_phase(REHEARSAL_COMPLETE_DAYS=",".join(days))
        self.assertEqual(result.returncode, 0, result.stdout[-3000:])
        self.assertEqual(json.loads(self.record().read_text())["anchor_refill_days"], days)
        refilled = sorted({next(a for a in c["args"] if a.startswith("--parameter=as_of:DATE:")).rsplit(":", 1)[1]
                           for c in self.calls() if c["command"] == "bq" and "DELETE FROM" in self.statement(c)})
        self.assertEqual(refilled, days)

    def test_v210_anchor_rollback_runs_in_runbook_order_on_the_twin(self):
        result = self.run_phase()
        self.assertEqual(result.returncode, 0, result.stdout)
        data = json.loads(self.record().read_text())
        for field in ("rehearsal_passed", "option_map_asserted", "never_expire_asserted",
                      "anchor_rebuild_passed", "twin_restored"):
            self.assertIs(data[field], True)
        self.assertEqual(data["image_digest"], self.env["IMAGE_REF"])
        self.assertEqual(data["anchor_source_commit"], "a" * 40)
        self.assertEqual(data["anchor_digest"], ANCHOR_DIGEST)
        self.assertEqual((data["anchor_release"], data["candidate_release"]), ("v2.1.0", "v2.2.0"))
        self.assertEqual(data["anchor_hard_failures"], 0)
        self.assertEqual(data["anchor_as_of"], "2026-09-18")
        self.assertEqual(data["anchor_refill_days"], ["2026-09-16", "2026-09-18"])
        self.assertTrue(data["anchor_report_uri"].startswith("gs://test-report/reports/test-pmax-project/"))
        # The anchor's rebuild rewrites its whole 90-day reporting window.
        self.assertEqual(data["anchor_window_uncovered_days"], 0)
        self.assertEqual(data["anchor_window_uncovered_days_source"], "anchor_reporting_window")
        self.assertEqual(data["retention_operator_account"], "operator@example.test")
        self.assertEqual(data["retention_operator_impersonation"], "")
        for gone in ("anchor_scripts_passed", "cohort_counting_restored"):
            self.assertNotIn(gone, data)
        calls = self.calls()
        bq_calls = [c for c in calls if c["command"] == "bq"]
        self.assertTrue(bq_calls)
        for call in bq_calls:
            self.assertIn("--location=us-east4", call["args"])
            self.assertIn("--headless=true", call["args"])
            self.assertNotIn("--location=EU", call["args"])
            self.assertEqual(call["impersonation"], "")
            for label in ("app:pmax", "env:verify", "stage:ladder-88"):
                self.assertIn("--label=" + label, call["args"])
            self.assertTrue(any(a.startswith("--label=run_id:") for a in call["args"]))
            # The refill statements and the refill check read raw: the scan cap.
            # Every other statement reads at most two tables: 100 MiB.
            scan = any(needle in self.statement(call) for needle in
                       ("@as_of", "CREATE TABLE IF NOT EXISTS", "AS refillable_missing"))
            self.assertIn("--maximum_bytes_billed=" + ("10737418240" if scan else "104857600"), call["args"])
        cloud = [c for c in calls if c["args"][:3] == ["run", "jobs", "execute"]]
        self.assertEqual(len(cloud), 2)
        self.assertIn("--args=rebuild,--as-of,2026-09-18,--target-dataset,pmax_marts_verify", cloud[1]["args"])
        # The anchor's own CLI, from the verified checkout's locked environment.
        rebuilds = self.anchor_rebuilds()
        self.assertEqual(len(rebuilds), 1)
        args = rebuilds[0]["args"]
        self.assertEqual(args[:7], ["run", "--project", str(self.anchor.resolve()), "--frozen", "--no-dev",
                                    "--exact", "--no-env-file"])
        self.assertEqual(args[7:], ["pmax-pack", "rebuild", "--as-of", "2026-09-18",
                                    "--target-dataset", "pmax_marts_verify"])
        self.assertEqual(rebuilds[0]["config"], str(self.config.resolve()))
        self.assertEqual(rebuilds[0]["impersonation"], "")
        # A tag of this attempt that v2.1.0 keeps whole in its run id.
        self.assertRegex(rebuilds[0]["run_id"], r"^a88-[0-9a-f]{16}$")
        self.assertRegex(data["anchor_report_uri"], r"^gs://test-report/reports/test-pmax-project/"
                         r"rebuild-2026-09-18-[0-9]{8}-[0-9]{12}-" + rebuilds[0]["run_id"] + r"\.md$")
        self.assertEqual(rebuilds[0]["uv_env"]["UV_PROJECT_ENVIRONMENT"], str(self.work / "rehearsal-anchor-venv"))
        self.assertFalse(Path(rebuilds[0]["ads_path"]).exists())
        # Ignored bytecode caches in the anchor checkout never shadow its verified sources.
        self.assertTrue(rebuilds[0]["pycache_prefix"].endswith("/rehearsal-anchor-pycache"))
        # Rollback order: drop the added columns, reporting date, days, refill,
        # refill check, anchor rebuild, its report, reporting date again,
        # restore and its proof.
        def first(predicate):
            return next(i for i, c in enumerate(calls) if predicate(c))
        bq = lambda needle: (lambda c: c["command"] == "bq" and needle in self.statement(c))
        dates = [i for i, c in enumerate(calls) if bq("AS reporting_date")(c)]
        self.assertEqual(len(dates), 2)
        order = [first(lambda c: c["args"][:3] == ["run", "jobs", "execute"] and "pmax_marts_verify" in " ".join(c["args"]) and "--dry-run" not in " ".join(c["args"])),
                 first(bq("DROP COLUMN IF EXISTS primary_for_goal")),
                 dates[0], first(bq("AS snapshot_day")),
                 first(bq("CREATE TABLE IF NOT EXISTS")), first(bq("DELETE FROM")),
                 first(bq("AS refillable_missing")),
                 first(lambda c: c["command"] == "uv" and "rebuild" in c["args"]),
                 first(lambda c: c["args"][:2] == ["storage", "cat"]),
                 dates[1],
                 max(i for i, c in enumerate(calls) if c["command"] == "bq" and "ADD COLUMN IF NOT EXISTS" in self.statement(c)),
                 first(bq("AS restored_columns"))]
        self.assertEqual(order, sorted(order))
        # The check names all nine history tables and their nine raw tables.
        check = self.statement(calls[first(bq("AS refillable_missing"))])
        for table in REFILL:
            self.assertIn(f"`test-pmax-project.pmax_marts_verify.{table}`", check)
            self.assertIn(f"`test-pmax-project.pmax_raw.{table.removeprefix('stg_')}`", check)
        refills = [c for c in calls if c["command"] == "bq" and "DELETE FROM" in self.statement(c)]
        self.assertEqual(len(refills), 9 * 2)
        days = [next(a for a in c["args"] if a.startswith("--parameter=as_of:DATE:")) for c in refills]
        self.assertEqual(days, sorted(days))
        for call in refills:
            self.assertFalse([a for a in call["args"][1:] if not a.startswith("--")],
                             "refill SQL must not be a positional bq argument")
        self.assert_twin_restored()
        self.assertIn("looker retries=0", result.stdout)

    def test_a_anchor_file_missing_or_naming_another_digest_refuses_before_mutation(self):
        for case in ("missing", "other_pointer", "other_anchor", "no_pointer"):
            with self.subTest(case=case):
                self.setUp()
                if case == "missing":
                    self.anchor_file.unlink()
                elif case == "other_pointer":
                    self.pointer.write_text("test-image@sha256:older\n")
                elif case == "other_anchor":
                    self.anchor_file.write_text(self.anchor_file.read_text().replace(ANCHOR_DIGEST, "test-image@sha256:older"))
                else:
                    self.pointer.unlink()
                result = self.run_phase()
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("rollback-anchor.txt" if case != "no_pointer" else "previous-image.txt", result.stdout)
                self.assert_no_mutation()
                self.assertFalse(self.record().exists())

    def test_b_anchor_exit_or_hard_failure_fails_and_restores(self):
        for fault, needle in (("anchor_exit", "the anchor rebuild exited 2"),
                              ("anchor_hard", "the anchor report shows 1 hard failure(s)")):
            with self.subTest(fault=fault):
                self.log.unlink(missing_ok=True)
                self.schema.write_text("{}"); self.refill.write_text("{}")
                result = self.run_phase(REHEARSAL_FAULT=fault)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle, result.stdout)
                self.assertIn("twin restored", result.stdout)
                self.assertIs(json.loads(self.record().read_text())["rehearsal_passed"], False)
                self.assert_twin_restored()

    def test_c_columns_the_upgrade_added_must_go_before_the_anchor_runs(self):
        self.mutate('rehearsal_bq_step "${BQ_REHEARSAL[@]}" "$TWIN_DROP_SQL" ||', 'true ||')
        result = self.run_phase()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("added by the upgrade", result.stdout)
        self.assertIs(json.loads(self.record().read_text())["rehearsal_passed"], False)

    def test_d_skipping_the_refill_fails_before_the_anchor_runs(self):
        # v2.1.0's rebuild has no assertion on the history tables, so the
        # rehearsal's own check is what refuses a skipped refill.
        self.mutate('refill_run "$entry" "$day" ||', 'true ||')
        result = self.run_phase()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("the twin refill is incomplete before the anchor rebuild: 18 refillable", result.stdout)
        self.assertEqual(self.anchor_rebuilds(), [])
        self.assertIs(json.loads(self.record().read_text())["rehearsal_passed"], False)
        self.assert_twin_restored()

    def test_d_skipping_one_history_table_fails_before_the_anchor_runs(self):
        for table in REFILL:
            with self.subTest(table=table):
                self.setUp()
                self.mutate('for entry in "${REFILL_BUILD_STEPS[@]}"; do',
                            'for entry in "${REFILL_BUILD_STEPS[@]}"; do\n'
                            f'          [[ "$entry" != build_{table}:* ]] || continue')
                result = self.run_phase()
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("the twin refill is incomplete before the anchor rebuild: 2 refillable", result.stdout)
                self.assertEqual(self.anchor_rebuilds(), [])
                self.assert_twin_restored()

    def test_d_an_empty_entity_kind_is_not_missing_but_a_gone_raw_day_is(self):
        # The rollback's raw presence rule: no raw row of a kind on a day raw
        # entities_customer holds means the kind was empty that day.
        result = self.run_phase(REHEARSAL_RAW_EMPTY_KINDS="customer_asset,asset_group_signal")
        self.assertEqual(result.returncode, 0, result.stdout)
        self.setUp()
        result = self.run_phase(REHEARSAL_RAW_GONE_DAYS="2026-09-16")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("0 refillable (table, account, day) rows missing, 9 with the raw day gone", result.stdout)
        self.assertEqual(self.anchor_rebuilds(), [])
        self.assert_twin_restored()

    def test_d_a_failed_refill_statement_fails_before_the_anchor_runs(self):
        result = self.run_phase(REHEARSAL_FAULT="refill")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("for 2026-09-18 failed", result.stdout)
        self.assertEqual(self.anchor_rebuilds(), [])
        self.assert_twin_restored()

    def test_e_the_twin_must_be_put_back(self):
        # The restore after the anchor runs inside restore_twin.
        self.mutate('  [[ -z "$TWIN_RESTORE_SQL" ]] || run_cmd "${BQ_REHEARSAL[@]}" "$TWIN_RESTORE_SQL"\n  if [[ "$PLAN" -eq 1 ]]',
                    '  if [[ "$PLAN" -eq 1 ]]')
        result = self.run_phase()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("the twin is not back in the candidate's shape", result.stdout)
        self.assertIs(json.loads(self.record().read_text())["rehearsal_passed"], False)

    def test_e_a_failed_step_prints_what_bq_answered_and_restores(self):
        for fault, needle in (("drop", "injected column drop refusal"),
                              ("refill", "injected refill refusal")):
            with self.subTest(fault=fault):
                self.setUp()
                result = self.run_phase(REHEARSAL_FAULT=fault)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("BigQuery error in query operation: " + needle, result.stdout)
                self.assertIn("twin restored", result.stdout)
                self.assertEqual(self.anchor_rebuilds(), [])
                self.assert_twin_restored()

    def test_e_a_malformed_answer_between_drop_and_restore_still_restores(self):
        result = self.run_phase(REHEARSAL_FAULT="days_malformed")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("the twin snapshot-day read failed", result.stdout)
        self.assertIn("twin restored", result.stdout)
        self.assert_twin_restored()

    def test_e_an_interrupt_during_the_anchor_block_restores_the_twin(self):
        for fault, signal_name in (("interrupt_int", "INT"), ("interrupt_term", "TERM")):
            with self.subTest(signal=signal_name):
                self.setUp()
                result = self.run_phase(REHEARSAL_FAULT=fault)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(f"anchor rehearsal interrupted by SIG{signal_name}; twin restored", result.stdout)
                self.assertIs(json.loads(self.record().read_text())["rehearsal_passed"], False)
                self.assert_twin_restored()

    def test_e_a_rerun_from_a_twin_left_half_way_passes(self):
        # An interrupted earlier attempt: added columns dropped, all nineteen
        # retired tables present, part of the history refilled.
        schema = {**CANDIDATE_COLUMNS, **PRE_V220_TWIN, **{table: ["date"] for table in RETIRED}}
        self.schema.write_text(json.dumps(schema))
        self.refill.write_text(json.dumps({table: ["2026-09-16"] for table in REFILL[:4]}))
        result = self.run_phase()
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIs(json.loads(self.record().read_text())["rehearsal_passed"], True)
        self.assert_twin_restored()

    def test_f_the_report_must_be_this_attempts_rebuild_of_reporting_verify(self):
        for fault, needle in (
                ("report_stale", "the anchor rebuild printed no report URI of this attempt"),
                ("report_other_run", "it is not run rebuild-2026-09-18-"),
                ("report_live", "it names no pmax_reporting_verify table"),
                ("report_dry_run", "it is a dry run"),
                ("report_mode", "it is not a rebuild")):
            with self.subTest(fault=fault):
                self.setUp()
                result = self.run_phase(REHEARSAL_FAULT=fault)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle, result.stdout)
                self.assertIs(json.loads(self.record().read_text())["rehearsal_passed"], False)
                self.assert_twin_restored()

    def test_f_the_twin_must_report_the_same_date_after_the_anchor(self):
        result = self.run_phase(REHEARSAL_FAULT="reporting_after")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("after the anchor rebuild the twin reports 2026-09-17, not 2026-09-18", result.stdout)
        self.assert_twin_restored()

    def test_g_the_anchor_runs_from_its_own_project_whatever_the_caller_set(self):
        # The candidate's own environment, as a caller that ran the gates with
        # UV_NO_SYNC=1 inside it would leave it.
        caller = {"UV_PROJECT_ENVIRONMENT": str(root / ".venv"), "UV_NO_SYNC": "1", "UV_NO_PROJECT": "1",
                  "UV_ENV_FILE": str(self.work / "caller.env"), "UV_PYTHON": sys.executable,
                  "UV_WORKING_DIR": str(root), "VIRTUAL_ENV": str(root / ".venv")}
        (self.work / "caller.env").write_text("PMAX_TEST_CALLER_ENV_FILE=1\n")
        result = self.run_phase(**caller)
        self.assertEqual(result.returncode, 0, result.stdout)
        rebuild = self.anchor_rebuilds()[0]
        self.assertEqual(rebuild["args"][:7], ["run", "--project", str(self.anchor.resolve()), "--frozen",
                                               "--no-dev", "--exact", "--no-env-file"])
        self.assertEqual(rebuild["uv_env"], {**{key: None for key in caller},
                                             "UV_PROJECT_ENVIRONMENT": str(self.work / "rehearsal-anchor-venv")})
        self.assertEqual(rebuild["config"], str(self.config.resolve()))

    def test_g_a_cap_below_the_per_table_floor_is_refused_as_bigquery_refuses_it(self):
        # The fake bq refuses what BigQuery refuses before the job runs.
        self.mutate("REHEARSAL_CHECK_CAP=104857600", "REHEARSAL_CHECK_CAP=10485760")
        result = self.run_phase()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("Query exceeded limit for bytes billed: 10485760. 20971520 or higher required.", result.stdout)

    def test_e_a_failed_restore_fails_the_phase(self):
        result = self.run_phase(REHEARSAL_FAULT="restore")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIs(json.loads(self.record().read_text())["rehearsal_passed"], False)

    def test_reporting_date_other_than_the_candidate_rebuild_fails(self):
        result = self.run_phase(REHEARSAL_FAULT="reporting_date")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("not the candidate rebuild's 2026-09-18", result.stdout)
        self.assertEqual(self.anchor_rebuilds(), [])
        self.assert_twin_restored()

    def test_foreign_generation_schemas_are_reset_once_before_candidate_rebuild(self):
        for shape in ("extra_column", "missing_counting"):
            with self.subTest(shape=shape):
                self.log.unlink(missing_ok=True)
                self.refill.write_text("{}")
                foreign = {table: (columns + ["legacy_extra"] if shape == "extra_column"
                                   else columns[:-1]) for table, columns in CANDIDATE_COLUMNS.items()
                           if table in COHORT_TABLES}
                self.schema.write_text(json.dumps(foreign))
                result = self.run_phase()
                self.assertEqual(result.returncode, 0, result.stdout)
                calls = self.calls()
                resets = [i for i, call in enumerate(calls) if call["command"] == "bq"
                          and "DROP TABLE IF EXISTS `test-pmax-project.pmax_marts_verify.mart_cohort_asset`" in call["args"][-1]]
                self.assertEqual(len(resets), 1)
                candidate = next(i for i, call in enumerate(calls) if "--args=rebuild,--as-of,2026-09-18,--target-dataset,pmax_marts_verify" in call["args"])
                self.assertLess(resets[0], candidate)
                targets = ["test-pmax-project.pmax_marts_verify." + table for table in COHORT_TABLES]
                self.assertCountEqual(re.findall(r"DROP TABLE IF EXISTS `([^`]+)`", calls[resets[0]]["args"][-1]), targets)
                record = json.loads(self.record().read_text())
                self.assertEqual([event["before"] for event in record["cohort_table_drops"]], ["candidate_rebuild"])
                for event in record["cohort_table_drops"]:
                    self.assertCountEqual(event["tables"], targets)
                    self.assertTrue(event["completed_at"])
                self.assert_twin_restored()

    def test_twin_refill_renders_through_the_twin_route_only(self):
        # One renderer serves phase 88 (--target twin) and the operator's live
        # refill helper (--target live, behind a typed yes). Phase 88 renders
        # through the twin route only and never runs that helper.
        result = self.run_phase()
        calls = self.calls()
        renders = [c["args"] for c in calls if c["command"] == "uv"
                   and any(a.endswith("/entity_staging_refill.py") for a in c["args"])]
        self.assertEqual(len(renders), 1, result.stdout)
        self.assertEqual(renders[0][renders[0].index("--target") + 1], "twin")
        for call in calls:
            self.assertNotIn("live", [b for a, b in zip(call["args"], call["args"][1:]) if a == "--target"])
            self.assertFalse(any("rollback-refill-entity-staging" in a for a in call["args"]), call)
        self.assertEqual(result.returncode, 0, result.stdout)
        refills = [self.statement(c) for c in calls if c["command"] == "bq" and "DELETE FROM" in self.statement(c)]
        self.assertTrue(refills)
        for sql in refills:
            self.assertIn("`test-pmax-project.pmax_marts_verify.stg_entities_", sql)

    def run_with_anchor_window(self, name, window, **changes):
        """Phase 88 with an anchor config changed from this deployment's, and
        the candidate reporting width set to window; returns the record."""
        self.log.unlink(missing_ok=True)
        self.schema.write_text("{}"); self.refill.write_text("{}")
        config = yaml.safe_load(self.config.read_text())
        config.update(changes)
        anchor_config = self.work / name
        anchor_config.write_text(yaml.safe_dump(config))
        result = self.run_phase(PMAX_ANCHOR_CONFIG=str(anchor_config),
                                REPORTING_WINDOW_DAYS=str(window),
                                PMAX_RETENTION_CONFIRMED=str(window + 1))
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(self.anchor_rebuilds()[0]["config"], str(anchor_config.resolve()))
        return json.loads(self.record().read_text())

    def test_anchor_uncovered_days_follow_the_anchors_reporting_window(self):
        # A v2.1.0-shaped anchor rebuilds as_of minus its reporting_window_days
        # through as_of, whatever its cohort days and margin.
        for window, changes, expected in (
                (90, {}, 0),
                (90, {"cohort_days": [1, 7], "restatement_margin_days": 2}, 0),
                (90, {"reporting_window_days": 60}, 30),
                (60, {"reporting_window_days": 90}, 0),
                (90, {"reporting_window_days": 45, "cohort_days": [1, 7, 30],
                      "restatement_margin_days": 7}, 45)):
            with self.subTest(window=window, changes=changes):
                record = self.run_with_anchor_window("anchor-window-config.yaml", window, **changes)
                self.assertEqual(record["anchor_window_uncovered_days"], expected)
                self.assertEqual(record["anchor_window_uncovered_days_source"], "anchor_reporting_window")

    def use_anchor_parser_without_reporting_window(self):
        """An anchor parser shaped like a release older than v2.1.0's
        reporting window: this release's parser, minus reporting_window_days."""
        (self.anchor / "src/pmax_pack/config.py").write_text('''
from dataclasses import fields, make_dataclass
import importlib.util
import sys

_spec = importlib.util.spec_from_file_location("older_shape_base_config", %r)
_base = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = _base
_spec.loader.exec_module(_base)
_KEPT = [field for field in fields(_base.Config) if field.name != "reporting_window_days"]
Config = make_dataclass("Config", [(field.name, field.type) for field in _KEPT], module=__name__)


def load_config(path, run_date=None):
    config = _base.load_config(path, run_date=run_date)
    return Config(**{field.name: getattr(config, field.name) for field in _KEPT})
''' % str(root / "src/pmax_pack/config.py"))

    def test_anchor_without_a_reporting_window_keeps_its_cohort_window(self):
        self.use_anchor_parser_without_reporting_window()
        for window, changes, expected in (
                (90, {}, 53),
                (90, {"cohort_days": [1, 7], "restatement_margin_days": 2}, 81),
                (37, {}, 0), (14, {}, 0)):
            with self.subTest(window=window, changes=changes):
                record = self.run_with_anchor_window("anchor-cohort-config.yaml", window, **changes)
                self.assertEqual(record["anchor_window_uncovered_days"], expected)
                self.assertEqual(record["anchor_window_uncovered_days_source"], "anchor_cohort_window")

    def recorded_anchor_band(self, days=None, margin=None, window=90):
        """What the recorded anchor's rebuild leaves uncovered, by its own rule;
        days and margin left out are the recorded release's own defaults."""
        parser = self.anchor / "src/pmax_pack/config.py"
        if "reporting_window_days" in parser.read_text():
            return 0, "anchor_reporting_window"
        defaults = {}
        exec(compile(parser.read_text(), str(parser), "exec"), defaults)
        days = defaults["DEFAULT_COHORT_DAYS"] if days is None else days
        margin = defaults["DEFAULT_RESTATEMENT_MARGIN_DAYS"] if margin is None else margin
        return max(0, window - (max(days) + margin)), "anchor_cohort_window"

    def test_recorded_anchor_fields_define_the_uncovered_days(self):
        self.use_recorded_anchor_config_parser()
        for days, margin in (([1, 7, 30], 7), ([1, 7], 2)):
            with self.subTest(days=days, margin=margin):
                self.log.unlink(missing_ok=True)
                self.schema.write_text("{}"); self.refill.write_text("{}")
                config = yaml.safe_load(self.config.read_text())
                config.update(cohort_days=days, restatement_margin_days=margin)
                anchor_config = self.work / "anchor-fields-config.yaml"
                anchor_config.write_text(yaml.safe_dump(config))
                result = self.run_phase(PMAX_ANCHOR_CONFIG=str(anchor_config))
                self.assertEqual(result.returncode, 0, result.stdout)
                record = json.loads(self.record().read_text())
                self.assertEqual((record["anchor_window_uncovered_days"], record["anchor_window_uncovered_days_source"]),
                                 self.recorded_anchor_band(days, margin))

    def test_v210_config_parser_fits_the_twin_contract(self):
        """The live release's own parser (v2.1.0, commit 202c0eaf5) reads the
        candidate's config and names the same twins, so its rebuild stays on them."""
        source = subprocess.run(
            ["git", "show", "202c0eaf5f6870063c7fd6707f5655e3baff42f6:products/pmax-performance-pack/src/pmax_pack/config.py"],
            cwd=Path(sys.argv[1]), text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        if source.returncode:
            self.skipTest("the v2.1.0 commit is not in this clone")
        (self.anchor / "src/pmax_pack/config.py").write_text(source.stdout)
        result = self.run_phase()
        self.assertEqual(result.returncode, 0, result.stdout)
        record = json.loads(self.record().read_text())
        # v2.1.0's rebuild with no window override rewrites as_of minus its
        # reporting_window_days (90) through as_of: no candidate day is left.
        self.assertEqual(record["anchor_window_uncovered_days"], 0)
        self.assertEqual(record["anchor_window_uncovered_days_source"], "anchor_reporting_window")
        # A narrower anchor window, read by v2.1.0's own parser, leaves the rest.
        record = self.run_with_anchor_window("anchor-v210-60-config.yaml", 90, reporting_window_days=60)
        self.assertEqual(record["anchor_window_uncovered_days"], 30)
        self.assertEqual(record["anchor_window_uncovered_days_source"], "anchor_reporting_window")

    def test_anchor_config_defaults_to_the_config_this_pass_read(self):
        env = dict(self.env)
        env.pop("PMAX_ANCHOR_CONFIG")
        self.env = env
        result = self.run_phase()
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(json.loads(self.record().read_text())["anchor_config"], str(self.config.resolve()))
        self.assertEqual(self.anchor_rebuilds()[0]["config"], str(self.config.resolve()))

    def test_rehearsal_records_verified_adc_and_time_travel_sources(self):
        for source, hours in (("metadata", 72), ("default", 168)):
            with self.subTest(source=source):
                self.schema.write_text("{}"); self.refill.write_text("{}")
                result = self.run_phase(REHEARSAL_TIME_TRAVEL_SOURCE=source)
                self.assertEqual(result.returncode, 0, result.stdout)
                record = json.loads(self.record().read_text())
                self.assertIs(record["retention_operator_adc_verified"], True)
                self.assertEqual(record["time_travel_hours"], {"test-pmax-project.pmax_marts_verify": hours})
                self.assertEqual(record["time_travel_hours_source"], {"test-pmax-project.pmax_marts_verify": source})

    def test_rehearsal_uses_current_attempt_metadata_with_immutable_inventory(self):
        for shape in ("legacy", "prior_metadata"):
            with self.subTest(shape=shape):
                self.schema.write_text("{}"); self.refill.write_text("{}")
                result = self.run_phase(REHEARSAL_RECORD_SHAPE=shape,
                                        REHEARSAL_TIME_TRAVEL_SOURCE="default")
                self.assertEqual(result.returncode, 0, result.stdout)
                record = json.loads(self.record().read_text())
                self.assertEqual(record["time_travel_hours"], {"test-pmax-project.pmax_marts_verify": 168})
                self.assertEqual(record["time_travel_hours_source"], {"test-pmax-project.pmax_marts_verify": "default"})

    def test_incremental_confirmation(self):
        cfg = yaml.safe_load(self.config.read_text()); cfg["storage"] = "incremental"
        self.config.write_text(yaml.safe_dump(cfg))
        result = self.run_phase(STORAGE="incremental", PMAX_RETENTION_CONFIRMED="never")
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(json.loads(self.record().read_text())["confirmed_value"], "never")

    def test_bq_string_bool_shape_passes_and_records_native_booleans(self):
        result = self.run_phase()
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(json.loads((self.work / "bq-options-result.json").read_text()),
                         [{"option_map_matches": "true", "never_expire_matches": "true"}])
        data = json.loads(self.record().read_text())
        self.assertIs(data["option_map_asserted"], True)
        self.assertIs(data["never_expire_asserted"], True)

    def test_native_and_case_insensitive_bool_shapes_pass(self):
        for shape in ("native", "mixed"):
            with self.subTest(shape=shape):
                self.schema.write_text("{}"); self.refill.write_text("{}")
                result = self.run_phase(REHEARSAL_BOOL_SHAPE=shape)
                self.assertEqual(result.returncode, 0, result.stdout)
                data = json.loads(self.record().read_text())
                self.assertIs(data["option_map_asserted"], True)
                self.assertIs(data["never_expire_asserted"], True)

    def test_malformed_bool_cells_refuse_without_success_or_anchor_writes(self):
        for field in ("option_map_matches", "never_expire_matches"):
            for value in (None, 0, 1, 1.0, "1", "yes", " true ", [], {}):
                with self.subTest(field=field, value=value):
                    self.log.unlink(missing_ok=True)
                    self.schema.write_text("{}"); self.refill.write_text("{}")
                    result = self.run_phase(REHEARSAL_BAD_FIELD=field, REHEARSAL_BAD_BOOL=json.dumps(value))
                    self.assertNotEqual(result.returncode, 0, result.stdout)
                    self.assertIn("phase 88 option predicates are malformed", result.stdout)
                    data = json.loads(self.record().read_text())
                    for key in ("rehearsal_passed", "option_map_asserted", "never_expire_asserted"):
                        self.assertIs(data[key], False)
                    self.assertFalse(any("DROP COLUMN" in self.statement(c) for c in self.calls() if c["command"] == "bq"))
                    self.assertEqual(self.anchor_rebuilds(), [])

    def test_native_and_case_insensitive_false_cells_fail_the_predicate(self):
        for shape in ("native", "mixed"):
            for fault, message, field in (("options", "option map mismatch", "option_map_asserted"),
                                          ("protected", "never-expire names mismatch", "never_expire_asserted")):
                with self.subTest(shape=shape, fault=fault):
                    self.schema.write_text("{}"); self.refill.write_text("{}")
                    result = self.run_phase(REHEARSAL_BOOL_SHAPE=shape, REHEARSAL_FAULT=fault)
                    self.assertNotEqual(result.returncode, 0, result.stdout)
                    self.assertIn("phase 88 " + message, result.stdout)
                    self.assertIs(json.loads(self.record().read_text())[field], False)

    def test_missing_anchor_precedes_every_mutation(self):
        result = self.run_phase(PMAX_ANCHOR_CHECKOUT="")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("PMAX_ANCHOR_CHECKOUT", result.stdout)
        self.assert_no_mutation()

    def test_missing_anchor_config_refuses(self):
        result = self.run_phase(PMAX_ANCHOR_CONFIG=str(self.work / "missing.yaml"))
        self.assertNotEqual(result.returncode, 0); self.assertIn("PMAX_ANCHOR_CONFIG", result.stdout)
        self.assert_no_mutation()

    def test_anchor_config_parser_outside_checkout_refuses_before_mutation(self):
        parser = self.anchor / "src/pmax_pack/config.py"
        outside = self.work / "outside-anchor-config.py"
        parser.rename(outside)
        parser.symlink_to(outside)
        result = self.run_phase()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("anchor config parser is outside verified checkout", result.stdout)
        self.assertFalse(self.record().exists())
        self.assert_no_mutation()

    def test_wrong_anchor_commit_refuses_before_mutation(self):
        result = self.run_phase(REHEARSAL_FAULT="commit")
        self.assertNotEqual(result.returncode, 0); self.assertIn("anchor", result.stdout)
        self.assert_no_mutation()

    def test_dirty_or_untracked_anchor_refuses_before_mutation(self):
        for fault in ("dirty_anchor", "untracked_src", "untracked_deploy", "untracked_root"):
            with self.subTest(fault=fault):
                self.log.unlink(missing_ok=True)
                result = self.run_phase(REHEARSAL_FAULT=fault, REHEARSAL_BOOL_SHAPE="native")
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("anchor checkout", result.stdout)
                self.assert_no_mutation()

    def test_running_execution_refuses_before_any_execution_or_mutation(self):
        # The rehearsal starts executions only on an idle ladder.
        result = self.run_phase(REHEARSAL_FAULT="busy")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("88-rehearsal refuses a running execution", result.stdout)
        self.assert_no_mutation()

    def test_signed_review_required_before_any_mutation(self):
        result = self.run_phase(REVIEW_RECORDED="0")
        self.assertNotEqual(result.returncode, 0); self.assertIn("phase 88 requires the signed review", result.stdout)
        self.assert_no_mutation()

    def test_runtime_identity_refuses_before_mutation(self):
        result = self.run_phase(REHEARSAL_FAULT="runtime_identity")
        self.assertNotEqual(result.returncode, 0); self.assertIn("operator", result.stdout)
        self.assert_no_mutation()

    def test_operator_calls_clear_inherited_impersonation(self):
        result = self.run_phase(CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT="runtime@example.test")
        self.assertEqual(result.returncode, 0, result.stdout)
        for call in self.calls():
            if call["command"] == "bq" or "retention" in call["args"] or "rebuild" in call["args"] \
                    or call["args"][:2] == ["storage", "cat"]:
                self.assertEqual(call["impersonation"], "")

    def test_real_option_map_mismatch_refuses(self):
        result = self.run_phase(REHEARSAL_FAULT="options")
        self.assertNotEqual(result.returncode, 0); self.assertIn("phase 88 option map mismatch", result.stdout)
        self.assertFalse(json.loads(self.record().read_text())["option_map_asserted"])
        self.assertEqual(self.anchor_rebuilds(), [])

    def test_real_never_expire_mismatch_refuses(self):
        result = self.run_phase(REHEARSAL_FAULT="protected")
        self.assertNotEqual(result.returncode, 0); self.assertIn("phase 88 never-expire names mismatch", result.stdout)
        self.assertFalse(json.loads(self.record().read_text())["never_expire_asserted"])

    def test_twin_gains_added_columns_before_candidate_rebuild(self):
        # Twin tables an earlier rehearsal left lack the new columns the
        # candidate inserts positionally; a fresh twin has neither table.
        for existing in (PRE_V220_TWIN, {}):
            with self.subTest(existing=sorted(existing)):
                self.log.unlink(missing_ok=True)
                self.schema.write_text(json.dumps(existing)); self.refill.write_text("{}")
                result = self.run_phase()
                self.assertEqual(result.returncode, 0, result.stdout)
                calls = self.calls()
                candidate = next(i for i, c in enumerate(calls) if "--args=rebuild,--as-of,2026-09-18,--target-dataset,pmax_marts_verify" in c["args"])
                migration = [i for i, c in enumerate(calls) if c["command"] == "bq" and "ADD COLUMN IF NOT EXISTS primary_for_goal" in self.statement(c)]
                self.assertEqual(len(migration), 2)
                self.assertLess(migration[0], candidate)
                self.assertGreater(migration[1], candidate)
                self.assert_twin_restored()

    def test_leftover_retired_tables_are_dropped_before_twin_option_map(self):
        schema = {**CANDIDATE_COLUMNS, **{table: ["date"] for table in RETIRED}}
        self.schema.write_text(json.dumps(schema))
        result = self.run_phase()
        self.assertEqual(result.returncode, 0, result.stdout)
        # Every retired table is gone before the retention check reads the twin.
        seen = json.loads((self.work / "retention-saw-tables.json").read_text())
        self.assertFalse(set(RETIRED) & set(seen), seen)
        self.assertIs(json.loads(self.record().read_text())["never_expire_asserted"], True)
        self.assert_twin_restored()

    def test_failures_invalidate_old_success_evidence(self):
        result = self.run_phase()
        self.assertEqual(result.returncode, 0, result.stdout)
        for fault in ("retention", "options", "anchor_exit", "anchor_hard", "refill", "looker"):
            with self.subTest(fault=fault):
                self.log.unlink(missing_ok=True)
                self.schema.write_text("{}"); self.refill.write_text("{}")
                result = self.run_phase(REHEARSAL_FAULT=fault)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertFalse(json.loads(self.record().read_text())["rehearsal_passed"])

    def test_anchor_config_cannot_redirect_project_or_twins(self):
        for change in ({"deployment": {"project": "other-test-project", "region": "europe-west1"}},
                       {"datasets": {"marts_verify": "other_twin"}},
                       {"datasets": {"reporting_verify": "other_reporting_twin"}},
                       {"datasets": {"marts_verify": "pmax_marts"}},
                       {"buckets": {"config_bucket": "test-config", "report_bucket": "other-report"}}):
            with self.subTest(change=change):
                config = yaml.safe_load(self.config.read_text()); config.update(change)
                anchor_config = self.work / "anchor-config.yaml"
                anchor_config.write_text(yaml.safe_dump(config))
                self.log.unlink(missing_ok=True)
                result = self.run_phase(PMAX_ANCHOR_CONFIG=str(anchor_config))
                self.assertNotEqual(result.returncode, 0); self.assertIn("anchor config", result.stdout)
                self.assert_no_mutation()

    def test_anchor_keeps_legacy_default_cohort_days(self):
        self.use_recorded_anchor_config_parser()
        config = yaml.safe_load(self.config.read_text()); config.pop("cohort_days")
        anchor_config = self.work / "anchor-default-config.yaml"
        anchor_config.write_text(yaml.safe_dump(config))
        result = self.run_phase(PMAX_ANCHOR_CONFIG=str(anchor_config))
        self.assertEqual(result.returncode, 0, result.stdout)
        record = json.loads(self.record().read_text())
        self.assertEqual((record["anchor_window_uncovered_days"], record["anchor_window_uncovered_days_source"]),
                         self.recorded_anchor_band())

    def test_anchor_cohort_day_zero_is_allowed(self):
        # v2.1.0 and later configs may list cohort day 0; only v2.0.3 refused it.
        config = yaml.safe_load(self.config.read_text()); config["cohort_days"] = [0, 7, 30]
        anchor_config = self.work / "anchor-day0-config.yaml"
        anchor_config.write_text(yaml.safe_dump(config))
        result = self.run_phase(PMAX_ANCHOR_CONFIG=str(anchor_config))
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_anchor_config_ops_must_match_live_ledger_before_mutation(self):
        config = yaml.safe_load(self.config.read_text())
        config["datasets"] = {"ops": "pmax_ops_isolated"}
        anchor_config = self.work / "anchor-ops-config.yaml"
        anchor_config.write_text(yaml.safe_dump(config))
        result = self.run_phase(PMAX_ANCHOR_CONFIG=str(anchor_config), REHEARSAL_BOOL_SHAPE="native")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("anchor config datasets.ops must match the current deployment", result.stdout)
        self.assert_no_mutation()

    def test_first_deploy_needs_no_anchor(self):
        self.anchor_file.unlink(); self.pointer.unlink()
        result = self.run_phase(UPGRADE="0", PMAX_ANCHOR_CHECKOUT="", PMAX_ANCHOR_CONFIG="")
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("anchor rehearsal not applicable: no previous image", result.stdout)
        data = json.loads(self.record().read_text())
        self.assertIs(data["anchor_rehearsal_applicable"], False)
        self.assertIsNone(data["anchor_rebuild_passed"])
        self.assertIsNone(data["anchor_window_uncovered_days"])
        self.assertIsNone(data["anchor_window_uncovered_days_source"])
        self.assertNotIn("anchor_source_commit", data)
        self.assertFalse(any("DROP COLUMN" in self.statement(c) for c in self.calls() if c["command"] == "bq"))
        self.assertEqual(self.anchor_rebuilds(), [])
        self.assertFalse(any(c["command"] == "git" for c in self.calls()))

    def test_first_deploy_second_pass_needs_no_anchor(self):
        result = self.run_phase(UPGRADE="1", ANCHOR_REHEARSAL_REQUIRED="0",
                                PMAX_ANCHOR_CHECKOUT="", PMAX_ANCHOR_CONFIG="")
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("anchor rehearsal not applicable: no previous image", result.stdout)
        self.assertIsNone(json.loads(self.record().read_text())["anchor_window_uncovered_days"])

    def test_plan_prints_leaves_without_runtime_or_cloud_execution(self):
        result = self.run_phase(PLAN="1", PMAX_ANCHOR_CHECKOUT="", PMAX_ANCHOR_CONFIG="")
        self.assertEqual(result.returncode, 0, result.stdout)
        # printf %q escapes spaces and brackets; read the words without them.
        result.stdout = result.stdout.replace("\\", "")
        for word in ("retention", "--apply", "DROP", "ADD", "TABLE_OPTIONS", "--target-dataset", "rev-parse",
                     "containers[0].image", "--target twin", "pmax-pack rebuild", "storage cat",
                     "AS reporting_date", "AS snapshot_days", "AS refillable_missing", "AS restored_columns",
                     "--exact", "--no-env-file", "PMAX_RUN_ID=a88-plan-attempt"):
            self.assertIn(word, result.stdout)
        self.assertNotIn("--target live", result.stdout)
        self.assertNotIn("rollback-refill-entity-staging", result.stdout)
        # Cohort reset once; retired tables dropped before the candidate and after the anchor.
        self.assertCountEqual(re.findall(r"DROP TABLE IF EXISTS `([^`]+)`", result.stdout),
            ["test-pmax-project.pmax_marts_verify." + table for table in COHORT_TABLES + RETIRED * 2])
        for table, column, kind in ADDED:
            self.assertEqual(result.stdout.count(f"`test-pmax-project.pmax_marts_verify.{table}` ADD COLUMN IF NOT EXISTS {column} {kind}"), 2)
            self.assertEqual(result.stdout.count(f"`test-pmax-project.pmax_marts_verify.{table}` DROP COLUMN IF EXISTS {column}"), 1)
        # Raw is only read, by the refill check, once for each entity kind.
        self.assertEqual(re.findall(r"(\w+) `test-pmax-project\.pmax_raw\.", result.stdout), ["FROM"] * len(REFILL))
        self.assertNotRegex(result.stdout, r"ALTER TABLE IF EXISTS `[^`]+` (ADD|DROP) COLUMN")
        self.assertFalse(self.record().exists())
        for call in self.calls():
            self.assertEqual(call["command"], "uv")
            self.assertNotIn("pmax-pack", call["args"])

    def test_unknown_gcloud_leaf_is_rejected(self):
        result = subprocess.run([str(self.bin / "gcloud"), "madeup", "leaf"], env=self.env, capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0); self.assertIn("unsupported gcloud leaf", result.stderr)

    def test_caller_environment_is_scrubbed(self):
        caller = {"PATH": "/bin", "PMAX_CONFIG": "leaked", "PMAX_TEST_KEEP": "kept",
                  "CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT": "leaked", "HOME": "/home"}
        self.assertEqual(inherited_environment(caller),
                         {"PATH": "/bin", "PMAX_TEST_KEEP": "kept", "HOME": "/home"})
        self.assertNotIn("CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT", inherited_environment())

def run_in_parallel(workers):
    """Run every case once in its own copy of this harness, `workers` at a time.

    Each case works in its own temporary folder with its own shims, logs and
    fake datasets, and reads the product tree only, so the cases share no
    state and can run side by side. A worker takes the next case when its
    last one ends, so the long cases spread over the workers. The case lines
    are printed in name order, then one summary in unittest's own words.
    """
    import time
    from concurrent.futures import ThreadPoolExecutor
    names = unittest.TestLoader().getTestCaseNames(RehearsalTests)
    harness = Path(sys.argv[1]) / "deploy/tests/test_deploy_rehearsal.sh"

    def run_case(name):
        return subprocess.run(["bash", str(harness), "RehearsalTests." + name], stdin=subprocess.DEVNULL,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)

    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(run_case, names))
    ran, skipped, failed = 0, 0, []
    for name, result in zip(names, results):
        output = result.stdout
        counted = re.search(r"^Ran (\d+) tests? in ", output, re.M)
        ran += int(counted.group(1)) if counted else 0
        skipped += len(re.findall(r"^OK \(skipped=\d+\)$", output, re.M))
        if result.returncode != 0 or not counted:
            failed.append(name)
            print(output, end="", file=sys.stderr)
        else:
            print(output[:output.index("-" * 70)].rstrip("\n"), file=sys.stderr)
    print("-" * 70, file=sys.stderr)
    print(f"Ran {ran} tests in {time.perf_counter() - started:.3f}s", file=sys.stderr)
    print(file=sys.stderr)
    if failed or ran != len(names):
        print(f"FAILED (failures={len(failed)}; {ran} of {len(names)} cases ran: " + ", ".join(failed) + ")",
              file=sys.stderr)
        sys.exit(1)
    print("OK" + (f" (skipped={skipped})" if skipped else ""), file=sys.stderr)
    sys.exit(0)


if __name__ == "__main__":
    # Named cases run here; the whole harness runs its cases in parallel
    # (PMAX_TEST_REHEARSAL_WORKERS, default 8; 1 runs every case in this process).
    worker_count = int(os.environ.get("PMAX_TEST_REHEARSAL_WORKERS", "8"))
    if sys.argv[2:] or worker_count <= 1:
        unittest.main(argv=[sys.argv[0], *sys.argv[2:]], verbosity=2)
    run_in_parallel(worker_count)
PY
