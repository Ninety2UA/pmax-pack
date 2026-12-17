#!/usr/bin/env python3
"""The cloud and local tools of phase 88's rehearsal, as one fake.

The rehearsal harness puts it first on PATH as gcloud, bq, uv and git (a
wrapper per name; the name it was started as is the tool). The deploy plan
harness hands it phase 88's calls of its five-launch route. Every call is
appended to REHEARSAL_LOG as one JSON line; the twin's tables, its refill
days and the run ledger live in the JSON files the REHEARSAL_* variables
name. REHEARSAL_FAULT names one fault a case injects. With
REHEARSAL_ANCHOR_LEDGER=1 the anchor's rebuild also writes its row to the
run ledger, as the anchor's own job does on the ladder.
"""
import json, os, re, sys
from pathlib import Path
# Started as `rehearsal_fake.py TOOL ARGS...`.
command, args = sys.argv[1], sys.argv[2:]
RUN_DAY = os.environ["RUN_DAY"]
REPORTS = f"gs://{os.environ['REPORT_BUCKET']}/reports/{os.environ['PROJECT']}/"
fault = os.environ.get("REHEARSAL_FAULT", "")
sys.path.insert(0, os.environ["REHEARSAL_LIB"])
import rollback_release
sys.path.insert(0, os.environ["REHEARSAL_SCRIPTS"])
import lint_plan_commands
RETIRED = list(rollback_release.RETIRED_TABLES)
# The fake's own view of the declaration: a case with a misspelled role checks
# the phase's refusal, so the fake must not refuse first.
REFILL = [table for table, role in rollback_release.RETIRED_TABLES.items() if role == "refill"]
ADDED = rollback_release.twin_columns()
TWIN = "test-pmax-project.pmax_marts_verify"
UV_KEYS = ("UV_PROJECT_ENVIRONMENT", "UV_NO_SYNC", "UV_NO_PROJECT", "UV_ENV_FILE", "UV_PYTHON",
           "UV_WORKING_DIR", "VIRTUAL_ENV")
def load(name):
    return json.loads(Path(os.environ[name]).read_text())
def processes(*pids):
    """`ps` lines of the given pids, for the diagnostics only; never raises."""
    import subprocess
    try:
        return subprocess.run(["ps", "-o", "pid=,ppid=,pgid=,command=", "-p", ",".join(map(str, pids))],
                              capture_output=True, text=True, timeout=5).stdout.splitlines()
    except Exception as error:
        return [f"ps failed: {error!r}"]
def diagnose(event, **fields):
    """One line to the diagnostics file of the parallel runner, when it set one."""
    path = os.environ.get("REHEARSAL_DIAGNOSTICS")
    if path:
        import time
        try:
            with open(path, "a") as stream:
                stream.write(json.dumps({"event": event, "time": time.time(), "pid": os.getpid(),
                                         "ppid": os.getppid(), **fields}) + "\n")
        except OSError:
            pass
def save(name, value):
    Path(os.environ[name]).write_text(json.dumps(value))
def cap_findings(sql, cap):
    """The lint's findings for one statement and cap. A case sends the same
    few statements up to hundreds of times, each from a process of its own, so
    the answer is kept in a file. A file that is not a list of strings is
    ignored and replaced."""
    import hashlib
    kept = Path(os.environ["REHEARSAL_CAP_FINDINGS"],
                hashlib.sha256(json.dumps([cap, sql]).encode()).hexdigest() + ".json")
    try:
        findings = json.loads(kept.read_text())
        if isinstance(findings, list) and all(isinstance(finding, str) for finding in findings):
            return findings
    except (OSError, ValueError):
        pass
    findings = lint_plan_commands.bytes_cap_findings(sql, cap)
    written = kept.with_suffix(f".{os.getpid()}")
    written.write_text(json.dumps(findings))
    os.replace(written, kept)
    return findings
def complete_days():
    return [day for day in os.environ["REHEARSAL_COMPLETE_DAYS"].split(",") if day]
def published_by(tables, run_id, writer):
    """The twin's published tables these tables' last writer wrote."""
    path = Path(os.environ["WORK_DIR"], "twin-reporting.json")
    state = json.loads(path.read_text()) if path.exists() else {}
    state.update({table: {"run_id": run_id, "writer": writer} for table in tables})
    path.write_text(json.dumps(state))
def write_snapshot(args):
    """twin_diff.py snapshot of the twin's published tables into a DuckDB file:
    two rows of each named table, with the run id of its last writer. A table
    nobody wrote is empty."""
    import duckdb
    out = Path(args[args.index("--out") + 1])
    tables = args[args.index("--tables") + 1:]
    path = Path(os.environ["WORK_DIR"], "twin-reporting.json")
    state = json.loads(path.read_text()) if path.exists() else {}
    out.mkdir(parents=True, exist_ok=True)
    target = out / "snapshot.duckdb"
    target.unlink(missing_ok=True)
    changed = os.environ["REHEARSAL_ANCHOR_WRITES"].split(",")[0]
    with duckdb.connect(str(target)) as con:
        for table in tables:
            con.execute(f'CREATE TABLE "{table}" (account_id VARCHAR, campaign_id VARCHAR, clicks BIGINT, '
                        "cost DOUBLE, run_id VARCHAR)")
            written = state.get(table)
            if not written:
                continue
            clicks = 6 if fault == "anchor_changed_cell" and table == changed and written["writer"] == "anchor" else 5
            con.execute(f'INSERT INTO "{table}" VALUES (?, ?, ?, ?, ?), (?, ?, ?, ?, ?)',
                        ["1234567890", "1", clicks, 1.5, written["run_id"], "1234567890", "2", 7, 2.25,
                         written["run_id"]])
    print(f"snapshot written: {target} ({len(tables)} tables)")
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
    if args[:2] == ["run", "python"] and len(args) > 2 and args[2].endswith("scripts/number_check.py"):
        code = 1 if fault == "checker" else 0
        print(f"number check: fake, exit {code}")
        sys.exit(code)
    if args[:2] == ["run", "python"] and len(args) > 3 and args[2].endswith("scripts/twin_diff.py") \
            and args[3] == "snapshot":
        write_snapshot(args)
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
        # The same folder, however the path is spelled (a TMPDIR that ends in "/" doubles a slash).
        if str(Path(os.environ.get("UV_PROJECT_ENVIRONMENT") or "/")) != own or any(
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
            target = int(os.environ["REHEARSAL_PHASE_PID"])
            sent = signal.SIGINT if fault == "interrupt_int" else signal.SIGTERM
            os.kill(target, sent)
            if os.environ.get("REHEARSAL_DIAGNOSTICS"):
                diagnose("shim-signal", target=target, signal=sent.name,
                         target_process=processes(target))
        schema, refill = load("REHEARSAL_SCHEMA"), load("REHEARSAL_REFILL")
        # The twin tables the anchor's rebuild found, so a case can prove what it ran against.
        Path(os.environ["WORK_DIR"], "anchor-saw-tables.json").write_text(json.dumps(sorted(schema)))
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
        # It republishes the tables it writes; with anchor_other_run one of
        # them keeps the candidate's rows.
        writes = os.environ["REHEARSAL_ANCHOR_WRITES"].split(",")
        published_by(writes[:-1] if fault == "anchor_other_run" else writes, run_id, "anchor")
        reported, printed = run_id, run_id
        if fault == "report_stale":
            # An earlier attempt's passing report of the same day.
            printed = reported = base + "-a88-0123456789abcdef"
        if fault == "report_other_run":
            reported = base + "-ladder-88-2026-09-18-x"
        status = "FAIL" if hard else "PASS"
        twin = "pmax_reporting" if fault == "report_live" else "pmax_reporting_verify"
        Path(os.environ["WORK_DIR"], "reports").mkdir(exist_ok=True)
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
        if os.environ.get("REHEARSAL_ANCHOR_LEDGER") == "1":
            ledger = load("REHEARSAL_LEDGER")
            ledger.append({"run_id": run_id, "status": "FAIL" if hard else "SUCCESS", "mode": "rebuild",
                           "as_of": as_of, "image_digest": None, "publish_status": "SUCCESS",
                           "first_event": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")})
            save("REHEARSAL_LEDGER", ledger)
        print(f"{REPORTS}{printed}.md")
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
    if fault == "anchor_snapshot_changed" and args[:2] == ["run", "python"] and len(args) > 3 \
            and args[2].endswith("scripts/twin_diff.py") and args[3] == "diff":
        # The real diff, then a change to the anchor's snapshot after the proof hashed it.
        import subprocess
        code = subprocess.run([os.environ["REHEARSAL_REAL_UV"], *args]).returncode
        with open(Path(args[5]) / "snapshot.duckdb", "ab") as stream:
            stream.write(b"changed after its hash")
        sys.exit(code)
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
    if args[:3] == ["storage", "objects", "describe"] and args[3].endswith(("/lease.json", "/lease-pmax_marts_verify.json")):
        print("ERROR: (gcloud.storage.objects.describe) " + args[3] + " not found: 404.", file=sys.stderr); sys.exit(1)
    if args[:2] == ["storage", "cat"] and args[2].startswith(REPORTS):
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
        # Phase 88 starts two executions, each checked as one whole command:
        # the dry run of the rebuild on the live marts and the candidate's
        # rebuild of the twin, both of the run day, each with a tag of this
        # attempt. Any other command is refused before it runs: a rebuild of
        # the live marts without --dry-run would publish there, and this fake
        # keeps no live publication that could show it.
        tags = [a.removeprefix("--update-env-vars=PMAX_RUN_ID=") for a in args if a.startswith("--update-env-vars=")]
        tag = tags[0] if len(tags) == 1 and re.fullmatch(r"[dc]88-[0-9a-f]{16}", tags[0]) else ""
        target = {"d": "pmax_marts,--dry-run", "c": "pmax_marts_verify"}.get(tag[:1])
        if target is None or args != ["run", "jobs", "execute", "pmax-pack-daily", "--project=test-pmax-project",
                                      f"--region={os.environ['REGION']}",
                                      f"--args=rebuild,--as-of,{RUN_DAY},--target-dataset,{target}",
                                      f"--update-env-vars=PMAX_RUN_ID={tag}", "--task-timeout=6h", "--wait",
                                      "--quiet"]:
            raise SystemExit("unexpected execution: gcloud " + " ".join(args))
        twin = tag.startswith("c88-")
        # A twin rebuild that finds the twin's lease held writes nothing, ends
        # SKIPPED and still exits 0 (cli.py); so does a dry run that finds the
        # live lease held.
        skipped = fault == ("candidate_skipped" if twin else "dry_run_skipped")
        if twin and not skipped:
            schema = load("REHEARSAL_SCHEMA")
            for table, columns in load("REHEARSAL_CANDIDATE_SCHEMA").items():
                if schema.setdefault(table, columns) != columns:
                    raise SystemExit("candidate INSERT sees foreign-generation schema: " + table)
            save("REHEARSAL_SCHEMA", schema)
        # The run the execution made, named as cli.py _run_id names it: the
        # tag the execution's PMAX_RUN_ID carries ends the run id.
        from datetime import datetime, timezone
        overrides = [a.split("=", 1)[1] for a in args if a.startswith("--update-env-vars=")]
        supplied = dict(pair.split("=", 1) for value in overrides for pair in value.split(","))
        now = datetime.now(timezone.utc)
        base = f"rebuild-{RUN_DAY}-" + now.strftime("%Y%m%d-%H%M%S%f")
        tag = re.sub(r"[^a-z0-9_-]", "-", supplied.get("PMAX_RUN_ID", "").lower())[:63]
        if twin and fault == "candidate_untagged":
            tag = ""
        run_id = f"{base}-{tag[:63 - len(base) - 1]}" if tag else base
        if twin and not skipped:
            published_by(os.environ["REHEARSAL_PUBLISHED"].split(","), run_id, "candidate")
        image = "other-image@sha256:other" if twin and fault == "candidate_other_image" else os.environ["IMAGE_REF"]
        publish = None if not twin or skipped else "FAILED" if fault == "candidate_publish_failed" else "SUCCESS"
        ledger = load("REHEARSAL_LEDGER")
        ledger.append({"run_id": run_id, "status": "SKIPPED" if skipped else "SUCCESS", "mode": "rebuild",
                       "as_of": RUN_DAY, "image_digest": image, "publish_status": publish,
                       "first_event": now.strftime("%Y-%m-%dT%H:%M:%S.%fZ")})
        save("REHEARSAL_LEDGER", ledger)
        sys.exit(0)
    raise SystemExit("unsupported gcloud leaf")
if command == "bq" and args[:1] == ["show"]:
    # A twin table's layout, as the twin proof reads a DDL step that ran no job.
    sys.path.insert(0, os.environ["REHEARSAL_FAKES"])
    import population_fake
    ref = args[-1].replace(":", ".")
    if not ref.startswith(("test-pmax-project.pmax_marts_verify.", "test-pmax-project.pmax_reporting_verify.")):
        raise SystemExit("the twin proof reads a table outside the twins: " + ref)
    resource = population_fake.table_resource(ref, json.loads(Path(os.environ["U11_POPULATION"]).read_text()))
    if resource is None:
        print("BigQuery error in show operation: Not found: Table " + args[-1], file=sys.stderr); sys.exit(2)
    print(json.dumps(resource)); sys.exit(0)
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
    refused = cap_findings(sql, lint_plan_commands.bytes_cap(args))
    if refused:
        print("BigQuery error in query operation: " + refused[0]); sys.exit(1)
    if fault == "drop" and "DROP COLUMN IF EXISTS" in sql:
        print("BigQuery error in query operation: injected column drop refusal"); sys.exit(1)
    max_rows = next((int(a.split("=", 1)[1]) for a in args if a.startswith("--max_rows=")), 100)
    def emit(rows):
        # bq query prints at most --max_rows rows, 100 when the flag is absent
        # (bq help query), and drops the rest without an error.
        print(json.dumps(rows[:max_rows])); sys.exit(0)
    if "ENDS_WITH(run_id, CONCAT('-', @run_tag))" in sql:
        # The ledger read by a run tag: each tagged run's last exit row and
        # its publish result.
        if "`test-pmax-project.pmax_ops.runs`" not in sql or "`test-pmax-project.pmax_ops.stages`" not in sql:
            raise SystemExit("not the run ledger")
        tag = next(a.split("::", 1)[1] for a in args if a.startswith("--parameter=run_tag::"))
        emit([row for row in load("REHEARSAL_LEDGER") if row["run_id"].endswith("-" + tag)])
    if "CURRENT_TIMESTAMP()" in sql:
        from datetime import datetime, timezone
        emit([{"t": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")}])
    if "INFORMATION_SCHEMA.JOBS" in sql:
        # The job history of one run, by its job id prefix.
        region = os.environ["BIGQUERY_LOCATION"].lower()
        if f"`test-pmax-project`.`region-{region}`.INFORMATION_SCHEMA.JOBS" not in sql:
            raise SystemExit("the job history read names another project or region")
        sys.path.insert(0, os.environ["REHEARSAL_FAKES"])
        import population_fake
        emit(population_fake.jobs(population_fake._params(args),
                                  json.loads(Path(os.environ["U11_POPULATION"]).read_text())))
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
        # Each count reads its list out of the check; a declaration with no
        # added marts column or no retired table renders that count as 0.
        def listed_in(alias):
            found = re.search(r"IN \(([^)]*)\)\) AS " + alias, sql)
            if found is None and not re.search(r"(?:SELECT|,) 0 AS " + alias + r"\b", sql):
                raise SystemExit("unexpected twin restore check: " + sql)
            return found.group(1) if found else ""
        wanted = re.findall(r"'([a-z_]+)\.([a-z_]+)'", listed_in("restored_columns"))
        tables = re.findall(r"'([a-z_]+)'", listed_in("retired_tables"))
        emit([{"restored_columns": str(sum(c in schema.get(t, []) for t, c in wanted)),
               "retired_tables": str(sum(t in schema for t in tables))}])
    if "AS reporting_date" in sql:
        if "`test-pmax-project.pmax_reporting_verify.campaign_truth`" not in sql: raise SystemExit("not the twin reporting")
        after = Path(os.environ["WORK_DIR"], "reporting-after")
        day = after.read_text() if after.exists() else "2026-09-01" if fault == "reporting_date" else RUN_DAY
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
