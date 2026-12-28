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
sys.path.insert(0, str(root / "deploy/tests/fakes"))
import anchor_checkout  # noqa: E402
from anchor_checkout import ANCHOR_RUNNER_TEMPLATE  # noqa: E402
from pmax_pack.schema import BREAKDOWN_TABLES  # noqa: E402
sys.path.insert(0, str(Path(sys.argv[1]) / "deploy/tests"))
from history_commits import V210_COMMIT, V220_COMMIT, archive, commit_present, show  # noqa: E402
from parallel_cases import check_skip_report  # noqa: E402


def inherited_environment(environ=None):
    """The caller's ladder inputs and gcloud properties never reach a case;
    the harness's own PMAX_TEST_* knobs do."""
    environ = os.environ if environ is None else environ
    return {key: value for key, value in environ.items()
            if not ((key.startswith("PMAX_") and not key.startswith("PMAX_TEST_"))
                    or key.startswith("CLOUDSDK_"))}
COHORT_TABLES = ["int_lag_prefix_campaign", "int_lag_prefix_asset_group", "int_observation_cells",
                 "mart_cohort_campaign", "mart_cohort_asset_group", "mart_cohort_asset"]
# The cases run with the v2.2.0 over v2.1.0 pair in force, which
# rollback_release.py keeps as history: its nine refill tables, its rewrite
# tables and its two marts columns exercise every rollback step against the
# v2.1.0-shaped anchor below. The pair in force in this tree, v2.3.0 over
# v2.2.0, retires nothing and adds no marts column; its own cases call
# use_active_release().
KEPT = rollback_release.V2_2_0_OVER_V2_1_0
RETIRED = list(KEPT.retired_tables)
REFILL = [table for table, role in KEPT.retired_tables.items() if role == "refill"]
ADDED = [(table, column, kind) for role, table, column, kind in KEPT.added_columns if role == "marts"]
ANCHOR_DIGEST = "test-image@sha256:anchor"
# What phase 88 says after a restore that passed: the kept pair has a restore
# statement, the pair in force has none, so only its shape check runs.
RESTORED = "twin restore statement and shape check ran and passed, no rows restored"
SHAPE_CHECKED = "twin shape check ran and passed, no rows restored"
# V220_COMMIT (history_commits.py) is the commit the live release v2.2.0 was
# built from: the anchor of the pair in force.


def kept_release(source):
    """rollback_release.py's source with the kept v2.2.0 pair in force."""
    changed, count = re.subn(r"^DECLARATION = \w+$", "DECLARATION = V2_2_0_OVER_V2_1_0", source, flags=re.M)
    if count != 1:
        raise AssertionError("rollback_release.py has no single DECLARATION line")
    return changed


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

# The twin proof of the pair in force reads the tree's own lists, whichever
# pair a case runs its rollback steps with: the fourteen published tables and
# the eight the anchor writes.
PUBLISHED = list(rollback_release.reporting_ddl_steps())
ANCHOR_WRITES = list(rollback_release.ANCHOR_REPORTING_DDL)
# What phase 75 of this launch exported into the shell and appended to the
# population evidence.
POPULATION_RUN_ID = "run-2026-09-18-20260918-000000000000-l75-owner"
POPULATION_T = "2026-09-18T06:00:00.000000Z"
POPULATION_ROWS = json.dumps({table: 10 for table in PUBLISHED}, sort_keys=True, separators=(",", ":"))


class RehearsalTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # The bq shim keeps the lint's cap findings here; it lives as long as
        # this process, so no finding outlives a change of the lint.
        folder = tempfile.TemporaryDirectory()
        cls.addClassCleanup(folder.cleanup)
        cls.cap_findings = folder.name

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
        # The run ledger's exit rows, one per run the job's executions made.
        self.ledger = self.work / "ledger.json"
        self.ledger.write_text(json.dumps([]))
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
        # Phase 88 sources release-proof.sh beside it; the tree's own file
        # finds the tree's deploy/lib.
        (self.work / "release-proof.sh").write_text(
            "source " + json.dumps(str(root / "deploy/phases/release-proof.sh")) + "\n")
        # The anchor's step names tell the candidate's new steps.
        self.anchor = anchor_checkout.make(self.work / "anchor", root, REFILL)
        # The library the phase and the shim read: deploy/lib with the kept
        # pair in force, beside a phases folder (see use_release_library).
        kept = self.work / "kept"
        shutil.copytree(root / "deploy/lib", kept / "lib", ignore=shutil.ignore_patterns("__pycache__"))
        module = kept / "lib/rollback_release.py"
        module.write_text(kept_release(module.read_text()))
        (kept / "phases").mkdir()
        shutil.copyfile(root / "deploy/phases/execution-poll.sh", kept / "phases/execution-poll.sh")
        # The renderer reads the candidate's manifest from ../../src beside its library.
        (self.work / "src").symlink_to(root / "src", target_is_directory=True)
        self.base_lib = kept / "lib"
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
        self.evidence = records / "population-evidence-sha256-test.json"
        self.evidence.write_text(json.dumps({"image_digest": "test-image@sha256:test", "entries": [{
            "run_day": "2026-09-18", "run_id": POPULATION_RUN_ID, "t": POPULATION_T,
            "table_rows": json.loads(POPULATION_ROWS),
            "rows": {table: {"1234567890": {"2026-09-17": 4}} for table in BREAKDOWN_TABLES}}]}))
        # The cloud the twin proof reads (deploy/tests/fakes/population_fake.py):
        # the job history of the population run and of the twin rebuild, and
        # the layout of a twin table. Every DDL step runs a job by default.
        self.scenario = self.work / "population-scenario.json"
        self.scenario.write_text(json.dumps({"ddl_jobs": True}))
        adc = self.work / "adc.json"
        adc.write_text(json.dumps({"type": "authorized_user"}))
        self.env = {
            **inherited_environment(), "PATH": f"{self.bin}:{os.environ['PATH']}",
            "REHEARSAL_REAL_UV": shutil.which("uv"), "REHEARSAL_LOG": str(self.log),
            "REHEARSAL_SCHEMA": str(self.schema), "GOOGLE_APPLICATION_CREDENTIALS": str(adc),
            "REHEARSAL_REFILL": str(self.refill), "REHEARSAL_LIB": str(kept / "lib"),
            "REHEARSAL_LEDGER": str(self.ledger),
            "REHEARSAL_SCRIPTS": str(root / "scripts"),
            "REHEARSAL_CAP_FINDINGS": self.cap_findings,
            "REHEARSAL_CANDIDATE_SCHEMA": str(self.candidate_schema),
            "REHEARSAL_ANCHOR": str(self.anchor),
            "REHEARSAL_COMPLETE_DAYS": "2026-09-16,2026-09-18",
            "REHEARSAL_FAKES": str(root / "deploy/tests/fakes"),
            "REHEARSAL_PUBLISHED": ",".join(PUBLISHED), "REHEARSAL_ANCHOR_WRITES": ",".join(ANCHOR_WRITES),
            "U11_POPULATION": str(self.scenario), "U11_CONFIG": str(self.config),
            "U11_LOG": str(self.work / "population-fake.jsonl"),
            "POPULATION_RUN_ID": POPULATION_RUN_ID, "POPULATION_T": POPULATION_T,
            "POPULATION_TABLE_ROWS": POPULATION_ROWS,
            "ROOT": str(self.work), "WORK_DIR": str(self.work), "PLAN": "0", "UPGRADE": "1",
            "PROJECT": "test-pmax-project", "REGION": "europe-west1", "PMAX_ENV": "verify",
            "CONFIG_LOCAL": str(self.config), "CONFIG_URI": str(self.config),
            "RUN_DAY": "2026-09-18", "DATASET_MARTS": "pmax_marts", "DATASET_RAW": "pmax_raw",
            "DATASET_OPS": "pmax_ops",
            "DATASET_VERIFY": "pmax_marts_verify", "DATASET_REPORTING_VERIFY": "pmax_reporting_verify",
            "DATASET_REPORTING": "pmax_reporting",
            "STORAGE": "window",
            "REPORTING_WINDOW_DAYS": "90", "PMAX_RETENTION_CONFIRMED": "91",
            "IMAGE_REF": "test-image@sha256:test", "REVIEW_RECORDED": "1",
            "RUNTIME_SA": "runtime@example.test", "OPERATOR_IDENTITY": "operator@example.test",
            "PMAX_ANCHOR_CHECKOUT": str(self.anchor), "PMAX_ANCHOR_CONFIG": str(self.config),
            "REPORT_BUCKET": "test-report", "PHASE_ROOT": str(kept / "phases"),
            # A non-EU value proves every rehearsal bq call follows the config.
            "BIGQUERY_LOCATION": "us-east4",
        }
        # The tools are one fake (deploy/tests/fakes/rehearsal_fake.py), run in
        # the wrapper's own process under the name it was started as.
        fake = root / "deploy/tests/fakes/rehearsal_fake.py"
        for command in ("gcloud", "bq", "uv", "git"):
            path = self.bin / command
            path.write_text(f"#!{sys.executable}\nimport runpy, sys\n"
                            f"sys.argv = [{str(fake)!r}, {command!r}, *sys.argv[1:]]\n"
                            f"runpy.run_path({str(fake)!r}, run_name='__main__')\n")
            path.chmod(0o755)

    def run_phase(self, shell="bash", **env):
        diagnostics = self.env.get("REHEARSAL_DIAGNOSTICS")
        if diagnostics:
            with open(diagnostics, "a") as stream:
                stream.write(json.dumps({"event": "phase-start", "worker_pid": os.getpid(),
                                         "worker_ppid": os.getppid(), "test": self.id(),
                                         "fault": env.get("REHEARSAL_FAULT", "")}) + "\n")
        return subprocess.run([shell, "-c", self.PHASE_SCRIPT, "bash", str(self.functions), str(self.phase)],
                              env={**self.env, **env}, text=True, stdin=subprocess.DEVNULL,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT)

    PHASE_SCRIPT = '''set -euo pipefail
          export REHEARSAL_PHASE_PID=$$
          [[ -z "${REHEARSAL_DIAGNOSTICS:-}" ]] || printf '{"event": "phase-pid", "phase_pid": %s, "phase_ppid": %s}\\n' \
            "$$" "$PPID" >>"$REHEARSAL_DIAGNOSTICS"
          source "$1"
          source "$2"
          printf 'record=%s\\n' "${REHEARSAL_RECORD:-unset}"
        '''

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
        # The ladder writes and reads the commit as 40 lowercase hex characters.
        match = re.search(r"^anchor_source_commit=([0-9a-f]{40})$", records[0].read_text(), re.M)
        self.assertIsNotNone(match, "recorded rollback anchor must name a full source commit")
        # A repository without the source repository's history may lack it;
        # in the source repository an absent commit or a git error fails.
        if not commit_present(product, match[1]):
            self.skipTest("recorded rollback anchor commit is unavailable in this repository")
        source = show(product, match[1] + ":products/pmax-performance-pack/src/pmax_pack/config.py")
        (self.anchor / "src/pmax_pack/config.py").write_text(source)
        if "reporting_verify" not in source:
            # A recorded anchor older than v2.1.0 has no reporting twin, so its
            # rebuild would publish into live reporting: refused before mutation.
            result = self.run_phase()
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn("anchor config has no datasets.reporting_verify", result.stdout)
            self.assert_no_mutation()
            self.skipTest("the recorded anchor predates the reporting twin; refusal checked")

    def use_release_library(self, change):
        """Run the phase and the shim with a copy of the case's library (the
        kept pair in force, or the tree's own after use_active_release) whose
        rollback_release.py `change` rewrote. The phase takes its library from
        PHASE_ROOT/../lib and sources execution-poll.sh from PHASE_ROOT, so
        both live in the case's own folder."""
        release = self.work / "release"
        shutil.copytree(self.base_lib, release / "lib", ignore=shutil.ignore_patterns("__pycache__"))
        (release / "phases").mkdir()
        shutil.copyfile(root / "deploy/phases/execution-poll.sh", release / "phases/execution-poll.sh")
        module = release / "lib/rollback_release.py"
        source = module.read_text()
        changed = change(source)
        self.assertNotEqual(changed, source)
        module.write_text(changed)
        self.env["PHASE_ROOT"] = str(release / "phases")
        self.env["REHEARSAL_LIB"] = str(release / "lib")

    def declare_refill_tables(self, *tables):
        """A release that declares these refill tables. It keeps one rewrite
        table and the kept pair's added columns."""
        declared = ("RETIRED_TABLES = {\n" + "".join(f"    {table!r}: 'refill',\n" for table in tables)
                    + "    'mart_campaign_truth': 'rewrite',\n}\n")
        self.use_release_library(lambda source: re.sub(
            r"^RETIRED_TABLES = DECLARATION\.retired_tables\n", lambda _: declared, source, count=1, flags=re.M))
        # The anchor builds exactly the history this release declares.
        self.anchor_builds(*tables)

    def use_active_release(self):
        """Run with the tree's own library, the pair in force (v2.3.0 over
        v2.2.0), and an anchor shaped like v2.2.0: it builds no stg_entities_*
        history, which that release retired."""
        self.base_lib = root / "deploy/lib"
        self.env["PHASE_ROOT"] = str(root / "deploy/phases")
        self.env["REHEARSAL_LIB"] = str(root / "deploy/lib")
        self.anchor_builds()

    def anchor_builds(self, *tables):
        """An anchor whose manifest builds these stg_entities_* history tables."""
        (self.anchor / "src/pmax_pack/runner.py").write_text(ANCHOR_RUNNER_TEMPLATE % (list(tables),))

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
            # The twin proof's reads of the job history take the job history's
            # cap, 10 GiB, and its read of the clock phase 75's cap for the
            # same read, 1 GiB. Every other statement reads at most two
            # tables: 100 MiB.
            scan = any(needle in self.statement(call) for needle in
                       ("@as_of", "CREATE TABLE IF NOT EXISTS", "AS refillable_missing"))
            history = "INFORMATION_SCHEMA.JOBS" in self.statement(call)
            clock = "CURRENT_TIMESTAMP()" in self.statement(call)
            self.assertIn("--maximum_bytes_billed=" + ("10737418240" if history else "1073741824" if clock
                                                       else "10737418240" if scan else "104857600"), call["args"])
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

    def executes(self):
        """The job executions phase 88 started, each with the PMAX_RUN_ID it set."""
        found = []
        for call in self.calls():
            if call["args"][:3] != ["run", "jobs", "execute"]:
                continue
            tags = [a.removeprefix("--update-env-vars=PMAX_RUN_ID=") for a in call["args"]
                    if a.startswith("--update-env-vars=PMAX_RUN_ID=")]
            found.append((call, tags))
        return found

    def ledger_reads(self):
        return [c for c in self.calls() if c["command"] == "bq" and "@run_tag" in self.statement(c)]

    def test_the_dry_run_and_the_candidate_rebuild_carry_tags_of_this_attempt(self):
        for upgrade in ("1", "0"):
            with self.subTest(upgrade=upgrade):
                self.setUp()
                env = {} if upgrade == "1" else dict(UPGRADE="0", PMAX_ANCHOR_CHECKOUT="", PMAX_ANCHOR_CONFIG="")
                if upgrade == "0":
                    self.anchor_file.unlink(); self.pointer.unlink()
                # A run started by hand that ends after the candidate's rebuild
                # carries no tag of this attempt.
                self.ledger.write_text(json.dumps([{"run_id": "rebuild-2026-09-18-20260918-235959000000-hand",
                                                    "status": "SUCCESS", "mode": "rebuild",
                                                    "image_digest": self.env["IMAGE_REF"],
                                                    "publish_status": "SUCCESS"}]))
                result = self.run_phase(**env)
                self.assertEqual(result.returncode, 0, result.stdout)
                [(dry, dry_tags), (twin, twin_tags)] = self.executes()
                self.assertIn("--dry-run", " ".join(dry["args"]))
                self.assertIn("--args=rebuild,--as-of,2026-09-18,--target-dataset,pmax_marts_verify", twin["args"])
                self.assertRegex(dry_tags[0] if len(dry_tags) == 1 else "", r"^d88-[0-9a-f]{16}$")
                self.assertRegex(twin_tags[0] if len(twin_tags) == 1 else "", r"^c88-[0-9a-f]{16}$")
                # Each run the launch started ends with its own tag, whole.
                ledger = json.loads(self.ledger.read_text())
                for tag in (dry_tags[0], twin_tags[0]):
                    self.assertEqual(len([row for row in ledger if row["run_id"].endswith("-" + tag)]), 1)
                # The ledger reads name the dry run's and the candidate rebuild's
                # tags, each after its execution; the candidate's before the
                # twin's retention.
                [dry_read, read] = self.ledger_reads()
                self.assertIn("--parameter=run_tag::" + dry_tags[0], dry_read["args"])
                self.assertIn("--parameter=run_tag::" + twin_tags[0], read["args"])
                for each in (dry_read, read):
                    self.assertIn("--max_rows=2", each["args"])
                calls = self.calls()
                retention = next(i for i, c in enumerate(calls) if c["command"] == "uv" and "retention" in c["args"])
                self.assertLess(calls.index(dry), calls.index(dry_read))
                self.assertLess(calls.index(dry_read), calls.index(twin))
                self.assertLess(calls.index(twin), calls.index(read))
                self.assertLess(calls.index(read), retention)
                [dry_run] = [row["run_id"] for row in ledger if row["run_id"].endswith("-" + dry_tags[0])]
                self.assertIn(f"PROOF  DRY RUN  {dry_run}: SUCCESS of test-image@sha256:test, a rebuild of 2026-09-18",
                              result.stdout)
                [checked] = [row["run_id"] for row in ledger if row["run_id"].endswith("-" + twin_tags[0])]
                self.assertIn(f"PROOF  CANDIDATE REBUILD  {checked}: SUCCESS of test-image@sha256:test", result.stdout)

    def test_a_dry_run_that_found_the_lease_held_stops_before_the_twin_rebuild(self):
        # Its execution exits 0, as a held lease leaves it: only its ledger
        # row tells, on every launch.
        for upgrade in ("1", "0"):
            with self.subTest(upgrade=upgrade):
                self.setUp()
                env = {} if upgrade == "1" else dict(UPGRADE="0", PMAX_ANCHOR_CHECKOUT="", PMAX_ANCHOR_CONFIG="")
                if upgrade == "0":
                    self.anchor_file.unlink(); self.pointer.unlink()
                result = self.run_phase(REHEARSAL_FAULT="dry_run_skipped", **env)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("ended 'SKIPPED', not SUCCESS (a SKIPPED dry run found the lease held", result.stdout)
                self.assertIn("phase 88 stopped: the dry run on the live marts is not a SUCCESS of this attempt",
                              result.stdout)
                [(dry, _)] = self.executes()
                self.assertIn("--dry-run", " ".join(dry["args"]))

    def test_an_execution_other_than_the_dry_run_and_the_twin_rebuild_never_runs(self):
        # The fake takes each of phase 88's two executions only as its whole
        # command: without --dry-run the first would publish on the live marts,
        # and a twin rebuild aimed at the live marts would too.
        for old, new in (('--target-dataset,$DATASET_MARTS,--dry-run"', '--target-dataset,$DATASET_MARTS"'),
                         ('--target-dataset,$DATASET_VERIFY" \\\n', '--target-dataset,$DATASET_MARTS" \\\n')):
            with self.subTest(changed=new.strip()):
                self.setUp()
                self.mutate(old, new)
                result = self.run_phase()
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("unexpected execution: gcloud run jobs execute pmax-pack-daily", result.stdout)
                [refused] = [tags[0] for call, tags in self.executes()
                             if "--target-dataset,pmax_marts" in " ".join(call["args"])
                             and "--dry-run" not in " ".join(call["args"])]
                self.assertFalse([row for row in json.loads(self.ledger.read_text())
                                  if row["run_id"].endswith("-" + refused)])
                self.assertEqual(self.anchor_rebuilds(), [])

    def test_a_candidate_rebuild_that_is_not_a_published_success_of_the_candidate_fails(self):
        cases = (("candidate_skipped", "ended 'SKIPPED', not SUCCESS"),
                 ("candidate_other_image", "ran the image 'other-image@sha256:other'"),
                 ("candidate_publish_failed", "has the publish result 'FAILED', not SUCCESS"),
                 ("candidate_untagged", "the ledger holds 0 runs tagged c88-"))
        for fault, needle in cases:
            with self.subTest(fault=fault):
                self.setUp()
                result = self.run_phase(REHEARSAL_FAULT=fault)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle, result.stdout)
                self.assertIn("phase 88 stopped: the candidate's twin rebuild is not a published SUCCESS", result.stdout)
                # The phase ends before the twin's retention and the anchor's rebuild.
                self.assertFalse([c for c in self.calls() if c["command"] == "uv" and "retention" in c["args"]])
                self.assertEqual(self.anchor_rebuilds(), [])
                self.assertIs(json.loads(self.record().read_text())["rehearsal_passed"], False)

    # The release's twin proof (deploy/phases/release-proof.sh): after the
    # candidate's twin rebuild, and inside the anchor block before the restore.

    def twin_diff_calls(self, verb):
        """The twin_diff.py calls of one verb, as phase 88 made them."""
        return [c for c in self.calls() if c["command"] == "uv" and len(c["args"]) > 3
                and c["args"][2].endswith("scripts/twin_diff.py") and c["args"][3] == verb]

    def checker_calls(self):
        return [c for c in self.calls() if c["command"] == "uv" and len(c["args"]) > 2
                and c["args"][2].endswith("scripts/number_check.py")]

    def job_history_reads(self):
        return [c for c in self.calls() if c["command"] == "bq" and "INFORMATION_SCHEMA.JOBS" in self.statement(c)]

    def proof(self):
        return json.loads(self.record().read_text()).get("proof")

    def test_the_twin_proof_runs_after_the_candidate_rebuild_and_before_the_twin_restore(self):
        self.use_active_release()
        result = self.run_phase()
        self.assertEqual(result.returncode, 0, result.stdout)
        data = json.loads(self.record().read_text())
        proof = data["proof"]
        [(_, _), (twin, [tag])] = self.executes()
        [candidate_run] = [row["run_id"] for row in json.loads(self.ledger.read_text())
                           if row["run_id"].endswith("-" + tag)]
        [anchor] = self.anchor_rebuilds()
        anchor_run = re.search(r"/(rebuild-[^/]+)\.md$", data["anchor_report_uri"]).group(1)
        self.assertTrue(anchor_run.endswith("-" + anchor["run_id"]))
        self.assertEqual((proof["status"], data["release_proof_passed"], data["twin_diff_passed"]),
                         ("PASSED", True, True))
        self.assertEqual((proof["image_digest"], proof["run_day"], proof["population_run_id"], proof["population_t"]),
                         ("test-image@sha256:test", "2026-09-18", POPULATION_RUN_ID, POPULATION_T))
        self.assertEqual((proof["candidate_rebuild_run_id"], proof["anchor_rebuild_run_id"]), (candidate_run, anchor_run))
        import hashlib
        for name, tables in (("candidate_snapshot", PUBLISHED), ("anchor_snapshot", ANCHOR_WRITES)):
            self.assertEqual(proof[name]["tables"], tables)
            self.assertEqual(proof[name]["sha256"], hashlib.sha256(Path(proof[name]["path"]).read_bytes()).hexdigest())
        self.assertEqual(len(PUBLISHED), 14)
        self.assertEqual(len(ANCHOR_WRITES), 8)
        self.assertEqual((proof["checker"]["passed"], proof["checker"]["tables"]), (True, PUBLISHED))
        self.assertEqual((proof["diff"]["passed"], proof["diff"]["tables"]), (True, ANCHOR_WRITES))
        self.assertIs(proof["caps"]["passed"], True)
        self.assertTrue(proof["caps"]["steps"])
        from pmax_pack.retention import check_rehearsal_record, new_step_names
        self.assertEqual(sorted(proof["caps"]["steps"]),
                         sorted(new_step_names(self.anchor / "src/pmax_pack/manifest.yaml")))
        self.assertEqual(proof["caps"]["run_id"], candidate_run)
        self.assertEqual((proof["checker"]["exit"], proof["diff"]["exit"]), (0, 0))
        self.assertEqual(data["anchor_as_of"], "2026-09-18")
        # Phase 88 printed the sha256 of the record it finalized, and the
        # record passes the retention gate with it and this launch's values.
        [printed] = re.findall(r"^phase 88 record: .* \(sha256 ([0-9a-f]{64})\)$", result.stdout, re.M)
        self.assertEqual(printed, hashlib.sha256(self.record().read_bytes()).hexdigest())
        check_rehearsal_record(self.record(), digest="test-image@sha256:test", verify_dataset="pmax_marts_verify",
                               confirmed="91", anchor_required=True, run_day="2026-09-18",
                               population_run_id=POPULATION_RUN_ID, population_t=POPULATION_T,
                               record_sha256=printed)
        # Each snapshot names its tables; the diff names the eight and no
        # expectation file; the checker reads the twin as of the population T.
        [candidate_snapshot, anchor_snapshot] = self.twin_diff_calls("snapshot")
        for call, tables in ((candidate_snapshot, PUBLISHED), (anchor_snapshot, ANCHOR_WRITES)):
            args = call["args"]
            self.assertIn("--twin", args)
            self.assertEqual(args[args.index("--tables") + 1:], tables)
        [diff] = self.twin_diff_calls("diff")
        self.assertEqual(diff["args"][diff["args"].index("--tables") + 1:], ANCHOR_WRITES)
        self.assertNotIn("--expect", diff["args"])
        [checker] = self.checker_calls()
        args = checker["args"]
        for flag, value in (("--as-of", "2026-09-18"), ("--raw-as-of", POPULATION_T),
                            ("--expect-run-id", candidate_run), ("--location", "us-east4")):
            self.assertEqual(args[args.index(flag) + 1], value)
        self.assertIn("--twin", args)
        # The caps are read for the population run and the twin rebuild, each by its own run id.
        prefixes = [next(a for a in c["args"] if a.startswith("--parameter=job_prefix::"))
                    for c in self.job_history_reads()]
        from pmax_pack.labels import label_value
        self.assertEqual(prefixes, [f"--parameter=job_prefix::pmax_{label_value(run)}_"
                                    for run in (POPULATION_RUN_ID, candidate_run)])
        # Order: the candidate's steps after its ledger read and before the
        # twin's retention and the anchor block; the anchor's after the
        # anchor's rebuild and its reporting date, before the restore check.
        calls = self.calls()
        at = calls.index
        # The dry run's ledger read, then the candidate's.
        [_, ledger] = self.ledger_reads()
        retention = next(i for i, c in enumerate(calls) if c["command"] == "uv" and "retention" in c["args"])
        dates = [i for i, c in enumerate(calls) if c["command"] == "bq" and "AS reporting_date" in self.statement(c)]
        restore = next(i for i, c in enumerate(calls) if c["command"] == "bq" and "AS restored_columns" in self.statement(c))
        order = [at(twin), at(ledger), at(candidate_snapshot), at(checker), at(self.job_history_reads()[-1]),
                 retention, dates[0], at(anchor), dates[1], at(anchor_snapshot), at(diff), restore]
        self.assertEqual(order, sorted(order))
        self.assertLess(result.stdout.index("PROOF  TWIN  CAPS"), result.stdout.index("PROOF  TWIN  DIFF"))
        # The snapshots and the checker start no execution and write no ledger row.
        self.assertEqual(len(self.executes()), 2)
        self.assertEqual(len(json.loads(self.ledger.read_text())), 2)
        self.assertFalse([c for c in calls[at(ledger) + 1:] if c["command"] == "bq" and "pmax_ops" in self.statement(c)])
        self.assert_twin_restored()

    def test_the_diff_with_the_eight_names_passes_and_without_them_fails(self):
        self.use_active_release()
        result = self.run_phase()
        self.assertEqual(result.returncode, 0, result.stdout)
        proof = self.proof()
        candidate, anchor = (Path(proof[name]["path"]).parent for name in ("candidate_snapshot", "anchor_snapshot"))
        script = str(root / "scripts/twin_diff.py")
        named = subprocess.run([sys.executable, script, "diff", str(candidate), str(anchor), "--tables", *ANCHOR_WRITES],
                               capture_output=True, text=True)
        self.assertEqual(named.returncode, 0, named.stdout + named.stderr)
        self.assertIn("IDENTICAL", named.stdout)
        unnamed = subprocess.run([sys.executable, script, "diff", str(candidate), str(anchor)],
                                 capture_output=True, text=True)
        self.assertEqual(unnamed.returncode, 1, unnamed.stdout + unnamed.stderr)
        for table in set(PUBLISHED) - set(ANCHOR_WRITES):
            self.assertRegex(unnamed.stdout, rf"{table}\s+missing in b")

    def test_a_failing_twin_proof_step_fails_the_phase_names_it_and_leaves_the_twin_restored(self):
        from pmax_pack.ledger import DEFAULT_MAXIMUM_BYTES_BILLED
        from pmax_pack.runner import load_manifest
        [step] = [s for s in load_manifest(root / "src/pmax_pack/manifest.yaml").steps if s.name == "build_mart_placement"]
        cap = step.maximum_bytes_billed or DEFAULT_MAXIMUM_BYTES_BILLED
        cases = (
            # Before the anchor block: the twin is in the candidate's shape.
            ("checker", {}, "the number check of the twin's 14 tables failed (exit 1)", False),
            # A bill above half the cap: the cap is below twice it, the strict lower bound.
            ("caps", {"steps": {"build_mart_placement": [{"children": [{"billed": cap // 2 + 1}]}]}},
             "the caps of the candidate's twin rebuild do not pass: build_mart_placement: cap", False),
            # Inside the anchor block: the restore runs before the phase ends.
            ("anchor_changed_cell", {}, "the twin diff of the 8 tables the anchor writes against the candidate's: "
             "the diff found differences", True),
            ("anchor_other_run", {}, "the snapshot of the tables the anchor wrote holds tables of another run than "
             "rebuild-2026-09-18-", True),
        )
        for fault, scenario, needle, in_anchor in cases:
            with self.subTest(fault=fault):
                self.setUp()
                self.use_active_release()
                self.scenario.write_text(json.dumps({"ddl_jobs": True, **scenario}))
                result = self.run_phase(REHEARSAL_FAULT=fault)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle, result.stdout)
                data = json.loads(self.record().read_text())
                self.assertIs(data["rehearsal_passed"], False)
                self.assertIs(data["release_proof_passed"], False)
                verdict = {"checker": "checker", "caps": "caps"}.get(fault, "diff")
                self.assertIs(data["proof"][verdict]["passed"], False)
                if in_anchor:
                    self.assertIn("anchor rehearsal failed: the twin proof after the anchor's rebuild did not pass: "
                                  + needle, result.stdout)
                    self.assertIn(SHAPE_CHECKED, result.stdout)
                    calls = self.calls()
                    diffs = [i for i, c in enumerate(calls) if c in self.twin_diff_calls("snapshot")]
                    restore = [i for i, c in enumerate(calls)
                               if c["command"] == "bq" and "AS restored_columns" in self.statement(c)]
                    self.assertEqual(len(restore), 1)
                    self.assertLess(diffs[-1], restore[0])
                    if fault == "anchor_other_run":
                        self.assertIn(ANCHOR_WRITES[-1], result.stdout)
                else:
                    self.assertIn("phase 88 stopped: the twin proof after the candidate's rebuild did not pass",
                                  result.stdout)
                    self.assertEqual(self.anchor_rebuilds(), [])
                    self.assertEqual(self.twin_diff_calls("diff"), [])
                self.assert_twin_restored()

    def test_phase88_finalizes_no_record_whose_snapshot_file_is_not_the_one_it_hashed(self):
        self.use_active_release()
        result = self.run_phase(REHEARSAL_FAULT="anchor_snapshot_changed")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("phase 88 release proof is incomplete: the release proof's anchor snapshot file", result.stdout)
        self.assertIn("is not the one it hashed", result.stdout)
        self.assertNotIn("phase 88 record: ", result.stdout)
        data = json.loads(self.record().read_text())
        self.assertIs(data["rehearsal_passed"], False)
        self.assertIs(data["release_proof_passed"], False)
        self.assertFalse(self.record().with_suffix(".tmp").exists())

    def test_phase88_takes_the_population_run_from_this_launchs_exports_only(self):
        entries = json.loads(self.evidence.read_text())
        earlier = dict(entries["entries"][0], run_id="run-2026-09-17-20260917-000000000000-l75-owner")
        cases = (
            ({"POPULATION_RUN_ID": ""}, None,
             "POPULATION_RUN_ID, POPULATION_T and POPULATION_TABLE_ROWS are not set; phase 75 of this launch exports them"),
            ({"POPULATION_T": "2026-09-18T07:00:00.000000Z"}, None, "names the t '2026-09-18T06:00:00.000000Z', not this launch's"),
            ({}, earlier, "names the run_id 'run-2026-09-17-"),
            ({"POPULATION_TABLE_ROWS": POPULATION_ROWS.replace(":10", ":11", 1)}, None, "names the table_rows"),
        )
        for env, last, needle in cases:
            with self.subTest(env=env, last=bool(last)):
                self.setUp()
                self.use_active_release()
                if last:
                    self.evidence.write_text(json.dumps({**entries, "entries": [*entries["entries"], last]}))
                result = self.run_phase(**env)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle, result.stdout)
                self.assertEqual(self.twin_diff_calls("snapshot"), [])
                self.assertEqual(self.checker_calls(), [])
                self.assertEqual(self.anchor_rebuilds(), [])
                self.assertIs(json.loads(self.record().read_text())["release_proof_passed"], False)

    def test_a_ddl_step_that_ran_no_job_in_the_twin_rebuild_is_read_in_the_twin(self):
        for differs in ((), ("mart_placement",)):
            with self.subTest(layout_differs=differs):
                self.setUp()
                self.use_active_release()
                self.scenario.write_text(json.dumps({"layout_differs": list(differs)}))
                result = self.run_phase()
                shows = [c for c in self.calls() if c["command"] == "bq" and c["args"][:1] == ["show"]]
                self.assertTrue(shows)
                for call in shows:
                    self.assertRegex(call["args"][-1], r"^test-pmax-project:pmax_(marts|reporting)_verify\.")
                    self.assertIn("--location=us-east4", call["args"])
                    self.assertEqual(call["impersonation"], "")
                if differs:
                    self.assertNotEqual(result.returncode, 0, result.stdout)
                    self.assertIn("mart_placement: test-pmax-project.pmax_marts_verify.mart_placement exists with "
                                  "another layout than the manifest's", result.stdout)
                    self.assertEqual(self.anchor_rebuilds(), [])
                else:
                    self.assertEqual(result.returncode, 0, result.stdout)
                    steps = self.proof()["caps"]["steps"]
                    self.assertEqual(steps["mart_placement"], {"class": "ran no job", "measured": None, "passed": True})

    def test_a_first_install_records_the_release_proof_as_not_applicable(self):
        self.anchor_file.unlink(); self.pointer.unlink()
        result = self.run_phase(UPGRADE="0", PMAX_ANCHOR_CHECKOUT="", PMAX_ANCHOR_CONFIG="", POPULATION_RUN_ID="",
                                POPULATION_T="", POPULATION_TABLE_ROWS="")
        self.assertEqual(result.returncode, 0, result.stdout)
        data = json.loads(self.record().read_text())
        self.assertEqual(data["proof"], {"status": "not applicable: no previous image"})
        self.assertIsNone(data["release_proof_passed"])
        self.assertIsNone(data["twin_diff_passed"])
        self.assertEqual((self.twin_diff_calls("snapshot"), self.checker_calls(), self.job_history_reads()), ([], [], []))
        from pmax_pack.retention import check_rehearsal_record
        gate = dict(digest="test-image@sha256:test", verify_dataset="pmax_marts_verify", confirmed="91",
                    run_day="2026-09-18")
        check_rehearsal_record(self.record(), anchor_required=False, **gate)
        [printed] = re.findall(r"^phase 88 record: .* \(sha256 ([0-9a-f]{64})\)$", result.stdout, re.M)
        check_rehearsal_record(self.record(), anchor_required=False, record_sha256=printed, **gate)
        with self.assertRaisesRegex(ValueError, "applicability mismatch"):
            check_rehearsal_record(self.record(), anchor_required=True, **gate)

    def test_plan_prints_the_twin_proof_in_its_places(self):
        self.use_active_release()
        result = self.run_phase(PLAN="1", PMAX_ANCHOR_CHECKOUT="", PMAX_ANCHOR_CONFIG="")
        self.assertEqual(result.returncode, 0, result.stdout)
        text = result.stdout.replace("\\", "")
        marks = ["--parameter=run_tag::c88-plan-attempt", "twin_diff.py snapshot", "number_check.py",
                 "INFORMATION_SCHEMA.JOBS", "PLAN  TWIN  write the proof", "pmax-pack rebuild",
                 "twin_diff.py snapshot", "twin_diff.py diff", "AS restored_columns"]
        found, start = [], 0
        for mark in marks:
            start = text.index(mark, start) + 1
            found.append(start)
        self.assertEqual(found, sorted(found))
        self.assertIn("--twin --location us-east4 --as-of 2026-09-18 --raw-as-of '<POPULATION_T>'", text)
        self.assertFalse(self.record().exists())
        self.assertFalse(self.twin_diff_calls("snapshot") or self.checker_calls())

    def test_v220_anchor_rollback_of_the_pair_in_force_refills_nothing(self):
        # v2.3.0 over v2.2.0 retires no table and adds no marts column: zero
        # refill tables, zero build_stg_entities_* steps, an empty refill list
        # and a twin check without a list, and the anchor still rebuilds.
        self.use_active_release()
        result = self.run_phase()
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(result.stdout.count(self.NO_REFILL_LINE), 1)
        data = json.loads(self.record().read_text())
        for field in ("rehearsal_passed", "anchor_rebuild_passed", "twin_restored"):
            self.assertIs(data[field], True)
        self.assertEqual((data["anchor_release"], data["candidate_release"]), ("v2.2.0", "v2.3.0"))
        self.assertEqual((data["refill_tables"], data["anchor_refill_days"]), ([], []))
        calls = self.calls()
        self.assertEqual(self.refill_calls(), [])
        self.assertFalse([a for c in calls for a in c["args"] if "stg_entities" in a])
        statements = [self.statement(c) for c in calls if c["command"] == "bq"]
        self.assertFalse([sql for sql in statements if "stg_entities" in sql or "COLUMN" in sql])
        [check] = [sql for sql in statements if "AS restored_columns" in sql]
        self.assertEqual(check.strip(), "SELECT 0 AS restored_columns, 0 AS retired_tables")
        # The history check reads the empty list the declaration prints.
        [history] = [c["args"] for c in calls if c["command"] == "uv" and "--check-history" in c["args"]]
        self.assertEqual(history[history.index("--declared") + 1], "[]")
        self.assertEqual(len(self.anchor_rebuilds()), 1)
        self.assert_twin_restored()

    def test_v220_anchor_rollback_of_the_pair_in_force_plans_a_twin_check_without_a_list(self):
        self.use_active_release()
        result = self.run_phase(PLAN="1", PMAX_ANCHOR_CHECKOUT="", PMAX_ANCHOR_CONFIG="")
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(result.stdout.count(self.NO_REFILL_LINE), 1)
        printed = result.stdout.replace("\\", "")
        self.assertEqual(printed.count("SELECT 0 AS restored_columns, 0 AS retired_tables"), 1)
        for step in ("COLUMN", "stg_entities", "AS refillable_missing", "--target twin"):
            self.assertNotIn(step, printed)
        self.assertIn("pmax-pack rebuild", printed)
        self.assertFalse(self.record().exists())

    def v220_checkout(self):
        """The source of v2.2.0, the live release this one rolls back to, as
        an anchor product root: its code, project file and lock from the
        commit it was built from, out of this clone with git archive (no
        network). Its records are not taken."""
        # Only a repository without the source repository's history (the
        # public export) may lack the commit; anywhere else the case runs, and
        # an absent commit, a git error or a failed archive fails it.
        if not commit_present(root, V220_COMMIT):
            self.skipTest("the v2.2.0 commit is not in this clone")
        source = archive(root, V220_COMMIT, ["src", "pyproject.toml", "uv.lock"])
        import io
        import tarfile
        checkout = self.work / "v2.2.0"
        with tarfile.open(fileobj=io.BytesIO(source)) as handle:
            handle.extractall(checkout, filter="data")
        return checkout

    def test_the_v220_source_as_anchor_checkout_rehearses_the_pair_in_force(self):
        # The anchor checkout is the real v2.2.0 source, not a stand-in. Its
        # own code runs where phase 88 runs it locally: its config parser
        # (deploy/lib/anchor_config.py) and its manifest and runner (the
        # history check). Its rebuild needs BigQuery, so that one command is
        # the uv shim's, as in every case here; the shim records the twin
        # tables it ran against.
        self.use_active_release()
        anchor = self.v220_checkout()
        self.env.update(PMAX_ANCHOR_CHECKOUT=str(anchor), REHEARSAL_ANCHOR=str(anchor))
        steps = yaml.safe_load((anchor / "src/pmax_pack/manifest.yaml").read_text())["steps"]
        self.assertGreater(len(steps), 10)
        self.assertEqual([step["name"] for step in steps if step["name"].startswith("build_stg_entities_")], [])
        # The candidate's twin rebuild leaves the marts tables this release adds in the twin.
        added = {table: ["snapshot_date"] for role, table in rollback_release.ADDED_TABLES if role == "marts"}
        self.assertTrue(added)
        candidate = {**CANDIDATE_COLUMNS, **added}
        self.candidate_schema.write_text(json.dumps(candidate))
        result = self.run_phase()
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(result.stdout.count(self.NO_REFILL_LINE), 1)
        calls = self.calls()
        # The history check imported the anchor's own runner from the checkout.
        [history] = [c["args"] for c in calls if c["command"] == "uv" and "--check-history" in c["args"]]
        self.assertEqual(Path(history[history.index("--checkout") + 1]), anchor.resolve())
        self.assertEqual(history[history.index("--declared") + 1], "[]")
        self.assertEqual(self.refill_calls(), [])
        [check] = [self.statement(c) for c in calls if c["command"] == "bq" and "AS restored_columns" in self.statement(c)]
        self.assertEqual(check.strip(), "SELECT 0 AS restored_columns, 0 AS retired_tables")
        # The anchor's rebuild ran from the checkout, after the candidate's
        # rebuild, against a twin that held the added tables.
        [rebuild] = self.anchor_rebuilds()
        self.assertEqual(Path(rebuild["args"][2]), anchor.resolve())
        executes = [i for i, c in enumerate(calls) if c["args"][:3] == ["run", "jobs", "execute"]
                    and "--dry-run" not in " ".join(c["args"])]
        self.assertLess(executes[-1], calls.index(rebuild))
        saw = json.loads((self.work / "anchor-saw-tables.json").read_text())
        self.assertLessEqual(set(added), set(saw))
        self.assertEqual(self.twin(), candidate)
        data = json.loads(self.record().read_text())
        for field in ("rehearsal_passed", "anchor_rebuild_passed", "twin_restored"):
            self.assertIs(data[field], True)
        self.assertEqual((data["anchor_release"], data["candidate_release"]), ("v2.2.0", "v2.3.0"))
        self.assertEqual((data["refill_tables"], data["anchor_refill_days"]), ([], []))
        self.assertEqual(data["anchor_digest"], ANCHOR_DIGEST)
        self.assertEqual(data["anchor_hard_failures"], 0)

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
                self.assertIn(RESTORED, result.stdout)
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
                self.assertIn(RESTORED, result.stdout)
                self.assertEqual(self.anchor_rebuilds(), [])
                self.assert_twin_restored()

    def test_e_a_malformed_answer_between_drop_and_restore_still_restores(self):
        result = self.run_phase(REHEARSAL_FAULT="days_malformed")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("the twin snapshot-day read failed", result.stdout)
        self.assertIn(RESTORED, result.stdout)
        self.assert_twin_restored()

    def test_e_an_interrupt_during_the_anchor_block_restores_the_twin(self):
        for fault, signal_name in (("interrupt_int", "INT"), ("interrupt_term", "TERM")):
            with self.subTest(signal=signal_name):
                self.setUp()
                result = self.run_phase(REHEARSAL_FAULT=fault)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(f"anchor rehearsal interrupted by SIG{signal_name}; {RESTORED}", result.stdout)
                self.assertIs(json.loads(self.record().read_text())["rehearsal_passed"], False)
                self.assert_twin_restored()

    def restores_after_the_anchor(self):
        """The twin restores sent after the anchor's rebuild (or after its
        place in the order when it did not run), each a re-add of the columns."""
        calls = self.calls()
        start = next((i for i, c in enumerate(calls) if c["command"] == "bq"
                      and "DROP COLUMN IF EXISTS" in self.statement(c)), len(calls))
        return [c for c in calls[start:] if c["command"] == "bq" and "ADD COLUMN IF NOT EXISTS" in self.statement(c)]

    def test_e_a_die_inside_the_anchor_block_restores_the_twin_once(self):
        self.mutate("  # Step 6: the anchor republished the reporting date the twin held.\n",
                    '  die "injected helper failure"\n  # Step 6: the anchor republished the reporting date the twin held.\n')
        result = self.run_phase()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("injected helper failure", result.stdout)
        self.assertNotIn("no rows restored", result.stdout)
        self.assertEqual(len(self.restores_after_the_anchor()), 1)
        self.assertIs(json.loads(self.record().read_text())["rehearsal_passed"], False)
        self.assert_twin_restored()

    def test_e_a_die_before_the_restore_is_armed_restores_nothing(self):
        self.mutate('  ANCHOR_SQL_DIR="$WORK_DIR/rehearsal-anchor-refill-sql"\n',
                    '  die "injected early failure"\n')
        result = self.run_phase()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("injected early failure", result.stdout)
        self.assertEqual(self.restores_after_the_anchor(), [])
        self.assertFalse(any("AS restored_columns" in self.statement(c) for c in self.calls() if c["command"] == "bq"))

    def test_e_a_signal_during_the_normal_restore_neither_repeats_nor_cuts_it(self):
        self.mutate("restore_twin() {\n", 'restore_twin() {\n  kill -INT "$REHEARSAL_PHASE_PID"\n')
        self.mutate("  # Back into the candidate's shape, always.",
                    '  anchor_step_failed "injected anchor failure"\n  # Back into the candidate\'s shape, always.')
        result = self.run_phase()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("anchor rehearsal failed: injected anchor failure; " + RESTORED, result.stdout)
        self.assertNotIn("interrupted", result.stdout)
        self.assertEqual(len(self.restores_after_the_anchor()), 1)
        self.assert_twin_restored()

    def test_e_a_second_signal_during_an_interrupts_restore_is_ignored(self):
        self.mutate("restore_twin() {\n", 'restore_twin() {\n  kill -TERM "$REHEARSAL_PHASE_PID"\n')
        result = self.run_phase(REHEARSAL_FAULT="interrupt_int")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("anchor rehearsal interrupted by SIGINT; " + RESTORED, result.stdout)
        self.assertEqual(len(self.restores_after_the_anchor()), 1)
        self.assert_twin_restored()

    def test_e_an_anchor_failure_and_a_failed_restore_report_both(self):
        scratch = self.work / "scratch"
        scratch.mkdir()
        # A cleanup registered before the phase, as deploy.sh registers the
        # removal of its work directory.
        self.mutate("REHEARSAL_KEY=", "register_exit_cleanup 'rm -rf \"$WORK_DIR/scratch\"'\nREHEARSAL_KEY=")
        self.mutate("  # Back into the candidate's shape, always.",
                    '  anchor_step_failed "injected anchor failure"\n  # Back into the candidate\'s shape, always.')
        result = self.run_phase(REHEARSAL_FAULT="restore")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("anchor rehearsal failed: injected anchor failure; twin restore failed", result.stdout)
        self.assertNotIn("no rows restored", result.stdout)
        self.assertEqual(len(self.restores_after_the_anchor()), 1)
        self.assertIs(json.loads(self.record().read_text())["rehearsal_passed"], False)
        self.assertFalse(scratch.exists())

    SHELLS = [shell for shell in ("bash", "/bin/bash") if shell == "bash" or Path(shell).exists()]

    def run_phase_until_the_reader_leaves(self, shell):
        """Phase 88 with both streams on one pipe whose reader closes it when
        the phase reaches its GATE line; the phase goes on only once the pipe
        is closed, so its next write meets a closed output."""
        gate = self.work / "gate"
        os.mkfifo(gate)
        process = subprocess.Popen([shell, "-c", self.PHASE_SCRIPT, "bash", str(self.functions), str(self.phase)],
                                   env={**self.env, "REHEARSAL_GATE": str(gate)}, stdin=subprocess.DEVNULL,
                                   stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        seen = []
        for line in process.stdout:
            seen.append(line)
            if line == b"GATE\n":
                break
        process.stdout.close()
        with open(gate, "w") as opened:
            opened.write("go\n")
        return process.wait(timeout=600), b"".join(seen).decode()

    def test_e_a_closed_output_still_restores_the_twin_and_runs_the_cleanups(self):
        for shell in self.SHELLS:
            for armed in (True, False):
                with self.subTest(shell=shell, armed=armed):
                    self.setUp()
                    scratch = self.work / "scratch"
                    scratch.mkdir()
                    self.mutate("REHEARSAL_KEY=", "register_exit_cleanup 'rm -rf \"$WORK_DIR/scratch\"'\nREHEARSAL_KEY=")
                    gate = 'echo GATE; read -r _ <"$REHEARSAL_GATE"; echo "pass output after the reader left"\n'
                    if armed:
                        # After the twin's columns were dropped, so only the restore puts them back.
                        self.mutate("  # Step 1: the reporting date the twin holds",
                                    "  " + gate + "  # Step 1: the reporting date the twin holds")
                    else:
                        self.mutate('  ANCHOR_SQL_DIR="$WORK_DIR/rehearsal-anchor-refill-sql"\n',
                                    "  " + gate + '  ANCHOR_SQL_DIR="$WORK_DIR/rehearsal-anchor-refill-sql"\n')
                    status, seen = self.run_phase_until_the_reader_leaves(shell)
                    self.assertEqual(status, 141, seen)
                    self.assertFalse(scratch.exists(), seen)
                    self.assertEqual(len(self.restores_after_the_anchor()), 1 if armed else 0)
                    self.assert_twin_restored()

    def test_e_a_restore_log_that_cannot_be_opened_still_restores(self):
        for shell in self.SHELLS:
            with self.subTest(shell=shell):
                self.setUp()
                self.mutate("  # Back into the candidate's shape, always.",
                            '  mkdir -p "$WORK_DIR/twin-restore.log"\n  # Back into the candidate\'s shape, always.')
                result = self.run_phase(shell)
                self.assertEqual(result.returncode, 0, result.stdout[-3000:])
                self.assertEqual(len(self.restores_after_the_anchor()), 1)
                self.assert_twin_restored()
                self.assertTrue((self.work / "twin-restore.log").is_dir())

    def test_e_after_the_normal_restore_hangup_and_a_closed_output_end_the_pass_again(self):
        for shell in self.SHELLS:
            with self.subTest(shell=shell):
                self.setUp()
                self.mutate('  [[ "$PLAN" -eq 1 ]] || trap - INT TERM\n',
                            '  [[ "$PLAN" -eq 1 ]] || trap - INT TERM\n'
                            '  trap -p PIPE >"$WORK_DIR/pipe-handler"\n'
                            '  kill -HUP "$REHEARSAL_PHASE_PID"\n'
                            '  echo ran >"$WORK_DIR/after-hangup"\n')
                result = self.run_phase(shell)
                self.assertNotEqual(result.returncode, 0, result.stdout[-3000:])
                self.assertFalse((self.work / "after-hangup").exists())
                self.assertEqual((self.work / "pipe-handler").read_text(), "trap -- 'exit 141' SIGPIPE\n")
                self.assertEqual(len(self.restores_after_the_anchor()), 1)
                self.assert_twin_restored()

    def test_e_an_interrupt_whose_restore_fails_names_the_signal(self):
        attempts = self.work / "restore-attempts"
        self.mutate("restore_twin() {\n", 'restore_twin() {\n  echo attempt >>"$WORK_DIR/restore-attempts"\n  return 1\n')
        result = self.run_phase(REHEARSAL_FAULT="interrupt_term")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("anchor rehearsal interrupted by SIGTERM; twin restore failed", result.stdout)
        self.assertNotIn("no rows restored", result.stdout)
        self.assertEqual(attempts.read_text().splitlines(), ["attempt"])

    @staticmethod
    def timing(output):
        """The TIMING lines as (name, result), checking each line's form."""
        lines = []
        for line in output.splitlines():
            if not line.startswith("TIMING "):
                continue
            match = re.fullmatch(r"TIMING (\S+) start=(\S+Z) end=(\S+Z) seconds=(\d+) result=(ok|failed)", line)
            assert match, line
            assert match[2] <= match[3], line
            lines.append((match[1], match[5]))
        return lines

    def test_timing_lines_name_every_step_of_phase_88_in_order(self):
        result = self.run_phase()
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(self.timing(result.stdout), [
            ("88-rehearsal/live-marts-dry-run", "ok"), ("88-rehearsal/twin-rebuild", "ok"),
            ("88-rehearsal/twin-retention", "ok"), ("88-rehearsal/anchor-rebuild", "ok"),
            ("88-rehearsal/twin-restore", "ok"), ("88-rehearsal/anchor-block", "ok"),
            ("88-rehearsal/looker-probes", "ok")])

    def test_timing_lines_of_a_failed_anchor_rebuild_and_a_restore_that_passed(self):
        result = self.run_phase(REHEARSAL_FAULT="anchor_exit")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertEqual(self.timing(result.stdout)[-3:], [
            ("88-rehearsal/anchor-rebuild", "failed"), ("88-rehearsal/twin-restore", "ok"),
            ("88-rehearsal/anchor-block", "failed")])

    def test_timing_lines_of_a_die_after_the_anchor_rebuild(self):
        self.mutate("  # Step 6: the anchor republished the reporting date the twin held.\n",
                    '  die "injected helper failure"\n  # Step 6: the anchor republished the reporting date the twin held.\n')
        result = self.run_phase()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(self.timing(result.stdout)[-3:], [
            ("88-rehearsal/anchor-rebuild", "ok"), ("88-rehearsal/anchor-block", "failed"),
            ("88-rehearsal/twin-restore", "ok")])

    def test_plan_mode_prints_no_timing_line(self):
        result = self.run_phase(PLAN="1", PMAX_ANCHOR_CHECKOUT="", PMAX_ANCHOR_CONFIG="")
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertNotIn("TIMING", result.stdout)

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
                   and any(a.endswith("/entity_staging_refill.py") for a in c["args"])
                   and "--check-history" not in c["args"]]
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
        if not commit_present(Path(sys.argv[1]), V210_COMMIT):
            self.skipTest("the v2.1.0 commit is not in this clone")
        source = show(Path(sys.argv[1]), V210_COMMIT + ":products/pmax-performance-pack/src/pmax_pack/config.py")
        (self.anchor / "src/pmax_pack/config.py").write_text(source)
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

    def test_unsigned_rehearsal_changes_only_the_twin(self):
        # The rehearsal runs before anyone is asked to sign: it passes without
        # a review, and every live action it has names the twin or is a dry run.
        result = self.run_phase(REVIEW_RECORDED="0")
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIs(json.loads(self.record().read_text())["rehearsal_passed"], True)
        twins = (self.env["DATASET_VERIFY"], self.env["DATASET_REPORTING_VERIFY"])
        executions = [c["args"] for c in self.calls() if c["args"][:3] == ["run", "jobs", "execute"]]
        self.assertEqual(len(executions), 2)
        for args in executions:
            [arguments] = [a for a in args if a.startswith("--args=")]
            self.assertTrue(arguments.endswith(",--dry-run") or f"--target-dataset,{twins[0]}" in arguments, arguments)
        for call in self.calls():
            if call["command"] == "uv" and "--apply" in call["args"]:
                self.assertEqual(call["args"][call["args"].index("--target-dataset") + 1], twins[0])
            if call["command"] == "bq":
                for target in re.findall(r"(?:ALTER TABLE|DROP TABLE(?: IF EXISTS)?|INSERT INTO|CREATE (?:OR REPLACE )?"
                                         r"(?:TABLE|VIEW)|DELETE FROM|UPDATE|MERGE(?: INTO)?)\s+`([^`]+)`",
                                         self.statement(call)):
                    self.assertIn(target.split(".")[1], twins, target)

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
                     "--exact", "--no-env-file", "PMAX_RUN_ID=a88-plan-attempt",
                     "--update-env-vars=PMAX_RUN_ID=d88-plan-attempt", "--update-env-vars=PMAX_RUN_ID=c88-plan-attempt",
                     "--parameter=run_tag::c88-plan-attempt", "pmax_ops.runs"):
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

    NO_REFILL_LINE = ("anchor rehearsal: this release declares no refill table; "
                      "rollback steps 2 to 4 (refill days, refill, refill check) left out")

    def refill_calls(self):
        """The calls of rollback steps 2 to 4: the day list, the renderer,
        the anchor's DDL and refill statements, and the refill check."""
        calls = []
        for call in self.calls():
            if call["command"] == "bq":
                sql = self.statement(call)
                if any(word in sql for word in ("AS snapshot_days", "AS refillable_missing", "DELETE FROM",
                                                "CREATE TABLE IF NOT EXISTS")):
                    calls.append(call)
            elif (call["command"] == "uv" and any(a.endswith("/entity_staging_refill.py") for a in call["args"])
                    and "--check-history" not in call["args"]):
                calls.append(call)
        return calls

    def test_a_release_without_refill_tables_leaves_the_refill_steps_out(self):
        self.declare_refill_tables()
        result = self.run_phase()
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(result.stdout.count(self.NO_REFILL_LINE), 1)
        self.assertEqual(self.refill_calls(), [])
        self.assertEqual(len(self.anchor_rebuilds()), 1)
        self.assertIn("looker retries=0", result.stdout)
        data = json.loads(self.record().read_text())
        self.assertIs(data["rehearsal_passed"], True)
        self.assertIs(data["anchor_rebuild_passed"], True)
        self.assertEqual((data["refill_tables"], data["anchor_refill_days"]), ([], []))
        self.assert_twin_restored()

    def test_a_release_without_refill_tables_plans_no_refill_step(self):
        self.declare_refill_tables()
        result = self.run_phase(PLAN="1", PMAX_ANCHOR_CHECKOUT="", PMAX_ANCHOR_CONFIG="")
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(result.stdout.count(self.NO_REFILL_LINE), 1)
        printed = result.stdout.replace("\\", "")
        for step in ("AS snapshot_days", "AS refillable_missing", "--target twin", "stg_entities refill"):
            self.assertNotIn(step, printed)
        self.assertIn("pmax-pack rebuild", printed)
        self.assertFalse(self.record().exists())

    def test_an_unreadable_refill_list_ends_the_phase_before_any_twin_write(self):
        printed = "        print(json.dumps(refill_tables()))"
        failures = {"exit": (printed, "        raise SystemExit(3)"),
                    "foreign word": (printed, '        print(\'["stg_entities_campaign", "entities_asset"]\')'),
                    "multi-line": (printed, "        print(json.dumps(refill_tables(), indent=1))"),
                    "one per line": (printed, '        print("\\n".join(json.dumps([t]) for t in refill_tables()))'),
                    "blank first line": (printed, "        print()\n" + printed),
                    "missing output": (printed, "        pass"),
                    "a name twice": (printed, "        print(json.dumps(refill_tables() + refill_tables()[:1]))"),
                    "misspelled role": ('"mart_campaign_truth": "rewrite",', '"mart_campaign_truth": "rewite",')}
        for name, (old, new) in failures.items():
            with self.subTest(name):
                self.log.unlink(missing_ok=True)
                shutil.rmtree(self.work / "release", ignore_errors=True)
                self.record().unlink(missing_ok=True)
                self.use_release_library(lambda source: source.replace(old, new))
                result = self.run_phase()
                self.assertNotEqual(result.returncode, 0, result.stdout)
                # The misspelled role stops the first read of the declaration.
                self.assertIn("the role 'rewite', not refill or rewrite" if name == "misspelled role"
                              else "refill tables", result.stdout)
                self.assertNotIn(self.NO_REFILL_LINE, result.stdout)
                self.assertIs(json.loads(self.record().read_text())["rehearsal_passed"], False)
                self.assertEqual([c for c in self.calls() if c["command"] == "bq"], [])
                self.assertFalse(any(c["args"][:3] == ["run", "jobs", "execute"] for c in self.calls()))

    def test_a_printed_refill_list_other_than_the_declaration_ends_the_phase_before_any_twin_write(self):
        # Only the printed answer changes; the declaration still holds the nine tables.
        printed = "        print(json.dumps(refill_tables()))"
        for name, answer in (("empty", "[]"), ("one table", '["stg_entities_campaign"]')):
            with self.subTest(name):
                self.log.unlink(missing_ok=True)
                shutil.rmtree(self.work / "release", ignore_errors=True)
                self.record().unlink(missing_ok=True)
                self.use_release_library(lambda source: source.replace(printed, f"        print({answer!r})"))
                result = self.run_phase()
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("the refill list handed over is not the one this release declares", result.stdout)
                self.assertNotIn(self.NO_REFILL_LINE, result.stdout)
                self.assertIs(json.loads(self.record().read_text())["rehearsal_passed"], False)
                self.assertEqual([c for c in self.calls() if c["command"] == "bq"], [])

    def test_the_evidence_refuses_refill_tables_other_than_the_declared_ones(self):
        # A list lost between the check and the evidence: the evidence reads the declaration again.
        self.mutate('ANCHOR_RELEASES="$(', 'ANCHOR_REFILL_TABLES=()\nANCHOR_RELEASES="$(')
        result = self.run_phase()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("phase 88 refill tables are not the ones this release declares", result.stdout)
        self.assertIs(json.loads(self.record().read_text())["rehearsal_passed"], False)

    def test_an_anchor_history_table_the_release_does_not_declare_ends_the_phase(self):
        # Ten history builds in the anchor, nine declared; then none declared.
        for name, change in (("tenth build", lambda: self.anchor_builds(*REFILL, "stg_entities_extra")),
                             ("none declared", lambda: (self.declare_refill_tables(), self.anchor_builds(*REFILL)))):
            with self.subTest(name):
                self.log.unlink(missing_ok=True)
                shutil.rmtree(self.work / "release", ignore_errors=True)
                self.record().unlink(missing_ok=True)
                change()
                result = self.run_phase()
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("the anchor builds history this release does not declare for refill", result.stdout)
                self.assertNotIn(self.NO_REFILL_LINE, result.stdout)
                self.assertIs(json.loads(self.record().read_text())["rehearsal_passed"], False)
                self.assertEqual([c for c in self.calls() if c["command"] == "bq"], [])
                self.assertFalse(any(c["args"][:3] == ["run", "jobs", "execute"] for c in self.calls()))

    def test_the_declared_refill_tables_are_recorded(self):
        result = self.run_phase()
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertNotIn(self.NO_REFILL_LINE, result.stdout)
        data = json.loads(self.record().read_text())
        self.assertEqual(data["refill_tables"], REFILL)
        self.assertEqual(data["anchor_refill_days"], ["2026-09-16", "2026-09-18"])

    def test_a_release_with_two_refill_tables_refills_and_checks_only_those(self):
        tables = ["stg_entities_campaign", "stg_entities_asset"]
        self.declare_refill_tables(*tables)
        result = self.run_phase()
        self.assertEqual(result.returncode, 0, result.stdout)
        data = json.loads(self.record().read_text())
        self.assertEqual(data["refill_tables"], tables)
        statements = [self.statement(c) for c in self.calls() if c["command"] == "bq"]
        refilled = {table for sql in statements
                    for table in re.findall(r"DELETE FROM `test-pmax-project\.pmax_marts_verify\.(\w+)`", sql)}
        self.assertEqual(refilled, set(tables))
        [check] = [sql for sql in statements if "AS refillable_missing" in sql]
        self.assertEqual(set(re.findall(r"`test-pmax-project\.pmax_raw\.(\w+)`", check)),
                         {"entities_campaign", "entities_asset", "entities_customer"})
        self.assert_twin_restored()

    def test_a_first_install_records_no_refill_fields(self):
        self.anchor_file.unlink(); self.pointer.unlink()
        result = self.run_phase(UPGRADE="0", PMAX_ANCHOR_CHECKOUT="", PMAX_ANCHOR_CONFIG="")
        self.assertEqual(result.returncode, 0, result.stdout)
        data = json.loads(self.record().read_text())
        self.assertNotIn("refill_tables", data)
        self.assertNotIn("anchor_refill_days", data)

    def test_unknown_gcloud_leaf_is_rejected(self):
        result = subprocess.run([str(self.bin / "gcloud"), "madeup", "leaf"], env=self.env, capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0); self.assertIn("unsupported gcloud leaf", result.stderr)

    def test_caller_environment_is_scrubbed(self):
        caller = {"PATH": "/bin", "PMAX_CONFIG": "leaked", "PMAX_TEST_KEEP": "kept",
                  "CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT": "leaked", "HOME": "/home"}
        self.assertEqual(inherited_environment(caller),
                         {"PATH": "/bin", "PMAX_TEST_KEEP": "kept", "HOME": "/home"})
        self.assertNotIn("CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT", inherited_environment())

# The skips a run may have, by case: what a clone without the rollback anchor's
# record, or without this repository's history (the public export and its CI),
# cannot check. Any other skipped case or subtest fails.
RECORDED_ANCHOR_SKIPS = (
    "recorded rollback anchor is unavailable",
    "recorded rollback anchor commit is unavailable in this repository",
    "the recorded anchor predates the reporting twin; refusal checked",
)
KNOWN_SKIPS = {
    "test_anchor_keeps_legacy_default_cohort_days": RECORDED_ANCHOR_SKIPS,
    "test_recorded_anchor_fields_define_the_uncovered_days": RECORDED_ANCHOR_SKIPS,
    "test_v210_config_parser_fits_the_twin_contract": ("the v2.1.0 commit is not in this clone",),
    "test_the_v220_source_as_anchor_checkout_rehearses_the_pair_in_force": ("the v2.2.0 commit is not in this clone",),
}


def check_known_skips():
    """Exit before any case runs when KNOWN_SKIPS names no case of the harness
    or gives a case anything but a tuple of reasons."""
    cases = set(unittest.TestLoader().getTestCaseNames(RehearsalTests))
    for name, reasons in KNOWN_SKIPS.items():
        if name not in cases:
            sys.exit(f"KNOWN_SKIPS names no case: {name}")
        if not isinstance(reasons, tuple) or not reasons or not all(isinstance(r, str) and r for r in reasons):
            sys.exit(f"KNOWN_SKIPS[{name!r}] must be a tuple of reasons")


def unexpected_skips(skips):
    """The skips, as (case, reason) pairs, that KNOWN_SKIPS does not list."""
    return [f"{name}: {reason}" for name, reason in skips if reason not in KNOWN_SKIPS.get(name, ())]


def run_here(names):
    """Run the named cases, or all, in this process. Exits 1 on a skip that
    KNOWN_SKIPS does not list, which unittest itself counts as a success.
    With REHEARSAL_SKIPS set it writes the number and names of the cases it
    ran and every skip, by case and reason, to that file for the parent to
    check."""
    class StartedResult(unittest.TextTestResult):
        """Keeps the name of every case it starts, for the skip report."""
        def startTest(self, test):
            super().startTest(test)
            self.__dict__.setdefault("names", []).append(test._testMethodName)

    runner = unittest.TextTestRunner(verbosity=2, resultclass=StartedResult)
    result = unittest.main(argv=[sys.argv[0], *names], testRunner=runner, exit=False).result
    # A skipped subtest reports itself; its case holds the name.
    skips = [(getattr(getattr(test, "test_case", test), "_testMethodName", str(test)), reason)
             for test, reason in result.skipped]
    report = os.environ.get("REHEARSAL_SKIPS")
    if report:
        Path(report).write_text(json.dumps({"ran": result.testsRun, "cases": getattr(result, "names", []), "skips": [
            {"case": name, "reason": reason} for name, reason in skips]}), encoding="utf-8")
    unexpected = unexpected_skips(skips)
    if unexpected:
        print("FAILED (unexpected skips: " + "; ".join(unexpected) + ")", file=sys.stderr)
    sys.exit(0 if result.wasSuccessful() and result.testsRun and not unexpected else 1)


# The longest cases, started first so that none of them starts last and sets
# the time of the whole run. The order changes nothing else.
LONG_CASES = (
    "test_every_complete_day_is_refilled_past_bqs_default_100_rows",
    "test_d_skipping_one_history_table_fails_before_the_anchor_runs",
    "test_malformed_bool_cells_refuse_without_success_or_anchor_writes",
    "test_anchor_uncovered_days_follow_the_anchors_reporting_window",
    "test_failures_invalidate_old_success_evidence",
    "test_f_the_report_must_be_this_attempts_rebuild_of_reporting_verify",
)


def run_in_parallel(workers):
    """Run every case once in its own copy of this harness, `workers` at a time.

    Each case works in its own temporary folder with its own shims, logs and
    fake datasets, and reads the product tree only, so the cases share no
    state and can run side by side. A worker takes the next case when its
    last one ends and the long cases start first, so they spread over the
    workers. A child counts only when it ran its one case. The case lines are
    printed in name order, then one summary in unittest's own words.
    """
    import time
    from concurrent.futures import ThreadPoolExecutor
    names = unittest.TestLoader().getTestCaseNames(RehearsalTests)
    unknown = [name for name in LONG_CASES if name not in names]
    if unknown:
        sys.exit("LONG_CASES names no case: " + ", ".join(unknown))
    harness = Path(sys.argv[1]) / "deploy/tests/test_deploy_rehearsal.sh"

    # Each child appends the pids of its phase runs and of any signal its shim
    # sends to a file of its own, outside its captured output, so a child that
    # ends abruptly still leaves them.
    diagnostics = Path(tempfile.mkdtemp(prefix="rehearsal-diagnostics-"))

    def run_case(name):
        return subprocess.run(["bash", str(harness), "RehearsalTests." + name], stdin=subprocess.DEVNULL,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                              env={**os.environ, "REHEARSAL_DIAGNOSTICS": str(diagnostics / f"{name}.jsonl"),
                                   "REHEARSAL_SKIPS": str(diagnostics / f"{name}.skips.json")})

    def skip_problems(name, output):
        """Why the child's own skip report does not prove its case, checked
        here against KNOWN_SKIPS and against what the child printed."""
        return check_skip_report(output, diagnostics / f"{name}.skips.json", [name], KNOWN_SKIPS)

    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        order = list(dict.fromkeys((*LONG_CASES, *names)))
        results = dict(zip(order, pool.map(run_case, order)))
    ran, skipped, failed = [], 0, []
    for name in names:
        result = results[name]
        output = result.stdout
        counted = re.findall(r"^Ran (\d+) tests? in ", output, re.M)
        headers = re.findall(r"^\w+ \(__main__\.RehearsalTests\.(\w+)\)", output, re.M)
        proved = counted == ["1"] and set(headers) == {name}
        problems = skip_problems(name, output)
        if proved and not problems:
            ran.append(name)
        skipped += len(re.findall(r"^OK \(skipped=\d+\)$", output, re.M))
        if result.returncode != 0 or not proved or problems:
            failed.append(name)
            print(output, end="", file=sys.stderr)
            print(f"\n{name}: the child exited {result.returncode}"
                  + ("" if proved else " without proof that it ran this one case")
                  + "".join(f"; {problem}" for problem in problems) + "; its diagnostics:",
                  file=sys.stderr)
            record = diagnostics / f"{name}.jsonl"
            print(record.read_text() if record.exists() else "(none)", end="", file=sys.stderr)
        else:
            print(output[:output.index("-" * 70)].rstrip("\n"), file=sys.stderr)
    shutil.rmtree(diagnostics, ignore_errors=True)
    print("-" * 70, file=sys.stderr)
    print(f"Ran {len(ran)} tests in {time.perf_counter() - started:.3f}s", file=sys.stderr)
    print(file=sys.stderr)
    if failed or sorted(ran) != sorted(names):
        print(f"FAILED (failures={len(failed)}; {len(ran)} of {len(names)} cases ran: " + ", ".join(failed) + ")",
              file=sys.stderr)
        sys.exit(1)
    print("OK" + (f" (skipped={skipped})" if skipped else ""), file=sys.stderr)
    sys.exit(0)


if __name__ == "__main__":
    # Named cases run here; the whole harness runs its cases in parallel
    # (PMAX_TEST_REHEARSAL_WORKERS, default 8; 1 runs every case in this process).
    worker_count = int(os.environ.get("PMAX_TEST_REHEARSAL_WORKERS", "8"))
    check_known_skips()
    if sys.argv[2:] or worker_count <= 1:
        run_here(sys.argv[2:])
    run_in_parallel(worker_count)
PY
