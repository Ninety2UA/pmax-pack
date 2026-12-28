#!/usr/bin/env bash
# Phase 85, the stop of a launch, run as a process with the driver's own wait
# and exit handler. What a review or a confirmation has to say is judged field
# by field in tests/unit/test_operator_stop.py.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
uv run python - "$ROOT" "$@" <<'PY'
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import errno
import hashlib
import json
import os
from pathlib import Path
import pty
import re
import select
import subprocess
import sys
import tempfile
import time
import unittest

root = Path(sys.argv[1])
FUNCTIONS = "\n".join(re.findall(r"^\w+\(\) \{\n.*?^\}", (root / "deploy/deploy.sh").read_text(), re.M | re.S))
IMAGE = "europe-west1-docker.pkg.dev/test/repo/image@sha256:current"
PROJECT = "test-pmax-project"
REPORT = f"gs://test-report-bucket/reports/{PROJECT}/run-1.md"
PARITY = "parity-1234567890-2026-08-27-p80-0123456789abcdef"
REVIEWER = "operator@example.test"
RUN = {"run_id": "run-1", "report_uri": REPORT, "status": "SUCCESS", "credential_fingerprint": "abc123def456",
       "image_digest": IMAGE, "mode": "run", "started_at": "2026-08-27T10:00:00Z",
       "finished_at": "2026-08-27T10:04:00Z"}
PREVIEW = f"retention confirmation: 91\nnever-expire guard: PASS\nretention changes sha256: {'a' * 64}"
PROMPT = b"review written? enter the path to the signed YAML, or empty to abort"
# The checks before the stop are the driver's, proven in the plan harness. Here
# each one records its call, so a case can order it against the stop.
CHECKS = """
assert_ladder_idle() { echo "check idle $1"; }
assert_launch_state() { echo "check state $1"; }
validate_alert_proof() { echo "check alert proof"; }
read_retention_preview() { echo "check preview $1 ${2##*/}"; RETENTION_PREVIEW="$CASE_PREVIEW"; }
assert_launch_code() { [[ ! -e "$ROOT/code-changed" ]] || die "$1 stopped: other code"; }
operator_wait_now() { if [[ -e "$ROOT/day-over" ]]; then launch_day_end; else date -u +%s; fi; }
# The login is the last thing the wait looks at, so a file CASE_APPEND names
# changes after the wait read it.
operator_login_works() {
  [[ ! -e "$ROOT/login-expired" ]] || { echo "login expired" >&2; return 1; }
  [[ -z "${CASE_APPEND:-}" ]] || echo >>"$ROOT/deployments/$PROJECT/operator/$CASE_APPEND"
}
print_command() { printf 'PLAN  '; printf '%q ' "$@"; printf '\\n'; }
"""


def utc(value=None):
    return (value or datetime.now(timezone.utc)).strftime("%Y-%m-%dT%H:%M:%SZ")


class ReviewStopTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory(prefix="pmax-review-")
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.records = self.root / "deployments" / PROJECT
        self.records.mkdir(parents=True)
        (self.root / "deploy").symlink_to(root / "deploy")
        self.operator = self.records / "operator"
        self.launches = self.records / "launches"
        self.ledger = [{"report_uri": REPORT, "status": "SUCCESS", "mode": "run", "image_digest": IMAGE}]

    def record(self, name, value):
        path = self.records / name
        path.write_text(json.dumps(value))
        return path, hashlib.sha256(path.read_bytes()).hexdigest()

    def start(self, launch="one", *, plan=0, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, **changes):
        """Phase 85 of one launch, with everything the phases before it hand over."""
        published, published_sha = self.record("published-run-evidence-sha256-current.json", RUN)
        parity, parity_sha = self.record("parity-evidence-sha256-current.json", {
            "parity_run_id": PARITY, "account": "1234567890", "date": "2026-08-27", "image_digest": IMAGE,
            "matched_metrics": 42})
        proof, _sha = self.record("alert-proof.json", {"failed_execution_id": "drill-1",
                                                       "skipped_execution_id": "skipped-1"})
        work = self.root / f"work-{launch}"
        work.mkdir()
        fakes = self.root / "bin"
        fakes.mkdir(exist_ok=True)
        (fakes / "bq").write_text('#!/bin/sh\nprintf "%s\\n" "$*" >>"$ROOT/bq.log"\ncat "$ROOT/ledger.json"\n')
        (fakes / "bq").chmod(0o755)
        (self.root / "ledger.json").write_text(json.dumps(self.ledger))
        # The wait may never meet the end of the day a case runs on.
        day = (datetime.now(timezone.utc) + timedelta(days=1)).date().isoformat()
        values = {
            "PATH": f"{fakes}:{os.environ['PATH']}", "ROOT": self.root, "PROJECT": PROJECT, "PLAN": plan,
            "UPGRADE": 0, "FIRST_DEPLOY_CONTINUATION": 0, "IMAGE_REF": IMAGE, "WORK_DIR": work,
            "DATASET_OPS": "pmax_ops", "BIGQUERY_LOCATION": "EU", "OPERATOR_IDENTITY": REVIEWER, "RUN_ID": "rebuild-70",
            "RUN_REPORT_URI": "gs://test-report-bucket/first.md", "PUBLISHED_RUN_RECORD": published,
            "PUBLISHED_RUN_RECORD_SHA256": published_sha, "PARITY_RECORD": parity, "PARITY_RECORD_SHA256": parity_sha,
            "REHEARSAL_RECORD": self.records / "rehearsal.json", "REHEARSAL_RECORD_SHA256": "b" * 64,
            "ALERT_PROOF_RECORD": proof, "LAUNCH_DAY": day, "LAUNCH_FOLDER": self.launches / launch,
            "PMAX_CONFIRMED_PHASES": "89-retention,95-resume", "PMAX_OPERATOR_WAIT_MINUTES": 5,
            "PMAX_TEST_OPERATOR_WAIT_SECONDS": "0.1", "CASE_PREVIEW": PREVIEW, **changes}
        environment = {key: value for key, value in os.environ.items() if not key.startswith(("PMAX_", "CLOUDSDK_"))}
        environment |= {key: str(value) for key, value in values.items()}
        script = ("set -euo pipefail\n" + FUNCTIONS + CHECKS + "EXIT_CLEANUPS=()\nTIMING_OPEN=()\nLADDER_END_REACHED=0\n"
                  f'source "{root}/deploy/phases/85-review.sh"\n'
                  'echo "phase 85 done: alert ${PMAX_ALERT_CONFIRMED:-unset} silent ${PMAX_SKIPPED_ALERT_SILENT:-unset}"\n'
                  "LADDER_END_REACHED=1\n")
        process = subprocess.Popen(["/bin/bash", "-c", script], env=environment, stdin=stdin, stdout=stdout,
                                   stderr=subprocess.STDOUT if stdout == subprocess.PIPE else stdout, text=False)
        self.addCleanup(lambda: process.poll() is None and process.kill())
        return process

    def finish(self, process):
        output, _none = process.communicate(timeout=90)
        return process.returncode, output.decode()

    def until(self, process, marker):
        """The output up to the line that holds MARKER."""
        seen = b""
        while marker.encode() not in seen:
            line = process.stdout.readline()
            self.assertTrue(line, f"ended before {marker!r}:\n{seen.decode()}")
            seen += line
        return seen.decode()

    def review(self, **changes):
        fields = {"run_id": "run-1", "image_digest": IMAGE, "report_uri": REPORT, "parity_run_id": PARITY,
                  "reviewer": REVIEWER, "reviewed_at": utc(), "decision": "GO", **changes}
        return "".join(f'{key}: "{value}"\n' for key, value in fields.items())

    def confirmation(self, execution="drill-1"):
        return f"failed_execution_id={execution}\nPMAX_ALERT_CONFIRMED=1\nPMAX_SKIPPED_ALERT_SILENT=1\n"

    def answer(self, review=None, confirmation=None):
        """Both files, as they are written after the stop was read."""
        (self.operator / "signed-review.yaml").write_text(review or self.review())
        (self.operator / "alert-confirmation.txt").write_text(confirmation or self.confirmation())

    def answered(self, launch="one", *, review=None, confirmation=None, **changes):
        process = self.start(launch, **changes)
        shown = self.until(process, "alert-confirmation.txt until")
        self.answer(review, confirmation)
        status, rest = self.finish(process)
        return status, shown + rest

    def refused(self, output, launch="one"):
        """Nothing a later phase reads came out of it, and the folder is out of the next launch's way."""
        self.assertFalse((self.records / "signed-review-validation-sha256-current.json").exists(), output)
        self.assertFalse(self.operator.exists(), output)
        self.assertIn("neither the retention apply nor the resume ran, no signature was used and the Scheduler "
                      "stays paused", output)

    def test_a_launch_waits_for_both_files_and_records_the_review(self):
        status, output = self.answered()
        self.assertEqual(status, 0, output)
        self.assertIn("phase 85 done: alert 1 silent 1", output)
        before_stop = output.split("STOP  shown at")[0]
        self.assertEqual(re.findall(r"^check (.*)$", before_stop, re.M), [
            "idle 85-review", "state 85-review", "alert proof", "preview 85-review retention-sha256-current.json"])
        launch = self.launches / "one"
        validation = json.loads((self.records / "signed-review-validation-sha256-current.json").read_text())
        self.assertIs(validation["validated"], True)
        self.assertEqual((validation["run_id"], validation["report_uri"]), ("run-1", REPORT))
        signed = (launch / "operator/signed-review.yaml").read_bytes()
        self.assertEqual((self.records / "signed-review.yaml").read_bytes(), signed)
        self.assertEqual(json.loads((launch / "signed-review-validation.json").read_text()), validation)
        self.assertTrue((launch / "operator/alert-confirmation.txt").is_file())
        self.assertFalse(self.operator.exists())
        self.assertIn((launch / "stop.txt").read_text(), output)
        # One ledger query before the stop and the same one after the review, for the signed run.
        [query, again] = (self.root / "bq.log").read_text().splitlines()
        for part in ("--parameter=run_id::run-1", "--parameter=started_at:TIMESTAMP:2026-08-27T10:00:00Z",
                     "AND event_ts >= TIMESTAMP(@started_at) QUALIFY"):
            self.assertIn(part, query)
        self.assertEqual(again, query)

    def test_the_filled_templates_are_accepted(self):
        fill = {"<published-run-id>": "run-1", "<digest-pinned-image-reference>": IMAGE,
                "gs://<report-bucket>/reports/<deployment>/<run-id>.md": REPORT,
                "parity-<account>-<YYYY-MM-DD>-p80-<16 hex digits>": PARITY,
                "<preflight-operator-identity>": REVIEWER, "<YYYY-MM-DDTHH:MM:SSZ>": "@now",
                "<failed-execution-the-stop-names>": "drill-1"}
        review, confirmation = ((root / "deploy" / name).read_text()
                                for name in ("review-template.yaml", "alert-confirmation-template.txt"))
        for placeholder, value in fill.items():
            review, confirmation = review.replace(placeholder, value), confirmation.replace(placeholder, value)
        self.assertNotIn("<", review + confirmation, "a template has a placeholder this case does not fill")
        process = self.start()
        self.until(process, "alert-confirmation.txt until")
        self.answer(review.replace("@now", utc()), confirmation)
        status, output = self.finish(process)
        self.assertEqual(status, 0, output)

    def test_a_refused_file_ends_the_launch_with_nothing_recorded(self):
        for name, files, message in (
            ("another run", {"review": self.review(run_id="rebuild-70", reviewed_at="2099-01-01T00:00:00Z")},
             "signed review run_id mismatch: expected 'run-1', got 'rebuild-70'"),
            ("an extra key", {"review": self.review() + "notes: x\n"}, "unexpected fields: notes"),
            ("before the stop", {"review": self.review(reviewed_at="2026-08-27T10:05:00Z")},
             "is before this launch showed its stop"),
            ("another drill", {"confirmation": self.confirmation("drill-0")},
             "says failed_execution_id=drill-0, and this launch needs failed_execution_id=drill-1"),
            ("a missing line", {"confirmation": self.confirmation().replace("PMAX_ALERT_CONFIRMED=1\n", "")},
             "must hold exactly the three lines"),
        ):
            with self.subTest(name):
                launch = name.replace(" ", "-")
                status, output = self.answered(launch, **files)
                self.assertNotEqual(status, 0, output)
                self.assertIn(message, output)
                self.refused(output)
                self.assertTrue((self.launches / launch / "operator/signed-review.yaml").is_file())

    def test_a_file_changed_after_the_wait_read_it_is_refused(self):
        for name, label in (("signed-review.yaml", "the signed review"),
                            ("alert-confirmation.txt", "the alert confirmation")):
            with self.subTest(name):
                status, output = self.answered(name, CASE_APPEND=name)
                self.assertNotEqual(status, 0, output)
                self.assertRegex(output, f"{label} \\S+ holds other bytes than this launch read before")
                self.refused(output, name)

    def test_code_changed_during_the_wait_ends_the_launch_before_a_file_is_judged(self):
        process = self.start()
        self.until(process, "alert-confirmation.txt until")
        (self.root / "code-changed").touch()
        self.answer(self.review(run_id="run-old"))
        status, output = self.finish(process)
        self.assertNotEqual(status, 0, output)
        self.assertIn("85-review stopped: other code", output)
        self.assertNotIn("mismatch", output)
        self.refused(output)

    def test_the_stop_tells_what_an_earlier_launch_and_phase_68_changed(self):
        self.record("retention-sha256-current.json", {"original_inventory": [
            {"table": "p.d.t", "original_option": None, "after_option": 91,
             "rollback_deadline": "2099-08-28T10:00:00.5+00:00"}]})
        status, output = self.answered()
        self.assertEqual(status, 0, output)
        self.assertIn("p.d.t: from forever to 91 days. The rows that deleted at once can be read back until "
                      "2099-08-28T10:00:00Z.", output)
        self.assertNotIn("phase 68", output)
        status, output = self.answered("incremental", STORAGE="incremental",
                                       CASE_PREVIEW=PREVIEW.replace("91", "never"))
        self.assertEqual(status, 0, output)
        self.assertIn("phase 68 of this launch already cleared any expiry", output)
        self.assertNotIn("p.d.t", output)

    def test_a_signed_run_whose_ledger_row_changed_during_the_wait_is_refused(self):
        process = self.start()
        self.until(process, "alert-confirmation.txt until")
        (self.root / "ledger.json").write_text(json.dumps([{**self.ledger[0], "status": "FAILED"}]))
        self.answer()
        status, output = self.finish(process)
        self.assertNotEqual(status, 0, output)
        self.assertIn("recorded ledger status mismatch: expected 'SUCCESS', got 'FAILED'", output)
        self.refused(output)

    def test_a_launch_after_one_that_took_a_review_asks_for_a_new_one(self):
        """What phase 89 or 95 refuses after the review costs that review: the next stop is newer."""
        process = self.start("first")
        self.until(process, "alert-confirmation.txt until")
        review = self.review()
        self.answer(review)
        status, output = self.finish(process)
        self.assertEqual(status, 0, output)
        time.sleep(1.1)
        (self.records / "signed-review-validation-sha256-current.json").unlink()
        status, output = self.answered("second", review=review)
        self.assertNotEqual(status, 0, output)
        self.assertIn("is before this launch showed its stop", output)
        self.refused(output)

    def test_without_an_answer_the_launch_ends_and_names_the_missing_files(self):
        # A limit of 0 minutes ends the wait at once; phase 00 takes 1 to 1440.
        status, output = self.finish(self.start(PMAX_OPERATOR_WAIT_MINUTES=0))
        self.assertNotEqual(status, 0, output)
        for name in ("signed-review.yaml", "alert-confirmation.txt"):
            self.assertRegex(output, rf"deadline \S+Z reached waiting for stable file \S+/operator/{name}")
        self.refused(output)
        self.assertTrue((self.launches / "one/operator").is_dir())

    def test_the_wait_ends_at_the_limit_of_the_launch_or_of_its_day(self):
        tomorrow = datetime.now(timezone.utc) + timedelta(days=1)
        for minutes, limit in ((5, None), ("", None), (10000, f"{tomorrow:%Y-%m-%d}T23:55:00Z")):
            with self.subTest(minutes):
                process = self.start(f"limit-{minutes}", PMAX_OPERATOR_WAIT_MINUTES=minutes)
                shown = self.until(process, "alert-confirmation.txt until")
                self.answer()
                status, rest = self.finish(process)
                self.assertEqual(status, 0, shown + rest)
                [at] = re.findall(r"^STOP  shown at (\S+)$", shown, re.M)
                wanted = limit or utc(datetime.fromisoformat(at) + timedelta(minutes=minutes or 240))
                self.assertIn(f"This launch waits until {wanted}.", shown)
                self.assertIn(f"signed-review.yaml until {wanted}\n", shown)

    def test_a_stop_after_the_end_of_the_day_is_not_shown(self):
        yesterday = (datetime.now(timezone.utc) - timedelta(days=1)).date().isoformat()
        status, output = self.finish(self.start(LAUNCH_DAY=yesterday))
        self.assertNotEqual(status, 0, output)
        self.assertIn(f"this launch reached its stop after 23:55 UTC of {yesterday}", output)
        self.assertIn("no approval was asked for and no signature was used", output)
        self.assertNotIn("STOP  shown", output)
        self.assertFalse(self.operator.exists())

    def test_a_proof_only_launch_shows_its_stop_and_ends(self):
        for confirmed in ("89-retention", "95-resume", ""):
            with self.subTest(confirmed):
                status, output = self.finish(self.start(f"proof-{confirmed}", PMAX_CONFIRMED_PHASES=confirmed))
                self.assertNotEqual(status, 0, output)
                self.assertIn("THIS LAUNCH ENDS HERE", output)
                self.assertIn("a proof-only launch ends at its stop", output)
                self.assertNotIn("WAIT ", output)
                self.refused(output)

    def test_an_incremental_preview_with_a_change_ends_before_the_stop(self):
        change = "t: 60.0 -> None\nALTER TABLE `t` SET OPTIONS (partition_expiration_days = NULL);\n" + PREVIEW
        status, output = self.finish(self.start(STORAGE="incremental", CASE_PREVIEW=change))
        self.assertNotEqual(status, 0, output)
        self.assertIn("incremental retention must be all NULL after phase 68", output)
        self.assertIn("no approval was asked for and no signature was used", output)
        self.assertNotIn("STOP  shown", output)

    def test_a_record_of_phase_75_or_80_replaced_after_it_ends_before_the_stop(self):
        for name in ("PUBLISHED_RUN_RECORD_SHA256", "PARITY_RECORD_SHA256"):
            with self.subTest(name):
                status, output = self.finish(self.start(name, **{name: "c" * 64}))
                self.assertNotEqual(status, 0, output)
                self.assertIn("holds other bytes than this launch read before", output)
                self.assertNotIn("STOP  shown", output)

    def test_a_run_whose_ledger_row_does_not_match_ends_the_launch_before_its_stop(self):
        self.ledger = [{**self.ledger[0], "status": "FAILED"}]
        status, output = self.finish(self.start())
        self.assertNotEqual(status, 0, output)
        self.assertIn("recorded ledger status mismatch: expected 'SUCCESS', got 'FAILED'", output)
        self.assertIn("no approval was asked for and no signature was used", output)
        self.assertNotIn("STOP  shown", output)

    def test_an_expired_login_keeps_the_launch_waiting(self):
        (self.root / "login-expired").touch()
        process = self.start()
        self.until(process, "alert-confirmation.txt until")
        self.answer()
        self.until(process, "login expired")
        (self.root / "login-expired").unlink()
        status, output = self.finish(process)
        self.assertEqual(status, 0, output)

    def test_a_launch_ended_in_its_wait_takes_the_operator_folder_with_it(self):
        process = self.start()
        self.until(process, "alert-confirmation.txt until")
        (self.operator / "signed-review.yaml").write_text(self.review())
        process.terminate()
        status, output = self.finish(process)
        self.assertNotEqual(status, 0, output)
        self.refused(output)
        self.assertTrue((self.launches / "one/operator/signed-review.yaml").is_file())

    def terminal(self, launch, answers):
        """Phase 85 on a terminal; ANSWERS gives each prompt its line, as a callable."""
        master, slave = pty.openpty()
        process = self.start(launch, stdin=slave, stdout=slave, PMAX_CONFIRMED_PHASES="89-retention")
        os.close(slave)
        captured, asked, deadline = b"", 0, time.monotonic() + 90
        while True:
            self.assertLess(time.monotonic(), deadline, captured.decode())
            ready, _, _ = select.select([master], [], [], 0.25)
            if ready:
                # Linux raises EIO once the child closed the terminal, macOS reads nothing.
                try:
                    chunk = os.read(master, 4096)
                except OSError as exc:
                    if exc.errno != errno.EIO:
                        raise
                    chunk = b""
                if not chunk:
                    break
                captured += chunk
            elif process.poll() is not None:
                break
            while captured.count(PROMPT) > asked:
                os.write(master, (answers[asked]() + "\n").encode())
                asked += 1
        os.close(master)
        return process.wait(timeout=30), captured.decode(), asked

    def write(self, name, text):
        path = self.root / name
        path.write_text(text)
        return str(path)

    def test_a_terminal_asks_again_and_takes_a_file_written_at_the_prompt(self):
        status, output, asked = self.terminal("one", [
            lambda: self.write("wrong.yaml", self.review(run_id="run-old")), lambda: str(self.root / "missing.yaml"),
            lambda: self.write("right.yaml", self.review())])
        self.assertEqual((status, asked), (0, 3), output)
        self.assertIn("signed review run_id mismatch", output)
        self.assertIn("signed review path is not a file", output)
        # The confirmation is the prompt of phase 95, and no operator folder is made.
        self.assertIn("phase 85 done: alert unset silent unset", output)
        self.assertFalse(self.operator.exists())
        self.assertTrue((self.records / "signed-review-validation-sha256-current.json").is_file())
        self.assertEqual((self.launches / "one/signed-review.yaml").read_bytes(),
                         (self.root / "right.yaml").read_bytes())
        self.assertEqual(len((self.root / "bq.log").read_text().splitlines()), 2, "a refused attempt read the ledger")

    def test_a_terminal_gives_three_attempts_and_an_empty_line_ends_it(self):
        status, output, asked = self.terminal(
            "three", [lambda: self.write("wrong.yaml", self.review(run_id="run-old"))] * 3)
        self.assertEqual(asked, 3, output)
        self.assertNotEqual(status, 0, output)
        self.assertIn("signed review YAML validation failed after 3 attempts", output)
        self.refused(output)
        status, output, asked = self.terminal("empty", [lambda: ""])
        self.assertEqual(asked, 1, output)
        self.assertNotEqual(status, 0, output)
        self.assertIn("operator aborted signed review", output)
        self.refused(output)

    def test_an_answer_on_a_terminal_after_the_day_or_on_other_code_is_refused(self):
        for change, message in (("day-over", "85-review stopped: it is past 23:55 UTC of"),
                                ("code-changed", "85-review stopped: other code")):
            with self.subTest(change):
                def late():
                    (self.root / change).touch()
                    return self.write("right.yaml", self.review())
                status, output, asked = self.terminal(change, [late])
                (self.root / change).unlink()
                self.assertEqual(asked, 1, output)
                self.assertNotEqual(status, 0, output)
                self.assertIn(message, output)
                self.refused(output)

    def test_a_plan_names_what_the_stop_needs_and_asks_nothing(self):
        status, output = self.finish(self.start(plan=1))
        self.assertEqual(status, 0, output)
        for field in ("run_id", "image_digest", "report_uri", "parity_run_id", "reviewer", "reviewed_at", "decision"):
            self.assertIn(f"review expected {field}: ", output)
        for line in ("review expected run_id: <published-run-id>", f"PLAN  wait for {self.operator}/signed-review.yaml",
                     f"PLAN  wait for {self.operator}/alert-confirmation.txt", "FROM"):
            self.assertIn(line, output)
        self.assertFalse((self.root / "bq.log").exists(), "the plan queried the ledger")
        self.assertFalse(self.launches.exists() or self.operator.exists())


unittest.main(argv=["test_deploy_review", *sys.argv[2:]], verbosity=1)
PY
echo "PASS: deploy review contracts"
