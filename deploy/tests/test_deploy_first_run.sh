#!/usr/bin/env bash
# Phase-70 and phase-75 execution contract tests.
set -euo pipefail

# No argument runs the baseline suite and the bash checks. --shard is how
# deploy/tests/parallel_cases.py starts a child: it runs only the named cases
# of the baseline suite and writes what ran to RESULT.
usage() {
  echo "usage: test_deploy_first_run.sh [--shard baseline RESULT CASE...]" >&2
  exit 2
}
shard_suite=""
case "${1-}" in
  "") [[ $# -eq 0 ]] || usage ;;
  --shard)
    [[ $# -ge 4 && "$2" == baseline && -n "$3" ]] || usage
    shard_suite="$2"
    export PMAX_TEST_SHARD_RESULT="$3" PMAX_TEST_WORKERS=1
    shift 3
    export PMAX_TEST_BASELINE_CASES="$*" PMAX_TEST_BASELINE_DIGEST_ONLY=1
    ;;
  *) usage ;;
esac
[[ -n "$shard_suite" ]] || unset PMAX_TEST_SHARD_RESULT

# shellcheck source=lib.sh
# shellcheck disable=SC1091
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

start_suite_ledger test_deploy_first_run.sh

# Durable phase-25 baselines and phase-50 continuation, using real phase bodies.
# ROOT is exported by the sourced harness library.
# shellcheck disable=SC2153
uv run python - "$ROOT" "$PHASES" "$DEPLOY" <<'PYBASELINE'
from datetime import datetime, timedelta, timezone
import ast
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

source_root, phases, deploy = map(Path, sys.argv[1:])
source = deploy.read_text()
helper_names = ("die", "print_command", "run_cmd", "capture_cmd", "resource_exists", "_ladder_continuation",
                "image_record_key", "ladder_image_ref",
                "prepare_ladder_continuation", "resolve_ladder_image", "record_observation_baseline",
                "bind_ladder_image", "load_ladder_observation_state", "detect_first_deploy_continuation",
                "record_active_observation", "validate_ladder_image_reuse", "record_resume_completion",
                "record_ladder_build", "check_ladder_build", "ladder_reuse_image", "check_ladder_sources",
                "read_ladder_sources",
                "ladder_chain_member", "mark_ladder_deploy", "check_ladder_resume", "mark_ladder_resume",
                "reconcile_ladder_marks", "record_finished_rollback")
helpers = "\n".join(match[0] for name in helper_names
                    if (match := re.search(r"^" + name + r"\(\) \{\n.*?^\}", source, re.M | re.S)))
image_base = "europe-west1-docker.pkg.dev/test-pmax-project/pmax-pack/pmax-pack"
# The build inputs as the driver defines them, which a build record of an
# upgrade names; read from the driver, never retyped.
build_inputs = [*ast.literal_eval(found[1])] if (
    found := re.search(r"^BUILD_INPUTS = (\(.*?\))$", source, re.M | re.S)) else None
real_git = shutil.which("git")


def sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def whole_completion(image, generation, commit="a" * 40):
    """The completion record phase 95 writes for the resume of IMAGE in
    GENERATION on a first install, whose next anchor candidate is IMAGE built
    from COMMIT."""
    return {"image_digest": image, "generation": generation, "resumed": True,
            "resumed_at": "2026-08-20T09:01:00+00:00",
            "alert_proof_record": f"/records/alert-proof-{image.rsplit('@', 1)[1].replace(':', '-')}.json",
            "alert_confirmed_at": "2026-08-20T09:00:00Z",
            "next_anchor_candidate": {"anchor_digest": image, "anchor_source_commit": commit}}


# What phases 90 and 95 leave for the resume of this launch's image: phase
# 90's alert proof of its generation and, on an upgrade, phase 95's
# observation gate against the continuation's first-pass baseline, with the
# variables the two phases export, the sha256 of each file among them.
RESUME_EVIDENCE_FIXTURE = r'''
resume_evidence_fixture() {
  local records="$ROOT/deployments/$PROJECT" key origin
  key="$(image_record_key "$IMAGE_REF")"
  origin="$(python3 - "$records" "$IMAGE_REF" "$key" <<'PYRESUMEEVIDENCE'
import json
from pathlib import Path
import sys
records, image, key = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
state = json.loads((records / "ladder-continuation.json").read_text())
(records / f"alert-proof-{key}.json").write_text(json.dumps({"image_digest": image,
                                                           "generation": state["generation"]}))
if state["upgrade"]:
    reading = {"row_count": "10", "observed_days": "2", "latest_observed_day": "2026-08-19"}
    (records / f"observation-gate-{key}.json").write_text(json.dumps({
        "image_digest": image, "baseline_path": str(records / state["baselines"]["1"]),
        "active_path": str(records / "observation-before.json"), "before": reading, "active": reading,
        "after": reading, "no_regression": True}))
print("upgrade" if state["upgrade"] else "first")
PYRESUMEEVIDENCE
)" || return 1
  ALERT_PROOF_RECORD="$records/alert-proof-$key.json"
  ALERT_CONFIRMED_AT=2026-08-20T09:00:00Z
  ALERT_PROOF_SHA256="$(sha256_of "$ALERT_PROOF_RECORD")"
  OBSERVATION_GATE_RECORD=""
  OBSERVATION_GATE_SHA256=""
  if [[ "$origin" == upgrade ]]; then
    OBSERVATION_GATE_RECORD="$records/observation-gate-$key.json"
    OBSERVATION_GATE_SHA256="$(sha256_of "$OBSERVATION_GATE_RECORD")"
  fi
  export ALERT_PROOF_RECORD ALERT_CONFIRMED_AT OBSERVATION_GATE_RECORD ALERT_PROOF_SHA256 OBSERVATION_GATE_SHA256
}

sha256_of() {
  python3 -c 'import hashlib, sys; print(hashlib.sha256(open(sys.argv[1], "rb").read()).hexdigest())' "$1"
}
'''


class BaselineDigestContracts(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="u11-baseline-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.records = self.root / "deployments/test-pmax-project"
        self.records.mkdir(parents=True)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.log = self.root / "calls.log"
        self.log.touch()
        self.helpers = self.root / "helpers.sh"
        self.helpers.write_text(helpers + "\nassert_ladder_idle() { :; }\ncapture_retention_operator() { :; }\n"
                                + RESUME_EVIDENCE_FIXTURE)
        self.config = self.root / "config.yaml"
        self.config.write_text("fixture: first-run\n")
        self.env = {**os.environ, "ROOT": str(self.root), "PROJECT": "test-pmax-project",
                    "REGION": "europe-west1", "PLAN": "0", "UPGRADE": "1",
                    "DATASET_RAW": "pmax_raw", "DATASET_MARTS": "pmax_marts",
                    "PMAX_MIGRATION_REVIEWED": "1", "PMAX_IMAGE_REF": "",
                    "PMAX_SIGNED_REVIEW": "", "PMAX_FORCE_BUILD": "0", "PMAX_ENV": "prod",
                    "CONFIG_URI": "gs://test-config-bucket/config.yaml", "REPORT_BUCKET": "test-report-bucket",
                    "RUNTIME_SA": "runtime@example.test", "BUILD_SA": "build@example.test",
                    "SECRET_NAME": "test-secret", "SECRET_VERSION": "1",
                    "FAKE_CALL_LOG": str(self.log), "FAKE_ROWS": "10",
                    "FAKE_EXECUTIONS_DIR": str(self.root / "fake-executions"), "FAKE_BUILD_DIGEST": "built",
                    "FAKE_SOURCE_COMMIT": "a" * 40, "FAKE_PRODUCT_TREE": "d" * 40,
                    "CONFIG_LOCAL": str(self.config), "WORK_DIR": str(self.root),
                    "OAUTH_STATUS": "production", "OPERATOR_IDENTITY": "operator@example.test",
                    "DATASET_OPS": "pmax_ops", "DATASET_REPORTING": "pmax_reporting",
                    "STORAGE": "window", "START_DATE": "2026-06-01", "REPORTING_WINDOW_DAYS": "90",
                    "PMAX_RUN_DAY": "2026-08-20",
                    "RUN_DAY": "2026-08-20", "PINNED_CREDENTIAL_FINGERPRINT": "abc123def456",
                    "PMAX_EXECUTION_MAX_POLLS": "1", "PMAX_EXECUTION_POLL_SECONDS": "0",
                    "PMAX_ALERT_CONFIRMED": "1", "PMAX_SKIPPED_ALERT_SILENT": "1",
                    "REVIEW_RECORDED": "1", "ALERT_PROVEN": "1",
                    # The Job and the Scheduler as the deploy and the resume leave them.
                    "FAKE_JOB_IMAGE_FILE": str(self.root / "fake-job-image"),
                    "FAKE_SCHEDULER_FILE": str(self.root / "fake-scheduler-state"),
                    "PATH": str(self.bin) + os.pathsep + os.environ["PATH"]}
        self.shim("git", '''[[ "$1" == -C ]] || exit 97
# The state of the build inputs: the entries of FAKE_GIT_STATUS_FILE, one a
# line, or none. Only the driver's exact read is answered.
if [[ "$3" == status ]]; then
  [[ "${*:3:6}" == "status --porcelain=v1 -z --untracked-files=all --ignored=matching --no-renames" && "$9" == -- ]] || exit 97
  [[ -z "${FAKE_GIT_LOG:-}" ]] || printf 'git status\\n' >>"$FAKE_GIT_LOG"
  [[ ! -s "${FAKE_GIT_STATUS_FILE:-}" ]] || tr '\\n' '\\0' <"$FAKE_GIT_STATUS_FILE"
  exit 0
fi
[[ "$3" == rev-parse && "$#" == 4 ]] || exit 97
case "$4" in
  HEAD) printf '%s\\n' "$FAKE_SOURCE_COMMIT" ;;
  HEAD:./) printf '%s\\n' "$FAKE_PRODUCT_TREE" ;;
  *) exit 97 ;;
esac''')
        self.shim("gcloud", '''printf 'gcloud %s\\n' "$*" >>"$FAKE_CALL_LOG"
# The image the Job runs: the last deploy's, or the image from before the upgrade.
job_image="europe-west1-docker.pkg.dev/test-pmax-project/pmax-pack/pmax-pack@sha256:previous"
[[ ! -s "$FAKE_JOB_IMAGE_FILE" ]] || job_image="$(<"$FAKE_JOB_IMAGE_FILE")"
case "$*" in
  "run jobs deploy "*" --clear-volumes "*)
    # The fixture job already mounts /secrets: clearing volumes needs the mounts cleared too.
    [[ " $* " == *" --clear-volume-mounts "* ]] || {
      echo "Cannot update mount [/secrets] because its mounted volume is of a different source type" >&2; exit 1; }
    # FAKE_DEPLOY=failed: refused, the Job unchanged. lost: the Job changed
    # and the answer never came back. other: the Job answers on another image.
    [[ "${FAKE_DEPLOY:-}" != failed ]] || { echo "ERROR: (gcloud.run.jobs.deploy) injected failure" >&2; exit 1; }
    for argument in "$@"; do
      [[ "$argument" != --image=* ]] || printf '%s\\n' "${argument#--image=}" >"$FAKE_JOB_IMAGE_FILE"
    done
    [[ "${FAKE_DEPLOY:-}" != other ]] || printf '%s@sha256:other\\n' "${job_image%@*}" >"$FAKE_JOB_IMAGE_FILE"
    [[ "${FAKE_DEPLOY:-}" != lost ]] || { echo "ERROR: (gcloud.run.jobs.deploy) connection reset" >&2; exit 1; } ;;
  "scheduler jobs pause "*) printf '%s\\n' PAUSED >"$FAKE_SCHEDULER_FILE" ;;
  "scheduler jobs resume "*)
    [[ "${FAKE_RESUME:-}" != failed ]] || { echo "ERROR: (gcloud.scheduler.jobs.resume) injected failure" >&2; exit 1; }
    printf '%s\\n' ENABLED >"$FAKE_SCHEDULER_FILE" ;;
  "artifacts repositories describe "*|"run jobs deploy "*|"storage cp "*) ;;
  "storage objects describe "*) printf '%s\\n' '{"generation":"1"}' ;;
  "storage cat "*) cat "$CONFIG_LOCAL" ;;
  "scheduler jobs describe "*)
    [[ "${FAKE_SCHEDULER_READ:-}" != fail ]] || { echo "ERROR: (gcloud.scheduler.jobs.describe) unavailable" >&2; exit 1; }
    if [[ -s "$FAKE_SCHEDULER_FILE" ]]; then cat "$FAKE_SCHEDULER_FILE"; else printf '%s\\n' PAUSED; fi ;;
  "scheduler jobs update http "*) ;;
  # value(name,enabled) answers as gcloud prints it: the name, a tab, True.
  "monitoring policies list "*"value(name,enabled)"*) printf 'projects/test-pmax-project/alertPolicies/1\\tTrue\\n' ;;
  "monitoring policies list "*) printf '%s\\n' projects/test-pmax-project/alertPolicies/1 ;;
  "run jobs execute "*)
    printf '%s\\n' first-execution
    # The execution the Job runs: its image, the arguments and env overrides
    # given here (FAKE_EXECUTION_IMAGE stands in for another image).
    mkdir -p "$FAKE_EXECUTIONS_DIR"
    python3 - "$FAKE_EXECUTIONS_DIR/first-execution.json" "${FAKE_EXECUTION_IMAGE:-$job_image}" "$@" <<'PYEXECUTION'
import json, sys
path, image, *args = sys.argv[1:]
arguments = next((a.split("=", 1)[1].split(",") for a in args if a.startswith("--args=")), [])
env = [dict(zip(("name", "value"), pair.split("=", 1))) for a in args if a.startswith("--update-env-vars=")
       for pair in a.split("=", 1)[1].split(",") if pair]
json.dump({"spec": {"template": {"spec": {"containers": [{"image": image, "args": arguments, "env": env}]}}}},
          open(path, "w"))
PYEXECUTION
    ;;
  "run jobs executions describe "*" --format=json "*)
    [[ -f "$FAKE_EXECUTIONS_DIR/$5.json" ]] || { echo "ERROR: NOT_FOUND: $5" >&2; exit 1; }
    cat "$FAKE_EXECUTIONS_DIR/$5.json" ;;
  "run jobs executions describe "*) printf '2026-08-20T08:04:00Z\\t1\\t0\\n' ;;
  "run jobs describe "*" --format=json "*)
    printf '{"metadata":{"name":"pmax-pack-daily"},"spec":{"template":{"spec":{"template":{"spec":{"volumes":[{"name":"vol-1","%s":{"secretName":"%s","items":[{"key":"%s","path":"google-ads.yaml"}]}}],"containers":[{"image":"%s","volumeMounts":[{"name":"vol-1","mountPath":"/secrets"}]}]}}}}}}\\n' \\
      "secret" "$SECRET_NAME" "$SECRET_VERSION" "$job_image" ;;
  # The image read: the image from before the upgrade, unless a case asks for
  # the Job as the deploy left it.
  "run jobs describe "*)
    if [[ "${FAKE_JOB_FOLLOWS_DEPLOY:-0}" == 1 ]]; then printf '%s\\n' "$job_image"
    else printf '%s\\n' "europe-west1-docker.pkg.dev/test-pmax-project/pmax-pack/pmax-pack@sha256:previous"; fi ;;
  "artifacts docker images describe "*)
    case "$5" in *@sha256:*) printf '%s\\n' "${5##*@}" ;; *) printf 'sha256:%s\\n' "$FAKE_BUILD_DIGEST" ;; esac ;;
  # FAKE_BUILD_EDITS: a file the build changes while it uploads.
  "builds submit "*) [[ -z "${FAKE_BUILD_EDITS:-}" ]] || printf '# changed during the build\\n' >>"$FAKE_BUILD_EDITS" ;;
  "auth configure-docker "*) ;;
  *) echo "unknown gcloud leaf: $*" >&2; exit 97 ;;
esac''')
        self.shim("bq", '''printf 'bq %s\\n' "$*" >>"$FAKE_CALL_LOG"
# Global flags first, then the subcommand.
[[ "$1" == --headless=true && "$2" == --project_id=* && "$3" == --location=* && "$4" == --format=json && "$5" == query ]] || exit 97
if [[ "$*" == *"WITH latest AS"* ]]; then
  [[ "${FAKE_EVIDENCE_FAILURE:-0}" != 1 ]] || { echo "temporary evidence read failure" >&2; exit 65; }
  if [[ -n "${FAKE_RUN_SEQUENCE:-}" ]]; then
    count=0
    [[ ! -f "$FAKE_RUN_SEQUENCE.count" ]] || count="$(<"$FAKE_RUN_SEQUENCE.count")"
    count=$((count + 1))
    printf '%s\\n' "$count" >"$FAKE_RUN_SEQUENCE.count"
    answer="$(sed -n "${count}p" "$FAKE_RUN_SEQUENCE")"
  else
    answer="$FAKE_RUN_EVIDENCE"
  fi
  # The ledger since the execution started, read by the run tag (lib.sh).
  uv run python "$FAKE_LEDGER_READ" "$answer" "$@"
  exit 0
fi
printf '[{"row_count":"%s","observed_days":"2","latest_observed_day":"2026-08-20"}]\\n' "$FAKE_ROWS"''')
        self.shim("docker", '''printf 'docker %s\\n' "$*" >>"$FAKE_CALL_LOG"
case "$*" in
  "buildx build "*) ;;
  "buildx imagetools inspect "*) printf '%s\\n' '{"manifest":{"platform":{"os":"linux","architecture":"amd64"}}}' ;;
  *) exit 97 ;;
esac''')

    def shim(self, name, body):
        path = self.bin / name
        path.write_text("#!/usr/bin/env bash\nset -euo pipefail\n" + body + "\n")
        path.chmod(0o700)

    def run_phases(self, *names, extra="", before="", **env):
        body = 'set -euo pipefail; umask 077; source "$1"; shift; ' + before + ' for phase in "$@"; do source "$phase"; done; ' + extra
        return subprocess.run(["bash", "-c", body, "bash", str(self.helpers),
                               *(str(phases / name) for name in names)],
                              env={**self.env, **env}, cwd=source_root,
                              capture_output=True, text=True)

    def successful(self, result):
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def baseline(self, digest="built", number=1):
        state = json.loads((self.records / "ladder-continuation.json").read_text())
        return self.records / f"observation-before-sha256-{digest}-{state['generation']}-pass{number}.json"

    def built_here(self, digest="built", tree="d" * 40):
        """The build record phase 50 writes after its own build of DIGEST
        from the product tree TREE."""
        image = image_base + "@sha256:" + digest
        (self.records / f"image-build-sha256-{digest}.json").write_text(json.dumps({
            "image": image, "product_tree": tree, "repository_head_commit": "a" * 40,
            "built_at": "2026-08-20T07:00:00+00:00", "clean_inputs": build_inputs}))
        return image

    def run_evidence(self, number=1, mode="run"):
        # {tag}: the run of the execution phase 70 asks about (lib.sh,
        # fake_ledger_read.py), named as the job names it: the command, the run
        # day, the start stamp (NUMBER tells the runs apart) and the tag.
        return json.dumps([{
            "run_id": f"{mode}-2026-08-20-20260820-{80000000000 + number:012d}-{{tag}}", "status": "SUCCESS",
            "credential_fingerprint": "abc123def456",
            "pending_after": "0", "report_uri": "gs://test-report-bucket/reports/first-run.md",
            "image_digest": image_base + "@sha256:built", "mode": mode,
            "started_at": "2026-08-20T08:00:00Z", "finished_at": "2026-08-20T08:04:00Z",
        }])

    def test_completed_upgrade_reuses_same_image_with_new_generation_and_resume_baseline(self):
        requested = self.built_here()
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh",
                                       extra="resume_evidence_fixture; record_resume_completion", PMAX_IMAGE_REF=requested))
        first_generation = json.loads((self.records / "ladder-continuation.json").read_text())
        original = self.records / first_generation["baselines"]["1"]
        original_bytes = original.read_bytes()
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh",
                                       PMAX_IMAGE_REF=requested, FAKE_ROWS="20"))
        current = self.baseline()
        current_bytes = current.read_bytes()
        state = json.loads((self.records / "ladder-continuation.json").read_text())
        self.assertNotEqual(state["generation"], first_generation["generation"])
        self.assertNotEqual(current, original)
        self.assertEqual(original.read_bytes(), original_bytes)
        # Phase 95 beside stand-ins of the ladder's idle check and the release's
        # step before the resume, which the plan harness proves on their own:
        # this case is the observation gate and the order of the steps.
        resume = self.root / "phase95"
        resume.mkdir()
        shutil.copy2(phases / "95-resume.sh", resume / "95-resume.sh")
        (resume / "release-proof.sh").write_text(
            'release_proof_before_resume() { printf "gcloud release proof step\\n" >>"$FAKE_CALL_LOG"; }\n')
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh",
                                       PMAX_IMAGE_REF=requested, PMAX_SIGNED_REVIEW="signed", FAKE_ROWS="22",
                                       extra='validate_alert_proof() { :; }; '
                                             'assert_ladder_idle() { printf "gcloud idle check %s\\n" "$1" >>"$FAKE_CALL_LOG"; }; '
                                             'resume_evidence_fixture; source "$PHASE95"',
                                       PHASE95=str(resume / "95-resume.sh")))
        gate = json.loads((self.records / "observation-gate-sha256-built.json").read_text())
        self.assertEqual(gate["baseline_path"], str(current))
        self.assertEqual(gate["before"]["row_count"], "20")
        self.assertEqual(gate["after"]["row_count"], "22")
        self.assertEqual(current.read_bytes(), current_bytes)
        self.assertEqual(original.read_bytes(), original_bytes)
        log = self.log.read_text()
        self.assertIn("scheduler jobs resume ", log)
        # No Scheduler write before the idle check and the release's step; the
        # retries are set right before the resume, never by phase 60.
        self.assertEqual(log.count("gcloud idle check 95-resume\n"), 1)
        self.assertLess(log.index("gcloud idle check 95-resume"), log.index("gcloud release proof step"))
        self.assertLess(log.index("gcloud release proof step"),
                        log.index("gcloud scheduler jobs update http pmax-pack-daily "))
        self.assertLess(log.index("gcloud scheduler jobs update http pmax-pack-daily "),
                        log.index("gcloud scheduler jobs resume "))
        self.assertIn(" --max-doublings=5 ", log)

    def test_first_deploy_interrupted_after_config_resumes_initial_run_and_keeps_evidence(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", "65-config.sh", UPGRADE="0"))
        self.assertTrue((self.records / "deployment.yaml").exists())
        self.log.write_text("")
        resumed = self.run_phases("25-dry-run.sh", "50-build-deploy.sh", "65-config.sh", "68-migration.sh", "70-first-run.sh",
                                  UPGRADE="1", FAKE_RUN_EVIDENCE=self.run_evidence(), FAKE_JOB_FOLLOWS_DEPLOY="1",
                                  before="resolve_ladder_image; detect_first_deploy_continuation;")
        self.assertNotIn("ALTER TABLE", self.log.read_text())
        self.assertNotIn("DROP VIEW", self.log.read_text())
        self.successful(resumed)
        self.assertIn("first deploy: phase 68 has no existing schema to migrate", resumed.stdout)
        self.assertIn("--args=run ", self.log.read_text())
        self.assertNotIn("--args=rebuild", self.log.read_text())
        evidence = self.records / "first-run-evidence-sha256-built.json"
        original = evidence.read_bytes()
        self.assertRegex(json.loads(original)["run_id"], r"^run-2026-08-20-20260820-080000000001-p70-[0-9a-f]{16}$")
        self.assertFalse((self.records / "upgrade-rebuild-evidence-sha256-built.json").exists())
        (self.records / "signed-review-validation-sha256-built.json").write_text(
            json.dumps({"validated": True, "run_id": json.loads(original)["run_id"]}))
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", "68-migration.sh", "70-first-run.sh",
                                       UPGRADE="1", PMAX_IMAGE_REF=image_base + "@sha256:built",
                                       FAKE_RUN_EVIDENCE=self.run_evidence(2), FAKE_JOB_FOLLOWS_DEPLOY="1",
                                       before="resolve_ladder_image; detect_first_deploy_continuation;"))
        self.assertEqual(evidence.read_bytes(), original)

    def test_incremental_first_deploy_continuation_drains_before_history(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", "65-config.sh", UPGRADE="0"))
        sequence = self.root / "incremental-evidence.jsonl"
        row = json.loads(self.run_evidence())[0]
        sequence.write_text("".join(json.dumps([value]) + "\n" for value in (
            {**row, "run_id": "run-2026-08-20-20260820-080000000003-{tag}", "pending_after": "2"},
            {**row, "run_id": "run-2026-08-20-20260820-080000000004-{tag}"},
            {**row, "run_id": "rebuild-2026-08-20-20260820-080000000005-{tag}", "mode": "rebuild",
             "publish_status": "SUCCESS"},
        )))
        self.log.write_text("")
        resumed = self.run_phases("25-dry-run.sh", "50-build-deploy.sh", "65-config.sh", "68-migration.sh", "70-first-run.sh",
                                  UPGRADE="1", STORAGE="incremental", FAKE_RUN_SEQUENCE=str(sequence),
                                  FAKE_JOB_FOLLOWS_DEPLOY="1",
                                  before="resolve_ladder_image; detect_first_deploy_continuation;")
        self.assertNotIn("ALTER TABLE", self.log.read_text())
        self.assertNotIn("DROP VIEW", self.log.read_text())
        self.successful(resumed)
        executions = [line for line in self.log.read_text().splitlines() if line.startswith("gcloud run jobs execute ")]
        self.assertEqual(len(executions), 3)
        self.assertTrue(all("--args=run " in line and "PMAX_LEASE_MODE=first_run" in line for line in executions[:2]))
        # The history rebuild starts at the nightly floor of 2026-08-20 (90 days
        # before), which is earlier than the configured start 2026-06-01.
        self.assertIn("--args=rebuild,--as-of,2026-08-20,--target-dataset,pmax_marts,--window-start,2026-05-22", executions[2])
        evidence = json.loads((self.records / "first-run-evidence-sha256-built.json").read_text())
        self.assertRegex(evidence["run_id"], r"^rebuild-2026-08-20-20260820-080000000005-p70-[0-9a-f]{16}$")
        self.assertEqual(evidence["mode"], "rebuild")
        self.assertFalse((self.records / "upgrade-rebuild-evidence-sha256-built.json").exists())

    def test_evidence_read_failure_retains_successful_execution_for_adoption(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", UPGRADE="0"))
        result = self.run_phases("70-first-run.sh", UPGRADE="0", IMAGE_REF=image_base + "@sha256:built",
                                 FAKE_RUN_EVIDENCE=self.run_evidence(), FAKE_EVIDENCE_FAILURE="1")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("temporary evidence read failure", result.stderr)
        execution = self.records / "first-run-execution-run-sha256-built.json"
        self.assertTrue(execution.exists(), "evidence failure removed the adoptable execution")
        self.log.write_text("")
        retry = self.run_phases("70-first-run.sh", UPGRADE="0", IMAGE_REF=image_base + "@sha256:built",
                                FAKE_RUN_EVIDENCE=self.run_evidence())
        self.successful(retry)
        self.assertIn("adopting in-flight execution first-execution", retry.stdout)
        self.assertNotIn("run jobs execute ", self.log.read_text())
        self.assertFalse(execution.exists())
        self.assertTrue((self.records / "first-run-evidence-sha256-built.json").exists())

    def test_phase70_takes_no_ledger_row_of_another_day_or_command(self):
        # An upgrade rebuilds the run day; the row the read finds by the tag
        # must be the run id the job makes of that execution.
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh"))
        built = image_base + "@sha256:built"
        for run_id, needle in (
                ("rebuild-2026-08-19-20260820-080000000001-{tag}", "is not a rebuild of 2026-08-20"),
                ("run-2026-08-20-20260820-080000000001-{tag}", "is not a rebuild of 2026-08-20"),
                ("hand-rebuild-2026-08-20-20260820-080000000001-{tag}", "is not a rebuild of 2026-08-20"),
                ("rebuild-2026-08-20-{tag}", "is not a rebuild of 2026-08-20")):
            with self.subTest(run_id=run_id):
                row = {**json.loads(self.run_evidence(mode="rebuild"))[0], "run_id": run_id,
                       "publish_status": "SUCCESS"}
                result = self.run_phases("70-first-run.sh", IMAGE_REF=built, FAKE_RUN_EVIDENCE=json.dumps([row]))
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle + " started by the execution tagged p70-", result.stderr)
                self.assertFalse((self.records / "upgrade-rebuild-evidence-sha256-built.json").exists())
        row = {**json.loads(self.run_evidence(mode="rebuild"))[0], "publish_status": "SUCCESS"}
        self.successful(self.run_phases("70-first-run.sh", IMAGE_REF=built, FAKE_RUN_EVIDENCE=json.dumps([row])))
        record = json.loads((self.records / "upgrade-rebuild-evidence-sha256-built.json").read_text())
        self.assertRegex(record["run_id"], r"^rebuild-2026-08-20-20260820-080000000001-p70-[0-9a-f]{16}$")

    def test_phase70_adopts_no_saved_execution_whose_tag_it_did_not_draw(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", UPGRADE="0"))
        built = image_base + "@sha256:built"
        execution = self.records / "first-run-execution-run-sha256-built.json"
        # The request this launch makes, so only the tag differs.
        self.assertNotEqual(self.run_phases("70-first-run.sh", UPGRADE="0", IMAGE_REF=built,
                                            FAKE_RUN_EVIDENCE=self.run_evidence(),
                                            FAKE_EVIDENCE_FAILURE="1").returncode, 0)
        saved = json.loads(execution.read_text())
        self.assertRegex(saved["run_tag"], r"^p70-[0-9a-f]{16}$")
        for tag in ("a", "p70-adopted", "x88-0123456789abcdef", "p70-0123456789ABCDEF", "p70-0123456789abcdef0"):
            with self.subTest(tag=tag):
                execution.write_text(json.dumps({**saved, "run_tag": tag}))
                self.log.write_text("")
                result = self.run_phases("70-first-run.sh", UPGRADE="0", IMAGE_REF=built,
                                         FAKE_RUN_EVIDENCE=self.run_evidence())
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("settling recorded execution first-execution before restarting an execution "
                              "without a run tag", result.stdout)
                self.assertNotIn("adopting in-flight execution", result.stdout)
                self.assertNotIn("bq ", self.log.read_text())
                self.assertFalse(execution.exists())
        # Its own tag: adopted and read by it.
        execution.write_text(json.dumps(saved))
        self.log.write_text("")
        result = self.run_phases("70-first-run.sh", UPGRADE="0", IMAGE_REF=built, FAKE_RUN_EVIDENCE=self.run_evidence())
        self.successful(result)
        self.assertIn("adopting in-flight execution first-execution", result.stdout)
        self.assertIn("--parameter=run_tag::" + saved["run_tag"], self.log.read_text())

    def saved_execution(self):
        """A first install's run execution that ended while its ledger read
        failed: its record stays for adoption."""
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", UPGRADE="0"))
        built = image_base + "@sha256:built"
        self.assertNotEqual(self.run_phases("70-first-run.sh", UPGRADE="0", IMAGE_REF=built,
                                            FAKE_RUN_EVIDENCE=self.run_evidence(),
                                            FAKE_EVIDENCE_FAILURE="1").returncode, 0)
        execution = self.records / "first-run-execution-run-sha256-built.json"
        self.assertTrue(execution.exists())
        return built, execution

    def test_phase70_adopts_no_saved_execution_of_another_step_or_generation(self):
        built, execution = self.saved_execution()
        saved = json.loads(execution.read_text())
        self.assertEqual(saved["request"]["step"], "run")
        self.assertIsNone(saved["request"]["generation"])
        for change in ({"step": "history"}, {"generation": "b" * 32}):
            with self.subTest(change=change):
                execution.write_text(json.dumps({**saved, "request": {**saved["request"], **change}}))
                self.log.write_text("")
                result = self.run_phases("70-first-run.sh", UPGRADE="0", IMAGE_REF=built,
                                         FAKE_RUN_EVIDENCE=self.run_evidence())
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("settling recorded execution first-execution before restarting a changed request",
                              result.stdout)
                self.assertNotIn("adopting in-flight execution", result.stdout)
                self.assertNotIn("bq ", self.log.read_text())
                self.assertFalse(execution.exists())

    def test_phase70_credits_no_ledger_row_to_an_execution_it_did_not_request(self):
        # The execution that ran is described before its ledger row is read: an
        # execution whose image, arguments or run tag are not the request's
        # ran to its end, is settled without credit and leaves no record.
        built, execution = self.saved_execution()
        described = self.root / "fake-executions/first-execution.json"
        kept = execution.read_text()
        actual = json.loads(described.read_text())
        container = actual["spec"]["template"]["spec"]["containers"][0]
        self.assertEqual(container["args"], ["run"])
        for changes, needle in (
                ({"image": image_base + "@sha256:other"}, "it ran the image"),
                ({"args": ["rebuild", "--as-of", "2026-08-20", "--target-dataset", "pmax_marts"]},
                 "it ran the arguments"),
                ({"env": [{"name": "PMAX_RUN_ID", "value": "p70-0123456789abcdef"}]}, "it carries the run tag"),
                ({"env": []}, "spec.template.spec.containers[0].env holds no PMAX_RUN_ID"),
                ({"args": None}, "spec.template.spec.containers[0].args is missing")):
            with self.subTest(changes=changes):
                changed = {**container, **changes}
                if changes.get("args", 0) is None:
                    del changed["args"]
                described.write_text(json.dumps({"spec": {"template": {"spec": {"containers": [changed]}}}}))
                execution.write_text(kept)
                self.log.write_text("")
                result = self.run_phases("70-first-run.sh", UPGRADE="0", IMAGE_REF=built,
                                         FAKE_RUN_EVIDENCE=self.run_evidence())
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("adopting in-flight execution first-execution", result.stdout)
                self.assertIn("is not the one phase 70 requested", result.stderr)
                self.assertIn(needle, result.stderr)
                self.assertIn("is not credited", result.stderr)
                self.assertNotIn("bq ", self.log.read_text())
                self.assertFalse(execution.exists())
                self.assertFalse((self.records / "first-run-evidence-sha256-built.json").exists())
        # A fresh execution of another image is settled the same way.
        self.log.write_text("")
        result = self.run_phases("70-first-run.sh", UPGRADE="0", IMAGE_REF=built, FAKE_RUN_EVIDENCE=self.run_evidence(),
                                 FAKE_EXECUTION_IMAGE=image_base + "@sha256:other")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("it ran the image", result.stderr)
        self.assertNotIn("bq ", self.log.read_text())

    def test_a_new_generation_binds_a_new_review_target_and_a_lost_record_is_restored(self):
        # An upgrade: the generation's first rebuild is its review target, kept
        # in the ladder continuation. A lost record of it is restored there,
        # never replaced by a later rebuild. A new generation of the same image
        # starts with a new target, whatever record the earlier one left.
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh"))
        built = image_base + "@sha256:built"
        record = self.records / "upgrade-rebuild-evidence-sha256-built.json"
        def rebuild(number):
            row = {**json.loads(self.run_evidence(number, mode="rebuild"))[0], "publish_status": "SUCCESS"}
            return self.run_phases("70-first-run.sh", IMAGE_REF=built, FAKE_RUN_EVIDENCE=json.dumps([row]),
                                   extra='echo "preserved=$RUN_RECORD_PRESERVED"')
        self.successful(rebuild(1))
        first = json.loads(record.read_text())
        state = json.loads((self.records / "ladder-continuation.json").read_text())
        self.assertEqual([target["run"] for target in state["review_binding"]["targets"]], [first])
        record.unlink()
        result = rebuild(2)
        self.successful(result)
        self.assertIn(f"restored the review target {first['run_id']}", result.stderr)
        self.assertIn("preserved=1", result.stdout)
        self.assertEqual(json.loads(record.read_text()), first)
        # A new generation, as phase 25 prepares one: a new state without the
        # binding, whose baselines carry its own generation in their names, as
        # every launch's read of the continuation requires.
        state = json.loads((self.records / "ladder-continuation.json").read_text())
        del state["review_binding"]
        old_generation, state["generation"] = state["generation"], "b" * 32
        for number, name in state["baselines"].items():
            renamed = name.replace(old_generation, state["generation"])
            shutil.copyfile(self.records / name, self.records / renamed)
            state["baselines"][number] = renamed
        (self.records / "ladder-continuation.json").write_text(json.dumps(state))
        result = rebuild(3)
        self.successful(result)
        self.assertIn("preserved=0", result.stdout)
        third = json.loads(record.read_text())
        self.assertNotEqual(third["run_id"], first["run_id"])
        self.assertRegex(third["run_id"], r"^rebuild-2026-08-20-20260820-080000000003-p70-[0-9a-f]{16}$")

    def test_a_cut_copy_of_the_validation_is_restored_from_the_recorded_review(self):
        # Phase 85's copy of its validation was cut before it ended. The review
        # the driver recorded in the ladder continuation restores it, and the
        # retry goes on instead of refusing the malformed file on every launch.
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", UPGRADE="0"))
        built = image_base + "@sha256:built"
        self.successful(self.run_phases("70-first-run.sh", UPGRADE="0", IMAGE_REF=built,
                                        FAKE_RUN_EVIDENCE=self.run_evidence()))
        evidence = json.loads((self.records / "first-run-evidence-sha256-built.json").read_text())
        private = self.root / "private-validation.json"
        private.write_text(json.dumps({"validated": True, "run_id": evidence["run_id"]}, indent=2) + "\n")
        generation = json.loads((self.records / "ladder-continuation.json").read_text())["generation"]
        recorded = subprocess.run(["uv", "run", "python", str(deploy.parent / "lib/review_binding.py"),
                                   "record-review", "--records", str(self.records), "--image", built,
                                   "--generation", generation, "--validation", str(private)],
                                  capture_output=True, text=True, cwd=source_root)
        self.successful(recorded)
        validation = self.records / "signed-review-validation-sha256-built.json"
        validation.write_bytes(private.read_bytes()[:17])
        result = self.run_phases("70-first-run.sh", UPGRADE="0", IMAGE_REF=built, FIRST_DEPLOY_CONTINUATION="1",
                                 FAKE_RUN_EVIDENCE=self.run_evidence(2))
        self.successful(result)
        self.assertIn("a copy cut before it ended", result.stderr)
        self.assertEqual(validation.read_bytes(), private.read_bytes())

    def test_an_untagged_kept_review_target_gives_way_to_the_run_of_a_new_generation(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", UPGRADE="0"))
        built = image_base + "@sha256:built"
        evidence = self.records / "first-run-evidence-sha256-built.json"
        for run_id in ("first-run-by-hand", "run-2026-08-19-20260819-080000000001",
                       "run-2026-08-19-20260819-080000000001-p70-short"):
            with self.subTest(run_id=run_id):
                # Kept from before: a first install continuation keeps its
                # record for the review, unless it names no tagged run.
                evidence.write_text(json.dumps({
                    "run_id": run_id, "report_uri": "gs://test-report-bucket/reports/old.md", "status": "SUCCESS",
                    "credential_fingerprint": "abc123def456", "image_digest": built, "mode": "run",
                    "started_at": "2026-08-19T08:00:00Z", "finished_at": "2026-08-19T08:04:00Z"}))
                result = self.run_phases("70-first-run.sh", UPGRADE="0", IMAGE_REF=built, FIRST_DEPLOY_CONTINUATION="1",
                                         FAKE_RUN_EVIDENCE=self.run_evidence(),
                                         extra='echo "preserved=$RUN_RECORD_PRESERVED"')
                self.successful(result)
                self.assertIn("preserved=0", result.stdout)
                record = json.loads(evidence.read_text())
                self.assertRegex(record["run_id"], r"^run-2026-08-20-20260820-080000000001-p70-[0-9a-f]{16}$")
        # A tagged record is the review target and stays.
        kept = evidence.read_bytes()
        result = self.run_phases("70-first-run.sh", UPGRADE="0", IMAGE_REF=built, FIRST_DEPLOY_CONTINUATION="1",
                                 FAKE_RUN_EVIDENCE=self.run_evidence(2), extra='echo "preserved=$RUN_RECORD_PRESERVED"')
        self.successful(result)
        self.assertIn("preserved=1", result.stdout)
        self.assertEqual(evidence.read_bytes(), kept)

    def test_phase_record_rewrites_fsync_and_replace_private_complete_bytes(self):
        for phase, delimiter in (("68-migration.sh", "PY_MIGRATION_RECORD"),
                                 ("89-retention.sh", "PY_RETENTION_OPERATOR")):
            with self.subTest(phase=phase):
                program = (phases / phase).read_text().split("<<'" + delimiter + "'\n", 1)[1].split("\n" + delimiter, 1)[0]
                path = self.records / "atomic-record.json"
                initial = {"digest": "test-digest", "attempts": [{"complete": True}], "original_inventory": []}
                path.write_text(json.dumps(initial))
                arguments = ([str(path), "test-digest", "window", "config-uri", "1", "operator@example.test", "", "true"]
                             if phase.startswith("68") else [str(path), "operator@example.test", "", "true"])
                writes = []
                real_fsync, real_replace = os.fsync, os.replace
                def fsync(descriptor):
                    writes.append("fsync")
                    return real_fsync(descriptor)
                def replace(source, target):
                    self.assertEqual(writes, ["fsync"], "record replaced before fsync")
                    self.assertEqual(Path(target).read_text(), json.dumps(initial))
                    self.assertEqual(Path(source).stat().st_mode & 0o777, 0o600)
                    writes.append("replace")
                    return real_replace(source, target)
                with patch.object(sys, "argv", ["phase-record", *arguments]), patch("os.fsync", fsync), patch("os.replace", replace):
                    exec(compile(program, phase, "exec"), {})
                self.assertEqual(writes, ["fsync", "replace"], "record rewrite was not durable and atomic")
                record = json.loads(path.read_text())
                self.assertEqual(path.read_text(), json.dumps(record, indent=2, sort_keys=True) + "\n")
                self.assertEqual(record["digest"], initial["digest"])
                self.assertEqual(record["original_inventory"], [])
                self.assertTrue(record["retention_operator_adc_verified"])
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)

    def test_first_pass_survives_signed_pass_and_retry(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh"))
        first = self.baseline()
        self.assertTrue(first.exists(), "phase25/50 did not preserve a digest/pass baseline")
        original = first.read_bytes()
        pointer = self.records / "observation-before.json"
        self.assertFalse(pointer.is_symlink())
        self.assertEqual(json.loads(pointer.read_text())[0]["row_count"], "10")
        self.log.write_text("")
        result = self.run_phases("25-dry-run.sh", "50-build-deploy.sh", FAKE_ROWS="12")
        self.successful(result)
        self.assertNotIn("\ndocker ", "\n" + self.log.read_text())
        self.assertIn("reusing partial-pass image", result.stdout)
        self.assertEqual(self.log.read_text().count(" query --use_legacy_sql"), 1)
        self.assertEqual(json.loads(pointer.read_text())[0]["row_count"], "12")
        self.assertEqual(first.read_bytes(), original)
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh",
                                       PMAX_IMAGE_REF=image_base + "@sha256:built", PMAX_SIGNED_REVIEW="signed", FAKE_ROWS="14"))
        second = self.baseline(number=2)
        self.assertEqual(json.loads(second.read_text())[0]["row_count"], "14")
        self.assertFalse(pointer.is_symlink())
        self.assertEqual(json.loads(pointer.read_text())[0]["row_count"], "14")
        self.assertEqual(first.read_bytes(), original)
        for path in (first, second, self.records / "ladder-continuation.json"):
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.log.write_text("")
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh",
                                       PMAX_IMAGE_REF=image_base + "@sha256:built", PMAX_SIGNED_REVIEW="signed", FAKE_ROWS="2"))
        self.assertEqual(json.loads(second.read_text())[0]["row_count"], "14")
        self.assertEqual(self.log.read_text().count(" query --use_legacy_sql"), 1)
        self.assertEqual(json.loads(pointer.read_text())[0]["row_count"], "2")
        self.assertEqual(first.read_bytes(), original)

    def test_malformed_untracked_baseline_refuses_and_stays(self):
        self.successful(self.run_phases(extra="prepare_ladder_continuation", PMAX_IMAGE_REF=image_base + "@sha256:built"))
        first = self.baseline()
        first.write_text('[{"row_count":"99"')
        original = first.read_bytes()
        result = self.run_phases("25-dry-run.sh", PMAX_IMAGE_REF=image_base + "@sha256:built")
        self.assertNotEqual(result.returncode, 0, "phase25 took a malformed baseline")
        self.assertIn("unrecorded observation baseline is malformed", result.stdout + result.stderr)
        self.assertEqual(first.read_bytes(), original)

    def stop_after_capture_write(self, **env):
        """Phase 25 as it stands after a stop between the baseline write and the state save."""
        state_path = self.records / "ladder-continuation.json"
        self.successful(self.run_phases(extra="prepare_ladder_continuation", **env))
        prepared = state_path.read_bytes()
        self.successful(self.run_phases("25-dry-run.sh", FAKE_ROWS="10", **env))
        state_path.write_bytes(prepared)
        (self.records / "observation-before.json").unlink()

    def test_retry_after_stop_between_baseline_write_and_state_save(self):
        self.stop_after_capture_write()
        pending = list(self.records.glob("observation-before-pending-*-pass1.json"))
        self.assertEqual(len(pending), 1)
        original = pending[0].read_bytes()
        self.log.write_text("")
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", FAKE_ROWS="2"))
        # The pass keeps the first reading as its baseline, as it would without the stop.
        first = self.baseline()
        self.assertEqual(first.read_bytes(), original)
        self.assertEqual(json.loads(first.read_text())[0]["row_count"], "10")
        state = json.loads((self.records / "ladder-continuation.json").read_text())
        self.assertEqual(state["baselines"], {"1": first.name})
        self.assertEqual(json.loads((self.records / "observation-before.json").read_text())[0]["row_count"], "2")
        self.assertIn("--image=" + image_base + "@sha256:built", self.log.read_text())

    def test_retry_after_stop_between_state_save_and_active_write(self):
        self.successful(self.run_phases("25-dry-run.sh", FAKE_ROWS="10"))
        pending = list(self.records.glob("observation-before-pending-*-pass1.json"))
        original = pending[0].read_bytes()
        (self.records / "observation-before.json").unlink()
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", FAKE_ROWS="2"))
        self.assertEqual(self.baseline().read_bytes(), original)

    def test_signed_pass_takes_a_pass1_baseline_left_by_a_stop(self):
        self.built_here()
        self.stop_after_capture_write(PMAX_IMAGE_REF=image_base + "@sha256:built")
        first = self.baseline()
        original = first.read_bytes()
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh",
                                       PMAX_IMAGE_REF=image_base + "@sha256:built", PMAX_SIGNED_REVIEW="signed",
                                       FAKE_ROWS="2"))
        state = json.loads((self.records / "ladder-continuation.json").read_text())
        self.assertEqual(state["pass_number"], 2)
        self.assertEqual(state["baselines"]["1"], first.name)
        self.assertEqual(first.read_bytes(), original)

    def test_retry_after_stop_between_bind_link_and_state_save(self):
        self.successful(self.run_phases("25-dry-run.sh", FAKE_ROWS="10"))
        pending = list(self.records.glob("observation-before-pending-*-pass1.json"))
        original = pending[0].read_bytes()
        # The bind's first step, linking the pending baseline under the digest name, done; its save not.
        os.link(pending[0], self.baseline())
        self.successful(self.run_phases("50-build-deploy.sh"))
        state = json.loads((self.records / "ladder-continuation.json").read_text())
        self.assertEqual(state["baselines"], {"1": self.baseline().name})
        self.assertEqual(self.baseline().read_bytes(), original)
        self.assertFalse(pending[0].exists())

    def test_partial_phase50_record_reused_without_build(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh"))
        self.log.write_text("")
        result = self.run_phases("50-build-deploy.sh")
        self.successful(result)
        self.assertNotIn("\ndocker ", "\n" + self.log.read_text(), "retry built a new image")
        self.assertIn("reusing partial-pass image", result.stdout)
        self.assertNotIn("builds submit", self.log.read_text())
        self.assertIn("--image=" + image_base + "@sha256:built", self.log.read_text())

    def test_an_upgrade_deploys_a_named_image_only_when_this_tree_built_it(self):
        named = image_base + "@sha256:named"
        # No build record names it: phase 50 stops before the deploy.
        result = self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_IMAGE_REF=named)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        output = result.stdout + result.stderr
        self.assertIn(named + " is not an image this checkout built: no build record "
                      "image-build-sha256-named.json names it", output)
        self.assertIn("PMAX_FORCE_BUILD=1", output)
        self.assertNotIn("run jobs deploy", self.log.read_text())
        # A build from another product tree is no match.
        self.built_here("named", tree="e" * 40)
        result = self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_IMAGE_REF=named)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("image-build-sha256-named.json records a build from the product tree " + "e" * 40,
                      result.stdout + result.stderr)
        self.assertNotIn("run jobs deploy", self.log.read_text())
        # A build from this checkout's tree: deployed, and nothing is built.
        self.built_here("named")
        self.log.write_text("")
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_IMAGE_REF=named))
        log = self.log.read_text()
        self.assertIn("--image=" + named, log)
        self.assertNotIn("builds submit", log)

    def test_a_signed_pass_deploys_its_image_only_from_the_tree_that_built_it(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh"))
        built = image_base + "@sha256:built"
        record = json.loads((self.records / "image-build-sha256-built.json").read_text())
        self.assertEqual((record["image"], record["product_tree"], record["repository_head_commit"]),
                         (built, "d" * 40, "a" * 40))
        self.log.write_text("")
        # The product folder changed after pass 1: the reviewed image is not this checkout's.
        result = self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_IMAGE_REF=built,
                                 PMAX_SIGNED_REVIEW="signed", FAKE_ROWS="2", FAKE_PRODUCT_TREE="e" * 40)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("records a build from the product tree " + "d" * 40, result.stdout + result.stderr)
        self.assertNotIn("run jobs deploy", self.log.read_text())
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_IMAGE_REF=built,
                                       PMAX_SIGNED_REVIEW="signed", FAKE_ROWS="2"))
        self.assertIn("--image=" + built, self.log.read_text())

    def prepared_without_an_image(self):
        """Phase 25 of an upgrade, alone and with no image named: its
        generation binds no image and keeps a pending pass-1 baseline."""
        self.successful(self.run_phases("25-dry-run.sh"))
        state = json.loads((self.records / "ladder-continuation.json").read_text())
        self.assertIsNone(state["image_ref"])
        pending = list(self.records.glob("observation-before-pending-*-pass1.json"))
        self.assertEqual(len(pending), 1, "phase25 did not persist the pre-build baseline")
        self.log.write_text("")
        return state, pending[0], pending[0].read_bytes()

    def test_a_named_image_binds_once_to_a_generation_prepared_without_one(self):
        state, pending, original = self.prepared_without_an_image()
        named = self.built_here("named")
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_IMAGE_REF=named))
        bound = json.loads((self.records / "ladder-continuation.json").read_text())
        self.assertEqual((bound["generation"], bound["image_ref"]), (state["generation"], named))
        self.assertEqual(self.baseline("named").read_bytes(), original)
        self.assertFalse(pending.exists())
        log = self.log.read_text()
        self.assertIn("--image=" + named, log)
        self.assertNotIn("builds submit", log)
        # Bound once: the next launch naming it continues the same generation.
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_IMAGE_REF=named))
        again = json.loads((self.records / "ladder-continuation.json").read_text())
        self.assertEqual((again["generation"], again["image_ref"]), (state["generation"], named))

    def test_a_named_image_without_a_clean_build_or_too_old_never_binds_to_a_generation_without_one(self):
        state, pending, original = self.prepared_without_an_image()
        named = image_base + "@sha256:named"
        path = self.records / "ladder-continuation.json"

        def refused(reason, **env):
            result = self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_IMAGE_REF=named, **env)
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn(reason, result.stdout + result.stderr)
            self.assertNotIn("run jobs deploy", self.log.read_text())
            self.assertIsNone(json.loads(path.read_text())["image_ref"])
            self.assertEqual(pending.read_bytes(), original)

        refused("no build record image-build-sha256-named.json names it")
        self.built_here("named")
        record = self.records / "image-build-sha256-named.json"
        unclean = json.loads(record.read_text())
        del unclean["clean_inputs"]
        record.write_text(json.dumps(unclean))
        refused("does not record that its build inputs were committed")
        self.built_here("named")
        older = {**state, "started_at": (datetime.now(timezone.utc) - timedelta(days=8)).isoformat()}
        path.write_text(json.dumps(older))
        refused("stale or from a different product tree")
        path.write_text(json.dumps({**state, "product_tree": "e" * 40}))
        refused("stale or from a different product tree")
        # A signed pass never binds: it needs the generation's own image.
        path.write_text(json.dumps(state))
        refused("signed pass requires the continuation image", PMAX_SIGNED_REVIEW="signed")

    def test_a_first_install_may_name_an_image_without_a_build_record(self):
        named = image_base + "@sha256:named"
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", UPGRADE="0", PMAX_IMAGE_REF=named))
        self.assertIn("--image=" + named, self.log.read_text())
        self.assertFalse((self.records / "image-build-sha256-named.json").exists())

    def test_explicit_digest_wins_and_force_starts_new_build(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh"))
        prior = self.baseline()
        self.log.write_text("")
        self.built_here("explicit")
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_IMAGE_REF=image_base + "@sha256:explicit"))
        self.assertNotIn("\ndocker ", "\n" + self.log.read_text())
        self.assertIn("--image=" + image_base + "@sha256:explicit", self.log.read_text())
        self.log.write_text("")
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_FORCE_BUILD="1", FAKE_BUILD_DIGEST="forced"))
        log = self.log.read_text()
        self.assertEqual(log.count("builds submit "), 1)
        self.assertNotIn("docker buildx build ", log)
        self.assertIn("--image=" + image_base + "@sha256:forced", log)
        self.assertTrue(prior.exists())
        self.assertTrue(self.baseline("forced").exists())

    def test_retry_between_capture_and_build_preserves_pending_baseline(self):
        self.successful(self.run_phases("25-dry-run.sh"))
        pending = list(self.records.glob("observation-before-pending-*-pass1.json"))
        self.assertEqual(len(pending), 1, "phase25 did not persist the pre-build baseline")
        original = pending[0].read_bytes()
        self.log.write_text("")
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", FAKE_ROWS="2"))
        first = self.baseline()
        self.assertEqual(first.read_bytes(), original)
        self.assertFalse(pending[0].exists())
        self.assertEqual(self.log.read_text().count(" query --use_legacy_sql"), 1)
        self.assertEqual(json.loads((self.records / "observation-before.json").read_text())[0]["row_count"], "2")

    def test_binding_pending_baseline_refuses_existing_digest_baseline(self):
        self.successful(self.run_phases("25-dry-run.sh"))
        first = self.baseline()
        first.write_text('[{"row_count":"99","observed_days":"2","latest_observed_day":"2026-08-20"}]\n')
        original = first.read_bytes()
        result = self.run_phases("50-build-deploy.sh")
        self.assertNotEqual(result.returncode, 0, "phase50 overwrote an existing digest baseline")
        self.assertIn("refusing to overwrite observation baseline", result.stdout + result.stderr)
        self.assertEqual(first.read_bytes(), original)
        self.assertNotIn("run jobs deploy", self.log.read_text())

    def check_early_first_deploy_continuation(self, requested):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", UPGRADE="0"))
        self.assertFalse(list(self.records.glob("first-run-evidence-*.json")))
        self.assertFalse(list(self.records.glob("observation-before-*.json")))
        self.log.write_text("")
        result = self.run_phases(
            extra='resolve_ladder_image; detect_first_deploy_continuation; '
                  'printf "CLASSIFICATION=%s/%s/%s\\n" "$FIRST_DEPLOY_CONTINUATION" '
                  '"$ANCHOR_REHEARSAL_REQUIRED" "$LADDER_ORIGIN_UPGRADE"; '
                  'source "$PHASE25"',
            UPGRADE="1", PMAX_IMAGE_REF=requested, IMAGE_REF="", FAKE_JOB_FOLLOWS_DEPLOY="1",
            PHASE25=str(phases / "25-dry-run.sh"))
        self.successful(result)
        self.assertIn("CLASSIFICATION=1/0/0", result.stdout)
        self.assertIn("first deploy: cost dry-run skipped", result.stdout)
        # The one call reads the image the Job runs: the first deploy's own.
        self.assertEqual(self.log.read_text().splitlines(), [
            "gcloud run jobs describe pmax-pack-daily --project=test-pmax-project --region=europe-west1 "
            "--format=value(spec.template.spec.template.spec.containers[0].image) --quiet"])
        self.assertFalse(list(self.records.glob("observation-before-*.json")))

    def test_early_first_deploy_retry_without_image_reference(self):
        self.check_early_first_deploy_continuation("")

    def test_early_first_deploy_retry_with_matching_image_reference(self):
        self.check_early_first_deploy_continuation(image_base + "@sha256:built")

    def test_first_deploy_continuation_ends_at_completion_not_at_a_different_image(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", UPGRADE="0"))
        classify = ('resolve_ladder_image; detect_first_deploy_continuation; '
                    'printf "CLASSIFICATION=%s/%s\\n" "$FIRST_DEPLOY_CONTINUATION" '
                    '"$ANCHOR_REHEARSAL_REQUIRED"')
        # Another image replaces the unfinished first install on its own Job:
        # still a first install, with no anchor.
        different = self.run_phases(extra=classify, UPGRADE="1", IMAGE_REF="", FAKE_JOB_FOLLOWS_DEPLOY="1",
                                    PMAX_IMAGE_REF=image_base + "@sha256:different")
        self.successful(different)
        self.assertIn("CLASSIFICATION=1/0", different.stdout)
        (self.records / "resume-evidence-sha256-built.json").write_text(json.dumps(whole_completion(
            image_base + "@sha256:built",
            json.loads((self.records / "ladder-continuation.json").read_text())["generation"])))
        for requested in ("", image_base + "@sha256:built", image_base + "@sha256:different"):
            with self.subTest(requested=requested):
                completed = self.run_phases(extra=classify, UPGRADE="1", IMAGE_REF="",
                                           PMAX_IMAGE_REF=requested)
                self.successful(completed)
                self.assertIn("CLASSIFICATION=0/1", completed.stdout)

    def test_a_leftover_first_run_record_never_exempts_an_upgrade(self):
        # An upgrade of image B is unfinished; image A has a successful
        # first-run record of a first install no continuation holds, and never
        # resumed. Whether a launch of A continues a first install cannot be
        # told: it stops before phase 25 writes anything.
        older = image_base + "@sha256:older"
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh",
                                       PMAX_IMAGE_REF=self.built_here("upgrade")))
        (self.records / "first-run-evidence-sha256-older.json").write_text(json.dumps({
            "image_digest": older, "status": "SUCCESS", "run_id": "first-run-older", "mode": "run"}))
        state_path = self.records / "ladder-continuation.json"
        for shape in ("unfinished upgrade", "no continuation"):
            with self.subTest(shape=shape):
                if shape == "no continuation":
                    state_path.unlink()
                before = state_path.read_bytes() if state_path.exists() else None
                self.log.write_text("")
                classified = self.run_phases(extra="resolve_ladder_image; detect_first_deploy_continuation",
                                             PMAX_IMAGE_REF=older, IMAGE_REF="")
                prepared = self.run_phases("25-dry-run.sh", PMAX_IMAGE_REF=older, IMAGE_REF="")
                for result in (classified, prepared):
                    self.assertNotEqual(result.returncode, 0, result.stdout)
                    self.assertIn("which no unfinished first install holds and which never resumed",
                                  result.stdout + result.stderr)
                self.assertEqual(state_path.read_bytes() if state_path.exists() else None, before)
                self.assertNotIn("scheduler jobs pause", self.log.read_text())

    def test_a_replaced_unfinished_first_install_stays_a_first_install(self):
        # A first install created its Job and stopped. A forced build replaces
        # its image: the launch is still a first install, with no anchor and
        # no upgrade step, and its earlier image stays its own.
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", UPGRADE="0"))
        first = self.continuation()
        classify = ('printf "CLASSIFICATION=%s/%s/%s\\n" "$FIRST_DEPLOY_CONTINUATION" '
                    '"$ANCHOR_REHEARSAL_REQUIRED" "$LADDER_ORIGIN_UPGRADE"')
        self.log.write_text("")
        result = self.run_phases("25-dry-run.sh", "50-build-deploy.sh", UPGRADE="1", PMAX_FORCE_BUILD="1",
                                 FAKE_BUILD_DIGEST="second", FAKE_JOB_FOLLOWS_DEPLOY="1",
                                 before="resolve_ladder_image; detect_first_deploy_continuation;", extra=classify)
        self.successful(result)
        self.assertIn("CLASSIFICATION=1/0/0", result.stdout)
        self.assertIn("first deploy: cost dry-run skipped", result.stdout)
        state = self.continuation()
        self.assertNotEqual(state["generation"], first["generation"])
        self.assertEqual((state["upgrade"], state["image_ref"], state["chain_candidates"]),
                         (False, image_base + "@sha256:second", [image_base + "@sha256:built"]))
        self.assertNotIn("deploy_mark", state)
        log = self.log.read_text()
        self.assertNotIn("scheduler jobs pause", log)
        self.assertIn("--image=" + image_base + "@sha256:second", log)
        self.assertFalse((self.records / "previous-image.txt").exists())
        # The Job runs either image of the first install: still its own.
        job = Path(self.env["FAKE_JOB_IMAGE_FILE"])
        for image in ("second", "built"):
            with self.subTest(job=image):
                job.write_text(image_base + "@sha256:" + image + "\n")
                again = self.run_phases(extra="resolve_ladder_image; detect_first_deploy_continuation; " + classify,
                                        UPGRADE="1", FAKE_JOB_FOLLOWS_DEPLOY="1")
                self.successful(again)
                self.assertIn("CLASSIFICATION=1/0/0", again.stdout)
        # A Job on an image the first install never bound stops the launch.
        job.write_text(image_base + "@sha256:hand\n")
        before = (self.records / "ladder-continuation.json").read_bytes()
        for extra in ("detect_first_deploy_continuation", "prepare_ladder_continuation"):
            with self.subTest(refusal=extra):
                refused = self.run_phases(extra=extra, UPGRADE="1", FAKE_JOB_FOLLOWS_DEPLOY="1",
                                          PMAX_FORCE_BUILD="1")
                self.assertNotEqual(refused.returncode, 0, refused.stdout)
                self.assertIn("no image of the unfinished first install", refused.stdout + refused.stderr)
                self.assertEqual((self.records / "ladder-continuation.json").read_bytes(), before)

    def test_phase25_prepares_no_generation_of_another_kind_than_phase00_found(self):
        # Phase 25 reads the launch by the same rule as phase 00 and stops
        # before it writes when the answers differ.
        for found, job_exists in (("0", "1"), ("1", "0")):
            with self.subTest(phase00=found):
                self.log.write_text("")
                result = self.run_phases("25-dry-run.sh", UPGRADE=job_exists, LADDER_LAUNCH_ORIGIN=found,
                                         LADDER_LAUNCH_JOB_EXISTS=job_exists, LADDER_LAUNCH_JOB_IMAGE="")
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("phase 25 reads this launch as", result.stdout + result.stderr)
                self.assertFalse((self.records / "ladder-continuation.json").exists())
                self.assertEqual(self.log.read_text(), "")

    def test_completed_first_deploy_then_same_image_config_upgrade(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", UPGRADE="0",
                                       extra="resume_evidence_fixture; record_resume_completion"))
        state_path = self.records / "ladder-continuation.json"
        original = json.loads(state_path.read_text())
        completion = self.records / "resume-evidence-sha256-built.json"
        completed_bytes = completion.read_bytes()
        self.log.write_text("")
        requested = image_base + "@sha256:built"
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_IMAGE_REF=requested))
        upgraded = json.loads(state_path.read_text())
        self.assertNotEqual(upgraded["generation"], original["generation"])
        first = self.baseline()
        before = first.read_bytes()
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", FAKE_ROWS="12"))
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_IMAGE_REF=requested,
                                       PMAX_SIGNED_REVIEW="signed", FAKE_ROWS="14"))
        self.assertEqual(first.read_bytes(), before)
        self.assertEqual(json.loads(state_path.read_text())["generation"], upgraded["generation"])
        self.assertEqual(completion.read_bytes(), completed_bytes)
        self.assertEqual(json.loads(completed_bytes)["generation"], original["generation"])
        self.assertNotIn("\ndocker ", "\n" + self.log.read_text())

    def test_completed_generation_without_reference_builds_new_image(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", UPGRADE="0",
                                       extra="resume_evidence_fixture; record_resume_completion"))
        self.log.write_text("")
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", FAKE_BUILD_DIGEST="next"))
        self.assertEqual(self.log.read_text().count("builds submit "), 1)
        self.assertIn("--image=" + image_base + "@sha256:next", self.log.read_text())

    def test_build_mode_cloud_by_default_local_on_request(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", FAKE_BUILD_DIGEST="cloud"))
        log = self.log.read_text()
        self.assertEqual(log.count("builds submit "), 1)
        self.assertIn("--service-account=projects/test-pmax-project/serviceAccounts/build@example.test", log)
        # Source staging is pinned to the bucket phases 20 and 40 create and grant.
        self.assertIn("--gcs-source-staging-dir=gs://test-pmax-project_cloudbuild/source", log)
        self.assertNotIn("docker buildx build ", log)
        # The manifest check reads the private registry through Docker, so a
        # fresh operator machine needs the credential helper in cloud mode too.
        self.assertIn("docker buildx imagetools inspect ", log)
        self.assertIn("auth configure-docker europe-west1-docker.pkg.dev", log)
        self.assertLess(log.index("auth configure-docker "), log.index("docker buildx imagetools inspect "))
        self.log.write_text("")
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_FORCE_BUILD="1",
                                        PMAX_BUILD_MODE="local", FAKE_BUILD_DIGEST="local"))
        log = self.log.read_text()
        self.assertEqual(log.count("docker buildx build "), 1)
        self.assertNotIn("builds submit ", log)
        self.log.write_text("")
        result = self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_FORCE_BUILD="1",
                                 PMAX_BUILD_MODE="laptop")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("PMAX_BUILD_MODE must be cloud or local", result.stdout + result.stderr)

    def test_active_regular_file_can_change_without_mutating_first_baseline(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh"))
        first = self.baseline()
        original = first.read_bytes()
        active = self.records / "observation-before.json"
        active.write_text('[{"row_count":"33","observed_days":"2","latest_observed_day":"2026-08-20"}]')
        self.assertEqual(first.read_bytes(), original)
        self.assertFalse(active.is_symlink())
        self.successful(self.run_phases("25-dry-run.sh", FAKE_ROWS="15"))
        self.assertEqual(json.loads(active.read_text())[0]["row_count"], "15")
        self.assertEqual(first.read_bytes(), original)

    def test_generation_records_repository_head_commit_and_fresh_reuse(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh"))
        state = json.loads((self.records / "ladder-continuation.json").read_text())
        self.assertEqual(state.get("repository_head_commit"), "a" * 40)
        self.assertEqual(state.get("product_tree"), "d" * 40)
        self.log.write_text("")
        self.successful(self.run_phases("50-build-deploy.sh"))
        self.assertNotIn("\ndocker ", "\n" + self.log.read_text())

    def test_commit_outside_the_product_folder_keeps_the_unfinished_image(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh"))
        self.log.write_text("")
        # HEAD moved, the product folder's tree did not.
        result = self.run_phases("50-build-deploy.sh", FAKE_SOURCE_COMMIT="b" * 40)
        self.successful(result)
        self.assertIn("reusing partial-pass image", result.stdout)
        self.assertNotIn("builds submit", self.log.read_text())
        self.assertIn("--image=" + image_base + "@sha256:built", self.log.read_text())

    def test_changed_product_tree_refuses_reuse_and_force_starts_fresh(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh"))
        self.log.write_text("")
        result = self.run_phases("50-build-deploy.sh", FAKE_SOURCE_COMMIT="b" * 40, FAKE_PRODUCT_TREE="e" * 40)
        self.assertNotEqual(result.returncode, 0, "a changed product tree reused an unfinished image")
        self.assertIn("different product tree", result.stdout + result.stderr)
        self.assertIn("PMAX_FORCE_BUILD=1", result.stdout + result.stderr)
        self.assertNotIn("run jobs deploy", self.log.read_text())
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", FAKE_SOURCE_COMMIT="b" * 40,
                                       FAKE_PRODUCT_TREE="e" * 40, PMAX_FORCE_BUILD="1",
                                       FAKE_BUILD_DIGEST="forced"))
        state = json.loads((self.records / "ladder-continuation.json").read_text())
        self.assertEqual(state["repository_head_commit"], "b" * 40)
        self.assertEqual(state["product_tree"], "e" * 40)

    def test_generation_without_a_product_tree_refuses_reuse(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh"))
        state_path = self.records / "ladder-continuation.json"
        state = json.loads(state_path.read_text())
        state.pop("product_tree", None)
        state_path.write_text(json.dumps(state))
        result = self.run_phases("50-build-deploy.sh")
        self.assertNotEqual(result.returncode, 0, "a generation without a product tree reused its image")
        self.assertIn("PMAX_FORCE_BUILD=1", result.stdout + result.stderr)

    def test_older_than_seven_days_refuses_reuse_and_force_starts_fresh(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh"))
        state_path = self.records / "ladder-continuation.json"
        state = json.loads(state_path.read_text())
        state["started_at"] = (datetime.now(timezone.utc) - timedelta(days=8)).isoformat()
        state_path.write_text(json.dumps(state))
        self.log.write_text("")
        result = self.run_phases("50-build-deploy.sh")
        self.assertNotEqual(result.returncode, 0, "abandoned generation reused an unfinished image")
        self.assertIn("PMAX_FORCE_BUILD=1", result.stdout + result.stderr)
        self.assertNotIn("run jobs deploy", self.log.read_text())
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_FORCE_BUILD="1",
                                       FAKE_BUILD_DIGEST="forced"))
        fresh = json.loads(state_path.read_text())
        self.assertNotEqual(fresh["generation"], state["generation"])
        self.assertLess(datetime.now(timezone.utc) - datetime.fromisoformat(fresh["started_at"]), timedelta(minutes=1))

    def check_explicit_matching_reuse(self, *, signed, changed_head=False, old_generation=False, upgrade=True):
        # A first install (UPGRADE=0, no Job) keeps no observation baseline.
        origin = {} if upgrade else {"UPGRADE": "0"}
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", **origin))
        state_path = self.records / "ladder-continuation.json"
        original = json.loads(state_path.read_text())
        if old_generation:
            original["started_at"] = (datetime.now(timezone.utc) - timedelta(days=8)).isoformat()
            state_path.write_text(json.dumps(original))
        first = self.baseline() if upgrade else None
        baseline = first.read_bytes() if upgrade else None
        self.log.write_text("")
        result = self.run_phases(
            "25-dry-run.sh", "50-build-deploy.sh", PMAX_IMAGE_REF=image_base + "@sha256:built",
            PMAX_SIGNED_REVIEW="signed" if signed else "",
            FAKE_SOURCE_COMMIT=("b" if changed_head else "a") * 40, **origin)
        state = json.loads(state_path.read_text())
        self.assertEqual(state["generation"], original["generation"])
        if upgrade:
            self.assertEqual(first.read_bytes(), baseline)
        if upgrade and old_generation:
            # On an upgrade a named or signed image of the generation is held
            # to its seven days: the launch stops before the Scheduler is paused.
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn("stale or from a different product tree", result.stdout + result.stderr)
            log = self.log.read_text()
            self.assertNotIn("scheduler jobs pause", log)
            self.assertNotIn("run jobs deploy", log)
            self.assertNotIn("builds submit", log)
            return
        self.successful(result)
        self.assertEqual(state["pass_number"], 2 if signed else 1)
        self.assertNotIn("\ndocker ", "\n" + self.log.read_text())
        self.assertNotIn("builds submit", self.log.read_text())
        self.assertIn("--image=" + image_base + "@sha256:built", self.log.read_text())

    def test_explicit_matching_digest_after_seven_days_refuses_on_an_upgrade(self):
        self.check_explicit_matching_reuse(signed=False, old_generation=True)

    def test_explicit_matching_digest_after_seven_days_skips_age_guard_on_a_first_install(self):
        self.check_explicit_matching_reuse(signed=False, old_generation=True, upgrade=False)

    def test_explicit_matching_digest_with_changed_head_skips_source_guard(self):
        self.check_explicit_matching_reuse(signed=False, changed_head=True)

    def test_signed_explicit_matching_digest_after_seven_days_refuses_on_an_upgrade(self):
        self.check_explicit_matching_reuse(signed=True, old_generation=True)

    def test_signed_explicit_matching_digest_after_seven_days_skips_age_guard_on_a_first_install(self):
        self.check_explicit_matching_reuse(signed=True, old_generation=True, upgrade=False)

    def test_signed_explicit_matching_digest_with_changed_head_skips_source_guard(self):
        self.check_explicit_matching_reuse(signed=True, changed_head=True)

    # --- the build inputs of an upgrade -------------------------------------

    def git(self, *args):
        result = subprocess.run([real_git, "-C", str(self.root), *args], env=self.env,
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout

    def real_checkout(self):
        """The test root as a git work tree whose build inputs are committed,
        read by the real git, with neither the user's git configuration nor a
        hook's git variables. The harness's own files beside them are no build
        input and stay untracked."""
        self.env = {name: value for name, value in self.env.items() if not name.startswith("GIT_")}
        self.env.update(GIT_CONFIG_GLOBAL="/dev/null", GIT_CONFIG_NOSYSTEM="1")
        self.shim("git", f'exec "{real_git}" "$@"')
        for name in ("Dockerfile", ".dockerignore", ".gcloudignore", ".gitignore"):
            shutil.copy(source_root / name, self.root / name)
        files = {"pyproject.toml": '[project]\nname = "fixture"\n', "uv.lock": "version = 1\n",
                 "README.md": "# fixture\n", "LICENSE": "fixture\n", "NOTICE": "fixture\n",
                 "src/pmax_pack/cli.py": "print('fixture')\n", "src/pmax_pack/sql/mart.sql": "SELECT 1\n",
                 "deploy/cloudbuild.yaml": "steps: []\n", "deploy/deploy.sh": ":\n",
                 "deploy/phases/70-first-run.sh": ":\n", "deploy/lib/release_proof.py": "# fixture\n",
                 "deploy/tests/test_fixture.sh": ":\n", "scripts/number_check.py": "# fixture\n",
                 "scripts/twin_diff.py": "# fixture\n", "scripts/other.py": "# fixture\n",
                 "docs/operations.md": "fixture\n", "tests/unit/test_fixture.py": "\n", "STATUS.md": "fixture\n",
                 # A private record the operator's repository tracks.
                 "deployments/test-pmax-project/notes.md": "fixture\n"}
        for name, text in files.items():
            (self.root / name).parent.mkdir(parents=True, exist_ok=True)
            (self.root / name).write_text(text)
        self.git("init", "-q")
        self.git("add", "Dockerfile", ".dockerignore", ".gcloudignore", ".gitignore", *files)
        self.git("-c", "user.name=fixture", "-c", "user.email=fixture@example.test", "-c", "commit.gpgsign=false",
                 "-c", "core.hooksPath=/dev/null", "commit", "-q", "-m", "fixture")
        self.env.pop("FAKE_PRODUCT_TREE", None)
        self.env.pop("FAKE_SOURCE_COMMIT", None)
        return self.git("rev-parse", "HEAD:./").strip()

    def assert_stopped_before_the_pause(self, result, *names):
        output = result.stdout + result.stderr
        self.assertNotEqual(result.returncode, 0, output)
        self.assertIn("phase 25 stopped before the Scheduler is paused", output)
        for name in names:
            self.assertIn(name, output)
        log = self.log.read_text()
        for leaf in ("scheduler jobs pause", "builds submit", "run jobs deploy"):
            self.assertNotIn(leaf, log)

    def test_an_upgrade_build_from_a_changed_source_claims_no_build(self):
        self.real_checkout()
        cli = self.root / "src/pmax_pack/cli.py"
        clean = cli.read_text()
        cli.write_text(clean + "print('local change')\n")
        self.assert_stopped_before_the_pause(self.run_phases("25-dry-run.sh", "50-build-deploy.sh"),
                                             "src/pmax_pack/cli.py")
        self.assertFalse((self.records / "image-build-sha256-built.json").exists())
        # The file restored: nothing claims a build of the clean tree.
        cli.write_text(clean)
        result = self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_IMAGE_REF=image_base + "@sha256:built")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("no build record image-build-sha256-built.json names it", result.stdout + result.stderr)
        self.assertNotIn("run jobs deploy", self.log.read_text())

    def test_a_changed_staged_untracked_or_ignored_build_input_stops_before_the_pause(self):
        self.real_checkout()
        # An ignore rule of the operator's own hides no build input.
        (self.root / ".git/info/exclude").write_text("secrets.*\n")
        changes = {"src/pmax_pack/new.py": "untracked", "src/pmax_pack/secrets.py": "ignored",
                   "src/pmax_pack/sql/mart.sql": "staged", "README.md": "changed", "uv.lock": "changed",
                   ".dockerignore": "changed", "deploy/cloudbuild.yaml": "changed",
                   "deploy/lib/helper.py": "untracked"}
        for name, how in changes.items():
            with self.subTest(name=name, how=how):
                path = self.root / name
                path.write_text((path.read_text() if path.exists() else "") + "# local\n")
                if how == "staged":
                    self.git("add", name)
                self.log.write_text("")
                self.assert_stopped_before_the_pause(self.run_phases("25-dry-run.sh"), name)
                self.git("reset", "-q", "--hard", "HEAD")
                if how in ("untracked", "ignored"):
                    path.unlink()
        self.successful(self.run_phases("25-dry-run.sh"))

    def test_a_changed_checker_beside_a_clean_build_refuses_the_reuse(self):
        tree = self.real_checkout()
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh"))
        record = json.loads((self.records / "image-build-sha256-built.json").read_text())
        self.assertEqual((record["product_tree"], record["clean_inputs"]), (tree, build_inputs))
        for name in ("deploy/lib/release_proof.py", "scripts/number_check.py", "deploy/phases/70-first-run.sh"):
            with self.subTest(name=name):
                path = self.root / name
                path.write_text(path.read_text() + "# local\n")
                self.log.write_text("")
                # Reusing the unfinished generation's image, and naming it.
                self.assert_stopped_before_the_pause(self.run_phases("25-dry-run.sh", "50-build-deploy.sh"), name)
                self.assert_stopped_before_the_pause(self.run_phases(
                    "25-dry-run.sh", "50-build-deploy.sh", PMAX_IMAGE_REF=image_base + "@sha256:built"), name)
                # Phase 50 checks again: a change after phase 25 deploys nothing.
                self.git("reset", "-q", "--hard", "HEAD")
                self.successful(self.run_phases("25-dry-run.sh"))
                path.write_text(path.read_text() + "# local\n")
                self.log.write_text("")
                result = self.run_phases("50-build-deploy.sh")
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("phase 50 stopped", result.stdout + result.stderr)
                self.assertIn(name, result.stdout + result.stderr)
                self.assertNotIn("run jobs deploy", self.log.read_text())
                self.git("reset", "-q", "--hard", "HEAD")
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh"))
        self.assertIn("--image=" + image_base + "@sha256:built", self.log.read_text())

    def test_the_ladder_records_never_trip_the_build_input_check(self):
        tree = self.real_checkout()
        # What the operator and phases up to 50 leave in the records folder,
        # and what later launches of the same upgrade find there.
        for name in ("rollback-anchor.txt", "source-characterization-rows.json", "deployment.yaml",
                     "observation-before-pending-" + "f" * 32 + "-pass1.json", "previous-image.txt",
                     "looker-iam-0123abcd.json", "image-build-sha256-older.json", "migration-sha256-older.json",
                     "anchor-load-proof-sha256-older.json", "first-run-evidence-sha256-older.json",
                     "upgrade-rebuild-evidence-sha256-older.json", "population-evidence-sha256-older.json",
                     "cap-test-sha256-older.json", "source-history-sha256-older.json",
                     "source-review-findings.json", "lease-drill-evidence-sha256-older-pass1.json",
                     "parity-evidence-sha256-older.json", "signed-review.yaml",
                     "signed-review-validation-sha256-older.json", "rehearsal-sha256-older.json",
                     "retention-sha256-older.json", "retention-sha256-older.json.lock",
                     "alert-proof-sha256-older.json", "alert-submission-sha256-older.json",
                     "observation-gate-sha256-older.json", "resume-evidence-sha256-older.json"):
            (self.records / name).write_text("{}\n")
        (self.records / "notes.md").write_text("changed by the operator\n")
        # Local environments, caches and bytecode, and files no build or check reads.
        for name in (".venv/bin/python", "src/pmax_pack/__pycache__/cli.cpython-312.pyc",
                     "src/pmax_pack.egg-info/PKG-INFO", "deploy/lib/__pycache__/release_proof.cpython-312.pyc",
                     "deploy/tests/__pycache__/fixture.pyc", "src/pmax_pack/.DS_Store", "scripts/notes.py",
                     "deploy/tests/test_new.sh"):
            (self.root / name).parent.mkdir(parents=True, exist_ok=True)
            (self.root / name).write_text("local\n")
        for name in ("docs/operations.md", "tests/unit/test_fixture.py", "deploy/tests/test_fixture.sh",
                     "STATUS.md", "scripts/other.py"):
            (self.root / name).write_text("changed\n")
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh"))
        record = json.loads((self.records / "image-build-sha256-built.json").read_text())
        self.assertEqual((record["product_tree"], record["clean_inputs"]), (tree, build_inputs))
        # One source file beside them stops the next launch.
        (self.root / "src/pmax_pack/new.py").write_text("print('new')\n")
        self.log.write_text("")
        self.assert_stopped_before_the_pause(self.run_phases("25-dry-run.sh", "50-build-deploy.sh"),
                                             "src/pmax_pack/new.py")

    def test_a_source_change_during_the_build_is_not_recorded(self):
        self.real_checkout()
        result = self.run_phases("25-dry-run.sh", "50-build-deploy.sh",
                                 FAKE_BUILD_EDITS=str(self.root / "src/pmax_pack/cli.py"))
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("the build of " + image_base + "@sha256:built is not recorded", result.stdout + result.stderr)
        self.assertIn("builds submit", self.log.read_text())
        self.assertNotIn("run jobs deploy", self.log.read_text())
        self.assertFalse((self.records / "image-build-sha256-built.json").exists())

    def test_a_build_record_without_the_clean_input_check_is_not_reused(self):
        # A record as phase 50 wrote it before it checked the build inputs.
        named = self.built_here("named")
        path = self.records / "image-build-sha256-named.json"
        record = json.loads(path.read_text())
        del record["clean_inputs"]
        path.write_text(json.dumps(record))
        result = self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_IMAGE_REF=named)
        self.assert_stopped_before_the_pause(result, "does not record that its build inputs were committed")

    def test_a_first_install_builds_from_any_checkout_and_records_which(self):
        status = self.root / "git-status"
        status.write_text(" M src/pmax_pack/cli.py\n")
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", UPGRADE="0",
                                       FAKE_GIT_STATUS_FILE=str(status)))
        self.assertIn("builds submit", self.log.read_text())
        record = json.loads((self.records / "image-build-sha256-built.json").read_text())
        self.assertNotIn("clean_inputs", record)
        status.write_text("")
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", UPGRADE="0", PMAX_FORCE_BUILD="1",
                                       FAKE_BUILD_DIGEST="clean", FAKE_GIT_STATUS_FILE=str(status)))
        record = json.loads((self.records / "image-build-sha256-clean.json").read_text())
        self.assertEqual(record["clean_inputs"], build_inputs)

    def test_malformed_continuation_state_refuses_without_traceback(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh"))
        state_path = self.records / "ladder-continuation.json"
        generation = json.loads(state_path.read_text())["generation"]
        state_path.write_text("{malformed")
        for action in ("phase50", "completion"):
            with self.subTest(action=action):
                self.log.write_text("")
                result = (self.run_phases("50-build-deploy.sh") if action == "phase50" else
                          self.run_phases(extra="record_resume_completion", LADDER_GENERATION=generation,
                                          IMAGE_REF=image_base + "@sha256:built"))
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("ladder continuation state is malformed", result.stdout + result.stderr)
                self.assertNotIn("Traceback", result.stdout + result.stderr)
                self.assertEqual(self.log.read_text(), "")

    def test_malformed_resume_evidence_refuses_without_traceback(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh"))
        (self.records / "resume-evidence-sha256-built.json").write_text("{malformed")
        for action in ("phase50", "classification"):
            with self.subTest(action=action):
                self.log.write_text("")
                result = (self.run_phases("50-build-deploy.sh") if action == "phase50" else
                          self.run_phases(extra="detect_first_deploy_continuation",
                                          PMAX_IMAGE_REF=image_base + "@sha256:built"))
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("ladder continuation state is malformed", result.stdout + result.stderr)
                self.assertNotIn("Traceback", result.stdout + result.stderr)
                self.assertEqual(self.log.read_text(), "")

    # A replacement candidate: the first candidate was deployed and never
    # resumed, so the Job still runs it when the next one starts.
    def continuation(self):
        return json.loads((self.records / "ladder-continuation.json").read_text())

    def candidate_launch(self, *names, digest=None, **env):
        """One launch's phases, with the Job as the deploy leaves it. A digest
        starts a replacement candidate: unsigned, PMAX_FORCE_BUILD=1 once."""
        if digest:
            env = {"PMAX_FORCE_BUILD": "1", "FAKE_BUILD_DIGEST": digest, **env}
        return self.run_phases(*(names or ("25-dry-run.sh", "50-build-deploy.sh")),
                               FAKE_JOB_FOLLOWS_DEPLOY="1", **env)

    def test_replacement_candidate_keeps_the_pointer_and_a_completed_resume_empties_the_list(self):
        pointer = self.records / "previous-image.txt"
        self.successful(self.candidate_launch())
        self.assertEqual(pointer.read_text(), image_base + "@sha256:previous\n")
        state = self.continuation()
        self.assertEqual(state["deploy_mark"]["state"], "deployed")
        self.assertEqual(state["deploy_mark"]["image"], image_base + "@sha256:built")
        self.assertEqual(state["chain_candidates"], [])
        for number, digest in enumerate(("second", "third"), start=1):
            with self.subTest(candidate=digest):
                result = self.candidate_launch(digest=digest)
                self.successful(result)
                self.assertIn("replacement candidate: the Job runs the earlier candidate", result.stdout)
                self.assertEqual(pointer.read_text(), image_base + "@sha256:previous\n")
                earlier = ["built", "second"][:number]
                self.assertEqual(self.continuation()["chain_candidates"],
                                 [image_base + "@sha256:" + name for name in earlier])
        # The third candidate resumed: the next upgrade starts an empty list,
        # and the image that went live is the one before it.
        self.successful(self.run_phases(extra="resume_evidence_fixture; record_resume_completion",
                                        IMAGE_REF=image_base + "@sha256:third",
                                        LADDER_GENERATION=self.continuation()["generation"]))
        result = self.candidate_launch("25-dry-run.sh", digest="fourth")
        self.successful(result)
        self.assertEqual(self.continuation()["chain_candidates"], [])
        self.assertEqual(pointer.read_text(), image_base + "@sha256:third\n")
        self.assertIn("recorded previous immutable image " + image_base + "@sha256:third", result.stdout)

    def test_missing_empty_or_linked_pointer_for_an_earlier_candidate_ends_the_launch(self):
        self.successful(self.candidate_launch())
        pointer = self.records / "previous-image.txt"
        target = self.root / "elsewhere.txt"
        target.write_text(image_base + "@sha256:previous\n")
        for shape in ("missing", "empty", "link"):
            with self.subTest(shape=shape):
                pointer.unlink(missing_ok=True)
                if shape == "empty":
                    pointer.write_text("")
                elif shape == "link":
                    pointer.symlink_to(target)
                self.log.write_text("")
                result = self.candidate_launch(digest="second")
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("an earlier candidate of this upgrade that never resumed, and previous-image.txt "
                              "is missing, empty or a link", result.stdout + result.stderr)
                self.assertNotIn("run jobs deploy", self.log.read_text())
                self.assertEqual(pointer.exists() or pointer.is_symlink(), shape != "missing")
                if shape == "empty":
                    self.assertEqual(pointer.read_text(), "")
                self.assertEqual(pointer.is_symlink(), shape == "link")
                self.assertEqual(target.read_text(), image_base + "@sha256:previous\n")

    def test_a_job_image_set_by_hand_is_recorded_as_the_previous_image(self):
        self.successful(self.candidate_launch())
        hand = image_base + "@sha256:hand"
        Path(self.env["FAKE_JOB_IMAGE_FILE"]).write_text(hand + "\n")
        result = self.candidate_launch("25-dry-run.sh", digest="second")
        self.successful(result)
        self.assertIn("recorded previous immutable image " + hand, result.stdout)
        self.assertEqual((self.records / "previous-image.txt").read_text(), hand + "\n")

    def test_a_list_that_is_not_image_references_is_refused(self):
        self.successful(self.candidate_launch())
        state_path = self.records / "ladder-continuation.json"
        good = self.continuation()
        for value in ("not a list", {}, [1], ["test-image@sha256:other"], [image_base + ":latest"], None):
            with self.subTest(value=value):
                state_path.write_text(json.dumps({**good, "chain_candidates": value}))
                self.log.write_text("")
                result = self.candidate_launch("25-dry-run.sh", digest="second")
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("chain_candidates is not a list of image references", result.stdout + result.stderr)
                self.assertNotIn("Traceback", result.stdout + result.stderr)
                self.assertEqual(self.continuation()["generation"], good["generation"])
                self.assertNotIn("scheduler jobs pause", self.log.read_text())

    def test_a_deploy_cut_after_the_job_changed_is_found_deployed_by_the_next_launch(self):
        pointer = self.records / "previous-image.txt"
        result = self.candidate_launch(FAKE_DEPLOY="lost")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        first = self.continuation()
        self.assertEqual(first["deploy_mark"], {"state": "pending", "image": image_base + "@sha256:built",
                                                "previous": image_base + "@sha256:previous"})
        self.log.write_text("")
        result = self.candidate_launch(digest="second")
        self.successful(result)
        self.assertIn("settled the interrupted deploy: the Job runs " + image_base + "@sha256:built", result.stdout)
        self.assertEqual(self.continuation()["chain_candidates"], [image_base + "@sha256:built"])
        self.assertEqual(pointer.read_text(), image_base + "@sha256:previous\n")
        # The Job was read before the new generation was prepared.
        log = self.log.read_text()
        self.assertLess(log.index("gcloud run jobs describe pmax-pack-daily"), log.index("gcloud scheduler jobs pause"))

    def test_a_failed_deploy_is_cleared_and_never_joins_the_list(self):
        result = self.candidate_launch(FAKE_DEPLOY="failed")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertEqual(self.continuation()["deploy_mark"]["state"], "pending")
        # The mark stays until a launch has read the Job: phase 25 refuses to
        # prepare over it when nothing settled it.
        result = self.run_phases(extra='_ladder_continuation prepare', PMAX_FORCE_BUILD="1")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("pending deploy or resume mark", result.stderr)
        result = self.candidate_launch("25-dry-run.sh", digest="second")
        self.successful(result)
        state = self.continuation()
        self.assertEqual(state["chain_candidates"], [])
        self.assertNotIn("deploy_mark", state)
        self.assertIn("recorded previous immutable image " + image_base + "@sha256:previous", result.stdout)

    def test_a_job_on_neither_image_of_an_interrupted_deploy_refuses(self):
        self.candidate_launch(FAKE_DEPLOY="failed")
        before = (self.records / "ladder-continuation.json").read_bytes()
        Path(self.env["FAKE_JOB_IMAGE_FILE"]).write_text(image_base + "@sha256:hand\n")
        result = self.candidate_launch("25-dry-run.sh", digest="second")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("neither the candidate of the interrupted deploy", result.stdout + result.stderr)
        self.assertEqual((self.records / "ladder-continuation.json").read_bytes(), before)

    def test_the_deploy_is_marked_deployed_only_once_the_job_runs_the_candidate(self):
        # The read-back names the image: a Job that answers on another image
        # leaves the mark pending, and the next launch settles it by the Job,
        # which runs neither image here.
        result = self.candidate_launch(FAKE_DEPLOY="other")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("the job does not run the candidate's image", result.stdout + result.stderr)
        self.assertEqual(self.continuation()["deploy_mark"]["state"], "pending")
        result = self.candidate_launch("25-dry-run.sh", digest="second")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("the Job runs " + image_base + "@sha256:other: neither", result.stdout + result.stderr)

    def resumed_without_record(self, **env):
        """Launches 1 and 2 of an upgrade; launch 2's resume took effect and the
        launch stopped before its completion record. FAKE_RESUME=failed: the
        resume itself failed."""
        requested = self.built_here()
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_IMAGE_REF=requested))
        resume = self.root / "phase95"
        resume.mkdir()
        shutil.copy2(phases / "95-resume.sh", resume / "95-resume.sh")
        (resume / "release-proof.sh").write_text("release_proof_before_resume() { :; }\n")
        result = self.run_phases("25-dry-run.sh", "50-build-deploy.sh",
                                 PMAX_IMAGE_REF=requested, PMAX_SIGNED_REVIEW="signed", FAKE_ROWS="12",
                                 extra='validate_alert_proof() { :; }; resume_evidence_fixture; source "$PHASE95"',
                                 PHASE95=str(resume / "95-resume.sh"), **env)
        self.assertEqual(result.returncode, 1 if env else 0, result.stdout + result.stderr)
        # The mark is in place before the resume is sent, so a failed resume leaves it too.
        state = self.continuation()
        self.assertEqual(state["resume_mark"]["image"], requested)
        self.assertFalse((self.records / "resume-evidence-sha256-built.json").exists())
        return state

    def test_a_resume_cut_before_its_record_is_recorded_before_any_generation_starts(self):
        resumed = self.resumed_without_record()
        self.log.write_text("")
        result = self.candidate_launch("25-dry-run.sh", digest="second")
        self.successful(result)
        record = json.loads((self.records / "resume-evidence-sha256-built.json").read_text())
        self.assertEqual((record["generation"], record["resumed"]), (resumed["generation"], True))
        self.assertIn("observation_gate", record)
        state = self.continuation()
        self.assertNotEqual(state["generation"], resumed["generation"])
        self.assertEqual(state["chain_candidates"], [])
        log = self.log.read_text()
        self.assertLess(log.index("gcloud scheduler jobs describe"), log.index("gcloud scheduler jobs pause"))

    def test_a_resume_that_did_not_take_effect_is_cleared_and_a_failed_read_refuses(self):
        resumed = self.resumed_without_record(FAKE_RESUME="failed")
        self.assertEqual(Path(self.env["FAKE_SCHEDULER_FILE"]).read_text(), "PAUSED\n")
        state_path = self.records / "ladder-continuation.json"
        before = state_path.read_bytes()
        result = self.candidate_launch("25-dry-run.sh", digest="second", FAKE_SCHEDULER_READ="fail")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertEqual(state_path.read_bytes(), before)
        self.assertFalse((self.records / "resume-evidence-sha256-built.json").exists())
        result = self.candidate_launch("25-dry-run.sh", digest="second")
        self.successful(result)
        self.assertIn("did not take effect", result.stdout)
        self.assertFalse((self.records / "resume-evidence-sha256-built.json").exists())
        state = self.continuation()
        self.assertNotEqual(state["generation"], resumed["generation"])
        self.assertEqual(state["chain_candidates"], [image_base + "@sha256:built"])

    # The completion archive and the resume mark.
    def marked_for_resume(self):
        """An upgrade generation bound to the candidate, its resume marked."""
        requested = self.built_here()
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_IMAGE_REF=requested))
        generation = self.continuation()["generation"]
        self.successful(self.run_phases(extra="resume_evidence_fixture; mark_ladder_resume", IMAGE_REF=requested,
                                        LADDER_GENERATION=generation))
        self.assertIn("resume_mark", self.continuation())
        return requested, generation

    def test_a_cut_completion_archive_is_written_again_and_a_foreign_one_refuses(self):
        requested, generation = self.marked_for_resume()
        archive = self.records / f"resume-evidence-sha256-built-{generation}.json"
        current = self.records / "resume-evidence-sha256-built.json"
        foreign = json.dumps({"image_digest": requested, "generation": "e" * 32, "resumed": True,
                              "next_anchor_candidate": {"anchor_digest": requested}})
        elsewhere = self.root / "elsewhere.json"
        for shape in ("empty", "partial", "foreign", "link"):
            with self.subTest(shape=shape):
                archive.unlink(missing_ok=True)
                current.unlink(missing_ok=True)
                state_path = self.records / "ladder-continuation.json"
                if "resume_mark" not in self.continuation():
                    self.successful(self.run_phases(extra="resume_evidence_fixture; mark_ladder_resume", IMAGE_REF=requested,
                                                    LADDER_GENERATION=generation))
                if shape == "empty":
                    archive.write_bytes(b"")
                elif shape == "partial":
                    archive.write_text('{"alert_confirmed_at": "", "generation": "' + generation)
                elif shape == "foreign":
                    archive.write_text(foreign)
                else:
                    elsewhere.write_text(foreign)
                    archive.symlink_to(elsewhere)
                before = state_path.read_bytes()
                result = self.run_phases(extra="resume_evidence_fixture; record_resume_completion", IMAGE_REF=requested,
                                         LADDER_GENERATION=generation)
                if shape in ("empty", "partial"):
                    # A cut write holds no record: it is written again from this state.
                    self.successful(result)
                    record = json.loads(archive.read_text())
                    self.assertEqual((record["image_digest"], record["generation"], record["resumed"]),
                                     (requested, generation, True))
                    self.assertEqual(current.read_bytes(), archive.read_bytes())
                    self.assertNotIn("resume_mark", self.continuation())
                else:
                    self.assertNotEqual(result.returncode, 0, result.stdout)
                    self.assertIn("completion archive", result.stdout + result.stderr)
                    self.assertNotIn("Traceback", result.stdout + result.stderr)
                    self.assertFalse(current.exists())
                    self.assertEqual(state_path.read_bytes(), before)
                    self.assertEqual(elsewhere.read_text() if shape == "link" else archive.read_text(), foreign)
        # A complete archive is used as it is, and no staged file is left behind.
        archive.unlink()
        current.unlink(missing_ok=True)
        self.successful(self.run_phases(extra="resume_evidence_fixture; mark_ladder_resume", IMAGE_REF=requested,
                                        LADDER_GENERATION=generation))
        self.successful(self.run_phases(extra="resume_evidence_fixture; record_resume_completion", IMAGE_REF=requested,
                                        LADDER_GENERATION=generation))
        kept = archive.read_bytes()
        self.successful(self.run_phases(extra="resume_evidence_fixture; record_resume_completion", IMAGE_REF=requested,
                                        LADDER_GENERATION=generation))
        self.assertEqual((archive.read_bytes(), current.read_bytes()), (kept, kept))
        self.assertEqual([item.name for item in self.records.iterdir() if item.name.startswith(".")], [])

    def foreign_anchor_records(self, requested, generation):
        """Records whose image, generation and resume are this resume's and
        whose next anchor candidate or fields are not: another digest and
        commit, an empty candidate, a field missing. The last is whole."""
        gate_path = self.records / "observation-gate-sha256-built.json"
        proof = self.records / "alert-proof-sha256-built.json"
        gate = json.loads(gate_path.read_text())
        # Whole: this resume's own alert proof and gate, by their paths and the
        # sha256 of their bytes.
        whole = {**whole_completion(requested, generation), "observation_gate": gate,
                 "alert_proof_record": str(proof), "alert_proof_sha256": sha256(proof),
                 "observation_gate_record": str(gate_path), "observation_gate_sha256": sha256(gate_path)}
        lacking = dict(whole)
        del lacking["alert_confirmed_at"]
        return {"another anchor": {**whole, "next_anchor_candidate": {
                    "anchor_digest": image_base + "@sha256:other", "anchor_source_commit": "b" * 40}},
                "an empty anchor": {**whole, "next_anchor_candidate": {}},
                "a field missing": lacking}, whole

    def test_a_completion_archive_with_another_next_anchor_is_never_installed(self):
        # Nothing of such an archive is installed or printed: it stays for
        # diagnosis, and the resume mark stays for the next launch.
        requested, generation = self.marked_for_resume()
        archive = self.records / f"resume-evidence-sha256-built-{generation}.json"
        current = self.records / "resume-evidence-sha256-built.json"
        state_path = self.records / "ladder-continuation.json"
        complete = dict(extra="resume_evidence_fixture; record_resume_completion", IMAGE_REF=requested,
                        LADDER_GENERATION=generation)
        foreign, whole = self.foreign_anchor_records(requested, generation)
        for shape, record in foreign.items():
            with self.subTest(shape=shape):
                archive.write_text(json.dumps(record))
                before = (state_path.read_bytes(), archive.read_bytes())
                result = self.run_phases(**complete)
                output = result.stdout + result.stderr
                self.assertNotEqual(result.returncode, 0, output)
                self.assertIn(f"the completion archive {archive.name}", output)
                self.assertNotIn("Traceback", output)
                self.assertNotIn("anchor_digest=", output)
                self.assertFalse(current.exists())
                self.assertEqual((state_path.read_bytes(), archive.read_bytes()), before)
                self.assertIn("resume_mark", self.continuation())
        # The whole record of this resume is used as it is.
        archive.write_text(json.dumps(whole))
        result = self.run_phases(**complete)
        self.successful(result)
        self.assertIn(f"anchor_digest={requested}\nanchor_source_commit={'a' * 40}\n", result.stdout)
        self.assertEqual(current.read_bytes(), archive.read_bytes())
        self.assertNotIn("resume_mark", self.continuation())

    def test_a_current_completion_record_with_another_next_anchor_completes_nothing(self):
        # The next launch stops on such a record before it settles the mark
        # or starts a generation: the generation is not taken as completed.
        requested, generation = self.marked_for_resume()
        current = self.records / "resume-evidence-sha256-built.json"
        state_path = self.records / "ladder-continuation.json"
        foreign, _ = self.foreign_anchor_records(requested, generation)
        for shape, record in foreign.items():
            with self.subTest(shape=shape):
                current.write_text(json.dumps(record))
                before = state_path.read_bytes()
                result = self.candidate_launch("25-dry-run.sh", digest="second")
                output = result.stdout + result.stderr
                self.assertNotEqual(result.returncode, 0, output)
                self.assertIn("invalid continuation completion evidence: " + current.name, output)
                self.assertNotIn("Traceback", output)
                self.assertEqual(state_path.read_bytes(), before)

    def test_phase95_checks_its_continuation_and_evidence_before_the_retry_update(self):
        # Without the continuation of this launch, or with an alert proof of
        # another generation or behind a link, the Scheduler is not changed.
        requested = self.built_here()
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_IMAGE_REF=requested))
        resume = self.root / "phase95"
        resume.mkdir()
        shutil.copy2(phases / "95-resume.sh", resume / "95-resume.sh")
        (resume / "release-proof.sh").write_text("release_proof_before_resume() { :; }\n")
        state_path = self.records / "ladder-continuation.json"
        proof = self.records / "alert-proof-sha256-built.json"
        for case, step in (
                ("an alert proof of another generation",
                 'printf \'{"image_digest": "%s", "generation": "%s"}\' "$IMAGE_REF" '
                 '"eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee" >"$ALERT_PROOF_RECORD"'),
                ("an alert proof behind a link",
                 'mv "$ALERT_PROOF_RECORD" "$ROOT/proof.json"; ln -s "$ROOT/proof.json" "$ALERT_PROOF_RECORD"'),
                ("no continuation", 'rm "$ROOT/deployments/$PROJECT/ladder-continuation.json"')):
            with self.subTest(case=case):
                proof.unlink(missing_ok=True)
                self.log.write_text("")
                before = state_path.read_bytes()
                result = self.run_phases("25-dry-run.sh", "50-build-deploy.sh",
                                         PMAX_IMAGE_REF=requested, PMAX_SIGNED_REVIEW="signed", FAKE_ROWS="12",
                                         extra='validate_alert_proof() { :; }; resume_evidence_fixture; '
                                               + step + '; source "$PHASE95"',
                                         PHASE95=str(resume / "95-resume.sh"))
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("could not mark the resume", result.stdout + result.stderr)
                self.assertNotIn("scheduler jobs update", self.log.read_text())
                self.assertNotIn("scheduler jobs resume", self.log.read_text())
                if case != "no continuation":
                    self.assertNotIn("resume_mark", self.continuation())
                    self.assertEqual(self.continuation()["generation"], json.loads(before)["generation"])

    def test_the_mark_checks_the_full_continuation_and_the_evidence_it_names(self):
        requested = self.built_here()
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_IMAGE_REF=requested))
        state_path = self.records / "ladder-continuation.json"
        state = self.continuation()
        baseline = self.records / state["baselines"]["1"]
        aside = self.root / "baseline-aside.json"
        proof = self.records / "alert-proof-sha256-built.json"
        values = {"IMAGE_REF": requested, "LADDER_GENERATION": state["generation"]}
        regenerate = ('python3 -c \'import json, sys; p = sys.argv[1]; d = json.load(open(p)); '
                      'd["baseline_path"] = d["baseline_path"].replace(sys.argv[2], "e" * 32); '
                      'json.dump(d, open(p, "w"))\' "$OBSERVATION_GATE_RECORD" "$LADDER_GENERATION"')
        cases = (
            ("the first-pass baseline is gone", "", lambda: baseline.rename(aside), lambda: aside.rename(baseline)),
            ("the earlier candidates are not a list", "",
             lambda: state_path.write_text(json.dumps({**state, "chain_candidates": "none"})),
             lambda: state_path.write_text(json.dumps(state))),
            ("an alert proof of another generation",
             'printf \'{"image_digest": "%s", "generation": "%s"}\' "$IMAGE_REF" '
             '"eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee" >"$ALERT_PROOF_RECORD"', None, None),
            ("an alert proof behind a link",
             'mv "$ALERT_PROOF_RECORD" "$ROOT/proof.json"; ln -s "$ROOT/proof.json" "$ALERT_PROOF_RECORD"',
             None, None),
            ("no confirmation time", "ALERT_CONFIRMED_AT=''", None, None),
            ("an upgrade without its observation gate", "OBSERVATION_GATE_RECORD=''", None, None),
            ("a gate against another generation's baseline", regenerate, None, None))
        for case, step, change, restore in cases:
            with self.subTest(case=case):
                proof.unlink(missing_ok=True)
                if change:
                    change()
                before = state_path.read_bytes()
                result = self.run_phases(extra="resume_evidence_fixture; " + (step + "; " if step else "")
                                               + "mark_ladder_resume", **values)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("could not mark the resume", result.stdout + result.stderr)
                self.assertNotIn("Traceback", result.stdout + result.stderr)
                self.assertEqual(state_path.read_bytes(), before)
                if restore:
                    restore()
        proof.unlink(missing_ok=True)
        self.successful(self.run_phases(extra="resume_evidence_fixture; mark_ladder_resume", **values))
        self.assertEqual(self.continuation()["resume_mark"], {
            "image": requested, "generation": state["generation"], "alert_proof_record": str(proof),
            "alert_confirmed_at": "2026-08-20T09:00:00Z",
            "observation_gate_record": str(self.records / "observation-gate-sha256-built.json"),
            "alert_proof_sha256": sha256(proof),
            "observation_gate_sha256": sha256(self.records / "observation-gate-sha256-built.json")})

    def test_the_resume_needs_the_continuation_of_this_generation_and_image(self):
        requested = image_base + "@sha256:built"
        state_path = self.records / "ladder-continuation.json"
        # No continuation at all: nothing is marked and nothing is written.
        result = self.run_phases(extra="mark_ladder_resume", IMAGE_REF=requested, LADDER_GENERATION="f" * 32)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("could not mark the resume", result.stdout + result.stderr)
        self.assertFalse(state_path.exists())
        self.built_here()
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_IMAGE_REF=requested))
        generation = self.continuation()["generation"]
        for name, values in (("another generation", {"IMAGE_REF": requested, "LADDER_GENERATION": "e" * 32}),
                             ("another image", {"IMAGE_REF": image_base + "@sha256:other",
                                                "LADDER_GENERATION": generation}),
                             ("no generation", {"IMAGE_REF": requested, "LADDER_GENERATION": ""})):
            with self.subTest(case=name):
                before = state_path.read_bytes()
                result = self.run_phases(extra="mark_ladder_resume", **values)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertEqual(state_path.read_bytes(), before)
        # Phase 95 of the signed launch, its continuation gone before the
        # resume: the Scheduler is not resumed.
        resume = self.root / "phase95"
        resume.mkdir()
        shutil.copy2(phases / "95-resume.sh", resume / "95-resume.sh")
        (resume / "release-proof.sh").write_text("release_proof_before_resume() { :; }\n")
        self.log.write_text("")
        result = self.run_phases("25-dry-run.sh", "50-build-deploy.sh",
                                 PMAX_IMAGE_REF=requested, PMAX_SIGNED_REVIEW="signed", FAKE_ROWS="12",
                                 extra='validate_alert_proof() { :; }; resume_evidence_fixture; '
                                       'rm "$ROOT/deployments/$PROJECT/ladder-continuation.json"; '
                                       'source "$PHASE95"',
                                 PHASE95=str(resume / "95-resume.sh"))
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("could not mark the resume", result.stdout + result.stderr)
        self.assertNotIn("scheduler jobs resume", self.log.read_text())

    # The evidence a resume names, bound by its bytes.
    def test_an_upgrade_completion_record_without_its_observation_gate_completes_nothing(self):
        requested, generation = self.marked_for_resume()
        self.successful(self.run_phases(extra="resume_evidence_fixture; record_resume_completion",
                                        IMAGE_REF=requested, LADDER_GENERATION=generation))
        current = self.records / "resume-evidence-sha256-built.json"
        state_path = self.records / "ladder-continuation.json"
        whole = json.loads(current.read_text())
        self.assertEqual((whole["alert_proof_sha256"], whole["observation_gate_sha256"]),
                         (sha256(self.records / "alert-proof-sha256-built.json"),
                          sha256(self.records / "observation-gate-sha256-built.json")))
        # Without its gate, in the shape of a first install's record, the
        # upgrade did not complete, and the next launch stops.
        current.write_text(json.dumps({name: value for name, value in whole.items()
                                       if name not in ("observation_gate", "observation_gate_record",
                                                       "observation_gate_sha256")}))
        before = state_path.read_bytes()
        result = self.candidate_launch("25-dry-run.sh", digest="second")
        output = result.stdout + result.stderr
        self.assertNotEqual(result.returncode, 0, output)
        self.assertIn("invalid continuation completion evidence: " + current.name
                      + " lacks the observation gate of the upgrade", output)
        self.assertNotIn("Traceback", output)
        self.assertEqual(state_path.read_bytes(), before)
        # A record written before the evidence was bound by its bytes, with
        # its gate, still completes the generation.
        current.write_text(json.dumps({name: value for name, value in whole.items()
                                       if name not in ("alert_proof_sha256", "observation_gate_record",
                                                       "observation_gate_sha256")}))
        self.successful(self.candidate_launch("25-dry-run.sh", digest="second"))
        self.assertNotEqual(self.continuation()["generation"], generation)

    def test_a_completion_archive_of_other_evidence_or_empty_readings_is_never_installed(self):
        requested, generation = self.marked_for_resume()
        archive = self.records / f"resume-evidence-sha256-built-{generation}.json"
        current = self.records / "resume-evidence-sha256-built.json"
        state_path = self.records / "ladder-continuation.json"
        _, whole = self.foreign_anchor_records(requested, generation)
        empty = {**whole["observation_gate"], "before": {}, "active": {}, "after": {}}
        complete = dict(extra="resume_evidence_fixture; record_resume_completion", IMAGE_REF=requested,
                        LADDER_GENERATION=generation)
        for shape, record in {
                "an alert proof of the same name in another folder": {
                    **whole, "alert_proof_record": str(self.root / "elsewhere" / "alert-proof-sha256-built.json")},
                "a gate of empty readings": {**whole, "observation_gate": empty},
                "another confirmation time": {**whole, "alert_confirmed_at": "2026-08-20T09:30:00Z"},
                "other alert proof bytes": {**whole, "alert_proof_sha256": "0" * 64},
                "other gate bytes": {**whole, "observation_gate_sha256": "0" * 64}}.items():
            with self.subTest(shape=shape):
                archive.write_text(json.dumps(record))
                before = (state_path.read_bytes(), archive.read_bytes())
                result = self.run_phases(**complete)
                output = result.stdout + result.stderr
                self.assertNotEqual(result.returncode, 0, output)
                self.assertIn(f"the completion archive {archive.name}", output)
                self.assertNotIn("Traceback", output)
                self.assertNotIn("anchor_digest=", output)
                self.assertFalse(current.exists())
                self.assertEqual((state_path.read_bytes(), archive.read_bytes()), before)
                self.assertIn("resume_mark", self.continuation())
        archive.write_text(json.dumps(whole))
        self.successful(self.run_phases(**complete))
        self.assertEqual(current.read_bytes(), archive.read_bytes())
        self.assertNotIn("resume_mark", self.continuation())

    def test_the_mark_binds_the_alert_proof_and_gate_bytes_phase_95_checked(self):
        requested = self.built_here()
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PMAX_IMAGE_REF=requested))
        state_path = self.records / "ladder-continuation.json"
        values = {"IMAGE_REF": requested, "LADDER_GENERATION": self.continuation()["generation"]}
        rewrite = ('python3 -c \'import json, sys; p = sys.argv[1]; d = json.load(open(p)); '
                   'd.update(json.loads(sys.argv[2])); json.dump(d, open(p, "w"))\' "$OBSERVATION_GATE_RECORD" ')
        for case, step, reason in (
                ("an alert proof reduced to its image and generation after phase 95 checked it",
                 'printf \'{"image_digest": "%s", "generation": "%s", "failed_execution_id": "e-1"}\' '
                 '"$IMAGE_REF" "$LADDER_GENERATION" >"$ROOT/checked.json"; '
                 'ALERT_PROOF_SHA256="$(sha256_of "$ROOT/checked.json")"',
                 "holds other bytes than the ones phase 95 checked"),
                ("a gate of empty readings",
                 rewrite + '\'{"before": {}, "active": {}, "after": {}}\'; '
                 'OBSERVATION_GATE_SHA256="$(sha256_of "$OBSERVATION_GATE_RECORD")"',
                 "holds a before, active or after reading that is not an observation triple"),
                ("a gate whose after reading fell below its first-pass reading",
                 rewrite + '\'{"after": {"row_count": "9", "observed_days": "2"}}\'; '
                 'OBSERVATION_GATE_SHA256="$(sha256_of "$OBSERVATION_GATE_RECORD")"',
                 "holds an after reading below its first-pass reading"),
                ("a gate changed after phase 95 wrote it",
                 rewrite + '\'{"after": {"row_count": "11", "observed_days": "2", '
                           '"latest_observed_day": "2026-08-19"}}\'',
                 "holds other bytes than the ones phase 95 wrote"),
                ("no sha256 of the alert proof", "ALERT_PROOF_SHA256=''",
                 "names no sha256 of the alert proof"),
                ("no sha256 of the gate", "OBSERVATION_GATE_SHA256=''",
                 "names no sha256 of the observation gate")):
            with self.subTest(case=case):
                before = state_path.read_bytes()
                result = self.run_phases(extra="resume_evidence_fixture; " + step + "; mark_ladder_resume", **values)
                output = result.stdout + result.stderr
                self.assertNotEqual(result.returncode, 0, output)
                self.assertIn("could not mark the resume", output)
                self.assertIn(reason, output)
                self.assertNotIn("Traceback", output)
                self.assertEqual(state_path.read_bytes(), before)

    def test_evidence_put_in_place_after_the_mark_stops_phase_95s_completion(self):
        requested, generation = self.marked_for_resume()
        state_path = self.records / "ladder-continuation.json"
        archive = self.records / f"resume-evidence-sha256-built-{generation}.json"
        current = self.records / "resume-evidence-sha256-built.json"
        for case, step in (
                ("another alert proof with its own sha256",
                 'printf \'{"image_digest": "%s", "generation": "%s", "note": "other"}\' "$IMAGE_REF" '
                 '"$LADDER_GENERATION" >"$ALERT_PROOF_RECORD"; '
                 'ALERT_PROOF_SHA256="$(sha256_of "$ALERT_PROOF_RECORD")"'),
                ("another gate with its own sha256",
                 'python3 -c \'import json, sys; p = sys.argv[1]; d = json.load(open(p)); d["after"]["row_count"] = "11"; '
                 'json.dump(d, open(p, "w"))\' "$OBSERVATION_GATE_RECORD"; '
                 'OBSERVATION_GATE_SHA256="$(sha256_of "$OBSERVATION_GATE_RECORD")"'),
                ("another alert proof under the marked sha256",
                 'printf \'{"generation": "%s", "image_digest": "%s"}\' "$LADDER_GENERATION" "$IMAGE_REF" '
                 '>"$ALERT_PROOF_RECORD"')):
            with self.subTest(path="phase 95", case=case):
                before = state_path.read_bytes()
                result = self.run_phases(extra="resume_evidence_fixture; " + step + "; record_resume_completion",
                                         IMAGE_REF=requested, LADDER_GENERATION=generation)
                output = result.stdout + result.stderr
                self.assertNotEqual(result.returncode, 0, output)
                self.assertNotIn("Traceback", output)
                self.assertEqual(state_path.read_bytes(), before)
                self.assertFalse(archive.exists() or current.exists())

    def test_evidence_put_in_place_after_the_mark_stops_the_next_launchs_completion(self):
        # The next launch completes a resume cut before its record.
        resumed = self.resumed_without_record()
        state_path = self.records / "ladder-continuation.json"
        current = self.records / "resume-evidence-sha256-built.json"
        mark = resumed["resume_mark"]
        proof, gate = Path(mark["alert_proof_record"]), Path(mark["observation_gate_record"])
        self.assertEqual((sha256(proof), sha256(gate)), (mark["alert_proof_sha256"], mark["observation_gate_sha256"]))
        originals = {proof: proof.read_bytes(), gate: gate.read_bytes()}
        empty = {**json.loads(originals[gate]), "before": {}, "active": {}, "after": {}}
        for case, path, text in (("other alert proof bytes", proof, originals[proof].decode() + " "),
                                 ("a gate of empty readings", gate, json.dumps(empty))):
            with self.subTest(path="next launch", case=case):
                path.write_text(text)
                before = state_path.read_bytes()
                result = self.candidate_launch("25-dry-run.sh", digest="second")
                output = result.stdout + result.stderr
                self.assertNotEqual(result.returncode, 0, output)
                self.assertIn("could not record the completion of the interrupted resume", output)
                self.assertNotIn("Traceback", output)
                self.assertEqual(state_path.read_bytes(), before)
                self.assertFalse((self.records / "resume-evidence-sha256-built.json").exists())
                path.write_bytes(originals[path])
        # A current record whose clearing alone was lost clears the mark only
        # when it names the evidence the mark names.
        record = {"image_digest": mark["image"], "generation": mark["generation"], "resumed": True,
                  "resumed_at": "2026-08-20T09:01:00+00:00",
                  **{name: mark[name] for name in ("alert_proof_record", "alert_confirmed_at", "alert_proof_sha256",
                                                    "observation_gate_record", "observation_gate_sha256")},
                  "observation_gate": json.loads(originals[gate]),
                  "next_anchor_candidate": {"anchor_digest": mark["image"], "anchor_source_commit": "a" * 40}}
        for name, other in (("alert_confirmed_at", "2026-08-20T09:30:00Z"), ("alert_proof_sha256", "0" * 64),
                            ("observation_gate_sha256", "0" * 64)):
            with self.subTest(path="lost clearing", field=name):
                current.write_text(json.dumps({**record, name: other}))
                before = state_path.read_bytes()
                result = self.candidate_launch("25-dry-run.sh", digest="second")
                output = result.stdout + result.stderr
                self.assertNotEqual(result.returncode, 0, output)
                self.assertIn(f"the completion record {current.name} names {name} ", output)
                self.assertIn("the resume mark names; the mark is kept", output)
                self.assertNotIn("Traceback", output)
                self.assertEqual(state_path.read_bytes(), before)
        current.write_text(json.dumps(record))
        self.successful(self.candidate_launch("25-dry-run.sh", digest="second"))
        state = self.continuation()
        self.assertNotIn("resume_mark", state)
        self.assertNotEqual(state["generation"], resumed["generation"])

    def roll_back(self, scheduler, anchor=True):
        """The rollback route as far as the Job and the Scheduler go: the Job
        back on the image from before the upgrade, which previous-image.txt
        names, rollback-anchor.txt written at step 0, the Scheduler as given."""
        Path(self.env["FAKE_JOB_IMAGE_FILE"]).write_text(image_base + "@sha256:previous\n")
        Path(self.env["FAKE_SCHEDULER_FILE"]).write_text(scheduler + "\n")
        self.assertEqual((self.records / "previous-image.txt").read_text(), image_base + "@sha256:previous\n")
        if anchor:
            (self.records / "rollback-anchor.txt").write_text(
                f"anchor_digest={image_base}@sha256:previous\nanchor_source_commit={'b' * 40}\n")

    def reconcile(self):
        return self.run_phases(extra="reconcile_ladder_marks", FAKE_JOB_FOLLOWS_DEPLOY="1")

    def test_a_rollback_after_a_cut_resume_records_no_completion_and_abandons_the_generation(self):
        resumed = self.resumed_without_record(FAKE_RESUME="failed")
        state_path = self.records / "ladder-continuation.json"
        # Without rollback-anchor.txt the image from before the upgrade is not
        # recorded twice: a running Scheduler beside another Job image refuses.
        self.roll_back("ENABLED", anchor=False)
        before = state_path.read_bytes()
        result = self.reconcile()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("neither that image nor the image from before the upgrade", result.stdout + result.stderr)
        self.assertEqual(state_path.read_bytes(), before)
        self.roll_back("ENABLED")
        result = self.reconcile()
        self.successful(result)
        self.assertIn("the upgrade was rolled back", result.stdout)
        self.assertFalse((self.records / "resume-evidence-sha256-built.json").exists())
        self.assertEqual(list(self.records.glob("resume-evidence-*")), [])
        state = self.continuation()
        self.assertEqual(state["generation"], resumed["generation"])
        self.assertNotIn("resume_mark", state)
        self.assertEqual(state["abandoned"]["anchor"], image_base + "@sha256:previous")
        # The next upgrade's launch neither reuses the abandoned image nor needs
        # a forced build: phase 25 starts a new generation and keeps the
        # candidate the Job ran in its list.
        result = self.run_phases(extra="resolve_ladder_image; printf 'IMAGE=%s\\n' \"$LADDER_CONTINUATION_IMAGE_REF\"")
        self.successful(result)
        self.assertIn("IMAGE=\n", result.stdout)
        result = self.candidate_launch("25-dry-run.sh")
        self.successful(result)
        state = self.continuation()
        self.assertNotEqual(state["generation"], resumed["generation"])
        self.assertNotIn("abandoned", state)
        self.assertIsNone(state["image_ref"])
        self.assertEqual(state["chain_candidates"], [image_base + "@sha256:built"])
        self.assertEqual((self.records / "previous-image.txt").read_text(), image_base + "@sha256:previous\n")

    def test_a_rollback_after_a_cut_replacement_deploy_clears_the_mark_and_keeps_the_list(self):
        self.successful(self.candidate_launch())
        result = self.candidate_launch(digest="second", FAKE_DEPLOY="lost")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        replacement = self.continuation()
        self.assertEqual(replacement["deploy_mark"], {"state": "pending", "image": image_base + "@sha256:second",
                                                      "previous": image_base + "@sha256:built"})
        # Rollback steps 1 to 6: the Job is back on the anchor, the Scheduler
        # still paused. The deploy is not in effect; the earlier candidate stays.
        self.roll_back("PAUSED")
        result = self.reconcile()
        self.successful(result)
        state = self.continuation()
        self.assertNotIn("deploy_mark", state)
        self.assertNotIn("abandoned", state)
        self.assertEqual(state["generation"], replacement["generation"])
        self.assertEqual(state["chain_candidates"], [image_base + "@sha256:built"])
        # Step 7 resumed the Scheduler: the rollback is done.
        self.roll_back("ENABLED")
        self.successful(self.reconcile())
        self.assertEqual(self.continuation()["abandoned"]["anchor"], image_base + "@sha256:previous")
        self.successful(self.candidate_launch("25-dry-run.sh"))
        state = self.continuation()
        self.assertNotEqual(state["generation"], replacement["generation"])
        self.assertEqual(state["chain_candidates"], [image_base + "@sha256:built"])
        self.assertEqual((self.records / "previous-image.txt").read_text(), image_base + "@sha256:previous\n")

    def record_rollback(self, **env):
        """The rollback route's last launch: PMAX_ROLLED_BACK_TO names the
        image the rollback put back, no phase is confirmed, input is closed."""
        return self.run_phases(extra="reconcile_ladder_marks </dev/null", FAKE_JOB_FOLLOWS_DEPLOY="1",
                               **{"PMAX_ROLLED_BACK_TO": image_base + "@sha256:previous",
                                  "PMAX_CONFIRMED_PHASES": "", **env})

    def test_a_rollback_of_a_deploy_cut_before_the_job_changed_is_recorded_and_the_next_upgrade_starts_anew(self):
        # The first deploy of the upgrade is refused: the Job never changed.
        self.assertNotEqual(self.candidate_launch(FAKE_DEPLOY="failed").returncode, 0)
        cut = self.continuation()
        self.assertEqual(cut["deploy_mark"]["state"], "pending")
        old_baseline = self.records / cut["baselines"]["1"]
        old_bytes = old_baseline.read_bytes()
        state_path = self.records / "ladder-continuation.json"
        # Rollback step 1 settles the mark with the Scheduler paused; no mark
        # and no earlier candidate is left to show the rollback.
        self.roll_back("PAUSED")
        self.successful(self.reconcile())
        self.assertNotIn("deploy_mark", self.continuation())
        # The resume of step 7. An ordinary launch infers nothing from it.
        self.roll_back("ENABLED")
        self.successful(self.reconcile())
        self.assertNotIn("abandoned", self.continuation())
        # The record refuses while the Scheduler is paused: nothing is written.
        self.roll_back("PAUSED")
        before = state_path.read_bytes()
        result = self.record_rollback()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("the Scheduler reads 'PAUSED', not ENABLED", result.stderr)
        self.assertEqual(state_path.read_bytes(), before)
        # Step 8: the Job on the image from before the upgrade, the Scheduler running.
        self.roll_back("ENABLED")
        result = self.record_rollback()
        self.successful(result)
        self.assertIn("recorded as abandoned", result.stdout)
        state = self.continuation()
        self.assertEqual(state["generation"], cut["generation"])
        self.assertEqual(state["abandoned"]["anchor"], image_base + "@sha256:previous")
        self.assertIn("already recorded as abandoned", self.record_rollback().stdout)
        # The next upgrade, unsigned and unforced, starts a new generation with
        # a baseline of its own, and builds: no reuse and no stale-generation stop.
        result = self.candidate_launch()
        self.successful(result)
        state = self.continuation()
        self.assertNotEqual(state["generation"], cut["generation"])
        self.assertNotIn("abandoned", state)
        self.assertNotEqual(self.records / state["baselines"]["1"], old_baseline)
        self.assertEqual(old_baseline.read_bytes(), old_bytes)
        self.assertEqual(state["deploy_mark"]["state"], "deployed")
        self.assertEqual((self.records / "previous-image.txt").read_text(), image_base + "@sha256:previous\n")

    def test_a_rollback_of_an_upgrade_stopped_before_its_deploy_is_recorded(self):
        self.successful(self.candidate_launch("25-dry-run.sh"))
        stopped = self.continuation()
        self.assertNotIn("deploy_mark", stopped)
        self.roll_back("ENABLED")
        self.successful(self.record_rollback())
        self.assertEqual(self.continuation()["abandoned"]["anchor"], image_base + "@sha256:previous")
        self.successful(self.candidate_launch("25-dry-run.sh"))
        self.assertNotEqual(self.continuation()["generation"], stopped["generation"])

    def test_a_launch_stopped_after_the_pause_leaves_the_pointer_the_record_of_a_rollback_reads(self):
        # Phase 25 records the image from before the upgrade before it pauses
        # the Scheduler. A launch that stops after the pause, on a folder whose
        # pointer is missing or names an earlier upgrade's image, still lets
        # the rollback route's last launch record the generation abandoned,
        # and the next upgrade starts a new one.
        pointer = self.records / "previous-image.txt"
        scheduler = Path(self.env["FAKE_SCHEDULER_FILE"])
        for shape in ("missing", "stale"):
            with self.subTest(pointer=shape):
                shutil.rmtree(self.records)
                self.records.mkdir()
                if shape == "stale":
                    pointer.write_text(image_base + "@sha256:older\n")
                scheduler.write_text("ENABLED\n")
                # The launch stops after the pause: the migration was not confirmed as reviewed.
                result = self.candidate_launch("25-dry-run.sh", PMAX_MIGRATION_REVIEWED="0")
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("upgrade requires PMAX_MIGRATION_REVIEWED=1", result.stdout + result.stderr)
                self.assertEqual(scheduler.read_text(), "PAUSED\n")
                cut = self.continuation()
                self.assertNotIn("abandoned", cut)
                self.assertNotIn("deploy_mark", cut)
                # Rollback steps 1 to 7: the Job never left the image from
                # before the upgrade, rollback-anchor.txt names it, and the
                # Scheduler is resumed.
                Path(self.env["FAKE_JOB_IMAGE_FILE"]).write_text(image_base + "@sha256:previous\n")
                (self.records / "rollback-anchor.txt").write_text(
                    f"anchor_digest={image_base}@sha256:previous\nanchor_source_commit={'b' * 40}\n")
                scheduler.write_text("ENABLED\n")
                result = self.record_rollback()
                self.successful(result)
                self.assertIn("recorded as abandoned", result.stdout)
                self.assertEqual(pointer.read_text(), image_base + "@sha256:previous\n")
                state = self.continuation()
                self.assertEqual(state["generation"], cut["generation"])
                self.assertEqual(state["abandoned"]["anchor"], image_base + "@sha256:previous")
                self.successful(self.candidate_launch("25-dry-run.sh"))
                self.assertNotEqual(self.continuation()["generation"], cut["generation"])
                self.assertEqual(pointer.read_text(), image_base + "@sha256:previous\n")

    def test_the_record_of_a_rollback_refuses_anything_it_cannot_verify(self):
        self.successful(self.candidate_launch("25-dry-run.sh"))
        state_path = self.records / "ladder-continuation.json"
        hand = image_base + "@sha256:hand"
        cases = (
            ("the Job on another image", {"job": hand}, "the Job runs " + hand),
            ("another image named", {"PMAX_ROLLED_BACK_TO": hand}, "not " + hand),
            ("no anchor record", {"anchor": False}, "previous-image.txt and rollback-anchor.txt both name"),
            ("a confirmed phase", {"PMAX_CONFIRMED_PHASES": "10-apis"}, "unset it for an upgrade"),
            ("not an image", {"PMAX_ROLLED_BACK_TO": "previous"}, "digest-pinned image"),
        )
        for name, change, message in cases:
            with self.subTest(case=name):
                (self.records / "rollback-anchor.txt").unlink(missing_ok=True)
                self.roll_back("ENABLED", anchor=change.get("anchor", True))
                if "job" in change:
                    Path(self.env["FAKE_JOB_IMAGE_FILE"]).write_text(change["job"] + "\n")
                before = state_path.read_bytes()
                result = self.record_rollback(**{key: value for key, value in change.items()
                                                 if key.startswith("PMAX_")})
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(message, result.stderr)
                self.assertEqual(state_path.read_bytes(), before)

    def test_a_pending_deploy_found_rolled_back_with_the_scheduler_running_is_abandoned(self):
        self.successful(self.candidate_launch())
        self.assertNotEqual(self.candidate_launch(digest="second", FAKE_DEPLOY="lost").returncode, 0)
        generation = self.continuation()["generation"]
        self.roll_back("ENABLED")
        result = self.reconcile()
        self.successful(result)
        state = self.continuation()
        self.assertEqual(state["generation"], generation)
        self.assertNotIn("deploy_mark", state)
        self.assertEqual(state["abandoned"]["anchor"], image_base + "@sha256:previous")
        self.assertEqual(state["chain_candidates"], [image_base + "@sha256:built"])

    def test_a_marked_resume_beside_a_job_on_a_third_image_refuses(self):
        resumed = self.resumed_without_record()
        state_path = self.records / "ladder-continuation.json"
        (self.records / "rollback-anchor.txt").write_text(
            f"anchor_digest={image_base}@sha256:previous\nanchor_source_commit={'b' * 40}\n")
        Path(self.env["FAKE_JOB_IMAGE_FILE"]).write_text(image_base + "@sha256:hand\n")
        self.assertEqual(Path(self.env["FAKE_SCHEDULER_FILE"]).read_text(), "ENABLED\n")
        before = state_path.read_bytes()
        result = self.candidate_launch("25-dry-run.sh", digest="second")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("cannot settle the interrupted resume of " + resumed["image_ref"], result.stdout + result.stderr)
        self.assertEqual(state_path.read_bytes(), before)
        self.assertFalse((self.records / "resume-evidence-sha256-built.json").exists())

    def test_plan_writes_nothing_and_prints_build_leaf(self):
        self.successful(self.run_phases("25-dry-run.sh", "50-build-deploy.sh", PLAN="1"))
        self.assertEqual(list(self.records.iterdir()), [])
        self.assertEqual(self.log.read_text(), "")


sys.path.insert(0, str(source_root / "deploy/tests"))
from parallel_cases import run_suite
run_suite("baseline", os.environ.get("PMAX_TEST_BASELINE_CASES", "").split())
PYBASELINE
[[ "${PMAX_TEST_BASELINE_DIGEST_ONLY:-0}" != 1 ]] || exit 0

# Cloud Build uploads only what .gcloudignore re-includes after its opening
# /*, so every Dockerfile COPY source and the Dockerfile must be re-included;
# a new build input then cannot drop out of the upload unnoticed.
uv run python - "$ROOT" <<'PYUPLOAD'
from pathlib import Path
import re
import shlex
import sys

root = Path(sys.argv[1])
# This reads the two build files instead of running the upload: only `gcloud
# builds submit` applies .gcloudignore, and the harness never calls the cloud.
patterns = [line.strip() for line in (root / ".gcloudignore").read_text().splitlines()
            if line.strip() and not line.strip().startswith("#")]
if not patterns or patterns[0] != "/*":
    sys.exit("FAIL: .gcloudignore must open its allowlist with /*")
reincluded = set()
for pattern in patterns[1:]:
    if not pattern.startswith("!/"):
        break
    reincluded.add(pattern[2:].rstrip("/"))
inputs = {"Dockerfile", ".dockerignore"}
dockerfile = re.sub(r"\\\n", " ", (root / "Dockerfile").read_text())
for line in dockerfile.splitlines():
    if not line.strip() or line.lstrip().startswith("#"):
        continue
    words = shlex.split(line)
    if words[0].upper() != "COPY" or any(w.startswith("--from") for w in words[1:]):
        continue
    sources = [w for w in words[1:] if not w.startswith("--")][:-1]
    inputs.update(s.removeprefix("./").rstrip("/") for s in sources)
missing = sorted(inputs - reincluded)
if missing:
    sys.exit("FAIL: .gcloudignore allowlist must re-include every build input: " + ", ".join(missing))
print("PASS: .gcloudignore allowlist re-includes every Dockerfile build input")
PYUPLOAD

run_first_run_case() {
  local upgrade="$1"
  local sequence="$2"
  local maximum="$3"
  local label="$4"
  local start_date="${5:-2026-06-01}"
  local run_day="${6:-2026-08-20}"
  local record_root="${7:-$TMP/$label-root}"
  local execution_status_sequence="${8:-}"
  local execution_max_polls="${9:-3}"
  local describe_pending_calls="${10:-}"
  local describe_fail_calls="${11:-}"
  local storage="${12:-window}"
  mkdir -p "$record_root"
  : >"$TMP/$label-gcloud.log"
  : >"$TMP/$label-bq.log"
  : >"$TMP/$label-count"
  : >"$TMP/$label-execution-name-count"
  : >"$TMP/$label-execution-status-count"
  printf '%s\n' \
    pmax-pack-daily-execution-1 pmax-pack-daily-execution-2 \
    pmax-pack-daily-execution-3 pmax-pack-daily-execution-4 \
    >"$TMP/$label-execution-names"
  if [[ -z "$execution_status_sequence" ]]; then
    printf '2026-08-20T08:04:00Z\t1\t0\n%.0s' {1..4} \
      >"$TMP/$label-execution-statuses"
    execution_status_sequence="$TMP/$label-execution-statuses"
  fi
  PATH="$TMP/bin:$PATH" \
  FAKE_GCLOUD_LOG="$TMP/$label-gcloud.log" \
  FAKE_BQ_LOG="$TMP/$label-bq.log" \
  FAKE_BQ_SEQUENCE="$sequence" \
  FAKE_BQ_COUNT_FILE="$TMP/$label-count" \
  FAKE_EXECUTION_NAME_SEQUENCE="$TMP/$label-execution-names" \
  FAKE_EXECUTION_NAME_COUNT_FILE="$TMP/$label-execution-name-count" \
  FAKE_EXECUTION_STATUS_SEQUENCE="$execution_status_sequence" \
  FAKE_EXECUTION_STATUS_COUNT_FILE="$TMP/$label-execution-status-count" \
  FAKE_DESCRIBE_PENDING_CALLS="$describe_pending_calls" \
  FAKE_DESCRIBE_FAIL_CALLS="$describe_fail_calls" \
  PRESERVED_OUT="$TMP/$label-preserved" FAKE_EXECUTIONS_DIR="$record_root/fake-executions" \
  PLAN=0 ROOT="$record_root" PROJECT=test-pmax-project REGION=europe-west1 DATASET_OPS=pmax_ops \
  DATASET_MARTS=pmax_marts START_DATE="$start_date" RUN_DAY="$run_day" \
  STORAGE="$storage" REPORTING_WINDOW_DAYS=90 DATASET_RAW=pmax_raw \
  DATASET_REPORTING="${U11_DATASET_REPORTING:-pmax_reporting}" \
  CONFIG_LOCAL="${13:-$TMP/config.yaml}" FIRST_DEPLOY_CONTINUATION="${14:-0}" \
  IMAGE_REF=europe-west1-docker.pkg.dev/test/repo/image@sha256:current \
  PINNED_CREDENTIAL_FINGERPRINT=abc123def456 UPGRADE="$upgrade" \
  PMAX_FIRST_RUN_MAX_EXECUTIONS="$maximum" \
  PMAX_EXECUTION_POLL_SECONDS=0 PMAX_EXECUTION_MAX_POLLS="$execution_max_polls" \
  run_phase "$PHASES/70-first-run.sh" plain none capture none preserved
}

# These fixtures model the persisted request, independently of the phase parser.
# The history start is the one phase 70 binds for the start 2026-06-01 on
# 2026-08-20 with a 90 day window: the nightly floor 2026-05-22, the earlier.
# The step is the record's (its file name), or the fourth argument; these
# isolated runs have no ladder generation. A record in a records folder also
# gets the execution the fake job ran for it (FAKE_EXECUTIONS_DIR).
bind_execution_fixture() {
  uv run python - "$1" "$TMP/config.yaml" "${2:-window}" "${3:-2026-05-22}" "${4:-}" <<'PYBIND'
import hashlib
import json
from pathlib import Path
import re
import sys
path, config, storage, start, step = sys.argv[1:]
path = Path(path)
step = step or re.fullmatch(r"first-run-execution-(run|rebuild|history)-.*", path.name)[1]
record = json.loads(path.read_text())
image = "europe-west1-docker.pkg.dev/test/repo/image@sha256:current"
record["request"] = {
    "storage": storage, "as_of": "2026-08-20",
    "history_start": start if storage == "incremental" else None,
    "target_datasets": {"raw": "pmax_raw", "marts": "pmax_marts",
                        "ops": "pmax_ops", "reporting": "pmax_reporting"},
    "config_fingerprint": hashlib.sha256(Path(config).read_bytes()).hexdigest(),
    "project": "test-pmax-project", "region": "europe-west1",
    "image": image, "generation": None, "step": step,
}
# The tag the execution was started with; a fixture's {tag} rows carry it.
record.setdefault("run_tag", "p70-0123456789abcdef")
path.write_text(json.dumps(record))
if path.parent.parent.name == "deployments":
    arguments = ["run"] if step == "run" else ["rebuild", "--as-of", "2026-08-20", "--target-dataset", "pmax_marts"]
    if step == "history":
        arguments += ["--window-start", start]
    env = [{"name": "PMAX_LEASE_MODE", "value": "first_run"}] if step == "run" else []
    env.append({"name": "PMAX_RUN_ID", "value": record["run_tag"]})
    executions = path.parents[2] / "fake-executions"
    executions.mkdir(exist_ok=True)
    (executions / f"{record['execution_name']}.json").write_text(json.dumps(
        {"spec": {"template": {"spec": {"containers": [{"image": image, "args": arguments, "env": env}]}}}}))
PYBIND
}

phase70_plan_case() {
  local upgrade="$1" label="plan-$1" phase70_helpers="$TMP/phase70-plan-helpers.sh"
  # Use the driver's actual command boundary, so PLAN cannot silently execute.
  uv run python - "$DEPLOY" "$phase70_helpers" <<'PYHELPERS'
import re
import sys
from pathlib import Path
source = Path(sys.argv[1]).read_text()
Path(sys.argv[2]).write_text("\n".join(
    re.search(r"^" + name + r"\(\) \{\n.*?^\}", source, re.M | re.S)[0]
    for name in ("die", "print_command", "run_cmd", "capture_cmd", "answer_refused", "assert_ladder_idle")))
PYHELPERS
  mkdir -p "$TMP/plan-bin"
  for leaf in gcloud bq; do
    cat >"$TMP/plan-bin/$leaf" <<'SHBLOCK'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"$PLAN_CALLS"
echo "plan executed a cloud leaf" >&2
exit 97
SHBLOCK
    chmod +x "$TMP/plan-bin/$leaf"
  done
  cat >"$TMP/plan-bin/uv" <<'SHUV'
#!/usr/bin/env bash
if [[ "$1 $2" != "run python" ]]; then
  printf '%s\n' "$*" >>"$PLAN_CALLS"
  exit 98
fi
exec "$REAL_UV" "$@"
SHUV
  chmod +x "$TMP/plan-bin/uv"
  : >"$TMP/$label-calls"
  PATH="$TMP/plan-bin:$PATH" PLAN_CALLS="$TMP/$label-calls" \
  PLAN=1 ROOT="$TMP/$label-root" PROJECT=test-pmax-project REGION=europe-west1 \
  DATASET_OPS=pmax_ops DATASET_MARTS=pmax_marts DATASET_RAW=pmax_raw DATASET_VERIFY=pmax_marts_verify \
  CONFIG_LOCAL="$TMP/config.yaml" STORAGE=incremental START_DATE=2020-01-01 REPORTING_WINDOW_DAYS=90 \
  RUN_DAY=2026-08-20 UPGRADE="$upgrade" PMAX_FIRST_RUN_MAX_EXECUTIONS=2 \
  IMAGE_REF=europe-west1-docker.pkg.dev/test/repo/image@sha256:current \
  REPORT_BUCKET=test-report-bucket WORK_DIR="$TMP" \
  bash -c 'set -euo pipefail; source "$1"; source "$2"' bash \
    "$phase70_helpers" "$PHASES/70-first-run.sh" >"$TMP/$label.out" 2>&1
  assert_contains "$TMP/$label.out" "--args=run"
  # Every planned execution is preceded by the idle assertion's leaves.
  assert_contains "$TMP/$label.out" "70-first-run refuses unless PAUSED, no live lease, and every execution has a completion time"
  assert_contains "$TMP/$label.out" "--update-env-vars=PMAX_LEASE_MODE=first_run"
  assert_contains "$TMP/$label.out" "repeat supervised run while backfill pending_after > 0, at most 2 executions"
  uv run python - "$TMP/$label.out" "$upgrade" <<'PYORDER'
import shlex
import sys
from pathlib import Path
lines = Path(sys.argv[1]).read_text().splitlines()
commands = [shlex.split(line.removeprefix("PLAN  ")) for line in lines
            if line.startswith("PLAN  gcloud run jobs execute ")]
# Both reads of the verify lease come before each printed execute.
verify_reads = ("PLAN  gcloud storage objects describe gs://test-report-bucket/lease-pmax_marts_verify.json ",
                "PLAN  gcloud storage cat gs://test-report-bucket/lease-pmax_marts_verify.json ")
since = []
for line in lines:
    if line.startswith("PLAN  gcloud run jobs execute "):
        assert all(any(seen.startswith(read) for seen in since) for read in verify_reads), since
        since = []
    else:
        since.append(line)
arguments = [next(arg for arg in command if arg.startswith("--args=")) for command in commands]
assert arguments[-1] == "--args=rebuild,--as-of,2026-08-20,--target-dataset,pmax_marts,--window-start,2023-07-20", arguments
assert arguments[-2] == "--args=run", arguments
assert len(arguments) == (3 if sys.argv[2] == "1" else 2), arguments
queries = [shlex.split(line.removeprefix("PLAN  "))
           for line in Path(sys.argv[1]).read_text().splitlines()
           if line.startswith("PLAN  bq --headless=true ") and " query " in line]
assert len(queries) == len(commands), queries
for query in queries:
    for flag in ("--label=app:pmax", "--label=env:prod", "--label=stage:ladder-70",
                 "--maximum_bytes_billed=10737418240"):
        assert flag in query, (flag, query)
    assert any(flag.startswith("--label=run_id:ladder-70-") for flag in query), query
PYORDER
  [[ ! -s "$TMP/$label-calls" ]] || fail "phase70 PLAN executed a cloud/runtime leaf"
  [[ ! -e "$TMP/$label-root/deployments" ]] || fail "phase70 PLAN persisted execution evidence"
  echo "PASS: phase70 incremental plan upgrade=$upgrade"
}

phase70_request_case() {
  local scenario="$1" root="$TMP/request-$1-root"
  local record="$root/deployments/test-pmax-project/first-run-execution-history-sha256-current.json"
  local start=2026-06-01 day=2026-08-20 config="$TMP/config.yaml" storage=incremental
  local pending_calls=""
  mkdir -p "$(dirname "$record")"
  # First create a real history record by timing out a successful drain's rebuild.
  printf '2026-08-20T08:04:00Z\t1\t0\n\t\t\n' >"$TMP/request-statuses"
  cat >"$TMP/request-sequence.jsonl" <<'JSON'
[{"run_id":"run-{day}-20260820-080000000011-{tag}","status":"SUCCESS","credential_fingerprint":"abc123def456","pending_after":0}]
[{"run_id":"rebuild-{day}-20260820-080000000012-{tag}","status":"SUCCESS","credential_fingerprint":"abc123def456","publish_status":"SUCCESS","mode":"rebuild","image_digest":"europe-west1-docker.pkg.dev/test/repo/image@sha256:current","report_uri":"gs://test-report-bucket/reports/test-pmax-project/rebuild.md","started_at":"2026-08-20T08:00:00Z","finished_at":"2026-08-20T08:04:00Z"}]
JSON
  if run_first_run_case 0 "$TMP/request-sequence.jsonl" 2 "request-seed-$scenario" \
    "$start" "$day" "$root" "$TMP/request-statuses" 1 "" "" incremental \
    >"$TMP/request-seed-$scenario.out" 2>&1; then
    fail "request fixture unexpectedly completed its history rebuild"
  fi
  assert_contains "$TMP/request-seed-$scenario.out" "record was kept for adoption"
  [[ -f "$record" ]] || fail "history request record was not persisted"
  case "$scenario" in
    changed-start) start=2025-01-01 ;;
    changed-start-pending) start=2025-01-01; pending_calls=3 ;;
    changed-day) day=2026-08-21 ;;
    changed-config) config="$TMP/changed-config.yaml"; cp "$TMP/config.yaml" "$config"; echo '# changed' >>"$config" ;;
    changed-target) export U11_DATASET_REPORTING=pmax_reporting_other ;;
    changed-storage) storage=window ;;
    legacy) uv run python - "$record" <<'PYLEGACY'
import json
import sys
from pathlib import Path
path = Path(sys.argv[1]); record = json.loads(path.read_text())
record.pop("request", None); path.write_text(json.dumps(record))
PYLEGACY
      ;;
    binding)
      cp "$record" "$TMP/binding-expected.json"
      bind_execution_fixture "$TMP/binding-expected.json" incremental 2026-05-22 history
      uv run python - "$record" "$TMP/binding-expected.json" <<'PYASSERTBIND'
import json
import sys
from pathlib import Path
actual, expected = (json.loads(Path(path).read_text()) for path in sys.argv[1:])
assert actual.get("request") == expected["request"], actual
PYASSERTBIND
      echo "PASS: phase70 persisted effective request binding"
      return ;;

  esac
  tail -1 "$TMP/request-sequence.jsonl" >"$TMP/request-history.jsonl"
  if run_first_run_case 1 "$TMP/request-history.jsonl" 2 "request-$scenario" \
    "$start" "$day" "$root" "" 3 "$pending_calls" "" "$storage" "$config" \
    >"$TMP/request-$scenario.out" 2>&1; then
    fail "stale $scenario execution satisfied the current request"
  fi
  if [[ "$scenario" == changed-start-pending ]]; then
    assert_contains "$TMP/request-$scenario.out" "different phase-70 request execution may still be running; record kept for adoption"
    [[ -f "$record" ]] || fail "stale running execution record was removed"
  else
    assert_contains "$TMP/request-$scenario.out" "settled execution belongs to a different phase-70 request; rerun the ladder"
    [[ ! -e "$record" ]] || fail "terminal stale record blocked explicit restart"
  fi
  assert_contains "$TMP/request-$scenario-gcloud.log" "run jobs executions describe pmax-pack-daily-execution-2"
  [[ ! -s "$TMP/request-$scenario-bq.log" ]] || fail "stale request queried current ledger evidence"
  if grep -Fq 'run jobs execute ' "$TMP/request-$scenario-gcloud.log"; then
    fail "stale request launched work before explicit restart"
  fi
  unset U11_DATASET_REPORTING
  if [[ "$scenario" == changed-start || "$scenario" == changed-day ]]; then
    # The explicit restart must execute the current upgrade, drain, and history.
    { tail -1 "$TMP/request-sequence.jsonl"; head -1 "$TMP/request-sequence.jsonl";
      tail -1 "$TMP/request-sequence.jsonl"; } >"$TMP/request-restart.jsonl"
    run_first_run_case 1 "$TMP/request-restart.jsonl" 2 "restart-$scenario" \
      "$start" "$day" "$root" "" 3 "" "" incremental "$config"
    [[ "$(grep -Fc 'run jobs execute ' "$TMP/restart-$scenario-gcloud.log")" -eq 3 ]] || \
      fail "explicit restart did not run the current upgrade, drain, and history"
    assert_contains "$TMP/restart-$scenario-gcloud.log" "--args=run"
    # The history rebuild starts at the earlier of the start and the nightly
    # floor: 2025-01-01 for changed-start, 2026-05-23 (2026-08-21 less 90 days)
    # for changed-day, whose start 2026-06-01 is later.
    local history_start="$start"
    [[ "$scenario" != changed-day ]] || history_start=2026-05-23
    assert_contains "$TMP/restart-$scenario-gcloud.log" "--args=rebuild,--as-of,$day,--target-dataset,pmax_marts,--window-start,$history_start"
  fi
  echo "PASS: phase70 $scenario request refusal"
}

# Exercise the real phase-80 consumer of phase 70's preservation signal.
phase70_retry_parity() {
  local label="$1" root="$2" day="$3" preserved="$4"
  uv run python - "$TMP/$label-parity.jsonl" "$day" <<'PYPARITY'
import json
import sys
from pathlib import Path
from pmax_pack.parity import PARITY_API_VERSION, REFERENCE_COMMIT, reference_query_hash

row = {"run_id": f"parity-1234567890-{sys.argv[2]}", "status": "SUCCESS",
       "detail": json.dumps({"image_digest": "europe-west1-docker.pkg.dev/test/repo/image@sha256:current",
                             "query_hash": reference_query_hash(),
                             "reference_commit": REFERENCE_COMMIT, "api_version": PARITY_API_VERSION,
                             "result": {"matched_metrics": 3}})}
Path(sys.argv[1]).write_text(json.dumps([row]) + "\n")
PYPARITY
  : >"$TMP/$label-parity-count"
  PATH="$TMP/bin:$PATH" FAKE_GCLOUD_LOG="$TMP/$label-gcloud.log" \
  FAKE_BQ_LOG="$TMP/$label-bq.log" FAKE_BQ_SEQUENCE="$TMP/$label-parity.jsonl" \
  FAKE_BQ_COUNT_FILE="$TMP/$label-parity-count" PLAN=0 ROOT="$root" \
  PROJECT=test-pmax-project DATASET_OPS=pmax_ops CONFIG_LOCAL="$TMP/config.yaml" \
  CONFIG_URI=gs://test-config-bucket/config.yaml CREDENTIAL_FILE="$TMP/credential.yaml" \
  ACCOUNTS_CSV=1234567890 RUN_DAY="$day" PMAX_PARITY_DATE="$day" \
  PMAX_PARITY_LOCAL_CONFIRMED=1 OPERATOR_IDENTITY=operator@example.test \
  RUN_RECORD_PRESERVED="$preserved" \
  IMAGE_REF=europe-west1-docker.pkg.dev/test/repo/image@sha256:current \
  run_phase "$PHASES/80-parity.sh" plain none capture none none
}

phase70_post_review_retry_case() {
  local root="$TMP/post-review-root" original="$TMP/post-review-original.json"
  local records="$root/deployments/test-pmax-project" phase day continued
  local first="$records/first-run-evidence-sha256-current.json"
  local parity="$records/parity-evidence-sha256-current.json"
  uv run python - "$TMP/post-review-seed.jsonl" "$TMP/post-review-retry.jsonl" <<'PYROWS'
import json
import sys
from pathlib import Path

row = {"run_id": "run-{day}-20260820-080000000033-{tag}", "status": "SUCCESS", "credential_fingerprint": "abc123def456",
       "pending_after": "0", "report_uri": "gs://test-report-bucket/reports/original.md",
       "image_digest": "europe-west1-docker.pkg.dev/test/repo/image@sha256:current", "mode": "run",
       "started_at": "2026-08-20T08:00:00Z", "finished_at": "2026-08-20T08:04:00Z"}
Path(sys.argv[1]).write_text(json.dumps([row]) + "\n")
row.update(run_id="rebuild-{day}-20260820-080000000034-{tag}", mode="rebuild", publish_status="SUCCESS",
           report_uri="gs://test-report-bucket/reports/retry.md")
Path(sys.argv[2]).write_text(json.dumps([row]) + "\n")
PYROWS
  run_first_run_case 0 "$TMP/post-review-seed.jsonl" 1 post-review-seed \
    2026-06-01 2026-08-20 "$root"
  phase70_retry_parity post-review-seed "$root" 2026-08-20 0 >"$TMP/post-review-seed-parity.out"
  cp "$first" "$original"
  # Phase 85 has validated the original signature, but 95 has not completed.
  uv run python -c 'import json, sys; print(json.dumps({"validated": True, "run_id": json.load(open(sys.argv[1]))["run_id"]}))' \
    "$first" >"$records/signed-review-validation-sha256-current.json"
  for phase in 88 90 completed; do
    day=2026-08-21; continued=1
    [[ "$phase" != 90 ]] || day=2026-08-22
    if [[ "$phase" == completed ]]; then
      day=2026-08-23; continued=0
      # Isolate release of the first-run binding from an independently pending
      # upgrade review record, which has its own preservation rule.
      rm -f "$records/upgrade-rebuild-evidence-sha256-current.json"
    fi
    run_first_run_case 1 "$TMP/post-review-retry.jsonl" 1 "post-review-$phase" \
      2026-06-01 "$day" "$root" "" 3 "" "" window "$TMP/config.yaml" "$continued"
    cmp "$first" "$original" || fail "post-review retry overwrote original first-run identity"
    if [[ "$continued" == 1 ]]; then
      [[ "$(<"$TMP/post-review-$phase-preserved")" == 1 ]] || \
        fail "retry after phase $phase lost first-deploy parity preservation after validation"
    fi
    phase70_retry_parity "post-review-$phase" "$root" "$day" \
      "$(<"$TMP/post-review-$phase-preserved")" >"$TMP/post-review-$phase-parity.out"
    uv run python - "$parity" "$day" "$continued" <<'PYIDENTITY'
import json
import sys
from pathlib import Path
record = json.loads(Path(sys.argv[1]).read_text())
expected = "2026-08-20" if sys.argv[3] == "1" else sys.argv[2]
assert record["date"] == expected, record
assert record["parity_run_id"] == f"parity-1234567890-{expected}", record
PYIDENTITY
    echo "PASS: phase70 post-review retry after $phase"
  done
}

phase70_bq_cells_case() {
  # BigQuery CLI encodes counts as strings. Native JSON integers are also valid.
  local scenario label sequence upgrade expected storage maximum
  for scenario in intermediate-run-id native-count bq-count pending-bool pending-float pending-null pending-list pending-object \
    pending-bool-string pending-float-string run-id report-uri status fingerprint image mode started finished publish; do
    label="cells-$scenario"; sequence="$TMP/$label.jsonl"; upgrade=0; expected=0; storage=window; maximum=1
    [[ "$scenario" != intermediate-run-id ]] || { storage=incremental; maximum=2; }
    [[ "$scenario" != publish ]] || upgrade=1
    case "$scenario" in native-count|bq-count) ;; *) expected=1 ;; esac
    uv run python - "$sequence" "$scenario" <<'PYCELLS'
import json
import sys
from pathlib import Path

scenario = sys.argv[2]
row = {"run_id": "run-{day}-20260820-080000000035-{tag}", "status": "SUCCESS", "credential_fingerprint": "abc123def456",
       "pending_after": 0, "report_uri": "gs://test-report-bucket/reports/cells.md",
       "image_digest": "europe-west1-docker.pkg.dev/test/repo/image@sha256:current", "mode": "run",
       "started_at": "2026-08-20T08:00:00Z", "finished_at": "2026-08-20T08:04:00Z"}
values = {"pending-bool": True, "pending-float": 0.0, "pending-null": None, "pending-list": [],
          "pending-object": {}, "pending-bool-string": "true", "pending-float-string": "0.0"}
if scenario in values:
    row["pending_after"] = values[scenario]
for name, field in {"run-id": "run_id", "report-uri": "report_uri", "status": "status",
                    "fingerprint": "credential_fingerprint", "image": "image_digest", "mode": "mode",
                    "started": "started_at", "finished": "finished_at"}.items():
    if scenario == name: row[field] = 7
if scenario == "publish":
    row.update(mode="rebuild", publish_status="true", run_id="rebuild-{day}-20260820-080000000035-{tag}")
rows = [[row]]
if scenario in {"native-count", "bq-count"}:
    first = {**row, "pending_after": 2 if scenario == "native-count" else "2"}
    row["pending_after"] = 0 if scenario == "native-count" else "0"
    rebuild = {**row, "mode": "rebuild", "publish_status": "SUCCESS",
               "run_id": "rebuild-{day}-20260820-080000000036-{tag}"}
    rows = [[first], [row], [rebuild]]
if scenario == "intermediate-run-id":
    rows = [[{**row, "run_id": 7, "pending_after": "2"}], [row],
            [{**row, "mode": "rebuild", "publish_status": "SUCCESS",
              "run_id": "rebuild-{day}-20260820-080000000036-{tag}"}]]
Path(sys.argv[1]).write_text("".join(json.dumps(value) + "\n" for value in rows))
PYCELLS
    if [[ "$expected" == 0 ]]; then
      run_first_run_case "$upgrade" "$sequence" 2 "$label" 2026-06-01 2026-08-20 \
        "$TMP/$label-root" "" 3 "" "" incremental
      [[ "$(grep -Fc -- '--args=run ' "$TMP/$label-gcloud.log")" -eq 2 ]] || \
        fail "$scenario failed to drain two count readings"
      assert_contains "$TMP/$label-gcloud.log" '--window-start,2026-05-22'
    else
      if run_first_run_case "$upgrade" "$sequence" "$maximum" "$label" \
        2026-06-01 2026-08-20 "$TMP/$label-root" "" 3 "" "" "$storage" \
        >"$TMP/$label.out" 2>&1; then
        fail "phase70 accepted malformed bq cell: $scenario"
      fi
      [[ ! -f "$TMP/$label-root/deployments/test-pmax-project/first-run-evidence-sha256-current.json" ]] || \
        fail "malformed $scenario wrote run evidence"
      case "$scenario" in
        intermediate-run-id) assert_contains "$TMP/$label.out" "invalid run_id" ;;
        pending-*) assert_contains "$TMP/$label.out" 'invalid backfill pending_after' ;;
        publish) assert_contains "$TMP/$label.out" 'publish stage is not SUCCESS' ;;
      esac
    fi
    echo "PASS: phase70 bq cell $scenario"
  done
}

# Phase-70 cases can run alone to capture each required red before implementation.
u11_phase70_case() {
  local scenario="$1"
  case "$scenario" in
    post-review-retry) phase70_post_review_retry_case; return ;;
    bq-cells) phase70_bq_cells_case; return ;;
    incremental-plan) phase70_plan_case 0; phase70_plan_case 1; return ;;
    changed-*|legacy|binding) phase70_request_case "$scenario"; return ;;
  esac
  local upgrade=0 storage=window maximum=2 start=2026-06-01
  local sequence="$TMP/u11-$scenario.jsonl"
  case "$scenario" in
    window|labels|cap) ;;
    incremental|bound|clamped|missing|invalid|negative|history-failed)
      storage=incremental ;;
    upgrade|upgrade-bound) storage=incremental; upgrade=1 ;;
    publish) upgrade=1 ;;
  esac
  [[ "$scenario" != clamped ]] || start=2020-01-01
  uv run python - "$sequence" "$scenario" <<'PYFIXTURE'
import json
import sys
from pathlib import Path

path, scenario = sys.argv[1:]
def row(mode, pending=None, publish="SUCCESS"):
    value = {
        "run_id": f"{mode}-{{day}}-20260820-080000000031-{{tag}}", "status": "SUCCESS",
        "credential_fingerprint": "abc123def456",
        "report_uri": f"gs://test-report-bucket/reports/test-pmax-project/{mode}.md",
        "image_digest": "europe-west1-docker.pkg.dev/test/repo/image@sha256:current",
        "mode": mode, "started_at": "2026-08-20T08:00:00Z",
        "finished_at": "2026-08-20T08:04:00Z", "publish_status": publish,
    }
    if pending is not None:
        value["pending_after"] = pending
    return [value]

rows = [row("run", 0)]
if scenario in {"incremental", "clamped", "upgrade", "bound", "upgrade-bound"}:
    rows = [row("run", 2), row("run", 0), row("rebuild")]
if scenario in {"bound", "upgrade-bound"}:
    rows[1] = row("run", 1)
if scenario in {"upgrade", "upgrade-bound"}:
    rows.insert(0, row("rebuild"))
if scenario == "publish":
    rows = [row("rebuild", publish="FAILED")]
if scenario in {"missing", "invalid", "negative"}:
    pending = {"missing": None, "invalid": "bad", "negative": -1}[scenario]
    rows = [row("run", pending)]
if scenario == "history-failed":
    rows = [row("run", 0), row("rebuild", publish="FAILED")]
Path(path).write_text("".join(json.dumps(value) + "\n" for value in rows))
PYFIXTURE
  case "$scenario" in
    bound|upgrade-bound|missing|invalid|negative|publish|history-failed)
      if run_first_run_case "$upgrade" "$sequence" "$maximum" "u11-$scenario" \
        "$start" 2026-08-20 "$TMP/u11-$scenario-root" "" 3 "" "" "$storage" \
        >"$TMP/u11-$scenario.out" 2>&1; then
        fail "$scenario unexpectedly passed"
      fi
      case "$scenario" in
        bound|upgrade-bound)
          assert_contains "$TMP/u11-$scenario.out" "checkpoint drain exceeded 2 executions"
          [[ "$(grep -Fc -- '--args=run ' "$TMP/u11-$scenario-gcloud.log")" -eq 2 ]] || \
            fail "$scenario did not stop at the supervised run bound"
          if grep -Fq -- '--window-start' "$TMP/u11-$scenario-gcloud.log"; then
            fail "$scenario rebuilt history before drain completed"
          fi ;;
        publish|history-failed)
          assert_contains "$TMP/u11-$scenario.out" "publish stage is not SUCCESS" ;;
        *) assert_contains "$TMP/u11-$scenario.out" "invalid backfill pending_after" ;;
      esac
      ;;
    *)
      run_first_run_case "$upgrade" "$sequence" "$maximum" "u11-$scenario" \
        "$start" 2026-08-20 "$TMP/u11-$scenario-root" "" 3 "" "" "$storage"
      assert_contains "$TMP/u11-$scenario-bq.log" "JSON_VALUE(detail, '$.pending_after')"
      assert_contains "$TMP/u11-$scenario-bq.log" "stage = 'backfill'"
      if grep -Fq 'GENERATE_DATE_ARRAY' "$TMP/u11-$scenario-bq.log"; then
        fail "$scenario used the retired checkpoint-count formula"
      fi
      if [[ "$scenario" == labels ]]; then
        for label in --label=app:pmax --label=env:prod --label=run_id:ladder-70- --label=stage:ladder-70; do
          assert_contains "$TMP/u11-$scenario-bq.log" "$label"
        done
      elif [[ "$scenario" == cap ]]; then
        assert_contains "$TMP/u11-$scenario-bq.log" "--maximum_bytes_billed=10737418240"
      elif [[ "$scenario" == window ]]; then
        [[ "$(grep -Fc 'run jobs execute' "$TMP/u11-$scenario-gcloud.log")" -eq 1 ]] || \
          fail "window mode required more than one successful run"
      else
        # The nightly floor of 2026-08-20, earlier than the start 2026-06-01;
        # a start before the wall is clamped to the wall.
        local expected_start=2026-05-22
        [[ "$scenario" != clamped ]] || expected_start=2023-07-20
        assert_contains "$TMP/u11-$scenario-gcloud.log" "--window-start,$expected_start"
        [[ "$(grep -Fc -- '--args=run ' "$TMP/u11-$scenario-gcloud.log")" -eq 2 ]] || \
          fail "incremental mode failed to drain both supervised runs"
        [[ "$(grep -Fc -- '--update-env-vars=PMAX_LEASE_MODE=first_run' "$TMP/u11-$scenario-gcloud.log")" -eq 2 ]] || \
          fail "incremental loop lost the first_run lease"
        # The history execute, then its two describes (state, then the execution it ran).
        tail -3 "$TMP/u11-$scenario-gcloud.log" >"$TMP/u11-$scenario-tail"
        assert_contains "$TMP/u11-$scenario-tail" "--window-start,$expected_start"
        local evidence_name=first-run-evidence
        [[ "$upgrade" == 0 ]] || evidence_name="upgrade-rebuild-evidence"
        assert_contains "$TMP/u11-$scenario-root/deployments/test-pmax-project/$evidence_name-sha256-current.json" '"mode": "rebuild"'
      fi
      ;;
  esac
  echo "PASS: phase70 $scenario"
}
if [[ -n "${U11_PHASE70_CASE:-}" ]]; then
  u11_phase70_case "$U11_PHASE70_CASE"
  exit 0
fi
for scenario in post-review-retry bq-cells incremental-plan labels cap changed-start changed-start-pending changed-day changed-config changed-target changed-storage legacy binding window incremental upgrade bound upgrade-bound clamped missing invalid negative publish history-failed; do
  u11_phase70_case "$scenario"
done

# The history rebuild can outlive one ladder invocation. Adopt it before any
# new upgrade rebuild or run, then preserve its pass-1 signing identity.
history_root="$TMP/history-adopt-root"
history_execution="$history_root/deployments/test-pmax-project/first-run-execution-history-sha256-current.json"
mkdir -p "$(dirname "$history_execution")"
cat >"$history_execution" <<'JSON'
{"execution_name":"pmax-pack-daily-history-existing","mode":"rebuild","started_at":"2026-08-20T07:55:00Z"}
JSON
bind_execution_fixture "$history_execution" incremental
tail -1 "$TMP/u11-incremental.jsonl" >"$TMP/history-adopt-sequence.jsonl"
run_first_run_case 1 "$TMP/history-adopt-sequence.jsonl" 2 history-adopt \
  2026-06-01 2026-08-20 "$history_root" "" 3 "" "" incremental
if grep -Fq 'run jobs execute pmax-pack-daily' "$TMP/history-adopt-gcloud.log"; then
  fail "incremental retry launched a job before adopting its history rebuild"
fi
assert_contains "$TMP/history-adopt-gcloud.log" \
  'run jobs executions describe pmax-pack-daily-history-existing'
[[ ! -e "$history_execution" ]] || fail "completed history execution was not cleared"

incremental_adopt_root="$TMP/incremental-adopt-root"
incremental_execution="$incremental_adopt_root/deployments/test-pmax-project/first-run-execution-run-sha256-current.json"
mkdir -p "$(dirname "$incremental_execution")"
cat >"$incremental_execution" <<'JSON'
{"execution_name":"pmax-pack-daily-drain-existing","mode":"run","started_at":"2026-08-20T07:55:00Z"}
JSON
bind_execution_fixture "$incremental_execution" incremental
run_first_run_case 1 "$TMP/u11-incremental.jsonl" 2 incremental-adopt \
  2026-06-01 2026-08-20 "$incremental_adopt_root" "" 3 "" "" incremental
assert_contains "$TMP/incremental-adopt-gcloud.log" \
  'run jobs executions describe pmax-pack-daily-drain-existing'
[[ "$(grep -Fc 'run jobs execute' "$TMP/incremental-adopt-gcloud.log")" -eq 2 ]] || \
  fail "incremental retry launched a rebuild before adopting its pending run"
[[ "$(grep -Fc -- '--args=rebuild' "$TMP/incremental-adopt-gcloud.log")" -eq 1 ]] || \
  fail "incremental retry repeated its initial upgrade rebuild"

incremental_record="$TMP/u11-upgrade-root/deployments/test-pmax-project/upgrade-rebuild-evidence-sha256-current.json"
cp "$incremental_record" "$TMP/incremental-pass1.json"
sed 's/rebuild-u11/rebuild-pass2/g; s/run-u11/run-pass2/g' \
  "$TMP/u11-upgrade.jsonl" >"$TMP/incremental-pass2.jsonl"
run_first_run_case 1 "$TMP/incremental-pass2.jsonl" 2 incremental-pass2 \
  2026-06-01 2026-08-20 "$TMP/u11-upgrade-root" "" 3 "" "" incremental
cmp "$TMP/incremental-pass1.json" "$incremental_record" || \
  fail "incremental repeat overwrote its unvalidated pass-1 rebuild identity"
[[ "$(<"$TMP/incremental-pass2-preserved")" == 1 ]] || \
  fail "incremental repeat did not preserve the parity binding"
echo "PASS: history adoption and incremental pass-1 identity"

cat >"$TMP/run-sequence.jsonl" <<'JSON'
[{"run_id":"run-{day}-20260820-080000000013-{tag}","status":"SUCCESS","credential_fingerprint":"abc123def456","pending_after":"0","report_uri":"gs://test-report-bucket/reports/test-pmax-project/run-2.md","image_digest":"europe-west1-docker.pkg.dev/test/repo/image@sha256:current","mode":"run","started_at":"2026-08-20 08:05:00","finished_at":"2026-08-20 08:09:00"}]
JSON
shared_record_root="$TMP/shared-ladder-root"
run_first_run_case 0 "$TMP/run-sequence.jsonl" 2 initial \
  2026-06-01 2026-08-20 "$shared_record_root"
[[ "$(grep -Fc 'run jobs execute' "$TMP/initial-gcloud.log")" -eq 1 ]] || \
  fail "first run did not loop until checkpoints drained"
assert_contains "$TMP/initial-gcloud.log" \
  "--async --format=value(metadata.name)"
# The 24-hour execution timeout is paired with the first-run lease's 25-hour budget.
assert_contains "$TMP/initial-gcloud.log" "--task-timeout=24h"
[[ "$(grep -Fc -- '--update-env-vars=PMAX_LEASE_MODE=first_run' \
  "$TMP/initial-gcloud.log")" -eq 1 ]] || \
  fail "first-deploy executions omitted the first_run lease marker"
first_run_record="$shared_record_root/deployments/test-pmax-project/first-run-evidence-sha256-current.json"
[[ -f "$first_run_record" ]] || fail "phase 70 omitted digest-keyed first-run evidence"
grep -Eq '"run_id": "run-2026-08-20-20260820-080000000013-p70-[0-9a-f]{16}"' "$first_run_record" || \
  fail "phase 70 recorded another run than its own tagged run-2"
assert_contains "$first_run_record" \
  '"report_uri": "gs://test-report-bucket/reports/test-pmax-project/run-2.md"'
assert_contains "$first_run_record" '"mode": "run"'
assert_contains "$first_run_record" '"started_at": "2026-08-20T08:05:00Z"'
assert_contains "$TMP/initial-bq.log" \
  "FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ'"
assert_contains "$TMP/initial-bq.log" \
  ", 'UTC') AS started_at"
cp "$first_run_record" "$TMP/first-run-evidence.before-upgrade.json"

adopt_root="$TMP/adopt-root"
adopt_record="$adopt_root/deployments/test-pmax-project/first-run-execution-run-sha256-current.json"
mkdir -p "$(dirname "$adopt_record")"
cat >"$adopt_record" <<'JSON'
{
  "execution_name": "pmax-pack-daily-existing",
  "mode": "run",
  "started_at": "2026-08-20T07:55:00Z"
}
JSON
bind_execution_fixture "$adopt_record" window
cat >"$TMP/adopt-sequence.jsonl" <<'JSON'
[{"run_id":"run-{day}-20260820-080000000014-{tag}","status":"SUCCESS","credential_fingerprint":"abc123def456","pending_after":"0","report_uri":"gs://test-report-bucket/reports/test-pmax-project/run-adopted.md","image_digest":"europe-west1-docker.pkg.dev/test/repo/image@sha256:current","mode":"run","started_at":"2026-08-20 07:55:00","finished_at":"2026-08-20 08:04:00"}]
JSON
run_first_run_case 0 "$TMP/adopt-sequence.jsonl" 1 adopt \
  2026-06-01 2026-08-20 "$adopt_root"
if grep -Fq 'run jobs execute pmax-pack-daily' "$TMP/adopt-gcloud.log"; then
  fail "phase 70 launched a second execution instead of adopting the recorded one"
fi
assert_contains "$TMP/adopt-gcloud.log" \
  "run jobs executions describe pmax-pack-daily-existing"
# An adopted in-flight execution is this phase's own; no idle check runs.
if grep -Fq 'assert_ladder_idle' "$TMP/adopt-gcloud.log"; then
  fail "phase 70 ran the idle assertion against its own adopted execution"
fi
# A fresh execution starts only after the idle assertion, and a busy
# ladder stops phase 70 before any execution starts.
first_idle="$(grep -n '^assert_ladder_idle 70-first-run$' "$TMP/initial-gcloud.log" | head -1 | cut -d: -f1 || true)"
first_execute="$(grep -n '^run jobs execute pmax-pack-daily' "$TMP/initial-gcloud.log" | head -1 | cut -d: -f1 || true)"
[[ -n "$first_idle" && -n "$first_execute" && "$first_idle" -lt "$first_execute" ]] || \
  fail "phase 70 started an execution before the idle assertion"
[[ "$(grep -c '^assert_ladder_idle 70-first-run$' "$TMP/initial-gcloud.log")" -eq \
   "$(grep -c '^run jobs execute pmax-pack-daily' "$TMP/initial-gcloud.log")" ]] || \
  fail "phase 70 started an execution without its own idle assertion"
if FAKE_LADDER_BUSY=1 run_first_run_case 0 "$TMP/adopt-sequence.jsonl" 1 busy70 \
  >"$TMP/busy70.out" 2>&1; then
  fail "phase 70 started on a busy ladder"
fi
assert_contains "$TMP/busy70.out" "70-first-run refuses a running execution"
if grep -Fq 'run jobs execute' "$TMP/busy70-gcloud.log"; then
  fail "phase 70 started an execution on a busy ladder"
fi
assert_contains "$TMP/adopt-bq.log" \
  "--parameter=started_at:TIMESTAMP:2026-08-20T07:55:00Z"
[[ ! -e "$adopt_record" ]] || \
  fail "phase 70 kept the in-flight execution record after evidence was written"

printf '2026-08-20T08:04:00Z\t0\t1\n' \
  >"$TMP/failed-execution-statuses"
: >"$TMP/failed-execution-evidence"
if run_first_run_case 0 "$TMP/failed-execution-evidence" 1 execution-failed \
  2026-06-01 2026-08-20 "$TMP/execution-failed-root" \
  "$TMP/failed-execution-statuses" >"$TMP/execution-failed.out" 2>&1; then
  fail "phase 70 accepted a failed Cloud Run execution"
fi
assert_contains "$TMP/execution-failed.out" \
  "run execution failed (pmax-pack-daily-execution-1)"
[[ ! -s "$TMP/execution-failed-bq.log" ]] || \
  fail "phase 70 queried BigQuery before refusing the failed execution"
fresh_failed_record="$TMP/execution-failed-root/deployments/test-pmax-project/first-run-execution-run-sha256-current.json"
[[ ! -e "$fresh_failed_record" ]] || \
  fail "phase 70 kept a terminally failed fresh execution record"
cat >"$TMP/fresh-failed-retry-sequence.jsonl" <<'JSON'
[{"run_id":"run-{day}-20260820-080000000015-{tag}","status":"SUCCESS","credential_fingerprint":"abc123def456","pending_after":"0","report_uri":"gs://test-report-bucket/reports/test-pmax-project/run-after-fresh-failure.md","image_digest":"europe-west1-docker.pkg.dev/test/repo/image@sha256:current","mode":"run","started_at":"2026-08-20 08:05:00","finished_at":"2026-08-20 08:09:00"}]
JSON
run_first_run_case 0 "$TMP/fresh-failed-retry-sequence.jsonl" 1 \
  execution-failed-retry 2026-06-01 2026-08-20 "$TMP/execution-failed-root"
assert_contains "$TMP/execution-failed-retry-gcloud.log" \
  "run jobs execute pmax-pack-daily"

adopt_failed_root="$TMP/adopt-failed-root"
adopt_failed_record="$adopt_failed_root/deployments/test-pmax-project/first-run-execution-run-sha256-current.json"
mkdir -p "$(dirname "$adopt_failed_record")"
cat >"$adopt_failed_record" <<'JSON'
{
  "execution_name": "pmax-pack-daily-failed-existing",
  "mode": "run",
  "started_at": "2026-08-20T07:55:00Z"
}
JSON
bind_execution_fixture "$adopt_failed_record" window
if run_first_run_case 0 "$TMP/failed-execution-evidence" 1 adopt-failed \
  2026-06-01 2026-08-20 "$adopt_failed_root" \
  "$TMP/failed-execution-statuses" >"$TMP/adopt-failed.out" 2>&1; then
  fail "phase 70 accepted an adopted failed Cloud Run execution"
fi
assert_contains "$TMP/adopt-failed.out" \
  "run execution failed (pmax-pack-daily-failed-existing)"
[[ ! -e "$adopt_failed_record" ]] || \
  fail "phase 70 kept a terminally failed adopted execution record"
cat >"$TMP/adopt-failed-retry-sequence.jsonl" <<'JSON'
[{"run_id":"run-{day}-20260820-080000000016-{tag}","status":"SUCCESS","credential_fingerprint":"abc123def456","pending_after":"0","report_uri":"gs://test-report-bucket/reports/test-pmax-project/run-after-adopted-failure.md","image_digest":"europe-west1-docker.pkg.dev/test/repo/image@sha256:current","mode":"run","started_at":"2026-08-20 08:05:00","finished_at":"2026-08-20 08:09:00"}]
JSON
run_first_run_case 0 "$TMP/adopt-failed-retry-sequence.jsonl" 1 \
  adopt-failed-retry 2026-06-01 2026-08-20 "$adopt_failed_root"
assert_contains "$TMP/adopt-failed-retry-gcloud.log" \
  "run jobs execute pmax-pack-daily"

timeout_root="$TMP/adopt-timeout-root"
timeout_record="$timeout_root/deployments/test-pmax-project/first-run-execution-run-sha256-current.json"
mkdir -p "$(dirname "$timeout_record")"
cat >"$timeout_record" <<'JSON'
{
  "execution_name": "pmax-pack-daily-running-existing",
  "mode": "run",
  "started_at": "2026-08-20T07:55:00Z"
}
JSON
bind_execution_fixture "$timeout_record" window
if run_first_run_case 0 "$TMP/failed-execution-evidence" 1 adopt-timeout \
  2026-06-01 2026-08-20 "$timeout_root" "" 2 3 \
  >"$TMP/adopt-timeout.out" 2>&1; then
  fail "phase 70 exceeded the execution poll bound"
fi
[[ -e "$timeout_record" ]] || \
  fail "phase 70 deleted a still-running adopted execution record"
[[ "$(<"$TMP/adopt-timeout-execution-status-count")" == 2 ]] || \
  fail "phase 70 did not stop at EXECUTION_MAX_POLLS"
[[ ! -s "$TMP/adopt-timeout-bq.log" ]] || \
  fail "phase 70 queried BigQuery after the execution poll timeout"
assert_contains "$TMP/adopt-timeout.out" \
  "execution may still be running and the record was kept for adoption"

fresh_timeout_root="$TMP/fresh-timeout-root"
fresh_timeout_record="$fresh_timeout_root/deployments/test-pmax-project/first-run-execution-run-sha256-current.json"
if run_first_run_case 0 "$TMP/failed-execution-evidence" 1 fresh-timeout \
  2026-06-01 2026-08-20 "$fresh_timeout_root" "" 2 3 \
  >"$TMP/fresh-timeout.out" 2>&1; then
  fail "phase 70 accepted a fresh execution that exceeded the poll bound"
fi
[[ -e "$fresh_timeout_record" ]] || \
  fail "phase 70 deleted a fresh poll-timeout execution record"
assert_contains "$fresh_timeout_record" '"mode": "run"'
cat >"$TMP/fresh-timeout-retry-sequence.jsonl" <<'JSON'
[{"run_id":"run-{day}-20260820-080000000017-{tag}","status":"SUCCESS","credential_fingerprint":"abc123def456","pending_after":"0","report_uri":"gs://test-report-bucket/reports/test-pmax-project/run-after-timeout.md","image_digest":"europe-west1-docker.pkg.dev/test/repo/image@sha256:current","mode":"run","started_at":"2026-08-20 08:05:00","finished_at":"2026-08-20 08:09:00"}]
JSON
run_first_run_case 0 "$TMP/fresh-timeout-retry-sequence.jsonl" 1 \
  fresh-timeout-retry 2026-06-01 2026-08-20 "$fresh_timeout_root"
if grep -Fq 'run jobs execute pmax-pack-daily' \
  "$TMP/fresh-timeout-retry-gcloud.log"; then
  fail "phase 70 did not adopt the fresh poll-timeout execution on retry"
fi

describe_error_root="$TMP/describe-error-root"
describe_error_record="$describe_error_root/deployments/test-pmax-project/first-run-execution-run-sha256-current.json"
mkdir -p "$(dirname "$describe_error_record")"
cat >"$describe_error_record" <<'JSON'
{
  "execution_name": "pmax-pack-daily-describe-error",
  "mode": "run",
  "started_at": "2026-08-20T07:55:00Z"
}
JSON
bind_execution_fixture "$describe_error_record" window
if run_first_run_case 0 "$TMP/failed-execution-evidence" 1 describe-error \
  2026-06-01 2026-08-20 "$describe_error_root" "" 5 "" 4 \
  >"$TMP/describe-error.out" 2>&1; then
  fail "phase 70 accepted four consecutive describe errors"
fi
[[ -e "$describe_error_record" ]] || \
  fail "phase 70 deleted a describe-error execution record"
[[ "$(<"$TMP/describe-error-execution-status-count")" == 4 ]] || \
  fail "phase 70 did not tolerate exactly three describe errors"
assert_contains "$TMP/describe-error.out" "DESCRIBE_ERROR"
assert_contains "$TMP/describe-error.out" \
  "execution may still be running and the record was kept for adoption"

cat >"$TMP/describe-tolerant-sequence.jsonl" <<'JSON'
[{"run_id":"run-{day}-20260820-080000000018-{tag}","status":"SUCCESS","credential_fingerprint":"abc123def456","pending_after":"0","report_uri":"gs://test-report-bucket/reports/test-pmax-project/run-after-describe-errors.md","image_digest":"europe-west1-docker.pkg.dev/test/repo/image@sha256:current","mode":"run","started_at":"2026-08-20 08:05:00","finished_at":"2026-08-20 08:09:00"}]
JSON
run_first_run_case 0 "$TMP/describe-tolerant-sequence.jsonl" 1 \
  describe-tolerant 2026-06-01 2026-08-20 "$TMP/describe-tolerant-root" \
  "" 4 "" 3
[[ "$(<"$TMP/describe-tolerant-execution-status-count")" == 4 ]] || \
  fail "phase 70 did not recover after three transient describe errors"

assert_contains "$TMP/initial-bq.log" \
  "AND started.event_ts >= TIMESTAMP_SUB(TIMESTAMP(@started_at), INTERVAL 1 HOUR)), 'UTC') AS started_at"
assert_contains "$TMP/initial-bq.log" \
  "AS exited WHERE event = 'EXITED' AND mode = 'run' AND event_ts >= TIMESTAMP_SUB(TIMESTAMP(@started_at), INTERVAL 1 HOUR) AND ENDS_WITH(run_id, CONCAT('-', @run_tag)) QUALIFY ROW_NUMBER() OVER (PARTITION BY run_id ORDER BY event_ts DESC) = 1)"
assert_contains "$TMP/initial-bq.log" \
  "--parameter=started_at:TIMESTAMP:"

cat >"$TMP/upgrade-sequence.jsonl" <<'JSON'
[{"run_id":"rebuild-{day}-20260820-080000000019-{tag}","status":"SUCCESS","credential_fingerprint":"abc123def456","pending_after":"0","report_uri":"gs://test-report-bucket/reports/test-pmax-project/rebuild-1.md","image_digest":"europe-west1-docker.pkg.dev/test/repo/image@sha256:current","publish_status":"SUCCESS","mode":"rebuild","started_at":"2026-08-20 09:00:00","finished_at":"2026-08-20 09:04:00"}]
JSON
wrong_mode_root="$TMP/wrong-mode-root"
wrong_mode_record="$wrong_mode_root/deployments/test-pmax-project/first-run-execution-rebuild-sha256-current.json"
mkdir -p "$(dirname "$wrong_mode_record")"
cat >"$wrong_mode_record" <<'JSON'
{
  "execution_name": "pmax-pack-daily-run-mode",
  "mode": "run",
  "started_at": "2026-08-20T07:55:00Z"
}
JSON
if run_first_run_case 1 "$TMP/upgrade-sequence.jsonl" 3 wrong-mode \
  2026-06-01 2026-08-20 "$wrong_mode_root" \
  >"$TMP/wrong-mode.out" 2>&1; then
  fail "wrong-mode execution satisfied a rebuild request"
fi
assert_contains "$TMP/wrong-mode.out" \
  "settled execution belongs to a different phase-70 request; rerun the ladder"
[[ ! -e "$wrong_mode_record" ]] || fail "terminal wrong-mode record was not cleared"
assert_contains "$TMP/wrong-mode-gcloud.log" \
  "run jobs executions describe pmax-pack-daily-run-mode"
if grep -Fq 'run jobs execute ' "$TMP/wrong-mode-gcloud.log"; then
  fail "wrong-mode adoption launched a new job before explicit restart"
fi

run_first_run_case 1 "$TMP/upgrade-sequence.jsonl" 3 upgrade \
  2026-06-01 2026-08-20 "$shared_record_root"
[[ "$(<"$TMP/upgrade-preserved")" == 1 ]] || \
  fail "upgrade retry did not preserve first-run parity binding"
assert_contains "$TMP/upgrade-gcloud.log" "--args=rebuild,--as-of,2026-08-20,--target-dataset,pmax_marts"
if grep -Fq -- 'PMAX_LEASE_MODE=first_run' \
  "$TMP/upgrade-gcloud.log"; then
  fail "upgrade rebuild set the first_run lease marker"
fi
if grep -Fq -- '--args=run ' "$TMP/upgrade-gcloud.log"; then
  fail "upgrade path fired a production run"
fi
cmp "$TMP/first-run-evidence.before-upgrade.json" "$first_run_record" || \
  fail "upgrade phase 70 overwrote the first-run record"
upgrade_record="$shared_record_root/deployments/test-pmax-project/upgrade-rebuild-evidence-sha256-current.json"
[[ -f "$upgrade_record" ]] || fail "phase 70 omitted digest-keyed upgrade evidence"
grep -Eq '"run_id": "rebuild-2026-08-20-20260820-080000000019-p70-[0-9a-f]{16}"' "$upgrade_record" || \
  fail "phase 70 recorded another run than its own tagged rebuild-1"
assert_contains "$upgrade_record" '"mode": "rebuild"'
assert_contains "$TMP/upgrade-bq.log" \
  "started.event_ts >= TIMESTAMP_SUB(TIMESTAMP(@started_at), INTERVAL 1 HOUR)"
assert_contains "$TMP/upgrade-bq.log" \
  "--parameter=started_at:TIMESTAMP:"
cp "$upgrade_record" "$TMP/upgrade-evidence.before-rerun.json"

cat >"$TMP/upgrade-rerun-sequence.jsonl" <<'JSON'
[{"run_id":"rebuild-{day}-20260820-080000000020-{tag}","status":"SUCCESS","credential_fingerprint":"abc123def456","pending_after":"0","report_uri":"gs://test-report-bucket/reports/test-pmax-project/rebuild-2.md","image_digest":"europe-west1-docker.pkg.dev/test/repo/image@sha256:current","publish_status":"SUCCESS","mode":"rebuild","started_at":"2026-08-20 10:00:00","finished_at":"2026-08-20 10:04:00"}]
JSON
run_first_run_case 1 "$TMP/upgrade-rerun-sequence.jsonl" 3 upgrade-rerun \
  2026-06-01 2026-08-20 "$shared_record_root"
cmp "$TMP/upgrade-evidence.before-rerun.json" "$upgrade_record" || \
  fail "same-digest upgrade rerun overwrote unvalidated evidence"

cat >"$TMP/failed-sequence.jsonl" <<'JSON'
[{"run_id":"run-{day}-20260820-080000000021-{tag}","status":"FAILED","credential_fingerprint":"abc123def456","pending_after":"0"}]
JSON
if run_first_run_case 0 "$TMP/failed-sequence.jsonl" 1 failed \
  >"$TMP/failed-run.out" 2>&1; then
  fail "phase 70 accepted a non-SUCCESS ledger row"
fi
assert_contains "$TMP/failed-run.out" "ledger row is not SUCCESS"
failed_ledger_record="$TMP/failed-root/deployments/test-pmax-project/first-run-execution-run-sha256-current.json"
[[ ! -e "$failed_ledger_record" ]] || \
  fail "phase 70 kept a terminal execution after non-SUCCESS evidence"

adopt_skipped_root="$TMP/adopt-skipped-root"
adopt_skipped_record="$adopt_skipped_root/deployments/test-pmax-project/first-run-execution-run-sha256-current.json"
mkdir -p "$(dirname "$adopt_skipped_record")"
cat >"$adopt_skipped_record" <<'JSON'
{
  "execution_name": "pmax-pack-daily-skipped-existing",
  "mode": "run",
  "started_at": "2026-08-20T07:55:00Z"
}
JSON
bind_execution_fixture "$adopt_skipped_record" window
cat >"$TMP/adopt-skipped-sequence.jsonl" <<'JSON'
[{"run_id":"run-{day}-20260820-080000000022-{tag}","status":"SKIPPED","credential_fingerprint":"abc123def456","pending_after":"0"}]
JSON
if run_first_run_case 0 "$TMP/adopt-skipped-sequence.jsonl" 1 adopt-skipped \
  2026-06-01 2026-08-20 "$adopt_skipped_root" \
  >"$TMP/adopt-skipped.out" 2>&1; then
  fail "phase 70 accepted a SKIPPED ledger row"
fi
if grep -Fq 'run jobs execute pmax-pack-daily' "$TMP/adopt-skipped-gcloud.log"; then
  fail "phase 70 replaced an adoptable execution before checking its terminal result"
fi
[[ ! -e "$adopt_skipped_record" ]] || \
  fail "phase 70 kept an adopted terminal execution after SKIPPED evidence"
cat >"$TMP/adopt-skipped-retry-sequence.jsonl" <<'JSON'
[{"run_id":"run-{day}-20260820-080000000023-{tag}","status":"SUCCESS","credential_fingerprint":"abc123def456","pending_after":"0","report_uri":"gs://test-report-bucket/reports/test-pmax-project/run-after-skipped.md","image_digest":"europe-west1-docker.pkg.dev/test/repo/image@sha256:current","mode":"run","started_at":"2026-08-20 08:05:00","finished_at":"2026-08-20 08:09:00"}]
JSON
run_first_run_case 0 "$TMP/adopt-skipped-retry-sequence.jsonl" 1 \
  adopt-skipped-retry 2026-06-01 2026-08-20 "$adopt_skipped_root"
assert_contains "$TMP/adopt-skipped-retry-gcloud.log" \
  "run jobs execute pmax-pack-daily"

cat >"$TMP/mismatch-sequence.jsonl" <<'JSON'
[{"run_id":"run-{day}-20260820-080000000024-{tag}","status":"SUCCESS","credential_fingerprint":"wrong","pending_after":"0"}]
JSON
if run_first_run_case 0 "$TMP/mismatch-sequence.jsonl" 1 mismatch \
  >"$TMP/mismatch.out" 2>&1; then
  fail "phase 70 accepted a mismatched credential fingerprint"
fi
assert_contains "$TMP/mismatch.out" "credential_fingerprint does not match"
mismatch_record="$TMP/mismatch-root/deployments/test-pmax-project/first-run-execution-run-sha256-current.json"
[[ ! -e "$mismatch_record" ]] || \
  fail "phase 70 kept a terminal execution after fingerprint refusal"
cat >"$TMP/mismatch-retry-sequence.jsonl" <<'JSON'
[{"run_id":"run-{day}-20260820-080000000025-{tag}","status":"SUCCESS","credential_fingerprint":"abc123def456","pending_after":"0","report_uri":"gs://test-report-bucket/reports/test-pmax-project/run-after-mismatch.md","image_digest":"europe-west1-docker.pkg.dev/test/repo/image@sha256:current","mode":"run","started_at":"2026-08-20 08:05:00","finished_at":"2026-08-20 08:09:00"}]
JSON
run_first_run_case 0 "$TMP/mismatch-retry-sequence.jsonl" 1 mismatch-retry \
  2026-06-01 2026-08-20 "$TMP/mismatch-root"
assert_contains "$TMP/mismatch-retry-gcloud.log" \
  "run jobs execute pmax-pack-daily"

cat >"$TMP/digest-mismatch-sequence.jsonl" <<'JSON'
[{"run_id":"run-{day}-20260820-080000000026-{tag}","status":"SUCCESS","credential_fingerprint":"abc123def456","pending_after":"0","report_uri":"gs://test-report-bucket/reports/test-pmax-project/run-digest-mismatch.md","image_digest":"europe-west1-docker.pkg.dev/test/repo/image@sha256:previous","mode":"run","started_at":"2026-08-20 08:00:00","finished_at":"2026-08-20 08:04:00"}]
JSON
if run_first_run_case 0 "$TMP/digest-mismatch-sequence.jsonl" 1 digest-mismatch \
  >"$TMP/phase70-digest-mismatch.out" 2>&1; then
  fail "phase 70 accepted run evidence from a different image digest"
fi
assert_contains "$TMP/phase70-digest-mismatch.out" \
  "phase-70 recorded image_digest mismatch"

cat >"$TMP/pending-sequence.jsonl" <<'JSON'
[{"run_id":"run-{day}-20260820-080000000027-{tag}","status":"SUCCESS","credential_fingerprint":"abc123def456","pending_after":"2"}]
[{"run_id":"run-{day}-20260820-080000000013-{tag}","status":"SUCCESS","credential_fingerprint":"abc123def456","pending_after":"1"}]
JSON
if run_first_run_case 0 "$TMP/pending-sequence.jsonl" 2 pending \
  2026-06-01 2026-08-20 "$TMP/pending-root" "" 3 "" "" incremental \
  >"$TMP/pending.out" 2>&1; then
  fail "phase 70 exceeded its bounded loop without refusing"
fi
assert_contains "$TMP/pending.out" "checkpoint drain exceeded 2 executions"

# Each execution phase 70 starts carries a tag of its attempt in its run id,
# and phase 70 records the run that carries it. A run or rebuild started by
# hand that ends after phase 70's own is in the ledger since phase 70 started,
# and it is not the run phase 70 records.
for hand_mode in run rebuild; do
  hand_upgrade=0
  [[ "$hand_mode" == run ]] || hand_upgrade=1
  uv run python - "$TMP/hand-$hand_mode.jsonl" "$hand_mode" <<'PYHAND'
import json
import sys
from pathlib import Path

path, mode = sys.argv[1:]
row = {"status": "SUCCESS", "credential_fingerprint": "abc123def456", "pending_after": "0",
       "image_digest": "europe-west1-docker.pkg.dev/test/repo/image@sha256:current", "mode": mode,
       "publish_status": "SUCCESS"}
own = {**row, "run_id": f"{mode}-{{day}}-20260820-080000000032-{{tag}}", "report_uri": "gs://test-report-bucket/reports/own.md",
       "started_at": "2026-08-20 08:00:00", "finished_at": "2026-08-20 08:04:00"}
hand = {**row, "run_id": f"{mode}-2026-08-20-20260820-090000123456", "report_uri": "gs://test-report-bucket/reports/hand.md",
        "started_at": "2026-08-20 08:30:00", "finished_at": "2026-08-20 09:00:00"}
Path(path).write_text(json.dumps([own, hand]) + "\n")
PYHAND
  run_first_run_case "$hand_upgrade" "$TMP/hand-$hand_mode.jsonl" 1 "hand-$hand_mode"
  hand_record="$TMP/hand-$hand_mode-root/deployments/test-pmax-project/first-run-evidence-sha256-current.json"
  [[ "$hand_mode" == run ]] || \
    hand_record="$TMP/hand-$hand_mode-root/deployments/test-pmax-project/upgrade-rebuild-evidence-sha256-current.json"
  hand_tag="$(grep -oE 'PMAX_RUN_ID=p70-[0-9a-f]{16}' "$TMP/hand-$hand_mode-gcloud.log" | cut -d= -f2 || true)"
  [[ "$hand_tag" =~ ^p70-[0-9a-f]{16}$ ]] || fail "phase 70 started its $hand_mode without a tag of its attempt"
  assert_contains "$hand_record" "\"run_id\": \"$hand_mode-2026-08-20-20260820-080000000032-$hand_tag\""
  assert_contains "$hand_record" '"report_uri": "gs://test-report-bucket/reports/own.md"'
  assert_contains "$TMP/hand-$hand_mode-bq.log" "--parameter=run_tag::$hand_tag"
  echo "PASS: phase70 $hand_mode records its own tagged run, not a later one started by hand"
done
# The run's tag goes with the lease marker in the one override of the run.
assert_contains "$TMP/hand-run-gcloud.log" "--update-env-vars=PMAX_LEASE_MODE=first_run,PMAX_RUN_ID=p70-"
assert_contains "$TMP/hand-rebuild-gcloud.log" "--update-env-vars=PMAX_RUN_ID=p70-"

# An execution phase 70 adopts keeps its tag: the fresh execution that timed
# out above recorded the tag it started with, and its adoption read the run
# by that tag without starting another.
timeout_tag="$(grep -oE 'PMAX_RUN_ID=p70-[0-9a-f]{16}' "$TMP/fresh-timeout-gcloud.log" | cut -d= -f2 || true)"
[[ "$timeout_tag" =~ ^p70-[0-9a-f]{16}$ ]] || fail "the timed-out execution started without a tag"
assert_contains "$TMP/fresh-timeout-retry-bq.log" "--parameter=run_tag::$timeout_tag"
grep -Fq "\"run_id\": \"run-2026-08-20-20260820-080000000017-$timeout_tag\"" \
  "$fresh_timeout_root/deployments/test-pmax-project/first-run-evidence-sha256-current.json" || \
  fail "the adopted execution's run was not read by the tag it started with"
assert_contains "$TMP/adopt-bq.log" "--parameter=run_tag::p70-0123456789abcdef"
echo "PASS: phase70 adopted executions keep their run tag"

# A recorded execution without a run tag is settled, never adopted: its run
# could not be told from one started by hand.
untagged_root="$TMP/untagged-root"
untagged_record="$untagged_root/deployments/test-pmax-project/first-run-execution-run-sha256-current.json"
mkdir -p "$(dirname "$untagged_record")"
printf '%s\n' '{"execution_name":"pmax-pack-daily-untagged","mode":"run","started_at":"2026-08-20T07:55:00Z"}' \
  >"$untagged_record"
bind_execution_fixture "$untagged_record" window
uv run python - "$untagged_record" <<'PYUNTAG'
import json
import sys
from pathlib import Path
path = Path(sys.argv[1]); record = json.loads(path.read_text())
record.pop("run_tag"); path.write_text(json.dumps(record))
PYUNTAG
if run_first_run_case 0 "$TMP/adopt-sequence.jsonl" 1 untagged \
  2026-06-01 2026-08-20 "$untagged_root" >"$TMP/untagged.out" 2>&1; then
  fail "phase 70 adopted an execution without a run tag"
fi
assert_contains "$TMP/untagged.out" \
  "settling recorded execution pmax-pack-daily-untagged before restarting an execution without a run tag"
assert_contains "$TMP/untagged.out" "settled execution belongs to a different phase-70 request; rerun the ladder"
[[ ! -e "$untagged_record" ]] || fail "the settled untagged execution record was kept"
[[ ! -s "$TMP/untagged-bq.log" ]] || fail "phase 70 read the ledger for an execution without a run tag"
if grep -Fq 'run jobs execute ' "$TMP/untagged-gcloud.log"; then
  fail "phase 70 started an execution while settling an untagged one"
fi
echo "PASS: phase70 settles an execution without a run tag"

# Phase 85 builds its expected review from the record of the tagged run: the
# same seven fields, the run id ending with the tag, and a signed file with an
# added field is still refused.
review_root="$TMP/review-tag-root"
run_first_run_case 0 "$TMP/run-sequence.jsonl" 1 review-tag 2026-06-01 2026-08-20 "$review_root"
phase70_retry_parity review-tag "$review_root" 2026-08-20 0 >"$TMP/review-tag-parity.out"
review_records="$review_root/deployments/test-pmax-project"
review_run_id="$(uv run python -c 'import json, sys; print(json.load(open(sys.argv[1]))["run_id"])' \
  "$review_records/first-run-evidence-sha256-current.json")"
[[ "$review_run_id" =~ ^run-2026-08-20-20260820-080000000013-p70-[0-9a-f]{16}$ ]] || fail "the reviewed run id does not end with its tag: $review_run_id"
review_signed_case() {
  local label="$1" extra="${2:-}"
  mkdir -p "$TMP/$label-work"
  uv run python - "$TMP/$label.yaml" "$review_run_id" "$extra" <<'PYSIGN'
import sys
from datetime import datetime, timezone
from pathlib import Path
import yaml
path, run_id, extra = sys.argv[1:]
review = {"run_id": run_id,
          "image_digest": "europe-west1-docker.pkg.dev/test/repo/image@sha256:current",
          "report_uri": "gs://test-report-bucket/reports/test-pmax-project/run-2.md",
          "parity_run_id": "parity-1234567890-2026-08-20", "reviewer": "operator@example.test",
          "reviewed_at": datetime.now(timezone.utc).isoformat(), "decision": "GO"}
if extra:
    review[extra] = "added"
Path(path).write_text(yaml.safe_dump(review))
PYSIGN
  PATH="$TMP/bin:$PATH" FAKE_BQ_LOG="$TMP/$label-bq.log" \
  FAKE_BQ_RESPONSE='[{"report_uri":"gs://test-report-bucket/reports/test-pmax-project/run-2.md","status":"SUCCESS","mode":"run","image_digest":"europe-west1-docker.pkg.dev/test/repo/image@sha256:current"}]' \
  PLAN=0 ROOT="$review_root" WORK_DIR="$TMP/$label-work" PROJECT=test-pmax-project DATASET_OPS=pmax_ops \
  IMAGE_REF=europe-west1-docker.pkg.dev/test/repo/image@sha256:current \
  OPERATOR_IDENTITY=operator@example.test PMAX_SIGNED_REVIEW="$TMP/$label.yaml" \
  run_phase "$PHASES/85-review.sh" deploy none none none </dev/null
}
review_signed_case review-tag-signed >"$TMP/review-tag-signed.out" 2>&1 || \
  fail "phase 85 refused the signed review of a tagged run: $(cat "$TMP/review-tag-signed.out")"
uv run python - "$TMP/review-tag-signed.out" "$review_run_id" <<'PYFIELDS'
import sys
from pathlib import Path
lines = [line for line in Path(sys.argv[1]).read_text().splitlines() if line.startswith("review expected ")]
fields = [line.removeprefix("review expected ").split(":", 1)[0] for line in lines]
assert fields == ["run_id", "image_digest", "report_uri", "parity_run_id", "reviewer", "reviewed_at", "decision"], fields
assert lines[0] == "review expected run_id: " + sys.argv[2], lines[0]
PYFIELDS
assert_contains "$TMP/review-tag-signed-bq.log" "--parameter=run_id::$review_run_id"
assert_contains "$review_records/signed-review-validation-sha256-current.json" "\"run_id\": \"$review_run_id\""
if review_signed_case review-tag-extra run_tag >"$TMP/review-tag-extra.out" 2>&1; then
  fail "phase 85 accepted a signed review with an added field"
fi
assert_contains "$TMP/review-tag-extra.out" "signed review YAML has unexpected fields: run_tag"
echo "PASS: phase 85 reviews a tagged run with the same seven fields"


# The drill of a first install: the proof of an upgrade's population run after
# it returns at once (its cases are in deploy/tests/test_deploy_plan.sh).
run_lease_case() {
  local response="$1"
  local label="$2"
  local describe_fail_calls="${3:-}"
  local execution_max_polls="${4:-5}"
  : >"$TMP/$label-gcloud.log"
  : >"$TMP/$label-bq.log"
  : >"$TMP/$label-execution-name-count"
  : >"$TMP/$label-execution-status-count"
  printf '%s\n' pmax-pack-daily-owner pmax-pack-daily-contender \
    >"$TMP/$label-execution-names"
  printf '2026-08-20T08:04:00Z\t1\t0\n%.0s' {1..2} \
    >"$TMP/$label-execution-statuses"
  PATH="$TMP/bin:$PATH" \
  FAKE_GCLOUD_LOG="$TMP/$label-gcloud.log" \
  FAKE_BQ_LOG="$TMP/$label-bq.log" \
  FAKE_BQ_RESPONSE="$response" \
  FAKE_EXECUTION_NAME_SEQUENCE="$TMP/$label-execution-names" \
  FAKE_EXECUTION_NAME_COUNT_FILE="$TMP/$label-execution-name-count" \
  FAKE_EXECUTION_STATUS_SEQUENCE="$TMP/$label-execution-statuses" \
  FAKE_EXECUTION_STATUS_COUNT_FILE="$TMP/$label-execution-status-count" \
  FAKE_DESCRIBE_FAIL_CALLS="$describe_fail_calls" \
  PLAN=0 PROJECT=test-pmax-project REGION=europe-west1 DATASET_OPS=pmax_ops \
  UPGRADE=0 ANCHOR_REHEARSAL_REQUIRED=0 \
  PMAX_LEASE_DRILL_PAUSE_SECONDS=0 PMAX_EXECUTION_POLL_SECONDS=0 \
  PMAX_EXECUTION_MAX_POLLS="$execution_max_polls" \
  run_phase "$PHASES/75-lease-drill.sh" deploy execute capture none
}

zero_skipped_response='[{"success_runs":"1","skipped_runs":"0","failed_runs":"0","matched_runs":"1"}]'
# Two current run rows were found, including a SKIPPED contender, but its lease
# event had a stale suffix or pre-phase timestamp and was excluded by the query.
stale_skipped_response='[{"success_runs":"1","skipped_runs":"0","failed_runs":"0","matched_runs":"2"}]'
[[ "$stale_skipped_response" != "$zero_skipped_response" ]] || \
  fail "stale-SKIPPED fixture does not differ from zero-SKIPPED fixture"

if run_lease_case "$zero_skipped_response" \
  lease-zero-skipped >"$TMP/lease-zero-skipped.out" 2>&1; then
  fail "lease drill accepted zero SKIPPED contenders"
fi
assert_contains "$TMP/lease-zero-skipped.out" \
  "lease drill requires exactly one SUCCESS and one SKIPPED run"

if run_lease_case "$stale_skipped_response" \
  lease-stale-skipped >"$TMP/lease-stale-skipped.out" 2>&1; then
  fail "lease drill accepted a stale SKIPPED event"
fi
assert_contains "$TMP/lease-stale-skipped.out" \
  "lease drill requires exactly one SUCCESS and one SKIPPED run"

if run_lease_case \
  '[{"success_runs":"0","skipped_runs":"1","failed_runs":"1","matched_runs":"2"}]' \
  lease-failed-owner >"$TMP/lease-failed-owner.out" 2>&1; then
  fail "lease drill accepted a failed owner"
fi
assert_contains "$TMP/lease-failed-owner.out" \
  "lease drill requires exactly one SUCCESS and one SKIPPED run"

run_lease_case \
  '[{"success_runs":"1","skipped_runs":"1","failed_runs":"0","matched_runs":"2"}]' \
  lease-good >"$TMP/lease-good.out"
[[ "$(grep -Fc 'run jobs execute pmax-pack-daily' "$TMP/lease-good-gcloud.log")" -eq 2 ]] || \
  fail "lease drill did not launch exactly two executions"
[[ "$(grep -Fc 'run jobs executions describe' "$TMP/lease-good-gcloud.log")" -eq 2 ]] || \
  fail "lease drill did not wait for both executions"
if grep -Fq -- 'PMAX_LEASE_MODE=first_run' \
  "$TMP/lease-good-gcloud.log"; then
  fail "lease drill set the first_run lease marker"
fi
assert_contains "$TMP/lease-good-bq.log" \
  "--parameter=phase_started_at:TIMESTAMP:"
assert_contains "$TMP/lease-good-bq.log" \
  "--parameter=owner_run_id::ldo-"
assert_contains "$TMP/lease-good-bq.log" \
  "--parameter=contender_run_id::ldc-"
assert_contains "$TMP/lease-good-bq.log" \
  "event_ts >= TIMESTAMP_SUB(TIMESTAMP(@phase_started_at), INTERVAL 1 HOUR)"
assert_contains "$TMP/lease-good-bq.log" \
  "ENDS_WITH(run_id, @owner_run_id)"
assert_contains "$TMP/lease-good-bq.log" \
  "ENDS_WITH(run_id, @contender_run_id)"

run_lease_case \
  '[{"success_runs":"1","skipped_runs":"1","failed_runs":"0","matched_runs":"2"}]' \
  lease-describe-tolerant 3 5 >"$TMP/lease-describe-tolerant.out"
[[ "$(<"$TMP/lease-describe-tolerant-execution-status-count")" == 5 ]] || \
  fail "lease drill did not recover after three transient describe errors"
# Phase 75 waits through the same bounded poll as phase 70 (adopt-timeout
# above): reads that never answer stop the drill at EXECUTION_MAX_POLLS.
if run_lease_case \
  '[{"success_runs":"1","skipped_runs":"1","failed_runs":"0","matched_runs":"2"}]' \
  lease-poll-bound 9 2 >"$TMP/lease-poll-bound.out" 2>&1; then
  fail "lease drill exceeded the execution poll bound"
fi
[[ "$(<"$TMP/lease-poll-bound-execution-status-count")" == 2 ]] || \
  fail "lease drill did not stop at EXECUTION_MAX_POLLS"
[[ ! -s "$TMP/lease-poll-bound-bq.log" ]] || \
  fail "lease drill read the ledger after the execution poll bound"

# The drill starts only after the idle assertion; a busy ladder stops it.
first_idle="$(grep -n '^assert_ladder_idle 75-lease-drill$' "$TMP/lease-good-gcloud.log" | head -1 | cut -d: -f1 || true)"
first_execute="$(grep -n '^run jobs execute pmax-pack-daily' "$TMP/lease-good-gcloud.log" | head -1 | cut -d: -f1 || true)"
[[ -n "$first_idle" && -n "$first_execute" && "$first_idle" -lt "$first_execute" ]] || \
  fail "lease drill started an execution before the idle assertion"
if FAKE_LADDER_BUSY=1 run_lease_case \
  '[{"success_runs":"1","skipped_runs":"1","failed_runs":"0","matched_runs":"2"}]' \
  lease-busy >"$TMP/lease-busy.out" 2>&1; then
  fail "lease drill started on a busy ladder"
fi
if grep -Fq 'run jobs execute' "$TMP/lease-busy-gcloud.log"; then
  fail "lease drill started an execution on a busy ladder"
fi

check_suite_ledger baseline
echo "PASS: deploy first-run and lease contracts"
