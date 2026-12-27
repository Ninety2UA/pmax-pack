#!/usr/bin/env bash
# The real deploy.sh, live (no --plan), once per route (first deploy and
# upgrade), on the stateful gcloud and bq fakes in fakes/cloud_fake.py. Each run
# goes through every phase up to the first operator stop the ladder has, the
# unlisted human-run phase 68, so phases 00 to 65 run their live branches
# (10, 20, 45, 55 and 60 among them) against one cloud state. Phase 95 then
# runs on the cloud each route left: before the missed-night policy, with the
# policy switched off, and with the policy on.
#
# Every route has a cloud of its own: state, object store, gcloud config folder
# and call logs. PMAX_TEST_WORKERS routes run side by side (default 1, one after
# the other). PMAX_TEST_LIVE_DUMP names a folder that receives the output,
# status, call logs and cloud state of every route and resume step;
# PMAX_TEST_LIVE_IMAGE_TAG replaces the image tag, which otherwise comes from
# the clock, so that two dumps can be compared.
set -euo pipefail

# shellcheck source=lib.sh
# shellcheck disable=SC1091
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

LIVE="$TMP/live"
# The bq flag lists the fake reads from the installed CLI, kept for this run.
BQ_HELP_CACHE="$LIVE/bq-help"
mkdir -p "$LIVE/bin" "$BQ_HELP_CACHE"
FAKE_PYTHON="$(cd "$ROOT" && "$REAL_UV" run python -c 'import sys; print(sys.executable)')"
REAL_GIT="$(command -v git)"
export FAKE_PYTHON REAL_GIT

for tool in gcloud bq; do
  cat >"$LIVE/bin/$tool" <<SH
#!/usr/bin/env bash
exec "\$FAKE_PYTHON" "$ROOT/deploy/tests/fakes/cloud_fake.py" $tool "\$@"
SH
  chmod +x "$LIVE/bin/$tool"
done
# The runtime and the network helpers never run: pmax-pack probe answers for
# the credential, the retention preview is empty, the dataset grant helper is recorded, any other pmax-pack
# call fails the run. Every other uv call is the real one.
cat >"$LIVE/bin/uv" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >>"$FAKE_UV_LOG"
if [[ "${1:-}" == run && "${2:-}" == pmax-pack ]]; then
  [[ "${3:-}" == probe ]] && exit 0
  # The preview before the resume: nothing to change.
  if [[ "$*" == "run pmax-pack retention" ]]; then printf 'retention changes sha256: %064d\n' 0; exit 0; fi
  echo "live-ladder fake: unexpected runtime call: $*" >&2
  exit 97
fi
if [[ "${1:-}" == run && "${2:-}" == python && "${3:-}" == */deploy/lib/grant_dataset_access.py ]]; then
  echo "granted"
  exit 0
fi
exec "$REAL_UV" "$@"
SH
chmod +x "$LIVE/bin/uv"
cat >"$LIVE/bin/git" <<'SH'
#!/usr/bin/env bash
if [[ "$*" == *" rev-parse HEAD" ]]; then printf '%040d\n' 7; exit 0; fi
if [[ "$*" == *" rev-parse HEAD:./" ]]; then printf '%040d\n' 9; exit 0; fi
# The driver's read of its own build inputs in a product copy, which is no
# work tree: committed. The anchor checkout is read by the real git.
if [[ "$1" == -C && -f "$2/deploy/deploy.sh" && "$3" == status ]]; then exit 0; fi
exec "$REAL_GIT" "$@"
SH
chmod +x "$LIVE/bin/git"
cp "$TMP/bin/docker" "$LIVE/bin/docker"

# Every launch of an upgrade names the anchor checkout. This one is a clean
# git work tree with the files phase 00 looks for and the config parser
# deploy/lib/anchor_config.py loads from it; the git fake above answers its
# HEAD, which rollback-anchor.txt then names.
ANCHOR_CHECKOUT="$LIVE/anchor-checkout"
mkdir -p "$ANCHOR_CHECKOUT/src/pmax_pack"
cp "$ROOT/src/pmax_pack/config.py" "$ANCHOR_CHECKOUT/src/pmax_pack/config.py"
printf 'steps: []\n' >"$ANCHOR_CHECKOUT/src/pmax_pack/manifest.yaml"
printf '# anchor fixture\n' >"$ANCHOR_CHECKOUT/src/pmax_pack/cli.py"
printf '[project]\nname = "anchor"\n' >"$ANCHOR_CHECKOUT/pyproject.toml"
"$REAL_GIT" -C "$ANCHOR_CHECKOUT" init -q
"$REAL_GIT" -C "$ANCHOR_CHECKOUT" add -A
"$REAL_GIT" -C "$ANCHOR_CHECKOUT" -c user.name=anchor -c user.email=anchor@example.test \
  -c commit.gpgsign=false -c core.hooksPath=/dev/null commit -q -m anchor

# A private product copy: the ladder writes deployments/ under its root.
make_root() {
  local root="$1" entry
  mkdir -p "$root"
  for entry in "$ROOT"/* "$ROOT"/.[!.]*; do
    case "${entry##*/}" in
      # Without the bytecode folders: another harness may be writing there.
      # Not with tar: GNU tar exits 1 when a folder changes while it reads it.
      deploy) "$FAKE_PYTHON" -c 'import shutil, sys
shutil.copytree(sys.argv[1], sys.argv[2], symlinks=True, ignore=shutil.ignore_patterns("__pycache__"))' \
        "$entry" "$root/deploy" ;;
      deployments|.venv|.git) ;;
      *) ln -s "$entry" "$root/${entry##*/}" ;;
    esac
  done
}

seed_state() {
  local seed="$1" state="$2" store="$3"
  "$FAKE_PYTHON" - "$seed" "$state" "$store" "$TMP/config-window.yaml" <<'PY'
import json
import shutil
import sys
from pathlib import Path

route, state_path, store, config = sys.argv[1:]
state = {
    "project": "test-pmax-project", "operator": "operator@example.test", "store": store,
    "projects": {"test-pmax-project": {"projectId": "test-pmax-project", "projectNumber": "123456789012",
                                       "labels": {"app": "pmax"}}},
    "org_policies": {"iam.allowedPolicyMemberDomains": {"spec": {"rules": [{"values": {"allowedValues": ["is:example.test"]}}]}}},
    "query_rows": [{"row_count": "4", "observed_days": "2", "latest_observed_day": "2026-12-05"}],
}
if route == "upgrade":
    # The cloud a completed first deploy leaves behind.
    stored = Path(store) / "upgrade-config.yaml"
    shutil.copyfile(config, stored)
    state["services"] = {"run.googleapis.com": True}
    state["jobs"] = {"pmax-pack-daily": {"metadata": {"name": "pmax-pack-daily", "labels": {"app": "pmax"}},
        "spec": {"template": {"spec": {"template": {"spec": {"containers": [{
            "image": "europe-west1-docker.pkg.dev/test-pmax-project/pmax-pack/pmax-pack@sha256:" + "a" * 64,
            # The live job mounts a secret volume, so the regular deploy must
            # clear the mount together with the volume.
            "volumeMounts": [{"name": "vol-1", "mountPath": "/secrets"}]}]}}}}}}}
    state["objects"] = {"gs://test-config-bucket/test.yaml": {"name": "test.yaml", "generation": "1", "local": str(stored)}}
    state["secrets"] = {"pmax-google-ads": {"name": "pmax-google-ads", "versions": {"6": "previous: credential\n"}}}
    # The live job as an earlier release left it: enabled, with its retries.
    state["scheduler"] = {"pmax-pack-daily": {
        "name": "pmax-pack-daily", "state": "ENABLED", "attemptDeadline": "60s",
        "retryConfig": {"retryCount": 3, "minBackoffDuration": "15s", "maxBackoffDuration": "60s",
                        "maxDoublings": 5, "maxRetryDuration": "0s"}}}
    state["service_accounts"] = {
        f"{name}@test-pmax-project.iam.gserviceaccount.com": {
            "email": f"{name}@test-pmax-project.iam.gserviceaccount.com", "policy": {"bindings": []}}
        for name in ("pmax-runtime", "pmax-invoker", "pmax-build", "pmax-looker")}
    # A policy with an unrelated grant and a partial audit config: the
    # rewrite must keep the grant and the other service's audit settings.
    state["project_policy"] = {"etag": "BwU=", "bindings": [
        {"role": "roles/viewer", "members": ["user:keep@example.test"]}],
        "auditConfigs": [
            {"service": "bigquery.googleapis.com", "auditLogConfigs": [{"logType": "DATA_READ"}]},
            {"service": "allServices", "auditLogConfigs": [{"logType": "ADMIN_READ"}]}]}
Path(state_path).write_text(json.dumps(state))
PY
}

# run_route ROUTE SEED [NAME=VALUE ...]: one ladder run on a cloud seeded as
# SEED, with the extra variables in the ladder's environment.
run_route() {
  local route="$1" seed="$2"
  shift 2
  local root="$LIVE/$route-root" state="$LIVE/$route-state.json" store="$LIVE/$route-store"
  local -a route_args=(--config-file "$TMP/config-live.yaml")
  make_root "$root"
  # What the launch holds after phase 65, for the state check of phase 95 below.
  cat >>"$root/deploy/phases/65-config.sh" <<SH
declare -p RUNTIME_SA PMAX_ENV CONFIG_URI CONFIG_GENERATION JOB_URI JOB_SCHEDULE INVOKER_SA ACCOUNT_TIMEZONE \\
  SECRET_NAME SECRET_VERSION PROJECT_NUMBER LAUNCH_PRODUCT_TREE >"$LIVE/$route-launch.env"
cp "\$CONFIG_LOCAL" "$LIVE/$route-config.yaml"
SH
  mkdir -p "$store"
  seed_state "$seed" "$state" "$store"
  if [[ "$seed" == upgrade ]]; then
    route_args=(--upgrade)
    mkdir -p "$root/deployments/test-pmax-project"
    printf 'sm_resource: pmax-google-ads\nsm_version: 6\n' >"$root/deployments/test-pmax-project/deployment.yaml"
    # The anchor is the image the seeded Job runs, built from the checkout's HEAD.
    printf 'anchor_source_commit=%040d\nanchor_digest=%s\n' 7 \
      "europe-west1-docker.pkg.dev/test-pmax-project/pmax-pack/pmax-pack@sha256:$(printf 'a%.0s' {1..64})" \
      >"$root/deployments/test-pmax-project/rollback-anchor.txt"
    # The operator's characterization list, which phase 00 of an upgrade reads.
    printf '{}\n' >"$root/deployments/test-pmax-project/source-characterization-rows.json"
    set -- PMAX_ANCHOR_CHECKOUT="$ANCHOR_CHECKOUT" "$@"
  fi
  : >"$LIVE/$route-calls.jsonl"
  : >"$LIVE/$route-uv.log"
  : >"$LIVE/$route-docker.log"
  local status=0
  env PATH="$LIVE/bin:$PATH" FAKE_CLOUD_STATE="$state" FAKE_CLOUD_LOG="$LIVE/$route-calls.jsonl" \
    FAKE_UV_LOG="$LIVE/$route-uv.log" FAKE_DOCKER_LOG="$LIVE/$route-docker.log" \
    FAKE_BQ_HELP_CACHE="$BQ_HELP_CACHE" GOOGLE_APPLICATION_CREDENTIALS="$LIVE/no-adc.json" \
    CLOUDSDK_CONFIG="$LIVE/$route-gcloud-config" \
    PMAX_CONFIRMED_PHASES=10-apis,40-iam,45-wif,55-invoker PMAX_OAUTH_PUBLISHING_STATUS=production \
    PMAX_OPERATOR_MEMBER=user:operator@example.test PMAX_DEPLOYER_MEMBER=user:operator@example.test \
    PMAX_LOOKER_PROBE_EXPIRES_AT=2099-01-01T00:00:00Z PMAX_MIGRATION_REVIEWED=1 PMAX_RETENTION_CONFIRMED=91 \
    PMAX_RUN_DAY=2026-12-06 PMAX_NOTIFICATION_CHANNEL=projects/test-pmax-project/notificationChannels/1 \
    PMAX_CI_DAILY_QUERY_QUOTA_MIB=1024 \
    ${PMAX_TEST_LIVE_IMAGE_TAG:+"PMAX_IMAGE_TAG=$PMAX_TEST_LIVE_IMAGE_TAG"} "$@" \
    bash "$root/deploy/deploy.sh" --project test-pmax-project --region europe-west1 \
      --config-uri gs://test-config-bucket/test.yaml --credential-file "$TMP/credential.yaml" \
      "${route_args[@]}" </dev/null >"$LIVE/$route.out" 2>&1 || status=$?
  printf '%s\n' "$status" >"$LIVE/$route.status"
}

# start_route takes run_route's arguments and runs the routes in groups of
# PMAX_TEST_WORKERS. Each pid gets a `wait` of its own: a bare `wait` reports
# success whatever the children did, and one `wait` for several pids reports
# only the last.
# A wrapper that exits non-zero fails the harness here; the ladder's own exit
# status is in the route's status file and is judged by the checks below.
route_workers="${PMAX_TEST_WORKERS:-1}"
[[ "$route_workers" =~ ^[1-9][0-9]*$ ]] || fail "PMAX_TEST_WORKERS must be a positive integer, not '$route_workers'"
running_routes=""
running_count=0
start_route() {
  if (( route_workers <= 1 )); then
    run_route "$@"
    return
  fi
  run_route "$@" &
  running_routes="$running_routes $1:$!"
  running_count=$((running_count + 1))
  if (( running_count == route_workers )); then finish_routes; fi
}
finish_routes() {
  local entry failed_routes=""
  for entry in $running_routes; do
    wait "${entry##*:}" || failed_routes="$failed_routes ${entry%%:*}"
  done
  running_routes=""
  running_count=0
  [[ -z "$failed_routes" ]] || fail "the live ladder did not run to its end on:$failed_routes"
}

cat "$TMP/config.yaml" - >"$TMP/config-live.yaml" <<'YAML'
editors: ["user:editor@example.test"]
looker_service_agents: ["serviceAccount:agent-a@example.test"]
YAML
printf 'storage: window\n' | cat "$TMP/config-live.yaml" - >"$TMP/config-window.yaml"
# The three longest routes start first.
start_route first first
start_route upgrade upgrade
# A read that fails without a 404 stops the phase; it never counts as absent
# and never leads to a create over a resource the ladder could not read.
start_route scheduler-read-fails upgrade "FAKE_CLOUD_FAIL=scheduler jobs describe"
start_route dataset-read-fails first "FAKE_CLOUD_FAIL=show"
# A 403 that quotes a resource name holding "404" is still a refusal: gcloud
# words a 403 as "does not have permission to access ... (or it may not
# exist)" (googlecloudsdk/api_lib/util/exceptions.py).
start_route secret-denied-names-404 first "FAKE_CLOUD_FAIL=secrets describe" \
  "FAKE_CLOUD_FAIL_DETAIL=[operator@example.test] does not have permission to access projects instance [test-pmax-404]"
# Service accounts are read through a filtered list: a failed list stops
# phase 40 before any create.
start_route service-account-list-fails first "FAKE_CLOUD_FAIL=iam service-accounts list"
finish_routes

# Phase 95 on the cloud each route left behind (Scheduler paused by phase 60,
# no missed-night policy yet): the real phase script and the real ladder
# functions, with the alert-proof record check replaced, because this part is
# about the Scheduler only, and with the check of the operator's login. The
# state check before the resume is the real one: it compares the cloud phases
# 50 to 65 and 90 left with what they exported. After the ladder's idle check
# phase 95 must refuse before the missed-night policy exists and again while
# the policy is switched off; once phase 90's writer has written the policy
# enabled, it sets every retry value and then resumes. The job starts phase 95 with doublings other
# than the ruled ones, as an earlier hand edit would leave them. The first
# deploy route runs it with UPGRADE=0, as a first install's continuation does.
# The upgrade route runs it with UPGRADE=1, so its observation gate and the
# release's real check before the resume run too, on the records phases 75,
# 85 and 88 of the launch would have left, on what they would have set in the
# ladder's shell, and on the cloud's answers to the re-check.
# Phase 95 runs in the route's own records, with the generation and image of
# the continuation the route's phase 25 and 50 left: the resume is marked for
# them, and refused without them.
"$FAKE_PYTHON" - "$ROOT/deploy/deploy.sh" "$LIVE/functions.sh" <<'PY'
import re
import sys
from pathlib import Path

source = Path(sys.argv[1]).read_text()
Path(sys.argv[2]).write_text("\n".join(re.findall(r"^\w+\(\) \{.*?^\}", source, re.M | re.S)) + "\n")
PY
cat >"$LIVE/missed-run-policy-disabled.json" <<'JSON'
{"displayName": "pMax pack missed daily run", "combiner": "OR", "enabled": false, "conditions": [],
 "notificationChannels": ["projects/test-pmax-project/notificationChannels/1"]}
JSON
cat >"$LIVE/missed-run-policy.json" <<'JSON'
{"displayName": "pMax pack missed daily run", "combiner": "OR", "enabled": true, "conditions": [],
 "notificationChannels": ["projects/test-pmax-project/notificationChannels/1"]}
JSON
sed 's|NOTIFICATION_CHANNEL_ID|projects/test-pmax-project/notificationChannels/1|' "$ROOT/deploy/alert-policy.json" \
  >"$LIVE/failed-job-policy.json"
resume_step() {
  local route="$1" step="$2" policy="${3:-$LIVE/missed-run-policy.json}" status=0 upgrade=0 line
  local -a proof=()
  if [[ "$route" == upgrade ]]; then
    upgrade=1
  fi
  while IFS= read -r line; do proof+=("$line"); done <"$LIVE/$route-resume-proof.env"
  env PATH="$LIVE/bin:$PATH" FAKE_CLOUD_STATE="$LIVE/$route-resume-state.json" \
    FAKE_CLOUD_LOG="$LIVE/$route-resume-calls.jsonl" FAKE_UV_LOG="$LIVE/$route-uv.log" \
    FAKE_DOCKER_LOG="$LIVE/$route-docker.log" FAKE_BQ_HELP_CACHE="$BQ_HELP_CACHE" \
    CLOUDSDK_CONFIG="$LIVE/$route-gcloud-config" CLOUDSDK_CORE_DISABLE_PROMPTS=1 \
    ROOT="$LIVE/$route-root" IMAGE_REF="$RESUME_IMAGE_REF" LADDER_GENERATION="$RESUME_GENERATION" \
    ALERT_PROOF_RECORD="$RESUME_ALERT_PROOF" ALERT_PROOF_SHA256="$RESUME_ALERT_PROOF_SHA256" \
    WORK_DIR="$LIVE" PLAN=0 UPGRADE="$upgrade" PROJECT=test-pmax-project REGION=europe-west1 \
    REPORT_BUCKET=test-report-bucket DATASET_VERIFY=pmax_marts_verify PHASE_ROOT="$ROOT/deploy/phases" \
    REVIEW_RECORDED=1 ALERT_PROVEN=1 PMAX_ALERT_CONFIRMED=1 PMAX_SKIPPED_ALERT_SILENT=1 \
    PMAX_NOTIFICATION_CHANNEL=projects/test-pmax-project/notificationChannels/1 LAUNCH_DAY="$(date -u +%Y-%m-%d)" \
    ${proof[@]+"${proof[@]}"} bash -c 'set -euo pipefail
      source "$1"
      source "$4-launch.env"
      CONFIG_LOCAL="$4-config.yaml"
      validate_alert_proof() { :; }
      capture_retention_operator() { :; }
      case "$3" in
        failed-job) upsert_alert_policy run_cmd "pMax pack failed job" "$WORK_DIR/failed-job-policy.json" ;;
        policy) upsert_alert_policy run_cmd "pMax pack missed daily run" "$2" ;;
        resume) source "$ROOT/deploy/phases/95-resume.sh" ;;
      esac' bash "$LIVE/functions.sh" "$policy" "$step" "$LIVE/$route" \
    >"$LIVE/$route-resume-$step.out" 2>&1 </dev/null || status=$?
  printf '%s\n' "$status" >>"$LIVE/$route-resume.status"
}
for route in first upgrade; do
  "$FAKE_PYTHON" - "$LIVE/$route-state.json" "$LIVE/$route-resume-state.json" <<'PY'
import json
import sys
from pathlib import Path

state = json.loads(Path(sys.argv[1]).read_text())
state["scheduler"]["pmax-pack-daily"]["retryConfig"]["maxDoublings"] = 16
Path(sys.argv[2]).write_text(json.dumps(state))
PY
  read -r RESUME_IMAGE_REF RESUME_GENERATION < <("$FAKE_PYTHON" -c 'import json, sys
state = json.load(open(sys.argv[1]))
print(state["image_ref"], state["generation"])' "$LIVE/$route-root/deployments/test-pmax-project/ladder-continuation.json")
  # Phase 90's alert proof of the generation, which the resume names (its
  # record check is replaced above).
  RESUME_ALERT_PROOF="$("$FAKE_PYTHON" - "$LIVE/$route-root/deployments/test-pmax-project" "$RESUME_IMAGE_REF" \
    "$RESUME_GENERATION" <<'PY'
import json
import sys
from pathlib import Path

records, image, generation = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
proof = records / ("alert-proof-" + image.rsplit("@", 1)[-1].replace(":", "-") + ".json")
if not proof.exists():
    proof.write_text(json.dumps({"image_digest": image, "generation": generation}))
print(proof)
PY
)"
  # The sha256 the replaced record check takes of the bytes it checked.
  RESUME_ALERT_PROOF_SHA256="$("$FAKE_PYTHON" -c 'import hashlib, sys
print(hashlib.sha256(open(sys.argv[1], "rb").read()).hexdigest())' "$RESUME_ALERT_PROOF")"
  # What phases 75 and 85 of either launch would have left for phase 95: the
  # run that published and the review of it, with the sha256 the ladder keeps.
  "$FAKE_PYTHON" - "$LIVE/$route-root/deployments/test-pmax-project" "$RESUME_IMAGE_REF" \
    >"$LIVE/$route-resume-proof.env" <<'PY'
import hashlib
import json
import sys
from pathlib import Path

records, image = Path(sys.argv[1]), sys.argv[2]
key = image.rsplit("@", 1)[-1].replace(":", "-")
population_run = "run-2026-12-06-20261206-070000000000-ldo-20261206070000-1"
validation = records / f"signed-review-validation-{key}.json"
validation.write_text(json.dumps({
    "validated": True, "decision": "GO", "image_digest": image, "run_id": population_run,
    "recorded_run_started_at": "2026-12-06T07:00:00+00:00",
    "report_uri": f"gs://test-report-bucket/reports/test-pmax-project/{population_run}.md",
    "parity_run_id": "parity-fixture", "reviewer": "operator@example.test",
    "reviewed_at": "2026-12-06T08:45:00+00:00", "validated_at": "2026-12-06T08:46:00+00:00"},
    indent=2, sort_keys=True) + "\n")
published = records / f"published-run-evidence-{key}.json"
published.write_text(json.dumps({
    "run_id": population_run, "image_digest": image, "mode": "run", "status": "SUCCESS",
    "started_at": "2026-12-06T07:00:00Z"}))
for name, path in (("PUBLISHED_RUN_RECORD_SHA256", published), ("REVIEW_VALIDATION_SHA256", validation)):
    print(f"{name}={hashlib.sha256(path.read_bytes()).hexdigest()}")
PY
  if [[ "$route" == upgrade ]]; then
    "$FAKE_PYTHON" - "$ROOT" "$LIVE" "$RESUME_IMAGE_REF" "$RESUME_GENERATION" "$ANCHOR_CHECKOUT" \
      "$TMP/config-window.yaml" >>"$LIVE/upgrade-resume-proof.env" <<'PY'
# What phases 75 and 88 of the upgrade's launch would have left besides for
# phase 95: their records in the route's records folder, what they set in
# the ladder's shell (printed here as NAME=VALUE lines), and the cloud's
# answers to the re-check, written into the resume state.
import hashlib
import json
import sys
from pathlib import Path

product, live, image, generation, anchor, config = sys.argv[1:]
sys.path.insert(0, product + "/deploy/lib")
import rollback_release
from pmax_pack.retention import new_step_names

day, key = "2026-12-06", image.rsplit("@", 1)[-1].replace(":", "-")
records = Path(live) / "upgrade-root/deployments/test-pmax-project"
tags = {"DRY_RUN_TAG": "d88-" + "1" * 16, "CANDIDATE_RUN_TAG": "c88-" + "2" * 16, "ANCHOR_RUN_TAG": "a88-" + "3" * 16}
runs = {name: f"rebuild-{day}-20261206-0900000000{index}0-{tags[tag]}" for index, (name, tag) in enumerate((
    ("DRY_RUN_RUN_ID", "DRY_RUN_TAG"), ("CANDIDATE_REBUILD_RUN_ID", "CANDIDATE_RUN_TAG"),
    ("ANCHOR_REBUILD_RUN_ID", "ANCHOR_RUN_TAG")))}
population_run = json.loads((records / f"published-run-evidence-{key}.json").read_text())["run_id"]
t = "2026-12-06T08:30:00.000000Z"
fourteen, eight = list(rollback_release.reporting_ddl_steps()), list(rollback_release.ANCHOR_REPORTING_DDL)
counts = json.dumps({table: 10 for table in fourteen}, sort_keys=True, separators=(",", ":"))
candidate, anchor_run = runs["CANDIDATE_REBUILD_RUN_ID"], runs["ANCHOR_REBUILD_RUN_ID"]
record = records / f"rehearsal-evidence-{key}.json"
record.write_text(json.dumps({
    "image_digest": image, "target_dataset": "pmax_marts_verify", "confirmed_value": "91",
    "rehearsal_passed": True, "option_map_asserted": True, "never_expire_asserted": True,
    "looker_probes_passed": True, "anchor_rehearsal_applicable": True, "anchor_rebuild_passed": True,
    "twin_restored": True, "twin_diff_passed": True, "release_proof_passed": True,
    "anchor_source_commit": "%040d" % 7, "anchor_digest": "test-image@sha256:anchor", "anchor_checkout": anchor,
    "anchor_hard_failures": 0, "anchor_as_of": day,
    "anchor_report_uri": f"gs://test-report-bucket/reports/test-pmax-project/{anchor_run}.md",
    "proof": {"status": "PASSED", "image_digest": image, "run_day": day, "population_run_id": population_run,
              "population_t": t, "candidate_rebuild_run_id": candidate, "anchor_rebuild_run_id": anchor_run,
              "candidate_snapshot": {"path": live + "/candidate/snapshot.duckdb", "sha256": "1" * 64,
                                     "tables": fourteen},
              "anchor_snapshot": {"path": live + "/anchor/snapshot.duckdb", "sha256": "2" * 64, "tables": eight},
              "checker": {"passed": True, "tables": fourteen, "exit": 0},
              "diff": {"passed": True, "tables": eight, "exit": 0},
              "caps": {"passed": True, "run_id": candidate,
                       "steps": {name: {"class": "billed", "measured": 10485760, "passed": True}
                                 for name in new_step_names(Path(anchor) / "src/pmax_pack/manifest.yaml")}}}}))
(records / f"population-evidence-{key}.json").write_text(json.dumps({"image_digest": image, "entries": [
    {"run_day": day, "run_id": population_run, "generation": generation, "started_at": "2026-12-06T07:00:00.000000Z",
     "t": t}]}))
floor = [{"row_count": "4", "observed_days": "2", "latest_observed_day": "2026-12-05"}]
baseline = records / f"observation-before-{key}-{generation}-pass1.json"
for path in (baseline, records / "observation-before.json"):
    path.write_text(json.dumps(floor))
state_path = Path(live) / "upgrade-resume-state.json"
state = json.loads(state_path.read_text())
state["query_answers"] = [
    {"contains": "AS run_rows", "rows": [
        {"table_name": table, "row_count": "10", "run_rows": "10", "run_ids": "1", "run_id": population_run,
         "as_of_rows": "10", "as_of_days": "1", "as_of": day} for table in fourteen]},
    {"contains": "event_ts >= TIMESTAMP(@t)", "rows": [
        {"run_id": run_id, "first_event": "2026-12-06T09:00:00.000000Z", "status": "SUCCESS", "mode": "rebuild",
         "as_of": day} for run_id in runs.values()]}]
state_path.write_text(json.dumps(state))
values = {"RUN_DAY": day, "CONFIG_LOCAL": config, "STORAGE": "window", "REPORTING_WINDOW_DAYS": "90",
          "POPULATION_RUN_ID": population_run, "POPULATION_T": t, "POPULATION_TABLE_ROWS": counts, **tags, **runs,
          "REHEARSAL_RECORD_SHA256": hashlib.sha256(record.read_bytes()).hexdigest(),
          "OBSERVATION_PASS1_RECORD": str(baseline),
          "OBSERVATION_SQL": "SELECT COUNT(*) AS row_count, COUNT(DISTINCT observed_date) AS observed_days, "
                             "MAX(observed_date) AS latest_observed_day FROM `test-pmax-project.pmax_raw.raw_observations`"}
for name, value in values.items():
    print(f"{name}={value}")
PY
  fi
  : >"$LIVE/$route-resume-calls.jsonl"
  resume_step "$route" failed-job
  : >"$LIVE/$route-resume-calls.jsonl"
  : >"$LIVE/$route-resume.status"
  resume_step "$route" resume
  cp "$LIVE/$route-resume-state.json" "$LIVE/$route-refused-state.json"
  mv "$LIVE/$route-resume-resume.out" "$LIVE/$route-resume-refused.out"
  resume_step "$route" policy "$LIVE/missed-run-policy-disabled.json"
  wc -l <"$LIVE/$route-resume-calls.jsonl" >"$LIVE/$route-disabled-from"
  resume_step "$route" resume
  wc -l <"$LIVE/$route-resume-calls.jsonl" >"$LIVE/$route-disabled-to"
  cp "$LIVE/$route-resume-state.json" "$LIVE/$route-disabled-state.json"
  mv "$LIVE/$route-resume-resume.out" "$LIVE/$route-resume-disabled.out"
  resume_step "$route" policy
  resume_step "$route" resume
done

[[ -z "${PMAX_TEST_LIVE_DUMP:-}" ]] || \
  cp "$LIVE"/*.out "$LIVE"/*.status "$LIVE"/*.jsonl "$LIVE"/*.log "$LIVE"/*-state.json \
    "$LIVE"/*-disabled-from "$LIVE"/*-disabled-to "$PMAX_TEST_LIVE_DUMP/"

"$FAKE_PYTHON" - "$LIVE" <<'PY'
import json
import sys
from pathlib import Path

live = Path(sys.argv[1])
problems = []


def image_read(call):
    """The re-check's read of the job's image, beside the state check's whole describe."""
    return call["args"][:3] == ["run", "jobs", "describe"] and "--format=json" not in call["args"]


for route, message, forbidden in (
        ("scheduler-read-fails", "could not read Scheduler job pmax-pack-daily", "scheduler jobs create"),
        ("dataset-read-fails", "could not read dataset pmax_raw", "mk"),
        ("secret-denied-names-404", "could not read secret pmax-google-ads: the read was refused", "secrets create"),
        ("service-account-list-fails", "could not list service accounts", "iam service-accounts create")):
    out = (live / f"{route}.out").read_text()
    calls = [json.loads(line) for line in (live / f"{route}-calls.jsonl").read_text().splitlines()]
    if (live / f"{route}.status").read_text().strip() == "0" or message not in out:
        problems.append(f"{route}: a failed read did not stop the ladder:\n" + "\n".join(out.splitlines()[-6:]))
    if any(" ".join(a for a in c["args"] if not a.startswith("-")).startswith(forbidden) for c in calls):
        problems.append(f"{route}: the ladder ran {forbidden} after a failed read")
for route in ("first", "upgrade"):
    out = (live / f"{route}.out").read_text()
    status = (live / f"{route}.status").read_text().strip()
    calls = [json.loads(line) for line in (live / f"{route}-calls.jsonl").read_text().splitlines()]
    state = json.loads((live / f"{route}-state.json").read_text())

    def check(condition, message):
        if not condition:
            problems.append(f"{route}: {message}")

    stop = "human-owned phase 68-migration needs the operator"
    failed_calls = [f"{c['tool']} {' '.join(c['args'])[:160]} -> {c.get('error', '')[:160]}"
                    for c in calls if c["exit"] != 0]
    check(status != "0" and stop in out, f"did not stop at the phase-68 operator gate (exit {status}); tail:\n"
          + "\n".join(out.splitlines()[-12:]) + "\nfailed calls:\n" + "\n".join(failed_calls[-6:]))
    refused = [c for c in calls if "the installed CLI would refuse this call" in c.get("error", "")
               or "Error in query string" in c.get("error", "")]
    check(not refused, "a call the installed CLI would refuse: " + "; ".join(c["error"] for c in refused)[:600])
    check(not [c for c in calls if c["exit"] in (97, 98)], "a leaf the fake does not model: "
          + "; ".join(c["tool"] + " " + " ".join(c["args"])[:120] + " -> " + c["error"]
                      for c in calls if c["exit"] in (97, 98))[:900])
    for phase in ("10-apis", "20-datasets-buckets", "45-wif", "55-invoker", "60-scheduler", "65-config"):
        check(f"PHASE {phase}" in out, f"phase {phase} did not run")
    # 10: the APIs are on; 20: datasets and buckets exist with labels.
    check("run.googleapis.com" in state.get("services", {}) and "googleads.googleapis.com" in state.get("services", {}),
          "phase 10 did not enable the APIs")
    datasets = state.get("datasets", {})
    check(datasets and all(d["labels"].get("app") == "pmax" for d in datasets.values()), "phase 20 datasets missing or unlabelled")
    # 20: the build bucket's delete rule needs 20-build-lifecycle, which this
    # run does not list: the rule is left out and the ladder goes on.
    build_bucket = state.get("buckets", {}).get("gs://test-pmax-project_cloudbuild", {})
    check("lifecycle" not in build_bucket and "left out the 30-day delete rule for source/" in out,
          "phase 20 switched on the build-bucket rule without the operator's entry")
    check("lifecycle" in state.get("buckets", {}).get("gs://test-report-bucket", {}),
          "phase 20 did not apply the report bucket's rule")
    for bucket in ("gs://test-report-bucket", "gs://test-config-bucket", "gs://test-pmax-project_cloudbuild"):
        check(state.get("buckets", {}).get(bucket, {}).get("labels", {}).get("app") == "pmax", f"phase 20 bucket {bucket}")
    # 45: the daily query quota override and its alert policy.
    check("quota_override" in state, "phase 45 wrote no quota override")
    check(any("query quota" in p.get("displayName", "") for p in state.get("alert_policies", {}).values()),
          "phase 45 created no quota alert policy")
    # 55: the invoker binding on the job; 60: the Scheduler job, paused.
    job = state.get("jobs", {}).get("pmax-pack-daily", {})
    check(any(b["role"] == "roles/run.invoker" for b in job.get("policy", {}).get("bindings", [])), "phase 55 bound no invoker")
    scheduler = state.get("scheduler", {}).get("pmax-pack-daily", {})
    check(scheduler.get("state") == "PAUSED", "phase 60 left Scheduler unpaused")
    # 60: no retries before the missed-night policy exists, on a new job and on
    # a job that had them.
    check(scheduler.get("retryConfig", {}).get("retryCount") == 0,
          f"phase 60 left the Scheduler with retries: {scheduler.get('retryConfig')}")
    writes = [i for i, c in enumerate(calls) if c["args"][:3] == ["scheduler", "jobs", "create" if route == "first" else "update"]]
    pauses = [i for i, c in enumerate(calls) if c["args"][:3] == ["scheduler", "jobs", "pause"]]
    check(len(writes) == 1 and "--max-retry-attempts=0" in calls[writes[0]]["args"] and pauses and pauses[-1] > writes[0],
          "phase 60 did not write the job with zero retry attempts and then pause it")
    check(not any(c["args"][:2] == ["scheduler", "jobs"] and "--max-retry-attempts=3" in c["args"] for c in calls),
          "a phase before 95 set the Scheduler retries")
    # 95 before the missed-night policy exists: refused, nothing written.
    statuses = (live / f"{route}-resume.status").read_text().split()
    refused = json.loads((live / f"{route}-refused-state.json").read_text())["scheduler"]["pmax-pack-daily"]
    check(statuses[:1] != ["0"] and "missed-night alert policy differs (missing)"
          in (live / f"{route}-resume-refused.out").read_text(),
          "phase 95 did not refuse before the missed-night policy existed")
    check(refused.get("state") == "PAUSED" and refused.get("retryConfig", {}).get("retryCount") == 0,
          f"phase 95 changed the Scheduler before the policy existed: {refused}")
    # 95 while the policy exists but is switched off: refused, nothing written.
    disabled_out = (live / f"{route}-resume-disabled.out").read_text()
    disabled = json.loads((live / f"{route}-disabled-state.json").read_text())["scheduler"]["pmax-pack-daily"]
    window = slice(int((live / f"{route}-disabled-from").read_text()), int((live / f"{route}-disabled-to").read_text()))
    disabled_calls = [json.loads(line)
                      for line in (live / f"{route}-resume-calls.jsonl").read_text().splitlines()[window]]
    check(statuses[1:2] == ["0"] and statuses[2:3] != ["0"] and "missed-night alert policy differs (enabled)"
          in disabled_out and "the missed-night alert policy is not as phase 90 left it" in disabled_out,
          f"phase 95 did not refuse a switched-off missed-night policy: {statuses}; " + disabled_out[-600:])
    check(disabled.get("state") == "PAUSED" and disabled.get("retryConfig", {}).get("retryCount") == 0,
          f"phase 95 changed the Scheduler while the policy was switched off: {disabled}")
    check(not any(c["args"][:3] in (["scheduler", "jobs", "update"], ["scheduler", "jobs", "resume"])
                  for c in disabled_calls),
          "phase 95 issued a Scheduler update or resume while the policy was switched off")
    # 95 after phase 90's writer wrote the policy enabled: retries, then resume.
    resume_calls = [json.loads(line) for line in (live / f"{route}-resume-calls.jsonl").read_text().splitlines()]
    final = json.loads((live / f"{route}-resume-state.json").read_text())["scheduler"]["pmax-pack-daily"]
    check(statuses[3:] == ["0", "0"], f"policy write or phase 95 failed: {statuses}; "
          + (live / f"{route}-resume-resume.out").read_text()[-600:])
    check(final.get("state") == "ENABLED" and final.get("attemptDeadline") == "60s"
          and final.get("retryConfig") == {"retryCount": 3, "minBackoffDuration": "15s", "maxBackoffDuration": "60s",
                                           "maxDoublings": 5, "maxRetryDuration": "0s"},
          f"phase 95 did not end with the ruled retries and a resumed job: {final}")
    order = {}
    for index, call in enumerate(resume_calls):
        if call["exit"] != 0:
            continue
        if call["args"][:3] in (["monitoring", "policies", "create"], ["monitoring", "policies", "update"]):
            order["policy"] = index
        if call["args"][:4] == ["run", "jobs", "executions", "list"]:
            order["idle"] = index
        if call["args"][:4] == ["scheduler", "jobs", "update", "http"]:
            order.setdefault("retries", index)
        if call["args"][:3] == ["scheduler", "jobs", "resume"]:
            order.setdefault("resume", index)
    check(set(order) == {"policy", "idle", "retries", "resume"}
          and order["policy"] < order["idle"] < order["retries"] < order["resume"],
          f"the retries must follow the missed-night policy and the idle check and precede the resume: {order}")
    check(sum(c["args"][:4] == ["run", "jobs", "executions", "list"] for c in resume_calls) == 3,
          "phase 95 did not run its idle check once in each of the three steps")
    resumed_out = (live / f"{route}-resume-resume.out").read_text()
    if route == "first":
        # The release's step before the resume has no previous image to prove on a
        # first install: it returns at once and reads nothing.
        check("release proof not applicable: no previous image" in resumed_out,
              "phase 95 did not report its release proof step as not applicable without a previous image")
        check(not any(image_read(c) or "query" in c["args"] for c in resume_calls),
              "phase 95 read the job's image or queried BigQuery although no previous image exists")
    else:
        # The upgrade's step before the resume ran on the records and the
        # shell values phases 75, 85 and 88 leave: the rehearsal record by its
        # sha256, the reviewed run, then the re-check of the job's image,
        # the publication and the ledger since T, after the idle check and
        # before the retries. The observation gate read the floor first.
        check("PROOF  RESUME  the rehearsal record holds this launch's twin proof" in resumed_out
              and "holds exactly the 3 runs phase 88 proved" in resumed_out
              and "release proof not applicable" not in resumed_out,
              "phase 95 of the upgrade did not run the release's check before the resume: " + resumed_out[-900:])
        reads = [index for index, call in enumerate(resume_calls) if call["exit"] == 0 and (
            image_read(call) or "AS run_rows" in " ".join(call["args"])
            or "event_ts >= TIMESTAMP(@t)" in " ".join(call["args"]))]
        check(len(reads) == 3 and "idle" in order and "retries" in order
              and order["idle"] < min(reads) and max(reads) < order["retries"],
              f"the re-check must read the job, the publication and the ledger after the idle check and "
              f"before the retries: {reads}, {order}")
        records = live / "upgrade-root/deployments/test-pmax-project"
        gate = next(records.glob("observation-gate-*.json"), None)
        check(gate is not None and json.loads(gate.read_text()).get("no_regression") is True,
              "phase 95 of the upgrade wrote no observation gate record")
    # The resume was marked for the generation and image of the route's continuation.
    ladder = json.loads((live / f"{route}-root/deployments/test-pmax-project/ladder-continuation.json").read_text())
    check((ladder.get("resume_mark") or {}).get("image") == ladder["image_ref"]
          and ladder["resume_mark"]["generation"] == ladder["generation"],
          f"phase 95 did not mark the resume of the route's continuation: {ladder.get('resume_mark')}")
    # 65: the config object exists.
    check("gs://test-config-bucket/test.yaml" in state.get("objects", {}), "phase 65 uploaded no config")
    leaves = [" ".join(a for a in c["args"] if not a.startswith("-"))[:40] for c in calls]
    # 40: service accounts are read through the filtered list, never through a
    # describe (which answers PERMISSION_DENIED for an absent account).
    check(not any(l.startswith("iam service-accounts describe") for l in leaves),
          "phase 40 read a service account through describe")
    sa_creates = sum(l.startswith("iam service-accounts create") for l in leaves)
    check(len([e for e in state.get("service_accounts", {}) if e.startswith("pmax-")]) == 4,
          "phase 40 did not leave the four pack service accounts")
    if route == "first":
        # 20: bq answered "Not found" on stdout with exit 2 and the dataset was made.
        check(any(c["tool"] == "bq" and "show" in c["args"] and c["exit"] == 2 for c in calls),
              "no dataset read saw bq's not-found answer")
        check(sa_creates == 4, f"first deploy created {sa_creates} service accounts, not 4")
        check(any(l.startswith("scheduler jobs create http") for l in leaves), "first deploy did not create Scheduler")
        check(any(l.startswith("secrets create") for l in leaves), "first deploy did not create the secret")
    else:
        check(sa_creates == 0, f"upgrade created {sa_creates} service accounts over existing ones")
        check(any(l.startswith("scheduler jobs update http") for l in leaves), "upgrade did not update Scheduler")
        check(not any(l.startswith("secrets create") for l in leaves), "upgrade recreated the secret")
    # The one project IAM rewrite writes the operator's audit config
    # and keeps every binding the policy held.
    writes = state.get("project_policy_writes", [])
    check(len(writes) == 1, f"the project policy was written {len(writes)} times, not once")
    for write in writes:
        read, written = write["read"], write["written"]
        check(written["bindings"] == read["bindings"], "the rewrite changed the bindings it read")
        check(written["etag"] == read["etag"], "the rewrite did not carry the etag it read")
        audits = {a["service"]: sorted(c["logType"] for c in a["auditLogConfigs"]) for a in written["auditConfigs"]}
        for service in ("bigquery.googleapis.com", "secretmanager.googleapis.com"):
            check(audits.get(service) == ["ADMIN_READ", "DATA_READ", "DATA_WRITE"],
                  f"audit config of {service}: {audits.get(service)}")
        for config in read.get("auditConfigs", []):
            kept = next((a for a in written["auditConfigs"] if a["service"] == config["service"]), None)
            check(kept is not None and all(c in kept["auditLogConfigs"] for c in config["auditLogConfigs"]),
                  f"the rewrite dropped audit settings of {config['service']}")
        if route == "upgrade":
            check({"role": "roles/viewer", "members": ["user:keep@example.test"]} in written["bindings"],
                  "the rewrite dropped an unrelated grant")
if problems:
    print("\n".join("FAIL: " + p for p in problems))
    sys.exit(1)
print("PASS: live ladder, both routes, phases 00 to 65 on the stateful fakes, stopped at phase 68's operator gate;"
      " phase 95 sets the Scheduler retries only after the missed-night policy exists and is enabled")
PY
