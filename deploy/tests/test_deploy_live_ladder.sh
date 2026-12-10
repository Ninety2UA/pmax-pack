#!/usr/bin/env bash
# The real deploy.sh, live (no --plan), once per route (first deploy and
# upgrade), on the stateful gcloud and bq fakes in fakes/cloud_fake.py. Each run
# goes through every phase up to the first operator stop the ladder has, the
# unlisted human-run phase 68, so phases 00 to 65 run their live branches
# (10, 20, 45, 55 and 60 among them) against one cloud state. Phase 95 then
# runs on the cloud each route left: before the missed-night policy, with the
# policy switched off, and with the policy on.
set -euo pipefail

# shellcheck source=lib.sh
# shellcheck disable=SC1091
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

LIVE="$TMP/live"
mkdir -p "$LIVE/bin" "$LIVE/store"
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
# the credential, the dataset grant helper is recorded, any other pmax-pack
# call fails the run. Every other uv call is the real one.
cat >"$LIVE/bin/uv" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >>"$FAKE_UV_LOG"
if [[ "${1:-}" == run && "${2:-}" == pmax-pack ]]; then
  [[ "${3:-}" == probe ]] && exit 0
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
exec "$REAL_GIT" "$@"
SH
chmod +x "$LIVE/bin/git"
cp "$TMP/bin/docker" "$LIVE/bin/docker"

# A private product copy: the ladder writes deployments/ under its root.
make_root() {
  local root="$1" entry
  mkdir -p "$root"
  for entry in "$ROOT"/* "$ROOT"/.[!.]*; do
    case "${entry##*/}" in
      deploy) cp -R "$entry" "$root/deploy" ;;
      deployments|.venv|.git) ;;
      *) ln -s "$entry" "$root/${entry##*/}" ;;
    esac
  done
}

seed_state() {
  local route="$1" state="$2"
  "$FAKE_PYTHON" - "$route" "$state" "$LIVE/store" "$TMP/config-window.yaml" <<'PY'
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

run_route() {
  local route="$1" seed="${2:-$1}"
  local root="$LIVE/$route-root" state="$LIVE/$route-state.json"
  local -a route_args=(--config-file "$TMP/config-live.yaml")
  make_root "$root"
  seed_state "$seed" "$state"
  if [[ "$seed" == upgrade ]]; then
    route_args=(--upgrade)
    mkdir -p "$root/deployments/test-pmax-project"
    printf 'sm_resource: pmax-google-ads\nsm_version: 6\n' >"$root/deployments/test-pmax-project/deployment.yaml"
  fi
  : >"$LIVE/$route-calls.jsonl"
  local status=0
  env PATH="$LIVE/bin:$PATH" FAKE_CLOUD_STATE="$state" FAKE_CLOUD_LOG="$LIVE/$route-calls.jsonl" \
    FAKE_UV_LOG="$LIVE/$route-uv.log" GOOGLE_APPLICATION_CREDENTIALS="$LIVE/no-adc.json" \
    CLOUDSDK_CONFIG="$LIVE/gcloud-config" \
    PMAX_CONFIRMED_PHASES=10-apis,40-iam,45-wif,55-invoker PMAX_OAUTH_PUBLISHING_STATUS=production \
    PMAX_OPERATOR_MEMBER=user:operator@example.test PMAX_DEPLOYER_MEMBER=user:operator@example.test \
    PMAX_LOOKER_PROBE_EXPIRES_AT=2099-01-01T00:00:00Z PMAX_MIGRATION_REVIEWED=1 \
    PMAX_RUN_DAY=2026-12-06 PMAX_NOTIFICATION_CHANNEL=projects/test-pmax-project/notificationChannels/1 \
    PMAX_CI_DAILY_QUERY_QUOTA_MIB=1024 \
    "${LIVE_EXTRA_ENV[@]}" \
    bash "$root/deploy/deploy.sh" --project test-pmax-project --region europe-west1 \
      --config-uri gs://test-config-bucket/test.yaml --credential-file "$TMP/credential.yaml" \
      "${route_args[@]}" </dev/null >"$LIVE/$route.out" 2>&1 || status=$?
  printf '%s\n' "$status" >"$LIVE/$route.status"
}

cat "$TMP/config.yaml" - >"$TMP/config-live.yaml" <<'YAML'
editors: ["user:editor@example.test"]
looker_service_agents: ["serviceAccount:agent-a@example.test"]
YAML
printf 'storage: window\n' | cat "$TMP/config-live.yaml" - >"$TMP/config-window.yaml"
LIVE_EXTRA_ENV=(LIVE_ROUTE=first)
run_route first
LIVE_EXTRA_ENV=(LIVE_ROUTE=upgrade)
run_route upgrade
# A read that fails without a 404 stops the phase; it never counts as absent
# and never leads to a create over a resource the ladder could not read.
LIVE_EXTRA_ENV=("FAKE_CLOUD_FAIL=scheduler jobs describe")
run_route scheduler-read-fails upgrade
LIVE_EXTRA_ENV=("FAKE_CLOUD_FAIL=show")
run_route dataset-read-fails first
# A 403 that quotes a resource name holding "404" is still a refusal: gcloud
# words a 403 as "does not have permission to access ... (or it may not
# exist)" (googlecloudsdk/api_lib/util/exceptions.py).
LIVE_EXTRA_ENV=("FAKE_CLOUD_FAIL=secrets describe"
  "FAKE_CLOUD_FAIL_DETAIL=[operator@example.test] does not have permission to access projects instance [test-pmax-404]")
run_route secret-denied-names-404 first
# Service accounts are read through a filtered list: a failed list stops
# phase 40 before any create.
LIVE_EXTRA_ENV=("FAKE_CLOUD_FAIL=iam service-accounts list")
run_route service-account-list-fails first

# Phase 95 on the cloud each route left behind (Scheduler paused by phase 60,
# no missed-night policy yet): the real phase script and the real ladder
# functions, with the alert-proof record check replaced, because this part is
# about the Scheduler only. It must refuse before the missed-night policy
# exists and again while the policy is switched off; once phase 90's writer has
# written the policy enabled, it sets the retries and then resumes. UPGRADE=0
# leaves out the observation gate, which has its own cases in the plan harness.
"$FAKE_PYTHON" - "$ROOT/deploy/deploy.sh" "$LIVE/functions.sh" <<'PY'
import re
import sys
from pathlib import Path

source = Path(sys.argv[1]).read_text()
Path(sys.argv[2]).write_text("\n".join(re.findall(r"^\w+\(\) \{.*?^\}", source, re.M | re.S)) + "\n")
PY
cat >"$LIVE/missed-run-policy-disabled.json" <<'JSON'
{"displayName": "pMax pack missed daily run", "combiner": "OR", "enabled": false, "conditions": []}
JSON
cat >"$LIVE/missed-run-policy.json" <<'JSON'
{"displayName": "pMax pack missed daily run", "combiner": "OR", "enabled": true, "conditions": []}
JSON
resume_step() {
  local route="$1" step="$2" policy="${3:-$LIVE/missed-run-policy.json}" status=0
  env PATH="$LIVE/bin:$PATH" FAKE_CLOUD_STATE="$LIVE/$route-resume-state.json" \
    FAKE_CLOUD_LOG="$LIVE/$route-resume-calls.jsonl" FAKE_UV_LOG="$LIVE/$route-uv.log" \
    CLOUDSDK_CONFIG="$LIVE/gcloud-config" CLOUDSDK_CORE_DISABLE_PROMPTS=1 \
    ROOT="$ROOT" WORK_DIR="$LIVE" PLAN=0 UPGRADE=0 PROJECT=test-pmax-project REGION=europe-west1 \
    REVIEW_RECORDED=1 ALERT_PROVEN=1 PMAX_ALERT_CONFIRMED=1 PMAX_SKIPPED_ALERT_SILENT=1 \
    bash -c 'set -euo pipefail
      source "$1"
      validate_alert_proof() { :; }
      case "$3" in
        policy) upsert_alert_policy run_cmd "pMax pack missed daily run" "$2" ;;
        resume) source "$ROOT/deploy/phases/95-resume.sh" ;;
      esac' bash "$LIVE/functions.sh" "$policy" "$step" \
    >"$LIVE/$route-resume-$step.out" 2>&1 </dev/null || status=$?
  printf '%s\n' "$status" >>"$LIVE/$route-resume.status"
}
for route in first upgrade; do
  cp "$LIVE/$route-state.json" "$LIVE/$route-resume-state.json"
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

"$FAKE_PYTHON" - "$LIVE" <<'PY'
import json
import sys
from pathlib import Path

live = Path(sys.argv[1])
problems = []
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
    check(statuses[:1] != ["0"] and "requires the missed-night alert policy of phase 90"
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
    check(statuses[1:2] == ["0"] and statuses[2:3] != ["0"] and "to be enabled before the Scheduler gets its retries"
          in disabled_out and "enabled=False" in disabled_out and "gcloud monitoring policies update" in disabled_out,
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
        if call["args"][:4] == ["scheduler", "jobs", "update", "http"]:
            order.setdefault("retries", index)
        if call["args"][:3] == ["scheduler", "jobs", "resume"]:
            order.setdefault("resume", index)
    check(set(order) == {"policy", "retries", "resume"} and order["policy"] < order["retries"] < order["resume"],
          f"the retries must follow the missed-night policy and precede the resume: {order}")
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
