#!/usr/bin/env bash
# Least-privilege IAM, audit logging, and unexpected-secret-access detection.

RUNTIME_SA="pmax-runtime@${PROJECT}.iam.gserviceaccount.com"
INVOKER_SA="pmax-invoker@${PROJECT}.iam.gserviceaccount.com"
BUILD_SA="pmax-build@${PROJECT}.iam.gserviceaccount.com"
DEPLOYER_MEMBER="${PMAX_DEPLOYER_MEMBER:-user:$OPERATOR_IDENTITY}"
OPERATOR_MEMBER="${PMAX_OPERATOR_MEMBER:-user:$OPERATOR_IDENTITY}"
# The secret-access alert excludes the principal that holds the operator
# grant, so the address comes from OPERATOR_MEMBER, not the gcloud account. A
# group has no single address to exclude; refuse it before any IAM write.
case "$OPERATOR_MEMBER" in
  user:*|serviceAccount:*) OPERATOR_PRINCIPAL="${OPERATOR_MEMBER#*:}" ;;
  *) die "PMAX_OPERATOR_MEMBER must be a user: or serviceAccount: principal (the secret-access alert excludes it)" ;;
esac

LOOKER_SA="pmax-looker@${PROJECT}.iam.gserviceaccount.com"
# Validate the operator's explicit window before ANY IAM mutation. Reuse the
# same expiry on both ladder passes; renewal is another human-owned IAM action.
LOOKER_PROBE_EXPIRES_AT="${PMAX_LOOKER_PROBE_EXPIRES_AT:-}"
if [[ "$PLAN" -eq 1 && -z "$LOOKER_PROBE_EXPIRES_AT" ]]; then
  LOOKER_PROBE_EXPIRES_AT="$(uv run python -c 'from datetime import datetime, timedelta, timezone; print((datetime.now(timezone.utc) + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ"))')"
  echo "PLAN  set PMAX_LOOKER_PROBE_EXPIRES_AT to the reviewed ladder-window end before applying"
fi
LOOKER_CONFIG="$(uv run python - "$CONFIG_LOCAL" "$LOOKER_PROBE_EXPIRES_AT" "$PLAN" <<'PY'
from datetime import datetime, timezone
import json
import re
import sys
from pmax_pack.config import load_config

config = load_config(sys.argv[1])
expiry = sys.argv[2]
if not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", expiry):
    raise SystemExit("PMAX_LOOKER_PROBE_EXPIRES_AT must be a future UTC timestamp (YYYY-MM-DDTHH:MM:SSZ)")
try:
    end = datetime.fromisoformat(expiry.replace("Z", "+00:00"))
except ValueError:
    raise SystemExit("PMAX_LOOKER_PROBE_EXPIRES_AT is not a valid UTC timestamp") from None
if end <= datetime.now(timezone.utc):
    raise SystemExit("PMAX_LOOKER_PROBE_EXPIRES_AT must be in the future")
if any(not item.startswith("user:") for item in config.editors):
    raise SystemExit("editors must contain user principals")
if any(not item.startswith("serviceAccount:") for item in config.looker_service_agents):
    raise SystemExit("looker_service_agents must contain serviceAccount principals")
if sys.argv[3] == "0" and (not config.editors or not config.looker_service_agents):
    raise SystemExit("editors and looker_service_agents must both be configured")
print(json.dumps({"editors": config.editors, "agents": config.looker_service_agents}))
PY
)" || die "Looker IAM configuration validation failed"

# run_cmd includes its arguments in failure messages. IAM inputs can contain
# personal data, so suppress command output and use a redacted error instead.
iam_cmd() {
  if [[ "$PLAN" -eq 1 ]]; then
    print_command "$@"
  elif ! "$@" >/dev/null 2>&1; then
    die "IAM action failed; inspect the live policy as the operator (principal details suppressed)"
  fi
}

ensure_sa() {
  local name="$1"
  local display="$2"
  local email="${name}@${PROJECT}.iam.gserviceaccount.com"
  # `gcloud iam service-accounts describe` answers PERMISSION_DENIED for an
  # absent account (its own help says so), so a describe cannot tell absent
  # from forbidden. A filtered list can: exit 0 with no matching line means
  # absent, and a failed list stops the phase, as phase 00 does for the job.
  if [[ "$PLAN" -eq 1 ]]; then
    print_command gcloud iam service-accounts list --project="$PROJECT" \
      --filter="email=$email" --format="value(email)" --quiet
    print_command gcloud iam service-accounts create "$name" --project="$PROJECT" \
      --display-name="$display" --quiet
    return
  fi
  local listed account found=0
  listed="$(gcloud iam service-accounts list --project="$PROJECT" \
    --filter="email=$email" --format="value(email)" --quiet)" ||
    die "could not list service accounts in $PROJECT; refusing to decide whether $name exists"
  while IFS= read -r account; do
    [[ "$account" != "$email" ]] || found=1
  done <<<"$listed"
  if [[ "$found" -eq 1 ]]; then
    echo "service account exists: $name"
  else
    iam_cmd gcloud iam service-accounts create "$name" --project="$PROJECT" \
      --display-name="$display" --quiet
  fi
}

ensure_sa pmax-runtime "pMax pack runtime"
ensure_sa pmax-invoker "pMax pack Scheduler invoker"
ensure_sa pmax-build "pMax pack dedicated build identity"
ensure_sa pmax-looker "pMax pack Looker reader"

# Read the project policy once and add a project binding only when an
# unconditional one is absent. gcloud reads policy version 3, so conditional
# bindings are visible and never count as the unconditional grant. A failed or
# malformed read never counts as "present": every binding is then written.
PROJECT_POLICY_JSON=""
PROJECT_POLICY_READ=0
if [[ "$PLAN" -eq 1 ]]; then
  print_command gcloud projects get-iam-policy "$PROJECT" --format=json --quiet
elif PROJECT_POLICY_JSON="$(gcloud projects get-iam-policy "$PROJECT" --format=json --quiet 2>/dev/null)"; then
  PROJECT_POLICY_READ=1
else
  echo "project IAM policy read failed; every project binding is written"
fi

# Present only as a binding of that role with no condition key that holds the
# member. A condition of any value, null and {} included, is no proof: the
# binding is written. The policy goes to Python through a pipe, never a file.
project_binding_present() {
  [[ "$PROJECT_POLICY_READ" -eq 1 ]] || return 1
  printf '%s' "$PROJECT_POLICY_JSON" | uv run python -c '
import json, sys
member, role = sys.argv[1:3]
try:
    policy = json.load(sys.stdin)
    bindings = policy["bindings"]
    if (not isinstance(bindings, list) or not isinstance(policy.get("etag"), str)
            or not policy["etag"] or not isinstance(policy.get("auditConfigs", []), list)
            or not all(isinstance(binding, dict) and isinstance(binding.get("members"), list)
                       for binding in bindings)):
        raise ValueError
    present = any(binding.get("role") == role and "condition" not in binding
                  and member in binding["members"] for binding in bindings)
except (ValueError, TypeError, AttributeError, KeyError):
    sys.exit(2)
sys.exit(0 if present else 1)
' "$1" "$2"
}

bind_project() {
  local member="$1"
  local role="$2"
  if [[ "$PLAN" -eq 0 ]] && project_binding_present "$member" "$role"; then
    echo "project binding present, not written: $role"
    return 0
  fi
  iam_cmd gcloud projects add-iam-policy-binding "$PROJECT" \
    --member="$member" --role="$role" --condition=None --format=none --quiet
}

# bind_datasets DATASET MEMBER ROLE [DATASET MEMBER ROLE ...]: one helper
# process makes the grants in the order given and stops at the first failure.
bind_datasets() {
  local -a grants=()
  while [[ $# -ge 3 ]]; do
    grants+=(--dataset="$1" --member="$2" --role="$3")
    shift 3
  done
  # Dataset-scoped grants use access entries; the bq dataset IAM binding
  # command is allowlist-gated (live refusal 2026-08-27).
  iam_cmd uv run python "$ROOT/deploy/lib/grant_dataset_access.py" \
    --project="$PROJECT" "${grants[@]}"
}

# One read of a resource's IAM policy, kept in memory and never printed or
# written to a file. A read that fails leaves it empty, so every binding of
# that resource is written.
read_resource_policy() {
  local target="$1" resource="$2" policy=""
  shift 2
  if [[ "$PLAN" -eq 1 ]]; then
    print_command "$@"
  elif ! policy="$("$@" 2>/dev/null)"; then
    policy=""
    echo "$resource IAM policy read failed; every $resource binding is written"
  fi
  printf -v "$target" '%s' "$policy"
}

# Present only as a binding of that role with no condition key that holds the
# member, as for the project. An answer that cannot be read counts as absent.
policy_binding_present() {
  [[ -n "$1" ]] || return 1
  printf '%s' "$1" | uv run python -c '
import json, sys
member, role = sys.argv[1:3]
try:
    policy = json.load(sys.stdin)
    bindings = policy.get("bindings", [])
    if not isinstance(bindings, list) or not all(
            isinstance(binding, dict) and isinstance(binding.get("members", []), list)
            for binding in bindings):
        raise ValueError
    present = any(binding.get("role") == role and "condition" not in binding
                  and member in binding.get("members", []) for binding in bindings)
except (ValueError, TypeError, AttributeError):
    sys.exit(2)
sys.exit(0 if present else 1)
' "$2" "$3"
}

# bind_resource POLICY RESOURCE MEMBER ROLE COMMAND...: the write runs unless
# the policy read shows the binding.
bind_resource() {
  local policy="$1" resource="$2" member="$3" role="$4"
  shift 4
  if [[ "$PLAN" -eq 0 ]] && policy_binding_present "$policy" "$member" "$role"; then
    echo "$resource binding present, not written: $role"
    return 0
  fi
  iam_cmd "$@"
}

RUNTIME_MEMBER="serviceAccount:$RUNTIME_SA"
BUILD_MEMBER="serviceAccount:$BUILD_SA"
bind_project "$RUNTIME_MEMBER" roles/bigquery.jobUser
bind_project "$RUNTIME_MEMBER" roles/bigquery.readSessionUser
bind_datasets \
  "$DATASET_RAW" "$RUNTIME_MEMBER" roles/bigquery.dataEditor \
  "$DATASET_MARTS" "$RUNTIME_MEMBER" roles/bigquery.dataEditor \
  "$DATASET_OPS" "$RUNTIME_MEMBER" roles/bigquery.dataEditor \
  "$DATASET_VERIFY" "$RUNTIME_MEMBER" roles/bigquery.dataEditor \
  "$DATASET_REPORTING" "$RUNTIME_MEMBER" roles/bigquery.dataEditor \
  "$DATASET_REPORTING_VERIFY" "$RUNTIME_MEMBER" roles/bigquery.dataEditor

LOOKER_MEMBER="serviceAccount:$LOOKER_SA"
# The project grant stays between the runtime's dataset grants and the Looker
# grant, so a failure of it leaves the same grants as one call per grant did.
bind_project "$LOOKER_MEMBER" roles/bigquery.jobUser
bind_datasets "$DATASET_REPORTING" "$LOOKER_MEMBER" roles/bigquery.dataViewer
# Read each list in a checked substitution; a failed read inside a process
# substitution reached the loop as an empty list and skipped every grant.
LOOKER_AGENT_MEMBERS="$(uv run python -c 'import json, sys; print("\n".join(json.loads(sys.argv[1])["agents"]))' "$LOOKER_CONFIG")" || \
  die "could not read looker_service_agents from the validated config"
LOOKER_EDITOR_MEMBERS="$(uv run python -c 'import json, sys; print("\n".join(json.loads(sys.argv[1])["editors"]))' "$LOOKER_CONFIG")" || \
  die "could not read editors from the validated config"
read_resource_policy LOOKER_SA_POLICY "Looker service account" \
  gcloud iam service-accounts get-iam-policy "$LOOKER_SA" --project="$PROJECT" --format=json --quiet
while IFS= read -r member; do
  [[ -n "$member" ]] || continue
  bind_resource "$LOOKER_SA_POLICY" "Looker service account" "$member" roles/iam.serviceAccountTokenCreator \
    gcloud iam service-accounts add-iam-policy-binding "$LOOKER_SA" \
    --project="$PROJECT" --member="$member" \
    --role=roles/iam.serviceAccountTokenCreator --condition=None --format=none --quiet
done <<<"$LOOKER_AGENT_MEMBERS"
while IFS= read -r member; do
  [[ -n "$member" ]] || continue
  bind_resource "$LOOKER_SA_POLICY" "Looker service account" "$member" roles/iam.serviceAccountUser \
    gcloud iam service-accounts add-iam-policy-binding "$LOOKER_SA" \
    --project="$PROJECT" --member="$member" \
    --role=roles/iam.serviceAccountUser --condition=None --format=none --quiet
done <<<"$LOOKER_EDITOR_MEMBERS"
unset LOOKER_AGENT_MEMBERS LOOKER_EDITOR_MEMBERS LOOKER_SA_POLICY
# Count existing conditional operator grants, including expired windows. The
# operator removes obsolete conditions explicitly during hand-over/revocation.
if [[ "$PLAN" -eq 1 ]]; then
  print_command gcloud iam service-accounts get-iam-policy "$LOOKER_SA" \
    --project="$PROJECT" --format=json --quiet
  echo "PLAN  count existing conditional operator bindings before adding the window"
else
  LOOKER_CONDITIONAL_COUNT="$(uv run python - "$PROJECT" "$LOOKER_SA" "$OPERATOR_MEMBER" <<'PY_COUNT'
import json
import subprocess
import sys

response = subprocess.run([
    "gcloud", "iam", "service-accounts", "get-iam-policy", sys.argv[2],
    f"--project={sys.argv[1]}", "--format=json", "--quiet",
], text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
if response.returncode:
    raise SystemExit("Looker conditional binding count failed (principal details suppressed)")
try:
    bindings = json.loads(response.stdout).get("bindings", [])
    if not isinstance(bindings, list) or any(not isinstance(b, dict) for b in bindings):
        raise ValueError
    count = sum(b.get("role") == "roles/iam.serviceAccountTokenCreator"
                and sys.argv[3] in b.get("members", []) and bool(b.get("condition"))
                for b in bindings)
except (ValueError, TypeError, AttributeError):
    raise SystemExit("Looker conditional policy is malformed (principal details suppressed)") from None
print(count)
PY_COUNT
)" || die "Looker conditional binding count failed (principal details suppressed)"
  echo "Existing conditional operator bindings: $LOOKER_CONDITIONAL_COUNT"
fi
iam_cmd gcloud iam service-accounts add-iam-policy-binding "$LOOKER_SA" \
  --project="$PROJECT" --member="$OPERATOR_MEMBER" \
  --role=roles/iam.serviceAccountTokenCreator \
  --condition="expression=request.time < timestamp(\"$LOOKER_PROBE_EXPIRES_AT\"),title=pmax-looker-probe-window" \
  --format=none --quiet
if [[ "$PLAN" -eq 0 ]]; then
  LOOKER_CONFIG_GENERATION="pending-phase-65-first-upload"
  # A first deploy resumed before phase 65 has proven the config object absent
  # in phase 00, so it keeps the pending marker.
  if [[ "$UPGRADE" -eq 1 && "${FIRST_DEPLOY_CONFIG_PENDING:-0}" -eq 0 ]]; then
    capture_readonly LOOKER_CONFIG_GENERATION gcloud storage objects describe "$CONFIG_URI" \
      --project="$PROJECT" --format="value(generation)" --quiet
    [[ -n "$LOOKER_CONFIG_GENERATION" ]] || die "config object generation is missing"
  fi
  uv run python - "$ROOT/deployments/$PROJECT" "$LOOKER_CONFIG" \
    "$LOOKER_CONFIG_GENERATION" "$LOOKER_PROBE_EXPIRES_AT" "$CONFIG_LOCAL" <<'PY'
import hashlib
import json
from pathlib import Path
import sys

config = json.loads(sys.argv[2])
directory = Path(sys.argv[1])
directory.mkdir(parents=True, exist_ok=True)
digest = hashlib.sha256(Path(sys.argv[5]).read_bytes()).hexdigest()
record = directory / f"looker-iam-{digest[:12]}.json"
record.write_text(json.dumps({
    "editors_count": len(config["editors"]),
    "service_agents_count": len(config["agents"]),
    "config_generation": sys.argv[3],
    "config_sha256": digest,
    "probe_expires_at": sys.argv[4],
}, indent=2) + "\n", encoding="utf-8")
print(f"Looker IAM evidence: {record}")
PY
fi
unset LOOKER_CONFIG
export LOOKER_SA LOOKER_PROBE_EXPIRES_AT

read_resource_policy SECRET_POLICY secret \
  gcloud secrets get-iam-policy "$SECRET_NAME" --project="$PROJECT" --format=json --quiet
bind_resource "$SECRET_POLICY" secret "$RUNTIME_MEMBER" roles/secretmanager.secretAccessor \
  gcloud secrets add-iam-policy-binding "$SECRET_NAME" \
  --project="$PROJECT" --member="$RUNTIME_MEMBER" \
  --role=roles/secretmanager.secretAccessor --condition=None --quiet
bind_resource "$SECRET_POLICY" secret "$OPERATOR_MEMBER" roles/secretmanager.secretAccessor \
  gcloud secrets add-iam-policy-binding "$SECRET_NAME" \
  --project="$PROJECT" --member="$OPERATOR_MEMBER" \
  --role=roles/secretmanager.secretAccessor --condition=None --quiet
bind_resource "$SECRET_POLICY" secret "$DEPLOYER_MEMBER" roles/secretmanager.secretVersionAdder \
  gcloud secrets add-iam-policy-binding "$SECRET_NAME" \
  --project="$PROJECT" --member="$DEPLOYER_MEMBER" \
  --role=roles/secretmanager.secretVersionAdder --condition=None --quiet
unset SECRET_POLICY

read_resource_policy BUCKET_POLICY "report bucket" \
  gcloud storage buckets get-iam-policy "gs://$REPORT_BUCKET" --project="$PROJECT" --format=json --quiet
bind_resource "$BUCKET_POLICY" "report bucket" "$RUNTIME_MEMBER" roles/storage.objectUser \
  gcloud storage buckets add-iam-policy-binding "gs://$REPORT_BUCKET" \
  --project="$PROJECT" --member="$RUNTIME_MEMBER" \
  --role=roles/storage.objectUser --condition=None --quiet
read_resource_policy BUCKET_POLICY "config bucket" \
  gcloud storage buckets get-iam-policy "gs://$CONFIG_BUCKET" --project="$PROJECT" --format=json --quiet
bind_resource "$BUCKET_POLICY" "config bucket" "$RUNTIME_MEMBER" roles/storage.objectViewer \
  gcloud storage buckets add-iam-policy-binding "gs://$CONFIG_BUCKET" \
  --project="$PROJECT" --member="$RUNTIME_MEMBER" \
  --role=roles/storage.objectViewer --condition=None --quiet
# Phase 50 builds in Cloud Build as the dedicated build identity, which reads the
# uploaded source from the project's staging bucket and nothing else.
read_resource_policy BUCKET_POLICY "build bucket" \
  gcloud storage buckets get-iam-policy "gs://${PROJECT}_cloudbuild" --project="$PROJECT" --format=json --quiet
bind_resource "$BUCKET_POLICY" "build bucket" "$BUILD_MEMBER" roles/storage.objectViewer \
  gcloud storage buckets add-iam-policy-binding "gs://${PROJECT}_cloudbuild" \
  --project="$PROJECT" --member="$BUILD_MEMBER" \
  --role=roles/storage.objectViewer --condition=None --quiet
unset BUCKET_POLICY

read_resource_policy RUNTIME_SA_POLICY "runtime service account" \
  gcloud iam service-accounts get-iam-policy "$RUNTIME_SA" --project="$PROJECT" --format=json --quiet
bind_resource "$RUNTIME_SA_POLICY" "runtime service account" "$DEPLOYER_MEMBER" roles/iam.serviceAccountUser \
  gcloud iam service-accounts add-iam-policy-binding "$RUNTIME_SA" \
  --project="$PROJECT" --member="$DEPLOYER_MEMBER" \
  --role=roles/iam.serviceAccountUser --condition=None --quiet
bind_resource "$RUNTIME_SA_POLICY" "runtime service account" "$OPERATOR_MEMBER" roles/iam.serviceAccountTokenCreator \
  gcloud iam service-accounts add-iam-policy-binding "$RUNTIME_SA" \
  --project="$PROJECT" --member="$OPERATOR_MEMBER" \
  --role=roles/iam.serviceAccountTokenCreator --condition=None --quiet
unset RUNTIME_SA_POLICY

if [[ "$PLAN" -eq 1 ]]; then
  print_command gcloud iam roles describe snapshotExpiry --project="$PROJECT" --quiet
  print_command gcloud iam roles create snapshotExpiry --project="$PROJECT" \
    --title="Snapshot expiry" --description="Set expiry on BigQuery snapshots" \
    --permissions=bigquery.tables.deleteSnapshot --stage=GA --quiet
else
  if resource_exists "custom role snapshotExpiry" gcloud iam roles describe snapshotExpiry \
    --project="$PROJECT" --format="value(name)" --quiet; then
    iam_cmd gcloud iam roles update snapshotExpiry --project="$PROJECT" \
      --title="Snapshot expiry" --description="Set expiry on BigQuery snapshots" \
      --permissions=bigquery.tables.deleteSnapshot --stage=GA --quiet
  else
    iam_cmd gcloud iam roles create snapshotExpiry --project="$PROJECT" \
      --title="Snapshot expiry" --description="Set expiry on BigQuery snapshots" \
      --permissions=bigquery.tables.deleteSnapshot --stage=GA --quiet
  fi
fi
bind_project "$DEPLOYER_MEMBER" "projects/$PROJECT/roles/snapshotExpiry"
bind_project "$BUILD_MEMBER" roles/artifactregistry.writer
bind_project "$BUILD_MEMBER" roles/logging.logWriter

# Data Access logs are policy state. Preserve all existing bindings and audit
# configs, then add only the two required services and three log types. The
# policy is read again here, after the binding calls above, so the etag sent
# back is never stale; the write happens only when an audit setting is missing.
# A failed or malformed read stops the phase.
IAM_POLICY_UPDATED="PRIVATE_TEMP_POLICY"
if [[ "$PLAN" -eq 1 ]]; then
  print_command gcloud projects get-iam-policy "$PROJECT" --format=json --quiet
  print_command gcloud projects set-iam-policy "$PROJECT" "$IAM_POLICY_UPDATED" --quiet
else
  (
  umask 077
  IAM_TEMP="$(mktemp -d "${TMPDIR:-/tmp}/pmax-iam-policy.XXXXXX")"
  trap 'rm -rf "$IAM_TEMP"' EXIT
  IAM_POLICY="$IAM_TEMP/current.json"
  IAM_POLICY_UPDATED="$IAM_TEMP/updated.json"
  # The subshell runs under "|| die", where set -e does not apply: every step
  # carries its own exit so a failed read never reaches the write.
  gcloud projects get-iam-policy "$PROJECT" --format=json --quiet >"$IAM_POLICY" || exit 1
  AUDIT_CHANGE="$(uv run python - "$IAM_POLICY" "$IAM_POLICY_UPDATED" <<'PY'
from __future__ import annotations

import json
import sys
from pathlib import Path

source, destination = map(Path, sys.argv[1:])
try:
    policy = json.loads(source.read_text(encoding="utf-8"))
except ValueError:
    raise SystemExit("project IAM policy is malformed") from None
# A policy written back must be the one just read: bindings present as a list
# (a set-iam-policy without them would drop every grant), a non-empty etag for
# the concurrency check, and list-shaped auditConfigs and members.
if (not isinstance(policy, dict) or not isinstance(policy.get("bindings"), list)
        or not isinstance(policy.get("etag"), str) or not policy["etag"]
        or not isinstance(policy.get("auditConfigs", []), list)
        or not all(isinstance(binding, dict) and isinstance(binding.get("members"), list)
                   for binding in policy["bindings"])
        or not all(isinstance(item, dict) and isinstance(item.get("service"), str)
                   and isinstance(item.get("auditLogConfigs", []), list)
                   for item in policy.get("auditConfigs", []))):
    raise SystemExit("project IAM policy is malformed")
by_service = {item["service"]: item for item in policy.get("auditConfigs", [])}
changed = False
for service in ("bigquery.googleapis.com", "secretmanager.googleapis.com"):
    config = by_service.setdefault(service, {"service": service, "auditLogConfigs": []})
    existing = {item["logType"] for item in config.get("auditLogConfigs", [])}
    for log_type in ("ADMIN_READ", "DATA_READ", "DATA_WRITE"):
        if log_type not in existing:
            config.setdefault("auditLogConfigs", []).append({"logType": log_type})
            changed = True
policy["auditConfigs"] = sorted(by_service.values(), key=lambda item: item["service"])
destination.write_text(json.dumps(policy, indent=2) + "\n", encoding="utf-8")
print("changed" if changed else "unchanged")
PY
)"
  case "$AUDIT_CHANGE" in
    changed)
      iam_cmd gcloud projects set-iam-policy "$PROJECT" "$IAM_POLICY_UPDATED" --format=none --quiet ;;
    unchanged) echo "audit logging already configured; project policy not written" ;;
    *) exit 1 ;;
  esac
  ) || die "audit logging policy update failed"
fi

# Scope the metric to the pack's own secret. Audit log entries
# name the secret version by project NUMBER, so the anchored match uses the number
# phase 00 resolved. Both parts are validated to characters that carry no meaning
# inside a regular expression or a filter string, so nothing needs escaping. The
# two principals go into quoted filter strings, so a quote, a backslash, whitespace
# or a control character in either refuses. Bracket ranges are matched in the C
# locale so no locale can widen them.
c_locale_match() {
  local LC_ALL=C
  [[ "$1" =~ $2 ]]
}
c_locale_match "${PROJECT_NUMBER:-}" '^[0-9]+$' || \
  die "phase 40 needs the numeric project id resolved by phase 00"
c_locale_match "${SECRET_NAME:-}" '^[A-Za-z0-9_-]+$' || \
  die "secret name must contain only letters, digits, hyphens and underscores"
FILTER_SAFE_PRINCIPAL="^[^[:space:][:cntrl:]\"'\\\\]+\$"
c_locale_match "${RUNTIME_SA:-}" "$FILTER_SAFE_PRINCIPAL" || \
  die "runtime service account is empty or contains a quote, backslash, whitespace or control character"
c_locale_match "${OPERATOR_PRINCIPAL:-}" "$FILTER_SAFE_PRINCIPAL" || \
  die "operator member is empty or contains a quote, backslash, whitespace or control character"
SECRET_VERSION_PATTERN="^projects/${PROJECT_NUMBER}/secrets/${SECRET_NAME}/versions/[^/]+\$"
SECRET_FILTER="protoPayload.serviceName=\"secretmanager.googleapis.com\" AND protoPayload.methodName=\"google.cloud.secretmanager.v1.SecretManagerService.AccessSecretVersion\" AND protoPayload.resourceName=~\"$SECRET_VERSION_PATTERN\" AND NOT protoPayload.authenticationInfo.principalEmail=\"$RUNTIME_SA\" AND NOT protoPayload.authenticationInfo.principalEmail=\"$OPERATOR_PRINCIPAL\""
if [[ "$PLAN" -eq 1 ]]; then
  print_command gcloud logging metrics describe pmax_unexpected_secret_access \
    --project="$PROJECT" --quiet
  print_command gcloud logging metrics create pmax_unexpected_secret_access \
    --project="$PROJECT" --description="Unexpected pMax secret access" \
    --log-filter="$SECRET_FILTER" --quiet
else
  if resource_exists "log metric pmax_unexpected_secret_access" \
    gcloud logging metrics describe pmax_unexpected_secret_access \
    --project="$PROJECT" --format="value(name)" --quiet; then
    iam_cmd gcloud logging metrics update pmax_unexpected_secret_access \
      --project="$PROJECT" --description="Unexpected pMax secret access" \
      --log-filter="$SECRET_FILTER" --quiet
  else
    iam_cmd gcloud logging metrics create pmax_unexpected_secret_access \
      --project="$PROJECT" --description="Unexpected pMax secret access" \
      --log-filter="$SECRET_FILTER" --quiet
  fi
fi

NOTIFICATION_CHANNEL="${PMAX_NOTIFICATION_CHANNEL:-NOTIFICATION_CHANNEL_REQUIRED}"
if [[ "$PLAN" -eq 0 ]]; then
  [[ "$NOTIFICATION_CHANNEL" != NOTIFICATION_CHANNEL_REQUIRED ]] || \
    die "PMAX_NOTIFICATION_CHANNEL is required for the secret-access alert"
fi
SECRET_ALERT="$WORK_DIR/secret-access-alert.json"
uv run python - "$SECRET_ALERT" "$NOTIFICATION_CHANNEL" <<'PY'
from __future__ import annotations

import json
import sys
from pathlib import Path

destination, channel = sys.argv[1:]


def condition(resource_type: str) -> dict:
    return {
        "displayName": f"Unexpected AccessSecretVersion ({resource_type})",
        "conditionThreshold": {
            "filter": (f'resource.type="{resource_type}" AND '
                       'metric.type="logging.googleapis.com/user/pmax_unexpected_secret_access"'),
            "comparison": "COMPARISON_GT",
            "thresholdValue": 0,
            "duration": "0s",
            "aggregations": [{
                "alignmentPeriod": "300s",
                "perSeriesAligner": "ALIGN_DELTA",
            }],
        },
    }


policy = {
    "displayName": "pMax pack unexpected secret access",
    "documentation": {
        "content": "A principal outside the runtime and named operator accessed the pMax credential secret.",
        "mimeType": "text/markdown",
    },
    "combiner": "OR",
    "enabled": True,
    "notificationChannels": [channel],
    # Secret Manager access entries carry the Logging resource
    # type audited_resource, which Monitoring also defines and which is not on
    # Logging's list of types remapped to global, so the series should be written
    # under audited_resource. Until the alert drill's test series shows which type
    # carries the data, both conditions stay under OR so the alert cannot miss
    # silently; the drill then names the one to keep and the other can go.
    "conditions": [condition("audited_resource"), condition("global")],
    # Close an open alert 30 minutes after data stops, so a later access opens a
    # new alert and notifies again. The trigger is unchanged.
    "alertStrategy": {"autoClose": "1800s"},
}
Path(destination).write_text(json.dumps(policy, indent=2) + "\n", encoding="utf-8")
PY
upsert_alert_policy iam_cmd 'pMax pack unexpected secret access' "$SECRET_ALERT"

export RUNTIME_SA INVOKER_SA BUILD_SA DEPLOYER_MEMBER OPERATOR_MEMBER
