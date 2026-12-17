#!/usr/bin/env bash
# The candidate is the operator's existing credential file path. It is probed
# before a new Secret Manager version exists and is never minted by this phase.

[[ -f "$CREDENTIAL_FILE" ]] || die "operator credential file is missing"
[[ "${PREFLIGHT_PROBE_OK:-0}" == 1 ]] || die "candidate credential probe did not pass"
OAUTH_STATUS="${PMAX_OAUTH_PUBLISHING_STATUS:-}"
if [[ "$PLAN" -eq 0 ]]; then
  [[ -n "$OAUTH_STATUS" ]] || die "PMAX_OAUTH_PUBLISHING_STATUS is required"
  case "$OAUTH_STATUS" in
    testing|Testing|TESTING) die "OAuth client publishing status Testing is forbidden" ;;
  esac
fi

SECRET_NAME="${SECRET_NAME:-pmax-google-ads}"

# A file's full SHA-256: the candidate file and every decrypted secret version
# are compared through this one function, in full. The first 12 hex digits are
# what is exported and recorded as a fingerprint.
file_fingerprint() {
  uv run python - "$1" <<'PY'
from __future__ import annotations

import hashlib
import sys
from pathlib import Path

print(hashlib.sha256(Path(sys.argv[1]).read_bytes()).hexdigest())
PY
}

# The full SHA-256 of one secret version, through a decrypted copy that is
# deleted on every path before this returns.
secret_version_fingerprint() {
  local version="$1" copy="$WORK_DIR/$2" fingerprint status=0
  gcloud secrets versions access "$version" --secret "$SECRET_NAME" \
    --project="$PROJECT" --out-file="$copy" --quiet || status=$?
  if [[ "$status" -eq 0 ]]; then
    fingerprint="$(file_fingerprint "$copy")" || status=$?
  fi
  rm -f "$copy"
  [[ "$status" -eq 0 ]] || return "$status"
  printf '%s\n' "$fingerprint"
}
if [[ "$PLAN" -eq 1 ]]; then
  CANDIDATE_DIGEST="PLAN_FINGERPRINT"
  CANDIDATE_FINGERPRINT="PLAN_FINGERPRINT"
else
  capture_readonly CANDIDATE_DIGEST file_fingerprint "$CREDENTIAL_FILE"
  CANDIDATE_FINGERPRINT="${CANDIDATE_DIGEST:0:12}"
fi
if [[ "$PLAN" -eq 1 ]]; then
  print_command gcloud secrets describe "$SECRET_NAME" --project="$PROJECT" \
    --format="value(name)" --quiet
  print_command gcloud secrets create "$SECRET_NAME" --project="$PROJECT" \
    --replication-policy=automatic --quiet
else
  if resource_exists "secret $SECRET_NAME" gcloud secrets describe "$SECRET_NAME" \
    --project="$PROJECT" --format="value(name)" --quiet; then
    echo "secret exists: $SECRET_NAME"
  else
    run_cmd gcloud secrets create "$SECRET_NAME" --project="$PROJECT" \
      --replication-policy=automatic --quiet
  fi
fi

PINNED_SECRET_VERSION=""
# A first deploy resumed before phase 65 has no deployment record yet; it takes
# the first-deploy path below. One that phase 65 stopped after its upload and
# before its record has the pending record phase 65 saved before the upload:
# its pin is taken only when the config object, as phase 00 downloaded it,
# has the sha256 saved with it.
if [[ "${UPGRADE:-0}" -eq 1 && "${FIRST_DEPLOY_CONFIG_PENDING:-0}" -eq 0 && "$PLAN" -eq 0 ]]; then
  DEPLOYMENT_RECORD="$ROOT/deployments/$PROJECT/deployment.yaml"
  PENDING_RECORD="$ROOT/deployments/$PROJECT/deployment-pending.json"
  if [[ ! -f "$DEPLOYMENT_RECORD" && ( -e "$PENDING_RECORD" || -L "$PENDING_RECORD" ) \
        && "${FIRST_DEPLOY_CONTINUATION:-0}" -eq 1 ]]; then
    capture_readonly PINNED_SECRET_VERSION uv run python - "$PENDING_RECORD" "$SECRET_NAME" "$PROJECT" \
      "$CONFIG_URI" "$CONFIG_LOCAL" <<'PY'
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import sys

path, secret, project, uri, config = sys.argv[1:]
path = Path(path)
try:
    if path.is_symlink() or not path.is_file():
        raise ValueError
    record = json.loads(path.read_text(encoding="utf-8"))
except (OSError, ValueError):
    raise SystemExit(f"{path.name} is malformed, a link or not a file; its pending secret pin is not taken") from None
if (not isinstance(record, dict) or record.get("project") != project or record.get("config_uri") != uri
        or record.get("sm_resource") != secret or not str(record.get("sm_version", "")).isdigit()
        or not isinstance(record.get("config_sha256"), str)):
    raise SystemExit(f"{path.name} does not name this deployment's config object and pinned secret; "
                     "its pending secret pin is not taken")
found = hashlib.sha256(Path(config).read_bytes()).hexdigest()
if found != record["config_sha256"]:
    raise SystemExit(f"the config object {uri} is not the config the stopped first install uploaded: its sha256 "
                     f"{found} differs from {record['config_sha256']} in {path.name}, so its pending secret pin "
                     "is not taken and no deployment record is written")
print(record["sm_version"])
PY
    echo "deployment record missing: taking the pending secret pin $PINNED_SECRET_VERSION of the stopped first install, whose config object has the sha256 it saved"
  else
    [[ -f "$DEPLOYMENT_RECORD" ]] || die "upgrade requires the private deployment record"
    capture_readonly PINNED_SECRET_VERSION uv run python - "$DEPLOYMENT_RECORD" "$SECRET_NAME" <<'PY'
from __future__ import annotations

import sys
from pathlib import Path

import yaml

record = yaml.safe_load(Path(sys.argv[1]).read_text(encoding="utf-8"))
if not isinstance(record, dict) or record.get("sm_resource") != sys.argv[2]:
    raise SystemExit("deployment record does not name the pinned secret")
version = str(record.get("sm_version", ""))
if not version.isdigit():
    raise SystemExit("deployment record does not contain a numeric pinned secret version")
print(version)
PY
  fi
  PINNED_DIGEST="$(secret_version_fingerprint "$PINNED_SECRET_VERSION" pinned-secret.yaml)" || \
    die "could not read the pinned secret version"
fi

# An aborted first deploy or rotation may already hold this credential in
# a newer enabled version. Reuse the latest enabled version when its bytes
# match the candidate instead of adding another copy.
LATEST_ENABLED_VERSION=""
LATEST_DIGEST=""
if [[ "$PLAN" -eq 1 ]]; then
  print_command gcloud secrets versions list "$SECRET_NAME" --project="$PROJECT" \
    --filter=state:ENABLED --format="value(name)" --quiet
elif [[ -z "$PINNED_SECRET_VERSION" || "$CANDIDATE_DIGEST" != "$PINNED_DIGEST" ]]; then
  ENABLED_VERSIONS="$(gcloud secrets versions list "$SECRET_NAME" --project="$PROJECT" \
    --filter=state:ENABLED --format="value(name)" --quiet)" || \
    die "could not list the enabled secret versions"
  LATEST_ENABLED_VERSION="$(uv run python - "$ENABLED_VERSIONS" <<'PY'
import sys

numbers = []
for line in sys.argv[1].splitlines():
    number = line.strip().rsplit("/", 1)[-1]
    if not number.isdigit():
        raise SystemExit("secret version list has an unreadable name")
    numbers.append(int(number))
print(max(numbers) if numbers else "")
PY
)" || die "could not read the latest enabled secret version"
  if [[ -n "$LATEST_ENABLED_VERSION" && "$LATEST_ENABLED_VERSION" != "$PINNED_SECRET_VERSION" ]]; then
    LATEST_DIGEST="$(secret_version_fingerprint "$LATEST_ENABLED_VERSION" latest-secret.yaml)" || \
      die "could not read the latest enabled secret version"
  fi
fi

if [[ -n "$PINNED_SECRET_VERSION" && "$CANDIDATE_DIGEST" == "$PINNED_DIGEST" ]]; then
  SECRET_VERSION="$PINNED_SECRET_VERSION"
  PINNED_CREDENTIAL_FINGERPRINT="${PINNED_DIGEST:0:12}"
  echo "candidate credential matches the pinned secret version; no version added"
elif [[ -n "$LATEST_DIGEST" && "$CANDIDATE_DIGEST" == "$LATEST_DIGEST" ]]; then
  SECRET_VERSION="$LATEST_ENABLED_VERSION"
  echo "candidate credential matches the latest enabled secret version; no version added"
else
  capture_cmd SECRET_VERSION gcloud secrets versions add "$SECRET_NAME" \
    --project="$PROJECT" --data-file="$CREDENTIAL_FILE" \
    --format="value(name)" --quiet
  SECRET_VERSION="${SECRET_VERSION##*/}"
  [[ "$PLAN" -eq 1 || "$SECRET_VERSION" =~ ^[0-9]+$ ]] || die "could not resolve the new secret version"
fi

if [[ "$PLAN" -eq 0 ]]; then
  SECRET_PROBE="$WORK_DIR/secret-probe.yaml"
  gcloud secrets versions access "$SECRET_VERSION" --secret "$SECRET_NAME" \
    --project="$PROJECT" --out-file="$SECRET_PROBE" --quiet || {
    rm -f "$SECRET_PROBE"
    die "could not read secret version $SECRET_VERSION for the probe"
  }
  IFS=',' read -r -a _pmax_accounts <<<"$ACCOUNTS_CSV"
  uv run pmax-pack probe --credential-file "$SECRET_PROBE" \
    --account "${_pmax_accounts[0]}" >/dev/null || {
    rm -f "$SECRET_PROBE"
    die "secret version $SECRET_VERSION failed the credential probe"
  }
  PROBED_DIGEST="$(file_fingerprint "$SECRET_PROBE")" || {
    rm -f "$SECRET_PROBE"
    die "could not fingerprint secret version $SECRET_VERSION"
  }
  # The decrypted copy lives only for its probe.
  rm -f "$SECRET_PROBE"
  [[ "$PROBED_DIGEST" == "$CANDIDATE_DIGEST" ]] || \
    die "pinned secret fingerprint differs from the probed candidate"
  PINNED_CREDENTIAL_FINGERPRINT="${PROBED_DIGEST:0:12}"
else
  PINNED_CREDENTIAL_FINGERPRINT="$CANDIDATE_FINGERPRINT"
fi

export SECRET_NAME SECRET_VERSION OAUTH_STATUS CANDIDATE_FINGERPRINT
export PINNED_CREDENTIAL_FINGERPRINT
