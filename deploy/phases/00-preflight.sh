#!/usr/bin/env bash
# Read-only target, config, identity, and credential checks.

# shellcheck source=release-proof.sh
# shellcheck disable=SC1091
source "${BASH_SOURCE[0]%/*}/release-proof.sh"

for tool in gcloud bq uv docker; do
  command -v "$tool" >/dev/null 2>&1 || die "required tool is missing: $tool"
done

capture_readonly PROJECT_LABEL gcloud projects describe "$PROJECT" \
  --project="$PROJECT" --format="value(labels.app)" --quiet
[[ "$PROJECT_LABEL" == "pmax" ]] || die "project must carry label app=pmax"
capture_readonly PROJECT_NUMBER gcloud projects describe "$PROJECT" \
  --project="$PROJECT" --format="value(projectNumber)" --quiet
[[ "$PROJECT_NUMBER" =~ ^[0-9]+$ ]] || die "could not resolve the numeric project id"

# Walk ancestors so projects nested below folders also satisfy the organization proxy.
capture_readonly PROJECT_ANCESTOR_TYPES gcloud projects get-ancestors "$PROJECT" \
  --project="$PROJECT" --format="value(type)" --quiet
if ! grep -qx organization <<<"$PROJECT_ANCESTOR_TYPES"; then
  die "Looker service-account credentials require a parent organization"
fi

capture_readonly BILLING_ENABLED gcloud billing projects describe "$PROJECT" \
  --format="value(billingEnabled)" --quiet
case "$BILLING_ENABLED" in
  true|True|TRUE) ;;
  *) die "project billing is not enabled" ;;
esac

capture_readonly OPERATOR_IDENTITY gcloud auth list --filter="status:ACTIVE" \
  --format="value(account)" --quiet
[[ -n "$OPERATOR_IDENTITY" ]] || die "no active gcloud operator identity"

capture_readonly ALLOWED_DOMAINS_POLICY gcloud resource-manager org-policies describe \
  constraints/iam.allowedPolicyMemberDomains --project="$PROJECT" \
  --effective --format=json --quiet
capture_readonly KEY_CREATION_POLICY gcloud resource-manager org-policies describe \
  constraints/iam.disableServiceAccountKeyCreation --project="$PROJECT" \
  --effective --format=json --quiet
uv run python - "$ALLOWED_DOMAINS_POLICY" "$KEY_CREATION_POLICY" <<'PY'
from __future__ import annotations

import json
import sys

allowed, key_creation = (json.loads(value) for value in sys.argv[1:])
if not isinstance(allowed, dict) or not isinstance(key_creation, dict):
    raise SystemExit("org-policy effective response must be a JSON object")

allowed_rules = allowed.get("spec", allowed).get("rules", [])
for rule in allowed_rules:
    recognized = {"allowAll", "denyAll", "values"}.intersection(rule)
    if not recognized:
        raise SystemExit("allowedPolicyMemberDomains has an unreadable effective rule")
    if rule.get("denyAll") is True:
        raise SystemExit("allowedPolicyMemberDomains denies every IAM member")

key_rules = key_creation.get("spec", key_creation).get("rules", [])
legacy_enforced = key_creation.get("booleanPolicy", {}).get("enforced") is True
if not legacy_enforced and not any(rule.get("enforce") is True for rule in key_rules):
    raise SystemExit("effective org policy must disable service-account key creation")
PY

# List, never describe. A describe that fails for any reason (permission,
# network, quota) looked like an absent job and sent a live deployment down
# the first-deploy branch. A list succeeds with no rows when the job is absent,
# so a failed read stops the ladder here. On a brand-new project phase 10 has
# not enabled the Run API yet and a job list fails, so the enabled services are
# read first (fail closed): a disabled Run API cannot hold the job.
RUN_API_LIST="$(gcloud services list --enabled --project="$PROJECT" \
  --filter="config.name=run.googleapis.com" --format="value(config.name)" \
  --quiet)" || die "could not list the enabled services; refusing to choose the first-deploy or upgrade branch"
RUN_API_ENABLED=0
while IFS= read -r service_name; do
  [[ "$service_name" != run.googleapis.com ]] || RUN_API_ENABLED=1
done <<<"$RUN_API_LIST"
JOB_EXISTS=0
if [[ "$RUN_API_ENABLED" -eq 1 ]]; then
  JOB_LIST="$(gcloud run jobs list --project="$PROJECT" --region="$REGION" \
    --filter="metadata.name=pmax-pack-daily" --format="value(metadata.name)" \
    --quiet)" || die "could not list Cloud Run jobs in $REGION; refusing to choose the first-deploy or upgrade branch"
  while IFS= read -r job_name; do
    [[ "$job_name" != pmax-pack-daily ]] || JOB_EXISTS=1
  done <<<"$JOB_LIST"
else
  echo "Cloud Run API is not enabled: no job can exist yet."
fi

# Whether this launch installs or upgrades: the unfinished generation of the
# ladder continuation and the image the Job runs decide
# (detect_first_deploy_continuation), before anything reads the answer.
# A first deploy that stopped after phase 50 (job created) and before phase 65
# (config object uploaded) resumes with its --config-file. Three facts must
# hold: the Job is that unfinished first deploy's own, the operator passed
# --config-file, and the config object is proven absent (404). Phase 65
# then uploads with --if-generation-match=0, which still refuses to replace an
# object that appeared in between.
reconcile_ladder_marks
resolve_ladder_image
detect_first_deploy_continuation
FIRST_DEPLOY_CONFIG_PENDING=0
if [[ "$JOB_EXISTS" -eq 1 && "$UPGRADE" -eq 0 && -n "$CONFIG_FILE" && "$LADDER_LAUNCH_ORIGIN" -eq 0 ]]; then
  if gcloud storage objects describe "$CONFIG_URI" --project="$PROJECT" \
    --format=json --quiet >/dev/null 2>"$WORK_DIR/config-read.err"; then
    die "the config object $CONFIG_URI exists; resume this first deploy without --config-file"
  elif ! grep -Eq '(^|[^0-9])404([^0-9]|$)|NotFoundException' "$WORK_DIR/config-read.err"; then
    die "cannot prove the config object $CONFIG_URI absent: storage describe failed"
  fi
  FIRST_DEPLOY_CONFIG_PENDING=1
fi
export FIRST_DEPLOY_CONFIG_PENDING
if [[ "$JOB_EXISTS" -eq 1 && "$UPGRADE" -eq 0 ]]; then
  echo "Existing job detected. Selecting the upgrade branch."
  UPGRADE=1
  export UPGRADE
fi
if [[ "$FIRST_DEPLOY_CONFIG_PENDING" -eq 1 ]]; then
  cp "$CONFIG_FILE" "$CONFIG_LOCAL"
  CONFIG_SOURCE="local first-deploy file $CONFIG_FILE (resume before phase 65)"
elif [[ "$JOB_EXISTS" -eq 1 ]]; then
  [[ -z "$CONFIG_FILE" ]] || \
    die "--config-file is only valid for a first deploy; upgrades require the recorded GCS config object"
  if ! gcloud storage cp "$CONFIG_URI" "$CONFIG_LOCAL" \
    --project="$PROJECT" --quiet; then
    die "upgrade requires the existing GCS config object at $CONFIG_URI (a first deploy stopped before phase 65 resumes with --config-file)"
  fi
  CONFIG_SOURCE="GCS upgrade object $CONFIG_URI"
else
  [[ "$UPGRADE" -eq 0 ]] || \
    die "--upgrade was supplied but pmax-pack-daily does not exist"
  [[ -n "$CONFIG_FILE" ]] || \
    die "first deploy requires --config-file PATH because the config bucket does not exist yet"
  cp "$CONFIG_FILE" "$CONFIG_LOCAL"
  CONFIG_SOURCE="local first-deploy file $CONFIG_FILE"
fi
echo "Config source: $CONFIG_SOURCE"

resolve_ladder_image
uv run python - "$CONFIG_LOCAL" "$PHASE_STATE" "$UPGRADE" "$FIRST_DEPLOY_CONTINUATION" \
  "$FIRST_DEPLOY_CONFIG_PENDING" <<'PY'
from __future__ import annotations

from datetime import date, datetime, timezone
import os
import shlex
import sys
from pathlib import Path
import yaml

from pmax_pack.cli import history_window_start
from pmax_pack.config import load_config
from pmax_pack.retention import confirmation_value

source, destination, upgrade, continuation, config_pending = sys.argv[1:]
document = yaml.safe_load(Path(source).read_text(encoding="utf-8"))
if (upgrade == "1" and continuation != "1" and config_pending != "1"
        and (not isinstance(document, dict) or "storage" not in document)):
    raise SystemExit("upgrade requires an explicit storage key: window or incremental")
config = load_config(source)
if (upgrade == "0" or config_pending == "1") and "storage" not in document:
    # Persist the resolved default in the validated copy used by phase 65; a
    # first deploy resumed before phase 65 still uploads this first copy.
    document["storage"] = config.storage
    Path(source).write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
    config = load_config(source)
if config.storage == "incremental":
    # Phase 70's history rebuild must be one the rebuild accepts on the run
    # day phase 25 takes; refuse here, before anything changes.
    try:
        run_day = date.fromisoformat(os.environ.get("PMAX_RUN_DAY") or datetime.now(timezone.utc).date().isoformat())
        history_window_start(run_day, config.start_date, config.reporting_window_days)
    except ValueError as exc:
        raise SystemExit(f"incremental history rebuild: {exc}") from None
# The ci_scratch pair in the config served a CI workflow that no longer exists.
# The ladder does not create, label or check those two datasets, and it never
# deletes one that an earlier deploy created.
ladder_datasets = {
    field: name for field, name in vars(config.datasets).items()
    if field not in {"ci_scratch", "ci_scratch_bq"}
}
values = {
    "DEPLOYMENT_PROJECT": config.deployment.project,
    "DEPLOYMENT_REGION": config.deployment.region,
    "BIGQUERY_LOCATION": config.deployment.bigquery_location,
    "ACCOUNTS_CSV": ",".join(config.accounts),
    "BULK_EXPANSION": "1" if config.bulk_expansion else "0",
    "START_DATE": config.start_date.isoformat(),
    "STORAGE": config.storage,
    "REPORTING_WINDOW_DAYS": str(config.reporting_window_days),
    "RETENTION_EXPECTED": confirmation_value(config),
    "ACCOUNT_TIMEZONE": config.timezone_override or "",
    "DATASET_RAW": config.datasets.raw,
    "DATASET_MARTS": config.datasets.marts,
    "DATASET_OPS": config.datasets.ops,
    "DATASET_SNAPSHOTS": config.datasets.snapshots,
    "DATASET_PARITY": config.datasets.parity_scratch,
    "DATASET_PARITY_BQ": config.datasets.parity_scratch_bq,
    "DATASET_VERIFY": config.datasets.marts_verify,
    "DATASET_REPORTING": config.datasets.reporting,
    "DATASET_REPORTING_VERIFY": config.datasets.reporting_verify,
    "DATASETS_CSV": ",".join(dict.fromkeys(ladder_datasets.values())),
    "PMAX_ENV": config.env,
    "REPORT_BUCKET": config.buckets.report_bucket,
    "CONFIG_BUCKET": config.buckets.config_bucket,
}
Path(destination).write_text(
    "".join(f"{key}={shlex.quote(value)}\n" for key, value in values.items()),
    encoding="utf-8",
)
PY
# shellcheck disable=SC1090
source "$PHASE_STATE"

[[ "$DEPLOYMENT_PROJECT" == "$PROJECT" ]] || die "config deployment.project does not match --project"
[[ "$DEPLOYMENT_REGION" == "$REGION" ]] || die "config deployment.region does not match --region"
[[ "$BULK_EXPANSION" == 0 ]] || die "deployed config must use an exact allowlist, not bulk expansion"
[[ -n "$ACCOUNT_TIMEZONE" ]] || die "timezone_override is required for Scheduler"

CONFIG_URI_BUCKET="${CONFIG_URI#gs://}"
CONFIG_URI_BUCKET="${CONFIG_URI_BUCKET%%/*}"
[[ "$CONFIG_URI_BUCKET" == "$CONFIG_BUCKET" ]] || die "config URI bucket differs from buckets.config_bucket"

export DEPLOYMENT_PROJECT DEPLOYMENT_REGION BIGQUERY_LOCATION ACCOUNTS_CSV BULK_EXPANSION START_DATE
export ACCOUNT_TIMEZONE DATASET_RAW DATASET_MARTS DATASET_OPS DATASET_SNAPSHOTS
export DATASET_PARITY DATASET_PARITY_BQ DATASET_VERIFY
export REPORT_BUCKET CONFIG_BUCKET OPERATOR_IDENTITY CONFIG_SOURCE
export PROJECT_NUMBER DATASET_REPORTING DATASET_REPORTING_VERIFY DATASETS_CSV PMAX_ENV
export STORAGE REPORTING_WINDOW_DAYS RETENTION_EXPECTED
echo "Storage mode: $STORAGE; PMAX_RETENTION_CONFIRMED=$RETENTION_EXPECTED"

validate_alert_preflight

if [[ -n "${PMAX_SIGNED_REVIEW:-}" ]]; then
  [[ "${PMAX_RETENTION_CONFIRMED:-}" == "$RETENTION_EXPECTED" ]] || \
    die "signed pass requires PMAX_RETENTION_CONFIRMED=$RETENTION_EXPECTED"
  [[ -n "${PMAX_NOTIFICATION_CHANNEL:-}" ]] || die "signed pass requires PMAX_NOTIFICATION_CHANNEL"
  if [[ ! -t 0 ]]; then
    case ",${PMAX_CONFIRMED_PHASES:-}," in
      *",89-retention,"*) ;;
      *) die "signed pass requires 89-retention in PMAX_CONFIRMED_PHASES off a TTY" ;;
    esac
  fi
  [[ -f "$PMAX_SIGNED_REVIEW" ]] || die "PMAX_SIGNED_REVIEW must name the operator-signed YAML review"
fi

# Any launch of an upgrade, signed or not, can reach a phase that runs the
# anchor's code, so the checkout is required and verified here, before phase
# 50 deploys anything. A first install and its continuation have no anchor.
if [[ "$ANCHOR_REHEARSAL_REQUIRED" -eq 1 ]]; then
  [[ -f "${PMAX_ANCHOR_CHECKOUT:-}/src/pmax_pack/manifest.yaml" && \
     -f "${PMAX_ANCHOR_CHECKOUT:-}/src/pmax_pack/cli.py" && \
     -f "${PMAX_ANCHOR_CHECKOUT:-}/pyproject.toml" ]] || \
    die "an upgrade requires PMAX_ANCHOR_CHECKOUT pointing to the anchor product root"
  # The anchor runs with the config that was live with it. An upgrade never
  # replaces the config object, so that is the config this pass read, unless
  # the operator saved older bytes before changing a key at step 0.
  PMAX_ANCHOR_CONFIG="${PMAX_ANCHOR_CONFIG:-$CONFIG_LOCAL}"
  [[ -f "$PMAX_ANCHOR_CONFIG" ]] || die "an upgrade requires PMAX_ANCHOR_CONFIG, the config live with the anchor"
  # Commit named and checked out clean, before the checkout's config parser
  # runs below, in a plan too; digest equal to the pre-upgrade image.
  verify_anchor_checkout local
  uv run python "$PHASE_ROOT/../lib/anchor_config.py" "$CONFIG_LOCAL" "$PMAX_ANCHOR_CONFIG" \
    "$PMAX_ANCHOR_CHECKOUT" "${PMAX_RUN_DAY:-$(date -u +%Y-%m-%d)}" "$REPORTING_WINDOW_DAYS" >/dev/null || \
    die "anchor config does not fit this deployment"
  # A rollback runs the anchor's ladder on this config object. On an
  # incremental deployment its phase 70 rebuilds history from the anchor's own
  # start and wall, which the anchor's rebuild refuses when that start is later
  # than the run day less reporting_window_days. Such an upgrade could not be
  # rolled back, so it stops here, before anything changes, in a plan too.
  uv run python "$PHASE_ROOT/../lib/anchor_config.py" route "$CONFIG_LOCAL" \
    "$PMAX_ANCHOR_CHECKOUT" "${PMAX_RUN_DAY:-$(date -u +%Y-%m-%d)}" || \
    die "the rollback to the anchor could not run on this upgrade's run day; this launch has changed nothing"
  export PMAX_ANCHOR_CONFIG
fi
release_proof_before_any_write

echo "Credential scope: every allowlisted account must resolve under the configured login manager."
echo "Extraction bound: the deployed config accounts list is the only extraction bound."

if [[ "$PLAN" -eq 1 ]]; then
  echo "PLAN  credential probe: one row for each allowlisted account"
  PREFLIGHT_PROBE_OK=1
  export PREFLIGHT_PROBE_OK
  return 0
fi

IFS=',' read -r -a _pmax_accounts <<<"$ACCOUNTS_CSV"
for account in "${_pmax_accounts[@]}"; do
  if ! uv run pmax-pack probe --credential-file "$CREDENTIAL_FILE" \
    --account "$account" >/dev/null; then
    die "credential cannot resolve allowlisted account $account under the configured login manager"
  fi
done
PREFLIGHT_PROBE_OK=1
export PREFLIGHT_PROBE_OK
