#!/usr/bin/env bash
# API enablement is denylisted by the gcloud skill and remains human-run.
# googleads.googleapis.com: the pack's OAuth client lives in this project, and
# Google Ads API calls through it need the API enabled here.
PHASE10_APIS=(
  run.googleapis.com cloudscheduler.googleapis.com bigquery.googleapis.com
  bigquerystorage.googleapis.com storage.googleapis.com
  secretmanager.googleapis.com artifactregistry.googleapis.com
  iam.googleapis.com iamcredentials.googleapis.com sts.googleapis.com
  cloudresourcemanager.googleapis.com serviceusage.googleapis.com
  logging.googleapis.com monitoring.googleapis.com cloudbuild.googleapis.com
  googleads.googleapis.com
)
# One read of the enabled services; the enable names only the APIs it does not
# list. A read that fails enables every API.
PHASE10_MISSING=("${PHASE10_APIS[@]}")
if [[ "$PLAN" -eq 1 ]]; then
  print_command gcloud services list --enabled --project="$PROJECT" --format="value(config.name)" --quiet
elif PHASE10_ENABLED="$(gcloud services list --enabled --project="$PROJECT" \
    --format="value(config.name)" --quiet)"; then
  PHASE10_MISSING=()
  for api in "${PHASE10_APIS[@]}"; do
    grep -Fxq -- "$api" <<<"$PHASE10_ENABLED" || PHASE10_MISSING+=("$api")
  done
else
  echo "enabled services read failed; enabling every API"
fi
if [[ "${#PHASE10_MISSING[@]}" -eq 0 ]]; then
  echo "APIs enabled, not written: services enable"
else
  run_cmd gcloud services enable "${PHASE10_MISSING[@]}" --project="$PROJECT" --quiet
fi
