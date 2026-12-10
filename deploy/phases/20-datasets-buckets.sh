#!/usr/bin/env bash
# Private EU datasets and buckets. Every resource is described before create.
# Datasets take deployment.bigquery_location from the validated config;
# buckets stay in the EU multi-region.

: "${BIGQUERY_LOCATION:?phase 00 exports BIGQUERY_LOCATION from deployment.bigquery_location}"

ensure_dataset() {
  local dataset="$1"
  if [[ "$PLAN" -eq 1 ]]; then
    print_command bq --headless=true --project_id="$PROJECT" --format=none show "$PROJECT:$dataset"
    print_command bq --headless=true --project_id="$PROJECT" --location="$BIGQUERY_LOCATION" mk --dataset "$PROJECT:$dataset"
  elif resource_exists "dataset $dataset" \
    bq --headless=true --project_id="$PROJECT" --format=none show "$PROJECT:$dataset"; then
    echo "dataset exists: $dataset"
  else
    bq --headless=true --project_id="$PROJECT" --location="$BIGQUERY_LOCATION" mk --dataset "$PROJECT:$dataset"
  fi
  run_cmd bq --headless=true --project_id="$PROJECT" --location="$BIGQUERY_LOCATION" update --dataset \
    --set_label=app:pmax --set_label="env:$PMAX_ENV" "$PROJECT:$dataset"
}

IFS=',' read -r -a _pmax_label_datasets <<<"$DATASETS_CSV"
for dataset in "${_pmax_label_datasets[@]}"; do
  ensure_dataset "$dataset"
done

for dataset in "$DATASET_VERIFY" "$DATASET_REPORTING_VERIFY"; do
  run_cmd bq --headless=true --project_id="$PROJECT" --location="$BIGQUERY_LOCATION" update \
    --default_table_expiration=604800 "$PROJECT:$dataset"
done

ensure_bucket() {
  local bucket="$1"
  if [[ "$PLAN" -eq 1 ]]; then
    print_command gcloud storage buckets describe "gs://$bucket" --project="$PROJECT" --quiet
    print_command gcloud storage buckets create "gs://$bucket" --project="$PROJECT" \
      --location=EU --uniform-bucket-level-access --public-access-prevention --quiet
  elif resource_exists "bucket $bucket" gcloud storage buckets describe "gs://$bucket" \
    --project="$PROJECT" --format="value(name)" --quiet; then
    echo "bucket exists: $bucket"
  else
    gcloud storage buckets create "gs://$bucket" --project="$PROJECT" \
      --location=EU --uniform-bucket-level-access --public-access-prevention --quiet
  fi
  run_cmd gcloud storage buckets update "gs://$bucket" --project="$PROJECT" \
    --update-labels="app=pmax,env=$PMAX_ENV" --quiet
}

ensure_bucket "$REPORT_BUCKET"
ensure_bucket "$CONFIG_BUCKET"
# Cloud Build stages the uploaded source here; phase 40 lets the dedicated
# build identity read it (live 2026-10-04: 403 storage.objects.get without it).
ensure_bucket "${PROJECT}_cloudbuild"
run_cmd gcloud storage buckets update "gs://${PROJECT}_cloudbuild" \
  --project="$PROJECT" --public-access-prevention --quiet
# Build sources under source/ expire after 30 days; a rollback
# redeploys a pinned image and never needs an old archive. The rule touches no
# other prefix of the build bucket. Switching it on deletes every archive
# already older than 30 days, so it runs only when the operator's written
# PMAX_CONFIRMED_PHASES lists 20-build-lifecycle. Nothing sets that entry by
# default and a TTY answer does not stand in for it; without it the phase says
# what it left out and goes on.
BUILD_LIFECYCLE_COMMAND=(gcloud storage buckets update "gs://${PROJECT}_cloudbuild"
  --project="$PROJECT" --lifecycle-file="$ROOT/deploy/lifecycle-cloudbuild.json" --quiet)
BUILD_LIFECYCLE_CONFIRMED=0
case ",${PMAX_CONFIRMED_PHASES:-}," in
  *",20-build-lifecycle,"*) BUILD_LIFECYCLE_CONFIRMED=1 ;;
esac
if [[ "$PLAN" -eq 1 ]]; then
  print_command "${BUILD_LIFECYCLE_COMMAND[@]}"
  echo "PLAN  the build-bucket delete rule above runs only when PMAX_CONFIRMED_PHASES lists 20-build-lifecycle"
elif [[ "$BUILD_LIFECYCLE_CONFIRMED" -eq 1 ]]; then
  run_cmd "${BUILD_LIFECYCLE_COMMAND[@]}"
else
  printf 'phase 20: left out the 30-day delete rule for source/ in gs://%s_cloudbuild:' "$PROJECT"
  printf ' %q' "${BUILD_LIFECYCLE_COMMAND[@]}"
  printf '\nphase 20: to switch it on, the operator lists 20-build-lifecycle in PMAX_CONFIRMED_PHASES\n'
fi
run_cmd gcloud storage buckets update "gs://$REPORT_BUCKET" \
  --project="$PROJECT" --lifecycle-file="$ROOT/deploy/lifecycle.json" \
  --public-access-prevention --quiet
