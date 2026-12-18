#!/usr/bin/env bash
# Private EU datasets and buckets. Every resource is described before create.
# Datasets take deployment.bigquery_location from the validated config;
# buckets stay in the EU multi-region.

: "${BIGQUERY_LOCATION:?phase 00 exports BIGQUERY_LOCATION from deployment.bigquery_location}"
# The verify datasets' default table expiration, in seconds: the write sets it
# and the comparison asks for it, so the two cannot drift apart.
VERIFY_TABLE_EXPIRATION_SECONDS=604800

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

# On a live pass every dataset and bucket is read at once, as JSON, with one
# read each. Each answer is judged where the code above reads that resource,
# in the same order and by resource_exists, and a resource's writes follow
# before the next one is judged, so a repair is made before a later read
# stops the phase. A write is left out only when the read shows its value; a
# resource created or written to after its read gets its later writes without
# a comparison. Plan mode, and a part whose names repeat, run the reads and
# writes one at a time as above.
PHASE20_READS=""
# A read's files are named by its kind and position, never by the resource's
# name: two names that differ in case only would share files on a volume that
# ignores case. A successful answer is kept only in the fields the checks
# below read; the full answer (a dataset's access entries name members) never
# reaches the work directory. A failed answer is judged from both streams in
# memory (failed_read_outcome) and only its outcome is kept: a failed read can
# still carry those entries on standard output. gcloud and bq read the shared
# credential store, which concurrent processes can find locked: a read whose
# whole failure is that lock (lock_is_the_whole_failure) is made again, three
# attempts in all, and the first read runs alone, so the later ones find a
# fresh token. A read still locked after its third attempt is kept as
# "locked", which stops the phase before any absent or refused judgment.
phase20_read() {
  local key="$1"
  shift
  (
    attempt=0
    while :; do
      status=0
      answer="$("$@" 2>"$PHASE20_READS/$key.err")" || status=$?
      errors="$(<"$PHASE20_READS/$key.err")"
      lock_is_the_whole_failure "$status" "$answer" "$errors" || break
      attempt=$((attempt + 1))
      [[ "$attempt" -lt 3 ]] || break
      sleep "$attempt"
    done
    rm -f "$PHASE20_READS/$key.err"
    if [[ "$status" -eq 0 ]]; then
      printf '%s' "$answer" | uv run python -c '
import json, sys
try:
    data = json.load(sys.stdin)
except ValueError:
    sys.exit(0)
if isinstance(data, dict):
    keep = ("labels", "defaultTableExpirationMs", "public_access_prevention", "lifecycle_config")
    json.dump({key: data[key] for key in keep if key in data}, sys.stdout)
' >"$PHASE20_READS/$key.out" || : >"$PHASE20_READS/$key.out"
    else
      : >"$PHASE20_READS/$key.out"
      if lock_is_the_whole_failure "$status" "$answer" "$errors"; then
        echo locked >"$PHASE20_READS/$key.outcome"
      else
        failed_read_outcome "$answer" "$errors" >"$PHASE20_READS/$key.outcome"
      fi
    fi
    printf '%s\n' "$status" >"$PHASE20_READS/$key.status"
  ) &
  if [[ "${PHASE20_FIRST_DONE:-0}" -eq 0 ]]; then
    wait "$!" || true
    PHASE20_FIRST_DONE=1
  fi
}

# phase20_key KIND NAME: the read key of NAME, its position in that kind's
# list; it fails, printing nothing, for a name the list does not hold.
phase20_key() {
  local kind="$1" name="$2" index=0 item
  if [[ "$kind" == dataset ]]; then
    for item in "${_pmax_label_datasets[@]}"; do
      [[ "$item" != "$name" ]] || { echo "dataset-$index"; return 0; }
      index=$((index + 1))
    done
  else
    for item in "${PHASE20_BUCKETS[@]}"; do
      [[ "$item" != "$name" ]] || { echo "bucket-$index"; return 0; }
      index=$((index + 1))
    done
  fi
  return 1
}

# phase20_exists KEY LABEL: 0 present, 1 proven absent; any other answer stops,
# and so does a read that left no exit status.
phase20_exists() {
  local status=""
  [[ ! -f "$PHASE20_READS/$1.status" ]] || status="$(<"$PHASE20_READS/$1.status")"
  [[ "$status" =~ ^[0-9]+$ ]] || die "could not read $2: the read did not finish"
  [[ "$status" -ne 0 ]] || return 0
  local outcome=""
  [[ ! -f "$PHASE20_READS/$1.outcome" ]] || outcome="$(<"$PHASE20_READS/$1.outcome")"
  resource_exists "$2" --outcome "$status" "$outcome"
}

# phase20_matches KEY CHECK [VALUE]: 0 when the read shows the value the write
# would set. An answer that cannot be read is a difference.
phase20_matches() {
  uv run python - "$PHASE20_READS/$1.out" "$2" "${3:-}" <<'PY_PHASE20'
import json
import sys
from pathlib import Path

path, check, value = sys.argv[1:]
try:
    data = json.loads(Path(path).read_text())
    labels = data.get("labels") or {}
    if check == "labels":
        same = labels.get("app") == "pmax" and labels.get("env") == value
    elif check == "expiration":
        same = str(data.get("defaultTableExpirationMs")) == str(int(value) * 1000)
    elif check == "public-access-prevention":
        same = data.get("public_access_prevention") == "enforced"
    elif check == "lifecycle-and-public-access-prevention":
        same = (data.get("lifecycle_config") == json.loads(Path(value).read_text())
                and data.get("public_access_prevention") == "enforced")
    else:
        raise SystemExit(f"unknown phase 20 check: {check}")
except (ValueError, AttributeError, OSError):
    same = False
sys.exit(0 if same else 1)
PY_PHASE20
}

# A name that occurs twice in a part sends that part down the serial path.
phase20_repeats() {
  [[ "$(printf '%s\n' "$@" | sort | uniq -d)" != "" ]]
}

IFS=',' read -r -a _pmax_label_datasets <<<"$DATASETS_CSV"
PHASE20_BUCKETS=("$REPORT_BUCKET" "$CONFIG_BUCKET" "${PROJECT}_cloudbuild")
PHASE20_DATASETS_AT_ONCE=0
PHASE20_BUCKETS_AT_ONCE=0
if [[ "$PLAN" -eq 0 ]]; then
  phase20_repeats "${_pmax_label_datasets[@]}" || PHASE20_DATASETS_AT_ONCE=1
  phase20_repeats "${PHASE20_BUCKETS[@]}" || PHASE20_BUCKETS_AT_ONCE=1
fi
if [[ "$PHASE20_DATASETS_AT_ONCE" -eq 1 || "$PHASE20_BUCKETS_AT_ONCE" -eq 1 ]]; then
  PHASE20_READS="$(mktemp -d "${WORK_DIR:-${TMPDIR:-/tmp}}/phase20.XXXXXX")"
  if [[ "$PHASE20_DATASETS_AT_ONCE" -eq 1 ]]; then
    for dataset in "${_pmax_label_datasets[@]}"; do
      phase20_read "$(phase20_key dataset "$dataset")" bq --headless=true --project_id="$PROJECT" --format=json show "$PROJECT:$dataset"
    done
  fi
  if [[ "$PHASE20_BUCKETS_AT_ONCE" -eq 1 ]]; then
    for bucket in "${PHASE20_BUCKETS[@]}"; do
      phase20_read "$(phase20_key bucket "$bucket")" gcloud storage buckets describe "gs://$bucket" \
        --project="$PROJECT" --format=json --quiet
    done
  fi
  wait
fi

# Names of resources this pass created or wrote to after their read.
PHASE20_WRITTEN=" "
if [[ "$PHASE20_DATASETS_AT_ONCE" -eq 1 ]]; then
  for dataset in "${_pmax_label_datasets[@]}"; do
    key="$(phase20_key dataset "$dataset")"
    if phase20_exists "$key" "dataset $dataset"; then
      echo "dataset exists: $dataset"
    else
      bq --headless=true --project_id="$PROJECT" --location="$BIGQUERY_LOCATION" mk --dataset "$PROJECT:$dataset"
      PHASE20_WRITTEN+="$dataset "
    fi
    if [[ "$PHASE20_WRITTEN" != *" $dataset "* ]] && phase20_matches "$key" labels "$PMAX_ENV"; then
      echo "dataset labels present, not written: $dataset"
    else
      run_cmd bq --headless=true --project_id="$PROJECT" --location="$BIGQUERY_LOCATION" update --dataset \
        --set_label=app:pmax --set_label="env:$PMAX_ENV" "$PROJECT:$dataset"
      PHASE20_WRITTEN+="$dataset "
    fi
  done
else
  for dataset in "${_pmax_label_datasets[@]}"; do
    ensure_dataset "$dataset"
  done
fi

for dataset in "$DATASET_VERIFY" "$DATASET_REPORTING_VERIFY"; do
  key=""
  [[ "$PHASE20_DATASETS_AT_ONCE" -ne 1 ]] || key="$(phase20_key dataset "$dataset")" || key=""
  if [[ -n "$key" && -f "$PHASE20_READS/$key.out" && \
        "$PHASE20_WRITTEN" != *" $dataset "* ]] && \
        phase20_matches "$key" expiration "$VERIFY_TABLE_EXPIRATION_SECONDS"; then
    echo "dataset default table expiration present, not written: $dataset"
  else
    run_cmd bq --headless=true --project_id="$PROJECT" --location="$BIGQUERY_LOCATION" update \
      --default_table_expiration="$VERIFY_TABLE_EXPIRATION_SECONDS" "$PROJECT:$dataset"
  fi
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

# ensure_bucket_read BUCKET: the read-at-once form of ensure_bucket.
ensure_bucket_read() {
  local bucket="$1" key
  key="$(phase20_key bucket "$bucket")"
  if phase20_exists "$key" "bucket $bucket"; then
    echo "bucket exists: $bucket"
  else
    gcloud storage buckets create "gs://$bucket" --project="$PROJECT" \
      --location=EU --uniform-bucket-level-access --public-access-prevention --quiet
    PHASE20_WRITTEN+="gs://$bucket "
  fi
  if [[ "$PHASE20_WRITTEN" != *" gs://$bucket "* ]] && phase20_matches "$key" labels "$PMAX_ENV"; then
    echo "bucket labels present, not written: $bucket"
  else
    run_cmd gcloud storage buckets update "gs://$bucket" --project="$PROJECT" \
      --update-labels="app=pmax,env=$PMAX_ENV" --quiet
    PHASE20_WRITTEN+="gs://$bucket "
  fi
}

# phase20_bucket_write BUCKET CHECK [VALUE] COMMAND...: a later write of a
# bucket, left out only when it was read at once, not written since, and its
# read shows the value.
phase20_bucket_write() {
  local bucket="$1" check="$2" value="$3"
  shift 3
  if [[ "$PHASE20_BUCKETS_AT_ONCE" -eq 1 && "$PHASE20_WRITTEN" != *" gs://$bucket "* ]] && \
      phase20_matches "$(phase20_key bucket "$bucket")" "$check" "$value"; then
    echo "bucket $check present, not written: $bucket"
  else
    run_cmd "$@"
  fi
}

if [[ "$PHASE20_BUCKETS_AT_ONCE" -eq 1 ]]; then
  ensure_bucket_read "$REPORT_BUCKET"
  ensure_bucket_read "$CONFIG_BUCKET"
  ensure_bucket_read "${PROJECT}_cloudbuild"
else
  ensure_bucket "$REPORT_BUCKET"
  ensure_bucket "$CONFIG_BUCKET"
  # Cloud Build stages the uploaded source here; phase 40 lets the dedicated
  # build identity read it (live 2026-10-04: 403 storage.objects.get without it).
  ensure_bucket "${PROJECT}_cloudbuild"
fi
phase20_bucket_write "${PROJECT}_cloudbuild" public-access-prevention "" \
  gcloud storage buckets update "gs://${PROJECT}_cloudbuild" \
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
phase20_bucket_write "$REPORT_BUCKET" lifecycle-and-public-access-prevention "$ROOT/deploy/lifecycle.json" \
  gcloud storage buckets update "gs://$REPORT_BUCKET" \
  --project="$PROJECT" --lifecycle-file="$ROOT/deploy/lifecycle.json" \
  --public-access-prevention --quiet
[[ -z "$PHASE20_READS" ]] || rm -rf "$PHASE20_READS"
