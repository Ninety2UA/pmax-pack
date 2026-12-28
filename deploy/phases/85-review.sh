#!/usr/bin/env bash
# The one stop of a launch: after every proof and before any live action it
# shows what a yes applies, and takes the operator's signed review and alert
# confirmation. Off a terminal it waits for both files; on a terminal it asks
# for the path of the review, and phase 95 asks for the confirmation. A launch
# started for its proofs only shows the stop and ends. The ladder never writes
# an operator file.

# shellcheck source=release-proof.sh
# shellcheck disable=SC1091
source "${BASH_SOURCE[0]%/*}/release-proof.sh"

RECORD_DIR="$ROOT/deployments/$PROJECT"
IMAGE_RECORD_KEY="$(image_record_key "$IMAGE_REF")"
VALIDATION_RECORD="$RECORD_DIR/signed-review-validation-$IMAGE_RECORD_KEY.json"
VALIDATION_TMP="$WORK_DIR/signed-review-validation.json"
EXPECTED_REVIEW="$WORK_DIR/signed-review-expected.json"
JUDGED_REVIEW="$WORK_DIR/signed-review-judged.json"
ACCEPTED_REVIEW="$WORK_DIR/signed-review-accepted.yaml"
RETENTION_RECORD="$RECORD_DIR/retention-$IMAGE_RECORD_KEY.json"
OPERATOR_FOLDER="$RECORD_DIR/operator"
STOP_LIB="$ROOT/deploy/lib/operator_stop.py"

OPERATOR_STOP=checks
register_exit_cleanup operator_stop_on_exit

STOP_EXPECTED=(expected --out "$EXPECTED_REVIEW" --reviewer "${OPERATOR_IDENTITY:-}")
if [[ "$PLAN" -eq 0 ]]; then
  [[ -n "${PUBLISHED_RUN_RECORD_SHA256:-}" && -n "${PARITY_RECORD_SHA256:-}" ]] || \
    die "phase 85 requires the records phases 75 and 80 of this launch wrote"
  [[ -n "${REHEARSAL_RECORD_SHA256:-}" && -n "${RUN_REPORT_URI:-}" ]] || \
    die "phase 85 requires the runs phases 70 and 88 of this launch recorded"
  STOP_EXPECTED+=(--image "$IMAGE_REF" --run "$PUBLISHED_RUN_RECORD" --run-sha256 "$PUBLISHED_RUN_RECORD_SHA256"
    --parity "$PARITY_RECORD" --parity-sha256 "$PARITY_RECORD_SHA256")
fi
SIGNED_RUN="$(uv run python "$STOP_LIB" "${STOP_EXPECTED[@]}")" || \
  die "phase 85 stopped: the run to sign is not recorded as this launch checked it"
IFS=$'\t' read -r RECORDED_RUN_ID RECORDED_RUN_STARTED_AT <<<"$SIGNED_RUN"

BT=$'\x60'
printf -v REVIEW_REPORT_SQL \
  "SELECT report_uri, status, mode, image_digest FROM ${BT}%s.%s.runs${BT} WHERE run_id = @run_id AND event = 'EXITED' AND event_ts >= TIMESTAMP(@started_at) QUALIFY ROW_NUMBER() OVER (ORDER BY event_ts DESC) = 1" \
  "$PROJECT" "$DATASET_OPS"
REVIEW_REPORT_QUERY=(bq --headless=true --project_id="$PROJECT" --location="$BIGQUERY_LOCATION" --format=json query
  --use_legacy_sql=false --maximum_bytes_billed=10485760
  --parameter=run_id::"$RECORDED_RUN_ID" --parameter=started_at:TIMESTAMP:"$RECORDED_RUN_STARTED_AT"
  "$REVIEW_REPORT_SQL")

# Everything the two live actions would refuse is checked before anyone is
# asked: nobody approves what this launch could not apply.
assert_ladder_idle 85-review
assert_launch_state 85-review
[[ "$PLAN" -eq 1 ]] || validate_alert_proof
read_retention_preview 85-review "$RETENTION_RECORD"
if [[ "${STORAGE:-}" == incremental ]] && grep -q '^ALTER TABLE ' <<<"$RETENTION_PREVIEW"; then
  printf '%s\n' "$RETENTION_PREVIEW"
  die "85-review stopped: incremental retention must be all NULL after phase 68; re-run the reviewed clearing before another launch"
fi
if [[ "$UPGRADE" -eq 1 && "${FIRST_DEPLOY_CONTINUATION:-0}" -eq 0 ]]; then
  read_observation_floor 85-review
fi
release_proof_before_stop

if [[ "$PLAN" -eq 1 ]]; then
  uv run python "$STOP_LIB" show --mode plan --expected "$EXPECTED_REVIEW"
  echo "PLAN  show the stop: the live run and its report, parity, rehearsal, both drill executions, the retention preview with its sha256, the files to write and the time the launch ends"
  wait_for_operator_files 0 operator_login_works "$OPERATOR_FOLDER/signed-review.yaml" \
    "$OPERATOR_FOLDER/alert-confirmation.txt"
  echo "PLAN  require the signed review to hold the seven fields above and the alert confirmation to name the failed execution of this launch's drill"
  echo "PLAN  read the ledger row of that run before the stop and again after the approval"
  print_command "${REVIEW_REPORT_QUERY[@]}"
  OPERATOR_STOP=passed
  REVIEW_RECORDED=1
  export REVIEW_RECORDED
  return 0
fi

REPORT_EVIDENCE="$("${REVIEW_REPORT_QUERY[@]}")" || die "could not read the ledger row of the run to sign"
uv run python "$STOP_LIB" ledger --expected "$EXPECTED_REVIEW" --ledger "$REPORT_EVIDENCE" || \
  die "85-review stopped: the ledger row of the run to sign is not the one this launch recorded"

STOP_EPOCH="$(date -u +%s)"
STOP_LIMIT="$(launch_day_end)"
(( STOP_EPOCH < STOP_LIMIT )) || \
  die "85-review stopped: this launch reached its stop after 23:55 UTC of $LAUNCH_DAY, too late to apply anything that day; launch again after midnight UTC"
STOP_MODE="$(launch_stop_mode)"
if [[ "$STOP_MODE" == wait ]]; then
  STOP_WAIT_END=$((STOP_EPOCH + $(operator_wait_minutes) * 60))
  (( STOP_WAIT_END > STOP_LIMIT )) || STOP_LIMIT="$STOP_WAIT_END"
fi
STOP_TIMES="$(utc_times "$STOP_EPOCH" "$STOP_LIMIT")" || die "phase 85 could not tell the time of its stop"
read -r STOP_SHOWN_AT STOP_ENDS_AT <<<"$STOP_TIMES"
STOP_DRILL="$(uv run python -c '
import json
import sys
record = json.load(open(sys.argv[1], encoding="utf-8"))
print(record["failed_execution_id"], record["skipped_execution_id"])' "$ALERT_PROOF_RECORD")" || \
  die "phase 85 could not read the alert proof"
read -r STOP_FAILED_EXECUTION STOP_SKIPPED_EXECUTION <<<"$STOP_DRILL"

mkdir -p "$LAUNCH_FOLDER"
uv run python "$STOP_LIB" show --mode "$STOP_MODE" --expected "$EXPECTED_REVIEW" --out "$LAUNCH_FOLDER/stop.txt" \
  --shown-at "$STOP_SHOWN_AT" --ends-at "$STOP_ENDS_AT" --launch-day "$LAUNCH_DAY" --preview "$RETENTION_PREVIEW" \
  --first-run "$RUN_ID" --first-report "$RUN_REPORT_URI" --storage "${STORAGE:-window}" \
  --retention-record "$RETENTION_RECORD" --failed-execution "$STOP_FAILED_EXECUTION" \
  --skipped-execution "$STOP_SKIPPED_EXECUTION" --operator-folder "$OPERATOR_FOLDER" || \
  die "phase 85 could not write its stop"
OPERATOR_STOP=shown
if [[ "$STOP_MODE" == wait ]]; then
  # The folder exists only from the stop on, so no file can be older than it.
  mkdir "$OPERATOR_FOLDER" || die "phase 85 could not make $OPERATOR_FOLDER"
  OPERATOR_STOP=waiting
fi
cat "$LAUNCH_FOLDER/stop.txt"
echo "stop recorded: $LAUNCH_FOLDER/stop.txt"
[[ "$STOP_MODE" != proof ]] || die "a proof-only launch ends at its stop"

# judge_signed_review FILE [SHA256]: the seven fields, against this stop.
judge_signed_review() {
  uv run python "$STOP_LIB" review --file "$1" --sha256 "${2:-}" --expected "$EXPECTED_REVIEW" \
    --shown-at "$STOP_SHOWN_AT" --accepted "$ACCEPTED_REVIEW" --out "$JUDGED_REVIEW"
}

if [[ "$STOP_MODE" == wait ]]; then
  wait_for_operator_files "$STOP_LIMIT" operator_login_works "$OPERATOR_FOLDER/signed-review.yaml" \
    "$OPERATOR_FOLDER/alert-confirmation.txt" || die "phase 85 ended without both operator files"
  assert_launch_code 85-review
  take_operator_folder || die "phase 85 could not take the operator files"
  OPERATOR_STOP=shown
  judge_signed_review "$LAUNCH_FOLDER/operator/signed-review.yaml" "${OPERATOR_WAIT_SHA256[0]}" || \
    die "signed review YAML validation failed"
  # Judged here, before the retention apply, and not when phase 95 needs it.
  uv run python "$STOP_LIB" confirmation --file "$LAUNCH_FOLDER/operator/alert-confirmation.txt" \
    --sha256 "${OPERATOR_WAIT_SHA256[1]}" --failed-execution "$STOP_FAILED_EXECUTION" || \
    die "the alert confirmation was refused"
  PMAX_ALERT_CONFIRMED=1
  PMAX_SKIPPED_ALERT_SILENT=1
  export PMAX_ALERT_CONFIRMED PMAX_SKIPPED_ALERT_SILENT
else
  REVIEW_ATTEMPTS=0
  while true; do
    read -r -p \
      "review written? enter the path to the signed YAML, or empty to abort: " \
      REVIEW_CANDIDATE
    [[ -n "$REVIEW_CANDIDATE" ]] || die "operator aborted signed review"
    assert_answer_in_time 85-review
    assert_launch_code 85-review
    REVIEW_ATTEMPTS=$((REVIEW_ATTEMPTS + 1))
    if [[ ! -f "$REVIEW_CANDIDATE" ]]; then
      echo "signed review path is not a file: $REVIEW_CANDIDATE" >&2
    elif judge_signed_review "$REVIEW_CANDIDATE"; then
      break
    fi
    [[ "$REVIEW_ATTEMPTS" -lt 3 ]] || die "signed review YAML validation failed after 3 attempts"
  done
fi

# Read again after the review was accepted: a run whose row changed during the
# wait is no longer the run that was signed.
REPORT_EVIDENCE="$("${REVIEW_REPORT_QUERY[@]}")" || die "could not read the ledger row of the signed run"
uv run python "$STOP_LIB" validation --expected "$EXPECTED_REVIEW" --review "$JUDGED_REVIEW" \
  --ledger "$REPORT_EVIDENCE" --out "$VALIDATION_TMP" || \
  die "the ledger row of the signed run is not the one this launch recorded"

cp "$ACCEPTED_REVIEW" "$RECORD_DIR/signed-review.yaml"
cp "$VALIDATION_TMP" "$VALIDATION_RECORD"
cp "$VALIDATION_TMP" "$LAUNCH_FOLDER/signed-review-validation.json"
[[ "$STOP_MODE" == wait ]] || cp "$ACCEPTED_REVIEW" "$LAUNCH_FOLDER/signed-review.yaml"
OPERATOR_STOP=passed
REVIEW_RECORDED=1
export REVIEW_RECORDED
