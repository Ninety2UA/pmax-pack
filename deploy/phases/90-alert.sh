#!/usr/bin/env bash
# Create/update the failed-execution policy and prove it with one expected failure.

ALERT_PROOF_RECORD="$(alert_proof_path)"
ALERT_RECORD_GENERATION=NONE
if [[ "$PLAN" -eq 0 ]]; then
  require_alert_generation
  ALERT_RECORD_GENERATION="$(alert_record_generation "$ALERT_PROOF_RECORD")" || die "cannot read alert-proof"
fi
if [[ "$PLAN" -eq 0 && "$ALERT_RECORD_GENERATION" == "$LADDER_GENERATION" ]]; then
  validate_alert_proof
  echo "phase 90: reusing recorded alert-proof; confirm the recorded email and pass-1 SKIPPED silence before 95-resume"
  ALERT_PROVEN=1
  export ALERT_PROVEN ALERT_PROOF_RECORD
  return 0
fi

if [[ "$PLAN" -eq 0 && ( "${PMAX_ALERT_CONFIRMED:-0}" == 1 || "${PMAX_SKIPPED_ALERT_SILENT:-0}" == 1 ) ]]; then
  die "alert confirmation flags require an existing alert-proof; unset them before creating the proof"
fi

ALERT_SUBMISSION_RECORD="$(alert_submission_path "$IMAGE_REF")"
SKIPPED_PROOF_RECORD="$(skipped_proof_path "$IMAGE_REF")"
if [[ "$PLAN" -eq 0 ]]; then
  SKIPPED_RECORD_GENERATION="$(alert_record_generation "$SKIPPED_PROOF_RECORD")" || die "cannot read pass-1 SKIPPED execution evidence"
  [[ "$SKIPPED_RECORD_GENERATION" == "$LADDER_GENERATION" ]] || die "phase 90 requires the pass-1 SKIPPED execution evidence for the active generation"
fi

NOTIFICATION_CHANNEL="${PMAX_NOTIFICATION_CHANNEL:-NOTIFICATION_CHANNEL_REQUIRED}"
if [[ "$PLAN" -eq 0 ]]; then
  [[ "$NOTIFICATION_CHANNEL" != NOTIFICATION_CHANNEL_REQUIRED ]] || \
    die "PMAX_NOTIFICATION_CHANNEL is required"
fi
RENDERED_ALERT="$WORK_DIR/alert-policy.json"
uv run python - "$ROOT/deploy/alert-policy.json" "$RENDERED_ALERT" \
  "$PROJECT" "$REGION" "$NOTIFICATION_CHANNEL" <<'PY'
from __future__ import annotations

import sys
from pathlib import Path

source, destination, project, region, channel = sys.argv[1:]
text = Path(source).read_text(encoding="utf-8")
text = text.replace("PROJECT_ID", project)
text = text.replace("REGION_ID", region)
text = text.replace("NOTIFICATION_CHANNEL_ID", channel)
Path(destination).write_text(text, encoding="utf-8")
PY

upsert_alert_policy run_cmd 'pMax pack failed job' "$RENDERED_ALERT"

# Missed night: after the linked successful exit of a daily
# run on its default date the application writes one JSON stdout line,
# {"event": "pmax_daily_run_success", "mode": "run", "as_of": ..., "run_id": ...}.
# Cloud Run stores it as jsonPayload. A counter on that line and one PromQL
# condition alert when no such line arrived for 25 hours: a failed, skipped,
# paused or never-started run all look the same here. 25 hours is the documented
# lookback limit for alerting on a user-defined log-based metric.
SUCCESS_METRIC=pmax_daily_run_success
SUCCESS_FILTER="resource.type=\"cloud_run_job\" AND resource.labels.job_name=\"pmax-pack-daily\" AND resource.labels.location=\"$REGION\" AND jsonPayload.event=\"pmax_daily_run_success\" AND jsonPayload.mode=\"run\""
if [[ "$PLAN" -eq 1 ]]; then
  print_command gcloud logging metrics describe "$SUCCESS_METRIC" \
    --project="$PROJECT" --quiet
  print_command gcloud logging metrics create "$SUCCESS_METRIC" \
    --project="$PROJECT" --description="Successful pMax daily run" \
    --log-filter="$SUCCESS_FILTER" --quiet
elif resource_exists "log metric $SUCCESS_METRIC" gcloud logging metrics describe \
  "$SUCCESS_METRIC" --project="$PROJECT" --format="value(name)" --quiet; then
  run_cmd gcloud logging metrics update "$SUCCESS_METRIC" \
    --project="$PROJECT" --description="Successful pMax daily run" \
    --log-filter="$SUCCESS_FILTER" --quiet
else
  run_cmd gcloud logging metrics create "$SUCCESS_METRIC" \
    --project="$PROJECT" --description="Successful pMax daily run" \
    --log-filter="$SUCCESS_FILTER" --quiet
fi
MISSED_RUN_ALERT="$WORK_DIR/missed-run-alert.json"
uv run python - "$MISSED_RUN_ALERT" "$NOTIFICATION_CHANNEL" "$PROJECT" "$REGION" "$SUCCESS_METRIC" "$PLAN" <<'PY_MISSED_RUN'
from __future__ import annotations

import json
import sys
from pathlib import Path

destination, channel, project, region, metric, plan = sys.argv[1:]
# UTF-8 PromQL form of logging.googleapis.com/user/<metric>; a log-based metric must
# name its monitored resource, and the filter above emits cloud_run_job only.
selector = ('{"__name__"="logging.googleapis.com/user/' + metric + '",'
            '"monitored_resource"="cloud_run_job","job_name"="pmax-pack-daily",'
            '"location"="' + region + '"}')
policy = {
    "displayName": "pMax pack missed daily run",
    "documentation": {
        "content": ("No successful daily run of pmax-pack-daily logged its pmax_daily_run_success "
                    "line in the last 25 hours. A failed, skipped, paused or never-started run all "
                    "look the same here. Check the Scheduler state, the latest executions and "
                    "docs/operations.md before running anything by hand."),
        "mimeType": "text/markdown",
    },
    "combiner": "OR",
    "enabled": True,
    "notificationChannels": [channel],
    "conditions": [{
        "displayName": "No pmax_daily_run_success line in 25 hours",
        "conditionPrometheusQueryLanguage": {
            "query": "absent_over_time(" + selector + "[25h])",
            "duration": "0s",
            "evaluationInterval": "300s",
            # The metric has no series until the first success line after this
            # deploy; creation must not wait for it.
            "disableMetricValidation": True,
        },
    }],
    # No alertStrategy.autoClose: Google documents that PromQL alerts ignore it and
    # close the larger of 270 seconds and twice the evaluation interval (600 seconds
    # here) after the condition was last met.
    "userLabels": {"app": "pmax", "project": project},
}
Path(destination).write_text(json.dumps(policy, indent=2) + "\n", encoding="utf-8")
if plan == "1":
    query = policy["conditions"][0]["conditionPrometheusQueryLanguage"]["query"]
    print("PLAN  missed-run policy condition: " + query)
PY_MISSED_RUN
upsert_alert_policy run_cmd 'pMax pack missed daily run' "$MISSED_RUN_ALERT"

if [[ "$PLAN" -eq 1 ]]; then
  # The plan shows the same idle check a fresh drill submission runs first.
  assert_ladder_idle 90-alert
  print_command gcloud run jobs execute pmax-pack-daily --project="$PROJECT" \
    --region="$REGION" --args=probe --async --format="value(metadata.name)" --quiet
  print_command gcloud run jobs executions describe '<failed-execution>' --project="$PROJECT" \
    --region="$REGION" --format="value(status.completionTime,status.succeededCount,status.failedCount)" --quiet
  echo "PLAN  write $ALERT_PROOF_RECORD; operator confirms email and pass-1 SKIPPED silence afterward at 95-resume"
  ALERT_PROVEN=1
  export ALERT_PROVEN ALERT_PROOF_RECORD
  return 0
fi

capture_cmd SCHEDULER_STATE gcloud scheduler jobs describe pmax-pack-daily \
  --project="$PROJECT" --location="$REGION" --format="value(state)" --quiet
[[ "$SCHEDULER_STATE" == "PAUSED" ]] || die "alert drill requires a PAUSED Scheduler"
ALERT_SUBMISSION_GENERATION="$(alert_record_generation "$ALERT_SUBMISSION_RECORD")" || die "cannot read alert submission record"
ALERT_SUBMISSION_PREPARED=""
if [[ "$ALERT_SUBMISSION_GENERATION" != "$LADDER_GENERATION" ]]; then
  # A new drill execution starts only on an idle ladder.
  assert_ladder_idle 90-alert
  ALERT_SUBMITTED_AT="$(uv run python -c 'from datetime import datetime, timezone; print(datetime.now(timezone.utc).isoformat())')"
  capture_cmd ALERT_FAILURE_EXECUTION gcloud run jobs execute pmax-pack-daily --project="$PROJECT" \
    --region="$REGION" --args=probe --async --format="value(metadata.name)" --quiet
  [[ -n "$ALERT_FAILURE_EXECUTION" ]] || die "alert drill did not return an execution id"
  ALERT_SUBMISSION_PREPARED="$(uv run python - "$ALERT_SUBMISSION_RECORD" "$IMAGE_REF" "$ALERT_FAILURE_EXECUTION" "$ALERT_SUBMITTED_AT" "$LADDER_GENERATION" <<'PY_ALERT_SUBMIT'
import json
from pathlib import Path
import sys
import uuid
path = Path(sys.argv[1])
path.parent.mkdir(parents=True, exist_ok=True)
temporary = path.with_name(".submission-" + uuid.uuid4().hex)
with temporary.open("x", encoding="utf-8") as stream:
    temporary.chmod(0o600)
    json.dump({"image_digest": sys.argv[2], "failed_execution_id": sys.argv[3],
               "submitted_at": sys.argv[4], "generation": sys.argv[5]}, stream, indent=2, sort_keys=True)
    stream.write("\n")
print(temporary)
PY_ALERT_SUBMIT
)" || die "could not prepare alert submission record"
fi
ALERT_FAILURE_EXECUTION="$(uv run python - "${ALERT_SUBMISSION_PREPARED:-$ALERT_SUBMISSION_RECORD}" "$IMAGE_REF" "$LADDER_GENERATION" <<'PY_ALERT_READ'
import json
from pathlib import Path
import sys
value = json.loads(Path(sys.argv[1]).read_text())
if (not isinstance(value, dict) or value.get("image_digest") != sys.argv[2]
        or value.get("generation") != sys.argv[3]
        or not isinstance(value.get("failed_execution_id"), str) or not value["failed_execution_id"]):
    raise SystemExit("alert submission record is invalid for this digest")
print(value["failed_execution_id"])
PY_ALERT_READ
)" || die "alert submission record cannot be reused"
if [[ -n "$ALERT_SUBMISSION_PREPARED" ]]; then
  replace_alert_record "$ALERT_SUBMISSION_RECORD" "$ALERT_SUBMISSION_PREPARED"
fi
# Only a completed failed execution proves the drill. A CLI or describe error does not.
# shellcheck disable=SC1091
source "$PHASE_ROOT/execution-poll.sh"
alert_poll_result() {
  [[ "$2" == FAILED ]] || die "alert drill execution is not confirmed failed ($2); retry the recorded execution"
}
poll_execution "$ALERT_FAILURE_EXECUTION" "${PMAX_EXECUTION_MAX_POLLS:-360}" \
  "${PMAX_EXECUTION_POLL_SECONDS:-60}" alert_poll_result "$(execution_poll_deadline 21600)"
[[ "$EXECUTION_RESULT" == FAILED ]] || die "deliberate failed execution unexpectedly succeeded"
capture_cmd ALERT_FAILED_STATE gcloud run jobs executions describe "$ALERT_FAILURE_EXECUTION" \
  --project="$PROJECT" --region="$REGION" \
  --format="value(status.completionTime,status.succeededCount,status.failedCount)" --quiet
uv run python - "$ALERT_FAILED_STATE" <<'PY_ALERT_FAILED_COUNT'
import sys
parts = sys.argv[1].split("\t")
if (len(parts) != 3 or not parts[0] or parts[1] not in ("", "0")
        or not parts[2].isdigit() or int(parts[2]) <= 0):
    raise SystemExit("alert-proof requires a completed execution with a positive failed-task count")
PY_ALERT_FAILED_COUNT
ALERT_PROOF_PREPARED="$(uv run python - "$ALERT_PROOF_RECORD" "$ALERT_SUBMISSION_RECORD" "$SKIPPED_PROOF_RECORD" "$IMAGE_REF" "$LADDER_GENERATION" <<'PY_ALERT_PROOF'
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import uuid
submission = json.loads(Path(sys.argv[2]).read_text())
skipped = json.loads(Path(sys.argv[3]).read_text())
if (not isinstance(skipped, dict) or skipped.get("image_digest") != sys.argv[4]
        or skipped.get("generation") != sys.argv[5] or submission.get("generation") != sys.argv[5]
        or not all(isinstance(skipped.get(key), str) and skipped[key]
                   for key in ("skipped_execution_id", "skipped_run_id", "skipped_observed_at"))):
    raise SystemExit("pass-1 SKIPPED execution evidence is invalid for this digest")
record = {**submission, **skipped, "recorded_at": datetime.now(timezone.utc).isoformat()}
path = Path(sys.argv[1])
temporary = path.with_name(".proof-" + uuid.uuid4().hex)
with temporary.open("x", encoding="utf-8") as stream:
    temporary.chmod(0o600)
    stream.write(json.dumps(record, indent=2, sort_keys=True) + "\n")
print(temporary)
PY_ALERT_PROOF
)" || die "could not prepare alert-proof"
# A refused validation must not leave the staged proof behind (a refused writer
# leaves no temporary). Once the proof is moved into place the name is empty.
register_exit_cleanup "rm -f -- $(printf '%q' "$ALERT_PROOF_PREPARED")"
validate_alert_proof "$ALERT_PROOF_PREPARED"
replace_alert_record "$ALERT_PROOF_RECORD" "$ALERT_PROOF_PREPARED"
echo "phase 90: alert-proof recorded; observe the failed-job email and pass-1 SKIPPED silence before setting both confirmation flags"
ALERT_PROVEN=1
export ALERT_PROVEN ALERT_PROOF_RECORD
