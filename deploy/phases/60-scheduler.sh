#!/usr/bin/env bash
# Create or update, then pause before any first run.

JOB_URI="https://${REGION}-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/${PROJECT}/jobs/pmax-pack-daily:run"
JOB_SCHEDULE="0 4 * * *"
# No retries here: the job gets its retries in phase 95, after phase 90 has
# created the missed-night alert policy and before the job is resumed.
# `gcloud scheduler jobs create http` has no flag for a paused start, so a new
# job exists enabled until the pause below; zero retry attempts is stated
# explicitly on create and on update, so an existing job loses its retries too.
SCHEDULER_NO_RETRY_FLAGS=(--max-retry-attempts=0)
if [[ "$PLAN" -eq 1 ]]; then
  print_command gcloud scheduler jobs describe pmax-pack-daily \
    --project="$PROJECT" --location="$REGION" --quiet
  print_command gcloud scheduler jobs create http pmax-pack-daily \
    --project="$PROJECT" --location="$REGION" --schedule="$JOB_SCHEDULE" \
    --time-zone="$ACCOUNT_TIMEZONE" --uri="$JOB_URI" --http-method=POST \
    --oauth-service-account-email="$INVOKER_SA" "${SCHEDULER_NO_RETRY_FLAGS[@]}" --quiet
else
  if resource_exists "Scheduler job pmax-pack-daily" gcloud scheduler jobs describe \
    pmax-pack-daily --project="$PROJECT" --location="$REGION" --format="value(name)" --quiet; then
    gcloud scheduler jobs update http pmax-pack-daily \
      --project="$PROJECT" --location="$REGION" --schedule="$JOB_SCHEDULE" \
      --time-zone="$ACCOUNT_TIMEZONE" --uri="$JOB_URI" --http-method=POST \
      --oauth-service-account-email="$INVOKER_SA" "${SCHEDULER_NO_RETRY_FLAGS[@]}" --quiet
  else
    gcloud scheduler jobs create http pmax-pack-daily \
      --project="$PROJECT" --location="$REGION" --schedule="$JOB_SCHEDULE" \
      --time-zone="$ACCOUNT_TIMEZONE" --uri="$JOB_URI" --http-method=POST \
      --oauth-service-account-email="$INVOKER_SA" "${SCHEDULER_NO_RETRY_FLAGS[@]}" --quiet
  fi
fi
run_cmd gcloud scheduler jobs pause pmax-pack-daily \
  --project="$PROJECT" --location="$REGION" --quiet
export JOB_URI JOB_SCHEDULE
