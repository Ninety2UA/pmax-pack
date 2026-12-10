#!/usr/bin/env bash
# Resume only after evidence gates, then preserve the observation-log floor.

[[ "${REVIEW_RECORDED:-0}" == 1 ]] || die "signed review was not recorded"
[[ "${ALERT_PROVEN:-0}" == 1 ]] || die "alert proof was not recorded"
if [[ "$PLAN" -eq 0 ]]; then
  validate_alert_proof
  [[ "${PMAX_ALERT_CONFIRMED:-0}" == 1 ]] || die "95-resume requires PMAX_ALERT_CONFIRMED=1 after alert-proof and the failed-job email"
  [[ "${PMAX_SKIPPED_ALERT_SILENT:-0}" == 1 ]] || die "95-resume requires PMAX_SKIPPED_ALERT_SILENT=1 after alert-proof and pass-1 SKIPPED silence"
  ALERT_CONFIRMED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  export ALERT_CONFIRMED_AT
fi

if [[ "$UPGRADE" -eq 1 && "${FIRST_DEPLOY_CONTINUATION:-0}" -eq 0 ]]; then
  if [[ "$PLAN" -eq 1 ]]; then
    print_command bq --headless=true --project_id="$PROJECT" --location="$BIGQUERY_LOCATION" --format=json query \
      --use_legacy_sql=false "$OBSERVATION_SQL"
  else
    RECORD_DIR="$ROOT/deployments/$PROJECT"
    [[ -n "${OBSERVATION_PASS1_RECORD:-}" && -f "$OBSERVATION_PASS1_RECORD" && ! -L "$OBSERVATION_PASS1_RECORD" ]] || \
      die "first-pass observation baseline is missing"
    [[ -f "$RECORD_DIR/observation-before.json" && ! -L "$RECORD_DIR/observation-before.json" ]] || \
      die "active observation reading is missing"
    OBSERVATION_AFTER="$(bq --headless=true --project_id="$PROJECT" --location="$BIGQUERY_LOCATION" --format=json query \
      --use_legacy_sql=false "$OBSERVATION_SQL")"
    printf '%s\n' "$OBSERVATION_AFTER" >"$RECORD_DIR/observation-after.json"
    OBSERVATION_GATE_RECORD="$RECORD_DIR/observation-gate-$(image_record_key "$IMAGE_REF").json"
    uv run python - "$OBSERVATION_PASS1_RECORD" \
      "$RECORD_DIR/observation-after.json" "$OBSERVATION_GATE_RECORD" "$IMAGE_REF" \
      "$RECORD_DIR/observation-before.json" <<'PY'
from __future__ import annotations

import json
import sys
from pathlib import Path

before_path, after_path, record_path = map(Path, sys.argv[1:4])
before = json.loads(before_path.read_text(encoding="utf-8"))[0]
after = json.loads(after_path.read_text(encoding="utf-8"))[0]
active_path = Path(sys.argv[5])
active = json.loads(active_path.read_text(encoding="utf-8"))[0]
for key in ("row_count", "observed_days"):
    if int(after[key]) < int(before[key]):
        raise SystemExit(f"observation log regressed: {key}")
if str(after.get("latest_observed_day") or "") < str(before.get("latest_observed_day") or ""):
    raise SystemExit("observation log regressed: latest_observed_day")
record = {"image_digest": sys.argv[4], "baseline_path": str(before_path),
          "active_path": str(active_path), "before": before, "active": active,
          "after": after, "no_regression": True}
record_path.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")
record_path.chmod(0o600)
PY
    export OBSERVATION_GATE_RECORD
  fi
fi

# Retries: the retry count is the only limit (duration 0s), the
# run endpoint answers as soon as the execution exists (60s deadline), and backoff
# of 15, 30 and 60 seconds keeps every retry inside the running lease, so a
# duplicate trigger is skipped by the lease. Phase 60 left the job paused with
# no retries; they are set here, once the missed-night policy of phase 90 is
# read back enabled, and the job is resumed only after that update succeeded.
SCHEDULER_RETRY_FLAGS=(--attempt-deadline=60s --max-retry-attempts=3
  --min-backoff=15s --max-backoff=60s --max-retry-duration=0s)
capture_cmd MISSED_RUN_POLICY gcloud monitoring policies list \
  --project="$PROJECT" --filter="displayName='pMax pack missed daily run'" \
  --limit=1 --format="value(name,enabled)" --quiet
if [[ "$PLAN" -eq 0 ]]; then
  # gcloud prints the name, a tab and True or False. The API leaves enabled
  # unset on some reads and says a reader must not assume a state then, so
  # anything but True refuses. Phase 90 writes the policy enabled, but a pass
  # that reuses this generation's alert-proof leaves the policy as it is.
  MISSED_RUN_POLICY_NAME="${MISSED_RUN_POLICY%%$'\t'*}"
  MISSED_RUN_POLICY_ENABLED=""
  [[ "$MISSED_RUN_POLICY" != *$'\t'* ]] || MISSED_RUN_POLICY_ENABLED="${MISSED_RUN_POLICY#*$'\t'}"
  [[ -n "$MISSED_RUN_POLICY_NAME" ]] || \
    die "95-resume requires the missed-night alert policy of phase 90 before the Scheduler gets its retries"
  [[ "$MISSED_RUN_POLICY_ENABLED" == True ]] || \
    die "95-resume requires the missed-night alert policy 'pMax pack missed daily run' ($MISSED_RUN_POLICY_NAME) of phase 90 to be enabled before the Scheduler gets its retries; it reads enabled=${MISSED_RUN_POLICY_ENABLED:-unset}. Phase 90 writes it enabled on a pass that makes new alert-proof and leaves it as it is when it reuses this generation's proof, so enable it with: gcloud monitoring policies update $MISSED_RUN_POLICY_NAME --project=$PROJECT --enabled --quiet, then re-enter 95-resume"
fi
run_cmd gcloud scheduler jobs update http pmax-pack-daily \
  --project="$PROJECT" --location="$REGION" "${SCHEDULER_RETRY_FLAGS[@]}" --quiet
run_cmd gcloud scheduler jobs resume pmax-pack-daily \
  --project="$PROJECT" --location="$REGION" --quiet
if [[ "$PLAN" -eq 1 ]]; then
  # The completion record (deploy.sh, record_resume_completion) keeps this
  # generation as the next anchor candidate and prints the exact lines; the
  # ladder never writes rollback-anchor.txt itself.
  echo "PLAN  print the next rollback-anchor.txt lines: anchor_digest=$IMAGE_REF and anchor_source_commit=<generation source commit>"
fi
