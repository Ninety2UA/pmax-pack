#!/usr/bin/env bash
# Resume only after evidence gates, then preserve the observation-log floor.

# shellcheck source=release-proof.sh
# shellcheck disable=SC1091
source "${BASH_SOURCE[0]%/*}/release-proof.sh"

[[ "${REVIEW_RECORDED:-0}" == 1 ]] || die "signed review was not recorded"
[[ "${ALERT_PROVEN:-0}" == 1 ]] || die "alert proof was not recorded"
if [[ "$PLAN" -eq 0 ]]; then
  validate_alert_proof
  # Phase 85 sets both from the operator's confirmation file, the prompt of
  # this phase sets them on a terminal; a launch never takes them from outside.
  [[ "${PMAX_ALERT_CONFIRMED:-0}" == 1 ]] || die "95-resume requires the operator's word that the failed-job email arrived"
  [[ "${PMAX_SKIPPED_ALERT_SILENT:-0}" == 1 ]] || die "95-resume requires the operator's word that no email came for the skipped execution"
  ALERT_CONFIRMED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  export ALERT_CONFIRMED_AT
fi

if [[ "$UPGRADE" -eq 1 && "${FIRST_DEPLOY_CONTINUATION:-0}" -eq 0 ]]; then
  read_observation_floor 95-resume
  if [[ "$PLAN" -eq 0 ]]; then
    RECORD_DIR="$ROOT/deployments/$PROJECT"
    [[ -f "$RECORD_DIR/observation-before.json" && ! -L "$RECORD_DIR/observation-before.json" ]] || \
      die "active observation reading is missing"
    printf '%s\n' "$OBSERVATION_AFTER" >"$RECORD_DIR/observation-after.json"
    OBSERVATION_GATE_RECORD="$RECORD_DIR/observation-gate-$(image_record_key "$IMAGE_REF").json"
    # The sha256 of the bytes written, which the resume mark and the
    # completion record bind.
    OBSERVATION_GATE_SHA256="$(uv run python - "$OBSERVATION_PASS1_RECORD" \
      "$RECORD_DIR/observation-after.json" "$OBSERVATION_GATE_RECORD" "$IMAGE_REF" \
      "$RECORD_DIR/observation-before.json" <<'PY'
from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

before_path, after_path, record_path = map(Path, sys.argv[1:4])
before = json.loads(before_path.read_text(encoding="utf-8"))[0]
after = json.loads(after_path.read_text(encoding="utf-8"))[0]
active_path = Path(sys.argv[5])
active = json.loads(active_path.read_text(encoding="utf-8"))[0]
record = {"image_digest": sys.argv[4], "baseline_path": str(before_path),
          "active_path": str(active_path), "before": before, "active": active,
          "after": after, "no_regression": True}
data = (json.dumps(record, indent=2, sort_keys=True) + "\n").encode("utf-8")
record_path.write_bytes(data)
record_path.chmod(0o600)
print(hashlib.sha256(data).hexdigest())
PY
)" || die "the observation gate was not written"
    export OBSERVATION_GATE_RECORD OBSERVATION_GATE_SHA256
  fi
fi

# Retries: the retry count is the only limit (duration 0s), the
# run endpoint answers as soon as the execution exists (60s deadline), and backoff
# of 15, 30 and 60 seconds keeps every retry inside the running lease, so a
# duplicate trigger is skipped by the lease. The wait starts at the minimum
# backoff and doubles up to max-doublings times, capped at the maximum backoff:
# 15, 30, then 60. Every retry value is stated here, so the job's earlier
# settings play no part. Phase 60 left the job paused with no retries; they are
# set here, once the state check has read both alert policies back enabled, the
# ladder is idle and the release proof has passed, and the job is resumed only
# after that update succeeded.
SCHEDULER_RETRY_FLAGS=(--attempt-deadline=60s --max-retry-attempts=3
  --min-backoff=15s --max-backoff=60s --max-doublings=5 --max-retry-duration=0s)
# No Scheduler write before the ladder is idle (Scheduler paused, no live or
# verify lease, every execution complete) and, on an upgrade, the release proof
# has passed. The re-check reads the publication and the ledger since T; from
# here to the resume nothing holds the live lease, so nobody starts a run by
# hand in between. The launch's state check and the retention preview come
# before it. Then the ladder continuation of this launch and the alert
# proof and observation gate the resume mark will name are checked, so a
# launch without them leaves the Scheduler as phase 60 left it.
assert_ladder_idle 95-resume
assert_launch_state 95-resume
read_retention_preview 95-resume
if [[ "$PLAN" -eq 1 ]]; then
  echo "PLAN  95-resume refuses when that preview lists a change"
elif grep -q '^ALTER TABLE ' <<<"$RETENTION_PREVIEW"; then
  printf '%s\n' "$RETENTION_PREVIEW"
  die "95-resume stopped: the retention is not as phase 89 left it; the Scheduler stays paused"
fi
release_proof_before_resume
check_ladder_resume
run_cmd gcloud scheduler jobs update http pmax-pack-daily \
  --project="$PROJECT" --location="$REGION" "${SCHEDULER_RETRY_FLAGS[@]}" --quiet
mark_ladder_resume
run_cmd gcloud scheduler jobs resume pmax-pack-daily \
  --project="$PROJECT" --location="$REGION" --quiet
if [[ "$PLAN" -eq 1 ]]; then
  # The completion record (deploy.sh, record_resume_completion) keeps this
  # generation as the next anchor candidate and prints the exact lines; the
  # ladder never writes rollback-anchor.txt itself.
  echo "PLAN  print the next rollback-anchor.txt lines: anchor_digest=$IMAGE_REF and anchor_source_commit=<generation source commit>"
fi
