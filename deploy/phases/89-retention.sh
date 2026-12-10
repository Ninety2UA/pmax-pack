#!/usr/bin/env bash
# Human-run, value-bound retention after signed review and twin rehearsal.

RETENTION_RECORD_KEY="$(image_record_key "$IMAGE_REF")"
REHEARSAL_RECORD="${REHEARSAL_RECORD:-$ROOT/deployments/$PROJECT/rehearsal-evidence-$RETENTION_RECORD_KEY.json}"
RETENTION_RECORD="$ROOT/deployments/$PROJECT/retention-$RETENTION_RECORD_KEY.json"
RETENTION_EXPECTED="$(retention_expected)"
echo "phase 89: PMAX_RETENTION_CONFIRMED=$RETENTION_EXPECTED (echo this exact value)"

if [[ "$PLAN" -eq 0 ]]; then
  [[ -s "$REHEARSAL_RECORD" ]] || die "phase 89 requires the phase-88 rehearsal record"
  [[ "${PMAX_RETENTION_CONFIRMED:-}" == "$RETENTION_EXPECTED" ]] || \
    die "phase 89 requires PMAX_RETENTION_CONFIRMED=$RETENTION_EXPECTED"
  [[ "${REVIEW_RECORDED:-0}" == 1 ]] || die "phase 89 requires the signed review from phase 85"
  # The one copy of the rehearsal rules; pmax-pack retention --apply runs it again.
  uv run python - "$REHEARSAL_RECORD" "$IMAGE_REF" "$DATASET_VERIFY" "$RETENTION_EXPECTED" \
    "${ANCHOR_REHEARSAL_REQUIRED:-$UPGRADE}" <<'PY_RETENTION_REHEARSAL'
import sys

from pmax_pack.retention import check_rehearsal_record

path, digest, verify, confirmed, anchor = sys.argv[1:]
try:
    check_rehearsal_record(path, digest=digest, verify_dataset=verify,
                           confirmed=confirmed, anchor_required=anchor == "1")
except ValueError:
    raise SystemExit("phase 89 requires successful phase-88 rehearsal evidence for this digest and value") from None
PY_RETENTION_REHEARSAL
fi
assert_ladder_idle 89-retention
capture_retention_operator

# Execute as the operator: the ALTERs and this record are the operator's, never
# the runtime's. pmax-pack retention --apply checks the digest, the phase-88 and
# phase-85 records, the operator's user ADC, the Scheduler, the executions and
# the lease itself, then re-reads all options under its record lock before
# applying.
REVIEW_VALIDATION_RECORD="$ROOT/deployments/$PROJECT/signed-review-validation-$RETENTION_RECORD_KEY.json"
if [[ "$PLAN" -eq 1 ]]; then
  print_command env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= PMAX_CONFIG="$CONFIG_LOCAL" uv run pmax-pack retention
else
  RETENTION_PREVIEW="$(env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= PMAX_CONFIG="$CONFIG_LOCAL" uv run pmax-pack retention)" || \
    die "phase 89 retention preview or never-expire guard failed"
  printf '%s\n' "$RETENTION_PREVIEW"
  if [[ "$STORAGE" == incremental ]] && grep -q '^ALTER TABLE ' <<<"$RETENTION_PREVIEW"; then
    die "incremental retention must be all NULL after phase 68; re-run the reviewed clearing before phase 89"
  fi
fi
run_cmd env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= PMAX_CONFIG="$CONFIG_LOCAL" uv run pmax-pack retention \
  --apply --confirmed "$RETENTION_EXPECTED" --record "$RETENTION_RECORD" \
  --digest "$IMAGE_REF" --phase-88-record "$REHEARSAL_RECORD" \
  --review-record "$REVIEW_VALIDATION_RECORD" \
  --anchor-rehearsal-required "${ANCHOR_REHEARSAL_REQUIRED:-$UPGRADE}"
if [[ "$PLAN" -eq 0 ]]; then
  uv run python - "$RETENTION_RECORD" "$RETENTION_OPERATOR_ACCOUNT" \
    "$RETENTION_OPERATOR_IMPERSONATION" "${RETENTION_OPERATOR_ADC_VERIFIED:-false}" <<'PY_RETENTION_OPERATOR'
import json
from pathlib import Path
import sys

from pmax_pack.retention import _write_record

if sys.argv[4] != "true":
    raise SystemExit("phase 89 retention ADC operator identity was not verified")
path = Path(sys.argv[1])
record = json.loads(path.read_text())
identity = {
    "retention_operator_account": sys.argv[2],
    "retention_operator_impersonation": sys.argv[3],
    "retention_operator_adc_verified": True,
}
record.update(identity)
record["attempts"][-1].update(identity)
_write_record(path, record)
PY_RETENTION_OPERATOR
fi
echo "retention record: $RETENTION_RECORD (original inventory retained; attempts appended)"
echo "rollback SQL reads the original inventory:"
print_command env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= PMAX_CONFIG="$CONFIG_LOCAL" uv run pmax-pack retention --rollback "$RETENTION_RECORD"
export RETENTION_RECORD
