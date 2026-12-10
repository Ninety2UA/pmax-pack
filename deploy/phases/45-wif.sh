#!/usr/bin/env bash
# The project-wide BigQuery daily query quota and its alert.
# The trusted CI workflow was retired in v2.0.1, so this
# phase no longer creates or updates its workload identity pool, provider,
# principal-set binding or CI scratch grants. Those live resources stay until
# the owner removes them (deploy/iam.md, "Remove the unused WIF pool"). The
# phase keeps its id so the operator's PMAX_CONFIRMED_PHASES list is unchanged.

# Measured value required at execution; plan mode may print a placeholder.
# The quota metric counts MiB (the 200 TiB project default lists as 209715200),
# so the operator value is MiB, named as such. 50 GB/day = 51200.
CI_DAILY_QUOTA="${PMAX_CI_DAILY_QUERY_QUOTA_MIB:-<set-PMAX_CI_DAILY_QUERY_QUOTA_MIB>}"
if [[ "$PLAN" -eq 0 ]]; then
  [[ "$CI_DAILY_QUOTA" =~ ^[0-9]+$ && "$CI_DAILY_QUOTA" -le 10485760 ]] \
    || die "PMAX_CI_DAILY_QUERY_QUOTA_MIB must be the measured MiB-per-day value (no guessed default)"
fi

# Per-user daily cap applied project-wide: Google refuses a quota override
# for one specific principal on this metric (COMMON_QUOTA_UNSUPPORTED_DIMENSION,
# live 2026-08-27), so the fence covers every identity.
# The override is written only when the live value differs. A failed or
# unreadable read writes it, as before; it never counts as "unchanged".
QUOTA_CURRENT=""
if [[ "$PLAN" -eq 1 ]]; then
  print_command gcloud alpha services quota list \
    --consumer="projects/$PROJECT_NUMBER" --service=bigquery.googleapis.com \
    --format=json --quiet
elif QUOTA_LIST="$(gcloud alpha services quota list \
  --consumer="projects/$PROJECT_NUMBER" --service=bigquery.googleapis.com \
  --format=json --quiet 2>/dev/null)"; then
  QUOTA_CURRENT="$(uv run python -c '
import json, sys
values = []
for metric in json.load(sys.stdin):
    if metric.get("metric") != "bigquery.googleapis.com/quota/query/usage":
        continue
    for limit in metric.get("consumerQuotaLimits") or []:
        if limit.get("unit") != "1/d/{project}/{user}":
            continue
        for bucket in limit.get("quotaBuckets") or []:
            if not bucket.get("dimensions"):
                values.append(str((bucket.get("consumerOverride") or {}).get("overrideValue", "")))
print(values[0] if len(values) == 1 else "")
' <<<"$QUOTA_LIST" 2>/dev/null)" || QUOTA_CURRENT=""
fi
if [[ "$PLAN" -eq 0 && -n "$QUOTA_CURRENT" && "$QUOTA_CURRENT" == "$CI_DAILY_QUOTA" ]]; then
  echo "BigQuery daily query quota override already $CI_DAILY_QUOTA MiB; not written"
else
  run_cmd gcloud alpha services quota update \
    --consumer="projects/$PROJECT_NUMBER" --service=bigquery.googleapis.com \
    --metric=bigquery.googleapis.com/quota/query/usage \
    --unit="1/d/{project}/{user}" \
    --value="$CI_DAILY_QUOTA" --force --quiet
fi

NOTIFICATION_CHANNEL="${PMAX_NOTIFICATION_CHANNEL:-NOTIFICATION_CHANNEL_REQUIRED}"
if [[ "$PLAN" -eq 0 ]]; then
  [[ "$NOTIFICATION_CHANNEL" != NOTIFICATION_CHANNEL_REQUIRED ]] || \
    die "PMAX_NOTIFICATION_CHANNEL is required for the BigQuery quota alert"
fi
# The policy watches the project-wide quota (no CI filter), which also
# covers the runtime, Looker and operator users, so it is named for the quota.
# The policy that carried the old CI name is renamed in place, never duplicated.
QUOTA_ALERT_DISPLAY_NAME="pMax pack BigQuery daily query quota exhausted"
QUOTA_ALERT_OLD_DISPLAY_NAME="pMax pack CI BigQuery quota exhausted"
QUOTA_ALERT="$WORK_DIR/ci-quota-alert.json"
uv run python - "$QUOTA_ALERT" "$NOTIFICATION_CHANNEL" "$QUOTA_ALERT_DISPLAY_NAME" <<'PY'
from __future__ import annotations

import json
import sys
from pathlib import Path

destination, channel, display_name = sys.argv[1:]
policy = {
    "displayName": display_name,
    "documentation": {
        "content": "A user of this project (runtime, Looker or an operator) exhausted the "
                   "project-wide per-user BigQuery daily query quota.",
        "mimeType": "text/markdown",
    },
    "combiner": "OR",
    "enabled": True,
    "notificationChannels": [channel],
    "conditions": [{
        "displayName": "BigQuery quota exceeded",
        "conditionThreshold": {
            "filter": 'resource.type="consumer_quota" AND resource.label."service"="bigquery.googleapis.com" AND metric.type="serviceruntime.googleapis.com/quota/exceeded" AND metric.label."quota_metric"="bigquery.googleapis.com/quota/query/usage"',
            "comparison": "COMPARISON_GT",
            "thresholdValue": 0,
            "duration": "0s",
            # quota/exceeded is a BOOL gauge: count the true samples per window.
            "aggregations": [{
                "alignmentPeriod": "300s",
                "perSeriesAligner": "ALIGN_COUNT_TRUE",
            }],
        },
    }],
    # Close an open alert 30 minutes after data stops, so a later exhaustion opens
    # a new alert and notifies again. The trigger is unchanged.
    "alertStrategy": {"autoClose": "1800s"},
}
Path(destination).write_text(json.dumps(policy, indent=2) + "\n", encoding="utf-8")
PY
upsert_alert_policy run_cmd "$QUOTA_ALERT_DISPLAY_NAME" "$QUOTA_ALERT" "$QUOTA_ALERT_OLD_DISPLAY_NAME"

export CI_DAILY_QUOTA
