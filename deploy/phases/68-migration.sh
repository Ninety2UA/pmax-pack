#!/usr/bin/env bash
# Human-reviewed schema transition, expiration clearing, then live-schema dry run.

MIGRATION_RECORD_KEY="$(image_record_key "$IMAGE_REF")"
MIGRATION_RECORD="$ROOT/deployments/$PROJECT/migration-$MIGRATION_RECORD_KEY.json"
export MIGRATION_RECORD

if [[ "$PLAN" -eq 0 && "${LADDER_ORIGIN_UPGRADE:-$UPGRADE}" -eq 0 ]]; then
  echo "first deploy: phase 68 has no existing schema to migrate; phase 70 creates it"
  return 0
fi
assert_ladder_idle 68-migration 1
echo "phase 68: PMAX_MIGRATION_REVIEWED=1 covers schema migration and phase 89 retention"
if [[ "$STORAGE" == incremental ]]; then
  echo "phase 68 incremental clearing: PMAX_RETENTION_CONFIRMED=never"
  if [[ "$PLAN" -eq 0 ]]; then
    [[ "${PMAX_RETENTION_CONFIRMED:-}" == never ]] || \
      die "phase 68 incremental clearing requires PMAX_RETENTION_CONFIRMED=never"
  fi
fi
capture_retention_operator
[[ "$PLAN" -eq 0 ]] || echo "PLAN  phase 68 is a printed no-op; no schema or retention changes execute"

LADDER68_QUERY=(bq --headless=true --project_id="$PROJECT" --location="$BIGQUERY_LOCATION" query
  --use_legacy_sql=false --maximum_bytes_billed=10737418240
  --label=app:pmax --label="env:${PMAX_ENV:-prod}"
  --label="run_id:ladder-68-$RUN_DAY" --label=stage:ladder-68)

# Fixed migration inventory. Never infer retired names from the manifest or disk.
# Every statement is idempotent, so the inventory runs as one script job.
LADDER68_SCRIPT=""
for view in v_asset_performance v_campaign_truth v_cohort_asset \
  v_cohort_asset_group v_cohort_campaign v_performance_asset \
  v_performance_asset_group v_performance_campaign; do
  LADDER68_SCRIPT+="DROP VIEW IF EXISTS \`$PROJECT.$DATASET_MARTS.$view\`;"$'\n'
done
for table in int_lag_prefix_campaign int_lag_prefix_asset_group \
  int_observation_cells mart_cohort_campaign mart_cohort_asset_group mart_cohort_asset; do
  LADDER68_SCRIPT+="ALTER TABLE \`$PROJECT.$DATASET_MARTS.$table\` ADD COLUMN IF NOT EXISTS cohort_counting STRING;"$'\n'
done
# v2.2.0 columns. The writers insert positionally, so the live tables need them
# before the dry run below; a v2.1.0 rollback drops them first
# (docs/migrations/v2.2.0.md, Rollback).
LADDER68_SCRIPT+="ALTER TABLE \`$PROJECT.$DATASET_MARTS.int_entities_conversion_action\` ADD COLUMN IF NOT EXISTS primary_for_goal BOOL;"$'\n'
LADDER68_SCRIPT+="ALTER TABLE \`$PROJECT.$DATASET_MARTS.int_lookback_windows\` ADD COLUMN IF NOT EXISTS window_source STRING;"$'\n'
LADDER68_SCRIPT+="ALTER TABLE \`$PROJECT.$DATASET_RAW.entities_conversion_action\` ADD COLUMN IF NOT EXISTS primary_for_goal BOOL;"$'\n'
# The eight v2.1.0 click-day staging tables and the two date-partitioned marts
# mart_asset_performance and mart_campaign_truth left the manifest in v2.2.0.
# The v2.1.0 window-mode retention gave all ten the window-plus-one partition
# expiration. Retention expects NULL for any live table outside the manifest
# and its never-expire guard refuses to change one, so a leftover option would
# stop phase 89. Clearing it deletes nothing; v2.1.0 refills all ten across
# window_days on each run. The tables stay for a rollback and are removed after
# its window (checklist).
for table in stg_volume_campaign stg_volume_asset_group stg_volume_asset \
  stg_conv_campaign stg_conv_asset_group stg_conv_asset \
  stg_lag_campaign stg_lag_asset_group \
  mart_asset_performance mart_campaign_truth; do
  LADDER68_SCRIPT+="ALTER TABLE IF EXISTS \`$PROJECT.$DATASET_MARTS.$table\` SET OPTIONS (partition_expiration_days = NULL);"$'\n'
done
run_cmd "${LADDER68_QUERY[@]}" "$LADDER68_SCRIPT"

migration_manifest_sql() {
  uv run python - "$CONFIG_LOCAL" "$RUN_DAY" "$PLAN" "$1" "$ROOT" <<'PY_MIGRATION_SQL'
from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
import shlex
import subprocess
import sys

import pmax_pack
from pmax_pack.config import load_config
from pmax_pack.labels import job_labels
from pmax_pack.runner import load_manifest, render, toposort

sys.path.insert(0, str(Path(sys.argv[5]) / "deploy" / "lib"))
from manifest_dry_run import manifest_items, validate as validate_items  # noqa: E402

config = load_config(sys.argv[1])
day = date.fromisoformat(sys.argv[2])
plan, operation = sys.argv[3] == "1", sys.argv[4]
manifest = load_manifest(Path(pmax_pack.__file__).parent / "manifest.yaml")
ctx = SimpleNamespace(as_of=day, window_start=day - timedelta(days=config.reporting_window_days),
                      run_id="migration-dry-run")


def submit(sql: str, name: str, cap: int) -> None:
    """Expose the exact capped leaf in plans and fail on any execution error."""
    command = ["bq", "--headless=true", f"--project_id={config.deployment.project}",
               f"--location={config.deployment.bigquery_location}", "query", "--use_legacy_sql=false", f"--maximum_bytes_billed={cap}",
               "--label=app:pmax", f"--label=env:{config.env}",
               f"--label=run_id:ladder-68-{day.isoformat()}", "--label=stage:ladder-68", sql]
    print(f"{'PLAN' if plan else 'EXECUTE'}  {name}", flush=True)
    if plan:
        print("PLAN  " + shlex.join(command), flush=True)
    else:
        subprocess.run(command, check=True)


if operation == "schema":
    reporting = [step for step in manifest.steps
                 if step.target_dataset == "reporting" and step.kind == "ddl"]
    if len(reporting) != 8:
        raise SystemExit("migration requires exactly eight reporting DDL steps")
    for step in reporting:
        submit(render(step, config, ctx), step.name,
               step.maximum_bytes_billed or 10737418240)
else:
    # The per-statement dry run lives in deploy/lib/manifest_dry_run.py,
    # shared with the operator's hand-run twin dry run.
    items = manifest_items(manifest, config, ctx, render, toposort)
    labels = job_labels(f"ladder-68-{day.isoformat()}", config.env, "ladder-68")
    # MIGRATION_DRY_CLIENT: the deploy harness replaces bigquery.Client with a fake.
    validate_items(items, config=config, day=day, labels=labels, plan=plan,
                   run_id="migration-dry-run")
PY_MIGRATION_SQL
}

migration_manifest_sql schema
if [[ "$STORAGE" == incremental ]]; then
  # pmax-pack retention derives the click-day list, refuses protected
  # tables/defaults and writes the original options before ALTER.
  # Phase 68 precedes the phase-88 rehearsal; its reviewed migration record,
  # bound to this digest here after the PMAX_MIGRATION_REVIEWED check, is the
  # provenance of this clearing, and the clearing mode can only clear.
  if [[ "$PLAN" -eq 0 ]]; then
    uv run python - "$MIGRATION_RECORD" "$IMAGE_REF" <<'PY_MIGRATION_REVIEWED'
import sys

from pmax_pack.retention import seed_clearing_record

try:
    seed_clearing_record(sys.argv[1], sys.argv[2])
except ValueError as exc:
    raise SystemExit(f"phase 68 migration record: {exc}") from None
PY_MIGRATION_REVIEWED
  fi
  run_cmd env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= PMAX_CONFIG="$CONFIG_LOCAL" uv run pmax-pack retention
  run_cmd env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= PMAX_CONFIG="$CONFIG_LOCAL" uv run pmax-pack retention \
    --apply --confirmed never --record "$MIGRATION_RECORD" --digest "$IMAGE_REF" \
    --clearing-migration-record "$MIGRATION_RECORD"
fi
migration_manifest_sql dry
run_cmd env PMAX_CONFIG="$CONFIG_LOCAL" uv run pmax-pack rebuild \
  --as-of "$RUN_DAY" --target-dataset "$DATASET_MARTS" --dry-run

if [[ "$PLAN" -eq 0 ]]; then
  uv run python - "$MIGRATION_RECORD" "$IMAGE_REF" "$STORAGE" "$CONFIG_URI" \
    "${CONFIG_GENERATION:-}" "$RETENTION_OPERATOR_ACCOUNT" \
    "$RETENTION_OPERATOR_IMPERSONATION" "$RETENTION_OPERATOR_ADC_VERIFIED" <<'PY_MIGRATION_RECORD'
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

from pmax_pack.retention import _write_record

verified = sys.argv[8] == "true"
if not verified:
    raise SystemExit("migration evidence requires verified user ADC")
path = Path(sys.argv[1])
record = json.loads(path.read_text()) if path.exists() else {
    "digest": sys.argv[2], "target_dataset": None,
    "original_inventory": [], "attempts": [],
}
if record.get("digest") != sys.argv[2]:
    raise SystemExit("migration evidence digest mismatch")
record["retention_operator_account"] = sys.argv[6]
record["retention_operator_impersonation"] = sys.argv[7]
record["retention_operator_adc_verified"] = verified
record.setdefault("schema_attempts", []).append({
    "timestamp": datetime.now(timezone.utc).isoformat(),
    "storage": sys.argv[3], "config_uri": sys.argv[4],
    "config_generation": sys.argv[5], "schema_migrated": True,
    "live_schema_dry_run_passed": True,
    "retention_operator_account": sys.argv[6],
    "retention_operator_impersonation": sys.argv[7],
    "retention_operator_adc_verified": verified,
})
path.parent.mkdir(parents=True, exist_ok=True)
_write_record(path, record)
PY_MIGRATION_RECORD
fi
