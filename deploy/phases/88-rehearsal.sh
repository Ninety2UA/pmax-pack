#!/usr/bin/env bash
# Prove the runtime, retention map, rollback, and reader boundary on twins.

# shellcheck source=looker-probes.sh
# shellcheck disable=SC1091
source "${BASH_SOURCE[0]%/*}/looker-probes.sh"
# shellcheck source=release-proof.sh
# shellcheck disable=SC1091
source "${BASH_SOURCE[0]%/*}/release-proof.sh"

REHEARSAL_KEY="$(image_record_key "$IMAGE_REF")"
REHEARSAL_RECORD="$ROOT/deployments/$PROJECT/rehearsal-evidence-$REHEARSAL_KEY.json"
TWIN_RETENTION_RECORD="$ROOT/deployments/$PROJECT/rehearsal-retention-$REHEARSAL_KEY.json"
DEPLOY_LIB="$PHASE_ROOT/../lib"
# The anchor is the release that was live before the upgrade (rollback-anchor.txt);
# it runs from a clean checkout at its commit with the config live with it.
ANCHOR_CHECKOUT="${PMAX_ANCHOR_CHECKOUT:-<anchor-product-root>}"
ANCHOR_CONFIG="${PMAX_ANCHOR_CONFIG:-$CONFIG_LOCAL}"
RETENTION_VALUE="$(retention_expected)"
export REHEARSAL_RECORD
ANCHOR_APPLICABLE="${ANCHOR_REHEARSAL_REQUIRED:-$UPGRADE}"
# The candidate reporting days the anchor's rebuild leaves uncovered, and the
# rule that gave them (deploy/lib/anchor_config.py); none without an anchor.
ANCHOR_WINDOW_UNCOVERED='{"days": null, "source": null}'

if [[ "$PLAN" -eq 0 ]]; then
  [[ "${REVIEW_RECORDED:-0}" == 1 ]] || die "phase 88 requires the signed review"
  [[ "${PMAX_RETENTION_CONFIRMED:-}" == "$RETENTION_VALUE" ]] || \
    die "phase 88 requires PMAX_RETENTION_CONFIRMED=$RETENTION_VALUE"
fi

if [[ "$ANCHOR_APPLICABLE" -eq 1 ]]; then
  # Commit named, checkout clean, digest equal to the pre-upgrade image.
  verify_anchor_checkout
fi
capture_retention_operator

if [[ "$PLAN" -eq 0 && "$ANCHOR_APPLICABLE" -eq 1 ]]; then
  [[ -f "$ANCHOR_CHECKOUT/src/pmax_pack/manifest.yaml" && \
     -f "$ANCHOR_CHECKOUT/src/pmax_pack/cli.py" && \
     -f "$ANCHOR_CHECKOUT/pyproject.toml" ]] || \
    die "PMAX_ANCHOR_CHECKOUT must name the anchor product root"
  [[ -f "$ANCHOR_CONFIG" ]] || \
    die "PMAX_ANCHOR_CONFIG must name the config live with the anchor"
  ANCHOR_WINDOW_UNCOVERED="$(uv run python "$DEPLOY_LIB/anchor_config.py" "$CONFIG_LOCAL" \
    "$ANCHOR_CONFIG" "$ANCHOR_CHECKOUT" "$RUN_DAY" "$REPORTING_WINDOW_DAYS")" || \
    die "anchor config does not fit this deployment"
  # Absolute paths: the anchor's commands then name the same checkout and
  # config whatever the working directory (uv run --project does not change it).
  ANCHOR_CHECKOUT="$(uv run python -c 'from pathlib import Path; import sys; print(Path(sys.argv[1]).resolve())' "$ANCHOR_CHECKOUT")"
  ANCHOR_CONFIG="$(uv run python -c 'from pathlib import Path; import sys; print(Path(sys.argv[1]).resolve())' "$ANCHOR_CONFIG")"
fi

# The rehearsal executions start only on an idle ladder. A busy ladder
# refuses before the earlier evidence is touched.
assert_ladder_idle 88-rehearsal

if [[ "$PLAN" -eq 0 ]]; then
  mkdir -p "${REHEARSAL_RECORD%/*}"
  # Invalidate any earlier success before starting a new attempt.
  uv run python - "$REHEARSAL_RECORD" "$IMAGE_REF" "$ANCHOR_WINDOW_UNCOVERED" <<'PY'
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

path = Path(sys.argv[1])
uncovered = json.loads(sys.argv[3])
record = {
    "image_digest": sys.argv[2],
    "rehearsal_passed": False,
    "release_proof_passed": False,
    "option_map_asserted": False,
    "never_expire_asserted": False,
    "anchor_window_uncovered_days": uncovered["days"],
    "anchor_window_uncovered_days_source": uncovered["source"],
    "started_at": datetime.now(timezone.utc).isoformat(),
}
temporary = path.with_suffix(".tmp")
temporary.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
temporary.replace(path)
PY
fi

REHEARSAL_RUN_ID="$(uv run python - "$RUN_DAY" "$REHEARSAL_KEY" <<'PY'
import sys
from pmax_pack.labels import label_value
print(label_value("ladder-88-" + "-".join(sys.argv[1:])))
PY
)"
# On-demand BigQuery bills at least 10 MiB for every table a statement reads,
# an INFORMATION_SCHEMA view included, and refuses a job whose minimum is above
# its --maximum_bytes_billed before it runs. The checks below read at most two
# tables, so 100 MiB leaves room; the refill check reads nineteen tables
# (raw among them) and the refill statements carry the anchor's own caps.
# scripts/lint_plan_commands.py holds every printed cap to that floor.
REHEARSAL_CHECK_CAP=104857600
REHEARSAL_SCAN_CAP=10737418240
BQ_REHEARSAL=(env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= bq
  --headless=true --project_id="$PROJECT" --location="$BIGQUERY_LOCATION" --format=json query
  --use_legacy_sql=false --maximum_bytes_billed="$REHEARSAL_CHECK_CAP" --label=app:pmax
  --label=env:"$PMAX_ENV" --label=run_id:"$REHEARSAL_RUN_ID" --label=stage:ladder-88)
# The same call with another cap (the refill check, the anchor's refill statements).
bq_rehearsal_capped() {
  local cap="$1"
  shift
  "${BQ_REHEARSAL[@]/--maximum_bytes_billed=$REHEARSAL_CHECK_CAP/--maximum_bytes_billed=$cap}" "$@"
}

# Clear only these six scratch tables before the candidate rebuild, so a
# schema an earlier generation left cannot meet the candidate's inserts.
COHORT_TABLES=(int_lag_prefix_campaign int_lag_prefix_asset_group int_observation_cells
  mart_cohort_campaign mart_cohort_asset_group mart_cohort_asset)
BT=$'\x60'
DROP_TWIN_COHORT_SQL=""
for table in "${COHORT_TABLES[@]}"; do
  DROP_TWIN_COHORT_SQL+="DROP TABLE IF EXISTS ${BT}$PROJECT.$DATASET_VERIFY.$table${BT};"$'\n'
done
# What the upgrade added and retired comes from deploy/lib/rollback_release.py.
# The restore form adds the candidate's new columns to twin tables an earlier
# rehearsal left behind and drops every retired table (the candidate writes
# none of them, and a leftover keeps an option the twin option map refuses);
# the drop form removes the added columns before the anchor's positional INSERTs.
TWIN_RESTORE_SQL="$(uv run python "$DEPLOY_LIB/rollback_release.py" twin-sql \
  --project "$PROJECT" --twin "$DATASET_VERIFY" --action restore)" || die "could not render the twin restore"
TWIN_DROP_SQL="$(uv run python "$DEPLOY_LIB/rollback_release.py" twin-sql \
  --project "$PROJECT" --twin "$DATASET_VERIFY" --action drop)" || die "could not render the twin column drops"
TWIN_RESTORE_CHECK_SQL="$(uv run python "$DEPLOY_LIB/rollback_release.py" twin-sql \
  --project "$PROJECT" --twin "$DATASET_VERIFY" --action check)" || die "could not render the twin restore check"
TWIN_RESTORED_COLUMNS="$(uv run python "$DEPLOY_LIB/rollback_release.py" added-column-count)" || \
  die "could not count the twin's added columns"
# The tables a rollback from this release to its anchor has to refill. The
# command prints them as one JSON array on one line ([] for none). The answer
# counts only after exit 0 and only in exactly that form, each name a refill
# table's and none twice; anything else, a second line or a blank first line
# included, ends the phase before the first twin write. The list read here is
# handed to every later step that reads the declaration (--declared), and each
# refuses it unless it is the declared list, so the list checked is the list
# used.
ANCHOR_REFILL_TABLE_LIST="$(uv run python "$DEPLOY_LIB/rollback_release.py" refill-tables)" || \
  die "could not read the refill tables this release declares"
REFILL_NAME='"stg_entities_[abcdefghijklmnopqrstuvwxyz_]+"'
[[ "$ANCHOR_REFILL_TABLE_LIST" =~ ^\[($REFILL_NAME(,\ $REFILL_NAME)*)?\]$ ]] || \
  die "the declared refill tables are not one JSON array of refill table names"
ANCHOR_REFILL_TABLES=()
REFILL_WORDS="${ANCHOR_REFILL_TABLE_LIST#[}"
REFILL_WORDS="${REFILL_WORDS%]}"
REFILL_WORDS="${REFILL_WORDS//\"/}"
for table in ${REFILL_WORDS//,/ }; do
  for seen in ${ANCHOR_REFILL_TABLES[@]+"${ANCHOR_REFILL_TABLES[@]}"}; do
    [[ "$seen" != "$table" ]] || die "the declared refill tables name $table twice"
  done
  ANCHOR_REFILL_TABLES+=("$table")
done
# Every stg_entities_* history table the anchor builds and the candidate no
# longer does must be declared, also when none is: a table left out would stay
# unfilled after a rollback.
ANCHOR_HISTORY_CHECK=(env -u PYTHONPATH PYTHONPYCACHEPREFIX="$WORK_DIR/rehearsal-anchor-pycache"
  uv run python "$DEPLOY_LIB/entity_staging_refill.py" --checkout "$ANCHOR_CHECKOUT" --check-history
  --declared "$ANCHOR_REFILL_TABLE_LIST")
if [[ "$ANCHOR_APPLICABLE" -eq 1 ]]; then
  if [[ "$PLAN" -eq 1 ]]; then
    print_command "${ANCHOR_HISTORY_CHECK[@]}"
  else
    "${ANCHOR_HISTORY_CHECK[@]}" || \
      die "the anchor builds history this release does not declare for refill"
  fi
fi
reset_twin_cohort_tables() {
  local before="$1"
  run_cmd "${BQ_REHEARSAL[@]}" "$DROP_TWIN_COHORT_SQL"
  if [[ "$PLAN" -eq 0 ]]; then
    uv run python - "$REHEARSAL_RECORD" "$before" "$PROJECT.$DATASET_VERIFY" "${COHORT_TABLES[@]}" <<'PY_DROP'
import json
from datetime import datetime, timezone
from pathlib import Path
import sys

path = Path(sys.argv[1])
record = json.loads(path.read_text(encoding="utf-8"))
record.setdefault("cohort_table_drops", []).append({
    "before": sys.argv[2],
    "tables": [f"{sys.argv[3]}.{name}" for name in sys.argv[4:]],
    "completed_at": datetime.now(timezone.utc).isoformat(),
})
temporary = path.with_suffix(".tmp")
temporary.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
temporary.replace(path)
PY_DROP
  fi
}

# Tags of this attempt in the run ids of the two executions below, so every
# run this launch starts can be told from one it did not start.
if [[ "$PLAN" -eq 1 ]]; then
  DRY_RUN_TAG=d88-plan-attempt
  CANDIDATE_RUN_TAG=c88-plan-attempt
else
  RUN_TAGS="$(uv run python -c 'import secrets; print("d88-" + secrets.token_hex(8), "c88-" + secrets.token_hex(8))')" || \
    die "could not draw the phase 88 run tags"
  read -r DRY_RUN_TAG CANDIDATE_RUN_TAG <<<"$RUN_TAGS"
fi
[[ "$DRY_RUN_TAG" =~ ^[a-z0-9-]{1,22}$ && "$CANDIDATE_RUN_TAG" =~ ^[a-z0-9-]{1,22}$ ]] || \
  die "the phase 88 run tags do not survive the run id"

# The dry run's ledger read starts from here (UTC).
DRY_RUN_STARTED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
# Timing steps (deploy.sh timing_begin): none may stand between the token
# block below and its execute.
timing_begin 88-rehearsal/live-marts-dry-run
if [[ "$PLAN" -eq 1 ]]; then
  print_command gcloud auth print-access-token \
    --impersonate-service-account="$RUNTIME_SA" --lifetime=300 --quiet
else
  # Count the stream without saving the access token to any file or variable.
  RUNTIME_TOKEN_BYTES="$(gcloud auth print-access-token \
    --impersonate-service-account="$RUNTIME_SA" --lifetime=300 --quiet | wc -c)"
  [[ "$RUNTIME_TOKEN_BYTES" -gt 0 ]] || die "runtime impersonation returned no token"
fi
# Kept: the deployed job's own dry run of the rebuild command on live marts,
# which must pass before the twin cohort tables below are dropped. Phase 70 of
# an upgrade pass already ran a real rebuild, but a first deployment's phase 70
# runs the daily run, not the rebuild command, so earlier phases do not give
# this proof on every pass. Its exit code says nothing of a held lease, so its
# own ledger row must be a SUCCESS.
run_cmd gcloud run jobs execute pmax-pack-daily --project="$PROJECT" \
  --region="$REGION" \
  --args="rebuild,--as-of,$RUN_DAY,--target-dataset,$DATASET_MARTS,--dry-run" \
  --update-env-vars="PMAX_RUN_ID=$DRY_RUN_TAG" \
  --task-timeout=6h --wait --quiet
release_proof_after_dry_run "$DRY_RUN_TAG" "$DRY_RUN_STARTED_AT"
timing_end 88-rehearsal/live-marts-dry-run ok
timing_begin 88-rehearsal/twin-rebuild
reset_twin_cohort_tables candidate_rebuild
[[ -z "$TWIN_RESTORE_SQL" ]] || run_cmd "${BQ_REHEARSAL[@]}" "$TWIN_RESTORE_SQL"
CANDIDATE_REBUILD_STARTED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
run_cmd gcloud run jobs execute pmax-pack-daily --project="$PROJECT" \
  --region="$REGION" \
  --args="rebuild,--as-of,$RUN_DAY,--target-dataset,$DATASET_VERIFY" \
  --update-env-vars="PMAX_RUN_ID=$CANDIDATE_RUN_TAG" \
  --task-timeout=6h --wait --quiet
timing_end 88-rehearsal/twin-rebuild ok
release_proof_after_candidate_rebuild "$CANDIDATE_RUN_TAG" "$CANDIDATE_REBUILD_STARTED_AT"

# pmax-pack retention owns the protected-name and dataset-default guards. It
# reads each dataset's defaults and time travel through one get_dataset call
# per dataset. Both invocations run locally as the operator, as phase 89 does:
# the ALTERs and the retention record are the operator's, never the runtime's.
timing_begin 88-rehearsal/twin-retention
capture_cmd TWIN_RETENTION_PREVIEW env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= \
  PMAX_CONFIG="$CONFIG_LOCAL" uv run pmax-pack retention --target-dataset "$DATASET_VERIFY"
if [[ "$PLAN" -eq 0 ]]; then
  printf '%s\n' "$TWIN_RETENTION_PREVIEW"
  [[ "$TWIN_RETENTION_PREVIEW" == *"never-expire guard: PASS"* && \
     "$TWIN_RETENTION_PREVIEW" == *"dataset default guard: PASS"* ]] || \
    die "phase 88 retention preview lacks operator metadata guard evidence"
fi
run_cmd env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= PMAX_CONFIG="$CONFIG_LOCAL" \
  uv run pmax-pack retention --target-dataset "$DATASET_VERIFY" \
  --apply --confirmed "$RETENTION_VALUE" --record "$TWIN_RETENTION_RECORD" \
  --digest "$IMAGE_REF" --phase-88-record "$REHEARSAL_RECORD"

# Assert actual option values, not row deletion timing. Include unknown live
# names so an expiring table outside the manifest cannot escape the guard.
TWIN_OPTIONS_SQL="$(uv run python - "$CONFIG_LOCAL" "$DATASET_VERIFY" <<'PY'
import sys
from pathlib import Path
import pmax_pack
from pmax_pack.config import load_config
from pmax_pack.retention import expected_retention
from pmax_pack.runner import load_manifest

config = load_config(sys.argv[1])
target = sys.argv[2]
manifest = load_manifest(Path(pmax_pack.__file__).parent / "manifest.yaml")
expected = expected_retention(config, manifest, target)
rows = []
for table, days in sorted(expected.items()):
    name = table.rsplit(".", 1)[1]
    value = "CAST(NULL AS FLOAT64)" if days is None else str(days)
    rows.append(f"SELECT '{name}' AS table_name, {value} AS expected_days")
mapping = "\nUNION ALL\n".join(rows)
dataset = f"{config.deployment.project}.{target}"
print(f"""WITH expected_options AS (
{mapping}
)
SELECT NOT EXISTS (
  SELECT 1
  FROM expected_options AS expected
  FULL OUTER JOIN (
    SELECT
      table_name,
      CAST(option_value AS FLOAT64) AS actual_days
    FROM `{dataset}.INFORMATION_SCHEMA.TABLE_OPTIONS`
    WHERE option_name = 'partition_expiration_days'
  ) AS actual USING (table_name)
  WHERE expected.expected_days IS DISTINCT FROM actual.actual_days
) AS option_map_matches,
NOT EXISTS (
  SELECT 1
  FROM `{dataset}.INFORMATION_SCHEMA.TABLE_OPTIONS` AS actual
  LEFT JOIN expected_options AS expected USING (table_name)
  WHERE actual.option_name = 'partition_expiration_days'
    AND actual.option_value IS NOT NULL
    AND expected.expected_days IS NULL
) AS never_expire_matches;""")
PY
)" || die "could not derive phase 88 expected option map"
capture_cmd TWIN_OPTIONS_RESULT "${BQ_REHEARSAL[@]}" "$TWIN_OPTIONS_SQL"
if [[ "$PLAN" -eq 0 ]]; then
  uv run python - "$TWIN_OPTIONS_RESULT" "$REHEARSAL_RECORD" <<'PY_OPTIONS'
import json
import sys
from pathlib import Path

def predicate_bool(value):
    # bq JSON BOOL cells are strings; accept native booleans as well, without
    # coercing numbers, nulls, whitespace, or other truthy values.
    if type(value) is bool:
        return value
    if isinstance(value, str) and value.lower() in ("true", "false"):
        return value.lower() == "true"
    raise ValueError

try:
    rows = json.loads(sys.argv[1])
    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
        raise ValueError
    predicates = rows[0]
    if set(predicates) != {"option_map_matches", "never_expire_matches"}:
        raise ValueError
    predicates = {key: predicate_bool(value) for key, value in predicates.items()}
except (ValueError, TypeError):
    raise SystemExit("phase 88 option predicates are malformed") from None
path = Path(sys.argv[2])
record = json.loads(path.read_text())
record["option_map_asserted"] = predicates["option_map_matches"]
record["never_expire_asserted"] = predicates["never_expire_matches"]
temporary = path.with_suffix(".tmp")
temporary.write_text(json.dumps(record, indent=2) + "\n")
temporary.replace(path)
if not predicates["never_expire_matches"]:
    raise SystemExit("phase 88 never-expire names mismatch")
if not predicates["option_map_matches"]:
    raise SystemExit("phase 88 option map mismatch")
PY_OPTIONS
fi
timing_end 88-rehearsal/twin-retention ok

# The anchor rollback, rehearsed on the twins only, in the order of the
# rollback in docs/migrations/v2.2.0.md and with the anchor release's own code and
# config: drop the added columns, record the reporting date, list and refill
# the history the anchor reads but the candidate no longer writes (the tables
# rollback_release.py declares; none, and these steps are left out), prove the
# refill for those tables, run the anchor's own rebuild into the marts
# verify twin (its config pairs that twin with reporting_verify), and re-read
# the reporting date. The twin goes back into the candidate's shape whether or
# not a step failed, and on SIGINT or SIGTERM during these steps. A red anchor
# rehearsal stops here, so phase 89 never finds a passing record for it.
ANCHOR_FAILURE=""
ANCHOR_REFILL_DAYS=()
ANCHOR_REPORT_URI=""
ANCHOR_HARD_FAILURES=null
TWIN_REPORTING_DATE="$RUN_DAY"
anchor_step_failed() {
  [[ -n "$ANCHOR_FAILURE" ]] || ANCHOR_FAILURE="$1"
}
# bq prints its errors on stdout: keep what a step printed and show it when
# the step fails, instead of discarding it.
rehearsal_bq_step() {
  local output="$WORK_DIR/rehearsal-bq-step.out" status=0
  "$@" >"$output" 2>&1 || status=$?
  if [[ "$status" -ne 0 ]]; then
    echo "deploy: phase 88 bq exited $status:" >&2
    cat "$output" >&2
  fi
  return "$status"
}
# Put the twin back into the candidate's shape (re-add the columns, drop the
# tables only the anchor writes) and read its metadata to prove it.
restore_twin() {
  [[ -z "$TWIN_RESTORE_SQL" ]] || run_cmd "${BQ_REHEARSAL[@]}" "$TWIN_RESTORE_SQL"
  if [[ "$PLAN" -eq 1 ]]; then
    print_command "${BQ_REHEARSAL[@]}" "$TWIN_RESTORE_CHECK_SQL"
    return 0
  fi
  TWIN_RESTORE_ROWS="$("${BQ_REHEARSAL[@]}" "$TWIN_RESTORE_CHECK_SQL")" || \
    die "the twin restore check failed: $TWIN_RESTORE_ROWS"
  uv run python - "$TWIN_RESTORE_ROWS" "$TWIN_RESTORED_COLUMNS" <<'PY_TWIN_RESTORED' || \
    die "the twin is not back in the candidate's shape after the anchor rehearsal: $TWIN_RESTORE_ROWS"
import json
import sys

rows = json.loads(sys.argv[1])
if not (len(rows) == 1 and str(rows[0].get("restored_columns")) == sys.argv[2]
        and str(rows[0].get("retired_tables")) == "0"):
    raise SystemExit(1)
PY_TWIN_RESTORED
}
# Every restore after the anchor block began goes through here: the normal one,
# the one after a signal and the one on the EXIT path. The first call disarms
# it, signals are ignored until the restore has ended, and restore_twin runs in
# a subshell so its die is a failed restore and not the end of the phase. So
# the twin is restored once on every way out, and a failed restore is not tried
# again. The signal handlers in force before the call are put back after it.
# Returns the restore's status; 0 when it was not armed.
TWIN_RESTORE_ARMED=0
restore_twin_once() {
  [[ "${TWIN_RESTORE_ARMED:-0}" == 1 ]] || return 0
  # Signals are ignored before the restore is disarmed, so no signal can land
  # between the two and leave the twin unrestored. The restore writes to a file
  # of the work directory, shown after it ends: an output whose reader went
  # away cannot fail or end the restore. The file is opened before the restore
  # is disarmed; one that cannot be opened gives way to /dev/null, so the
  # restore runs whatever the work directory holds.
  local handlers status=0 log="$WORK_DIR/twin-restore.log"
  handlers="$(trap -p INT TERM HUP PIPE)" || handlers=""
  trap '' INT TERM HUP PIPE
  { : >"$log"; } 2>/dev/null || log=/dev/null
  TWIN_RESTORE_ARMED=0
  timing_begin 88-rehearsal/twin-restore || true
  ( restore_twin ) >"$log" 2>&1 </dev/null || status=$?
  if [[ "$log" != /dev/null ]]; then
    cat "$log" 2>/dev/null || true
    rm -f "$log" || true
  fi
  timing_end 88-rehearsal/twin-restore "$([[ "$status" -eq 0 ]] && echo ok || echo failed)" || true
  trap - INT TERM HUP PIPE
  eval "$handlers"
  return "$status"
}
# What a restore that passed did, for the two messages after it. A restore
# never puts rows back. A release that adds no marts column and retires no
# table (this one) has no restore statement, so only the shape check ran.
twin_restore_summary() {
  if [[ -z "$TWIN_RESTORE_SQL" ]]; then
    echo "twin shape check ran and passed, no rows restored"
  else
    echo "twin restore statement and shape check ran and passed, no rows restored"
  fi
}
restore_twin_on_exit() {
  restore_twin_once || { echo "deploy: phase 88: twin restore failed" >&2; return 1; }
}
anchor_interrupted() {
  trap '' INT TERM HUP PIPE
  echo "deploy: phase 88 received SIG$1 during the anchor rehearsal; restoring the twin" >&2 || true
  restore_twin_once || die "anchor rehearsal interrupted by SIG$1; twin restore failed"
  die "anchor rehearsal interrupted by SIG$1; $(twin_restore_summary)"
}
# The twin reporting date, validated as a date (it is written into later SQL).
read_twin_reporting_date() {
  local rows
  rows="$("${BQ_REHEARSAL[@]}" "$REPORTING_DATE_SQL")" || { printf '%s\n' "$rows" >&2; return 1; }
  uv run python -c 'import json, sys
from datetime import date
rows = json.loads(sys.argv[1])
if len(rows) != 1 or not rows[0].get("reporting_date"):
    raise SystemExit("no reporting date")
print(date.fromisoformat(rows[0]["reporting_date"]).isoformat())' "$rows"
}
if [[ "$ANCHOR_APPLICABLE" -eq 1 ]]; then
  timing_begin 88-rehearsal/anchor-block
  ANCHOR_SQL_DIR="$WORK_DIR/rehearsal-anchor-refill-sql"
  # A tag of this attempt in the anchor's run id, so a report from another
  # attempt or another run can never carry it.
  if [[ "$PLAN" -eq 1 ]]; then
    ANCHOR_RUN_TAG=a88-plan-attempt
  else
    ANCHOR_RUN_TAG="a88-$(uv run python -c 'import secrets; print(secrets.token_hex(8))')" || \
      die "could not draw the anchor run tag"
  fi
  [[ "$ANCHOR_RUN_TAG" =~ ^[a-z0-9-]{1,22}$ ]] || die "the anchor run tag does not survive the run id"
  if [[ "$PLAN" -eq 0 ]]; then
    TWIN_RESTORE_ARMED=1
    register_exit_cleanup restore_twin_on_exit
    trap 'anchor_interrupted INT' INT
    trap 'anchor_interrupted TERM' TERM
  fi

  # Rollback step 0: the added columns go before the anchor's positional INSERTs.
  if [[ "$PLAN" -eq 1 ]]; then
    [[ -z "$TWIN_DROP_SQL" ]] || print_command "${BQ_REHEARSAL[@]}" "$TWIN_DROP_SQL"
  elif [[ -n "$TWIN_DROP_SQL" ]]; then
    rehearsal_bq_step "${BQ_REHEARSAL[@]}" "$TWIN_DROP_SQL" || anchor_step_failed "twin column drop failed"
  fi

  # Step 1: the reporting date the twin holds is the as_of the anchor republishes.
  REPORTING_DATE_SQL="SELECT CAST(MAX(as_of) AS STRING) AS reporting_date FROM ${BT}$PROJECT.$DATASET_REPORTING_VERIFY.campaign_truth${BT} WHERE date BETWEEN DATE '0001-01-01' AND DATE '9999-12-31'"
  if [[ "$PLAN" -eq 1 ]]; then
    print_command "${BQ_REHEARSAL[@]}" "$REPORTING_DATE_SQL"
  elif [[ -z "$ANCHOR_FAILURE" ]]; then
    if TWIN_REPORTING_DATE="$(read_twin_reporting_date)"; then
      [[ "$TWIN_REPORTING_DATE" == "$RUN_DAY" ]] || \
        anchor_step_failed "the twin reports $TWIN_REPORTING_DATE, not the candidate rebuild's $RUN_DAY"
    else
      anchor_step_failed "the twin reporting date read failed"
    fi
  fi

  if [[ "${#ANCHOR_REFILL_TABLES[@]}" -eq 0 ]]; then
    echo "anchor rehearsal: this release declares no refill table; rollback steps 2 to 4 (refill days, refill, refill check) left out"
  else
    # Step 2: every complete snapshot day up to that date needs its history rows.
    # The retired tables were dropped from the twin before the candidate rebuild,
    # so each of these days is missing from every declared refill table. The
    # days come back as one row: bq query prints at most --max_rows rows (100 by
    # default) and drops the rest without an error, and a twin can hold more
    # complete days.
    REFILL_DAYS_SQL="SELECT STRING_AGG(DISTINCT CAST(snapshot_date AS STRING), ',' ORDER BY CAST(snapshot_date AS STRING)) AS snapshot_days FROM ${BT}$PROJECT.$DATASET_VERIFY.int_complete_snapshot_days${BT} WHERE snapshot_date <= DATE '$TWIN_REPORTING_DATE'"
    if [[ "$PLAN" -eq 1 ]]; then
      print_command "${BQ_REHEARSAL[@]}" "$REFILL_DAYS_SQL"
    elif [[ -z "$ANCHOR_FAILURE" ]]; then
      if REFILL_DAY_ROWS="$("${BQ_REHEARSAL[@]}" "$REFILL_DAYS_SQL")" && \
          REFILL_DAY_LIST="$(uv run python -c 'import json, sys
from datetime import date
rows = json.loads(sys.argv[1])
if len(rows) != 1 or set(rows[0]) != {"snapshot_days"}:
      raise SystemExit("not one row of snapshot days")
days = (rows[0]["snapshot_days"] or "").split(",")
print(" ".join(date.fromisoformat(day).isoformat() for day in days if day))' \
            "$REFILL_DAY_ROWS")"; then
        read -r -a ANCHOR_REFILL_DAYS <<<"$REFILL_DAY_LIST"
        [[ "${#ANCHOR_REFILL_DAYS[@]}" -gt 0 ]] || anchor_step_failed "the twin has no complete snapshot day to refill"
      else
        anchor_step_failed "the twin snapshot-day read failed: ${REFILL_DAY_ROWS:-no answer}"
      fi
    fi

    # Step 3: the refill the rollback helper runs, rendered by the same module
    # with --target twin (only the helper renders --target live, behind its
    # terminal confirmation), oldest day first. The anchor's own DDL creates
    # the declared tables in the twin first.
    ANCHOR_REFILL_RENDER=(env -u PYTHONPATH PYTHONPYCACHEPREFIX="$WORK_DIR/rehearsal-anchor-pycache"
      uv run python "$DEPLOY_LIB/entity_staging_refill.py" --checkout "$ANCHOR_CHECKOUT"
      --config "$ANCHOR_CONFIG" --out-dir "$ANCHOR_SQL_DIR" --first-day "$TWIN_REPORTING_DATE" --target twin
      --declared "$ANCHOR_REFILL_TABLE_LIST")
    if [[ "$PLAN" -eq 1 ]]; then
      print_command "${ANCHOR_REFILL_RENDER[@]}"
      print_command "${BQ_REHEARSAL[@]}" "< rendered anchor stg_entities DDL against $DATASET_VERIFY (stdin)"
      print_command "${BQ_REHEARSAL[@]/--maximum_bytes_billed=$REHEARSAL_CHECK_CAP/--maximum_bytes_billed=$REHEARSAL_SCAN_CAP}" \
        --parameter=as_of:DATE:"$RUN_DAY" "< rendered anchor stg_entities refill against $DATASET_VERIFY, each listed day (stdin)"
    elif [[ -z "$ANCHOR_FAILURE" ]]; then
      if ANCHOR_REFILL_PLAN="$("${ANCHOR_REFILL_RENDER[@]}")"; then
        read -r REFILL_PROJECT REFILL_DATASET _ _ REFILL_BUILDS REFILL_DDLS <<<"$ANCHOR_REFILL_PLAN"
        [[ "$REFILL_PROJECT" == "$PROJECT" && "$REFILL_DATASET" == "$DATASET_VERIFY" ]] || \
          anchor_step_failed "the refill renders for $REFILL_PROJECT.$REFILL_DATASET, not the twin"
      else
        anchor_step_failed "could not render the anchor's refill for the twin"
      fi
      refill_run() {
        local entry="$1" day="${2:-}" step cap
        step="${entry%%:*}"
        cap="${entry##*:}"
        local command=(bq_rehearsal_capped "$cap")
        [[ -z "$day" ]] || command+=(--parameter=as_of:DATE:"$day")
        # The rendered statement opens with a comment line; bq reads it from stdin.
        rehearsal_bq_step "${command[@]}" <"$ANCHOR_SQL_DIR/$step.sql"
      }
      if [[ -z "$ANCHOR_FAILURE" ]]; then
        IFS=',' read -r -a REFILL_DDL_STEPS <<<"$REFILL_DDLS"
        IFS=',' read -r -a REFILL_BUILD_STEPS <<<"$REFILL_BUILDS"
        for entry in "${REFILL_DDL_STEPS[@]}"; do
          refill_run "$entry" || { anchor_step_failed "anchor DDL ${entry%%:*} failed"; break; }
        done
        for day in "${ANCHOR_REFILL_DAYS[@]}"; do
          [[ -z "$ANCHOR_FAILURE" ]] || break
          for entry in "${REFILL_BUILD_STEPS[@]}"; do
            refill_run "$entry" "$day" || { anchor_step_failed "refill ${entry%%:*} for $day failed"; break; }
          done
        done
      fi
    fi

    # Step 4: the rollback's step 2 check, before the anchor runs (its rebuild
    # writes its own as_of day into every refill table and would hide a skipped
    # refill of that day): every complete day has its row in each declared
    # stg_entities_* table, unless raw holds no row of that kind on a day raw
    # entities_customer holds (an empty kind), and no raw day is gone.
    REFILL_CHECK_FIRST="${ANCHOR_REFILL_DAYS[0]:-$TWIN_REPORTING_DATE}"
    if [[ "$PLAN" -eq 1 || -z "$ANCHOR_FAILURE" ]]; then
      if REFILL_CHECK_SQL="$(uv run python "$DEPLOY_LIB/rollback_release.py" refill-check-sql \
          --project "$PROJECT" --twin "$DATASET_VERIFY" --raw "$DATASET_RAW" \
          --first-day "$REFILL_CHECK_FIRST" --last-day "$TWIN_REPORTING_DATE" \
          --declared "$ANCHOR_REFILL_TABLE_LIST")"; then
        if [[ "$PLAN" -eq 1 ]]; then
          print_command "${BQ_REHEARSAL[@]/--maximum_bytes_billed=$REHEARSAL_CHECK_CAP/--maximum_bytes_billed=$REHEARSAL_SCAN_CAP}" \
            "$REFILL_CHECK_SQL"
        elif REFILL_CHECK_ROWS="$(bq_rehearsal_capped "$REHEARSAL_SCAN_CAP" "$REFILL_CHECK_SQL")" && \
            REFILL_CHECK_RESULT="$(uv run python -c 'import json, sys
rows = json.loads(sys.argv[1])
if len(rows) != 1:
      raise SystemExit("not one row")
print(int(rows[0]["refillable_missing"]), int(rows[0]["raw_gaps"]))' "$REFILL_CHECK_ROWS")"; then
          read -r REFILLABLE_MISSING RAW_GAPS <<<"$REFILL_CHECK_RESULT"
          [[ "$REFILLABLE_MISSING" == 0 && "$RAW_GAPS" == 0 ]] || \
            anchor_step_failed "the twin refill is incomplete before the anchor rebuild: $REFILLABLE_MISSING refillable (table, account, day) rows missing, $RAW_GAPS with the raw day gone"
        else
          anchor_step_failed "the twin refill check failed: ${REFILL_CHECK_ROWS:-no answer}"
        fi
      else
        anchor_step_failed "could not render the twin refill check"
      fi
    fi
  fi

  # Step 5: the anchor's own rebuild, locally as the operator, from the clean
  # checkout with its locked dependencies. It republishes the twin reporting
  # date without --allow-older-as-of. No Google Ads credential is mounted:
  # the path names a file that does not exist, so none is read. The caller's
  # uv and virtualenv settings are dropped: the anchor syncs exactly its own
  # lock into its own environment under WORK_DIR, never into the candidate's
  # environment or the verified checkout, and reads no env file.
  ANCHOR_REBUILD=(env -u PYTHONPATH -u UV_PROJECT_ENVIRONMENT -u UV_NO_SYNC -u UV_NO_PROJECT
    -u UV_ENV_FILE -u UV_PYTHON -u UV_WORKING_DIR -u VIRTUAL_ENV
    UV_PROJECT_ENVIRONMENT="$WORK_DIR/rehearsal-anchor-venv"
    CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= PMAX_CONFIG="$ANCHOR_CONFIG"
    PMAX_RUN_ID="$ANCHOR_RUN_TAG" GOOGLE_ADS_CONFIGURATION_FILE_PATH="$WORK_DIR/rehearsal-no-ads-credential"
    PYTHONPYCACHEPREFIX="$WORK_DIR/rehearsal-anchor-pycache"
    uv run --project "$ANCHOR_CHECKOUT" --frozen --no-dev --exact --no-env-file
    pmax-pack rebuild --as-of "$TWIN_REPORTING_DATE" --target-dataset "$DATASET_VERIFY")
  if [[ "$PLAN" -eq 1 ]]; then
    print_command "${ANCHOR_REBUILD[@]}"
    print_command env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= gcloud storage cat \
      "gs://$REPORT_BUCKET/reports/$PROJECT/rebuild-$TWIN_REPORTING_DATE-<stamp>-$ANCHOR_RUN_TAG.md" \
      --project="$PROJECT" --quiet
    echo "PLAN  pass only on anchor exit 0 and this attempt's passing rebuild report of reporting_verify with 0 hard failures"
  elif [[ -e "$WORK_DIR/rehearsal-no-ads-credential" ]]; then
    anchor_step_failed "the absent credential path exists"
  elif [[ -z "$ANCHOR_FAILURE" ]]; then
    timing_begin 88-rehearsal/anchor-rebuild
    ANCHOR_REBUILD_EXIT=0
    ANCHOR_OUTPUT="$("${ANCHOR_REBUILD[@]}")" || ANCHOR_REBUILD_EXIT=$?
    printf '%s\n' "$ANCHOR_OUTPUT"
    # The URI is the last line the anchor printed, and it must name this
    # attempt's report: gs://<report bucket>/reports/<project>/<run id>.md.
    if ! ANCHOR_RUN_NAME="$(uv run python -c 'import re, sys
output, bucket, project, day, tag = sys.argv[1:]
lines = [line for line in output.splitlines() if line.strip()]
match = re.fullmatch(rf"gs://{re.escape(bucket)}/reports/{re.escape(project)}/"
                     rf"(rebuild-{re.escape(day)}-[0-9]{{8}}-[0-9]{{12}}-{re.escape(tag)})\.md",
                     lines[-1] if lines else "")
if not match:
    raise SystemExit(1)
print(match.group(1))' "$ANCHOR_OUTPUT" "$REPORT_BUCKET" "$PROJECT" "$TWIN_REPORTING_DATE" "$ANCHOR_RUN_TAG")"; then
      ANCHOR_RUN_NAME=""
    fi
    if [[ "$ANCHOR_REBUILD_EXIT" -ne 0 ]]; then
      anchor_step_failed "the anchor rebuild exited $ANCHOR_REBUILD_EXIT"
    elif [[ -z "$ANCHOR_RUN_NAME" ]]; then
      anchor_step_failed "the anchor rebuild printed no report URI of this attempt ($ANCHOR_RUN_TAG)"
    elif ANCHOR_REPORT_URI="gs://$REPORT_BUCKET/reports/$PROJECT/$ANCHOR_RUN_NAME.md" && \
        ANCHOR_REPORT="$(env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= gcloud storage cat \
          "$ANCHOR_REPORT_URI" --project="$PROJECT" --quiet)"; then
      # The hard-failure count, then why the report is not this run's passing
      # rebuild of the reporting twin (empty when it is).
      if ANCHOR_REPORT_VERDICT="$(uv run python - "$ANCHOR_REPORT" "$TWIN_REPORTING_DATE" "$ANCHOR_RUN_NAME" \
          "$DATASET_REPORTING_VERIFY" "$DATASET_REPORTING" <<'PY_ANCHOR_REPORT'
import re
import sys

report, day, run_id, twin, live = sys.argv[1:]
summary = re.search(r"^Summary: (\d+) hard failure\(s\)", report, re.M)
lines = report.splitlines()
tables = [line.split("|")[1].strip() for line in lines if line.startswith("| ")]
checks = (
    (lines[:1] == ["# PASS: Validation report"], "it is not a PASS report"),
    (f"- Run ID: `{run_id}`" in lines, f"it is not run {run_id}"),
    ("- Mode: `rebuild`" in lines, "it is not a rebuild"),
    (f"- As of: `{day}`" in lines, f"its as_of is not {day}"),
    ("- Dry run: no" in lines, "it is a dry run"),
    ("- Credential fingerprint: `not-used`" in lines, "it read a credential"),
    (any(table.startswith(twin + ".") for table in tables), f"it names no {twin} table"),
    (not any(table.startswith(live + ".") for table in tables), f"it names the live {live} tables"),
)
reasons = [reason for passed, reason in checks if not passed]
print(f"{summary.group(1) if summary else 'unreadable'}\t{reasons[0] if reasons else ''}")
PY_ANCHOR_REPORT
)"; then
        IFS=$'\t' read -r ANCHOR_HARD_FAILURES ANCHOR_REPORT_MISMATCH <<<"$ANCHOR_REPORT_VERDICT"
        if [[ "$ANCHOR_HARD_FAILURES" != 0 ]]; then
          anchor_step_failed "the anchor report shows ${ANCHOR_HARD_FAILURES:-unreadable} hard failure(s)"
        elif [[ -n "$ANCHOR_REPORT_MISMATCH" ]]; then
          anchor_step_failed "the anchor report is not this attempt's rebuild of $TWIN_REPORTING_DATE: $ANCHOR_REPORT_MISMATCH"
        fi
      else
        anchor_step_failed "could not read the anchor report's verdict"
      fi
    else
      anchor_step_failed "could not read the anchor report"
    fi
    timing_end 88-rehearsal/anchor-rebuild "$([[ -z "$ANCHOR_FAILURE" ]] && echo ok || echo failed)"
  fi

  # Step 6: the anchor republished the reporting date the twin held.
  if [[ "$PLAN" -eq 1 ]]; then
    print_command "${BQ_REHEARSAL[@]}" "$REPORTING_DATE_SQL"
  elif [[ -z "$ANCHOR_FAILURE" ]]; then
    if REPUBLISHED_DATE="$(read_twin_reporting_date)"; then
      [[ "$REPUBLISHED_DATE" == "$TWIN_REPORTING_DATE" ]] || \
        anchor_step_failed "after the anchor rebuild the twin reports $REPUBLISHED_DATE, not $TWIN_REPORTING_DATE"
    else
      anchor_step_failed "the twin reporting date re-read failed"
    fi
  fi

  # Step 7: a failure of the twin proof is an anchor step's failure, so the
  # twin is restored below before the phase ends.
  if [[ "$PLAN" -eq 1 ]]; then
    release_proof_after_anchor_rebuild "<the anchor rebuild's run id>"
  elif [[ -z "$ANCHOR_FAILURE" ]]; then
    release_proof_after_anchor_rebuild "$ANCHOR_RUN_NAME" || anchor_step_failed "$RELEASE_PROOF_FAILURE"
  fi

  # Back into the candidate's shape, always. The first failure stays the one
  # reported; a restore that failed is reported after it.
  if [[ "$PLAN" -eq 1 ]]; then
    restore_twin
  elif ! restore_twin_once; then
    die "${ANCHOR_FAILURE:+anchor rehearsal failed: $ANCHOR_FAILURE; }twin restore failed"
  fi
  [[ "$PLAN" -eq 1 ]] || trap - INT TERM
  timing_end 88-rehearsal/anchor-block "$([[ -z "$ANCHOR_FAILURE" ]] && echo ok || echo failed)"
  [[ -z "$ANCHOR_FAILURE" ]] || die "anchor rehearsal failed: $ANCHOR_FAILURE; $(twin_restore_summary)"
else
  echo "anchor rehearsal not applicable: no previous image"
fi

# Pass 2 never sleeps for IAM propagation. The pass-1 precheck owns that window.
timing_begin 88-rehearsal/looker-probes
LOOKER_REHEARSAL_OUTPUT="$(PMAX_LOOKER_RETRY_SECONDS=0 looker_probes full)" || \
  die "phase 88 Looker probes failed"
timing_end 88-rehearsal/looker-probes ok
printf '%s\n' "$LOOKER_REHEARSAL_OUTPUT"
if [[ "$PLAN" -eq 1 ]]; then
  echo "PLAN  write phase 88 evidence: $REHEARSAL_RECORD"
  return 0
fi
ANCHOR_RELEASES="$(uv run python -c 'import sys; sys.path.insert(0, sys.argv[1])
import rollback_release as r; print(r.RELEASE, r.ANCHOR_RELEASE)' "$DEPLOY_LIB")" || \
  die "could not read the declared rollback release"
# The record is checked whole before it replaces the started one, against what
# this phase read itself and the snapshot files; the sha256 printed last is the
# one phases 89 and 95 and the retention apply require of it.
REHEARSAL_RECORD_SHA256="$(ANCHOR_RUN_NAME="${ANCHOR_RUN_NAME:-}" PMAX_DEPLOY_LIB="$DEPLOY_LIB" \
  uv run python - "$REHEARSAL_RECORD" "$RUN_DAY" "$DATASET_VERIFY" \
  "$STORAGE" "$RETENTION_VALUE" "$TWIN_RETENTION_RECORD" \
  "$ANCHOR_CHECKOUT" "$ANCHOR_CONFIG" "$TWIN_RETENTION_PREVIEW" \
  "$LOOKER_REHEARSAL_OUTPUT" "$ANCHOR_APPLICABLE" "${ANCHOR_SOURCE_COMMIT:-}" \
  "${ANCHOR_SOURCE_KIND:-}" "${ANCHOR_DIGEST:-}" "$RETENTION_OPERATOR_ACCOUNT" \
  "$RETENTION_OPERATOR_IMPERSONATION" "${RETENTION_OPERATOR_ADC_VERIFIED:-false}" \
  "$ANCHOR_REPORT_URI" "$ANCHOR_HARD_FAILURES" "$TWIN_REPORTING_DATE" "$ANCHOR_RELEASES" \
  "${ANCHOR_REFILL_TABLES[*]+${ANCHOR_REFILL_TABLES[*]}}" \
  ${ANCHOR_REFILL_DAYS[@]+"${ANCHOR_REFILL_DAYS[@]}"} <<'PY'
import hashlib
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

(path_text, day, target, storage, confirmed, retention_record,
 anchor_checkout, anchor_config, preview, looker_output, upgrade, anchor_commit,
 anchor_kind, anchor_digest, operator_account, operator_impersonation, adc_verified,
 anchor_report, anchor_hard, reporting_date, releases, refill_tables) = sys.argv[1:23]
refill_tables = refill_tables.split()
refill_days = sys.argv[23:]
if adc_verified != "true":
    raise SystemExit("phase 88 retention ADC operator identity was not verified")
retention = json.loads(Path(retention_record).read_text(encoding="utf-8"))
# A legacy first-apply inventory remains immutable. The current attempt carries
# the metadata observed for this rehearsal, including an absent-row default.
retention_metadata = retention["attempts"][-1]
if "time_travel_hours" not in retention_metadata:
    retention_metadata = retention
looker_paths = [line.removeprefix("Looker probe evidence: ")
                for line in looker_output.splitlines()
                if line.startswith("Looker probe evidence: ")]
if len(looker_paths) != 1:
    raise SystemExit("phase 88 requires one recorded Looker probe result")
looker = json.loads(Path(looker_paths[0]).read_text(encoding="utf-8"))
if looker.get("status") != "PASSED":
    raise SystemExit("phase 88 Looker evidence is not PASSED")
path = Path(path_text)
record = json.loads(path.read_text(encoding="utf-8"))
record.update({
    "as_of": day,
    "target_dataset": target,
    "storage": storage,
    "confirmed_value": confirmed,
    "retention_record": retention_record,
    "retention_preview": preview,
    "dataset_options_guard": {
        "status": "PASSED", "identity": operator_account, "source": "dataset metadata through get_dataset",
        "impersonation": operator_impersonation,
    },
    "retention_operator_account": operator_account,
    "retention_operator_impersonation": operator_impersonation,
    "retention_operator_adc_verified": True,
    "time_travel_hours": retention_metadata["time_travel_hours"],
    "time_travel_hours_source": retention_metadata["time_travel_hours_source"],
    "anchor_rehearsal_applicable": upgrade == "1",
    "anchor_rehearsal_status": "PASSED" if upgrade == "1" else "not applicable: no previous image",
    "anchor_rebuild_passed": True if upgrade == "1" else None,
    "twin_restored": True if upgrade == "1" else None,
    "looker_probes_passed": True,
    "looker_probe_record": looker_paths[0],
    "rehearsal_passed": True,
    "finished_at": datetime.now(timezone.utc).isoformat(),
})
from pmax_pack.retention import RELEASE_PROOF_NOT_APPLICABLE, RELEASE_PROOF_PASSED, check_rehearsal_record
if upgrade == "1":
    record.update({"proof": dict(record.get("proof") or {}, status=RELEASE_PROOF_PASSED),
                   "release_proof_passed": True, "twin_diff_passed": True})
else:
    record.update({"proof": {"status": RELEASE_PROOF_NOT_APPLICABLE}, "release_proof_passed": None,
                   "twin_diff_passed": None})
if upgrade == "1":
    # Refill days are owed only when the release declares a table to refill,
    # and the tables recorded are the declared ones, read here once more.
    sys.path.insert(0, os.environ["PMAX_DEPLOY_LIB"])
    import rollback_release
    if refill_tables != rollback_release.refill_tables():
        raise SystemExit("phase 88 refill tables are not the ones this release declares")
    if anchor_hard != "0" or not anchor_report or (refill_tables and not refill_days):
        raise SystemExit("phase 88 anchor evidence is incomplete")
    release, anchor_release = releases.split()
    record.update({"anchor_checkout": anchor_checkout, "anchor_config": anchor_config,
                   "anchor_source_commit": anchor_commit, "anchor_source_kind": anchor_kind,
                   "anchor_digest": anchor_digest, "anchor_release": anchor_release,
                   "candidate_release": release, "anchor_report_uri": anchor_report,
                   "anchor_hard_failures": 0, "anchor_as_of": reporting_date,
                   "anchor_refill_days": refill_days, "refill_tables": refill_tables})
text = json.dumps(record, indent=2, sort_keys=True) + "\n"
temporary = path.with_suffix(".tmp")
temporary.write_text(text, encoding="utf-8")
# What this phase read itself: the anchor's checkout, image, commit and report,
# and the run ids of the two twin rebuilds, from the ledger and the anchor's report URI.
launch = {"anchor_checkout": anchor_checkout, "anchor_digest": anchor_digest, "anchor_source_commit": anchor_commit,
          "anchor_report_uri": anchor_report,
          "candidate_rebuild_run_id": os.environ.get("CANDIDATE_REBUILD_RUN_ID", ""),
          "anchor_rebuild_run_id": os.environ.get("ANCHOR_RUN_NAME", "")}
try:
    check_rehearsal_record(temporary, digest=record["image_digest"], verify_dataset=target, confirmed=confirmed,
                           anchor_required=upgrade == "1", run_day=day,
                           population_run_id=os.environ.get("POPULATION_RUN_ID", "") or None,
                           population_t=os.environ.get("POPULATION_T", "") or None,
                           launch=launch if upgrade == "1" else None, snapshot_files=True)
except ValueError as exc:
    temporary.unlink(missing_ok=True)
    what = "release proof" if upgrade == "1" else "evidence"
    raise SystemExit(f"phase 88 {what} is incomplete: " + str(exc).removeprefix("retention: ")) from None
temporary.replace(path)
print(hashlib.sha256(text.encode("utf-8")).hexdigest())
PY
)" || die "phase 88 did not finalize its record"
export REHEARSAL_RECORD_SHA256
echo "phase 88 record: $REHEARSAL_RECORD (sha256 $REHEARSAL_RECORD_SHA256)"
