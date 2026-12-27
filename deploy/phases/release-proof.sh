#!/usr/bin/env bash
# This release's proof steps on the ladder, one function for each place a
# phase calls one. The phases source this file and call the function of their
# place; a later release replaces the functions' bodies and leaves the phases
# alone, as it replaces deploy/lib/rollback_release.py. The Python steps live
# in deploy/lib/release_proof.py and deploy/lib/anchor_load_proof.py.
#
# On a first install and its continuation there is no previous image, so no
# anchor to prove against: every function returns at once and says so, and
# phase 88's record carries the proof status "not applicable: no previous
# image". Five checks do not wait for that, because they hold on every
# launch: the run day before the migration, the run that published in phase
# 75, the own ledger rows of phase 88's dry run and of its candidate rebuild,
# and before the resume the review's run against the run that published.

RELEASE_PROOF_LIB="${BASH_SOURCE[0]%/*}/../lib"

release_proof_applicable() {
  [[ "${ANCHOR_REHEARSAL_REQUIRED:-$UPGRADE}" -eq 1 ]]
}

# Says so and succeeds when there is no anchor to prove against.
release_proof_not_applicable() {
  if release_proof_applicable; then
    return 1
  fi
  echo "release proof not applicable: no previous image (a first install or its continuation)"
}

# Phase 00 of an upgrade, after the config is bound and the anchor checkout
# verified. The proof needs two things only the operator can supply, and
# without this check a launch missing one stops only after phases 10 to 65
# have changed the project: the source characterization list phase 75 reads,
# read here as strictly, and the permission to read the job history, read
# here as phase 68 reads it (one row, under its cap, as the operator with
# impersonation off). Phases 68 and 75 check them again. The list is local,
# so a plan reads it; a plan prints the job history read.
release_proof_before_any_write() {
  if release_proof_not_applicable; then
    return 0
  fi
  uv run python "$RELEASE_PROOF_LIB/release_proof.py" preflight --config "$CONFIG_LOCAL" \
    --records "$ROOT/deployments/$PROJECT" --run-day "$(date -u +%Y-%m-%d)" --plan "$PLAN" || \
    die "phase 00 stopped before any change to the project: the source characterization list or the job history read is not ready for the release proof"
}

# Phase 68, after its idle check and its operator check, before the first
# statement that changes anything live. Every step runs as the operator with
# impersonation off.
release_proof_before_migration() {
  local today
  today="$(date -u +%Y-%m-%d)"
  [[ "$RUN_DAY" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || die "phase 68: the run day $RUN_DAY is not a date"
  # ISO dates of one form compare as text.
  [[ ! "$RUN_DAY" > "$today" ]] || \
    die "phase 68: the run day $RUN_DAY is later than the UTC date $today; unset PMAX_RUN_DAY or name a day up to today"
  if release_proof_not_applicable; then
    return 0
  fi
  if [[ "$PLAN" -eq 0 ]]; then
    [[ "${RETENTION_OPERATOR_ADC_VERIFIED:-false}" == true ]] || \
      die "phase 68 release proof requires the operator's verified user ADC"
  fi
  local records="$ROOT/deployments/$PROJECT"
  env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= uv run python - "$CONFIG_LOCAL" "$RUN_DAY" "$PLAN" \
    "$IMAGE_REF" "$records" "$RELEASE_PROOF_LIB" <<'PY_RELEASE_BEFORE_MIGRATION' || \
    die "phase 68 stopped before the anchor load proof"
# RELEASE_PROOF_CLIENT: the deploy harness replaces bigquery.Client with a fake.
from datetime import date
from pathlib import Path
import sys

sys.path.insert(0, sys.argv[6])
from pmax_pack.config import load_config
import release_proof

try:
    release_proof.before_migration(load_config(sys.argv[1]), day=date.fromisoformat(sys.argv[2]),
                                   image=sys.argv[4], records=Path(sys.argv[5]), plan=sys.argv[3] == "1")
except release_proof.ProofStop as exc:
    raise SystemExit(f"phase 68: {exc}") from None
PY_RELEASE_BEFORE_MIGRATION
  RELEASE_CAP_TEST_RECORD="$records/cap-test-$(image_record_key "$IMAGE_REF").json"
  export RELEASE_CAP_TEST_RECORD

  # The proof runs the anchor's code, so its checkout is verified again.
  verify_anchor_checkout
  local checkout="${PMAX_ANCHOR_CHECKOUT:-<anchor-product-root>}"
  local chosen="$WORK_DIR/anchor-load-proof-record"
  rm -f "$chosen"
  env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= uv run python - "$CONFIG_LOCAL" "$RUN_DAY" "$PLAN" \
    "$IMAGE_REF" "$records" "$RELEASE_PROOF_LIB" "$checkout" "$WORK_DIR" "$ANCHOR_DIGEST" \
    "$ANCHOR_SOURCE_COMMIT" "${RETENTION_OPERATOR_ACCOUNT:-}" "$chosen" <<'PY_ANCHOR_LOAD_PROOF' || \
    die "phase 68 stopped: the anchor load proof did not pass, so no live schema changes"
# RELEASE_PROOF_CLIENT: the deploy harness replaces bigquery.Client with a fake.
from datetime import date
from pathlib import Path
import sys

lib = Path(sys.argv[6]).resolve()
sys.path.insert(0, str(lib))
from pmax_pack.config import load_config
import anchor_load_proof

plan = sys.argv[3] == "1"
checkout = sys.argv[7] if plan else str(Path(sys.argv[7]).resolve())
try:
    path = anchor_load_proof.prove(
        load_config(sys.argv[1]), day=date.fromisoformat(sys.argv[2]), image=sys.argv[4],
        anchor_image=sys.argv[9], anchor_commit=sys.argv[10], checkout=checkout, work_dir=sys.argv[8],
        deploy_lib=str(lib), records=Path(sys.argv[5]), plan=plan, operator=sys.argv[11])
except anchor_load_proof.ProofStop as exc:
    raise SystemExit(f"phase 68: {exc}") from None
if path is not None:
    Path(sys.argv[12]).write_text(str(path), encoding="utf-8")
PY_ANCHOR_LOAD_PROOF
  if [[ "$PLAN" -eq 0 ]]; then
    ANCHOR_LOAD_PROOF_RECORD=""
    [[ ! -s "$chosen" ]] || ANCHOR_LOAD_PROOF_RECORD="$(<"$chosen")"
    [[ -n "$ANCHOR_LOAD_PROOF_RECORD" && -s "$ANCHOR_LOAD_PROOF_RECORD" ]] || \
      die "phase 68 found no anchor load proof record, so no live schema changes"
    export ANCHOR_LOAD_PROOF_RECORD
  fi
}

# Phase 75, after the drill's own count check and before the Looker precheck.
# The winner of the drill is the run that published the live tables: on every
# route it is checked and recorded, and the sha256 of its record stays in this
# launch's shell for phases 85 and 95. On an upgrade it is the launch's
# population run too: the step exports the winner's run id, T and the row count
# of each published table to the later phases; the driver sources every phase
# into one shell.
release_proof_after_lease_drill() {
  local records="$ROOT/deployments/$PROJECT" exports="$WORK_DIR/population-exports"
  local published="$WORK_DIR/published-run-sha256"
  local -a drill=(--config "$CONFIG_LOCAL" --run-day "$RUN_DAY" --image "$IMAGE_REF"
    --fingerprint "${PINNED_CREDENTIAL_FINGERPRINT:-}" --records "$records"
    --phase-started-at "$LEASE_PHASE_STARTED_AT" --owner-run-id "$OWNER_RUN_ID" --owner-execution "$OWNER_EXECUTION"
    --contender-run-id "$CONTENDER_RUN_ID" --contender-execution "$CONTENDER_EXECUTION"
    --published "$published" --plan "$PLAN")
  rm -f "$exports" "$published"
  if release_proof_not_applicable; then
    uv run python "$RELEASE_PROOF_LIB/release_proof.py" published-run "${drill[@]}" || \
      die "phase 75 stopped: the run that published the live tables did not pass its checks"
    keep_published_run "$published"
    return 0
  fi
  uv run python "$RELEASE_PROOF_LIB/release_proof.py" population "${drill[@]}" --region "$REGION" \
    --generation "${LADDER_GENERATION:-}" \
    --anchor-checkout "${PMAX_ANCHOR_CHECKOUT:-}" --anchor-digest "${ANCHOR_DIGEST:-}" \
    --checker "$RELEASE_PROOF_LIB/../../scripts/number_check.py" --exports "$exports" || \
    die "phase 75 stopped: the population run of this launch did not pass its proof"
  keep_published_run "$published"
  [[ "$PLAN" -eq 0 ]] || return 0
  [[ -s "$exports" ]] || die "phase 75 stopped: the population proof exported nothing"
  { IFS= read -r POPULATION_RUN_ID && IFS= read -r POPULATION_T && IFS= read -r POPULATION_TABLE_ROWS; } \
    <"$exports" || die "phase 75 stopped: the population proof's exports are incomplete"
  [[ -n "$POPULATION_RUN_ID" && -n "$POPULATION_T" && -n "$POPULATION_TABLE_ROWS" ]] || \
    die "phase 75 stopped: the population proof's exports are incomplete"
  export POPULATION_RUN_ID POPULATION_T POPULATION_TABLE_ROWS
}

published_run_record_path() {
  printf '%s' "$ROOT/deployments/$PROJECT/published-run-evidence-$(image_record_key "$IMAGE_REF").json"
}

keep_published_run() {
  [[ "$PLAN" -eq 0 ]] || return 0
  PUBLISHED_RUN_RECORD="$(published_run_record_path)"
  PUBLISHED_RUN_RECORD_SHA256="$(cat "$1")" || die "phase 75 stopped: the published run was not recorded"
  export PUBLISHED_RUN_RECORD PUBLISHED_RUN_RECORD_SHA256
}

# Phase 88, directly after its dry run on the live marts, on every launch.
# Phase 88 started that execution with the tag TAG in its run id at
# STARTED_AT (UTC). The dry run that carries the tag must be a SUCCESS of a
# rebuild of the run day by the candidate's image: a dry run that finds the
# lease held ends as SKIPPED and its execution still exits 0. Its full run id
# goes to the re-checks of this launch in the ladder's shell.
release_proof_after_dry_run() {
  local tag="$1" started_at="$2" sql rows run_id
  sql="$(uv run python "$RELEASE_PROOF_LIB/release_proof.py" candidate-rebuild-sql \
    --project "$PROJECT" --ops "$DATASET_OPS")" || die "phase 88: could not render the dry run's ledger read"
  local ledger_read=("${BQ_REHEARSAL[@]}" --max_rows=2 --parameter=run_tag::"$tag"
    --parameter=started_at:TIMESTAMP:"$started_at" "$sql")
  if [[ "$PLAN" -eq 1 ]]; then
    print_command "${ledger_read[@]}"
    echo "PLAN  require one ledger row tagged $tag: a SUCCESS of $IMAGE_REF, a rebuild of $RUN_DAY"
    return 0
  fi
  rows="$("${ledger_read[@]}")" || { printf '%s\n' "$rows" >&2; die "phase 88: the dry run's ledger read failed"; }
  run_id="$(uv run python "$RELEASE_PROOF_LIB/release_proof.py" dry-run-check \
    --rows "$rows" --image "$IMAGE_REF" --tag "$tag" --run-day "$RUN_DAY")" || \
    die "phase 88 stopped: the dry run on the live marts is not a SUCCESS of this attempt"
  DRY_RUN_RUN_ID="$run_id"
  export DRY_RUN_RUN_ID
  echo "PROOF  DRY RUN  $run_id: SUCCESS of $IMAGE_REF, a rebuild of $RUN_DAY"
}

# Phase 88, directly after the candidate's twin rebuild. Phase 88 started that
# execution with the tag TAG in its run id at STARTED_AT (UTC). The ledger row
# of the run that carries the tag must be a SUCCESS of the candidate's image
# whose publish succeeded: a rebuild that finds the twin's lease held ends as
# SKIPPED and its execution still exits 0, and a run started by hand carries
# no tag of this attempt. The read runs as the operator, as phase 88's other
# reads do, with phase 88's labels, location and cap.
release_proof_after_candidate_rebuild() {
  local tag="$1" started_at="$2" sql rows run_id
  sql="$(uv run python "$RELEASE_PROOF_LIB/release_proof.py" candidate-rebuild-sql \
    --project "$PROJECT" --ops "$DATASET_OPS")" || die "phase 88: could not render the candidate rebuild's ledger read"
  local ledger_read=("${BQ_REHEARSAL[@]}" --max_rows=2 --parameter=run_tag::"$tag"
    --parameter=started_at:TIMESTAMP:"$started_at" "$sql")
  if [[ "$PLAN" -eq 1 ]]; then
    print_command "${ledger_read[@]}"
    echo "PLAN  require one ledger row tagged $tag: a SUCCESS of $IMAGE_REF, a rebuild of $RUN_DAY, publish SUCCESS"
  else
    rows="$("${ledger_read[@]}")" || { printf '%s\n' "$rows" >&2; die "phase 88: the candidate rebuild's ledger read failed"; }
    run_id="$(uv run python "$RELEASE_PROOF_LIB/release_proof.py" candidate-rebuild-check \
      --rows "$rows" --image "$IMAGE_REF" --tag "$tag" --run-day "$RUN_DAY")" || \
      die "phase 88 stopped: the candidate's twin rebuild is not a published SUCCESS of this attempt"
    CANDIDATE_REBUILD_RUN_ID="$run_id"
    export CANDIDATE_REBUILD_RUN_ID
    echo "PROOF  CANDIDATE REBUILD  $run_id: SUCCESS of $IMAGE_REF, a rebuild of $RUN_DAY, publish SUCCESS"
  fi
  if release_proof_not_applicable; then
    return 0
  fi
  if [[ "$PLAN" -eq 0 ]]; then
    [[ -n "${POPULATION_RUN_ID:-}" && -n "${POPULATION_T:-}" && -n "${POPULATION_TABLE_ROWS:-}" ]] || \
      die "phase 88 stopped: POPULATION_RUN_ID, POPULATION_T and POPULATION_TABLE_ROWS are not set; phase 75 of this launch exports them"
  fi
  uv run python "$RELEASE_PROOF_LIB/release_proof.py" candidate-twin --config "$CONFIG_LOCAL" \
    --project "$PROJECT" --location "$BIGQUERY_LOCATION" --env "$PMAX_ENV" --run-label "$REHEARSAL_RUN_ID" \
    --twin-diff "$RELEASE_PROOF_LIB/../../scripts/twin_diff.py" --work "$WORK_DIR" --record "$REHEARSAL_RECORD" \
    --run-day "$RUN_DAY" --image "$IMAGE_REF" --records "$ROOT/deployments/$PROJECT" \
    --checker "$RELEASE_PROOF_LIB/../../scripts/number_check.py" \
    --candidate-run-id "${CANDIDATE_REBUILD_RUN_ID:-<candidate rebuild run id>}" --started-at "$started_at" \
    --population-run-id "${POPULATION_RUN_ID:-}" --population-t "${POPULATION_T:-}" \
    --population-rows "${POPULATION_TABLE_ROWS:-}" --anchor-checkout "${ANCHOR_CHECKOUT:-}" --plan "$PLAN" || \
    die "phase 88 stopped: the twin proof after the candidate's rebuild did not pass"
}

# Phase 88, inside the anchor block, after the anchor's twin rebuild and its
# re-read reporting date and before the twin is restored. RUN_ID is the anchor
# rebuild's run id. The step never ends the phase itself: it returns 1 with
# the reason in RELEASE_PROOF_FAILURE, and the phase hands that to
# anchor_step_failed, so the twin is restored first.
release_proof_after_anchor_rebuild() {
  local anchor_run_id="$1" failure="$WORK_DIR/release-proof-anchor-failure"
  RELEASE_PROOF_FAILURE=""
  rm -f "$failure"
  if uv run python "$RELEASE_PROOF_LIB/release_proof.py" anchor-twin --config "$CONFIG_LOCAL" \
      --twin-diff "$RELEASE_PROOF_LIB/../../scripts/twin_diff.py" --work "$WORK_DIR" \
      --record "$REHEARSAL_RECORD" --anchor-run-id "$anchor_run_id" --failure "$failure" --plan "$PLAN"; then
    ANCHOR_REBUILD_RUN_ID="$anchor_run_id"
    export ANCHOR_REBUILD_RUN_ID
    return 0
  fi
  RELEASE_PROOF_FAILURE="the twin proof after the anchor's rebuild did not pass"
  [[ ! -s "$failure" ]] || RELEASE_PROOF_FAILURE+=": $(<"$failure")"
  return 1
}

# The arguments of every re-check. The values come
# from this launch's shell, never from a record: the tags phase 88 gave its
# three runs and the full run ids it proved for them.
release_proof_live_args() {
  RELEASE_PROOF_LIVE_ARGS=(--config "$CONFIG_LOCAL" --run-day "$RUN_DAY" --image "$IMAGE_REF"
    --region "$REGION" --population-run-id "${POPULATION_RUN_ID:-}" --population-t "${POPULATION_T:-}"
    --population-rows "${POPULATION_TABLE_ROWS:-}" --plan "$PLAN")
  local tag run_id
  for tag in "${DRY_RUN_TAG:-}" "${CANDIDATE_RUN_TAG:-}" "${ANCHOR_RUN_TAG:-}"; do
    [[ -z "$tag" ]] || RELEASE_PROOF_LIVE_ARGS+=(--tag "$tag")
  done
  for run_id in "${DRY_RUN_RUN_ID:-}" "${CANDIDATE_REBUILD_RUN_ID:-}" "${ANCHOR_REBUILD_RUN_ID:-}"; do
    [[ -z "$run_id" ]] || RELEASE_PROOF_LIVE_ARGS+=(--run-id "$run_id")
  done
}

# Phase 89, directly before pmax-pack retention --apply, on a first install and
# an upgrade alike: the validation is read once and must be, byte for byte, the
# one phase 85 of this launch wrote (the sha256 the driver kept after phase 85).
# A link, other bytes or a record that is not phase 85's validated GO of this
# image ends the launch before any ALTER. The bytes it verified go to COPY, a
# new private file the apply reads in place of the persistent one. A plan
# prints the requirement.
release_proof_review_before_retention_apply() {
  local review="$1" copy="$2"
  if [[ "$PLAN" -eq 1 ]]; then
    echo "PLAN  phase 89 requires $review to be the validation phase 85 of this launch wrote, by its sha256, and gives the retention apply a private copy of the bytes it verified"
    return 0
  fi
  uv run python "$RELEASE_PROOF_LIB/release_proof.py" review-check --place 89 --review "$review" \
    --image "$IMAGE_REF" --review-sha256 "${REVIEW_VALIDATION_SHA256:-}" --copy "$copy" || \
    die "phase 89 stopped before the retention apply: $review is not the signed review validation phase 85 of this launch wrote"
}

# Phase 85, before the stop is shown: the re-check phase 89 makes again, so
# nobody is asked to approve a publication that is not this launch's any more.
release_proof_before_stop() {
  if release_proof_not_applicable; then
    return 0
  fi
  release_proof_live_args
  uv run python "$RELEASE_PROOF_LIB/release_proof.py" recheck --place 85 "${RELEASE_PROOF_LIVE_ARGS[@]}" || \
    die "phase 85 stopped: the live publication is not the one phase 75 of this launch checked"
}

# Phase 89, directly before pmax-pack retention --apply. A refusal ends the
# launch before any ALTER.
release_proof_before_retention_apply() {
  if release_proof_not_applicable; then
    return 0
  fi
  release_proof_live_args
  uv run python "$RELEASE_PROOF_LIB/release_proof.py" recheck --place 89 "${RELEASE_PROOF_LIVE_ARGS[@]}" || \
    die "phase 89 stopped before the retention apply: the live publication is not the one phase 75 of this launch checked"
}

# Phase 95, after its idle check and before the retry settings are written and
# the Scheduler resumes. A refusal ends the launch with the Scheduler paused
# and its retry settings as phase 60 left them.
release_proof_before_resume() {
  local records="$ROOT/deployments/$PROJECT" key review
  key="$(image_record_key "$IMAGE_REF")"
  review="$records/signed-review-validation-$key.json"
  if release_proof_not_applicable; then
    if [[ "$PLAN" -eq 1 ]]; then
      echo "PLAN  phase 95 requires $review to name the run phase 75 of this launch recorded as the one that published"
      return 0
    fi
    uv run python "$RELEASE_PROOF_LIB/release_proof.py" review-check --place 95 --review "$review" \
      --image "$IMAGE_REF" --review-sha256 "${REVIEW_VALIDATION_SHA256:-}" \
      --run-record "$(published_run_record_path)" --run-record-sha256 "${PUBLISHED_RUN_RECORD_SHA256:-}" || \
      die "phase 95 stopped before the resume, the Scheduler stays paused: the review is not of the run that published"
    return 0
  fi
  release_proof_live_args
  uv run python "$RELEASE_PROOF_LIB/release_proof.py" resume-check --place 95 "${RELEASE_PROOF_LIVE_ARGS[@]}" \
    --record "$records/rehearsal-evidence-$key.json" --review "$review" \
    --run-record "$(published_run_record_path)" \
    --run-record-sha256 "${PUBLISHED_RUN_RECORD_SHA256:-}" --verify-dataset "$DATASET_VERIFY" \
    --confirmed "$(retention_expected)" --record-sha256 "${REHEARSAL_RECORD_SHA256:-}" \
    --review-sha256 "${REVIEW_VALIDATION_SHA256:-}" || \
    die "phase 95 stopped before the resume, the Scheduler stays paused: the proof, the review or the live publication is not this launch's"
}
