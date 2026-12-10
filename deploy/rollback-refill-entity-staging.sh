#!/usr/bin/env bash
# Rollback step (ii): refill the nine stg_entities_* tables of the release
# rolled back to, one snapshot day at a time, oldest first, with that release's
# own nine staging statements. Operator-run only (docs/migrations/v2.2.0.md,
# "Rollback"); an agent never runs it with --apply (AGENTS.md). Plan mode is the
# default and touches nothing; --apply needs a terminal and the operator's
# typed yes, and there is no non-interactive route. Before the first statement
# it reads the Scheduler job and stops unless the job is PAUSED.
#
# Each statement deletes and reinserts exactly one snapshot_date of one
# stg_entities_* table from its raw entities_* table, for every account in
# raw, so re-running a day is safe. A failing statement stops the loop and
# prints what bq answered; the output names the days already done and the days
# not run.
set -euo pipefail
export CLOUDSDK_CORE_DISABLE_PROMPTS=1

usage() {
  cat >&2 <<'USAGE'
usage: deploy/rollback-refill-entity-staging.sh --project PROJECT --location LOCATION
         --checkout OLD_PRODUCT_ROOT --config OLD_CONFIG --day YYYY-MM-DD [--day ...]
         [--work-dir DIR] [--apply]
USAGE
  exit 2
}

die() {
  echo "rollback-refill: $*" >&2
  exit 1
}

PROJECT=""
LOCATION=""
CHECKOUT=""
CONFIG=""
WORK_DIR=""
APPLY=0
DAYS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --project) PROJECT="${2:-}"; shift 2 ;;
    --location) LOCATION="${2:-}"; shift 2 ;;
    --checkout) CHECKOUT="${2:-}"; shift 2 ;;
    --config) CONFIG="${2:-}"; shift 2 ;;
    --day) DAYS+=("${2:-}"); shift 2 ;;
    --work-dir) WORK_DIR="${2:-}"; shift 2 ;;
    --apply) APPLY=1; shift ;;
    --yes) die "--yes is not supported: --apply needs the operator's typed yes on a terminal" ;;
    *) usage ;;
  esac
done
[[ -n "$PROJECT" && -n "$LOCATION" && -n "$CHECKOUT" && -n "$CONFIG" ]] || usage
[[ "${#DAYS[@]}" -gt 0 ]] || die "name at least one missing snapshot day with --day"
[[ -f "$CHECKOUT/src/pmax_pack/manifest.yaml" && -f "$CHECKOUT/src/pmax_pack/runner.py" \
  && -f "$CHECKOUT/src/pmax_pack/config.py" ]] || \
  die "--checkout must name the product root of the release rolled back to"
[[ -f "$CONFIG" ]] || die "--config must name the config the rolled-back release runs with"
# Every path the operator passed is made absolute before any cd below.
CHECKOUT="$(cd "$CHECKOUT" && pwd)"
CONFIG="$(cd "$(dirname "$CONFIG")" && pwd)/$(basename "$CONFIG")"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
WORK_DIR="${WORK_DIR:-$(mktemp -d "${TMPDIR:-/tmp}/pmax-rollback-refill.XXXXXX")}"
mkdir -p "$WORK_DIR"
WORK_DIR="$(cd "$WORK_DIR" && pwd)"
SQL_DIR="$WORK_DIR/rollback-refill-sql"

# Oldest first, each day once; anything but a calendar date is refused.
SORTED_DAYS="$(cd "$ROOT" && uv run python - "${DAYS[@]}" <<'PY'
import sys
from datetime import date

days = set()
for text in sys.argv[1:]:
    try:
        days.add(date.fromisoformat(text))
    except ValueError:
        raise SystemExit(f"rollback-refill: not a YYYY-MM-DD day: {text!r}")
print(" ".join(day.isoformat() for day in sorted(days)))
PY
)" || exit 1
read -r -a DAYS <<<"$SORTED_DAYS"

# Render the nine statements with the old release's own runner and config
# parser, loaded from the checkout so the current release's code cannot stand
# in for it. The renderer is shared with phase 88's twin rehearsal; this
# helper always passes --target live and phase 88 always --target twin, so
# the twin route never reaches this script's apply path and this script never
# renders for the twin (deploy/lib/entity_staging_refill.py).
RENDERED="$(cd "$ROOT" && env -u PYTHONPATH PYTHONPYCACHEPREFIX="$WORK_DIR/rollback-refill-pycache" \
  uv run python "$ROOT/deploy/lib/entity_staging_refill.py" --checkout "$CHECKOUT" \
  --config "$CONFIG" --out-dir "$SQL_DIR" --first-day "${DAYS[0]}" --target live)" || \
  die "could not render the nine staging statements from $CHECKOUT"
read -r CONFIG_PROJECT MARTS REGION ENV_LABEL STEP_LINES _ <<<"$RENDERED"
[[ "$CONFIG_PROJECT" == "$PROJECT" ]] || die "--project $PROJECT does not match the config's project"
IFS=',' read -r -a STEPS <<<"$STEP_LINES"

SCHEDULER_READ=(gcloud scheduler jobs describe pmax-pack-daily --project="$PROJECT"
  --location="$REGION" --format="value(state)" --quiet)
if [[ "$APPLY" -eq 0 ]]; then
  echo "PLAN  rollback refill of ${#DAYS[@]} day(s), oldest first, nine statements each, into $PROJECT.$MARTS"
  echo "PLAN  rendered statements: $SQL_DIR"
  echo "PLAN  --apply first reads the Scheduler job and stops unless it answers PAUSED:"
  printf 'PLAN  '
  printf '%q ' "${SCHEDULER_READ[@]}"
  printf '\n'
else
  [[ -t 0 ]] || die "--apply needs the operator's typed yes on a terminal; there is no non-interactive route"
  read -r -p "Refill ${#DAYS[@]} day(s) of stg_entities_* in $PROJECT.$MARTS? Type yes: " answer
  [[ "$answer" == yes ]] || die "operator declined the refill"
  # Nothing may write these tables while they are refilled: the nightly job
  # must be paused, and a read that fails proves nothing.
  SCHEDULER_STATE="$("${SCHEDULER_READ[@]}")" || \
    die "could not read Scheduler job pmax-pack-daily; refusing to refill without proof it is paused"
  [[ "$SCHEDULER_STATE" == PAUSED ]] || \
    die "Scheduler job pmax-pack-daily is ${SCHEDULER_STATE:-in no state}, not PAUSED; pause it before the refill"
fi

DONE=()
ANSWER_FILE="$WORK_DIR/rollback-refill-bq-answer.txt"
for day in "${DAYS[@]}"; do
  for entry in "${STEPS[@]}"; do
    step="${entry%%:*}"
    cap="${entry##*:}"
    command=(bq --headless=true --project_id="$PROJECT" --location="$LOCATION" query
      --use_legacy_sql=false --maximum_bytes_billed="$cap"
      --label=app:pmax --label="env:$ENV_LABEL" --label="run_id:rollback-refill-$day"
      --label=stage:rollback-refill --parameter=as_of:DATE:"$day")
    if [[ "$APPLY" -eq 0 ]]; then
      printf 'PLAN  '
      printf '%q ' "${command[@]}"
      printf '< %s\n' "$SQL_DIR/$step.sql"
      continue
    fi
    # The rendered statement opens with a comment line; bq reads it from stdin.
    # bq prints its errors on stdout, so both streams are kept for a failure.
    if ! "${command[@]}" <"$SQL_DIR/$step.sql" >"$ANSWER_FILE" 2>&1; then
      remaining=()
      for later in "${DAYS[@]}"; do
        [[ " ${DONE[*]:-} " == *" $later "* ]] || remaining+=("$later")
      done
      echo "rollback-refill: bq answered:" >&2
      cat "$ANSWER_FILE" >&2
      echo "rollback-refill: STOPPED at $day ($step failed)" >&2
      echo "rollback-refill: days done: ${DONE[*]:-none}" >&2
      echo "rollback-refill: days not done (rerun them, oldest first): ${remaining[*]}" >&2
      exit 1
    fi
  done
  [[ "$APPLY" -eq 0 ]] || { DONE+=("$day"); echo "refilled $day"; }
done
[[ "$APPLY" -eq 0 ]] || echo "rollback-refill: days done: ${DONE[*]}"
