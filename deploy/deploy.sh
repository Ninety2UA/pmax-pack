#!/usr/bin/env bash
# Phase-gated deployment for pMax Performance Pack.
# Plan freely; live only under operator-written PMAX_CONFIRMED_PHASES; never --yes; 85-review never listed.
set -euo pipefail
umask 077

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PHASE_ROOT="$ROOT/deploy/phases"

usage() {
  cat >&2 <<'EOF'
usage: deploy.sh --project PROJECT --region REGION --config-uri gs://BUCKET/OBJECT \
  --credential-file PATH [--config-file PATH] [--plan] [--upgrade]
EOF
  exit 2
}

die() {
  echo "deploy: $*" >&2
  exit 1
}

# The exit handler, and with it the answer to a closed output: a write whose
# reader went away ends the pass through the handler, never by the signal
# alone, so the cleanups run. Inside the handler PIPE is ignored.
arm_exit_handler() {
  trap run_exit_cleanups EXIT
  trap 'exit 141' PIPE
}

# One EXIT handler runs every cleanup a pass registered, last registered first,
# so the removal of the work directory, registered first, runs last. The first
# registration arms the handler itself, and an EXIT trap that is set then and
# is not the handler becomes the first cleanup, so it still runs, last.
register_exit_cleanup() {
  local cleanup="$1" existing
  existing="$(trap -p EXIT)"
  if [[ "$existing" != *run_exit_cleanups* ]]; then
    EXIT_CLEANUPS=()
    if [[ -n "$existing" ]]; then
      eval "set -- ${existing#trap -- }"
      EXIT_CLEANUPS+=("$1")
    fi
    arm_exit_handler
  fi
  EXIT_CLEANUPS+=("$cleanup")
}

# The status the pass ends with is noted first and kept, with one exception:
# a launch that did not reach its last line never exits 0. Bash 3.2 enters
# this handler with status 0 when set -u ends the pass at an unset variable,
# and a signal can leave the status of an earlier command 0; such a launch
# exits 1, as its failed launch line says. Outside a launch LADDER_END_REACHED
# is unset and the status is kept. The timing lines of
# the steps and the phase still open are printed as failed before the cleanups
# run, the launch line after them. Each cleanup runs in a subshell, so one that
# calls die or exit ends only itself; one that fails prints its status and the
# others still run. Signals cannot cut the cleanups: INT, TERM, HUP and PIPE are
# ignored from here on, by the cleanups too. The timing lines and the failure
# notes are best effort: an output that cannot be written (a closed pipe, say)
# fails that write only, never stops a cleanup or changes the status.
run_exit_cleanups() {
  local status=$? index cleanup_status
  trap '' INT TERM HUP PIPE
  if [[ "$status" -eq 0 && "${LADDER_END_REACHED-}" == 0 ]]; then
    status=1
    echo "deploy: the launch ended before its last phase completed" >&2 || true
  fi
  ( timing_close_open "$status" ) || true
  index=${#EXIT_CLEANUPS[@]}
  while (( index > 0 )); do
    index=$((index - 1))
    cleanup_status=0
    ( eval "${EXIT_CLEANUPS[index]}" ) || cleanup_status=$?
    [[ "$cleanup_status" -eq 0 ]] || \
      echo "deploy: exit cleanup failed (exit $cleanup_status): ${EXIT_CLEANUPS[index]}" >&2 || true
  done
  ( timing_close_launch "$status" "${LADDER_END_REACHED:-0}" ) || true
  exit "$status"
}

# Timing lines of a live pass, on standard output:
#   TIMING <name> start=<UTC> end=<UTC> seconds=<n> result=ok|failed
# for the launch, each phase and each step of phase 88. What is open is a stack
# of name|epoch|UTC entries, so a step can hold steps of its own. Plan mode
# prints none. Never call these inside a command substitution.
timing_begin() {
  [[ "${PLAN:-0}" -eq 1 ]] && return 0
  [[ -n "${TIMING_OPEN+set}" ]] || TIMING_OPEN=()
  local now
  now="$(date -u '+%s|%Y-%m-%dT%H:%M:%SZ')"
  TIMING_OPEN+=("$1|$now")
}

# Closes the innermost open entry, which must be the one named.
timing_end() {
  [[ "${PLAN:-0}" -eq 1 ]] && return 0
  [[ -n "${TIMING_OPEN+set}" ]] || TIMING_OPEN=()
  local count=${#TIMING_OPEN[@]}
  [[ "$count" -gt 0 && "${TIMING_OPEN[count-1]%%|*}" == "$1" ]] || \
    die "timing: $1 is not the innermost open step"
  timing_print "${TIMING_OPEN[count-1]}" "$2"
  unset "TIMING_OPEN[count-1]"
}

timing_print() {
  local name="${1%%|*}" rest="${1#*|}" now
  now="$(date -u '+%s|%Y-%m-%dT%H:%M:%SZ')"
  printf 'TIMING %s start=%s end=%s seconds=%s result=%s\n' "$name" "${rest#*|}" "${now#*|}" \
    "$(( ${now%%|*} - ${rest%%|*} ))" "$2"
}

# At the exit: every open step and phase, innermost first, as failed. The
# launch stays open for timing_close_launch.
timing_close_open() {
  [[ "${PLAN:-0}" -eq 1 ]] && return 0
  [[ -n "${TIMING_OPEN+set}" ]] || TIMING_OPEN=()
  local count=${#TIMING_OPEN[@]}
  while [[ "$count" -gt 0 && "${TIMING_OPEN[count-1]%%|*}" != launch ]]; do
    timing_print "${TIMING_OPEN[count-1]}" failed
    unset "TIMING_OPEN[count-1]"
    count=$((count - 1))
  done
}

# timing_close_launch STATUS END_REACHED: ok only for a pass that reached its
# last line and exits 0. A pass a signal ended (TERM, HUP) can reach the exit
# with the status of an earlier command, 0 included, and is failed.
timing_close_launch() {
  [[ "${PLAN:-0}" -eq 1 ]] && return 0
  [[ -n "${TIMING_OPEN+set}" ]] || TIMING_OPEN=()
  local count=${#TIMING_OPEN[@]}
  [[ "$count" -gt 0 && "${TIMING_OPEN[0]%%|*}" == launch ]] || return 0
  timing_print "${TIMING_OPEN[0]}" "$([[ "$1" -eq 0 && "${2:-0}" == 1 ]] && echo ok || echo failed)"
  TIMING_OPEN=()
}

PROJECT=""
REGION=""
CONFIG_URI=""
CONFIG_FILE=""
CREDENTIAL_FILE=""
PLAN=0
UPGRADE=0
LADDER_END_REACHED=0

# The launch's time and the exit handler start before the first refusal, so a
# pass refused for its arguments still ends with its launch line. Plan mode,
# known only after the arguments are read, prints none.
TIMING_OPEN=()
timing_begin launch
EXIT_CLEANUPS=()
arm_exit_handler

while [[ $# -gt 0 ]]; do
  case "$1" in
    --project) PROJECT="${2:-}"; shift 2 ;;
    --region) REGION="${2:-}"; shift 2 ;;
    --config-uri) CONFIG_URI="${2:-}"; shift 2 ;;
    --config-file) CONFIG_FILE="${2:-}"; shift 2 ;;
    --credential-file) CREDENTIAL_FILE="${2:-}"; shift 2 ;;
    --plan) PLAN=1; shift ;;
    # --yes never authorized anything; it is refused outright.
    --yes) die "--yes is not supported: human-run phases need a TTY answer or PMAX_CONFIRMED_PHASES" ;;
    --upgrade) UPGRADE=1; shift ;;
    -h|--help) usage ;;
    *) usage ;;
  esac
done

[[ -n "$PROJECT" && -n "$REGION" && -n "$CONFIG_URI" && -n "$CREDENTIAL_FILE" ]] || usage
[[ "$REGION" == "europe-west1" ]] || die "region must be europe-west1"
[[ "$CONFIG_URI" == gs://*/* ]] || die "--config-uri must name a gs:// bucket object"
[[ -f "$CREDENTIAL_FILE" ]] || die "credential file is missing"
[[ -z "$CONFIG_FILE" || -f "$CONFIG_FILE" ]] || die "--config-file is missing"
# A signature or a confirmation in the environment would be older than the
# stop it has to answer.
for input in PMAX_SIGNED_REVIEW PMAX_ALERT_CONFIRMED PMAX_SKIPPED_ALERT_SILENT; do
  [[ -z "${!input:-}" ]] || \
    die "$input is no input of a launch: the signed review and the alert confirmation answer the stop this launch shows in phase 85; unset it"
done
# The signed review (85) is interactive or file-bound by nature: refuse a pre-confirmation
# before any phase runs, not at phase 85's turn.
case ",${PMAX_CONFIRMED_PHASES:-}," in
  *",85-review,"*) die "PMAX_CONFIRMED_PHASES must not list 85-review; signed review is interactive or file-bound" ;;
esac

CREDENTIAL_FILE="$(cd "$(dirname "$CREDENTIAL_FILE")" && pwd)/$(basename "$CREDENTIAL_FILE")"
if [[ -n "$CONFIG_FILE" ]]; then
  CONFIG_FILE="$(cd "$(dirname "$CONFIG_FILE")" && pwd)/$(basename "$CONFIG_FILE")"
fi
WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/pmax-pack-deploy.XXXXXX")"
PHASE_STATE="$WORK_DIR/phase-state.env"
CONFIG_LOCAL="$WORK_DIR/config.yaml"
register_exit_cleanup 'rm -rf "$WORK_DIR"'

export ROOT PROJECT REGION CONFIG_URI CONFIG_FILE CREDENTIAL_FILE PLAN UPGRADE
export WORK_DIR PHASE_STATE CONFIG_LOCAL
# No gcloud or bq call in the ladder may wait on a hidden prompt; an
# expired credential once held bq on a reauthentication prompt for most of a
# day. CLOUDSDK_CORE_DISABLE_PROMPTS sets the gcloud property core/disable_prompts,
# which the gcloud reference documents for gcloud only; gcloud leaves also pass
# --quiet. Every bq call passes --headless=true, the bq global flag for a session
# without user interaction (bq --help). Neither is documented to cover bq's
# reauthentication prompt, so the operator signs in fresh before a pass.
export CLOUDSDK_CORE_DISABLE_PROMPTS=1

# One live launch at a time works on the records of a project. The lock is the
# operating system's, on descriptor 9 of this shell: it ends with the launch,
# also with a killed one, and the file stays. A command that a killed launch
# left running holds it until that command ends. A plan takes no lock.
take_launch_lock() {
  [[ "$PLAN" -eq 0 ]] || return 0
  local folder="$ROOT/deployments/$PROJECT" status=0
  mkdir -p "$folder"
  [[ ! -L "$folder/launch.lock" ]] || die "deployments/$PROJECT/launch.lock is a link; remove it and launch again"
  exec 9>>"$folder/launch.lock"
  uv run python -c '
import fcntl

try:
    fcntl.flock(9, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    raise SystemExit(3) from None
' || status=$?
  case "$status" in
    0) ;;
    3) die "another launch is working on deployments/$PROJECT; this one read and changed nothing. Wait until the other has ended, then launch again" ;;
    *) die "could not take the launch lock deployments/$PROJECT/launch.lock" ;;
  esac
}

print_command() {
  printf 'PLAN  '
  printf '%q ' "$@"
  printf '\n'
}

run_cmd() {
  if [[ "$PLAN" -eq 1 ]]; then
    print_command "$@"
    return 0
  fi
  "$@" || die "phase command failed (exit $?): $*"
}

capture_cmd() {
  local target="$1"
  shift
  if [[ "$PLAN" -eq 1 ]]; then
    print_command "$@"
    printf -v "$target" '%s' "PLAN_VALUE"
    return 0
  fi
  local value
  value="$("$@")" || die "phase capture failed: $*"
  printf -v "$target" '%s' "$value"
}

# Whether a CLI answer is a refused read (permission or authentication). The
# numeric code counts only next to the words the CLIs print with it: a project,
# bucket or account name may hold "401" or "403" in a 404 answer.
# A lease is absent only when its failed describe answers with the SDK's
# not-found line for that very object and nothing else but known SDK warnings
# (deploy/lib/storage_absent.py, which the operator's check in
# docs/operations.md runs too). Both describes pin the standard console format
# so no line carries a timestamp. A refusal, another status, a second error or
# an unknown line stops the phase.
storage_answer_absent() {
  local url="$1" errors="$2" phase="$3" what="$4" status=0
  uv run python "$PHASE_ROOT/../lib/storage_absent.py" "$url" "$errors" || status=$?
  case "$status" in
    0) return 0 ;;
    3) die "$phase cannot read the $what: the read was refused (permission or authentication)" ;;
    *) die "$phase cannot prove the $what absent: storage describe failed" ;;
  esac
}

# A refusal (permission or authentication) in a failed read's answer. The
# answer is matched in the shell, so it is never written to a file.
answer_refused() {
  local restore result=1
  restore="$(shopt -p nocasematch)" || true
  shopt -s nocasematch
  [[ "$1" =~ (HTTP\ ?Error|HTTP|status|code|error)[^a-z0-9]{0,3}40[13]([^0-9]|$)|PERMISSION_DENIED|UNAUTHENTICATED|access\ denied|permission\ denied|does\ not\ have\ permission ]] && result=0
  eval "$restore"
  return "$result"
}

# lock_is_the_whole_failure STATUS STDOUT STDERR: whether a failed read's
# whole answer is the shared credential store's lock: nothing on standard
# output, no refusal, and every line of standard error the lock. gcloud can
# warn about a locked cache and go on to fail for another reason; such an
# answer is that other failure and is never read again.
lock_is_the_whole_failure() {
  local rest line seen=0
  [[ "$1" -ne 0 && -z "${2//[[:space:]]/}" ]] || return 1
  ! answer_refused "$3" || return 1
  rest="$3"$'\n'
  while [[ -n "$rest" ]]; do
    line="${rest%%$'\n'*}"
    rest="${rest#*$'\n'}"
    [[ -n "${line//[[:space:]]/}" ]] || continue
    [[ "$line" == *"database is locked"* ]] || return 1
    seen=1
  done
  [[ "$seen" -eq 1 ]]
}

# failed_read_outcome STDOUT STDERR: absent, refused or failed, for the two
# streams of a describe that failed, judged together in memory. Lines are
# joined, so "Not" and "found:" on two lines still read as one.
failed_read_outcome() {
  local answer restore absent=1
  answer="$(printf '%s %s' "$1" "$2" | tr -s '[:space:]' ' ')"
  if answer_refused "$answer"; then
    echo refused
    return 0
  fi
  restore="$(shopt -p nocasematch)" || true
  shopt -s nocasematch
  [[ "$answer" =~ (^|[^0-9])404([^0-9]|$)|not[\ _]?found ]] && absent=0
  eval "$restore"
  if [[ "$absent" -eq 0 ]]; then echo absent; else echo failed; fi
}

# A describe that fails is "absent" only when its answer proves a 404;
# any other failure (permission, network, quota) stops the phase instead of
# letting it create over a resource it could not read. Both streams are read:
# bq prints "BigQuery error in show operation: Not found: Dataset ..." on
# stdout, wrapped across lines, and gcloud prints its errors on stderr. A
# permission or authentication answer is checked first, because gcloud words a
# 403 as "does not have permission ... (or it may not exist)" and a quoted
# resource name may itself hold "404". Only use this for a describe whose CLI
# answers an absent resource with a 404; `gcloud iam service-accounts describe`
# answers PERMISSION_DENIED instead, so phase 40 lists service accounts.
# Standard output is held in memory and never printed or written: a describe
# can answer with private fields (a dataset's access entries) even when it
# fails. A refusal or failure shows only standard error.
# `resource_exists LABEL --outcome STATUS OUTCOME` judges a describe that
# already ran, by its exit status and failed_read_outcome's answer.
resource_exists() {
  local label="$1"
  shift
  local status=0 outcome="" answer="" errors="" errors_file
  if [[ "${1:-}" == --outcome ]]; then
    status="$2"
    outcome="$3"
  else
    errors_file="$(mktemp "${WORK_DIR:-${TMPDIR:-/tmp}}/describe.XXXXXX")"
    answer="$("$@" 2>"$errors_file")" || status=$?
    errors="$(<"$errors_file")"
    rm -f "$errors_file"
    [[ "$status" -ne 0 ]] || return 0
    outcome="$(failed_read_outcome "$answer" "$errors")"
  fi
  [[ "$status" -ne 0 ]] || return 0
  case "$outcome" in
    locked)
      die "could not read $label: the local credential store of gcloud and bq stayed locked (database is locked) through three attempts; close other gcloud and bq processes and run the pass again" ;;
    absent) return 1 ;;
    refused)
      [[ -z "$errors" ]] || echo "${errors:0:400}" >&2
      die "could not read $label: the read was refused (permission or authentication), which does not prove it absent" ;;
    *)
      [[ -z "$errors" ]] || echo "${errors:0:400}" >&2
      die "could not read $label: the read failed without proving it absent" ;;
  esac
}

capture_readonly() {
  local target="$1"
  shift
  local value
  value="$("$@")"
  printf -v "$target" '%s' "$value"
}

# Create the alert policy that has this display name, or update it in place
# when one exists. An optional earlier display name finds a policy created
# before a rename. A plan prints the list and the create. The first argument
# runs the write: run_cmd, or phase 40's iam_cmd, which hides principals.
upsert_alert_policy() {
  local writer="$1" display_name="$2" policy_file="$3" earlier_name="${4:-}"
  local _alert_policy_name
  capture_cmd _alert_policy_name gcloud monitoring policies list \
    --project="$PROJECT" --filter="displayName='$display_name'" \
    --limit=1 --format="value(name)" --quiet
  if [[ "$PLAN" -eq 0 && -z "$_alert_policy_name" && -n "$earlier_name" ]]; then
    capture_cmd _alert_policy_name gcloud monitoring policies list \
      --project="$PROJECT" --filter="displayName='$earlier_name'" \
      --limit=1 --format="value(name)" --quiet
  fi
  if [[ "$PLAN" -eq 1 || -z "$_alert_policy_name" ]]; then
    "$writer" gcloud monitoring policies create --project="$PROJECT" \
      --policy-from-file="$policy_file" --quiet
  else
    "$writer" gcloud monitoring policies update "$_alert_policy_name" \
      --project="$PROJECT" --policy-from-file="$policy_file" --quiet
  fi
}

confirm_human_phase() {
  local phase="$1"
  if [[ "$phase" == "85-review" ]]; then
    case ",${PMAX_CONFIRMED_PHASES:-}," in
      *",85-review,"*) \
        die "PMAX_CONFIRMED_PHASES must not list 85-review; signed review is interactive or file-bound" ;;
    esac
    # Phase 85 owns its stop and validates the signed artifact itself.
    return 0
  fi
  [[ "$PLAN" -eq 1 ]] && return 0
  # PMAX_CONFIRMED_PHASES is the operator's written, per-phase authorization
  # (comma-separated phase names) for non-interactive runs; anything not
  # listed stops the ladder here so an agent can never run it unasked.
  case ",${PMAX_CONFIRMED_PHASES:-}," in
    *",$phase,"*) return 0 ;;
  esac
  if [[ ! -t 0 ]]; then
    die "human-owned phase $phase needs the operator: list it in PMAX_CONFIRMED_PHASES or run interactively"
  fi
  local answer
  if [[ "$phase" == 95-resume ]]; then
    validate_alert_proof
    read -r -p "Did the failed-job email of the drill arrive, and none for its skipped execution? Type yes to resume: " answer
    [[ "$answer" == yes ]] || die "operator declined $phase"
    PMAX_ALERT_CONFIRMED=1
    PMAX_SKIPPED_ALERT_SILENT=1
    export PMAX_ALERT_CONFIRMED PMAX_SKIPPED_ALERT_SILENT
    return 0
  fi
  read -r -p "Run human-owned phase $phase? Type yes: " answer
  [[ "$answer" == "yes" ]] || die "operator declined $phase"
}

# No wait or takeover: the operator must finish every execution before DDL.
# Use the same completion-time rule as execution-poll.sh, including failures.
assert_ladder_idle() {
  local phase="$1"
  local reviewed="${2:-0}"
  local scheduler_state lease_body execution_states state classification
  local execution_rows_file="$WORK_DIR/idle-executions.json"
  # A rebuild into the verify datasets holds a lease of its own. A deployment
  # names its verify dataset itself, so there is no default to fall back to.
  [[ -n "${DATASET_VERIFY:-}" ]] || die "$phase cannot read the verify lease: DATASET_VERIFY is not set"
  local verify_lease="gs://$REPORT_BUCKET/lease-$DATASET_VERIFY.json"
  if [[ "$PLAN" -eq 1 ]]; then
    print_command gcloud scheduler jobs describe pmax-pack-daily \
      --project="$PROJECT" --location="$REGION" --format="value(state)" --quiet
    print_command gcloud storage objects describe "gs://$REPORT_BUCKET/lease.json" \
      --project="$PROJECT" --format=json --quiet
    print_command gcloud storage cat "gs://$REPORT_BUCKET/lease.json" \
      --project="$PROJECT" --quiet
    print_command gcloud storage objects describe "$verify_lease" \
      --project="$PROJECT" --format=json --quiet
    print_command gcloud storage cat "$verify_lease" \
      --project="$PROJECT" --quiet
    print_command gcloud run jobs executions list --job=pmax-pack-daily \
      --project="$PROJECT" --region="$REGION" --format=json --quiet
    echo "PLAN  $phase refuses unless PAUSED, no live lease, and every execution has a completion time"
    return 0
  fi
  capture_cmd scheduler_state gcloud scheduler jobs describe pmax-pack-daily \
    --project="$PROJECT" --location="$REGION" --format="value(state)" --quiet
  [[ "$scheduler_state" == PAUSED ]] || die "$phase requires a PAUSED Scheduler"
  if [[ "$reviewed" == 1 ]]; then
    [[ "${PMAX_MIGRATION_REVIEWED:-0}" == 1 ]] || \
      die "$phase requires PMAX_MIGRATION_REVIEWED=1 for phase 68"
  fi
  if CLOUDSDK_CORE_CONSOLE_LOG_FORMAT=standard gcloud storage objects describe "gs://$REPORT_BUCKET/lease.json" \
    --project="$PROJECT" --format=json --quiet >/dev/null 2>"$WORK_DIR/lease-read.err"; then
    capture_cmd lease_body gcloud storage cat "gs://$REPORT_BUCKET/lease.json" \
      --project="$PROJECT" --quiet
    uv run python - "$lease_body" <<'PY_IDLE_LEASE'
import json
import sys
from datetime import datetime, timezone

try:
    value = json.loads(sys.argv[1])
    expires = datetime.fromisoformat(value["expires_at"].replace("Z", "+00:00"))
    if expires.tzinfo is None:
        raise ValueError("missing timezone")
except (ValueError, KeyError, TypeError, AttributeError):
    raise SystemExit("cannot prove lease expired: invalid lease object") from None
if expires > datetime.now(timezone.utc):
    raise SystemExit("live lease: wait for its holder to finish before ladder DDL")
PY_IDLE_LEASE
  else
    storage_answer_absent "gs://$REPORT_BUCKET/lease.json" "$WORK_DIR/lease-read.err" "$phase" lease
  fi
  if CLOUDSDK_CORE_CONSOLE_LOG_FORMAT=standard gcloud storage objects describe "$verify_lease" \
    --project="$PROJECT" --format=json --quiet >/dev/null 2>"$WORK_DIR/verify-lease-read.err"; then
    capture_cmd lease_body gcloud storage cat "$verify_lease" --project="$PROJECT" --quiet
    uv run python - "$lease_body" <<'PY_IDLE_VERIFY_LEASE' || die "$phase refuses while the verify lease is held or unreadable"
import json
import sys
from datetime import datetime, timezone

try:
    value = json.loads(sys.argv[1])
    expires = datetime.fromisoformat(value["expires_at"].replace("Z", "+00:00"))
    if expires.tzinfo is None:
        raise ValueError("missing timezone")
except (ValueError, KeyError, TypeError, AttributeError):
    raise SystemExit("cannot prove the verify lease expired: invalid lease object") from None
if expires > datetime.now(timezone.utc):
    raise SystemExit("verify lease held: a rebuild into the verify datasets is running; "
                     "wait for its holder to finish or for the lease to expire")
PY_IDLE_VERIFY_LEASE
  else
    storage_answer_absent "$verify_lease" "$WORK_DIR/verify-lease-read.err" "$phase" "verify lease"
  fi
  run_cmd gcloud run jobs executions list --job=pmax-pack-daily \
    --project="$PROJECT" --region="$REGION" --format=json --quiet >"$execution_rows_file"
  execution_states="$(uv run python - "$execution_rows_file" <<'PY_IDLE_EXECUTIONS'
import json
import sys
from pathlib import Path

try:
    rows = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    if not isinstance(rows, list):
        raise ValueError("not a list")
    seen = set()
    for row in rows:
        status = row.get("status", row)
        if not isinstance(status, dict):
            raise ValueError("invalid execution status")
        completion = status.get("completionTime")
        if completion is None:
            completion = ""
        if not isinstance(completion, str):
            raise ValueError("invalid execution completion time")
        fields = [completion]
        for key in ("succeededCount", "failedCount"):
            value = status.get(key)
            if value is None:
                fields.append("")
            elif type(value) is int and value >= 0:
                fields.append(str(value))
            elif isinstance(value, str) and value and all("0" <= digit <= "9" for digit in value):
                fields.append(value)
            else:
                raise ValueError("invalid execution count")
        # Classify identical triples once, after validating every row.
        state = "execution\t" + "\t".join(str(value) for value in fields)
        if state not in seen:
            print(state)
            seen.add(state)
except (OSError, ValueError, TypeError, AttributeError):
    raise SystemExit("cannot prove every execution complete: invalid execution list") from None
PY_IDLE_EXECUTIONS
)" || die "$phase cannot prove every execution complete"
  # shellcheck source=phases/execution-poll.sh
  # shellcheck disable=SC1091
  source "$PHASE_ROOT/execution-poll.sh"
  while IFS= read -r state; do
    [[ -n "$state" ]] || continue
    classification="$(classify_execution_state "${state#*$'\t'}")" || \
      die "$phase execution classifier failed"
    case "$classification" in
      SUCCESS|FAILED) ;;
      RUNNING) die "$phase refuses a running execution without a completion time" ;;
      *) die "$phase execution classifier returned an empty or invalid result" ;;
    esac
  done <<<"$execution_states"
}

# capture_cmd for a read of this machine only (git, a local file), which a
# plan runs as well.
capture_local() {
  local target="$1"
  shift
  local value
  value="$("$@")" || die "phase capture failed: $*"
  printf -v "$target" '%s' "$value"
}

# The anchor checkout against rollback-anchor.txt: its HEAD is the recorded
# private or public source commit, it has no tracked or untracked change, and
# the record names a digest; verify_anchor_digest then compares that digest
# with the image the Job ran before the upgrade. The first three read only
# this machine. A plan prints them, unless the caller passes "local": phase 00
# loads the checkout's config parser next, so its plan runs them too and
# prints only the comparison with the Job's image, a live read.
verify_anchor_checkout() {
  local record="$ROOT/deployments/$PROJECT/rollback-anchor.txt"
  local binding checkout_changes
  if [[ "$PLAN" -eq 1 && "${1:-}" != local ]]; then
    print_command git -C "${PMAX_ANCHOR_CHECKOUT:-<anchor-product-root>}" rev-parse HEAD
    print_command git -C "${PMAX_ANCHOR_CHECKOUT:-<anchor-product-root>}" status --porcelain --untracked-files=all
    echo "PLAN  require anchor HEAD to match a recorded private or public source commit"
    ANCHOR_SOURCE_COMMIT=PLAN_COMMIT
    ANCHOR_SOURCE_KIND=PLAN_SOURCE
    ANCHOR_DIGEST=PLAN_DIGEST
  else
    [[ -f "$record" ]] || die "rollback-anchor.txt must record the anchor digest and source commit"
    capture_local ANCHOR_SOURCE_COMMIT git -C "$PMAX_ANCHOR_CHECKOUT" rev-parse HEAD
    binding="$(uv run python - "$record" "$ANCHOR_SOURCE_COMMIT" <<'PY_ANCHOR_IDENTITY'
import re
import sys
from pathlib import Path

values = {}
for line in Path(sys.argv[1]).read_text(encoding="utf-8").splitlines():
    key, separator, value = line.partition("=")
    if separator:
        if key.strip() in values:
            raise SystemExit("rollback anchor has duplicate identity fields")
        values[key.strip()] = value.strip()
private = values.get("anchor_source_commit", "")
public = values.get("anchor_public_commit", "")
if not re.fullmatch(r"[0-9a-f]{40}", private):
    raise SystemExit("rollback anchor source commit is missing or invalid")
if public and not re.fullmatch(r"[0-9a-f]{40}", public):
    raise SystemExit("rollback anchor public commit is invalid")
if sys.argv[2] == private:
    kind = "private"
elif public and sys.argv[2] == public:
    kind = "public"
else:
    raise SystemExit("anchor source commit does not match rollback-anchor.txt")
digest = values.get("anchor_digest", "")
if not digest or any(character.isspace() for character in digest):
    raise SystemExit("rollback anchor digest is missing or invalid")
print(f"{digest}\t{kind}")
PY_ANCHOR_IDENTITY
)" || die "anchor source commit verification failed"
    IFS=$'\t' read -r ANCHOR_DIGEST ANCHOR_SOURCE_KIND <<<"$binding"
    capture_local checkout_changes git -C "$PMAX_ANCHOR_CHECKOUT" status --porcelain --untracked-files=all
    [[ -z "$checkout_changes" ]] || die "anchor checkout must be clean: tracked or untracked changes found"
    [[ "$PLAN" -eq 0 ]] || \
      echo "CHECK  anchor checkout: HEAD is the $ANCHOR_SOURCE_KIND source commit rollback-anchor.txt records, no tracked or untracked change"
  fi
  export ANCHOR_SOURCE_COMMIT ANCHOR_SOURCE_KIND ANCHOR_DIGEST
  verify_anchor_digest
}

# The anchor is the release that was live before the upgrade, so
# rollback-anchor.txt must name the image the Job ran then: the Job's own image
# until phase 50 deploys the candidate, and the image phase 25 recorded in
# previous-image.txt once the Job runs the candidate or an earlier candidate of
# this upgrade that never resumed. The candidate is the launch's own image as
# the ladder reads it: a launch that reuses the continuation's image
# names no PMAX_IMAGE_REF, and before phase 50 it has no IMAGE_REF either. The
# earlier candidates are read from the continuation file itself: phase 00 runs
# this before phase 25 prepares, and a launch that names another image or
# forces a build resolves no continuation image. Read-only.
verify_anchor_digest() {
  local job_image pre_upgrade candidate
  candidate="$(ladder_image_ref)"
  local pointer="$ROOT/deployments/$PROJECT/previous-image.txt"
  capture_cmd job_image gcloud run jobs describe pmax-pack-daily --project="$PROJECT" \
    --region="$REGION" --format="value(spec.template.spec.template.spec.containers[0].image)" --quiet
  if [[ "$PLAN" -eq 1 ]]; then
    echo "PLAN  require rollback-anchor.txt anchor_digest to equal the pre-upgrade image: the Job's image, or previous-image.txt once the Job runs the candidate"
    echo "PLAN  printed only, compared on the launch: the anchor digest against the Job's image, a live read"
    return 0
  fi
  if [[ -n "$candidate" && "$job_image" == "$candidate" ]]; then
    [[ -s "$pointer" && ! -L "$pointer" ]] || \
      die "the Job runs the candidate and previous-image.txt is missing: the pre-upgrade image is unknown"
    pre_upgrade="$(<"$pointer")"
  elif ladder_chain_member "$job_image"; then
    [[ -s "$pointer" && ! -L "$pointer" ]] || \
      die "the Job runs $job_image, an earlier candidate of this upgrade that never resumed, and previous-image.txt is missing, empty or a link: the pre-upgrade image is unknown"
    pre_upgrade="$(<"$pointer")"
  else
    pre_upgrade="$job_image"
  fi
  [[ "$pre_upgrade" == *@sha256:* ]] || die "the pre-upgrade image is not digest-pinned: $pre_upgrade"
  [[ "$ANCHOR_DIGEST" == "$pre_upgrade" ]] || \
    die "rollback-anchor.txt anchor_digest is not the image the Job ran before the upgrade ($pre_upgrade)"
}

operator_wait_now() {
  date -u +%s
}

operator_wait_sleep() {
  sleep "$1"
}

# Refuse links again at open time in case either name changed since the poll began.
operator_wait_sha256() {
  uv run python - "$1" <<'PY_OPERATOR_FILE'
import hashlib
import os
from pathlib import Path
import stat
import sys

path = Path(sys.argv[1])
try:
    folder = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    fd = os.open(path.name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=folder)
    if stat.S_ISREG(os.fstat(fd).st_mode):
        with os.fdopen(fd, "rb") as stream:
            digest = hashlib.file_digest(stream, "sha256")
            if digest.digest() != hashlib.sha256().digest():
                print(digest.hexdigest())
except FileNotFoundError:
    pass
except OSError:
    sys.exit(f"deploy: cannot safely read {path}")
PY_OPERATOR_FILE
}

# wait_for_operator_files DEADLINE_EPOCH READY_COMMAND PATH...
# On success the caller checks the files it takes against OPERATOR_WAIT_SHA256
# in argument order. Never carry a sample across a failed readiness check.
wait_for_operator_files() {
  (( $# >= 3 )) || return 1
  local deadline="$1" ready="$2" interval="${PMAX_TEST_OPERATOR_WAIT_SECONDS:-5}"
  shift 2
  local utc now progress path index digest error="" seen=$'\n' checked=0
  local -a previous=() missing=("$@")
  OPERATOR_WAIT_SHA256=()
  if [[ "${PLAN:-0}" == 1 ]]; then
    printf 'PLAN  wait for %s\n' "$@"
    return
  fi

  utc="$(utc_times "$deadline")" || return 1
  for path in "$@"; do
    printf 'WAIT  %s until %s\n' "$path" "$utc" || return 1
  done
  now="$(operator_wait_now)" || return 1
  progress=$((now + 300))
  while (( now < deadline )); do
    if (( now >= progress )); then
      printf '%d minutes left until %s\n' "$(((deadline - now + 59) / 60))" "$utc" || return 1
      progress=$((now + 300))
    fi

    # Check every name before reading even the first file.
    for path in "$@"; do
      if [[ -L "${path%/*}" || -L "$path" ]]; then
        printf 'deploy: refusing link in operator path %s\n' "$path" >&2
        return 1
      fi
    done
    missing=()
    index=0
    for path in "$@"; do
      digest=""
      if [[ -f "$path" && -s "$path" ]]; then
        digest="$(operator_wait_sha256 "$path")" || return 1
      fi
      if [[ -z "$digest" || "$digest" != "${previous[index]-}" ]]; then
        missing+=("$path")
      fi
      previous[index]="$digest"
      index=$((index + 1))
    done
    if (( ${#missing[@]} == 0 )); then
      # Command substitution isolates a check that calls die. Capture only
      # stderr. In this condition a failing command does not end READY_COMMAND,
      # so it must return or die on each failure itself.
      checked=1
      if error="$("$ready" 2>&1 >/dev/null)"; then
        now="$(operator_wait_now)" || return 1
        (( now < deadline )) || break
        # shellcheck disable=SC2034 # Read by the caller.
        OPERATOR_WAIT_SHA256=("${previous[@]}")
        return 0
      fi
      error="${error%%$'\n'*}"
      if [[ -n "$error" && "$seen" != *$'\n'"$error"$'\n'* ]]; then
        printf '%s\n' "$error" >&2 || return 1
        seen+="$error"$'\n'
      fi
      previous=()
      now="$(operator_wait_now)" || return 1
      (( now < deadline )) || break
    fi
    operator_wait_sleep "$interval" || return 1
    now="$(operator_wait_now)" || return 1
  done

  if (( ${#missing[@]} )); then
    for path in "${missing[@]}"; do
      printf 'deploy: deadline %s reached waiting for stable file %s\n' "$utc" "$path" >&2
    done
  fi
  if (( checked )); then
    printf 'deploy: deadline %s reached; the check of the files that came: %s\n' "$utc" \
      "${error:-it ended too late}" >&2
  fi
  return 1
}

capture_retention_operator() {
  local cli_account
  capture_cmd cli_account env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= \
    gcloud config get account --quiet
  RETENTION_OPERATOR_IMPERSONATION=""
  RETENTION_OPERATOR_ADC_VERIFIED=false
  if [[ "$PLAN" -eq 1 ]]; then
    echo "PLAN  refuse unless the CLI account is the operator phase 00 read and its login gives a token within 15 seconds; the token is discarded"
    echo "PLAN  verify user ADC with oauth2.googleapis.com/tokeninfo; refuse unless its principal matches the CLI account"
    RETENTION_OPERATOR_ACCOUNT=PLAN_OPERATOR
  else
    [[ -n "$cli_account" && "$cli_account" != '(unset)' && \
       "$cli_account" != "$RUNTIME_SA" ]] || \
      die "retention operator account must be set and differ from the runtime service account"
    [[ ! "$cli_account" =~ [[:space:]] ]] || die "retention operator account is invalid"
    [[ "$cli_account" == "${OPERATOR_IDENTITY:-}" ]] || \
      die "the active gcloud account is not the operator this launch started with; activate that account again (gcloud config set account) and launch again"
    # The account can be active with a login that has run out. The token goes
    # nowhere: neither this shell nor Python reads it.
    env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= uv run python -c '
import subprocess
import sys

try:
    answer = subprocess.run(["gcloud", "auth", "print-access-token", sys.argv[1], "--quiet"], timeout=15,
                            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
except subprocess.TimeoutExpired:
    raise SystemExit("gcloud gave no token within 15 seconds") from None
sys.exit(1 if answer.returncode else 0)
' "$cli_account" || \
      die "the gcloud login of the operator gives no token; run gcloud auth login and launch again"
    env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= PMAX_RETENTION_CLI_ACCOUNT="$cli_account" \
      uv run python - <<'PY_ADC' || die "the application default credentials are not the operator's; run gcloud auth application-default login and launch again"
# RETENTION_ADC_PRINCIPAL
# The one copy of the user-credential check lives in the package; a live
# pmax-pack retention --apply runs it again. The ladder adds the comparison
# with the gcloud CLI account. The token stays inside that function.
import os

from pmax_pack.retention import verify_operator_credentials

try:
    principal = verify_operator_credentials().principal
except ValueError as exc:
    raise SystemExit(str(exc)) from None
if principal.casefold() != os.environ["PMAX_RETENTION_CLI_ACCOUNT"].casefold():
    raise SystemExit("retention: ADC principal differs from the CLI account")
PY_ADC
    RETENTION_OPERATOR_ACCOUNT="$cli_account"
    RETENTION_OPERATOR_ADC_VERIFIED=true
  fi
  export RETENTION_OPERATOR_ACCOUNT RETENTION_OPERATOR_IMPERSONATION RETENTION_OPERATOR_ADC_VERIFIED
}

# The settings phase 50 deploys the Job with, read by the deploy and by the
# comparison so a changed value can never be taken for a match.
# JOB_TIMEOUT_SECONDS is JOB_TASK_TIMEOUT as the describe reports it.
job_settings() {
  JOB_TASKS=1
  JOB_MAX_RETRIES=0
  JOB_TASK_TIMEOUT=1h
  JOB_TIMEOUT_SECONDS=3600
  JOB_MEMORY=2Gi
  JOB_ENV_VARS="PMAX_CONFIG=$CONFIG_URI,PMAX_REPORT_BUCKET=$REPORT_BUCKET,PMAX_IMAGE_DIGEST=$IMAGE_REF,GOOGLE_ADS_CONFIGURATION_FILE_PATH=/secrets/google-ads.yaml,OTEL_SDK_DISABLED=true"
}

# job_state_matches JSON [ENDING]: whether one describe of the Job shows the
# whole state phase 50's deploy leaves. A field that is missing, null, of
# another type or ambiguous is a difference. The line it prints names the
# settings that differ, never their values, and ends with ENDING.
job_state_matches() {
  uv run python - "$1" "$IMAGE_REF" "$RUNTIME_SA" "$PMAX_ENV" "$JOB_ENV_VARS" \
    "$SECRET_NAME" "$SECRET_VERSION" "$PROJECT" "${PROJECT_NUMBER:-}" \
    "$JOB_TASKS" "$JOB_MAX_RETRIES" "$JOB_TIMEOUT_SECONDS" "$JOB_MEMORY" "${2:-}" <<'PY_JOB_STATE'
from __future__ import annotations

import json
import re
import sys

(job_text, image, service_account, env, env_vars, secret_name, secret_version, project,
 project_number, tasks, max_retries, timeout_seconds, memory, ending) = sys.argv[1:]
# The --set-env-vars value: NAME=VALUE pairs joined by commas.
wanted_env = dict(pair.split("=", 1) for pair in env_vars.split(","))
secret_names = {secret_name, f"projects/{project}/secrets/{secret_name}"}
if project_number:
    secret_names.add(f"projects/{project_number}/secrets/{secret_name}")
# Set by a deploy with --breakglass; every later deploy removes it.
BREAKGLASS = "run.googleapis.com/binary-authorization-breakglass"


def generation(value: object) -> int | None:
    """A positive whole number, as a number or as its digits; anything else is None."""
    if isinstance(value, int) and not isinstance(value, bool):
        return value if value > 0 else None
    if isinstance(value, str) and re.fullmatch(r"[1-9][0-9]*", value):
        return int(value)
    return None


def default_mode(holder: dict, key: str) -> bool:
    """Cloud Run's file mode default: the key left out, 0 or 0444."""
    if key not in holder:
        return True
    value = holder[key]
    return isinstance(value, int) and not isinstance(value, bool) and value in (0, 0o444)


def string_map(value: object) -> bool:
    """Labels and annotations: an object whose keys and values are all strings."""
    return isinstance(value, dict) and all(isinstance(key, str) and isinstance(item, str)
                                           for key, item in value.items())


def differences(job: dict) -> list[str]:
    execution = job["spec"]["template"]["spec"]
    task = execution["template"]["spec"]
    labels = job["metadata"]["labels"]
    (container,) = task["containers"]
    (volume,) = task["volumes"]
    (mount,) = container["volumeMounts"]
    env_list = container["env"]
    source = volume["secret"]
    found = []
    # --labels adds to the labels a job holds and removes none, so the deploy
    # sets app and env and the comparison asks for those two only.
    if not string_map(labels) or labels.get("app") != "pmax" or labels.get("env") != env:
        found.append("labels")
    # A spec that matches proves nothing unless Cloud Run applied it: the job
    # must report one Ready condition, True, for the generation it holds.
    status = job["status"]
    ready = [item for item in status["conditions"] if item["type"] == "Ready"]
    observed = generation(status.get("observedGeneration"))
    if (len(ready) != 1 or ready[0].get("status") != "True" or observed is None
            or observed != generation(job["metadata"].get("generation"))):
        found.append("readiness")
    # Annotations, where present, are a map of strings; anything else is a
    # difference, never read as "no breakglass" or "no alias".
    annotations = job["metadata"].get("annotations", {})
    if not string_map(annotations):
        found.append("annotations")
    elif BREAKGLASS in annotations:
        found.append("breakglass")
    # gcloud names a secret of another project through an alias in this
    # annotation; the deploy sets none for its own secret and prunes unused ones.
    template_metadata = job["spec"]["template"].get("metadata", {})
    template_annotations = template_metadata.get("annotations", {})
    if not string_map(template_annotations):
        found.append("template annotations")
    elif template_annotations.get("run.googleapis.com/secrets"):
        found.append("secret alias")
    if str(execution.get("taskCount")) != tasks:
        found.append("task count")
    if str(task.get("maxRetries")) != max_retries:
        found.append("retries")
    if str(task.get("timeoutSeconds")) != timeout_seconds:
        found.append("timeout")
    if task.get("serviceAccountName") != service_account:
        found.append("service account")
    if container.get("image") != image:
        found.append("image")
    # The command is left out, or the empty list a cleared override reads as.
    elif container.get("command", []) != [] or container.get("args") != ["run"]:
        found.append("command and arguments")
    elif (container.get("resources") or {}).get("limits", {}).get("memory") != memory:
        found.append("memory")
    if (len(env_list) != len(wanted_env)
            or any(set(item) != {"name", "value"} for item in env_list)
            or {item["name"]: item["value"] for item in env_list} != wanted_env):
        found.append("environment")
    items = source.get("items")
    if (not volume.get("name") or source.get("secretName") not in secret_names
            or [(item.get("key"), item.get("path")) for item in items] != [(secret_version, "google-ads.yaml")]
            or not default_mode(source, "defaultMode") or not all(default_mode(item, "mode") for item in items)):
        found.append("secret volume")
    elif ((mount.get("name"), mount.get("mountPath")) != (volume["name"], "/secrets")
            or "subPath" in mount):
        found.append("secret mount")
    return found


# Any field of the wrong type or shape fails a lookup here and is a difference.
try:
    found = differences(json.loads(job_text))
except (ValueError, KeyError, TypeError, AttributeError):
    found = ["shape"]
if found:
    print("job state differs (" + ", ".join(found) + ")" + ending)
    sys.exit(1)
PY_JOB_STATE
}

# Whether the config object holds the bytes of this launch's local copy, read
# between two describes that show one generation, kept in
# CONFIG_GENERATION_READ. Anything else ends the launch.
read_config_generation() {
  local object_before object_after
  capture_cmd object_before gcloud storage objects describe "$CONFIG_URI" --project="$PROJECT" \
    --format="json(name,bucket,generation,updateTime)" --quiet
  if [[ "$PLAN" -eq 1 ]]; then
    print_command gcloud storage cat "$CONFIG_URI" --project="$PROJECT" --quiet
  else
    run_cmd gcloud storage cat "$CONFIG_URI" --project="$PROJECT" --quiet \
      >"$WORK_DIR/config-confirmed.yaml"
  fi
  capture_cmd object_after gcloud storage objects describe "$CONFIG_URI" --project="$PROJECT" \
    --format="json(name,bucket,generation,updateTime)" --quiet
  [[ "$PLAN" -eq 0 ]] || return 0
  CONFIG_GENERATION_READ="$(uv run python - "$object_before" "$object_after" \
    "$CONFIG_LOCAL" "$WORK_DIR/config-confirmed.yaml" <<'PY_CONFIG_OBJECT'
import json
import sys
from pathlib import Path

try:
    generation = str(json.loads(sys.argv[1])["generation"])
    generation_after = str(json.loads(sys.argv[2])["generation"])
except (ValueError, KeyError, TypeError):
    raise SystemExit("config object generation is missing or invalid") from None
if not generation.isdigit() or int(generation) < 1:
    raise SystemExit("config object generation is missing or invalid")
if generation != generation_after:
    raise SystemExit("config object generation changed during verification; restart preflight")
if Path(sys.argv[3]).read_bytes() != Path(sys.argv[4]).read_bytes():
    raise SystemExit("config object content changed since preflight; restart with the current config")
print(generation)
PY_CONFIG_OBJECT
)" || die "could not record the config object generation"
}

# The preview of the live retention apply, in RETENTION_PREVIEW, and the sha256
# of its change list in RETENTION_SHOWN_SHA256. RECORD, when given, is the
# apply's record: what the apply would refuse about the operator, the idle
# ladder, the lease or a change outside its inventory refuses here too.
read_retention_preview() {
  local phase="$1" record="${2:-}"
  local -a command=(env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= "PMAX_CONFIG=$CONFIG_LOCAL"
    uv run pmax-pack retention)
  [[ -z "$record" ]] || command+=(--record "$record")
  if [[ "$PLAN" -eq 1 ]]; then
    print_command "${command[@]}"
    RETENTION_PREVIEW=""
    RETENTION_SHOWN_SHA256='<sha256 the preview prints for its change list>'
    return 0
  fi
  RETENTION_PREVIEW="$("${command[@]}")" || die "$phase stopped: the retention preview was refused; its own line says why"
  RETENTION_SHOWN_SHA256="$(sed -n 's/^retention changes sha256: //p' <<<"$RETENTION_PREVIEW")"
  [[ "$RETENTION_SHOWN_SHA256" =~ ^[0-9a-f]{64}$ ]] || \
    die "$phase stopped: the retention preview printed no sha256 of its change list"
}

# Whether the observation log still holds what it held before the upgrade: its
# reading now, in OBSERVATION_AFTER, against the first reading of the
# generation. Only an upgrade has one.
read_observation_floor() {
  local phase="$1"
  if [[ "$PLAN" -eq 1 ]]; then
    print_command bq --headless=true --project_id="$PROJECT" --location="$BIGQUERY_LOCATION" --format=json query \
      --use_legacy_sql=false "$OBSERVATION_SQL"
    return 0
  fi
  [[ -n "${OBSERVATION_PASS1_RECORD:-}" && -f "$OBSERVATION_PASS1_RECORD" && ! -L "$OBSERVATION_PASS1_RECORD" ]] || \
    die "first-pass observation baseline is missing"
  capture_cmd OBSERVATION_AFTER bq --headless=true --project_id="$PROJECT" --location="$BIGQUERY_LOCATION" \
    --format=json query --use_legacy_sql=false "$OBSERVATION_SQL"
  uv run python - "$OBSERVATION_PASS1_RECORD" "$OBSERVATION_AFTER" <<'PY_OBSERVATION_FLOOR' || \
    die "$phase stopped: the observation log holds less than before the upgrade"
import json
import sys
from pathlib import Path

before = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))[0]
after = json.loads(sys.argv[2])[0]
for key in ("row_count", "observed_days"):
    if int(after[key]) < int(before[key]):
        raise SystemExit(f"observation log regressed: {key}")
if str(after.get("latest_observed_day") or "") < str(before.get("latest_observed_day") or ""):
    raise SystemExit("observation log regressed: latest_observed_day")
PY_OBSERVATION_FLOOR
}

# The READY_COMMAND of the wait: whether the operator's two logins work now.
# Its one line on standard error is for the person who signs in again.
operator_login_works() {
  local reason
  reason="$(capture_retention_operator 2>&1 >/dev/null)" && return 0
  reason="${reason%%$'\n'*}"
  reason="${reason#deploy: }"
  echo "the files are there and the launch waits for a working login of $OPERATOR_IDENTITY (${reason%%;*}): run gcloud auth login and gcloud auth application-default login as that account, and make it the active one; the launch then goes on by itself" >&2
  return 1
}

# The operator folder goes into the launch's folder in one rename, before
# either file is judged, so no later launch can meet it.
take_operator_folder() {
  mv "$ROOT/deployments/$PROJECT/operator" "$LAUNCH_FOLDER/operator"
}

# The exit cleanup of phase 85, by how far it came.
operator_stop_on_exit() {
  case "${OPERATOR_STOP:-}" in
    checks) echo "deploy: the launch ended before its stop: neither the retention apply nor the resume ran, no approval was asked for and no signature was used" >&2 ;;
    shown | waiting)
      [[ "$OPERATOR_STOP" == shown ]] || take_operator_folder
      echo "deploy: the launch ended at its stop: neither the retention apply nor the resume ran, no signature was used and the Scheduler stays paused; launch again for a new stop" >&2 ;;
  esac
}

# The tree of the product folder at HEAD, empty when git cannot say.
product_tree_at_head() {
  git -C "$ROOT" rev-parse HEAD:./ 2>/dev/null || true
}

# assert_launch_code PHASE: the files this launch runs are still the ones it
# started with: the product folder at HEAD and, where phase 25 or 50 found the
# build inputs committed, those inputs. Asked with the state check, after the
# wait or the prompt of the stop, and before each later phase file is read.
assert_launch_code() {
  [[ "$PLAN" -eq 0 ]] || return 0
  [[ -n "${LAUNCH_PRODUCT_TREE:-}" && "$(product_tree_at_head)" == "$LAUNCH_PRODUCT_TREE" ]] || \
    die "$1 stopped: the product folder at HEAD is not the one this launch started from; check that commit out or launch again"
  [[ -z "${LADDER_SOURCE_TREE:-}" ]] || _ladder_continuation check_inputs >/dev/null || \
    die "$1 stopped: files of the product folder changed since this launch started; put them back or launch again"
}

# check_alert_policy PHASE DISPLAY_NAME LABEL: the alert policy of that name is
# enabled and notifies this launch's channel, as phase 90 wrote it. The API
# leaves enabled unset on some reads; only a true counts.
check_alert_policy() {
  local phase="$1" name="$2" label="$3" policy_json
  capture_cmd policy_json gcloud monitoring policies list \
    --project="$PROJECT" --filter="displayName='$name'" \
    --limit=1 --format="json(name,enabled,notificationChannels)" --quiet
  [[ "$PLAN" -eq 0 ]] || return 0
  uv run python - "$policy_json" "${PMAX_NOTIFICATION_CHANNEL:-}" "$PROJECT" "${PROJECT_NUMBER:-}" "$label" <<'PY_POLICY_STATE' || \
    die "$phase stopped: the $label alert policy is not as phase 90 left it; something outside this launch changed it; find out what, then launch again"
import json
import sys

policy_text, channel, project, number, label = sys.argv[1:]


def named(value):
    """A channel with the project's number read as its id: the API takes both."""
    prefix = f"projects/{number}/"
    return f"projects/{project}/" + value[len(prefix):] if number and value.startswith(prefix) else value


try:
    (policy,) = json.loads(policy_text)
    found = {"enabled": policy.get("enabled") is True,
             "notification channel": bool(channel)
             and named(channel) in [named(item) for item in policy.get("notificationChannels", [])]}
except (ValueError, TypeError, AttributeError):
    found = {"missing": False}
different = [name for name, same in found.items() if not same]
if different:
    raise SystemExit(f"{label} alert policy differs (" + ", ".join(different) + ")")
PY_POLICY_STATE
}

# assert_launch_state PHASE: before the stop is shown, directly before the
# retention apply and before the resume, what this launch checked and set up
# earlier is still in place: its UTC day, the operator and both logins, the Job
# as phase 50 left it, the config object as phase 65 recorded it, the Scheduler
# paused and as phase 60 set it, both alert policies as phase 90 left them, and
# the launch's own code. It repairs nothing and names what differs, never
# a value.
assert_launch_state() {
  local phase="$1" job_json scheduler_json
  local after="something outside this launch changed it; find out what, then launch again"
  assert_launch_day "$phase"
  capture_retention_operator
  capture_cmd job_json gcloud run jobs describe pmax-pack-daily \
    --project="$PROJECT" --region="$REGION" --format=json --quiet
  read_config_generation
  capture_cmd scheduler_json gcloud scheduler jobs describe pmax-pack-daily \
    --project="$PROJECT" --location="$REGION" --format=json --quiet
  check_alert_policy "$phase" 'pMax pack failed job' failed-job
  check_alert_policy "$phase" 'pMax pack missed daily run' missed-night
  if [[ "$PLAN" -eq 1 ]]; then
    echo "PLAN  $phase refuses unless the Job, the config object, the Scheduler, both alert policies and the product folder at HEAD are as this launch left them, on the UTC day it started"
    return 0
  fi
  job_settings
  job_state_matches "$job_json" || die "$phase stopped: the Job is not as phase 50 left it; $after"
  [[ "$CONFIG_GENERATION_READ" == "${CONFIG_GENERATION:-}" ]] || \
    die "$phase stopped: the config object has another generation than phase 65 recorded; $after"
  uv run python - "$scheduler_json" "$JOB_SCHEDULE" "$ACCOUNT_TIMEZONE" "$JOB_URI" "$INVOKER_SA" <<'PY_SCHEDULER_STATE' || \
    die "$phase stopped: the Scheduler job is not as phase 60 left it; $after"
import json
import sys

job_text, schedule, time_zone, uri, caller = sys.argv[1:]
try:
    job = json.loads(job_text)
    target = job.get("httpTarget") or {}
    found = {"state": job.get("state") == "PAUSED", "schedule": job.get("schedule") == schedule,
             "time zone": job.get("timeZone") == time_zone, "target": target.get("uri") == uri,
             "method": target.get("httpMethod") == "POST",
             "caller": (target.get("oauthToken") or {}).get("serviceAccountEmail") == caller}
except (ValueError, AttributeError):
    found = {"shape": False}
different = [name for name, same in found.items() if not same]
if different:
    raise SystemExit("Scheduler job differs (" + ", ".join(different) + ")")
PY_SCHEDULER_STATE
  assert_launch_code "$phase"
}

retention_expected() {
  if [[ "${STORAGE:-}" == incremental ]]; then
    printf never
  else
    printf '%s' "${RETENTION_EXPECTED:-$((REPORTING_WINDOW_DAYS + 1))}"
  fi
}

image_record_key() {
  local key="${1##*@}"
  printf '%s' "${key//:/-}"
}

ladder_image_ref() {
  printf '%s' "${PMAX_IMAGE_REF:-${LADDER_CONTINUATION_IMAGE_REF:-${IMAGE_REF:-}}}"
}

alert_proof_path() {
  local image key
  image="$(ladder_image_ref)"
  key="$(image_record_key "$image")"
  [[ -n "$image" && "$image" == *@* && "$key" != */* ]] || die "alert-proof requires an immutable image digest"
  printf '%s/deployments/%s/alert-proof-%s.json' "$ROOT" "$PROJECT" "$key"
}

alert_submission_path() {
  printf '%s/deployments/%s/alert-submission-%s.json' "$ROOT" "$PROJECT" "$(image_record_key "$1")"
}

skipped_proof_path() {
  printf '%s/deployments/%s/lease-drill-evidence-%s-pass1.json' "$ROOT" "$PROJECT" "$(image_record_key "$1")"
}

require_alert_generation() {
  [[ "${LADDER_GENERATION:-}" =~ ^[a-f0-9]{32}$ ]] || die "alert-proof requires an active ladder generation"
}

alert_record_generation() {
  uv run python - "$1" <<'PY_ALERT_GENERATION'
import json
from pathlib import Path
import sys
path = Path(sys.argv[1])
try:
    value = json.loads(path.read_text()) if path.exists() else {}
    if not isinstance(value, dict):
        raise ValueError("record")
    print(value.get("generation") or "NONE")
except (OSError, ValueError):
    raise SystemExit("alert evidence record is malformed") from None
PY_ALERT_GENERATION
}

archive_alert_record() {
  [[ "$PLAN" -eq 0 ]] || return 0
  [[ -e "$1" || -L "$1" ]] || return 0
  require_alert_generation
  local generation
  generation="$(alert_record_generation "$1")" || die "cannot read alert evidence for archive"
  [[ "$generation" != "$LADDER_GENERATION" ]] || return 0
  _ladder_continuation archive_alert "$1" >/dev/null || die "could not archive prior alert evidence"
}

# Call only after the replacement has been fully written and validated beside
# the current record. A retry can reuse an identical archive after interruption
# and writes again one that a cut left short.
replace_alert_record() {
  archive_alert_record "$1"
  uv run python - "$2" "$1" <<'PY_ALERT_REPLACE'
from pathlib import Path
import sys
Path(sys.argv[1]).replace(sys.argv[2])
PY_ALERT_REPLACE
}

# validate_alert_proof [RECORD]: phase 90 names the record it prepared and
# keeps the sha256 of its bytes in ALERT_PROOF_SHA256. Every later call reads
# the recorded proof and refuses a link or other bytes than those.
validate_alert_proof() {
  local record image kept="${ALERT_PROOF_SHA256:-}"
  require_alert_generation
  [[ -z "${1:-}" ]] || kept=any
  [[ -n "$kept" ]] || die "phase 90 of this launch recorded no alert-proof"
  record="${1:-$(alert_proof_path)}"
  [[ -f "$record" && ! -L "$record" ]] || die "alert-proof is missing or a link"
  image="$(ladder_image_ref)"
  # The sha256 of the bytes checked here, which the resume mark and the
  # completion record of phase 95 bind (_ladder_continuation, resume_evidence).
  ALERT_PROOF_SHA256="$(uv run python - "$record" "$image" "$LADDER_GENERATION" \
    "$(image_record_key "$image")" "$kept" <<'PY_ALERT_VALIDATE'
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sys

try:
    data = Path(sys.argv[1]).read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    if sys.argv[5] not in ("any", digest):
        raise SystemExit("alert-proof holds other bytes than the proof phase 90 of this launch recorded")
    value = json.loads(data)
    if (not isinstance(value, dict) or value.get("image_digest") != sys.argv[2]
            or value.get("generation") != sys.argv[3]):
        raise ValueError("digest")
    for key in ("failed_execution_id", "skipped_execution_id", "skipped_run_id"):
        if not isinstance(value.get(key), str) or not value[key].strip():
            raise ValueError(key)
    times = [datetime.fromisoformat(value[key].replace("Z", "+00:00"))
             for key in ("skipped_observed_at", "submitted_at", "recorded_at")]
    if any(stamp.tzinfo is None for stamp in times):
        raise ValueError("timezone")
    if not times[0] <= times[1] <= times[2] <= datetime.now(timezone.utc):
        raise ValueError("order")
    directory = Path(sys.argv[1]).parent
    digest_key = sys.argv[4]
    submission = json.loads((directory / f"alert-submission-{digest_key}.json").read_text(encoding="utf-8"))
    skipped = json.loads((directory / f"lease-drill-evidence-{digest_key}-pass1.json").read_text(encoding="utf-8"))
    for provenance, fields in (
        (submission, ("failed_execution_id", "submitted_at")),
        (skipped, ("skipped_execution_id", "skipped_run_id", "skipped_observed_at")),
    ):
        if (not isinstance(provenance, dict) or provenance.get("image_digest") != sys.argv[2]
                or provenance.get("generation") != sys.argv[3]):
            raise ValueError("provenance digest")
        if any(provenance.get(key) != value[key] for key in fields):
            raise ValueError("provenance mismatch")
except (OSError, ValueError, TypeError, KeyError, AttributeError):
    raise SystemExit("alert-proof is invalid for this digest, generation or its timestamps") from None
print(digest)
PY_ALERT_VALIDATE
)" || return 1
  export ALERT_PROOF_SHA256
}

# How this launch takes its approval: "terminal" asks for the review in phase
# 85 and for the confirmation in phase 95, "wait" waits at the stop for the two
# operator files, and "proof" ends there, because a live action is not listed.
launch_stop_mode() {
  if [[ -t 0 ]]; then
    echo terminal
    return 0
  fi
  case ",${PMAX_CONFIRMED_PHASES:-}," in *",89-retention,"*) ;; *) echo proof; return 0 ;; esac
  case ",${PMAX_CONFIRMED_PHASES:-}," in *",95-resume,"*) echo wait ;; *) echo proof ;; esac
}

# utc_times EPOCH...: each time as UTC text, on one line.
utc_times() {
  uv run python -c '
from datetime import datetime, timezone
import sys
print(*(datetime.fromtimestamp(int(value), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") for value in sys.argv[1:]))' "$@"
}

# The latest time a launch still waits: 23:55 UTC of the day it started.
launch_day_end() {
  uv run python -c '
from datetime import datetime, timezone
import sys
day = datetime.fromisoformat(sys.argv[1]).replace(hour=23, minute=55, tzinfo=timezone.utc)
print(int(day.timestamp()))' "$LAUNCH_DAY"
}

# On a terminal nothing else ends the launch at the time its stop named.
assert_answer_in_time() {
  [[ "$PLAN" -eq 0 && "$(launch_stop_mode)" == terminal ]] || return 0
  (( $(operator_wait_now) < $(launch_day_end) )) || \
    die "$1 stopped: it is past 23:55 UTC of $LAUNCH_DAY, the end this launch's stop named; launch again after midnight UTC"
}

# The limit of the wait at the stop.
operator_wait_minutes() {
  printf '%s' "${PMAX_OPERATOR_WAIT_MINUTES:-240}"
}

# Phase 90, after its idle check and before its drill: while the alert of an
# earlier failed execution is open Google adds a new failure to it and sends no
# email, so nobody could confirm one. The policy closes it after about 50
# minutes. The wait ends 60 after the last execution that completed without
# success in the list the idle check wrote, an earlier drill among them.
wait_for_closed_alert() {
  local due now until
  if [[ "$PLAN" -eq 1 ]]; then
    echo "PLAN  wait until 60 minutes after the last execution of that list that completed without success"
    return 0
  fi
  due="$(uv run python - "$WORK_DIR/idle-executions.json" <<'PY_LAST_FAILURE'
from datetime import datetime
import json
from pathlib import Path
import sys

due = 0
for row in json.loads(Path(sys.argv[1]).read_text(encoding="utf-8")):
    status = row.get("status", row)
    if int(status.get("succeededCount") or 0) == 1 and int(status.get("failedCount") or 0) == 0:
        continue
    due = max(due, int(datetime.fromisoformat(status["completionTime"]).timestamp()) + 3601)
print(due)
PY_LAST_FAILURE
)" || die "phase 90 cannot tell when the last execution failed"
  now="$(operator_wait_now)"
  (( now < due )) || return 0
  until="$(utc_times "$due")"
  (( due < $(launch_day_end) )) || \
    die "90-alert stopped before its drill: the alert of the last failed execution can be open until $until, past the end of this launch's day; launch again after midnight UTC"
  echo "phase 90: an execution failed less than 60 minutes ago and its alert can still be open; waiting until $until, then the drill runs"
  while (( now < due )); do
    operator_wait_sleep "$((due - now < 60 ? due - now : 60))"
    now="$(operator_wait_now)"
  done
}

assert_launch_day() {
  if [[ "$PLAN" -eq 1 ]]; then return 0; fi
  local today
  today="$(date -u +%Y-%m-%d)"
  [[ "$today" == "${LAUNCH_DAY:-}" ]] || \
    die "$1 stopped: this launch belongs to the UTC day ${LAUNCH_DAY:-not set} and today is $today; launch again, its approval then counts for the new day"
}

# Phase 00, once the config is read: what every live launch needs for the
# phases after its migration, so a missing input ends it before any write.
check_launch_inputs() {
  local left mode wait operator="deployments/$PROJECT/operator"
  # The launch that records a finished rollback confirms no phase and ends at phase 10.
  [[ -z "${PMAX_ROLLED_BACK_TO:-}" ]] || return 0
  if [[ "$PLAN" -eq 1 ]]; then
    echo "PLAN  a launch requires PMAX_RETENTION_CONFIRMED=$RETENTION_EXPECTED and PMAX_NOTIFICATION_CHANNEL, and no $operator folder of an earlier launch"
    return 0
  fi
  [[ ! -e "$ROOT/$operator" && ! -L "$ROOT/$operator" ]] || \
    die "$operator is left from an earlier launch; no launch reads it. Move it into that launch's folder under deployments/$PROJECT/launches or remove it, then launch again"
  [[ "${PMAX_RETENTION_CONFIRMED:-}" == "$RETENTION_EXPECTED" ]] || \
    die "a launch requires PMAX_RETENTION_CONFIRMED=$RETENTION_EXPECTED; phase 88 rehearses that value and phase 89 applies it"
  [[ -n "${PMAX_NOTIFICATION_CHANNEL:-}" ]] || die "a launch requires PMAX_NOTIFICATION_CHANNEL, for the alert drill of phase 90"
  wait="$(operator_wait_minutes)"
  [[ "$wait" =~ ^[1-9][0-9]{0,3}$ && "$wait" -le 1440 ]] || \
    die "PMAX_OPERATOR_WAIT_MINUTES must be a whole number from 1 to 1440"
  mode="$(launch_stop_mode)"
  if [[ "$mode" == terminal ]]; then
    case ",${PMAX_CONFIRMED_PHASES:-}," in
      *",95-resume,"*) die "on a terminal 95-resume is confirmed at its own prompt, once the alert email has arrived; leave it out of PMAX_CONFIRMED_PHASES" ;;
    esac
    echo "This launch asks on this terminal for the signed review in phase 85 and for the alert confirmation in phase 95."
  elif [[ "$mode" == wait ]]; then
    echo "This launch waits at its stop in phase 85 for the signed review and the alert confirmation, $wait minutes at most."
  else
    echo "Proof-only launch: 89-retention and 95-resume are not both listed, so it makes every proof, shows its stop in phase 85 and ends there. Neither the retention apply nor the resume runs."
  fi
  left=$((($(launch_day_end) - $(date -u +%s)) / 60))
  [[ "$left" -gt 0 ]] || left=0
  echo "One launch stays inside one UTC day: $left minutes are left until 23:55 UTC of $LAUNCH_DAY."
  [[ "$left" -ge 45 ]] || \
    echo "This launch will reach its stop with little or no time left to sign; a launch after midnight UTC has the whole day."
}

record_skipped_execution() {
  local record
  record="$(skipped_proof_path "$IMAGE_REF")"
  local rows="$WORK_DIR/skipped-run.json"
  local sql="SELECT run_id, status FROM \`$PROJECT.$DATASET_OPS.runs\` WHERE event_ts >= TIMESTAMP_SUB(TIMESTAMP(@phase_started_at), INTERVAL 1 HOUR) AND event = 'EXITED' AND (ENDS_WITH(run_id, @owner_run_id) OR ENDS_WITH(run_id, @contender_run_id)) QUALIFY ROW_NUMBER() OVER (PARTITION BY run_id ORDER BY event_ts DESC) = 1"
  if [[ "$PLAN" -eq 0 ]]; then
    require_alert_generation
  fi
  # The read expects the owner and the contender run, two rows. bq prints at most
  # --max_rows rows and drops the rest silently; three lets an extra row reach
  # the two-row check below.
  local -a skipped_query=(bq --headless=true --project_id="$PROJECT" --location="$BIGQUERY_LOCATION" --format=json query --use_legacy_sql=false
    --max_rows=3 --maximum_bytes_billed=10737418240 --label=app:pmax --label="env:$PMAX_ENV"
    --label="run_id:ladder-75-$RUN_DAY" --label=stage:ladder-75
    --parameter=phase_started_at:TIMESTAMP:"$LEASE_PHASE_STARTED_AT"
    --parameter=owner_run_id::"$OWNER_RUN_ID" --parameter=contender_run_id::"$CONTENDER_RUN_ID" "$sql")
  if [[ "$PLAN" -eq 1 ]]; then
    print_command "${skipped_query[@]}"
    echo "PLAN  keep the SKIPPED execution evidence at $record"
    return 0
  fi
  run_cmd "${skipped_query[@]}" >"$rows"
  local prepared
  prepared="$(uv run python - "$rows" "$record" "$IMAGE_REF" "$OWNER_RUN_ID" "$OWNER_EXECUTION" \
    "$CONTENDER_RUN_ID" "$CONTENDER_EXECUTION" "$LADDER_GENERATION" <<'PY_SKIPPED_RECORD'
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sys
import uuid

rows = json.loads(Path(sys.argv[1]).read_text())
if not isinstance(rows, list) or len(rows) != 2 or sorted(row.get("status", "") for row in rows) != ["SKIPPED", "SUCCESS"]:
    raise SystemExit("the SKIPPED execution evidence requires one SUCCESS and one SKIPPED")
skip = next(row for row in rows if row["status"] == "SKIPPED")
pairs = ((sys.argv[4], sys.argv[5]), (sys.argv[6], sys.argv[7]))
names = [execution for suffix, execution in pairs if isinstance(skip.get("run_id"), str) and skip["run_id"].endswith(suffix)]
if len(names) != 1 or not names[0]:
    raise SystemExit("the SKIPPED run does not bind exactly one drill execution")
record = {"image_digest": sys.argv[3], "generation": sys.argv[8], "skipped_execution_id": names[0],
          "skipped_run_id": skip["run_id"], "skipped_observed_at": datetime.now(timezone.utc).isoformat()}
path = Path(sys.argv[2])
path.parent.mkdir(parents=True, exist_ok=True)
temporary = path.with_name(".skipped-" + uuid.uuid4().hex)
data = (json.dumps(record, indent=2, sort_keys=True) + "\n").encode("utf-8")
with temporary.open("xb") as stream:
    temporary.chmod(0o600)
    stream.write(data)
print(hashlib.sha256(data).hexdigest(), temporary)
PY_SKIPPED_RECORD
)" || die "could not prepare the SKIPPED execution evidence"
  # Phase 90 of this launch takes the record with these bytes only.
  SKIPPED_PROOF_SHA256="${prepared%% *}"
  export SKIPPED_PROOF_SHA256
  replace_alert_record "$record" "${prepared#* }"
}

# The generation of the ladder and its observation baselines. This state is local
# operator evidence; it contains no credentials and is never shell-evaluated.
_ladder_continuation() {
  uv run python - "$1" "$ROOT/deployments/$PROJECT" "$PROJECT" "$REGION" \
    "${PMAX_IMAGE_REF:-}" "${PMAX_FORCE_BUILD:-0}" \
    "${UPGRADE:-0}" "${2:-}" "${LADDER_GENERATION:-}" "${@:3}" <<'PY_LADDER'
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import subprocess
import uuid

action, directory, project, region, requested, force, upgrade, value, generation, *extras = sys.argv[1:]
directory = Path(directory)
path = directory / "ladder-continuation.json"
base = f"{region}-docker.pkg.dev/{project}/pmax-pack/pmax-pack@sha256:"
# The evidence a resume names: the alert proof, the operator's confirmation
# time and the observation gate, with the sha256 of the alert proof's bytes
# validate_alert_proof checked and of the gate's bytes phase 95 wrote (empty
# on a first install, which has no gate).
RESUME_FIELDS = ("alert_proof_record", "alert_confirmed_at", "observation_gate_record",
                 "alert_proof_sha256", "observation_gate_sha256")
SHA256 = re.compile(r"[0-9a-f]{64}")


def refuse(message):
    raise SystemExit(message)


def image_reference(image):
    """Whether IMAGE is a digest-pinned image of this deployment's repository."""
    return (isinstance(image, str) and image.startswith(base)
            and re.fullmatch(r"[A-Za-z0-9]+", image[len(base):]) is not None)


def image_key(image):
    if not isinstance(image, str) or not image.startswith(base):
        refuse(f"PMAX_IMAGE_REF must be a digest-pinned image in {base.split('@')[0]}")
    digest = image[len(base):]
    if not re.fullmatch(r"[A-Za-z0-9]+", digest):
        refuse("invalid continuation image digest")
    return "sha256-" + digest


def baseline_path(state, number):
    image = state["image_ref"]
    key = image_key(image) if image else "pending"
    return directory / f"observation-before-{key}-{state['generation']}-pass{number}.json"


def read_continuation_record(record_path):
    try:
        record = json.loads(record_path.read_text())
    except (OSError, ValueError):
        refuse("ladder continuation state is malformed")
    if not isinstance(record, dict):
        refuse("ladder continuation state is malformed")
    return record


def load():
    if path.is_symlink():
        refuse("continuation state must not be a symlink")
    if not path.exists():
        return None
    state = read_continuation_record(path)
    if (not isinstance(state, dict) or state.get("version") != 1
            or state.get("project") != project or state.get("region") != region
            or type(state.get("pass_number")) is not int or state["pass_number"] not in (1, 2)
            or type(state.get("upgrade")) is not bool
            or not re.fullmatch(r"[a-f0-9]{32}", str(state.get("generation", "")))
            or not isinstance(state.get("baselines"), dict) or "image_ref" not in state
            or not isinstance(state.get("archived_alert_records", []), list)
            or not all(isinstance(item, str) and item for item in state.get("archived_alert_records", []))):
        refuse("ladder continuation state is malformed")
    if state.get("image_ref") is not None:
        image_key(state["image_ref"])
    # The images this upgrade deployed and never resumed, or on a first
    # install the images an earlier generation of it bound, which its own Job
    # may still run. A continuation written before the list existed has none;
    # anything else that is not a list of image references is refused, never
    # read as an empty list.
    chain = state.get("chain_candidates", [])
    if not isinstance(chain, list) or not all(image_reference(item) for item in chain):
        refuse("ladder continuation chain_candidates is not a list of image references")
    mark = state.get("deploy_mark")
    if mark is not None and (
            not isinstance(mark, dict) or set(mark) != {"state", "image", "previous"}
            or mark["state"] not in ("pending", "deployed") or not image_reference(mark["image"])
            or mark["image"] != state["image_ref"]
            or not (mark["previous"] is None or (isinstance(mark["previous"], str) and mark["previous"]
                                                 and not any(c.isspace() for c in mark["previous"])))):
        refuse("ladder continuation deploy mark is malformed")
    resume = state.get("resume_mark")
    if resume is not None and (
            not isinstance(resume, dict) or set(resume) != {"image", "generation", *RESUME_FIELDS}
            or resume["image"] != state["image_ref"] or resume["generation"] != state["generation"]
            or not all(isinstance(resume[field], str) and not re.search(r"[|\n]", resume[field])
                       for field in RESUME_FIELDS)
            or not SHA256.fullmatch(resume["alert_proof_sha256"])
            or not (SHA256.fullmatch(resume["observation_gate_sha256"]) if state["upgrade"]
                    else resume["observation_gate_sha256"] == "")):
        refuse("ladder continuation resume mark is malformed")
    # A rollback the launch found done: the Job back on the image from before
    # the upgrade and the Scheduler running. Only an upgrade has one.
    rolled_back = state.get("abandoned")
    if rolled_back is not None and (
            not isinstance(rolled_back, dict) or set(rolled_back) != {"anchor", "recorded_at"}
            or not state["upgrade"] or not isinstance(rolled_back["anchor"], str)
            or "@sha256:" not in rolled_back["anchor"] or any(c.isspace() for c in rolled_back["anchor"])
            or not isinstance(rolled_back["recorded_at"], str) or not rolled_back["recorded_at"]):
        refuse("ladder continuation abandoned record is malformed")
    for number, name in state["baselines"].items():
        if number not in ("1", "2") or name != baseline_path(state, int(number)).name:
            refuse("invalid continuation observation baseline path")
        candidate = directory / name
        if candidate.is_symlink() or not candidate.is_file():
            refuse("continuation observation baseline is missing or unsafe")
    return state


def completed(state, mark=None):
    """Whether the current completion record of the image of STATE completes
    its generation. A record of another generation does not; one of this
    generation must be whole and name this image and the generation's source
    commit as the next anchor candidate and, on an upgrade, hold its
    observation gate, or the launch stops. With MARK, the resume mark of
    STATE, the record must name the evidence the mark names, or the launch
    stops and the mark stays."""
    if state is None or not state["image_ref"]:
        return False
    resume = directory / f"resume-evidence-{image_key(state['image_ref'])}.json"
    if resume.is_symlink():
        refuse(f"invalid continuation completion evidence: {resume.name} is a link")
    if not resume.exists():
        return False
    record = read_continuation_record(resume)
    if not isinstance(record, dict) or record.get("image_digest") != state["image_ref"] or record.get("resumed") is not True:
        refuse("invalid continuation completion evidence")
    if record.get("generation") != state["generation"]:
        return False
    # A record written before the source commit was kept holds an empty one.
    problem = completion_problem(record, state["image_ref"], state["generation"],
                                 state.get("repository_head_commit") or "", gate=state["upgrade"])
    if problem:
        refuse(f"invalid continuation completion evidence: {resume.name} {problem}")
    problem = evidence_problem(record, mark) if mark is not None else None
    if problem:
        refuse(f"the completion record {resume.name} {problem} the resume mark names; the mark is kept")
    return True


def abandoned(state):
    """Whether a launch found this generation rolled back."""
    return state is not None and state.get("abandoned") is not None


def unfinished(state):
    return state is not None and not completed(state) and not abandoned(state)


COMPLETION_FIELDS = ("image_digest", "generation", "resumed", "resumed_at", "alert_proof_record",
                     "alert_confirmed_at", "next_anchor_candidate")
# A record written before the evidence was bound by its bytes holds only the
# gate of an upgrade; this release writes the hash of the alert proof and, on
# an upgrade, the gate's path and hash beside it.
GATE_FIELDS = ("observation_gate", "observation_gate_record", "observation_gate_sha256")
OPTIONAL_COMPLETION_FIELDS = ("alert_proof_sha256", *GATE_FIELDS)


def timestamp(text):
    """Whether TEXT is an ISO-8601 time with a zone."""
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).tzinfo is not None
    except (AttributeError, TypeError, ValueError):
        return False


def regular_record(record_path, what):
    """The JSON object in RECORD_PATH, a regular file and not a link."""
    if record_path.is_symlink() or not record_path.is_file():
        refuse(f"{what} {record_path.name} is missing, a link or not a file")
    try:
        record = json.loads(record_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        refuse(f"{what} {record_path.name} does not parse")
    if not isinstance(record, dict):
        refuse(f"{what} {record_path.name} is not a record")
    return record


def hashed_record(record_path, what):
    """(the JSON object in RECORD_PATH, the sha256 of the bytes it was parsed
    from): a regular file and not a link, read once."""
    if record_path.is_symlink() or not record_path.is_file():
        refuse(f"{what} {record_path.name} is missing, a link or not a file")
    try:
        data = record_path.read_bytes()
        record = json.loads(data)
    except (OSError, ValueError):
        refuse(f"{what} {record_path.name} does not parse")
    if not isinstance(record, dict):
        refuse(f"{what} {record_path.name} is not a record")
    return record, hashlib.sha256(data).hexdigest()


def triple(reading):
    """Whether READING is one observation triple, by the rules of
    check_triple."""
    return (isinstance(reading, dict)
            and all(type(reading.get(field)) in (int, str) and re.fullmatch(r"[0-9]+", str(reading[field]))
                    for field in ("row_count", "observed_days"))
            and (reading.get("latest_observed_day") is None
                 or (isinstance(reading["latest_observed_day"], str)
                     and re.fullmatch(r"\d{4}-\d{2}-\d{2}", reading["latest_observed_day"]))))


def gate_problem(gate, image, generation):
    """What keeps GATE from being phase 95's observation gate of IMAGE against
    the first-pass baseline of GENERATION: its before, active and after
    readings whole triples, and the after reading below the first-pass one
    in nothing, as phase 95 checks it; None when nothing does."""
    first = f"observation-before-{image_key(image)}-{generation}-pass1.json"
    if (not isinstance(gate, dict) or gate.get("image_digest") != image or gate.get("no_regression") is not True
            or not all(isinstance(gate.get(name), dict) for name in ("before", "active", "after"))):
        return "is not an observation gate of this image that found no regression"
    if not all(triple(gate[name]) for name in ("before", "active", "after")):
        return "holds a before, active or after reading that is not an observation triple"
    before, after = gate["before"], gate["after"]
    if (any(int(after[field]) < int(before[field]) for field in ("row_count", "observed_days"))
            or (after.get("latest_observed_day") or "") < (before.get("latest_observed_day") or "")):
        return "holds an after reading below its first-pass reading"
    if not isinstance(gate.get("baseline_path"), str) or Path(gate["baseline_path"]).name != first:
        return f"does not gate against {first}, the first-pass baseline of this generation"
    return None


def completion_problem(record, image, generation, commit, gate=None):
    """What keeps RECORD from being the whole completion record of the resume
    of IMAGE in GENERATION, whose next rollback anchor candidate is IMAGE built
    from COMMIT; None when nothing does. GATE True asks for the observation
    gate of an upgrade, False for none, None takes either."""
    if not isinstance(record, dict):
        return "is not a record"
    missing = [name for name in COMPLETION_FIELDS if name not in record]
    unknown = sorted(set(record) - set(COMPLETION_FIELDS) - set(OPTIONAL_COMPLETION_FIELDS))
    if missing or unknown:
        return "lacks " + ", ".join(missing) if missing else "holds unknown fields " + ", ".join(unknown)
    if record["image_digest"] != image or record["generation"] != generation or record["resumed"] is not True:
        return "names another image or generation, or no resume"
    candidate = record["next_anchor_candidate"]
    if not isinstance(candidate, dict) or set(candidate) != {"anchor_digest", "anchor_source_commit"}:
        return "holds no next anchor candidate of an anchor digest and a source commit"
    if candidate["anchor_digest"] != image or candidate["anchor_source_commit"] != commit:
        return (f"names the next anchor {candidate['anchor_digest']} at {candidate['anchor_source_commit']}, "
                f"not {image} at {commit or 'no commit'}, the commit this generation recorded")
    proof = record["alert_proof_record"]
    if not isinstance(proof, str) or Path(proof).name != f"alert-proof-{image_key(image)}.json":
        return "names no alert proof of this image"
    if not timestamp(record["resumed_at"]) or not timestamp(record["alert_confirmed_at"]):
        return "holds no time of the resume or of the alert confirmation"
    if gate is not None and ("observation_gate" in record) != gate:
        return ("lacks the observation gate of the upgrade" if gate
                else "holds an observation gate, which a first install never records")
    if "observation_gate" in record:
        problem = gate_problem(record["observation_gate"], image, generation)
        if problem:
            return "holds an observation gate that " + problem
    if "alert_proof_sha256" in record and not (isinstance(record["alert_proof_sha256"], str)
                                               and SHA256.fullmatch(record["alert_proof_sha256"])):
        return "holds no sha256 of its alert proof"
    bound = [name in record for name in GATE_FIELDS[1:]]
    if any(bound) and not (all(bound) and "observation_gate" in record):
        return "holds the path and the sha256 of an observation gate only in part"
    if all(bound) and (
            not isinstance(record["observation_gate_record"], str)
            or Path(record["observation_gate_record"]).name != f"observation-gate-{image_key(image)}.json"
            or not isinstance(record["observation_gate_sha256"], str)
            or not SHA256.fullmatch(record["observation_gate_sha256"])):
        return "names no observation gate of this image by its path and sha256"
    return None


def evidence_problem(record, fields, gate=None):
    """What keeps RECORD from naming the evidence of FIELDS, a resume mark or
    what a resume names: the full path and the sha256 of its alert proof, the
    confirmation time and, on an upgrade, the path and the sha256 of the gate
    and, when GATE is given, that gate; None when nothing does."""
    for name in RESUME_FIELDS:
        if record.get(name, "") != fields[name]:
            return f"names {name} {record.get(name, '')!r}, not {fields[name]!r} as"
    if gate is not None and record.get("observation_gate") != gate:
        return "holds another observation gate than"
    return None


def resume_evidence(state, image, generation, proof, confirmed, gate_path, proof_sha, gate_sha):
    """The observation gate record of the resume of IMAGE in GENERATION, None
    on a first install, after checking what phase 95 passes for it: the
    generation of this launch, unfinished and with its source commit, its
    alert proof, the time the operator confirmed it and, on an upgrade, the
    observation gate against its first-pass baseline. The alert proof must
    hold the bytes of PROOF_SHA, the sha256 validate_alert_proof took of the
    bytes it checked, and the gate those of GATE_SHA, the sha256 of the bytes
    phase 95 wrote, so a record put in their place later stops the launch.
    The same check runs before the Scheduler gets its retries, at the mark
    and at the completion record."""
    if state is None:
        refuse("the resume needs the ladder continuation of this launch; none is recorded")
    if not image or not generation or state["image_ref"] != image or state["generation"] != generation:
        refuse("the resume must match the active ladder generation")
    if abandoned(state):
        refuse("the resume names a ladder generation a launch found rolled back")
    if pending_deploy(state):
        refuse("the ladder continuation holds a pending deploy mark: whether the Job runs the candidate is not known")
    commit = state.get("repository_head_commit")
    if not isinstance(commit, str) or not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", commit):
        refuse("the ladder generation records no source commit for the next rollback anchor")
    key = image_key(image)
    alert = directory / f"alert-proof-{key}.json"
    if not proof or Path(proof) != alert:
        refuse(f"the resume names {proof or 'no alert proof'}, not {alert}")
    record, digest = hashed_record(alert, "the alert proof")
    if record.get("image_digest") != image or record.get("generation") != generation:
        refuse(f"the alert proof {alert.name} is not of this image and generation")
    if not timestamp(confirmed):
        refuse("the resume holds no time of the operator's alert confirmation")
    if not SHA256.fullmatch(proof_sha or ""):
        refuse(f"the resume names no sha256 of the alert proof {alert.name} that phase 95 checked")
    if digest != proof_sha:
        refuse(f"the alert proof {alert.name} holds other bytes than the ones phase 95 checked: "
               f"sha256 {digest}, not {proof_sha}")
    if not state["upgrade"]:
        if gate_path or gate_sha:
            refuse(f"the resume of a first install names the observation gate {gate_path or gate_sha}")
        return None
    gate_record = directory / f"observation-gate-{key}.json"
    if not gate_path or Path(gate_path) != gate_record:
        refuse(f"the resume of an upgrade names {gate_path or 'no observation gate'}, not {gate_record}")
    gate, digest = hashed_record(gate_record, "the observation gate")
    problem = gate_problem(gate, image, generation)
    if problem or state["baselines"].get("1") != Path(gate["baseline_path"]).name:
        refuse(f"the observation gate {gate_record.name} {problem or 'does not gate against the first-pass baseline of the continuation'}")
    if not SHA256.fullmatch(gate_sha or ""):
        refuse(f"the resume names no sha256 of the observation gate {gate_record.name} that phase 95 wrote")
    if digest != gate_sha:
        refuse(f"the observation gate {gate_record.name} holds other bytes than the ones phase 95 wrote: "
               f"sha256 {digest}, not {gate_sha}")
    return gate


def stage(contents):
    """CONTENTS in a new private file beside the records, flushed to disk."""
    temporary = directory / (".resume-evidence-" + uuid.uuid4().hex)
    with os.fdopen(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as stream:
        stream.write(contents)
        stream.flush()
        os.fsync(stream.fileno())
    return temporary


def complete_resume(state, image, fields, gate):
    """The completion record of the resume of IMAGE in the generation of
    STATE, which resume_evidence checked with FIELDS and found GATE for. The
    record names that evidence by its paths, the confirmation time and the
    sha256 of the alert proof and of the gate. The archive of the generation
    is written whole under a temporary name, flushed and linked into place,
    which fails when the name exists. An archive already there is used only
    when it is this resume's whole record and names this evidence: one that
    does not parse, left by a cut write, is written again from this state;
    any other refuses and stays for diagnosis. The resume mark, when there
    is one, must name the same evidence, and it is cleared last, so any
    refusal keeps it for the next launch."""
    mark = state.get("resume_mark")
    if mark is not None and mark != {"image": image, "generation": state["generation"], **fields}:
        refuse("the resume mark names other evidence than this completion record; the mark is kept")
    key = image_key(image)
    commit = state["repository_head_commit"]
    record = {"image_digest": image, "generation": state["generation"], "resumed": True,
              "resumed_at": datetime.now(timezone.utc).isoformat(),
              "alert_proof_record": fields["alert_proof_record"],
              "alert_confirmed_at": fields["alert_confirmed_at"],
              "alert_proof_sha256": fields["alert_proof_sha256"]}
    if gate is not None:
        record["observation_gate"] = gate
        record["observation_gate_record"] = fields["observation_gate_record"]
        record["observation_gate_sha256"] = fields["observation_gate_sha256"]
    # The completed generation is the next upgrade's rollback anchor candidate.
    # The ladder never writes rollback-anchor.txt; the operator does, at step 0.
    record["next_anchor_candidate"] = {"anchor_digest": image, "anchor_source_commit": commit}
    directory.mkdir(parents=True, exist_ok=True)
    archive = directory / f"resume-evidence-{key}-{state['generation']}.json"
    fresh = (json.dumps(record, indent=2, sort_keys=True) + "\n").encode("utf-8")
    if archive.is_symlink() or (archive.exists() and not archive.is_file()):
        refuse(f"the completion archive {archive.name} is not a regular file")
    if archive.exists():
        contents = archive.read_bytes()
        try:
            kept = json.loads(contents)
        except ValueError:
            # A write cut before it ended; nothing of a record is in it.
            stage(fresh).replace(archive)
            contents = fresh
        else:
            problem = completion_problem(kept, image, state["generation"], commit, gate=gate is not None)
            if not problem:
                problem = evidence_problem(kept, fields, gate)
                problem = problem and problem + " this resume names"
            if problem:
                refuse(f"the completion archive {archive.name} {problem}: it is not this resume's record, "
                       "stays as it is for diagnosis, and the resume mark is kept")
    else:
        temporary = stage(fresh)
        try:
            os.link(temporary, archive)
        except FileExistsError:
            refuse(f"the completion archive {archive.name} appeared while it was written")
        finally:
            temporary.unlink(missing_ok=True)
        contents = fresh
    stage(contents).replace(directory / f"resume-evidence-{key}.json")
    candidate = json.loads(contents)["next_anchor_candidate"]
    print("next rollback anchor: before the next upgrade's step 0, write these lines to "
          f"{directory / 'rollback-anchor.txt'} once the commit below is confirmed as the one this image was built from:")
    print(f"anchor_digest={candidate['anchor_digest']}")
    print(f"anchor_source_commit={candidate['anchor_source_commit']}")
    if mark is not None:
        del state["resume_mark"]
        stage((json.dumps(state, indent=2, sort_keys=True) + "\n").encode("utf-8")).replace(path)


def recorded_anchor():
    """The image the Job ran before the upgrade, as both records name it:
    previous-image.txt, which phase 25 wrote, and anchor_digest in
    rollback-anchor.txt, which the operator wrote. None when either file is
    missing, a link or unreadable, or the two differ."""
    pointer, record = directory / "previous-image.txt", directory / "rollback-anchor.txt"
    if any(item.is_symlink() or not item.is_file() for item in (pointer, record)):
        return None
    try:
        image = pointer.read_text(encoding="utf-8").strip()
        lines = record.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return None
    values = {}
    for line in lines:
        key, separator, item = line.partition("=")
        if separator:
            if key.strip() in values:
                return None
            values[key.strip()] = item.strip()
    if "@sha256:" not in image or any(c.isspace() for c in image) or values.get("anchor_digest") != image:
        return None
    return image


def on_anchor(state, job_image):
    """Whether the Job runs the recorded image from before the upgrade of the
    unfinished upgrade generation STATE, and not that generation's own image."""
    return (unfinished(state) and state["upgrade"] and bool(job_image)
            and job_image != state["image_ref"] and job_image == recorded_anchor())


def repository_head_commit():
    # git discovers the containing repository from the product root.
    result = subprocess.run(["git", "-C", str(directory.parents[1]), "rev-parse", "HEAD"],
                            capture_output=True, text=True)
    commit = result.stdout.strip()
    if result.returncode or not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", commit):
        refuse("cannot resolve source commit for ladder generation")
    return commit


def product_tree():
    # The tree of the product folder at HEAD. Image reuse is bound to it, so a
    # commit elsewhere in the repository keeps the image and any change under
    # the product folder needs a new build. HEAD:./ resolves against -C.
    result = subprocess.run(["git", "-C", str(directory.parents[1]), "rev-parse", "HEAD:./"],
                            capture_output=True, text=True)
    tree = result.stdout.strip()
    if result.returncode or not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", tree):
        refuse("cannot resolve the product tree for ladder generation")
    return tree


# The build inputs of an image, as paths in the product root: what the
# Dockerfile copies and the ignore files let through, the files that drive
# the build and decide what git reports as ignored, and the deploy scripts,
# checks and SQL (under src/) that run with the image. The deployments folder
# is none of them and is never read. One list serves the check before a build,
# the build record and the check before a reuse.
BUILD_INPUTS = ("Dockerfile", ".dockerignore", ".gcloudignore", ".gitignore", "pyproject.toml", "uv.lock",
                "README.md", "LICENSE", "NOTICE", "src", "deploy", ":(exclude)deploy/tests",
                "scripts/number_check.py", "scripts/twin_diff.py")
# Ignored entries that may sit among the inputs: bytecode, caches and local
# environments, which no check reads as source.
LOCAL_ONLY = {"__pycache__", ".venv", ".pytest_cache", ".mypy_cache", ".ruff_cache"}


def local_only(entry):
    parts = entry.rstrip("/").split("/")
    return (any(part in LOCAL_ONLY or part.endswith(".egg-info") for part in parts)
            or parts[-1].endswith(".pyc") or parts[-1] == ".DS_Store")


def changed_inputs(strict=True):
    """The build inputs that differ from HEAD: staged, unstaged and untracked
    files, and ignored files other than bytecode, caches and local
    environments, which an ignore rule of the operator's must not hide from a
    build. Read-only: git takes no optional lock. A failed read refuses, or
    without STRICT answers None."""
    result = subprocess.run(["git", "-C", str(directory.parents[1]), "status", "--porcelain=v1", "-z",
                             "--untracked-files=all", "--ignored=matching", "--no-renames", "--", *BUILD_INPUTS],
                            capture_output=True, text=True, env={**os.environ, "GIT_OPTIONAL_LOCKS": "0"})
    if result.returncode:
        if not strict:
            return None
        refuse("cannot read the state of the build inputs of this checkout: git status failed")
    changed = []
    for entry in result.stdout.split("\0"):
        if len(entry) < 4:
            continue
        status, name = entry[:2], entry[3:]
        if status == "!!" and local_only(name):
            continue
        changed.append(name)
    return changed


def refuse_changed_inputs(when=""):
    changed = changed_inputs()
    if changed:
        shown = ", ".join(changed[:10]) + (f" and {len(changed) - 10} more" if len(changed) > 10 else "")
        refuse((f"{when}: " if when else "") +
               f"build inputs of this checkout are changed, staged, untracked or ignored: {shown}. "
               "On an upgrade the image is built and deployed only from committed build inputs (the "
               "Dockerfile, its ignore files, pyproject.toml, uv.lock, README.md, LICENSE, NOTICE, src/, "
               "deploy/ and the checkers in scripts/); commit or remove them and launch again")


def save(state):
    # Written whole, as the other records: under a private temporary name,
    # flushed to disk, then renamed into place. A cut leaves the previous
    # continuation or this one, never a part of either.
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    directory.chmod(0o700)
    temporary = directory / (".continuation-" + uuid.uuid4().hex)
    try:
        with os.fdopen(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as stream:
            json.dump(state, stream, indent=2, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def write_active(rows):
    # Replace the directory entry atomically: even a leftover symlink must never
    # redirect an operator reading into an immutable preserved baseline.
    active = directory / "observation-before.json"
    temporary = directory / (".observation-active-" + uuid.uuid4().hex)
    with os.fdopen(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as stream:
        json.dump(rows, stream, indent=2)
        stream.write("\n")
    temporary.replace(active)


def check_triple(rows):
    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
        refuse("observation baseline must contain one triple")
    for field in ("row_count", "observed_days"):
        cell = rows[0].get(field)
        if type(cell) not in (int, str) or not re.fullmatch(r"[0-9]+", str(cell)):
            refuse("observation baseline has an invalid " + field)
    latest = rows[0].get("latest_observed_day")
    if latest is not None and (not isinstance(latest, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", latest)):
        refuse("observation baseline has an invalid latest_observed_day")


def write_baseline(target, rows):
    # The file is written in full under a temporary name and then linked into
    # place, which fails when the name exists. A crash leaves either no
    # baseline or a complete one, never a partial file.
    temporary = directory / (".observation-baseline-" + uuid.uuid4().hex)
    try:
        with os.fdopen(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as stream:
            json.dump(rows, stream, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.link(temporary, target)
    except FileExistsError:
        refuse("refusing to overwrite observation baseline: " + target.name)
    finally:
        temporary.unlink(missing_ok=True)


def adopt_unrecorded_baseline(state):
    # A capture writes the baseline file and then saves the state. When it
    # stops between the two, the complete file is on disk but not in the
    # state. The retry takes that file as this pass's baseline, so the pass
    # ends with the reading the first attempt took, as it would without the
    # stop. The file is checked before it is taken.
    number = str(state["pass_number"])
    current = baseline_path(state, state["pass_number"])
    if number in state["baselines"] or not (current.exists() or current.is_symlink()):
        return
    if current.is_symlink() or not current.is_file():
        refuse("unrecorded observation baseline is unsafe: " + current.name)
    try:
        rows = json.loads(current.read_text())
    except (OSError, ValueError):
        refuse("unrecorded observation baseline is malformed: " + current.name)
    check_triple(rows)
    state["baselines"][number] = current.name


def pending_deploy(state):
    return (state.get("deploy_mark") or {}).get("state") == "pending"


def chain_member(state, image):
    """Whether IMAGE is one this upgrade deployed and never resumed: in the
    list, or the deployed image of the generation that did not complete."""
    if state is None or not image or completed(state):
        return False
    mark = state.get("deploy_mark") or {}
    return image in state.get("chain_candidates", []) or (
        mark.get("state") == "deployed" and mark.get("image") == image)


def first_install_images(state):
    """The images an unfinished first install bound: its own and those of its
    earlier generations. Phase 50 binds before it deploys, so its Job runs
    one of them."""
    return [image for image in (state["image_ref"], *state.get("chain_candidates", [])) if image]


def check_named_image(image, state=None):
    """Refuse an image whose first-run record no unfinished first install
    holds and no resume ended: whose launch it continues cannot be told. A
    completion record that says the resume ended must be whole, as
    completed() reads one: a regular file and every field of
    completion_problem, its next anchor candidate at the source commit of
    its generation, when that generation is the one STATE records."""
    key = image_key(image)
    resume = directory / f"resume-evidence-{key}.json"
    if resume.exists() or resume.is_symlink():
        record = regular_record(resume, "the resume completion evidence")
        generation = record.get("generation")
        candidate = record.get("next_anchor_candidate")
        commit = candidate.get("anchor_source_commit") if isinstance(candidate, dict) else None
        if state is not None and generation == state["generation"]:
            commit = state.get("repository_head_commit") or ""
        problem = ("names no ladder generation" if not re.fullmatch(r"[a-f0-9]{32}", str(generation or ""))
                   else "names no source commit" if not isinstance(commit, str)
                   else completion_problem(record, image, generation, commit))
        if problem:
            refuse(f"resume completion evidence is invalid for this digest: {resume.name} {problem}")
        return
    first = directory / f"first-run-evidence-{key}.json"
    if first.exists() or first.is_symlink():
        refuse(f"{first.name} names {image}, which no unfinished first install holds and which never resumed: "
               "whether this launch continues a first install or upgrades cannot be told. Name another image "
               "or build one with PMAX_FORCE_BUILD=1")


def launch_origin(state, job_exists, job_image):
    """1 for an upgrade, 0 for a first install, from the unfinished generation
    and the Job, never from the image a launch names or a record an earlier
    launch left. An unfinished first install stays one while the Job runs one
    of its own images, also when a new image replaces it; None when that
    needs JOB_IMAGE, the image the Job runs, and it was not read. Anything the
    records cannot tell apart refuses."""
    open_generation = unfinished(state)
    if open_generation and not state["upgrade"]:
        if not job_exists:
            return 0
        if not job_image:
            return None
        own = first_install_images(state)
        if job_image not in own:
            refuse(f"the Job runs {job_image}, no image of the unfinished first install "
                   f"({', '.join(own) or 'none bound'}): whose Job it is cannot be told")
        return 0
    if not job_exists:
        if open_generation:
            refuse("an unfinished upgrade is recorded and the Job does not exist: "
                   "whether this launch installs or upgrades cannot be told")
        return 0
    named = requested or (state["image_ref"] if open_generation and force != "1" else None)
    if named:
        check_named_image(named, state)
    return 1


def output(state):
    first = state["baselines"].get("1")
    first_path = str(directory / first) if first and state["image_ref"] else "NONE"
    needed = int(state["upgrade"] and str(state["pass_number"]) not in state["baselines"])
    print("|".join((state["image_ref"] or "NONE", first_path, str(needed), str(int(state["upgrade"])), state["generation"])))


if requested:
    image_key(requested)
if force not in ("0", "1"):
    refuse("PMAX_FORCE_BUILD must be 0 or 1")
if action == "check_inputs":
    # On an upgrade, before phase 25 pauses the Scheduler and in phase 50
    # before it builds or deploys: the build inputs are those at HEAD. Prints
    # the product tree, which the build record then has to name.
    refuse_changed_inputs()
    print(product_tree())
    raise SystemExit(0)
if action in ("record_build", "check_build"):
    # The build record of an image: phase 50 writes it right after its own
    # build, with the product tree that build read. An image phase 50 did not
    # build, named or carried on, is deployed on an upgrade only when its
    # record names the product tree of this checkout and says the build inputs
    # were committed, before the upload and after it.
    build = directory / f"image-build-{image_key(value)}.json"
    tree = product_tree()
    if build.is_symlink():
        refuse(f"{build.name} must not be a symlink")
    if action == "record_build":
        # The first extra is 1 on an upgrade, the second the product tree phase
        # 50 found with committed build inputs right before the upload. The
        # record lists the build inputs (clean_inputs) only when they were the
        # committed ones of that tree before and after the upload. An upgrade
        # refuses otherwise; a first install records the build either way.
        upgrade_build, checked_tree = [*extras, "", ""][:2]
        content = {"image": value, "product_tree": tree, "repository_head_commit": repository_head_commit(),
                   "built_at": datetime.now(timezone.utc).isoformat()}
        if upgrade_build == "1":
            refuse_changed_inputs(f"the build of {value} is not recorded")
            if not checked_tree or tree != checked_tree:
                refuse(f"the build of {value} is not recorded: the product tree is {tree} and phase 50 checked "
                       f"{checked_tree or 'none'} before the upload")
            content["clean_inputs"] = list(BUILD_INPUTS)
        elif checked_tree and tree == checked_tree and changed_inputs(strict=False) == []:
            content["clean_inputs"] = list(BUILD_INPUTS)
        directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        temporary = directory / (".image-build-" + uuid.uuid4().hex)
        with os.fdopen(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as stream:
            json.dump(content, stream, indent=2, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(build)
        raise SystemExit(0)
    try:
        record = json.loads(build.read_text()) if build.exists() else None
    except (OSError, ValueError):
        record = None
    built = record.get("product_tree") if isinstance(record, dict) and record.get("image") == value else None
    if built != tree:
        found = (f"{build.name} records a build from the product tree {built}" if built
                 else f"no build record {build.name} names it")
        refuse(f"{value} is not an image this checkout built: {found}, and this checkout's product tree is "
               f"{tree}. On an upgrade phase 50 deploys only an image built from the product tree it runs "
               "with. Launch from the commit that built it, or leave PMAX_IMAGE_REF unset and set "
               "PMAX_FORCE_BUILD=1 once to build a replacement candidate from this checkout")
    if record.get("clean_inputs") != list(BUILD_INPUTS):
        refuse(f"{value} is not an image this checkout built from committed build inputs: {build.name} does not "
               "record that its build inputs were committed before and after the upload. Leave PMAX_IMAGE_REF "
               "unset and set PMAX_FORCE_BUILD=1 once to build a replacement candidate from this checkout")
    refuse_changed_inputs(f"{value} is not deployed")
    raise SystemExit(0)
state = load()
if action in ("check_resume", "mark_resume", "complete_resume"):
    # Phase 95 checks the continuation of this launch, in full as every
    # launch reads it, and the evidence its resume names before the Scheduler
    # gets its retries (check_resume), again when it marks the resume, and
    # once more when the completion record is written: without a
    # continuation, or with another one, nothing is marked and the Scheduler
    # is not changed.
    fields = dict(zip(RESUME_FIELDS, [*extras, *[""] * len(RESUME_FIELDS)][:len(RESUME_FIELDS)]))
    gate = resume_evidence(state, value, generation, *fields.values())
    if action == "check_resume":
        raise SystemExit(0)
    if action == "mark_resume":
        if any(re.search(r"[|\n]", item) for item in fields.values()):
            refuse("the resume mark cannot hold its records")
        state["resume_mark"] = {"image": value, "generation": generation, **fields}
        save(state)
        raise SystemExit(0)
    complete_resume(state, value, fields, gate)
    raise SystemExit(0)
if action == "origin":
    # VALUE is 1 when the Job exists, the first extra the image it runs once
    # read. "read" asks for that image. Read-only.
    if value not in ("0", "1"):
        refuse("whether the Job exists is not known")
    origin = launch_origin(state, value == "1", extras[0] if extras else "")
    print("read" if origin is None else origin)
    raise SystemExit(0)
if action == "chain_member":
    print(int(chain_member(state, value)))
    raise SystemExit(0)
if action == "pending_marks":
    # deploy pending|resume pending|rollback possible|the resume mark's
    # fields. A resume mark whose completion record exists lost only its
    # clearing: it is cleared. A rollback is possible once a candidate of an
    # unfinished upgrade may have reached the Job: a deploy mark, a resume
    # mark or an earlier candidate.
    deploy_pending = resume_pending = rollback_possible = 0
    fields = [""] * (2 + len(RESUME_FIELDS))
    if state is not None:
        deploy_pending = int(pending_deploy(state))
        resume = state.get("resume_mark")
        # Cleared only by a record that names the evidence the mark names.
        if resume and completed(state, mark=resume):
            del state["resume_mark"]
            save(state)
            resume = None
        elif resume:
            resume_pending = 1
            fields = [resume[name] for name in ("image", "generation", *RESUME_FIELDS)]
        rollback_possible = int(unfinished(state) and state["upgrade"] and bool(
            state.get("deploy_mark") or resume or state.get("chain_candidates")))
    print("|".join([str(deploy_pending), str(resume_pending), str(rollback_possible), *fields]))
    raise SystemExit(0)
if action == "on_anchor":
    # VALUE is the image the Job runs. Read-only.
    print(int(on_anchor(state, value)))
    raise SystemExit(0)
if action == "records":
    # Read-only, for deploy/lib/rollback_inventory.py: the continuation as
    # every launch reads it, so the inventory's marks rest on these checks and
    # no second reader. null when no continuation is recorded.
    summary = None
    if state is not None:
        summary = {name: state.get(name) for name in ("generation", "upgrade", "image_ref", "deploy_mark",
                                                      "resume_mark", "abandoned")}
        summary["chain_candidates"] = state.get("chain_candidates", [])
        summary["completed"] = completed(state)
    print(json.dumps(summary))
    raise SystemExit(0)
if action == "record_rollback":
    # The rollback route's last launch: VALUE is the image the Job runs, the
    # first extra the Scheduler's state, both read by this launch. An
    # unfinished upgrade generation is recorded as abandoned, as when its marks
    # show the rollback, only with the Job on the image from before the
    # upgrade that previous-image.txt and rollback-anchor.txt both name and
    # the Scheduler ENABLED. A paused Scheduler is also an upgrade that stopped
    # before its deploy, so it records nothing.
    scheduler = extras[0] if extras else ""
    if state is None:
        print("none")
    elif completed(state):
        print("completed")
    elif abandoned(state):
        if state["abandoned"]["anchor"] != value:
            refuse(f"the generation is recorded as abandoned on {state['abandoned']['anchor']}, "
                   f"and the Job runs {value or 'no image'}")
        print("already")
    else:
        if not state["upgrade"]:
            refuse("the unfinished generation is a first install: it has no image from before it to roll back to")
        if scheduler != "ENABLED":
            refuse(f"the Scheduler reads '{scheduler}', not ENABLED: the rollback is not finished, "
                   "and nothing is recorded")
        if not on_anchor(state, value):
            refuse(f"the Job runs {value or 'no image'}, not the image from before the upgrade that "
                   f"previous-image.txt and rollback-anchor.txt both name ({recorded_anchor() or 'not recorded'})")
        state.pop("resume_mark", None)
        if pending_deploy(state):
            del state["deploy_mark"]
        state["abandoned"] = {"anchor": value, "recorded_at": datetime.now(timezone.utc).isoformat()}
        save(state)
        print("recorded")
    raise SystemExit(0)
if action == "resolve":
    if (unfinished(state)
            and (not requested or requested == state["image_ref"])
            and (requested or force != "1")):
        output(state)
    else:
        print("NONE|NONE|0|" + upgrade + "|NONE")
    raise SystemExit(0)
if action == "prepare":
    if unfinished(state) and (pending_deploy(state) or state.get("resume_mark")):
        refuse("the ladder continuation holds a pending deploy or resume mark; "
               "the launch settles it against the Job and the Scheduler before phase 25 prepares")
    # VALUE is phase 00's answer, the extras whether the Job exists and the
    # image phase 00 read on it. The generation is prepared from the same rule
    # on the same reading, and refuses before it writes anything when the
    # answers differ.
    job = [*extras, "", ""][:2]
    if value not in ("0", "1") or job[0] not in ("0", "1"):
        refuse("phase 00 has not told a first install from an upgrade; phase 25 prepares no generation")
    origin = launch_origin(state, job[0] == "1", job[1])
    if origin is None:
        refuse("phase 00 did not read the image the Job runs; phase 25 prepares no generation")
    if origin != int(value):
        refuse(f"phase 25 reads this launch as {('a first install', 'an upgrade')[origin]} and phase 00 as "
               f"{('a first install', 'an upgrade')[int(value)]}: no generation is prepared")
    fresh = (not unfinished(state)
             or (requested and state["image_ref"] not in (None, requested))
             or (not requested and force == "1"))
    if fresh:
        # A generation that did not complete hands on its list and, when its
        # candidate was deployed, that image: the Job may still run it, and the
        # rollback pointer must keep the image from before the upgrade. A first
        # install hands on the image it bound, which its own Job may run. A
        # generation found rolled back hands on the same, though the Job runs
        # the image from before. After a completed generation the list starts
        # empty.
        chain = []
        if state is not None and not completed(state):
            chain = list(state.get("chain_candidates", []))
            mark = state.get("deploy_mark") or {}
            if state["upgrade"] and mark.get("state") == "deployed" and mark["image"] not in chain:
                chain.append(mark["image"])
            if not state["upgrade"] and state["image_ref"] and state["image_ref"] not in chain:
                chain.append(state["image_ref"])
        state = {"version": 1, "project": project, "region": region,
                 "generation": uuid.uuid4().hex, "pass_number": 1,
                 "image_ref": requested or None, "upgrade": bool(origin),
                 "baselines": {}, "repository_head_commit": repository_head_commit(),
                 "product_tree": product_tree(), "chain_candidates": chain,
                 "started_at": datetime.now(timezone.utc).isoformat()}
    else:
        # A generation an earlier release left at its second pass goes on with
        # the first-pass baseline it holds.
        state["pass_number"] = 1
    adopt_unrecorded_baseline(state)
    save(state)
elif state is None:
    refuse("phase 25 must prepare the ladder continuation before phase 50")
elif action == "archive_alert":
    if state["generation"] != generation:
        refuse("alert evidence archive requires the active ladder generation")
    source = Path(value)
    key = image_key(state["image_ref"])
    names = {f"alert-proof-{key}.json", f"alert-submission-{key}.json",
             f"lease-drill-evidence-{key}-pass1.json"}
    if source.parent != directory or source.name not in names or source.is_symlink():
        refuse("alert evidence archive source is invalid")
    try:
        contents = source.read_bytes()
        record = json.loads(contents)
    except (OSError, ValueError):
        refuse("alert evidence record is malformed")
    if (not isinstance(record, dict)
            or not re.fullmatch(r"[a-f0-9]{32}", str(record.get("generation", "")))):
        refuse("alert evidence archive requires the prior generation")
    if record["generation"] != generation:
        # The archive is written whole under a temporary name, flushed and
        # linked into place, which fails when the name exists. One already
        # there is reused when it holds the record's bytes. One that holds a
        # leading part of them, which a cut left, is written again from the
        # record just read; any other, or a link, refuses and stays for
        # diagnosis.
        archive = source.with_name(f"{source.stem}-{record['generation']}.json")

        def staged():
            temporary = directory / (".alert-archive-" + uuid.uuid4().hex)
            with os.fdopen(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as stream:
                stream.write(contents)
                stream.flush()
                os.fsync(stream.fileno())
            return temporary

        kept = f"refusing to overwrite alert evidence archive: {archive.name}; it is kept for diagnosis"
        if archive.is_symlink() or (archive.exists() and not archive.is_file()):
            refuse(kept + " (a link or not a file)")
        if archive.exists():
            try:
                held = archive.read_bytes()
            except OSError:
                refuse(kept + " (unreadable)")
            if held != contents:
                if not contents.startswith(held):
                    refuse(kept + " (it holds other bytes than the record it archives)")
                temporary = staged()
                try:
                    temporary.replace(archive)
                finally:
                    temporary.unlink(missing_ok=True)
        else:
            temporary = staged()
            try:
                os.link(temporary, archive)
            except FileExistsError:
                refuse(f"the alert evidence archive {archive.name} appeared while it was written")
            finally:
                temporary.unlink(missing_ok=True)
        archived = state.setdefault("archived_alert_records", [])
        if str(archive) not in archived:
            archived.append(str(archive))
            save(state)
elif action in ("capture", "active"):
    number = str(state["pass_number"])
    if action == "capture" and number in state["baselines"]:
        refuse("refusing to overwrite observation baseline: " + state["baselines"][number])
    rows = json.loads(value)
    check_triple(rows)
    if action == "capture":
        # A stop after this write and before save leaves a complete file that
        # the next prepare takes as this pass's baseline.
        target = baseline_path(state, state["pass_number"])
        write_baseline(target, rows)
        state["baselines"][number] = target.name
        save(state)
    write_active(rows)
elif action == "bind":
    if state["upgrade"] and str(state["pass_number"]) not in state["baselines"]:
        refuse("phase 25 must capture the observation baseline before phase 50")
    image_key(value)
    if state["image_ref"] not in (None, value):
        refuse("resolved image differs from the prepared continuation")
    if state["image_ref"] is None:
        pending = {number: directory / name for number, name in state["baselines"].items()}
        state["image_ref"] = value
        for number, old in pending.items():
            target = baseline_path(state, int(number))
            try:
                os.link(old, target)
            except FileExistsError:
                # A bind that stopped after this link and before save left the
                # same file under the new name; only a different file refuses.
                if target.is_symlink() or not os.path.samefile(old, target):
                    refuse("refusing to overwrite observation baseline: " + target.name)
            state["baselines"][number] = target.name
        save(state)
        for old in pending.values():
            old.unlink()
    else:
        save(state)
elif action == "mark_deploy":
    # Only an upgrade generation's candidate can stand between the Job and the
    # image from before the upgrade. pending goes in directly before the
    # deploy with the image the Job ran before; deployed once the Job is read
    # back on the candidate.
    image = extras[0] if extras else ""
    if image != state["image_ref"]:
        refuse("the deploy mark must name the bound image")
    if state["upgrade"]:
        old = state.get("deploy_mark") or {}
        if value == "pending":
            previous = ""
            try:
                job = json.loads(extras[1]) if len(extras) > 1 and extras[1] else None
                previous = job["spec"]["template"]["spec"]["template"]["spec"]["containers"][0]["image"]
            except (ValueError, KeyError, IndexError, TypeError):
                previous = ""
            if not isinstance(previous, str) or not previous or any(c.isspace() for c in previous):
                previous = extras[2] if len(extras) > 2 else ""
            if not previous or any(c.isspace() for c in previous):
                previous = None
            state["deploy_mark"] = {"state": "pending", "image": image, "previous": previous}
        elif value == "deployed":
            state["deploy_mark"] = {"state": "deployed", "image": image,
                                    "previous": old.get("previous") if old.get("image") == image else None}
        else:
            refuse("unknown deploy mark")
        save(state)
elif action == "reconcile_deploy":
    # VALUE is the image the Job runs now. On the image from before the
    # upgrade, a rollback took the Job back: the deploy is not in effect, and
    # the earlier candidates stay in the list.
    mark = state.get("deploy_mark")
    if pending_deploy(state):
        if value == mark["image"]:
            mark["state"] = "deployed"
        elif mark["previous"] is not None and value == mark["previous"]:
            del state["deploy_mark"]
        elif on_anchor(state, value):
            del state["deploy_mark"]
        else:
            refuse(f"the Job runs {value or 'no image'}: neither the candidate of the interrupted deploy "
                   f"({mark['image']}), the image it ran before ({mark['previous'] or 'unknown'}) nor the "
                   f"image from before the upgrade that previous-image.txt and rollback-anchor.txt both name "
                   f"({recorded_anchor() or 'not recorded'})")
        save(state)
elif action == "abandon":
    # VALUE is the image the Job runs, read with the Scheduler ENABLED: the
    # rollback is done. The generation is recorded as abandoned, its pending
    # marks go without a completion record, and the next prepare starts a new
    # generation from it.
    if not on_anchor(state, value):
        refuse("only an unfinished upgrade whose Job runs the image from before the upgrade is abandoned")
    state.pop("resume_mark", None)
    if pending_deploy(state):
        del state["deploy_mark"]
    state["abandoned"] = {"anchor": value, "recorded_at": datetime.now(timezone.utc).isoformat()}
    save(state)
elif action == "clear_resume":
    state.pop("resume_mark", None)
    save(state)
elif action == "validate_reuse":
    # A generation phase 25 prepared before any image was bound takes the
    # image PMAX_IMAGE_REF names once: phase 50 binds it, after the build
    # record check_build reads and the same age and tree checks as below.
    named_unbound = state["image_ref"] is None and bool(requested) and value == requested
    if ((state["image_ref"] or "") != value and not named_unbound) or not unfinished(state):
        refuse("image reuse has no active generation; use PMAX_FORCE_BUILD=1")
    try:
        started = datetime.fromisoformat(state["started_at"].replace("Z", "+00:00"))
        age = datetime.now(timezone.utc) - started
    except (KeyError, TypeError, ValueError):
        refuse("generation time is invalid; use PMAX_FORCE_BUILD=1")
    # A generation recorded before the product tree was kept has no tree and
    # is refused, as a changed tree is.
    if state.get("product_tree") != product_tree() or not timedelta(0) <= age <= timedelta(days=7):
        refuse("unfinished generation is stale or from a different product tree; use PMAX_FORCE_BUILD=1, "
               "on a launch that names no PMAX_IMAGE_REF: it builds a replacement candidate")
else:
    refuse("unknown ladder continuation operation")
output(state)
PY_LADDER
}

load_ladder_observation_state() {
  IFS='|' read -r LADDER_CONTINUATION_IMAGE_REF OBSERVATION_PASS1_RECORD OBSERVATION_BASELINE_REQUIRED LADDER_ORIGIN_UPGRADE LADDER_GENERATION <<<"$1"
  [[ "$LADDER_CONTINUATION_IMAGE_REF" != NONE ]] || LADDER_CONTINUATION_IMAGE_REF=""
  [[ "$OBSERVATION_PASS1_RECORD" != NONE ]] || OBSERVATION_PASS1_RECORD=""
  export LADDER_CONTINUATION_IMAGE_REF OBSERVATION_PASS1_RECORD
  export OBSERVATION_BASELINE_REQUIRED LADDER_ORIGIN_UPGRADE LADDER_GENERATION
}

# Whether IMAGE is one this upgrade deployed and never resumed: in the
# continuation's chain_candidates, or the deployed image of its generation that
# did not complete. Read-only.
ladder_chain_member() {
  local answer
  answer="$(_ladder_continuation chain_member "$1")" || die "could not read the continuation's earlier candidates"
  [[ "$answer" == 1 ]]
}

# The deploy mark of an upgrade generation: pending directly before the
# deploy, with the image the Job ran before (from the describe in $2, else
# phase 25's reading in $3), and deployed once the Job is read back on the
# candidate. A first install keeps no mark.
mark_ladder_deploy() {
  if [[ "$PLAN" -eq 1 ]]; then
    echo "PLAN  on an upgrade, mark the deploy of ${IMAGE_REF:-} $1 in the ladder continuation"
    return 0
  fi
  _ladder_continuation mark_deploy "$1" "${IMAGE_REF:-}" "${2:-}" "${3:-}" >/dev/null || \
    die "could not mark the deploy of ${IMAGE_REF:-} $1"
}

# Phase 95, before the Scheduler gets its retries: the continuation of this
# launch and the evidence its resume will name, checked as the mark and the
# completion record check them. Read-only.
check_ladder_resume() {
  if [[ "$PLAN" -eq 1 ]]; then
    echo "PLAN  check the ladder continuation of ${IMAGE_REF:-} and the alert proof and observation gate its resume names, before the Scheduler is changed"
    return 0
  fi
  _ladder_continuation check_resume "${IMAGE_REF:-}" "${ALERT_PROOF_RECORD:-}" "${ALERT_CONFIRMED_AT:-}" \
    "${OBSERVATION_GATE_RECORD:-}" "${ALERT_PROOF_SHA256:-}" "${OBSERVATION_GATE_SHA256:-}" >/dev/null || \
    die "could not mark the resume of ${IMAGE_REF:-}: the Scheduler was not changed"
}

# The resume mark, written directly before the Scheduler resumes, after the
# same check; the completion record clears it.
mark_ladder_resume() {
  if [[ "$PLAN" -eq 1 ]]; then
    echo "PLAN  mark the resume of ${IMAGE_REF:-} in the ladder continuation; the completion record clears it"
    return 0
  fi
  _ladder_continuation mark_resume "${IMAGE_REF:-}" "${ALERT_PROOF_RECORD:-}" "${ALERT_CONFIRMED_AT:-}" \
    "${OBSERVATION_GATE_RECORD:-}" "${ALERT_PROOF_SHA256:-}" "${OBSERVATION_GATE_SHA256:-}" >/dev/null || \
    die "could not mark the resume of ${IMAGE_REF:-}"
}

# The record of a finished rollback, for the launch that ends the rollback
# route of docs/migrations/v2.3.0.md (step 8): PMAX_ROLLED_BACK_TO names the
# image the rollback put back on the Job. This launch reads the Job and the
# Scheduler and records the unfinished upgrade generation as abandoned when the
# Job runs that image, the one previous-image.txt and rollback-anchor.txt both
# name, and the Scheduler is ENABLED; anything else stops it with nothing
# written. Only a launch with no phase confirmed and standard input closed
# takes it, so the input never rides along into an upgrade. Without it no
# launch records a rollback that no mark shows.
record_finished_rollback() {
  local job_image scheduler_state="" answer
  [[ -z "${PMAX_CONFIRMED_PHASES:-}" && ! -t 0 ]] || \
    die "PMAX_ROLLED_BACK_TO is taken only by the launch that records a finished rollback, with no phase confirmed and standard input closed; unset it for an upgrade"
  [[ "$PMAX_ROLLED_BACK_TO" == *@sha256:* && "$PMAX_ROLLED_BACK_TO" != *[[:space:]]* ]] || \
    die "PMAX_ROLLED_BACK_TO must name the digest-pinned image the rollback put back on the Job"
  capture_cmd job_image gcloud run jobs describe pmax-pack-daily --project="$PROJECT" \
    --region="$REGION" --format="value(spec.template.spec.template.spec.containers[0].image)" --quiet
  [[ "$job_image" == "$PMAX_ROLLED_BACK_TO" ]] || \
    die "cannot record the rollback: the Job runs ${job_image:-no image}, not $PMAX_ROLLED_BACK_TO; nothing is recorded"
  capture_cmd scheduler_state gcloud scheduler jobs describe pmax-pack-daily \
    --project="$PROJECT" --location="$REGION" --format="value(state)" --quiet
  answer="$(_ladder_continuation record_rollback "$job_image" "$scheduler_state")" || \
    die "cannot record the rollback; nothing is recorded"
  case "$answer" in
    recorded) echo "the Job runs $job_image, the image from before the upgrade, and the Scheduler runs: the upgrade's unfinished generation is recorded as abandoned, with no completion record" ;;
    already) echo "the upgrade's generation is already recorded as abandoned on $job_image" ;;
    completed) echo "the generation in the ladder continuation completed: the next launch starts a new one, and nothing is recorded" ;;
    none) echo "no ladder continuation is recorded: the next launch starts a new generation, and nothing is recorded" ;;
    *) die "cannot record the rollback: unexpected answer '$answer'" ;;
  esac
}

# A deploy or a resume that was cut short leaves its mark pending. Before
# anything reads the continuation's generation, a pending deploy is settled
# by the Job's image: on the candidate it was deployed; on the image from
# before it, or on the image from before the upgrade that previous-image.txt
# and rollback-anchor.txt both name, it is not, and the earlier candidates
# stay listed; anything else refuses. A pending resume is settled by the
# Scheduler and the Job together: enabled with the Job on the marked image,
# the resume ran and its completion record is written now; paused, it did not
# run and the mark is cleared; enabled with the Job on any other image
# refuses. Once a candidate of an unfinished upgrade may have reached the Job,
# a Job back on the image from before the upgrade with the Scheduler enabled
# is a rollback that is done: the generation is recorded as abandoned, its
# marks are cleared without a completion record, and phase 25 starts a new
# generation. Nothing here writes the rollback pointer or credits a candidate
# the Job does not run.
reconcile_ladder_marks() {
  if [[ "$PLAN" -eq 1 ]]; then
    echo "PLAN  settle a pending deploy mark by the Job's image and a pending resume mark by the Scheduler's state and the Job's image, and record a finished rollback, before a generation is prepared"
    [[ -z "${PMAX_ROLLED_BACK_TO:-}" ]] || \
      echo "PLAN  with PMAX_ROLLED_BACK_TO, read the Job's image and the Scheduler's state and record the unfinished upgrade generation as abandoned only when the Job runs $PMAX_ROLLED_BACK_TO and the Scheduler is ENABLED"
    return 0
  fi
  if [[ -n "${PMAX_ROLLED_BACK_TO:-}" ]]; then
    record_finished_rollback
    return 0
  fi
  local marks deploy_pending resume_pending rollback_possible image generation proof confirmed gate
  local proof_sha gate_sha
  local job_image anchored scheduler_state=""
  marks="$(_ladder_continuation pending_marks)" || die "could not read the ladder continuation's marks"
  IFS='|' read -r deploy_pending resume_pending rollback_possible image generation proof confirmed gate \
    proof_sha gate_sha <<<"$marks"
  [[ "$deploy_pending" == 1 || "$resume_pending" == 1 || "$rollback_possible" == 1 ]] || return 0
  capture_cmd job_image gcloud run jobs describe pmax-pack-daily --project="$PROJECT" \
    --region="$REGION" --format="value(spec.template.spec.template.spec.containers[0].image)" --quiet
  anchored="$(_ladder_continuation on_anchor "$job_image")" || \
    die "could not compare the Job's image with the image from before the upgrade"
  if [[ "$resume_pending" == 1 || "$anchored" == 1 ]]; then
    capture_cmd scheduler_state gcloud scheduler jobs describe pmax-pack-daily \
      --project="$PROJECT" --location="$REGION" --format="value(state)" --quiet
  fi
  if [[ "$anchored" == 1 && "$scheduler_state" == ENABLED ]]; then
    _ladder_continuation abandon "$job_image" >/dev/null || die "could not record the rollback of the ladder generation"
    echo "the Job runs $job_image, the image from before the upgrade, and the Scheduler runs: the upgrade was rolled back; its generation is recorded as abandoned and no completion is recorded"
    return 0
  fi
  if [[ "$deploy_pending" == 1 ]]; then
    _ladder_continuation reconcile_deploy "$job_image" >/dev/null || \
      die "could not settle the interrupted deploy of the ladder continuation"
    echo "settled the interrupted deploy: the Job runs $job_image"
  fi
  if [[ "$resume_pending" == 1 ]]; then
    case "$scheduler_state" in
      ENABLED)
        [[ "$job_image" == "$image" ]] || \
          die "cannot settle the interrupted resume of $image: the Scheduler runs and the Job runs ${job_image:-no image}, neither that image nor the image from before the upgrade that previous-image.txt and rollback-anchor.txt both name"
        echo "the Scheduler runs and the Job runs $image: the interrupted resume took effect; recording its completion"
        ( IMAGE_REF="$image" LADDER_GENERATION="$generation" ALERT_PROOF_RECORD="$proof" \
          ALERT_CONFIRMED_AT="$confirmed" OBSERVATION_GATE_RECORD="$gate" ALERT_PROOF_SHA256="$proof_sha" \
          OBSERVATION_GATE_SHA256="$gate_sha" record_resume_completion ) || \
          die "could not record the completion of the interrupted resume"
        ;;
      PAUSED)
        _ladder_continuation clear_resume >/dev/null || die "could not clear the interrupted resume mark"
        echo "the Scheduler is paused: the interrupted resume of $image did not take effect"
        ;;
      *) die "cannot settle the interrupted resume of $image: the Scheduler reads '${scheduler_state}'" ;;
    esac
  fi
}

prepare_ladder_continuation() {
  if [[ "$PLAN" -eq 1 ]]; then
    LADDER_CONTINUATION_IMAGE_REF="${PMAX_IMAGE_REF:-}"
    OBSERVATION_PASS1_RECORD="" OBSERVATION_BASELINE_REQUIRED=1 LADDER_ORIGIN_UPGRADE="${LADDER_LAUNCH_ORIGIN:-${UPGRADE:-0}}" LADDER_GENERATION="PLAN_GENERATION"
  else
    local state
    reconcile_ladder_marks
    [[ -n "${LADDER_LAUNCH_ORIGIN:-}" ]] || detect_first_deploy_continuation
    state="$(_ladder_continuation prepare "$LADDER_LAUNCH_ORIGIN" "${LADDER_LAUNCH_JOB_EXISTS:-}" \
      "${LADDER_LAUNCH_JOB_IMAGE:-}")" || \
      die "could not prepare ladder continuation"
    load_ladder_observation_state "$state"
  fi
  LADDER_PREPARED=1
  export LADDER_PREPARED
}

resolve_ladder_image() {
  # resolve only reads existing state, including during a plan preview.
  local state
  state="$(_ladder_continuation resolve)" || die "could not resolve ladder continuation image"
  load_ladder_observation_state "$state"
}

record_observation_baseline() {
  local state
  state="$(_ladder_continuation capture "$1")" || die "could not record observation baseline"
  load_ladder_observation_state "$state"
}

record_active_observation() {
  local state
  state="$(_ladder_continuation active "$1")" || die "could not record active observation reading"
  load_ladder_observation_state "$state"
}

validate_ladder_image_reuse() {
  [[ "$PLAN" -eq 0 ]] || return 0
  _ladder_continuation validate_reuse "$1" >/dev/null || \
    die "${2:+$2: }cannot reuse unfinished image; use PMAX_FORCE_BUILD=1"
}

# The image phase 50 deploys without a build: PMAX_IMAGE_REF, else the
# unfinished generation's image unless PMAX_FORCE_BUILD=1 asks for a build.
# Nothing printed: phase 50 builds.
ladder_reuse_image() {
  if [[ -n "${PMAX_IMAGE_REF:-}" ]]; then
    printf '%s\n' "$PMAX_IMAGE_REF"
  elif [[ "${PMAX_FORCE_BUILD:-0}" != 1 && -n "${LADDER_CONTINUATION_IMAGE_REF:-}" ]]; then
    printf '%s\n' "$LADDER_CONTINUATION_IMAGE_REF"
  fi
}

# On an upgrade, before phase 25 pauses the Scheduler and again in phase 50
# before it builds or deploys. The unfinished generation is at most seven days
# old and of this product tree, also when PMAX_IMAGE_REF names its image; the build inputs of this checkout are the committed ones
# (LADDER_SOURCE_TREE keeps the tree that check read, for the build record);
# and IMAGE, the image deployed without a build, has a record of a build of
# this tree from committed inputs. WHERE, the second argument, starts the
# message of a stop.
check_ladder_sources() {
  # The generation's age and tree answer first for the image it carries on;
  # for an image PMAX_IMAGE_REF names, its build record does.
  [[ -n "${PMAX_IMAGE_REF:-}" ]] || validate_ladder_image_reuse "$1" "${2:-}"
  if [[ "$PLAN" -eq 1 ]]; then
    echo "PLAN  on an upgrade, build or deploy only when no build input of this checkout (the Dockerfile, its ignore files, pyproject.toml, uv.lock, README.md, LICENSE, NOTICE, src/, deploy/ and the checkers in scripts/) is changed, staged or untracked"
  else
    LADDER_SOURCE_TREE="$(_ladder_continuation check_inputs)" || \
      die "${2:-phase 50 stopped}: the build inputs of this checkout are not the committed ones"
    export LADDER_SOURCE_TREE
  fi
  [[ -z "$1" ]] || check_ladder_build "$1" "${2:-}"
  [[ -z "${PMAX_IMAGE_REF:-}" ]] || validate_ladder_image_reuse "$1" "${2:-}"
}

# A first install, before its own build: LADDER_SOURCE_TREE is the product
# tree when the build inputs are the committed ones, else empty. Nothing
# stops; the build record says which it was.
read_ladder_sources() {
  LADDER_SOURCE_TREE=""
  [[ "$PLAN" -eq 1 ]] || LADDER_SOURCE_TREE="$(_ladder_continuation check_inputs 2>/dev/null)" || LADDER_SOURCE_TREE=""
  export LADDER_SOURCE_TREE
}

# Phase 50, right after its own build: IMAGE was built from this checkout's
# product tree; on an upgrade, from the committed build inputs of the tree
# check_ladder_sources read right before the upload.
record_ladder_build() {
  if [[ "$PLAN" -eq 1 ]]; then
    echo "PLAN  record in image-build-<digest>.json that the product tree of this checkout built $1"
    return 0
  fi
  _ladder_continuation record_build "$1" "${LADDER_ORIGIN_UPGRADE:-${UPGRADE:-0}}" "${LADDER_SOURCE_TREE:-}" \
    >/dev/null || die "could not record the build of $1"
}

# Phase 50 on an upgrade, before an image it did not build is deployed: a
# named PMAX_IMAGE_REF or one an unfinished generation carries on must be one this checkout's product tree built from
# committed build inputs.
check_ladder_build() {
  if [[ "$PLAN" -eq 1 ]]; then
    echo "PLAN  on an upgrade, deploy $1 only when image-build-<digest>.json records a build of it from the product tree of this checkout"
    return 0
  fi
  _ladder_continuation check_build "$1" >/dev/null || \
    die "${2:-phase 50 stopped}: the image to deploy has no build from this checkout"
}

bind_ladder_image() {
  if [[ "$PLAN" -eq 1 ]]; then
    echo "PLAN  bind the pending observation baseline to $1"
    return 0
  fi
  local state
  state="$(_ladder_continuation bind "$1")" || die "could not bind ladder image"
  load_ladder_observation_state "$state"
}

# Whether this launch installs or upgrades, from the unfinished generation in
# the continuation and the image the Job runs, never from the image a launch
# names or a record an earlier launch left. A first install that stopped after
# phase 50 created its Job continues on the upgrade branch with no anchor,
# also when a new image replaces its own; anything the records cannot tell
# apart stops. Phase 00 asks once the Job is listed; phase 25 prepares its
# generation from the same answer, and asks itself when it runs alone.
detect_first_deploy_continuation() {
  local job_image="" origin job_exists="${JOB_EXISTS:-$UPGRADE}"
  origin="$(_ladder_continuation origin "$job_exists")" || \
    die "could not tell a first install from an upgrade by the ladder continuation"
  if [[ "$origin" == read ]]; then
    job_image="$(gcloud run jobs describe pmax-pack-daily --project="$PROJECT" --region="$REGION" \
      --format="value(spec.template.spec.template.spec.containers[0].image)" --quiet)" || \
      die "could not read the image the Job runs; refusing to choose between a first install and an upgrade"
    [[ -n "$job_image" ]] || die "the Job names no image; refusing to choose between a first install and an upgrade"
    origin="$(_ladder_continuation origin "$job_exists" "$job_image")" || \
      die "could not tell a first install from an upgrade by the ladder continuation and the Job"
  fi
  [[ "$origin" == 0 || "$origin" == 1 ]] || die "invalid first-install or upgrade answer"
  LADDER_LAUNCH_ORIGIN="$origin"
  LADDER_LAUNCH_JOB_EXISTS="$job_exists"
  LADDER_LAUNCH_JOB_IMAGE="$job_image"
  ANCHOR_REHEARSAL_REQUIRED="$origin"
  FIRST_DEPLOY_CONTINUATION=0
  [[ "$job_exists" -eq 0 || "$origin" -eq 1 ]] || FIRST_DEPLOY_CONTINUATION=1
  export FIRST_DEPLOY_CONTINUATION ANCHOR_REHEARSAL_REQUIRED LADDER_LAUNCH_ORIGIN LADDER_LAUNCH_JOB_EXISTS
  export LADDER_LAUNCH_JOB_IMAGE
}


# The completion record of a resume that took effect: phase 95 writes it
# after the resume command, phase 00 or 25 after finding the Scheduler
# enabled and the Job on the marked image. It checks the continuation and the
# evidence as the mark did, writes the archive of the generation whole under a
# temporary name, flushed and linked into place, and uses an archive already
# there only when it is this resume's whole record (the next anchor digest and
# source commit, the alert proof and, on an upgrade, the observation gate, each
# by its path and sha256, and the confirmation time): one
# a cut left unreadable is written again, anything else or a link refuses and
# stays. The resume mark is cleared last, so any failure keeps it for the next
# launch (_ladder_continuation, complete_resume).
record_resume_completion() {
  [[ "$PLAN" -eq 0 ]] || return 0
  _ladder_continuation complete_resume "${IMAGE_REF:-}" "${ALERT_PROOF_RECORD:-}" "${ALERT_CONFIRMED_AT:-}" \
    "${OBSERVATION_GATE_RECORD:-}" "${ALERT_PROOF_SHA256:-}" "${OBSERVATION_GATE_SHA256:-}"
}

# After a live phase 85: the persistent validation must hold the bytes phase 85
# wrote to its private file in WORK_DIR. Their sha256 stays in this launch's
# shell; phase 89 checks it before the retention apply and phase 95 before the
# resume, each parsing the very bytes it hashed. Live passes only: a plan
# validates nothing.
bind_review_validation() {
  [[ -n "${VALIDATION_TMP:-}" && -n "${VALIDATION_RECORD:-}" ]] || \
    die "phase 85 left no validation to bind: VALIDATION_TMP and VALIDATION_RECORD are not set"
  REVIEW_VALIDATION_SHA256="$(uv run python "$ROOT/deploy/lib/release_proof.py" review-bind \
    --private "$VALIDATION_TMP" --record "$VALIDATION_RECORD")" || \
    die "phase 85's validation record is not the validation it wrote"
  export REVIEW_VALIDATION_SHA256
  echo "phase 85 validation: $VALIDATION_RECORD (sha256 $REVIEW_VALIDATION_SHA256)"
}

# The order the phases run in; the numbers are names. The drill comes before the
# rehearsal, so its email arrives while the rehearsal runs, and the stop comes
# after every proof.
PHASE_SPECS=(
  "00-preflight|agent-safe"
  "10-apis|human-run"
  "20-datasets-buckets|agent-safe"
  "25-dry-run|agent-safe"
  "30-secret|agent-safe"
  "40-iam|human-run"
  "45-wif|human-run"
  "50-build-deploy|agent-safe"
  "55-invoker|human-run"
  "60-scheduler|agent-safe"
  "65-config|agent-safe"
  "68-migration|human-run"
  "70-first-run|agent-safe"
  "75-lease-drill|agent-safe"
  "80-parity|agent-safe"
  "90-alert|agent-safe"
  "88-rehearsal|agent-safe"
  "85-review|human-run"
  "89-retention|human-run"
  "95-resume|human-run"
)

take_launch_lock
LAUNCH_PRODUCT_TREE="$(product_tree_at_head)"
# The UTC day of the launch, and its own folder for what the stop showed and
# what came back. PMAX_RUN_DAY is not this day.
LAUNCH_STARTED_AT="$(date -u +%Y-%m-%dT%H%M%SZ)"
LAUNCH_DAY="${LAUNCH_STARTED_AT%%T*}"
LAUNCH_FOLDER="$ROOT/deployments/$PROJECT/launches/$LAUNCH_STARTED_AT"
export LAUNCH_PRODUCT_TREE LAUNCH_DAY LAUNCH_FOLDER

# A plan resolves the image without preparing a generation or writing any
# ladder evidence.
if [[ "$PLAN" -eq 1 ]]; then resolve_ladder_image; fi

for spec in "${PHASE_SPECS[@]}"; do
  phase="${spec%%|*}"
  owner="${spec##*|}"
  script="$PHASE_ROOT/$phase.sh"
  [[ -f "$script" ]] || die "missing phase script: $script"
  printf '\nPHASE %s [%s]\n' "$phase" "$owner"
  # The clock runs from before the confirmation to after the phase's hooks.
  timing_begin "$phase"
  [[ "$owner" == "human-run" ]] && confirm_human_phase "$phase"
  if [[ "${OPERATOR_STOP:-}" == passed ]]; then
    assert_launch_code "$phase"
    [[ "$phase" != 89-retention ]] || assert_answer_in_time "$phase"
  fi
  # Source phases so validated state and immutable digests flow forward without
  # persisting credential material or shell-evaluating command output.
  # shellcheck source=/dev/null
  source "$script"
  if [[ "$phase" == 75-lease-drill ]]; then
    record_skipped_execution
  fi
  if [[ "$phase" == 85-review && "$PLAN" -eq 0 ]]; then
    bind_review_validation
  fi
  if [[ "$phase" == 95-resume ]]; then
    record_resume_completion
  fi
  timing_end "$phase" ok
done

echo "Deployment phases complete. Review the recorded deployment evidence."
LADDER_END_REACHED=1
