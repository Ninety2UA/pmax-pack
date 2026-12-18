#!/usr/bin/env bash
# Shared bounded polling for Cloud Run Job executions.
# shellcheck disable=SC2034  # Result globals are consumed by sourcing phases.

# A describe answers value(status.completionTime,status.succeededCount,
# status.failedCount): up to three tab-separated fields, any of them empty, and
# anything after a third tab is ignored. No completion time is RUNNING; one
# succeeded task and no failed task is SUCCESS; everything else is FAILED. The
# fields are cut at each tab by hand: `IFS=$'\t' read` would merge the empty
# field of "<time>\t\t1" and read a failed execution as SUCCESS.
classify_execution_state() {
  local state="$1" tab=$'\t' completion rest succeeded="" failed=""
  completion="${state%%"$tab"*}"
  if [[ "$state" == *"$tab"* ]]; then
    rest="${state#*"$tab"}"
    succeeded="${rest%%"$tab"*}"
    if [[ "$rest" == *"$tab"* ]]; then
      rest="${rest#*"$tab"}"
      failed="${rest%%"$tab"*}"
    fi
  fi
  if [[ -z "$completion" ]]; then
    echo RUNNING
  elif [[ "$succeeded" == 1 && ( -z "$failed" || "$failed" == 0 ) ]]; then
    echo SUCCESS
  else
    echo FAILED
  fi
}

# The clock and the sleep of an adaptive wait; a harness replaces both.
execution_poll_clock() {
  date -u +%s
}

execution_poll_sleep() {
  sleep "$1"
}

# poll_execution NAME MAX_POLLS POLL_SECONDS ON_FAILURE [DEADLINE_SECONDS]
# With a deadline the wait is adaptive: a describe every 5 seconds for the first
# 30 seconds, then every 10, then every 30 once 10 minutes have passed, until
# the deadline in wall-clock seconds from the call. The time is read after each
# describe, a sleep that would pass the deadline is cut to end at it, and the
# poll after it is the last. Without a deadline it is a fixed interval and a
# number of polls, as a phase gets it when an operator sets either
# PMAX_EXECUTION_POLL_SECONDS or PMAX_EXECUTION_MAX_POLLS. Either way the fourth
# failed describe in a row ends the wait as DESCRIBE_ERROR, after a sleep of the
# interval (60 seconds in an adaptive wait) behind each of the first three.
poll_execution() {
  local execution_name="$1"
  local max_polls="$2"
  local poll_seconds="$3"
  local on_failure="$4"
  local deadline_seconds="${5:-}"
  local poll execution_state execution_result
  local consecutive_describe_failures=0
  local started elapsed pause

  EXECUTION_EXIT=1
  EXECUTION_RESULT="POLL_TIMEOUT"
  [[ -z "$deadline_seconds" ]] || started="$(execution_poll_clock)"
  for ((poll = 1; ; poll++)); do
    [[ -n "$deadline_seconds" || "$poll" -le "$max_polls" ]] || break
    if ! execution_state="$(gcloud run jobs executions describe "$execution_name" \
      --project="$PROJECT" --region="$REGION" \
      --format="value(status.completionTime,status.succeededCount,status.failedCount)" \
      --quiet)"; then
      consecutive_describe_failures=$((consecutive_describe_failures + 1))
      if [[ "$consecutive_describe_failures" -gt 3 ]]; then
        EXECUTION_RESULT="DESCRIBE_ERROR"
        "$on_failure" "$execution_name" "$EXECUTION_RESULT"
        return 0
      fi
      pause=60
    else
      consecutive_describe_failures=0
      execution_result="$(classify_execution_state "$execution_state")"
      case "$execution_result" in
        SUCCESS)
          EXECUTION_EXIT=0
          EXECUTION_RESULT="SUCCESS"
          return 0
          ;;
        FAILED)
          EXECUTION_RESULT="FAILED"
          "$on_failure" "$execution_name" "$EXECUTION_RESULT"
          return 0
          ;;
        RUNNING) pause="" ;;
        *) die "invalid Cloud Run execution status" ;;
      esac
    fi
    if [[ -z "$deadline_seconds" ]]; then
      if [[ "$poll" -lt "$max_polls" && "$poll_seconds" -gt 0 ]]; then
        sleep "$poll_seconds"
      fi
      continue
    fi
    elapsed=$(( $(execution_poll_clock) - started ))
    [[ "$elapsed" -lt "$deadline_seconds" ]] || break
    if [[ -z "$pause" ]]; then
      if [[ "$elapsed" -lt 30 ]]; then pause=5
      elif [[ "$elapsed" -lt 600 ]]; then pause=10
      else pause=30
      fi
    fi
    [[ $(( elapsed + pause )) -le "$deadline_seconds" ]] || pause=$(( deadline_seconds - elapsed ))
    execution_poll_sleep "$pause"
  done
  "$on_failure" "$execution_name" "$EXECUTION_RESULT"
}

# The deadline of an adaptive wait for a phase, or nothing when an operator set
# either poll variable and the phase keeps the fixed loop.
execution_poll_deadline() {
  if [[ -z "${PMAX_EXECUTION_POLL_SECONDS:-}" && -z "${PMAX_EXECUTION_MAX_POLLS:-}" ]]; then
    echo "$1"
  fi
}
