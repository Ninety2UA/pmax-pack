#!/usr/bin/env bash
# Run live parity on real rows as the operator, on this machine, and record it.
# CI never reaches this phase.

PARITY_ACCOUNT="${PMAX_PARITY_ACCOUNT:-${ACCOUNTS_CSV%%,*}}"
PARITY_DATE="${PMAX_PARITY_DATE:-$RUN_DAY}"
# Before any cloud call, parity proves this deployment only for one of its configured accounts.
case ",$ACCOUNTS_CSV," in
  *",$PARITY_ACCOUNT,"*) [[ -n "$PARITY_ACCOUNT" ]] || die "parity account is empty" ;;
  *) die "parity account $PARITY_ACCOUNT is not in the configured accounts" ;;
esac

# Check live labels, retaining only pack values and a count of other keys.
# Never persist foreign label values, dataset metadata, or access entries.
# Phase 20 set the dataset and bucket labels earlier in this pass and phase 50
# deployed the job with its labels, but neither keeps a record: their exit codes
# only say the write returned. These describes read the labels back and are the
# one recorded proof, kept in the parity evidence that the RUNBOOK's Go/No-Go
# table names for labels, so they stay.
RESOURCE_LABELS="$(uv run python - "$CONFIG_LOCAL" "$PLAN" "$DATASETS_CSV" <<'PY'
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import re
import shlex
import subprocess
import sys
import time
from pmax_pack.config import load_config

config = load_config(sys.argv[1])
plan = sys.argv[2] == "1"
project = config.deployment.project
region = config.deployment.region
result = {"datasets": {}, "buckets": {}, "jobs": {}}


def labels(response: subprocess.CompletedProcess, *, job: bool = False) -> dict:
    """Retain only the live labels from a resource describe response."""
    if response.returncode:
        raise SystemExit("resource label describe failed")
    try:
        data = json.loads(response.stdout)
        value = data.get("metadata", {}).get("labels", {}) if job else data.get("labels", {})
        if not isinstance(value, dict) or any(not isinstance(k, str) or not isinstance(v, str) for k, v in value.items()):
            raise ValueError
    except (ValueError, AttributeError):
        raise SystemExit("resource labels are not a JSON dictionary") from None
    if value.get("app") != "pmax" or value.get("env") != config.env:
        raise SystemExit("resource labels do not match app=pmax and configured env")
    return {"app": value["app"], "env": value["env"],
            "other_label_count": len(set(value) - {"app", "env"})}


# (kind, name, command) in the order the answers are judged: the datasets
# phase 00 exported for phase 20 to create and label, the two buckets, the job.
reads = [("datasets", dataset, [
    "bq", "--headless=true", f"--project_id={project}", "--format=json", "show", "--dataset",
    f"{project}:{dataset}",
]) for dataset in dict.fromkeys(sys.argv[3].split(","))]
reads += [("buckets", bucket, [
    "gcloud", "storage", "buckets", "describe", f"gs://{bucket}",
    f"--project={project}", "--format=json(labels)", "--quiet",
]) for bucket in (config.buckets.report_bucket, config.buckets.config_bucket)]
reads.append(("jobs", "pmax-pack-daily", [
    "gcloud", "run", "jobs", "describe", "pmax-pack-daily", f"--project={project}",
    f"--region={region}", "--format=json(metadata.labels)", "--quiet",
]))
if plan:
    # Stdout is this capture's JSON; the shell prints these lines on its
    # own stdout below, where every other phase's plan lines go.
    result["plan"] = ["PLAN  " + shlex.join(command) for _kind, _name, command in reads]
    for kind, name, _command in reads:
        result[kind][name] = {}
else:
    # The first read runs alone, so the rest find a fresh token in the shared
    # credential store; the rest run at once. Their answers are judged in the
    # order above, so the first failing resource of that order decides the
    # message. A read whose whole failure is the lock of that store
    # (concurrent gcloud and bq processes) is made again, three attempts in
    # all; a read still locked then stops the capture with that reason. A
    # lock warning beside another error is that other error.
    refusal = re.compile(r"(HTTP ?Error|HTTP|status|code|error)[^a-z0-9]{0,3}40[13]([^0-9]|$)"
                         r"|PERMISSION_DENIED|UNAUTHENTICATED|access denied|permission denied"
                         r"|does not have permission", re.I)

    def lock_is_the_whole_failure(response: subprocess.CompletedProcess) -> bool:
        lines = [line for line in response.stderr.splitlines() if line.strip()]
        return (response.returncode != 0 and not response.stdout.strip() and bool(lines)
                and all("database is locked" in line for line in lines)
                and not refusal.search(response.stderr))

    def describe(command: list[str]) -> subprocess.CompletedProcess:
        for attempt in range(1, 4):
            response = subprocess.run(command, text=True, stdout=subprocess.PIPE,
                                      stderr=subprocess.PIPE, check=False)
            if not lock_is_the_whole_failure(response):
                return response
            if attempt < 3:
                time.sleep(attempt)
        raise SystemExit("resource label describe failed: the local credential store of gcloud and bq "
                         "stayed locked (database is locked) through three attempts; close other gcloud "
                         "and bq processes and run the pass again")

    (first_kind, first_name, first_command), *rest = reads
    result[first_kind][first_name] = labels(describe(first_command), job=first_kind == "jobs")
    # map yields in that order, so an exception of a later read is raised
    # only after every earlier answer was judged.
    with ThreadPoolExecutor(max_workers=max(1, len(rest))) as pool:
        responses = pool.map(describe, [command for _kind, _name, command in rest])
        for (kind, name, _command), response in zip(rest, responses):
            result[kind][name] = labels(response, job=kind == "jobs")
result["observed_at"] = datetime.now(timezone.utc).isoformat()
print(json.dumps(result))
PY
)" || die "parity resource label capture failed"
if [[ "$PLAN" -eq 1 ]]; then
  uv run python -c 'import json, sys; print("\n".join(json.loads(sys.argv[1]).get("plan", [])))' \
    "$RESOURCE_LABELS"
fi

[[ -z "${PMAX_PARITY_LOCAL_CONFIRMED:-}" ]] || \
  echo "phase 80: PMAX_PARITY_LOCAL_CONFIRMED is not read; this phase runs parity itself"

# The run id of this launch's parity run, and only that run counts: a row of
# the same account and day from another launch, or from a run by hand, proves
# nothing here. A tag is p80- and 16 hex digits; parity adds it to its run id.
if [[ "$PLAN" -eq 1 ]]; then
  PARITY_RUN_TAG=p80-plan-attempt
else
  PARITY_RUN_TAG="p80-$(uv run python -c 'import secrets; print(secrets.token_hex(8))')" || \
    die "phase 80 could not draw its run tag"
  [[ "$PARITY_RUN_TAG" =~ ^p80-[0-9a-f]{16}$ ]] || die "the phase-80 run tag is not p80- and 16 hex digits"
fi
PARITY_RUN_ID="parity-${PARITY_ACCOUNT}-${PARITY_DATE}-${PARITY_RUN_TAG}"
PARITY_COMMAND=(env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= "PMAX_CONFIG=$CONFIG_URI"
  "GOOGLE_ADS_CONFIGURATION_FILE_PATH=$CREDENTIAL_FILE" "PMAX_IMAGE_DIGEST=$IMAGE_REF"
  "PMAX_RUN_ID=$PARITY_RUN_TAG" uv run pmax-pack parity --source live
  --account "$PARITY_ACCOUNT" --date "$PARITY_DATE")
BT=$'\x60'
printf -v PARITY_SQL \
  "SELECT run_id, status, detail FROM ${BT}%s.%s.stages${BT} WHERE run_id = '%s' AND stage = 'parity' QUALIFY ROW_NUMBER() OVER (ORDER BY event_ts DESC) = 1" \
  "$PROJECT" "$DATASET_OPS" "$PARITY_RUN_ID"
if [[ "$PLAN" -eq 1 ]]; then
  print_command "${PARITY_COMMAND[@]}"
  print_command bq --headless=true --project_id="$PROJECT" --location="$BIGQUERY_LOCATION" --format=json query \
    --use_legacy_sql=false "$PARITY_SQL"
else
  echo "phase 80: live parity of account $PARITY_ACCOUNT for $PARITY_DATE, run $PARITY_RUN_ID"
  "${PARITY_COMMAND[@]}" || \
    die "phase 80 stopped: the parity run $PARITY_RUN_ID did not pass (exit $?); its output is above"
  PARITY_EVIDENCE="$(bq --headless=true --project_id="$PROJECT" --location="$BIGQUERY_LOCATION" --format=json query \
    --use_legacy_sql=false "$PARITY_SQL")"
  RECORD_DIR="$ROOT/deployments/$PROJECT"
  PARITY_RECORD="$RECORD_DIR/parity-evidence-$(image_record_key "$IMAGE_REF").json"
  mkdir -p "$RECORD_DIR"
  # The operator checkout's installed package is the accepted authority for
  # the packaged parity pins. The parity run records the validated config's
  # api_version, so the expected pin comes from that config, not the default.
  PACKAGED_PARITY_PINS="$(uv run python -c 'import json, sys; from pmax_pack.config import load_config; from pmax_pack.parity import REFERENCE_COMMIT, reference_query_hash; print(json.dumps({"query_hash": reference_query_hash(), "reference_commit": REFERENCE_COMMIT, "api_version": load_config(sys.argv[1]).api_version}))' "$CONFIG_LOCAL")"
  # Phase 85 of this launch takes the record with these bytes only.
  PARITY_RECORD_SHA256="$(uv run python - "$PARITY_EVIDENCE" "$IMAGE_REF" "$PARITY_RUN_ID" \
    "$PARITY_DATE" "$PARITY_RECORD" "$PACKAGED_PARITY_PINS" "$RESOURCE_LABELS" "$PARITY_ACCOUNT" <<'PY'
from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

rows = json.loads(sys.argv[1])
if len(rows) != 1 or rows[0].get("status") != "SUCCESS":
    raise SystemExit("operator-run local parity lacks a SUCCESS ledger row")
expected_run_id = sys.argv[3]
if rows[0].get("run_id") != expected_run_id:
    raise SystemExit("operator-run local parity run_id mismatch")
try:
    detail = json.loads(rows[0]["detail"])
except (KeyError, TypeError, json.JSONDecodeError):
    raise SystemExit("operator-run local parity ledger row has missing or invalid detail") from None
if not isinstance(detail, dict):
    raise SystemExit("operator-run local parity ledger row has missing or invalid detail")
image_ref = sys.argv[2]
image_digest = detail.get("image_digest")
if image_digest != image_ref:
    raise SystemExit(
        f"operator-run local parity image_digest mismatch: expected {image_ref}, got {image_digest}"
    )
expected_pins = json.loads(sys.argv[6])
pin_fields = ("query_hash", "reference_commit", "api_version")
for field in pin_fields:
    actual = detail.get(field)
    expected = expected_pins[field]
    if actual != expected:
        raise SystemExit(
            f"operator-run local parity {field} mismatch: expected {expected}, got {actual}"
        )
# A SUCCESS row that compared nothing proves nothing.
result = detail.get("result")
matched = result.get("matched_metrics") if isinstance(result, dict) else None
if type(matched) is not int or matched <= 0:
    raise SystemExit("operator-run local parity compared no metrics (matched_metrics must be positive)")
record = {
    "parity_run_id": expected_run_id,
    "account": sys.argv[8],
    "date": sys.argv[4],
    "image_digest": image_digest,
    "matched_metrics": matched,
    "resource_labels": json.loads(sys.argv[7]),
    **{field: detail[field] for field in pin_fields},
}
path = Path(sys.argv[5])
data = (json.dumps(record, indent=2, sort_keys=True) + "\n").encode("utf-8")
temporary = path.with_suffix(path.suffix + ".tmp")
temporary.write_bytes(data)
temporary.replace(path)
print(hashlib.sha256(data).hexdigest())
PY
)" || die "phase 80 stopped: the parity run $PARITY_RUN_ID is no proof for this launch"
  export PARITY_RECORD PARITY_RECORD_SHA256
fi
