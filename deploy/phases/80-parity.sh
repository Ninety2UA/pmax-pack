#!/usr/bin/env bash
# Real-data parity is operator-run only. CI never reaches this phase.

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

BT=$'\x60'
printf 'LOCAL '
printf '%q ' env "PMAX_CONFIG=$CONFIG_URI" \
  "GOOGLE_ADS_CONFIGURATION_FILE_PATH=$CREDENTIAL_FILE" \
  "PMAX_IMAGE_DIGEST=$IMAGE_REF" uv run pmax-pack parity --source live \
  --account "$PARITY_ACCOUNT" --date "$PARITY_DATE"
printf '\n'

printf -v PARITY_SQL \
  "SELECT run_id, status, detail FROM ${BT}%s.%s.stages${BT} WHERE run_id = 'parity-%s-%s' AND stage = 'parity' QUALIFY ROW_NUMBER() OVER (ORDER BY event_ts DESC) = 1" \
  "$PROJECT" "$DATASET_OPS" "$PARITY_ACCOUNT" "$PARITY_DATE"
if [[ "$PLAN" -eq 1 ]]; then
  print_command bq --headless=true --project_id="$PROJECT" --location="$BIGQUERY_LOCATION" --format=json query \
    --use_legacy_sql=false "$PARITY_SQL"
else
  [[ "${PMAX_PARITY_LOCAL_CONFIRMED:-0}" == 1 ]] || \
    die "run the printed local parity command as $OPERATOR_IDENTITY, then set PMAX_PARITY_LOCAL_CONFIRMED=1"
  PARITY_EVIDENCE="$(bq --headless=true --project_id="$PROJECT" --location="$BIGQUERY_LOCATION" --format=json query \
    --use_legacy_sql=false "$PARITY_SQL")"
  PARITY_RUN_ID="parity-${PARITY_ACCOUNT}-${PARITY_DATE}"
  RECORD_DIR="$ROOT/deployments/$PROJECT"
  IMAGE_RECORD_KEY="${IMAGE_REF##*@}"
  IMAGE_RECORD_KEY="${IMAGE_RECORD_KEY//:/-}"
  PARITY_RECORD="$RECORD_DIR/parity-evidence-$IMAGE_RECORD_KEY.json"
  mkdir -p "$RECORD_DIR"
  # The operator checkout's installed package is the accepted authority for
  # the packaged parity pins. The parity run records the validated config's
  # api_version, so the expected pin comes from that config, not the default.
  PACKAGED_PARITY_PINS="$(uv run python -c 'import json, sys; from pmax_pack.config import load_config; from pmax_pack.parity import REFERENCE_COMMIT, reference_query_hash; print(json.dumps({"query_hash": reference_query_hash(), "reference_commit": REFERENCE_COMMIT, "api_version": load_config(sys.argv[1]).api_version}))' "$CONFIG_LOCAL")"
  VALIDATION_RECORD="$RECORD_DIR/signed-review-validation-$IMAGE_RECORD_KEY.json"
  uv run python - "$PARITY_EVIDENCE" "$IMAGE_REF" "$PARITY_RUN_ID" \
    "$PARITY_DATE" "$PARITY_RECORD" "${RUN_RECORD_PRESERVED:-0}" \
    "$PACKAGED_PARITY_PINS" "$RESOURCE_LABELS" "$VALIDATION_RECORD" \
    "${FIRST_DEPLOY_CONTINUATION:-0}" "$RECORD_DIR" "${LADDER_GENERATION:-}" \
    "${BASH_SOURCE[0]%/*}/../lib" <<'PY'
from __future__ import annotations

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
expected_pins = json.loads(sys.argv[7])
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
    "date": sys.argv[4],
    "image_digest": image_digest,
    "resource_labels": json.loads(sys.argv[8]),
    **{field: detail[field] for field in pin_fields},
}
path = Path(sys.argv[5])
preserve_existing = sys.argv[6] == "1"
# On an upgrade the parity identity is the one bound to the generation's
# review target in the ladder continuation: kept while that target is
# pending, fresh for a new target and for a new generation. The record and
# validation files decide nothing then.
sys.path.insert(0, sys.argv[13])
from review_binding import BindingStop, bind_parity, recover_validation  # noqa: E402

records = Path(sys.argv[11])
try:
    identity = None
    if sys.argv[10] != "1":
        identity = bind_parity(records, image=image_ref, generation=sys.argv[12],
                               parity_run_id=expected_run_id, date=sys.argv[4])
    if identity is None:
        recover_validation(records, image=image_ref, path=Path(sys.argv[9]))
except BindingStop as exc:
    raise SystemExit(f"phase-80 review binding: {exc}") from None
if identity is not None:
    record.update(identity)
elif path.exists() and preserve_existing:
    try:
        existing = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise SystemExit(f"existing parity evidence is invalid: {exc}") from None
    if not isinstance(existing, dict) or existing.get("image_digest") != image_ref:
        raise SystemExit("existing parity evidence does not match current image")
    # A same-digest upgrade reuses the digest-keyed record of an earlier
    # generation. An identity that an earlier signed review already validated
    # is consumed: carrying it forward would make phase 85 demand that old
    # parity instead of this generation's. A first-deployment continuation
    # keeps its identity until phase 95 records completion (mirrors phase 70).
    validated_parity_run_id = None
    validation_path = Path(sys.argv[9])
    if validation_path.exists():
        try:
            validation = json.loads(validation_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise SystemExit(f"existing review validation is invalid: {exc}") from None
        if isinstance(validation, dict) and validation.get("validated") is True:
            validated_parity_run_id = validation.get("parity_run_id")
    first_deploy_continuation = sys.argv[10] == "1"
    identity_consumed = (
        validated_parity_run_id is not None
        and existing.get("parity_run_id") == validated_parity_run_id
        and not first_deploy_continuation
    )
    if identity_consumed:
        print(
            f"existing parity identity {existing.get('parity_run_id')} already validated "
            f"by an earlier signed review; binding fresh parity {expected_run_id}"
        )
    else:
        existing.update({field: detail[field] for field in pin_fields})
        existing["resource_labels"] = json.loads(sys.argv[8])
        record = existing
        print(f"preserving unvalidated parity evidence identity: {path}")
temporary = path.with_suffix(path.suffix + ".tmp")
temporary.write_text(
    json.dumps(record, indent=2, sort_keys=True) + "\n",
    encoding="utf-8",
)
temporary.replace(path)
PY
fi
export PARITY_ACCOUNT PARITY_DATE IMAGE_RECORD_KEY
