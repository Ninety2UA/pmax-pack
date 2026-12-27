#!/usr/bin/env bash
# Bootstrap or confirm the config object and record non-secret deployment state.

RECORD_DIR="$ROOT/deployments/$PROJECT"

# The deployment record (deployment.yaml) and the pending record
# (deployment-pending.json) are each written whole: under a private temporary
# name, flushed to disk, then renamed into place. A cut leaves the previous
# file or the new one, never a part: on an upgrade the record holds the only
# saved secret pin, which phase 30 and a rollback read.
write_deployment_record() {
  mkdir -p "$RECORD_DIR"
  uv run python - "$1" "$RECORD_DIR" "$PROJECT" "$REGION" "$CONFIG_URI" "$CONFIG_LOCAL" "$IMAGE_REF" \
    "$SECRET_NAME" "$SECRET_VERSION" "$OAUTH_STATUS" "$OPERATOR_IDENTITY" "${CONFIG_GENERATION:-}" <<'PY_DEPLOYMENT_RECORD'
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sys
import uuid

(kind, directory, project, region, config_uri, config_local, image, secret, version, oauth, operator,
 generation) = sys.argv[1:]
directory = Path(directory)
now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
if kind == "pending":
    # Before the first upload: the pin of this launch and the sha256 of the
    # bytes it uploads. A later launch takes the pin only when the config
    # object's bytes have that sha256 (phase 30).
    target, prefix = directory / "deployment-pending.json", ".deployment-pending-"
    text = json.dumps({"project": project, "region": region, "config_uri": config_uri,
                       "config_sha256": hashlib.sha256(Path(config_local).read_bytes()).hexdigest(),
                       "sm_resource": secret, "sm_version": version, "image": image, "saved_at": now},
                      indent=2, sort_keys=True) + "\n"
else:
    target, prefix = directory / "deployment.yaml", ".deployment-record-"
    text = "".join(f"{line}\n" for line in (
        f"deployed_at_utc: {now}", f"project: {project}", f"region: {region}", f"config_uri: {config_uri}",
        f"config_generation: '{generation}'", f"image: {image}", f"sm_resource: {secret}",
        f"sm_version: {version}", f"oauth_publishing_status: {oauth}", f"operator: {operator}"))
temporary = directory / (prefix + uuid.uuid4().hex)
try:
    with os.fdopen(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w", encoding="utf-8") as stream:
        stream.write(text)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, target)
finally:
    temporary.unlink(missing_ok=True)
if kind == "record":
    # The record now holds the pin; the pending one is spent.
    (directory / "deployment-pending.json").unlink(missing_ok=True)
PY_DEPLOYMENT_RECORD
}

if [[ "$UPGRADE" -eq 0 || "${FIRST_DEPLOY_CONFIG_PENDING:-0}" -eq 1 ]]; then
  # A first deploy creates the config object and never replaces one. An
  # existing object belongs to a deployment this ladder did not detect. A first
  # deploy resumed after phase 50 (phase 00 proved the object absent) uploads
  # the same way. Its pin and config sha256 are saved before the upload, so a
  # stop between the upload and the record leaves what phase 30 reconciles.
  if [[ "$PLAN" -eq 1 ]]; then
    print_command gcloud storage cp "$CONFIG_LOCAL" "$CONFIG_URI" \
      --if-generation-match=0 --project="$PROJECT" --quiet
  else
    write_deployment_record pending || die "could not save the pending deployment record before the upload"
    gcloud storage cp "$CONFIG_LOCAL" "$CONFIG_URI" \
      --if-generation-match=0 --project="$PROJECT" --quiet || \
      die "first deploy refused to replace $CONFIG_URI: the object already exists or the upload failed"
  fi
fi

# Bind the generation to the bytes preflight actually validated. A concurrent
# upload must refuse before migration rather than mix local and runtime config.
read_config_generation
if [[ "$PLAN" -eq 0 ]]; then
  CONFIG_GENERATION="$CONFIG_GENERATION_READ"
  write_deployment_record record || die "could not write the deployment record"
fi
export CONFIG_GENERATION
