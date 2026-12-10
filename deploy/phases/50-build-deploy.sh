#!/usr/bin/env bash
# Build linux/amd64, resolve an immutable digest, and deploy full job state.

AR_REPOSITORY="pmax-pack"
IMAGE_BASE="${REGION}-docker.pkg.dev/${PROJECT}/${AR_REPOSITORY}/pmax-pack"
REQUESTED_IMAGE_REF="${PMAX_IMAGE_REF:-}"
[[ "${LADDER_PREPARED:-0}" == 1 ]] || prepare_ladder_continuation
if [[ -z "$REQUESTED_IMAGE_REF" && "${PMAX_FORCE_BUILD:-0}" != 1 && \
      -n "${LADDER_CONTINUATION_IMAGE_REF:-}" ]]; then
  REQUESTED_IMAGE_REF="$LADDER_CONTINUATION_IMAGE_REF"
  echo "continuation pass $LADDER_PASS_NUMBER: reusing partial-pass image $REQUESTED_IMAGE_REF (PMAX_FORCE_BUILD=1 starts a new build)"
fi
if [[ -z "${PMAX_IMAGE_REF:-}" ]]; then
  validate_ladder_image_reuse "$REQUESTED_IMAGE_REF"
fi
IMAGE_TAG="${PMAX_IMAGE_TAG:-$(date -u +%Y%m%d-%H%M%S)}"
TAGGED_IMAGE="${IMAGE_BASE}:${IMAGE_TAG}"

if [[ "$PLAN" -eq 1 ]]; then
  print_command gcloud artifacts repositories describe "$AR_REPOSITORY" \
    --project="$PROJECT" --location="$REGION" --quiet
  print_command gcloud artifacts repositories create "$AR_REPOSITORY" \
    --project="$PROJECT" --location="$REGION" --repository-format=docker \
    --description="pMax Performance Pack images" --quiet
else
  if ! resource_exists "repository $AR_REPOSITORY" gcloud artifacts repositories describe \
    "$AR_REPOSITORY" --project="$PROJECT" --location="$REGION" --format="value(name)" --quiet; then
    gcloud artifacts repositories create "$AR_REPOSITORY" \
      --project="$PROJECT" --location="$REGION" --repository-format=docker \
      --description="pMax Performance Pack images" --quiet
  fi
fi

if [[ -n "$REQUESTED_IMAGE_REF" ]]; then
  [[ "$REQUESTED_IMAGE_REF" == "$IMAGE_BASE@sha256:"* ]] || \
    die "PMAX_IMAGE_REF must be a digest-pinned image in $IMAGE_BASE"
  IMAGE_REF="$REQUESTED_IMAGE_REF"
  IMAGE_DIGEST="${IMAGE_REF##*@}"
  TAGGED_IMAGE="$IMAGE_REF"
  IMAGE_INSPECTION=""
  capture_cmd RESOLVED_REUSED_DIGEST gcloud artifacts docker images describe \
    "$IMAGE_REF" --project="$PROJECT" \
    --format="value(image_summary.digest)" --quiet
  if [[ "$PLAN" -eq 0 ]]; then
    [[ "$RESOLVED_REUSED_DIGEST" == "$IMAGE_DIGEST" ]] || \
      die "PMAX_IMAGE_REF digest did not resolve to the requested image"
  fi
else
  # Cloud Build is the default (no Docker VM on the operator machine, as in the
  # ARP); PMAX_BUILD_MODE=local builds with a local Docker engine instead.
  BUILD_MODE="${PMAX_BUILD_MODE:-cloud}"
  [[ "$BUILD_MODE" == cloud || "$BUILD_MODE" == local ]] || \
    die "PMAX_BUILD_MODE must be cloud or local"
  # Docker needs the gcloud credential helper for Artifact Registry before a
  # local push and before the manifest check in either mode (anonymous token ->
  # 403, live 2026-08-27). Idempotent local config.
  run_cmd gcloud auth configure-docker "$REGION-docker.pkg.dev" --quiet
  if [[ "$BUILD_MODE" == cloud ]]; then
    run_cmd gcloud builds submit "$ROOT" --project="$PROJECT" --region="$REGION" \
      --config="$ROOT/deploy/cloudbuild.yaml" \
      --gcs-source-staging-dir="gs://${PROJECT}_cloudbuild/source" \
      --service-account="projects/$PROJECT/serviceAccounts/$BUILD_SA" \
      --substitutions="_IMAGE=$TAGGED_IMAGE" --quiet
  else
    run_cmd docker buildx build --platform linux/amd64 --push \
      --tag "$TAGGED_IMAGE" "$ROOT"
  fi
  capture_cmd IMAGE_INSPECTION docker buildx imagetools inspect "$TAGGED_IMAGE" \
    --format '{{json .}}'
  if [[ "$PLAN" -eq 0 ]]; then
    uv run python - "$IMAGE_INSPECTION" <<'PY'
from __future__ import annotations

import json
import sys

manifest = json.loads(sys.argv[1])


def objects(value):
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from objects(child)
    elif isinstance(value, list):
        for child in value:
            yield from objects(child)


if not any(
    {str(key).lower(): value for key, value in item.items()}.get("os") == "linux"
    and {str(key).lower(): value for key, value in item.items()}.get("architecture")
    == "amd64"
    for item in objects(manifest)
):
    raise SystemExit("published image manifest lacks linux/amd64")
PY
  fi

  capture_cmd IMAGE_DIGEST gcloud artifacts docker images describe "$TAGGED_IMAGE" \
    --project="$PROJECT" --format="value(image_summary.digest)" --quiet
  if [[ "$PLAN" -eq 1 ]]; then
    IMAGE_DIGEST="sha256:PLAN_DIGEST"
  fi
  [[ "$IMAGE_DIGEST" == sha256:* ]] || die "image digest did not resolve"
  IMAGE_REF="${IMAGE_BASE}@${IMAGE_DIGEST}"
fi

bind_ladder_image "$IMAGE_REF"

# A night takes about 4.5 minutes, so the job's own task timeout is 1h and
# a hung scheduled run stops within the hour. Executions that pass their own
# --task-timeout keep it: phase 70's first run and backfill (24h) and phase 88's
# rebuilds (6h). Phase 75's drill runs and phase 90's probe use this 1h default.
# Every --set-secrets deploy adds a newly named secret volume.
# gcloud applies mount removal, then volume removal, then the secret, so
# --clear-volume-mounts must accompany --clear-volumes: without it the old /secrets
# mount survives its volume and the new secret mount is refused.
run_cmd gcloud run jobs deploy pmax-pack-daily --project="$PROJECT" \
  --region="$REGION" --image="$IMAGE_REF" --service-account="$RUNTIME_SA" \
  --labels="app=pmax,env=$PMAX_ENV" \
  --tasks=1 --max-retries=0 --task-timeout=1h --memory=2Gi \
  --set-env-vars="PMAX_CONFIG=$CONFIG_URI,PMAX_REPORT_BUCKET=$REPORT_BUCKET,PMAX_IMAGE_DIGEST=$IMAGE_REF,GOOGLE_ADS_CONFIGURATION_FILE_PATH=/secrets/google-ads.yaml,OTEL_SDK_DISABLED=true" \
  --clear-volume-mounts --clear-volumes \
  --set-secrets="/secrets/google-ads.yaml=$SECRET_NAME:$SECRET_VERSION" \
  --args=run --quiet

# Read the job back and refuse unless exactly one secret volume serves /secrets
# from the pinned version of this project's pack secret.
capture_cmd DEPLOYED_JOB_JSON gcloud run jobs describe pmax-pack-daily \
  --project="$PROJECT" --region="$REGION" --format=json --quiet
if [[ "$PLAN" -eq 0 ]]; then
  uv run python - "$DEPLOYED_JOB_JSON" "$SECRET_NAME" "$SECRET_VERSION" \
    "$PROJECT" "${PROJECT_NUMBER:-}" <<'PY_SECRET_VOLUME' || \
    die "deployed job does not carry exactly one pinned secret volume at /secrets"
from __future__ import annotations

import json
import sys

job_text, secret_name, secret_version, project, project_number = sys.argv[1:]


def refuse(reason: str) -> None:
    raise SystemExit("job read-back: " + reason)


def dicts(value: object, what: str) -> list[dict]:
    if value is None:
        return []
    if not isinstance(value, list) or not all(isinstance(item, dict) for item in value):
        refuse(what + " is not a list of objects")
    return value


try:
    task = json.loads(job_text)["spec"]["template"]["spec"]["template"]["spec"]
except (ValueError, KeyError, TypeError):
    refuse("the description is not a Cloud Run job")
if not isinstance(task, dict):
    refuse("the description is not a Cloud Run job")
if not secret_version.isdigit():
    refuse("the secret version must be a pinned number")
volumes = [item for item in dicts(task.get("volumes"), "volumes") if "secret" in item]
if len(volumes) != 1:
    refuse(f"expected exactly one secret volume, found {len(volumes)}")
volume = volumes[0]
volume_name = volume.get("name")
if not isinstance(volume_name, str) or not volume_name:
    refuse("the secret volume has no name")
source = volume["secret"]
if not isinstance(source, dict):
    refuse("the secret volume has no source")
# The short name, or this project's full resource name by id or number; never
# another project's secret of the same name.
accepted = {secret_name, f"projects/{project}/secrets/{secret_name}"}
if project_number:
    accepted.add(f"projects/{project_number}/secrets/{secret_name}")
if source.get("secretName") not in accepted:
    refuse("the secret volume does not serve the pack secret")
items = dicts(source.get("items"), "secret items")
if [(item.get("key"), item.get("path")) for item in items] != [(secret_version, "google-ads.yaml")]:
    refuse("the secret volume is not the pinned version at google-ads.yaml")
mounts = [mount for container in dicts(task.get("containers"), "containers")
          for mount in dicts(container.get("volumeMounts"), "volume mounts")]
if [mount.get("mountPath") for mount in mounts if mount.get("name") == volume_name] != ["/secrets"]:
    refuse("the secret volume is not mounted once at /secrets")
if [mount for mount in mounts if mount.get("mountPath") == "/secrets" and mount.get("name") != volume_name]:
    refuse("another volume is mounted at /secrets")
PY_SECRET_VOLUME
fi

export AR_REPOSITORY IMAGE_BASE IMAGE_TAG TAGGED_IMAGE IMAGE_INSPECTION IMAGE_DIGEST IMAGE_REF
