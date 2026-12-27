#!/usr/bin/env bash
# Build linux/amd64, resolve an immutable digest, and deploy full job state.

AR_REPOSITORY="pmax-pack"
IMAGE_BASE="${REGION}-docker.pkg.dev/${PROJECT}/${AR_REPOSITORY}/pmax-pack"
[[ "${LADDER_PREPARED:-0}" == 1 ]] || prepare_ladder_continuation
REQUESTED_IMAGE_REF="$(ladder_reuse_image)"
if [[ -z "${PMAX_IMAGE_REF:-}" && -n "$REQUESTED_IMAGE_REF" ]]; then
  echo "continuation: reusing partial-pass image $REQUESTED_IMAGE_REF (PMAX_FORCE_BUILD=1 starts a new build)"
fi
# An upgrade builds and deploys only from the committed build inputs of this
# checkout, and deploys no image this checkout did not build from them: a
# named image and an unfinished generation's alike need the build record of this checkout's product tree, in a generation at
# most seven days old. A first install may name any image, and builds from
# any checkout; its build record says whether the inputs were the committed
# ones, which a later upgrade's reuse of that image needs.
if [[ "${LADDER_ORIGIN_UPGRADE:-${UPGRADE:-0}}" -eq 1 ]]; then
  check_ladder_sources "$REQUESTED_IMAGE_REF"
else
  [[ -n "${PMAX_IMAGE_REF:-}" ]] || validate_ladder_image_reuse "$REQUESTED_IMAGE_REF"
  [[ -n "$REQUESTED_IMAGE_REF" ]] || read_ladder_sources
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
  record_ladder_build "$IMAGE_REF"
fi

bind_ladder_image "$IMAGE_REF"

job_settings

# The deploy removes every environment variable, secret, volume, mount and
# command before it sets its own, so it is left out only when one describe of
# the job shows the whole state it would leave (job_state_matches). A describe
# that fails or cannot be read is a difference, and the deploy runs.
JOB_DEPLOY=1
JOB_BEFORE_JSON=""
if [[ "$PLAN" -eq 1 ]]; then
  print_command gcloud run jobs describe pmax-pack-daily \
    --project="$PROJECT" --region="$REGION" --format=json --quiet
elif JOB_BEFORE_JSON="$(gcloud run jobs describe pmax-pack-daily \
    --project="$PROJECT" --region="$REGION" --format=json --quiet 2>/dev/null)" && \
    job_state_matches "$JOB_BEFORE_JSON" "; deploying"; then
  JOB_DEPLOY=0
  echo "job state matches, not written: run jobs deploy"
fi

if [[ "$JOB_DEPLOY" -eq 1 ]]; then
  # A night takes about 4.5 minutes, so the job's own task timeout is 1h and
  # a hung scheduled run stops within the hour. Executions that pass their own
  # --task-timeout keep it: phase 70's first run and backfill (24h) and phase 88's
  # rebuilds (6h). Phase 75's drill runs and phase 90's probe use this 1h default.
  # Every --set-secrets deploy adds a newly named secret volume.
  # gcloud applies mount removal, then volume removal, then the secret, so
  # --clear-volume-mounts must accompany --clear-volumes: without it the old /secrets
  # mount survives its volume and the new secret mount is refused. A command
  # override survives a deploy that does not name one; --command= resets it to
  # the image's entrypoint.
  mark_ladder_deploy pending "$JOB_BEFORE_JSON" "${PREVIOUS_IMAGE:-}"
  run_cmd gcloud run jobs deploy pmax-pack-daily --project="$PROJECT" \
    --region="$REGION" --image="$IMAGE_REF" --service-account="$RUNTIME_SA" \
    --labels="app=pmax,env=$PMAX_ENV" \
    --tasks="$JOB_TASKS" --max-retries="$JOB_MAX_RETRIES" --task-timeout="$JOB_TASK_TIMEOUT" --memory="$JOB_MEMORY" \
    --set-env-vars="$JOB_ENV_VARS" \
    --clear-volume-mounts --clear-volumes \
    --set-secrets="/secrets/google-ads.yaml=$SECRET_NAME:$SECRET_VERSION" \
    --command= --args=run --quiet

  # Read the job back and refuse unless exactly one secret volume serves /secrets
  # from the pinned version of this project's pack secret, with the default file
  # modes, and the job keeps the image's command and no breakglass exception.
  capture_cmd DEPLOYED_JOB_JSON gcloud run jobs describe pmax-pack-daily \
    --project="$PROJECT" --region="$REGION" --format=json --quiet
else
  # The read that showed the match is checked as a read-back would be.
  DEPLOYED_JOB_JSON="$JOB_BEFORE_JSON"
fi
if [[ "$PLAN" -eq 0 ]]; then
  uv run python - "$DEPLOYED_JOB_JSON" "$SECRET_NAME" "$SECRET_VERSION" \
    "$PROJECT" "${PROJECT_NUMBER:-}" "$IMAGE_REF" <<'PY_SECRET_VOLUME' || \
    die "deployed job failed its read-back"
from __future__ import annotations

import json
import sys

job_text, secret_name, secret_version, project, project_number, image = sys.argv[1:]


def refuse(reason: str) -> None:
    raise SystemExit("job read-back: " + reason)


def dicts(value: object, what: str) -> list[dict]:
    if value is None:
        return []
    if not isinstance(value, list) or not all(isinstance(item, dict) for item in value):
        refuse(what + " is not a list of objects")
    return value


def string_map(value: object) -> bool:
    """Labels and annotations: an object whose keys and values are all strings."""
    return isinstance(value, dict) and all(isinstance(key, str) and isinstance(item, str)
                                           for key, item in value.items())


try:
    job = json.loads(job_text)
    task = job["spec"]["template"]["spec"]["template"]["spec"]
    metadata = job["metadata"]
    annotations = metadata.get("annotations", {})
    labels = metadata.get("labels", {})
except (ValueError, KeyError, TypeError, AttributeError):
    refuse("the description is not a Cloud Run job")
if not isinstance(task, dict):
    refuse("the description is not a Cloud Run job")
if not string_map(annotations):
    refuse("the job annotations are not a map of strings")
if not string_map(labels):
    refuse("the job labels are not a map of strings")
if "run.googleapis.com/binary-authorization-breakglass" in annotations:
    refuse("the job still carries a breakglass exception")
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


def default_mode(holder: dict, key: str) -> bool:
    """Cloud Run's file mode default: the key left out, 0 or 0444."""
    if key not in holder:
        return True
    value = holder[key]
    return isinstance(value, int) and not isinstance(value, bool) and value in (0, 0o444)


if not default_mode(source, "defaultMode") or not all(default_mode(item, "mode") for item in items):
    refuse("the secret file does not have the default mode")
containers = dicts(task.get("containers"), "containers")
# The deploy counts as done only once the job runs the candidate.
if [container.get("image") for container in containers] != [image]:
    refuse("the job does not run the candidate's image")
# A cleared override reads as no command or an empty list; nothing else.
if any(container.get("command", []) != [] for container in containers):
    refuse("the job overrides the image command")
mounts = [mount for container in containers
          for mount in dicts(container.get("volumeMounts"), "volume mounts")]
if [mount.get("mountPath") for mount in mounts if mount.get("name") == volume_name] != ["/secrets"]:
    refuse("the secret volume is not mounted once at /secrets")
if any("subPath" in mount for mount in mounts if mount.get("name") == volume_name):
    refuse("the secret volume is mounted through a sub path")
if [mount for mount in mounts if mount.get("mountPath") == "/secrets" and mount.get("name") != volume_name]:
    refuse("another volume is mounted at /secrets")
PY_SECRET_VOLUME
fi
mark_ladder_deploy deployed

export AR_REPOSITORY IMAGE_BASE IMAGE_TAG TAGGED_IMAGE IMAGE_INSPECTION IMAGE_DIGEST IMAGE_REF
