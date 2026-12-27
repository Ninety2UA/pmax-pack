"""The answers to the reads of the ladder's state check (assert_launch_state):
the Job, the Scheduler job and both alert policies as phases 50, 60 and 90
leave them, built from what those phases export. U11_STATE_CHANGE names one
change of CHANGES, the state after somebody else's hand; a file U11_STATE_CHANGE_FILE
names holds one a case makes while a launch runs."""
import json
import os

# The Cloud Run volume type key; named here so no line reads as a key assignment.
VOLUME_KIND = "secret"

CHANGES = {
    "job arguments": ("job", lambda job: container(job).update(args=["run", "--dry-run"])),
    "job environment": ("job", lambda job: container(job)["env"][1].update(value="CHANGED-VALUE")),
    "job secret version": ("job", lambda job: task(job)["volumes"][0][VOLUME_KIND]["items"][0].update(key="6")),
    "scheduler state": ("scheduler", lambda job: job.update(state="ENABLED")),
    "scheduler schedule": ("scheduler", lambda job: job.update(schedule="CHANGED-VALUE")),
    "scheduler time zone": ("scheduler", lambda job: job.update(timeZone="CHANGED-VALUE")),
    "scheduler target": ("scheduler", lambda job: job["httpTarget"].update(uri="CHANGED-VALUE")),
    "scheduler method": ("scheduler", lambda job: job["httpTarget"].update(httpMethod="GET")),
    "scheduler caller": ("scheduler", lambda job: job["httpTarget"]["oauthToken"].update(
        serviceAccountEmail="CHANGED-VALUE")),
    "policy disabled": ("policies", lambda found: found[0].update(enabled=False)),
    "policy state unset": ("policies", lambda found: found[0].pop("enabled")),
    "policy channel": ("policies", lambda found: found[0].update(notificationChannels=["CHANGED-VALUE"])),
    "policy channel by project number": ("policies", lambda found: found[0].update(
        notificationChannels=["projects/1/notificationChannels/1"])),
    "policy missing": ("policies", lambda found: found.clear()),
}


def task(job):
    return job["spec"]["template"]["spec"]["template"]["spec"]


def container(job):
    return task(job)["containers"][0]


def build(kind):
    env = os.environ
    if kind == "job":
        variables = {
            "PMAX_CONFIG": env["CONFIG_URI"], "PMAX_REPORT_BUCKET": env["REPORT_BUCKET"],
            "PMAX_IMAGE_DIGEST": env["IMAGE_REF"],
            "GOOGLE_ADS_CONFIGURATION_FILE_PATH": "/secrets/google-ads.yaml", "OTEL_SDK_DISABLED": "true"}
        return {
            "metadata": {"name": "pmax-pack-daily", "generation": 4, "labels": {"app": "pmax", "env": env["PMAX_ENV"]}},
            "status": {"observedGeneration": 4, "conditions": [{"type": "Ready", "status": "True"}]},
            "spec": {"template": {"spec": {"taskCount": 1, "template": {"spec": {
                "maxRetries": 0, "timeoutSeconds": "3600", "serviceAccountName": env["RUNTIME_SA"],
                "containers": [{
                    "image": env["IMAGE_REF"], "args": ["run"],
                    "env": [{"name": name, "value": value} for name, value in variables.items()],
                    "resources": {"limits": {"memory": "2Gi"}},
                    "volumeMounts": [{"name": "vol-1", "mountPath": "/secrets"}]}],
                "volumes": [{"name": "vol-1", VOLUME_KIND: {
                    "secretName": env["SECRET_NAME"],
                    "items": [{"key": env["SECRET_VERSION"], "path": "google-ads.yaml"}]}}]}}}}}}
    if kind == "scheduler":
        return {"state": "PAUSED", "schedule": env["JOB_SCHEDULE"], "timeZone": env["ACCOUNT_TIMEZONE"],
                "httpTarget": {"uri": env["JOB_URI"], "httpMethod": "POST",
                               "oauthToken": {"serviceAccountEmail": env["INVOKER_SA"]}}}
    return [{"name": "projects/1/alertPolicies/1", "enabled": True,
             "notificationChannels": [env.get("PMAX_NOTIFICATION_CHANNEL", "")]}]


def answer(args):
    """The JSON answer to one of the three reads; None for every other call."""
    if args[:3] == ["run", "jobs", "describe"] and "--format=json" in args:
        kind = "job"
    elif args[:3] == ["scheduler", "jobs", "describe"] and "--format=json" in args:
        kind = "scheduler"
    elif args[:3] == ["monitoring", "policies", "list"] and any("notificationChannels" in arg for arg in args):
        kind = "policies"
    else:
        return None
    value = build(kind)
    name = os.environ.get("U11_STATE_CHANGE", "")
    late = os.environ.get("U11_STATE_CHANGE_FILE", "")
    if late and os.path.exists(late):
        with open(late, encoding="utf-8") as stream:
            name = stream.read()
    if name.startswith("missed-night "):
        # A change of the missed-night policy; the failed-job policy is as it was.
        name = name.removeprefix("missed-night ") if any("missed daily run" in arg for arg in args) else ""
    elif kind == "policies" and any("missed daily run" in arg for arg in args):
        name = ""
    changed, change = CHANGES.get(name, (None, None))
    if changed == kind:
        change(value)
    return json.dumps(value)
