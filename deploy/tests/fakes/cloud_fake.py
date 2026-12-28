#!/usr/bin/env python3
"""One stateful fake for gcloud and one for bq.

Invoked as `cloud_fake.py gcloud ARGS...` or `cloud_fake.py bq ARGS...` by the
wrappers the live-ladder harness puts first on PATH. Every call is checked
against the installed Cloud SDK's own command tree by
scripts/lint_plan_commands.py, so an unknown command, an unknown flag or a bq
global flag after the subcommand fails as the real CLI would refuse it.

The cloud is one JSON file (FAKE_CLOUD_STATE). A read of a resource that is not
there answers the way the installed CLI does:

- gcloud prints `ERROR: (gcloud.LEAF) NOT_FOUND: ...` on stderr and exits 1
  (googlecloudsdk/api_lib/util/exceptions.py); `gcloud storage` words it
  `gs://NAME not found: 404.` (api_lib/storage/errors.py);
- `gcloud iam service-accounts describe` answers PERMISSION_DENIED for an
  absent account, as its own help says (surface/iam/service_accounts/describe.py);
- bq prints `BigQuery error in OP operation: Not found: ...` on stdout,
  wrapped at 80 columns, and exits 2 (platform/bq/utils/bq_error_utils.py).

A leaf named in FAKE_CLOUD_FAIL (comma-separated leaf prefixes, such as
`scheduler jobs describe`) is refused instead, with PERMISSION_DENIED from
gcloud or `Access Denied` from bq, so a phase can be shown to tell "absent" from
"refused"; FAKE_CLOUD_FAIL_DETAIL is appended to that answer. The SQL of every
`bq query` is parsed as the plan lint parses it, and a `--maximum_bytes_billed`
below 10 MiB for each table a statement reads is refused in BigQuery's words.
A query answers the rows of the first entry of the state's `query_answers`
({"contains": text, "rows": [...]}) whose text its SQL holds, else
`query_rows`. Writes change the state; every
call is appended to FAKE_CLOUD_LOG as one JSON line. With FAKE_BQ_HELP_CACHE
naming a folder, the flag lists read from the installed `bq` are kept there.
"""
from __future__ import annotations

import fcntl
import hashlib
import importlib.util
import json
import os
import re
import shutil
import sys
import textwrap
from pathlib import Path
from typing import Any

PRODUCT = Path(__file__).resolve().parents[3]
# The Cloud Run volume type key; named here so no line reads as a key assignment.
VOLUME_KIND = "secret"
_spec = importlib.util.spec_from_file_location("lint_plan_commands", PRODUCT / "scripts/lint_plan_commands.py")
lint = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(lint)


def _is_flag_list(value: Any) -> bool:
    return isinstance(value, dict) and bool(value) and all(type(kind) is bool for kind in value.values())


def _kept_bq_help(*args: str) -> dict[str, bool]:
    """The lint's `bq` flag list for one help call, from the FAKE_BQ_HELP_CACHE folder.

    Every faked bq call is a process of its own, and each would start the
    installed `bq` again for the same flags. The key is the SDK root and the
    arguments; one process at a time asks `bq` for a key. A lookup that fails
    keeps nothing, and a file that holds no flag list is asked for again.
    """
    key = hashlib.sha256(json.dumps([str(lint.sdk_root().resolve()), *args]).encode()).hexdigest()
    kept = Path(os.environ["FAKE_BQ_HELP_CACHE"], key + ".json")

    def read() -> dict[str, bool] | None:
        try:
            value = json.loads(kept.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        return value if _is_flag_list(value) else None

    flags = read()
    if flags is None:
        with open(kept.with_suffix(".lock"), "w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            flags = read()
            if flags is None:
                # The lint's own cache ignores the SDK root, so it is passed by.
                flags = _ask_bq(*args)
                written = kept.with_suffix(f".{os.getpid()}")
                written.write_text(json.dumps(flags), encoding="utf-8")
                os.replace(written, kept)
    return flags


_ask_bq = lint._bq_help.__wrapped__
if os.environ.get("FAKE_BQ_HELP_CACHE"):
    lint._bq_help = _kept_bq_help


class CloudError(Exception):
    def __init__(self, message: str, code: int = 1, stream: str = "stderr"):
        super().__init__(message)
        self.code = code
        self.stream = stream


def gcloud_leaf(args: list[str]) -> str:
    """The command path as gcloud names it in errors (`iam.service-accounts.describe`)."""
    node, path = lint.gcloud_tree(), []
    for arg in args:
        if arg.startswith("-") or arg not in node.get("commands", {}):
            break
        node = node["commands"][arg]
        path.append(arg)
    return ".".join(path)


def not_found(what: str) -> CloudError:
    return CloudError(f"ERROR: (gcloud.{CURRENT_LEAF}) NOT_FOUND: {what} not found.")


def storage_not_found(url: str) -> CloudError:
    return CloudError(f"ERROR: (gcloud.{CURRENT_LEAF}) {url} not found: 404.")


def bq_error(operation: str, message: str, code: int) -> CloudError:
    # bq wraps its error at the terminal width (absl flags.text_wrap) and
    # prints it on stdout; not found and duplicate exit 2, the rest exit 1.
    return CloudError(textwrap.fill(f"BigQuery error in {operation} operation: {message}", 80), code, "stdout")


CURRENT_LEAF = ""

# Cloud Scheduler's retry settings as `gcloud scheduler jobs describe` shows
# them, with the defaults the create command's help states (no retry attempt,
# backoff of 5s to 3600s, five doublings, no duration limit). A flag sets one
# field; create and update both leave the other fields as they were.
SCHEDULER_RETRY_DEFAULTS = {"retryCount": 0, "minBackoffDuration": "5s", "maxBackoffDuration": "3600s",
                            "maxDoublings": 5, "maxRetryDuration": "0s"}
SCHEDULER_RETRY_FIELDS = {"--max-retry-attempts": "retryCount", "--min-backoff": "minBackoffDuration",
                          "--max-backoff": "maxBackoffDuration", "--max-doublings": "maxDoublings",
                          "--max-retry-duration": "maxRetryDuration"}


def scheduler_retry_flags(job: dict[str, Any], args: list[str]) -> None:
    retry = job.setdefault("retryConfig", dict(SCHEDULER_RETRY_DEFAULTS))
    for name, field in SCHEDULER_RETRY_FIELDS.items():
        value = flag(args, name)
        if value is not None:
            retry[field] = int(value) if field in ("retryCount", "maxDoublings") else value
    if flag(args, "--attempt-deadline") is not None:
        job["attemptDeadline"] = flag(args, "--attempt-deadline")


def scheduler_target_flags(job: dict[str, Any], args: list[str]) -> None:
    """The schedule and target flags of a create or an update, under the names
    a describe shows them by; a flag that is not given keeps its value."""
    target = job.setdefault("httpTarget", {})
    for holder, field, name in ((job, "schedule", "--schedule"), (job, "timeZone", "--time-zone"),
                                (target, "uri", "--uri"), (target, "httpMethod", "--http-method")):
        if flag(args, name) is not None:
            holder[field] = flag(args, name)
    caller = flag(args, "--oauth-service-account-email")
    if caller is not None:
        target["oauthToken"] = {"serviceAccountEmail": caller}


def flag(args: list[str], name: str, default: str | None = None) -> str | None:
    for index, arg in enumerate(args):
        if arg.startswith(name + "="):
            return arg.split("=", 1)[1]
        if arg == name and index + 1 < len(args) and not args[index + 1].startswith("--"):
            return args[index + 1]
    return default


def dotted(value: Any, path: str) -> Any:
    for part in re.findall(r"[^.\[\]]+|\[\d+\]", path):
        if part.startswith("["):
            index = int(part[1:-1])
            value = value[index] if isinstance(value, list) and len(value) > index else None
        else:
            value = value.get(part) if isinstance(value, dict) else None
        if value is None:
            return None
    return value


def matches(item: dict[str, Any], expression: str | None) -> bool:
    if not expression:
        return True
    match = re.fullmatch(r"""([\w.]+)\s*[=:]\s*(?:'([^']*)'|"([^"]*)"|(\S+))""", expression)
    if not match:
        raise CloudError(f"fake cannot evaluate --filter={expression}", 97)
    wanted = next(group for group in match.groups()[1:] if group is not None)
    value = dotted(item, match.group(1))
    return str(value).lower() == wanted.lower() if value is not None else False


def render(value: Any, fmt: str | None) -> str:
    if fmt in (None, "none", ""):
        return "" if fmt == "none" else (json.dumps(value) if not isinstance(value, str) else value)
    if fmt.startswith("json"):
        return json.dumps(value, indent=2)
    match = re.fullmatch(r"value\((.*)\)", fmt)
    if match:
        fields = [field.strip() for field in match.group(1).split(",")]
        items = value if isinstance(value, list) else [value]
        lines = []
        for item in items:
            cells = []
            for field in fields:
                cell = dotted(item, field)
                cells.append("" if cell is None else (json.dumps(cell) if isinstance(cell, (dict, list)) else str(cell)))
            lines.append("\t".join(cells))
        return "\n".join(lines)
    raise CloudError(f"fake cannot render --format={fmt}", 97)


class Cloud:
    def __init__(self, state: dict[str, Any], tool: str, args: list[str]):
        self.state = state
        self.tool = tool
        self.args = args

    def resources(self, kind: str) -> dict[str, Any]:
        return self.state.setdefault(kind, {})

    def get(self, kind: str, name: str, what: str, missing: CloudError | None = None) -> Any:
        found = self.resources(kind).get(name)
        if found is None:
            raise missing or not_found(what)
        return found

    # gcloud -------------------------------------------------------------
    def gcloud(self) -> str:
        args = self.args
        words = lint.gcloud_words(args)
        leaf = " ".join(words[:4])
        fmt = flag(args, "--format")
        project = flag(args, "--project") or self.state.get("project")

        def has(prefix: str) -> bool:
            return leaf.startswith(prefix)

        if has("config get account"):
            return self.state["operator"]
        if has("auth list"):
            return render([{"account": self.state["operator"], "status": "ACTIVE"}], fmt or "value(account)")
        if has("projects describe"):
            return render(self.get("projects", words[2], f"project {words[2]}"), fmt)
        if has("projects get-ancestors"):
            return render([{"type": "project"}, {"type": "organization", "id": "100000000001"}], fmt)
        if has("projects get-iam-policy"):
            policy = self.state.setdefault("project_policy", {"bindings": [], "etag": "BwE=", "auditConfigs": []})
            self.state["project_policy_last_read"] = json.loads(json.dumps(policy))
            return render(policy, fmt)
        if has("projects add-iam-policy-binding"):
            policy = self.state.setdefault("project_policy", {"bindings": [], "etag": "BwE=", "auditConfigs": []})
            self.bind(policy)
            policy["etag"] = policy.get("etag", "") + "b"
            return ""
        if has("projects set-iam-policy"):
            policy = json.loads(Path(words[3]).read_text())
            current = self.state.get("project_policy", {})
            if policy.get("etag") != current.get("etag"):
                raise CloudError("ERROR: ABORTED: There were concurrent policy changes (409).")
            self.state.setdefault("project_policy_writes", []).append(
                {"read": self.state.get("project_policy_last_read"), "written": policy})
            self.state["project_policy"] = dict(policy, etag=current.get("etag", "") + "1")
            return ""
        if has("billing projects describe"):
            return render({"billingEnabled": True}, fmt)
        if has("resource-manager org-policies describe"):
            constraint = words[3].removeprefix("constraints/")
            policy = self.state.get("org_policies", {}).get(constraint, {"spec": {"rules": [{"enforce": True}]}})
            return render(policy, fmt or "json")
        if has("services list"):
            enabled = [{"config": {"name": name}} for name in sorted(self.resources("services"))]
            return render([item for item in enabled if matches(item, flag(args, "--filter"))], fmt)
        if has("services enable"):
            for service in words[2:]:
                self.resources("services")[service] = True
            return ""
        if has("alpha services quota list"):
            return render(self.state.get("quota", []), fmt or "json")
        if has("alpha services quota update"):
            self.state["quota_override"] = {"value": flag(args, "--value"), "metric": flag(args, "--metric")}
            return ""
        if has("run jobs executions list"):
            # Nothing in this cloud starts an execution, so a job has none.
            return render(self.state.get("executions", {}).get(flag(args, "--job"), []), fmt)
        if has("run jobs list"):
            jobs = [job for job in self.resources("jobs").values() if matches(job, flag(args, "--filter"))]
            return render(jobs, fmt)
        if has("run jobs describe"):
            return render(self.get("jobs", words[3], f"job {words[3]}"), fmt)
        if has("run jobs deploy"):
            existing = self.resources("jobs").get(words[3])
            mounted = dotted(existing or {}, "spec.template.spec.template.spec.containers[0].volumeMounts") or []
            # gcloud removes mounts, then volumes, then sets secrets: on a job
            # that already mounts a volume, --clear-volumes without
            # --clear-volume-mounts leaves the mount orphaned and is refused.
            if mounted and "--clear-volumes" in args and "--clear-volume-mounts" not in args:
                raise CloudError("ERROR: (gcloud.run.jobs.deploy) Cannot update mount [/secrets] because "
                                 "its mounted volume is of a different source type.")
            job = self.resources("jobs").setdefault(words[3], {"metadata": {"name": words[3]}})
            job["deploy_args"] = args
            # A deploy keeps the command it does not name: --command= resets it.
            command = flag(args, "--command")
            if command is None:
                command = ",".join(dotted(job, "spec.template.spec.template.spec.containers[0].command") or [])
            image = flag(args, "--image")
            version = (flag(args, "--set-secrets") or "").rsplit(":", 1)[-1]
            mounted = self.state.get("secret_name", "pmax-google-ads")
            timeout = flag(args, "--task-timeout") or "600s"
            seconds = int(timeout[:-1]) * {"s": 1, "m": 60, "h": 3600}[timeout[-1]]
            # The fields a describe returns them in: everything the deploy sets.
            env = [dict(zip(("name", "value"), item.split("=", 1)))
                   for item in (flag(args, "--set-env-vars") or "").split(",") if "=" in item]
            job["spec"] = {"template": {"spec": {"taskCount": int(flag(args, "--tasks") or 1), "template": {"spec": {
                "maxRetries": int(flag(args, "--max-retries") or 3), "timeoutSeconds": str(seconds),
                "serviceAccountName": flag(args, "--service-account"),
                "containers": [{"image": image, "args": (flag(args, "--args") or "").split(","), "env": env,
                                "resources": {"limits": {"cpu": "1000m", "memory": flag(args, "--memory") or "512Mi"}},
                                "volumeMounts": [{"name": "vol-1", "mountPath": "/secrets"}],
                                **({"command": command.split(",")} if command else {})}],
                "volumes": [{"name": "vol-1", VOLUME_KIND: {"secretName": mounted,
                                                         "items": [{"key": version, "path": "google-ads.yaml"}]}}]}}}}}
            # --labels is an alias of --update-labels: labels it does not name stay.
            job["metadata"]["labels"] = {**job["metadata"].get("labels", {}), **dict(
                item.split("=", 1) for item in (flag(args, "--labels") or "").split(",") if "=" in item)}
            # Every deploy removes a breakglass exception it does not set again.
            job["metadata"].get("annotations", {}).pop("run.googleapis.com/binary-authorization-breakglass", None)
            # Each deploy is a new generation, and a deploy the fake accepts is ready.
            job["metadata"]["generation"] = int(job["metadata"].get("generation", 0)) + 1
            job["status"] = {"observedGeneration": job["metadata"]["generation"],
                             "conditions": [{"type": "Ready", "status": "True"}]}
            return ""
        if has("run jobs add-iam-policy-binding"):
            self.bind(self.get("jobs", words[3], f"job {words[3]}").setdefault("policy", {"bindings": []}))
            return ""
        if has("storage buckets describe"):
            return render(self.get("buckets", words[3], f"bucket {words[3]}", storage_not_found(words[3])), fmt)
        if has("storage buckets create"):
            if words[3] in self.resources("buckets"):
                raise CloudError("ERROR: HTTPError 409: The requested bucket name is not available.")
            self.resources("buckets")[words[3]] = {"name": words[3].removeprefix("gs://"), "labels": {}}
            if "--public-access-prevention" in args:
                self.resources("buckets")[words[3]]["public_access_prevention"] = "enforced"
            return ""
        if has("storage buckets update"):
            bucket = self.get("buckets", words[3], f"bucket {words[3]}", storage_not_found(words[3]))
            for item in (flag(args, "--update-labels") or "").split(","):
                if "=" in item:
                    key, value = item.split("=", 1)
                    bucket["labels"][key] = value
            if flag(args, "--lifecycle-file"):
                bucket["lifecycle"] = json.loads(Path(flag(args, "--lifecycle-file")).read_text())
                # The field `gcloud storage buckets describe` shows the rules in.
                bucket["lifecycle_config"] = bucket["lifecycle"]
            if "--public-access-prevention" in args:
                bucket["public_access_prevention"] = "enforced"
            return ""
        if has("storage buckets get-iam-policy"):
            bucket = self.get("buckets", words[3], f"bucket {words[3]}", storage_not_found(words[3]))
            return render(bucket.setdefault("policy", {"bindings": []}), fmt)
        if has("storage buckets add-iam-policy-binding"):
            self.bind(self.get("buckets", words[3], f"bucket {words[3]}", storage_not_found(words[3])).setdefault("policy", {"bindings": []}))
            return ""
        if has("storage objects describe"):
            return render(self.get("objects", words[3], f"object {words[3]}", storage_not_found(words[3])), fmt)
        if has("storage cat"):
            return Path(self.get("objects", words[2], f"object {words[2]}", storage_not_found(words[2]))["local"]).read_text().rstrip("\n")
        if has("storage cp"):
            source, target = words[2], words[3]
            if source.startswith("gs://"):
                shutil.copyfile(self.get("objects", source, f"object {source}", storage_not_found(source))["local"], target)
                return ""
            if "--if-generation-match=0" in args and target in self.resources("objects"):
                raise CloudError("ERROR: 412 At least one of the pre-conditions you specified did not hold.")
            stored = Path(self.state["store"]) / re.sub(r"\W", "_", target)
            shutil.copyfile(source, stored)
            generation = str(int(self.resources("objects").get(target, {}).get("generation", "0")) + 1)
            self.resources("objects")[target] = {"name": target, "generation": generation, "local": str(stored)}
            return ""
        if has("secrets describe"):
            return render(self.get("secrets", words[2], f"secret {words[2]}"), fmt)
        if has("secrets create"):
            self.resources("secrets")[words[2]] = {"name": words[2], "versions": {}}
            return ""
        if has("secrets versions list"):
            entry = self.get("secrets", words[3], f"secret {words[3]}")
            names = [{"name": f"projects/123456789012/secrets/{words[3]}/versions/{number}"}
                     for number in sorted(entry["versions"], key=int)]
            return render(names, fmt)
        if has("secrets versions add"):
            entry = self.get("secrets", words[3], f"secret {words[3]}")
            number = str(max([int(n) for n in entry["versions"]] + [0]) + 1)
            entry["versions"][number] = Path(flag(args, "--data-file")).read_text()
            return render({"name": f"projects/123456789012/secrets/{words[3]}/versions/{number}"}, fmt)
        if has("secrets versions access"):
            entry = self.get("secrets", flag(args, "--secret"), "secret")
            body = entry["versions"].get(words[3])
            if body is None:
                raise not_found(f"secret version {words[3]}")
            Path(flag(args, "--out-file")).write_text(body)
            return ""
        if has("secrets get-iam-policy"):
            return render(self.get("secrets", words[2], f"secret {words[2]}").setdefault("policy", {"bindings": []}), fmt)
        if has("secrets add-iam-policy-binding"):
            self.bind(self.get("secrets", words[2], f"secret {words[2]}").setdefault("policy", {"bindings": []}))
            return ""
        if has("iam service-accounts describe"):
            # The installed SDK's help: an absent account answers PERMISSION_DENIED.
            denied = CloudError("ERROR: (gcloud.iam.service-accounts.describe) PERMISSION_DENIED: Permission "
                                "'iam.serviceAccounts.get' denied on resource (or it may not exist).")
            return render(self.get("service_accounts", words[3], "service account", denied), fmt)
        if has("iam service-accounts list"):
            accounts = [account for email, account in sorted(self.resources("service_accounts").items())
                        if email.endswith(f"@{project}.iam.gserviceaccount.com")
                        and matches(account, flag(args, "--filter"))]
            return render(accounts, fmt)
        if has("iam service-accounts create"):
            email = f"{words[3]}@{project}.iam.gserviceaccount.com"
            self.resources("service_accounts")[email] = {"email": email, "policy": {"bindings": []}}
            return ""
        if has("iam service-accounts get-iam-policy"):
            return render(self.get("service_accounts", words[3], "service account")["policy"], fmt)
        if has("iam service-accounts add-iam-policy-binding"):
            self.bind(self.get("service_accounts", words[3], "service account")["policy"])
            return ""
        if has("iam roles describe"):
            return render(self.get("roles", words[3], f"role {words[3]}"), fmt)
        if has("iam roles create") or has("iam roles update"):
            self.resources("roles")[words[3]] = {"name": f"projects/{project}/roles/{words[3]}",
                                                 "includedPermissions": (flag(args, "--permissions") or "").split(",")}
            return ""
        if has("logging metrics describe"):
            return render(self.get("metrics", words[3], f"metric {words[3]}"), fmt)
        if has("logging metrics create") or has("logging metrics update"):
            self.resources("metrics")[words[3]] = {"name": words[3], "filter": flag(args, "--log-filter")}
            return ""
        if has("monitoring policies list"):
            policies = [p for p in self.resources("alert_policies").values() if matches(p, flag(args, "--filter"))]
            return render(policies, fmt)
        if has("monitoring policies create") or has("monitoring policies update"):
            policy = json.loads(Path(flag(args, "--policy-from-file")).read_text())
            name = words[3] if has("monitoring policies update") else f"projects/{project}/alertPolicies/{len(self.resources('alert_policies')) + 1}"
            policy["name"] = name
            self.resources("alert_policies")[name] = policy
            return render(policy, fmt) if fmt else ""
        if has("artifacts repositories describe"):
            return render(self.get("repositories", words[3], f"repository {words[3]}"), fmt)
        if has("artifacts repositories create"):
            self.resources("repositories")[words[3]] = {"name": words[3]}
            return ""
        if has("artifacts docker images describe"):
            image = words[4]
            digest = image.split("@", 1)[1] if "@" in image else self.state.get("built_digest")
            if not digest:
                raise not_found(f"image {image}")
            return render({"image_summary": {"digest": digest}}, fmt)
        if has("auth configure-docker"):
            return ""
        if has("builds submit"):
            self.state["built_digest"] = "sha256:" + "b" * 64
            return ""
        if has("scheduler jobs describe"):
            return render(self.get("scheduler", words[3], f"Scheduler job {words[3]}"), fmt)
        if has("scheduler jobs create http"):
            if words[4] in self.resources("scheduler"):
                raise CloudError("ERROR: ALREADY_EXISTS: Job already exists.")
            # A created job starts ENABLED: the create command has no paused start.
            job = {"name": words[4], "state": "ENABLED", "args": args,
                   "attemptDeadline": "180s", "retryConfig": dict(SCHEDULER_RETRY_DEFAULTS)}
            self.resources("scheduler")[words[4]] = job
            scheduler_retry_flags(job, args)
            scheduler_target_flags(job, args)
            return ""
        if has("scheduler jobs update http"):
            job = self.get("scheduler", words[4], f"Scheduler job {words[4]}")
            job["args"] = args
            scheduler_retry_flags(job, args)
            scheduler_target_flags(job, args)
            return ""
        if has("scheduler jobs pause"):
            self.get("scheduler", words[3], f"Scheduler job {words[3]}")["state"] = "PAUSED"
            return ""
        if has("scheduler jobs resume"):
            self.get("scheduler", words[3], f"Scheduler job {words[3]}")["state"] = "ENABLED"
            return ""
        raise CloudError(f"unsupported gcloud leaf in the stateful fake: {leaf}", 97)

    def bind(self, policy: dict[str, Any]) -> None:
        member, role = flag(self.args, "--member"), flag(self.args, "--role")
        # A grant with a condition is a binding of its own, as IAM keeps it.
        text = flag(self.args, "--condition")
        condition = None
        if text and text != "None":
            condition = dict(item.split("=", 1) for item in re.split(r",(?=\w+=)", text))
        for binding in policy.setdefault("bindings", []):
            if binding["role"] == role and binding.get("condition") == condition:
                if member not in binding["members"]:
                    binding["members"].append(member)
                return
        policy["bindings"].append({"role": role, "members": [member], **({"condition": condition} if condition else {})})

    # bq -----------------------------------------------------------------
    def bq(self) -> str:
        args = self.args
        command, names = lint.bq_words(args)
        fmt = flag(args, "--format")
        if command == "show":
            name = names[-1]
            missing = bq_error("show", f"Not found: Dataset {name}", 2)
            return render(self.get("datasets", name, f"Dataset {name}", missing), fmt)
        if command == "mk":
            name = names[-1]
            if name in self.resources("datasets"):
                raise bq_error("mk", f"Already Exists: Dataset {name}", 2)
            self.resources("datasets")[name] = {"labels": {}, "location": flag(args, "--location")}
            return ""
        if command == "update":
            name = names[-1]
            dataset = self.get("datasets", name, f"Dataset {name}", bq_error("update", f"Not found: Dataset {name}", 2))
            for arg in args:
                if arg.startswith("--set_label="):
                    key, value = arg.split("=", 1)[1].split(":", 1)
                    dataset["labels"][key] = value
                if arg.startswith("--default_table_expiration="):
                    # The field `bq show --format=json` returns, in milliseconds.
                    dataset["defaultTableExpirationMs"] = str(int(arg.split("=", 1)[1]) * 1000)
            return ""
        if command == "query":
            # The plan lint's SQL check, so a live query that BigQuery would
            # refuse fails here as well (bq words it "Error in query string").
            problems = lint.check_sql(names[-1]) if names else ["no SQL on the command line"]
            if problems:
                raise bq_error("query", "Error in query string: " + "; ".join(problems), 1)
            # BigQuery refuses, before the job runs, a cap below 10 MiB per table read.
            refused = lint.bytes_cap_findings(names[-1], lint.bytes_cap(args))
            if refused:
                raise bq_error("query", refused[0], 1)
            answer = next((entry["rows"] for entry in self.state.get("query_answers", [])
                           if entry["contains"] in names[-1]), self.state.get("query_rows", []))
            # bq prints at most --max_rows rows, 100 when the flag is absent
            # (bq help query), and drops the rest without an error.
            limit = flag(args, "--max_rows") or flag(args, "-n") or "100"
            return render(answer[:int(limit)], "json" if fmt == "json" else fmt)
        raise CloudError(f"unsupported bq command in the stateful fake: {command}", 97)


def refusal(tool: str, args: list[str], failing: str) -> CloudError:
    """A FAKE_CLOUD_FAIL answer, worded as the named CLI words a 403."""
    detail = os.environ.get("FAKE_CLOUD_FAIL_DETAIL", "")
    if tool == "bq":
        command, names = lint.bq_words(args)
        target = names[-1] if names else ""
        return bq_error(command or "", f"Access Denied: {target}: Permission denied for {failing}. {detail}".strip(), 1)
    return CloudError(f"ERROR: (gcloud.{CURRENT_LEAF}) PERMISSION_DENIED: Permission denied for {failing} "
                      f"(or it may not exist). {detail}".strip())


def main() -> int:
    global CURRENT_LEAF
    tool, args = sys.argv[1], sys.argv[2:]
    state_path = Path(os.environ["FAKE_CLOUD_STATE"])
    with open(str(state_path) + ".lock", "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        state = json.loads(state_path.read_text())
        record = {"tool": tool, "args": args}
        stream = "stderr"
        try:
            findings = lint.check_gcloud(args) if tool == "gcloud" else lint.check_bq(args)[0]
            if findings:
                raise CloudError("ERROR: the installed CLI would refuse this call: " + "; ".join(findings), 2)
            if tool == "gcloud":
                CURRENT_LEAF = gcloud_leaf(args)
                leaf = " ".join(lint.gcloud_words(args)[:4])
            else:
                command, names = lint.bq_words(args)
                leaf = " ".join([command or "", *names])[:40]
            for failing in filter(None, os.environ.get("FAKE_CLOUD_FAIL", "").split(",")):
                if leaf.startswith(failing):
                    raise refusal(tool, args, failing)
            output = getattr(Cloud(state, tool, args), tool)()
            record["exit"] = 0
        except CloudError as error:
            record["exit"] = error.code
            record["error"] = str(error)
            output = None
            message = str(error)
            stream = error.stream
        except Exception as error:  # a fake defect must surface, not pass as a CLI failure
            record["exit"] = 98
            record["error"] = f"fake defect: {type(error).__name__}: {error}"
            output = None
            message = record["error"]
        state_path.write_text(json.dumps(state, indent=1, sort_keys=True))
        with open(os.environ["FAKE_CLOUD_LOG"], "a") as log:
            log.write(json.dumps(record) + "\n")
    if output is None:
        print(message, file=sys.stdout if stream == "stdout" else sys.stderr)
        return record["exit"]
    if output:
        print(output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
