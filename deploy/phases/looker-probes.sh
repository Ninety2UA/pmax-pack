#!/usr/bin/env bash
# Shared by the unrecorded pass-1 pre-check and phase 88's recorded proof.
# No IAM changes. bq uses the invocation-scoped gcloud impersonation property.
looker_probes() {
  uv run python - "$1" "$PLAN" "$PROJECT" "$DATASET_REPORTING" \
    "$DATASETS_CSV" "$ROOT" "${IMAGE_REF:-}" <<'PY'
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import time
import uuid
import unicodedata

mode, plan_text, project, reporting, dataset_csv, root, image = sys.argv[1:]
plan = plan_text == "1"
if mode not in {"precheck", "full"}:
    raise SystemExit("Looker probe: invalid mode")
datasets = list(dict.fromkeys(dataset_csv.split(",")))
if reporting not in datasets or any(not re.fullmatch(r"[A-Za-z0-9_]{1,1024}", d) for d in datasets):
    raise SystemExit("Looker probe: invalid exported dataset list")
principal = f"pmax-looker@{project}.iam.gserviceaccount.com"
started_at = datetime.now(timezone.utc).isoformat()
request_reason = f"pmax-looker-{mode}-{uuid.uuid4().hex}"
base = ["bq", "--headless=true", f"--project_id={project}",
        "--location=" + os.environ["BIGQUERY_LOCATION"], "--format=json",
        "--use_gcloud_config=true", "--use_gcloud_config_cache=false", "--quiet",
        f"--request_reason={request_reason}"]
evidence: dict = {"principal": principal, "image_ref": image,
                  "started_at": started_at, "request_reason": request_reason,
                  "status": "RUNNING", "probes": []}
record: Path | None = None
if mode == "full" and not plan:
    directory = Path(root) / "deployments" / project
    directory.mkdir(parents=True, exist_ok=True)
    record = directory / f"looker-probes-{request_reason.rsplit('-', 1)[1]}.json"


def save() -> None:
    """Persist only outcomes and resource references, never table rows or errors."""
    if record is not None:
        temporary = record.with_suffix(".tmp")
        temporary.write_text(json.dumps(evidence, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        temporary.replace(record)


def fail(message: str) -> None:
    """Fail closed and leave an explicit failed attempt instead of stale proof."""
    evidence["status"] = "FAILED"
    evidence["failure"] = message
    save()
    raise SystemExit(f"Looker probe: {message}")


LOCKED_STORE = ("the local credential store of gcloud and bq stayed locked (database is locked) "
                "through three attempts; close other gcloud and bq processes and run the pass again")
REFUSAL = re.compile(r"(HTTP ?Error|HTTP|status|code|error)[^a-z0-9]{0,3}40[13]([^0-9]|$)|PERMISSION_DENIED"
                     r"|UNAUTHENTICATED|access denied|permission denied|does not have permission", re.I)


class LockedStore(Exception):
    """Three attempts of one read found the shared credential store locked."""


def lock_is_the_whole_failure(response: subprocess.CompletedProcess) -> bool:
    """A failed answer whose every line is the lock: nothing on standard output,
    no refusal, no other error. The SDK can warn about a locked cache and go on
    to fail for another reason; such an answer is that other failure."""
    lines = [line for line in response.stderr.splitlines() if line.strip()]
    return (response.returncode != 0 and not response.stdout.strip() and bool(lines)
            and all("database is locked" in line for line in lines)
            and not REFUSAL.search(response.stderr))


def invoke(args: list[str], *, impersonate: bool = True, read: bool = True,
           attempts: list[int] | None = None) -> subprocess.CompletedProcess:
    """Use a fresh invocation-scoped identity without changing local CLI config.

    Concurrent bq processes can find the shared credential store locked. A read
    whose whole failure is that lock is made again; one read has three attempts
    in total, counted in `attempts` when the caller sends it more than once.
    The third locked answer raises LockedStore, before any classification. A
    call that is not a read (the CREATE TABLE probe) is sent once."""
    env = dict(os.environ)
    env["CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT"] = principal if impersonate else ""
    # Force non-interactive bq's internal config-helper, including auth failures.
    env["CLOUDSDK_CORE_DISABLE_PROMPTS"] = "1"
    attempts = [0] if attempts is None else attempts
    while True:
        response = subprocess.run(base + args, env=env, text=True, stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE, check=False)
        attempts[0] += 1
        if not read or not lock_is_the_whole_failure(response):
            return response
        if attempts[0] >= 3:
            raise LockedStore(LOCKED_STORE)
        time.sleep(attempts[0])


def preview(args: list[str], *, impersonate: bool = True) -> None:
    """Print the exact leaf in plan mode without making cloud calls."""
    identity = principal if impersonate else ""
    prefix = ["env", f"CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT={identity}"]
    print("PLAN  " + shlex.join(prefix + base + args))


def note(permission: str, dataset: str, outcome: str, **details: object) -> None:
    evidence["probes"].append({"permission": permission, "dataset": dataset,
                               "outcome": outcome, **details})
    save()
    print(f"Looker probe: {permission} {dataset} {outcome}")


def resource_error(response: subprocess.CompletedProcess) -> tuple[bool, bool]:
    """Read structured error fields or the CLI error header, not resource text."""
    message = " ".join((response.stdout + "\n" + response.stderr).split())
    structured = False
    for stream in (response.stdout, response.stderr):
        try:
            data = json.loads(stream)
        except ValueError:
            continue
        if not isinstance(data, dict) or not isinstance(data.get("error"), dict):
            continue
        structured = True
        error = data["error"]
        errors = error.get("errors", [])
        if not isinstance(errors, list) or any(not isinstance(e, dict) for e in errors):
            return False, False
        reasons = {e.get("reason") for e in errors}
        if error.get("code", 403) != 403 or (reasons and reasons != {"accessDenied"}):
            return False, False
        if not reasons and error.get("status") != "PERMISSION_DENIED":
            return False, False
        message = " ".join(str(error.get("message", "")).split())
        if not message:
            message = " ".join(str(e.get("message", "")) for e in errors)
        break
    if not structured:
        # bq_error.py prefixes the API message with operation and job references.
        message = re.sub(r"^BigQuery error in \w+ operation:\s*", "", message)
        message = re.sub(r"^Error processing job '[^']+':\s*", "", message)
        http = re.match(r"^(\d{3}) (?:GET|POST) https?://\S+:\s*", message)
        if http:
            if http[1] != "403":
                return False, False
            message = message[http.end():]
        if not re.match(r"^Access Denied:\s*", message, re.I):
            return False, False
    job_denied = bool(re.search(r"\bbigquery\.jobs\.create\b", message))
    resource = bool(re.search(
        r"\bbigquery\.(?:tables\.(?:getData|get|create)|datasets\.get)\b", message
    ) or re.match(r"^Access Denied: (?:Table|Dataset) ", message, re.I))
    return resource and not job_denied, job_denied


class ProbeFailure(Exception):
    """A bad probe result, raised where a worker may run and judged by the main thread."""


def worker_failure(error: Exception, dataset: str) -> str:
    """A worker's failure as the evidence records it. Any other error (a bq that
    cannot start, an answer that cannot be decoded) is named by its type only,
    never by its text, which can quote resource content."""
    if isinstance(error, ProbeFailure):
        return str(error)
    if isinstance(error, LockedStore):
        return f"{dataset}: {error}"
    return f"{dataset}: a probe could not run ({type(error).__name__})"


def check_denied(args: list[str], permission: str, dataset: str, *, read: bool = True) -> None:
    """Send one probe that must be refused; raise ProbeFailure for any other answer."""
    if plan:
        preview(args)
        return
    response = invoke(args, read=read)
    if response.returncode == 0:
        raise ProbeFailure(f"{permission} {dataset}: expected denial, received success")
    resource_denied, job_denied = resource_error(response)
    if job_denied:
        raise ProbeFailure(f"{permission} {dataset}: bigquery.jobs.create denied, data permission unproven")
    if not resource_denied:
        raise ProbeFailure(f"{permission} {dataset}: expected resource access denial, received another error")


def denied(args: list[str], permission: str, dataset: str, *, read: bool = True, **details: object) -> None:
    try:
        check_denied(args, permission, dataset, read=read)
    except (ProbeFailure, LockedStore) as failure:
        fail(str(failure))
    if not plan:
        note(permission, dataset, "PERMISSION_DENIED", **details)


def resolve_table(dataset: str, *, positive: bool = False) -> tuple[str, str]:
    """Resolve a bounded object as the operator, never create probe fixtures."""
    page_size = 20 if positive else 1
    resolution = ["ls", f"--max_results={page_size}", f"{project}:{dataset}"]
    if plan:
        preview(resolution, impersonate=False)
        return ("RESOLVED_REPORTING_TABLE" if positive else "RESOLVED_TABLE_OR_pmax_probe_missing"), "plan"
    response = invoke(resolution, impersonate=False)
    if response.returncode:
        raise ProbeFailure(f"operator table resolution failed for {dataset}")
    try:
        # bq --format=json ls prints nothing at all for an empty dataset
        # (live refusal 2026-09-30 on the parity scratch dataset); an empty
        # body is the empty list, not invalid data.
        tables = json.loads(response.stdout) if response.stdout.strip() else []
        if not isinstance(tables, list) or len(tables) > page_size:
            raise ValueError
        if positive:
            if any(not isinstance(item, dict)
                   or not isinstance(item.get("type"), str)
                   or not isinstance(item.get("tableReference"), dict) for item in tables):
                raise ValueError
            tables = [item for item in tables if item["type"] == "TABLE"]
        if not tables:
            if positive:
                raise ProbeFailure(f"no table in reporting dataset {dataset} within the first {page_size} objects")
            return "pmax_probe_missing", "synthetic"
        table = tables[0]["tableReference"]["tableId"]
        # BigQuery table naming: L, M, N, Pc, Pd, Zs; at most 1,024 UTF-8 bytes.
        # These categories exclude SQL quote, backslash and path separators.
        if (not isinstance(table, str) or not 1 <= len(table.encode("utf-8")) <= 1024
                or any(unicodedata.category(c)[0] not in {"L", "M", "N"}
                       and unicodedata.category(c) not in {"Pc", "Pd", "Zs"} for c in table)):
            raise ValueError
    except (ValueError, TypeError, KeyError, AttributeError):
        raise ProbeFailure(f"operator table resolution returned invalid data for {dataset}") from None
    return table, "existing"


def sql_name(dataset: str, table: str) -> str:
    """Quote the full identifier; invoke passes every command as an argv list."""
    name = f"{project}.{dataset}.{table}".replace("\\", "\\\\").replace("`", "\\`")
    return f"`{name}`"


def run_per_dataset(work, items: list) -> list:
    """Run one work item per dataset on 8 workers, serially in plan mode.

    A work item returns (probes, failure, result) and calls neither note() nor
    fail(): only this main thread writes the evidence. It judges the items in
    today's order and each item's probes in order, so the evidence holds what
    a serial run would have written before its first failure and nothing that
    a later dataset returned. An error a work item lets escape still ends as a
    failure of that item, so the record ends FAILED, never RUNNING.
    """
    def guarded(item):
        try:
            return work(item)
        except Exception as error:  # noqa: BLE001 - every error is a failed probe
            return [], worker_failure(error, item if isinstance(item, str) else item[0]), None

    def judge(outcome: tuple) -> object:
        probes, failure, result = outcome
        for permission, dataset, verdict, details in probes:
            if not plan:
                note(permission, dataset, verdict, **details)
        if failure is not None:
            fail(failure)
        return result

    if plan or not items:
        return [judge(guarded(item)) for item in items]
    pool = ThreadPoolExecutor(max_workers=8)
    try:
        futures = [pool.submit(guarded, item) for item in items]
        return [judge(future.result()) for future in futures]
    finally:
        pool.shutdown(wait=True, cancel_futures=True)


def dataset_reads(dataset: str) -> tuple:
    """One dataset's table resolution, read and describe, stopping at the first bad result."""
    probes: list = []
    try:
        table, route = resolve_table(dataset)
        details = {"table": table, "route": route, "resolved_by": "operator"}
        if route == "synthetic":
            # BigQuery answers Not Found for a table that does not exist to every
            # caller, before any permission check (live 2026-09-30), so a synthetic
            # name can never prove a data denial. The dataset describe below is the
            # provable object for an empty dataset; record the table slots as such.
            probes.append(("tables.getData", dataset, "NOT_PROVABLE_EMPTY_DATASET", details))
        else:
            check_denied(["head", "--max_rows=1", f"{project}:{dataset}.{table}"], "tables.getData", dataset)
            probes.append(("tables.getData", dataset, "PERMISSION_DENIED", details))
        check_denied(["show", "--dataset", f"{project}:{dataset}"], "datasets.get", dataset)
        probes.append(("datasets.get", dataset, "PERMISSION_DENIED", details))
    except Exception as error:  # noqa: BLE001 - the reads before it are kept
        return probes, worker_failure(error, dataset), None
    return probes, None, (dataset, table, route)


def dataset_query(item: tuple) -> tuple:
    """One dataset's SELECT probe, the query-shaped twin of its read."""
    dataset, table, route = item
    details = {"table": table, "route": route, "resolved_by": "operator"}
    if route == "synthetic":
        return [("tables.getData.query", dataset, "NOT_PROVABLE_EMPTY_DATASET", details)], None, None
    try:
        check_denied(query_flags + [f"SELECT 1 FROM {sql_name(dataset, table)} LIMIT 1"],
                     "tables.getData.query", dataset)
    except Exception as error:  # noqa: BLE001 - a failed probe, by type only
        return [], worker_failure(error, dataset), None
    return [("tables.getData.query", dataset, "PERMISSION_DENIED", details)], None, None


save()
try:
    positive_table, positive_route = resolve_table(reporting, positive=True)
except (ProbeFailure, LockedStore) as failure:
    fail(str(failure))
positive = ["head", "--max_rows=1", f"{project}:{reporting}.{positive_table}"]
if plan:
    preview(positive)
else:
    try:
        retry_seconds = int(os.environ.get("PMAX_LOOKER_RETRY_SECONDS", "300"))
    except ValueError:
        fail("PMAX_LOOKER_RETRY_SECONDS must be an integer from 0 to 300")
    if not 0 <= retry_seconds <= 300:
        fail("PMAX_LOOKER_RETRY_SECONDS must be an integer from 0 to 300")
    deadline = time.monotonic() + retry_seconds
    # The window waits out IAM propagation; the lock's three attempts are
    # counted across the whole window, not given again to each round.
    positive_attempts = [0]
    while True:
        try:
            response = invoke(positive, attempts=positive_attempts)
        except LockedStore as failure:
            fail(str(failure))
        if response.returncode == 0:
            try:
                rows = json.loads(response.stdout)
            except json.JSONDecodeError:
                fail("tables.getData positive control returned invalid JSON")
            if not isinstance(rows, list) or len(rows) > 1 or any(not isinstance(row, dict) for row in rows):
                fail("tables.getData positive control must return zero or one row")
            break
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            fail("tables.getData positive control failed within the five-minute retry window")
        time.sleep(min(10, remaining))
    note("tables.getData", reporting, "ALLOWED", table=positive_table, route=positive_route,
         resolved_by="operator", row_count=len(rows))

if mode == "precheck":
    sys.exit(0)

# --all includes hidden datasets. BigQuery keeps the reader's own cached query
# results in hidden anonymous datasets (names starting with an underscore,
# live 2026-10-12 after the first Data Studio reads); those are not grants, so
# they are counted and ignored. The listing is wide enough that a leaked
# dataset still shows up beside them.
listing = ["ls", "--datasets", "--all", "--max_results=20", f"{project}:"]
if plan:
    preview(listing)
else:
    try:
        response = invoke(listing)
    except LockedStore as failure:
        fail(str(failure))
    if response.returncode:
        fail("datasets.list failed")
    try:
        listed = [row["datasetReference"]["datasetId"] for row in json.loads(response.stdout)]
    except (ValueError, TypeError, KeyError):
        fail("datasets.list returned invalid data")
    if len(listed) >= 20:
        fail("datasets.list page is full; cannot prove exactly the reporting dataset")
    hidden = [name for name in listed if name.startswith("_")]
    visible = [name for name in listed if not name.startswith("_")]
    if visible != [reporting]:
        fail("datasets.list must return exactly the reporting dataset")
    # A hidden name is set aside only when it is the reader's own anonymous
    # dataset: described as the reader, it carries exactly one access entry,
    # OWNER = the reader (live shape 2026-10-12). Any other hidden dataset is a
    # grant and fails the probe.
    for name in hidden:
        try:
            shown = invoke(["show", "--dataset", f"{project}:{name}"])
        except LockedStore as failure:
            fail(str(failure))
        if shown.returncode:
            fail(f"hidden dataset describe failed: {name}")
        try:
            access = json.loads(shown.stdout).get("access")
        except (ValueError, AttributeError):
            fail(f"hidden dataset describe returned invalid data: {name}")
        if access != [{"role": "OWNER", "userByEmail": principal}]:
            fail(f"hidden dataset {name} is not the reader's anonymous dataset")
    # datasets.list is the API operation; visibility is gated by datasets.get.
    note("datasets.list", reporting, "ALLOWED_ONLY_REPORTING",
         hidden_anonymous_datasets=len(hidden))
    print(f"Looker probe: datasets.list hidden_anonymous_datasets={len(hidden)}")

queries: list[tuple[str, str, str]] = run_per_dataset(
    dataset_reads, [dataset for dataset in datasets if dataset != reporting])

# Exercise query-shaped permissions separately from the metadata and row APIs.
# The cap is BigQuery's 10 MiB floor for the one table a SELECT probe names:
# a smaller cap is refused for its bytes, which proves no permission.
query_flags = ["query", "--use_legacy_sql=false", "--maximum_bytes_billed=10485760"]
run_per_dataset(dataset_query, queries)
# The CREATE TABLE probe is sent last, only once every probe before it passed,
# and never again: it is no read, so no lock answer sends it a second time.
create_table = "pmax_probe_forbidden_" + request_reason.rsplit("-", 1)[1]
sql = (f"CREATE TABLE {sql_name(reporting, create_table)} (probe INT64) "
       "OPTIONS (expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR))")
denied(query_flags + [sql], "tables.create", reporting, read=False, table=create_table)
if not plan:
    evidence["status"] = "PASSED"
    evidence["finished_at"] = datetime.now(timezone.utc).isoformat()
    # BigQuery Data Access entries carry neither the request reason nor, for a
    # denied query, a dataset resource name (live 2026-10-03): the denial names
    # the table in protoPayload.status.message on a JobService.InsertJob entry.
    # The window and principal therefore bound the read; slots are matched by
    # message.
    log_filter = " AND ".join([
        'protoPayload.serviceName="bigquery.googleapis.com"',
        f"protoPayload.authenticationInfo.principalEmail={json.dumps(principal)}",
        f"timestamp>={json.dumps(started_at)}",
        f"timestamp<={json.dumps(evidence['finished_at'])}",
    ])
    audit_argv = ["gcloud", "logging", "read", log_filter, f"--project={project}",
                  "--freshness=30d", "--order=asc", "--format=json", "--quiet"]
    evidence["audit_log_corroboration"] = {
        "status": "OPERATOR_PENDING", "filter": log_filter, "argv": audit_argv,
        "command": shlex.join(["env", "CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT=", *audit_argv]),
    }
    synthetic = {dataset for dataset, _table, route in queries if route == "synthetic"}
    # Denied direct reads and describes left no audit entry (live 2026-10-03).
    evidence["audit_log"] = {
        d: {"tables.getData.query": "NOT_PROVABLE_EMPTY_DATASET" if d in synthetic else None,
            "tables.getData": "NOT_PROVABLE_EMPTY_DATASET" if d in synthetic else "NOT_LOGGED_BY_BIGQUERY",
            "datasets.get": "NOT_LOGGED_BY_BIGQUERY"}
        for d in datasets if d != reporting}
    evidence["audit_log"][reporting] = {"tables.create": None}
    save()
    print(f"Looker probe evidence: {record}")
PY
}
