"""Partition-column retention plans, read-only drift, and operator evidence.

The deploy ladder is the only caller of apply_retention, and a live apply
checks the ladder's evidence files, the operator's verified user credential,
a PAUSED Scheduler with no running execution, and the lease itself before any
change.
Runtime callers use the same metadata readers and drift_messages without
changing table options.
"""

from __future__ import annotations

import errno
import fcntl
import json
import math
import os
import re
import unicodedata
import tempfile
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from pmax_pack.labels import job_labels
from pmax_pack.loader import LANDING_PREFIX
from pmax_pack.redact import redact_line
from pmax_pack.runner import (
    DEFAULT_MAXIMUM_BYTES_BILLED, Manifest, created_tables, run_query,
)
from pmax_pack.schema import OBSERVATION_TABLE, OPS_TABLES, RAW_TABLES
from pmax_pack.termination import read_only

DATASET_KEYS = ("raw", "marts", "ops", "reporting")
DEFAULT_EXPIRATIONS = (
    "default_partition_expiration_days",
    "default_table_expiration_days",
    "default_table_expiration_ms",
)


@dataclass(frozen=True)
class RetentionChange:
    """One live option that differs from the partition-column contract."""

    table: str
    dataset_key: str
    partition_field: str | None
    before: float | None
    after: int | None


def _marts_before_raw(change: RetentionChange) -> tuple[bool, str]:
    """Order every non-raw change before raw changes, then by table."""
    return change.dataset_key == "raw", change.table


def _is_landing(table: str) -> bool:
    """Identify disposable landing tables with or without qualification."""
    return table.rsplit(".", 1)[-1].startswith(LANDING_PREFIX)


def _identifier(value: str, *, project: bool = False) -> str:
    pattern = r"[A-Za-z0-9_-]+" if project else r"[A-Za-z_][A-Za-z0-9_]*"
    if not isinstance(value, str) or not re.fullmatch(pattern, value):
        raise ValueError("retention: invalid SQL identifier")
    return value


def _dataset_identifier(value: str) -> str:
    # Match config.py's dataset contract, including digit-leading names.
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_]{1,1024}", value):
        raise ValueError("retention: invalid dataset identifier")
    return value


def _table_name(value: str) -> str:
    # https://docs.cloud.google.com/bigquery/docs/tables#table_naming
    # Table names allow L, M, N, Pc, Pd, Zs and at most 1024 UTF-8 bytes.
    if (
        not isinstance(value, str)
        or not value
        or any(
            unicodedata.category(char)[0] not in {"L", "M", "N"}
            and unicodedata.category(char) not in {"Pc", "Pd", "Zs"}
            for char in value
        )
        or len(value.encode("utf-8")) > 1024
    ):
        raise ValueError("retention: invalid table identifier")
    return value


def _table_id(value: str) -> str:
    parts = value.split(".")
    if len(parts) != 3:
        raise ValueError("retention: expected a fully qualified table")
    return ".".join(
        (
            _identifier(parts[0], project=True),
            _dataset_identifier(parts[1]),
            _table_name(parts[2]),
        )
    )


def _datasets(config: Any, target_dataset: str | None = None) -> dict[str, str]:
    project = _identifier(config.deployment.project, project=True)
    if target_dataset is not None:
        if target_dataset != config.datasets.marts_verify:
            raise ValueError(
                "retention: --target-dataset must be the configured marts_verify twin"
            )
        return {"marts": f"{project}.{_dataset_identifier(target_dataset)}"}
    return {
        key: f"{project}.{_dataset_identifier(getattr(config.datasets, key))}"
        for key in DATASET_KEYS
    }


def partition_columns(
    config: Any,
    manifest: Manifest,
    target_dataset: str | None = None,
) -> dict[str, tuple[str, str]]:
    """Derive physical identities from schema specs and manifest-declared tables."""
    datasets = _datasets(config, target_dataset)
    columns = {
        f"{datasets[spec.dataset_key]}.{spec.name}": (
            spec.dataset_key,
            spec.partition_field,
        )
        for spec in (*RAW_TABLES.values(), OBSERVATION_TABLE, *OPS_TABLES.values())
        if spec.dataset_key in datasets
    }
    for step in manifest.steps:
        if step.target_dataset not in datasets:
            continue
        for name in created_tables(step):
            table = _table_id(f"{datasets[step.target_dataset]}.{name}")
            value = (step.target_dataset, step.partition_field or "")
            if table in columns and columns[table] != value:
                raise ValueError(
                    f"retention: conflicting partition metadata for {table}"
                )
            columns[table] = value
    return columns


def confirmation_value(config: Any) -> str:
    """Return the exact operator confirmation token for this configuration."""
    if config.storage not in {"window", "incremental"}:
        raise ValueError("retention: invalid storage mode")
    days = config.reporting_window_days
    if isinstance(days, bool) or not isinstance(days, int) or days <= 0:
        raise ValueError("retention: reporting_window_days must be a positive integer")
    return str(days + 1) if config.storage == "window" else "never"


def expected_retention(
    config: Any,
    manifest: Manifest,
    target_dataset: str | None = None,
) -> dict[str, int | None]:
    """Return every managed table's expected partition expiration in days."""
    confirmed = confirmation_value(config)
    return _expected_from_columns(
        confirmed, partition_columns(config, manifest, target_dataset)
    )


def _expected_from_columns(
    confirmed: str, columns: Mapping[str, tuple[str, str]]
) -> dict[str, int | None]:
    """Map the partition inventory to the confirmed expiration contract."""
    return {
        table: int(confirmed)
        if key in {"raw", "marts"}
        and column in {"date", "click_date"}
        and confirmed != "never"
        else None
        for table, (key, column) in columns.items()
    }


def _number(value: Any) -> float | None:
    if value is None:
        return None
    number = float(value)
    if isinstance(value, bool) or not math.isfinite(number) or number < 0:
        raise ValueError("retention: invalid option value")
    return number


def _query(
    client: Any,
    config: Any,
    run_id: str,
    sql: str,
    params: Mapping[str, Any] | None = None,
    timeout_seconds: float = 120,
) -> list[dict[str, Any]]:
    result = run_query(
        client,
        sql,
        params or {},
        DEFAULT_MAXIMUM_BYTES_BILLED,
        False,
        timeout_seconds,
        job_labels(run_id, config.env, "retention"),
    )
    return [dict(row) for row in result.rows]


class TableOptions(dict[str, float | None]):
    """Partition options plus whole-table lifetimes and failed reader identities."""

    def __init__(self) -> None:
        super().__init__()
        self.expirations: dict[str, str] = {}
        self.unavailable: dict[str, str] = {}
        self.invalid: dict[str, str] = {}


def read_table_options(
    client: Any,
    config: Any,
    run_id: str,
    *,
    target_dataset: str | None = None,
    best_effort: bool = False,
    read_timeout: Callable[[], float] | None = None,
) -> TableOptions:
    """Read each dataset independently; absent and NULL options mean no expiry.

    ``read_timeout`` bounds each read, the report's remaining lease time.
    """
    options = TableOptions()
    for dataset in _datasets(config, target_dataset).values():
        try:
            bound = (
                {"timeout_seconds": read_timeout()} if read_timeout is not None else {}
            )
            # A metadata read: cancelled after SIGTERM, never a reason to
            # keep the lease.
            with read_only():
                rows = _query(
                    client,
                    config,
                    run_id,
                    f"""SELECT
  table_name,
  option_name,
  option_value
FROM `{dataset}.INFORMATION_SCHEMA.TABLE_OPTIONS`
WHERE option_name IN ('partition_expiration_days', 'expiration_timestamp')
  AND NOT STARTS_WITH(table_name, @landing_prefix)""",
                    {"landing_prefix": LANDING_PREFIX},
                    **bound,
                )
        except Exception as exc:
            from pmax_pack.ledger import LeaseLost

            # An expired lease is never an unavailable reader.
            if not best_effort or isinstance(exc, LeaseLost):
                raise
            options.unavailable[dataset] = redact_line(exc)
            continue
        for row in rows:
            name = row.get("table_name", "<missing table name>")
            if isinstance(name, str) and _is_landing(name):
                continue
            table = f"{dataset}.{name}"
            try:
                _table_name(name)
                _table_id(table)
                if row["option_name"] == "partition_expiration_days":
                    options[table] = _number(row["option_value"])
                elif (
                    row["option_name"] == "expiration_timestamp"
                    and row["option_value"] is not None
                ):
                    options.expirations[table] = str(row["option_value"])
            except (KeyError, TypeError, ValueError) as exc:
                options.invalid[table] = redact_line(exc)
    return options


_MS_PER_DAY = 86_400_000


def read_dataset_options(
    client: Any,
    config: Any,
    *,
    target_dataset: str | None = None,
) -> dict[str, dict[str, float | None]]:
    """Read each dataset's defaults and time travel through ``get_dataset``.

    One metadata call per dataset: no query job, nothing billed, and only
    ``bigquery.datasets.get`` on that dataset, which both the operator and the
    runtime hold. The API reports the two default expirations in milliseconds;
    they are stored here in days under the names the guards use
    (``default_partition_expiration_days``, ``default_table_expiration_days``).
    ``max_time_travel_hours`` is in hours. An unset option is left out, so the
    guards read it as unset and the time travel default applies.
    """
    options: dict[str, dict[str, float | None]] = {}
    for dataset in _datasets(config, target_dataset).values():
        metadata = client.get_dataset(dataset)
        values: dict[str, float | None] = {}
        for name, milliseconds in (
            ("default_partition_expiration_days",
             getattr(metadata, "default_partition_expiration_ms", None)),
            ("default_table_expiration_days",
             getattr(metadata, "default_table_expiration_ms", None)),
        ):
            if milliseconds is not None:
                values[name] = _number(milliseconds) / _MS_PER_DAY
        hours = getattr(metadata, "max_time_travel_hours", None)
        if hours is not None:
            values["max_time_travel_hours"] = _number(hours)
        options[dataset] = values
    return options


def read_dataset_defaults(
    client: Any,
    config: Any,
) -> dict[str, dict[str, float | None]]:
    """The live datasets' options for the nightly check (``read_dataset_options``)."""
    return read_dataset_options(client, config)


def time_travel_evidence(
    config: Any,
    options: Mapping[str, Mapping[str, Any]],
    *,
    target_dataset: str | None = None,
) -> tuple[dict[str, int], dict[str, str]]:
    """Resolve validated rollback windows after a successful metadata read."""
    hours: dict[str, int] = {}
    sources: dict[str, str] = {}
    for key, dataset in _datasets(config, target_dataset).items():
        if key not in {"raw", "marts"}:
            continue
        value = options.get(dataset, {}).get("max_time_travel_hours")
        # Default and valid range: https://docs.cloud.google.com/bigquery/docs/time-travel
        resolved = 168 if value is None else _number(value)
        if resolved not in range(48, 169, 24):
            raise ValueError("retention: invalid max_time_travel_hours")
        hours[dataset] = int(resolved)
        sources[dataset] = "default" if value is None else "metadata"
    return hours, sources


def time_travel_summary(
    hours: Mapping[str, int], sources: Mapping[str, str]
) -> str:
    """Describe every dataset value supporting a printed rollback deadline."""
    return ", ".join(
        f"{dataset}={hours[dataset]}h (source={sources[dataset]})"
        for dataset in sorted(hours)
    )


def rollback_deadline_messages(record: Mapping[str, Any]) -> list[str]:
    """Print original deadlines without inventing evidence for legacy records."""
    hours = record.get("time_travel_hours")
    sources = record.get("time_travel_hours_source")
    source = (
        time_travel_summary(hours, sources)
        if hours and sources
        else "time travel source=unrecorded (legacy record)"
    )
    return [
        f"retention original rollback deadline: {entry['table']} "
        f"{entry['rollback_deadline']}; {source}"
        for entry in record["original_inventory"]
    ]


def retention_changes(
    config: Any,
    manifest: Manifest,
    live: Mapping[str, float | None],
    *,
    target_dataset: str | None = None,
) -> list[RetentionChange]:
    """Compare completed reads, ordering marts first and raw last."""
    confirmed = confirmation_value(config)
    columns = partition_columns(config, manifest, target_dataset)
    expected = _expected_from_columns(confirmed, columns)
    datasets = _datasets(config, target_dataset)
    unavailable = getattr(live, "unavailable", {})
    for table in live:
        if _is_landing(table):
            continue
        for key, dataset in datasets.items():
            if table.startswith(dataset + ".") and table not in expected:
                expected[table] = None
                columns[table] = (key, "")
    changes = [
        RetentionChange(table, *columns[table], _number(live.get(table)), days)
        for table, days in expected.items()
        if table.rsplit(".", 1)[0] not in unavailable
        and table not in getattr(live, "invalid", {})
        and _number(live.get(table)) != days
    ]
    return sorted(changes, key=_marts_before_raw)


def assert_never_expire(changes: Sequence[RetentionChange]) -> None:
    """Refuse the entire list before any ALTER if a protected table is present."""
    protected = [
        change.table
        for change in changes
        if change.dataset_key not in {"raw", "marts"}
        or change.partition_field not in {"date", "click_date"}
    ]
    if protected:
        raise ValueError(
            "retention never-expire guard: refused " + ", ".join(protected)
        )


def _alter(table: str, days: int | None) -> str:
    if days is not None and (
        isinstance(days, bool) or not isinstance(days, int) or days <= 0
    ):
        raise ValueError("retention: ALTER days must be a positive integer or NULL")
    value = "NULL" if days is None else str(days)
    return f"ALTER TABLE `{_table_id(table)}` SET OPTIONS (partition_expiration_days = {value});"


def alter_statements(changes: Sequence[RetentionChange]) -> list[str]:
    """Build a guarded, value-differing list in marts-before-raw order."""
    assert_never_expire(changes)
    return [
        _alter(change.table, change.after)
        for change in sorted(changes, key=_marts_before_raw)
    ]


def dataset_default_drift(
    config: Any,
    options: Mapping[str, Mapping[str, Any]],
    *,
    target_dataset: str | None = None,
) -> list[str]:
    """Operator-only default guard, with the verify twin's seven-day exception."""
    drift = []
    for dataset in _datasets(config, target_dataset).values():
        for name in DEFAULT_EXPIRATIONS:
            value = options.get(dataset, {}).get(name)
            twin_default = target_dataset is not None and (
                (name == "default_table_expiration_days" and value == 7)
                or (name == "default_table_expiration_ms" and value == 604800000)
            )
            if value is not None and not twin_default:
                drift.append(f"{dataset}: {name}={value} (expected unset)")
    return drift


def _table_expirations(
    config: Any, live: Mapping[str, Any], target_dataset: str | None = None
) -> dict[str, str]:
    datasets = set(_datasets(config, target_dataset).values())
    return {
        table: value
        for table, value in getattr(live, "expirations", {}).items()
        if table.rsplit(".", 1)[0] in datasets
        and not _is_landing(table)
    }


def assert_table_expirations(
    config: Any,
    manifest: Manifest,
    live: Mapping[str, Any],
    *,
    target_dataset: str | None = None,
) -> None:
    """Protect live never-expire tables; the disposable twin has a table TTL."""
    invalid = getattr(live, "invalid", {})
    if invalid:
        raise ValueError("retention: unreadable table metadata: " + ", ".join(invalid))
    if target_dataset is not None:
        return
    expected = expected_retention(config, manifest)
    protected = [
        table
        for table in _table_expirations(config, live)
        if expected.get(table) is None
    ]
    if protected:
        raise ValueError(
            "retention never-expire guard: expiration_timestamp on "
            + ", ".join(sorted(protected))
        )


def _removes_history(change: RetentionChange) -> bool:
    """An expiry where none is expected, or a shorter one than expected."""
    if change.before is None:
        return False
    return change.after is None or change.before < change.after


def _change_message(change: RetentionChange) -> str:
    def value(days: float | None) -> str:
        return "NULL" if days is None else f"{days:g}"

    return (
        f"{change.table}: partition_expiration_days={value(change.before)} "
        f"(expected {value(change.after)})"
    )


def history_loss_messages(
    config: Any,
    manifest: Manifest,
    live: Mapping[str, float | None],
    dataset_options: Mapping[str, Mapping[str, Any]] | None = None,
) -> list[str]:
    """Drift that deletes history: an expiry on a never-expire table, a shorter
    partition expiry than the contract, a table expiration timestamp, or a
    dataset default expiration. Reported apart from drift that only
    keeps more than the contract, such as retention not applied yet.
    """
    messages = [
        _change_message(change)
        for change in retention_changes(config, manifest, live)
        if _removes_history(change)
    ]
    messages.extend(
        f"{table}: expiration_timestamp={expiry} (expected unset)"
        for table, expiry in sorted(_table_expirations(config, live).items())
    )
    if dataset_options is not None:
        messages.extend(dataset_default_drift(config, dataset_options))
    return messages


def drift_messages(
    config: Any,
    manifest: Manifest,
    live: Mapping[str, float | None],
    dataset_options: Mapping[str, Mapping[str, Any]] | None = None,
    *,
    include_history_loss: bool = True,
) -> list[str]:
    """Return table mismatches and unreadable rows from completed readers.

    With ``include_history_loss`` false the lines of ``history_loss_messages``
    are left out, so the nightly report can show them as their own check.
    """
    drift = [
        _change_message(change)
        for change in retention_changes(config, manifest, live)
        if include_history_loss or not _removes_history(change)
    ]
    if include_history_loss:
        drift.extend(
            f"{table}: expiration_timestamp={expiry} (expected unset)"
            for table, expiry in sorted(_table_expirations(config, live).items())
        )
    drift.extend(
        redact_line(f"{table}: unreadable metadata: {error}").replace(
            "|", "\\|"
        )
        for table, error in getattr(live, "invalid", {}).items()
    )
    if dataset_options is not None and include_history_loss:
        drift.extend(dataset_default_drift(config, dataset_options))
    return drift


def metadata_messages(live: Mapping[str, Any]) -> list[str]:
    """Keep reader availability separate from retention mismatch counts."""
    return [
        f"{dataset}.INFORMATION_SCHEMA.TABLE_OPTIONS: {error}"
        for dataset, error in getattr(live, "unavailable", {}).items()
    ]


def _write_record(path: Path, record: dict[str, Any]) -> None:
    """Atomically persist evidence before mutations and after each completion."""
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(record, stream, indent=2, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)


def _read_record(path: Path) -> dict[str, Any]:
    record = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(record, dict) or not isinstance(
        record.get("original_inventory"), list
    ):
        raise ValueError("retention: record has no original inventory")
    seen: set[str] = set()
    for entry in record["original_inventory"]:
        if not isinstance(entry, dict) or not isinstance(entry.get("table"), str):
            raise ValueError("retention: invalid original inventory")
        table = _table_id(entry["table"])
        if table in seen:
            raise ValueError("retention: duplicate original inventory table")
        seen.add(table)
    if not isinstance(record.get("attempts"), list):
        raise ValueError("retention: record has no attempts list")
    return record


def rollback_statements(record_path: str | Path) -> list[str]:
    """Print-only rollback scope comes exclusively from the original inventory."""
    record = _read_record(Path(record_path))
    return [_alter(entry["table"], None) for entry in record["original_inventory"]]


def rollback_header(record_path: str | Path) -> str:
    """Identify rollback evidence without loading configuration or clients."""
    record = _read_record(Path(record_path))
    inventory_datasets = {
        entry["table"].rsplit(".", 1)[0] for entry in record["original_inventory"]
    }
    datasets = set(record.get("datasets", {}).values()) or inventory_datasets
    project = (
        record.get("project")
        or ",".join(sorted({value.split(".")[0] for value in datasets}))
        or "unrecorded"
    )
    names = (
        ",".join(sorted(value.split(".", 1)[1] for value in datasets)) or "unrecorded"
    )
    return (
        f"retention rollback: digest={record.get('digest', 'unrecorded')} "
        f"confirmed={record.get('confirmed_value', 'unrecorded')} "
        f"project={project} datasets={names} target={record.get('target_dataset') or 'live'}"
    )


@contextmanager
def _record_lock(record_path: Path) -> Iterator[None]:
    """Refuse a concurrent apply for the same record, and a symlinked lock path.

    The lock file stays beside the resolved record; O_NOFOLLOW refuses a lock
    path that is a symlink, and a held lock refuses at once instead of waiting.
    """
    resolved = record_path.resolve()
    resolved.parent.mkdir(parents=True, exist_ok=True)
    lock_path = resolved.with_name(resolved.name + ".lock")
    try:
        fd = os.open(lock_path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise ValueError("retention: lock path must not be a symlink") from exc
        raise
    with os.fdopen(fd, "a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError(
                "retention: apply already in progress for this record"
            ) from exc
        yield


# An image reference pinned by its content digest, as the ladder deploys it.
_IMAGE_DIGEST = re.compile(r"[^\s@]+@sha256:[0-9a-f]{64}")
_REHEARSAL_FLAGS = (
    "rehearsal_passed", "option_map_asserted", "never_expire_asserted",
    "looker_probes_passed",
)
_ANCHOR_FLAGS = ("anchor_rebuild_passed", "twin_restored")
FIRST_DEPLOY_ANCHOR_STATUS = "not applicable: no previous image"
LEASE_OBJECT = "lease.json"


def check_image_digest(digest: Any) -> str:
    """An image reference with a full ``@sha256:`` digest of 64 hex characters."""
    if not isinstance(digest, str) or not _IMAGE_DIGEST.fullmatch(digest):
        raise ValueError(
            "retention: --digest must be an image reference ending in "
            "@sha256: and 64 hex characters"
        )
    return digest


def _evidence(path: str | Path | None, label: str) -> dict[str, Any]:
    """A JSON object read from an evidence file; anything else refuses."""
    if not path:
        raise ValueError(f"retention: the {label} is required")
    try:
        value = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValueError(f"retention: the {label} is not a readable JSON file") from exc
    if not isinstance(value, dict):
        raise ValueError(f"retention: the {label} must be a JSON object")
    return value


def check_rehearsal_record(
    path: str | Path | None,
    *,
    digest: str,
    verify_dataset: str,
    confirmed: str,
    anchor_required: bool | None = None,
) -> dict[str, Any]:
    """Refuse unless the phase-88 record is a passed rehearsal of this release.

    The record must name this image digest, the verify twin and the confirmed
    value, and carry every required flag as JSON true. ``anchor_required`` is
    the ladder's own answer to whether a previous image exists; phase 89 passes
    it. Without it the record's ``anchor_rehearsal_applicable`` must still be a
    boolean whose evidence is complete: an applicable anchor rehearsal needs
    its rebuild and restore flags, its identity, a report and exactly the
    integer 0 hard failures; a first deploy needs its not-applicable status.
    """
    record = _evidence(path, "phase-88 rehearsal record")
    if (
        record.get("image_digest") != digest
        or record.get("target_dataset") != verify_dataset
        or record.get("confirmed_value") != confirmed
    ):
        raise ValueError(
            "retention: rehearsal target, digest, or retention confirmation mismatch"
        )
    applicable = record.get("anchor_rehearsal_applicable")
    if not isinstance(applicable, bool):
        raise ValueError("retention: anchor rehearsal applicability is missing")
    if anchor_required is not None and applicable is not anchor_required:
        raise ValueError("retention: anchor rehearsal applicability mismatch")
    required = _REHEARSAL_FLAGS
    if applicable:
        # A red or incomplete anchor rehearsal blocks retention.
        required += _ANCHOR_FLAGS
        if not record.get("anchor_source_commit") or not record.get("anchor_digest"):
            raise ValueError("retention: anchor identity is missing")
        # The integer 0 only: False, 0.0 and "0" compare or read as zero but
        # are not a count.
        hard = record.get("anchor_hard_failures")
        if type(hard) is not int or hard != 0 or not record.get("anchor_report_uri"):
            raise ValueError("retention: anchor rebuild evidence is missing")
    elif record.get("anchor_rehearsal_status") != FIRST_DEPLOY_ANCHOR_STATUS:
        raise ValueError("retention: first-deploy rehearsal status is missing")
    if any(record.get(field) is not True for field in required):
        raise ValueError("retention: incomplete rehearsal")
    return record


def check_review_record(path: str | Path | None, *, digest: str) -> dict[str, Any]:
    """Refuse unless phase 85 validated a GO review of this image digest.

    Phase 85 checks the signed YAML against the recorded run and the ledger
    and writes this validation record; the record is what Python can read.
    """
    record = _evidence(path, "signed review validation record")
    if (
        record.get("validated") is not True
        or record.get("decision") != "GO"
        or record.get("image_digest") != digest
    ):
        raise ValueError(
            "retention: the signed review record is not a validated GO for this digest"
        )
    return record


def check_clearing_record(path: str | Path | None, *, digest: str) -> dict[str, Any]:
    """Refuse unless the named phase-68 migration record belongs to this digest.

    Phase 68 writes it before its clearing, after the ladder confirmed
    PMAX_MIGRATION_REVIEWED=1; a free-text value is not a file and refuses.
    """
    record = _evidence(path, "reviewed migration record")
    if record.get("digest") != digest or record.get("migration_reviewed") is not True:
        raise ValueError(
            "retention: the migration record is not a reviewed record for this digest"
        )
    return record


def seed_clearing_record(path: str | Path, digest: str) -> None:
    """Phase 68: bind the reviewed migration to this digest before its clearing.

    The record keeps every existing field; a record of another digest refuses.
    """
    check_image_digest(digest)
    path = Path(path)
    if path.exists():
        record = _read_record(path)
        if record.get("digest") != digest:
            raise ValueError("retention: migration record digest mismatch")
    else:
        record = {
            "digest": digest, "target_dataset": None,
            "original_inventory": [], "attempts": [],
        }
    record["migration_reviewed"] = True
    path.parent.mkdir(parents=True, exist_ok=True)
    _write_record(path, record)


def check_lease_free(storage_client: Any, config: Any, now: datetime) -> None:
    """Refuse while a run holds the pipeline lease, or when its state is unknown.

    The pack's own lease reader; a read only. An unexpired lease refuses
    whether or not it names its run, as the ladder's idle check does.
    """
    from pmax_pack.ledger import live_lease_holder

    if storage_client is None:
        raise ValueError("retention: the lease reader needs a storage client")
    try:
        holder = live_lease_holder(
            storage_client, config.buckets.report_bucket, LEASE_OBJECT, now,
        )
    except Exception as exc:
        raise ValueError(
            "retention: cannot prove the pipeline lease is free: " + redact_line(exc)
        ) from exc
    if holder is not None:
        raise ValueError(f"retention: live lease held by run {holder}; wait for it to end")


# The ladder's Scheduler job and Cloud Run job (deploy/phases/50-build-deploy.sh
# and 60-scheduler.sh create both under this one name).
SCHEDULER_JOB = "pmax-pack-daily"
RUN_JOB = "pmax-pack-daily"
# https://docs.cloud.google.com/scheduler/docs/reference/rest/v1/projects.locations.jobs/get
_SCHEDULER_API = "https://cloudscheduler.googleapis.com/v1"
# https://docs.cloud.google.com/run/docs/reference/rest/v2/projects.locations.jobs.executions/list
_RUN_API = "https://run.googleapis.com/v2"
_TOKENINFO = "https://oauth2.googleapis.com/tokeninfo"
_HTTP_TIMEOUT_SECONDS = 20
_EXECUTION_PAGE_SIZE = 100
# A protobuf Timestamp in its JSON form (RFC 3339, up to nine fraction digits).
_TIMESTAMP = re.compile(
    r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?(Z|[+-]\d{2}:\d{2})"
)
_ADC_NOT_USER = (
    "retention: ADC must be a user credential, never impersonated or "
    "service-account credentials"
)


@dataclass(frozen=True)
class OperatorCredentials:
    """A verified user credential and its principal; the token is never shown."""

    principal: str
    credentials: Any = field(repr=False, compare=False)


def verify_operator_credentials() -> OperatorCredentials:
    """Prove the Application Default Credentials are the operator's own user.

    The one copy of this check: the ladder's ``capture_retention_operator``
    and a live ``apply_retention`` both call it. It refuses unless the ADC file
    (``GOOGLE_APPLICATION_CREDENTIALS`` or gcloud's ADC path, the lookup
    ``bigquery.Client`` uses) is an ``authorized_user`` credential with no
    impersonation URL, ``google.auth.default()`` loads a user credential, a
    refresh succeeds, and Google's tokeninfo endpoint answers a verified
    e-mail that is not a service account address. The access token stays in
    this process: it is never in argv, output, an error message, a record or
    a URL (tokeninfo receives it as a POST form body and no redirect is
    followed). Tests replace ``google.auth.default`` and ``requests.post``,
    which it looks up at each call.
    """
    import google.auth
    import requests
    from google.auth import _cloud_sdk
    from google.oauth2.credentials import Credentials

    # https://docs.cloud.google.com/docs/authentication/application-default-credentials
    path = (
        os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
        or _cloud_sdk.get_application_default_credentials_path()
    )
    try:
        document = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise ValueError(
            "retention: ADC user credential file is missing or invalid"
        ) from None
    if (
        not isinstance(document, dict)
        or document.get("type") != "authorized_user"
        or document.get("service_account_impersonation_url")
    ):
        raise ValueError(_ADC_NOT_USER)
    try:
        credentials, _ = google.auth.default()
    except Exception:
        raise ValueError(
            "retention: ADC principal verification failed; refresh user ADC and retry"
        ) from None
    if not isinstance(credentials, Credentials):
        raise ValueError(_ADC_NOT_USER)
    try:
        from google.auth.transport.requests import Request

        credentials.refresh(Request())
        # https://docs.cloud.google.com/docs/authentication/token-types#user_access_tokens
        # The access value goes in a form body, never in the URL, where a proxy
        # or a server log would keep it. A redirect is never followed: it would
        # carry the value to another address, so any answer but 200 refuses.
        response = requests.post(
            _TOKENINFO, data=[("access_token", credentials.token)],
            allow_redirects=False, timeout=_HTTP_TIMEOUT_SECONDS,
        )
        if response.status_code != 200:
            raise ValueError("tokeninfo answered no 200")
        identity = response.json()
    except Exception:
        # No detail: a transport error can quote the URL that holds the token.
        raise ValueError(
            "retention: ADC principal verification failed; refresh user ADC and retry"
        ) from None
    email = identity.get("email") if isinstance(identity, dict) else None
    verified = identity.get("email_verified") if isinstance(identity, dict) else None
    if (
        not isinstance(email, str)
        or not email
        or verified not in (True, "true")
        or email.lower().endswith(".gserviceaccount.com")
    ):
        raise ValueError(
            "retention: ADC tokeninfo did not return a verified user principal"
        )
    return OperatorCredentials(email, credentials)


def _authorized_session(credentials: Any) -> Any:
    """An HTTP session that sends the operator's own credentials."""
    from google.auth.transport.requests import AuthorizedSession

    return AuthorizedSession(credentials)


def _get_json(
    session: Any, url: str, label: str, params: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """One GET; anything but a 200 with a JSON object refuses, without its body.

    A redirect is never followed, so the operator's credential never goes to
    another address; its 3xx answer refuses like any other non-200.
    """
    try:
        response = session.get(
            url, params=params, timeout=_HTTP_TIMEOUT_SECONDS, allow_redirects=False,
        )
    except Exception as exc:
        raise ValueError(
            f"retention: cannot prove {label}: the read failed ({type(exc).__name__})"
        ) from None
    status = getattr(response, "status_code", None)
    if status != 200:
        raise ValueError(f"retention: cannot prove {label}: the read answered HTTP {status}")
    try:
        body = response.json()
    except Exception:
        raise ValueError(f"retention: cannot prove {label}: the answer is not JSON") from None
    if not isinstance(body, dict):
        raise ValueError(f"retention: cannot prove {label}: the answer is not a JSON object")
    return body


def check_ladder_idle(session: Any, config: Any) -> dict[str, Any]:
    """Refuse unless the Scheduler job is PAUSED and no Job execution is running.

    The same rule as the ladder's ``assert_ladder_idle``, read through the
    REST APIs with the caller's session: Cloud Scheduler v1 ``jobs.get``
    (``state`` must be ``PAUSED``) and Cloud Run Admin v2
    ``jobs.executions.list`` followed to its last page (every execution needs
    a ``completionTime``). A failed, malformed or unreadable answer refuses.
    The session sends the deployment project as the quota project
    (``x-goog-user-project``), which user credentials may need.
    """
    project = _identifier(config.deployment.project, project=True)
    region = config.deployment.region
    if not isinstance(region, str) or not re.fullmatch(r"[a-z0-9-]+", region):
        raise ValueError("retention: invalid deployment region")
    scheduler = f"the Scheduler job {SCHEDULER_JOB} is PAUSED"
    job = _get_json(
        session,
        f"{_SCHEDULER_API}/projects/{project}/locations/{region}/jobs/{SCHEDULER_JOB}",
        scheduler,
    )
    state = job.get("state")
    if not isinstance(state, str) or not state:
        raise ValueError(f"retention: cannot prove {scheduler}: no state in the answer")
    if state != "PAUSED":
        raise ValueError(
            f"retention: requires a PAUSED Scheduler; {SCHEDULER_JOB} is {state}"
        )
    label = f"every execution of {RUN_JOB} is complete"
    url = f"{_RUN_API}/projects/{project}/locations/{region}/jobs/{RUN_JOB}/executions"
    complete = 0
    cursor: str | None = None
    seen: set[str] = set()
    while True:
        params: dict[str, Any] = {"pageSize": _EXECUTION_PAGE_SIZE}
        if cursor:
            params["pageToken"] = cursor
        page = _get_json(session, url, label, params)
        # A JSON answer leaves out an empty list.
        executions = page.get("executions", [])
        if not isinstance(executions, list):
            raise ValueError(f"retention: cannot prove {label}: invalid executions list")
        for execution in executions:
            if not isinstance(execution, dict):
                raise ValueError(f"retention: cannot prove {label}: invalid execution")
            completion = execution.get("completionTime")
            if completion is None or completion == "":
                raise ValueError(
                    "retention: refuses a running execution without a completion time"
                )
            if not isinstance(completion, str) or not _TIMESTAMP.fullmatch(completion):
                raise ValueError(f"retention: cannot prove {label}: invalid completion time")
            complete += 1
        cursor = page.get("nextPageToken")
        if cursor is None or cursor == "":
            break
        if not isinstance(cursor, str) or cursor in seen:
            raise ValueError(f"retention: cannot prove {label}: invalid page token")
        seen.add(cursor)
    return {"scheduler_state": state, "executions_complete": complete}


def check_live_operator_and_idle(
    config: Any,
    *,
    verify_operator: Callable[[], OperatorCredentials] | None = None,
    session_factory: Callable[[Any], Any] | None = None,
) -> dict[str, Any]:
    """The operator and idle gates of a live apply, in that order.

    The verified user credential is the one that reads the Scheduler and the
    executions, with the deployment project named as its quota project.
    Returns what the attempt records: the principal, the Scheduler state and
    the number of completed executions.
    """
    operator = (verify_operator or verify_operator_credentials)()
    credentials = operator.credentials
    if getattr(credentials, "quota_project_id", None) != config.deployment.project:
        credentials = credentials.with_quota_project(config.deployment.project)
    session = (session_factory or _authorized_session)(credentials)
    try:
        idle = check_ladder_idle(session, config)
    finally:
        close = getattr(session, "close", None)
        if callable(close):
            close()
    return {"operator_principal": operator.principal, **idle}


def apply_retention(
    client: Any,
    config: Any,
    manifest: Manifest,
    *,
    confirmed: str | None,
    record_path: str | Path,
    digest: str,
    phase_88_record: str | None = None,
    run_id: str,
    now_fn: Callable[[], datetime] | None = None,
    target_dataset: str | None = None,
    show_plan: Callable[..., None] | None = None,
    review_record: str | Path | None = None,
    clearing_migration_record: str | Path | None = None,
    storage_client: Any = None,
    anchor_required: bool | None = None,
    verify_operator: Callable[[], OperatorCredentials] | None = None,
    session_factory: Callable[[Any], Any] | None = None,
) -> dict[str, Any]:
    """Apply an operator-confirmed list, retaining the first per-digest inventory.

    A live apply (no ``target_dataset``) checks its own gates here, before any
    read or ALTER, so a hand-run command cannot skip the ladder's:

    * ``digest`` is an image reference with a full sha256 digest;
    * either the phase-89 path: ``phase_88_record`` is a passed rehearsal of
      this digest, value and verify twin (``check_rehearsal_record``) and
      ``review_record`` is phase 85's validated GO for this digest;
    * or the phase-68 path: ``clearing_migration_record`` is the reviewed
      migration record of this digest, and every change only clears an
      expiration (``confirmed`` must be ``never``);
    * the Application Default Credentials are a verified user, never a
      service account and never impersonated (``verify_operator_credentials``,
      the same function the ladder's ``capture_retention_operator`` calls);
    * with that user's own credentials, the Scheduler job is PAUSED and every
      execution of the Cloud Run job has a completion time
      (``check_ladder_idle``);
    * no live pipeline lease, read with the pack's own lease reader.

    The ladder still runs ``assert_ladder_idle`` before it calls this; these
    checks are the second look at the moment of mutation, since a free lease
    alone does not prove that the nightly trigger cannot fire. The attempt
    records the verified principal, the Scheduler state and the number of
    completed executions; the ladder adds its comparison of that principal
    with the gcloud CLI account. ``verify_operator`` and ``session_factory``
    replace the credential check and the HTTP session in tests.

    What stays a record check: phase 85's review validation. The signed
    review is not a cryptographic signature but a YAML file whose fields
    phase 85 compares with the ladder's phase-70 and phase-80 records, with
    the preflight's gcloud operator identity (shell state) and with the run's
    EXITED row in the ops ledger, which it reads through ``bq``. That check is
    inline Python in ``deploy/phases/85-review.sh``, not a package function,
    and its validation record does not name the signed file, so this function
    cannot repeat it; it checks the validation record instead. The twin apply
    under phase 88 (``target_dataset``, the verify dataset) keeps its own
    checks and calls none of the live gates.

    The record is stored before the first ALTER, so even a process interruption
    leaves a conservative rollback inventory. The first mutating attempt seeds
    an empty inventory; subsequent attempts never replace a nonempty inventory.
    """
    if confirmed != confirmation_value(config):
        raise ValueError(
            f"retention confirmation must equal {confirmation_value(config)}"
        )
    if not digest:
        raise ValueError("retention: an image digest is required")
    now_fn = now_fn or (lambda: datetime.now(timezone.utc))
    clearing = clearing_migration_record is not None
    live_gates: dict[str, Any] | None = None
    if target_dataset is not None:
        if clearing:
            raise ValueError("retention: the phase-68 clearing applies to live datasets only")
        if not phase_88_record:
            raise ValueError("retention: phase-88 record is required")
        provenance = phase_88_record
    else:
        check_image_digest(digest)
        if clearing == bool(phase_88_record):
            raise ValueError(
                "retention: a live apply names either --phase-88-record or "
                "--clearing-migration-record"
            )
        if clearing:
            if confirmed != "never":
                raise ValueError("retention: the phase-68 clearing requires --confirmed never")
            check_clearing_record(clearing_migration_record, digest=digest)
            provenance = str(clearing_migration_record)
        else:
            check_rehearsal_record(
                phase_88_record, digest=digest,
                verify_dataset=config.datasets.marts_verify, confirmed=confirmed,
                anchor_required=anchor_required,
            )
            check_review_record(review_record, digest=digest)
            provenance = str(phase_88_record)
        live_gates = check_live_operator_and_idle(
            config, verify_operator=verify_operator, session_factory=session_factory,
        )
        # Wall-clock time: now_fn stamps the record, the lease is real.
        check_lease_free(storage_client, config, datetime.now(timezone.utc))
    datasets = _datasets(config, target_dataset)
    path = Path(record_path)
    with _record_lock(path):
        live = read_table_options(client, config, run_id, target_dataset=target_dataset)
        dataset_options = read_dataset_options(
            client, config, target_dataset=target_dataset
        )
        changes = retention_changes(
            config, manifest, live, target_dataset=target_dataset
        )
        if show_plan is not None:
            show_plan(live, dataset_options, changes)
        statements = alter_statements(changes)
        setting = sorted(change.table for change in changes if change.after is not None)
        if clearing and setting:
            raise ValueError(
                "retention: the phase-68 clearing only clears expirations; it would set "
                + ", ".join(setting)
            )
        assert_table_expirations(config, manifest, live, target_dataset=target_dataset)
        defaults = dataset_default_drift(
            config, dataset_options, target_dataset=target_dataset
        )
        if defaults:
            raise ValueError("retention dataset default guard: " + "; ".join(defaults))
        hours, sources = time_travel_evidence(
            config, dataset_options, target_dataset=target_dataset
        )

        def deadline(stamp: datetime) -> str:
            return (stamp + timedelta(hours=min(hours.values()))).isoformat()

        stamp = now_fn().astimezone(timezone.utc)
        path.parent.mkdir(parents=True, exist_ok=True)
        first_apply = not path.exists()
        if not first_apply:
            record = _read_record(path)
            if record.get("digest") != digest:
                raise ValueError("retention: record digest mismatch")
            if record.get("target_dataset") != target_dataset:
                raise ValueError(
                    "retention: record target dataset mismatch; use a separate twin record"
                )
            original_tables = {entry["table"] for entry in record["original_inventory"]}
            outside = sorted(
                change.table
                for change in changes
                if change.table not in original_tables
            )
            if original_tables and outside:
                raise ValueError(
                    "retention: changes outside original inventory: "
                    + ", ".join(outside)
                )
        else:
            record = {
                "digest": digest,
                "confirmed_value": confirmed,
                "phase_88_record": None if clearing else phase_88_record,
                "clearing_migration_record": provenance if clearing else None,
                "target_dataset": target_dataset,
                "project": config.deployment.project,
                "datasets": datasets,
                "time_travel_hours": hours,
                "time_travel_hours_source": sources,
                "original_inventory": [],
                "attempts": [],
            }
        if clearing:
            # A seeded migration record names its own clearing provenance.
            record.setdefault("clearing_migration_record", provenance)
        seed_inventory = not record["original_inventory"]
        if seed_inventory:
            # An initial no-op has no deadline; bind the first mutation's inputs.
            record["time_travel_hours"] = hours
            record["time_travel_hours_source"] = sources
            record["original_inventory"] = [
                {
                    "table": change.table,
                    "original_option": change.before,
                    "after_option": change.after,
                    "alter_timestamp": stamp.isoformat(),
                    "rollback_deadline": deadline(stamp),
                }
                for change in changes
            ]
        attempt: dict[str, Any] = {
            "timestamp": stamp.isoformat(),
            "confirmed_value": confirmed,
            "storage": config.storage,
            "reporting_window_days": config.reporting_window_days,
            "phase_88_record": None if clearing else phase_88_record,
            "clearing_migration_record": provenance if clearing else None,
            "target_dataset": target_dataset,
            "time_travel_hours": hours,
            "time_travel_hours_source": sources,
            "tables_altered": [],
            "status": "started",
        }
        if live_gates is not None:
            attempt.update(live_gates)
        record["attempts"].append(attempt)
        _write_record(path, record)
        try:
            for index, (change, statement) in enumerate(
                zip(changes, statements, strict=True)
            ):
                if seed_inventory:
                    alter_stamp = now_fn().astimezone(timezone.utc)
                    original = record["original_inventory"][index]
                    original["alter_timestamp"] = alter_stamp.isoformat()
                    original["rollback_deadline"] = deadline(alter_stamp)
                    _write_record(path, record)
                _query(client, config, run_id, statement)
                attempt["tables_altered"].append(change.table)
                _write_record(path, record)
        except Exception:
            attempt["status"] = "failed"
            _write_record(path, record)
            raise
        attempt["status"] = "succeeded"
        _write_record(path, record)
    return record
