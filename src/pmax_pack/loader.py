"""Bounded BigQuery landing loads and transactional fact-window replacement."""
from __future__ import annotations

import hashlib
import re
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from tempfile import TemporaryFile
import json
import logging
from datetime import date, datetime, timedelta, timezone
from typing import Any, BinaryIO, Callable, Iterable, Iterator, Mapping

from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from pmax_pack.labels import job_labels, label_value
from pmax_pack.ledger import LeaseLost
from pmax_pack.runner import (
    DEFAULT_MAXIMUM_BYTES_BILLED,
    InstrumentedClient,
    run_query,
)
from pmax_pack.schema import BREAKDOWN_COVERAGE, RAW_TABLES, TableSpec
from pmax_pack.termination import RunTerminated, cancel_quietly, check_stop

log = logging.getLogger(__name__)

# One worker per raw table, so every table loads at once.
POOL_SIZE = len(RAW_TABLES)
DEFAULT_LOAD_TIMEOUT_SECONDS = 300
LANDING_PREFIX = "_pmax_landing_"
LANDING_MARKER = "pmax_landing"
# int_complete_snapshot_days counts a snapshot day complete from this table
# alone, so flush_staged writes it after every other staged write.
COMPLETE_SNAPSHOT_MARKER = "entities_customer"
_LOAD_POOL = ThreadPoolExecutor(max_workers=POOL_SIZE, thread_name_prefix="pmax-load")


def ensure_dataset(
    client: Any,
    project: str,
    dataset: str,
    location: str = "EU",
) -> None:
    ds_id = f"{project}.{dataset}"
    try:
        client.get_dataset(ds_id)
        return
    except NotFound:
        pass
    ds = bigquery.Dataset(ds_id)
    ds.location = location
    client.create_dataset(ds, exists_ok=True)
    log.info("created dataset %s (%s)", ds_id, location)


def ensure_table(
    client: Any,
    spec: TableSpec,
    *,
    project: str,
    dataset: str,
) -> Any:
    table_id = f"{project}.{dataset}.{spec.name}"
    check_stop()
    try:
        return client.get_table(table_id)
    except NotFound:
        pass
    check_stop()
    tbl = bigquery.Table(table_id, schema=spec.fields)
    tbl.time_partitioning = bigquery.TimePartitioning(
        type_=bigquery.TimePartitioningType.DAY,
        field=spec.partition_field,
    )
    if spec.clustering_fields:
        tbl.clustering_fields = list(spec.clustering_fields)
    created = client.create_table(tbl, exists_ok=True)
    log.info("created table %s", table_id)
    return created


def _json_default(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


def _partition_decorator(table_ref: str, partition_date: date) -> str:
    base = table_ref.split("$", 1)[0]
    return f"{base}${partition_date.strftime('%Y%m%d')}"


_job_labels = job_labels


def _load_file(
    client: Any,
    destination: str,
    spool: BinaryIO,
    schema: list[Any],
    *,
    write_disposition: str,
    partition_field: str | None,
    clustering_fields: list[str] | None,
    labels: Mapping[str, str],
    timeout_seconds: float,
    row_count: int,
    before_submit: Callable[[], None] | None = None,
) -> int:
    """Submit a file from a load-pool worker and bound its result wait.

    ``before_submit`` (the lease check) runs right before the submission,
    after the rows are on disk, and no load starts after SIGTERM.
    """
    partitioning_kwargs: dict[str, Any] = {
        "type_": bigquery.TimePartitioningType.DAY,
    }
    if partition_field:
        partitioning_kwargs["field"] = partition_field
    job_config = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition=write_disposition,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        time_partitioning=bigquery.TimePartitioning(**partitioning_kwargs),
        ignore_unknown_values=False,
        labels=dict(labels),
        job_timeout_ms=max(1, int(timeout_seconds * 1000)),
    )
    if clustering_fields:
        job_config.clustering_fields = list(clustering_fields)
    spool.seek(0)
    stage = (
        client.accounting.labels()["stage"]
        if isinstance(client, InstrumentedClient) else None
    )
    if before_submit is not None:
        before_submit()
    check_stop()
    job = client.load_table_from_file(
        spool, destination, job_config=job_config, rewind=True,
    )
    try:
        job.result(timeout=timeout_seconds)
    except TimeoutError:
        cancel_quietly(client, job)
        raise
    if stage is not None:
        output_rows = getattr(job, "output_rows", None)
        client.accounting.loaded(
            stage, int(output_rows) if output_rows is not None else row_count,
        )
    return 1


def _write_row(spool: BinaryIO, row: Mapping[str, Any]) -> None:
    spool.write(json.dumps(row, default=_json_default).encode("utf-8"))
    spool.write(b"\n")


@contextmanager
def _fact_file(
    by_day: list[tuple[date, Iterable[dict[str, Any]]]],
    window_start: date,
    window_end: date,
    table: str,
) -> Iterator[tuple[BinaryIO, int, int]]:
    """Borrow a complete extraction spool; merge legacy day inputs if needed.

    Yields the file, its row count and the rejected count. Append-time
    metadata validates a spool without re-parsing its rows. Rows without a
    date, or dated outside the requested window, are rejected here, before the
    landing load, so they can never widen the swap's delete range; they are
    counted for the stage detail and the report, never dropped silently.
    The extraction caller retains ownership of any borrowed file.
    """
    from pmax_pack.extract import RowSpool

    if len(by_day) == 1:
        rows = by_day[0][1]
        if (
            isinstance(rows, RowSpool)
            and rows.null_date_count == 0
            and (rows.min_day is None or rows.min_day >= window_start)
            and (rows.max_day is None or rows.max_day <= window_end)
        ):
            yield rows.file, len(rows), 0
            return
    with TemporaryFile(mode="w+b") as spool:
        row_count = 0
        rejected = 0
        for _, rows in by_day:
            for row in rows:
                raw_day = row.get("date")
                day = date.fromisoformat(str(raw_day)[:10]) if raw_day else None
                if day is not None and window_start <= day <= window_end:
                    _write_row(spool, row)
                    row_count += 1
                else:
                    rejected += 1
        if rejected:
            log.warning(
                "load: rejected %d %s row(s) without a date or dated outside %s..%s",
                rejected, table, window_start, window_end,
            )
        yield spool, row_count, rejected


def _load_partition(
    client: Any,
    table_ref: str,
    rows: Iterable[dict[str, Any]],
    schema: list[Any],
    partition_date: date,
    write_disposition: str,
    partition_field: str | None,
    clustering_fields: list[str] | None,
    labels: Mapping[str, str],
    timeout_seconds: float,
    before_submit: Callable[[], None] | None = None,
) -> int:
    from pmax_pack.extract import RowSpool

    if isinstance(rows, RowSpool):
        # The extraction spool is NDJSON already; upload it as it is
        # instead of parsing every line and writing a second file.
        return _load_file(
            client, _partition_decorator(table_ref, partition_date), rows.file, schema,
            write_disposition=write_disposition, partition_field=partition_field,
            clustering_fields=clustering_fields, labels=labels,
            timeout_seconds=timeout_seconds, row_count=len(rows),
            before_submit=before_submit,
        )
    with TemporaryFile(mode="w+b") as spool:
        row_count = 0
        for row in rows:
            _write_row(spool, row)
            row_count += 1
        return _load_file(
            client, _partition_decorator(table_ref, partition_date), spool, schema,
            write_disposition=write_disposition, partition_field=partition_field,
            clustering_fields=clustering_fields, labels=labels,
            timeout_seconds=timeout_seconds, row_count=row_count,
            before_submit=before_submit,
        )


def load_rows(
    client: Any,
    table_ref: str,
    rows: Iterable[dict[str, Any]],
    schema: list[Any],
    partition_date: date,
    write_disposition: str,
    partition_field: str | None = None,
    clustering_fields: list[str] | None = None,
    *,
    run_id: str = "standalone",
    env: str = "prod",
    stage: str = "load",
    timeout_seconds: float = DEFAULT_LOAD_TIMEOUT_SECONDS,
) -> int:
    """Pool a decorator load, including empty entity and fixture partitions."""
    return _LOAD_POOL.submit(
        _load_partition, client, table_ref, rows, schema, partition_date,
        write_disposition, partition_field, clustering_fields,
        _job_labels(run_id, env, stage), timeout_seconds,
    ).result()


def _landing_name(table: str, run_id: str, chunk: str) -> str:
    digest = hashlib.sha256(run_id.encode()).hexdigest()[:12]
    run_name = re.sub(r"[^a-z0-9_]", "_", label_value(run_id))
    chunk_name = re.sub(r"[^a-z0-9_]", "_", chunk.lower())
    return f"{LANDING_PREFIX}{table}_{run_name}_{digest}_{chunk_name}"


def _landing_table(
    landing_ref: str, spec: TableSpec, clustering: Any, run_id: str, now: datetime,
) -> Any:
    """A run's landing table: the raw schema, a 24 hour expiry and the sweep labels."""
    landing = bigquery.Table(landing_ref, schema=spec.fields)
    landing.time_partitioning = bigquery.TimePartitioning(
        type_=bigquery.TimePartitioningType.DAY, field=spec.partition_field,
    )
    landing.clustering_fields = clustering
    landing.expires = now.astimezone(timezone.utc) + timedelta(hours=24)
    landing.labels = {
        "app": "pmax", "run_id": label_value(run_id), LANDING_MARKER: "true",
    }
    return landing


def create_landing_table(
    client: Any, spec: TableSpec, *, project: str, dataset: str, run_id: str,
    chunk: str, now: datetime,
) -> str:
    """Create one run's landing table for a raw table and return its reference."""
    ref = f"{project}.{dataset}.{_landing_name(spec.name, run_id, chunk)}"
    check_stop()
    client.create_table(
        _landing_table(ref, spec, list(spec.clustering_fields) or None, run_id, now),
        exists_ok=True,
    )
    return ref


class PartCountMismatch(RuntimeError):
    """A landing part's load job reported another row count than was spooled."""


def append_landing_part(
    client: Any,
    landing_ref: str,
    spool: Any,
    spec: TableSpec,
    *,
    labels: Mapping[str, str],
    timeout_seconds: float = DEFAULT_LOAD_TIMEOUT_SECONDS,
) -> int:
    """Append one spooled part to a landing table and check its row count.

    No job id is passed: the client's own id makes a submission unique, so a
    retried submission can never meet a 409. The job's output row count must
    equal the rows spooled for the part.
    """
    job_config = bigquery.LoadJobConfig(
        schema=spec.fields,
        write_disposition="WRITE_APPEND",
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        ignore_unknown_values=False,
        labels=dict(labels),
        job_timeout_ms=max(1, int(timeout_seconds * 1000)),
    )
    spool.file.seek(0)
    check_stop()
    job = client.load_table_from_file(
        spool.file, landing_ref, job_config=job_config, rewind=True,
    )
    try:
        job.result(timeout=timeout_seconds)
    except TimeoutError:
        cancel_quietly(client, job)
        raise
    reported = getattr(job, "output_rows", None)
    if reported is None or int(reported) != len(spool):
        raise PartCountMismatch(
            f"landing part of {spec.name}: the load job reported {reported} rows, "
            f"{len(spool)} were spooled"
        )
    if isinstance(client, InstrumentedClient):
        client.accounting.loaded(client.accounting.labels()["stage"], len(spool))
    return 1


def sweep_landing_tables(
    client: Any, *, project: str, dataset: str, run_id: str,
) -> int:
    """Drop only other-run, marked, expiring landing tables in the raw dataset."""
    dropped = 0
    try:
        for item in client.list_tables(f"{project}.{dataset}"):
            if not item.table_id.startswith(LANDING_PREFIX):
                continue
            table_id = f"{project}.{dataset}.{item.table_id}"
            try:
                table = client.get_table(table_id)
            except NotFound:
                continue
            labels = table.labels or {}
            if (
                labels.get("app") == "pmax"
                and labels.get(LANDING_MARKER) == "true"
                and labels.get("run_id")
                and labels["run_id"] != label_value(run_id)
                and table.expires is not None
            ):
                client.delete_table(table_id, not_found_ok=True)
                dropped += 1
    except NotFound:
        # A first run can precede raw dataset creation.
        return dropped
    return dropped


def _swap_sql(
    target: str, landing: str, spec: TableSpec, *, window_mode: bool,
) -> str:
    columns = ",\n  ".join(f"`{field.name}`" for field in spec.fields)
    guard = (
        "ASSERT CURRENT_DATE('UTC') <= @as_of "
        "AS 'UTC-date rule: refusing swap after as_of';\n"
        if window_mode else ""
    )
    return (
        guard + "BEGIN TRANSACTION;\n"
        f"DELETE FROM `{target}`\n"
        "WHERE date BETWEEN @window_start AND @window_end;\n"
        f"INSERT INTO `{target}` (\n  {columns}\n)\n"
        f"SELECT\n  {columns}\nFROM `{landing}`\n"
        "WHERE date BETWEEN @window_start AND @window_end;\n"
        "COMMIT TRANSACTION;\n"
        f"DROP TABLE IF EXISTS `{landing}`;\n"
    )


def _raise_strongest(failures: list[Exception]) -> None:
    """Raise a lost lease before the first ordinary error, as family E does.

    A stop never reaches this list: it leaves the pool at once. A run that
    lost its lease in one load while another failed must leave as a lost
    lease, or the failure hook would read and publish for a run that no
    longer owns it.
    """
    if not failures:
        return
    first = failures[0]
    lost = next((exc for exc in failures if isinstance(exc, LeaseLost)), None)
    if lost is not None and lost is not first:
        raise lost from first
    raise first


def flush_staged(
    client: Any,
    staging: Mapping[tuple[str, date], Iterable[dict[str, Any]]],
    *,
    project: str,
    dataset: str,
    window_start: date,
    specs: Mapping[str, TableSpec] | None = None,
    write_disposition: str = "WRITE_TRUNCATE",
    run_id: str = "standalone",
    as_of: date | None = None,
    storage: str = "incremental",
    env: str = "prod",
    maximum_bytes_billed: int = DEFAULT_MAXIMUM_BYTES_BILLED,
    timeout_seconds: float = DEFAULT_LOAD_TIMEOUT_SECONDS,
    now_fn: Callable[[], datetime] | None = None,
    before_swap: Callable[[], None] | None = None,
    chunk: str = "daily",
    stage: str = "load",
    location: str = "EU",
    window_end: date | None = None,
    rejected: dict[str, int] | None = None,
) -> int:
    """Land and atomically replace each fact range; pool entity snapshots too.

    Group references to spools, never merged row dictionaries. The replacement
    covers the requested window: ``window_end`` when given, else the latest
    staged key (extraction keys fact spools by the end it requested). A row
    dated outside the window is rejected, never a reason to widen the delete
    range; ``rejected`` receives the count per fact table, zero
    included. Callers must finish every required account before calling
    this. Permanent landing DDL stays outside the transaction, with DROP after
    COMMIT. ``before_swap`` runs before every replacement, fact swap or entity
    partition, so a run whose lease was taken over replaces nothing.
    The ``entities_customer`` partition marks a snapshot day complete for the
    entity models, so it is written last and only after every other write
    succeeded: a partial load leaves no complete day behind.
    """
    if storage not in {"window", "incremental"}:
        raise ValueError("storage must be window or incremental")
    if storage == "window" and as_of is None:
        raise ValueError("window storage requires as_of for the UTC-date rule")
    if maximum_bytes_billed <= 0 or timeout_seconds <= 0:
        raise ValueError("load byte cap and timeout must be positive")
    if write_disposition != "WRITE_TRUNCATE":
        raise ValueError("batched loads require WRITE_TRUNCATE")
    labels = _job_labels(run_id, env, stage)
    table_specs = specs if specs is not None else RAW_TABLES
    grouped: dict[str, list[tuple[date, Iterable[dict[str, Any]]]]] = {}
    for (table, day), rows in staging.items():
        if table in table_specs:
            grouped.setdefault(table, []).append((day, rows))
    if not grouped:
        return 0
    ensure_dataset(client, project, dataset, location=location)
    clock = now_fn or (lambda: datetime.now(timezone.utc))

    def check_lease() -> None:
        # The Lease serialises its own checks and writes across workers.
        if before_swap is not None:
            before_swap()

    def load_entity(table: str, rows: Any, spec: TableSpec, day: date) -> int:
        return _load_partition(
            client, f"{project}.{dataset}.{table}", rows, spec.fields, day,
            write_disposition, spec.partition_field, spec.clustering_fields,
            labels, timeout_seconds, before_submit=check_lease,
        )

    def load_fact(table: str, by_day: list, spec: TableSpec, target: Any) -> int:
        target_ref = f"{project}.{dataset}.{table}"
        landing_ref = f"{project}.{dataset}.{_landing_name(table, run_id, chunk)}"
        end = window_end if window_end is not None else max(day for day, _ in by_day)
        if end < window_start:
            return 0
        with _fact_file(by_day, window_start, end, table) as (
            spool, row_count, rejected_count,
        ):
            if rejected is not None:
                # One worker per fact table: no two workers share a key.
                rejected[table] = rejected.get(table, 0) + rejected_count
            client.create_table(
                _landing_table(landing_ref, spec, target.clustering_fields, run_id, clock()),
                exists_ok=True,
            )
            _load_file(
                client, landing_ref, spool, spec.fields,
                write_disposition="WRITE_TRUNCATE", partition_field=spec.partition_field,
                clustering_fields=spec.clustering_fields, labels=labels,
                timeout_seconds=timeout_seconds, row_count=row_count,
            )
        # Check the lease, then the wall clock, immediately before the DML.
        check_lease()
        if storage == "window" and clock().astimezone(timezone.utc).date() > as_of:
            raise RuntimeError(
                f"UTC-date rule: refusing {table} swap after as_of {as_of}"
            )
        run_query(
            client, _swap_sql(
                target_ref, landing_ref, spec, window_mode=storage == "window",
            ),
            {"window_start": window_start, "window_end": end}
            | ({"as_of": as_of} if storage == "window" else {}),
            maximum_bytes_billed, False, timeout_seconds, labels, load_path=True,
        )
        return 2

    # Complete fallible metadata work before workers can consume any spool.
    # The per-table metadata calls run side by side in the load pool
    # (they were 17 calls in a row); every one finishes before a load starts,
    # and the first failure in table order is the one raised, as before.
    lookups = {
        table: _LOAD_POOL.submit(
            ensure_table, client, table_specs[table], project=project, dataset=dataset,
        )
        for table in grouped
    }
    targets = {}
    lookup_failures = []
    try:
        for table, lookup in lookups.items():
            try:
                targets[table] = lookup.result()
            except Exception as exc:
                lookup_failures.append(exc)
    except RunTerminated:
        # SIGTERM: queued lookups never start and running ones stop before
        # their next call; nothing waits for them here.
        for lookup in lookups.values():
            lookup.cancel()
        raise
    _raise_strongest(lookup_failures)

    def drain(futures: list) -> int:
        total = 0
        failures = []
        try:
            for future in futures:
                try:
                    total += future.result()
                except Exception as exc:
                    failures.append(exc)
        except RunTerminated:
            # SIGTERM: queued loads never start, running ones stop before
            # their next submission, and nothing waits for them here.
            for future in futures:
                future.cancel()
            raise
        _raise_strongest(failures)
        return total

    futures = []
    markers = []
    for table, by_day in grouped.items():
        spec = table_specs[table]
        target = targets[table]
        if spec.partition_field == "snapshot_date":
            for day, rows in by_day:
                if table == COMPLETE_SNAPSHOT_MARKER:
                    markers.append((table, rows, spec, day))
                    continue
                futures.append(_LOAD_POOL.submit(load_entity, table, rows, spec, day))
        else:
            futures.append(_LOAD_POOL.submit(load_fact, table, by_day, spec, target))
    total = drain(futures)
    return total + drain([
        _LOAD_POOL.submit(load_entity, *marker) for marker in markers
    ])


# --- family E: one swap for the five breakdown tables and their coverage -----

SWAP_FAMILY_E = "swap_family_e"
# The swap script's byte cap, shared by its submission, the phase 68 dry run
# and the release proof's judge. A cap bounds the whole script, so it is
# derived on the script's total: its 17 statements read 33 tables between
# them, each table bills at least 10 MiB and a statement that reads none
# bills 10 MiB, so while every table it reads holds less than 10 MiB the
# script bills 330 MiB. The cap is four times it.
FAMILY_E_SWAP_MAXIMUM_BYTES_BILLED = 1384120320


def _literal_list(values: Iterable[str]) -> str:
    return ", ".join(f"'{value}'" for value in values)


def family_e_swap_sql(
    *,
    project: str,
    dataset: str,
    tables: Iterable[str],
    landing: Mapping[str, str],
    coverage_landing: str,
    accounts: Iterable[str],
    window_mode: bool,
) -> str:
    """The swap script: five checks, then one transaction over six tables.

    It asserts the UTC-date rule (window storage), that every landing row,
    the coverage included, comes from the run in ``@run_id``, that no
    coverage count is negative or missing, that each landing table holds
    exactly the counted rows per account and day, and that the coverage
    landing table holds exactly one row per table, resolved account and day of
    the window. Then one transaction deletes the window from the breakdown
    tables and their coverage and inserts the landing rows into all of them.
    A failed statement rolls the transaction back. The landing tables are
    dropped afterwards, outside it (no DROP of a permanent table inside a
    transaction).
    """
    names = list(tables)
    for name in names:
        if not re.fullmatch(r"[a-z_]+", name):
            raise ValueError(f"not a breakdown table name: {name!r}")
    account_ids = ", ".join(str(int(account)) for account in accounts)
    raw = f"{project}.{dataset}"
    counted = "\n    UNION ALL\n    ".join(
        f"SELECT '{name}' AS table_name, account_id, date, COUNT(*) AS landed "
        f"FROM `{landing[name]}` GROUP BY account_id, date"
        for name in names
    )
    lines = []
    if window_mode:
        lines.append(
            "ASSERT CURRENT_DATE('UTC') <= @as_of "
            "AS 'UTC-date rule: refusing the family E swap after as_of';"
        )
    runs = "\n    UNION ALL\n    ".join(
        f"SELECT run_id FROM `{source}`" for source in [*(landing[n] for n in names),
                                                       coverage_landing]
    )
    lines.append(
        "ASSERT (\n"
        "  SELECT COUNT(*) FROM (\n"
        f"    {runs}\n"
        "  ) AS r\n"
        "  WHERE r.run_id IS DISTINCT FROM @run_id\n"
        ") = 0 AS 'family E: a landing table holds rows of another run';"
    )
    lines.append(
        "ASSERT (\n"
        f"  SELECT COUNT(*) FROM `{coverage_landing}`\n"
        "  WHERE row_count IS NULL OR row_count < 0\n"
        ") = 0 AS 'family E: a coverage count is negative or missing';"
    )
    lines.append(
        "ASSERT (\n"
        "  SELECT COUNT(*) FROM (\n"
        f"    {counted}\n"
        "  ) AS l\n"
        "  FULL OUTER JOIN (\n"
        f"    SELECT table_name, account_id, date, row_count FROM `{coverage_landing}`\n"
        "    WHERE row_count > 0\n"
        "  ) AS c\n"
        "    ON c.table_name = l.table_name AND c.account_id = l.account_id AND c.date = l.date\n"
        "  WHERE l.landed IS NULL OR c.row_count IS NULL OR l.landed != c.row_count\n"
        ") = 0 AS 'family E: a landing table does not hold exactly the counted rows';"
    )
    lines.append(
        "ASSERT (\n"
        "  SELECT COUNT(*) FROM (\n"
        f"    SELECT t AS table_name, a AS account_id, d AS date\n"
        f"    FROM UNNEST([{_literal_list(names)}]) AS t\n"
        f"    CROSS JOIN UNNEST([{account_ids}]) AS a\n"
        "    CROSS JOIN UNNEST(GENERATE_DATE_ARRAY(@window_start, @window_end)) AS d\n"
        "  ) AS e\n"
        "  FULL OUTER JOIN (\n"
        "    SELECT table_name, account_id, date, COUNT(*) AS copies\n"
        f"    FROM `{coverage_landing}` GROUP BY table_name, account_id, date\n"
        "  ) AS c\n"
        "    ON c.table_name = e.table_name AND c.account_id = e.account_id AND c.date = e.date\n"
        "  WHERE e.table_name IS NULL OR c.table_name IS NULL OR c.copies != 1\n"
        ") = 0 AS 'family E: the coverage is not one row per table, account and day';"
    )
    lines.append("BEGIN TRANSACTION;")
    for name in [*names, BREAKDOWN_COVERAGE]:
        source = coverage_landing if name == BREAKDOWN_COVERAGE else landing[name]
        columns = ",\n  ".join(f"`{f.name}`" for f in RAW_TABLES[name].fields)
        scope = (f"\n  AND table_name IN ({_literal_list(names)})"
                 if name == BREAKDOWN_COVERAGE else "")
        lines.append(
            f"DELETE FROM `{raw}.{name}`\n"
            f"WHERE date BETWEEN @window_start AND @window_end{scope};"
        )
        lines.append(
            f"INSERT INTO `{raw}.{name}` (\n  {columns}\n)\n"
            f"SELECT\n  {columns}\nFROM `{source}`\n"
            "WHERE date BETWEEN @window_start AND @window_end;"
        )
    lines.append("COMMIT TRANSACTION;")
    return "\n".join(lines) + "\n"


def swap_family_e(
    client: Any,
    landed: Any,
    *,
    project: str,
    dataset: str,
    run_id: str,
    as_of: date | None,
    storage: str,
    env: str = "prod",
    before_swap: Callable[[], None] | None = None,
    now_fn: Callable[[], datetime] | None = None,
    maximum_bytes_billed: int = FAMILY_E_SWAP_MAXIMUM_BYTES_BILLED,
    timeout_seconds: float = DEFAULT_LOAD_TIMEOUT_SECONDS,
) -> int:
    """Swap the night's family E landing into raw in one transaction, then clean up.

    ``landed`` is extract.land_breakdowns's result; the script refuses a
    landing row of any run but ``run_id``. The lease check and the
    UTC-date rule run right before the script, whose job id starts with the
    run id and ``swap_family_e``. Dropping the landing tables after the commit
    is best effort: a failed drop is logged and the table is left to its
    expiry and the next run's sweep.
    """
    if landed is None:
        return 0
    if storage == "window" and as_of is None:
        raise ValueError("window storage requires as_of for the UTC-date rule")
    clock = now_fn or (lambda: datetime.now(timezone.utc))
    labels = _job_labels(run_id, env, "load")
    if before_swap is not None:
        before_swap()
    if storage == "window" and clock().astimezone(timezone.utc).date() > as_of:
        raise RuntimeError(f"UTC-date rule: refusing the family E swap after as_of {as_of}")
    sql = family_e_swap_sql(
        project=project, dataset=dataset, tables=landed.tables, landing=landed.landing,
        coverage_landing=landed.coverage_landing, accounts=landed.accounts,
        window_mode=storage == "window",
    )
    params: dict[str, Any] = {
        "window_start": landed.window_start, "window_end": landed.window_end,
        "run_id": run_id,
    }
    if storage == "window":
        params["as_of"] = as_of
    run_query(
        client, sql, params, maximum_bytes_billed, False, timeout_seconds, labels,
        job_id_prefix=f"pmax_{label_value(run_id)}_{SWAP_FAMILY_E}_", load_path=True,
    )
    for ref in [*landed.landing.values(), landed.coverage_landing]:
        try:
            client.delete_table(ref, not_found_ok=True)
        except Exception as exc:  # noqa: BLE001
            log.warning("family E: dropping %s failed; the sweep takes it: %s", ref, exc)
    return 1


class NightCoverageIncomplete(RuntimeError):
    """A run's own breakdown coverage is missing or comes from another run."""


def check_night_coverage(
    client: Any,
    *,
    project: str,
    dataset: str,
    run_id: str,
    tables: Iterable[str],
    accounts: Iterable[str],
    window_start: date,
    window_end: date,
    env: str = "prod",
    maximum_bytes_billed: int = DEFAULT_MAXIMUM_BYTES_BILLED,
) -> dict[str, int]:
    """Read breakdown_coverage once: one row of this run per table, account and day.

    A night on which family E was skipped, or loaded in part, cannot then
    publish on the coverage of an earlier night.
    """
    names = list(tables)
    if not names:
        return {}
    sql = (
        "SELECT table_name, account_id, date, COUNT(*) AS copies, "
        "LOGICAL_AND(run_id = @run_id) AS this_run\n"
        f"FROM `{project}.{dataset}.{BREAKDOWN_COVERAGE}`\n"
        "WHERE date BETWEEN @window_start AND @window_end\n"
        f"  AND table_name IN ({_literal_list(names)})\n"
        "GROUP BY table_name, account_id, date"
    )
    result = run_query(
        client, sql,
        {"run_id": run_id, "window_start": window_start, "window_end": window_end},
        maximum_bytes_billed, False, None, _job_labels(run_id, env, "load"),
    )
    seen: dict[tuple[str, int, str], tuple[int, bool]] = {}
    for row in result.rows:
        values = dict(row.items()) if hasattr(row, "items") else dict(row)
        day = values["date"]
        day = day.isoformat() if hasattr(day, "isoformat") else str(day)[:10]
        seen[(values["table_name"], int(values["account_id"]), day)] = (
            int(values["copies"]), bool(values["this_run"]),
        )
    problems = []
    days = (window_end - window_start).days + 1
    expected = 0
    for name in names:
        for account in accounts:
            for offset in range(days):
                expected += 1
                day = (window_start + timedelta(days=offset)).isoformat()
                found = seen.get((name, int(account), day))
                if found is None:
                    problems.append(f"{name} {account} {day}: no coverage")
                elif found != (1, True):
                    problems.append(f"{name} {account} {day}: not this run's single row")
    if problems:
        raise NightCoverageIncomplete(
            "the night's breakdown coverage is incomplete: "
            + "; ".join(problems[:5]) + (f" (and {len(problems) - 5} more)" if len(problems) > 5 else "")
        )
    return {"coverage_rows": expected}
