"""Append-only run ledger, compare-and-set lease, and checkpoint store.

Events use insert_rows_json. The incident checkpoint reset is the sole DML
exception: a transaction deletes checkpoints and records its audit event after
refusing any streaming buffer.
State is derived as latest-per-key by query. Every free-text string
field passes through redact() in the single insert helper. The client
is injected. now_fn is sampled fresh at every event write.

Lease: a GCS object created with if_generation_match=0. The acquire
helper is the only writer of that object; renew and takeover call it.
"""
from __future__ import annotations

import calendar
import json
import threading
from collections.abc import Callable, Sequence
from datetime import date, datetime, timedelta, timezone
from typing import Any

from google.api_core.exceptions import BadRequest, NotFound, PreconditionFailed

from pmax_pack.labels import label_value
from pmax_pack.redact import redact
from pmax_pack.termination import (
    STATE,
    cancel_quietly,
    check_stop,
    critical,
    read_only,
)

LEASE_BUDGET = {
    "run": timedelta(hours=7),
    "first_run": timedelta(hours=25),
    "rebuild": timedelta(hours=7),
    "parity": timedelta(hours=2),
}

LEASE_HOLDER = "pmax-pack"

# Ops readers are tiny; 10 GiB still bounds a missed filter or bad join.
DEFAULT_MAXIMUM_BYTES_BILLED = 10 * 1024 * 1024 * 1024
# A ledger reader reads kilobytes; a stuck one fails the run instead.
LEDGER_QUERY_TIMEOUT_SECONDS = 300

# After the stop flag the writes that settle a run (the ledger rows, the lease
# object) must fit Cloud Run's 10 s between SIGTERM and SIGKILL, so they do not
# sit in a client's default retry (up to 600 s on an insert, 120 s on a Cloud
# Storage call). Each such call gets a 1.5 s timeout and one more attempt
# inside a 2.0 s retry deadline with a 0.2 s pause: at most about 3.2 s when a
# connection has to be reopened or one 503 comes back, and well under a second
# when the call is healthy. A healthy stop takes about 2 s for the two FAILED
# rows, the cancel sweep and the lease write. When several calls stall at
# once SIGKILL can cut the tail: the lease then keeps its full expiry and the
# next run closes the run row, which is the safe side. A load worker stuck in
# a lease call adds up to LEASE_LOCK_WAIT_SECONDS before an unlocked
# conditional write.
# The BigQuery client writes its timeout into a request header as text, so it
# takes a plain number; the Cloud Storage client takes (connect, read).
STOP_BQ_TIMEOUT = 1.5
STOP_GCS_TIMEOUT = (1.0, 1.5)
STOP_RETRY_DEADLINE_SECONDS = 2.0
STOP_RETRY_PAUSE_SECONDS = 0.2
LEASE_LOCK_WAIT_SECONDS = 2.0


def _stop_kwargs(default_retry: Any, timeout: Any) -> dict[str, Any]:
    """Short timeout and one quick retry after the stop flag; none before."""
    if not STATE.stopping:
        return {}
    return {
        "timeout": timeout,
        "retry": default_retry.with_timeout(STOP_RETRY_DEADLINE_SECONDS).with_delay(
            initial=STOP_RETRY_PAUSE_SECONDS, maximum=STOP_RETRY_PAUSE_SECONDS,
        ),
    }


def _bq_stop_kwargs() -> dict[str, Any]:
    from google.cloud.bigquery.retry import DEFAULT_RETRY

    return _stop_kwargs(DEFAULT_RETRY, STOP_BQ_TIMEOUT)


def _gcs_stop_kwargs() -> dict[str, Any]:
    from google.cloud.storage.retry import DEFAULT_RETRY

    return _stop_kwargs(DEFAULT_RETRY, STOP_GCS_TIMEOUT)

# Enum-like and id fields: do not run redact() on these keys.
_REDACT_SKIP_FIELDS = frozenset(
    {
        "run_id",
        "event",
        "mode",
        "status",
        "stage",
        "family",
        "chunk",
        "assertion",
        "severity",
        "checkpoint_hash",
        "image_digest",
        "credential_fingerprint",
        "version",
        "holder",
        "prior_run_id",
        "as_of_date",
        "window_start",
        "window_end",
        "event_ts",
        "completed_at",
        "applied_at",
        "set_at",
        "expires_at",
        "acquired_at",
        "first_snapshot_date",
    }
)

_EVENT_TIEBREAK = "CASE event WHEN 'EXITED' THEN 0 ELSE 1 END"


def _utc(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def _iso(ts: datetime) -> str:
    return _utc(ts).isoformat()


def _parse_ts(value: str) -> datetime:
    text = value.replace("Z", "+00:00")
    parsed = datetime.fromisoformat(text)
    return _utc(parsed)


def _date_field(value: date | str | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


def _as_date(value: Any) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def _int_id(value: str | int | None) -> int | None:
    if value is None:
        return None
    return int(value)


def _int_ids(values: list[str] | list[int] | None) -> list[int]:
    if not values:
        return []
    return [int(v) for v in values]


def _error_field(error: str | None) -> str | None:
    if error is None:
        return None
    return redact(error)


def _ts_field(value: datetime | str | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    return _iso(value)


def _redact_row(row: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in row.items():
        if isinstance(value, str) and key not in _REDACT_SKIP_FIELDS:
            out[key] = redact(value)
        else:
            out[key] = value
    return out


def _row_dict(row: Any) -> dict[str, Any]:
    if isinstance(row, dict):
        return row
    if hasattr(row, "keys"):
        return {key: row[key] for key in row.keys()}
    return dict(row)


def _chunk_month_end(chunk: str) -> date:
    year_s, month_s = chunk.split("-", 1)
    year, month = int(year_s), int(month_s)
    last = calendar.monthrange(year, month)[1]
    return date(year, month, last)


def _behind_wall(chunk: str, wall_start: date) -> bool:
    return _chunk_month_end(chunk) < wall_start


def _default_now() -> datetime:
    return datetime.now(timezone.utc)


class Ledger:
    """Streaming-insert writer and latest-per-key readers for pmax_ops."""

    def __init__(
        self,
        client: Any,
        project: str,
        dataset: str,
        now_fn: Callable[[], datetime] | None = None,
        maximum_bytes_billed: int = DEFAULT_MAXIMUM_BYTES_BILLED,
        env: str = "prod",
        run_id: str = "ledger",
    ) -> None:
        self._client = client
        self._project = project
        self._dataset = dataset
        self._now_fn = now_fn or _default_now
        self._maximum_bytes_billed = maximum_bytes_billed
        self._env = env
        self._run_id = run_id

    def _table_id(self, name: str) -> str:
        return f"{self._project}.{self._dataset}.{name}"

    def _stamp(self, now: datetime | None) -> datetime:
        return now if now is not None else self._now_fn()

    def _insert(self, table: str, row: dict[str, Any]) -> None:
        self._insert_rows(table, [row])

    def _insert_rows(self, table: str, rows: Sequence[dict[str, Any]]) -> None:
        """One streaming insert for every row given.

        The runner hands over all assertion rows of a stage in one call, when
        its steps are done or on the way out after an error.
        """
        table_id = self._table_id(table)
        # A SIGTERM mid-insert would drop the very row that records it.
        with critical():
            errors = self._client.insert_rows_json(
                table_id, [_redact_row(row) for row in rows], **_bq_stop_kwargs(),
            )
        if errors:
            raise RuntimeError(f"streaming insert failed: {errors}")

    def _query(
        self, sql: str, *, timeout_seconds: float | None = None,
        changes_tables: bool = False, **params: Any,
    ) -> list[dict[str, Any]]:
        """Run one ledger statement. A read (the default) is cancelled on
        stop but never keeps the lease; the checkpoint reset says that it
        changes tables."""
        from google.cloud import bigquery

        timeout = timeout_seconds or LEDGER_QUERY_TIMEOUT_SECONDS

        query_parameters = []
        for key, value in params.items():
            if isinstance(value, (list, tuple)):
                query_parameters.append(
                    bigquery.ArrayQueryParameter(key, "STRING", [str(v) for v in value])
                )
                continue
            if isinstance(value, int) and not isinstance(value, bool):
                ptype = "INT64"
            elif isinstance(value, date) and not isinstance(value, datetime):
                ptype = "DATE"
            else:
                ptype = "STRING"
            query_parameters.append(
                bigquery.ScalarQueryParameter(key, ptype, value)
            )
        job_config = bigquery.QueryJobConfig(
            query_parameters=query_parameters,
            maximum_bytes_billed=self._maximum_bytes_billed,
            labels={
                "app": "pmax", "env": self._env,
                "run_id": label_value(params.get("run_id", self._run_id)),
                "stage": "checkpoint",
            },
            job_timeout_ms=max(1, int(timeout * 1000)),
        )
        if changes_tables:
            job = self._client.query(sql, job_config=job_config)
        else:
            with read_only():
                job = self._client.query(sql, job_config=job_config)
        try:
            rows = job.result(timeout=timeout)
        except TimeoutError:
            cancel_quietly(self._client, job)
            raise
        return [_row_dict(row) for row in rows]

    def _run_row(
        self,
        *,
        run_id: str,
        event: str,
        mode: str,
        status: str,
        as_of_date: date | str | None,
        accounts_configured: list[str] | list[int] | None,
        accounts_resolved: list[str] | list[int] | None,
        window_start: date | str | None,
        window_end: date | str | None,
        image_digest: str | None,
        credential_fingerprint: str | None,
        checkpoint_hash: str | None,
        stage_reached: str | None,
        error: str | None,
        report_uri: str | None,
        now: datetime,
    ) -> dict[str, Any]:
        return {
            "run_id": run_id,
            "event": event,
            "mode": mode,
            "status": status,
            "as_of_date": _date_field(as_of_date),
            "accounts_configured": _int_ids(accounts_configured),
            "accounts_resolved": _int_ids(accounts_resolved),
            "window_start": _date_field(window_start),
            "window_end": _date_field(window_end),
            "image_digest": image_digest,
            "credential_fingerprint": credential_fingerprint,
            "checkpoint_hash": checkpoint_hash,
            "stage_reached": stage_reached,
            "error": _error_field(error),
            "report_uri": report_uri,
            "event_ts": _iso(now),
        }

    def run_started(
        self,
        run_id: str,
        mode: str,
        as_of_date: date | str,
        accounts_configured: list[str] | list[int],
        accounts_resolved: list[str] | list[int],
        window_start: date | str,
        window_end: date | str,
        image_digest: str,
        credential_fingerprint: str,
        checkpoint_hash: str,
        now: datetime | None = None,
    ) -> None:
        self._insert(
            "runs",
            self._run_row(
                run_id=run_id,
                event="STARTED",
                mode=mode,
                status="RUNNING",
                as_of_date=as_of_date,
                accounts_configured=accounts_configured,
                accounts_resolved=accounts_resolved,
                window_start=window_start,
                window_end=window_end,
                image_digest=image_digest,
                credential_fingerprint=credential_fingerprint,
                checkpoint_hash=checkpoint_hash,
                stage_reached=None,
                error=None,
                report_uri=None,
                now=self._stamp(now),
            ),
        )

    def run_exited(
        self,
        run_id: str,
        mode: str,
        status: str,
        as_of_date: date | str,
        accounts_configured: list[str] | list[int],
        accounts_resolved: list[str] | list[int],
        window_start: date | str,
        window_end: date | str,
        image_digest: str,
        credential_fingerprint: str,
        checkpoint_hash: str,
        stage_reached: str | None,
        error: str | None,
        report_uri: str | None,
        now: datetime | None = None,
    ) -> None:
        self._insert(
            "runs",
            self._run_row(
                run_id=run_id,
                event="EXITED",
                mode=mode,
                status=status,
                as_of_date=as_of_date,
                accounts_configured=accounts_configured,
                accounts_resolved=accounts_resolved,
                window_start=window_start,
                window_end=window_end,
                image_digest=image_digest,
                credential_fingerprint=credential_fingerprint,
                checkpoint_hash=checkpoint_hash,
                stage_reached=stage_reached,
                error=error,
                report_uri=report_uri,
                now=self._stamp(now),
            ),
        )

    def stage_started(
        self,
        run_id: str,
        stage: str,
        account_id: str | int | None,
        now: datetime | None = None,
    ) -> None:
        self._insert(
            "stages",
            {
                "run_id": run_id,
                "stage": stage,
                "status": "STARTED",
                "account_id": _int_id(account_id),
                "detail": None,
                "error": None,
                "event_ts": _iso(self._stamp(now)),
            },
        )

    def stage_finished(
        self,
        run_id: str,
        stage: str,
        status: str,
        account_id: str | int | None,
        detail: str | None,
        error: str | None,
        now: datetime | None = None,
    ) -> None:
        self._insert(
            "stages",
            {
                "run_id": run_id,
                "stage": stage,
                "status": status,
                "account_id": _int_id(account_id),
                "detail": detail,
                "error": _error_field(error),
                "event_ts": _iso(self._stamp(now)),
            },
        )

    def checkpoint_done(
        self,
        account_id: str | int,
        chunk: str,
        family: str,
        checkpoint_hash: str,
        run_id: str,
        now: datetime | None = None,
    ) -> None:
        self._insert(
            "load_checkpoints",
            {
                "account_id": _int_id(account_id),
                "chunk": chunk,
                "family": family,
                "checkpoint_hash": checkpoint_hash,
                "run_id": run_id,
                "completed_at": _iso(self._stamp(now)),
            },
        )

    def reset_checkpoint(
        self,
        account_id: str | int,
        chunk: str,
        run_id: str,
        now: datetime | None = None,
    ) -> None:
        """Delete one chunk across hashes and atomically record its reset event.

        The caller holds the pipeline lease so a concurrent backfill cannot
        re-create checkpoints while the incident reset is being recorded.
        """
        if _chunk_month_end(chunk).strftime("%Y-%m") != chunk:
            raise ValueError("chunk must be a month in YYYY-MM format")
        buffer_message = (
            "checkpoint reset refused: load_checkpoints has a streaming buffer; "
            "wait for it to drain (rarely up to 90 minutes), then re-run the reset"
        )
        table = self._client.get_table(self._table_id("load_checkpoints"))
        if table.streaming_buffer is not None:
            raise RuntimeError(buffer_message)
        sql = f"""
BEGIN TRANSACTION;
DELETE FROM `{self._table_id('load_checkpoints')}`
WHERE account_id = @account_id
  AND chunk = @chunk;
INSERT INTO `{self._table_id('stages')}` (
  run_id,
  stage,
  status,
  account_id,
  detail,
  error,
  event_ts
)
VALUES (
  @run_id,
  'checkpoint_reset',
  'SUCCESS',
  @account_id,
  @detail,
  NULL,
  TIMESTAMP(@event_ts)
);
COMMIT TRANSACTION;
""".strip()
        try:
            self._query(
                sql, changes_tables=True,
                account_id=int(account_id), chunk=chunk, run_id=run_id,
                detail=json.dumps({"chunk": chunk}), event_ts=_iso(self._stamp(now)),
            )
        except BadRequest as exc:
            if "streaming buffer" in str(exc).lower():
                raise RuntimeError(buffer_message) from exc
            raise

    def assertion_result(
        self,
        run_id: str,
        assertion: str,
        severity: str,
        passed: bool,
        observed: Any,
        expected: Any,
        detail: str | None,
        now: datetime | None = None,
    ) -> None:
        self.assertion_results(run_id, [{
            "assertion": assertion, "severity": severity, "passed": passed,
            "observed": observed, "expected": expected, "detail": detail,
        }], now=now)

    def assertion_results(
        self,
        run_id: str,
        results: Sequence[dict[str, Any]],
        now: datetime | None = None,
    ) -> None:
        """Write a stage's assertion rows in one streaming insert.

        Each row keeps its own assertion, severity, result, observed,
        expected and detail. The event times step by one microsecond in the
        order given, so readers that sort by event time list the checks in
        manifest order, as when each row was its own insert. No rows, no call.
        """
        if not results:
            return
        base = self._stamp(now)
        self._insert_rows("assertion_results", [
            {
                "run_id": run_id,
                "assertion": item["assertion"],
                "severity": item["severity"],
                "passed": item["passed"],
                "observed": None if item["observed"] is None else str(item["observed"]),
                "expected": None if item["expected"] is None else str(item["expected"]),
                "detail": item["detail"],
                "event_ts": _iso(base + timedelta(microseconds=index)),
            }
            for index, item in enumerate(results)
        ])

    def lease_event(
        self,
        run_id: str,
        event: str,
        holder: str | None,
        mode: str | None,
        expires_at: datetime | str | None,
        generation: int | None,
        prior_run_id: str | None,
        now: datetime | None = None,
    ) -> None:
        self._insert(
            "lease_events",
            {
                "run_id": run_id,
                "event": event,
                "holder": holder,
                "mode": mode,
                "expires_at": _ts_field(expires_at),
                "generation": generation,
                "prior_run_id": prior_run_id,
                "event_ts": _iso(self._stamp(now)),
            },
        )

    def set_first_snapshot(
        self,
        account_id: str | int,
        first_snapshot_date: date | str,
        run_id: str,
        now: datetime | None = None,
    ) -> None:
        """Write-once first snapshot date for an account.

        The read-then-insert is serialized by the lease and resolved by
        the earliest-wins reader.
        """
        if self.first_snapshot_date(account_id) is not None:
            return
        self._insert(
            "first_snapshot",
            {
                "account_id": _int_id(account_id),
                "first_snapshot_date": _date_field(first_snapshot_date),
                "run_id": run_id,
                "set_at": _iso(self._stamp(now)),
            },
        )

    def unfinished_runs(self, lookback_days: int = 14) -> list[dict[str, Any]]:
        lookback_start = _utc(self._now_fn()).date() - timedelta(days=lookback_days)
        sql = (
            f"SELECT\n"
            f"  *\n"
            f"FROM (\n"
            f"  SELECT\n"
            f"    *,\n"
            f"    ROW_NUMBER() OVER (\n"
            f"      PARTITION BY run_id\n"
            f"      ORDER BY event_ts DESC,\n"
            f"        {_EVENT_TIEBREAK}\n"
            f"    ) AS rn\n"
            f"  FROM `{self._table_id('runs')}`\n"
            f"  WHERE DATE(event_ts) >= @lookback_start\n"
            f")\n"
            f"WHERE rn = 1\n"
            f"  AND status = 'RUNNING'"
        )
        return self._query(sql, lookback_start=lookback_start)

    def first_snapshot_date(self, account_id: str | int) -> date | None:
        """Return earliest-per-key marker with observe SUCCESS.

        A seed observation is the row whose
        observed_date equals this account's first valid snapshot date. An
        orphaned marker cannot bind a seed; a later insert can supply the first
        valid marker.

        The success row is looked up near the marker's own ``set_at`` (the run
        writes it right after the marker, inside one lease budget), never
        against a window that rolls with today's date, so a marker keeps its
        proof however old it gets. The run-level success row (no account id)
        proves it too: the run writes that row only after every account's
        observe succeeded, and the cohort SQL reads the proof the same way.
        """
        sql = (
            f"SELECT\n"
            f"  first_snapshot_date\n"
            f"FROM (\n"
            f"  SELECT\n"
            f"    f.first_snapshot_date,\n"
            f"    ROW_NUMBER() OVER (\n"
            f"      PARTITION BY f.account_id\n"
            f"      ORDER BY f.set_at ASC\n"
            f"    ) AS rn\n"
            f"  FROM `{self._table_id('first_snapshot')}` AS f\n"
            f"  INNER JOIN `{self._table_id('stages')}` AS s\n"
            f"    ON s.run_id = f.run_id\n"
            f"    AND (s.account_id IS NULL OR s.account_id = f.account_id)\n"
            f"    AND s.event_ts BETWEEN TIMESTAMP_SUB(f.set_at, INTERVAL 1 DAY)\n"
            f"      AND TIMESTAMP_ADD(f.set_at, INTERVAL 2 DAY)\n"
            f"  WHERE f.account_id = @account_id\n"
            f"    AND s.stage = 'observe'\n"
            f"    AND s.status = 'SUCCESS'\n"
            f")\n"
            f"WHERE rn = 1"
        )
        rows = self._query(sql, account_id=int(account_id))
        if not rows:
            return None
        return _as_date(rows[0].get("first_snapshot_date"))

    def _latest_checkpoints(
        self, account_id: str | int, timeout_seconds: float | None = None,
        *, chunks: Sequence[str], checkpoint_hash: str | None = None,
    ) -> list[dict[str, Any]]:
        """Latest checkpoint per key, read only for the chunks asked about and,
        when given, the one hash. The window ranks inside each key, so
        filtering keys first returns the same rows for them."""
        params: dict[str, Any] = {"account_id": int(account_id), "chunks": list(chunks)}
        hash_filter = ""
        if checkpoint_hash is not None:
            hash_filter = "    AND checkpoint_hash = @checkpoint_hash\n"
            params["checkpoint_hash"] = checkpoint_hash
        sql = (
            f"SELECT\n"
            f"  chunk,\n"
            f"  family,\n"
            f"  checkpoint_hash,\n"
            f"  completed_at\n"
            f"FROM (\n"
            f"  SELECT\n"
            f"    chunk,\n"
            f"    family,\n"
            f"    checkpoint_hash,\n"
            f"    completed_at,\n"
            f"    ROW_NUMBER() OVER (\n"
            f"      PARTITION BY account_id, chunk, family, checkpoint_hash\n"
            f"      ORDER BY completed_at DESC\n"
            f"    ) AS rn\n"
            f"  FROM `{self._table_id('load_checkpoints')}`\n"
            f"  WHERE account_id = @account_id\n"
            f"    AND chunk IN UNNEST(@chunks)\n"
            f"{hash_filter}"
            f")\n"
            f"WHERE rn = 1"
        )
        return self._query(sql, timeout_seconds=timeout_seconds, **params)

    def pending_chunks(
        self,
        account_id: str | int,
        wall_start: date,
        checkpoint_hash: str,
        configured_chunks: list[str],
        required_families: Sequence[str],
    ) -> list[str]:
        if not configured_chunks:
            return []
        required = set(required_families)
        open_chunks = [c for c in configured_chunks if not _behind_wall(c, wall_start)]
        if not open_chunks:
            return []
        rows = self._latest_checkpoints(
            account_id, chunks=open_chunks, checkpoint_hash=checkpoint_hash,
        )
        families_by_chunk: dict[str, set[str]] = {}
        for row in rows:
            if row.get("checkpoint_hash") != checkpoint_hash:
                continue
            chunk = str(row["chunk"])
            families_by_chunk.setdefault(chunk, set()).add(str(row["family"]))
        pending: list[str] = []
        for chunk in configured_chunks:
            if _behind_wall(chunk, wall_start):
                continue
            have = families_by_chunk.get(chunk, set())
            if required and required <= have:
                continue
            pending.append(chunk)
        return pending

    def frozen_chunks(
        self,
        account_id: str | int,
        wall_start: date,
        configured_chunks: list[str],
        timeout_seconds: float | None = None,
    ) -> list[str]:
        if not configured_chunks:
            return []
        walled = [c for c in configured_chunks if _behind_wall(c, wall_start)]
        if not walled:
            return []
        rows = self._latest_checkpoints(account_id, timeout_seconds, chunks=walled)
        checkpointed = {str(row["chunk"]) for row in rows}
        return [
            chunk
            for chunk in configured_chunks
            if _behind_wall(chunk, wall_start) and chunk in checkpointed
        ]


class LeaseLost(PreconditionFailed):
    """This run no longer owns the lease: it expired or another run took it."""


class Lease:
    """Compare-and-set lease object in the report bucket.

    A renewal extends the expiry by the mode's budget. Every check refuses
    once less than ``WRITE_MARGIN`` remains, so a write that starts after a
    passing check cannot outlive the lease. Object writes are throttled
    to one per ``MIN_WRITE_INTERVAL``; a renewal inside that interval only
    checks ownership, which keeps the lease under Cloud Storage's one write
    per second per object. One lock serialises every write, renewal, check,
    drain and release, so a load worker's renewal and the main thread's
    settlement never write with the same generation.
    """

    WRITE_MARGIN = timedelta(seconds=300)
    MIN_WRITE_INTERVAL = timedelta(seconds=5)
    DRAIN = timedelta(seconds=120)

    def __init__(self, storage_client: Any, bucket: str, object_name: str) -> None:
        self._storage_client = storage_client
        self._bucket = bucket
        self._object_name = object_name
        self._generation: int | None = None
        self._written_at: datetime | None = None
        self.holder: dict[str, Any] | None = None
        self.crashed_run: dict[str, Any] | None = None
        self.observed_generation: int | None = None
        self._lock = threading.RLock()

    @property
    def generation(self) -> int | None:
        return self._generation

    @property
    def object_name(self) -> str:
        return self._object_name

    def _blob(self) -> Any:
        return self._storage_client.bucket(self._bucket).blob(self._object_name)

    def _budget(self, mode: str) -> timedelta:
        try:
            return LEASE_BUDGET[mode]
        except KeyError as exc:
            raise ValueError(f"unknown lease mode: {mode}") from exc

    def _new_body(self, run_id: str, mode: str, now: datetime) -> dict[str, Any]:
        acquired = _utc(now)
        return {
            "run_id": run_id,
            "mode": mode,
            "acquired_at": _iso(acquired),
            "expires_at": _iso(acquired + self._budget(mode)),
            "holder": LEASE_HOLDER,
        }

    def _write_lease(
        self, body: dict[str, Any], *, if_generation_match: int,
        now: datetime | None = None,
    ) -> None:
        """Sole writer of the lease object; SIGTERM waits for it."""
        with self._lock, critical():
            blob = self._blob()
            blob.upload_from_string(
                json.dumps(body, sort_keys=True),
                content_type="application/json",
                if_generation_match=if_generation_match,
                **_gcs_stop_kwargs(),
            )
            self._generation = blob.generation
            self.holder = body
            self._written_at = _utc(now) if now is not None else None

    def _read_existing(self) -> tuple[Any, dict[str, Any]]:
        blob = self._blob()
        blob.reload(**_gcs_stop_kwargs())
        current = json.loads(blob.download_as_text(**_gcs_stop_kwargs()))
        return blob, current

    def acquire(self, run_id: str, mode: str, now: datetime) -> bool:
        self.crashed_run = None
        self.observed_generation = None
        body = self._new_body(run_id, mode, now)
        try:
            self._write_lease(body, if_generation_match=0, now=now)
            return True
        except PreconditionFailed:
            return self._acquire_contended(body, now)

    def _acquire_contended(self, body: dict[str, Any], now: datetime) -> bool:
        try:
            blob, current = self._read_existing()
        except NotFound:
            try:
                self._write_lease(body, if_generation_match=0, now=now)
                return True
            except PreconditionFailed:
                try:
                    blob, current = self._read_existing()
                except NotFound:
                    return False
        observed_gen = blob.generation
        expires_at = _parse_ts(current["expires_at"])
        if expires_at > _utc(now):
            self.holder = current
            self.observed_generation = observed_gen
            return False
        self.crashed_run = current
        try:
            self._write_lease(body, if_generation_match=observed_gen, now=now)
        except PreconditionFailed:
            self.crashed_run = None
            return False
        return True

    def _check_margin(self, now: datetime) -> None:
        expires_at = _parse_ts((self.holder or {})["expires_at"])
        if expires_at - _utc(now) < self.WRITE_MARGIN:
            raise LeaseLost(
                f"lease expires at {_iso(expires_at)}, inside the write margin; "
                "this run may no longer write"
            )

    def renew(self, now: datetime) -> None:
        """Extend the lease by the mode's budget, conditionally on ownership.

        Refused after SIGTERM: no worker extends a lease the run is settling.
        """
        with self._lock:
            check_stop()
            if self.holder is None or self._generation is None:
                raise RuntimeError("lease renew without acquire")
            self._check_margin(now)
            if (
                self._written_at is not None
                and _utc(now) - self._written_at < self.MIN_WRITE_INTERVAL
            ):
                self.verify(now)
                return
            body = dict(self.holder)
            body["expires_at"] = _iso(_utc(now) + self._budget(body["mode"]))
            try:
                self._write_lease(body, if_generation_match=self._generation, now=now)
            except PreconditionFailed as exc:
                raise LeaseLost(
                    "lease taken over by another run; this run may no longer write"
                ) from exc

    def verify(self, now: datetime) -> None:
        """Read-only ownership check: no object write."""
        with self._lock:
            if self.holder is None or self._generation is None:
                raise RuntimeError("lease verify without acquire")
            self._check_margin(now)
            blob = self._blob()
            try:
                blob.reload()
            except NotFound:
                raise LeaseLost(
                    "lease object is gone; this run may no longer write"
                ) from None
            if blob.generation != self._generation:
                raise LeaseLost(
                    "lease taken over by another run; this run may no longer write"
                )

    def drain(self, now: datetime, seconds: float | None = None) -> None:
        """Keep the lease ``seconds`` (default ``DRAIN``) instead of releasing it.

        The body keeps this run's id, so no other run starts while a job of
        this run may still finish or stop. On a generation mismatch
        the object is read once more and rewritten if it is still this run's.
        When a load worker holds the lock in a stuck call, the write goes
        ahead without it after ``LEASE_LOCK_WAIT_SECONDS``.
        """
        if not self._lock.acquire(timeout=LEASE_LOCK_WAIT_SECONDS):
            self._drain_unlocked(now, seconds)
            return
        try:
            if self.holder is None or self._generation is None:
                return
            body = self._drain_body(now, seconds)
            try:
                self._write_lease(body, if_generation_match=self._generation, now=now)
            except PreconditionFailed:
                blob, current = self._read_existing()
                if current.get("run_id") != body["run_id"]:
                    raise LeaseLost(
                        "lease taken over by another run; nothing to drain"
                    ) from None
                self._write_lease(body, if_generation_match=blob.generation, now=now)
        finally:
            self._lock.release()

    def _drain_body(self, now: datetime, seconds: float | None) -> dict[str, Any]:
        body = dict(self.holder or {})
        keep = self.DRAIN if seconds is None else timedelta(seconds=seconds)
        body["expires_at"] = _iso(_utc(now) + keep)
        return body

    def _drain_unlocked(self, now: datetime, seconds: float | None) -> None:
        """The drain write while a worker holds the lock: conditional on the
        generation read fresh from the object, and only over this run's own
        body. A failure is accepted quietly: a lease that was not drained
        keeps its full expiry, which is the safe side."""
        if self.holder is None:
            return
        body = self._drain_body(now, seconds)
        try:
            blob, current = self._read_existing()
            if current.get("run_id") != body.get("run_id"):
                return
            blob.upload_from_string(
                json.dumps(body, sort_keys=True),
                content_type="application/json",
                if_generation_match=blob.generation,
                **_gcs_stop_kwargs(),
            )
        except Exception:
            return
        self._generation = blob.generation
        self.holder = body

    def release(self) -> None:
        with self._lock, critical():
            if self._generation is None:
                return
            blob = self._blob()
            blob.delete(if_generation_match=self._generation)
            self._generation = None
            self.holder = None


def live_lease_holder(
    storage_client: Any, bucket: str, object_name: str, now: datetime,
) -> str | None:
    """Run id of an unexpired holder of a lease object; a read only.

    None when there is no lease object or its lease has expired. An unexpired
    lease that names no run (no run id, or one of white space only) is held by
    someone nobody can name, so it raises instead of reading as free or as a
    known holder; so does a body that cannot be read.
    """
    blob = storage_client.bucket(bucket).blob(object_name)
    try:
        current = json.loads(blob.download_as_text())
    except NotFound:
        return None
    if _parse_ts(current["expires_at"]) <= _utc(now):
        return None
    run_id = current.get("run_id")
    if not isinstance(run_id, str) or not run_id.strip():
        raise ValueError(f"lease {object_name}: an unexpired lease names no run")
    return run_id
