"""Stage list, run context, checkpoint hash, and stage runner.

STAGES_BY_MODE is the single ordered table every entry point resolves.
The shared stages cover extraction, loading, observation, the mart build
(scores, lag and cohorts in one manifest call), validation, publishing, and
reporting. Monthly backfill follows daily
observation; parity has its own CLI mode. Probe and report write no ledger events.
"""
from __future__ import annotations

import hashlib
import json
import logging
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any

from pmax_pack.ledger import LeaseLost
from pmax_pack.redact import redact
from pmax_pack.runner import (
    DEFAULT_MAXIMUM_BYTES_BILLED,
    JobAccounting,
    RunTerminated,
)
from pmax_pack.termination import (
    STATE,
    cancel_tracked,
    critical,
    drain_seconds,
    enter_settlement,
    must_drain,
)

log = logging.getLogger(__name__)

# The ordered stage list shared by every pipeline entry point.
STAGES_BY_MODE: dict[str, tuple[str, ...]] = {
    "run": (
        "extract",
        "load",
        "observe",
        "backfill",
        "build",
        "validate",
        "publish",
        "report",
    ),
    "backfill": (
        "backfill",
        "build",
        "validate",
        "publish",
        "report",
    ),
    "rebuild": (
        "build",
        "validate",
        "publish",
        "report",
    ),
    "parity": ("parity",),
    "probe": (),
    "report": (),
}

_NO_LEDGER_MODES = frozenset({"probe", "report"})


@dataclass
class RunContext:
    run_id: str
    mode: str
    as_of: date
    accounts_configured: list[str]
    accounts_resolved: list[str]
    image_digest: str
    credential_fingerprint: str
    checkpoint_hash: str
    window_start: date
    window_end: date
    timezone: str
    dry_run: bool
    accounting: JobAccounting | None = None
    timings: dict[str, Any] = field(default_factory=dict)
    # The stage run_stages entered last; None before the first stage.
    stage_reached: str | None = None


@dataclass(frozen=True)
class Stage:
    name: str
    fn: Callable[[RunContext], Any]


def stages_for_mode(mode: str) -> tuple[str, ...]:
    """Return the shared ordered stage-name tuple for a pipeline mode."""
    try:
        return STAGES_BY_MODE[mode]
    except KeyError as exc:
        raise ValueError(f"unknown mode: {mode}") from exc


def run_mode(
    mode: str,
    stage_registry: Mapping[str, Stage],
    ctx: RunContext,
    ledger: Any,
    lease: Any,
    *,
    acquire_lease: bool = True,
    now_fn: Callable[[], datetime] | None = None,
    has_pending_backfill: bool = False,
    monotonic_fn: Callable[[], float] | None = None,
    preflight: Stage | None = None,
    prepare: Callable[[RunContext], None] | None = None,
    on_failure: Callable[[BaseException], None] | None = None,
) -> str:
    """Resolve one mode through STAGES_BY_MODE and run the selected stages.

    An optional preflight runs under the same lease before the mode's stages.
    ``prepare`` and ``on_failure`` are passed through to ``run_stages``.
    Verification-dataset rebuilds pass a lease keyed by their destination, so
    they never touch the live lease object and two cannot run at once.
    """
    selected: list[Stage] = []
    for name in stages_for_mode(mode):
        try:
            selected.append(stage_registry[name])
        except KeyError as exc:
            raise ValueError(f"mode {mode}: stage {name} is not bound") from exc
    if preflight is not None:
        selected.insert(0, preflight)
    lease_mode = _lease_mode(mode)
    if mode in {"run", "backfill"} and has_pending_backfill:
        lease_mode = "first_run"
    return run_stages(
        selected,
        ctx,
        ledger,
        lease,
        now_fn=now_fn,
        lease_mode=lease_mode,
        acquire_lease=acquire_lease,
        monotonic_fn=monotonic_fn,
        prepare=prepare,
        on_failure=on_failure,
    )


def compute_checkpoint_hash(
    query_texts: Sequence[str],
    api_version: str,
) -> str:
    """Return sha256 of the family A, B, C texts and API version only.

    Computed once at run start and passed down on RunContext so the
    loader never reads query files. Material is json.dumps with sorted
    keys so a single string containing a newline cannot collide with
    two adjacent strings.
    """
    material = json.dumps(
        {
            "api_version": api_version,
            "query_texts": list(query_texts),
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def _default_now() -> datetime:
    return datetime.now(timezone.utc)


def _as_utc(value: datetime) -> datetime:
    """Treat a naive timestamp as UTC, as every ledger timestamp is."""
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _lease_mode(pipeline_mode: str) -> str:
    if pipeline_mode in {"run", "first_run", "rebuild", "parity"}:
        return pipeline_mode
    return "run"


def exit_kwargs(ctx: RunContext, now: datetime) -> dict[str, Any]:
    return {
        "run_id": ctx.run_id,
        "mode": ctx.mode,
        "as_of_date": ctx.as_of,
        "accounts_configured": ctx.accounts_configured,
        "accounts_resolved": ctx.accounts_resolved,
        "window_start": ctx.window_start,
        "window_end": ctx.window_end,
        "image_digest": ctx.image_digest,
        "credential_fingerprint": ctx.credential_fingerprint,
        "checkpoint_hash": ctx.checkpoint_hash,
        "now": now,
    }


def _emit_lease_event(
    ledger: Any,
    lease: Any,
    *,
    run_id: str,
    event: str,
    now: datetime,
    prior_run_id: str | None = None,
) -> None:
    holder = lease.holder or {}
    generation = lease.generation
    if generation is None:
        generation = getattr(lease, "observed_generation", None)
    ledger.lease_event(
        run_id=run_id,
        event=event,
        holder=holder.get("holder"),
        mode=holder.get("mode"),
        expires_at=holder.get("expires_at"),
        generation=generation,
        prior_run_id=prior_run_id,
        now=now,
    )


def run_stages(
    stages: Sequence[Stage],
    ctx: RunContext,
    ledger: Any,
    lease: Any,
    now_fn: Callable[[], datetime] | None = None,
    lease_mode: str | None = None,
    acquire_lease: bool = True,
    monotonic_fn: Callable[[], float] | None = None,
    prepare: Callable[[RunContext], None] | None = None,
    on_failure: Callable[[BaseException], None] | None = None,
) -> str:
    """Run an ordered stage list with guarded ledger and optional lease events.

    ``prepare`` runs after the lease is acquired and before ``run_started``,
    so work that queries (account resolution, window derivation, the backfill
    plan) never runs for a skipped execution. ``on_failure`` runs after
    the FAILED rows and before the lease is released, so a failure report is
    written while this run still owns the lease; its own errors are
    logged and never replace the original exception. It is skipped after
    SIGTERM, so the lease is settled inside the grace. Writing the exit row
    and settling the lease is the run's final settlement: from there on
    SIGTERM is ignored, so a run that wrote SUCCESS stays SUCCESS.

    now_fn is sampled fresh at every event write and every lease
    renewal. On a held lease: write only a SKIPPED exit event and a
    SKIPPED lease event and return SKIPPED. On exception:
    guarded FAILED stage and FAILED run exit naming the stage reached,
    best-effort lease release, re-raise. probe and report skip ledger
    and lease writes. run_started lives inside the guarded region so a
    ledger failure still releases the lease.
    """
    clock = now_fn or _default_now
    monotonic = monotonic_fn or time.monotonic
    if ctx.mode in _NO_LEDGER_MODES:
        for stage in stages:
            stage.fn(ctx)
        return "SUCCESS"

    ctx.timings["lease_started"] = monotonic()

    reached: str | None = None
    stage_started: float | None = None
    ctx.stage_reached = None

    def finish_detail(result: Any) -> str:
        """Merge timing and counters with returned or failure-specific detail."""
        detail: dict[str, Any] = {}
        if isinstance(result, str):
            try:
                result = json.loads(result)
            except (ValueError, TypeError):
                pass
        if isinstance(result, Mapping):
            detail.update(result)
        elif result is not None:
            detail["result"] = result
        seconds = (
            max(0.0, monotonic() - stage_started)
            if stage_started is not None else 0.0
        )
        ctx.timings.setdefault("stages", {})[reached] = seconds
        detail["duration_seconds"] = seconds
        if ctx.accounting is not None:
            detail.update(ctx.accounting.snapshot(reached))
        return json.dumps(detail)

    def finish_span() -> None:
        """Mark the stage-to-tail boundary exactly once, including failures."""
        if (
            "run_started" in ctx.timings
            and "stage_span_finished" not in ctx.timings
        ):
            ctx.timings["stage_span_finished"] = monotonic()
        if ctx.accounting is not None:
            ctx.accounting.set_stage("tail")

    try:
        if acquire_lease:
            # Inside the try: a SIGTERM right after the acquiring write still
            # reaches the release in ``finally``.
            try:
                acquired = lease.acquire(
                    ctx.run_id, lease_mode or _lease_mode(ctx.mode), clock()
                )
            except (Exception, RunTerminated) as exc:
                # No failure hook: whether this run holds the lease is unknown.
                _record_failure(ledger, ctx, None, exc, clock, None)
                raise
            if not acquired:
                ledger.run_exited(
                    status="SKIPPED",
                    stage_reached=None,
                    error="lease held",
                    report_uri=None,
                    **exit_kwargs(ctx, clock()),
                )
                _emit_lease_event(
                    ledger, lease, run_id=ctx.run_id, event="SKIPPED", now=clock()
                )
                return "SKIPPED"
        try:
            if acquire_lease:
                crashed = lease.crashed_run
                _emit_lease_event(
                    ledger,
                    lease,
                    run_id=ctx.run_id,
                    event="TAKEOVER" if crashed is not None else "ACQUIRED",
                    now=clock(),
                    prior_run_id=crashed.get("run_id") if crashed is not None else None,
                )
            if prepare is not None:
                prepare(ctx)
            ctx.timings["run_started"] = monotonic()
            ledger.run_started(**exit_kwargs(ctx, clock()))
        except (Exception, RunTerminated) as exc:
            _record_failure(ledger, ctx, None, exc, clock, on_failure)
            raise
        try:
            for stage in stages:
                reached = stage.name
                ctx.stage_reached = reached
                if ctx.accounting is not None:
                    ctx.accounting.set_stage(stage.name)
                stage_started = monotonic()
                if acquire_lease:
                    lease.renew(clock())
                    _emit_lease_event(
                        ledger,
                        lease,
                        run_id=ctx.run_id,
                        event="RENEWED",
                        now=clock(),
                    )
                ledger.stage_started(
                    ctx.run_id, stage.name, account_id=None, now=clock()
                )
                result = stage.fn(ctx)
                detail = finish_detail(result)
                ledger.stage_finished(
                    ctx.run_id,
                    stage.name,
                    "SUCCESS",
                    account_id=None,
                    detail=detail,
                    error=None,
                    now=clock(),
                )
            # This stage-level SUCCESS exit carries no report URI; the CLI
            # appends the linked exit event WITH the URI right after the
            # report publishes, and latest-per-key readers prefer that row.
            enter_settlement()
            finish_span()
            ledger.run_exited(
                status="SUCCESS",
                stage_reached=reached,
                error=None,
                report_uri=None,
                **exit_kwargs(ctx, clock()),
            )
            return "SUCCESS"
        except (Exception, RunTerminated) as exc:
            # SIGTERM waits until both FAILED rows are written.
            with critical():
                if reached is not None:
                    try:
                        ledger.stage_finished(
                            ctx.run_id,
                            reached,
                            "FAILED",
                            account_id=None,
                            detail=finish_detail(getattr(exc, "stage_detail", None)),
                            error=redact(str(exc)),
                            now=clock(),
                        )
                    except Exception as write_exc:
                        log.warning(
                            "failed to write FAILED stage event: %s",
                            redact(str(write_exc)),
                        )
                finish_span()
                _write_failed_exit(ledger, ctx, reached, exc, clock)
            _run_failure_hook(on_failure, exc)
            raise
    finally:
        enter_settlement()
        finish_span()
        if acquire_lease:
            settle_lease(ledger, lease, ctx.run_id, clock)


def settle_lease(
    ledger: Any, lease: Any, run_id: str, clock: Callable[[], datetime],
) -> None:
    """Release the lease, or keep it for a drain.

    The one settlement for every command that holds a lease. After SIGTERM
    every registered BigQuery job gets a best-effort cancel and the lease is
    always rewritten under this run's id, never deleted, for
    ``drain_seconds()``: 120 s when every open job got its cancel call, else
    the longest job timeout that may still run plus 60 s, so no other run
    starts while a job of this run can still change tables. Outside SIGTERM
    the lease drains the same way when a table-changing job or submission is
    not known to be over (a client timeout whose cancel may not have reached
    it, a submission whose answer was lost), and is released otherwise.
    """
    if lease.generation is None:
        return
    stopping = STATE.stopping
    if stopping:
        cancel_tracked()
    seconds = drain_seconds()
    drain = stopping or must_drain()
    holder = dict(lease.holder or {})
    generation = lease.generation
    try:
        if drain:
            lease.drain(clock(), seconds)
            event, holder = "RENEWED", dict(lease.holder or {})
            generation = lease.generation
        else:
            lease.release()
            event = "RELEASED"
    except Exception as exc:
        log.warning("lease settlement failed: %s", redact(str(exc)))
        return
    try:
        ledger.lease_event(
            run_id=run_id,
            event=event,
            holder=holder.get("holder"),
            mode=holder.get("mode"),
            expires_at=holder.get("expires_at"),
            generation=generation,
            prior_run_id=None,
            now=clock(),
        )
    except Exception as write_exc:
        log.warning(
            "failed to write %s lease event: %s", event, redact(str(write_exc)),
        )
    if drain:
        log.warning(
            "lease kept until %s: a BigQuery job of this run may still be "
            "running%s", holder.get("expires_at"),
            " (SIGTERM)" if stopping else "",
        )


def _write_failed_exit(
    ledger: Any,
    ctx: RunContext,
    reached: str | None,
    exc: BaseException,
    clock: Callable[[], datetime],
) -> None:
    try:
        ledger.run_exited(
            status="FAILED",
            stage_reached=reached,
            error=redact(str(exc)),
            report_uri=None,
            **exit_kwargs(ctx, clock()),
        )
    except Exception as write_exc:
        log.warning(
            "failed to write FAILED run exit: %s",
            redact(str(write_exc)),
        )


def _run_failure_hook(
    on_failure: Callable[[BaseException], None] | None, exc: BaseException,
) -> None:
    """Run the failure hook under the lease; never after SIGTERM or LeaseLost."""
    if (
        on_failure is None
        or STATE.stopping
        or isinstance(exc, (RunTerminated, LeaseLost))
    ):
        # A terminated run has seconds before SIGKILL, and a run that lost
        # its lease may not read or publish on its behalf.
        return
    try:
        on_failure(exc)
    except Exception as hook_exc:
        log.warning("failure hook failed: %s", redact(str(hook_exc)))


def _record_failure(
    ledger: Any,
    ctx: RunContext,
    reached: str | None,
    exc: BaseException,
    clock: Callable[[], datetime],
    on_failure: Callable[[BaseException], None] | None,
) -> None:
    """Write the FAILED run exit, then run the failure hook under the lease."""
    with critical():
        _write_failed_exit(ledger, ctx, reached, exc, clock)
    _run_failure_hook(on_failure, exc)


def close_unfinished_runs(
    ledger: Any,
    ctx: RunContext,
    lease: Any,
    now_fn: Callable[[], datetime] | None = None,
    *,
    sweep_stale: bool = True,
    other_lease_holders: Sequence[str] = (),
) -> list[str]:
    """Write the missing exit row for runs that ended without one.

    Called under the lease, and only for runs that cannot still be alive: the
    run whose expired lease this run just took over, and, when
    ``sweep_stale``, a run older than the longest lease budget that holds no
    lease (``other_lease_holders`` names the live holders of the other lease
    objects). A verification rebuild passes ``sweep_stale=False``: it owns
    only its own lease, so it closes only the run it took that lease from.
    Best effort: a failure here is logged and never fails this run.
    """
    from pmax_pack.ledger import LEASE_BUDGET

    clock = now_fn or _default_now
    crashed = (getattr(lease, "crashed_run", None) or {}).get("run_id")
    cutoff = _as_utc(clock()) - max(LEASE_BUDGET.values())
    holders = set(other_lease_holders)
    closed: list[str] = []
    try:
        for row in ledger.unfinished_runs():
            run_id = row.get("run_id")
            if not run_id or run_id == ctx.run_id:
                continue
            last = row.get("event_ts")
            if isinstance(last, str):
                last = datetime.fromisoformat(last)
            stale = (
                sweep_stale
                and isinstance(last, datetime)
                and _as_utc(last) < cutoff
                and run_id not in holders
            )
            if run_id != crashed and not stale:
                continue
            ledger.run_exited(
                run_id=run_id,
                mode=row.get("mode"),
                status="FAILED",
                as_of_date=row.get("as_of_date"),
                accounts_configured=row.get("accounts_configured") or [],
                accounts_resolved=row.get("accounts_resolved") or [],
                window_start=row.get("window_start"),
                window_end=row.get("window_end"),
                image_digest=row.get("image_digest"),
                credential_fingerprint=row.get("credential_fingerprint"),
                checkpoint_hash=row.get("checkpoint_hash"),
                stage_reached=None,
                error=f"ended without an exit row; closed by run {ctx.run_id}",
                report_uri=None,
                now=clock(),
            )
            closed.append(run_id)
    except Exception as exc:
        log.warning("closing unfinished runs failed: %s", redact(str(exc)))
    if closed:
        log.warning(
            "closed %d run(s) that ended without an exit row: %s",
            len(closed), ", ".join(closed),
        )
    return closed


def bind_extract_stage(
    *,
    fetcher: Any,
    staging: Any,
    loaded_at_fn: Callable[[], datetime],
    api_version: str = "v25",
    bq_client: Any | None = None,
    project: str | None = None,
    dataset: str | None = None,
    location: str = "EU",
    env: str = "prod",
    lease: Any | None = None,
    now_fn: Callable[[], datetime] | None = None,
    breakdowns: dict[str, Any] | None = None,
) -> Stage:
    """Extract stage: family E landed first, then every resolved account into staging.

    Family E is fetched and landed in bounded parts before families A to D
    open their first spool, so the two memory peaks do not add up. Its result
    goes into ``breakdowns["landed"]`` for the load stage's swap. With a
    lease, every part load first renews it.
    """

    def _fn(ctx: RunContext) -> dict[str, Any]:
        from pmax_pack.extract import (
            POOLED_FAMILIES,
            extract_accounts,
            land_breakdowns,
            memory_peak,
        )
        from pmax_pack.schema import BREAKDOWN_TABLES

        clock = now_fn or _default_now
        detail: dict[str, Any] = {}
        landed = None
        if BREAKDOWN_TABLES:
            if bq_client is None or project is None or dataset is None:
                raise ValueError("the breakdown reports need the BigQuery client and raw dataset")
            landed = land_breakdowns(
                fetcher=fetcher,
                client=bq_client,
                accounts=list(ctx.accounts_resolved),
                window_start=ctx.window_start,
                window_end=ctx.window_end,
                run_id=ctx.run_id,
                loaded_at=loaded_at_fn(),
                project=project,
                dataset=dataset,
                location=location,
                env=env,
                before_load=(lambda: lease.renew(clock())) if lease is not None else None,
                now_fn=clock,
                api_version=api_version,
            )
            if breakdowns is not None:
                breakdowns["landed"] = landed
            if landed is not None:
                detail["breakdowns"] = landed.stats
        extract_accounts(
            fetcher=fetcher,
            accounts=list(ctx.accounts_resolved),
            window_start=ctx.window_start,
            window_end=ctx.window_end,
            run_id=ctx.run_id,
            loaded_at=loaded_at_fn(),
            staging=staging,
            families=POOLED_FAMILIES,
            api_version=api_version,
        )
        spooled = sum(_file_size(rows) for rows in staging.values())
        detail["memory"] = memory_peak(
            max(spooled, landed.peak_spool_bytes if landed is not None else 0)
        )
        return detail

    return Stage("extract", _fn)


def _file_size(rows: Any) -> int:
    handle = getattr(rows, "file", None)
    try:
        return handle.seek(0, 2) if handle is not None else 0
    except (OSError, ValueError):
        return 0


def bind_load_stage(
    *,
    bq_client: Any,
    staging: Any,
    project: str,
    dataset: str,
    env: str = "prod",
    storage: str = "window",
    maximum_bytes_billed: int = DEFAULT_MAXIMUM_BYTES_BILLED,
    timeout_seconds: float = 300,
    now_fn: Callable[[], datetime] | None = None,
    location: str = "EU",
    lease: Any | None = None,
    rejected_rows: dict[str, int] | None = None,
    breakdowns: dict[str, Any] | None = None,
) -> Stage:
    """Sweep orphan landings, swap family E, flush all tables, check the night's coverage.

    With a lease, every raw replacement first renews it, so a run whose lease
    was taken over replaces nothing. The family E swap runs before
    flush_staged, so before the complete-day marker of family D is written and
    also when flush_staged has nothing else to load. A ``run`` then reads
    breakdown_coverage once and fails unless every breakdown table, resolved
    account and day of the window has exactly one coverage row of this run.
    """

    def _fn(ctx: RunContext) -> dict[str, Any]:
        from pmax_pack.extract import close_staging, memory_peak
        from pmax_pack.loader import (
            check_night_coverage,
            flush_staged,
            swap_family_e,
            sweep_landing_tables,
        )
        from pmax_pack.schema import BREAKDOWN_TABLES, RAW_TABLES

        clock = now_fn or _default_now
        rejected: dict[str, int] = {}
        renew = (lambda: lease.renew(clock())) if lease is not None else None
        try:
            sweep_landing_tables(
                bq_client, project=project, dataset=dataset, run_id=ctx.run_id,
            )
            swapped = swap_family_e(
                bq_client,
                (breakdowns or {}).get("landed"),
                project=project,
                dataset=dataset,
                run_id=ctx.run_id,
                as_of=ctx.as_of,
                storage=storage,
                env=env,
                before_swap=renew,
                now_fn=clock,
                timeout_seconds=timeout_seconds,
            )
            n = flush_staged(
                bq_client,
                staging,
                project=project,
                dataset=dataset,
                window_start=ctx.window_start,
                window_end=ctx.window_end,
                specs={k: v for k, v in RAW_TABLES.items() if k not in BREAKDOWN_TABLES},
                run_id=ctx.run_id,
                as_of=ctx.as_of,
                env=env,
                storage=storage,
                maximum_bytes_billed=maximum_bytes_billed,
                timeout_seconds=timeout_seconds,
                now_fn=clock,
                before_swap=renew,
                location=location,
                rejected=rejected,
            )
            detail: dict[str, Any] = {
                "load_path_jobs": n + swapped, "rejected_rows": rejected,
            }
            if ctx.mode == "run":
                detail |= check_night_coverage(
                    bq_client,
                    project=project,
                    dataset=dataset,
                    run_id=ctx.run_id,
                    tables=BREAKDOWN_TABLES,
                    accounts=ctx.accounts_resolved,
                    window_start=ctx.window_start,
                    window_end=ctx.window_end,
                    env=env,
                    maximum_bytes_billed=maximum_bytes_billed,
                )
            detail["memory"] = memory_peak()
            return detail
        finally:
            # Counts of tables that loaded before a later table failed stay
            # in the report.
            if rejected_rows is not None:
                for table, count in rejected.items():
                    rejected_rows[table] = rejected_rows.get(table, 0) + count
            if not STATE.stopping:
                close_staging(staging)
            # else: abandoned load workers may still read the borrowed spools;
            # the temporary files are unlinked already and go with the
            # process.

    return Stage("load", _fn)


def bind_observe_stage(
    *,
    bq_client: Any,
    ledger: Any,
    project: str,
    raw_dataset: str,
    ops_dataset: str,
    report_bucket: str,
    maximum_bytes_billed: int | None = None,
    observed_date_by_account: Mapping[str, date] | None = None,
    snapshot_date: date | None = None,
    observation_days: int | None = None,
    env: str = "prod",
    export_timeout_seconds: float | None = None,
) -> Stage:
    """Thin observe stage: one INSERT ... SELECT per resolved account.

    Default observed_date is ctx.as_of for every resolved account.
    ``observed_date_by_account`` overrides individual accounts. Real
    per-account timezone resolution from the entities_customer snapshot
    is the caller's obligation; this binder does not read it. The observation
    bound is measured from each account's local observed date and clamped
    to the fetched interval so missing unfetched days cannot become zeros.
    """

    def _fn(ctx: RunContext) -> dict[str, int]:
        from pmax_pack.observe import observe_accounts

        overrides = observed_date_by_account or {}
        observed_dates = {
            str(account): overrides.get(str(account), ctx.as_of)
            for account in ctx.accounts_resolved
        }
        accounts_by_day: dict[date, list[str]] = {}
        for account, observed_date in observed_dates.items():
            accounts_by_day.setdefault(observed_date, []).append(account)
        detail = {"observe_jobs": 0, "export_warnings": 0}
        for observed_date, accounts in accounts_by_day.items():
            observation_start = (
                max(observed_date - timedelta(days=observation_days), ctx.window_start)
                if observation_days is not None else ctx.window_start
            )
            result = observe_accounts(
                bq_client=bq_client,
                ledger=ledger,
                project=project,
                raw_dataset=raw_dataset,
                ops_dataset=ops_dataset,
                report_bucket=report_bucket,
                accounts=accounts,
                run_id=ctx.run_id,
                observed_dates=observed_dates,
                window_start=observation_start,
                window_end=ctx.window_end,
                snapshot_date=(
                    snapshot_date if snapshot_date is not None else ctx.as_of
                ),
                dry_run=ctx.dry_run,
                maximum_bytes_billed=maximum_bytes_billed,
                export_timeout_seconds=export_timeout_seconds,
                env=env,
            )
            for key in detail:
                detail[key] += result[key]
        return detail

    return Stage("observe", _fn)


def bind_backfill_stage(
    *,
    config: Any,
    ledger: Any,
    fetcher: Any,
    bq_client: Any,
    loaded_at_fn: Callable[[], datetime],
    lease: Any,
    plan_accounts: list[str] | None = None,
    plan: Any | None = None,
    now_fn: Callable[[], datetime] | None = None,
    rejected_rows: dict[str, int] | None = None,
) -> Stage:
    """Thin backfill stage: pending monthly chunks, then checkpoints."""

    def _fn(ctx: RunContext) -> dict[str, Any]:
        from pmax_pack.extract import backfill_plan, run_backfill

        selected_plan_accounts = (
            list(plan_accounts)
            if plan_accounts is not None
            else list(ctx.accounts_resolved)
        )
        selected_plan = plan or backfill_plan(
            config, ctx.as_of, ledger, accounts=selected_plan_accounts,
            checkpoint_hash=ctx.checkpoint_hash,
        )
        pending_before = len(selected_plan.pending)
        rejected: dict[str, int] = {}
        try:
            n = run_backfill(
                config=config,
                run_date=ctx.as_of,
                ledger=ledger,
                fetcher=fetcher,
                bq_client=bq_client,
                accounts=list(ctx.accounts_resolved),
                plan_accounts=plan_accounts,
                run_id=ctx.run_id,
                loaded_at=loaded_at_fn(),
                checkpoint_hash=ctx.checkpoint_hash,
                plan=selected_plan,
                lease=lease,
                now_fn=now_fn,
                include_entities=ctx.mode == "backfill",
                rejected=rejected,
            )
        finally:
            # Chunks that loaded before a later one failed keep their counts.
            if rejected_rows is not None:
                for table, count in rejected.items():
                    rejected_rows[table] = rejected_rows.get(table, 0) + count
        after = backfill_plan(
            config, ctx.as_of, ledger, accounts=selected_plan_accounts,
            checkpoint_hash=ctx.checkpoint_hash,
        )
        return {
            "load_path_jobs": n,
            "plan_accounts": selected_plan_accounts,
            "pending_before": pending_before,
            "pending_after": len(after.pending),
            "rejected_rows": rejected,
        }

    return Stage("backfill", _fn)
