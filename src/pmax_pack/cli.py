"""pmax-pack command line entry point.

Redaction is installed before parsing. Operational modes share one pipeline
entry point; parity retains its dedicated 0/1 comparison semantics and probe
remains a credential-only read.
"""
from __future__ import annotations

# Capture entry before importing the runtime and its client libraries.
from time import monotonic

_PROCESS_STARTED = monotonic()

import argparse
import json
import logging
import os
import re
import signal
import sys
import threading
import traceback
from collections.abc import Callable, Iterator
from concurrent.futures import Executor
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from pmax_pack.labels import tagged_run_id
from pmax_pack.redact import install_redaction, redact
from pmax_pack.runner import RunTerminated, execution_pool
from pmax_pack.termination import STATE as TERMINATION, on_sigterm

_MANIFEST_PATH = Path(__file__).resolve().parent / "manifest.yaml"


@dataclass
class _ExecutionState:
    """Mutable results shared by validate and report stage closures."""

    assertion_failure: Any = None
    report: Any = None
    report_source: Any = None
    report_uri: str | None = None
    executed_sql_files: set[str] = field(default_factory=set)
    window: _WindowContract | None = None
    executor: Executor | None = None
    serial: bool = False
    retention_config: Any = None
    process_started: float = field(default_factory=lambda: _PROCESS_STARTED)
    pre_lease_started: float | None = None
    rebuild_window_start: date | None = None
    # Rows the load stage rejected, by table; None when no load ran.
    rejected_rows: dict[str, int] | None = None
    # Runs this run closed for ending without an exit row; None when the
    # closing did not run (dry run).
    closed_runs: list[str] | None = None


@dataclass(frozen=True)
class _WindowContract:
    """Reporting re-pull and the separately bounded observation readings."""

    window_start: date
    window_days: int
    window_source: str
    window_reason: str | None = None
    observation_days: int = 0
    observation_source: str = "config_fallback"
    # (consequence, action) pairs for ENABLED actions only; the report
    # groups the pairs by consequence into one warning each.
    forfeited_actions: tuple[tuple[str, str], ...] = ()
    # Hidden or removed actions whose window also exceeds the margin: counted
    # in one summary line, never warned one by one.
    inactive_forfeited: int = 0


# The widest worker pool is 24 (runner.DEFAULT_MAX_WORKERS); the requests
# adapter keeps 10 connections by default and would reopen the rest.
BIGQUERY_HTTP_POOL_SIZE = 32


def _widen_http_pool(bq_client: Any) -> None:
    """Give the BigQuery client as many kept connections as there are workers.

    Google's documented way for more than 10 threads on one client: mount a
    larger requests adapter on the client's session and on the session that
    refreshes its token. A client without those sessions is left as it is.
    """
    from requests.adapters import HTTPAdapter

    adapter = HTTPAdapter(
        pool_connections=BIGQUERY_HTTP_POOL_SIZE,
        pool_maxsize=BIGQUERY_HTTP_POOL_SIZE,
    )
    session = getattr(bq_client, "_http", None)
    for target in (
        session,
        getattr(getattr(session, "_auth_request", None), "session", None),
    ):
        if callable(getattr(target, "mount", None)):
            target.mount("https://", adapter)


def _verify_lease_name(marts_dataset: str) -> str:
    """The lease object of a rebuild into verification datasets."""
    return "lease-" + marts_dataset + ".json"


def _utc_now() -> datetime:
    """Return a fresh UTC clock reading for all runtime stage binders."""
    return datetime.now(timezone.utc)


def _account_argument(value: str) -> str:
    """Validate the explicit account scope before loading runtime clients."""
    if not re.fullmatch(r"[0-9]{10}", value):
        raise argparse.ArgumentTypeError("account must be a 10-digit customer id")
    return value


def _chunk_argument(value: str) -> str:
    """Accept only canonical monthly chunk names."""
    if not re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", value):
        raise argparse.ArgumentTypeError("chunk must be a month in YYYY-MM format")
    try:
        date.fromisoformat(value + "-01")
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            "chunk must be a month in YYYY-MM format"
        ) from exc
    return value


def _transform_window_start(config: Any, as_of: date, override: date | None) -> date:
    """Use the nightly reporting window, or one wall-bounded history rebuild."""
    from pmax_pack.extract import wall_start

    if override is None:
        return as_of - timedelta(days=config.reporting_window_days)
    if override > as_of:
        raise ValueError("rebuild: --window-start must be on or before --as-of")
    nightly_start = as_of - timedelta(days=config.reporting_window_days)
    if override > nightly_start:
        # Publish replaces the whole reporting window, so a narrower
        # rebuild would republish days it never rebuilt.
        raise ValueError(
            "rebuild: --window-start must be on or before "
            f"{nightly_start.isoformat()} (--as-of minus reporting_window_days); "
            "the publish stage replaces the whole reporting window"
        )
    return max(override, wall_start(as_of))


def history_window_start(as_of: date, start: date, reporting_window_days: int) -> date:
    """The --window-start of an incremental deployment's history rebuild.

    The configured start bounds what is fetched, not what is rebuilt: a start
    later than the nightly floor (--as-of minus reporting_window_days) would
    rebuild fewer days than publish replaces, which the rebuild refuses. So
    the rebuild starts at the earlier of the two, and no earlier than the
    wall. Phase 00 checks it and phase 70 passes it.
    """
    from pmax_pack.extract import wall_start

    if start > as_of:
        raise ValueError(
            f"incremental start_date {start.isoformat()} is after the run day {as_of.isoformat()}"
        )
    nightly_start = as_of - timedelta(days=reporting_window_days)
    history = max(min(start, nightly_start), wall_start(as_of))
    if history > nightly_start:
        raise ValueError(
            f"the history rebuild of {as_of.isoformat()} cannot start by {nightly_start.isoformat()} "
            f"(--as-of minus reporting_window_days): the wall starts at {wall_start(as_of).isoformat()}"
        )
    return history


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pmax-pack",
        description="Performance Max data engine (gaarf to BigQuery marts).",
    )
    sub = parser.add_subparsers(dest="command")

    p_run = sub.add_parser("run", help="run the daily extraction and marts pipeline")

    backfill_help = (
        "select one allowlisted account's pending chunks; every resolved "
        "account is still extracted, union-written, and checkpointed"
    )
    p_backfill = sub.add_parser(
        "backfill",
        help=backfill_help,
        description=backfill_help,
    )
    p_backfill.add_argument(
        "--account",
        required=True,
        help="10-digit customer id that scopes the chunk plan",
    )

    p_rebuild = sub.add_parser("rebuild", help="rebuild marts as of a date")
    p_rebuild.add_argument(
        "--as-of", required=True, help="ISO date to rebuild as of"
    )
    p_rebuild.add_argument(
        "--target-dataset", required=True, help="destination dataset"
    )
    p_rebuild.add_argument(
        "--window-start", type=date.fromisoformat,
        help="derive history from this ISO date, clamped to the 37-month wall",
    )
    p_rebuild.add_argument(
        "--dry-run",
        action="store_true",
        help="plan the rebuild without writing",
    )
    p_rebuild.add_argument(
        "--allow-older-as-of", action="store_true",
        help="allow replacing a newer reporting generation with this older as-of date",
    )

    for operational_parser in (p_run, p_backfill, p_rebuild):
        operational_parser.add_argument(
            "--serial", action="store_true",
            help="execute transform jobs, assertions, and report collectors one at a time",
        )

    p_checkpoint = sub.add_parser("checkpoint", help="manage history checkpoints")
    checkpoint_sub = p_checkpoint.add_subparsers(
        dest="checkpoint_command", required=True,
    )
    p_reset = checkpoint_sub.add_parser("reset", help="reset one account and month")
    p_reset.add_argument("--account", required=True, type=_account_argument)
    p_reset.add_argument("--chunk", required=True, type=_chunk_argument)

    p_retention = sub.add_parser(
        "retention", help="inspect retention; operator apply through the deploy ladder",
    )
    retention_action = p_retention.add_mutually_exclusive_group()
    retention_action.add_argument("--apply", action="store_true")
    retention_action.add_argument("--rollback", type=Path, metavar="RECORD")
    p_retention.add_argument(
        "--confirmed", default=os.environ.get("PMAX_RETENTION_CONFIRMED"),
        help="exact expiration day count, or never in incremental mode",
    )
    p_retention.add_argument(
        "--record", type=Path,
        help="durable per-digest JSON record; a live preview given one also makes the apply's operator, idle, "
             "lease and inventory checks",
    )
    p_retention.add_argument("--digest", default=os.environ.get("PMAX_IMAGE_DIGEST"))
    p_retention.add_argument(
        "--phase-88-record", help="phase-88 rehearsal record file (phase 89 and the twin)",
    )
    p_retention.add_argument(
        "--phase-88-record-sha256",
        help="the sha256 phase 88 of the launch printed for its record (phase 89)",
    )
    p_retention.add_argument(
        "--review-record", help="phase-85 signed review validation record file (phase 89)",
    )
    p_retention.add_argument(
        "--review-record-sha256",
        help="the sha256 the launch kept after phase 85 wrote that record; other bytes refuse (phase 89)",
    )
    p_retention.add_argument(
        "--shown-changes-sha256",
        help="the sha256 the preview printed for its change list; another list refuses (phase 89)",
    )
    p_retention.add_argument(
        "--launch-day", help="the UTC day the launch started; on another day the apply refuses (phase 89)",
    )
    p_retention.add_argument(
        "--anchor-rehearsal-required", choices=("0", "1"),
        help="the ladder's answer: does a previous image need an anchor rehearsal",
    )
    p_retention.add_argument(
        "--run-day", help="the launch's run day (phase 89 and an upgrade's twin proof)",
    )
    p_retention.add_argument(
        "--population-run-id", help="the population run phase 75 of the launch checked (an upgrade)",
    )
    p_retention.add_argument(
        "--population-t", help="the T phase 75 of the launch read after that run (an upgrade)",
    )
    p_retention.add_argument(
        "--clearing-migration-record",
        help="phase-68 clearing only: the reviewed migration record file of this digest",
    )
    p_retention.add_argument("--target-dataset", help="configured marts_verify twin only")

    p_parity = sub.add_parser("parity", help="run live parity")
    p_parity.add_argument(
        "--source",
        choices=("live",),
        help="parity source; fixture parity runs from tests/",
    )
    p_parity.add_argument("--account", help="10-digit customer id")
    p_parity.add_argument("--date", help="ISO date")

    p_report = sub.add_parser("report", help="write or fetch a validation report")
    p_report.add_argument("--run-id", required=True, help="run identifier")

    p_probe = sub.add_parser("probe", help="probe a credential against an account")
    p_probe.add_argument(
        "--credential-file",
        help="path to a Google Ads YAML credential file",
    )
    p_probe.add_argument("--account", help="10-digit customer id")

    return parser


def run_pipeline_mode(args: argparse.Namespace) -> int:
    """Build and run an operational mode through the shared stage table."""
    return _run_environment_pipeline(args)


def _pipeline(args: argparse.Namespace) -> int:
    return run_pipeline_mode(args)


def _as_row(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return dict(value)
    if hasattr(value, "keys"):
        return {key: value[key] for key in value.keys()}
    return dict(value)


def _run_day(args: argparse.Namespace) -> date:
    raw = getattr(args, "as_of", None) or os.environ.get("PMAX_AS_OF")
    if raw:
        return date.fromisoformat(raw)
    return datetime.now(timezone.utc).date()


def _run_id(args: argparse.Namespace, run_day: date) -> str:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S%f")
    return tagged_run_id(f"{args.command}-{run_day.isoformat()}-{stamp}")


def _bootstrap_report_bucket(config_source: str) -> str | None:
    if not config_source.startswith("gs://"):
        return None
    bucket, separator, object_name = config_source[5:].partition("/")
    if not separator or not bucket or not object_name:
        return None
    return bucket


def _write_bootstrap_failure_report(
    *,
    run_id: str,
    mode: str,
    as_of: date,
    dry_run: bool,
    error: str,
) -> str | None:
    """Best-effort report and structured exit before config is available."""
    from pmax_pack.report import ReportInput, build_report

    handled_error = redact(error)
    source = ReportInput(
        run_id=run_id,
        mode=mode,
        deployment="bootstrap",
        as_of=as_of,
        configured_accounts=[],
        resolved_accounts=[],
        image_digest=os.environ.get("PMAX_IMAGE_DIGEST", "unknown"),
        credential_fingerprint="unavailable",
        query_hash="unavailable",
        api_version="unavailable",
        reference_commit="unavailable",
        sql_files_resolved=0,
        dry_run=dry_run,
        handled_error=handled_error,
        budget=_budget_snapshot(_ExecutionState(), object(), snapshot_complete=True),
    )
    report = build_report(source)
    report_uri: str | None = None
    bucket_name = os.environ.get("PMAX_REPORT_BUCKET") or _bootstrap_report_bucket(
        os.environ.get("PMAX_CONFIG", "config.yaml")
    )
    if bucket_name is not None:
        try:
            from google.cloud import storage

            storage.Client().bucket(bucket_name).blob(
                report.object_name
            ).upload_from_string(report.markdown, content_type="text/markdown")
            report_uri = f"gs://{bucket_name}/{report.object_name}"
        except Exception as exc:
            logging.getLogger("pmax_pack.cli").error(
                redact(f"bootstrap report upload failed: {exc}")
            )
    logging.getLogger("pmax_pack.cli").error(
        json.dumps(
            {
                "event": "EXITED",
                "status": "FAILED",
                "run_id": run_id,
                "mode": mode,
                "as_of_date": as_of.isoformat(),
                "error": handled_error,
                "report_uri": report_uri,
            },
            sort_keys=True,
        )
    )
    return report_uri


def _submanifest(manifest: Any, names: set[str]) -> Any:
    """Keep one execution stage and discard dependencies built earlier."""
    from pmax_pack.runner import Manifest

    steps = tuple(
        replace(
            step,
            depends_on=tuple(name for name in step.depends_on if name in names),
        )
        for step in manifest.steps
        if step.name in names
    )
    return Manifest(
        version=manifest.version,
        steps=steps,
        path=manifest.path,
        sql_root=manifest.sql_root,
    )


def _manifest_stages(manifest: Any) -> dict[str, Any]:
    """Route each step by kind and target dataset.

    Every mart step runs in one ``build`` stage, one manifest call, so the
    score, lag and cohort chains overlap as the DAG allows. Ledger rows
    written before v2.2.0 name those three stages instead.
    """
    stages: dict[str, set[str]] = {
        name: set() for name in ("build", "validate", "publish")
    }
    for step in manifest.steps:
        if step.kind == "assertion":
            stage = "validate"
        elif step.target_dataset == "reporting":
            stage = "publish"
        else:
            stage = "build"
        stages[stage].add(step.name)
    return {
        stage: _submanifest(manifest, names) for stage, names in stages.items()
    }


def _query_rows(
    client: Any,
    sql: str,
    params: dict[str, Any],
    *,
    run_id: str,
    config: Any,
) -> list[dict[str, Any]]:
    from pmax_pack.ledger import DEFAULT_MAXIMUM_BYTES_BILLED
    from pmax_pack.runner import run_query

    result = run_query(
        client,
        sql,
        params,
        DEFAULT_MAXIMUM_BYTES_BILLED,
        False,
        _read_timeout(),
        {"app": "pmax", "env": config.env, "run_id": run_id},
    )
    return [_as_row(row) for row in result.rows]


# Report collectors and window reads are small SELECTs; a short bound keeps a
# failure report from holding the lease for the 30-minute query default.
READ_QUERY_TIMEOUT_SECONDS = 300
# The lease expiry while a report collects under it; None outside.
_READ_DEADLINE: dict[str, datetime | None] = {"lease_expires_at": None}


def _read_timeout() -> float:
    """The read bound; under a lease never past its expiry, and none after."""
    from pmax_pack.ledger import LeaseLost

    timeout = float(READ_QUERY_TIMEOUT_SECONDS)
    expires_at = _READ_DEADLINE["lease_expires_at"]
    if expires_at is not None:
        # The clock the lease was written with.
        remaining = (expires_at - _utc_now()).total_seconds()
        if remaining <= 0:
            raise LeaseLost("lease expired; report read refused")
        timeout = min(timeout, remaining)
    return timeout


class _OlderAsOfRefused(ValueError):
    def __init__(self, decision: dict[str, Any]) -> None:
        self.stage_detail = json.dumps({"older_as_of": decision})
        super().__init__(
            f"rebuild as-of {decision['requested_as_of']} is older than the "
            f"published generation {decision['published_as_of']}; "
            "intentional reporting-date rollback requires operator review; stop and report"
        )


class _ReportingPublishFailed(RuntimeError):
    def __init__(self, error: Exception, decision: dict[str, Any]) -> None:
        self.stage_detail = json.dumps({"older_as_of": decision})
        super().__init__(redact(str(error)))


def _reporting_publish_preflight(
    client: Any, config: Any, ctx: Any, *, allow_older_as_of: bool,
) -> dict[str, Any]:
    from google.api_core.exceptions import NotFound

    decision = {
        "decision": "not_applicable",
        "requested_as_of": ctx.as_of.isoformat(),
        "published_as_of": None,
        "allow_older_as_of": allow_older_as_of,
    }
    if ctx.mode != "rebuild":
        return decision
    if ctx.dry_run:
        decision["decision"] = "not evaluated (dry run)"
        return decision
    try:
        rows = _query_rows(
            client,
            f"""
SELECT MAX(as_of) AS published_as_of
FROM `{config.deployment.project}.{config.datasets.reporting}.campaign_truth`
-- Nominal full-domain date bound: the reporting table is already window-bounded.
WHERE date BETWEEN DATE '0001-01-01' AND DATE '9999-12-31'
""".strip(),
            {}, run_id=ctx.run_id, config=config,
        )
    except NotFound:
        return decision
    except Exception as exc:
        decision["decision"] = "guard read failed"
        decision["error"] = redact(str(exc))
        raise _ReportingPublishFailed(exc, decision) from exc
    published_as_of = rows[0].get("published_as_of") if rows else None
    if published_as_of is not None:
        decision["published_as_of"] = published_as_of.isoformat()
        if ctx.as_of < published_as_of:
            decision["decision"] = "allowed_by_override" if allow_older_as_of else "refused"
            if not allow_older_as_of:
                raise _OlderAsOfRefused(decision)
    return decision


def _observed_dates(
    client: Any,
    *,
    config: Any,
    project: str,
    raw_dataset: str,
    ctx: Any,
    timezone_override: str | None,
    observed_at: datetime,
) -> dict[str, date]:
    """Resolve the account-local calendar date from today's customer snapshot."""
    if timezone_override:
        day = observed_at.astimezone(ZoneInfo(timezone_override)).date()
        return {str(account): day for account in ctx.accounts_resolved}
    rows = _query_rows(
        client,
        f"""
SELECT
  account_id,
  ANY_VALUE(time_zone) AS time_zone
FROM `{project}.{raw_dataset}.entities_customer`
WHERE snapshot_date = @as_of
  AND run_id = @run_id
GROUP BY account_id
""".strip(),
        {"as_of": ctx.as_of, "run_id": ctx.run_id},
        run_id=ctx.run_id,
        config=config,
    )
    zones = {
        str(row["account_id"]): str(row.get("time_zone") or "").strip()
        for row in rows
    }
    missing_or_blank = sorted(
        str(account)
        for account in ctx.accounts_resolved
        if not zones.get(str(account))
    )
    if missing_or_blank:
        raise RuntimeError(
            "entities_customer snapshot missing account timezone for: "
            + ", ".join(missing_or_blank)
        )
    return {
        str(account): observed_at.astimezone(
            ZoneInfo(zones[str(account)])
        ).date()
        for account in ctx.accounts_resolved
    }


def _window_contract(
    client: Any,
    *,
    config: Any,
    project: str,
    raw_dataset: str,
    ops_dataset: str,
    accounts: list[str],
    as_of: date,
    cohort_days: list[int],
    restatement_margin_days: int,
    run_id: str,
) -> _WindowContract:
    """Reuse complete family D for observation depth, keeping the re-pull fixed."""
    fallback_days = max(cohort_days) + 1 + restatement_margin_days
    rows: list[dict[str, Any]] = []
    fallback_reason: str | None = None
    reporting_days = int(config.reporting_window_days)
    if accounts:
        account_ids = ", ".join(str(int(account)) for account in accounts)
        try:
            rows = _query_rows(
                client,
                f"""
WITH stage_states AS (
  SELECT
    run_id,
    status
  FROM `{project}.{ops_dataset}.stages`
  WHERE stage = 'load'
    AND account_id IS NULL
    AND event_ts >= TIMESTAMP(DATE_SUB(@as_of, INTERVAL 37 MONTH))
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY run_id
    ORDER BY event_ts DESC
  ) = 1
),
successful_loads AS (
  SELECT run_id
  FROM stage_states
  WHERE status = 'SUCCESS'
),
latest_snapshots AS (
  SELECT
    c.account_id,
    c.snapshot_date,
    c.run_id
  FROM `{project}.{raw_dataset}.entities_customer` AS c
  INNER JOIN successful_loads AS s USING (run_id)
  WHERE c.snapshot_date BETWEEN DATE_SUB(@as_of, INTERVAL 37 MONTH) AND @as_of
    AND c.account_id IN ({account_ids})
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY c.account_id
    ORDER BY c.snapshot_date DESC, c.run_id DESC
  ) = 1
),
snapshot_actions AS (
  SELECT
    s.account_id,
    a.conversion_action_id,
    a.conversion_action_name AS name,
    a.click_through_lookback_window_days AS window_days,
    a.status
  FROM latest_snapshots AS s
  INNER JOIN `{project}.{raw_dataset}.entities_conversion_action` AS a
    ON a.account_id = s.account_id
    AND a.snapshot_date = s.snapshot_date
    AND a.run_id = s.run_id
  WHERE a.click_through_lookback_window_days IS NOT NULL
    AND a.snapshot_date BETWEEN DATE_SUB(@as_of, INTERVAL 37 MONTH) AND @as_of
),
-- The depth counts actions that are ENABLED now, or were ENABLED or
-- converting inside the reporting window, so retiring an action never cuts
-- the readings still due for earlier click days. An action that qualified
-- earlier also keeps the longest window it had on the complete snapshots
-- of the window, even when the latest snapshot no longer lists it or
-- lists it with a shorter window. Completeness decides which window is
-- trusted, never whether an ENABLED row dated inside the window qualifies
-- its action.
window_snapshots AS (
  -- Complete snapshots of the reporting window: the customer row is written
  -- last, and the load that wrote it succeeded. They are the snapshots dated
  -- inside the window and, for each account, the latest one on or before its
  -- first day, which is the snapshot in force when the window opens.
  SELECT
    c.account_id,
    c.snapshot_date,
    c.run_id
  FROM `{project}.{raw_dataset}.entities_customer` AS c
  INNER JOIN successful_loads AS s USING (run_id)
  WHERE c.snapshot_date BETWEEN DATE_SUB(@as_of, INTERVAL {reporting_days} DAY) AND @as_of
    AND c.account_id IN ({account_ids})
  UNION DISTINCT
  SELECT account_id, snapshot_date, run_id
  FROM (
    SELECT
      c.account_id,
      c.snapshot_date,
      c.run_id
    FROM `{project}.{raw_dataset}.entities_customer` AS c
    INNER JOIN successful_loads AS s USING (run_id)
    WHERE c.snapshot_date BETWEEN DATE_SUB(@as_of, INTERVAL 37 MONTH)
        AND DATE_SUB(@as_of, INTERVAL {reporting_days} DAY)
      AND c.account_id IN ({account_ids})
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY c.account_id
      ORDER BY c.snapshot_date DESC, c.run_id DESC
    ) = 1
  )
),
-- ENABLED on any snapshot dated inside the reporting window, complete or
-- not, or on a complete snapshot of the window (the one in force when the
-- window opens included), with or without a window on that row: an ENABLED
-- row says the action was live, and its windows come from complete snapshots.
enabled_in_window AS (
  SELECT DISTINCT account_id, conversion_action_id
  FROM `{project}.{raw_dataset}.entities_conversion_action`
  WHERE snapshot_date BETWEEN DATE_SUB(@as_of, INTERVAL {reporting_days} DAY) AND @as_of
    AND account_id IN ({account_ids})
    AND status = 'ENABLED'
  UNION DISTINCT
  SELECT a.account_id, a.conversion_action_id
  FROM window_snapshots AS s
  INNER JOIN `{project}.{raw_dataset}.entities_conversion_action` AS a
    ON a.account_id = s.account_id
    AND a.snapshot_date = s.snapshot_date
    AND a.run_id = s.run_id
  WHERE a.status = 'ENABLED'
    AND a.snapshot_date BETWEEN DATE_SUB(@as_of, INTERVAL 37 MONTH) AND @as_of
),
window_actions AS (
  SELECT
    s.account_id,
    a.conversion_action_id,
    a.click_through_lookback_window_days AS window_days
  FROM window_snapshots AS s
  INNER JOIN `{project}.{raw_dataset}.entities_conversion_action` AS a
    ON a.account_id = s.account_id
    AND a.snapshot_date = s.snapshot_date
    AND a.run_id = s.run_id
  WHERE a.click_through_lookback_window_days IS NOT NULL
    AND a.snapshot_date BETWEEN DATE_SUB(@as_of, INTERVAL 37 MONTH) AND @as_of
),
pre_window_actions AS (
  -- Each action's own latest row on a complete snapshot dated on or before
  -- the first day of the reporting window, even when the account's latest
  -- complete snapshot before the window does not list the action. In the
  -- cohort tables the row in force on a click day is the latest snapshot on
  -- or before it that lists the action, so a click day inside the window can
  -- still carry that window until a later snapshot lists the action again.
  -- As there, a row counts when it has a window or is ENABLED; a row without
  -- a window adds nothing. On that latest day every complete load's row
  -- counts, and the longest window sizes the depth.
  SELECT account_id, conversion_action_id, window_days
  FROM (
    SELECT
      a.account_id,
      a.conversion_action_id,
      a.click_through_lookback_window_days AS window_days,
      RANK() OVER (
        PARTITION BY a.account_id, a.conversion_action_id
        ORDER BY a.snapshot_date DESC
      ) AS day_rank
    FROM `{project}.{raw_dataset}.entities_customer` AS c
    INNER JOIN successful_loads AS s USING (run_id)
    INNER JOIN `{project}.{raw_dataset}.entities_conversion_action` AS a
      ON a.account_id = c.account_id
      AND a.snapshot_date = c.snapshot_date
      AND a.run_id = c.run_id
    WHERE c.snapshot_date BETWEEN DATE_SUB(@as_of, INTERVAL 37 MONTH)
        AND DATE_SUB(@as_of, INTERVAL {reporting_days} DAY)
      AND c.account_id IN ({account_ids})
      AND a.snapshot_date BETWEEN DATE_SUB(@as_of, INTERVAL 37 MONTH)
        AND DATE_SUB(@as_of, INTERVAL {reporting_days} DAY)
      AND (
        a.click_through_lookback_window_days IS NOT NULL
        OR a.status = 'ENABLED'
      )
  )
  WHERE day_rank = 1
    AND window_days IS NOT NULL
),
converting_in_window AS (
  -- A conversion or a conversion value inside the reporting window, read
  -- from the conversion rows and the lag rows at campaign and at asset-group
  -- grain: an action whose conversions reach only one of those tables still
  -- converted. Every row counts, since more evidence can only deepen the
  -- depth.
  SELECT DISTINCT
    account_id,
    SAFE_CAST(REGEXP_EXTRACT(conversion_action, r'/(\\d+)$') AS INT64)
      AS conversion_action_id
  FROM (
    SELECT
      account_id, conversion_action, conversions, conversions_value,
      all_conversions, all_conversions_value
    FROM `{project}.{raw_dataset}.conv_campaign`
    WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {reporting_days} DAY) AND @as_of
      AND account_id IN ({account_ids})
    UNION ALL
    SELECT
      account_id, conversion_action, conversions, conversions_value,
      all_conversions, all_conversions_value
    FROM `{project}.{raw_dataset}.conv_asset_group`
    WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {reporting_days} DAY) AND @as_of
      AND account_id IN ({account_ids})
    UNION ALL
    SELECT
      account_id, conversion_action, conversions, conversions_value,
      all_conversions, all_conversions_value
    FROM `{project}.{raw_dataset}.lag_campaign`
    WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {reporting_days} DAY) AND @as_of
      AND account_id IN ({account_ids})
    UNION ALL
    SELECT
      account_id, conversion_action, conversions, conversions_value,
      all_conversions, all_conversions_value
    FROM `{project}.{raw_dataset}.lag_asset_group`
    WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {reporting_days} DAY) AND @as_of
      AND account_id IN ({account_ids})
  )
  WHERE COALESCE(conversions, 0) != 0
    OR COALESCE(conversions_value, 0) != 0
    OR COALESCE(all_conversions, 0) != 0
    OR COALESCE(all_conversions_value, 0) != 0
),
depth_actions AS (
  -- ENABLED on a snapshot of the reporting window (enabled_in_window), or
  -- converting inside it, with every window it had on the complete snapshots
  -- of the window, whatever its status there: the longest one sizes the
  -- depth. The account's latest complete snapshot is one of them, so an
  -- action ENABLED there counts with its latest window.
  SELECT w.account_id, w.window_days
  FROM window_actions AS w
  WHERE EXISTS (
    SELECT 1 FROM enabled_in_window AS e
    WHERE e.account_id = w.account_id
      AND e.conversion_action_id = w.conversion_action_id
  )
    OR EXISTS (
      SELECT 1 FROM converting_in_window AS c
      WHERE c.account_id = w.account_id
        AND c.conversion_action_id = w.conversion_action_id
    )
  UNION ALL
  -- The same actions, by the same two tests, with the window of their own
  -- latest row before the window opens. This branch never qualifies an
  -- action: it only adds a window to one that qualifies by the tests above.
  SELECT p.account_id, p.window_days
  FROM pre_window_actions AS p
  WHERE EXISTS (
    SELECT 1 FROM enabled_in_window AS e
    WHERE e.account_id = p.account_id
      AND e.conversion_action_id = p.conversion_action_id
  )
    OR EXISTS (
      SELECT 1 FROM converting_in_window AS c
      WHERE c.account_id = p.account_id
        AND c.conversion_action_id = p.conversion_action_id
    )
)
SELECT
  (SELECT MAX(window_days) FROM depth_actions) AS max_window_days,
  -- An account is complete from its latest successful customer snapshot,
  -- whether or not that snapshot lists an action.
  (SELECT COUNT(DISTINCT account_id) FROM latest_snapshots) AS account_count,
  ARRAY(
    SELECT AS STRUCT
      account_id,
      conversion_action_id,
      name,
      window_days,
      status
    FROM snapshot_actions
    ORDER BY account_id, conversion_action_id
  ) AS actions
""".strip(),
                {"as_of": as_of},
                run_id=run_id,
                config=config,
            )
        except Exception as exc:
            from google.api_core.exceptions import NotFound

            if not isinstance(exc, NotFound):
                raise
            fallback_reason = "raw tables absent"
    else:
        fallback_reason = "no resolved accounts"
    row = rows[0] if rows else {}
    complete = int(row.get("account_count") or 0) == len(accounts) and bool(accounts)
    longest = row.get("max_window_days")
    if complete and longest is not None and int(longest) > 0:
        requested_days = (
            max(max(cohort_days) + 1, int(longest) + 1) + restatement_margin_days
        )
        source = "family_d"
        reason = "latest complete family D"
    else:
        requested_days = fallback_days
        source = "config_fallback"
        reason = fallback_reason or "family D unavailable or incomplete"
    forfeited: list[tuple[str, str]] = []
    inactive_forfeited = 0
    for action in row.get("actions") or []:
        action_window = int(action["window_days"])
        if action_window + 1 + restatement_margin_days <= reporting_days:
            continue
        if action.get("status") != "ENABLED":
            inactive_forfeited += 1
            continue
        unmeasurable = (
            f"D{reporting_days}-D{action_window}"
            if reporting_days <= action_window else "none"
        )
        margin_start = max(0, reporting_days - restatement_margin_days)
        forfeited.append((
            f"window={action_window}; unmeasurable rungs {unmeasurable}; "
            f"full-margin coverage lost D{margin_start}-D{action_window}",
            f"account={action['account_id']}, "
            f"action={action['conversion_action_id']} "
            f"({action.get('name') or 'unnamed'})",
        ))
    return _WindowContract(
        window_start=as_of - timedelta(days=reporting_days),
        window_days=reporting_days,
        window_source="reporting_window",
        window_reason=reason,
        observation_days=min(reporting_days, requested_days),
        observation_source=source,
        forfeited_actions=tuple(forfeited),
        inactive_forfeited=inactive_forfeited,
    )


def _config_window_contract(
    *, config: Any, as_of: date, reason: str,
) -> _WindowContract:
    """Estimate observation depth without querying a family D snapshot."""
    return _WindowContract(
        window_start=as_of - timedelta(days=config.reporting_window_days),
        window_days=config.reporting_window_days,
        window_source="reporting_window",
        window_reason=reason,
        observation_days=min(
            config.reporting_window_days,
            max(config.cohort_days) + 1 + config.restatement_margin_days,
        ),
        observation_source="config_fallback",
    )


_TABLE_FRESHNESS = (
    ("mart_performance_campaign", "date"),
    ("mart_performance_asset_group", "date"),
    ("mart_performance_asset", "date"),
    ("int_lag_prefix_campaign", "click_date"),
    ("int_lag_prefix_asset_group", "click_date"),
    ("mart_entities_campaign", "snapshot_date"),
    ("mart_entities_asset_group", "snapshot_date"),
    ("mart_entities_asset", "snapshot_date"),
    ("mart_entities_asset_group_signal", "snapshot_date"),
    ("mart_entities_campaign_asset", "snapshot_date"),
    ("mart_entities_conversion_action", "snapshot_date"),
    ("mart_entities_customer", "snapshot_date"),
    ("mart_cohort_campaign", "click_date"),
    ("mart_cohort_asset_group", "click_date"),
    ("mart_cohort_asset", "click_date"),
    ("mart_placement", "date"),
    ("mart_search_term", "date"),
    ("mart_country", "date"),
    ("mart_product", "date"),
    ("mart_product_group", "date"),
    ("mart_asset_approvals", "snapshot_date"),
)


_REPORTING_FRESHNESS = (
    ("performance_campaign", "date"),
    ("performance_asset_group", "date"),
    ("performance_asset", "date"),
    ("asset_performance", "date"),
    ("campaign_truth", "date"),
    ("cohort_campaign", "click_date"),
    ("cohort_asset_group", "click_date"),
    ("cohort_asset", "click_date"),
    ("placements", "date"),
    ("search_terms", "date"),
    ("countries", "date"),
    ("products", "date"),
    ("product_groups", "date"),
)

# Published snapshots of the run day: read on @as_of, since the window of the
# other reporting tables ends the day before and would show them empty.
_REPORTING_SNAPSHOTS = (
    ("asset_approvals", "snapshot_date"),
)

# The raw breakdown table behind each breakdown mart and published table: an
# empty one is explained from breakdown_coverage.
_BREAKDOWN_SOURCES = {
    "mart_placement": "breakdown_placement",
    "placements": "breakdown_placement",
    "mart_search_term": "breakdown_search_term",
    "search_terms": "breakdown_search_term",
    "mart_country": "breakdown_country",
    "countries": "breakdown_country",
    "mart_product": "breakdown_product",
    "products": "breakdown_product",
    "mart_product_group": "breakdown_product_group",
    "product_groups": "breakdown_product_group",
}


def _freshness_select(
    label: str, qualified_table: str, column: str,
    start_param: str, end_param: str,
) -> str:
    """Build a bounded row-count and freshness SELECT for one table."""
    return (
        f"SELECT '{label}' AS table_name, COUNT(*) AS row_count, "
        f"MAX({column}) AS fresh_through "
        f"FROM `{qualified_table}` "
        f"WHERE {column} BETWEEN @{start_param} AND @{end_param}"
    )


def _table_metrics(client: Any, config: Any, ctx: Any) -> list[Any]:
    from google.api_core.exceptions import NotFound
    from pmax_pack.report import TableMetric

    selects = []
    for table, freshness in _TABLE_FRESHNESS:
        selects.append(
            _freshness_select(
                table, f"{config.deployment.project}.{config.datasets.marts}.{table}",
                freshness, "window_start", "as_of",
            )
        )
    rows = _query_rows(
        client, "\nUNION ALL\n".join(selects),
        {"window_start": ctx.window_start, "as_of": ctx.as_of},
        run_id=ctx.run_id, config=config,
    )
    reporting_dataset = config.datasets.reporting
    reporting_selects = []
    for table, freshness in _REPORTING_FRESHNESS:
        reporting_selects.append(
            _freshness_select(
                f"{reporting_dataset}.{table}",
                f"{config.deployment.project}.{reporting_dataset}.{table}",
                freshness, "reporting_start", "reporting_end",
            )
        )
    for table, freshness in _REPORTING_SNAPSHOTS:
        reporting_selects.append(
            _freshness_select(
                f"{reporting_dataset}.{table}",
                f"{config.deployment.project}.{reporting_dataset}.{table}",
                freshness, "as_of", "as_of",
            )
        )
    try:
        reporting_rows = _query_rows(
            client,
            "\nUNION ALL\n".join(reporting_selects),
            {
                "reporting_start": ctx.as_of - timedelta(days=config.reporting_window_days),
                "reporting_end": ctx.as_of - timedelta(days=1),
                "as_of": ctx.as_of,
            },
            run_id=ctx.run_id,
            config=config,
        )
    except NotFound:
        reporting_rows = [
            {"table_name": f"{reporting_dataset}.{table}", "row_count": 0,
             "fresh_through": None, "expectation_note": "not yet published"}
            for table, _ in (*_REPORTING_FRESHNESS, *_REPORTING_SNAPSHOTS)
        ]
    rows.extend(reporting_rows)
    _explain_empty_breakdowns(client, config, ctx, rows)
    asset_expected = ctx.as_of - timedelta(days=min(config.cohort_days) + 1)
    min_positive_rung = min(day for day in config.cohort_days if day > 0)
    # A Google lag rung matures the day after its horizon opens, so its
    # freshest complete click date is one day further back.
    google_expected = ctx.as_of - timedelta(days=min_positive_rung + 1)
    cohort_expected = {
        "mart_cohort_asset": asset_expected,
        "mart_cohort_asset_group": google_expected,
        "mart_cohort_campaign": google_expected,
    }
    expected = {table: ctx.as_of for table, _ in _TABLE_FRESHNESS}
    # The nightly run finds placement rows through the day before its run day.
    expected["mart_placement"] = ctx.as_of - timedelta(days=1)
    expected.update(cohort_expected)
    expected.update({
        f"{reporting_dataset}.{table}": cohort_expected.get(
            f"mart_{table}", ctx.as_of - timedelta(days=1),
        )
        for table, _ in _REPORTING_FRESHNESS
    })
    expected.update({f"{reporting_dataset}.{table}": ctx.as_of
                     for table, _ in _REPORTING_SNAPSHOTS})
    return [
        TableMetric(
            table=str(row["table_name"]),
            row_count=int(row.get("row_count") or 0),
            fresh_through=row.get("fresh_through"),
            expected_fresh_through=expected.get(str(row["table_name"]), ctx.as_of),
            expectation_note=row.get("expectation_note") or None,
        )
        for row in rows
    ]


def _explain_empty_breakdowns(client: Any, config: Any, ctx: Any, rows: list[Any]) -> None:
    """Note why a breakdown table is empty: the source returned no rows, the
    days it covers hold no coverage (never loaded), or, for product groups,
    the loaded rows hold no Shopping leaf, the only rows it publishes. A mart
    covers its build days, window_start through as_of; a published table its
    reporting days, which end the day before as_of."""
    from google.api_core.exceptions import NotFound

    empty = [row for row in rows if not row.get("row_count")
             and str(row["table_name"]).rsplit(".", 1)[-1] in _BREAKDOWN_SOURCES
             and not row.get("expectation_note")]
    if not empty:
        return
    from pmax_pack.schema import BREAKDOWN_COVERAGE

    published_start = ctx.as_of - timedelta(days=config.reporting_window_days)
    published_end = ctx.as_of - timedelta(days=1)
    try:
        covered = _query_rows(
            client,
            "SELECT table_name, "
            "COUNTIF(date BETWEEN @window_start AND @as_of) AS built, "
            "SUM(IF(date BETWEEN @window_start AND @as_of, row_count, 0)) AS built_rows, "
            "COUNTIF(date BETWEEN @published_start AND @published_end) AS published, "
            "SUM(IF(date BETWEEN @published_start AND @published_end, row_count, 0)) AS published_rows "
            f"FROM `{config.deployment.project}.{config.datasets.raw}.{BREAKDOWN_COVERAGE}` "
            "WHERE date BETWEEN LEAST(@window_start, @published_start) AND @as_of GROUP BY table_name",
            {"window_start": ctx.window_start, "as_of": ctx.as_of,
             "published_start": published_start, "published_end": published_end},
            run_id=ctx.run_id, config=config,
        )
    except NotFound:
        covered = []
    by_table = {str(row["table_name"]): row for row in covered}
    for row in empty:
        name = str(row["table_name"]).rsplit(".", 1)[-1]
        found = by_table.get(_BREAKDOWN_SOURCES[name]) or {}
        days, loaded = ("built", "built_rows") if name.startswith("mart_") else ("published", "published_rows")
        if not found.get(days):
            row["expectation_note"] = "not loaded: no coverage in the window"
        elif not found.get(loaded):
            row["expectation_note"] = "the source returned no rows"
        elif name == "product_groups" and _no_shopping_leaf(client, config, ctx, published_start, published_end):
            row["expectation_note"] = "the loaded rows hold no Shopping leaf"


def _no_shopping_leaf(client: Any, config: Any, ctx: Any, start: date, end: date) -> bool:
    """Whether the product group mart holds rows over the published days but
    none that product_groups publishes."""
    from google.api_core.exceptions import NotFound

    try:
        (counts,) = _query_rows(
            client,
            "SELECT COUNT(*) AS loaded, "
            "COUNTIF(node_scope = 'leaf' AND listing_source = 'SHOPPING') AS leaves "
            f"FROM `{config.deployment.project}.{config.datasets.marts}.mart_product_group` "
            "WHERE date BETWEEN @published_start AND @published_end",
            {"published_start": start, "published_end": end},
            run_id=ctx.run_id, config=config,
        )
    except NotFound:
        return False
    return bool(counts.get("loaded")) and not counts.get("leaves")


def _assumed_current_sql(project: str, dataset: str) -> str:
    return f"""
WITH cells AS (
  SELECT account_id, window_provenance
  FROM `{project}.{dataset}.mart_cohort_campaign`
  WHERE click_date BETWEEN @window_start AND @as_of
  UNION ALL
  SELECT account_id, window_provenance
  FROM `{project}.{dataset}.mart_cohort_asset_group`
  WHERE click_date BETWEEN @window_start AND @as_of
  UNION ALL
  SELECT account_id, window_provenance
  FROM `{project}.{dataset}.mart_cohort_asset`
  WHERE click_date BETWEEN @window_start AND @as_of
)
SELECT
  account_id,
  COUNTIF(window_provenance = 'assumed-current') AS assumed_cells,
  COUNT(*) AS total_cells,
  SAFE_DIVIDE(
    COUNTIF(window_provenance = 'assumed-current'), COUNT(*)
  ) AS share
FROM cells
GROUP BY account_id
ORDER BY account_id
""".strip()


def _asset_participation_sql(project: str, dataset: str) -> str:
    return f"""
WITH campaign_truth AS (
  SELECT
    account_id,
    ad_network_type,
    SUM(network_conversions) AS conversions,
    SUM(network_conversions_value) AS conversions_value,
    SUM(network_all_conversions) AS all_conversions,
    SUM(network_all_conversions_value) AS all_conversions_value
  FROM `{project}.{dataset}.mart_performance_campaign`
  WHERE date = @report_day
    AND metric_basis = 'NETWORK'
  GROUP BY account_id, ad_network_type
), asset_participation AS (
  SELECT
    account_id,
    ad_network_type,
    SUM(network_conversions) AS conversions,
    SUM(network_conversions_value) AS conversions_value,
    SUM(network_all_conversions) AS all_conversions,
    SUM(network_all_conversions_value) AS all_conversions_value
  FROM `{project}.{dataset}.mart_performance_asset`
  WHERE date = @report_day
    AND metric_basis = 'NETWORK'
  GROUP BY account_id, ad_network_type
), paired AS (
  SELECT
    COALESCE(a.account_id, c.account_id) AS account_id,
    COALESCE(a.ad_network_type, c.ad_network_type) AS ad_network_type,
    COALESCE(a.conversions, 0) AS asset_conversions,
    COALESCE(c.conversions, 0) AS campaign_conversions,
    COALESCE(a.conversions_value, 0) AS asset_conversions_value,
    COALESCE(c.conversions_value, 0) AS campaign_conversions_value,
    COALESCE(a.all_conversions, 0) AS asset_all_conversions,
    COALESCE(c.all_conversions, 0) AS campaign_all_conversions,
    COALESCE(a.all_conversions_value, 0) AS asset_all_conversions_value,
    COALESCE(c.all_conversions_value, 0) AS campaign_all_conversions_value
  FROM asset_participation AS a
  FULL OUTER JOIN campaign_truth AS c
    ON c.account_id = a.account_id
    AND c.ad_network_type IS NOT DISTINCT FROM a.ad_network_type
), ratios AS (
  SELECT account_id, ad_network_type, 'conversions' AS metric,
    asset_conversions AS asset_sum,
    campaign_conversions AS campaign_truth
  FROM paired
  UNION ALL
  SELECT account_id, ad_network_type, 'conversions_value',
    asset_conversions_value, campaign_conversions_value
  FROM paired
  UNION ALL
  SELECT account_id, ad_network_type, 'all_conversions',
    asset_all_conversions, campaign_all_conversions
  FROM paired
  UNION ALL
  SELECT account_id, ad_network_type, 'all_conversions_value',
    asset_all_conversions_value, campaign_all_conversions_value
  FROM paired
)
SELECT
  account_id,
  ad_network_type,
  metric,
  asset_sum,
  campaign_truth,
  SAFE_DIVIDE(asset_sum, campaign_truth) AS ratio
FROM ratios
ORDER BY account_id, ad_network_type, metric
""".strip()


def _asset_participation_ratios(
    client: Any,
    config: Any,
    ctx: Any,
) -> list[Any]:
    from pmax_pack.report import AssetParticipationRatio

    rows = _query_rows(
        client,
        _asset_participation_sql(
            config.deployment.project,
            config.datasets.marts,
        ),
        # The last complete, published day, not the run day that has
        # barely started at 04:00 local.
        {"report_day": ctx.as_of - timedelta(days=1)},
        run_id=ctx.run_id,
        config=config,
    )
    return [
        AssetParticipationRatio(
            account_id=str(row.get("account_id")),
            ad_network_type=str(row.get("ad_network_type") or "UNSPECIFIED"),
            metric=str(row.get("metric")),
            asset_sum=float(row.get("asset_sum") or 0),
            campaign_truth=float(row.get("campaign_truth") or 0),
            ratio=(None if row.get("ratio") is None else float(row["ratio"])),
        )
        for row in rows
    ]


# Google's lag bucket boundaries (int_lag_prefix.sql); a window rung on one of
# them is a bucket prefix that excludes unknown lag.
_LAG_BOUNDARY_DAYS = "1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 21, 30, 45, 60, 90"


def _cohort_metrics(
    client: Any,
    config: Any,
    ctx: Any,
) -> tuple[list[Any], list[Any], list[Any]]:
    from pmax_pack.report import AssumedCurrentMetric, CoverageMetric

    project = config.deployment.project
    dataset = config.datasets.marts
    unknown = _query_rows(
        client,
        f"""
-- One window-rung row per click-day key, so the share does not grow with
-- the number of configured rungs. A non-boundary window rung reads the
-- complete click-day total, which already holds the unknown lag.
SELECT
  account_id,
  metric_basis AS basis,
  SAFE_DIVIDE(
    SUM(IF(cohorted_conversions IS NULL, NULL, unknown_lag_conversions)),
    SUM(
      IF(window_days IN ({_LAG_BOUNDARY_DAYS})
        OR window_provenance = 'capped by reporting window',
        unknown_lag_conversions + cohorted_conversions,
        cohorted_conversions)
    )
  ) AS share
FROM `{project}.{dataset}.mart_cohort_campaign`
WHERE click_date BETWEEN @window_start AND @as_of
  AND is_window_rung
GROUP BY account_id, metric_basis
""".strip(),
        {"window_start": ctx.window_start, "as_of": ctx.as_of},
        run_id=ctx.run_id,
        config=config,
    )
    coverage_rows = _query_rows(
        client,
        f"""
WITH cells AS (
  SELECT provenance, maturity
  FROM `{project}.{dataset}.mart_cohort_campaign`
  WHERE click_date BETWEEN @window_start AND @as_of
  UNION ALL
  SELECT provenance, maturity
  FROM `{project}.{dataset}.mart_cohort_asset_group`
  WHERE click_date BETWEEN @window_start AND @as_of
  UNION ALL
  SELECT provenance, maturity
  FROM `{project}.{dataset}.mart_cohort_asset`
  WHERE click_date BETWEEN @window_start AND @as_of
), grouped AS (
  SELECT provenance, maturity, COUNT(*) AS cell_count
  FROM cells
  GROUP BY provenance, maturity
)
SELECT
  provenance,
  maturity,
  cell_count,
  SUM(cell_count) OVER () AS total_cells,
  SAFE_DIVIDE(cell_count, SUM(cell_count) OVER ()) AS share
FROM grouped
""".strip(),
        {"window_start": ctx.window_start, "as_of": ctx.as_of},
        run_id=ctx.run_id,
        config=config,
    )
    coverage = [
        CoverageMetric(
            provenance=str(row.get("provenance") or "unknown"),
            maturity=str(row.get("maturity") or "unknown"),
            cells=int(row.get("cell_count") or 0),
            total_cells=int(row.get("total_cells") or 0),
            share=float(row.get("share") or 0),
        )
        for row in coverage_rows
    ]
    assumed_rows = _query_rows(
        client,
        _assumed_current_sql(project, dataset),
        {"window_start": ctx.window_start, "as_of": ctx.as_of},
        run_id=ctx.run_id,
        config=config,
    )
    assumed_current = [
        AssumedCurrentMetric(
            account_id=str(row.get("account_id")),
            cells=int(row.get("assumed_cells") or 0),
            total_cells=int(row.get("total_cells") or 0),
            share=float(row.get("share") or 0),
        )
        for row in assumed_rows
    ]
    return unknown, coverage, assumed_current


def _assertion_checks(client: Any, config: Any, ctx: Any) -> list[Any]:
    from pmax_pack.report import checks_from_rows

    rows = _query_rows(
        client,
        f"""
SELECT assertion, severity, passed, observed, expected, detail
FROM `{config.deployment.project}.{config.datasets.ops}.assertion_results`
WHERE run_id = @run_id
ORDER BY event_ts, assertion
""".strip(),
        {"run_id": ctx.run_id},
        run_id=ctx.run_id,
        config=config,
    )
    return checks_from_rows(rows)


def _latest_parity(client: Any, config: Any, ctx: Any) -> Any:
    from pmax_pack.report import ParityRun

    rows = _query_rows(
        client,
        f"""
SELECT detail
FROM `{config.deployment.project}.{config.datasets.ops}.stages`
WHERE stage = 'parity'
  AND detail IS NOT NULL
ORDER BY event_ts DESC
LIMIT 1
""".strip(),
        {},
        run_id=ctx.run_id,
        config=config,
    )
    if not rows:
        return None
    try:
        payload = json.loads(str(rows[0]["detail"]))
        return ParityRun(
            run_date=date.fromisoformat(str(payload["date"])),
            result="PASS" if payload.get("passed") else "FAIL",
            image_digest=str(payload.get("image_digest") or "unknown"),
            query_hash=str(payload.get("query_hash") or "unknown"),
            api_version=str(payload.get("api_version") or "unknown"),
            reference_commit=str(payload.get("reference_commit") or "unknown"),
        )
    except (KeyError, TypeError, ValueError, AttributeError):
        # One malformed row is a warning, not a collector failure that
        # would turn every night into FAIL.
        return ParityRun(
            run_date=None,
            result="UNREADABLE",
            image_digest="unknown",
            query_hash="unknown",
            api_version="unknown",
            reference_commit="unknown",
        )


def _report_details(
    client: Any,
    config: Any,
    ctx: Any,
    ledger: Any,
) -> dict[str, list[Any]]:
    """Aggregate issues in SQL and fetch at most 50 gap/stale examples."""
    from dateutil.relativedelta import relativedelta

    from pmax_pack.extract import GRANULAR_MONTHS, monthly_chunks

    project = config.deployment.project
    dataset = config.datasets.marts
    cells = _query_rows(
        client,
        f"""
WITH cells AS (
  SELECT 'campaign' AS grain, click_date, account_id, campaign_id,
    CAST(NULL AS INT64) AS asset_group_id, CAST(NULL AS INT64) AS asset_id,
    CAST(NULL AS STRING) AS field_type, ad_network_type, conversion_action_id,
    metric_basis, cohort_day, unavailable_reason, maturity, observed_through,
    missing_cost_cell_count, stale_cell_count, provenance
  FROM `{project}.{dataset}.mart_cohort_campaign`
  WHERE click_date BETWEEN @window_start AND @as_of
  UNION ALL
  SELECT 'asset_group', click_date, account_id, campaign_id, asset_group_id,
    CAST(NULL AS INT64), CAST(NULL AS STRING), ad_network_type,
    conversion_action_id, metric_basis, cohort_day, unavailable_reason,
    maturity, observed_through, missing_cost_cell_count, stale_cell_count,
    provenance
  FROM `{project}.{dataset}.mart_cohort_asset_group`
  WHERE click_date BETWEEN @window_start AND @as_of
  UNION ALL
  SELECT 'asset', click_date, account_id, campaign_id, asset_group_id,
    asset_id, field_type, ad_network_type, conversion_action_id, metric_basis,
    cohort_day, unavailable_reason, maturity, observed_through,
    missing_cost_cell_count, stale_cell_count, provenance
  FROM `{project}.{dataset}.mart_cohort_asset`
  WHERE click_date BETWEEN @window_start AND @as_of
), issues AS (
  SELECT
    cells.*,
    issue.category,
    issue.reason
  FROM cells
  CROSS JOIN UNNEST([
    STRUCT('snapshot gap' AS category, unavailable_reason AS reason,
      unavailable_reason IS NOT NULL AS hit),
    STRUCT('stale cell' AS category, 'stale observation' AS reason,
      stale_cell_count > 0 AND provenance IS DISTINCT FROM 'unavailable' AS hit),
    STRUCT('NULL-cost cell' AS category, 'missing cost' AS reason,
      missing_cost_cell_count > 0 AS hit)
  ]) AS issue
  WHERE issue.hit
), examples AS (
  SELECT *
  FROM issues
  WHERE category != 'NULL-cost cell'
  ORDER BY click_date, account_id, campaign_id, grain, asset_group_id,
    asset_id, field_type, ad_network_type, conversion_action_id, metric_basis,
    cohort_day, category, reason
  LIMIT 50
)
SELECT
  'summary' AS row_type,
  category,
  grain,
  reason,
  CAST(DATE_TRUNC(click_date, MONTH) AS DATE) AS month,
  COUNT(*) AS cells,
  CAST(NULL AS DATE) AS click_date,
  CAST(NULL AS INT64) AS account_id,
  CAST(NULL AS INT64) AS campaign_id,
  CAST(NULL AS INT64) AS asset_group_id,
  CAST(NULL AS INT64) AS asset_id,
  CAST(NULL AS STRING) AS field_type,
  CAST(NULL AS STRING) AS ad_network_type,
  CAST(NULL AS INT64) AS conversion_action_id,
  CAST(NULL AS STRING) AS metric_basis,
  CAST(NULL AS INT64) AS cohort_day,
  CAST(NULL AS STRING) AS maturity,
  CAST(NULL AS STRING) AS observed_through
FROM issues
GROUP BY category, grain, reason, month
UNION ALL
SELECT
  'example' AS row_type,
  category,
  grain,
  reason,
  CAST(DATE_TRUNC(click_date, MONTH) AS DATE) AS month,
  CAST(NULL AS INT64) AS cells,
  click_date,
  account_id,
  campaign_id,
  asset_group_id,
  asset_id,
  field_type,
  ad_network_type,
  conversion_action_id,
  metric_basis,
  cohort_day,
  maturity,
  CAST(observed_through AS STRING) AS observed_through
FROM examples
ORDER BY row_type, month, grain, reason, click_date, account_id, campaign_id,
  asset_group_id, asset_id, field_type, ad_network_type, conversion_action_id,
  metric_basis, cohort_day
""".strip(),
        {"window_start": ctx.window_start, "as_of": ctx.as_of},
        run_id=ctx.run_id,
        config=config,
    )

    def cell_key(row: dict[str, Any]) -> str:
        keys = [
            f"grain={row.get('grain')}",
            f"click_date={row.get('click_date')}",
            f"account={row.get('account_id')}",
            f"campaign={row.get('campaign_id')}",
        ]
        if row.get("asset_group_id") is not None:
            keys.append(f"asset_group={row['asset_group_id']}")
        if row.get("asset_id") is not None:
            keys.append(f"asset={row['asset_id']}")
        # The grain columns that tell otherwise identical examples apart.
        if row.get("field_type") is not None:
            keys.append(f"field={row['field_type']}")
        if row.get("ad_network_type") is not None:
            keys.append(f"network={row['ad_network_type']}")
        if row.get("conversion_action_id") is not None:
            keys.append(f"action={row['conversion_action_id']}")
        keys.extend(
            [
                f"basis={row.get('metric_basis')}",
                f"D{row.get('cohort_day')}",
            ]
        )
        return ", ".join(keys)

    summaries = [row for row in cells if row.get("row_type") == "summary"]
    examples = [row for row in cells if row.get("row_type") == "example"][:50]
    gap_summary = [
        {"grain": row["grain"], "month": row["month"], "cells": int(row["cells"]),
         "reason": f"{row['category']}: {row['reason']}"}
        for row in summaries if row["category"] != "NULL-cost cell"
    ]
    snapshot_gaps: list[str] = []
    stale_cells: list[str] = []
    gap_examples: list[str] = []
    for row in examples:
        if row["category"] == "snapshot gap":
            detail = f"{cell_key(row)}, reason={row['reason']}"
            snapshot_gaps.append(detail)
        else:
            detail = (
                f"{cell_key(row)}, maturity={row.get('maturity')}, "
                f"observed_through={row.get('observed_through')}"
            )
            stale_cells.append(detail)
        gap_examples.append(f"{row['category']}: {detail}")
    null_cost_cells = [
        f"grain={row['grain']}, month={row['month']}, cells={int(row['cells']):,}"
        for row in summaries if row["category"] == "NULL-cost cell"
    ]
    anomaly_rows = _query_rows(
        client,
        f"""
WITH campaigns AS (
  SELECT account_id, campaign_id, ANY_VALUE(status) AS status,
    MAX(budget_amount) AS budget_amount
  FROM `{project}.{dataset}.mart_entities_campaign`
  WHERE snapshot_date = @report_day AND NOT inferred_removed
  GROUP BY account_id, campaign_id
), cost AS (
  SELECT account_id, campaign_id, SUM(network_cost) AS cost
  FROM `{project}.{dataset}.mart_performance_campaign`
  WHERE date = @report_day AND metric_basis = 'NETWORK'
  GROUP BY account_id, campaign_id
)
SELECT c.account_id, c.campaign_id, c.budget_amount
FROM campaigns AS c
LEFT JOIN cost AS p USING (account_id, campaign_id)
WHERE c.status = 'ENABLED'
  AND c.budget_amount > 0
  AND COALESCE(p.cost, 0) = 0
ORDER BY c.account_id, c.campaign_id
""".strip(),
        # Serving at the start of the last complete day, zero cost all day.
        {"report_day": ctx.as_of - timedelta(days=1)},
        run_id=ctx.run_id,
        config=config,
    )
    anomalies = [
        f"serving campaign {row.get('account_id')}/{row.get('campaign_id')} "
        f"has budget {row.get('budget_amount')} and zero cost"
        for row in anomaly_rows
    ]
    wall_start = ctx.as_of - relativedelta(months=GRANULAR_MONTHS)
    frozen_chunks: list[str] = []
    if config.storage == "incremental":
        configured_chunks = monthly_chunks(config.start_date, ctx.window_end)
        for account in ctx.accounts_resolved:
            for chunk in ledger.frozen_chunks(
                account, wall_start, configured_chunks, _read_timeout(),
            ):
                frozen_chunks.append(f"account={account}, chunk={chunk}")
    return {
        "gap_summary": gap_summary,
        "gap_examples": gap_examples,
        "snapshot_gaps": snapshot_gaps,
        "stale_cells": stale_cells,
        "null_cost_cells": null_cost_cells,
        "anomalies": anomalies,
        "frozen_chunks": frozen_chunks,
    }


def _append_linked_exit(
    ledger: Any, ctx: Any, report: Any, report_uri: str, *, error: str | None = None,
) -> None:
    """Append the exit row that carries the report link.

    Readers take the latest row per run, so this row keeps what the
    pipeline's own exit row said: a failed run names the stage it
    reached (None before the first stage) and the handled error, or the
    report's hard failures; a skipped run keeps "lease held".
    """
    from pmax_pack.pipeline import exit_kwargs
    from pmax_pack.report import hard_failures

    status = (
        "FAILED"
        if report.exit_code
        else ("SKIPPED" if report.status == "SKIPPED" else "SUCCESS")
    )
    stage_reached: str | None = "report"
    exit_error: str | None = None
    if status == "SKIPPED":
        stage_reached = None
        source = getattr(report, "source", None)
        exit_error = getattr(source, "skipped_reason", None) or "lease held"
    elif status == "FAILED":
        stage_reached = getattr(ctx, "stage_reached", None)
        exit_error = error
        source = getattr(report, "source", None)
        if exit_error is None and source is not None:
            exit_error = "; ".join(hard_failures(source)) or None
    ledger.run_exited(
        status=status,
        stage_reached=stage_reached,
        error=exit_error,
        report_uri=report_uri,
        **exit_kwargs(ctx, datetime.now(timezone.utc)),
    )


def _emit_daily_success(ctx: Any) -> None:
    """Write the one structured success line the missed-night alert counts.

    A bare JSON object on its own stdout line, so Cloud Run parses it into
    jsonPayload. Written with sys.stdout directly: it never passes through the
    logging handlers or the redaction layer, which could wrap or alter it.
    """
    line = json.dumps({
        "severity": "INFO",
        "event": "pmax_daily_run_success",
        "mode": "run",
        "as_of": ctx.as_of.isoformat(),
        "run_id": ctx.run_id,
        "message": "pmax daily run succeeded",
    })
    sys.stdout.write(line + "\n")
    sys.stdout.flush()


def _report_source(
    *,
    ctx: Any,
    config: Any,
    sql_files_resolved: int,
    checks: list[Any],
    tables: list[Any],
    unknown_lag: list[Any],
    coverage: list[Any],
    assumed_current: list[Any],
    asset_participation: list[Any],
    crashed_runs: list[str],
    parity: Any = None,
    details: dict[str, list[Any]] | None = None,
    budget: dict[str, Any] | None = None,
    skipped_reason: str | None = None,
    handled_error: str | None = None,
) -> Any:
    from pmax_pack.parity import REFERENCE_COMMIT, reference_query_hash
    from pmax_pack.report import ReportInput

    detail_rows = details or {}
    return ReportInput(
        run_id=ctx.run_id,
        mode=ctx.mode,
        deployment=config.deployment.project,
        as_of=ctx.as_of,
        configured_accounts=list(ctx.accounts_configured),
        resolved_accounts=list(ctx.accounts_resolved),
        image_digest=ctx.image_digest,
        credential_fingerprint=ctx.credential_fingerprint,
        query_hash=reference_query_hash(),
        api_version=config.api_version,
        reference_commit=REFERENCE_COMMIT,
        sql_files_resolved=sql_files_resolved,
        dry_run=bool(getattr(ctx, "dry_run", False)),
        checks=checks,
        tables=tables,
        unknown_lag=unknown_lag,
        coverage=coverage,
        assumed_current=assumed_current,
        asset_participation=asset_participation,
        crashed_runs=crashed_runs,
        parity=parity,
        budget=budget,
        gap_summary=list(detail_rows.get("gap_summary", [])),
        gap_examples=list(detail_rows.get("gap_examples", [])),
        snapshot_gaps=list(detail_rows.get("snapshot_gaps", [])),
        stale_cells=list(detail_rows.get("stale_cells", [])),
        frozen_chunks=list(detail_rows.get("frozen_chunks", [])),
        null_cost_cells=list(detail_rows.get("null_cost_cells", [])),
        anomalies=list(detail_rows.get("anomalies", [])),
        skipped_reason=skipped_reason,
        handled_error=handled_error,
    )


def _budget_snapshot(
    state: _ExecutionState, ctx: Any, *, finished: float | None = None,
    snapshot_complete: bool = False,
) -> dict[str, Any]:
    """Read process spans and counters without submitting a warehouse job.

    The final snapshot follows the linked exit event. Its upload cannot be
    included in the document it uploads, so the renderer states that boundary.
    """
    end = monotonic() if finished is None else finished
    timings = getattr(ctx, "timings", {})
    started = timings.get("run_started")
    stage_end = timings.get("stage_span_finished")
    stage_seconds = dict(timings.get("stages", {}))
    accounting = getattr(ctx, "accounting", None)
    counts = accounting.snapshot() if accounting is not None else {}
    by_stage = accounting.stages() if accounting is not None else {}
    lease_started = timings.get("lease_started")
    return {
        "startup_seconds": (
            max(0.0, started - state.process_started) if started is not None else None
        ),
        "pre_lease_seconds": (
            max(0.0, lease_started - state.pre_lease_started)
            if state.pre_lease_started is not None and lease_started is not None else None
        ),
        "stage_span_seconds": (
            max(0.0, stage_end - started)
            if started is not None and stage_end is not None else None
        ),
        "stage_seconds": stage_seconds,
        "stage_jobs": {
            name: (by_stage.get(name, {}).get("total_jobs", 0)
                   if accounting is not None else None)
            for name in stage_seconds
        },
        "startup_jobs": (
            by_stage.get("startup", {}).get("total_jobs", 0)
            if accounting is not None and started is not None else None
        ),
        "tail_jobs": (
            by_stage.get("tail", {}).get("total_jobs", 0)
            if accounting is not None and stage_end is not None else None
        ),
        "tail_seconds": max(0.0, end - stage_end) if stage_end is not None else None,
        "total_seconds": max(0.0, end - state.process_started),
        "snapshot_complete": snapshot_complete,
        # Billed bytes and child jobs for every stage that submitted.
        "stage_billing": {
            name: {
                key: by_stage[name].get(key, 0)
                for key in ("bytes_billed", "child_jobs", "measured_jobs")
            }
            for name in dict.fromkeys(["startup", *stage_seconds, "tail", *by_stage])
            if name in by_stage
        },
        # Billed bytes of each step against its byte cap.
        "step_billing": (accounting.steps()
                         if accounting is not None and hasattr(accounting, "steps") else {}),
        **counts,
    }


def _refresh_report_budget(
    state: _ExecutionState, ctx: Any, config: Any, storage_client: Any,
    *, update_latest: bool = True,
) -> None:
    """Replace the preliminary body after stage and exit accounting settles.

    ``update_latest`` matches the first write: a report that never touched
    latest.md does not read or replace it on the refresh either.
    """
    from pmax_pack.report import build_report, write_report

    if state.report_source is None or state.report.status == "SKIPPED":
        return
    source = replace(
        state.report_source, budget=_budget_snapshot(state, ctx, snapshot_complete=True),
    )
    report = build_report(source)
    try:
        uri = write_report(
            storage_client, config.buckets.report_bucket, report,
            previous_markdown=state.report.markdown, update_latest=update_latest,
        )
    except Exception as exc:
        logging.getLogger(__name__).warning(
            "final budget snapshot upload failed; preliminary report remains: %s",
            redact(str(exc)),
        )
        return
    state.report_source = source
    state.report = report
    state.report_uri = uri


def _write_runtime_report(
    *,
    state: _ExecutionState,
    ctx: Any,
    config: Any,
    bq_client: Any,
    storage_client: Any,
    ledger: Any,
    lease: Any,
    handled_error: str | None = None,
    skipped_reason: str | None = None,
    collect: bool = True,
    update_latest: bool = True,
) -> Any:
    """Build and publish the run report.

    ``collect=False`` runs no BigQuery collector: a run that failed before its
    lease, lost it, or was terminated writes only what it already knows, and
    with ``update_latest=False`` only its own per-run object.
    """
    from pmax_pack.report import (
        CheckResult, build_report, retention_check, retention_history_loss_check,
        retention_metadata_check, write_report,
    )
    from pmax_pack.ledger import LeaseLost

    checks: list[Any] = []
    tables: list[Any] = []
    unknown_lag: list[Any] = []
    coverage: list[Any] = []
    assumed_current: list[Any] = []
    asset_participation: list[Any] = []
    parity: Any = None
    details: dict[str, list[Any]] = {}
    collection_errors: list[str] = []
    dry_run_collectors_skipped = bool(getattr(ctx, "dry_run", False))
    holder = getattr(lease, "holder", None) or {}
    _READ_DEADLINE["lease_expires_at"] = (
        datetime.fromisoformat(holder["expires_at"])
        if getattr(lease, "generation", None) is not None and holder.get("expires_at")
        else None
    )
    try:
        if collect and skipped_reason is None and not dry_run_collectors_skipped:
            collectors = (
                ("assertions", lambda: _assertion_checks(bq_client, config, ctx)),
                ("table metrics", lambda: _table_metrics(bq_client, config, ctx)),
                ("cohort metrics", lambda: _cohort_metrics(bq_client, config, ctx)),
                (
                    "asset participation",
                    lambda: _asset_participation_ratios(bq_client, config, ctx),
                ),
                ("parity", lambda: _latest_parity(bq_client, config, ctx)),
                (
                    "retention",
                    lambda: _retention_drift(
                        bq_client, state.retention_config or config, ctx.run_id,
                    ),
                ),
                (
                    "report details",
                    lambda: _report_details(bq_client, config, ctx, ledger),
                ),
            )
            with execution_pool(serial=state.serial, executor=state.executor) as pool:
                submissions = (
                    (label, pool.submit(collector)) for label, collector in collectors
                )
                # In serial mode submission itself waits for the preceding result,
                # including when a caller lends a pool with more than one worker.
                futures = submissions if state.serial else list(submissions)
                for label, future in futures:
                    try:
                        value = future.result()
                        if label == "assertions":
                            checks = value
                        elif label == "table metrics":
                            tables = value
                        else:
                            if label == "cohort metrics":
                                unknown_lag, coverage, assumed_current = value
                            elif label == "asset participation":
                                asset_participation = value
                            elif label == "report details":
                                details = value
                            elif label == "retention":
                                drift, history_loss, metadata = value
                                for check in (
                                    retention_check(drift),
                                    retention_history_loss_check(history_loss),
                                    retention_metadata_check(metadata),
                                ):
                                    if check is not None:
                                        checks.append(check)
                            else:
                                parity = value
                    except Exception as exc:
                        if isinstance(exc, LeaseLost):
                            # Not a collection error: the run may no longer
                            # read or publish; it fails as LeaseLost and its
                            # report skips latest.md.
                            raise
                        if label == "retention":
                            checks.append(retention_metadata_check([
                                "retention audit: " + str(exc),
                            ]))
                        else:
                            collection_errors.append(f"{label}: {redact(str(exc))}")
    finally:
        # Cleared on every way out, RunTerminated included.
        _READ_DEADLINE["lease_expires_at"] = None
    if dry_run_collectors_skipped:
        checks.append(
            CheckResult(
                name="report_collectors",
                severity="INFO",
                passed=True,
                observed="skipped",
                expected="skipped",
                detail="dry-run: report collectors skipped",
            )
        )
    failure = handled_error
    if collection_errors:
        suffix = "; ".join(collection_errors)
        failure = f"{failure}; {suffix}" if failure else suffix
    if state.window is not None:
        checks.append(
            CheckResult(
                name="window_contract",
                severity="INFO",
                passed=True,
                observed=state.window.window_source,
                expected=state.window.window_days,
                detail=(
                    f"observation_bound={state.window.observation_days}; "
                    f"observation_source={state.window.observation_source}; "
                    + (
                        f"rebuild_window_start={state.rebuild_window_start}; "
                        f"rebuild_depth_days={(ctx.as_of - state.rebuild_window_start).days}; "
                        if state.rebuild_window_start is not None else ""
                    )
                    +
                    f"{state.window.window_reason or ''}"
                ),
            )
        )
        grouped: dict[str, list[str]] = {}
        for consequence, action in state.window.forfeited_actions:
            grouped.setdefault(consequence, []).append(action)
        for consequence, actions in grouped.items():
            # One warning per consequence, naming every ENABLED action.
            checks.append(CheckResult(
                name="forfeited_action", severity="SOFT", passed=False,
                observed=state.window.window_days,
                expected="full action window and margin",
                detail=f"{len(actions)} enabled action(s), {consequence}: "
                + "; ".join(actions),
            ))
        if state.window.inactive_forfeited:
            # Hidden and removed actions are counted, not warned.
            checks.append(CheckResult(
                name="forfeited_action_inactive", severity="INFO", passed=True,
                observed=state.window.inactive_forfeited,
                expected="not warned",
                detail=(
                    f"{state.window.inactive_forfeited} hidden or removed "
                    "action(s) with a window beyond the reporting window "
                    "and margin; not listed"
                ),
            ))
        if state.window.observation_source == "config_fallback":
            details.setdefault("anomalies", []).append(
                "observation bound fallback: "
                + (
                    state.window.window_reason
                    or "family D unavailable or incomplete"
                )
            )
    if state.rejected_rows is not None:
        # Rows the load refused are counted, never dropped silently.
        rejected = sum(state.rejected_rows.values())
        checks.append(CheckResult(
            name="load_rejected_rows", severity="SOFT", passed=rejected == 0,
            observed=rejected, expected=0,
            detail="; ".join(
                f"{table}: {count}" for table, count in sorted(state.rejected_rows.items())
            ) or "no row outside the requested window or without a date",
        ))
    if state.assertion_failure is not None:
        failed_names = {
            item.assertion for item in state.assertion_failure.failures
        }
        checks = [check for check in checks if check.name not in failed_names]
        for item in state.assertion_failure.failures:
            checks.append(
                CheckResult(
                    name=item.assertion,
                    severity=item.severity,
                    passed=False,
                    observed=item.observed,
                    expected=item.expected,
                    detail=item.detail,
                )
            )
    crashed = []
    crashed_row = getattr(lease, "crashed_run", None)
    if crashed_row and crashed_row.get("run_id"):
        # A run that wrote its exit row and left a drain lease did not crash:
        # only a taken-over run that had no exit row is listed.
        crashed_id = str(crashed_row["run_id"])
        if state.closed_runs is None or crashed_id in state.closed_runs:
            crashed.append(crashed_id)
    source = _report_source(
        ctx=ctx,
        config=config,
        sql_files_resolved=len(state.executed_sql_files),
        checks=checks,
        tables=tables,
        unknown_lag=unknown_lag,
        coverage=coverage,
        assumed_current=assumed_current,
        asset_participation=asset_participation,
        crashed_runs=crashed,
        parity=parity,
        details=details,
        budget=_budget_snapshot(state, ctx),
        skipped_reason=skipped_reason,
        handled_error=failure,
    )
    state.report_source = source
    state.report = build_report(source)
    state.report_uri = write_report(
        storage_client,
        config.buckets.report_bucket,
        state.report,
        update_latest=update_latest,
    )
    return state.report


@dataclass(frozen=True)
class _RuntimeDependencies:
    """Injectable external clients and resolved account bootstrap."""

    config: Any
    original_marts: str
    original_reporting: str
    bq_client: Any
    storage_client: Any
    fetcher: Any
    fingerprint: str
    configured: list[str]
    resolved: list[str]
    plan_account: str | None = None
    bootstrap_error: str | None = None
    # Deferred account resolution for run and backfill. It can call Google
    # Ads (MCC expansion), so the pipeline calls it only after the lease is
    # acquired; a skipped run resolves nothing. None: lists are final.
    resolve: Callable[[], Any] | None = None


def _load_runtime_dependencies(
    args: argparse.Namespace,
    run_day: date,
) -> _RuntimeDependencies:
    from google.cloud import bigquery, storage

    from pmax_pack.ads_client import (
        build_client,
        credential_fingerprint,
        resolve_accounts,
        resolve_credential_path,
    )
    from pmax_pack.config import load_config

    config = load_config(
        os.environ.get("PMAX_CONFIG", "config.yaml"),
        run_date=run_day,
    )
    original_marts = config.datasets.marts
    original_reporting = config.datasets.reporting
    if args.command == "rebuild":
        if args.target_dataset == original_marts:
            reporting = original_reporting
        elif args.target_dataset == config.datasets.marts_verify:
            reporting = config.datasets.reporting_verify
        else:
            raise ValueError(
                "rebuild: --target-dataset must be the configured marts "
                "or marts_verify dataset"
            )
        config = replace(
            config,
            datasets=replace(
                config.datasets, marts=args.target_dataset, reporting=reporting
            ),
        )
    bq_client = bigquery.Client(project=config.deployment.project)
    _widen_http_pool(bq_client)
    storage_client = storage.Client(project=config.deployment.project)
    fetcher = None
    fingerprint = "not-used"
    configured = list(config.accounts)
    resolved = list(config.accounts)
    plan_account: str | None = None
    bootstrap_error: str | None = None
    resolve: Callable[[], Any] | None = None
    # Every execution that can see the mounted credential records its
    # fingerprint, including rebuild, so the upgrade ladder can bind the ledger row to
    # the pinned secret version; "not-used" only when no credential file exists.
    secret_file = resolve_credential_path(None)
    if os.path.isfile(secret_file):
        fingerprint = credential_fingerprint(secret_file)
    if args.command in {"run", "backfill", "checkpoint"}:
        # Import gaarf only where Google Ads is called; rebuild never loads it.
        from gaarf.report_fetcher import AdsReportFetcher

        try:
            credential_path = secret_file
            if fingerprint == "not-used":
                fingerprint = credential_fingerprint(credential_path)
            ads_api = build_client(credential_path, config.api_version)
            fetcher = AdsReportFetcher(api_client=ads_api)

            def resolve(fetcher: Any = fetcher) -> Any:
                resolution = resolve_accounts(config, fetcher)
                if args.command in {"backfill", "checkpoint"}:
                    if args.account not in resolution.resolved:
                        raise ValueError(
                            f"{args.command}: --account is not in the resolved "
                            f"account set: {args.account}"
                        )
                return resolution

            if args.command in {"backfill", "checkpoint"}:
                plan_account = args.account
            if args.command == "checkpoint":
                # The reset verb checks its account before its own lease.
                resolution = resolve()
                configured = resolution.configured
                resolved = resolution.resolved
                resolve = None
        except Exception as exc:
            bootstrap_error = redact(str(exc))
            resolved = []
            resolve = None
    return _RuntimeDependencies(
        config=config,
        original_marts=original_marts,
        original_reporting=original_reporting,
        bq_client=bq_client,
        storage_client=storage_client,
        fetcher=fetcher,
        fingerprint=fingerprint,
        configured=configured,
        resolved=resolved,
        plan_account=plan_account,
        bootstrap_error=bootstrap_error,
        resolve=resolve,
    )


def _run_environment_pipeline(args: argparse.Namespace) -> int:
    """Share one bounded query pool across stages and report collectors."""
    with execution_pool(serial=bool(getattr(args, "serial", False))) as executor:
        return _run_environment_pipeline_with_pool(args, executor)


def _run_environment_pipeline_with_pool(
    args: argparse.Namespace, executor: Executor,
) -> int:
    """Construct one local or scheduled runtime from the same image and config."""
    from pmax_pack.extract import all_query_texts, backfill_plan
    from pmax_pack.ledger import Ledger, Lease, live_lease_holder
    from pmax_pack.pipeline import (
        RunContext,
        Stage,
        bind_backfill_stage,
        bind_extract_stage,
        bind_load_stage,
        bind_observe_stage,
        close_unfinished_runs,
        compute_checkpoint_hash,
        run_mode,
    )
    from pmax_pack.loader import DEFAULT_LOAD_TIMEOUT_SECONDS
    from pmax_pack.runner import (
        DEFAULT_MAXIMUM_BYTES_BILLED, AssertionFailure, InstrumentedClient,
        JobAccounting, load_manifest, run_manifest,
    )

    run_day = _run_day(args)
    # The date a run takes when no date is given; the success line compares
    # against it.
    default_day = datetime.now(timezone.utc).date()
    run_id = _run_id(args, run_day)
    dry_run = bool(getattr(args, "dry_run", False))
    pre_lease_started = monotonic()
    try:
        dependencies = _load_runtime_dependencies(args, run_day)
    except Exception as exc:
        report_uri = _write_bootstrap_failure_report(
            run_id=run_id,
            mode=args.command,
            as_of=run_day,
            dry_run=dry_run,
            error=str(exc),
        )
        if report_uri is not None:
            print(report_uri)
        return 1
    config = dependencies.config
    original_marts = dependencies.original_marts
    accounting = JobAccounting(run_id=run_id, env=config.env)
    bq_client = InstrumentedClient(dependencies.bq_client, accounting)
    storage_client = dependencies.storage_client
    if args.command == "report":
        object_name = f"reports/{config.deployment.project}/{args.run_id}.md"
        markdown = storage_client.bucket(config.buckets.report_bucket).blob(
            object_name
        ).download_as_text()
        print(markdown, end="" if markdown.endswith("\n") else "\n")
        return 1 if markdown.startswith("# FAIL:") else 0
    ledger = Ledger(
        bq_client, config.deployment.project, config.datasets.ops,
        env=config.env, run_id=run_id,
    )
    # A rebuild into both verification datasets never touches the live lease;
    # it holds one keyed by its destination, so two cannot write it at once.
    verify_rebuild = (
        args.command == "rebuild"
        and config.datasets.marts != original_marts
        and config.datasets.reporting != dependencies.original_reporting
    )
    lease = Lease(
        storage_client, config.buckets.report_bucket,
        _verify_lease_name(config.datasets.marts) if verify_rebuild else "lease.json",
    )
    state = _ExecutionState(
        executor=executor, serial=bool(getattr(args, "serial", False)),
        pre_lease_started=pre_lease_started,
        retention_config=replace(
            config,
            datasets=replace(
                config.datasets, marts=dependencies.original_marts,
                reporting=dependencies.original_reporting,
            ),
        ),
    )

    fetcher = dependencies.fetcher
    fingerprint = dependencies.fingerprint
    configured = dependencies.configured
    resolved = dependencies.resolved
    bootstrap_error = dependencies.bootstrap_error

    window_error: str | None = None
    if dry_run:
        state.window = _config_window_contract(
            config=config, as_of=run_day,
            reason="dry-run observation estimate without a billed derivation query",
        )
    # Otherwise the window is derived in prepare(), after the lease.
    transform_start = run_day - timedelta(days=config.reporting_window_days)
    try:
        transform_start = _transform_window_start(
            config, run_day,
            getattr(args, "window_start", None) if args.command == "rebuild" else None,
        )
    except ValueError as exc:
        window_error = str(exc)
    else:
        if args.command == "rebuild" and getattr(args, "window_start", None) is not None:
            state.rebuild_window_start = transform_start
    checkpoint_hash = compute_checkpoint_hash(
        all_query_texts(), config.api_version
    )
    ctx = RunContext(
        run_id=run_id,
        mode=args.command,
        as_of=run_day,
        accounts_configured=configured,
        accounts_resolved=resolved,
        image_digest=os.environ.get("PMAX_IMAGE_DIGEST", "unknown"),
        credential_fingerprint=fingerprint,
        checkpoint_hash=checkpoint_hash,
        window_start=transform_start,
        window_end=run_day,
        timezone=config.timezone_override or "per-account",
        dry_run=dry_run,
        accounting=accounting,
    )

    def _write_failure_report(error: str, *, collect: bool = True) -> None:
        _write_runtime_report(
            state=state,
            ctx=ctx,
            config=config,
            bq_client=bq_client,
            storage_client=storage_client,
            ledger=ledger,
            lease=lease,
            handled_error=error,
            collect=collect,
            update_latest=collect,
        )

    def _finish_failure(
        error: str, *, refresh: bool = True, update_latest: bool = True,
    ) -> int:
        if state.report is not None and state.report_uri is not None:
            _append_linked_exit(
                ledger, ctx, state.report, state.report_uri, error=error,
            )
            if refresh:
                _refresh_report_budget(
                    state, ctx, config, storage_client, update_latest=update_latest,
                )
            print(state.report_uri)
        return 1

    def _abort(error: str, *, terminated: bool = False) -> int:
        # Without the lease (before it, after losing it, or after its
        # settlement on SIGTERM): no collector reads live tables on this run's
        # behalf and latest.md is left to the run that holds the lease.
        _write_failure_report(error, collect=False)
        return _finish_failure(error, refresh=not terminated, update_latest=False)

    if window_error is not None:
        return _abort(window_error)

    if bootstrap_error is not None:
        return _abort(bootstrap_error)

    try:
        manifest = load_manifest(_MANIFEST_PATH)
        stage_manifests = _manifest_stages(manifest)
    except Exception as exc:
        return _abort(redact(str(exc)))

    plans_backfill = fetcher is not None and args.command in {"run", "backfill"}
    # The ladder's first-run executions take the first_run budget directly,
    # whatever the plan holds, so every execution resolves accounts and reads
    # checkpoints in prepare(), after the lease, and a skipped one queries
    # nothing.
    first_run_marker = os.environ.get("PMAX_LEASE_MODE") == "first_run"
    prepared: dict[str, Any] = {"plan": None, "planned": False}
    if fetcher is not None:
        state.rejected_rows = {}

    def plan_accounts() -> list[str]:
        if dependencies.plan_account is not None:
            return [dependencies.plan_account]
        return list(ctx.accounts_resolved)

    def compute_backfill_plan() -> None:
        prepared["plan"] = backfill_plan(
            config,
            run_day,
            ledger,
            accounts=plan_accounts(),
            checkpoint_hash=checkpoint_hash,
        )
        prepared["planned"] = True
        prepared["backfill"] = bind_backfill_stage(
            config=config,
            ledger=ledger,
            fetcher=fetcher,
            bq_client=bq_client,
            loaded_at_fn=_utc_now,
            plan_accounts=plan_accounts(),
            plan=prepared["plan"],
            lease=lease,
            now_fn=_utc_now,
            rejected_rows=state.rejected_rows,
        )

    def resolve_accounts_once(run_ctx: Any) -> None:
        if dependencies.resolve is not None and not prepared.get("resolved"):
            resolution = dependencies.resolve()
            run_ctx.accounts_configured = list(resolution.configured)
            run_ctx.accounts_resolved = list(resolution.resolved)
        prepared["resolved"] = True

    def prepare(run_ctx: Any) -> None:
        """Work that queries, run only once this execution holds the lease."""
        if not dry_run:
            # A verification rebuild owns only its own lease: it closes only
            # the run it took that lease from. A live run also closes stale
            # runs that hold no lease, the verification lease included.
            holders: list[str] = []
            if not verify_rebuild:
                try:
                    holder = live_lease_holder(
                        storage_client, config.buckets.report_bucket,
                        _verify_lease_name(config.datasets.marts_verify), _utc_now(),
                    )
                except Exception:
                    holder = None
                    sweep = False
                else:
                    sweep = True
                holders = [holder] if holder else []
            else:
                sweep = False
            state.closed_runs = close_unfinished_runs(
                ledger, run_ctx, lease, _utc_now,
                sweep_stale=sweep, other_lease_holders=holders,
            )
        resolve_accounts_once(run_ctx)
        if not dry_run:
            try:
                state.window = _window_contract(
                    bq_client,
                    project=config.deployment.project,
                    raw_dataset=config.datasets.raw,
                    ops_dataset=config.datasets.ops,
                    accounts=list(run_ctx.accounts_resolved),
                    as_of=run_day,
                    cohort_days=list(config.cohort_days),
                    restatement_margin_days=config.restatement_margin_days,
                    run_id=run_id,
                    config=config,
                )
            except Exception:
                state.window = _config_window_contract(
                    config=config, as_of=run_day, reason="window derivation failed",
                )
                raise
        if plans_backfill and not prepared["planned"]:
            compute_backfill_plan()

    staging: dict[tuple[str, date], list[dict[str, Any]]] = {}
    stages: dict[str, Any] = {}
    if fetcher is not None:
        breakdowns: dict[str, Any] = {}
        stages["extract"] = bind_extract_stage(
            fetcher=fetcher,
            staging=staging,
            loaded_at_fn=_utc_now,
            api_version=config.api_version,
            bq_client=bq_client,
            project=config.deployment.project,
            dataset=config.datasets.raw,
            location=config.deployment.bigquery_location,
            env=config.env,
            lease=lease,
            now_fn=_utc_now,
            breakdowns=breakdowns,
        )
        stages["load"] = bind_load_stage(
            bq_client=bq_client,
            staging=staging,
            project=config.deployment.project,
            dataset=config.datasets.raw,
            env=config.env,
            storage=config.storage,
            # Config has no load cap or timeout keys; pass the runtime constants.
            maximum_bytes_billed=DEFAULT_MAXIMUM_BYTES_BILLED,
            timeout_seconds=DEFAULT_LOAD_TIMEOUT_SECONDS,
            now_fn=_utc_now,
            location=config.deployment.bigquery_location,
            lease=lease,
            rejected_rows=state.rejected_rows,
            breakdowns=breakdowns,
        )

        def observe_stage(run_ctx: Any) -> Any:
            observed_at = _utc_now()
            dates = _observed_dates(
                bq_client,
                project=config.deployment.project,
                raw_dataset=config.datasets.raw,
                ctx=run_ctx,
                timezone_override=config.timezone_override,
                observed_at=observed_at,
                config=config,
            )
            bound = bind_observe_stage(
                bq_client=bq_client,
                ledger=ledger,
                project=config.deployment.project,
                raw_dataset=config.datasets.raw,
                ops_dataset=config.datasets.ops,
                report_bucket=config.buckets.report_bucket,
                observed_date_by_account=dates,
                snapshot_date=run_ctx.as_of,
                observation_days=state.window.observation_days,
                env=config.env,
            )
            return bound.fn(run_ctx)

        stages["observe"] = Stage("observe", observe_stage)

        def backfill_stage(run_ctx: Any) -> Any:
            return prepared["backfill"].fn(run_ctx)

        stages["backfill"] = Stage("backfill", backfill_stage)

    publish_decision = {
        "decision": (
            "not evaluated (dry run)" if ctx.mode == "rebuild" and ctx.dry_run
            else "not_applicable"
        ),
        "requested_as_of": ctx.as_of.isoformat(),
        "published_as_of": None,
        "allow_older_as_of": bool(getattr(args, "allow_older_as_of", False)),
    }

    def preflight(run_ctx: Any) -> dict[str, Any]:
        nonlocal publish_decision
        publish_decision = _reporting_publish_preflight(
            bq_client, config, run_ctx,
            allow_older_as_of=bool(getattr(args, "allow_older_as_of", False)),
        )
        return {"older_as_of": publish_decision}

    def renew_lease() -> None:
        # A stage of many steps renews as they complete, so a 24 h rebuild
        # never outlives its 7 h lease while it makes progress.
        lease.renew(_utc_now())

    for stage_name in ("build", "publish"):
        selected_manifest = stage_manifests[stage_name]

        def transform(
            run_ctx: Any, selected=selected_manifest, stage=stage_name,
        ) -> Any:
            if stage == "publish" and not selected.steps:
                logging.getLogger(__name__).info(
                    "publish: no reporting steps in this manifest"
                )
                return {"steps": 0, "bytes_processed": 0}
            decision = publish_decision if stage == "publish" else None
            state.executed_sql_files.update(
                str(step.sql_path) for step in selected.steps
            )
            try:
                results = run_manifest(
                    selected,
                    bq_client,
                    config,
                    run_ctx,
                    ledger,
                    dry_run=run_ctx.dry_run,
                    serial=state.serial,
                    executor=state.executor,
                    renew_lease=renew_lease,
                )
            except Exception as exc:
                if decision is not None:
                    raise _ReportingPublishFailed(exc, decision) from exc
                raise
            detail = {
                "steps": len(results),
                "bytes_processed": sum(item.bytes_processed for item in results),
            }
            if decision is not None:
                detail["older_as_of"] = decision
            return detail

        stages[stage_name] = Stage(stage_name, transform)

    def validate(run_ctx: Any) -> None:
        selected = stage_manifests["validate"]
        state.executed_sql_files.update(str(step.sql_path) for step in selected.steps)
        try:
            run_manifest(
                selected,
                bq_client,
                config,
                run_ctx,
                ledger,
                dry_run=run_ctx.dry_run,
                serial=state.serial,
                executor=state.executor,
                renew_lease=renew_lease,
            )
        except AssertionFailure as exc:
            state.assertion_failure = exc
            raise

    stages["validate"] = Stage("validate", validate)

    def report_stage(run_ctx: Any) -> dict[str, int]:
        # Reserve this row before rendering so the final timing snapshot changes
        # values, not the body line count persisted in this stage's detail.
        run_ctx.timings.setdefault("stages", {})["report"] = None
        written_report = _write_runtime_report(
            state=state,
            ctx=run_ctx,
            config=config,
            bq_client=bq_client,
            storage_client=storage_client,
            ledger=ledger,
            lease=lease,
        )
        if written_report is None:
            return {}
        return {"report_body_lines": len(written_report.markdown.splitlines())}

    stages["report"] = Stage("report", report_stage)

    failure_report: dict[str, bool] = {"written": False}

    def on_failure(exc: BaseException) -> None:
        # Write the failure report while this run still holds the lease.
        _write_failure_report(redact(str(exc)))
        failure_report["written"] = True

    try:
        status = run_mode(
            args.command,
            stages,
            ctx,
            ledger,
            lease,
            preflight=(
                Stage("preflight", preflight)
                if ctx.mode == "rebuild" and not ctx.dry_run else None
            ),
            now_fn=_utc_now,
            monotonic_fn=monotonic,
            has_pending_backfill=first_run_marker,
            prepare=prepare,
            on_failure=on_failure,
        )
    except (Exception, RunTerminated) as exc:
        error = redact(str(exc))
        terminated = isinstance(exc, RunTerminated) or TERMINATION.stopping
        if terminated:
            logging.getLogger(__name__).error(
                "SIGTERM received: run %s failed, lease settled", run_id,
            )
        if failure_report["written"] and not terminated:
            return _finish_failure(error)
        return _abort(error, terminated=terminated)

    if status == "SKIPPED":
        _write_runtime_report(
            state=state,
            ctx=ctx,
            config=config,
            bq_client=bq_client,
            storage_client=storage_client,
            ledger=ledger,
            lease=lease,
            skipped_reason="lease held",
        )
    if state.report is None or state.report_uri is None:
        raise RuntimeError("pipeline reached exit without a validation report")
    _append_linked_exit(ledger, ctx, state.report, state.report_uri)
    _refresh_report_budget(state, ctx, config, storage_client)
    print(state.report_uri)
    if (
        status == "SUCCESS"
        and args.command == "run"
        and not ctx.dry_run
        and run_day == default_day
        and state.report.exit_code == 0
        and state.report.status == "PASS"
    ):
        # Only after the linked SUCCESS row with its report link is in
        # the ledger; never on a skip, a failure, a rebuild, a dry run or a
        # run for an explicitly given older date.
        _emit_daily_success(ctx)
    return state.report.exit_code


def _retention_drift(
    client: Any, config: Any, run_id: str,
) -> tuple[list[str], list[str], list[str]]:
    """Audit options during reporting, after the daily load's orphan sweep.

    Returns the drift that keeps more than the contract, the drift that
    deletes history (including dataset default expirations read through
    free metadata calls), and the unavailable readers.
    """
    from pmax_pack.retention import (
        drift_messages, history_loss_messages, metadata_messages,
        read_dataset_defaults, read_table_options,
    )
    from pmax_pack.runner import load_manifest

    manifest = load_manifest(_MANIFEST_PATH)
    live = read_table_options(
        client, config, run_id, best_effort=True, read_timeout=_read_timeout,
    )
    unavailable = metadata_messages(live)
    try:
        defaults: dict[str, Any] | None = read_dataset_defaults(client, config)
    except Exception as exc:
        defaults = None
        unavailable.append("dataset defaults: " + redact(str(exc)))
    return (
        drift_messages(config, manifest, live, include_history_loss=False),
        history_loss_messages(config, manifest, live, defaults),
        unavailable,
    )


def _retention(args: argparse.Namespace) -> int:
    """Preview retention or apply only with the ladder's explicit confirmation."""
    from pmax_pack.retention import (
        alter_statements, apply_retention, assert_record_holds, assert_table_expirations,
        changes_sha256, check_lease_free, check_live_operator_and_idle, confirmation_value,
        dataset_default_drift, read_dataset_options,
        read_table_options, retention_changes, rollback_deadline_messages, rollback_header,
        rollback_statements, time_travel_evidence, time_travel_summary,
    )
    from pmax_pack.runner import load_manifest

    if args.rollback is not None:
        print(rollback_header(args.rollback))
        for statement in rollback_statements(args.rollback):
            print(statement)
        return 0
    if args.apply and (args.record is None or not args.digest):
        raise ValueError("retention --apply requires --record and --digest")
    if args.apply and not (args.phase_88_record or args.clearing_migration_record):
        raise ValueError(
            "retention --apply requires --phase-88-record or --clearing-migration-record"
        )
    launch = {
        "run_day": args.run_day or None,
        "population_run_id": args.population_run_id or None,
        "population_t": args.population_t or None,
    }
    if args.apply and args.anchor_rehearsal_required == "1" and not all(launch.values()):
        raise ValueError(
            "retention --apply on an upgrade requires --run-day, --population-run-id and "
            "--population-t: the launch's values its twin proof is checked against"
        )
    run_day = _run_day(args)
    dependencies = _load_runtime_dependencies(args, run_day)
    config = dependencies.config
    run_id = _run_id(args, run_day)
    manifest = load_manifest(_MANIFEST_PATH)
    target = args.target_dataset

    def show_plan(live: Any, datasets: Any, changes: Any) -> None:
        print(f"retention confirmation: {confirmation_value(config)}")
        for change in changes:
            print(f"{change.table}: {change.before} -> {change.after}")
        try:
            statements = alter_statements(changes)
            assert_table_expirations(config, manifest, live, target_dataset=target)
        except ValueError:
            print("never-expire guard: FAIL")
            raise
        print("never-expire guard: PASS")
        defaults = dataset_default_drift(config, datasets, target_dataset=target)
        print("dataset default guard: " + ("FAIL" if defaults else "PASS"))
        for message in defaults:
            print(message)
        if defaults:
            raise ValueError("retention dataset default guard refused")
        hours, sources = time_travel_evidence(config, datasets, target_dataset=target)
        undo_hours = min(hours.values())
        print(
            f"retention rollback deadline: ALTER timestamp + {undo_hours}h; "
            + time_travel_summary(hours, sources)
        )
        for statement in statements:
            print(statement)
        shown = changes_sha256(
            changes, confirmed=confirmation_value(config), target_dataset=target, undo_hours=undo_hours,
        )
        print(f"retention changes sha256: {shown}")

    if args.apply:
        record = apply_retention(
            dependencies.bq_client, config, manifest,
            confirmed=args.confirmed, record_path=args.record, digest=args.digest,
            phase_88_record=args.phase_88_record, run_id=run_id,
            phase_88_record_sha256=args.phase_88_record_sha256,
            target_dataset=target, show_plan=show_plan,
            review_record=args.review_record,
            review_record_sha256=args.review_record_sha256,
            shown_changes_sha256=args.shown_changes_sha256,
            launch_day=args.launch_day,
            clearing_migration_record=args.clearing_migration_record,
            storage_client=dependencies.storage_client,
            anchor_required=(
                None if args.anchor_rehearsal_required is None
                else args.anchor_rehearsal_required == "1"
            ),
            **launch,
        )
        for message in rollback_deadline_messages(record):
            print(message)
    else:
        if args.record is not None and target is None:
            check_live_operator_and_idle(config)
            check_lease_free(dependencies.storage_client, config, datetime.now(timezone.utc))
        live = read_table_options(dependencies.bq_client, config, run_id, target_dataset=target)
        datasets = read_dataset_options(dependencies.bq_client, config, target_dataset=target)
        changes = retention_changes(config, manifest, live, target_dataset=target)
        show_plan(live, datasets, changes)
        if args.record is not None and target is None:
            assert_record_holds(args.record, changes)
    return 0


def _checkpoint(args: argparse.Namespace) -> int:
    """Reset one chunk through the audited pipeline lease lifecycle."""
    from pmax_pack.extract import all_query_texts
    from pmax_pack.ledger import Ledger, Lease
    from pmax_pack.pipeline import RunContext, Stage, compute_checkpoint_hash, run_stages

    run_day = _run_day(args)
    dependencies = _load_runtime_dependencies(args, run_day)
    if dependencies.bootstrap_error:
        raise RuntimeError(dependencies.bootstrap_error)
    if args.account not in dependencies.resolved:
        raise ValueError("checkpoint: --account is not in the resolved account set")
    config = dependencies.config
    run_id = _run_id(args, run_day)
    from pmax_pack.runner import InstrumentedClient, JobAccounting

    # The reset script goes through the tracked client, so a SIGTERM cancels
    # it and the lease drains instead of being released under it.
    accounting = JobAccounting(run_id=run_id, env=config.env)
    accounting.set_stage("checkpoint")
    ledger = Ledger(
        InstrumentedClient(dependencies.bq_client, accounting),
        config.deployment.project, config.datasets.ops,
        env=config.env, run_id=run_id,
    )
    lease = Lease(
        dependencies.storage_client, config.buckets.report_bucket, "lease.json",
    )
    ctx = RunContext(
        run_id=run_id,
        mode="checkpoint",
        as_of=run_day,
        accounts_configured=dependencies.configured,
        accounts_resolved=dependencies.resolved,
        image_digest=os.environ.get("PMAX_IMAGE_DIGEST", "unknown"),
        credential_fingerprint=dependencies.fingerprint,
        checkpoint_hash=compute_checkpoint_hash(all_query_texts(), config.api_version),
        window_start=_transform_window_start(config, run_day, None),
        window_end=run_day,
        timezone=config.timezone_override or "per-account",
        dry_run=False,
    )
    stage = Stage(
        "checkpoint",
        lambda ctx: ledger.reset_checkpoint(
            args.account, args.chunk, ctx.run_id, now=_utc_now(),
        ),
    )
    status = run_stages(
        [stage], ctx, ledger, lease, now_fn=_utc_now, lease_mode="run",
    )
    if status == "SKIPPED":
        raise RuntimeError("checkpoint reset: lease held")
    return 0


def _probe(args: argparse.Namespace) -> int:
    from pmax_pack.ads_client import probe
    from pmax_pack.config import DEFAULT_API_VERSION

    if not args.credential_file or not args.account:
        print(
            "probe: --credential-file and --account are required",
            file=sys.stderr,
        )
        return 2
    row = probe(args.credential_file, args.account, DEFAULT_API_VERSION)
    print(json.dumps(row, default=str))
    return 0


def _parity(args: argparse.Namespace) -> int:
    from pmax_pack.parity import cli_main

    return cli_main(source=args.source, account=args.account, run_date=args.date)


HANDLERS: dict[str, Callable[[argparse.Namespace], int]] = {
    "run": _pipeline,
    "backfill": _pipeline,
    "rebuild": _pipeline,
    "parity": _parity,
    "report": _pipeline,
    "probe": _probe,
    "checkpoint": _checkpoint,
    "retention": _retention,
}


@contextmanager
def _sigterm_raises() -> Iterator[None]:
    """Turn the first SIGTERM into RunTerminated in the main thread.

    Cloud Run sends SIGTERM on cancel and at the task timeout, then SIGKILL
    after about 10 s. The handler only sets flags (``termination.on_sigterm``:
    no I/O, no logging); inside a critical section the exception waits until
    the section ends. A second SIGTERM, or one after the run's settlement
    began, is ignored. Outside the main thread no handler can be installed.
    """
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    TERMINATION.reset()

    def handler(signum: int, frame: Any) -> None:
        on_sigterm()

    previous = signal.signal(signal.SIGTERM, handler)
    TERMINATION.installed = True
    try:
        yield
    finally:
        TERMINATION.installed = False
        signal.signal(signal.SIGTERM, previous)


def _flush_outputs() -> None:
    """Flush the streams and every logger's handlers before ``os._exit``."""
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.flush()
        except Exception:
            pass
    loggers = [logging.getLogger()] + [
        item for item in list(logging.Logger.manager.loggerDict.values())
        if isinstance(item, logging.Logger)
    ]
    for logger in loggers:
        for log_handler in logger.handlers:
            try:
                log_handler.flush()
            except Exception:
                pass


def _exit_now(code: int) -> None:
    """Leave without joining worker threads.

    After SIGTERM, pool workers may still sit in a BigQuery or Google Ads
    wait. Interpreter shutdown joins every executor thread (the
    concurrent.futures atexit hook), which would run past the 10 s SIGKILL
    grace. By now the exit row is written and the lease is released or set to
    drain, so ``os._exit`` is the intended way out.
    """
    os._exit(code)


def main(argv: list[str] | None = None) -> int:
    install_redaction()
    parser = _build_parser()
    args = parser.parse_args(argv)
    if not args.command:
        parser.print_help()
        return 2
    log = logging.getLogger("pmax_pack.cli")
    try:
        handler = HANDLERS[args.command]
        with _sigterm_raises():
            code = handler(args)
    except (Exception, RunTerminated) as exc:
        log.error(redact(str(exc)))
        log.debug(redact(traceback.format_exc()))
        code = 1
    if TERMINATION.stopping:
        code = code or 1
        _flush_outputs()
        _exit_now(code)
    # Returning instead (no SIGTERM, or a test's stand-in for the hard exit):
    # an in-process caller never inherits a set stop flag or job registry.
    TERMINATION.reset()
    return code


if __name__ == "__main__":
    raise SystemExit(main())
