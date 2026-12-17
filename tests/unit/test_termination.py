"""SIGTERM paths of the run engine: every exit inside Cloud Run's grace.

Each signal test raises a real SIGTERM in this process with the CLI's handler
installed, so the signal reaches the code at whatever wait or write it is in.
One test runs a child process to prove the hard exit skips the thread join.
"""
from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import textwrap
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from fakes import FakeBlob, FakeBQClient
from pmax_pack import cli
from pmax_pack.ledger import Ledger, Lease, LeaseLost
from pmax_pack.pipeline import RunContext, Stage, close_unfinished_runs, run_stages
from pmax_pack.termination import (
    STATE,
    RunTerminated,
    cancel_tracked,
    track_job,
    unfinished_jobs,
)

NOW = datetime(2026, 8, 26, 12, 0, 0, tzinfo=timezone.utc)


def _submission(timeout: float = 300):
    """The record a submission leaves for ``track_job``."""
    from pmax_pack.termination import Submission

    return Submission(timeout, False)
BOUND_SECONDS = 5


def _own_load_pool(monkeypatch) -> ThreadPoolExecutor:
    """Give the loader a pool of this test's own.

    A test that leaves load workers blocked at SIGTERM releases them at its
    end and shuts this pool down with ``wait=True``: a worker still finishing
    its load after the next test's reset would put its job on that test's
    registry.
    """
    from pmax_pack import loader

    pool = ThreadPoolExecutor(max_workers=loader.POOL_SIZE, thread_name_prefix="pmax-load")
    monkeypatch.setattr(loader, "_LOAD_POOL", pool)
    return pool


def _sigterm() -> None:
    os.kill(os.getpid(), signal.SIGTERM)
    # The handler runs at the next bytecode boundary of the main thread.
    for _ in range(1000):
        pass


def _ctx(run_id: str = "r1") -> RunContext:
    return RunContext(
        run_id=run_id, mode="run", as_of=date(2026, 8, 26),
        accounts_configured=["1234567890"], accounts_resolved=["1234567890"],
        image_digest="sha256:abc", credential_fingerprint="deadbeef0123",
        checkpoint_hash="hash1", window_start=date(2026, 5, 28),
        window_end=date(2026, 8, 26), timezone="UTC", dry_run=False,
    )


def _rows(bq_client, table):
    return [row for target, rows in bq_client.inserts
            if target.rsplit(".", 1)[-1] == table for row in rows]


def _lease_body(store, name="lease.json"):
    return json.loads(store[name]["data"])


def _terminated(ctx):
    """A stage reached by SIGTERM: the handler's flag plus its exception."""
    STATE.stopping = True
    raise RunTerminated("terminated by SIGTERM (cancel or task timeout)")


class _Job:
    def __init__(self, job_id: str, *, result=None):
        self.job_id, self.location, self.state = job_id, "EU", "RUNNING"
        self._result = result

    def result(self, timeout=None):
        if isinstance(self._result, BaseException):
            raise self._result
        return []


class _CancelClient:
    def __init__(self, cost=None):
        self.cancels: list[tuple[str, object, float]] = []
        self._cost = cost

    def cancel_job(self, job_id, location=None, retry="default", timeout=None):
        self.cancels.append((job_id, retry, timeout))
        if self._cost is not None:
            self._cost()


def test_handler_outside_the_main_thread_installs_nothing():
    seen = []

    def body():
        before = signal.getsignal(signal.SIGTERM)
        with cli._sigterm_raises():
            seen.append(signal.getsignal(signal.SIGTERM) is before)

    worker = threading.Thread(target=body)
    worker.start()
    worker.join(timeout=10)
    assert seen == [True]


def test_run_manifest_without_an_executor_returns_inside_the_bound(tmp_path):
    """run_manifest's own pool is shut down without joining the worker."""
    from pmax_pack.runner import run_manifest
    from fakes import ControlledClient, RecordingLedger
    from test_runner import _graph
    from test_runner import config as config_fixture, ctx as ctx_fixture

    release = threading.Event()
    started = threading.Event()

    def execute(name):
        started.set()
        release.wait(timeout=30)
        return []

    timer = threading.Thread(
        target=lambda: started.wait(10) and os.kill(os.getpid(), signal.SIGTERM),
    )
    began = time.monotonic()
    try:
        with cli._sigterm_raises():
            timer.start()
            with pytest.raises(RunTerminated):
                run_manifest(
                    _graph(tmp_path, {"slow": []}), ControlledClient(execute),
                    config_fixture.__wrapped__(), ctx_fixture.__wrapped__(),
                    RecordingLedger(),
                )
        assert time.monotonic() - began < BOUND_SECONDS
        assert not release.is_set()
    finally:
        release.set()
        timer.join(timeout=10)


def test_sigterm_during_flush_staged_drains_for_the_loads_still_in_their_rpc(
    monkeypatch, storage_client, storage_store,
):
    """The instrumented client and a real Lease.

    Two entity loads sit inside their submission RPC when SIGTERM arrives.
    Everything is asserted before those RPCs are released, as ``os._exit``
    would leave it: flush_staged returned inside the bound, no job could be
    cancelled yet, no worker renewed the lease after the signal, the marker
    was never loaded, and the settled lease is kept for the loads' 300 s job
    timeout plus 60 s instead of 120 s.
    """
    from pmax_pack.loader import flush_staged
    from pmax_pack.pipeline import settle_lease
    from pmax_pack.runner import InstrumentedClient, JobAccounting
    from fakes import SwapRunningBQ

    release = threading.Event()
    in_rpc = threading.Semaphore(0)
    cancelled: list[str] = []

    class BlockingBQ(SwapRunningBQ):
        def load_table_from_file(self, file_obj, destination, job_config=None, **kwargs):
            job = super().load_table_from_file(file_obj, destination, job_config, **kwargs)
            job.job_id = f"load-{len(self.loads)}"
            in_rpc.release()
            release.wait(timeout=30)
            return job

        def cancel_job(self, job_id, location=None, retry="default", timeout=None):
            cancelled.append(job_id)

    pool = _own_load_pool(monkeypatch)
    raw = BlockingBQ()
    client = InstrumentedClient(raw, JobAccounting(run_id="r1", env="prod"))
    lease = Lease(storage_client, "report-bucket", "lease.json")
    assert lease.acquire("r1", "run", NOW)
    generation = storage_store["lease.json"]["generation"]
    clock = iter(NOW + timedelta(seconds=10 * n) for n in range(1, 1000))
    day = NOW.date()
    staging = {
        (table, day): [{"account_id": 1, "snapshot_date": day.isoformat()}]
        for table in ("entities_customer", "entities_campaign", "entities_asset_group")
    }

    def signal_when_both_loads_are_in_flight():
        for _ in range(2):
            in_rpc.acquire(timeout=10)
        os.kill(os.getpid(), signal.SIGTERM)

    timer = threading.Thread(target=signal_when_both_loads_are_in_flight)
    began = time.monotonic()
    try:
        with cli._sigterm_raises():
            timer.start()
            with pytest.raises(RunTerminated):
                flush_staged(
                    client, staging, project="example-project", dataset="pmax_raw",
                    window_start=day, before_swap=lambda: lease.renew(next(clock)),
                )
        assert time.monotonic() - began < BOUND_SECONDS
        # The two pre-signal renewals ran; nothing wrote the lease after it.
        assert storage_store["lease.json"]["generation"] - generation <= 2
        assert not any("entities_customer" in load["destination"] for load in raw.loads)
        settle_lease(
            Ledger(FakeBQClient(), "example-project", "pmax_ops", now_fn=lambda: NOW),
            lease, "r1", lambda: NOW,
        )
        assert cancelled == []
        body = _lease_body(storage_store)
        assert body["run_id"] == "r1"
        assert body["expires_at"] == (NOW + timedelta(seconds=360)).isoformat()
    finally:
        release.set()
        timer.join(timeout=10)
        pool.shutdown(wait=True)


def test_sigterm_in_a_fact_landing_load_through_the_load_stage(
    monkeypatch, storage_client, storage_store,
):
    """A real RowSpool fact swap through bind_load_stage.

    SIGTERM arrives while the landing load is in its RPC: the stage stops
    inside the bound, the swap is never submitted, the borrowed spool stays
    open for the worker that still holds it, and the lease would drain for
    the load's job timeout plus 60 s.
    """
    from pmax_pack.extract import RowSpool
    from pmax_pack.pipeline import bind_load_stage
    from pmax_pack.runner import InstrumentedClient, JobAccounting
    from pmax_pack.termination import drain_seconds
    from fakes import SwapRunningBQ

    release, in_rpc = threading.Event(), threading.Event()

    class BlockingBQ(SwapRunningBQ):
        def load_table_from_file(self, file_obj, destination, job_config=None, **kwargs):
            job = super().load_table_from_file(file_obj, destination, job_config, **kwargs)
            in_rpc.set()
            release.wait(timeout=30)
            return job

    pool = _own_load_pool(monkeypatch)
    raw = BlockingBQ()
    client = InstrumentedClient(raw, JobAccounting(run_id="r1", env="prod"))
    ctx = _ctx()
    spool = RowSpool()
    spool.append({"account_id": 1, "campaign_id": 2, "date": ctx.window_end.isoformat()})
    staging = {("volume_campaign", ctx.window_end): spool}
    stage = bind_load_stage(
        bq_client=client, staging=staging, project="example-project",
        dataset="pmax_raw", storage="incremental", now_fn=lambda: NOW,
    )
    timer = threading.Thread(
        target=lambda: in_rpc.wait(10) and os.kill(os.getpid(), signal.SIGTERM),
    )
    began = time.monotonic()
    try:
        with cli._sigterm_raises():
            timer.start()
            with pytest.raises(RunTerminated):
                stage.fn(ctx)
        assert time.monotonic() - began < BOUND_SECONDS
        assert not spool.file.closed
        # The fake keeps the text of each statement sent: no delete may follow
        # the termination.
        assert not any("DELETE FROM" in query["sql"] for query in raw.queries)
        assert drain_seconds() == 360
    finally:
        release.set()
        timer.join(timeout=10)
        pool.shutdown(wait=True)
        spool.close()


def _signal_on(monkeypatch, cls, method, when):
    """Raise SIGTERM inside ``cls.method`` (a lease write or a ledger insert)."""
    original = getattr(cls, method)

    def wrapped(self, *args, **kwargs):
        result = original(self, *args, **kwargs)
        if when(self, args, kwargs):
            _sigterm()
        return result

    monkeypatch.setattr(cls, method, wrapped)


@pytest.mark.parametrize("moment", ["acquire", "renew"])
def test_sigterm_inside_a_lease_write_drains_the_lease_under_this_run(
    monkeypatch, bq_client, storage_client, storage_store, moment,
):
    """The write finishes, the signal is raised after it, and the
    lease is rewritten with the drain expiry under this run's id."""
    calls = {"upload": 0}

    def when_upload(blob, args, kwargs):
        calls["upload"] += 1
        return (moment == "acquire" and calls["upload"] == 1) or (
            moment == "renew" and calls["upload"] == 2
        )

    _signal_on(monkeypatch, FakeBlob, "upload_from_string", when_upload)
    ledger = Ledger(bq_client, "example-project", "pmax_ops", now_fn=lambda: NOW)
    lease = Lease(storage_client, "report-bucket", "lease.json")
    times = [NOW + timedelta(seconds=10 * n) for n in range(1000)]
    clock = iter(times)
    ran = []
    with cli._sigterm_raises():
        with pytest.raises(RunTerminated):
            run_stages(
                [Stage("extract", lambda c: ran.append("extract"))],
                _ctx(), ledger, lease, now_fn=lambda: next(clock),
            )
    body = _lease_body(storage_store)
    assert body["run_id"] == "r1"
    assert datetime.fromisoformat(body["expires_at"]) - times[0] <= timedelta(minutes=10)
    events = [row["event"] for row in _rows(bq_client, "lease_events")]
    assert events[-1] == "RENEWED" and "RELEASED" not in events
    exits = [row for row in _rows(bq_client, "runs") if row["event"] == "EXITED"]
    assert ran == [] and exits[-1]["status"] == "FAILED"
    assert "SIGTERM" in exits[-1]["error"]


def test_sigterm_at_the_release_moment_is_ignored_and_the_run_stays_success(
    monkeypatch, bq_client, storage_client, storage_store,
):
    """At the engine: settlement began, so the signal changes nothing."""
    _signal_on(monkeypatch, FakeBlob, "delete", lambda *a: True)
    ledger = Ledger(bq_client, "example-project", "pmax_ops", now_fn=lambda: NOW)
    lease = Lease(storage_client, "report-bucket", "lease.json")
    with cli._sigterm_raises():
        status = run_stages(
            [Stage("extract", lambda c: None)], _ctx(), ledger, lease,
            now_fn=lambda: NOW,
        )
        assert signal.getsignal(signal.SIGTERM) is signal.SIG_IGN
    assert status == "SUCCESS"
    assert STATE.stopping is False
    assert "lease.json" not in storage_store
    exits = [row for row in _rows(bq_client, "runs") if row["event"] == "EXITED"]
    assert [row["status"] for row in exits] == ["SUCCESS"]
    assert [row["event"] for row in _rows(bq_client, "lease_events")][-1] == "RELEASED"


def test_sigterm_inside_the_run_started_insert_still_writes_the_exit_row(
    monkeypatch, bq_client, storage_client, storage_store,
):
    _signal_on(
        monkeypatch, FakeBQClient, "insert_rows_json",
        lambda client, args, kwargs: args[0].endswith(".runs")
        and args[1][0].get("event") == "STARTED",
    )
    ledger = Ledger(bq_client, "example-project", "pmax_ops", now_fn=lambda: NOW)
    lease = Lease(storage_client, "report-bucket", "lease.json")
    with cli._sigterm_raises():
        with pytest.raises(RunTerminated):
            run_stages([Stage("extract", lambda c: None)], _ctx(), ledger, lease,
                       now_fn=lambda: NOW)
    runs = _rows(bq_client, "runs")
    assert [row["event"] for row in runs] == ["STARTED", "EXITED"]
    assert runs[-1]["status"] == "FAILED"
    assert _lease_body(storage_store)["expires_at"] == (NOW + Lease.DRAIN).isoformat()


def test_a_second_run_is_refused_during_the_drain_and_takes_over_after(
    bq_client, storage_client, storage_store,
):
    """Refused inside the 120 s window, takeover after it, and
    the run that took over closes the dead run."""
    ledger = Ledger(bq_client, "example-project", "pmax_ops", now_fn=lambda: NOW)
    first = Lease(storage_client, "report-bucket", "lease.json")
    with pytest.raises(RunTerminated):
        run_stages([Stage("load", _terminated)], _ctx("r1"), ledger, first,
                   now_fn=lambda: NOW)
    assert _lease_body(storage_store)["run_id"] == "r1"
    STATE.reset()

    during = NOW + Lease.DRAIN - timedelta(seconds=1)
    second = Lease(storage_client, "report-bucket", "lease.json")
    assert run_stages([Stage("load", lambda c: None)], _ctx("r2"), ledger, second,
                      now_fn=lambda: during) == "SKIPPED"
    assert _lease_body(storage_store)["run_id"] == "r1"

    after = NOW + Lease.DRAIN + timedelta(seconds=1)
    third = Lease(storage_client, "report-bucket", "lease.json")
    # The dead run as the ledger shows it when its exit row never landed.
    ledger.unfinished_runs = lambda: [{"run_id": "r1", "event_ts": NOW, "mode": "run"}]
    closed: list[str] = []

    def prepare(ctx):
        closed.extend(close_unfinished_runs(ledger, ctx, third, lambda: after))

    assert run_stages([Stage("load", lambda c: None)], _ctx("r3"), ledger, third,
                      now_fn=lambda: after, prepare=prepare) == "SUCCESS"
    assert closed == ["r1"]
    takeover = [row for row in _rows(bq_client, "lease_events")
                if row["event"] == "TAKEOVER"]
    assert [row["prior_run_id"] for row in takeover] == ["r1"]
    assert "lease.json" not in storage_store


def test_cancels_share_one_three_second_budget_without_retries():
    """One shared wall-clock budget, retry=None, no reload or poll."""
    clock = [100.0]

    def spend():
        clock[0] += 1.4

    client = _CancelClient(cost=spend)
    jobs = [_Job(f"job-{n}") for n in range(4)]
    for job in jobs:
        track_job(client, job, _submission())
    cancel_tracked(monotonic=lambda: clock[0])
    assert [job_id for job_id, _, _ in client.cancels] == ["job-0", "job-1", "job-2"]
    assert all(retry is None for _, retry, _ in client.cancels)
    # Plain numbers: the BigQuery client sends the timeout as header text.
    assert [round(timeout, 1) for _, _, timeout in client.cancels] == [3.0, 1.6, 0.2]


def test_a_job_registered_after_sigterm_is_cancelled_at_registration():
    """A submission whose RPC returns after the sweep stops itself."""
    client = _CancelClient()
    STATE.stopping = True
    with pytest.raises(RunTerminated):
        track_job(client, _Job("late"), _submission())
    assert client.cancels == [("late", None, 2.0)]


def test_no_submission_after_sigterm_on_any_path():
    """The same through run_query and the instrumented query and load."""
    from google.cloud import bigquery

    from pmax_pack.runner import InstrumentedClient, JobAccounting, run_query

    raw = FakeBQClient()
    client = InstrumentedClient(raw, JobAccounting(run_id="r1", env="prod"))
    client.query("SELECT 1").result()
    STATE.stopping = True
    with pytest.raises(RunTerminated):
        run_query(raw, "SELECT 2", {}, 1, False, None, {"app": "pmax"})
    with pytest.raises(RunTerminated):
        client.query("SELECT 3")
    with pytest.raises(RunTerminated):
        client.load_table_from_file(
            iter([]), "p.d.t", job_config=bigquery.LoadJobConfig(),
        )
    assert raw.queries == ["SELECT 1"]
    assert not any(call[0] == "load_table_from_file" for call in raw.calls)


def test_the_retry_closure_checks_the_stop_flag_before_resubmitting():
    from pmax_pack.runner import InstrumentedClient, JobAccounting

    raw = FakeBQClient()
    client = InstrumentedClient(raw, JobAccounting(run_id="r1", env="prod"))
    resubmitted: list[str] = []
    original = raw.query

    def query(sql, **kwargs):
        job = original(sql, **kwargs)
        job._retry_do_query = lambda: resubmitted.append(sql) or job
        return job

    raw.query = query
    job = client.query("SELECT 1")
    STATE.stopping = True
    with pytest.raises(RunTerminated):
        job._retry_do_query()
    assert resubmitted == []


def test_renew_after_sigterm_is_refused_and_drain_retries_once(
    storage_client, storage_store,
):
    """No renewal after the signal; a stale generation is re-read."""
    lease = Lease(storage_client, "report-bucket", "lease.json")
    assert lease.acquire("r1", "run", NOW)
    STATE.stopping = True
    with pytest.raises(RunTerminated):
        lease.renew(NOW + timedelta(minutes=1))
    assert storage_store["lease.json"]["generation"] == 1
    # Another writer of this run's object moved the generation on.
    storage_store["lease.json"]["generation"] = 7
    lease.drain(NOW)
    assert _lease_body(storage_store)["expires_at"] == (NOW + Lease.DRAIN).isoformat()
    assert lease.generation == 8
    # Another run's object is never overwritten.
    storage_store["lease.json"]["data"] = json.dumps({"run_id": "r9", "expires_at": "x"})
    storage_store["lease.json"]["generation"] = 20
    with pytest.raises(LeaseLost):
        lease.drain(NOW)
    assert _lease_body(storage_store)["run_id"] == "r9"


@pytest.mark.parametrize("outcome", ["clean", "timed_out"])
def test_outside_sigterm_an_unfinished_job_drains_and_a_clean_job_releases(
    bq_client, storage_client, storage_store, outcome,
):
    """A job left open by a client timeout keeps the lease 120 s;
    a job whose result returned leaves the registry in its finally."""
    from pmax_pack.runner import run_query

    client = _CancelClient()
    client.query = lambda sql, **k: _Job(
        "job-1", result=TimeoutError("client wait ended") if outcome == "timed_out" else None,
    )
    ledger = Ledger(bq_client, "example-project", "pmax_ops", now_fn=lambda: NOW)
    lease = Lease(storage_client, "report-bucket", "lease.json")

    def stage(ctx):
        from pmax_pack.runner import InstrumentedClient, JobAccounting

        run_query(InstrumentedClient(client, JobAccounting(run_id="r1", env="prod")),
                  "CREATE TABLE t AS SELECT 1", {}, 1, False, 5, {"app": "pmax"})

    if outcome == "clean":
        assert run_stages([Stage("score", stage)], _ctx(), ledger, lease,
                          now_fn=lambda: NOW) == "SUCCESS"
        assert unfinished_jobs() == 0
        assert "lease.json" not in storage_store
    else:
        with pytest.raises(TimeoutError):
            run_stages([Stage("score", stage)], _ctx(), ledger, lease, now_fn=lambda: NOW)
        assert [job_id for job_id, _, _ in client.cancels] == ["job-1"]
        assert unfinished_jobs() == 1
        body = _lease_body(storage_store)
        assert body["run_id"] == "r1"
        assert body["expires_at"] == (NOW + Lease.DRAIN).isoformat()


def test_main_resets_the_stop_flag_and_the_registry(monkeypatch, _reset_termination_state):
    """An in-process caller never inherits a set flag."""
    def handler(args):
        track_job(_CancelClient(), _Job("open"), _submission())
        STATE.stopping = True
        return 0

    monkeypatch.setitem(cli.HANDLERS, "probe", handler)
    assert cli.main(["probe"]) == 1
    assert _reset_termination_state == [1]
    assert STATE.stopping is False
    assert unfinished_jobs() == 0


def test_parity_settles_through_the_shared_helper_on_sigterm(
    monkeypatch, bq_client, storage_client, storage_store,
):
    """Parity drains the lease and skips the scratch cleanup."""
    from pmax_pack import parity

    config = SimpleNamespace(
        accounts=["1110001110"], api_version="v25",
        deployment=SimpleNamespace(project="fixture-project", bigquery_location="EU"),
        datasets=SimpleNamespace(
            parity_scratch="pmax_parity_scratch",
            parity_scratch_bq="pmax_parity_scratch_bq",
            marts="pmax_marts",
        ),
        tolerances=SimpleNamespace(parity=0.01),
    )
    cleaned: list[bool] = []
    monkeypatch.setattr(parity, "_ensure_scratch_dataset", lambda *a, **k: None)
    monkeypatch.setattr(parity, "load_google_inputs_live", lambda **k: _terminated(None))
    monkeypatch.setattr(parity, "cleanup_scratch", lambda *a, **k: cleaned.append(True))
    ledger = Ledger(bq_client, "example-project", "pmax_ops", now_fn=lambda: NOW)
    lease = Lease(storage_client, "report-bucket", "lease.json")
    with pytest.raises(RunTerminated):
        parity.run_live_parity(
            config=config, bq_client=object(), ledger=ledger, lease=lease,
            account="1110001110", run_date=date(2026, 8, 25),
            image_digest="sha256:fixture",
        )
    assert cleaned == []
    assert _lease_body(storage_store)["run_id"] == "parity-1110001110-2026-08-25"
    events = [row["event"] for row in _rows(bq_client, "lease_events")]
    assert events == ["ACQUIRED", "RENEWED"]


class _SigtermOnBlockedQuery:
    """A raw BigQuery fake whose matching query blocks in its job wait; a
    timer sends SIGTERM once a job is blocked. Records cancels and configs."""

    def __init__(self, raw, block_when, *, in_rpc=False):
        # in_rpc: block inside the submission RPC itself, before a job exists
        # on the client side, where SIGTERM interrupts the main thread.
        self.raw, self.block_when, self.in_rpc = raw, block_when, in_rpc
        self.release, self.started = threading.Event(), threading.Event()
        self.cancelled: list[tuple[str, object]] = []
        self.blocked_configs: list = []

    def install(self, monkeypatch):
        original = self.raw.query
        outer = self

        class BlockedJob:
            job_id, location, total_bytes_processed = "job-blocked", "EU", 0
            state = "RUNNING"

            def result(self, timeout=None):
                outer.started.set()
                outer.release.wait(timeout=30)
                return []

        def query(sql, *args, **kwargs):
            if self.block_when(sql):
                self.blocked_configs.append(kwargs.get("job_config"))
                if self.in_rpc:
                    self.started.set()
                    self.release.wait(timeout=30)
                return BlockedJob()
            return original(sql, *args, **kwargs)

        monkeypatch.setattr(self.raw, "query", query)
        monkeypatch.setattr(
            self.raw, "cancel_job",
            lambda job_id, **k: self.cancelled.append((job_id, k.get("retry", "default"))),
            raising=False,
        )

    def run(self, argv) -> int:
        timer = threading.Thread(
            target=lambda: self.started.wait(10) and os.kill(os.getpid(), signal.SIGTERM),
        )
        previous = signal.signal(signal.SIGTERM, signal.SIG_IGN)
        began = time.monotonic()
        try:
            timer.start()
            code = cli.main(argv)
            assert time.monotonic() - began < BOUND_SECONDS
            assert not self.release.is_set()
            return code
        finally:
            signal.signal(signal.SIGTERM, previous)
            self.release.set()
            timer.join(timeout=10)


def _drain_left(store, name="lease.json"):
    body = _lease_body(store, name)
    return body["run_id"], datetime.fromisoformat(body["expires_at"]) - datetime.now(timezone.utc)


def test_checkpoint_reset_cancels_its_blocked_script_and_drains_on_sigterm(
    monkeypatch, bq_client, storage_client, storage_store, _reset_termination_state,
):
    """The reset script goes through the tracked client."""
    from test_cli_modes import _runtime_harness

    _runtime_harness(monkeypatch, bq_client, storage_client)
    bq_client.tables["fixture-project.pmax_ops.load_checkpoints"] = SimpleNamespace(
        streaming_buffer=None,
    )
    harness = _SigtermOnBlockedQuery(bq_client, lambda sql: "DELETE FROM" in sql)
    harness.install(monkeypatch)
    code = harness.run(
        ["checkpoint", "reset", "--account", "1234567890", "--chunk", "2026-07"],
    )
    assert code == 1 and _reset_termination_state == [1]
    assert harness.cancelled == [("job-blocked", None)]
    exits = [row for row in _rows(bq_client, "runs") if row["event"] == "EXITED"]
    assert exits[-1]["status"] == "FAILED" and "SIGTERM" in exits[-1]["error"]
    run_id, left = _drain_left(storage_store)
    assert run_id == exits[-1]["run_id"]
    assert timedelta(0) < left <= timedelta(seconds=120)


def test_parity_cancels_its_blocked_google_chain_query_and_drains_on_sigterm(
    monkeypatch, bq_client, storage_client, storage_store, _reset_termination_state,
):
    """parity.cli_main wraps its client; the real gaarf executor submits the
    chain query through it, bounded by the default job timeout; SIGTERM
    cancels it and drains the lease under the parity run."""
    import google.cloud.bigquery as bigquery
    import google.cloud.storage as storage

    from pmax_pack import parity

    pytest.importorskip("gaarf.executors.bq_executor")
    config = SimpleNamespace(
        accounts=["1110001110"], api_version="v25", env="prod",
        deployment=SimpleNamespace(project="fixture-project", bigquery_location="EU"),
        datasets=SimpleNamespace(
            ops="pmax_ops", marts="pmax_marts",
            parity_scratch="pmax_parity_scratch",
            parity_scratch_bq="pmax_parity_scratch_bq",
        ),
        buckets=SimpleNamespace(report_bucket="report-bucket"),
        tolerances=SimpleNamespace(parity=0.01),
    )
    monkeypatch.setattr("pmax_pack.config.load_config", lambda *a, **k: config)
    monkeypatch.setattr(bigquery, "Client", lambda *a, **k: bq_client)
    monkeypatch.setattr(storage, "Client", lambda *a, **k: storage_client)
    monkeypatch.setattr(parity, "_ensure_scratch_dataset", lambda *a, **k: None)
    # The Google Ads fetch needs the network; the BigQuery chain runs for real.
    monkeypatch.setattr(parity, "load_google_inputs_live", lambda **k: None)
    harness = _SigtermOnBlockedQuery(bq_client, lambda sql: True)
    harness.install(monkeypatch)
    code = harness.run(
        ["parity", "--source", "live", "--account", "1110001110", "--date", "2026-08-25"],
    )
    assert code == 1 and _reset_termination_state == [1]
    assert harness.cancelled == [("job-blocked", None)]
    assert harness.blocked_configs[0].job_timeout_ms == "1800000"
    run_id, left = _drain_left(storage_store)
    assert run_id == "parity-1110001110-2026-08-25"
    assert timedelta(0) < left <= timedelta(seconds=120)
    events = [row["event"] for row in _rows(bq_client, "lease_events")]
    assert events == ["ACQUIRED", "RENEWED"]


def test_timeout_cancels_the_job_and_reraises():
    from pmax_pack.runner import run_query

    cancelled = []

    class TimedOutJob:
        job_id, location = "job-1", "EU"

        def result(self, timeout=None):
            raise TimeoutError("client wait ended")

    class Client:
        def query(self, sql, job_config=None, job_id_prefix=None):
            return TimedOutJob()

        def cancel_job(self, job_id, location=None, retry="default", timeout=None):
            cancelled.append((job_id, location, retry))

    with pytest.raises(TimeoutError):
        run_query(Client(), "SELECT 1", {}, 1, False, 5, {"app": "pmax"})
    assert cancelled == [("job-1", "EU", None)]


def test_observation_export_has_a_server_side_timeout_and_cancels():
    from pmax_pack.observe import _export_partition

    cancelled = []

    class Client(FakeBQClient):
        def cancel_job(self, job_id, location=None, retry="default", timeout=None):
            cancelled.append(job_id)

    client = Client()
    client.extract_hangs = True
    with pytest.raises(TimeoutError):
        _export_partition(
            client, project="p", raw_dataset="r", report_bucket="b",
            account_id="1234567890", observed_date=date(2026, 8, 26), run_id="r1",
            timeout_seconds=7, labels={"app": "pmax"}, maximum_bytes_billed=1,
        )
    assert int(client.job_configs[0].job_timeout_ms) == 7000
    assert cancelled == ["fake-query"]


def test_report_reads_are_bounded_by_the_lease_and_refused_after_it(monkeypatch):
    """300 s, or the remaining lease time; nothing once it expired."""
    monkeypatch.setattr(cli, "_utc_now", lambda: NOW)
    monkeypatch.setitem(cli._READ_DEADLINE, "lease_expires_at", None)
    assert cli._read_timeout() == 300
    monkeypatch.setitem(cli._READ_DEADLINE, "lease_expires_at", NOW + timedelta(seconds=60))
    assert cli._read_timeout() == 60
    monkeypatch.setitem(cli._READ_DEADLINE, "lease_expires_at", NOW)
    with pytest.raises(LeaseLost):
        cli._read_timeout()


def test_the_report_read_deadline_is_cleared_when_a_collector_is_terminated(monkeypatch):
    """The deadline never outlives the report, RunTerminated included."""
    def terminated(*args):
        raise RunTerminated("terminated by SIGTERM (cancel or task timeout)")

    monkeypatch.setattr(cli, "_assertion_checks", terminated)
    lease = SimpleNamespace(
        generation=3, holder={"expires_at": (NOW + timedelta(hours=1)).isoformat()},
    )
    with pytest.raises(RunTerminated):
        cli._write_runtime_report(
            state=cli._ExecutionState(), ctx=SimpleNamespace(dry_run=False, run_id="r1"),
            config=SimpleNamespace(), bq_client=object(), storage_client=object(),
            ledger=object(), lease=lease,
        )
    assert cli._READ_DEADLINE["lease_expires_at"] is None


_CHILD = textwrap.dedent("""
    import json, sys, threading
    from pathlib import Path

    sys.path.insert(0, sys.argv[1])
    out = Path(sys.argv[2])

    from fakes import FakeBQClient, FakeStorageClient
    from pmax_pack import cli
    from pmax_pack.ledger import Ledger, Lease
    from pmax_pack.pipeline import RunContext, Stage, run_stages
    from pmax_pack.runner import InstrumentedClient, JobAccounting, run_query, execution_pool
    from datetime import date

    class FileStore(dict):
        def __setitem__(self, key, value):
            super().__setitem__(key, value)
            (out / "store.json").write_text(json.dumps(dict(self)))

    class FileBQ(FakeBQClient):
        def insert_rows_json(self, table, json_rows, *args, **kwargs):
            with open(out / "inserts.jsonl", "a") as handle:
                for row in json_rows:
                    handle.write(json.dumps({"table": table, **row}, default=str) + "\\n")
            return super().insert_rows_json(table, json_rows, *args, **kwargs)

        def cancel_job(self, job_id, location=None, retry="default", timeout=None):
            with open(out / "cancels.jsonl", "a") as handle:
                print(json.dumps({"job_id": job_id, "retry": retry}), file=handle)

    class BlockedJob:
        job_id, location, total_bytes_processed = "job-blocked", "EU", 0

        def result(self, timeout=None):
            print("READY", flush=True)
            threading.Event().wait()  # never returns: a job wait with no end

    bq = FileBQ()
    bq.query = lambda sql, **k: BlockedJob()
    # The tracked client: the blocked job is registered and gets its cancel.
    tracked = InstrumentedClient(bq, JobAccounting(run_id="child-run", env="prod"))

    def score(ctx):
        with execution_pool() as pool:
            future = pool.submit(
                run_query, tracked, "CREATE TABLE t AS SELECT 1", {}, 1, False, None,
                {"app": "pmax"},
            )
            return future.result()

    def handler(args):
        ctx = RunContext(
            run_id="child-run", mode="run", as_of=date(2026, 8, 26),
            accounts_configured=[], accounts_resolved=[], image_digest="d",
            credential_fingerprint="f", checkpoint_hash="h",
            window_start=date(2026, 8, 1), window_end=date(2026, 8, 26),
            timezone="UTC", dry_run=False,
        )
        ledger = Ledger(bq, "example-project", "pmax_ops")
        lease = Lease(FakeStorageClient(FileStore()), "report-bucket", "lease.json")
        return 0 if run_stages([Stage("score", score)], ctx, ledger, lease) == "SUCCESS" else 1

    cli.HANDLERS["probe"] = handler
    sys.exit(cli.main(["probe"]))
""")


def test_a_real_sigterm_ends_a_child_process_with_a_blocked_worker_inside_5_s(tmp_path):
    """The hard exit skips the interpreter's thread join.

    The child's pool worker never returns from its job wait. After SIGTERM the
    child writes the FAILED exit row and the drain lease and exits with code 1
    within 5 s; without ``os._exit`` the concurrent.futures join would hang.
    """
    tests_dir = str(Path(__file__).resolve().parents[1])
    script = tmp_path / "child.py"
    script.write_text(_CHILD)
    child = subprocess.Popen(
        [sys.executable, str(script), tests_dir, str(tmp_path)],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        assert child.stdout.readline().strip() == "READY"
        began = time.monotonic()
        child.send_signal(signal.SIGTERM)
        code = child.wait(timeout=BOUND_SECONDS)
        assert time.monotonic() - began < BOUND_SECONDS
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
    assert code == 1, child.stderr.read()
    rows = [json.loads(line) for line in (tmp_path / "inserts.jsonl").read_text().splitlines()]
    exits = [row for row in rows if row["table"].endswith(".runs") and row["event"] == "EXITED"]
    assert [row["status"] for row in exits] == ["FAILED"]
    assert "SIGTERM" in exits[0]["error"]
    store = json.loads((tmp_path / "store.json").read_text())
    body = json.loads(store["lease.json"]["data"])
    assert body["run_id"] == "child-run"
    left = datetime.fromisoformat(body["expires_at"]) - datetime.now(timezone.utc)
    assert timedelta(0) < left <= Lease.DRAIN
    # The child sent the one cancel, without retry, before it exited.
    cancels = [json.loads(line) for line in (tmp_path / "cancels.jsonl").read_text().splitlines()]
    assert cancels == [{"job_id": "job-blocked", "retry": None}]


def test_the_hard_exit_flushes_every_loggers_handlers():
    """A handler on a child logger is flushed before os._exit."""
    import logging

    flushed: list[str] = []

    class Recording(logging.Handler):
        def emit(self, record):
            pass

        def flush(self):
            flushed.append(self.name)

    handler = Recording()
    handler.name = "child"
    child = logging.getLogger("pmax_pack.cli.termination_test_child")
    child.addHandler(handler)
    try:
        cli._flush_outputs()
    finally:
        child.removeHandler(handler)
    assert flushed == ["child"]


# --- The drain covers a job that may have escaped its cancel -------------


class _BlockingRawClient:
    """A raw client whose query RPC blocks until released."""

    def __init__(self, cancel_error: Exception | None = None):
        self.release, self.in_rpc = threading.Event(), threading.Event()
        self.cancels: list[str] = []
        self.cancel_error = cancel_error

    def query(self, sql, job_config=None, **kwargs):
        if sql.startswith("BLOCK"):
            self.in_rpc.set()
            self.release.wait(timeout=30)
        return _Job(f"job-{sql.split()[0].lower()}-{sql.split()[-1]}")

    def cancel_job(self, job_id, location=None, retry="default", timeout=None):
        self.cancels.append(job_id)
        if self.cancel_error is not None:
            raise self.cancel_error


def _settled_expiry(bq_client, storage_client, storage_store, stage_fn) -> timedelta:
    ledger = Ledger(bq_client, "example-project", "pmax_ops", now_fn=lambda: NOW)
    lease = Lease(storage_client, "report-bucket", "lease.json")
    with pytest.raises(RunTerminated):
        run_stages([Stage("score", stage_fn)], _ctx(), ledger, lease, now_fn=lambda: NOW)
    body = _lease_body(storage_store)
    assert body["run_id"] == "r1"
    return datetime.fromisoformat(body["expires_at"]) - NOW


def test_a_submission_still_in_its_rpc_at_sigterm_drains_its_timeout_plus_60(
    bq_client, storage_client, storage_store,
):
    from google.cloud import bigquery

    from pmax_pack.runner import InstrumentedClient, JobAccounting

    raw = _BlockingRawClient()
    client = InstrumentedClient(raw, JobAccounting(run_id="r1", env="prod"))
    def submit():
        # The RPC returns only after the settlement: track_job then cancels
        # the job and stops this worker.
        with pytest.raises(RunTerminated):
            client.query("BLOCK", job_config=bigquery.QueryJobConfig(job_timeout_ms=300_000))

    worker = threading.Thread(target=submit)

    def stage(ctx):
        worker.start()
        raw.in_rpc.wait(timeout=10)
        _terminated(ctx)

    try:
        left = _settled_expiry(bq_client, storage_client, storage_store, stage)
    finally:
        raw.release.set()
        worker.join(timeout=10)
    assert left == timedelta(seconds=360)


@pytest.mark.parametrize("cause", ["cancel_raises", "budget_spent"])
def test_a_job_without_a_confirmed_cancel_drains_its_timeout_plus_60(
    monkeypatch, bq_client, storage_client, storage_store, cause,
):
    import pmax_pack.termination as termination
    from pmax_pack.runner import InstrumentedClient, JobAccounting

    import pmax_pack.pipeline as pipeline

    raw = _BlockingRawClient(
        cancel_error=RuntimeError("503 backend error") if cause == "cancel_raises" else None,
    )
    if cause == "budget_spent":
        # The shared 3 s went to other jobs before this one's turn.
        monkeypatch.setattr(
            pipeline, "cancel_tracked", lambda: termination.cancel_tracked(seconds=0),
        )
    client = InstrumentedClient(raw, JobAccounting(run_id="r1", env="prod"))

    def stage(ctx):
        client.query("SELECT 1")  # no job timeout of its own: the 1,800 s default
        _terminated(ctx)

    left = _settled_expiry(bq_client, storage_client, storage_store, stage)
    assert left == timedelta(seconds=1860)
    assert raw.cancels == (["job-select-1"] if cause == "cancel_raises" else [])


def test_every_cancel_returned_and_nothing_in_flight_drains_120_s(
    bq_client, storage_client, storage_store,
):
    from pmax_pack.runner import InstrumentedClient, JobAccounting

    raw = _BlockingRawClient()
    client = InstrumentedClient(raw, JobAccounting(run_id="r1", env="prod"))

    def stage(ctx):
        client.query("SELECT 1")
        client.query("SELECT 2")
        _terminated(ctx)

    assert _settled_expiry(bq_client, storage_client, storage_store, stage) == timedelta(
        seconds=120,
    )
    assert raw.cancels == ["job-select-1", "job-select-2"]


def test_a_query_without_a_job_timeout_gets_the_default_and_others_keep_theirs():
    from google.cloud import bigquery

    from pmax_pack.runner import InstrumentedClient, JobAccounting

    raw = FakeBQClient()
    client = InstrumentedClient(raw, JobAccounting(run_id="r1", env="prod"))
    client.query("SELECT 1")  # parity's Google chain passes no job config
    client.query("SELECT 2", job_config=bigquery.QueryJobConfig(job_timeout_ms=5_000))
    client.query("SELECT 3", job_config=bigquery.QueryJobConfig(dry_run=True))
    assert [config.job_timeout_ms for config in raw.job_configs] == ["1800000", "5000", None]


# --- A job that is over leaves the registry; a running one does not ------


class _ErrorJob(_Job):
    """A job whose wait raises; ``reload`` reports the server state."""

    def __init__(self, error, *, state_after_reload="RUNNING", state_after_cancel=None):
        super().__init__("job-err", result=error)
        self.reloads: list[dict] = []
        self.state_after_reload = state_after_reload
        self.state_after_cancel = state_after_cancel
        self.cancelled = False

    def reload(self, retry="default", timeout=None):
        self.reloads.append({"retry": retry, "timeout": timeout})
        self.state = (
            self.state_after_cancel if self.cancelled and self.state_after_cancel
            else self.state_after_reload
        )


class _ErrorClient:
    def __init__(self, job):
        self.job = job

    def query(self, sql, job_config=None, **kwargs):
        return self.job

    def cancel_job(self, job_id, location=None, retry="default", timeout=None):
        self.job.cancelled = True


def _caught_stage(client, error_type):
    def stage(ctx):
        try:
            client.query("SELECT 1").result(timeout=5)
        except error_type:
            pass  # the caller survives this error, as the readers do
    return stage


@pytest.mark.parametrize("case", ["not_found", "transient"])
def test_a_caught_query_error_releases_the_lease_only_when_the_job_is_over(
    bq_client, storage_client, storage_store, case,
):
    """A caught NotFound (final for the job) releases a SUCCESS run's
    lease; a job still running after a transient error keeps the drain."""
    from google.api_core.exceptions import NotFound, ServiceUnavailable

    from pmax_pack.runner import InstrumentedClient, JobAccounting

    error = NotFound("query results gone") if case == "not_found" else ServiceUnavailable("503")
    job = _ErrorJob(error)
    client = InstrumentedClient(_ErrorClient(job), JobAccounting(run_id="r1", env="prod"))
    ledger = Ledger(bq_client, "example-project", "pmax_ops", now_fn=lambda: NOW)
    lease = Lease(storage_client, "report-bucket", "lease.json")
    stage = _caught_stage(client, type(error))
    assert run_stages([Stage("score", stage)], _ctx(), ledger, lease,
                      now_fn=lambda: NOW) == "SUCCESS"
    assert job.reloads == [{"retry": None, "timeout": 2}]
    if case == "not_found":
        assert "lease.json" not in storage_store
    else:
        body = _lease_body(storage_store)
        assert body["expires_at"] == (NOW + timedelta(seconds=1860)).isoformat()


def test_a_best_effort_export_timeout_whose_cancel_took_effect_releases_the_lease(
    monkeypatch, bq_client, storage_client, storage_store,
):
    """The observation export times out, is cancelled, and is over."""
    import pmax_pack.termination as termination
    from pmax_pack.observe import _export_partition
    from pmax_pack.runner import InstrumentedClient, JobAccounting

    monkeypatch.setattr(termination.time, "sleep", lambda seconds: None)
    job = _ErrorJob(TimeoutError("client wait ended"), state_after_cancel="DONE")
    client = InstrumentedClient(_ErrorClient(job), JobAccounting(run_id="r1", env="prod"))

    def stage(ctx):
        try:
            _export_partition(
                client, project="p", raw_dataset="r", report_bucket="b",
                account_id="1234567890", observed_date=date(2026, 8, 26), run_id="r1",
                timeout_seconds=120, labels={"app": "pmax"}, maximum_bytes_billed=1,
            )
        except TimeoutError:
            pass  # observe_accounts logs the export warning and goes on

    ledger = Ledger(bq_client, "example-project", "pmax_ops", now_fn=lambda: NOW)
    lease = Lease(storage_client, "report-bucket", "lease.json")
    assert run_stages([Stage("observe", stage)], _ctx(), ledger, lease,
                      now_fn=lambda: NOW) == "SUCCESS"
    assert job.cancelled
    assert "lease.json" not in storage_store


def test_a_drained_run_with_an_exit_row_is_not_listed_as_crashed(storage_client):
    """The takeover of a drain lease lists only a run without exit row."""
    from test_cli_modes import _fake_runtime_dependencies

    config = _fake_runtime_dependencies(
        cli._build_parser().parse_args(["run"]), None, None,
    ).config
    lease = SimpleNamespace(
        generation=None, holder=None, crashed_run={"run_id": "drained-run"},
    )
    listed = {}
    for closed in ([], ["drained-run"]):
        state = cli._ExecutionState(closed_runs=closed)
        cli._write_runtime_report(
            state=state, ctx=_ctx("r2"), config=config,
            bq_client=FakeBQClient(), storage_client=storage_client, ledger=object(),
            lease=lease, collect=False, update_latest=False,
        )
        listed[tuple(closed)] = state.report_source.crashed_runs
    assert listed == {(): [], ("drained-run",): ["drained-run"]}


# --- An expired lease is never a collection error --------------------------


def test_lease_lost_in_a_report_collector_is_raised_and_latest_is_untouched(
    monkeypatch, storage_client, storage_store,
):
    monkeypatch.setattr(cli, "_utc_now", lambda: NOW)
    monkeypatch.setattr(cli, "_assertion_checks", lambda *a: cli._read_timeout())
    latest = "reports/p/latest.md"
    storage_client.bucket("report-bucket").blob(latest).upload_from_string("# PASS: earlier")
    lease = SimpleNamespace(generation=3, holder={"expires_at": NOW.isoformat()})
    with pytest.raises(LeaseLost):
        cli._write_runtime_report(
            state=cli._ExecutionState(), ctx=SimpleNamespace(dry_run=False, run_id="r1"),
            config=SimpleNamespace(), bq_client=object(), storage_client=storage_client,
            ledger=object(), lease=lease,
        )
    assert storage_store[latest]["data"] == "# PASS: earlier"
    assert cli._READ_DEADLINE["lease_expires_at"] is None


def test_retention_reads_never_swallow_an_expired_lease():
    from pmax_pack import retention

    def expired():
        raise LeaseLost("lease expired; report read refused")

    config = SimpleNamespace(
        deployment=SimpleNamespace(project="p"), env="prod",
        datasets=SimpleNamespace(raw="pmax_raw", ops="pmax_ops", marts="pmax_marts",
                                 reporting="pmax_reporting"),
    )
    with pytest.raises(LeaseLost):
        retention.read_table_options(
            FakeBQClient(), config, "r1", best_effort=True, read_timeout=expired,
        )


def test_a_sub_millisecond_remaining_time_never_becomes_a_zero_job_timeout():
    from pmax_pack.runner import run_query

    client = FakeBQClient()
    run_query(client, "SELECT 1", {}, 1, False, 0.0004, {"app": "pmax"})
    ledger = Ledger(client, "example-project", "pmax_ops", now_fn=lambda: NOW)
    ledger._query("SELECT 2", timeout_seconds=0.0004)
    assert [int(config.job_timeout_ms) for config in client.job_configs] == [1, 1]


# --- The load stage leaves borrowed spools open after SIGTERM --------------


def test_the_load_stage_leaves_its_spools_to_live_workers_after_sigterm(monkeypatch):
    from pmax_pack.extract import RowSpool
    from pmax_pack.pipeline import bind_load_stage

    monkeypatch.setattr("pmax_pack.loader.sweep_landing_tables", lambda *a, **k: 0)
    monkeypatch.setattr("pmax_pack.loader.flush_staged", lambda *a, **k: _terminated(None))
    spool = RowSpool()
    stage = bind_load_stage(
        bq_client=object(), staging={("volume_campaign", NOW.date()): spool},
        project="example-project", dataset="pmax_raw", now_fn=lambda: NOW,
    )
    try:
        with pytest.raises(RunTerminated):
            stage.fn(_ctx())
        assert not spool.file.closed
    finally:
        spool.close()


# --- The short drain is something the code proves --------------------------


def _record_drains(monkeypatch) -> list[float]:
    """The ``drain_seconds()`` value each lease settlement used."""
    import pmax_pack.pipeline as pipeline

    seen: list[float] = []
    original = pipeline.drain_seconds

    def recorded() -> float:
        seen.append(original())
        return seen[-1]

    monkeypatch.setattr(pipeline, "drain_seconds", recorded)
    return seen


def _sigterm_in_main_thread_rpc(entered: threading.Event, call) -> None:
    """Run ``call`` on the main thread under the CLI's handler; a timer sends
    SIGTERM once the RPC is entered, which interrupts it with RunTerminated."""
    timer = threading.Thread(
        target=lambda: entered.wait(10) and os.kill(os.getpid(), signal.SIGTERM),
    )
    began = time.monotonic()
    with cli._sigterm_raises():
        timer.start()
        try:
            with pytest.raises(RunTerminated):
                call()
        finally:
            timer.join(timeout=10)
    assert entered.is_set()
    assert time.monotonic() - began < BOUND_SECONDS


def _blocking_raw(monkeypatch, marker: str):
    """A FakeBQClient whose query containing ``marker`` blocks in its RPC."""
    raw = FakeBQClient()
    raw.entered = threading.Event()
    original = raw.query

    def query(sql, *args, **kwargs):
        if marker in sql:
            raw.entered.set()
            threading.Event().wait(timeout=30)
            raise AssertionError("SIGTERM did not interrupt the RPC")
        return original(sql, *args, **kwargs)

    monkeypatch.setattr(raw, "query", query)
    return raw


@pytest.mark.parametrize(
    ("marker", "seconds"), [("INSERT INTO", 1860.0), ("EXPORT DATA", 180.0)],
)
def test_sigterm_in_a_main_thread_observe_rpc_drains_its_timeout_plus_60(
    monkeypatch, _reset_termination_state, marker, seconds,
):
    """The observation insert (1,800 s) and export (120 s) submit on the
    main thread; a SIGTERM inside their RPC leaves the submission abandoned."""
    from pmax_pack.observe import observe_accounts
    from pmax_pack.runner import InstrumentedClient, JobAccounting
    from pmax_pack.termination import drain_seconds

    raw = _blocking_raw(monkeypatch, marker)
    client = InstrumentedClient(raw, JobAccounting(run_id="r1", env="prod"))
    ledger = SimpleNamespace(
        set_first_snapshot=lambda *a, **k: None, stage_finished=lambda *a, **k: None,
    )
    _sigterm_in_main_thread_rpc(raw.entered, lambda: observe_accounts(
        bq_client=client, ledger=ledger, project="example-project",
        raw_dataset="pmax_raw", ops_dataset="pmax_ops", report_bucket="report-bucket",
        accounts=["1234567890"], run_id="r1",
        observed_dates={"1234567890": date(2026, 8, 26)},
        window_start=date(2026, 5, 28), window_end=date(2026, 8, 26),
        snapshot_date=date(2026, 8, 26),
    ))
    assert drain_seconds() == seconds
    assert unfinished_jobs() == 0  # no job object came back to register


def test_sigterm_in_the_checkpoint_reset_rpc_drains_360_s(
    monkeypatch, bq_client, storage_client, storage_store, _reset_termination_state,
):
    """The reset script (300 s) is cut off inside its submission RPC on
    the main thread; the lease drains 300 s plus 60 s under the reset run."""
    from test_cli_modes import _runtime_harness

    _runtime_harness(monkeypatch, bq_client, storage_client)
    bq_client.tables["fixture-project.pmax_ops.load_checkpoints"] = SimpleNamespace(
        streaming_buffer=None,
    )
    drains = _record_drains(monkeypatch)
    harness = _SigtermOnBlockedQuery(bq_client, lambda sql: "DELETE FROM" in sql, in_rpc=True)
    harness.install(monkeypatch)
    code = harness.run(
        ["checkpoint", "reset", "--account", "1234567890", "--chunk", "2026-07"],
    )
    assert code == 1 and _reset_termination_state == [1]
    assert harness.cancelled == []  # no job id came back to cancel
    assert drains == [360.0]
    exits = [row for row in _rows(bq_client, "runs") if row["event"] == "EXITED"]
    run_id, left = _drain_left(storage_store)
    assert run_id == exits[-1]["run_id"]
    assert timedelta(seconds=300) < left <= timedelta(seconds=360)


def test_sigterm_in_the_parity_chain_rpc_drains_1860_s(
    monkeypatch, bq_client, storage_client, storage_store, _reset_termination_state,
):
    """Parity's Google chain query (the 1,800 s default) is cut off
    inside its submission RPC on the main thread."""
    import google.cloud.bigquery as bigquery
    import google.cloud.storage as storage

    from pmax_pack import parity

    pytest.importorskip("gaarf.executors.bq_executor")
    config = SimpleNamespace(
        accounts=["1110001110"], api_version="v25", env="prod",
        deployment=SimpleNamespace(project="fixture-project", bigquery_location="EU"),
        datasets=SimpleNamespace(
            ops="pmax_ops", marts="pmax_marts",
            parity_scratch="pmax_parity_scratch",
            parity_scratch_bq="pmax_parity_scratch_bq",
        ),
        buckets=SimpleNamespace(report_bucket="report-bucket"),
        tolerances=SimpleNamespace(parity=0.01),
    )
    monkeypatch.setattr("pmax_pack.config.load_config", lambda *a, **k: config)
    monkeypatch.setattr(bigquery, "Client", lambda *a, **k: bq_client)
    monkeypatch.setattr(storage, "Client", lambda *a, **k: storage_client)
    monkeypatch.setattr(parity, "_ensure_scratch_dataset", lambda *a, **k: None)
    monkeypatch.setattr(parity, "load_google_inputs_live", lambda **k: None)
    drains = _record_drains(monkeypatch)
    harness = _SigtermOnBlockedQuery(bq_client, lambda sql: True, in_rpc=True)
    harness.install(monkeypatch)
    code = harness.run(
        ["parity", "--source", "live", "--account", "1110001110", "--date", "2026-08-25"],
    )
    assert code == 1 and _reset_termination_state == [1]
    assert harness.cancelled == []
    assert drains == [1860.0]
    run_id, left = _drain_left(storage_store)
    assert run_id == "parity-1110001110-2026-08-25"
    assert timedelta(seconds=1800) < left <= timedelta(seconds=1860)


def test_a_submission_left_by_an_error_after_the_stop_counts_as_abandoned():
    """A stop that arrived while the RPC was under way leaves
    the outcome unknown even when the API then refused the request; a refusal
    before any stop proves nothing was created."""
    from google.api_core.exceptions import BadRequest

    from pmax_pack.termination import drain_seconds, must_drain, submitting

    with pytest.raises(BadRequest):
        with submitting(300):
            raise BadRequest("syntax error")
    assert drain_seconds() == 120.0 and not must_drain()
    with pytest.raises(BadRequest):
        with submitting(300):
            STATE.stopping = True
            raise BadRequest("syntax error")
    assert drain_seconds() == 360.0 and must_drain()


@pytest.mark.parametrize("error,kept", [
    ("bad_request", False), ("not_found", False), ("forbidden", False),
    ("connection", True), ("unavailable", True), ("retry_gave_up", True),
    ("conflict", True), ("rate_limit", True), ("unauthorized", True),
    ("too_many", True),
])
def test_only_a_refused_submission_proves_that_no_job_was_created(error, kept):
    """A dropped answer, a 5xx, a retry that gave up or a 409 may follow a job
    the server already started: the submission stays on record and the run
    keeps its lease for the job's timeout, also without SIGTERM."""
    from google.api_core import exceptions as api

    from pmax_pack.termination import drain_seconds, must_drain, submitting

    limit = api.Forbidden("limit")
    limit._errors = [{"reason": "rateLimitExceeded"}]
    raised = {
        "bad_request": api.BadRequest("syntax error"),
        "not_found": api.NotFound("no such table"),
        "forbidden": api.Forbidden("access denied"),
        "connection": ConnectionError("connection reset by peer"),
        "unavailable": api.ServiceUnavailable("503"),
        "retry_gave_up": api.RetryError("deadline", cause=api.ServiceUnavailable("503")),
        "conflict": api.Conflict("already exists"),
        "rate_limit": limit,
        "unauthorized": api.Unauthorized("401"),
        "too_many": api.TooManyRequests("429"),
    }[error]
    with pytest.raises(type(raised)):
        with submitting(300):
            raise raised
    assert must_drain() is kept
    assert drain_seconds() == (360.0 if kept else 120.0)


class _LostAnswerClient:
    """The submission reaches the server and the answer is lost."""

    def query(self, sql, job_config=None, **kwargs):
        raise ConnectionError("connection reset by peer")

    def cancel_job(self, job_id, location=None, retry="default", timeout=None):
        raise AssertionError("no job is known, so nothing can be cancelled")


def test_a_lost_answer_to_a_submission_keeps_the_lease_of_a_failed_run(
    bq_client, storage_client, storage_store,
):
    """Without SIGTERM: the stage fails on the lost answer, the job may be
    running, and the lease stays for the job's timeout instead of being
    deleted for the next run."""
    client = _instrumented(_LostAnswerClient())

    def stage(ctx):
        client.query("CREATE OR REPLACE TABLE t AS SELECT 1")

    ledger = Ledger(bq_client, "example-project", "pmax_ops", now_fn=lambda: NOW)
    lease = Lease(storage_client, "report-bucket", "lease.json")
    with pytest.raises(ConnectionError):
        run_stages([Stage("score", stage)], _ctx(), ledger, lease, now_fn=lambda: NOW)
    body = _lease_body(storage_store, "lease.json")
    assert body["run_id"] == "r1"
    assert datetime.fromisoformat(body["expires_at"]) - NOW == timedelta(seconds=1860)
    assert [row["event"] for row in _rows(bq_client, "lease_events")][-1] == "RENEWED"


@pytest.mark.parametrize("case", ["timeout", "transient"])
def test_a_ledger_read_that_fails_releases_a_success_runs_lease(
    bq_client, storage_client, storage_store, case,
):
    """The ledger's own reads (unfinished runs, first snapshot, checkpoints)
    are reads: one that timed out or failed in a best-effort step leaves a
    job on record and never keeps the lease of a run that ends SUCCESS."""
    from google.api_core.exceptions import ServiceUnavailable

    error = TimeoutError("client wait ended") if case == "timeout" else ServiceUnavailable("503")
    reader = Ledger(
        _instrumented(_FreshErrorClient(error)), "example-project", "pmax_ops",
        now_fn=lambda: NOW,
    )

    def stage(ctx):
        with pytest.raises(type(error)):
            reader.unfinished_runs()

    ledger = Ledger(bq_client, "example-project", "pmax_ops", now_fn=lambda: NOW)
    lease = Lease(storage_client, "report-bucket", "lease.json")
    assert run_stages([Stage("score", stage)], _ctx(), ledger, lease,
                      now_fn=lambda: NOW) == "SUCCESS"
    assert STATE._jobs and all(entry.read_only for entry in STATE._jobs)
    assert "lease.json" not in storage_store
    assert [row["event"] for row in _rows(bq_client, "lease_events")][-1] == "RELEASED"


def test_the_checkpoint_reset_is_not_marked_as_a_read():
    seen: list[bool] = []

    class Client:
        def query(self, sql, job_config=None, **kwargs):
            from pmax_pack.termination import in_read_only

            seen.append(in_read_only())
            return _Job("job-reset")

    ledger = Ledger(Client(), "example-project", "pmax_ops", now_fn=lambda: NOW)
    ledger._query("SELECT 1")
    ledger._query("DELETE FROM t WHERE TRUE", changes_tables=True)
    assert seen == [True, False]


class _RetryingJob:
    """The retry part of ``QueryJob.result`` in google-cloud-bigquery 3.44.0,
    as read in the installed package: ``_retry_do_query`` is read once at the
    start; the failed first job is DONE before the retry backs off and
    resubmits; the replacement's state is then copied into this same object
    (``__dict__`` cleared and updated, which also drops an instance-level
    ``result`` wrapper) and the wait goes on. Hooks run in the backoff,
    between the resubmission and the swap, and after the swap."""

    def __init__(self, job_id, hooks):
        self.job_id, self.location, self.state = job_id, "EU", "RUNNING"
        self.total_bytes_processed = 0
        self._hooks = hooks

    def result(self, timeout=None):
        retry_do_query = self._retry_do_query
        self.state = "DONE"  # the first job ended with a retryable error
        self._hooks.get("backoff", lambda job: None)(self)
        replacement = retry_do_query()
        self._hooks.get("before_swap", lambda job: None)(self)
        self.__dict__.clear()
        self.__dict__.update(replacement.__dict__)
        self._retry_do_query = retry_do_query
        outcome = self._hooks.get("after_swap", lambda job: None)(self)
        if isinstance(outcome, BaseException):
            raise outcome
        return []


class _RetryingClient:
    """A raw client whose jobs retry once through ``_retry_do_query``, the
    SDK's closure that resubmits under a new job id without Client.query."""

    def __init__(self, hooks, *, cancel_error=None, stop_in_retry=False):
        self.hooks, self.cancel_error, self.stop_in_retry = hooks, cancel_error, stop_in_retry
        self.cancels: list[str] = []
        self.count = 0

    def _submit(self, *, retry=False):
        self.count += 1
        if retry and self.stop_in_retry:
            STATE.stopping = True  # SIGTERM arrived while the retry's RPC ran
        job = _RetryingJob(f"job-{self.count}", self.hooks)
        job._retry_do_query = lambda: self._submit(retry=True)
        return job

    def query(self, sql, job_config=None, **kwargs):
        return self._submit()

    def cancel_job(self, job_id, location=None, retry="default", timeout=None):
        self.cancels.append(job_id)
        if self.cancel_error is not None:
            raise self.cancel_error


def _instrumented(raw):
    from pmax_pack.runner import InstrumentedClient, JobAccounting

    return InstrumentedClient(raw, JobAccounting(run_id="r1", env="prod"))


def test_a_retried_query_is_not_evicted_while_its_first_job_is_done_in_backoff():
    """Retry case 1: another submission during the backoff evicts nothing; the
    replacement is registered, cancelled and drained for its full timeout."""
    from google.cloud import bigquery

    from pmax_pack.termination import drain_seconds

    hooks: dict = {}
    raw = _RetryingClient(hooks)
    client = _instrumented(raw)
    # A 60 s job from another worker registers while job-1 is DONE.
    hooks["backoff"] = lambda job: client.query(
        "SELECT other", job_config=bigquery.QueryJobConfig(job_timeout_ms=60_000),
    )
    hooks["after_swap"] = lambda job: TimeoutError("client wait ended")
    job = client.query("SELECT 1")
    with pytest.raises(TimeoutError):
        job.result(timeout=5)
    assert job.job_id == "job-3"  # the replacement, after the swap
    assert drain_seconds() == 1860.0
    cancel_tracked()
    assert "job-3" in raw.cancels
    assert drain_seconds() == 120.0


def test_a_replacement_is_on_record_between_its_submission_and_the_swap():
    """Retry case 2: after ``counted_retry`` left ``submitting()`` and before
    the swap, the object still holds the DONE first job; the replacement is
    counted and cancelled on its own registration. A clean result() then
    ends the first job and every replacement under it."""
    from pmax_pack.termination import drain_seconds

    seen: dict = {}
    hooks: dict = {}
    raw = _RetryingClient(hooks)

    def before_swap(job):
        assert job.job_id == "job-1" and job.state == "DONE"
        seen["drain"] = drain_seconds()
        cancel_tracked()
        seen["cancels"] = list(raw.cancels)

    hooks["before_swap"] = before_swap
    job = _instrumented(raw).query("SELECT 1")
    assert job.result(timeout=5) == []
    assert seen == {"drain": 1860.0, "cancels": ["job-2"]}
    assert STATE._jobs == [] and unfinished_jobs() == 0


def test_a_failed_cancel_of_a_replacement_after_sigterm_keeps_the_long_drain():
    """Retry case 3: the stop arrives during the retry's RPC and the cancel of
    the replacement fails: it stays unconfirmed and drains 1,800 s plus 60 s."""
    from pmax_pack.termination import drain_seconds

    raw = _RetryingClient({}, cancel_error=RuntimeError("503 backend error"),
                          stop_in_retry=True)
    job = _instrumented(raw).query("SELECT 1")
    with pytest.raises(RunTerminated):
        job.result(timeout=5)
    assert raw.cancels == ["job-2"]
    assert drain_seconds() == 1860.0


def test_a_cancel_is_matched_by_job_id_and_location_as_well_as_by_object():
    """A cancel recorded through another object for the same job id and
    location confirms the registration (QueryJob swaps object state)."""
    from pmax_pack.termination import cancel_quietly, drain_seconds, register_job

    client = _CancelClient()
    register_job(client, _Job("job-7"), _submission(300))
    assert drain_seconds() == 360.0
    assert cancel_quietly(client, SimpleNamespace(job_id="job-7", location="EU"))
    assert drain_seconds() == 120.0
    assert not cancel_quietly(client, SimpleNamespace(job_id=None))


# --- A healthy run releases -------------------------------------------------


class _FreshErrorClient:
    """Every query returns a new job whose wait raises ``error`` and that
    stays RUNNING; cancels are accepted."""

    def __init__(self, error):
        self.error = error
        self.cancels: list[str] = []

    def query(self, sql, job_config=None, **kwargs):
        return _ErrorJob(self.error)

    def cancel_job(self, job_id, location=None, retry="default", timeout=None):
        self.cancels.append(job_id)


@pytest.mark.parametrize("case", ["timeout", "transient"])
def test_a_best_effort_retention_read_that_fails_releases_a_success_runs_lease(
    bq_client, storage_client, storage_store, case,
):
    """The metadata read is marked read-only at its call site; a timed out
    or failed read leaves a job open on record but never keeps the lease."""
    from google.api_core.exceptions import ServiceUnavailable

    from pmax_pack import retention

    error = TimeoutError("client wait ended") if case == "timeout" else ServiceUnavailable("503")
    client = _instrumented(_FreshErrorClient(error))
    config = SimpleNamespace(
        deployment=SimpleNamespace(project="p"), env="prod",
        datasets=SimpleNamespace(raw="pmax_raw", ops="pmax_ops", marts="pmax_marts",
                                 reporting="pmax_reporting"),
    )
    found: dict = {}

    def stage(ctx):
        found["options"] = retention.read_table_options(client, config, "r1", best_effort=True)

    ledger = Ledger(bq_client, "example-project", "pmax_ops", now_fn=lambda: NOW)
    lease = Lease(storage_client, "report-bucket", "lease.json")
    assert run_stages([Stage("score", stage)], _ctx(), ledger, lease,
                      now_fn=lambda: NOW) == "SUCCESS"
    assert found["options"].unavailable  # every dataset read failed
    assert STATE._jobs  # the reads are still on record, as reads
    assert "lease.json" not in storage_store
    events = [row["event"] for row in _rows(bq_client, "lease_events")]
    assert events[-1] == "RELEASED"


def test_a_read_is_cancelled_after_sigterm_but_never_keeps_the_lease():
    from pmax_pack.termination import drain_seconds, read_only, register_job, submitting

    client = _CancelClient()
    with read_only():
        with submitting(1800) as submission:
            register_job(client, _Job("job-read"), submission)
    STATE.stopping = True
    with read_only():
        with pytest.raises(RunTerminated):
            with submitting(1800):
                pass
    assert drain_seconds() == 120.0
    cancel_tracked()
    assert [job_id for job_id, _, _ in client.cancels] == ["job-read"]


def test_an_export_with_a_transient_error_is_cancelled_and_releases_once_done(
    monkeypatch, bq_client, storage_client, storage_store,
):
    """The export overwrites a file, so it is no read; a transient error
    on its wait cancels it, and once DONE the SUCCESS run releases."""
    from google.api_core.exceptions import ServiceUnavailable

    import pmax_pack.termination as termination
    from pmax_pack.observe import _export_partition
    from pmax_pack.runner import InstrumentedClient, JobAccounting

    monkeypatch.setattr(termination.time, "sleep", lambda seconds: None)
    job = _ErrorJob(ServiceUnavailable("503"), state_after_cancel="DONE")
    client = InstrumentedClient(_ErrorClient(job), JobAccounting(run_id="r1", env="prod"))

    def stage(ctx):
        try:
            _export_partition(
                client, project="p", raw_dataset="r", report_bucket="b",
                account_id="1234567890", observed_date=date(2026, 8, 26), run_id="r1",
                timeout_seconds=120, labels={"app": "pmax"}, maximum_bytes_billed=1,
            )
        except ServiceUnavailable:
            pass  # observe_accounts logs the export warning and goes on

    ledger = Ledger(bq_client, "example-project", "pmax_ops", now_fn=lambda: NOW)
    lease = Lease(storage_client, "report-bucket", "lease.json")
    assert run_stages([Stage("observe", stage)], _ctx(), ledger, lease,
                      now_fn=lambda: NOW) == "SUCCESS"
    assert job.cancelled and job.state == "DONE"
    assert "lease.json" not in storage_store


def test_only_errors_that_prove_the_job_over_are_final():
    """401 and a 403 API limit say nothing about the job."""
    from google.api_core.exceptions import (
        BadRequest,
        Forbidden,
        NotFound,
        TooManyRequests,
        Unauthorized,
    )

    from pmax_pack.termination import _is_final

    running = SimpleNamespace(error_result=None)
    for reason in ["rateLimitExceeded", "quotaExceeded", "apiLimitExceeded"]:
        assert not _is_final(Forbidden("403", errors=[{"reason": reason}]), running)
    assert not _is_final(Unauthorized("401"), running)
    assert not _is_final(TooManyRequests("429"), running)
    assert _is_final(Forbidden("403", errors=[{"reason": "accessDenied"}]), running)
    assert _is_final(NotFound("404"), running)
    assert _is_final(BadRequest("400"), running)
    assert _is_final(RuntimeError("x"), SimpleNamespace(error_result={"reason": "stopped"}))


# --- run_backfill leaves its spools to live load workers --------------------


@pytest.mark.parametrize("where", ["chunk", "snapshot"])
def test_backfill_leaves_its_spools_open_after_sigterm_in_a_flush(monkeypatch, where):
    from fakes import ChunkLedger, RecordingBQ
    from test_extract import ACCOUNT, RUN_ID, _valid_raw

    from pmax_pack.config import parse_config
    from pmax_pack.extract import FACT_FAMILIES, RowSpool, run_backfill

    spools: list[RowSpool] = []

    def fake_extract(**kwargs):
        spool = RowSpool()
        spools.append(spool)
        kwargs["staging"][("volume_campaign", kwargs["window_start"])] = spool

    monkeypatch.setattr("pmax_pack.extract.extract_accounts", fake_extract)
    monkeypatch.setattr("pmax_pack.loader.sweep_landing_tables", lambda *a, **k: 0)
    monkeypatch.setattr("pmax_pack.loader.flush_staged", lambda *a, **k: _terminated(None))
    pending = ["2026-08"] if where == "chunk" else []
    try:
        with pytest.raises(RunTerminated):
            run_backfill(
                config=parse_config(_valid_raw(start_date="2026-06-01")),
                run_date=date(2026, 8, 26), ledger=ChunkLedger(pending={ACCOUNT: pending}),
                fetcher=object(), bq_client=RecordingBQ(), accounts=[ACCOUNT],
                run_id=RUN_ID, loaded_at=NOW, families=FACT_FAMILIES,
            )
        assert len(spools) == 1 and not spools[0].file.closed
    finally:
        for spool in spools:
            spool.close()


# --- The settlement fits the 10 s grace --------------------------------------


def test_settlement_writes_get_a_short_timeout_and_one_quick_retry_after_the_stop(
    monkeypatch, bq_client, storage_client,
):
    from pmax_pack import ledger as ledger_module

    uploads: list[tuple] = []
    original = FakeBlob.upload_from_string

    def upload(self, *args, **kwargs):
        uploads.append((kwargs.get("timeout"), kwargs.get("retry")))
        return original(self, *args, **kwargs)

    monkeypatch.setattr(FakeBlob, "upload_from_string", upload)
    ledger = Ledger(bq_client, "example-project", "pmax_ops", now_fn=lambda: NOW)
    lease = Lease(storage_client, "report-bucket", "lease.json")
    assert lease.acquire("r1", "run", NOW)
    ledger.stage_finished("r1", "score", "SUCCESS", None, None, None)
    assert bq_client.insert_bounds[-1] == (None, None)  # client defaults
    assert uploads[-1] == (None, None)
    STATE.stopping = True
    ledger.stage_finished("r1", "score", "FAILED", None, None, "terminated")
    lease.drain(NOW, 120)
    # The BigQuery client sends its timeout as header text: a plain number.
    assert bq_client.insert_bounds[-1][0] == ledger_module.STOP_BQ_TIMEOUT == 1.5
    assert uploads[-1][0] == ledger_module.STOP_GCS_TIMEOUT == (1.0, 1.5)
    for _, retry in (bq_client.insert_bounds[-1], uploads[-1]):
        assert retry.timeout == 2.0 and retry._initial == retry._maximum == 0.2


@pytest.mark.parametrize("owner", ["this_run", "another_run"])
def test_drain_does_not_wait_on_a_lease_lock_held_by_a_stuck_worker(
    monkeypatch, storage_client, storage_store, owner,
):
    """After a short wait for the lock the drain writes without it,
    conditional on the generation read fresh, and only over this run's own
    body; any failure is quiet and leaves the full expiry."""
    from pmax_pack import ledger as ledger_module

    monkeypatch.setattr(ledger_module, "LEASE_LOCK_WAIT_SECONDS", 0.2)
    lease = Lease(storage_client, "report-bucket", "lease.json")
    assert lease.acquire("r1", "run", NOW)
    if owner == "another_run":
        other = json.loads(storage_store["lease.json"]["data"]) | {"run_id": "r2"}
        storage_client.bucket("report-bucket").blob("lease.json").upload_from_string(
            json.dumps(other),
        )
    before = dict(storage_store["lease.json"])
    held, release = threading.Event(), threading.Event()

    def worker():
        with lease._lock:
            held.set()
            release.wait(timeout=10)

    thread = threading.Thread(target=worker)
    thread.start()
    try:
        held.wait(timeout=5)
        began = time.monotonic()
        lease.drain(NOW, 360)
        assert time.monotonic() - began < 1
    finally:
        release.set()
        thread.join(timeout=10)
    if owner == "this_run":
        body = _lease_body(storage_store)
        assert body["run_id"] == "r1"
        assert body["expires_at"] == (NOW + timedelta(seconds=360)).isoformat()
    else:
        assert storage_store["lease.json"] == before
