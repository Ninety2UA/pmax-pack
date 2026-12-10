"""Process-wide SIGTERM state shared by the run engine.

Cloud Run sends SIGTERM on cancel and at the task timeout, then SIGKILL about
10 s later. The CLI's handler only flips flags here: it sets ``stopping`` and
raises ``RunTerminated`` in the main thread, or, while the main thread is
inside ``critical()`` (a lease write, a ledger insert), records the signal and
lets ``critical()`` raise it on the way out. Once a run enters its final
settlement, SIGTERM is ignored for the rest of the process.

Every BigQuery submission checks ``stopping`` right before its RPC, and the
jobs this process submitted are registered until they return. Cancels are best
effort: one shared 3 s budget, no retries, no waiting for a final state. A run
that ends with a registered job still open keeps its lease for a drain instead
of releasing it, so no other run starts while that job can still finish: 120 s
only when no submission is under way or was cut short and every such job got
its cancel call back without an error, else the longest job timeout that may
still run, plus 60 s (``drain_seconds``). Reads never keep the lease.
"""
from __future__ import annotations

import signal
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any

TERMINATED_MESSAGE = "terminated by SIGTERM (cancel or task timeout)"
# One wall-clock budget for every cancel call of a terminated run together.
CANCEL_SECONDS = 3.0
# The lease drain when every job of the run got its cancel call; a job that
# may have escaped it keeps the lease for its job timeout plus the margin.
DRAIN_SECONDS = 120.0
DRAIN_MARGIN_SECONDS = 60.0


class RunTerminated(BaseException):
    """SIGTERM reached the run (Cloud Run cancel or task timeout).

    Like KeyboardInterrupt it is not an Exception, so no broad ``except
    Exception`` can swallow it; ``run_stages`` catches it by name, writes the
    FAILED rows and settles the lease, and no wait point blocks on running
    jobs for it.
    """


class _State:
    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.stopping = False
        self.pending = False
        self.depth = 0
        self.settling = False
        # True while the CLI's handler is installed (cli._sigterm_raises).
        self.installed = False
        self._lock = threading.Lock()
        self._jobs: list[_Tracked] = []
        # Submission RPCs that have not returned yet, and those that left
        # without a registered job in a way that may have created one.
        self._in_flight: list[Submission] = []
        self._abandoned: list[Submission] = []


STATE = _State()


def check_stop() -> None:
    """Refuse a new BigQuery submission once SIGTERM arrived."""
    if STATE.stopping:
        raise RunTerminated(TERMINATED_MESSAGE)


@contextmanager
def critical() -> Iterator[None]:
    """Defer SIGTERM in the main thread until the block finishes.

    A lease object write or a ledger insert interrupted half way could strand
    the lease or drop the exit row; the deferred signal is raised on exit.
    """
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    STATE.depth += 1
    try:
        yield
    finally:
        STATE.depth -= 1
        if STATE.depth == 0 and STATE.pending:
            STATE.pending = False
            raise RunTerminated(TERMINATED_MESSAGE)


def on_sigterm() -> None:
    """The signal handler's whole body: flags only, no I/O, no logging."""
    if STATE.stopping or STATE.settling:
        # A second SIGTERM, or one after settlement began, changes nothing.
        return
    STATE.stopping = True
    if STATE.depth:
        STATE.pending = True
        return
    raise RunTerminated(TERMINATED_MESSAGE)


def enter_settlement() -> None:
    """From here on SIGTERM is ignored for the rest of the process.

    Called in the main thread where a run starts writing its exit row and
    settling its lease: a finished run stays finished, and the settlement is
    never cut short by a late signal.
    """
    STATE.settling = True
    STATE.pending = False
    if STATE.installed and threading.current_thread() is threading.main_thread():
        signal.signal(signal.SIGTERM, signal.SIG_IGN)


def is_done(job: Any) -> bool:
    return getattr(job, "state", None) == "DONE"


_LOCAL = threading.local()


@contextmanager
def read_only() -> Iterator[None]:
    """Mark the submissions made inside as reads that change no table.

    Set at the call site, never inferred from SQL text. Such a job is still
    cancelled after SIGTERM but never keeps the lease: a run whose only open
    job is a read releases it.
    """
    previous = getattr(_LOCAL, "read_only", False)
    _LOCAL.read_only = True
    try:
        yield
    finally:
        _LOCAL.read_only = previous


def in_read_only() -> bool:
    return getattr(_LOCAL, "read_only", False)


class _Tracked:
    """One registered job: its client, its job timeout, whether a cancel call
    for it returned without an error, whether it only reads, and the job
    object whose ``result()`` it belongs to (a retry's replacement belongs to
    the job that started the call)."""

    __slots__ = ("client", "job", "timeout", "cancelled", "read_only", "group")

    def __init__(
        self, client: Any, job: Any, timeout: float, read_only: bool, group: Any,
    ) -> None:
        self.client, self.job, self.timeout = client, job, timeout
        self.cancelled = False
        self.read_only = read_only
        self.group = group


class Submission:
    """One submission RPC between entering and leaving ``submitting()``."""

    __slots__ = ("timeout", "read_only", "registered")

    def __init__(self, timeout: float, read_only: bool) -> None:
        self.timeout, self.read_only = timeout, read_only
        self.registered = False


@contextmanager
def submitting(timeout_seconds: float) -> Iterator[Submission]:
    """Count one submission RPC as in flight until it returned or raised.

    Entered right before the RPC: after SIGTERM it refuses, as ``check_stop``
    does. The job a submission creates is registered inside this block.
    A submission that leaves without a registered job is kept on record as
    abandoned unless the API refused the request (a 4xx that no retry
    changes) before any stop: after a ``RunTerminated`` or other
    BaseException through the RPC, a stop that arrived while it was inside,
    a dropped answer, a 5xx or a retry that gave up, its job may exist on
    the server, so the lease is kept for its full timeout.
    """
    submission = Submission(float(timeout_seconds), in_read_only())
    with STATE._lock:
        if STATE.stopping:
            raise RunTerminated(TERMINATED_MESSAGE)
        STATE._in_flight.append(submission)
    abandoned = False
    try:
        yield submission
    except Exception as exc:
        # Only a request the API refused proves that no job was created: a
        # dropped answer, a 5xx or a retry that gave up may follow a job
        # the server already started.
        abandoned = not submission.registered and (
            STATE.stopping or not _is_rejected(exc)
        )
        raise
    except BaseException:
        abandoned = not submission.registered
        raise
    else:
        abandoned = not submission.registered and STATE.stopping
    finally:
        with STATE._lock:
            STATE._in_flight.remove(submission)
            if abandoned:
                STATE._abandoned.append(submission)


def _is_final(exc: BaseException, job: Any) -> bool:
    """The API already says the job is over: its own error, or a 4xx answer
    that no retry changes (not 401, 408, 429 or a 403 rate or API limit)."""
    if getattr(job, "error_result", None):
        return True
    code = getattr(exc, "code", None)
    if (
        not isinstance(code, int) or not 400 <= code < 500
        or code in (401, 408, 429)
    ):
        return False
    reasons = {
        str(error.get("reason")) for error in getattr(exc, "errors", None) or []
        if isinstance(error, dict)
    }
    return not (
        code == 403
        and reasons & {"rateLimitExceeded", "quotaExceeded", "apiLimitExceeded"}
    )


def _is_rejected(exc: BaseException) -> bool:
    """The API refused a submission, so it created no job: a 4xx answer that
    no retry changes. A 409 is not one (the job id already exists)."""
    return getattr(exc, "code", None) != 409 and _is_final(exc, None)


def _reload_once(job: Any) -> None:
    reload = getattr(job, "reload", None)
    if callable(reload):
        try:
            reload(retry=None, timeout=2)
        except Exception:
            pass


def register_job(
    client: Any, job: Any, submission: Submission, *, group: Any = None,
) -> None:
    """Put a submitted job on record; after SIGTERM cancel it and stop.

    ``group`` is the job object whose ``result()`` the job belongs to: a
    retry's replacement is registered under the job that started the call
    and leaves the registry with it. Nothing is ever evicted here: a job
    stays on record until its caller's ``result()`` ends it.
    """
    entry = _Tracked(
        client, job, submission.timeout, submission.read_only,
        job if group is None else group,
    )
    with STATE._lock:
        STATE._jobs.append(entry)
        submission.registered = True
        stopping = STATE.stopping
    if stopping:
        cancel_quietly(client, job)
        raise RunTerminated(TERMINATED_MESSAGE)


def track_job(client: Any, job: Any, submission: Submission) -> None:
    """Register a submitted job until its caller's ``result()`` ends it.

    A clean ``result()`` ends the registration of the job and of every retry
    replacement under it. After any other error than a client timeout the
    job is reloaded once and leaves the registry when it is done or the
    error is final for the job. A job registered after SIGTERM is cancelled
    here and the submitter stops.
    """
    wait = getattr(job, "result", None)
    if callable(wait):
        def result(*args: Any, **kwargs: Any) -> Any:
            try:
                value = wait(*args, **kwargs)
            except TimeoutError:
                raise
            except Exception as exc:
                _reload_once(job)
                if is_done(job) or _is_final(exc, job):
                    untrack_job(job)
                raise
            untrack_job(job)
            return value

        job.result = result
    register_job(client, job, submission)


def untrack_job(job: Any) -> None:
    """Drop a job and every replacement registered under it."""
    with STATE._lock:
        STATE._jobs = [
            entry for entry in STATE._jobs
            if entry.job is not job and entry.group is not job
        ]


def unfinished_jobs() -> int:
    """Registered table-changing jobs not known to be finished."""
    with STATE._lock:
        return sum(
            1 for entry in STATE._jobs
            if not entry.read_only and not is_done(entry.job)
        )


def must_drain() -> bool:
    """A table-changing submission or job of this run may still be alive:
    one in flight or abandoned, or a registered job not known to be
    finished. Such a run keeps its lease for ``drain_seconds()``."""
    with STATE._lock:
        return any(
            not submission.read_only
            for submission in STATE._in_flight + STATE._abandoned
        ) or any(
            not entry.read_only and not is_done(entry.job)
            for entry in STATE._jobs
        )


def _identity(job: Any) -> tuple[Any, Any] | None:
    job_id = getattr(job, "job_id", None)
    return None if job_id is None else (job_id, getattr(job, "location", None))


def cancel_quietly(client: Any, job: Any, *, timeout: float = 2.0) -> bool:
    """One jobs.cancel call, no retry; it returns at once and never raises.

    True when the call returned without an error; that is recorded on every
    registration of the job, matched by object or by job id and location
    (``QueryJob.result()`` swaps a retried job object's state).
    """
    identity = _identity(job)
    cancel = getattr(client, "cancel_job", None)
    if identity is None or not callable(cancel):
        return False
    try:
        # A plain number: the BigQuery client writes the timeout into a
        # request header as text, so a (connect, read) pair would be sent
        # as a malformed header value.
        cancel(identity[0], location=identity[1], retry=None, timeout=timeout)
    except Exception:
        return False
    with STATE._lock:
        for entry in STATE._jobs:
            if entry.job is job or _identity(entry.job) == identity:
                entry.cancelled = True
    return True


def await_cancelled(job: Any, *, seconds: float = 5.0) -> None:
    """After a cancel, reload a few seconds for DONE and unregister the job.

    For a best-effort job whose failure the run survives (the observation
    export), so a cancelled export does not keep the lease of a SUCCESS run.
    Skipped after SIGTERM, where nothing may wait.
    """
    if not callable(getattr(job, "reload", None)):
        return
    deadline = time.monotonic() + seconds
    while not STATE.stopping:
        _reload_once(job)
        if is_done(job):
            untrack_job(job)
            return
        if time.monotonic() >= deadline:
            return
        time.sleep(0.5)


def cancel_tracked(
    *, seconds: float = CANCEL_SECONDS,
    monotonic: Callable[[], float] = time.monotonic,
) -> None:
    """Best-effort cancel of every registered job inside one shared budget.

    Reads are cancelled too. Nothing reloads a job or waits for its final
    state. A job whose cancel call was skipped (budget spent) or failed is
    left unconfirmed, and ``drain_seconds`` keeps the lease for its whole
    job timeout.
    """
    with STATE._lock:
        active = [entry for entry in STATE._jobs if not is_done(entry.job)]
    deadline = monotonic() + seconds
    for entry in active:
        remaining = deadline - monotonic()
        if remaining <= 0:
            return
        if not entry.cancelled:
            cancel_quietly(entry.client, entry.job, timeout=remaining)


def drain_seconds() -> float:
    """How long a settling run keeps its lease.

    ``DRAIN_SECONDS`` only when the code can prove it: no table-changing
    submission in flight, none abandoned, and every unfinished registered
    table-changing job has a cancel call that returned without an error.
    Otherwise such a job can run to its job timeout: the largest full
    timeout among those, plus ``DRAIN_MARGIN_SECONDS``. Reads never count.
    """
    with STATE._lock:
        open_timeouts = [
            submission.timeout
            for submission in STATE._in_flight + STATE._abandoned
            if not submission.read_only
        ] + [
            entry.timeout for entry in STATE._jobs
            if not entry.read_only and not is_done(entry.job) and not entry.cancelled
        ]
    if not open_timeouts:
        return DRAIN_SECONDS
    return max(DRAIN_SECONDS, max(open_timeouts) + DRAIN_MARGIN_SECONDS)
