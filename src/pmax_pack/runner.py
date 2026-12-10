"""Manifest-driven BigQuery SQL runner.

The runner owns manifest validation, dependency ordering, strict Jinja
rendering, parameterized query jobs, assertion ledger writes, and dry-run cost
reporting. It never constructs a BigQuery client and never submits load jobs.
"""
from __future__ import annotations

import logging
import re
import time
from copy import deepcopy
from collections.abc import Iterable, Iterator, Mapping, Sequence
from concurrent.futures import (
    FIRST_COMPLETED,
    Executor,
    Future,
    ThreadPoolExecutor,
    wait,
)
from contextlib import contextmanager
from dataclasses import asdict, dataclass, is_dataclass
from datetime import date, datetime
from pathlib import Path
from threading import Lock
from typing import Any, Callable

import yaml
from jinja2 import Environment, StrictUndefined

from pmax_pack.labels import label_value
from pmax_pack.ledger import DEFAULT_MAXIMUM_BYTES_BILLED
from pmax_pack.schema import RAW_LATEST_KEYS, RAW_TABLES
from pmax_pack.statements import UnvalidatedConstruct, dry_run_statements, statements
from pmax_pack.termination import (
    RunTerminated,
    STATE,
    cancel_quietly,
    check_stop,
    critical,
    register_job,
    submitting,
    track_job,
)

KINDS = frozenset({"ddl", "table", "view", "assertion"})
# Wide enough for every ready step of the build stage once its DDL is in
# place (at most 10 per dependency level) plus all 12 assertions at once; the
# threads only wait on HTTP, so the vCPU is not the limit.
DEFAULT_MAX_WORKERS = 24
# Applied to every query a step or caller leaves unbounded. Nightly jobs take
# seconds; the ceiling leaves a wide rebuild room and turns a hang into a
# FAILED run instead of a silent one.
DEFAULT_QUERY_TIMEOUT_SECONDS = 1800
# A stage can hold many steps; as they complete the lease is renewed at most
# this often, so a long stage cannot outlive a lease budget.
LEASE_RENEW_SECONDS = 600
SEVERITIES = frozenset({"HARD", "SOFT"})
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class JobAccounting:
    """Thread-safe counters shared by every submission in one runtime.

    Stage barriers drain pooled work before changing the active stage. Counts
    describe accepted client submissions, including jobs whose result fails;
    streaming inserts and table metadata calls are not BigQuery jobs.
    """

    # bytes_billed, child_jobs and measured_jobs come from the statistics of
    # query jobs whose result() returned or raised with the job done:
    # measured_jobs says how many submissions the two sums cover.
    _FIELDS = (
        "query_jobs", "load_jobs", "export_jobs", "total_jobs",
        "load_path_jobs", "rows_loaded",
        "bytes_billed", "child_jobs", "measured_jobs",
    )

    def __init__(self, run_id: str, env: str) -> None:
        self.run_id = label_value(run_id)
        self.env = env
        self._stage = "startup"
        self._counts: dict[str, dict[str, int]] = {}
        self._lock = Lock()

    def set_stage(self, stage: str) -> None:
        """Set attribution for submissions made until the next stage barrier."""
        with self._lock:
            self._stage = stage

    def labels(self) -> dict[str, str]:
        """Take one consistent ownership snapshot before a submission."""
        with self._lock:
            return {
                "app": "pmax", "env": self.env, "run_id": self.run_id,
                "stage": label_value(self._stage),
            }

    def submitted(self, stage: str, kind: str, *, load_path: bool = False) -> None:
        """Count an accepted query, load, or export once."""
        with self._lock:
            counts = self._counts.setdefault(stage, dict.fromkeys(self._FIELDS, 0))
            counts[f"{kind}_jobs"] += 1
            counts["total_jobs"] += 1
            if load_path:
                counts["load_path_jobs"] += 1

    def loaded(self, stage: str, rows: int) -> None:
        """Add rows only after a load job completed successfully."""
        with self._lock:
            counts = self._counts.setdefault(stage, dict.fromkeys(self._FIELDS, 0))
            counts["rows_loaded"] += rows

    def measured(self, stage: str, *, bytes_billed: int, child_jobs: int) -> None:
        """Add one finished query job's billed bytes and child jobs."""
        with self._lock:
            counts = self._counts.setdefault(stage, dict.fromkeys(self._FIELDS, 0))
            counts["bytes_billed"] += bytes_billed
            counts["child_jobs"] += child_jobs
            counts["measured_jobs"] += 1

    def snapshot(self, stage: str | None = None) -> dict[str, int]:
        """Return a copied stage counter map, or totals over every stage."""
        with self._lock:
            if stage is not None:
                return dict(self._counts.get(stage, dict.fromkeys(self._FIELDS, 0)))
            return {
                field: sum(counts[field] for counts in self._counts.values())
                for field in self._FIELDS
            }

    def stages(self) -> dict[str, dict[str, int]]:
        """Return independent snapshots of all observed stages."""
        with self._lock:
            return {name: dict(counts) for name, counts in self._counts.items()}


class InstrumentedClient:
    """Add run labels and counters at the runtime's BigQuery submission edge.

    Delegating non-job APIs leaves streaming ledger writes and metadata reads
    unchanged. Query interception also covers direct ledger and EXPORT DATA
    paths, which do not call ``run_query``.
    """

    _UNWRAPPED_JOB_METHODS = frozenset({
        "create_job", "query_and_wait", "extract_table", "copy_table",
        "load_table_from_uri", "load_table_from_json", "load_table_from_dataframe",
    })

    def __init__(self, client: Any, accounting: JobAccounting) -> None:
        self._client = client
        self.accounting = accounting

    def __getattr__(self, name: str) -> Any:
        if name in self._UNWRAPPED_JOB_METHODS:
            raise RuntimeError(
                f"{name} is not instrumented; use the labelled query or "
                "load_table_from_file primitive"
            )
        return getattr(self._client, name)

    def _job_config(self, config: Any, default: Any) -> Any:
        config = deepcopy(config) if config is not None else default()
        config.labels = dict(config.labels or {}) | self.accounting.labels()
        return config

    @staticmethod
    def _job_timeout(config: Any) -> float:
        """The job's server-side timeout in seconds; a job without one gets
        the default, so every job this client submits is bounded."""
        if getattr(config, "job_timeout_ms", None) is None:
            config.job_timeout_ms = DEFAULT_QUERY_TIMEOUT_SECONDS * 1000
        return int(config.job_timeout_ms) / 1000

    def query(
        self, sql: str, *, job_config: Any = None, load_path: bool = False,
        **kwargs: Any,
    ) -> Any:
        """Submit a labeled query or SQL export without changing job waits."""
        from google.cloud import bigquery

        config = self._job_config(
            job_config,
            lambda: bigquery.QueryJobConfig(
                maximum_bytes_billed=DEFAULT_MAXIMUM_BYTES_BILLED,
            ),
        )
        if getattr(config, "dry_run", False):
            # A dry run creates no job: nothing to bound, count or cancel.
            check_stop()
            job = self._client.query(sql, job_config=config, **kwargs)
            timeout = None
        else:
            # The RPC counts as in flight until its job is registered; a job
            # registered after SIGTERM is cancelled in track_job.
            timeout = self._job_timeout(config)
            with submitting(timeout) as submission:
                job = self._client.query(sql, job_config=config, **kwargs)
                track_job(self._client, job, submission)
        kind = "export" if re.match(r"\s*EXPORT\s+DATA\b", sql, re.I) else "query"
        stage = config.labels["stage"]
        seen: set[tuple[Any, ...]] = set()
        lock = Lock()

        def record(submitted_job: Any) -> None:
            """Count each accepted job, excluding retries of its transport."""
            job_id = getattr(submitted_job, "job_id", None)
            identity = (
                getattr(submitted_job, "project", None),
                getattr(submitted_job, "location", None), job_id,
            ) if job_id is not None else (id(submitted_job),)
            with lock:
                if identity in seen:
                    return
                seen.add(identity)
                self.accounting.submitted(stage, kind, load_path=load_path)

        record(job)
        if timeout is not None:
            self._meter(job, stage)
        retry_query = getattr(job, "_retry_do_query", None)
        if callable(retry_query):
            # The pinned SDK's QueryJob.result replaces failed jobs through
            # this closure, bypassing Client.query, and retains the closure
            # across replacements. Keep its retry policy and job-ID handling.
            # The replacement is registered under the job that started the
            # call before ``QueryJob.result()`` swaps that object's state to
            # it, and leaves the registry when that call's ``result()`` ends.
            # After SIGTERM it is cancelled at registration.
            def counted_retry() -> Any:
                with submitting(timeout or DEFAULT_QUERY_TIMEOUT_SECONDS) as submission:
                    replacement = retry_query()
                    record(replacement)
                    register_job(self._client, replacement, submission, group=job)
                return replacement

            job._retry_do_query = counted_retry
        return job

    def _meter(self, job: Any, stage: str) -> None:
        """Read billed bytes and child jobs once the job's own wait ends.

        The statistics come with the job resource that ``result()`` already
        fetched, so this makes no call. A wait that ends before the job is
        done (a client timeout) records nothing; a later wait can. A retried
        job takes its replacement's state, so the final attempt is the one
        measured.
        """
        wait = getattr(job, "result", None)
        if not callable(wait):
            return
        lock = Lock()
        measured = False

        def measure() -> None:
            nonlocal measured
            if getattr(job, "state", None) != "DONE":
                return
            with lock:
                if measured:
                    return
                measured = True
            billed = getattr(job, "total_bytes_billed", None)
            children = getattr(job, "num_child_jobs", None)
            self.accounting.measured(
                stage,
                bytes_billed=int(billed) if isinstance(billed, int) else 0,
                child_jobs=int(children) if isinstance(children, int) else 0,
            )

        def result(*args: Any, **kwargs: Any) -> Any:
            try:
                value = wait(*args, **kwargs)
            except BaseException:
                measure()
                raise
            measure()
            return value

        job.result = result

    def load_table_from_file(
        self, file_obj: Any, destination: Any, *, job_config: Any = None,
        **kwargs: Any,
    ) -> Any:
        """Submit a labeled load; the loader records rows after its result wait."""
        from google.cloud import bigquery

        config = self._job_config(job_config, bigquery.LoadJobConfig)
        timeout = self._job_timeout(config)
        with submitting(timeout) as submission:
            job = self._client.load_table_from_file(
                file_obj, destination, job_config=config, **kwargs,
            )
            track_job(self._client, job, submission)
        self.accounting.submitted(config.labels["stage"], "load", load_path=True)
        return job


class ManifestError(ValueError):
    """Raised when a manifest cannot safely resolve to an executable DAG."""


class AssertionFailure(RuntimeError):
    """Raised after all selected steps finish when HARD assertions failed."""

    def __init__(self, failures: Sequence["AssertionResult"]) -> None:
        self.failures = tuple(failures)
        names = ", ".join(dict.fromkeys(failure.assertion for failure in failures))
        super().__init__(f"HARD assertion failure(s): {names}")


class StepExecutionFailure(RuntimeError):
    """Raised after independent work drains when one or more SQL jobs failed."""

    def __init__(
        self,
        failures: Mapping[str, Exception],
        skipped: Sequence[str],
        assertion_failures: Sequence["AssertionResult"],
    ) -> None:
        self.failures = dict(failures)
        self.skipped = tuple(skipped)
        self.assertion_failures = tuple(assertion_failures)
        detail = "; ".join(f"{name}: {error}" for name, error in failures.items())
        if skipped:
            detail += f"; blocked dependent(s): {', '.join(skipped)}"
        if assertion_failures:
            detail += f"; {AssertionFailure(assertion_failures)}"
        super().__init__(f"SQL step failure(s): {detail}")


@contextmanager
def execution_pool(
    *,
    serial: bool = False,
    max_workers: int = DEFAULT_MAX_WORKERS,
    executor: Executor | None = None,
) -> Iterator[Executor]:
    """Borrow the run's pool or own a bounded pool for a standalone call."""
    if (
        isinstance(max_workers, bool)
        or not isinstance(max_workers, int)
        or max_workers < 1
    ):
        raise ValueError("max_workers must be a positive integer")
    if executor is not None:
        yield executor
    else:
        pool = ThreadPoolExecutor(
            max_workers=1 if serial else max_workers, thread_name_prefix="pmax-query",
        )
        try:
            yield pool
        finally:
            # After SIGTERM, never join workers blocked in a job wait.
            pool.shutdown(wait=not STATE.stopping, cancel_futures=STATE.stopping)


@dataclass(frozen=True)
class Step:
    """One validated manifest step."""

    name: str
    kind: str
    sql: str
    depends_on: tuple[str, ...]
    sql_path: Path
    partition_field: str | None = None
    clustering_fields: tuple[str, ...] = ()
    severity: str | None = None
    timeout_seconds: float | None = None
    maximum_bytes_billed: int | None = None
    target_dataset: str = "marts"
    creates: tuple[str, ...] = ()


@dataclass(frozen=True)
class Manifest:
    """A manifest and the ordered-as-authored steps it contains."""

    version: int | str
    steps: tuple[Step, ...]
    path: Path
    sql_root: Path


@dataclass(frozen=True)
class QueryResult:
    """Small, client-neutral result returned by the query primitive."""

    bytes_processed: int
    rows: Iterator[Any]
    job_id: str | None


@dataclass(frozen=True)
class StepResult:
    """Execution metadata for one manifest step."""

    name: str
    kind: str
    bytes_processed: int
    job_id: str | None


@dataclass(frozen=True)
class AssertionResult:
    """Normalized assertion row written to the append-only ledger."""

    assertion: str
    severity: str
    passed: bool
    observed: Any
    expected: Any
    detail: str | None


def _step_name(raw: Any, index: int) -> str:
    if not isinstance(raw, dict):
        raise ManifestError(f"step #{index}: must be a mapping")
    name = raw.get("name")
    if not isinstance(name, str) or not name.strip():
        raise ManifestError(f"step #{index}: name must be a non-empty string")
    return name.strip()


def _string_list(value: Any, *, step: str, field: str) -> tuple[str, ...]:
    if value is None:
        return ()
    if not isinstance(value, list) or any(
        not isinstance(item, str) or not item.strip() for item in value
    ):
        raise ManifestError(f"step {step}: {field} must be a list of names")
    return tuple(item.strip() for item in value)


def _positive_number(value: Any, *, step: str, field: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0:
        raise ManifestError(f"step {step}: {field} must be greater than zero")
    return float(value)


def _positive_int(value: Any, *, step: str, field: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ManifestError(f"step {step}: {field} must be a positive integer")
    return value


def _identifier(value: Any, *, step: str, field: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not _IDENTIFIER_RE.fullmatch(value):
        raise ManifestError(f"step {step}: {field} is not a valid BigQuery identifier")
    return value


def _resolve_sql_path(sql_root: Path, relative: Any, *, step: str) -> tuple[str, Path]:
    if not isinstance(relative, str) or not relative.strip():
        raise ManifestError(f"step {step}: sql must be a non-empty relative path")
    sql = relative.strip()
    relative_path = Path(sql)
    if relative_path.is_absolute() or relative_path.suffix.lower() != ".sql":
        raise ManifestError(f"step {step}: sql must name a relative .sql file: {sql}")
    root = sql_root.resolve()
    candidate = (sql_root / relative_path).resolve()
    if not candidate.is_relative_to(root):
        raise ManifestError(f"step {step}: sql path escapes the SQL directory: {sql}")
    if not candidate.is_file():
        raise ManifestError(f"step {step}: missing SQL file {sql}")
    return sql, candidate


def load_manifest(path: str | Path) -> Manifest:
    """Load and validate a YAML manifest and every referenced SQL file."""
    manifest_path = Path(path)
    try:
        raw = yaml.safe_load(manifest_path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise ManifestError(f"manifest {manifest_path}: cannot load: {exc}") from exc
    if not isinstance(raw, dict):
        raise ManifestError(f"manifest {manifest_path}: root must be a mapping")
    if raw.get("version") is None:
        raise ManifestError(f"manifest {manifest_path}: version is required")
    steps_raw = raw.get("steps")
    if not isinstance(steps_raw, list) or not steps_raw:
        raise ManifestError(f"manifest {manifest_path}: zero steps resolved")

    sql_root = manifest_path.parent / "sql"
    sql_files = sorted(sql_root.rglob("*.sql")) if sql_root.is_dir() else []
    if not sql_files:
        raise ManifestError(
            f"manifest {manifest_path}: SQL directory has zero SQL files"
        )

    steps: list[Step] = []
    names: set[str] = set()
    for index, item in enumerate(steps_raw, start=1):
        name = _step_name(item, index)
        if name in names:
            raise ManifestError(f"step {name}: duplicate name")
        names.add(name)

        kind = item.get("kind")
        if kind not in KINDS:
            raise ManifestError(f"step {name}: unknown kind {kind!r}")
        target_dataset = item.get("target_dataset", "marts")
        if target_dataset not in ("marts", "reporting"):
            raise ManifestError(
                f"step {name}: target_dataset must be marts or reporting"
            )
        if kind == "assertion" and target_dataset == "reporting":
            raise ManifestError(
                f"step {name}: assertion cannot target reporting"
            )
        sql, sql_path = _resolve_sql_path(sql_root, item.get("sql"), step=name)
        depends_on = _string_list(
            item.get("depends_on", []), step=name, field="depends_on"
        )
        if name in depends_on:
            raise ManifestError(f"step {name}: cannot depend on itself")

        partition_field = _identifier(
            item.get("partition_field"), step=name, field="partition_field"
        )
        clustering_fields = _string_list(
            item.get("clustering_fields", []),
            step=name,
            field="clustering_fields",
        )
        for clustering_field in clustering_fields:
            _identifier(
                clustering_field,
                step=name,
                field=f"clustering field {clustering_field}",
            )
        if len(clustering_fields) > 4:
            raise ManifestError(f"step {name}: clustering_fields exceeds BigQuery limit 4")

        severity: str | None = None
        if kind == "assertion":
            severity_raw = item.get("severity", "HARD")
            if not isinstance(severity_raw, str) or severity_raw.upper() not in SEVERITIES:
                raise ManifestError(
                    f"step {name}: assertion severity must be HARD or SOFT"
                )
            severity = severity_raw.upper()
        elif item.get("severity") is not None:
            raise ManifestError(f"step {name}: severity is valid only for assertions")

        creates = _string_list(item.get("creates"), step=name, field="creates")
        if creates and kind != "table":
            raise ManifestError(f"step {name}: creates is valid only for table steps")
        if len(set(creates)) != len(creates):
            raise ManifestError(f"step {name}: creates names a table twice")
        for table in creates:
            _identifier(table, step=name, field=f"created table {table}")

        steps.append(
            Step(
                name=name,
                kind=kind,
                sql=sql,
                depends_on=depends_on,
                sql_path=sql_path,
                target_dataset=target_dataset,
                partition_field=partition_field,
                clustering_fields=clustering_fields,
                severity=severity,
                timeout_seconds=_positive_number(
                    item.get("timeout_seconds"),
                    step=name,
                    field="timeout_seconds",
                ),
                maximum_bytes_billed=_positive_int(
                    item.get("maximum_bytes_billed"),
                    step=name,
                    field="maximum_bytes_billed",
                ),
                creates=creates,
            )
        )

    manifest = Manifest(
        version=raw["version"],
        steps=tuple(steps),
        path=manifest_path.resolve(),
        sql_root=sql_root.resolve(),
    )
    toposort(manifest.steps)
    return manifest


def toposort(steps: Sequence[Step]) -> list[Step]:
    """Return dependency-first steps while preserving authored sibling order."""
    by_name: dict[str, Step] = {}
    for step in steps:
        if step.name in by_name:
            raise ManifestError(f"step {step.name}: duplicate name")
        by_name[step.name] = step

    for step in steps:
        for dependency in step.depends_on:
            if dependency == step.name:
                raise ManifestError(f"step {step.name}: cannot depend on itself")
            if dependency not in by_name:
                raise ManifestError(
                    f"step {step.name}: unknown dependency {dependency}"
                )

    ordered: list[Step] = []
    state: dict[str, int] = {}
    stack: list[str] = []

    def visit(name: str) -> None:
        mark = state.get(name, 0)
        if mark == 2:
            return
        if mark == 1:
            start = stack.index(name)
            cycle = stack[start:] + [name]
            raise ManifestError(
                f"step {name}: dependency cycle {' -> '.join(cycle)}"
            )
        state[name] = 1
        stack.append(name)
        for dependency in by_name[name].depends_on:
            visit(dependency)
        stack.pop()
        state[name] = 2
        ordered.append(by_name[name])

    for step in steps:
        visit(step.name)
    return ordered


def _object_mapping(value: Any) -> dict[str, Any]:
    if isinstance(value, Mapping):
        return dict(value)
    if is_dataclass(value) and not isinstance(value, type):
        return asdict(value)
    try:
        return dict(vars(value))
    except TypeError as exc:
        raise ManifestError("render context object must expose named fields") from exc


def _render_context(step: Step, config: Any, ctx: Any) -> dict[str, Any]:
    try:
        project = str(config.deployment.project)
        datasets = _object_mapping(config.datasets)
        cohort_days = list(config.cohort_days)
        reporting_window_days = config.reporting_window_days
        storage = config.storage
        tolerances = _object_mapping(config.tolerances)
    except AttributeError as exc:
        raise ManifestError(f"step {step.name}: config missing render field {exc}") from exc
    try:
        ctx.as_of
        ctx.run_id
        window_days = (ctx.as_of - ctx.window_start).days
    except AttributeError as exc:
        raise ManifestError(f"step {step.name}: run context missing field {exc}") from exc
    context: dict[str, Any] = {
        "project": project,
        "datasets": datasets,
        "cohort_days": cohort_days,
        "window_days": window_days,
        "reporting_window_days": reporting_window_days,
        "storage": storage,
        "tolerances": tolerances,
        "as_of": "@as_of",
        "run_id": "@run_id",
    }
    for name, dataset in datasets.items():
        context[f"{name}_dataset"] = dataset
    if "raw" in datasets:
        context["raw_latest"] = _raw_latest_reader(
            project, str(datasets["raw"]), window_days
        )
    return context


# Read range per raw partition column. "window" is the reporting window every
# fact reader uses; "as_of" is the night's entity snapshot; "history" is every
# entity snapshot up to the night, for first-seen and last-seen bounds.
_RAW_READ_SCOPES = {
    "window": (
        "date",
        "date BETWEEN DATE_SUB(@as_of, INTERVAL {window_days} DAY) AND @as_of",
    ),
    "as_of": ("snapshot_date", "snapshot_date = @as_of"),
    "history": ("snapshot_date", "snapshot_date <= @as_of"),
}


def _raw_latest_reader(project: str, raw_dataset: str, window_days: int) -> Any:
    """Bind ``raw_latest(table, scope)`` for one render.

    The returned subquery reads one raw table inside the scope's partition
    range and keeps only the latest load per natural key (RAW_LATEST_KEYS):
    newest ``loaded_at``, then the greatest ``run_id``. It selects every raw
    column, with ``run_id`` renamed to ``source_run_id``.
    """

    def raw_latest(table: str, scope: str) -> str:
        spec = RAW_TABLES.get(table)
        key = RAW_LATEST_KEYS.get(table)
        if spec is None or key is None:
            raise ManifestError(f"raw_latest: {table!r} is not a raw table")
        if scope not in _RAW_READ_SCOPES:
            raise ManifestError(f"raw_latest: unknown scope {scope!r}")
        column, predicate = _RAW_READ_SCOPES[scope]
        if spec.partition_field != column:
            raise ManifestError(
                f"raw_latest: scope {scope!r} needs a {column} table, "
                f"{table} is partitioned by {spec.partition_field}"
            )
        return (
            "(\n"
            "  SELECT * EXCEPT (run_id), run_id AS source_run_id\n"
            f"  FROM `{project}.{raw_dataset}.{table}`\n"
            f"  WHERE {predicate.format(window_days=window_days)}\n"
            "  QUALIFY ROW_NUMBER() OVER (\n"
            f"    PARTITION BY {', '.join(key)}\n"
            "    ORDER BY loaded_at DESC, run_id DESC\n"
            "  ) = 1\n"
            ")"
        )

    return raw_latest


def _target(step: Step, config: Any) -> str:
    if not _IDENTIFIER_RE.fullmatch(step.name):
        raise ManifestError(
            f"step {step.name}: name must be a BigQuery identifier for {step.kind}"
        )
    try:
        project = str(config.deployment.project)
        dataset = str(getattr(config.datasets, step.target_dataset))
    except AttributeError as exc:
        raise ManifestError(f"step {step.name}: config missing target field {exc}") from exc
    return f"`{project}.{dataset}.{step.name}`"


def created_tables(step: Step) -> tuple[str, ...]:
    """Name the permanent tables a step creates in its target dataset.

    render() builds a ddl step's CREATE from the step name; a table step whose
    SQL creates tables lists them under the manifest key ``creates``.
    """
    return (step.name,) if step.kind == "ddl" else step.creates


def render(step: Step, config: Any, ctx: Any) -> str:
    """Render one SQL template with strict variables and parameter placeholders.

    ``as_of`` and ``run_id`` render to ``@as_of`` and ``@run_id``. Their values
    are supplied only through BigQuery query parameters by ``run_manifest``.
    DDL and view steps reject either placeholder because those job kinds receive
    no query parameters.
    """
    template_text = step.sql_path.read_text(encoding="utf-8")
    environment = Environment(
        undefined=StrictUndefined,
        autoescape=False,
        keep_trailing_newline=True,
    )
    rendered = environment.from_string(template_text).render(
        **_render_context(step, config, ctx)
    ).strip()
    if not rendered:
        raise ManifestError(f"step {step.name}: rendered SQL is empty")
    if step.kind in {"ddl", "view"}:
        surviving_parameters = sorted(
            set(re.findall(r"@(?:as_of|run_id)\b", rendered))
        )
        if surviving_parameters:
            raise ManifestError(
                f"step {step.name}: rendered {step.kind} SQL contains forbidden "
                f"query parameter(s): {', '.join(surviving_parameters)}"
            )
    if step.kind == "ddl":
        clauses = [f"CREATE TABLE IF NOT EXISTS {_target(step, config)}"]
        if step.partition_field:
            clauses.append(f"PARTITION BY {step.partition_field}")
        if step.clustering_fields:
            clauses.append(f"CLUSTER BY {', '.join(step.clustering_fields)}")
        clauses.extend(("AS", rendered))
        return "\n".join(clauses)
    if step.kind == "view":
        return f"CREATE OR REPLACE VIEW {_target(step, config)} AS\n{rendered}"
    return rendered


def _query_parameter(name: str, value: Any) -> Any:
    from google.cloud import bigquery

    if isinstance(value, datetime):
        parameter_type = "TIMESTAMP"
    elif isinstance(value, date):
        parameter_type = "DATE"
    elif isinstance(value, bool):
        parameter_type = "BOOL"
    elif isinstance(value, int):
        parameter_type = "INT64"
    elif isinstance(value, float):
        parameter_type = "FLOAT64"
    elif isinstance(value, str):
        parameter_type = "STRING"
    else:
        raise TypeError(f"query parameter {name}: unsupported value type")
    return bigquery.ScalarQueryParameter(name, parameter_type, value)


def run_query(
    client: Any,
    sql: str,
    params: Mapping[str, Any],
    maximum_bytes_billed: int,
    dry_run: bool,
    timeout_seconds: float | None,
    job_labels: Mapping[str, str],
    job_id_prefix: str | None = None,
    *,
    load_path: bool = False,
) -> QueryResult:
    """Submit the runner's single BigQuery query-job primitive."""
    from google.cloud import bigquery

    if isinstance(maximum_bytes_billed, bool) or maximum_bytes_billed <= 0:
        raise ValueError("maximum_bytes_billed must be greater than zero")
    query_parameters = [
        _query_parameter(name, value) for name, value in params.items()
    ]
    job_config = bigquery.QueryJobConfig(
        query_parameters=query_parameters,
        maximum_bytes_billed=maximum_bytes_billed,
        dry_run=dry_run,
        use_query_cache=False if dry_run else True,
        labels=dict(job_labels),
    )
    if timeout_seconds is None:
        timeout_seconds = DEFAULT_QUERY_TIMEOUT_SECONDS
    job_config.job_timeout_ms = max(1, int(timeout_seconds * 1000))
    # Let the client generate the unique suffix and retain its retry handling.
    prefix = job_id_prefix or f"pmax_{label_value(job_labels.get('run_id', 'query'))}_"
    accounting_kwargs = (
        {"load_path": load_path} if isinstance(client, InstrumentedClient) else {}
    )
    check_stop()
    job = client.query(
        sql, job_config=job_config, job_id_prefix=prefix, **accounting_kwargs,
    )
    if dry_run:
        rows: Iterator[Any] = iter(())
    else:
        try:
            rows = iter(job.result(timeout=timeout_seconds))
        except TimeoutError:
            # The client wait ended; stop the job too.
            cancel_quietly(client, job)
            raise
    bytes_processed = int(getattr(job, "total_bytes_processed", 0) or 0)
    job_id_raw = getattr(job, "job_id", None)
    job_id = str(job_id_raw) if job_id_raw is not None else None
    return QueryResult(
        bytes_processed=bytes_processed,
        rows=rows,
        job_id=job_id,
    )


class StatementValidationError(RuntimeError):
    """One statement of a multi-statement step did not validate."""

    def __init__(self, step: str, number: int, cause: BaseException) -> None:
        self.step = step
        self.number = number
        super().__init__(
            f"dry run of {step} statement {number} did not validate: {cause}"
        )


def _dry_run_script(
    client: Any,
    step: Step,
    sql: str,
    params: Mapping[str, Any],
    maximum_bytes_billed: int,
    job_labels: Mapping[str, str],
    job_id_prefix: str,
) -> QueryResult:
    """Dry run each statement of a script on its own.

    A BigQuery dry run of a script stops at the first DDL statement and does
    not support TEMP TABLE, so the later statements would never be checked.
    Each statement goes through ``run_query`` (the same client path, labels,
    byte cap and job id prefix as the step) with only the parameters it uses.
    The first statement that does not validate stops the step, named by step
    and statement number. The step reports the sum of the statements'
    estimated bytes and the first statement's job id.
    """
    try:
        split = dry_run_statements(sql)
    except UnvalidatedConstruct as exc:
        raise StatementValidationError(step.name, exc.number, exc) from exc
    total = 0
    job_id: str | None = None
    for number, statement in split:
        used = {
            name: value for name, value in params.items()
            if re.search(rf"@{re.escape(name)}\b", statement)
        }
        try:
            result = run_query(
                client, statement, used, maximum_bytes_billed, True,
                step.timeout_seconds, job_labels, job_id_prefix=job_id_prefix,
            )
        except Exception as exc:  # RunTerminated is a BaseException and passes
            raise StatementValidationError(step.name, number, exc) from exc
        total += result.bytes_processed
        if job_id is None:
            job_id = result.job_id
    return QueryResult(bytes_processed=total, rows=iter(()), job_id=job_id)


def _row_mapping(row: Any) -> dict[str, Any]:
    if isinstance(row, Mapping):
        return dict(row)
    if hasattr(row, "keys"):
        return {key: row[key] for key in row.keys()}
    return dict(row)


def _assertion_rows(step: Step, rows: Iterable[Any]) -> list[AssertionResult]:
    normalized: list[AssertionResult] = []
    for row in rows:
        values = _row_mapping(row)
        passed_value = values.get("passed")
        passed = passed_value if isinstance(passed_value, bool) else False
        detail_raw = values.get("detail")
        detail = None if detail_raw is None else str(detail_raw)
        if not isinstance(passed_value, bool):
            detail = detail or "assertion row is missing a BOOL passed field"
        normalized.append(
            AssertionResult(
                assertion=step.name,
                severity=step.severity or "HARD",
                passed=passed,
                observed=values.get("observed"),
                expected=values.get("expected"),
                detail=detail,
            )
        )
    if not normalized:
        normalized.append(
            AssertionResult(
                assertion=step.name,
                severity=step.severity or "HARD",
                passed=False,
                observed=0,
                expected="at least one row",
                detail="assertion returned zero rows",
            )
        )
    return normalized


def _selected_steps(steps: Sequence[Step], only: Iterable[str] | str | None) -> list[Step]:
    ordered = toposort(steps)
    if only is None:
        return ordered
    requested = {only} if isinstance(only, str) else set(only)
    by_name = {step.name: step for step in steps}
    unknown = sorted(requested - by_name.keys())
    if unknown:
        raise ManifestError(f"unknown only step(s): {', '.join(unknown)}")
    selected: set[str] = set()

    def add_with_dependencies(name: str) -> None:
        if name in selected:
            return
        for dependency in by_name[name].depends_on:
            add_with_dependencies(dependency)
        selected.add(name)

    for name in requested:
        add_with_dependencies(name)
    return [step for step in ordered if step.name in selected]


def _existing_ddl_tables(client: Any, config: Any, steps: Sequence[Step]) -> set[str]:
    """``dataset.table`` names already present for the selection's ddl steps.

    One ``tables.list`` per target dataset when a stage starts. It is a
    metadata call, not a job: ``InstrumentedClient`` passes it through to the
    wrapped client unlabelled and uncounted, and nothing is registered for
    the stop path. A dataset that is missing, a client without the call, or a
    listing that fails leaves its ddl steps to be submitted as before.
    """
    datasets = {
        str(getattr(config.datasets, step.target_dataset))
        for step in steps if step.kind == "ddl"
    }
    if not datasets:
        return set()
    list_tables = getattr(client, "list_tables", None)
    if not callable(list_tables):
        return set()
    from google.api_core.exceptions import NotFound

    project = str(config.deployment.project)
    existing: set[str] = set()
    for dataset in sorted(datasets):
        check_stop()
        found: set[str] = set()
        try:
            # Kept only once every page arrived: a listing that fails half
            # way skips nothing.
            for item in list_tables(f"{project}.{dataset}", timeout=60):
                if getattr(item, "table_type", "TABLE") == "TABLE":
                    found.add(f"{dataset}.{item.table_id}")
            existing.update(found)
        except NotFound:
            continue
        except Exception as exc:
            logging.getLogger(__name__).warning(
                "listing %s failed; its ddl steps are submitted: %s", dataset, exc,
            )
    return existing


def _remaining_depth(steps: Sequence[Step]) -> dict[str, int]:
    """Steps on the longest chain from each step to the end of the selection.

    ``steps`` are in dependency order (toposorted), so one pass from the end
    sees every dependent before the step it depends on.
    """
    depth = {step.name: 1 for step in steps}
    for step in reversed(steps):
        for dependency in step.depends_on:
            if dependency in depth:
                depth[dependency] = max(depth[dependency], depth[step.name] + 1)
    return depth


def run_manifest(
    manifest: Manifest,
    client: Any,
    config: Any,
    ctx: Any,
    ledger: Any,
    dry_run: bool = False,
    only: Iterable[str] | str | None = None,
    maximum_bytes_billed: int | None = None,
    *,
    serial: bool = False,
    max_workers: int = DEFAULT_MAX_WORKERS,
    executor: Executor | None = None,
    renew_lease: Callable[[], None] | None = None,
) -> list[StepResult]:
    """Schedule ready steps and persist completed prefixes in DAG order.

    Callers own the stage barrier. Only selected in-stage dependencies belong
    here; the CLI waits for each stage and its ledger write before advancing.
    Failed steps block their descendants while independent work drains.
    ``renew_lease`` runs on this thread as steps complete, at most once per
    ``LEASE_RENEW_SECONDS``.
    """
    steps = _selected_steps(manifest.steps, only)
    if not steps:
        raise ManifestError(f"manifest {manifest.path}: zero steps selected")
    default_cap = maximum_bytes_billed
    if default_cap is None:
        default_cap = getattr(
            config,
            "maximum_bytes_billed",
            DEFAULT_MAXIMUM_BYTES_BILLED,
        )
    if isinstance(default_cap, bool) or not isinstance(default_cap, int) or default_cap <= 0:
        raise ManifestError("maximum_bytes_billed must be a positive integer")

    params = {"as_of": ctx.as_of, "run_id": ctx.run_id}
    labels = {"app": "pmax", "env": config.env, "run_id": label_value(ctx.run_id)}

    # A ddl step whose table exists submits nothing; CREATE TABLE IF NOT
    # EXISTS would change nothing. A dry run validates every statement. Views
    # are always submitted: CREATE OR REPLACE VIEW is what deploys a changed
    # definition, and comparing the stored view text with the rendered one is
    # not proven reliable without a live check.
    existing = set() if dry_run else _existing_ddl_tables(client, config, steps)

    def execute(step: Step) -> tuple[StepResult, list[AssertionResult]]:
        """Wait for the job and materialize assertion rows in its worker."""
        if step.kind == "ddl" and (
            f"{getattr(config.datasets, step.target_dataset)}.{step.name}" in existing
        ):
            return StepResult(
                name=step.name, kind=step.kind, bytes_processed=0, job_id=None,
            ), []
        step_params = {} if step.kind in {"ddl", "view"} else params
        sql = render(step, config, ctx)
        prefix = f"pmax_{label_value(ctx.run_id)}_{label_value(step.name)}_"
        if dry_run and len(statements(sql)) > 1:
            query_result = _dry_run_script(
                client, step, sql, step_params,
                step.maximum_bytes_billed or default_cap, labels, prefix,
            )
        else:
            query_result = run_query(
                client,
                sql,
                step_params,
                step.maximum_bytes_billed or default_cap,
                dry_run,
                step.timeout_seconds,
                labels,
                job_id_prefix=prefix,
            )
        assertions = (
            _assertion_rows(step, query_result.rows)
            if step.kind == "assertion" and not dry_run else []
        )
        return StepResult(
            name=step.name,
            kind=step.kind,
            bytes_processed=query_result.bytes_processed,
            job_id=query_result.job_id,
        ), assertions

    outcomes: dict[str, tuple[StepResult, list[AssertionResult]]] = {}
    errors: dict[str, Exception] = {}
    blocked: set[str] = set()
    failed: set[str] = set()
    # When more steps are ready than workers are free, the one with the
    # longest chain of selected steps still behind it goes first.
    depth = _remaining_depth(steps)
    pending = sorted(steps, key=lambda step: depth[step.name], reverse=True)
    running: dict[Future[tuple[StepResult, list[AssertionResult]]], Step] = {}
    results: list[StepResult] = []
    hard_failures: list[AssertionResult] = []
    next_to_record = 0
    # Settled assertion rows wait here, in manifest order, and reach the
    # ledger in one streaming insert when the stage's steps are done (or, on a
    # failure or stop, before the error leaves this call).
    unwritten: list[dict[str, Any]] = []

    def record_completed_prefix() -> None:
        """Collect only settled prefix entries, once, on the scheduler thread."""
        nonlocal next_to_record
        while next_to_record < len(steps):
            name = steps[next_to_record].name
            if name in outcomes:
                result, assertions = outcomes[name]
                results.append(result)
                for assertion in assertions:
                    unwritten.append({
                        "assertion": assertion.assertion,
                        "severity": assertion.severity,
                        "passed": assertion.passed,
                        "observed": assertion.observed,
                        "expected": assertion.expected,
                        "detail": assertion.detail,
                    })
                    if assertion.severity == "HARD" and not assertion.passed:
                        hard_failures.append(assertion)
            elif name not in errors and name not in blocked:
                break
            next_to_record += 1

    def write_assertions() -> None:
        """One insert for every collected row; a failed write is not retried.

        Steps that finished since the last pass are collected first, so an
        error on the way out loses none of them. SIGTERM is held back from
        taking the rows to sending them, so a row is never dropped between
        the two.
        """
        record_completed_prefix()
        with critical():
            rows = list(unwritten)
            unwritten.clear()
            if rows:
                ledger.assertion_results(run_id=ctx.run_id, results=rows)

    def write_assertions_quietly() -> None:
        """On the way out with another error: keep that error, log this one."""
        try:
            write_assertions()
        except Exception as exc:
            logging.getLogger(__name__).warning(
                "assertion rows not written: %s", exc,
            )

    limit = 1 if serial else max_workers
    terminated = False
    renewed_at = time.monotonic()
    with execution_pool(
        serial=serial, max_workers=max_workers, executor=executor,
    ) as pool:
        try:
            while pending or running:
                for step in list(pending):
                    if failed.intersection(step.depends_on):
                        blocked.add(step.name)
                        failed.add(step.name)
                        pending.remove(step)
                    elif len(running) < limit and all(
                        dependency in outcomes for dependency in step.depends_on
                    ):
                        running[pool.submit(execute, step)] = step
                        pending.remove(step)
                # Submit newly ready work before the scheduler performs ledger I/O.
                record_completed_prefix()
                if not running:
                    break
                done, _ = wait(running, return_when=FIRST_COMPLETED)
                for future in done:
                    step = running.pop(future)
                    try:
                        outcomes[step.name] = future.result()
                        if any(
                            row.severity == "HARD" and not row.passed
                            for row in outcomes[step.name][1]
                        ):
                            failed.add(step.name)
                    except Exception as exc:
                        errors[step.name] = exc
                        failed.add(step.name)
                if (
                    renew_lease is not None
                    and time.monotonic() - renewed_at >= LEASE_RENEW_SECONDS
                ):
                    renew_lease()
                    renewed_at = time.monotonic()
            record_completed_prefix()
            write_assertions()
        except RunTerminated:
            terminated = True
            for future in running:
                future.cancel()
            write_assertions_quietly()
            raise
        except Exception:
            write_assertions_quietly()
            raise
        finally:
            # A ledger failure must not let borrowed stage jobs outlive this
            # call. SIGTERM does not wait: the exit row and the lease release
            # must land inside the grace period.
            if running and not (terminated or STATE.stopping):
                wait(running)
    if errors:
        raise StepExecutionFailure(
            {step.name: errors[step.name] for step in steps if step.name in errors},
            [step.name for step in steps if step.name in blocked],
            hard_failures,
        )
    if hard_failures:
        raise AssertionFailure(hard_failures)
    return results

