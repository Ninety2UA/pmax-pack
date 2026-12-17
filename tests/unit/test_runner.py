"""Manifest DAG, execution, assertions, and dry-run tests for U3."""
from __future__ import annotations

import runpy
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml

from fakes import (
    ControlledClient, ListingClient, RecordingClient, RecordingLedger,
)
from pmax_pack.config import Datasets, Tolerances
from pmax_pack.pipeline import RunContext
from pmax_pack.runner import (
    DEFAULT_MAXIMUM_BYTES_BILLED,
    DEFAULT_QUERY_TIMEOUT_SECONDS,
    AssertionFailure,
    ManifestError,
    StepExecutionFailure,
    load_manifest,
    render,
    run_manifest,
    run_query,
)

FIXTURES = Path(__file__).parents[1] / "fixtures" / "manifests"
VALID_MANIFEST = FIXTURES / "valid" / "manifest.yaml"


def _graph(tmp_path: Path, graph: dict[str, list[str]], kind: str = "table"):
    """Build named synthetic jobs with explicit dependency edges."""
    return load_manifest(_write_manifest(tmp_path, [
        {"name": name, "kind": kind, "sql": f"{name}.sql", "depends_on": deps}
        for name, deps in graph.items()
    ], {name + ".sql": f"-- step: {name}\nSELECT 1" for name in graph}))


@pytest.fixture
def config() -> SimpleNamespace:
    return SimpleNamespace(
        deployment=SimpleNamespace(project="fixture-project"),
        datasets=Datasets(),
        cohort_days=[1, 7, 30],
        reporting_window_days=90,
        storage="window",
        env="ci",
        tolerances=Tolerances(),
        maximum_bytes_billed=9999,
    )


@pytest.fixture
def ctx() -> RunContext:
    return RunContext(
        run_id="fixture-run",
        mode="rebuild",
        as_of=date(2026, 8, 25),
        accounts_configured=["1234567890"],
        accounts_resolved=["1234567890"],
        image_digest="sha256:fixture",
        credential_fingerprint="fixture",
        checkpoint_hash="fixture",
        window_start=date(2026, 8, 1),
        window_end=date(2026, 8, 25),
        timezone="UTC",
        dry_run=False,
    )


def _write_manifest(
    tmp_path: Path,
    steps: list[dict[str, Any]],
    sql_files: dict[str, str] | None = None,
) -> Path:
    tmp_path.mkdir(parents=True, exist_ok=True)
    manifest_path = tmp_path / "manifest.yaml"
    manifest_path.write_text(
        yaml.safe_dump({"version": 1, "steps": steps}),
        encoding="utf-8",
    )
    sql_root = tmp_path / "sql"
    sql_root.mkdir()
    for relative, content in (sql_files or {}).items():
        target = sql_root / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    return manifest_path


@pytest.mark.parametrize(
    ("creates", "kind", "match"),
    [
        (["made", "made"], "table", "names a table twice"),
        (["not-an-identifier"], "table", "not a valid BigQuery identifier"),
        ("made", "table", "list of names"),
        (["made"], "ddl", "valid only for table steps"),
        (["made"], "view", "valid only for table steps"),
    ],
)
def test_manifest_creates_key_is_validated(
    tmp_path: Path, creates: Any, kind: str, match: str,
) -> None:
    path = _write_manifest(
        tmp_path,
        [{"name": "step", "kind": kind, "sql": "step.sql", "creates": creates}],
        {"step.sql": "SELECT 1"},
    )
    with pytest.raises(ManifestError, match=match):
        load_manifest(path)


def test_created_tables_reads_ddl_names_and_declared_table_targets(
    tmp_path: Path,
) -> None:
    from pmax_pack.runner import created_tables

    path = _write_manifest(
        tmp_path,
        [
            {"name": "shape", "kind": "ddl", "sql": "shape.sql"},
            {"name": "fill_shape", "kind": "table", "sql": "fill.sql"},
            {"name": "grouped", "kind": "table", "sql": "grouped.sql",
             "creates": ["grouped_a", "grouped_b"]},
        ],
        {"shape.sql": "SELECT 1", "fill.sql": "SELECT 1", "grouped.sql": "SELECT 1"},
    )
    assert [created_tables(step) for step in load_manifest(path).steps] == [
        ("shape",), (), ("grouped_a", "grouped_b"),
    ]


@pytest.mark.parametrize(
    ("steps", "match"),
    [
        (
            [
                {"name": "a", "kind": "table", "sql": "a.sql", "depends_on": ["b"]},
                {"name": "b", "kind": "table", "sql": "b.sql", "depends_on": ["a"]},
            ],
            "a.*cycle|cycle.*a",
        ),
        (
            [
                {
                    "name": "child",
                    "kind": "table",
                    "sql": "child.sql",
                    "depends_on": ["missing"],
                }
            ],
            "child.*missing",
        ),
        (
            [
                {"name": "same", "kind": "table", "sql": "a.sql", "depends_on": []},
                {"name": "same", "kind": "table", "sql": "b.sql", "depends_on": []},
            ],
            "same.*duplicate|duplicate.*same",
        ),
        (
            [{"name": "odd", "kind": "gaql", "sql": "a.sql", "depends_on": []}],
            "odd.*kind|kind.*odd",
        ),
        (
            [{"name": "self", "kind": "table", "sql": "a.sql", "depends_on": ["self"]}],
            "self.*depend",
        ),
    ],
)
def test_manifest_graph_errors_name_the_step(
    tmp_path: Path,
    steps: list[dict[str, Any]],
    match: str,
) -> None:
    sql_files = {"a.sql": "SELECT 1", "b.sql": "SELECT 1", "child.sql": "SELECT 1"}
    manifest_path = _write_manifest(tmp_path, steps, sql_files)

    with pytest.raises(ManifestError, match=match):
        load_manifest(manifest_path)


def test_missing_sql_names_the_step(tmp_path: Path) -> None:
    manifest_path = _write_manifest(
        tmp_path,
        [{"name": "lost", "kind": "table", "sql": "lost.sql", "depends_on": []}],
        {"other.sql": "SELECT 1"},
    )

    with pytest.raises(ManifestError, match="lost.*lost.sql"):
        load_manifest(manifest_path)


def test_sql_path_traversal_names_step_and_escape(tmp_path: Path) -> None:
    manifest_path = _write_manifest(
        tmp_path / "case",
        [
            {
                "name": "escaped_step",
                "kind": "table",
                "sql": "../outside.sql",
                "depends_on": [],
            }
        ],
        {"inside.sql": "SELECT 1"},
    )
    outside_sql = manifest_path.parent / "outside.sql"
    outside_sql.write_text("SELECT 1", encoding="utf-8")

    with pytest.raises(
        ManifestError,
        match=r"escaped_step.*escapes.*\.\./outside\.sql",
    ):
        load_manifest(manifest_path)


def test_assertion_severity_defaults_to_hard(tmp_path: Path) -> None:
    manifest_path = _write_manifest(
        tmp_path,
        [
            {
                "name": "required_check",
                "kind": "assertion",
                "sql": "required_check.sql",
                "depends_on": [],
            }
        ],
        {
            "required_check.sql": (
                "SELECT TRUE AS passed, 1 AS observed, 1 AS expected"
            )
        },
    )

    assert load_manifest(manifest_path).steps[0].severity == "HARD"


def test_empty_steps_and_empty_sql_directory_are_hard_failures(tmp_path: Path) -> None:
    empty_steps = _write_manifest(tmp_path / "empty-steps", [], {"unused.sql": "SELECT 1"})
    with pytest.raises(ManifestError, match="zero steps|empty step"):
        load_manifest(empty_steps)

    empty_sql = _write_manifest(
        tmp_path / "empty-sql",
        [{"name": "one", "kind": "table", "sql": "one.sql", "depends_on": []}],
    )
    with pytest.raises(ManifestError, match="zero SQL files|empty SQL"):
        load_manifest(empty_sql)


def test_manifest_schema_and_topological_execution(
    config: SimpleNamespace,
    ctx: RunContext,
) -> None:
    manifest = load_manifest(VALID_MANIFEST)
    assert manifest.version == 1
    assert [step.name for step in manifest.steps] == [
        "hard_check",
        "summary",
        "base",
        "soft_check",
        "transform",
    ]
    transform = next(step for step in manifest.steps if step.name == "transform")
    assert transform.partition_field == "event_date"
    assert transform.clustering_fields == ("account_id",)

    client = RecordingClient()
    ledger = RecordingLedger()
    results = run_manifest(manifest, client, config, ctx, ledger, serial=True)

    assert [result.name for result in results] == [
        "base",
        "transform",
        "summary",
        "hard_check",
        "soft_check",
    ]
    assert "CREATE TABLE IF NOT EXISTS" in client.queries[0]
    assert "PARTITION BY event_date" in client.queries[0]
    assert "CLUSTER BY account_id" in client.queries[0]
    assert "CREATE OR REPLACE VIEW" in client.queries[2]
    # A step without its own timeout gets the runner default.
    default = DEFAULT_QUERY_TIMEOUT_SECONDS
    assert [job.result_timeouts for job in client.jobs] == [
        [default],
        [17],
        [default],
        [default],
        [default],
    ]
    assert [job_config.maximum_bytes_billed for job_config in client.job_configs] == [
        9999,
        1234,
        9999,
        9999,
        9999,
    ]
    assert [
        len(job_config.query_parameters) for job_config in client.job_configs
    ] == [0, 2, 0, 2, 2]
    assert all(
        job_config.labels == {"app": "pmax", "env": config.env, "run_id": "fixture-run"}
        for job_config in client.job_configs
    )
    for index in (1, 3, 4):
        job_config = client.job_configs[index]
        parameters = {param.name: param.value for param in job_config.query_parameters}
        assert parameters == {"as_of": date(2026, 8, 25), "run_id": "fixture-run"}
    assert [
        None if job_config.job_timeout_ms is None else int(job_config.job_timeout_ms)
        for job_config in client.job_configs
    ] == [
        default * 1000,
        17_000,
        default * 1000,
        default * 1000,
        default * 1000,
    ]
    assert "-- step: transform" in client.queries[1]
    assert [entry["assertion"] for entry in ledger.assertions] == [
        "hard_check",
        "soft_check",
    ]


def test_hard_failures_are_collected_after_soft_assertions(
    config: SimpleNamespace,
    ctx: RunContext,
) -> None:
    manifest = load_manifest(VALID_MANIFEST)
    client = RecordingClient({"hard_check": False, "soft_check": False})
    ledger = RecordingLedger()

    with pytest.raises(AssertionFailure, match="hard_check") as exc_info:
        run_manifest(manifest, client, config, ctx, ledger)

    assert "soft_check" not in str(exc_info.value)
    assert [entry["assertion"] for entry in ledger.assertions] == [
        "hard_check",
        "soft_check",
    ]
    assert [entry["severity"] for entry in ledger.assertions] == ["HARD", "SOFT"]
    assert all(entry["passed"] is False for entry in ledger.assertions)
    # The step label travels inside the statement text BigQuery logs.
    assert any("step: soft_check" in sql for sql in client.queries)


def test_only_subset_includes_transitive_dependencies(
    config: SimpleNamespace,
    ctx: RunContext,
) -> None:
    manifest = load_manifest(VALID_MANIFEST)
    client = RecordingClient()

    results = run_manifest(
        manifest,
        client,
        config,
        ctx,
        RecordingLedger(),
        only={"summary"},
    )

    assert [result.name for result in results] == ["base", "transform", "summary"]
    assert len(client.queries) == 3


def test_unknown_only_step_fails_before_any_query(
    config: SimpleNamespace,
    ctx: RunContext,
) -> None:
    client = RecordingClient()
    with pytest.raises(ManifestError, match="unknown only step.*absent"):
        run_manifest(
            load_manifest(VALID_MANIFEST),
            client,
            config,
            ctx,
            RecordingLedger(),
            only={"absent"},
        )
    assert client.queries == []


def test_dry_run_uses_query_jobs_only_and_reports_bytes(
    config: SimpleNamespace,
    ctx: RunContext,
) -> None:
    manifest = load_manifest(VALID_MANIFEST)
    client = RecordingClient()
    ledger = RecordingLedger()

    results = run_manifest(
        manifest, client, config, ctx, ledger, dry_run=True, serial=True,
    )

    assert len(client.queries) == 5
    assert all(job_config.dry_run is True for job_config in client.job_configs)
    assert all(job_config.use_query_cache is False for job_config in client.job_configs)
    assert all(job.result_timeouts == [] for job in client.jobs)
    assert ledger.assertions == []
    assert [result.bytes_processed for result in results] == [100, 200, 300, 400, 500]


def test_run_manifest_uses_runner_default_and_explicit_cap(
    config: SimpleNamespace,
    ctx: RunContext,
) -> None:
    del config.maximum_bytes_billed
    default_client = RecordingClient()
    run_manifest(
        load_manifest(VALID_MANIFEST),
        default_client,
        config,
        ctx,
        RecordingLedger(),
        only={"base"},
    )
    assert (
        default_client.job_configs[0].maximum_bytes_billed
        == DEFAULT_MAXIMUM_BYTES_BILLED
    )

    explicit_client = RecordingClient()
    run_manifest(
        load_manifest(VALID_MANIFEST),
        explicit_client,
        config,
        ctx,
        RecordingLedger(),
        only={"base"},
        maximum_bytes_billed=7777,
    )
    assert explicit_client.job_configs[0].maximum_bytes_billed == 7777


def test_run_query_signature_builds_bigquery_job_config() -> None:
    client = RecordingClient()
    result = run_query(
        client,
        "SELECT @as_of, @run_id",
        {"as_of": date(2026, 8, 25), "run_id": "run-1"},
        DEFAULT_MAXIMUM_BYTES_BILLED,
        False,
        9,
        {"app": "pmax", "run_id": "run-1"},
    )

    assert result.bytes_processed == 100
    assert result.job_id == "job-1"
    assert list(result.rows) == []
    assert client.jobs[0].result_timeouts == [9]
    assert client.job_configs[0].maximum_bytes_billed == 10 * 1024**3
    assert int(client.job_configs[0].job_timeout_ms) == 9_000
    assert {
        parameter.name: parameter.type_
        for parameter in client.job_configs[0].query_parameters
    } == {"as_of": "DATE", "run_id": "STRING"}


@pytest.mark.parametrize(
    ("kind", "placeholder"),
    [
        ("ddl", "@as_of"),
        ("ddl", "@run_id"),
        ("view", "@as_of"),
        ("view", "@run_id"),
    ],
)
def test_ddl_and_view_render_reject_surviving_query_parameters(
    tmp_path: Path,
    config: SimpleNamespace,
    ctx: RunContext,
    kind: str,
    placeholder: str,
) -> None:
    name = f"parameterized_{kind}"
    manifest_path = _write_manifest(
        tmp_path,
        [
            {
                "name": name,
                "kind": kind,
                "sql": "parameterized.sql",
                "depends_on": [],
            }
        ],
        {"parameterized.sql": f"SELECT {placeholder} AS planted_value"},
    )

    with pytest.raises(
        ManifestError,
        match=rf"{name}.*{placeholder}",
    ):
        render(load_manifest(manifest_path).steps[0], config, ctx)


@pytest.mark.parametrize("kind", ["ddl", "view"])
@pytest.mark.parametrize("target", [None, "marts", "reporting"])
def test_target_dataset_selects_wrapper_destination(
    tmp_path: Path, config: SimpleNamespace, ctx: RunContext,
    kind: str, target: str | None,
) -> None:
    config.datasets.reporting = "custom_reporting"
    step = {"name": "output", "kind": kind, "sql": "output.sql"}
    if target is not None:
        step["target_dataset"] = target
    manifest = load_manifest(_write_manifest(
        tmp_path, [step], {"output.sql": "SELECT 1 AS value"},
    ))
    dataset = "custom_reporting" if target == "reporting" else "pmax_marts"
    assert f"`fixture-project.{dataset}.output`" in render(
        manifest.steps[0], config, ctx,
    )


@pytest.mark.parametrize("severity", ["HARD", "SOFT"])
def test_reporting_targeted_assertion_is_refused_at_load(
    tmp_path: Path, severity: str,
) -> None:
    path = _write_manifest(tmp_path, [{
        "name": "invalid_check", "kind": "assertion", "sql": "check.sql",
        "target_dataset": "reporting", "severity": severity,
    }], {"check.sql": "SELECT TRUE AS passed"})
    with pytest.raises(ManifestError, match="invalid_check.*assertion.*reporting"):
        load_manifest(path)


@pytest.mark.parametrize("target", ["unknown", "raw", "reporting_verify", None, 1, []])
def test_unknown_target_dataset_is_refused_at_load(tmp_path: Path, target: Any) -> None:
    path = _write_manifest(tmp_path, [{
        "name": "invalid_target", "kind": "ddl", "sql": "output.sql",
        "target_dataset": target,
    }], {"output.sql": "SELECT 1 AS value"})
    with pytest.raises(ManifestError, match="invalid_target.*target_dataset"):
        load_manifest(path)


@pytest.mark.parametrize("field", ["reporting_window_days", "storage"])
def test_missing_reporting_render_field_fails_closed(
    config: SimpleNamespace, ctx: RunContext, field: str,
) -> None:
    delattr(config, field)
    step = load_manifest(VALID_MANIFEST).steps[0]
    with pytest.raises(ManifestError, match=f"config missing render field.*{field}"):
        render(step, config, ctx)


def test_reporting_render_variables(
    tmp_path: Path, config: SimpleNamespace, ctx: RunContext,
) -> None:
    config.datasets.reporting = "custom_reporting"
    config.reporting_window_days = 45
    config.storage = "incremental"
    path = _write_manifest(tmp_path, [{
        "name": "publish", "kind": "table", "sql": "publish.sql",
        "target_dataset": "reporting",
    }], {"publish.sql": (
        "SELECT {{ reporting_window_days }} AS days, '{{ storage }}' AS storage "
        "FROM `{{ project }}.{{ reporting_dataset }}.performance`"
    )})
    assert render(load_manifest(path).steps[0], config, ctx) == (
        "SELECT 45 AS days, 'incremental' AS storage "
        "FROM `fixture-project.custom_reporting.performance`"
    )


def test_parity_scratch_fixture_supplies_render_fields(bq_client) -> None:
    from parity_fixture_harness import _run_our_fixture_chain_bq

    created: set[str] = set()
    _run_our_fixture_chain_bq(
        bq_client, project="fixture-project", dataset="fixture_scratch_bq",
        run_date=date(2026, 8, 25), created_tables=created,
    )
    assert created == {"mart_bp_campaign", "mart_bp_asset_group", "mart_bp_extended"}
    assert len(bq_client.queries) == 6
    # Which dataset each statement names is part of its text only.
    assert all(".fixture_scratch_bq." in sql for sql in bq_client.queries)


def test_target_fails_closed_when_config_lacks_the_dataset_field(tmp_path: Path) -> None:
    """A reporting-targeted step never falls back to marts when the field is missing."""
    from pmax_pack.runner import ManifestError, _target

    path = _write_manifest(tmp_path, [{
        "name": "publish_probe", "kind": "table", "sql": "publish_probe.sql",
        "target_dataset": "reporting",
    }], {"publish_probe.sql": "SELECT 1"})
    step = load_manifest(path).steps[0]
    config = SimpleNamespace(
        deployment=SimpleNamespace(project="fixture-project"),
        datasets=SimpleNamespace(marts="pmax_marts"),
    )
    with pytest.raises(ManifestError, match="config missing target field.*reporting"):
        _target(step, config)


def test_parity_chain_refuses_reporting_targeted_step(bq_client, monkeypatch) -> None:
    """KD3: the parity chain renders marts-targeted steps only, never a publish."""
    from dataclasses import replace as dc_replace

    import parity_fixture_harness as harness
    import pmax_pack.runner as runner_module

    real = runner_module.load_manifest(harness.MANIFEST_PATH)
    steps = [
        dc_replace(step, target_dataset="reporting")
        if step.name == "build_mart_bp_extended" else step
        for step in real.steps
    ]
    # The harness imports load_manifest inside the function, so patch the runner module.
    monkeypatch.setattr(
        runner_module, "load_manifest", lambda path: dc_replace(real, steps=steps),
    )
    # The last chain step is retargeted: the guard must fire before the first query.
    with pytest.raises(ValueError, match="parity never publishes: step build_mart_bp_extended"):
        harness._run_our_fixture_chain_bq(
            bq_client, project="fixture-project", dataset="fixture_scratch_bq",
            run_date=date(2026, 8, 25), created_tables=set(),
        )
    assert bq_client.queries == []


def test_parse_gate_fixture_supplies_reporting_variables(tmp_path: Path) -> None:
    path = _write_manifest(tmp_path, [{
        "name": "publish", "kind": "table", "sql": "publish.sql",
        "target_dataset": "reporting",
    }], {"publish.sql": (
        "SELECT {{ reporting_window_days }} AS days, '{{ storage }}' AS storage "
        "FROM `{{ project }}.{{ reporting_dataset }}.performance`"
    )})
    script = Path(__file__).parents[2] / "scripts" / "parse_sql_templates.py"
    main = runpy.run_path(str(script))["main"]
    main.__globals__.update(MANIFEST=path, SQL_ROOT=path.parent / "sql")
    actual_render = main.__globals__["render"]

    def checked_render(step, config, ctx):
        assert config.reporting_window_days == 90
        assert config.storage == "window"
        return actual_render(step, config, ctx)

    main.__globals__["render"] = checked_render
    assert main() == 0


def test_readiness_releases_child_without_waiting_for_sibling(
    tmp_path, config, ctx,
):
    """Test dependency readiness; U1's SQL audit enforces writer exclusivity."""
    sibling_started = threading.Event()
    child_started = threading.Event()
    source_finished = threading.Event()
    sibling_finished = threading.Event()
    caller = threading.get_ident()
    worker_threads = []

    def execute(name):
        worker_threads.append(threading.get_ident())
        if name == "first_writer":
            assert sibling_started.wait(2), "independent sibling did not start"
            source_finished.set()
        elif name == "sibling":
            sibling_started.set()
            assert child_started.wait(2), "child waited for its unrelated sibling"
            sibling_finished.set()
        else:
            assert source_finished.is_set(), "overlapping writers"
            assert not sibling_finished.is_set(), "depth barrier delayed the child"
            child_started.set()
        return []

    manifest = _graph(tmp_path, {
        "first_writer": [], "second_writer": ["first_writer"], "sibling": [],
    })
    client = ControlledClient(execute)
    results = run_manifest(manifest, client, config, ctx, RecordingLedger())
    assert [item.name for item in results] == [
        "first_writer", "second_writer", "sibling",
    ]
    assert all(ident != caller for ident in worker_threads)


def test_ready_steps_start_by_remaining_depth_and_results_keep_manifest_order(
    tmp_path, config, ctx,
):
    """With one free worker the head of the longest chain starts first;
    the ledger and the result list keep the dependency order."""
    manifest = _graph(tmp_path, {
        "leaf": [], "head": [], "middle": ["head"], "tail": ["middle"],
    })
    client = ControlledClient(lambda name: [])
    results = run_manifest(
        manifest, client, config, ctx, RecordingLedger(), max_workers=1,
    )
    assert client.started == ["head", "middle", "leaf", "tail"]
    assert [item.name for item in results] == ["leaf", "head", "middle", "tail"]


def _ddl_manifest(tmp_path: Path) -> Manifest:
    return load_manifest(_write_manifest(tmp_path, [
        {"name": "present", "kind": "ddl", "sql": "present.sql"},
        {"name": "absent", "kind": "ddl", "sql": "absent.sql"},
        {"name": "shown", "kind": "view", "sql": "shown.sql", "depends_on": ["present"]},
        {"name": "fill", "kind": "table", "sql": "fill.sql", "depends_on": ["present"]},
    ], {name + ".sql": f"-- step: {name}\nSELECT 1 AS x" for name in (
        "present", "absent", "shown", "fill",
    )}))


def test_existing_ddl_table_submits_nothing_and_views_always_submit(
    tmp_path, config, ctx,
) -> None:
    """One listing per dataset; a ddl step whose table exists sends no job,
    a view is always sent, and the result list still names every step."""
    client = ListingClient({
        "fixture-project.pmax_marts": [("present", "TABLE"), ("shown", "VIEW")],
    })
    results = run_manifest(_ddl_manifest(tmp_path), client, config, ctx, RecordingLedger())
    assert client.listed == ["fixture-project.pmax_marts"]
    sent = [sql.split("step: ", 1)[1].splitlines()[0] for sql in client.queries]
    assert sorted(sent) == ["absent", "fill", "shown"]
    assert [item.name for item in results] == ["present", "absent", "shown", "fill"]
    assert next(item for item in results if item.name == "present").job_id is None


def test_dry_run_and_a_missing_dataset_submit_every_ddl_step(tmp_path, config, ctx) -> None:
    """A dry run validates every statement, and a first run whose dataset
    does not exist yet creates every table."""
    manifest = _ddl_manifest(tmp_path)
    listed = ListingClient({"fixture-project.pmax_marts": [("present", "TABLE")]})
    run_manifest(manifest, listed, config, ctx, RecordingLedger(), dry_run=True)
    assert listed.listed == []
    assert len(listed.queries) == 4
    first_run = ListingClient({})
    run_manifest(manifest, first_run, config, ctx, RecordingLedger())
    assert first_run.listed == ["fixture-project.pmax_marts"]
    assert len(first_run.queries) == 4


def test_pool_sizes_cover_the_widest_ready_set() -> None:
    """The SQL pool takes the widest ready build level and all twelve
    assertions; the load pool takes one worker per raw table."""
    from pmax_pack import loader
    from pmax_pack.runner import DEFAULT_MAX_WORKERS
    from pmax_pack.schema import RAW_TABLES

    assert DEFAULT_MAX_WORKERS == 24
    assert loader.POOL_SIZE == len(RAW_TABLES) == 25
    assert loader._LOAD_POOL._max_workers == loader.POOL_SIZE


def test_failed_step_blocks_descendants_and_drains_independent_work(
    tmp_path, config, ctx,
):
    def execute(name):
        if name == "broken":
            raise RuntimeError("fixture job boom")
        return []

    manifest = _graph(tmp_path, {
        "broken": [], "blocked": ["broken"], "grandchild": ["blocked"],
        "independent": [], "independent_child": ["independent"],
    })
    client = ControlledClient(execute)
    with pytest.raises(StepExecutionFailure, match="fixture job boom") as caught:
        run_manifest(manifest, client, config, ctx, RecordingLedger())
    assert set(client.started) == {"broken", "independent", "independent_child"}
    assert caught.value.skipped == ("blocked", "grandchild")


def test_assertions_complete_out_of_order_but_ledger_and_hard_aggregate_are_ordered(
    tmp_path, config, ctx,
):
    release_first = threading.Event()
    completed = []
    caller = threading.get_ident()
    ledger = RecordingLedger()
    ledger_threads = []
    record = ledger.assertion_results

    def write(**kwargs):
        ledger_threads.append(threading.get_ident())
        record(**kwargs)

    ledger.assertion_results = write

    def execute(name):
        if name == "check_0":
            assert release_first.wait(2), "assertions were not pooled"
        completed.append(name)
        if name == "check_1":
            release_first.set()

        def rows():
            assert threading.get_ident() != caller, "rows consumed on scheduler"
            yield {"passed": False, "observed": 0, "expected": 1}
        return rows()

    graph = {f"check_{index}": [] for index in range(12)}
    client = ControlledClient(execute)
    with pytest.raises(AssertionFailure) as caught:
        run_manifest(_graph(tmp_path, graph, "assertion"), client, config, ctx, ledger)
    assert completed[0] != "check_0"
    assert [item.assertion for item in caught.value.failures] == list(graph)
    assert [item["assertion"] for item in ledger.assertions] == list(graph)
    # The 12 rows go out in one insert, from the scheduler thread.
    assert ledger_threads == [caller]
    assert ledger.batches == [12]


def test_serial_fallback_reproduces_topological_order(tmp_path, config, ctx):
    manifest = _graph(tmp_path, {"child": ["parent"], "other": [], "parent": []})
    client = ControlledClient(lambda _: [])
    run_manifest(manifest, client, config, ctx, RecordingLedger(), serial=True)
    assert client.started == ["parent", "child", "other"]


def test_shared_pool_respects_worker_bound_and_remains_usable(tmp_path, config, ctx):
    lock = threading.Lock()
    paired = threading.Barrier(2)
    active = peak = 0

    def execute(name):
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
        paired.wait(timeout=2)
        with lock:
            active -= 1
        return []

    with ThreadPoolExecutor(max_workers=8) as pool:
        run_manifest(
            _graph(tmp_path, {f"step_{index}": [] for index in range(8)}),
            ControlledClient(execute), config, ctx, RecordingLedger(),
            max_workers=2, executor=pool,
        )
        assert pool.submit(lambda: "still open").result() == "still open"
    assert peak == 2


@pytest.mark.parametrize("workers", [0, -1, True, 1.5])
def test_invalid_worker_limit_refused_before_queries(tmp_path, config, ctx, workers):
    client = ControlledClient(lambda _: [])
    with pytest.raises(ValueError, match="max_workers"):
        run_manifest(
            _graph(tmp_path, {"one": []}), client, config, ctx, RecordingLedger(),
            max_workers=workers,
        )
    assert client.started == []


def test_each_query_gets_run_and_step_job_id_prefix(tmp_path, config, ctx):
    client = ControlledClient(lambda _: [])
    run_manifest(
        _graph(tmp_path, {"one": [], "two": []}), client, config, ctx,
        RecordingLedger(),
    )
    assert set(client.prefixes) == {"pmax_fixture-run_one_", "pmax_fixture-run_two_"}


def test_report_collectors_pool_and_keep_failure_order(monkeypatch, config, ctx):
    from pmax_pack import cli, report

    second_started = threading.Event()
    completed = []
    caller = threading.get_ident()

    def assertions(*args):
        assert second_started.wait(2), "collectors were not pooled"
        assert threading.get_ident() != caller
        completed.append("assertions")
        raise RuntimeError("assertion collection failed")

    def tables(*args):
        completed.append("tables")
        second_started.set()
        raise RuntimeError("table collection failed")

    monkeypatch.setattr(cli, "_assertion_checks", assertions)
    monkeypatch.setattr(cli, "_table_metrics", tables)
    monkeypatch.setattr(cli, "_cohort_metrics", lambda *a: (["lag"], ["coverage"], []))
    monkeypatch.setattr(cli, "_asset_participation_ratios", lambda *a: ["assets"])
    monkeypatch.setattr(cli, "_latest_parity", lambda *a: "parity")
    monkeypatch.setattr(cli, "_report_details", lambda *a: {"anomalies": ["detail"]})
    monkeypatch.setattr(cli, "_report_source", lambda **kwargs: kwargs)
    monkeypatch.setattr(report, "build_report", lambda source: source)
    monkeypatch.setattr(report, "write_report", lambda *a, **k: "fixture-report")
    config.buckets = SimpleNamespace(report_bucket="fixture-bucket")
    state = cli._ExecutionState()
    cli._write_runtime_report(
        state=state, ctx=ctx, config=config, bq_client=object(),
        storage_client=object(), ledger=object(), lease=object(),
    )
    assert completed == ["tables", "assertions"]
    assert state.report["handled_error"] == (
        "assertions: assertion collection failed; table metrics: table collection failed"
    )
    assert state.report["unknown_lag"] == ["lag"]
    assert state.report["asset_participation"] == ["assets"]
    assert state.report["parity"] == "parity"
    assert state.report["details"] == {"anomalies": ["detail"]}


@pytest.mark.parametrize("argv", [
    ["run"], ["backfill", "--account", "1234567890"],
    ["rebuild", "--as-of", "2026-08-25", "--target-dataset", "pmax_marts_verify"],
])
def test_cli_accepts_serial_fallback(argv):
    from pmax_pack.cli import _build_parser

    assert _build_parser().parse_args([*argv, "--serial"]).serial is True


def test_cohort_submission_waits_for_observe_ledger_commit(tmp_path, config, ctx):
    """Characterize run_mode with a synthetic registry, bypassing the CLI loop.

    The CLI-side fail_hard guard is test_cli_modes.py's
    test_runtime_hard_assertion_fails_validate_event_and_exits_one.
    """
    from pmax_pack.cli import _manifest_stages
    from pmax_pack.pipeline import STAGES_BY_MODE, Stage, run_mode

    committed = threading.Event()
    events = []

    class StageLedger(RecordingLedger):
        def run_started(self, **kwargs):
            pass

        def run_exited(self, **kwargs):
            pass

        def stage_started(self, *args, **kwargs):
            pass

        def stage_finished(self, run_id, stage, status, **kwargs):
            events.append(f"{stage}:committed")
            if stage == "observe":
                assert status == "SUCCESS"
                committed.set()

    manifest = _graph(tmp_path, {"int_observation_cells": []})
    selected = _manifest_stages(manifest)["build"]
    client = ControlledClient(lambda _: [])
    query = client.query

    def submit(*args, **kwargs):
        assert committed.is_set(), "cohort submitted before observe ledger write"
        events.append("cohort:submitted")
        return query(*args, **kwargs)

    client.query = submit
    ledger = StageLedger()
    registry = {
        name: Stage(name, lambda run_ctx: None) for name in STAGES_BY_MODE["run"]
    }
    registry["build"] = Stage("build", lambda run_ctx: run_manifest(
        selected, client, config, run_ctx, ledger,
    ) and None)
    assert run_mode("run", registry, ctx, ledger, object(), acquire_lease=False) == "SUCCESS"
    assert events.index("observe:committed") < events.index("cohort:submitted")


def test_failed_hard_assertion_blocks_dependents_but_soft_does_not(
    tmp_path, config, ctx,
):
    from dataclasses import replace

    manifest = _graph(tmp_path, {
        "hard": [], "blocked": ["hard"], "soft": [], "allowed": ["soft"],
    }, "assertion")
    manifest = replace(manifest, steps=tuple(
        replace(step, severity="SOFT") if step.name == "soft" else step
        for step in manifest.steps
    ))
    client = ControlledClient(lambda name: [{"passed": name == "allowed"}])
    ledger = RecordingLedger()
    with pytest.raises(AssertionFailure) as caught:
        run_manifest(manifest, client, config, ctx, ledger)
    assert [row.assertion for row in caught.value.failures] == ["hard"]
    assert set(client.started) == {"hard", "soft", "allowed"}
    assert client.started.index("soft") < client.started.index("allowed")
    assert [row["assertion"] for row in ledger.assertions] == ["hard", "soft", "allowed"]


def test_execution_failure_keeps_independent_hard_failure_evidence(tmp_path, config, ctx):
    from pmax_pack.runner import StepExecutionFailure

    def execute(name):
        if name == "broken":
            raise RuntimeError("job boom")
        return [{"passed": False}]

    ledger = RecordingLedger()
    with pytest.raises(StepExecutionFailure) as caught:
        run_manifest(
            _graph(tmp_path, {"broken": [], "hard": []}, "assertion"),
            ControlledClient(execute), config, ctx, ledger,
        )
    assert list(caught.value.failures) == ["broken"]
    assert [row.assertion for row in caught.value.assertion_failures] == ["hard"]
    assert [row["assertion"] for row in ledger.assertions] == ["hard"]
    assert "job boom" in str(caught.value)
    assert "HARD assertion failure(s): hard" in str(caught.value)


def test_serial_collectors_borrowed_pool_stay_in_order(monkeypatch, config, ctx):
    from pmax_pack import cli, report

    completed = []
    results = [[], [], ([], [], []), [], None, {}]
    names = [
        "_assertion_checks", "_table_metrics", "_cohort_metrics",
        "_asset_participation_ratios", "_latest_parity", "_report_details",
    ]

    def collect(index):
        assert completed == list(range(index)), "serial collectors overlapped"
        completed.append(index)
        return results[index]

    for index, name in enumerate(names):
        monkeypatch.setattr(cli, name, lambda *a, index=index: collect(index))
    monkeypatch.setattr(cli, "_report_source", lambda **kwargs: kwargs)
    monkeypatch.setattr(report, "build_report", lambda source: source)
    monkeypatch.setattr(report, "write_report", lambda *a, **k: "fixture-report")
    config.buckets = SimpleNamespace(report_bucket="fixture-bucket")
    class SerialSubmissionGuard:
        """Refuse another submission until the caller consumes the prior future."""

        def __init__(self, executor):
            self.executor = executor
            self.outstanding = False

        def submit(self, fn, *args, **kwargs):
            assert not self.outstanding, "serial submit before previous result"
            self.outstanding = True
            future = self.executor.submit(fn, *args, **kwargs)

            def result():
                try:
                    return future.result()
                finally:
                    self.outstanding = False

            return SimpleNamespace(result=result)

    with ThreadPoolExecutor(max_workers=8) as executor:
        pool = SerialSubmissionGuard(executor)
        state = cli._ExecutionState(executor=pool, serial=True)
        cli._write_runtime_report(
            state=state, ctx=ctx, config=config, bq_client=object(),
            storage_client=object(), ledger=object(), lease=object(),
        )
        assert state.report["handled_error"] is None
        assert pool.submit(lambda: True).result()
    assert completed == list(range(6))


def test_assertion_rows_reach_the_ledger_in_one_insert_after_the_last_step(
    tmp_path, config, ctx,
):
    """Settled rows wait for the stage's last step and go out together,
    in manifest order, each with its own result, severity and message."""
    second_finished = threading.Event()
    ledger = RecordingLedger()
    record = ledger.assertion_results
    caller = threading.get_ident()

    def write(**kwargs):
        assert threading.get_ident() == caller
        assert second_finished.is_set(), "rows written before the stage ended"
        record(**kwargs)

    ledger.assertion_results = write

    def execute(name):
        if name == "second":
            second_finished.set()
            return [{"passed": False, "observed": 2, "expected": 0, "detail": "two"}]
        return [{"passed": True, "observed": 0, "expected": 0, "detail": "none"}]

    with pytest.raises(AssertionFailure):
        run_manifest(
            _graph(tmp_path, {"first": [], "second": []}, "assertion"),
            ControlledClient(execute), config, ctx, ledger,
        )
    assert ledger.batches == [2]
    assert [
        (row["assertion"], row["passed"], row["observed"], row["detail"])
        for row in ledger.assertions
    ] == [("first", True, 0, "none"), ("second", False, 2, "two")]


def test_settled_assertion_rows_still_land_when_the_stage_stops_early(
    monkeypatch, tmp_path, config, ctx,
):
    """A failure that leaves run_manifest early (here a lost lease)
    writes the rows of every step that finished, also the one that finished
    in the pass the failure interrupted, then raises its own error."""
    import pmax_pack.runner as runner_module
    from pmax_pack.ledger import LeaseLost

    monkeypatch.setattr(runner_module, "LEASE_RENEW_SECONDS", 0)
    ledger = RecordingLedger()
    renewals = []

    def lost():
        # The first renewal passes; the second comes right after "second"
        # finished, before the scheduler collected its rows.
        renewals.append(1)
        if len(renewals) == 2:
            raise LeaseLost("lease taken over by another run")

    with pytest.raises(LeaseLost):
        run_manifest(
            _graph(tmp_path, {"first": [], "second": ["first"]}, "assertion"),
            ControlledClient(lambda name: [{"passed": True}]), config, ctx,
            ledger, serial=True, renew_lease=lost,
        )
    assert ledger.batches == [2]
    assert [row["assertion"] for row in ledger.assertions] == ["first", "second"]


def test_a_listing_that_fails_half_way_skips_no_ddl_step(tmp_path, config, ctx) -> None:
    """Tables seen before a listing failed are not taken as existing."""

    class HalfListing(ListingClient):
        def list_tables(self, dataset: str, timeout: Any = None) -> Any:
            self.listed.append(dataset)
            yield SimpleNamespace(table_id="present", table_type="TABLE")
            raise RuntimeError("second page failed")

    client = HalfListing({})
    run_manifest(_ddl_manifest(tmp_path), client, config, ctx, RecordingLedger())
    assert len(client.queries) == 4


def test_run_query_default_prefix_uses_run_label():
    client = ControlledClient(lambda _: [])
    run_query(
        client, "-- step: collector\nSELECT 1", {},
        DEFAULT_MAXIMUM_BYTES_BILLED, False, None,
        {"app": "pmax", "run_id": "fixture-run"},
    )
    assert client.prefixes == ["pmax_fixture-run_"]


def test_ledger_failure_drains_submitted_jobs_before_borrowed_pool_returns(
    monkeypatch, tmp_path, config, ctx,
):
    """A scheduler failure must settle stage jobs before CLI failure handling.

    The failure is a lease renewal (the assertion write comes after the
    last step, so a failing write no longer meets a running job); the write
    on the way out fails too and the renewal error is the one raised.
    The runner.wait hook is this test's only deterministic release point for
    the blocked job. This couples the test to the drain's use of that symbol;
    a drain refactor must deliberately update the hook, even if behavior holds.
    """
    import pmax_pack.runner as runner

    monkeypatch.setattr(runner, "LEASE_RENEW_SECONDS", 0)
    later_started = threading.Event()
    release_later = threading.Event()
    later_finished = threading.Event()
    ledger_failed = threading.Event()
    real_wait = runner.wait

    def wait_for_jobs(futures, **kwargs):
        # Release the blocked job only when the failing scheduler drains it.
        # Without that drain, the assertion below fails before cleanup releases it.
        if ledger_failed.is_set():
            release_later.set()
        return real_wait(futures, **kwargs)

    monkeypatch.setattr(runner, "wait", wait_for_jobs)

    def execute(name):
        if name == "first":
            assert later_started.wait(2), "later assertion did not start"
            return [{"passed": True}]
        later_started.set()
        assert release_later.wait(2), "later assertion was not drained"
        later_finished.set()
        raise RuntimeError("later query failed")

    def fail_renewal():
        ledger_failed.set()
        raise RuntimeError("lease renewal failed")

    def fail_ledger(**kwargs):
        raise RuntimeError("ledger write failed")

    with ThreadPoolExecutor(max_workers=2) as pool:
        try:
            with pytest.raises(RuntimeError, match="^lease renewal failed$"):
                run_manifest(
                    _graph(tmp_path, {"first": [], "later": []}, "assertion"),
                    ControlledClient(execute), config, ctx,
                    SimpleNamespace(assertion_results=fail_ledger), executor=pool,
                    renew_lease=fail_renewal,
                )
            assert later_finished.is_set(), "stage returned with an active query"
            assert pool.submit(lambda: "still open").result() == "still open"
        finally:
            release_later.set()


def test_raw_latest_keys_cover_every_raw_table_with_real_columns() -> None:
    from pmax_pack.schema import (
        BREAKDOWN_COVERAGE, BREAKDOWN_TABLES, RAW_LATEST_KEYS, RAW_TABLES,
    )

    # The latest-per-key tables and the breakdown tables with their coverage
    # split the raw tables between the two readers.
    load_tables = {*BREAKDOWN_TABLES, BREAKDOWN_COVERAGE}
    assert set(RAW_LATEST_KEYS) | load_tables == set(RAW_TABLES)
    assert not set(RAW_LATEST_KEYS) & load_tables
    for table, key in RAW_LATEST_KEYS.items():
        columns = {field.name for field in RAW_TABLES[table].fields}
        assert {"run_id", "loaded_at"} <= columns, table
        assert set(key) <= columns, table
        assert key[0] == RAW_TABLES[table].partition_field, table
        assert len(set(key)) == len(key), table


def _raw_reader_step(tmp_path: Path, call: str) -> Any:
    return load_manifest(_write_manifest(
        tmp_path,
        [{"name": "reader", "kind": "table", "sql": "reader.sql", "depends_on": []}],
        {"reader.sql": f"SELECT * FROM {{{{ {call} }}}}"},
    )).steps[0]


# Invented loads of one raw table, keyed by the partition day: two loads of
# one key where the later load has the smaller run_id, two loads with the same
# loaded_at, and days outside the scope.
_RAW_LOADS = {
    "volume_campaign": [
        (date(2026, 8, 20), "z-early", "2026-08-21 10:00:00"),
        (date(2026, 8, 20), "a-late", "2026-08-21 11:00:00"),
        (date(2026, 8, 21), "r3", "2026-08-22 12:00:00"),
        (date(2026, 8, 21), "r4", "2026-08-22 12:00:00"),
        (date(2026, 7, 31), "out-before", "2026-08-22 12:00:00"),
        (date(2026, 8, 26), "out-after", "2026-08-26 12:00:00"),
    ],
    "entities_customer": [
        (date(2026, 8, 24), "z-early", "2026-08-24 10:00:00"),
        (date(2026, 8, 24), "a-late", "2026-08-24 11:00:00"),
        (date(2026, 8, 25), "r3", "2026-08-25 12:00:00"),
        (date(2026, 8, 25), "r4", "2026-08-25 12:00:00"),
        (date(2026, 8, 26), "out-after", "2026-08-26 12:00:00"),
    ],
}


@pytest.mark.parametrize(
    ("call", "winners"),
    [
        # The window is 2026-08-01 to the as_of day, 2026-08-25.
        ("raw_latest('volume_campaign', 'window')",
         {(date(2026, 8, 20), "a-late"), (date(2026, 8, 21), "r4")}),
        ("raw_latest('entities_customer', 'as_of')", {(date(2026, 8, 25), "r4")}),
        ("raw_latest('entities_customer', 'history')",
         {(date(2026, 8, 24), "a-late"), (date(2026, 8, 25), "r4")}),
    ],
)
def test_raw_latest_reads_raw_dataset_in_scope_and_keeps_latest_load(
    tmp_path: Path, config: SimpleNamespace, ctx: RunContext, call: str, winners: set,
) -> None:
    """The rendered reader runs in DuckDB: per key the newest loaded_at wins,
    then the greatest run_id; days outside the scope are not read; the run is
    named source_run_id. A same-named table outside the raw dataset holds a
    newer load that would win if the reader read it."""
    import duckdb
    from sql.harness import create_table_from_fields, run

    from pmax_pack.schema import RAW_TABLES

    table = call.split("'")[1]
    partition = RAW_TABLES[table].partition_field
    sql = render(_raw_reader_step(tmp_path, call), config, ctx)
    # The harness drops the dataset of a three-part name; the raw dataset's
    # table keeps it in its local name, so a read of any other dataset meets
    # the decoy instead.
    local_sql = sql.replace(f"`fixture-project.{config.datasets.raw}.", "`raw_dataset__")
    connection = duckdb.connect(":memory:")
    for name, loads in ((f"raw_dataset__{table}", _RAW_LOADS[table]),
                        (table, [(date(2026, 8, 21), "decoy", "2026-08-30 00:00:00"),
                                 (date(2026, 8, 25), "decoy", "2026-08-30 00:00:00")])):
        create_table_from_fields(connection, name, RAW_TABLES[table].fields)
        key = {"account_id": 1, "campaign_id": 10, "ad_network_type": "SEARCH"} if (
            table == "volume_campaign") else {"account_id": 1}
        columns = [partition, *key, "run_id", "loaded_at"]
        connection.executemany(
            f'INSERT INTO "{name}" ({", ".join(columns)}) VALUES ({", ".join("?" for _ in columns)})',
            [(day, *key.values(), run_id, loaded) for day, run_id, loaded in loads])
    result = run(connection, local_sql, {"as_of": ctx.as_of})
    assert {(row[partition], row["source_run_id"]) for row in result} == winners
    assert all("run_id" not in row for row in result)


@pytest.mark.parametrize(
    ("call", "message"),
    [
        ("raw_latest('stg_volume_campaign', 'window')", "is not a raw table"),
        ("raw_latest('volume_campaign', 'as_of')", "needs a snapshot_date table"),
        ("raw_latest('entities_campaign', 'window')", "needs a date table"),
        ("raw_latest('volume_campaign', 'all')", "unknown scope"),
    ],
)
def test_raw_latest_refuses_unknown_tables_and_mismatched_scopes(
    tmp_path: Path, config: SimpleNamespace, ctx: RunContext, call: str, message: str,
) -> None:
    with pytest.raises(ManifestError, match=message):
        render(_raw_reader_step(tmp_path, call), config, ctx)


def test_sigterm_during_a_stage_does_not_wait_for_running_jobs(tmp_path, config, ctx):
    """A real SIGTERM interrupts the scheduler's wait; the stage barrier
    gives way so the exit row and the lease release fit the grace period."""
    import os
    import signal
    import time
    from concurrent.futures import ThreadPoolExecutor

    from pmax_pack.runner import RunTerminated

    release = threading.Event()
    started = threading.Event()

    def execute(name):
        started.set()
        release.wait(timeout=30)
        return []

    def handler(signum, frame):
        raise RunTerminated("terminated by SIGTERM (cancel or task timeout)")

    previous = signal.signal(signal.SIGTERM, handler)
    timer = threading.Thread(
        target=lambda: started.wait(timeout=10) and os.kill(os.getpid(), signal.SIGTERM),
    )
    pool = ThreadPoolExecutor(max_workers=2)
    try:
        timer.start()
        began = time.monotonic()
        with pytest.raises(RunTerminated):
            run_manifest(
                _graph(tmp_path, {"slow": []}), ControlledClient(execute),
                config, ctx, RecordingLedger(), executor=pool,
            )
        assert time.monotonic() - began < 5
        assert not release.is_set()
    finally:
        signal.signal(signal.SIGTERM, previous)
        release.set()
        timer.join(timeout=10)
        pool.shutdown(wait=True)


def test_query_without_a_timeout_gets_the_runner_default():
    client = RecordingClient()
    run_query(client, "SELECT 1", {}, 1, False, None, {"app": "pmax"})
    assert int(client.job_configs[0].job_timeout_ms) == DEFAULT_QUERY_TIMEOUT_SECONDS * 1000
    assert client.jobs[0].result_timeouts == [DEFAULT_QUERY_TIMEOUT_SECONDS]


@pytest.mark.parametrize("rows,detail", [
    ([], "assertion returned zero rows"),
    ([{"passed": "true", "observed": 1, "expected": 1}],
     "assertion row is missing a BOOL passed field"),
    ([{"passed": None}], "assertion row is missing a BOOL passed field"),
])
def test_assertion_fails_closed_on_zero_rows_or_a_non_boolean_passed(
    tmp_path, config, ctx, rows, detail,
):
    """An assertion that proves nothing is a HARD failure, never a pass."""
    ledger = RecordingLedger()
    with pytest.raises(AssertionFailure) as caught:
        run_manifest(
            _graph(tmp_path, {"check": []}, "assertion"),
            ControlledClient(lambda name: rows), config, ctx, ledger,
        )
    (failure,) = caught.value.failures
    assert failure.passed is False
    assert failure.detail == detail
    assert ledger.assertions[0]["passed"] is False


@pytest.mark.parametrize("interval,expected", [(0, 3), (600, 0)])
def test_run_manifest_renews_the_lease_as_steps_complete_at_most_once_per_interval(
    tmp_path, config, ctx, monkeypatch, interval, expected,
):
    """A long stage renews its lease between steps, throttled."""
    import pmax_pack.runner as runner_module

    monkeypatch.setattr(runner_module, "LEASE_RENEW_SECONDS", interval)
    renewals: list[str] = []
    manifest = _graph(tmp_path, {"a": [], "b": ["a"], "c": ["b"]})
    run_manifest(
        manifest, ControlledClient(lambda name: []), config, ctx,
        RecordingLedger(), serial=True, renew_lease=lambda: renewals.append("renew"),
    )
    assert len(renewals) == expected


def test_a_lost_lease_inside_a_stage_stops_the_manifest(tmp_path, config, ctx, monkeypatch):
    import pmax_pack.runner as runner_module
    from pmax_pack.ledger import LeaseLost

    monkeypatch.setattr(runner_module, "LEASE_RENEW_SECONDS", 0)
    client = ControlledClient(lambda name: [])

    def lost():
        raise LeaseLost("lease taken over by another run")

    with pytest.raises(LeaseLost):
        run_manifest(
            _graph(tmp_path, {"a": [], "b": ["a"]}), client, config, ctx,
            RecordingLedger(), serial=True, renew_lease=lost,
        )
    assert client.started == ["a"]


def test_finished_query_jobs_add_billed_bytes_and_child_jobs_per_stage(monkeypatch):
    """A script's billed bytes and child jobs reach the stage counters
    once, from the job resource its own wait fetched; a wait that times out
    before the job is done adds nothing until a later wait sees it done."""
    from copy import deepcopy

    from google.auth.credentials import AnonymousCredentials
    from google.cloud import bigquery

    from pmax_pack.runner import InstrumentedClient, JobAccounting

    sdk_client = bigquery.Client(
        project="fixture-project", credentials=AnonymousCredentials(), location="EU",
    )

    def request(**kwargs):
        if kwargs["method"] == "POST":
            resource = deepcopy(kwargs["data"])
            resource["status"] = {"state": "DONE"}
            resource["statistics"] = {
                "numChildJobs": "3",
                "query": {"totalBytesBilled": "20971520", "totalBytesProcessed": "7"},
            }
            return resource
        assert kwargs["method"] == "GET" and "/queries/" in kwargs["path"]
        return {"jobComplete": True, "totalRows": "0", "schema": {"fields": []}, "rows": []}

    monkeypatch.setattr(sdk_client._connection, "api_request", request)
    accounting = JobAccounting("billing-run", "ci")
    client = InstrumentedClient(sdk_client, accounting)
    accounting.set_stage("build")
    job = client.query("BEGIN SELECT 1; SELECT 2; SELECT 3; END")
    assert list(job.result()) == []
    assert list(job.result()) == []
    build = accounting.snapshot("build")
    assert (build["bytes_billed"], build["child_jobs"], build["measured_jobs"]) == (
        20971520, 3, 1,
    )
    assert build["total_jobs"] == 1

    class SlowJob:
        job_id, project, location = "slow-job", "fixture-project", "EU"
        state, total_bytes_billed, num_child_jobs = "RUNNING", None, 0

        def __init__(self):
            self.waits = 0

        def result(self, *args, **kwargs):
            self.waits += 1
            if self.waits == 1:
                raise TimeoutError("client wait elapsed")
            self.state, self.total_bytes_billed = "DONE", 10485760
            return []

    slow = SlowJob()
    monkeypatch.setattr(sdk_client, "query", lambda *a, **k: slow)
    accounting.set_stage("validate")
    accepted = client.query("SELECT 1")
    with pytest.raises(TimeoutError):
        accepted.result(timeout=1)
    assert accounting.snapshot("validate")["measured_jobs"] == 0
    assert accepted.result() == []
    validate = accounting.snapshot("validate")
    assert (validate["bytes_billed"], validate["child_jobs"], validate["measured_jobs"]) == (
        10485760, 0, 1,
    )
    totals = accounting.snapshot()
    assert (totals["bytes_billed"], totals["child_jobs"]) == (31457280, 3)


def test_each_step_records_its_billed_bytes_against_its_byte_cap(monkeypatch):
    """A step's jobs carry the prefix pmax_<run>_<step>_: their billed bytes
    add up per step beside the step's cap, so the headroom of a capped step
    can be read from the run report. A job with only the run prefix names
    no step."""
    from google.auth.credentials import AnonymousCredentials
    from google.cloud import bigquery

    from pmax_pack.report import _budget_lines
    from pmax_pack.runner import InstrumentedClient, JobAccounting

    class Done:
        project, location, state, num_child_jobs = "fixture-project", "EU", "DONE", 0

        def __init__(self, job_id, billed):
            self.job_id, self.total_bytes_billed = job_id, billed

        def result(self, *args, **kwargs):
            return []

    sdk_client = bigquery.Client(
        project="fixture-project", credentials=AnonymousCredentials(), location="EU",
    )
    billed = iter([1073741824, 10485760, 5])
    monkeypatch.setattr(sdk_client, "query",
                        lambda sql, **kwargs: Done(f"job-{sql}", next(billed)))
    accounting = JobAccounting("billing-run", "ci")
    client = InstrumentedClient(sdk_client, accounting)
    accounting.set_stage("build")
    capped = bigquery.QueryJobConfig(maximum_bytes_billed=2147483648)
    for sql, prefix in (("a", "pmax_billing-run_build_mart_asset_approvals_"),
                        ("b", "pmax_billing-run_build_mart_asset_approvals_"),
                        ("c", "pmax_billing-run_")):
        client.query(sql, job_config=capped, job_id_prefix=prefix).result()
    assert accounting.steps() == {"build_mart_asset_approvals": {
        "bytes_billed": 1084227584, "jobs": 2, "cap": 2147483648}}
    lines = _budget_lines({"step_billing": accounting.steps()})
    assert "| Step | Bytes billed | Byte cap | Share of cap |" in lines
    assert "| build_mart_asset_approvals | 1,084,227,584 | 2,147,483,648 | 50.5% |" in lines
    assert "| Step | Bytes billed | Byte cap | Share of cap |" not in _budget_lines({})


def test_billed_bytes_a_finished_job_does_not_report_stay_unavailable(monkeypatch):
    """A done job without billed bytes is not a job that billed 0: its stage,
    the totals and its step read unavailable, and the step has no share of
    its cap. A job that reports 0 still counts 0."""
    from google.auth.credentials import AnonymousCredentials
    from google.cloud import bigquery

    from pmax_pack.report import _budget_lines
    from pmax_pack.runner import InstrumentedClient, JobAccounting

    class Done:
        project, location, state, num_child_jobs = "fixture-project", "EU", "DONE", 0

        def __init__(self, job_id, billed):
            self.job_id, self.total_bytes_billed = job_id, billed

        def result(self, *args, **kwargs):
            return []

    sdk_client = bigquery.Client(
        project="fixture-project", credentials=AnonymousCredentials(), location="EU",
    )
    billed = iter([None, 0])
    monkeypatch.setattr(sdk_client, "query", lambda sql, **kwargs: Done(f"job-{sql}", next(billed)))
    accounting = JobAccounting("billing-run", "ci")
    client = InstrumentedClient(sdk_client, accounting)
    capped = bigquery.QueryJobConfig(maximum_bytes_billed=2147483648)
    accounting.set_stage("build")
    client.query("a", job_config=capped, job_id_prefix="pmax_billing-run_build_mart_products_").result()
    accounting.set_stage("validate")
    client.query("b", job_config=capped, job_id_prefix="pmax_billing-run_validate_assert_x_").result()
    assert accounting.snapshot("build")["bytes_billed"] is None
    assert accounting.snapshot("build")["measured_jobs"] == 1
    assert accounting.snapshot("validate")["bytes_billed"] == 0
    assert accounting.snapshot()["bytes_billed"] is None
    assert accounting.stages()["build"]["bytes_billed"] is None
    steps = accounting.steps()
    assert steps["build_mart_products"]["bytes_billed"] is None
    assert steps["validate_assert_x"]["bytes_billed"] == 0
    lines = _budget_lines({"bytes_billed": accounting.snapshot()["bytes_billed"], "step_billing": steps})
    assert "| build_mart_products | unavailable | 2,147,483,648 | unavailable |" in lines
    assert "| validate_assert_x | 0 | 2,147,483,648 | 0.0% |" in lines
    assert any(line.startswith("- Bytes billed: unavailable") for line in lines)


def test_budget_block_adds_billing_lines_and_keeps_every_existing_line():
    """Billing lines are additive: the lines of a budget without billing keys
    appear unchanged and in order once the keys are present."""
    from pmax_pack.report import _budget_lines

    base = {
        "snapshot_complete": True, "startup_seconds": 1.0, "stage_span_seconds": 2.0,
        "stage_seconds": {"build": 2.0}, "stage_jobs": {"build": 4},
        "total_jobs": 4, "load_path_jobs": 0, "rows_loaded": 0,
    }
    billed = dict(
        base, bytes_billed=20971520, child_jobs=3, measured_jobs=4,
        stage_billing={"build": {"bytes_billed": 20971520, "child_jobs": 3,
                                 "measured_jobs": 4}},
    )
    new = (
        "- Bytes billed", "- Child jobs", "| Stage | Bytes billed", "|---|---:|---:|---:|",
        "| unavailable | unavailable | unavailable | unavailable |", "| build | 20,971,520",
    )
    before = _budget_lines(base)
    after = _budget_lines(billed)
    assert [line for line in after if not line.startswith(new)] == [
        line for line in before if not line.startswith(new)
    ]
    assert "- Bytes billed: unavailable (from unavailable finished query jobs)" in before
    assert "- Bytes billed: 20,971,520 (from 4 finished query jobs)" in after
    assert ("- Child jobs: 3 (statements of multi-statement jobs; not in Total jobs)"
            in after)
    assert "| build | 20,971,520 | 3 | 4 |" in after


# --- A dry run validates every statement of a script --------------------------

_SCRIPT = (
    "BEGIN TRANSACTION;\n"
    "DELETE FROM `p.pmax_marts.t` WHERE d = @as_of;\n"
    "INSERT INTO `p.pmax_marts.t` SELECT @run_id AS r FROM `p.pmax_raw.s`;\n"
    "COMMIT TRANSACTION;\n"
)
_TEMP_SCRIPT = (
    "CREATE TEMP TABLE cells AS SELECT 1 AS c FROM `p.pmax_raw.s` WHERE d <= @as_of;\n"
    "BEGIN TRANSACTION;\n"
    "DELETE FROM `p.pmax_marts.t` WHERE TRUE;\n"
    "INSERT INTO `p.pmax_marts.t` SELECT c FROM cells;\n"
    "COMMIT TRANSACTION;\n"
)


class ScriptDryRunClient(RecordingClient):
    """Behaves like BigQuery's dry run of a script: only the first statement
    is checked, so a broken later statement passes when sent as one script.
    A statement holding ``broken`` does not validate."""

    def query(self, sql, job_config=None, job_id_prefix=None):
        from google.api_core.exceptions import BadRequest

        from pmax_pack.statements import statements

        checked = statements(sql)[:1] if job_config.dry_run else statements(sql)
        if any("broken" in statement for statement in checked):
            raise BadRequest("Unrecognized name: broken")
        return super().query(sql, job_config=job_config, job_id_prefix=job_id_prefix)


def _script_manifest(tmp_path, sql, maximum_bytes_billed=None):
    step = {"name": "fill_t", "kind": "table", "sql": "fill_t.sql"}
    if maximum_bytes_billed is not None:
        step["maximum_bytes_billed"] = maximum_bytes_billed
    return load_manifest(_write_manifest(tmp_path, [step], {"fill_t.sql": sql}))


def _params(job_config):
    return {p.name: p.value for p in job_config.query_parameters}


def test_dry_run_of_a_transaction_script_validates_each_dml_statement(
    tmp_path, config, ctx,
):
    from pmax_pack.runner import InstrumentedClient, JobAccounting
    from pmax_pack.termination import unfinished_jobs

    raw = ScriptDryRunClient()
    client = InstrumentedClient(raw, JobAccounting(ctx.run_id, "ci"))
    (result,) = run_manifest(
        _script_manifest(tmp_path, _SCRIPT, 4321), client, config, ctx,
        RecordingLedger(), dry_run=True, serial=True,
    )
    assert raw.queries == [
        "DELETE FROM `p.pmax_marts.t` WHERE d = @as_of",
        "INSERT INTO `p.pmax_marts.t` SELECT @run_id AS r FROM `p.pmax_raw.s`",
    ]
    for job_config in raw.job_configs:
        assert job_config.dry_run is True
        assert job_config.maximum_bytes_billed == 4321
        assert job_config.labels["run_id"] == "fixture-run"
    # Each statement gets only the parameters it uses.
    assert _params(raw.job_configs[0]) == {"as_of": ctx.as_of}
    assert _params(raw.job_configs[1]) == {"run_id": ctx.run_id}
    # The step reports the sum of the statements' bytes and the first job id.
    assert (result.name, result.kind) == ("fill_t", "table")
    assert result.bytes_processed == 100 + 200
    assert result.job_id == "job-1"
    assert unfinished_jobs() == 0


def test_dry_run_inlines_a_temp_table_into_the_statements_that_read_it(
    tmp_path, config, ctx,
):
    client = ScriptDryRunClient()
    run_manifest(
        _script_manifest(tmp_path, _TEMP_SCRIPT), client, config, ctx,
        RecordingLedger(), dry_run=True, serial=True,
    )
    select = "SELECT 1 AS c FROM `p.pmax_raw.s` WHERE d <= @as_of"
    assert client.queries == [
        select,
        "DELETE FROM `p.pmax_marts.t` WHERE TRUE",
        f"INSERT INTO `p.pmax_marts.t` SELECT c FROM ({select}) AS cells",
    ]
    # The fake keeps the text of each statement sent; none may open a
    # transaction or a temporary table.
    assert not any("TEMP" in sql or "TRANSACTION" in sql for sql in client.queries)
    assert _params(client.job_configs[1]) == {}
    assert _params(client.job_configs[2]) == {"as_of": ctx.as_of}


def test_dry_run_names_the_step_and_number_of_a_later_statement_that_fails(
    tmp_path, config, ctx,
):
    """Sent as one script, BigQuery would only check the BEGIN, so on
    a runner that dry runs the script whole this dry run passes and the
    test fails."""
    script = _SCRIPT.replace("FROM `p.pmax_raw.s`", "FROM broken")
    client = ScriptDryRunClient()
    with pytest.raises(StepExecutionFailure) as caught:
        run_manifest(
            _script_manifest(tmp_path, script), client, config, ctx,
            RecordingLedger(), dry_run=True, serial=True,
        )
    error = caught.value.failures["fill_t"]
    assert (getattr(error, "step", None), getattr(error, "number", None)) == ("fill_t", 3)
    assert "fill_t statement 3 did not validate" in str(error)
    assert "Unrecognized name: broken" in str(error)
    # It stopped there: the COMMIT after it is never looked at.
    assert len(client.queries) == 1


def test_real_run_still_submits_the_script_as_one_job(tmp_path, config, ctx):
    client = ScriptDryRunClient()
    (result,) = run_manifest(
        _script_manifest(tmp_path, _SCRIPT), client, config, ctx,
        RecordingLedger(), serial=True,
    )
    assert len(client.queries) == 1
    assert "BEGIN TRANSACTION" in client.queries[0]
    assert "COMMIT TRANSACTION" in client.queries[0]
    assert client.job_configs[0].dry_run is False
    assert _params(client.job_configs[0]) == {"as_of": ctx.as_of, "run_id": ctx.run_id}
    assert (result.bytes_processed, result.job_id) == (100, "job-1")


def test_single_statement_dry_run_sends_the_rendered_sql_unchanged(
    tmp_path, config, ctx,
):
    sql = "-- step: one\nSELECT @as_of AS d"
    client = ScriptDryRunClient()
    run_manifest(
        _script_manifest(tmp_path, sql), client, config, ctx,
        RecordingLedger(), dry_run=True, serial=True,
    )
    assert client.queries == [sql]
    assert _params(client.job_configs[0]) == {"as_of": ctx.as_of, "run_id": ctx.run_id}


def test_raw_latest_reads_only_the_columns_it_is_given():
    from pmax_pack.runner import ManifestError, _raw_latest_reader

    raw_latest = _raw_latest_reader("p", "pmax_raw", 92)
    narrow = raw_latest("entities_asset_group_asset", "history", ["snapshot_date", "account_id"])
    assert "SELECT snapshot_date, account_id, run_id AS source_run_id" in narrow
    assert "*" not in narrow
    assert "SELECT * EXCEPT (run_id)" in raw_latest("entities_asset_group_asset", "history")
    for columns in (["snapshot_date", "no_such_column"], ["run_id"], []):
        with pytest.raises(ManifestError, match="has no columns"):
            raw_latest("entities_asset_group_asset", "history", columns)
