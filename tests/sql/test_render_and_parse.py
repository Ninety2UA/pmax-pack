"""Render and parse every mart SQL template under the BigQuery dialect."""
from __future__ import annotations

from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest
from jinja2 import UndefinedError
from sqlglot import parse
from sqlglot.errors import ParseError

from pmax_pack.pipeline import RunContext
from pmax_pack.runner import load_manifest, render
from harness import parse_bigquery
from harness import render_inputs as harness_inputs

PRODUCT_ROOT = Path(__file__).parents[2]
FIXTURE_ROOT = PRODUCT_ROOT / "tests" / "fixtures" / "manifests"


@pytest.fixture
def render_inputs() -> tuple[SimpleNamespace, RunContext]:
    return harness_inputs(accounts=["1234567890"])


def test_fixture_manifest_sql_renders_and_parses(
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    config, ctx = render_inputs
    manifest = load_manifest(FIXTURE_ROOT / "valid" / "manifest.yaml")

    for step in manifest.steps:
        sql = render(step, config, ctx)
        # A run day or run id written into the text returns the same rows as
        # a bound parameter on the day it was rendered for, so only the text
        # shows that both stay parameters. The fixture manifest's assertions
        # read tables no fixture seeds, so their output columns are read from
        # the text too.
        assert ctx.as_of.isoformat() not in sql
        assert ctx.run_id not in sql
        if step.kind in {"ddl", "view"}:
            assert "@as_of" not in sql
            assert "@run_id" not in sql
        if step.kind == "assertion":
            assert "AS passed" in sql, step.name
            assert "AS observed" in sql, step.name
            assert "AS expected" in sql, step.name
        assert parse_bigquery(sql), step.name


def test_production_manifest_sql_renders_and_parses_when_present(
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    sql_root = PRODUCT_ROOT / "src" / "pmax_pack" / "sql"
    sql_files = sorted(sql_root.rglob("*.sql")) if sql_root.exists() else []
    if not sql_files:
        pytest.skip("src/pmax_pack/sql has no SQL templates until U12")

    config, ctx = render_inputs
    manifest = load_manifest(PRODUCT_ROOT / "src" / "pmax_pack" / "manifest.yaml")
    referenced = {step.sql_path.resolve() for step in manifest.steps}
    assert referenced == {path.resolve() for path in sql_files}
    for step in manifest.steps:
        assert parse_bigquery(render(step, config, ctx)), step.name


def test_gaql_planted_under_sql_fails_bigquery_parse(
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    config, ctx = render_inputs
    manifest = load_manifest(FIXTURE_ROOT / "gaql" / "manifest.yaml")

    with pytest.raises(ParseError):
        parse(render(manifest.steps[0], config, ctx), read="bigquery")


def test_render_uses_strict_undefined(
    tmp_path: Path,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    sql_root = tmp_path / "sql"
    sql_root.mkdir()
    (sql_root / "broken.sql").write_text(
        "SELECT {{ absent_value }} AS broken",
        encoding="utf-8",
    )
    (tmp_path / "manifest.yaml").write_text(
        """version: 1
steps:
  - name: broken
    kind: table
    sql: broken.sql
    depends_on: []
""",
        encoding="utf-8",
    )
    step = load_manifest(tmp_path / "manifest.yaml").steps[0]
    config, ctx = render_inputs

    with pytest.raises(UndefinedError, match="absent_value"):
        render(step, config, ctx)


@pytest.mark.parametrize("cohort_days", [
    [0, 1, 3, 5, 7, 14, 30], [1, 7, 30], [0, 1, 2, 3], [30],
], ids=["default", "no-d0", "consecutive", "single-rung"])
@pytest.mark.parametrize("reporting_window_days", [30, 90])
@pytest.mark.parametrize("window_days", [0, 24, 120])
@pytest.mark.parametrize("storage", ["window", "incremental"])
def test_production_manifest_render_matrix(
    cohort_days: list[int], reporting_window_days: int, window_days: int, storage: str,
) -> None:
    """Every step renders, parses and keeps its insert column order for
    each ladder shape and both window settings (and both storage modes)."""
    from datetime import timedelta

    from test_insert_column_order import _mismatches

    as_of = date(2026, 8, 25)
    config, ctx = harness_inputs(
        as_of=as_of, window_start=as_of - timedelta(days=window_days),
        cohort_days=cohort_days, reporting_window_days=reporting_window_days,
        storage=storage,
    )
    manifest = load_manifest(PRODUCT_ROOT / "src" / "pmax_pack" / "manifest.yaml")
    for step in manifest.steps:
        assert parse_bigquery(render(step, config, ctx)), step.name
    assert _mismatches(manifest, config, ctx) == []


def test_table_scripts_hold_no_ddl_and_every_target_has_a_ddl_step(
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    """A dry run of a table script must not stop at a leading DDL.

    Every permanent table comes from its own ddl step; the only CREATE left in
    a table script is the temp table int_lag_prefix shares between its two
    INSERTs. Every table a table step writes has a ddl step of its name.
    """
    from sqlglot import exp

    config, ctx = render_inputs
    manifest = load_manifest(PRODUCT_ROOT / "src" / "pmax_pack" / "manifest.yaml")
    ddl_tables = {step.name for step in manifest.steps if step.kind == "ddl"}
    creates = []
    for step in manifest.steps:
        if step.kind != "table":
            continue
        assert not step.creates, step.name
        for statement in parse_bigquery(render(step, config, ctx)):
            if isinstance(statement, exp.Create):
                temporary = any(
                    isinstance(item, exp.TemporaryProperty)
                    for item in statement.find_all(exp.TemporaryProperty)
                )
                creates.append((step.name, statement.this.find(exp.Table).name, temporary))
            if isinstance(statement, (exp.Insert, exp.Delete, exp.Merge)):
                assert statement.this.find(exp.Table).name in ddl_tables, step.name
    assert creates == [("int_lag_prefix", "lag_prefix_cells", True)]
