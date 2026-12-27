"""Executable and structural proofs for the U12 data model."""
from __future__ import annotations

import hashlib
import json
import re
import subprocess
import sys
from collections import defaultdict
from dataclasses import replace
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import duckdb
import pytest
from sqlglot import exp, parse

from pmax_pack.pipeline import RunContext
from pmax_pack.runner import (
    Manifest, Step, load_manifest, render, run_manifest, toposort,
)
from pmax_pack.schema import RAW_TABLES
from harness import (
    create_table as _create_table,
    duckdb_sql,
    insert_query as _insert_query,
    render_inputs as render_inputs_for,
    rows as _rows,
    step as _step,
    write_source as _write_source,
    write_target as _write_target,
)

PRODUCT_ROOT = Path(__file__).parents[2]
SQL_ROOT = PRODUCT_ROOT / "src" / "pmax_pack" / "sql"
MANIFEST_PATH = PRODUCT_ROOT / "src" / "pmax_pack" / "manifest.yaml"
DOC_PATH = PRODUCT_ROOT / "docs" / "data-model.md"
RETIRED_VIEWS_ROOT = PRODUCT_ROOT / "docs/migrations/v2.1.0/retired-views"
RETIRED_VIEWS = (
    "v_performance_campaign", "v_performance_asset_group", "v_performance_asset",
    "v_asset_performance", "v_campaign_truth", "v_cohort_campaign",
    "v_cohort_asset_group", "v_cohort_asset",
)
FORBIDDEN_VOLATILE = re.compile(
    r"\b(?:CURRENT_DATE|CURRENT_TIMESTAMP|CURRENT_DATETIME|GENERATE_UUID|RAND|SESSION_USER)\s*\(",
    re.IGNORECASE,
)


@pytest.fixture
def render_inputs() -> tuple[SimpleNamespace, RunContext]:
    return render_inputs_for(accounts=["787488874499011"], env="ci")


@pytest.fixture
def production_manifest() -> Manifest:
    return load_manifest(MANIFEST_PATH)


def _view_query(
    manifest: Manifest,
    config: Any,
    ctx: RunContext,
    step_name: str,
) -> str:
    """Read an internal view or the archived U7 grain and ratio reference."""
    if step_name in RETIRED_VIEWS:
        # Historical reference only: never restore this step to the manifest.
        path = RETIRED_VIEWS_ROOT / f"{step_name}.sql"
        step = Step(step_name, "view", path.name, (), path)
    else:
        step = _step(manifest, step_name)
    statement = parse(render(step, config, ctx), read="bigquery")[0]
    assert isinstance(statement, exp.Create), step_name
    assert statement.expression is not None, step_name
    return statement.expression.sql(dialect="bigquery")


def _duckdb_sql(sql: str, *, as_of: date, run_id: str = "fixture-run") -> str:
    """One rendered statement for DuckDB, with this file's default run id."""
    return duckdb_sql(sql, {"as_of": as_of, "run_id": run_id})


def _performance_campaign_sources(
    connection: duckdb.DuckDBPyConnection,
    *,
    volume_rows: list[tuple[Any, ...]],
    action_rows: list[tuple[Any, ...]] | None = None,
) -> None:
    _create_table(
        connection,
        "volume_campaign",
        [
            ("run_id", "VARCHAR"),
            ("loaded_at", "TIMESTAMP"),
            ("query_hash", "VARCHAR"),
            ("account_id", "BIGINT"),
            ("campaign_id", "BIGINT"),
            ("campaign_name", "VARCHAR"),
            ("date", "DATE"),
            ("ad_network_type", "VARCHAR"),
            ("impressions", "BIGINT"),
            ("clicks", "BIGINT"),
            ("cost_micros", "BIGINT"),
            ("conversions", "DOUBLE"),
            ("conversions_value", "DOUBLE"),
            ("all_conversions", "DOUBLE"),
            ("all_conversions_value", "DOUBLE"),
        ],
        volume_rows,
    )
    _create_table(
        connection,
        "conv_campaign",
        [
            ("run_id", "VARCHAR"),
            ("loaded_at", "TIMESTAMP"),
            ("query_hash", "VARCHAR"),
            ("account_id", "BIGINT"),
            ("campaign_id", "BIGINT"),
            ("campaign_name", "VARCHAR"),
            ("date", "DATE"),
            ("ad_network_type", "VARCHAR"),
            ("conversion_action", "VARCHAR"),
            ("conversion_action_name", "VARCHAR"),
            ("conversions", "DOUBLE"),
            ("conversions_value", "DOUBLE"),
            ("all_conversions", "DOUBLE"),
            ("all_conversions_value", "DOUBLE"),
        ],
        action_rows,
    )
    _create_table(
        connection,
        "v_int_entities_campaign",
        [
            ("snapshot_date", "DATE"),
            ("account_id", "BIGINT"),
            ("campaign_id", "BIGINT"),
            ("campaign_name", "VARCHAR"),
            ("status", "VARCHAR"),
            ("primary_status", "VARCHAR"),
            ("primary_status_reasons", "VARCHAR[]"),
            ("first_seen_date", "DATE"),
            ("attribute_provenance", "VARCHAR"),
        ],
        [
            (
                date(2026, 8, 21),
                1,
                2,
                "Campaign earlier",
                "PAUSED",
                "PAUSED",
                [],
                date(2026, 8, 21),
                "observed",
            ),
            (
                date(2026, 8, 23),
                1,
                2,
                "Campaign later",
                "ENABLED",
                "ELIGIBLE",
                [],
                date(2026, 8, 21),
                "observed",
            ),
        ],
    )
    _create_table(
        connection,
        "v_int_entities_customer",
        [
            ("snapshot_date", "DATE"),
            ("account_id", "BIGINT"),
            ("currency_code", "VARCHAR"),
            ("time_zone", "VARCHAR"),
        ],
    )
    _create_table(
        connection,
        "v_int_entities_conversion_action",
        [
            ("snapshot_date", "DATE"),
            ("account_id", "BIGINT"),
            ("conversion_action_id", "BIGINT"),
            ("click_through_lookback_window_days", "BIGINT"),
            ("view_through_lookback_window_days", "BIGINT"),
            ("include_in_conversions_metric", "BOOLEAN"),
            ("conversion_action_type", "VARCHAR"),
            ("inferred_removed", "BOOLEAN"),
        ],
    )


def test_manifest_runs_fixture_path_through_mocked_client(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
    bq_client: Any,
) -> None:
    config, ctx = render_inputs
    results = run_manifest(
        production_manifest,
        bq_client,
        config,
        ctx,
        ledger=object(),
        dry_run=True,
        only="publish_reporting",
    )
    assert results[-1].name == "publish_reporting"
    # A multi-statement step is dry run one statement at a time.
    from pmax_pack.runner import render
    from pmax_pack.statements import dry_run_statements, statements

    steps = {step.name: step for step in production_manifest.steps}
    expected = 0
    for result in results:
        sql = render(steps[result.name], config, ctx)
        expected += len(dry_run_statements(sql)) if len(statements(sql)) > 1 else 1
    assert len(bq_client.queries) == expected > len(results)
    # A dry run is a BigQuery request that returns no rows; the fake client
    # records the text it was sent, which is all a dry run leaves to check.
    assert any("int_performance_asset" in sql for sql in bq_client.queries)
    assert any("asset_primary_status" in sql for sql in bq_client.queries)
    parameter_names = {
        parameter.name
        for job_config in bq_client.job_configs
        for parameter in job_config.query_parameters
    }
    assert parameter_names == {"as_of", "run_id"}


def test_field_type_is_present_from_gaql_through_raw_specs_and_fixtures() -> None:
    for family in ("volume_asset", "conv_asset"):
        query = (PRODUCT_ROOT / "src" / "pmax_pack" / "queries" / f"{family}.sql").read_text(
            encoding="utf-8"
        )
        # The query is GAQL for the Google Ads API, which no local engine runs;
        # scripts/validate_gaql.py checks it against the API schema.
        assert "asset_group_asset.field_type AS field_type" in query
        assert "field_type" in {field.name for field in RAW_TABLES[family].fields}
        fixture = (PRODUCT_ROOT / "tests" / "fixtures" / "gaql" / f"{family}.json").read_text(
            encoding="utf-8"
        )
        assert '"field_type"' in fixture
    link_fields = {field.name for field in RAW_TABLES["entities_asset_group_asset"].fields}
    assert "field_type" in link_fields


def _raw_latest_query(
    tmp_path: Path,
    config: Any,
    ctx: RunContext,
    table: str,
    scope: str,
) -> str:
    """Render the production raw_latest reader for one raw table and scope."""
    path = tmp_path / f"{table}_{scope}.sql"
    path.write_text(
        f"SELECT * FROM {{{{ raw_latest('{table}', '{scope}') }}}}",
        encoding="utf-8",
    )
    return render(Step(path.stem, "table", path.name, (), path), config, ctx)


def test_raw_latest_keeps_two_asset_links_and_latest_same_day_rerun(
    render_inputs: tuple[SimpleNamespace, RunContext],
    tmp_path: Path,
) -> None:
    config, ctx = render_inputs
    connection = duckdb.connect()
    _create_table(
        connection,
        "volume_asset",
        [
            ("run_id", "VARCHAR"),
            ("loaded_at", "TIMESTAMP"),
            ("query_hash", "VARCHAR"),
            ("account_id", "BIGINT"),
            ("campaign_id", "BIGINT"),
            ("asset_group_id", "BIGINT"),
            ("asset_id", "BIGINT"),
            ("field_type", "VARCHAR"),
            ("date", "DATE"),
            ("ad_network_type", "VARCHAR"),
            ("impressions", "BIGINT"),
            ("clicks", "BIGINT"),
            ("cost_micros", "BIGINT"),
            ("conversions", "DOUBLE"),
            ("conversions_value", "DOUBLE"),
            ("all_conversions", "DOUBLE"),
            ("all_conversions_value", "DOUBLE"),
        ],
        [
            (
                "run-outside",
                datetime(2026, 7, 18, 10),
                "q",
                1,
                2,
                3,
                99,
                "DESCRIPTION",
                ctx.window_start - timedelta(days=1),
                "SEARCH",
                999,
                99,
                999,
                99.0,
                999.0,
                99.0,
                999.0,
            ),
            ("run-a", datetime(2026, 8, 25, 10), "q", 1, 2, 3, 4, "HEADLINE", date(2026, 8, 25), "SEARCH", 10, 1, 100, 1.0, 2.0, 1.0, 2.0),
            ("run-b", datetime(2026, 8, 25, 10), "q", 1, 2, 3, 4, "HEADLINE", date(2026, 8, 25), "SEARCH", 20, 2, 200, 2.0, 4.0, 2.0, 4.0),
            ("run-b", datetime(2026, 8, 25, 10), "q", 1, 2, 3, 4, "LONG_HEADLINE", date(2026, 8, 25), "SEARCH", 30, 3, 300, 3.0, 6.0, 3.0, 6.0),
        ],
    )
    asset_query = _raw_latest_query(tmp_path, config, ctx, "volume_asset", "window")
    asset_rows = _rows(
        connection,
        _duckdb_sql(asset_query, as_of=date(2026, 8, 25)),
    )
    assert {(row["field_type"], row["impressions"]) for row in asset_rows} == {
        ("HEADLINE", 20),
        ("LONG_HEADLINE", 30),
    }

    _create_table(
        connection,
        "entities_asset_group_asset",
        [
            ("run_id", "VARCHAR"),
            ("loaded_at", "TIMESTAMP"),
            ("query_hash", "VARCHAR"),
            ("account_id", "BIGINT"),
            ("campaign_id", "BIGINT"),
            ("asset_group_id", "BIGINT"),
            ("asset_id", "BIGINT"),
            ("snapshot_date", "DATE"),
            ("field_type", "VARCHAR"),
            ("status", "VARCHAR"),
            ("primary_status", "VARCHAR"),
            ("primary_status_reasons", "VARCHAR[]"),
            ("source", "VARCHAR"),
        ],
        [
            ("run-a", datetime(2026, 8, 25, 10), "q", 1, 2, 3, 4, date(2026, 8, 25), "HEADLINE", "ENABLED", "ELIGIBLE", [], "ADVERTISER"),
            ("run-b", datetime(2026, 8, 25, 10), "q", 1, 2, 3, 4, date(2026, 8, 25), "HEADLINE", "PAUSED", "PAUSED", [], "ADVERTISER"),
            ("run-b", datetime(2026, 8, 25, 10), "q", 1, 2, 3, 4, date(2026, 8, 25), "LONG_HEADLINE", "ENABLED", "ELIGIBLE", [], "ADVERTISER"),
        ],
    )
    link_query = _raw_latest_query(
        tmp_path, config, ctx, "entities_asset_group_asset", "as_of",
    )
    link_rows = _rows(
        connection,
        _duckdb_sql(link_query, as_of=date(2026, 8, 25)),
    )
    assert {(row["field_type"], row["status"]) for row in link_rows} == {
        ("HEADLINE", "PAUSED"),
        ("LONG_HEADLINE", "ENABLED"),
    }
    assert {row["source_run_id"] for row in link_rows} == {"run-b"}
    assert "run_id" not in link_rows[0]


@pytest.mark.parametrize("newer_first", [False, True], ids=["older-first", "newer-first"])
def test_performance_reads_only_the_latest_raw_volume_load(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
    newer_first: bool,
) -> None:
    """Two raw loads of one volume key: the newer loaded_at wins in int."""
    config, ctx = render_inputs
    click_day = date(2026, 8, 24)
    older = ("run-older", datetime(2026, 8, 24, 10), "q", 1, 2, "Campaign", click_day,
             "SEARCH", 100, 10, 1_000_000, 4.0, 8.0, 5.0, 10.0)
    newer = ("run-newer", datetime(2026, 8, 25, 10), "q", 1, 2, "Campaign", click_day,
             "SEARCH", 300, 30, 3_000_000, 6.0, 12.0, 7.0, 14.0)
    connection = duckdb.connect()
    _performance_campaign_sources(
        connection,
        volume_rows=[newer, older] if newer_first else [older, newer],
    )
    query = _insert_query(
        production_manifest, config, ctx,
        "build_int_performance_campaign", "int_performance_campaign",
    )
    result = _rows(connection, _duckdb_sql(query, as_of=date(2026, 8, 25)))
    assert len(result) == 1
    assert result[0]["network_impressions"] == 300
    assert result[0]["network_conversions"] == 6.0
    assert result[0]["source_run_id"] == "run-newer"


@pytest.mark.parametrize("newer_first", [False, True], ids=["older-first", "newer-first"])
def test_entity_snapshot_reads_only_the_latest_raw_load(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
    newer_first: bool,
) -> None:
    """Two raw loads of one entity key on one day: the newer load wins."""
    config, ctx = render_inputs
    connection = duckdb.connect()
    _conversion_action_entity_sources(connection)
    rows = connection.execute(
        "SELECT * FROM entities_conversion_action ORDER BY run_id, conversion_action_id"
    ).fetchall()
    stale = connection.execute(
        "SELECT * REPLACE ('run-23-early' AS run_id, "
        "loaded_at - INTERVAL 4 HOUR AS loaded_at, 'PAUSED' AS status, "
        "'Stale name' AS conversion_action_name) "
        "FROM entities_conversion_action WHERE snapshot_date = DATE '2026-08-23'"
    ).fetchall()
    assert len(stale) == 1
    connection.execute("DELETE FROM entities_conversion_action")
    placeholders = ", ".join("?" for _ in rows[0])
    for row in (rows + stale) if newer_first else (stale + rows):
        connection.execute(
            f"INSERT INTO entities_conversion_action VALUES ({placeholders})", row,
        )
    query = _insert_query(
        production_manifest, config, ctx,
        "build_int_entities_conversion_action", "int_entities_conversion_action",
    )
    result = _rows(connection, _duckdb_sql(query, as_of=date(2026, 8, 23), run_id="build-23"))
    by_action = {row["conversion_action_id"]: row for row in result}
    assert len(result) == 2
    assert by_action[102]["status"] == "ENABLED"
    assert by_action[102]["conversion_action_name"] == "Present"
    assert by_action[102]["source_run_id"] == "run-23"
    assert by_action[101]["status"] == "REMOVED"


def test_rendered_asset_fact_keeps_field_type_metrics_and_link_eligibility(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    config, ctx = render_inputs
    connection = duckdb.connect()
    _create_table(
        connection,
        "volume_asset",
        [
            ("run_id", "VARCHAR"), ("loaded_at", "TIMESTAMP"),
            ("query_hash", "VARCHAR"), ("account_id", "BIGINT"),
            ("campaign_id", "BIGINT"), ("asset_group_id", "BIGINT"),
            ("asset_id", "BIGINT"), ("field_type", "VARCHAR"),
            ("date", "DATE"), ("ad_network_type", "VARCHAR"),
            ("impressions", "BIGINT"), ("clicks", "BIGINT"),
            ("cost_micros", "BIGINT"), ("conversions", "DOUBLE"),
            ("conversions_value", "DOUBLE"), ("all_conversions", "DOUBLE"),
            ("all_conversions_value", "DOUBLE"),
        ],
        [
            ("source", datetime(2026, 8, 25, 10), "q", 1, 2, 3, 4, "HEADLINE", date(2026, 8, 25), "SEARCH", 20, 2, 200, 2.0, 4.0, 2.0, 4.0),
            ("source", datetime(2026, 8, 25, 10), "q", 1, 2, 3, 4, "LONG_HEADLINE", date(2026, 8, 25), "SEARCH", 30, 3, 300, 3.0, 6.0, 3.0, 6.0),
        ],
    )
    _create_table(
        connection,
        "conv_asset",
        [
            ("run_id", "VARCHAR"), ("loaded_at", "TIMESTAMP"),
            ("query_hash", "VARCHAR"), ("account_id", "BIGINT"),
            ("campaign_id", "BIGINT"), ("asset_group_id", "BIGINT"),
            ("asset_id", "BIGINT"), ("field_type", "VARCHAR"),
            ("date", "DATE"), ("ad_network_type", "VARCHAR"),
            ("conversion_action", "VARCHAR"),
            ("conversion_action_name", "VARCHAR"),
            ("conversions", "DOUBLE"), ("conversions_value", "DOUBLE"),
            ("all_conversions", "DOUBLE"),
            ("all_conversions_value", "DOUBLE"),
        ],
    )
    _create_table(
        connection,
        "v_int_entities_asset",
        [
            ("snapshot_date", "DATE"), ("account_id", "BIGINT"),
            ("campaign_id", "BIGINT"), ("asset_group_id", "BIGINT"),
            ("asset_id", "BIGINT"), ("field_type", "VARCHAR"),
            ("status", "VARCHAR"), ("primary_status", "VARCHAR"),
            ("primary_status_reasons", "VARCHAR[]"), ("source", "VARCHAR"),
            ("asset_name", "VARCHAR"), ("asset_type", "VARCHAR"),
            ("orientation", "VARCHAR"), ("text", "VARCHAR"),
            ("image_url", "VARCHAR"), ("image_height_pixels", "BIGINT"),
            ("image_width_pixels", "BIGINT"), ("video_id", "VARCHAR"),
            ("video_title", "VARCHAR"), ("first_seen_date", "DATE"),
            ("attribute_provenance", "VARCHAR"),
        ],
        [
            (date(2026, 8, 21), 1, 2, 3, 4, "HEADLINE", "ENABLED", "ELIGIBLE", [], "ADVERTISER", "Asset", "TEXT", None, "Headline", None, None, None, None, None, date(2026, 8, 21), "observed"),
            (date(2026, 8, 21), 1, 2, 3, 4, "LONG_HEADLINE", "PAUSED", "PAUSED", [], "ADVERTISER", "Asset", "TEXT", None, "Long headline", None, None, None, None, None, date(2026, 8, 21), "observed"),
        ],
    )
    _create_table(
        connection,
        "v_int_entities_customer",
        [("snapshot_date", "DATE"), ("account_id", "BIGINT"),
         ("currency_code", "VARCHAR"), ("time_zone", "VARCHAR")],
    )
    _create_table(
        connection,
        "v_int_entities_conversion_action",
        [
            ("snapshot_date", "DATE"), ("account_id", "BIGINT"),
            ("conversion_action_id", "BIGINT"),
            ("click_through_lookback_window_days", "BIGINT"),
            ("view_through_lookback_window_days", "BIGINT"),
            ("include_in_conversions_metric", "BOOLEAN"),
            ("conversion_action_type", "VARCHAR"),
            ("inferred_removed", "BOOLEAN"),
        ],
    )
    query = _insert_query(
        production_manifest,
        config,
        ctx,
        "build_int_performance_asset",
        "int_performance_asset",
    )
    result = _rows(
        connection,
        _duckdb_sql(query, as_of=date(2026, 8, 25)),
    )
    assert {(row["field_type"], row["network_impressions"]) for row in result} == {
        ("HEADLINE", 20),
        ("LONG_HEADLINE", 30),
    }
    assert {(row["field_type"], row["asset_primary_status"]) for row in result} == {
        ("HEADLINE", "ELIGIBLE"),
        ("LONG_HEADLINE", "PAUSED"),
    }


def test_rendered_entity_runs_pick_the_snapshot_in_force_on_each_day(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    """A run join returns what the latest snapshot on or before the day had.

    The asset name goes A, B, A again, so runs must split on every change and
    never merge the two A stretches across B; the currency changes once; the
    action history holds a tombstone and a snapshot after the run day.
    """
    config, ctx = render_inputs
    connection = duckdb.connect()
    days = [date(2026, 8, day) for day in range(19, 26)]
    volume = ("run_id", "loaded_at", "query_hash", "account_id", "campaign_id",
              "asset_group_id", "asset_id", "field_type", "date")
    _create_table(
        connection, "volume_asset",
        [(name, kind) for name, kind in zip(volume, (
            "VARCHAR", "TIMESTAMP", "VARCHAR", "BIGINT", "BIGINT", "BIGINT",
            "BIGINT", "VARCHAR", "DATE"))]
        + [("ad_network_type", "VARCHAR"), ("impressions", "BIGINT"),
           ("clicks", "BIGINT"), ("cost_micros", "BIGINT"), ("conversions", "DOUBLE"),
           ("conversions_value", "DOUBLE"), ("all_conversions", "DOUBLE"),
           ("all_conversions_value", "DOUBLE")],
        [("source", datetime(2026, 8, 25, 10), "q", 1, 2, 3, 4, "HEADLINE", day,
          "SEARCH", 10, 1, 100, 1.0, 2.0, 1.0, 2.0) for day in days],
    )
    _create_table(
        connection, "conv_asset",
        [(name, kind) for name, kind in zip(volume, (
            "VARCHAR", "TIMESTAMP", "VARCHAR", "BIGINT", "BIGINT", "BIGINT",
            "BIGINT", "VARCHAR", "DATE"))]
        + [("ad_network_type", "VARCHAR"), ("conversion_action", "VARCHAR"),
           ("conversion_action_name", "VARCHAR"), ("conversions", "DOUBLE"),
           ("conversions_value", "DOUBLE"), ("all_conversions", "DOUBLE"),
           ("all_conversions_value", "DOUBLE")],
        [("source", datetime(2026, 8, 25, 10), "q", 1, 2, 3, 4, "HEADLINE", day,
          "SEARCH", "customers/1/conversionActions/501", "Purchase",
          1.0, 2.0, 1.0, 2.0) for day in days],
    )

    def asset(snapshot_day: int, name: str) -> tuple[Any, ...]:
        return (date(2026, 8, snapshot_day), 1, 2, 3, 4, "HEADLINE", "ENABLED",
                "ELIGIBLE", [], "ADVERTISER", name, "TEXT", None, "Headline",
                None, None, None, None, None, date(2026, 8, 20), "observed")

    _create_table(
        connection, "v_int_entities_asset",
        [("snapshot_date", "DATE"), ("account_id", "BIGINT"),
         ("campaign_id", "BIGINT"), ("asset_group_id", "BIGINT"),
         ("asset_id", "BIGINT"), ("field_type", "VARCHAR"),
         ("status", "VARCHAR"), ("primary_status", "VARCHAR"),
         ("primary_status_reasons", "VARCHAR[]"), ("source", "VARCHAR"),
         ("asset_name", "VARCHAR"), ("asset_type", "VARCHAR"),
         ("orientation", "VARCHAR"), ("text", "VARCHAR"),
         ("image_url", "VARCHAR"), ("image_height_pixels", "BIGINT"),
         ("image_width_pixels", "BIGINT"), ("video_id", "VARCHAR"),
         ("video_title", "VARCHAR"), ("first_seen_date", "DATE"),
         ("attribute_provenance", "VARCHAR")],
        [asset(20, "A"), asset(21, "A"), asset(22, "B"), asset(23, "B"),
         asset(24, "A")],
    )
    _create_table(
        connection, "v_int_entities_customer",
        [("snapshot_date", "DATE"), ("account_id", "BIGINT"),
         ("currency_code", "VARCHAR"), ("time_zone", "VARCHAR")],
        [(date(2026, 8, 21), 1, "EUR", "UTC"), (date(2026, 8, 22), 1, "EUR", "UTC"),
         (date(2026, 8, 23), 1, "USD", "UTC")],
    )
    _create_table(
        connection, "v_int_entities_conversion_action",
        [("snapshot_date", "DATE"), ("account_id", "BIGINT"),
         ("conversion_action_id", "BIGINT"),
         ("click_through_lookback_window_days", "BIGINT"),
         ("view_through_lookback_window_days", "BIGINT"),
         ("include_in_conversions_metric", "BOOLEAN"),
         ("conversion_action_type", "VARCHAR"), ("inferred_removed", "BOOLEAN")],
        [(date(2026, 8, 20), 1, 501, 30, 1, True, "WEBPAGE", False),
         (date(2026, 8, 22), 1, 501, 7, 1, True, "WEBPAGE", False),
         (date(2026, 8, 23), 1, 501, None, None, None, None, True),
         (date(2026, 8, 26), 1, 501, 90, 1, True, "WEBPAGE", False)],
    )
    query = _insert_query(
        production_manifest, config, ctx,
        "build_int_performance_asset", "int_performance_asset",
    )
    result = _rows(connection, _duckdb_sql(query, as_of=date(2026, 8, 25)))
    assert len(result) == 2 * len(days)
    by_day = {
        (row["date"], row["metric_basis"]): row for row in result
    }
    names = ["A", "A", "A", "B", "B", "A", "A"]
    currencies = ["EUR", "EUR", "EUR", "EUR", "USD", "USD", "USD"]
    windows = [30, 30, 30, 7, 7, 7, 7]
    for day, name, currency, window in zip(days, names, currencies, windows):
        for basis in ("NETWORK", "CONVERSION_ACTION"):
            row = by_day[(day, basis)]
            assert row["asset_name"] == name, (day, basis)
            assert row["currency_code"] == currency, (day, basis)
            assert row["attribute_provenance"] == (
                "assumed-current" if day < date(2026, 8, 20) else "observed"
            ), (day, basis)
        action = by_day[(day, "CONVERSION_ACTION")]
        assert action["click_through_lookback_window_days"] == window, day
        assert by_day[(day, "NETWORK")]["click_through_lookback_window_days"] is None


@pytest.mark.parametrize(
    ("click_day", "expected_status", "expected_provenance"),
    [
        (date(2026, 8, 20), "PAUSED", "assumed-current"),
        (date(2026, 8, 22), "PAUSED", "observed"),
        (date(2026, 8, 24), "ENABLED", "observed"),
    ],
)
def test_rendered_int_as_of_join_picks_earlier_snapshot_and_keeps_paused_history(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
    click_day: date,
    expected_status: str,
    expected_provenance: str,
) -> None:
    config, ctx = render_inputs
    connection = duckdb.connect()
    _performance_campaign_sources(
        connection,
        volume_rows=[
            ("source", datetime(2026, 8, 25, 10), "q", 1, 2, "Campaign", click_day, "SEARCH", 100, 10, 1_000_000, 4.0, 8.0, 5.0, 10.0),
        ],
    )
    query = _insert_query(
        production_manifest,
        config,
        ctx,
        "build_int_performance_campaign",
        "int_performance_campaign",
    )
    result = _rows(connection, _duckdb_sql(query, as_of=click_day))
    assert len(result) == 1
    assert result[0]["campaign_status"] == expected_status
    assert result[0]["attribute_provenance"] == expected_provenance


@pytest.mark.parametrize(
    ("snapshots", "expected_window", "expected_flag"),
    [
        # A tombstone after the last real snapshot never supplies the settings.
        ([(date(2026, 8, 20), 30, True, False), (date(2026, 8, 22), None, None, True)],
         30, True),
        # A snapshot written after the run day was not known on it.
        ([(date(2026, 8, 26), 90, True, False)], None, None),
    ],
)
def test_rendered_int_action_settings_skip_tombstones_and_later_snapshots(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
    snapshots: list[tuple[Any, ...]],
    expected_window: int | None,
    expected_flag: bool | None,
) -> None:
    config, ctx = render_inputs
    click_day = date(2026, 8, 23)
    connection = duckdb.connect()
    _performance_campaign_sources(
        connection,
        volume_rows=[],
        action_rows=[
            ("source", datetime(2026, 8, 25, 10), "q", 1, 2, "Campaign", click_day, "SEARCH", "customers/1/conversionActions/501", "Purchase", 2.0, 4.0, 2.0, 4.0),
        ],
    )
    for snapshot_date, window, flag, removed in snapshots:
        connection.execute(
            "INSERT INTO v_int_entities_conversion_action VALUES "
            "(?, 1, 501, ?, NULL, ?, NULL, ?)",
            [snapshot_date, window, flag, removed],
        )
    query = _insert_query(
        production_manifest,
        config,
        ctx,
        "build_int_performance_campaign",
        "int_performance_campaign",
    )
    result = _rows(connection, _duckdb_sql(query, as_of=ctx.as_of))
    assert len(result) == 1
    assert result[0]["click_through_lookback_window_days"] == expected_window
    assert result[0]["include_in_conversions_metric"] == expected_flag


def test_rendered_int_keeps_unparseable_conversion_action_resources_distinct(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    config, ctx = render_inputs
    click_day = date(2026, 8, 22)
    connection = duckdb.connect()
    _performance_campaign_sources(
        connection,
        volume_rows=[],
        action_rows=[
            ("source", datetime(2026, 8, 25, 10), "q", 1, 2, "Campaign", click_day, "SEARCH", "customers/1/conversionActions/not-a-number-a", "Action A", 2.0, 4.0, 2.0, 4.0),
            ("source", datetime(2026, 8, 25, 10), "q", 1, 2, "Campaign", click_day, "SEARCH", "customers/1/conversionActions/not-a-number-b", "Action B", 3.0, 6.0, 3.0, 6.0),
        ],
    )
    query = _insert_query(
        production_manifest,
        config,
        ctx,
        "build_int_performance_campaign",
        "int_performance_campaign",
    )
    result = _rows(connection, _duckdb_sql(query, as_of=click_day))
    assert len(result) == 2
    assert {row["conversion_action_resource_name"] for row in result} == {
        "customers/1/conversionActions/not-a-number-a",
        "customers/1/conversionActions/not-a-number-b",
    }
    assert {row["action_conversions"] for row in result} == {2.0, 3.0}
    assert all(row["network_conversions"] is None for row in result)


def _conversion_action_entity_sources(connection: duckdb.DuckDBPyConnection) -> None:
    _create_table(
        connection,
        "entities_conversion_action",
        [
            ("run_id", "VARCHAR"),
            ("loaded_at", "TIMESTAMP"),
            ("query_hash", "VARCHAR"),
            ("account_id", "BIGINT"),
            ("conversion_action_id", "BIGINT"),
            ("snapshot_date", "DATE"),
            ("conversion_action_name", "VARCHAR"),
            ("category", "VARCHAR"),
            ("counting_type", "VARCHAR"),
            ("status", "VARCHAR"),
            ("click_through_lookback_window_days", "BIGINT"),
            ("view_through_lookback_window_days", "BIGINT"),
            ("include_in_conversions_metric", "BOOLEAN"),
            ("conversion_action_type", "VARCHAR"),
        ],
        [
            ("run-21", datetime(2026, 8, 21, 10), "q", 1, 101, date(2026, 8, 21), "Gone", "PURCHASE", "ONE_PER_CLICK", "ENABLED", 30, 1, True, "WEBPAGE"),
            ("run-22", datetime(2026, 8, 22, 10), "q", 1, 101, date(2026, 8, 22), "Incomplete", "PURCHASE", "ONE_PER_CLICK", "PAUSED", 30, 1, True, "WEBPAGE"),
            ("run-21", datetime(2026, 8, 21, 10), "q", 1, 102, date(2026, 8, 21), "Present", "LEAD", "ONE_PER_CLICK", "ENABLED", 30, 1, True, "WEBPAGE"),
            ("run-23", datetime(2026, 8, 23, 10), "q", 1, 102, date(2026, 8, 23), "Present", "LEAD", "ONE_PER_CLICK", "ENABLED", 30, 1, True, "WEBPAGE"),
        ],
    )
    _create_table(
        connection,
        "int_complete_snapshot_days",
        [
            ("account_id", "BIGINT"),
            ("snapshot_date", "DATE"),
            ("source_run_id", "VARCHAR"),
            ("built_by_run_id", "VARCHAR"),
        ],
        [
            (1, date(2026, 8, 21), "run-21", "build-21"),
            (1, date(2026, 8, 23), "run-23", "build-23"),
        ],
    )


def test_rendered_entity_sql_ignores_incomplete_day_and_delays_tombstone(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    config, ctx = render_inputs
    connection = duckdb.connect()
    _conversion_action_entity_sources(connection)
    query = _insert_query(
        production_manifest,
        config,
        ctx,
        "build_int_entities_conversion_action",
        "int_entities_conversion_action",
    )
    incomplete = _rows(
        connection,
        _duckdb_sql(query, as_of=date(2026, 8, 22), run_id="build-22"),
    )
    assert incomplete == []

    complete = _rows(
        connection,
        _duckdb_sql(query, as_of=date(2026, 8, 23), run_id="build-23"),
    )
    by_action = {row["conversion_action_id"]: row for row in complete}
    assert by_action[101]["status"] == "REMOVED"
    assert by_action[101]["attribute_provenance"] == "inferred-removed"
    assert by_action[102]["status"] == "ENABLED"
    assert by_action[102]["attribute_provenance"] == "observed"
    assert all(row["first_seen_date"] is None for row in complete)
    assert all(row["last_seen_date"] is None for row in complete)


@pytest.mark.parametrize("raw_value", [None, True, False],
                         ids=["raw-column-absent", "raw-true", "raw-false"])
def test_entity_primary_for_goal_with_or_without_the_raw_column(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
    raw_value: bool | None,
) -> None:
    """A raw table loaded before primary_for_goal existed reads NULL; the full
    step runs against the int table its DDL creates."""
    config, ctx = render_inputs
    connection = duckdb.connect()
    _conversion_action_entity_sources(connection)
    if raw_value is not None:
        connection.execute(
            "ALTER TABLE entities_conversion_action ADD COLUMN primary_for_goal BOOLEAN"
        )
        connection.execute(
            "UPDATE entities_conversion_action SET primary_for_goal = ?", [raw_value]
        )
    ddl = next(
        statement for statement in parse(render(
            _step(production_manifest, "int_entities_conversion_action"), config, ctx,
        ), read="bigquery") if isinstance(statement, exp.Create)
    )
    ddl.set("properties", None)
    connection.execute(_duckdb_sql(ddl.sql(dialect="bigquery"), as_of=date(2026, 8, 23)))
    for statement in parse(render(
        _step(production_manifest, "build_int_entities_conversion_action"), config, ctx,
    ), read="bigquery"):
        connection.execute(_duckdb_sql(
            statement.sql(dialect="bigquery"), as_of=date(2026, 8, 23), run_id="build-23",
        ))
    columns = [row[0] for row in connection.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_name = 'int_entities_conversion_action' ORDER BY ordinal_position"
    ).fetchall()]
    assert columns[-1] == "primary_for_goal"
    assert columns.count("primary_for_goal") == 1
    by_action = {
        row["conversion_action_id"]: row
        for row in _rows(connection, "SELECT * FROM int_entities_conversion_action")
    }
    assert by_action[102]["primary_for_goal"] is raw_value
    assert by_action[102]["status"] == "ENABLED"
    assert by_action[101]["inferred_removed"] is True
    assert by_action[101]["primary_for_goal"] is None


def test_rendered_seen_bounds_view_advances_for_prior_day_reader(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    config, ctx = render_inputs
    connection = duckdb.connect()
    _create_table(
        connection,
        "int_entities_conversion_action",
        [
            ("snapshot_date", "DATE"),
            ("account_id", "BIGINT"),
            ("conversion_action_id", "BIGINT"),
            ("conversion_action_name", "VARCHAR"),
            ("category", "VARCHAR"),
            ("counting_type", "VARCHAR"),
            ("status", "VARCHAR"),
            ("click_through_lookback_window_days", "BIGINT"),
            ("view_through_lookback_window_days", "BIGINT"),
            ("include_in_conversions_metric", "BOOLEAN"),
            ("conversion_action_type", "VARCHAR"),
            ("first_seen_date", "DATE"),
            ("last_seen_date", "DATE"),
            ("inferred_removed", "BOOLEAN"),
            ("attribute_provenance", "VARCHAR"),
            ("source_run_id", "VARCHAR"),
            ("built_by_run_id", "VARCHAR"),
        ],
        [
            (date(2026, 8, 21), 1, 102, "Present", "LEAD", "ONE_PER_CLICK", "ENABLED", 30, 1, True, "WEBPAGE", None, None, False, "observed", "run-21", "build-21"),
            (date(2026, 8, 23), 1, 102, "Present", "LEAD", "ONE_PER_CLICK", "ENABLED", 30, 1, True, "WEBPAGE", None, None, False, "observed", "run-23", "build-23"),
        ],
    )
    _create_table(
        connection,
        "int_complete_snapshot_days",
        [("account_id", "BIGINT"), ("snapshot_date", "DATE")],
        [(1, date(2026, 8, 21)), (1, date(2026, 8, 23))],
    )
    query = _view_query(
        production_manifest,
        config,
        ctx,
        "v_int_entities_conversion_action",
    )
    result = _rows(connection, _duckdb_sql(query, as_of=date(2026, 8, 25)))
    prior = next(row for row in result if row["snapshot_date"] == date(2026, 8, 21))
    assert prior["first_seen_date"] == date(2026, 8, 21)
    assert prior["last_seen_date"] == date(2026, 8, 23)
    assert all(row["first_seen_date"] <= row["last_seen_date"] for row in result)


def test_every_qualify_is_latest_row_and_completeness_spine_is_customer(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    config, ctx = render_inputs
    rendered = "\n".join(
        render(step, config, ctx)
        for step in _split_model_steps(production_manifest)
    )
    trees = parse(rendered, read="bigquery")
    qualifies = [qualify for tree in trees for qualify in tree.find_all(exp.Qualify)]
    assert qualifies
    for qualify in qualifies:
        condition = qualify.this
        assert isinstance(condition, exp.EQ)
        assert isinstance(condition.expression, exp.Literal)
        assert condition.expression.this == "1"

    entity_sql = render(
        _step(production_manifest, "build_int_complete_snapshot_days"), config, ctx,
    )
    complete_insert = next(
        statement
        for statement in parse(entity_sql, read="bigquery")
        if _write_target(statement) == "int_complete_snapshot_days"
    )
    sources = {
        table.name for table in _write_source(complete_insert).find_all(exp.Table)
    }
    # A day is complete only when the campaign load shares the customer run.
    assert sources == {"entities_customer", "entities_campaign"}


def _ratio_nodes(tree: exp.Expression) -> list[exp.Expression]:
    """Every division shape BigQuery can express: `/`, DIV, SAFE_DIVIDE, IEEE_DIVIDE."""
    nodes = list(tree.find_all(exp.Div)) + list(tree.find_all(exp.IntDiv))
    safe_divide = getattr(exp, "SafeDivide", None)
    if safe_divide is not None:
        nodes.extend(tree.find_all(safe_divide))
    nodes.extend(
        node for node in tree.find_all(exp.Anonymous)
        if str(node.this).upper() in {"SAFE_DIVIDE", "IEEE_DIVIDE"}
    )
    return nodes


def test_reporting_keeps_additive_measures_and_never_mixes_metric_families(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    config, ctx = render_inputs
    statements = parse(
        render(_step(production_manifest, "publish_reporting"), config, ctx),
        read="bigquery",
    )
    inserts = [item for item in statements if isinstance(item, exp.Insert)]
    assert {item.this.find(exp.Table).name for item in inserts} == {
        name.removeprefix("v_") for name in RETIRED_VIEWS
    } | {"placements", "search_terms", "countries", "products", "product_groups",
         "asset_approvals"}
    for tree in inserts:
        assert not _ratio_nodes(tree), tree.sql()[:200]
        # No grouping; each published value is one mart column.
        assert not list(tree.find_all(exp.Sum))
        assert tree.expression.args.get("group") is None
        for select_expression in tree.expression.expressions:
            columns = {column.name for column in select_expression.find_all(exp.Column)}
            assert not (
                any(name.startswith("network_") for name in columns)
                and any(name.startswith("action_") for name in columns)
            ), tree.this.sql()


def test_ratio_views_are_retired_without_dangling_or_orphan_sql(
    production_manifest: Manifest,
) -> None:
    """Retirement removes only the eight final views from the runnable graph."""
    # U7's 130 minus eight views, minus the 34 staging steps, minus
    # the two retired copy marts' ddl and build steps, plus seven ddl steps
    # split out of the table scripts, plus the three breakdown coverage
    # assertions, plus per breakdown report and for the asset approvals its
    # mart (ddl and build) and its reporting table, the breakdown
    # reconciliation and the cost bound, plus
    # the listing group tree's int table (ddl and build) and view and the
    # count of product group rows that are not published, plus the check that
    # the asset links of the run day are verified.
    assert len(production_manifest.steps) == 119
    names = {step.name for step in production_manifest.steps}
    assert not names.intersection(RETIRED_VIEWS)
    assert {step.name for step in production_manifest.steps if step.kind == "view"} == {
        "v_int_entities_campaign", "v_int_entities_asset_group",
        "v_int_entities_asset", "v_int_entities_asset_group_signal",
        "v_int_entities_campaign_asset", "v_int_entities_conversion_action",
        "v_int_entities_customer", "v_int_entities_listing_group_filter",
    }
    assert len(toposort(production_manifest.steps)) == len(names)
    assert all(set(step.depends_on) <= names for step in production_manifest.steps)
    assert {path.resolve() for path in SQL_ROOT.rglob("*.sql")} == {
        step.sql_path for step in production_manifest.steps
    }
    for name in RETIRED_VIEWS:
        assert not (SQL_ROOT / "views" / f"{name}.sql").exists()


def test_retired_sql_is_preserved_and_scrubbed() -> None:
    """Pin the pre-retirement definitions and scan the public archive itself."""
    expected = {
        "v_performance_campaign": "753f9aa45cb514a09232faebce8990c5e41bdbe8ee3e22973eb0c990bd0ae487",
        "v_performance_asset_group": "4eb3ad60975f4273b43b7481cd461fef62c223ccb3213c3ed2b792316b0e9a24",
        "v_performance_asset": "2c27e1d63754deb983b48f282dfc3485d51a0587d33b1f462b2c9516524d68e0",
        "v_asset_performance": "b9532a0c955694de6893ef79deea7708908cfca2138cd537f59a7424f75b7d5c",
        "v_campaign_truth": "de204624044ff7e628c6700b2ba0e3dc6803ffeb13ec7b1ed3562e0c04083527",
        "v_cohort_campaign": "4eb3d67bbcfa4ff03ff20c12e9ae258b50a530be5b6d30f5d641f8777e6eb520",
        "v_cohort_asset_group": "c38a0a49d44fb0e85addfd4ba1de576b1d19d164c8d8da458704615f9d2ee17c",
        "v_cohort_asset": "ad82965414cc416b831825acae79c21d1f497e12d1b2f4f9daf3f31b39475410",
    }
    assert {path.stem for path in RETIRED_VIEWS_ROOT.glob("*.sql")} == set(expected)
    for name, digest in expected.items():
        assert hashlib.sha256((RETIRED_VIEWS_ROOT / f"{name}.sql").read_bytes()).hexdigest() == digest
    result = subprocess.run(
        [sys.executable, str(PRODUCT_ROOT / "scripts/scrub_check.py"), str(RETIRED_VIEWS_ROOT)],
        capture_output=True, text=True, check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "clean (8 file(s) scanned)" in result.stdout


def test_no_status_enabled_predicate_in_performance_read_paths(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    config, ctx = render_inputs
    for step in production_manifest.steps:
        if step.kind not in {"table", "view"}:
            continue
        if not any(token in step.name for token in ("performance", "campaign_truth")):
            continue
        for tree in parse(render(step, config, ctx), read="bigquery"):
            for clause_type in (exp.Where, exp.Having, exp.Qualify):
                for clause in tree.find_all(clause_type):
                    for equality in clause.find_all(exp.EQ):
                        columns = {column.name.lower() for column in equality.find_all(exp.Column)}
                        literals = {
                            literal.this.upper()
                            for literal in equality.find_all(exp.Literal)
                            if literal.is_string
                        }
                        assert not (
                            "ENABLED" in literals
                            and any("status" in column for column in columns)
                        ), step.name


def test_every_entity_family_insert_joins_complete_days(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    """The complete-day intersect must hold for EVERY family, not
    just the one the value test walks. Each INSERT into an int_entities_* table
    (and its bounds CTE) must reference int_complete_snapshot_days."""
    config, ctx = render_inputs
    sql = "\n".join(
        render(step, config, ctx) for step in production_manifest.steps
        if step.name.startswith("build_int_entities_")
    )
    inserts = [
        seg for seg in sql.split("MERGE `")[1:]
        if "int_entities_" in seg.split("\n", 1)[0]
    ]
    assert len(inserts) >= 6, "expected one insert per entity family"
    for seg in inserts:
        table = seg.split("\n", 1)[0].strip()
        assert "int_complete_snapshot_days" in seg, (
            f"insert into {table} lacks the complete-day intersect"
        )


def test_no_rendered_statement_has_where_without_from(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    """Live BigQuery rejects SELECT ... WHERE with no FROM (proven 2026-08-26:
    the ddl CTAS WHERE FALSE idiom); sqlglot and duckdb both tolerate it, so
    this scan is the only offline guard."""
    config, ctx = render_inputs
    for step in production_manifest.steps:
        for stmt in parse(render(step, config, ctx), read="bigquery"):
            if stmt is None:
                continue
            for sel in stmt.find_all(exp.Select):
                has_from = sel.args.get("from") is not None or sel.find(exp.From) is not None
                if sel.args.get("where") is not None and not has_from:
                    raise AssertionError(
                        f"{step.name}: SELECT with WHERE but no FROM"
                    )


def test_every_table_delete_matches_its_partition_contract(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    config, ctx = render_inputs
    delete_count = 0
    for step in production_manifest.steps:
        if step.kind != "table":
            continue
        for statement in parse(render(step, config, ctx), read="bigquery"):
            if isinstance(statement, exp.Merge):
                # The snapshot MERGE deletes the run day's partition only.
                delete_count += 1
                assert statement.args["on"].sql() == "FALSE", step.name
                deletes = [
                    when for when in statement.find_all(exp.When)
                    if when.args.get("source")
                ]
                assert len(deletes) == 1, step.name
                assert deletes[0].args["condition"].sql(dialect="bigquery") == (
                    "T.snapshot_date = @as_of"
                ), step.name
                assert step.partition_field == "snapshot_date", step.name
                continue
            if not isinstance(statement, exp.Delete):
                continue
            delete_count += 1
            predicate = statement.args["where"].this
            assert isinstance(predicate.this, exp.Column), step.name
            assert predicate.this.name == step.partition_field, step.name
            if step.partition_field == "snapshot_date":
                assert isinstance(predicate, exp.EQ), step.name
                assert predicate.expression.sql(dialect="bigquery") == "@as_of"
            else:
                assert isinstance(predicate, exp.Between), step.name
                low = predicate.args["low"].sql(dialect="bigquery")
                assert low == "DATE_SUB(@as_of, INTERVAL '24' DAY)", step.name
                assert predicate.args["high"].sql(dialect="bigquery") == "@as_of"
    assert delete_count > 20


ASSERTION_GRAINS: dict[str, list[tuple[str, str]]] = {
    "mart_performance_campaign": [("date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT"), ("metric_basis", "VARCHAR"), ("ad_network_type", "VARCHAR"), ("conversion_action_id", "BIGINT"), ("conversion_action_resource_name", "VARCHAR")],
    "mart_performance_asset_group": [("date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT"), ("asset_group_id", "BIGINT"), ("metric_basis", "VARCHAR"), ("ad_network_type", "VARCHAR"), ("conversion_action_id", "BIGINT"), ("conversion_action_resource_name", "VARCHAR")],
    "mart_performance_asset": [("date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT"), ("asset_group_id", "BIGINT"), ("asset_id", "BIGINT"), ("field_type", "VARCHAR"), ("metric_basis", "VARCHAR"), ("ad_network_type", "VARCHAR"), ("conversion_action_id", "BIGINT"), ("conversion_action_resource_name", "VARCHAR")],
    "mart_entities_campaign": [("snapshot_date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT")],
    "mart_entities_asset_group": [("snapshot_date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT"), ("asset_group_id", "BIGINT")],
    "mart_entities_asset": [("snapshot_date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT"), ("asset_group_id", "BIGINT"), ("asset_id", "BIGINT"), ("field_type", "VARCHAR")],
    "mart_entities_asset_group_signal": [("snapshot_date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT"), ("asset_group_id", "BIGINT"), ("signal_resource_name", "VARCHAR")],
    "mart_entities_campaign_asset": [("snapshot_date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT"), ("asset_resource_name", "VARCHAR"), ("field_type", "VARCHAR")],
    "mart_entities_conversion_action": [("snapshot_date", "DATE"), ("account_id", "BIGINT"), ("conversion_action_id", "BIGINT")],
    "mart_entities_customer": [("snapshot_date", "DATE"), ("account_id", "BIGINT")],
    "mart_bp_campaign": [("snapshot_date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT")],
    "mart_bp_asset_group": [("snapshot_date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT"), ("asset_group_id", "BIGINT")],
    "mart_bp_extended": [("snapshot_date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT"), ("asset_group_id", "BIGINT")],
    "mart_placement": [("date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT"), ("ad_network_type", "VARCHAR"), ("placement_type", "VARCHAR"), ("placement", "VARCHAR"), ("display_name", "VARCHAR"), ("target_url", "VARCHAR")],
    "mart_search_term": [("date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT"), ("ad_network_type", "VARCHAR"), ("search_term", "VARCHAR")],
    "mart_country": [("date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT"), ("ad_network_type", "VARCHAR"), ("country_criterion_id", "BIGINT"), ("location_targeted", "BOOLEAN")],
    "mart_product": [("date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT"), ("ad_network_type", "VARCHAR"), ("product_merchant_id", "BIGINT"), ("product_channel", "VARCHAR"), ("product_language", "VARCHAR"), ("product_feed_label", "VARCHAR"), ("product_item_id", "VARCHAR"), ("product_title", "VARCHAR"), ("product_brand", "VARCHAR"), ("product_type_l1", "VARCHAR"), ("product_type_l2", "VARCHAR"), ("product_type_l3", "VARCHAR"), ("product_type_l4", "VARCHAR"), ("product_type_l5", "VARCHAR")],
    "mart_product_group": [("date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT"), ("asset_group_id", "BIGINT"), ("ad_network_type", "VARCHAR"), ("listing_group_filter_id", "BIGINT"), ("listing_group_type", "VARCHAR"), ("listing_source", "VARCHAR")],
    "mart_asset_approvals": [("snapshot_date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT"), ("asset_group_id", "BIGINT"), ("asset_id", "BIGINT"), ("field_type", "VARCHAR")],
    "int_entities_listing_group_filter": [("snapshot_date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT"), ("asset_group_id", "BIGINT"), ("listing_group_filter_id", "BIGINT")],
}


def test_unique_assertion_rejects_duplicate_on_earlier_rebuilt_click_day(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    config, ctx = render_inputs
    connection = duckdb.connect()
    for table, columns in ASSERTION_GRAINS.items():
        _create_table(connection, table, columns)
    duplicate = (
        date(2026, 8, 24),
        1,
        2,
        "CONVERSION_ACTION",
        "SEARCH",
        5,
        "customers/1/conversionActions/5",
    )
    connection.executemany(
        "INSERT INTO mart_performance_campaign VALUES (?, ?, ?, ?, ?, ?, ?)",
        [duplicate, duplicate],
    )
    rendered = render(_step(production_manifest, "assert_unique_keys"), config, ctx)
    result = _rows(
        connection,
        _duckdb_sql(rendered, as_of=date(2026, 8, 25)),
    )
    assert result == [
        {
            "passed": False,
            "observed": 1,
            "expected": 0,
            "detail": "duplicate published-mart grain groups",
        }
    ]


def test_unique_assertion_rejects_a_listing_group_node_twice_in_one_snapshot(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    """The product group mart keeps one row per node, so a node stored twice
    in the night's listing group snapshot is checked where it is stored."""
    config, ctx = render_inputs
    connection = duckdb.connect()
    for table, columns in ASSERTION_GRAINS.items():
        _create_table(connection, table, columns)
    node = (date(2026, 8, 25), 1, 2, 3, 4)
    connection.executemany(
        "INSERT INTO int_entities_listing_group_filter VALUES (?, ?, ?, ?, ?)", [node, node])
    rendered = render(_step(production_manifest, "assert_unique_keys"), config, ctx)
    result = _rows(connection, _duckdb_sql(rendered, as_of=date(2026, 8, 25)))
    assert result[0]["passed"] is False and result[0]["observed"] == 1


@pytest.mark.parametrize(
    ("day", "rows"),
    [
        # Older than the rebuild window, inside the published window.
        (date(2026, 6, 15), [("CONVERSION_ACTION", 5, "a/5"), ("CONVERSION_ACTION", 5, "a/5")]),
        # Two NETWORK rows that differ only by an action key: campaign_truth
        # would publish both under one key, so the NETWORK grain is checked.
        (date(2026, 8, 24), [("NETWORK", 5, "a/5"), ("NETWORK", 6, "a/6")]),
    ],
    ids=["published-day", "network-grain"],
)
def test_unique_assertion_covers_what_publish_copies(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
    day: date,
    rows: list[tuple[str, int, str]],
) -> None:
    """Publish copies rows without grouping, so the HARD check must see
    every published day and the NETWORK grain campaign_truth publishes."""
    config, ctx = render_inputs
    connection = duckdb.connect()
    for table, columns in ASSERTION_GRAINS.items():
        _create_table(connection, table, columns)
    connection.executemany(
        "INSERT INTO mart_performance_campaign VALUES (?, 1, 2, ?, 'SEARCH', ?, ?)",
        [(day, *row) for row in rows],
    )
    rendered = render(_step(production_manifest, "assert_unique_keys"), config, ctx)
    result = _rows(connection, _duckdb_sql(rendered, as_of=date(2026, 8, 25)))
    assert result[0]["passed"] is False


@pytest.mark.parametrize(
    "mart", ["mart_bp_campaign", "mart_bp_asset_group", "mart_bp_extended"]
)
def test_unique_assertion_rejects_seeded_score_mart_duplicate(
    mart: str,
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    config, ctx = render_inputs
    connection = duckdb.connect()
    for table, columns in ASSERTION_GRAINS.items():
        _create_table(connection, table, columns)
    width = len(ASSERTION_GRAINS[mart])
    duplicate = (date(2026, 8, 25), 1, 2, 3)[:width]
    placeholders = ", ".join("?" for _ in range(width))
    connection.executemany(
        f"INSERT INTO {mart} VALUES ({placeholders})",
        [duplicate, duplicate],
    )
    rendered = render(_step(production_manifest, "assert_unique_keys"), config, ctx)
    result = _rows(
        connection,
        _duckdb_sql(rendered, as_of=date(2026, 8, 25)),
    )
    assert result == [
        {
            "passed": False,
            "observed": 1,
            "expected": 0,
            "detail": "duplicate published-mart grain groups",
        }
    ]


def test_assertions_cover_every_mart_and_have_correct_dependencies(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    config, ctx = render_inputs
    unique_step = _step(production_manifest, "assert_unique_keys")
    unique_sql = render(unique_step, config, ctx)
    assert set(ASSERTION_GRAINS) <= {
        table.name
        for tree in parse(unique_sql, read="bigquery")
        for table in tree.find_all(exp.Table)
    }
    expected_dependencies = {
        "build_mart_performance_campaign",
        "build_mart_performance_asset_group",
        "build_mart_performance_asset",
        "build_mart_entities_campaign",
        "build_mart_entities_asset_group",
        "build_mart_entities_asset",
        "build_mart_entities_asset_group_signal",
        "build_mart_entities_campaign_asset",
        "build_mart_entities_conversion_action",
        "build_mart_entities_customer",
        "build_mart_bp_campaign",
        "build_mart_bp_asset_group",
        "build_mart_bp_extended",
        "build_mart_placement",
        "build_mart_search_term",
        "build_mart_country",
        "build_mart_product",
        "build_mart_product_group",
        "build_mart_asset_approvals",
        "build_int_entities_listing_group_filter",
    }
    assert set(unique_step.depends_on) == expected_dependencies


def test_not_null_assertion_rejects_earlier_rebuilt_click_day(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    config, ctx = render_inputs
    connection = duckdb.connect()
    for mart in ("mart_placement", "mart_search_term", "mart_country", "mart_product"):
        _create_table(connection, mart,
                      [("date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT")])
    _create_table(connection, "mart_product_group", ASSERTION_GRAINS["mart_product_group"])
    _create_table(connection, "mart_asset_approvals", ASSERTION_GRAINS["mart_asset_approvals"])
    _create_table(
        connection,
        "mart_performance_campaign",
        [
            ("date", "DATE"),
            ("account_id", "BIGINT"),
            ("campaign_id", "BIGINT"),
            ("metric_basis", "VARCHAR"),
        ],
        [(date(2026, 8, 24), None, 7, "NETWORK")],
    )
    _create_table(
        connection,
        "mart_performance_asset_group",
        [
            ("date", "DATE"),
            ("account_id", "BIGINT"),
            ("campaign_id", "BIGINT"),
            ("asset_group_id", "BIGINT"),
            ("metric_basis", "VARCHAR"),
        ],
    )
    _create_table(
        connection,
        "mart_performance_asset",
        [
            ("date", "DATE"),
            ("account_id", "BIGINT"),
            ("campaign_id", "BIGINT"),
            ("asset_group_id", "BIGINT"),
            ("asset_id", "BIGINT"),
            ("field_type", "VARCHAR"),
            ("metric_basis", "VARCHAR"),
        ],
    )
    rendered = render(_step(production_manifest, "assert_not_null"), config, ctx)
    result = _rows(
        connection,
        _duckdb_sql(rendered, as_of=date(2026, 8, 25)),
    )
    assert result[0]["passed"] is False


def test_row_count_floor_compares_each_rebuilt_click_day(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    config, ctx = render_inputs
    connection = duckdb.connect()
    # A CONVERSION_ACTION row on the short day must not count: the floor reads
    # the NETWORK rows of the campaign mart.
    _create_table(
        connection,
        "mart_performance_campaign",
        [("date", "DATE"), ("campaign_id", "BIGINT"), ("metric_basis", "VARCHAR")],
        [(date(2026, 8, 25), 7, "NETWORK"), (date(2026, 8, 24), 6, "CONVERSION_ACTION")],
    )
    _create_table(
        connection,
        "volume_campaign",
        [("run_id", "VARCHAR"), ("loaded_at", "TIMESTAMP"), ("date", "DATE"),
         ("account_id", "BIGINT"), ("campaign_id", "BIGINT"),
         ("ad_network_type", "VARCHAR")],
        [("run", datetime(2026, 8, 25), date(2026, 8, 24), 1, 6, "SEARCH"),
         ("run", datetime(2026, 8, 25), date(2026, 8, 25), 1, 7, "SEARCH")],
    )
    rendered = render(
        _step(production_manifest, "assert_row_count_floor"), config, ctx
    )
    result = _rows(
        connection,
        _duckdb_sql(rendered, as_of=date(2026, 8, 25)),
    )
    assert result == [
        {
            "passed": False,
            "observed": 1,
            "expected": 0,
            "detail": "campaign truth row count must equal staged campaign-network grain per click day",
        }
    ]


def test_not_null_assertion_rejects_an_asset_row_without_an_asset_id(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    config, ctx = render_inputs
    connection = duckdb.connect()
    for mart in ("mart_placement", "mart_search_term", "mart_country", "mart_product"):
        _create_table(connection, mart,
                      [("date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT")])
    _create_table(connection, "mart_product_group", ASSERTION_GRAINS["mart_product_group"])
    _create_table(connection, "mart_asset_approvals", ASSERTION_GRAINS["mart_asset_approvals"])
    keys = [("date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT")]
    _create_table(connection, "mart_performance_campaign",
                  keys + [("metric_basis", "VARCHAR")],
                  [(date(2026, 8, 24), 1, 7, "NETWORK")])
    _create_table(connection, "mart_performance_asset_group",
                  keys + [("asset_group_id", "BIGINT"), ("metric_basis", "VARCHAR")],
                  [(date(2026, 8, 24), 1, 7, 70, "NETWORK")])
    asset_columns = keys + [("asset_group_id", "BIGINT"), ("asset_id", "BIGINT"),
                            ("field_type", "VARCHAR"), ("metric_basis", "VARCHAR")]
    _create_table(connection, "mart_performance_asset", asset_columns,
                  [(date(2026, 8, 24), 1, 7, 70, 700, "HEADLINE", "NETWORK")])
    sql = _duckdb_sql(render(_step(production_manifest, "assert_not_null"), config, ctx),
                      as_of=date(2026, 8, 25))
    assert _rows(connection, sql)[0]["passed"] is True
    connection.execute("UPDATE mart_performance_asset SET asset_id = NULL")
    assert _rows(connection, sql)[0]["passed"] is False


@pytest.mark.parametrize("mart", [
    "mart_placement", "mart_search_term", "mart_country", "mart_product", "mart_product_group",
])
def test_not_null_assertion_rejects_a_breakdown_row_without_a_date(
    mart: str,
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    """A row without a date lies outside every date range, so the check reads
    it beside the window instead of filtering it away first."""
    config, ctx = render_inputs
    connection = duckdb.connect()
    for name in ("mart_placement", "mart_search_term", "mart_country", "mart_product"):
        _create_table(connection, name,
                      [("date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT")])
    _create_table(connection, "mart_product_group", ASSERTION_GRAINS["mart_product_group"])
    _create_table(connection, "mart_asset_approvals", ASSERTION_GRAINS["mart_asset_approvals"])
    keys = [("date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT")]
    _create_table(connection, "mart_performance_campaign", keys + [("metric_basis", "VARCHAR")])
    _create_table(connection, "mart_performance_asset_group",
                  keys + [("asset_group_id", "BIGINT"), ("metric_basis", "VARCHAR")])
    _create_table(connection, "mart_performance_asset",
                  keys + [("asset_group_id", "BIGINT"), ("asset_id", "BIGINT"),
                          ("field_type", "VARCHAR"), ("metric_basis", "VARCHAR")])
    columns = [row[0] for row in connection.execute(f"DESCRIBE {mart}").fetchall()]
    values = {"date": None, "account_id": 1, "campaign_id": 7, "asset_group_id": 70}
    connection.execute(
        f"INSERT INTO {mart} ({', '.join(columns)}) VALUES ({', '.join('?' for _ in columns)})",
        [values.get(column) for column in columns])
    sql = _duckdb_sql(render(_step(production_manifest, "assert_not_null"), config, ctx),
                      as_of=date(2026, 8, 25))
    assert _rows(connection, sql)[0]["passed"] is False


def test_row_count_floor_counts_a_published_day_without_a_staged_row(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    """The other side of the per-day comparison: a click day with a NETWORK
    row in the campaign mart and no staged volume row is a violation too."""
    config, ctx = render_inputs
    connection = duckdb.connect()
    _create_table(
        connection,
        "mart_performance_campaign",
        [("date", "DATE"), ("campaign_id", "BIGINT"), ("metric_basis", "VARCHAR")],
        [(date(2026, 8, 25), 7, "NETWORK"), (date(2026, 8, 24), 6, "NETWORK")],
    )
    _create_table(
        connection,
        "volume_campaign",
        [("run_id", "VARCHAR"), ("loaded_at", "TIMESTAMP"), ("date", "DATE"),
         ("account_id", "BIGINT"), ("campaign_id", "BIGINT"),
         ("ad_network_type", "VARCHAR")],
        [("run", datetime(2026, 8, 25), date(2026, 8, 25), 1, 7, "SEARCH")],
    )
    sql = _duckdb_sql(
        render(_step(production_manifest, "assert_row_count_floor"), config, ctx),
        as_of=date(2026, 8, 25),
    )
    result = _rows(connection, sql)[0]
    assert (result["passed"], result["observed"]) == (False, 1)
    connection.execute(
        "INSERT INTO volume_campaign VALUES "
        "('run', TIMESTAMP '2026-08-25 00:00:00', DATE '2026-08-24', 1, 6, 'SEARCH')"
    )
    assert _rows(connection, sql)[0]["passed"] is True


def test_marts_and_views_have_no_wall_clock_functions(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    # A wall-clock read gives the day a test runs its own answer, so no
    # executed run can show a statement holds none; the text is read.
    config, ctx = render_inputs
    for step in production_manifest.steps:
        if step.kind not in {"ddl", "table", "view"}:
            continue
        assert not FORBIDDEN_VOLATILE.search(render(step, config, ctx)), step.name


def test_production_write_mode_is_removed_and_mart_asset_uses_model_run(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    config, ctx = render_inputs
    assert "write_mode" not in production_manifest.path.read_text(encoding="utf-8")
    asset_sql = render(_step(production_manifest, "build_mart_performance_asset"), config, ctx)
    insert = next(
        statement
        for statement in parse(asset_sql, read="bigquery")
        if isinstance(statement, exp.Insert)
    )
    assert insert.expression.expressions[-1].sql(dialect="bigquery") == "@run_id"


def test_documented_quota_measurement_uses_billed_bytes() -> None:
    """Execute the IAM recipe where billing minimums exceed processed bytes."""
    iam = (PRODUCT_ROOT / "deploy" / "iam.md").read_text(encoding="utf-8")
    recipes = [
        sql for sql in re.findall(r"```sql\n(.*?)\n```", iam, re.DOTALL)
        if "AS measured_mib" in sql and "JOBS_BY_PROJECT" in sql
    ]
    assert len(recipes) == 1
    statement = parse(recipes[0], read="bigquery")[0]
    for table in list(statement.find_all(exp.Table)):
        if table.name == "INFORMATION_SCHEMA.JOBS_BY_PROJECT":
            table.replace(exp.to_table("quota_jobs"))
    with duckdb.connect() as connection:
        connection.execute("""
            CREATE TABLE quota_jobs (
                creation_time TIMESTAMP, user_email VARCHAR, job_type VARCHAR,
                parent_job_id VARCHAR, total_bytes_processed BIGINT,
                total_bytes_billed BIGINT
            )
        """)
        connection.executemany(
            "INSERT INTO quota_jobs VALUES (?, ?, ?, ?, ?, ?)",
            [(datetime(2026, 9, 25, 12), "fixture-operator", "QUERY", None,
              processed_bytes, 10485760) for processed_bytes in (1024, 4096)],
        )
        result = connection.execute(statement.sql(dialect="duckdb"), {
            "fixture_start": datetime(2026, 9, 25, 11),
            "fixture_end": datetime(2026, 9, 25, 13),
            "fixture_principal": "fixture-operator",
        })
        row = dict(zip([column[0] for column in result.description], result.fetchone()))
    assert row["query_submissions"] == 2
    assert row["processed_bytes"] == 5120
    assert row["measured_mib"] == 20


def test_looker_recipes_match_canonical_formulas_and_counting_filters() -> None:
    """The source recipes must agree with the canonical mapping; a report
    table whose source reports no ratio inputs has a section and no recipe."""
    model = DOC_PATH.read_text(encoding="utf-8")
    looker = (PRODUCT_ROOT / "docs" / "looker.md").read_text(encoding="utf-8")
    mappings = re.findall(
        r"^\| `pmax_reporting\.(\w+)` \| [^|]+ \| ([^|]+) \| ([^|]+) \|$",
        model, re.MULTILINE,
    )
    without_recipes = {"placements", "asset_approvals"}
    assert {table for table, _, _ in mappings} == {
        view.removeprefix("v_") for view in RETIRED_VIEWS
    } | without_recipes | {"search_terms", "countries", "products", "product_groups"}
    for table, fields, counting in mappings:
        if table in without_recipes:
            heading = f"### `pmax_reporting.{table}`"
            assert looker.count(heading) == 1
            section = looker.split(heading, 1)[1].split("\n##", 1)[0]
            assert fields.strip().startswith("None")
            assert "| Field |" not in section and "CASE" not in section
            assert counting.strip() == "Not applicable"
    mappings = [(table, counting) for table, _, counting in mappings
                if table not in without_recipes]
    formulas: dict[str, dict[str, str]] = defaultdict(dict)
    for family, field, formula in re.findall(
        r"^\| (Four performance tables|`campaign_truth` and breakdown tables with cost|"
        r"Three cohort tables) "
        r"\| `(\w+)` \| `(CASE [^`]+)` \|$", model, re.MULTILINE,
    ):
        formulas[family][field] = formula
    assert {family: len(fields) for family, fields in formulas.items()} == {
        "Four performance tables": 3, "`campaign_truth` and breakdown tables with cost": 3,
        "Three cohort tables": 2,
    }
    recipe_count = counting_count = 0
    for table, counting in mappings:
        heading = f"### `pmax_reporting.{table}`"
        assert looker.count(heading) == 1
        section = looker.split(heading, 1)[1].split("\n##", 1)[0]
        actual_rows = re.findall(
            r"^\| `(\w+)` \| `\w+` \| `\w+` \| `(CASE [^`]+)` \|$",
            section, re.MULTILINE,
        )
        family = ("Three cohort tables" if table.startswith("cohort_") else
                  "`campaign_truth` and breakdown tables with cost"
                  if table in {"campaign_truth", "search_terms", "countries", "products",
                               "product_groups"} else
                  "Four performance tables")
        assert len(actual_rows) == len(formulas[family]), table
        assert dict(actual_rows) == formulas[family], table
        recipe_count += len(actual_rows)
        if table.startswith("cohort_"):
            counting_filter = counting.strip().strip("`")
            assert counting_filter in {"cohort_counting = 'google_lag'",
                                       "cohort_counting = 'arp_calendar'"}
            assert re.findall(r"Counting filter: `([^`]+)`", section) == [counting_filter]
            counting_count += 1
        else:
            assert counting.strip() == "Not applicable"
            assert "Counting filter:" not in section
    assert recipe_count == 33
    assert counting_count == 3


def test_data_model_documents_grains_current_bounds_and_mapping_honesty() -> None:
    doc = DOC_PATH.read_text(encoding="utf-8")
    assert "asset_id, field_type" in doc
    assert "derived current-value views" in doc
    assert "per-step clustering metadata" in doc
    assert "after aggregation" in doc
    assert "Looker Studio calculated fields" in doc
    migration = (PRODUCT_ROOT / "docs" / "migrations" / "v2.1.0.md").read_text(
        encoding="utf-8")
    for name in RETIRED_VIEWS:
        table = name.removeprefix("v_")
        assert f"| `{name}` | `pmax_reporting.{table}` |" in migration
        assert f"`pmax_reporting.{table}`" in doc
    for ungrounded in (
        "summaryassets",
        "campaign_scores_union",
        "poor_assets_summary",
        "assetssnapshots_",
        "campaignbpscore_",
    ):
        assert ungrounded not in doc
    mapping_table = doc.split("## Mapping to the reference queries", 1)[1]
    assert "TODO-U4" not in doc
    assert not re.search(r"\bU\d+\b", mapping_table)
    assert (
        "| `bq_queries/02-primary_conversion_action_pmax.sql` | Pinned parity "
        "intermediate; mapped without a separate output table |"
    ) in mapping_table
    assert (
        "| `bq_queries/03-primary_conversion_action_search.sql` | Pinned parity "
        "intermediate; mapped without a separate output table |"
    ) in mapping_table
    assert "primary-action" in doc


MAPPING_ONLY = {
    "google_ads_queries/pmax_placement_view.sql":
        "a6bae23ddc4c69fdefc69d915a2cfbcc803ea9376f31c1340410bd8205d124f6",
    "bq_queries/20-placements_view.sql":
        "e70b75ee938d247e12de4fd8287d9ea51e21700bea159592df0ac8d384c71f7b",
}


def test_upstream_placements_map_to_the_placements_table_on_pinned_files() -> None:
    """The mapping row rests on files pinned outside parity: each matches its
    recorded hash, the pin records both, and the parity hash ignores them."""
    from pmax_pack import parity

    reference = PRODUCT_ROOT / "src" / "pmax_pack" / "reference" / "best_practices"
    pin = (reference / "PIN.md").read_text(encoding="utf-8")
    for name, digest in MAPPING_ONLY.items():
        body = (reference / "mapping_only" / name).read_bytes()
        assert hashlib.sha256(body).hexdigest() == digest
        assert f"| `mapping_only/{name}` | `{digest}` |" in pin
    mapping_table = DOC_PATH.read_text(encoding="utf-8").split(
        "## Mapping to the reference queries", 1)[1]
    row = next(line for line in mapping_table.splitlines()
               if "`bq_queries/20-placements_view.sql`" in line)
    assert "`google_ads_queries/pmax_placement_view.sql`" in row
    assert "`pmax_reporting.placements`" in row
    assert "Upstream 20" not in mapping_table
    assert "pmax_placement_view" not in parity.GOOGLE_GAQL_TABLES
    assert not any("placements" in name for name in parity.GOOGLE_BQ_CHAIN)
    parity.audit_reference_rewrites()


SPLIT_TABLES = (
    "int_complete_snapshot_days",
    *(f"int_entities_{name}" for name in (
        "campaign", "asset_group", "asset", "asset_group_signal",
        "campaign_asset", "customer_asset", "conversion_action", "customer",
    )),
    *(f"int_performance_{grain}" for grain in ("campaign", "asset_group", "asset")),
)


def _split_model_steps(manifest: Manifest) -> list[Step]:
    """Select the bounded split plus its entity views in dependency order."""
    return [
        step for step in toposort(manifest.steps)
        if (
            step.sql.startswith("int/")
            and step.name not in {
                "int_lookback_windows", "build_int_lookback_windows",
                "int_lag_prefix", "int_lag_prefix_campaign",
                "int_lag_prefix_asset_group", "int_observation_cells",
                "build_int_observation_cells",
            }
        ) or step.name.startswith("v_int_entities_")
    ]


def _raw_fixture_type(field: Any) -> str:
    """Map the production raw schema into typed local fixture columns."""
    if field.field_type == "RECORD":
        kind = "STRUCT(" + ", ".join(
            f'"{child.name}" {_raw_fixture_type(child)}' for child in field.fields
        ) + ")"
    else:
        kind = {
            "STRING": "VARCHAR", "INT64": "BIGINT", "FLOAT": "DOUBLE",
            "FLOAT64": "DOUBLE", "BOOL": "BOOLEAN", "DATE": "DATE",
            "TIMESTAMP": "TIMESTAMP",
        }[field.field_type]
    return kind + ("[]" if field.mode == "REPEATED" else "")


def _raw_fixture_value(
    field: Any, day: date, revision: int, value_seed: int, account: int = 1,
) -> Any:
    """Give numeric columns distinct values while keeping join keys stable.

    A second account keeps every object id of the first (campaign 2,
    asset group 3 and so on) with its own measures and strings, so a join or a
    deduplication that drops account_id mixes the two accounts.
    """
    text = "fixture" if account == 1 else f"fixture-{account}"
    if field.mode == "REPEATED":
        if field.field_type == "RECORD":
            return [{
                child.name: _raw_fixture_value(
                    child, day, revision, value_seed * 100 + index, account,
                )
                for index, child in enumerate(field.fields, start=1)
            }]
        return [text]
    if field.field_type == "RECORD":
        return {
            child.name: _raw_fixture_value(
                child, day, revision, value_seed * 100 + index, account,
            )
            for index, child in enumerate(field.fields, start=1)
        }
    overrides = {
        "run_id": f"source-{day.isoformat()}-{revision}",
        "loaded_at": datetime.combine(day, datetime.min.time())
        + timedelta(hours=revision),
        "query_hash": "fixture-query", "conversion_action": "actions/5",
        "account_id": account, "campaign_id": 2, "asset_group_id": 3,
        "asset_id": 4, "conversion_action_id": 5, "budget_id": 6,
        "start_date_time": "2026-01-01 00:00:00", "end_date_time": "",
        "field_type": "HEADLINE", "status": "PAUSED" if revision == 1 else "ENABLED",
    }
    if field.name in overrides:
        return overrides[field.name]
    if field.field_type == "DATE":
        return day
    if field.field_type == "INT64":
        return value_seed * revision + (account - 1) * 7
    if field.field_type in {"FLOAT", "FLOAT64"}:
        return (value_seed + 0.125 + (account - 1) * 0.25) * revision
    if field.field_type == "BOOL":
        return False
    return text


def _split_fixture_bytes(manifest: Manifest, config: Any, ctx: RunContext) -> bytes:
    """Execute all 12 tables across history, an incomplete day, and a rerun."""
    snapshots = _split_fixture_snapshots(manifest, config, ctx, accounts=(1,))
    return json.dumps(snapshots, sort_keys=True, separators=(",", ":")).encode()


def _split_fixture_snapshots(
    manifest: Manifest, config: Any, ctx: RunContext, *, accounts: tuple[int, ...],
) -> list[dict[str, list[str]]]:
    """Run the split chain for the given accounts; one snapshot per run day."""
    with duckdb.connect() as connection:
        for table_index, (name, spec) in enumerate(RAW_TABLES.items(), start=1):
            rows = []
            for day in (date(2026, 8, 21), date(2026, 8, 22), date(2026, 8, 25)):
                # No customer means the middle entity snapshot is incomplete.
                if name == "entities_customer" and day.day == 22:
                    continue
                # The missing link produces a tombstone on the next complete day.
                if name == "entities_campaign_asset" and day.day == 25:
                    continue
                rows.extend(
                    tuple(
                        _raw_fixture_value(
                            field, day, revision, table_index * 1000 + index * 10,
                            account,
                        )
                        for index, field in enumerate(spec.fields, start=1)
                    )
                    for account in accounts
                    for revision in (1, 2)
                )
            _create_table(connection, name, [
                (field.name, _raw_fixture_type(field)) for field in spec.fields
            ], rows)
        snapshots = []
        for day in (date(2026, 8, 21), date(2026, 8, 22), date(2026, 8, 25),
                    date(2026, 8, 25)):
            for step in _split_model_steps(manifest):
                for statement in parse(render(step, config, ctx), read="bigquery"):
                    if isinstance(statement, exp.Create):
                        # DuckDB has no BigQuery partition or cluster properties.
                        statement.set("properties", None)
                    connection.execute(_duckdb_sql(
                        statement.sql(dialect="bigquery"), as_of=day,
                    ))
            snapshot = {}
            for table in SPLIT_TABLES:
                rows = _rows(connection, f'SELECT * FROM "{table}"')
                snapshot[table] = sorted(
                    json.dumps(row, sort_keys=True, default=str) for row in rows
                )
            snapshots.append(snapshot)
        assert snapshots[-1] == snapshots[-2], "same-day rerun changed model rows"
        assert all(snapshots[-1][table] for table in SPLIT_TABLES)
        return snapshots


def test_rebuild_as_of_an_earlier_day_ignores_a_later_customer_snapshot(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    """A customer snapshot after the run day was not known on it.

    The account's only customer snapshot is dated 25 August. The chain runs as
    of that day and then again as of 21 August, as a rebuild of an earlier day
    does. The rows the second run writes may not take their currency and time
    zone from the later snapshot; the rows of 25 August keep theirs.
    """
    config, ctx = render_inputs
    early, late = date(2026, 8, 21), date(2026, 8, 25)
    tables = [f"int_performance_{grain}" for grain in ("campaign", "asset_group", "asset")]
    with duckdb.connect() as connection:
        for table_index, (name, spec) in enumerate(RAW_TABLES.items(), start=1):
            days = (late,) if name == "entities_customer" else (early, late)
            _create_table(connection, name, [
                (field.name, _raw_fixture_type(field)) for field in spec.fields
            ], [
                tuple(
                    _raw_fixture_value(field, day, 1, table_index * 1000 + index * 10)
                    for index, field in enumerate(spec.fields, start=1)
                )
                for day in days
            ])
        for day in (late, early):
            for step in _split_model_steps(production_manifest):
                for statement in parse(render(step, config, ctx), read="bigquery"):
                    if isinstance(statement, exp.Create):
                        statement.set("properties", None)
                    connection.execute(_duckdb_sql(
                        statement.sql(dialect="bigquery"), as_of=day,
                    ))
        assert _rows(connection, "SELECT snapshot_date FROM int_entities_customer") == [
            {"snapshot_date": late},
        ]
        for table in tables:
            rows = _rows(
                connection,
                f"SELECT date, currency_code, time_zone FROM {table} ORDER BY date",
            )
            by_day = defaultdict(set)
            for row in rows:
                by_day[row["date"]].add((row["currency_code"], row["time_zone"]))
            assert by_day[early] == {(None, None)}, table
            assert by_day[late] == {("fixture", "fixture")}, table


def test_split_chain_keeps_two_accounts_apart(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    """Two accounts with the same object ids and their own values.

    Run together, the chain must give exactly the rows each account gives on
    its own: a join or deduplication without account_id would mix them.
    """
    together = _split_fixture_snapshots(
        production_manifest, *render_inputs, accounts=(1, 2),
    )
    alone = [
        _split_fixture_snapshots(production_manifest, *render_inputs, accounts=(account,))
        for account in (1, 2)
    ]
    for index, snapshot in enumerate(together):
        for table in SPLIT_TABLES:
            expected = sorted(alone[0][index][table] + alone[1][index][table])
            assert snapshot[table] == expected, (index, table)
            accounts = {json.loads(row)["account_id"] for row in snapshot[table]}
            assert accounts == {1, 2}, (index, table)


def test_split_scripts_preserve_pre_split_fixture_bytes(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    """Pin all table rows captured from the original four scripts before U2.

    The staging tables are no longer in the snapshot. The legacy digest is
    the one the staging-layer code produced for the same 12 intermediate tables,
    so reading raw through raw_latest is proven row for row identical. The
    cohort repair added primary_for_goal to int_entities_conversion_action:
    without that one column the rows still give the legacy digest.

    Both digests were taken when the harness ran NUMERIC as DuckDB's bare
    DECIMAL, which keeps three decimal places. The exact rows are pinned
    first; with network_cost rounded to a thousandth they give both digests.
    """
    actual = _split_fixture_bytes(production_manifest, *render_inputs)
    assert hashlib.sha256(actual).hexdigest() == (
        "e362b9b86b3f4d1ed8528a031c9ef6d29dfa4ee72c92357dde1dbce4b7eeb3ae"
    ), "pre-split row bytes changed"
    snapshots = json.loads(actual)
    for snapshot in snapshots:
        for table in ("int_performance_campaign", "int_performance_asset_group",
                      "int_performance_asset"):
            rounded = []
            for row in snapshot[table]:
                values = json.loads(row)
                assert values["network_cost"] is None or len(values["network_cost"].split(".")[1]) == 9
                if values["network_cost"] is not None:
                    values["network_cost"] = str(Decimal(values["network_cost"]).quantize(
                        Decimal("0.001"), rounding=ROUND_HALF_UP))
                rounded.append(json.dumps(values, sort_keys=True, default=str))
            snapshot[table] = sorted(rounded)
    assert hashlib.sha256(
        json.dumps(snapshots, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest() == (
        "ea509662a7ca4155a6b56851a22c895ea154f63169a33900af75a51424934524"
    ), "pre-split row bytes changed beyond the cost's decimal places"
    for snapshot in snapshots:
        rows = snapshot["int_entities_conversion_action"]
        assert all("primary_for_goal" in json.loads(row) for row in rows)
        snapshot["int_entities_conversion_action"] = sorted(
            json.dumps({key: value for key, value in json.loads(row).items()
                        if key != "primary_for_goal"}, sort_keys=True, default=str)
            for row in rows
        )
    legacy = json.dumps(snapshots, sort_keys=True, separators=(",", ":")).encode()
    assert hashlib.sha256(legacy).hexdigest() == (
        "732b09e04649341775f04d023e6505ce7588b85fc5c91a43040960c5ddb76da6"
    ), "pre-split row bytes changed beyond the new column"


def test_split_scripts_have_one_table_transaction_and_separate_ddl(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    """Every bounded target has isolated creation, mutation, and writer edges."""
    by_name = {step.name: step for step in production_manifest.steps}
    assert len(SPLIT_TABLES) == 12
    for table in SPLIT_TABLES:
        assert table in by_name, f"missing DDL step: {table}"
        ddl = by_name[table]
        build = by_name[f"build_{table}"]
        assert ddl.kind == "ddl"
        assert build.kind == "table"
        assert table in build.depends_on
        statements = parse(render(build, *render_inputs), read="bigquery")
        if build.partition_field == "snapshot_date":
            # One atomic MERGE replaces the run day's partition.
            assert [type(statement) for statement in statements] == [exp.Merge], table
            assert _write_target(statements[0]) == table
            continue
        assert [type(statement) for statement in statements] == [
            exp.Transaction, exp.Delete, exp.Insert, exp.Commit,
        ], table
        assert {statement.this.name for statement in statements
                if isinstance(statement, (exp.Delete, exp.Insert))} == {table}
    assert not {
        "stg_performance", "stg_entities", "int_entities", "int_performance",
    } & by_name.keys()
    for grain in ("campaign", "asset_group", "asset"):
        build = by_name[f"build_int_performance_{grain}"]
        sources = {
            table.name
            for statement in parse(render(build, *render_inputs), read="bigquery")
            for table in statement.find_all(exp.Table)
        }
        assert {f"volume_{grain}", f"conv_{grain}"} <= sources
        other_grains = {"campaign", "asset_group", "asset"} - {grain}
        assert not {
            f"{family}_{other}" for family in ("volume", "conv") for other in other_grains
        } & sources


@pytest.mark.parametrize(
    ("step_name", "original", "transposed"),
    [
        (
            "build_int_entities_campaign",
            "s.start_date_time, '')) AS start_date_time,\n  SAFE.PARSE_DATETIME('%F %T', NULLIF(s.end_date_time",
            "s.end_date_time, '')) AS start_date_time,\n  SAFE.PARSE_DATETIME('%F %T', NULLIF(s.start_date_time",
        ),
        (
            "build_int_performance_campaign",
            "impressions AS network_impressions, clicks AS network_clicks",
            "clicks AS network_impressions, impressions AS network_clicks",
        ),
    ],
    ids=["entity-datetime-columns", "intermediate-columns"],
)
def test_split_fixture_pin_rejects_same_type_column_transpositions(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
    tmp_path: Path,
    step_name: str,
    original: str,
    transposed: str,
) -> None:
    """Exercise the fixed baseline pin against isolated, same-typed swaps."""
    step = _step(production_manifest, step_name)
    source = step.sql_path.read_text(encoding="utf-8")
    # The swap must land exactly once in the template, or the mutated run
    # below would test the unchanged SQL.
    assert source.count(original) == 1
    mutated_path = tmp_path / step.sql_path.name
    mutated_path.write_text(source.replace(original, transposed), encoding="utf-8")
    mutated_manifest = replace(production_manifest, steps=tuple(
        replace(candidate, sql_path=mutated_path)
        if candidate.name == step_name else candidate
        for candidate in production_manifest.steps
    ))
    with pytest.raises(AssertionError, match="pre-split row bytes changed"):
        test_split_scripts_preserve_pre_split_fixture_bytes(
            mutated_manifest, render_inputs,
        )


def test_incremental_history_rebuild_and_reporting_publish_end_to_end(
    production_manifest, render_inputs,
):
    """Real mart DML and reporting publish preserve history and restate the visible window."""
    from pmax_pack import cli
    from test_reporting_fixture import (
        SOURCE_MART, execute_reporting_step, initialize_reporting_tables,
    )

    config, base_ctx = render_inputs
    config.storage = "incremental"
    config.reporting_window_days = 30
    config.start_date = date(2026, 5, 1)
    as_of = date(2026, 7, 30)
    ctx = replace(
        base_ctx, as_of=as_of, window_end=as_of,
        window_start=cli._transform_window_start(config, as_of, config.start_date),
    )
    assert (as_of - config.start_date).days == 90
    columns = (
        "date, account_id, campaign_id, campaign_name, campaign_status, "
        "ad_network_type, metric_basis, conversion_action_id, network_impressions, "
        "network_clicks, network_cost, network_conversions, "
        "network_conversions_value, network_all_conversions, "
        "network_all_conversions_value, currency_code, attribute_provenance"
    )
    # campaign_truth publishes the NETWORK rows of the campaign mart; the
    # campaign mart also holds per-action rows, which it must leave out.
    rows = [
        (config.start_date + timedelta(days=i), 1, 7, "Campaign", "ENABLED", "SEARCH",
         basis, action, 100, 10, 1.0, 2.0, 3.0, 2.5, 3.5, "EUR", "observed")
        for i in range(91)
        for basis, action in (("NETWORK", None), ("CONVERSION_ACTION", 5))
    ]
    network = "metric_basis = 'NETWORK'"
    with duckdb.connect() as connection:
        _execute_history_step(
            connection, production_manifest, config, ctx, "int_performance_campaign",
        )
        connection.executemany(
            f"INSERT INTO int_performance_campaign ({columns}) VALUES "
            f"({', '.join('?' for _ in columns.split(', '))})",
            rows,
        )
        for name in ("mart_performance_campaign", "build_mart_performance_campaign"):
            _execute_history_step(connection, production_manifest, config, ctx, name)
        assert connection.execute(f"SELECT COUNT(DISTINCT date) FROM mart_performance_campaign WHERE date < ? AND {network}", [as_of]).fetchone()[0] == 90
        assert connection.execute(f"SELECT MAX(date), COUNT(*) FROM mart_performance_campaign WHERE {network}").fetchone() == (as_of, 91)
        for source in sorted(set(SOURCE_MART.values()) - {"mart_performance_campaign"}):
            execute_reporting_step(connection, production_manifest, config, ctx, source)
        initialize_reporting_tables(connection, production_manifest, config, ctx)
        execute_reporting_step(connection, production_manifest, config, ctx, "publish_reporting")
        assert connection.execute(
            "SELECT COUNT(*), MIN(date), MAX(date), SUM(conversions), MIN(as_of), MAX(as_of) "
            "FROM campaign_truth",
        ).fetchone() == (30, as_of - timedelta(days=30), as_of - timedelta(days=1), 60, as_of, as_of)
        history = f"SELECT * FROM mart_performance_campaign WHERE date < DATE '2026-07-01' ORDER BY date, metric_basis"
        before = connection.execute(history).fetchall()
        connection.execute("UPDATE int_performance_campaign SET network_conversions = 99")
        connection.execute(
            "INSERT INTO int_performance_campaign SELECT * REPLACE (?::DATE AS date) "
            "FROM int_performance_campaign WHERE date = ?", [as_of + timedelta(days=1), as_of],
        )
        next_day = as_of + timedelta(days=1)
        nightly = replace(
            ctx, mode="run", as_of=next_day, window_end=next_day,
            window_start=cli._transform_window_start(config, next_day, None),
        )
        _execute_history_step(connection, production_manifest, config, nightly, "build_mart_performance_campaign")
        assert connection.execute(history).fetchall() == before
        assert connection.execute(f"SELECT COUNT(*) FROM mart_performance_campaign WHERE date >= DATE '2026-07-01' AND network_conversions = 99 AND {network}").fetchone()[0] == 31
        assert connection.execute(f"SELECT MAX(date), COUNT(DISTINCT date) FROM mart_performance_campaign WHERE {network}").fetchone() == (next_day, 92)
        execute_reporting_step(connection, production_manifest, config, nightly, "publish_reporting")
        assert connection.execute(
            "SELECT COUNT(*), MIN(date), MAX(date), SUM(conversions), MIN(as_of), MAX(as_of) "
            "FROM campaign_truth",
        ).fetchone() == (30, next_day - timedelta(days=30), as_of, 2970, next_day, next_day)


def _execute_history_step(connection, manifest, config, ctx, name):
    """Run one rendered production DDL or DML step with fixture localization."""
    for statement in parse(render(_step(manifest, name), config, ctx), read="bigquery"):
        if isinstance(statement, exp.Create):
            statement.set("properties", None)
        connection.execute(_duckdb_sql(statement.sql(dialect="bigquery"), as_of=ctx.as_of))


def test_partial_raw_load_cannot_mark_a_snapshot_day_complete(
    production_manifest: Manifest,
    render_inputs: tuple[SimpleNamespace, RunContext],
) -> None:
    """The latest customer row needs a latest campaign row from the same run.

    Account 1 reran and the rerun wrote the customer table only (a load that
    failed part way); its campaigns are still the first run's, so the day is
    not complete and no campaign can be read as removed. Account 2's rerun
    wrote both tables; account 3's rerun rewrote one of its two campaigns.
    """
    config, ctx = render_inputs
    day = ctx.as_of
    connection = duckdb.connect()
    _create_table(
        connection, "entities_customer",
        [("run_id", "VARCHAR"), ("loaded_at", "TIMESTAMP"),
         ("snapshot_date", "DATE"), ("account_id", "BIGINT")],
        [
            ("run-a", datetime(2026, 8, 25, 1), day, account) for account in (1, 2, 3)
        ] + [
            ("run-b", datetime(2026, 8, 25, 2), day, account) for account in (1, 2, 3)
        ],
    )
    _create_table(
        connection, "entities_campaign",
        [("run_id", "VARCHAR"), ("loaded_at", "TIMESTAMP"),
         ("snapshot_date", "DATE"), ("account_id", "BIGINT"), ("campaign_id", "BIGINT")],
        [
            ("run-a", datetime(2026, 8, 25, 1), day, 1, 11),
            ("run-a", datetime(2026, 8, 25, 1), day, 2, 21),
            ("run-b", datetime(2026, 8, 25, 2), day, 2, 21),
            ("run-a", datetime(2026, 8, 25, 1), day, 3, 31),
            ("run-a", datetime(2026, 8, 25, 1), day, 3, 32),
            ("run-b", datetime(2026, 8, 25, 2), day, 3, 32),
        ],
    )
    query = _insert_query(
        production_manifest, config, ctx,
        "build_int_complete_snapshot_days", "int_complete_snapshot_days",
    )
    rows = _rows(connection, _duckdb_sql(query, as_of=day))
    assert sorted((row["account_id"], row["source_run_id"]) for row in rows) == [
        (2, "run-b"), (3, "run-b"),
    ]
