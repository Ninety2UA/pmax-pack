"""The search terms report from raw to the published table, run in DuckDB.

One account with terms on a few days and two networks, campaign snapshots and
a customer snapshot, and the campaign performance mart the SOFT cost bound
reads. The production SQL runs as rendered. Every id, term and figure here is
invented.
"""
from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal
from typing import Any

import duckdb
import pytest
from sql import harness
from sql.breakdown_world import ensure_breakdown_tables

from pmax_pack import schema
from pmax_pack.runner import load_manifest, render

AS_OF = date(2026, 8, 25)
WINDOW_START = date(2026, 8, 1)
D1, D2 = date(2026, 8, 20), date(2026, 8, 21)
KEY = ("date", "account_id", "campaign_id", "ad_network_type", "search_term")
MANIFEST = load_manifest(harness.MANIFEST_PATH)
MEASURES = ("impressions", "clicks", "cost_micros", "conversions", "conversions_value",
            "all_conversions", "all_conversions_value")


def _inputs():
    return harness.render_inputs(as_of=AS_OF, window_start=WINDOW_START,
                                 reporting_window_days=90, run_id="build-run")


def _world() -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect()
    connection.execute("SET TimeZone = 'UTC'")
    for name in ("breakdown_search_term", "breakdown_coverage"):
        harness.create_table_from_fields(connection, name, schema.RAW_TABLES[name].fields)
    connection.execute("""
        CREATE TABLE v_int_entities_campaign (
          account_id BIGINT, campaign_id BIGINT, snapshot_date DATE, campaign_name VARCHAR,
          status VARCHAR, primary_status VARCHAR, primary_status_reasons VARCHAR[],
          first_seen_date DATE, attribute_provenance VARCHAR)""")
    connection.execute(
        "INSERT INTO v_int_entities_campaign VALUES "
        "(1, 10, DATE '2026-08-10', 'Ten', 'ENABLED', NULL, NULL, DATE '2026-08-10', 'observed')")
    connection.execute("""
        CREATE TABLE v_int_entities_customer (
          account_id BIGINT, snapshot_date DATE, currency_code VARCHAR, time_zone VARCHAR)""")
    connection.execute(
        "INSERT INTO v_int_entities_customer VALUES (1, DATE '2026-08-10', 'EUR', 'Europe/Berlin')")
    connection.execute("""
        CREATE TABLE mart_performance_campaign (
          date DATE, account_id BIGINT, campaign_id BIGINT, metric_basis VARCHAR,
          ad_network_type VARCHAR, network_cost DECIMAL(38, 9))""")
    return connection


def _raw(connection, day, term, *, network="SEARCH", run_id="r1", campaign=10, **measures):
    values = {"impressions": 10, "clicks": 2, "cost_micros": 1_500_000, "conversions": 1.0,
              "conversions_value": 5.0, "all_conversions": 1.5, "all_conversions_value": 6.0}
    values.update(measures)
    connection.execute(
        "INSERT INTO breakdown_search_term (run_id, loaded_at, account_id, campaign_id, date, "
        f"ad_network_type, search_term, {', '.join(MEASURES)}) VALUES (?, TIMESTAMP "
        "'2026-08-25 03:00:00', 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [run_id, campaign, day, network, term, *(values[m] for m in MEASURES)])


def _cover(connection, run_id="r1"):
    connection.execute("DELETE FROM breakdown_coverage")
    day = WINDOW_START
    while day <= AS_OF:
        (count,) = connection.execute(
            "SELECT COUNT(*) FROM breakdown_search_term WHERE date = ? AND run_id = ?",
            [day, run_id]).fetchone()
        connection.execute(
            "INSERT INTO breakdown_coverage (run_id, table_name, account_id, date, row_count) "
            "VALUES (?, 'breakdown_search_term', 1, ?, ?)", [run_id, day, count])
        day += timedelta(days=1)


def _materialize(connection, step: str, target: str) -> list[dict[str, Any]]:
    config, ctx = _inputs()
    query = harness.insert_query(MANIFEST, config, ctx, step, target)
    connection.execute(f'DROP TABLE IF EXISTS "{target}"')
    connection.execute(f'CREATE TABLE "{target}" AS '
                       + harness.duckdb_sql(query, {"as_of": AS_OF, "run_id": ctx.run_id}))
    return harness.rows(connection, f'SELECT * FROM "{target}" ORDER BY ALL')


def _check(connection, name: str) -> dict[str, Any]:
    config, ctx = _inputs()
    ensure_breakdown_tables(connection, MANIFEST, config, ctx)
    return harness.run(connection, render(harness.step(MANIFEST, name), config, ctx),
                       {"as_of": AS_OF})[0]


def _mart(connection) -> list[dict[str, Any]]:
    """Build into the production DDL table, so cost keeps its NUMERIC type."""
    config, ctx = _inputs()
    connection.execute('DROP TABLE IF EXISTS "mart_search_term"')
    ensure_breakdown_tables(connection, MANIFEST, config, ctx)
    query = harness.insert_query(MANIFEST, config, ctx, "build_mart_search_term", "mart_search_term")
    connection.execute('INSERT INTO "mart_search_term" '
                       + harness.duckdb_sql(query, {"as_of": AS_OF, "run_id": ctx.run_id}))
    return harness.rows(connection, 'SELECT * FROM "mart_search_term" ORDER BY ALL')


def _publish(connection) -> list[dict[str, Any]]:
    return _materialize(connection, "publish_reporting", "search_terms")


def test_three_terms_on_two_networks_give_one_row_each_equal_to_raw():
    connection = _world()
    _raw(connection, D1, "red shoes", cost_micros=1_234_567)
    _raw(connection, D1, "red shoes", network="YOUTUBE", cost_micros=1)
    _raw(connection, D2, "blue shoes")
    _cover(connection)
    mart = _mart(connection)
    assert len(mart) == 3
    assert len({tuple(row[k] for k in KEY) for row in mart}) == 3
    first = next(r for r in mart if r["ad_network_type"] == "SEARCH" and r["date"] == D1)
    assert first["cost"] == Decimal("1.234567")
    assert (first["impressions"], first["clicks"], first["conversions"]) == (10, 2, 1.0)
    assert (first["currency_code"], first["campaign_name"]) == ("EUR", "Ten")
    assert next(r for r in mart if r["ad_network_type"] == "YOUTUBE")["cost"] == Decimal("0.000001")
    assert _check(connection, "assert_breakdown_reconciliation")["passed"] is True
    published = _publish(connection)
    assert {(r["search_term"], r["cost"]) for r in published} == {
        ("red shoes", Decimal("1.234567")), ("red shoes", Decimal("0.000001")),
        ("blue shoes", Decimal("1.5"))}


def test_a_raw_cost_one_micro_above_the_mart_fails_the_reconciliation():
    connection = _world()
    _raw(connection, D1, "red shoes", cost_micros=1_234_567)
    _cover(connection)
    _mart(connection)
    connection.execute("UPDATE breakdown_search_term SET cost_micros = cost_micros + 1")
    result = _check(connection, "assert_breakdown_reconciliation")
    assert result["passed"] is False and "cost differs" in result["detail"]


def test_a_measure_google_left_unset_stays_null_and_a_mart_zero_fails():
    connection = _world()
    _raw(connection, D1, "red shoes", conversions=None, all_conversions_value=None)
    _cover(connection)
    (row,) = _mart(connection)
    assert (row["conversions"], row["all_conversions_value"]) == (None, None)
    assert _check(connection, "assert_breakdown_reconciliation")["passed"] is True
    connection.execute("UPDATE mart_search_term SET conversions = 0")
    result = _check(connection, "assert_breakdown_reconciliation")
    assert result["passed"] is False and "conversions differs" in result["detail"]


def test_terms_that_differ_only_in_case_stay_two_rows():
    connection = _world()
    _raw(connection, D1, "Red Shoes")
    _raw(connection, D1, "red shoes")
    _cover(connection)
    assert sorted(r["search_term"] for r in _mart(connection)) == ["Red Shoes", "red shoes"]


def test_a_term_in_another_script_is_published_unchanged():
    term = "\u8d64\u3044\u9774 \u043a\u0440\u0430\u0441\u043d\u044b\u0435"
    connection = _world()
    _raw(connection, D1, term)
    _cover(connection)
    _mart(connection)
    (row,) = _publish(connection)
    assert row["search_term"] == term


def test_a_campaign_day_with_cost_and_no_term_has_no_row():
    connection = _world()
    connection.execute("INSERT INTO mart_performance_campaign VALUES "
                       "(DATE '2026-08-20', 1, 10, 'NETWORK', 'SEARCH', 9.5)")
    _raw(connection, D2, "blue shoes")
    _cover(connection)
    _mart(connection)
    published = _publish(connection)
    assert [(r["date"], r["search_term"]) for r in published] == [(D2, "blue shoes")]


def test_term_cost_above_the_campaign_cost_warns_and_publish_goes_on():
    connection = _world()
    connection.execute("INSERT INTO mart_performance_campaign VALUES "
                       "(DATE '2026-08-20', 1, 10, 'NETWORK', 'SEARCH', 1.0), "
                       "(DATE '2026-08-21', 1, 10, 'NETWORK', 'SEARCH', 9.0)")
    _raw(connection, D1, "red shoes", cost_micros=1_500_000)
    _raw(connection, D2, "blue shoes", cost_micros=1_500_000)
    _cover(connection)
    _mart(connection)
    result = _check(connection, "assert_breakdown_cost_bound")
    assert (result["passed"], result["observed"]) == (False, 1)
    assert "search_terms 1" in result["detail"]
    assert harness.step(MANIFEST, "assert_breakdown_cost_bound").severity == "SOFT"
    assert len(_publish(connection)) == 2


def test_a_term_in_an_older_load_and_not_in_the_newest_is_gone():
    connection = _world()
    _raw(connection, D1, "red shoes", run_id="r1")
    _raw(connection, D1, "old term", run_id="r1")
    _raw(connection, D1, "red shoes", run_id="r2")
    _cover(connection, run_id="r2")
    assert [r["search_term"] for r in _mart(connection)] == ["red shoes"]
    assert _check(connection, "assert_breakdown_reconciliation")["passed"] is True

