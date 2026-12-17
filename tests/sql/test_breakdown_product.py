"""The products report from raw to the published table, run in DuckDB.

One account with products on a few days, networks, feeds and merchants,
campaign snapshots and a customer snapshot, and the campaign performance mart
the SOFT cost bound reads. The production SQL runs as rendered. Every id,
title and figure here is invented.
"""
from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal
from typing import Any

import duckdb
from sql import harness
from sql.breakdown_world import ensure_breakdown_tables

from pmax_pack import schema
from pmax_pack.runner import load_manifest, render

AS_OF = date(2026, 8, 25)
WINDOW_START = date(2026, 8, 1)
D1, D2 = date(2026, 8, 20), date(2026, 8, 21)
MANIFEST = load_manifest(harness.MANIFEST_PATH)
PRODUCT = ("product_merchant_id", "product_channel", "product_language", "product_feed_label",
           "product_item_id", "product_title", "product_brand", "product_type_l1",
           "product_type_l2", "product_type_l3", "product_type_l4", "product_type_l5")
KEY = ("date", "account_id", "campaign_id", "ad_network_type", *PRODUCT)
MEASURES = ("impressions", "clicks", "cost_micros", "conversions", "conversions_value",
            "all_conversions", "all_conversions_value")


def _inputs():
    return harness.render_inputs(as_of=AS_OF, window_start=WINDOW_START,
                                 reporting_window_days=90, run_id="build-run")


def _world() -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect()
    connection.execute("SET TimeZone = 'UTC'")
    for name in ("breakdown_product", "breakdown_coverage"):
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


def _raw(connection, day, item, *, network="SEARCH", run_id="r1", **fields):
    values: dict[str, Any] = {
        "product_merchant_id": 500, "product_channel": "ONLINE",
        "product_language": "languageConstants/1001", "product_feed_label": "DE",
        "product_item_id": item, "product_title": f"Title {item}", "product_brand": "Brand",
        "product_type_l1": "Shoes", "product_type_l2": None, "product_type_l3": None,
        "product_type_l4": None, "product_type_l5": None,
        "impressions": 10, "clicks": 2, "cost_micros": 1_500_000, "conversions": 1.0,
        "conversions_value": 5.0, "all_conversions": 1.5, "all_conversions_value": 6.0}
    values.update(fields)
    columns = (*PRODUCT, *MEASURES)
    connection.execute(
        "INSERT INTO breakdown_product (run_id, loaded_at, account_id, campaign_id, date, "
        f"ad_network_type, {', '.join(columns)}) VALUES (?, TIMESTAMP '2026-08-25 03:00:00', "
        f"1, 10, ?, ?, {', '.join('?' for _ in columns)})",
        [run_id, day, network, *(values[c] for c in columns)])


def _cover(connection, run_id="r1"):
    connection.execute("DELETE FROM breakdown_coverage")
    day = WINDOW_START
    while day <= AS_OF:
        (count,) = connection.execute(
            "SELECT COUNT(*) FROM breakdown_product WHERE date = ? AND run_id = ?",
            [day, run_id]).fetchone()
        connection.execute(
            "INSERT INTO breakdown_coverage (run_id, table_name, account_id, date, row_count) "
            "VALUES (?, 'breakdown_product', 1, ?, ?)", [run_id, day, count])
        day += timedelta(days=1)


def _check(connection, name: str) -> dict[str, Any]:
    config, ctx = _inputs()
    ensure_breakdown_tables(connection, MANIFEST, config, ctx)
    return harness.run(connection, render(harness.step(MANIFEST, name), config, ctx),
                       {"as_of": AS_OF})[0]


def _mart(connection) -> list[dict[str, Any]]:
    """Build into the production DDL table, so cost keeps its NUMERIC type."""
    config, ctx = _inputs()
    connection.execute('DROP TABLE IF EXISTS "mart_product"')
    ensure_breakdown_tables(connection, MANIFEST, config, ctx)
    query = harness.insert_query(MANIFEST, config, ctx, "build_mart_product", "mart_product")
    connection.execute('INSERT INTO "mart_product" '
                       + harness.duckdb_sql(query, {"as_of": AS_OF, "run_id": ctx.run_id}))
    return harness.rows(connection, 'SELECT * FROM "mart_product" ORDER BY ALL')


def _publish(connection) -> list[dict[str, Any]]:
    config, ctx = _inputs()
    query = harness.insert_query(MANIFEST, config, ctx, "publish_reporting", "products")
    connection.execute('DROP TABLE IF EXISTS "products"')
    connection.execute('CREATE TABLE "products" AS '
                       + harness.duckdb_sql(query, {"as_of": AS_OF, "run_id": ctx.run_id}))
    return harness.rows(connection, 'SELECT * FROM "products" ORDER BY ALL')


def _raw_sums(connection) -> dict[str, Any]:
    return harness.rows(connection, "SELECT " + ", ".join(
        f"SUM({m}) AS {m}" for m in MEASURES) + " FROM breakdown_product")[0]


def test_two_products_on_two_networks_give_one_row_per_key_equal_to_raw():
    connection = _world()
    _raw(connection, D1, "A1", cost_micros=1_234_567)
    _raw(connection, D1, "A1", network="YOUTUBE", cost_micros=1)
    _raw(connection, D1, "B2")
    _raw(connection, D2, "B2", network="YOUTUBE")
    _cover(connection)
    mart = _mart(connection)
    assert len(mart) == 4
    assert len({tuple(row[k] for k in KEY) for row in mart}) == 4
    first = next(r for r in mart if r["product_item_id"] == "A1" and r["ad_network_type"] == "SEARCH")
    assert first["cost"] == Decimal("1.234567")
    assert (first["impressions"], first["clicks"], first["conversions"]) == (10, 2, 1.0)
    assert (first["currency_code"], first["campaign_name"]) == ("EUR", "Ten")
    assert _check(connection, "assert_breakdown_reconciliation")["passed"] is True
    published = _publish(connection)
    assert sorted((r["date"], r["ad_network_type"], r["product_item_id"], r["cost"])
                  for r in published) == [
        (D1, "SEARCH", "A1", Decimal("1.234567")), (D1, "SEARCH", "B2", Decimal("1.5")),
        (D1, "YOUTUBE", "A1", Decimal("0.000001")), (D2, "YOUTUBE", "B2", Decimal("1.5"))]


def test_one_item_in_two_feed_labels_or_under_two_merchants_gives_two_rows():
    connection = _world()
    _raw(connection, D1, "A1", product_feed_label="DE")
    _raw(connection, D1, "A1", product_feed_label="AT")
    _raw(connection, D2, "A1", product_merchant_id=500)
    _raw(connection, D2, "A1", product_merchant_id=501)
    _cover(connection)
    mart = _mart(connection)
    assert sorted((r["date"], r["product_feed_label"], r["product_merchant_id"]) for r in mart) == [
        (D1, "AT", 500), (D1, "DE", 500), (D2, "DE", 500), (D2, "DE", 501)]
    assert _check(connection, "assert_breakdown_reconciliation")["passed"] is True


def test_one_item_with_two_titles_on_one_day_gives_two_rows_that_sum_to_raw():
    connection = _world()
    _raw(connection, D1, "A1", product_title="Old title", cost_micros=1_000_001)
    _raw(connection, D1, "A1", product_title="New title", cost_micros=2_000_002)
    _cover(connection)
    mart = _mart(connection)
    assert sorted(r["product_title"] for r in mart) == ["New title", "Old title"]
    raw = _raw_sums(connection)
    assert sum(r["cost"] for r in mart) * 1_000_000 == raw["cost_micros"]
    assert sum(r["impressions"] for r in mart) == raw["impressions"]
    assert sum(r["all_conversions_value"] for r in mart) == raw["all_conversions_value"]
    assert _check(connection, "assert_breakdown_reconciliation")["passed"] is True


def test_item_ids_with_letters_or_leading_zeros_are_published_unchanged():
    connection = _world()
    _raw(connection, D1, "SKU-42A")
    _raw(connection, D1, "00123")
    _cover(connection)
    _mart(connection)
    assert sorted(r["product_item_id"] for r in _publish(connection)) == ["00123", "SKU-42A"]


def test_a_product_without_a_brand_is_kept_and_the_reconciliation_matches_it():
    connection = _world()
    _raw(connection, D1, "A1", product_brand="")
    _raw(connection, D1, "B2", product_brand=None)
    _cover(connection)
    mart = _mart(connection)
    assert {(r["product_item_id"], r["product_brand"]) for r in mart} == {("A1", ""), ("B2", None)}
    assert _check(connection, "assert_breakdown_reconciliation")["passed"] is True
    assert {(r["product_item_id"], r["product_brand"]) for r in _publish(connection)} == {
        ("A1", ""), ("B2", None)}


def test_an_account_without_a_feed_leaves_the_tables_empty_and_the_checks_pass():
    connection = _world()
    _cover(connection)
    assert _mart(connection) == []
    assert _check(connection, "assert_breakdown_reconciliation")["passed"] is True
    assert _check(connection, "assert_breakdown_cost_bound")["passed"] is True
    assert _publish(connection) == []


def test_product_impressions_above_the_campaign_raise_nothing():
    connection = _world()
    connection.execute("INSERT INTO mart_performance_campaign VALUES "
                       "(DATE '2026-08-20', 1, 10, 'NETWORK', 'SEARCH', 9.0)")
    _raw(connection, D1, "A1", impressions=1_000_000, clicks=1_000)
    _cover(connection)
    _mart(connection)
    assert _check(connection, "assert_breakdown_cost_bound")["passed"] is True


def test_product_cost_above_the_campaign_cost_warns_and_publish_goes_on():
    connection = _world()
    connection.execute("INSERT INTO mart_performance_campaign VALUES "
                       "(DATE '2026-08-20', 1, 10, 'NETWORK', 'SEARCH', 1.0), "
                       "(DATE '2026-08-21', 1, 10, 'NETWORK', 'SEARCH', 9.0)")
    _raw(connection, D1, "A1", cost_micros=1_500_000)
    _raw(connection, D2, "A1", cost_micros=1_500_000)
    _cover(connection)
    _mart(connection)
    result = _check(connection, "assert_breakdown_cost_bound")
    assert (result["passed"], result["observed"]) == (False, 1)
    assert "products 1" in result["detail"]
    assert harness.step(MANIFEST, "assert_breakdown_cost_bound").severity == "SOFT"
    assert len(_publish(connection)) == 2


def test_a_raw_cost_one_micro_above_the_mart_fails_the_reconciliation():
    connection = _world()
    _raw(connection, D1, "A1", cost_micros=1_234_567)
    _cover(connection)
    _mart(connection)
    connection.execute("UPDATE breakdown_product SET cost_micros = cost_micros + 1")
    result = _check(connection, "assert_breakdown_reconciliation")
    assert result["passed"] is False and "cost differs" in result["detail"]
