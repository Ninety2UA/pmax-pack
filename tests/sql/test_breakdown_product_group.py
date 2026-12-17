"""The product groups report from raw to the published table, run in DuckDB.

One account with one campaign and asset group, listing group snapshots on
complete days, the facts of the product group view, and the campaign
performance mart the SOFT cost bound reads. The production SQL runs as
rendered: the listing group int table is built day by day by its own step,
its view is created by its own step. Every id, value and figure is invented.
"""
from __future__ import annotations

import re

from datetime import date, timedelta
from decimal import Decimal
from typing import Any

import duckdb
from sqlglot import exp, parse
from sql import harness
from sql.breakdown_world import ensure_breakdown_tables

from pmax_pack import schema
from pmax_pack.runner import load_manifest, render

AS_OF = date(2026, 8, 25)
WINDOW_START = date(2026, 8, 1)
D1, D2, D3 = date(2026, 8, 20), date(2026, 8, 21), date(2026, 8, 22)
MANIFEST = load_manifest(harness.MANIFEST_PATH)
MEASURES = ("impressions", "clicks", "cost_micros", "conversions", "conversions_value",
            "all_conversions", "all_conversions_value")
ROOT, BRAND, LEAF, OTHER = 100, 200, 300, 400


def _inputs(as_of: date = AS_OF):
    return harness.render_inputs(as_of=as_of, window_start=WINDOW_START,
                                 reporting_window_days=90, run_id="build-run")


def _execute(connection, name: str, as_of: date = AS_OF) -> None:
    config, ctx = _inputs(as_of)
    for statement in parse(render(harness.step(MANIFEST, name), config, ctx), read="bigquery"):
        if isinstance(statement, exp.Create):
            statement.set("properties", None)
        connection.execute(harness.duckdb_sql(statement.sql(dialect="bigquery")))


def _world() -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect()
    connection.execute("SET TimeZone = 'UTC'")
    for name in ("breakdown_product_group", "breakdown_coverage", "entities_listing_group_filter"):
        harness.create_table_from_fields(connection, name, schema.RAW_TABLES[name].fields)
    connection.execute(
        "CREATE TABLE int_complete_snapshot_days (account_id BIGINT, snapshot_date DATE, "
        "source_run_id VARCHAR, built_by_run_id VARCHAR)")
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
        CREATE TABLE v_int_entities_asset_group (
          account_id BIGINT, campaign_id BIGINT, asset_group_id BIGINT, snapshot_date DATE,
          asset_group_name VARCHAR, first_seen_date DATE, attribute_provenance VARCHAR)""")
    connection.execute(
        "INSERT INTO v_int_entities_asset_group VALUES "
        "(1, 10, 20, DATE '2026-08-10', 'Shoes group', DATE '2026-08-10', 'observed')")
    connection.execute("""
        CREATE TABLE mart_performance_campaign (
          date DATE, account_id BIGINT, campaign_id BIGINT, metric_basis VARCHAR,
          ad_network_type VARCHAR, network_cost DECIMAL(38, 9))""")
    _execute(connection, "int_entities_listing_group_filter")
    _execute(connection, "v_int_entities_listing_group_filter")
    return connection


def _node(connection, day: date, node: int, *, kind="UNIT_INCLUDED", source="SHOPPING",
          parent: int | None = BRAND, path: list[dict[str, Any]] | None = None) -> None:
    dimensions = [{"position": n, "dimension": d, "value": v, "level": level,
                   "attribute_index": None, "is_everything_else": v is None}
                  for n, (d, v, level) in enumerate(path or [], start=1)]
    connection.execute(
        "INSERT INTO entities_listing_group_filter (run_id, loaded_at, query_hash, account_id, "
        "snapshot_date, campaign_id, asset_group_id, listing_group_filter_id, listing_group_type, "
        "listing_source, parent_listing_group_filter, path_dimensions) VALUES "
        "(?, TIMESTAMP '2026-08-25 03:00:00', 'h', 1, ?, 10, 20, ?, ?, ?, ?, ?)",
        [f"s{day.day}", day, node, kind, source,
         None if parent is None else f"customers/1/assetGroupListingGroupFilters/20~{parent}",
         dimensions])


def _tree(connection, day: date) -> None:
    """Root, then a brand subdivision, then a product type leaf under it."""
    _node(connection, day, ROOT, kind="SUBDIVISION", parent=None)
    _node(connection, day, BRAND, kind="SUBDIVISION", parent=ROOT,
          path=[("PRODUCT_BRAND", "Acme", None)])
    _node(connection, day, LEAF, path=[("PRODUCT_BRAND", "Acme", None),
                                       ("PRODUCT_TYPE", "shoes", "LEVEL1")])


def _snapshots(connection, *days: date) -> None:
    """Mark each day complete and build the int table for it, oldest first."""
    for day in sorted(days):
        connection.execute("INSERT INTO int_complete_snapshot_days VALUES (1, ?, ?, 'b')",
                           [day, f"s{day.day}"])
        config, ctx = _inputs(day)
        query = harness.insert_query(MANIFEST, config, ctx, "build_int_entities_listing_group_filter",
                                     "int_entities_listing_group_filter")
        connection.execute("DELETE FROM int_entities_listing_group_filter WHERE snapshot_date = ?",
                           [day])
        connection.execute("INSERT INTO int_entities_listing_group_filter "
                           + harness.duckdb_sql(query, {"as_of": day, "run_id": ctx.run_id}))


def _fact(connection, day: date, node: int, *, kind="UNIT_INCLUDED", source="SHOPPING",
          network="SEARCH", run_id="r1", **measures) -> None:
    values = {"impressions": 10, "clicks": 2, "cost_micros": 1_500_000, "conversions": 1.0,
              "conversions_value": 5.0, "all_conversions": 1.5, "all_conversions_value": 6.0}
    values.update(measures)
    connection.execute(
        "INSERT INTO breakdown_product_group (run_id, loaded_at, account_id, campaign_id, "
        "asset_group_id, date, ad_network_type, listing_group_filter_id, listing_group_type, "
        f"listing_source, {', '.join(MEASURES)}) VALUES (?, TIMESTAMP '2026-08-25 03:00:00', "
        "1, 10, 20, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [run_id, day, network, node, kind, source, *(values[m] for m in MEASURES)])


def _cover(connection, run_id="r1"):
    """One coverage row per breakdown table, account and day, counting its raw rows."""
    config, ctx = _inputs()
    ensure_breakdown_tables(connection, MANIFEST, config, ctx)
    connection.execute("DELETE FROM breakdown_coverage")
    day = WINDOW_START
    while day <= AS_OF:
        for table in schema.BREAKDOWN_TABLES:
            (count,) = connection.execute(
                f"SELECT COUNT(*) FROM {table} WHERE date = ? AND run_id = ?",
                [day, run_id]).fetchone()
            connection.execute(
                "INSERT INTO breakdown_coverage (run_id, table_name, account_id, date, row_count) "
                "VALUES (?, ?, 1, ?, ?)", [run_id, table, day, count])
        day += timedelta(days=1)


def _check(connection, name: str) -> dict[str, Any]:
    config, ctx = _inputs()
    ensure_breakdown_tables(connection, MANIFEST, config, ctx)
    return harness.run(connection, render(harness.step(MANIFEST, name), config, ctx),
                       {"as_of": AS_OF})[0]


def _mart(connection, as_of: date = AS_OF) -> list[dict[str, Any]]:
    """Build into the production DDL table, so cost keeps its NUMERIC type."""
    config, ctx = _inputs(as_of)
    connection.execute('DROP TABLE IF EXISTS "mart_product_group"')
    ensure_breakdown_tables(connection, MANIFEST, config, ctx)
    query = harness.insert_query(MANIFEST, config, ctx, "build_mart_product_group",
                                 "mart_product_group")
    connection.execute('INSERT INTO "mart_product_group" '
                       + harness.duckdb_sql(query, {"as_of": as_of, "run_id": ctx.run_id}))
    return harness.rows(connection, 'SELECT * FROM "mart_product_group" ORDER BY ALL')


def _publish(connection) -> list[dict[str, Any]]:
    config, ctx = _inputs()
    query = harness.insert_query(MANIFEST, config, ctx, "publish_reporting", "product_groups")
    connection.execute('DROP TABLE IF EXISTS "product_groups"')
    connection.execute('CREATE TABLE "product_groups" AS '
                       + harness.duckdb_sql(query, {"as_of": AS_OF, "run_id": ctx.run_id}))
    return harness.rows(connection, 'SELECT * FROM "product_groups" ORDER BY ALL')


def _by_node(rows: list[dict[str, Any]]) -> dict[int, dict[str, Any]]:
    return {row["listing_group_filter_id"]: row for row in rows}


def test_the_leaf_of_a_root_brand_and_product_type_tree_has_its_path_in_order():
    connection = _world()
    _tree(connection, D1)
    _snapshots(connection, D1)
    _fact(connection, D1, LEAF, cost_micros=1_234_567)
    _cover(connection)
    _mart(connection)
    (row,) = _publish(connection)
    assert row["listing_group_path"] == "PRODUCT_BRAND: Acme > PRODUCT_TYPE LEVEL1: shoes"
    assert (row["is_root"], row["listing_group_provenance"]) == (False, "observed")
    # The world's asset group snapshot is of an earlier day than the fact.
    assert (row["asset_group_name"], row["asset_group_provenance"]) == ("Shoes group", "carried")
    assert (row["campaign_name"], row["currency_code"]) == ("Ten", "EUR")
    assert row["cost"] == Decimal("1.234567")
    assert _check(connection, "assert_breakdown_reconciliation")["passed"] is True
    assert _check(connection, "assert_breakdown_coverage")["passed"] is True


def test_a_node_with_a_dimension_and_no_value_shows_as_everything_else():
    connection = _world()
    _node(connection, D1, ROOT, kind="SUBDIVISION", parent=None)
    _node(connection, D1, OTHER, parent=ROOT, path=[("PRODUCT_BRAND", None, None)])
    _snapshots(connection, D1)
    _fact(connection, D1, OTHER)
    _cover(connection)
    _mart(connection)
    (row,) = _publish(connection)
    assert row["listing_group_path"] == "PRODUCT_BRAND: everything else"


def test_a_single_node_shopping_tree_publishes_its_root_as_a_leaf_with_an_empty_path():
    connection = _world()
    _node(connection, D1, ROOT, parent=None)
    _snapshots(connection, D1)
    _fact(connection, D1, ROOT)
    _cover(connection)
    _mart(connection)
    (row,) = _publish(connection)
    assert (row["listing_group_path"], row["is_root"]) == ("", True)
    assert row["listing_group_type"] == "UNIT_INCLUDED"


def test_an_excluded_unit_is_published_with_its_type():
    connection = _world()
    _tree(connection, D1)
    _node(connection, D1, OTHER, kind="UNIT_EXCLUDED", path=[("PRODUCT_BRAND", "Acme", None),
                                                           ("PRODUCT_TYPE", "socks", "LEVEL1")])
    _snapshots(connection, D1)
    _fact(connection, D1, OTHER, kind="UNIT_EXCLUDED", impressions=0, cost_micros=0)
    _cover(connection)
    _mart(connection)
    (row,) = _publish(connection)
    assert (row["listing_group_type"], row["listing_group_path"]) == (
        "UNIT_EXCLUDED", "PRODUCT_BRAND: Acme > PRODUCT_TYPE LEVEL1: socks")


def test_a_subdivision_row_stays_in_the_mart_and_leaves_the_leaf_sum_alone():
    connection = _world()
    _tree(connection, D1)
    _snapshots(connection, D1)
    _fact(connection, D1, LEAF, cost_micros=1_000_000)
    _fact(connection, D1, BRAND, kind="SUBDIVISION", cost_micros=1_000_000)
    _cover(connection)
    mart = _by_node(_mart(connection))
    assert (mart[BRAND]["node_scope"], mart[LEAF]["node_scope"]) == ("subdivision", "leaf")
    published = _publish(connection)
    assert [r["listing_group_filter_id"] for r in published] == [LEAF]
    assert sum(r["cost"] for r in published) == Decimal("1")
    assert _check(connection, "assert_breakdown_reconciliation")["passed"] is True
    unpublished = _check(connection, "assert_product_group_not_published")
    assert (unpublished["passed"], unpublished["observed"]) == (False, 1)
    assert "subdivision SHOPPING 1 rows, cost 1" in unpublished["detail"]


def test_a_leaf_removed_on_day_two_keeps_its_day_two_measures_with_the_day_one_path():
    connection = _world()
    _tree(connection, D1)
    _node(connection, D2, ROOT, kind="SUBDIVISION", parent=None)
    _node(connection, D2, BRAND, kind="SUBDIVISION", parent=ROOT,
          path=[("PRODUCT_BRAND", "Acme", None)])
    _snapshots(connection, D1, D2)
    removed = harness.rows(connection, "SELECT * FROM int_entities_listing_group_filter "
                                       f"WHERE listing_group_filter_id = {LEAF} ORDER BY ALL")
    assert [(r["snapshot_date"], r["inferred_removed"]) for r in removed] == [
        (D1, False), (D2, True)]
    _fact(connection, D2, LEAF, cost_micros=2_000_000)
    _cover(connection)
    _mart(connection)
    (row,) = _publish(connection)
    assert (row["date"], row["cost"]) == (D2, Decimal("2"))
    assert row["listing_group_path"] == "PRODUCT_BRAND: Acme > PRODUCT_TYPE LEVEL1: shoes"
    # The path is the one of day one's snapshot, so on day two it is carried.
    assert row["listing_group_provenance"] == "carried"


def test_a_name_and_path_of_the_day_s_own_snapshot_are_observed_and_an_earlier_one_carried():
    connection = _world()
    _tree(connection, D1)
    _snapshots(connection, D1)
    connection.execute("INSERT INTO v_int_entities_asset_group VALUES "
                       "(1, 10, 20, ?, 'Shoes group', DATE '2026-08-10', 'observed')", [D1])
    _fact(connection, D1, LEAF)
    _fact(connection, D2, LEAF)
    _cover(connection)
    _mart(connection)
    rows = {row["date"]: row for row in _publish(connection)}
    assert (rows[D1]["listing_group_provenance"], rows[D1]["asset_group_provenance"]) == (
        "observed", "observed")
    assert (rows[D2]["listing_group_provenance"], rows[D2]["asset_group_provenance"]) == (
        "carried", "carried")
    assert rows[D2]["listing_group_path"] == rows[D1]["listing_group_path"]


def test_a_leaf_in_no_snapshot_is_published_without_a_path_and_unavailable():
    connection = _world()
    _fact(connection, D1, LEAF)
    _cover(connection)
    _mart(connection)
    (row,) = _publish(connection)
    assert (row["listing_group_filter_id"], row["listing_group_type"], row["listing_source"]) == (
        LEAF, "UNIT_INCLUDED", "SHOPPING")
    assert (row["listing_group_path"], row["is_root"]) == (None, None)
    assert row["listing_group_provenance"] == "unavailable"


def test_a_day_of_subdivisions_only_is_covered_and_publishes_nothing():
    connection = _world()
    _tree(connection, D1)
    _snapshots(connection, D1)
    _fact(connection, D1, ROOT, kind="SUBDIVISION")
    _fact(connection, D1, BRAND, kind="SUBDIVISION")
    _cover(connection)
    (count,) = connection.execute(
        "SELECT row_count FROM breakdown_coverage WHERE table_name = 'breakdown_product_group' "
        "AND date = ?", [D1]).fetchone()
    assert count == 2
    assert len(_mart(connection)) == 2
    assert _publish(connection) == []
    assert _check(connection, "assert_breakdown_reconciliation")["passed"] is True
    assert _check(connection, "assert_breakdown_coverage")["passed"] is True


def test_a_row_without_a_type_is_unknown_and_neither_published_nor_bounded():
    connection = _world()
    connection.execute("INSERT INTO mart_performance_campaign VALUES "
                       "(DATE '2026-08-20', 1, 10, 'NETWORK', 'SEARCH', 1.0)")
    _fact(connection, D1, OTHER, kind="UNSPECIFIED", cost_micros=5_000_000)
    _cover(connection)
    (row,) = _mart(connection)
    assert row["node_scope"] == "unknown"
    assert _publish(connection) == []
    assert _check(connection, "assert_breakdown_cost_bound")["passed"] is True
    unpublished = _check(connection, "assert_product_group_not_published")
    assert "unknown SHOPPING 1 rows, cost 5" in unpublished["detail"]


def test_an_unpublished_row_without_a_cost_is_unavailable_and_cost_names_its_currency():
    connection = _world()
    _fact(connection, D1, LEAF, source="WEBPAGE", cost_micros=None)
    _fact(connection, D1, OTHER, source="RETAIL", cost_micros=2_000_000)
    _cover(connection)
    _mart(connection)
    detail = _check(connection, "assert_product_group_not_published")["detail"]
    assert "leaf WEBPAGE 1 rows, cost unavailable" in detail
    # BigQuery writes a NUMERIC 2 as 2; the local engine keeps its scale.
    assert re.search(r"leaf RETAIL 1 rows, cost 2(\.0+)? EUR", detail), detail


def test_leaves_of_the_webpage_and_retail_sources_stay_in_the_mart_and_are_counted():
    connection = _world()
    _fact(connection, D1, LEAF, source="WEBPAGE", cost_micros=1_000_000)
    _fact(connection, D1, OTHER, source="RETAIL", cost_micros=2_000_000)
    _cover(connection)
    mart = _by_node(_mart(connection))
    assert (mart[LEAF]["listing_source"], mart[OTHER]["listing_source"]) == ("WEBPAGE", "RETAIL")
    assert _publish(connection) == []
    detail = _check(connection, "assert_product_group_not_published")["detail"]
    assert "leaf RETAIL 1 rows, cost 2" in detail and "leaf WEBPAGE 1 rows, cost 1" in detail
    assert _check(connection, "assert_breakdown_reconciliation")["passed"] is True


def test_the_cost_bound_takes_the_shopping_leaves_of_an_asset_group_only():
    connection = _world()
    connection.execute("INSERT INTO mart_performance_campaign VALUES "
                       "(DATE '2026-08-20', 1, 10, 'NETWORK', 'SEARCH', 2.0)")
    _fact(connection, D1, LEAF, cost_micros=1_500_000)
    _fact(connection, D1, OTHER, source="WEBPAGE", cost_micros=1_500_000)
    _cover(connection)
    _mart(connection)
    assert _check(connection, "assert_breakdown_cost_bound")["passed"] is True
    _fact(connection, D1, ROOT, cost_micros=1_000_000)
    _cover(connection)
    _mart(connection)
    result = _check(connection, "assert_breakdown_cost_bound")
    assert (result["passed"], result["observed"]) == (False, 1)
    assert "product_groups 1" in result["detail"]


def test_a_day_before_the_first_snapshot_assumes_the_current_path_and_an_earlier_rebuild_does_not():
    connection = _world()
    _tree(connection, D3)
    _snapshots(connection, D3)
    _fact(connection, D1, LEAF)
    _cover(connection)
    (row,) = _mart(connection)
    assert row["listing_group_path"] == "PRODUCT_BRAND: Acme > PRODUCT_TYPE LEVEL1: shoes"
    assert row["listing_group_provenance"] == "assumed-current"
    (earlier,) = _mart(connection, as_of=D2)
    assert (earlier["listing_group_path"], earlier["listing_group_provenance"]) == (
        None, "unavailable")


def test_the_campaign_and_the_node_keep_their_own_provenance():
    connection = _world()
    _tree(connection, D3)
    _snapshots(connection, D3)
    _fact(connection, D1, LEAF)
    _cover(connection)
    _mart(connection)
    (row,) = _publish(connection)
    # The campaign's name comes from its snapshot of 2026-08-10, before the
    # day: carried. The node is first seen after the day: assumed-current.
    assert (row["attribute_provenance"], row["listing_group_provenance"]) == (
        "carried", "assumed-current")


def test_an_account_without_a_feed_leaves_the_tables_empty_and_the_checks_pass():
    connection = _world()
    _cover(connection)
    (count,) = connection.execute(
        "SELECT SUM(row_count) FROM breakdown_coverage "
        "WHERE table_name = 'breakdown_product_group'").fetchone()
    assert count == 0
    assert _mart(connection) == []
    assert _publish(connection) == []
    for name in ("assert_breakdown_reconciliation", "assert_breakdown_coverage",
                 "assert_breakdown_cost_bound", "assert_product_group_not_published"):
        assert _check(connection, name)["passed"] is True, name


def test_a_mart_row_classified_as_a_leaf_against_its_raw_type_fails_the_reconciliation():
    connection = _world()
    _fact(connection, D1, BRAND, kind="SUBDIVISION")
    _cover(connection)
    _mart(connection)
    connection.execute("UPDATE mart_product_group SET node_scope = 'leaf'")
    result = _check(connection, "assert_breakdown_reconciliation")
    assert result["passed"] is False


def test_the_unpublished_rows_are_counted_per_account():
    """Two accounts with the same unpublished row: each is named with its own
    count and cost, never one sum of both."""
    connection = _world()
    _fact(connection, D1, OTHER, source="RETAIL", cost_micros=2_000_000)
    _cover(connection)
    _mart(connection)
    connection.execute("INSERT INTO mart_product_group"
                       " SELECT * REPLACE (2 AS account_id) FROM mart_product_group")
    detail = _check(connection, "assert_product_group_not_published")["detail"]
    assert re.search(r"account 1 leaf RETAIL 1 rows, cost 2(\.0+)? EUR", detail), detail
    assert re.search(r"account 2 leaf RETAIL 1 rows, cost 2(\.0+)? EUR", detail), detail
    assert "2 rows" not in detail, detail
