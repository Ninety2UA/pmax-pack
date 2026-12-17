"""The campaign label of the five breakdown reports, built by their marts.

One campaign history serves all five: a campaign observed before the day and
not on it (carried), one observed on the day (observed), one removed before
the day (inferred-removed), one without any snapshot (unavailable) and one
first seen after the day (assumed-current). Each mart is built by its
production SQL in DuckDB. Every id, name and date here is invented.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any

import duckdb
import pytest
from sqlglot import exp, parse
from sql import harness

from pmax_pack import schema
from pmax_pack.runner import load_manifest, render

AS_OF = date(2026, 8, 25)
WINDOW_START = date(2026, 8, 1)
DAY = date(2026, 8, 20)
MANIFEST = load_manifest(harness.MANIFEST_PATH)
MARTS = {"breakdown_placement": "mart_placement", "breakdown_search_term": "mart_search_term",
         "breakdown_country": "mart_country", "breakdown_product": "mart_product",
         "breakdown_product_group": "mart_product_group"}
# campaign id: (snapshots as (day, provenance), the label of DAY)
HISTORY = {
    10: ([(date(2026, 8, 10), "observed")], "carried"),
    11: ([(date(2026, 8, 10), "observed"), (DAY, "observed")], "observed"),
    12: ([(date(2026, 8, 10), "observed"), (date(2026, 8, 15), "inferred-removed")], "inferred-removed"),
    13: ([], "unavailable"),
    14: ([(date(2026, 8, 22), "observed")], "assumed-current"),
}
_DEFAULTS = {"STRING": "x", "INT64": 1, "INTEGER": 1, "FLOAT64": 1.0, "FLOAT": 1.0, "NUMERIC": 1,
             "BOOL": False, "BOOLEAN": False, "DATE": DAY,
             "TIMESTAMP": datetime(2026, 8, 25, 3)}


def _inputs(as_of: date = AS_OF):
    return harness.render_inputs(as_of=as_of, window_start=WINDOW_START, run_id="build-run")


def _execute(connection, name: str) -> None:
    config, ctx = _inputs()
    for statement in parse(render(harness.step(MANIFEST, name), config, ctx), read="bigquery"):
        if isinstance(statement, exp.Create):
            statement.set("properties", None)
        connection.execute(harness.duckdb_sql(statement.sql(dialect="bigquery")))


def _insert(connection, table: str, values: dict[str, Any]) -> None:
    """One row: the values given, a stand-in for every other required column."""
    row = dict(values)
    for field in schema.RAW_TABLES[table].fields:
        if field.name not in row and field.mode == "REQUIRED" and field.field_type in _DEFAULTS:
            row[field.name] = _DEFAULTS[field.field_type]
    connection.execute(f"INSERT INTO {table} ({', '.join(row)}) VALUES ({', '.join('?' for _ in row)})",
                       list(row.values()))


def _world() -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect()
    connection.execute("SET TimeZone = 'UTC'")
    for name in (*MARTS, "breakdown_coverage", "entities_geo_target_country",
                 "entities_listing_group_filter"):
        harness.create_table_from_fields(connection, name, schema.RAW_TABLES[name].fields)
    connection.execute("""
        CREATE TABLE v_int_entities_campaign (
          account_id BIGINT, campaign_id BIGINT, snapshot_date DATE, campaign_name VARCHAR,
          status VARCHAR, primary_status VARCHAR, primary_status_reasons VARCHAR[],
          first_seen_date DATE, attribute_provenance VARCHAR)""")
    for campaign, (snapshots, _label) in HISTORY.items():
        first = min((day for day, _ in snapshots), default=None)
        for day, provenance in snapshots:
            connection.execute(
                "INSERT INTO v_int_entities_campaign VALUES (1, ?, ?, ?, ?, NULL, NULL, ?, ?)",
                [campaign, day, None if provenance == "inferred-removed" else f"Campaign {campaign}",
                 "REMOVED" if provenance == "inferred-removed" else "ENABLED", first, provenance])
    connection.execute("""
        CREATE TABLE v_int_entities_customer (
          account_id BIGINT, snapshot_date DATE, currency_code VARCHAR, time_zone VARCHAR)""")
    connection.execute("INSERT INTO v_int_entities_customer VALUES (1, DATE '2026-08-10', 'EUR', 'UTC')")
    connection.execute("""
        CREATE TABLE v_int_entities_asset_group (
          account_id BIGINT, campaign_id BIGINT, asset_group_id BIGINT, snapshot_date DATE,
          asset_group_name VARCHAR, first_seen_date DATE, attribute_provenance VARCHAR)""")
    connection.execute(
        "CREATE TABLE int_complete_snapshot_days (account_id BIGINT, snapshot_date DATE, "
        "source_run_id VARCHAR, built_by_run_id VARCHAR)")
    _execute(connection, "int_entities_listing_group_filter")
    _execute(connection, "v_int_entities_listing_group_filter")
    for raw in MARTS:
        for campaign in HISTORY:
            _insert(connection, raw, {
                "run_id": "r1", "loaded_at": datetime(2026, 8, 25, 3), "account_id": 1,
                "campaign_id": campaign, "date": DAY, "ad_network_type": "SEARCH",
                **({"asset_group_id": 20, "listing_group_filter_id": 7,
                    "listing_group_type": "UNIT_INCLUDED", "listing_source": "SHOPPING"}
                   if raw == "breakdown_product_group" else {})})
        day = WINDOW_START
        while day <= AS_OF:
            connection.execute(
                "INSERT INTO breakdown_coverage (run_id, table_name, account_id, date, row_count) "
                "VALUES ('r1', ?, 1, ?, ?)", [raw, day, len(HISTORY) if day == DAY else 0])
            day += timedelta(days=1)
    return connection


def _mart(connection, mart: str) -> list[dict[str, Any]]:
    config, ctx = _inputs()
    query = harness.insert_query(MANIFEST, config, ctx, f"build_{mart}", mart)
    connection.execute(f'DROP TABLE IF EXISTS "{mart}"')
    connection.execute(f'CREATE TABLE "{mart}" AS '
                       + harness.duckdb_sql(query, {"as_of": AS_OF, "run_id": ctx.run_id}))
    return harness.rows(connection, f'SELECT * FROM "{mart}"')


@pytest.mark.parametrize("raw, mart", MARTS.items(), ids=list(MARTS.values()))
def test_each_breakdown_report_labels_the_campaign_as_of_its_day(raw, mart):
    """A name of an earlier snapshot is carried, a name of the day observed;
    a removal, a missing snapshot and a later snapshot keep their labels."""
    rows = _mart(_world(), mart)
    labels = {row["campaign_id"]: row["attribute_provenance"] for row in rows}
    assert labels == {campaign: label for campaign, (_snapshots, label) in HISTORY.items()}
    names = {row["campaign_id"]: row["campaign_name"] for row in rows}
    assert names == {10: "Campaign 10", 11: "Campaign 11", 12: None, 13: None, 14: "Campaign 14"}
