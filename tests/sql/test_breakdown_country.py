"""The countries report from raw to the published table, run in DuckDB.

Two accounts with user countries on a few days, each with its own country
list, campaign and customer snapshots, and the campaign performance mart the
SOFT cost bound reads. The production SQL runs as rendered. Every id, name and
figure here is invented.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any

import duckdb
import pytest
from fakes import FakeReport
from sql import harness
from sql.breakdown_world import ensure_breakdown_tables

from pmax_pack import schema
from pmax_pack.extract import CONTRACTS, contract_rows
from pmax_pack.runner import load_manifest, render

AS_OF = date(2026, 8, 25)
WINDOW_START = date(2026, 8, 1)
D1 = date(2026, 8, 20)
MANIFEST = load_manifest(harness.MANIFEST_PATH)
MEASURES = ("impressions", "clicks", "cost_micros", "conversions", "conversions_value",
            "all_conversions", "all_conversions_value")


def _inputs(as_of: date = AS_OF):
    return harness.render_inputs(as_of=as_of, window_start=WINDOW_START,
                                 reporting_window_days=90, run_id="build-run")


def _world() -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect()
    connection.execute("SET TimeZone = 'UTC'")
    for name in ("breakdown_country", "breakdown_coverage", "entities_geo_target_country"):
        harness.create_table_from_fields(connection, name, schema.RAW_TABLES[name].fields)
    connection.execute("""
        CREATE TABLE v_int_entities_campaign (
          account_id BIGINT, campaign_id BIGINT, snapshot_date DATE, campaign_name VARCHAR,
          status VARCHAR, primary_status VARCHAR, primary_status_reasons VARCHAR[],
          first_seen_date DATE, attribute_provenance VARCHAR)""")
    connection.execute("""
        CREATE TABLE v_int_entities_customer (
          account_id BIGINT, snapshot_date DATE, currency_code VARCHAR, time_zone VARCHAR)""")
    for account, currency in ((1, "EUR"), (2, "CHF")):
        connection.execute(
            "INSERT INTO v_int_entities_campaign VALUES (?, 10, DATE '2026-08-10', 'Ten', "
            "'ENABLED', NULL, NULL, DATE '2026-08-10', 'observed')", [account])
        connection.execute("INSERT INTO v_int_entities_customer VALUES "
                           "(?, DATE '2026-08-10', ?, 'UTC')", [account, currency])
    connection.execute("""
        CREATE TABLE mart_performance_campaign (
          date DATE, account_id BIGINT, campaign_id BIGINT, metric_basis VARCHAR,
          ad_network_type VARCHAR, network_cost DECIMAL(38, 9))""")
    return connection


def _countries(connection, account, day=AS_OF, rows=((2276, "Germany", "DE"),)):
    for criterion, name, code in rows:
        connection.execute(
            "INSERT INTO entities_geo_target_country (run_id, loaded_at, query_hash, account_id, "
            "snapshot_date, country_criterion_id, country_name, country_code, target_type, status) "
            "VALUES ('r1', TIMESTAMP '2026-08-25 03:00:00', 'h', ?, ?, ?, ?, ?, 'Country', 'ENABLED')",
            [account, day, criterion, name, code])


def _raw(connection, day, country, targeted, *, account=1, network="SEARCH", **measures):
    values = {"impressions": 10, "clicks": 2, "cost_micros": 1_500_000, "conversions": 1.0,
              "conversions_value": 5.0, "all_conversions": 1.5, "all_conversions_value": 6.0}
    values.update(measures)
    connection.execute(
        "INSERT INTO breakdown_country (run_id, loaded_at, query_hash, account_id, campaign_id, "
        f"date, ad_network_type, country_criterion_id, location_targeted, {', '.join(MEASURES)}) "
        "VALUES ('r1', TIMESTAMP '2026-08-25 03:00:00', 'h', ?, 10, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [account, day, network, country, targeted, *(values[m] for m in MEASURES)])


def _cover(connection, accounts=(1,)):
    connection.execute("DELETE FROM breakdown_coverage")
    day = WINDOW_START
    while day <= AS_OF:
        for account in accounts:
            (count,) = connection.execute(
                "SELECT COUNT(*) FROM breakdown_country WHERE account_id = ? AND date = ?",
                [account, day]).fetchone()
            connection.execute(
                "INSERT INTO breakdown_coverage (run_id, loaded_at, query_hash, table_name, "
                "account_id, date, row_count) VALUES ('r1', TIMESTAMP '2026-08-25 03:00:00', 'h', "
                "'breakdown_country', ?, ?, ?)", [account, day, count])
        day += timedelta(days=1)


def _mart(connection, as_of: date = AS_OF) -> list[dict[str, Any]]:
    """Build into the production DDL table, so cost keeps its NUMERIC type."""
    config, ctx = _inputs(as_of)
    connection.execute('DROP TABLE IF EXISTS "mart_country"')
    ensure_breakdown_tables(connection, MANIFEST, config, ctx)
    query = harness.insert_query(MANIFEST, config, ctx, "build_mart_country", "mart_country")
    connection.execute('INSERT INTO "mart_country" '
                       + harness.duckdb_sql(query, {"as_of": as_of, "run_id": ctx.run_id}))
    return harness.rows(connection, 'SELECT * FROM "mart_country" ORDER BY ALL')


def _check(connection, name: str) -> dict[str, Any]:
    config, ctx = _inputs()
    ensure_breakdown_tables(connection, MANIFEST, config, ctx)
    return harness.run(connection, render(harness.step(MANIFEST, name), config, ctx),
                       {"as_of": AS_OF})[0]


def _publish(connection) -> list[dict[str, Any]]:
    config, ctx = _inputs()
    query = harness.insert_query(MANIFEST, config, ctx, "publish_reporting", "countries")
    return harness.rows(connection, harness.duckdb_sql(query, {"as_of": AS_OF, "run_id": ctx.run_id})
                        + " ORDER BY ALL")


def test_one_country_targeted_and_not_targeted_on_one_day_gives_two_rows():
    connection = _world()
    _countries(connection, 1)
    _raw(connection, D1, 2276, True)
    _raw(connection, D1, 2276, False, cost_micros=250_000)
    _cover(connection)
    mart = _mart(connection)
    assert [(r["location_targeted"], r["country_code"], r["country_name"]) for r in mart] == [
        (False, "DE", "Germany"), (True, "DE", "Germany")]
    assert _check(connection, "assert_breakdown_reconciliation")["passed"] is True
    assert [r["currency_code"] for r in _publish(connection)] == ["EUR", "EUR"]


def test_an_unset_country_id_or_flag_stays_empty_never_zero_or_false():
    answer = [{"account_id": 1, "campaign_id": 10, "advertising_channel_type": "PERFORMANCE_MAX",
               "date": "2026-08-20", "ad_network_type": "SEARCH", "country_criterion_id": None,
               "location_targeted": None, "impressions": 3, "clicks": 0, "cost_micros": 0,
               "conversions": None, "conversions_value": None, "all_conversions": None,
               "all_conversions_value": None}]

    (row,) = contract_rows(FakeReport(answer), "breakdown_country", CONTRACTS["breakdown_country"],
                           account="1", run_id="r", loaded_at=datetime(2026, 8, 25), query_hash="h")
    stored = row["breakdown_country"]
    assert (stored["country_criterion_id"], stored["location_targeted"]) == (None, None)
    assert (stored["clicks"], stored["cost_micros"], stored["conversions"]) == (0, 0, None)
    connection = _world()
    _countries(connection, 1)
    _raw(connection, D1, None, None)
    _cover(connection)
    (mart,) = _mart(connection)
    assert (mart["country_criterion_id"], mart["location_targeted"], mart["country_name"]) == (
        None, None, None)
    assert _check(connection, "assert_breakdown_reconciliation")["passed"] is True


@pytest.mark.parametrize("change, kind", [
    ("cost = cost + 0.000000001", "cost differs"),
    ("conversions = conversions * 1.005", "conversions differs"),
], ids=["a sub-micro cost", "a conversion half a percent off"])
def test_the_hard_reconciliation_catches_a_mart_value_its_raw_rows_do_not_give(change, kind):
    """Both sides sum the same raw rows: cost compares as the exact NUMERIC
    the mart derives from micros, and conversions within float summation."""
    connection = _world()
    _countries(connection, 1)
    _raw(connection, D1, 2276, True)
    _cover(connection)
    _mart(connection)
    assert _check(connection, "assert_breakdown_reconciliation")["passed"] is True
    connection.execute(f'UPDATE "mart_country" SET {change}')
    result = _check(connection, "assert_breakdown_reconciliation")
    assert result["passed"] is False
    assert kind in result["detail"]


def test_an_id_the_country_list_lacks_keeps_its_id_with_an_empty_code_and_name():
    connection = _world()
    _countries(connection, 1)
    _raw(connection, D1, 9999, True)
    _cover(connection)
    (row,) = _mart(connection)
    assert (row["country_criterion_id"], row["country_code"], row["country_name"]) == (
        9999, None, None)


def test_a_rebuild_of_a_day_without_a_country_snapshot_publishes_ids_with_empty_names():
    connection = _world()
    _countries(connection, 1, day=AS_OF)
    _raw(connection, D1, 2276, True)
    _cover(connection)
    (row,) = _mart(connection, as_of=date(2026, 8, 22))
    assert (row["country_criterion_id"], row["country_code"], row["country_name"]) == (
        2276, None, None)


def test_each_account_joins_its_own_country_list():
    connection = _world()
    _countries(connection, 1, rows=((2276, "Germany", "DE"),))
    _countries(connection, 2, rows=((2276, "Deutschland", "DE"), (2756, "Schweiz", "CH")))
    _raw(connection, D1, 2276, True, account=1)
    _raw(connection, D1, 2276, True, account=2)
    _raw(connection, D1, 2756, False, account=2)
    _cover(connection, accounts=(1, 2))
    names = {(r["account_id"], r["country_criterion_id"]): (r["country_name"], r["currency_code"])
             for r in _mart(connection)}
    assert names == {(1, 2276): ("Germany", "EUR"), (2, 2276): ("Deutschland", "CHF"),
                     (2, 2756): ("Schweiz", "CHF")}


def test_country_cost_above_the_campaign_cost_warns():
    connection = _world()
    connection.execute("INSERT INTO mart_performance_campaign VALUES "
                       "(DATE '2026-08-20', 1, 10, 'NETWORK', 'SEARCH', 1.0)")
    _countries(connection, 1)
    _raw(connection, D1, 2276, True, cost_micros=1_500_000)
    _cover(connection)
    _mart(connection)
    result = _check(connection, "assert_breakdown_cost_bound")
    assert (result["passed"], result["observed"]) == (False, 1)
    assert "countries 1" in result["detail"]
