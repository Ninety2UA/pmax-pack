"""The placements report from raw to the published table, run in DuckDB.

The world: one account with placements on a few days, a second account whose
coverage counts zero, campaign snapshots before, inside and after the run day.
The production SQL of the mart, the reconciliation and the publish insert runs
as rendered. Every id, name, date and figure here is invented.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any

import duckdb
import pytest
from fakes import FakeReport
from google.cloud.bigquery import SchemaField
from sql import harness
from sql.breakdown_world import ensure_breakdown_tables

from pmax_pack import extract, schema
from pmax_pack.extract import CONTRACTS, contract_rows
from pmax_pack.runner import load_manifest, render

AS_OF = date(2026, 8, 25)
WINDOW_START = date(2026, 8, 1)
D1, D2 = date(2026, 8, 20), date(2026, 8, 21)
KEY = ("date", "account_id", "campaign_id", "ad_network_type", "placement_type",
       "placement", "display_name", "target_url")
MANIFEST = load_manifest(harness.MANIFEST_PATH)


def _inputs(as_of: date = AS_OF, reporting_window_days: int = 90):
    return harness.render_inputs(as_of=as_of, window_start=WINDOW_START,
                                 reporting_window_days=reporting_window_days,
                                 run_id="build-run")


def _world() -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect()
    connection.execute("SET TimeZone = 'UTC'")
    for name in ("breakdown_placement", "breakdown_coverage", "volume_campaign", "conv_campaign"):
        harness.create_table_from_fields(connection, name, schema.RAW_TABLES[name].fields)
    connection.execute("""
        CREATE TABLE v_int_entities_campaign (
          account_id BIGINT, campaign_id BIGINT, snapshot_date DATE, campaign_name VARCHAR,
          status VARCHAR, primary_status VARCHAR, primary_status_reasons VARCHAR[],
          first_seen_date DATE, attribute_provenance VARCHAR)""")
    connection.execute("""
        CREATE TABLE v_int_entities_customer (
          account_id BIGINT, snapshot_date DATE, currency_code VARCHAR, time_zone VARCHAR)""")
    connection.execute("""
        CREATE TABLE v_int_entities_conversion_action (
          account_id BIGINT, conversion_action_id BIGINT, inferred_removed BOOLEAN,
          snapshot_date DATE, click_through_lookback_window_days BIGINT,
          view_through_lookback_window_days BIGINT, include_in_conversions_metric BOOLEAN,
          conversion_action_type VARCHAR)""")
    # Campaign 10: renamed on D2. Campaign 11: first snapshot after D1. A
    # snapshot after the run day exists for campaign 10 and must not be read.
    for campaign, day, name, first_seen in (
        (10, date(2026, 8, 10), "Ten old", date(2026, 8, 10)),
        (10, D2, "Ten new", date(2026, 8, 10)),
        (10, date(2026, 8, 30), "Ten future", date(2026, 8, 10)),
        (11, D2, "Eleven", D2),
    ):
        connection.execute(
            "INSERT INTO v_int_entities_campaign VALUES (1, ?, ?, ?, 'ENABLED', NULL, NULL, ?, 'observed')",
            [campaign, day, name, first_seen])
    return connection


def _raw(connection, day, campaign, placement, impressions, run_id="r1", account=1,
         placement_type="WEBSITE"):
    connection.execute(
        "INSERT INTO breakdown_placement (run_id, loaded_at, account_id, campaign_id, date, "
        "ad_network_type, placement_type, placement, display_name, target_url, impressions) "
        "VALUES (?, TIMESTAMP '2026-08-25 03:00:00', ?, ?, ?, 'CONTENT', ?, ?, ?, NULL, ?)",
        [run_id, account, campaign, day, placement_type, placement,
         None if placement is None else f"name of {placement}", impressions])


def _cover(connection, run_id="r1", accounts=(1, 2)):
    """One coverage row per account and day of the window, counting raw rows."""
    connection.execute("DELETE FROM breakdown_coverage")
    day = WINDOW_START
    while day <= AS_OF:
        for account in accounts:
            (count,) = connection.execute(
                "SELECT COUNT(*) FROM breakdown_placement WHERE account_id = ? AND date = ? "
                "AND run_id = ?", [account, day, run_id]).fetchone()
            connection.execute(
                "INSERT INTO breakdown_coverage (run_id, table_name, account_id, date, row_count) "
                "VALUES (?, 'breakdown_placement', ?, ?, ?)", [run_id, account, day, count])
        day += timedelta(days=1)


def _materialize(connection, step: str, target: str, as_of: date = AS_OF) -> list[dict[str, Any]]:
    config, ctx = _inputs(as_of)
    query = harness.insert_query(MANIFEST, config, ctx, step, target)
    connection.execute(f'DROP TABLE IF EXISTS "{target}"')
    connection.execute(f'CREATE TABLE "{target}" AS '
                       + harness.duckdb_sql(query, {"as_of": as_of, "run_id": ctx.run_id}))
    return harness.rows(connection, f'SELECT * FROM "{target}"')


def _check(connection, name: str) -> dict[str, Any]:
    config, ctx = _inputs()
    ensure_breakdown_tables(connection, MANIFEST, config, ctx)
    return harness.run(connection, render(harness.step(MANIFEST, name), config, ctx),
                       {"as_of": AS_OF})[0]


def _mart(connection, as_of: date = AS_OF) -> list[dict[str, Any]]:
    return _materialize(connection, "build_mart_placement", "mart_placement", as_of)


def test_each_returned_key_gives_one_mart_row_and_publish_keeps_the_published_days():
    connection = _world()
    for day in (D1, D2, AS_OF):
        for campaign, placement in ((10, "a.example"), (10, "b.example"), (11, "c.example")):
            _raw(connection, day, campaign, placement, 5)
    _cover(connection)
    mart = _mart(connection)
    assert len(mart) == 9
    assert len({tuple(row[k] for k in KEY) for row in mart}) == 9
    assert _check(connection, "assert_breakdown_reconciliation")["passed"] is True
    published = _materialize(connection, "publish_reporting", "placements")
    assert sorted({row["date"] for row in published}) == [D1, D2]
    assert {(row["as_of"], row["run_id"]) for row in published} == {(AS_OF, "build-run")}


def test_two_raw_rows_with_one_key_add_up_and_reconcile():
    connection = _world()
    _raw(connection, D1, 10, "a.example", 3)
    _raw(connection, D1, 10, "a.example", 4)
    _cover(connection)
    (row,) = _mart(connection)
    assert row["impressions"] == 7
    assert _check(connection, "assert_breakdown_reconciliation")["passed"] is True


def test_a_day_loaded_again_without_a_placement_has_no_row_for_it():
    connection = _world()
    _raw(connection, D1, 10, "a.example", 3, run_id="r1")
    _raw(connection, D1, 10, "b.example", 3, run_id="r1")
    _raw(connection, D1, 10, "a.example", 6, run_id="r2")
    _cover(connection, run_id="r2")
    mart = _mart(connection)
    assert [(row["placement"], row["impressions"]) for row in mart] == [("a.example", 6)]
    assert _check(connection, "assert_breakdown_reconciliation")["passed"] is True


def test_an_unset_placement_keeps_its_impressions_under_an_empty_key():
    connection = _world()
    _raw(connection, D1, 10, None, 5)
    _cover(connection)
    (row,) = _mart(connection)
    assert (row["placement"], row["display_name"], row["impressions"]) == (None, None, 5)
    assert _check(connection, "assert_breakdown_reconciliation")["passed"] is True


@pytest.mark.parametrize(("fault", "kind"), [
    ("UPDATE mart_placement SET impressions = impressions + 1 WHERE placement = 'a.example'",
     "impressions differs"),
    ("DELETE FROM mart_placement WHERE placement = 'a.example'", "a row on one side only"),
    ("INSERT INTO mart_placement (date, account_id, campaign_id, placement, impressions) "
     "VALUES (DATE '2026-08-21', 1, 10, 'z.example', 1)", "a row on one side only"),
])
def test_a_changed_removed_or_added_mart_row_fails_the_reconciliation(fault, kind):
    connection = _world()
    _raw(connection, D1, 10, "a.example", 5)
    _raw(connection, D1, 10, "b.example", 2)
    _cover(connection)
    _mart(connection)
    connection.execute(fault)
    result = _check(connection, "assert_breakdown_reconciliation")
    assert result["passed"] is False and kind in result["detail"]


def test_a_duplicate_mart_key_fails_the_unique_key_check():
    from sql.test_data_model_fixture import ASSERTION_GRAINS

    connection = _world()
    _raw(connection, D1, 10, "a.example", 5)
    _cover(connection)
    _mart(connection)
    for table, columns in ASSERTION_GRAINS.items():
        if table != "mart_placement":
            connection.execute(f"CREATE TABLE {table} ("
                               + ", ".join(f"{name} {kind}" for name, kind in columns) + ")")
    assert _check(connection, "assert_unique_keys")["passed"] is True
    connection.execute("INSERT INTO mart_placement SELECT * FROM mart_placement")
    result = _check(connection, "assert_unique_keys")
    assert (result["passed"], result["observed"]) == (False, 1)


def test_three_placements_of_one_campaign_and_day_carry_its_one_name():
    connection = _world()
    for placement in ("a.example", "b.example", "c.example"):
        _raw(connection, D2, 10, placement, 1)
    _cover(connection)
    _mart(connection)
    published = _materialize(connection, "publish_reporting", "placements")
    assert len(published) == 3
    assert {row["campaign_name"] for row in published} == {"Ten new"}


def test_a_campaign_before_its_first_snapshot_takes_the_next_one_and_says_so():
    connection = _world()
    _raw(connection, D1, 11, "a.example", 1)
    _cover(connection)
    (row,) = _mart(connection)
    assert (row["campaign_name"], row["attribute_provenance"]) == ("Eleven", "assumed-current")


def test_a_rebuild_as_of_an_earlier_day_reads_no_later_snapshot():
    connection = _world()
    _raw(connection, D1, 10, "a.example", 1)
    _cover(connection)
    (row,) = _mart(connection, as_of=D1)
    assert row["campaign_name"] == "Ten old"
    # On the run day itself the newest snapshot at or before the day wins,
    # never the one after the run day.
    _raw(connection, D2, 10, "a.example", 1)
    _cover(connection)
    names = {r["date"]: r["campaign_name"] for r in _mart(connection)}
    assert names == {D1: "Ten old", D2: "Ten new"}


def test_on_a_normal_night_the_placement_name_is_the_campaign_truth_name():
    connection = _world()
    for day in (D1, D2):
        for campaign in (10, 11):
            _raw(connection, day, campaign, "a.example", 1)
            connection.execute(
                "INSERT INTO volume_campaign (run_id, loaded_at, account_id, campaign_id, date, "
                "ad_network_type, impressions) VALUES ('r1', TIMESTAMP '2026-08-25 03:00:00', "
                "1, ?, ?, 'CONTENT', 1)", [campaign, day])
    _cover(connection)
    placements = {(r["date"], r["campaign_id"]): r["campaign_name"] for r in _mart(connection)}
    truth = {(r["date"], r["campaign_id"]): r["campaign_name"] for r in _materialize(
        connection, "build_int_performance_campaign", "int_performance_campaign")}
    assert placements == truth


def test_an_account_without_placements_publishes_nothing_and_its_coverage_counts_zero():
    connection = _world()
    _raw(connection, D1, 10, "a.example", 1, account=1)
    _cover(connection)
    assert not [r for r in _mart(connection) if r["account_id"] == 2]
    (zero,) = connection.execute(
        "SELECT COUNT(*) FROM breakdown_coverage WHERE account_id = 2 AND row_count = 0"
    ).fetchone()
    assert zero == (AS_OF - WINDOW_START).days + 1
    assert _check(connection, "assert_breakdown_reconciliation")["passed"] is True


def test_the_run_report_says_when_the_source_returned_no_rows(monkeypatch):
    from types import SimpleNamespace

    from pmax_pack import cli
    from pmax_pack.config import Datasets

    def query_rows(client, sql, params, **kwargs):
        if "breakdown_coverage" in sql:
            return [{"table_name": "breakdown_placement", "built": 50, "built_rows": 0,
                     "published": 50, "published_rows": 0}]
        return [{"table_name": t, "row_count": 0, "fresh_through": None}
                for t in ("mart_placement",)]

    monkeypatch.setattr(cli, "_query_rows", query_rows)
    rows = [{"table_name": "mart_placement", "row_count": 0},
            {"table_name": "pmax_reporting.placements", "row_count": 0}]
    config = SimpleNamespace(deployment=SimpleNamespace(project="p"), datasets=Datasets(),
                             reporting_window_days=90)
    ctx = SimpleNamespace(window_start=WINDOW_START, as_of=AS_OF, run_id="r")
    cli._explain_empty_breakdowns(object(), config, ctx, rows)
    assert {row["expectation_note"] for row in rows} == {"the source returned no rows"}


def test_a_placement_type_google_left_unspecified_keeps_that_name():
    answer = [{"account_id": 1, "campaign_id": 10, "advertising_channel_type": "PERFORMANCE_MAX",
               "date": "2026-08-20", "ad_network_type": "CONTENT",
               "placement_resource_name": "r", "placement_type": "UNSPECIFIED",
               "placement": None, "display_name": None, "target_url": None, "impressions": 2}]

    (row,) = contract_rows(FakeReport(answer), "breakdown_placement", CONTRACTS["breakdown_placement"],
                           account="1", run_id="r", loaded_at=datetime(2026, 8, 25), query_hash="h")
    assert row["breakdown_placement"]["placement_type"] == "UNSPECIFIED"
    assert row["breakdown_placement"]["placement"] is None
    assert "advertising_channel_type" not in row["breakdown_placement"]
