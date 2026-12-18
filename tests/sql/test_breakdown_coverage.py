"""The breakdown coverage checks and the reader bound to the coverage, run in DuckDB.

Two invented breakdown tables stand in for the report tables. The published
range is three days, so every case fits a few rows. Every id, date and figure
here is invented.
"""
from __future__ import annotations

from datetime import date, timedelta
from types import SimpleNamespace
from typing import Any

import duckdb
import pytest
from google.cloud.bigquery import SchemaField
from sql import harness

from pmax_pack import runner, schema
from pmax_pack.runner import ManifestError, load_manifest, render

AS_OF = date(2026, 8, 25)
DAYS = [AS_OF - timedelta(days=n) for n in (3, 2, 1)]
ACCOUNTS = (1, 2)
NAMES = ("breakdown_alpha", "breakdown_beta")


def _spec(name: str) -> schema.TableSpec:
    return schema._raw_spec(name, [
        SchemaField("account_id", "INT64", "REQUIRED"),
        SchemaField("campaign_id", "INT64", "REQUIRED"),
        SchemaField("date", "DATE", "REQUIRED"),
        SchemaField("clicks", "INT64"),
    ], "date", ["account_id", "campaign_id"], "an invented breakdown table")


@pytest.fixture(autouse=True)
def breakdown_tables(monkeypatch):
    for name in NAMES:
        monkeypatch.setitem(schema.RAW_TABLES, name, _spec(name))
    monkeypatch.setattr(schema, "BREAKDOWN_TABLES", NAMES)


def _manifest_path():
    from pathlib import Path

    return Path(runner.__file__).resolve().parent / "manifest.yaml"


def _world() -> duckdb.DuckDBPyConnection:
    """Both tables covered by run r1 on every account and day, two rows each."""
    connection = duckdb.connect()
    for name in (*NAMES, schema.BREAKDOWN_COVERAGE, "entities_customer"):
        harness.create_table_from_fields(connection, name, schema.RAW_TABLES[name].fields)
    connection.execute("CREATE TABLE int_complete_snapshot_days (account_id BIGINT, "
                       "snapshot_date DATE, source_run_id VARCHAR, built_by_run_id VARCHAR)")
    connection.execute("CREATE TABLE mart_performance_campaign (date DATE, account_id BIGINT)")
    for account in ACCOUNTS:
        connection.execute("INSERT INTO entities_customer (account_id, snapshot_date, run_id) "
                           "VALUES (?, ?, 'r1')", [account, AS_OF])
        connection.execute("INSERT INTO int_complete_snapshot_days VALUES (?, ?, 'r1', 'b')",
                           [account, AS_OF])
        for day in DAYS:
            for name in NAMES:
                _raw(connection, name, account, day, "r1", rows=2)
                _cover(connection, name, account, day, "r1", 2)
    return connection


def _raw(connection, name, account, day, run_id, rows=1, campaign=10):
    for n in range(rows):
        connection.execute(
            f'INSERT INTO "{name}" (account_id, campaign_id, date, clicks, run_id) '
            "VALUES (?, ?, ?, 1, ?)", [account, campaign + n, day, run_id])


def _cover(connection, name, account, day, run_id, count):
    connection.execute(
        "INSERT INTO breakdown_coverage (table_name, account_id, date, row_count, run_id) "
        "VALUES (?, ?, ?, ?, ?)", [name, account, day, count, run_id])


def _check(connection, name: str) -> dict[str, Any]:
    config, ctx = harness.render_inputs(as_of=AS_OF, reporting_window_days=3)
    step = harness.step(load_manifest(_manifest_path()), name)
    return harness.run(connection, render(step, config, ctx), {"as_of": AS_OF})[0]


def test_the_coverage_check_passes_on_a_whole_load():
    result = _check(_world(), "assert_breakdown_coverage")
    assert result["passed"] is True and result["observed"] == 0


@pytest.mark.parametrize(("fault", "kind"), [
    ("DELETE FROM breakdown_coverage WHERE table_name = 'breakdown_beta' "
     "AND account_id = 1 AND date = DATE '2026-08-23'", "covered for some tables only"),
    ("UPDATE breakdown_coverage SET row_count = 3 WHERE table_name = 'breakdown_alpha' "
     "AND account_id = 2 AND date = DATE '2026-08-24'", "raw count differs"),
    ("UPDATE breakdown_alpha SET run_id = 'r0' WHERE account_id = 1 "
     "AND date = DATE '2026-08-22' AND campaign_id = 10", "raw rows without their coverage run"),
    ("INSERT INTO breakdown_alpha (account_id, campaign_id, date, run_id) "
     "VALUES (3, 1, DATE '2026-08-22', 'r1')", "raw rows without their coverage run"),
    ("INSERT INTO breakdown_coverage (table_name, account_id, date, row_count, run_id) "
     "VALUES ('breakdown_alpha', 1, DATE '2026-08-22', 2, 'r1')", "second coverage row"),
    ("INSERT INTO breakdown_coverage (table_name, account_id, date, row_count, run_id) "
     "VALUES ('breakdown_retired', 1, DATE '2026-08-22', 0, 'r1')",
     "coverage of a table that is not published"),
])
def test_the_coverage_check_fails_on_each_broken_load(fault, kind):
    connection = _world()
    connection.execute(fault)
    result = _check(connection, "assert_breakdown_coverage")
    assert result["passed"] is False
    assert kind in result["detail"]


def test_two_runs_for_one_account_and_day_fail_the_coverage_check():
    connection = _world()
    connection.execute("DELETE FROM breakdown_alpha WHERE account_id = 1 AND date = ?", [DAYS[0]])
    connection.execute("UPDATE breakdown_coverage SET run_id = 'r2' WHERE table_name = "
                       "'breakdown_alpha' AND account_id = 1 AND date = ?", [DAYS[0]])
    _raw(connection, "breakdown_alpha", 1, DAYS[0], "r2", rows=2)
    result = _check(connection, "assert_breakdown_coverage")
    assert result["passed"] is False and "two coverage runs" in result["detail"]


def test_a_day_without_any_coverage_passes_and_the_soft_check_counts_it():
    connection = _world()
    for table in (*NAMES, "breakdown_coverage"):
        connection.execute(f"DELETE FROM {table} WHERE account_id = 2 AND date = ?", [DAYS[2]])
    assert _check(connection, "assert_breakdown_coverage")["passed"] is True
    soft = _check(connection, "assert_breakdown_not_loaded")
    assert soft["passed"] is False and soft["observed"] == 2
    assert "breakdown_alpha 1" in soft["detail"] and "breakdown_beta 1" in soft["detail"]
    sql = f"SELECT * FROM {_load_reader()('breakdown_alpha', 'published')}"
    rows = harness.run(connection, sql, {"as_of": AS_OF})
    assert not [r for r in rows if r["account_id"] == 2 and r["date"] == DAYS[2]]


def test_an_account_with_campaign_performance_and_nothing_else_counts_its_days():
    """A rebuild as of a day without a customer snapshot and without any
    coverage in the range still knows the accounts from campaign performance."""
    connection = _world()
    connection.execute("DELETE FROM entities_customer")
    connection.execute("DELETE FROM breakdown_coverage")
    connection.execute("INSERT INTO mart_performance_campaign VALUES (?, 1)", [DAYS[0]])
    soft = _check(connection, "assert_breakdown_not_loaded")
    assert soft["passed"] is False
    assert soft["observed"] == len(NAMES) * len(DAYS)


def test_the_soft_check_passes_when_every_day_is_covered():
    result = _check(_world(), "assert_breakdown_not_loaded")
    assert result["passed"] is True and result["observed"] == 0


def test_an_account_whose_coverage_is_of_another_run_than_its_snapshot_day_warns():
    connection = _world()
    assert _check(connection, "assert_breakdown_load_run")["passed"] is True
    connection.execute("UPDATE int_complete_snapshot_days SET source_run_id = 'r0' "
                       "WHERE account_id = 2")
    result = _check(connection, "assert_breakdown_load_run")
    assert result["passed"] is False and result["detail"].endswith("accounts: 2")


def test_a_newest_snapshot_day_before_the_window_still_judges_the_coverage_run():
    """The newest complete day is found through as_of with no lower bound: a
    marker older than the window, from another run, still warns."""
    connection = _world()
    connection.execute("DELETE FROM int_complete_snapshot_days WHERE account_id = 2")
    connection.execute(
        "INSERT INTO int_complete_snapshot_days (account_id, snapshot_date, source_run_id) "
        "VALUES (2, ?, 'r0')", [AS_OF - timedelta(days=400)])
    result = _check(connection, "assert_breakdown_load_run")
    assert result["passed"] is False and result["detail"].endswith("accounts: 2")


def test_an_account_with_coverage_and_no_complete_snapshot_day_warns_as_unverified():
    connection = _world()
    connection.execute("DELETE FROM int_complete_snapshot_days WHERE account_id = 2")
    result = _check(connection, "assert_breakdown_load_run")
    assert result["passed"] is False and result["observed"] == 1
    assert result["detail"].endswith(
        "accounts without a complete snapshot day through as_of: 2")


def test_coverage_and_reconciliation_are_hard_and_the_other_breakdown_checks_soft():
    manifest = load_manifest(_manifest_path())
    severity = {s.name: s.severity for s in manifest.steps if s.name.startswith("assert_breakdown")}
    assert severity == {"assert_breakdown_coverage": "HARD",
                        "assert_breakdown_reconciliation": "HARD",
                        "assert_breakdown_not_loaded": "SOFT",
                        "assert_breakdown_load_run": "SOFT",
                        "assert_breakdown_cost_bound": "SOFT"}


def _load_reader():
    return runner._raw_latest_load_reader("fixture-project", "pmax_raw", 90, 3)


def test_raw_latest_load_keeps_both_rows_of_one_key_and_only_the_covered_run():
    connection = _world()
    _raw(connection, "breakdown_alpha", 1, DAYS[0], "r1", rows=1)
    connection.execute("UPDATE breakdown_coverage SET row_count = 3 WHERE table_name = "
                       "'breakdown_alpha' AND account_id = 1 AND date = ?", [DAYS[0]])
    sql = f"SELECT * FROM {_load_reader()('breakdown_alpha', 'published')}"
    rows = harness.run(connection, sql, {"as_of": AS_OF})
    first = [r for r in rows if r["account_id"] == 1 and r["date"] == DAYS[0]]
    assert sorted(r["campaign_id"] for r in first) == [10, 10, 11]
    assert {r["source_run_id"] for r in rows} == {"r1"}
    # A second run lands every day again and its coverage replaces the first.
    connection.execute("DELETE FROM breakdown_coverage")
    for account in ACCOUNTS:
        for day in DAYS:
            for name in NAMES:
                _raw(connection, name, account, day, "r2", rows=1, campaign=50)
                _cover(connection, name, account, day, "r2", 1)
    rows = harness.run(connection, sql, {"as_of": AS_OF})
    assert len(rows) == len(ACCOUNTS) * len(DAYS)
    assert {r["source_run_id"] for r in rows} == {"r2"}
    assert {r["campaign_id"] for r in rows} == {50}


def test_the_readers_refuse_each_others_tables():
    with pytest.raises(ManifestError, match="not a breakdown table"):
        _load_reader()("entities_campaign", "window")
    with pytest.raises(ManifestError, match="not a raw table"):
        runner._raw_latest_reader("fixture-project", "pmax_raw", 90)("breakdown_alpha", "window")


# --- the shared reconciliation ------------------------------------------------


def _reconciled(connection) -> dict[str, Any]:
    config, ctx = harness.render_inputs(as_of=AS_OF)
    reconcile = runner._render_context(
        SimpleNamespace(name="reconcile_case"), config, ctx)["reconcile"]
    sql = ("WITH mart AS (SELECT * FROM mart_side), truth AS (SELECT * FROM raw_side)\n"
           + reconcile("mart", "truth", ["day", "label"], ["clicks", "cost_micros"],
                       ["conversions"]))
    return harness.run(connection, sql)[0]


def _sides(mart: list[tuple], truth: list[tuple]) -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect()
    for table, rows in (("mart_side", mart), ("raw_side", truth)):
        connection.execute(f"CREATE TABLE {table} (day DATE, label VARCHAR, clicks BIGINT, "
                           "cost_micros BIGINT, conversions DOUBLE)")
        for row in rows:
            connection.execute(f"INSERT INTO {table} VALUES (?, ?, ?, ?, ?)", row)
    return connection


ROW = (DAYS[0], None, 3, 1_500_000, 2.0)


@pytest.mark.parametrize(("mart", "kind"), [
    ([ROW], None),
    # Summing the same rows in another order moves the last bits only.
    ([ROW[:4] + (2.0 + 2 ** -51,)], None),
    ([], "a row on one side only"),
    ([ROW, (DAYS[1], "x", 1, 1, 1.0)], "a row on one side only"),
    ([ROW[:2] + (4,) + ROW[3:]], "clicks differs"),
    ([ROW[:2] + (None,) + ROW[3:]], "clicks differs"),
    ([ROW[:3] + (1_500_001,) + ROW[4:]], "cost_micros differs"),
    ([ROW[:4] + (2.5,)], "conversions differs"),
    ([ROW[:4] + (2.01,)], "conversions differs"),
    ([ROW[:4] + (None,)], "conversions differs"),
])
def test_the_reconciliation_joins_null_safe_and_says_what_differs(mart, kind):
    result = _reconciled(_sides(mart, [ROW]))
    assert result["passed"] is (kind is None)
    if kind is not None:
        assert kind in result["detail"]


def _keyed(day, label, clicks=3):
    return (day, label, clicks, 1_500_000, 2.0)


@pytest.mark.parametrize(("mart", "truth", "kind"), [
    # NULL meets NULL, in one key and in both.
    ([_keyed(DAYS[0], None)], [_keyed(DAYS[0], None)], None),
    ([_keyed(None, None)], [_keyed(None, None)], None),
    # NULL never meets a value, the empty text and the text 'NULL' included.
    ([_keyed(DAYS[0], None)], [_keyed(DAYS[0], "")], "a row on one side only"),
    ([_keyed(DAYS[0], "")], [_keyed(DAYS[0], None)], "a row on one side only"),
    ([_keyed(DAYS[0], None)], [_keyed(DAYS[0], "NULL")], "a row on one side only"),
    ([_keyed(None, "x")], [_keyed(DAYS[0], "x")], "a row on one side only"),
    # A NULL and an empty key side by side each find their own row.
    ([_keyed(DAYS[0], None), _keyed(DAYS[0], "", 5)], [_keyed(DAYS[0], "", 5), _keyed(DAYS[0], None)], None),
    ([_keyed(DAYS[0], None), _keyed(DAYS[0], "", 5)], [_keyed(DAYS[0], "", 5), _keyed(DAYS[0], None, 4)],
     "clicks differs"),
])
def test_null_keys_meet_on_both_sides_and_never_a_value(mart, truth, kind):
    result = _reconciled(_sides(mart, truth))
    assert result["passed"] is (kind is None), result["detail"]
    if kind is not None:
        assert kind in result["detail"]
    else:
        assert result["observed"] == 0


def test_the_reconciliation_joins_on_plain_equalities_only():
    # BigQuery refuses a FULL OUTER JOIN without an equality of fields from
    # both sides (2026-12-16, assert_breakdown_reconciliation); IS NOT
    # DISTINCT FROM is not one.
    import sqlglot
    from sqlglot import exp

    config, ctx = harness.render_inputs(as_of=AS_OF)
    reconcile = runner._render_context(SimpleNamespace(name="x"), config, ctx)["reconcile"]
    tree = sqlglot.parse_one("WITH mart AS (SELECT 1 AS day), truth AS (SELECT 1 AS day)\n"
                             + reconcile("mart", "truth", ["day", "label"], ["clicks"]), dialect="bigquery")
    [join] = [j for j in tree.find_all(exp.Join) if j.side == "FULL"]
    conditions = list(join.args["on"].flatten())
    assert len(conditions) == 4 and all(isinstance(c, exp.EQ) for c in conditions)


def test_the_reconciliation_refuses_text_that_is_not_a_name():
    config, ctx = harness.render_inputs(as_of=AS_OF)
    reconcile = runner._render_context(SimpleNamespace(name="x"), config, ctx)["reconcile"]
    with pytest.raises(ManifestError, match="not a name"):
        reconcile("mart; DROP TABLE t", "truth", ["day"], [])
    with pytest.raises(ManifestError, match="key columns"):
        reconcile("mart", "truth", [], ["clicks"])
