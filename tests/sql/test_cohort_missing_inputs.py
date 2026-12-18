"""Cohort cells whose input is missing stay visible with a reason.

Three inputs can be absent while a key still spends: the observation stream
stops before the run day, the settings snapshot of a spend-only day removes
every action, and a window rung that reads the raw total has no total row.
Each test runs the rendered production chain in DuckDB on the invented world
of test_cohort_spend_days, takes one input away, and reads the published and
mart tables. Every id, date and figure here is invented.
"""
from __future__ import annotations

from datetime import date, timedelta
from typing import Any

import duckdb
import pytest

from test_cohort_fixture import DEFAULT_COHORT_DAYS
from test_cohort_spend_days import (
    AS_OF,
    COHORT_ASSERTIONS,
    DAY_A,
    DAY_B,
    DAY_C,
    PURCHASE,
    _assertion,
    _build,
    _cells,
    _number_check,
    _rows,
    _seed_world,
)

NO_OBSERVATION = "no observation yet"
NO_TOTAL = "no total row for the conversion window"
COMPARED = (
    "provenance", "unavailable_reason", "cohorted_conversions", "cohorted_value",
    "maturity", "observed_through", "window_days", "window_provenance",
)


def _asset_key(row: dict[str, Any]) -> tuple:
    return (row["click_date"], row["account_id"], row["campaign_id"],
            row["asset_group_id"], row["asset_id"], row["field_type"],
            row["ad_network_type"], row["metric_basis"], row["cohort_day"])


def _aggregate_asset_rows(rows: list[dict[str, Any]]) -> dict[tuple, dict[str, Any]]:
    return {_asset_key(row): row for row in rows
            if row["metric_basis"] in ("PRIMARY", "ALL_CONVERSIONS")}


@pytest.fixture(scope="module")
def full_asset_rows() -> dict[tuple, dict[str, Any]]:
    """The published asset cohort of the world whose observations run to the run day."""
    connection = duckdb.connect()
    _seed_world(connection)
    return _aggregate_asset_rows(_build(connection)["asset"])


# --- a stopped observation stream ---------------------------------------------


@pytest.mark.parametrize("last_morning", [date(2026, 8, 2), date(2026, 8, 7)])
def test_stopped_observations_keep_every_spending_asset_row(
    full_asset_rows: dict[tuple, dict[str, Any]], last_morning: date,
) -> None:
    """Observations succeed through last_morning only; the rebuild runs as of
    AS_OF (ten days after the first case). Every spending asset key keeps its
    rungs due by the run day with its cost. A rung read after the last
    observation is unavailable; a rung read inside the stream is unchanged."""
    connection = duckdb.connect()
    _seed_world(connection)
    connection.execute("DELETE FROM raw_observations WHERE observed_date > ?", [last_morning])
    connection.execute(
        "DELETE FROM stages WHERE stage = 'observe' AND CAST(event_ts AS DATE) > ?",
        [last_morning],
    )
    observed_accounts = {account for (account,) in connection.execute(
        "SELECT DISTINCT account_id FROM raw_observations").fetchall()}
    rows = _aggregate_asset_rows(_build(connection)["asset"])
    # The same keys and rungs on both bases, each with its cost.
    assert set(rows) == set(full_asset_rows)
    after = inside = carried_inside = 0
    for key, row in rows.items():
        full = full_asset_rows[key]
        assert row["click_day_cost"] == full["click_day_cost"], key
        target = row["click_date"] + timedelta(days=row["cohort_day"] + 1)
        if target > last_morning:
            after += 1
            assert row["provenance"] == "unavailable", (key, row)
            # An account without any reading keeps the reason it had before.
            expected = (NO_OBSERVATION if row["account_id"] in observed_accounts
                        else "gap exceeded")
            assert row["unavailable_reason"] == expected, (key, row)
            assert row["cohorted_conversions"] is None and row["cohorted_value"] is None
            assert row["maturity"] is None
        else:
            inside += 1
            carried_inside += row["provenance"] == "carried"
            assert {name: row[name] for name in COMPARED} == {
                name: full[name] for name in COMPARED}, key
    assert after and inside
    # Account 2 first spends on DAY_B, so a stream stopped on 2 August holds
    # no reading of it.
    assert observed_accounts == ({1} if last_morning == date(2026, 8, 2) else {1, 2})
    if last_morning == date(2026, 8, 7):
        # The missed morning of 6 August is carried inside the stream.
        assert carried_inside > 0
    # The key that spent the day after the stream stopped has its rows.
    for basis in ("PRIMARY", "ALL_CONVERSIONS"):
        spent = _cells(list(rows.values()), day=DAY_C, basis=basis, asset_id=1000)
        assert set(spent) == {0, 1, 3, 5, 7}, basis
        assert {float(row["click_day_cost"]) for row in spent.values()} == {70.0}
    results = {name: _assertion(connection, name) for name in COHORT_ASSERTIONS}
    assert all(result["passed"] is True for result in results.values()), results
    nc = _number_check()
    spending = nc.check_spending_keys(
        nc.DuckDBSource(connection), nc.Datasets(raw="raw", reporting="reporting"),
        DAY_A, DAY_C, AS_OF, DEFAULT_COHORT_DAYS, examples=10,
    )
    for basis in ("PRIMARY", "ALL_CONVERSIONS"):
        assert spending.data["grains"]["asset"][basis]["missing_keys"] == 0, spending.lines


# --- a settings snapshot that removes every action ----------------------------

FIRST_SNAPSHOT = [
    (DAY_A, 1, 501, "Purchase", "ENABLED", 30, True, False, "entity-run"),
    (DAY_A, 1, 502, "Store visit", "ENABLED", 45, False, False, "entity-run"),
    (DAY_A, 1, 503, "Lead", "ENABLED", 30, False, False, "entity-run"),
]
# The complete snapshot of DAY_B lists no action: each one has a removal row.
REMOVED_ON_DAY_B = [
    (DAY_B, 1, action, None, "REMOVED", None, None, True, None)
    for action in (501, 502, 503)
]
# A normal snapshot on DAY_B with other windows.
NORMAL_ON_DAY_B = [
    (DAY_B, 1, 501, "Purchase", "ENABLED", 14, True, False, "entity-day-b"),
    (DAY_B, 1, 502, "Store visit", "ENABLED", 21, False, False, "entity-day-b"),
    (DAY_B, 1, 503, "Lead", "ENABLED", 14, False, False, "entity-day-b"),
]


def test_snapshot_removing_every_action_leaves_the_window_unknown() -> None:
    """DAY_B is spend-only in account 1 and its snapshot removes every action:
    PRIMARY and ALL_CONVERSIONS have no window that day, not the DAY_A windows
    marked observed, and keep their fixed ages with cost."""
    connection = duckdb.connect()
    _seed_world(connection, entity_rows=FIRST_SNAPSHOT + REMOVED_ON_DAY_B)
    published = _build(connection)
    windows = _rows(connection, """
        SELECT * FROM int_lookback_windows
        WHERE account_id = 1 AND click_date = DATE '2026-08-02'""")
    assert windows == []
    expected = {"campaign": ({}, {1, 3, 5, 7, 14, 30}, 50.0),
                "asset_group": ({"asset_group_id": 100}, {1, 3, 5, 7, 14, 30}, 30.1),
                "asset": ({"asset_id": 1000}, {0, 1, 3, 5, 7}, 30.1)}
    for grain, (keys, ages, cost) in expected.items():
        for basis in ("PRIMARY", "ALL_CONVERSIONS"):
            cells = _cells(published[grain], day=DAY_B, basis=basis, **keys)
            assert set(cells) == ages, (grain, basis)
            for row in cells.values():
                assert row["window_days"] is None, (grain, basis, row)
                assert row["window_provenance"] == "unavailable"
                assert not row["is_window_rung"]
                assert float(row["click_day_cost"]) == pytest.approx(cost)
                assert row["cohorted_conversions"] == 0.0
    # A conversion day keeps the per-action rule: each action keeps the window
    # it last had.
    lead = _rows(connection, """
        SELECT click_through_lookback_window_days AS days, window_provenance
        FROM int_lookback_windows
        WHERE click_date = DATE '2026-08-03' AND metric_basis = 'CONVERSION_ACTION'""")
    assert lead == [{"days": 30, "window_provenance": "observed"}]
    results = {name: _assertion(connection, name) for name in COHORT_ASSERTIONS}
    assert all(result["passed"] is True for result in results.values()), results


def test_normal_snapshot_of_a_spend_only_day_keeps_its_window() -> None:
    connection = duckdb.connect()
    _seed_world(connection, entity_rows=FIRST_SNAPSHOT + NORMAL_ON_DAY_B)
    published = _build(connection)
    for basis, days in (("PRIMARY", 14), ("ALL_CONVERSIONS", 21)):
        cells = _cells(published["campaign"], day=DAY_B, basis=basis)
        assert {row["window_days"] for row in cells.values()} == {days}, basis
        assert {row["window_provenance"] for row in cells.values()} == {"observed"}
        assert cells[days]["is_window_rung"]
    sources = _rows(connection, """
        SELECT DISTINCT source_snapshot_date, window_source FROM int_lookback_windows
        WHERE account_id = 1 AND click_date = DATE '2026-08-02'""")
    assert sources == [{"source_snapshot_date": DAY_B, "window_source": "settings snapshot"}]


# --- a window rung without its total row --------------------------------------

# Purchase takes a 28-day window: no lag bucket ends there, so its window rung
# reads the click-day total of the conversion report.
WINDOW_28 = [
    (DAY_A, 1, 501, "Purchase", "ENABLED", 28, True, False, "entity-run"),
    (DAY_A, 1, 502, "Store visit", "ENABLED", 45, False, False, "entity-run"),
    (DAY_A, 1, 503, "Lead", "ENABLED", 30, False, False, "entity-run"),
]
TOTAL_TABLES = {"campaign": "conv_campaign", "asset_group": "conv_asset_group"}


def _purchase_cells(rows: list[dict[str, Any]], **keys: Any) -> dict[int, dict[str, Any]]:
    return {
        row["cohort_day"]: row for row in rows
        if row["click_date"] == DAY_A and row["ad_network_type"] == "SEARCH"
        and row["metric_basis"] == "CONVERSION_ACTION"
        and row["conversion_action_resource_name"] == PURCHASE
        and all(row[name] == value for name, value in keys.items())
    }


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
def test_window_rung_without_total_row_is_unavailable(grain: str) -> None:
    """Lag rows are present; the click-day total row of Purchase is missing at
    one grain. Its D28 window rung is unavailable with a reason and keeps its
    cost; the bucket ages and the other grain stay measured."""
    connection = duckdb.connect()
    _seed_world(connection, entity_rows=WINDOW_28)
    connection.execute(
        f"DELETE FROM {TOTAL_TABLES[grain]} WHERE date = ? AND ad_network_type = 'SEARCH' "
        "AND conversion_action = ?", [DAY_A, PURCHASE],
    )
    published = _build(connection)
    other = "asset_group" if grain == "campaign" else "campaign"
    keys = {} if grain == "campaign" else {"asset_group_id": 100}
    cells = _purchase_cells(published[grain], **keys)
    assert set(cells) == {1, 3, 5, 7, 14, 28}
    rung = cells[28]
    assert rung["is_window_rung"] and rung["window_days"] == 28
    assert rung["provenance"] == "unavailable"
    assert rung["unavailable_reason"] == NO_TOTAL
    assert rung["cohorted_conversions"] is None and rung["cohorted_value"] is None
    assert rung["maturity"] is None
    assert float(rung["click_day_cost"]) == pytest.approx(100 if grain == "campaign" else 60)
    for day in (1, 3, 5, 7, 14):
        assert cells[day]["provenance"] == "measured", day
        assert cells[day]["cohorted_conversions"] is not None
    kept = _purchase_cells(published[other])
    assert {row["provenance"] for row in kept.values()} == {"measured"}
    assert all(row["cohorted_value"] is not None for row in kept.values())
    results = {name: _assertion(connection, name) for name in COHORT_ASSERTIONS}
    assert all(result["passed"] is True for result in results.values()), results


def test_reporting_cap_reason_wins_over_a_missing_total() -> None:
    """With a 28-day reporting window the D28 rung is both capped and without
    its total row: the reporting cap gives the reason."""
    connection = duckdb.connect()
    _seed_world(connection, entity_rows=WINDOW_28)
    connection.execute(
        "DELETE FROM conv_campaign WHERE date = ? AND conversion_action = ?",
        [DAY_A, PURCHASE],
    )
    published = _build(connection, reporting_window_days=28)
    rung = _purchase_cells(published["campaign"])[28]
    assert rung["provenance"] == "unavailable"
    assert rung["unavailable_reason"] == "reporting window is not a lag bucket boundary"


@pytest.mark.parametrize("grain", ["campaign", "asset_group", "asset"])
def test_integrity_fails_on_a_measured_cell_without_a_number(grain: str) -> None:
    connection = duckdb.connect()
    _seed_world(connection)
    _build(connection)
    assert _assertion(connection, "assert_cohort_integrity")["passed"] is True
    connection.execute(f"ALTER TABLE mart_cohort_{grain} ADD COLUMN cell_id BIGINT")
    connection.execute(f"UPDATE mart_cohort_{grain} SET cell_id = rowid")
    cell_id, conversions, value = connection.execute(
        f"SELECT cell_id, cohorted_conversions, cohorted_value FROM mart_cohort_{grain} "
        "WHERE provenance = 'measured' AND cohorted_value IS NOT NULL "
        "ORDER BY cell_id LIMIT 1"
    ).fetchone()
    for column in ("cohorted_value", "cohorted_conversions"):
        connection.execute(
            f"UPDATE mart_cohort_{grain} SET {column} = NULL WHERE cell_id = ?", [cell_id])
        result = _assertion(connection, "assert_cohort_integrity")
        assert result["passed"] is False, (column, result)
        assert result["detail"].endswith("without a count or a value: 1"), result
        connection.execute(
            f"UPDATE mart_cohort_{grain} SET cohorted_conversions = ?, cohorted_value = ? "
            "WHERE cell_id = ?", [conversions, value, cell_id])
        assert _assertion(connection, "assert_cohort_integrity")["passed"] is True


@pytest.mark.parametrize("grain", ["campaign", "asset_group", "asset"])
def test_integrity_fails_on_every_cohort_day_with_a_measured_cell_without_a_number(
    grain: str,
) -> None:
    """The same rule as the test above, with no row picked by its position:
    on every cohort day that has a measured cell, empty one column of all its
    measured cells and require the assertion to count each of them."""
    connection = duckdb.connect()
    _seed_world(connection)
    _build(connection)
    table = f"mart_cohort_{grain}"
    assert _assertion(connection, "assert_cohort_integrity")["passed"] is True
    connection.execute(f"CREATE TEMP TABLE kept AS SELECT * FROM {table}")
    measured = "provenance = 'measured' AND cohorted_value IS NOT NULL AND cohort_day = ?"
    days = [day for (day,) in connection.execute(
        f"SELECT DISTINCT cohort_day FROM {table} "
        "WHERE provenance = 'measured' AND cohorted_value IS NOT NULL ORDER BY cohort_day"
    ).fetchall()]
    assert days
    for day in days:
        (cells,) = connection.execute(
            f"SELECT COUNT(*) FROM {table} WHERE {measured}", [day]).fetchone()
        for column in ("cohorted_value", "cohorted_conversions"):
            connection.execute(f"UPDATE {table} SET {column} = NULL WHERE {measured}", [day])
            result = _assertion(connection, "assert_cohort_integrity")
            assert result["passed"] is False, (day, column, result)
            assert result["detail"].endswith(
                f"without a count or a value: {cells}"), (day, column, result)
            connection.execute(f"DELETE FROM {table}")
            connection.execute(f"INSERT INTO {table} SELECT * FROM kept")
            assert _assertion(connection, "assert_cohort_integrity")["passed"] is True
