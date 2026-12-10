"""Lag rows without a number, renamed actions and the cross-grain comparison.

Each test runs the rendered production chain in DuckDB on the invented world
of test_cohort_spend_days, changes one input, and reads the published and mart
tables. Every id, date and figure here is invented.
"""
from __future__ import annotations

from typing import Any

import duckdb
import pytest

import test_cohort_spend_days as world_module
from test_cohort_missing_inputs import WINDOW_28
from test_cohort_spend_days import (
    COHORT_ASSERTIONS,
    DAY_A,
    DAY_C,
    LEAD,
    PURCHASE,
    _assertion,
    _build,
    _cells,
    _rows,
    _seed_world,
)

NO_NUMBER = "lag row without a number"
NO_LAG_ROW = "no lag row for reported conversions"
NO_TOTAL = "no total row for the conversion window"
LAG_TABLES = {"campaign": "lag_campaign", "asset_group": "lag_asset_group"}
GROUP_KEYS = {"campaign": {}, "asset_group": {"asset_group_id": 100}}
COSTS = {"campaign": 100.0, "asset_group": 60.0}
AGES = {1, 3, 5, 7, 14, 30}
# The bases a NULL in each lag column reaches: the PRIMARY and action rows read
# conversions and conversions_value, ALL_CONVERSIONS reads the all_ columns.
BASES = {
    "conversions": ("PRIMARY", "CONVERSION_ACTION"),
    "conversions_value": ("PRIMARY", "CONVERSION_ACTION"),
    "all_conversions": ("ALL_CONVERSIONS",),
    "all_conversions_value": ("ALL_CONVERSIONS",),
}
COMPARED = (
    "provenance", "unavailable_reason", "cohorted_conversions", "cohorted_value",
    "unknown_lag_conversions", "unknown_lag_value", "maturity", "observed_through",
    "window_days", "window_provenance", "click_day_cost", "conversion_action_name",
)


def _null_lag_row(
    connection: duckdb.DuckDBPyConnection, grain: str, column: str, bucket: str,
) -> None:
    """Set one measure of one DAY_A SEARCH Purchase lag row to NULL at one grain."""
    where = "date = ? AND ad_network_type = 'SEARCH' AND conversion_action = ? " \
            "AND conversion_lag_bucket = ?"
    if grain == "asset_group":
        where += " AND asset_group_id = 100"
    connection.execute(
        f"UPDATE {LAG_TABLES[grain]} SET {column} = NULL WHERE {where}",
        [DAY_A, PURCHASE, bucket],
    )
    assert connection.execute(
        f"SELECT COUNT(*) FROM {LAG_TABLES[grain]} WHERE {column} IS NULL").fetchone() == (1,)


def _purchase_day(rows: list[dict[str, Any]], basis: str, **keys: Any) -> dict[int, dict]:
    if basis == "CONVERSION_ACTION":
        keys = {**keys, "conversion_action_resource_name": PURCHASE}
    return _cells(rows, day=DAY_A, basis=basis, **keys)


def _assert_unavailable(row: dict[str, Any], cost: float) -> None:
    assert row["provenance"] == "unavailable", row
    assert row["unavailable_reason"] == NO_NUMBER, row
    assert row["cohorted_conversions"] is None and row["cohorted_value"] is None, row
    assert row["maturity"] is None, row
    assert float(row["click_day_cost"]) == pytest.approx(cost), row


def _assert_all_pass(connection: duckdb.DuckDBPyConnection) -> dict[str, dict[str, Any]]:
    results = {name: _assertion(connection, name) for name in COHORT_ASSERTIONS}
    assert all(result["passed"] is True for result in results.values()), results
    return results


def _cell_key(row: dict[str, Any]) -> tuple:
    return (row["click_date"], row["account_id"], row["campaign_id"],
            row.get("asset_group_id"), row.get("asset_id"), row.get("field_type"),
            row["ad_network_type"], row["metric_basis"],
            row["conversion_action_resource_name"], row["cohort_day"])


def _keyed(rows: list[dict[str, Any]]) -> dict[tuple, dict[str, Any]]:
    keyed = {_cell_key(row): row for row in rows}
    assert len(keyed) == len(rows)
    return keyed


@pytest.fixture(scope="module")
def clean_world() -> dict[str, list[dict[str, Any]]]:
    connection = duckdb.connect()
    _seed_world(connection)
    return _build(connection)


# --- a lag row without a number ----------------------------------------------

# DAY_A SEARCH Purchase holds one bucket row only (less than one day), so its
# lag row is the whole range of every age.
ONE_BUCKET_LAG = {
    group: [row for row in rows if row[3] != "TWO_TO_THREE_DAYS"]
    for group, rows in world_module.LAG.items()
}


@pytest.mark.parametrize("column", list(BASES))
@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
def test_single_lag_row_without_a_number_leaves_every_age_unavailable(
    monkeypatch: pytest.MonkeyPatch, grain: str, column: str,
) -> None:
    """Its count or value is NULL: no age is summed as zero or published as
    measured. The other bases, the other grain and the cost stay."""
    monkeypatch.setattr(world_module, "LAG", ONE_BUCKET_LAG)
    connection = duckdb.connect()
    _seed_world(connection)
    _null_lag_row(connection, grain, column, "LESS_THAN_ONE_DAY")
    published = _build(connection)
    keys = GROUP_KEYS[grain]
    for basis in ("PRIMARY", "CONVERSION_ACTION", "ALL_CONVERSIONS"):
        cells = _purchase_day(published[grain], basis, network="SEARCH", **keys)
        assert set(cells) == AGES, basis
        for row in cells.values():
            if basis in BASES[column]:
                _assert_unavailable(row, COSTS[grain])
                # No unknown-lag row: its own sum is untouched.
                assert row["unknown_lag_conversions"] == 0.0
            else:
                assert row["provenance"] == "measured", (basis, row)
                assert row["cohorted_conversions"] is not None
                assert row["cohorted_value"] is not None
    other = "asset_group" if grain == "campaign" else "campaign"
    for basis in ("PRIMARY", "CONVERSION_ACTION", "ALL_CONVERSIONS"):
        kept = _purchase_day(published[other], basis, network="SEARCH", **GROUP_KEYS[other])
        assert {row["provenance"] for row in kept.values()} == {"measured"}, basis
    # The marts carry the same rows the reporting tables publish.
    mart = _rows(connection, f"""
        SELECT provenance, unavailable_reason, COUNT(*) AS cells
        FROM mart_cohort_{grain}
        WHERE unavailable_reason = '{NO_NUMBER}'
        GROUP BY provenance, unavailable_reason""")
    assert mart == [{"provenance": "unavailable", "unavailable_reason": NO_NUMBER,
                     "cells": len(AGES) * len(BASES[column])}]
    _assert_all_pass(connection)


@pytest.mark.parametrize("column", ["conversions", "conversions_value"])
@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
def test_lag_row_without_a_number_leaves_the_ages_that_sum_it_unavailable(
    clean_world: dict[str, list[dict[str, Any]]], grain: str, column: str,
) -> None:
    """Two bucket rows; the later one (two to three days) has a NULL measure.
    Age 1 sums only the earlier row and keeps its number; ages 3 to 30 sum the
    NULL and are unavailable, not filled with the other row's figure."""
    connection = duckdb.connect()
    _seed_world(connection)
    _null_lag_row(connection, grain, column, "TWO_TO_THREE_DAYS")
    published = _build(connection)
    keys = GROUP_KEYS[grain]
    for basis in ("PRIMARY", "CONVERSION_ACTION"):
        cells = _purchase_day(published[grain], basis, network="SEARCH", **keys)
        clean = _purchase_day(clean_world[grain], basis, network="SEARCH", **keys)
        assert set(cells) == AGES, basis
        assert {name: cells[1][name] for name in COMPARED} == {
            name: clean[1][name] for name in COMPARED}, basis
        assert cells[1]["provenance"] == "measured"
        for day in AGES - {1}:
            _assert_unavailable(cells[day], COSTS[grain])
    all_conversions = _purchase_day(published[grain], "ALL_CONVERSIONS",
                                    network="SEARCH", **keys)
    assert {row["provenance"] for row in all_conversions.values()} == {"measured"}
    _assert_all_pass(connection)


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
def test_reporting_cap_reason_wins_over_a_lag_row_without_a_number(grain: str) -> None:
    """A 28-day reporting window over a 30-day action: the age-28 window rung is capped
    and its range holds the NULL row. The reporting cap gives the reason."""
    connection = duckdb.connect()
    _seed_world(connection)
    _null_lag_row(connection, grain, "conversions", "TWO_TO_THREE_DAYS")
    published = _build(connection, reporting_window_days=28)
    cells = _purchase_day(published[grain], "CONVERSION_ACTION", network="SEARCH",
                          **GROUP_KEYS[grain])
    assert cells[28]["unavailable_reason"] == "reporting window is not a lag bucket boundary"
    assert cells[14]["unavailable_reason"] == NO_NUMBER
    assert cells[1]["provenance"] == "measured"


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
def test_missing_total_row_keeps_its_own_rule_beside_a_lag_row_without_a_number(
    grain: str,
) -> None:
    """Purchase has a 28-day window: its age-28 window rung reads the raw total, not the
    lag rows. With the total present it stays measured although a lag row
    has no count; without it the reason is the missing total row."""
    for drop_total in (False, True):
        connection = duckdb.connect()
        _seed_world(connection, entity_rows=WINDOW_28)
        _null_lag_row(connection, grain, "conversions", "TWO_TO_THREE_DAYS")
        if drop_total:
            table = {"campaign": "conv_campaign", "asset_group": "conv_asset_group"}[grain]
            connection.execute(
                f"DELETE FROM {table} WHERE date = ? AND ad_network_type = 'SEARCH' "
                "AND conversion_action = ?", [DAY_A, PURCHASE])
        published = _build(connection)
        cells = _purchase_day(published[grain], "CONVERSION_ACTION", network="SEARCH",
                              **GROUP_KEYS[grain])
        assert set(cells) == {1, 3, 5, 7, 14, 28}
        assert cells[28]["is_window_rung"]
        if drop_total:
            assert cells[28]["unavailable_reason"] == NO_TOTAL
        else:
            assert cells[28]["provenance"] == "measured", cells[28]
            assert cells[28]["cohorted_conversions"] is not None
        for day in (3, 5, 7, 14):
            assert cells[day]["unavailable_reason"] == NO_NUMBER, day
        assert cells[1]["provenance"] == "measured"
        _assert_all_pass(connection)


def _add_unknown_lag_row(
    connection: duckdb.DuckDBPyConnection, grain: str, conversions: float | None,
    value: float | None,
) -> None:
    """A DAY_C SEARCH Lead row in the UNKNOWN bucket at one grain."""
    if grain == "campaign":
        connection.execute(
            "INSERT INTO lag_campaign SELECT run_id, loaded_at, account_id, campaign_id, "
            "date, ad_network_type, conversion_action, conversion_action_name, 'UNKNOWN', "
            "?, ?, ?, ? FROM lag_campaign WHERE date = ? AND conversion_action = ?",
            [conversions, value, conversions, value, DAY_C, LEAD])
    else:
        connection.execute(
            "INSERT INTO lag_asset_group SELECT run_id, loaded_at, account_id, campaign_id, "
            "asset_group_id, date, ad_network_type, conversion_action, "
            "conversion_action_name, 'UNKNOWN', ?, ?, ?, ? FROM lag_asset_group "
            "WHERE date = ? AND conversion_action = ? AND asset_group_id = 100",
            [conversions, value, conversions, value, DAY_C, LEAD])


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
def test_unknown_lag_row_without_a_number_leaves_the_unknown_lag_sum_unavailable(
    clean_world: dict[str, list[dict[str, Any]]], grain: str,
) -> None:
    """The unknown-lag sum of a key is NULL when one of its unknown-lag rows
    has no count; the bucketed cells, which never sum that row, keep their
    numbers. The checks leave the key out instead of reading a zero."""
    connection = duckdb.connect()
    _seed_world(connection)
    _add_unknown_lag_row(connection, grain, None, 2.5)
    published = _build(connection)
    keys = GROUP_KEYS[grain]
    for basis in ("CONVERSION_ACTION", "ALL_CONVERSIONS"):
        cells = _cells(published[grain], day=DAY_C, basis=basis, **keys)
        clean = _cells(clean_world[grain], day=DAY_C, basis=basis, **keys)
        assert set(cells) == set(clean) and cells, basis
        for day, row in cells.items():
            assert row["unknown_lag_conversions"] is None, (basis, row)
            assert row["unknown_lag_value"] is None, (basis, row)
            assert row["provenance"] == "measured" and row["unavailable_reason"] is None
            assert row["cohorted_conversions"] == clean[day]["cohorted_conversions"]
            assert row["cohorted_value"] == clean[day]["cohorted_value"]
    _assert_all_pass(connection)
    # An unknown-lag row with both numbers is summed as before.
    connection = duckdb.connect()
    _seed_world(connection)
    _add_unknown_lag_row(connection, grain, 0.5, 2.5)
    published = _build(connection)
    cells = _cells(published[grain], day=DAY_C, basis="CONVERSION_ACTION", **keys)
    assert {(row["unknown_lag_conversions"], row["unknown_lag_value"])
            for row in cells.values()} == {(0.5, 2.5)}


def test_world_without_a_null_keeps_every_cell_and_a_null_touches_only_its_cells(
    clean_world: dict[str, list[dict[str, Any]]],
) -> None:
    """No cell of the NULL-free world carries the new reason, and a NULL lag
    row changes only the cells whose summed range holds it."""
    for rows in clean_world.values():
        assert all(row["unavailable_reason"] != NO_NUMBER for row in rows)
    connection = duckdb.connect()
    _seed_world(connection)
    _null_lag_row(connection, "campaign", "conversions", "TWO_TO_THREE_DAYS")
    published = _build(connection)
    for grain, rows in published.items():
        clean = _keyed(clean_world[grain])
        changed = _keyed(rows)
        assert set(changed) == set(clean), grain
        for key, row in changed.items():
            touched = (grain == "campaign" and row["click_date"] == DAY_A
                       and row["ad_network_type"] == "SEARCH"
                       and row["metric_basis"] in ("PRIMARY", "CONVERSION_ACTION")
                       and row["cohort_day"] >= 3)
            if touched:
                _assert_unavailable(row, COSTS["campaign"])
            else:
                assert {name: row.get(name) for name in COMPARED} == {
                    name: clean[key].get(name) for name in COMPARED}, (grain, key)


# --- a conversion action renamed between two lag rows ------------------------


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
def test_action_renamed_between_lag_rows_keeps_one_row_per_rung(
    clean_world: dict[str, list[dict[str, Any]]], grain: str,
) -> None:
    """The later lag row of Purchase carries a new name. The key takes the
    name of the lookback row of the click day: one row per rung with the
    whole count, value and cost, at both grains."""
    connection = duckdb.connect()
    _seed_world(connection)
    where = "" if grain == "campaign" else " AND asset_group_id = 100"
    connection.execute(
        f"UPDATE {LAG_TABLES[grain]} SET conversion_action_name = 'Purchase v2' "
        f"WHERE date = ? AND conversion_lag_bucket = 'TWO_TO_THREE_DAYS'{where}", [DAY_A])
    published = _build(connection)
    for checked in ("campaign", "asset_group"):
        keys = GROUP_KEYS[checked]
        rows = [row for row in published[checked]
                if row["click_date"] == DAY_A and row["ad_network_type"] == "SEARCH"
                and row["metric_basis"] == "CONVERSION_ACTION"
                and all(row[name] == value for name, value in keys.items())]
        clean = _purchase_day(clean_world[checked], "CONVERSION_ACTION",
                              network="SEARCH", **keys)
        assert sorted(row["cohort_day"] for row in rows) == sorted(AGES), checked
        for row in rows:
            assert row["conversion_action_name"] == "Purchase", row
            expected = clean[row["cohort_day"]]
            assert {name: row[name] for name in COMPARED} == {
                name: expected[name] for name in COMPARED}, row
    expected_rungs = {"campaign": (1.3, 60.0, 2.0, 90.0),
                      "asset_group": (1.1, 35.1, 1.7, 53.4)}[grain]
    cells = _purchase_day(published[grain], "CONVERSION_ACTION", network="SEARCH",
                          **GROUP_KEYS[grain])
    assert cells[1]["cohorted_conversions"] == pytest.approx(expected_rungs[0])
    assert cells[1]["cohorted_value"] == pytest.approx(expected_rungs[1])
    assert cells[3]["cohorted_conversions"] == pytest.approx(expected_rungs[2])
    assert cells[3]["cohorted_value"] == pytest.approx(expected_rungs[3])
    assert float(cells[3]["click_day_cost"]) == pytest.approx(COSTS[grain])
    _assert_all_pass(connection)


def test_action_without_a_lookback_name_takes_the_first_name_of_its_lag_rows() -> None:
    """No lookback row of the click day names Purchase. The asset-group lag
    rows hold two names; the key takes the first in sort order at both
    grains, the same on every run."""
    connection = duckdb.connect()
    _seed_world(connection)
    connection.execute("UPDATE lag_campaign SET conversion_action_name = NULL "
                       "WHERE conversion_action = ?", [PURCHASE])
    connection.execute("UPDATE int_performance_campaign SET conversion_action_name = NULL "
                       "WHERE conversion_action_resource_name = ?", [PURCHASE])
    connection.execute("UPDATE int_entities_conversion_action "
                       "SET conversion_action_name = NULL WHERE conversion_action_id = 501")
    connection.execute(
        "UPDATE lag_asset_group SET conversion_action_name = CASE "
        "WHEN asset_group_id = 100 AND conversion_lag_bucket = 'LESS_THAN_ONE_DAY' "
        "THEN 'Purchase B' ELSE 'Purchase A' END WHERE conversion_action = ?", [PURCHASE])
    published = _build(connection)
    names = _rows(connection, """
        SELECT DISTINCT conversion_action_name FROM int_lookback_windows
        WHERE conversion_action_resource_name = 'customers/1/conversionActions/501'""")
    assert names == [{"conversion_action_name": None}]
    for grain in ("campaign", "asset_group"):
        cells = _purchase_day(published[grain], "CONVERSION_ACTION", network="SEARCH",
                              **GROUP_KEYS[grain])
        assert set(cells) == AGES, grain
        assert {row["conversion_action_name"] for row in cells.values()} == {"Purchase A"}
        assert len([row for row in published[grain]
                    if row["metric_basis"] == "CONVERSION_ACTION"
                    and row["click_date"] == DAY_A and row["ad_network_type"] == "SEARCH"
                    and all(row[k] == v for k, v in GROUP_KEYS[grain].items())]) == len(AGES)
    assert _assertion(connection, "assert_cohort_integrity")["passed"] is True


# --- the cross-grain comparison with an unavailable asset group -------------


def _unavailable_group_row(
    connection: duckdb.DuckDBPyConnection, reason: str | None,
) -> None:
    """Asset group 101's age-3 Purchase cell becomes unavailable for a reason, or
    keeps its numbers and loses its unknown-lag sum (reason None)."""
    where = ("asset_group_id = 101 AND click_date = DATE '2026-08-01' "
             "AND ad_network_type = 'SEARCH' AND metric_basis = 'CONVERSION_ACTION' "
             "AND cohort_day = 3")
    assert connection.execute(
        f"SELECT COUNT(*) FROM mart_cohort_asset_group WHERE {where}").fetchone() == (1,)
    if reason is None:
        connection.execute(
            "UPDATE mart_cohort_asset_group SET unknown_lag_conversions = NULL, "
            f"unknown_lag_value = NULL WHERE {where}")
    else:
        connection.execute(
            "UPDATE mart_cohort_asset_group SET provenance = 'unavailable', "
            "cohorted_conversions = NULL, cohorted_value = NULL, maturity = NULL, "
            f"unavailable_reason = ? WHERE {where}", [reason])


@pytest.mark.parametrize("reason", [NO_LAG_ROW, NO_NUMBER, NO_TOTAL, None])
def test_cross_grain_leaves_out_a_cell_with_one_unavailable_asset_group(
    reason: str | None,
) -> None:
    """Campaign 2.0 / 90.0, asset group 100 1.7 / 53.4, asset group 101
    unavailable: the cell is left out and counted, not a difference."""
    connection = duckdb.connect()
    _seed_world(connection)
    _build(connection)
    before = _assertion(connection, "assert_cross_grain_identity")
    assert before["passed"] is True
    assert "left out: 0;" in before["detail"], before
    _unavailable_group_row(connection, reason)
    result = _assertion(connection, "assert_cross_grain_identity")
    assert result["passed"] is True, result
    assert "cells with an unavailable row on either grain, left out: 1;" in result["detail"]
    assert "cells with differing numbers: 0;" in result["detail"]


def test_cross_grain_leaves_out_a_window_rung_without_one_group_total() -> None:
    """Purchase has a 28-day window, so its age-28 window rung reads the raw totals.
    Asset group 101 has no total row: its rung is unavailable while the
    campaign and asset group 100 hold numbers."""
    connection = duckdb.connect()
    _seed_world(connection, entity_rows=WINDOW_28)
    connection.execute(
        "DELETE FROM conv_asset_group WHERE date = ? AND ad_network_type = 'SEARCH' "
        "AND conversion_action = ? AND asset_group_id = 101", [DAY_A, PURCHASE])
    published = _build(connection)
    group_101 = _purchase_day(published["asset_group"], "CONVERSION_ACTION",
                              network="SEARCH", asset_group_id=101)
    assert group_101[28]["unavailable_reason"] == NO_TOTAL
    assert _purchase_day(published["asset_group"], "CONVERSION_ACTION", network="SEARCH",
                         asset_group_id=100)[28]["provenance"] == "measured"
    assert _purchase_day(published["campaign"], "CONVERSION_ACTION",
                         network="SEARCH")[28]["provenance"] == "measured"
    result = _assertion(connection, "assert_cross_grain_identity")
    assert result["passed"] is True, result
    assert "cells with an unavailable row on either grain, left out: 1;" in result["detail"]
    _assert_all_pass(connection)


def test_cross_grain_still_fails_on_a_difference_between_available_grains() -> None:
    connection = duckdb.connect()
    _seed_world(connection)
    _build(connection)
    connection.execute(
        "UPDATE mart_cohort_asset_group SET cohorted_conversions = cohorted_conversions + 1 "
        "WHERE asset_group_id = 100 AND click_date = DATE '2026-08-01' "
        "AND ad_network_type = 'SEARCH' AND metric_basis = 'CONVERSION_ACTION' "
        "AND cohort_day = 3")
    result = _assertion(connection, "assert_cross_grain_identity")
    assert result["passed"] is False, result
    assert "cells with differing numbers: 1;" in result["detail"]
    assert "left out: 0;" in result["detail"]
    # The same difference beside an unavailable row of another age is still
    # counted: only the cell that holds the unavailable row is left out.
    connection.execute(
        "UPDATE mart_cohort_asset_group SET provenance = 'unavailable', "
        "cohorted_conversions = NULL, cohorted_value = NULL, maturity = NULL, "
        f"unavailable_reason = '{NO_NUMBER}' WHERE asset_group_id = 101 "
        "AND click_date = DATE '2026-08-01' AND ad_network_type = 'SEARCH' "
        "AND metric_basis = 'CONVERSION_ACTION' AND cohort_day = 5")
    result = _assertion(connection, "assert_cross_grain_identity")
    assert result["passed"] is False, result
    assert "cells with differing numbers: 1;" in result["detail"]
    assert "cells with an unavailable row on either grain, left out: 1;" in result["detail"]


def test_cross_grain_compares_cost_of_a_left_out_cell() -> None:
    connection = duckdb.connect()
    _seed_world(connection)
    _build(connection)
    _unavailable_group_row(connection, NO_NUMBER)
    connection.execute(
        "UPDATE mart_cohort_asset_group SET click_day_cost = click_day_cost + 5 "
        "WHERE asset_group_id = 101 AND click_date = DATE '2026-08-01' "
        "AND ad_network_type = 'SEARCH'")
    result = _assertion(connection, "assert_cross_grain_identity")
    assert result["passed"] is False, result
    assert "keys with differing click-day cost: 1;" in result["detail"]
