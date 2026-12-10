"""Window inputs that used to give a wrong, missing or mislabelled window.

Each test runs the rendered production chain in DuckDB on the invented world
of test_cohort_spend_days, changes one input of int_lookback_windows, and
reads the window table and the published cohort tables:

- an ENABLED action whose snapshot row has no click-through window;
- a day whose actions or spend sit in the asset-group or asset tables only;
- two rows for one action on one snapshot date, from two runs.

Every id, date and figure here is invented.
"""
from __future__ import annotations

from datetime import date
from typing import Any

import duckdb
import pytest

from pmax_pack.runner import load_manifest
from test_cohort_fixture import (
    DEFAULT_COHORT_DAYS,
    MANIFEST_PATH,
    _duckdb_sql,
    _insert_query,
    _render_inputs,
)
from test_cohort_spend_days import (
    AS_OF,
    DAY_A,
    DAY_B,
    DAY_C,
    LEAD,
    LOADED,
    PURCHASE,
    WINDOW_START,
    _assertion,
    _build,
    _cells,
    _rows,
    _seed_world,
)

STORE_VISIT_ROW = (DAY_A, 1, 502, "Store visit", "ENABLED", 45, False, False, "entity-run")
PURCHASE_ROW = (DAY_A, 1, 501, "Purchase", "ENABLED", 30, True, False, "entity-run")
LEAD_ROW = (DAY_A, 1, 503, "Lead", "ENABLED", 30, False, False, "entity-run")
FIXED_AGES = {
    "campaign": {1, 3, 5, 7, 14, 30},
    "asset_group": {1, 3, 5, 7, 14, 30},
    "asset": {0, 1, 3, 5, 7},
}
DAY_B_COST = {"campaign": ({}, 50.0), "asset_group": ({"asset_group_id": 100}, 30.1),
              "asset": ({"asset_id": 1000}, 30.1)}
COMPARED = (
    "window_days", "window_provenance", "is_window_rung", "cohort_label",
    "provenance", "unavailable_reason", "cohorted_conversions", "cohorted_value",
    "unknown_lag_conversions", "unknown_lag_value", "maturity", "observed_through",
    "click_day_cost",
)


def _windows(connection: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    """int_lookback_windows rendered as of AS_OF, without the build run id."""
    manifest = load_manifest(MANIFEST_PATH)
    config, ctx = _render_inputs(AS_OF, DEFAULT_COHORT_DAYS)
    ctx.window_start = WINDOW_START
    rows = _rows(connection, _duckdb_sql(_insert_query(
        manifest, config, ctx, "build_int_lookback_windows", "int_lookback_windows"),
        as_of=AS_OF))
    return [{name: value for name, value in row.items() if name != "built_by_run_id"}
            for row in rows]


def _aggregate_window(
    windows: list[dict[str, Any]], day: date, basis: str, account: int = 1,
) -> dict[str, Any]:
    found = [row for row in windows if row["click_date"] == day
             and row["account_id"] == account and row["metric_basis"] == basis]
    assert len(found) == 1, (day, basis, found)
    return found[0]


def _assert_unknown_window(cells: dict[int, dict[str, Any]], ages: set[int],
                           cost: float, label: Any) -> None:
    assert set(cells) == ages, label
    for row in cells.values():
        assert row["window_days"] is None, (label, row)
        assert row["window_provenance"] == "unavailable", (label, row)
        assert not row["is_window_rung"], (label, row)
        assert "window" not in row["cohort_label"], (label, row)
        assert float(row["click_day_cost"]) == pytest.approx(cost), (label, row)


def _published_slice(rows: list[dict[str, Any]], **keys: Any) -> dict[tuple, dict[str, Any]]:
    """Published rows matching keys, by their key, with the compared columns."""
    sliced = {}
    for row in rows:
        if all(row[name] == value for name, value in keys.items()):
            key = tuple(row.get(name) for name in (
                "click_date", "account_id", "campaign_id", "asset_group_id", "asset_id",
                "field_type", "ad_network_type", "metric_basis",
                "conversion_action_resource_name", "cohort_day"))
            sliced[key] = {name: row[name] for name in COMPARED}
    return sliced


@pytest.fixture(scope="module")
def full_world() -> dict[str, list[dict[str, Any]]]:
    connection = duckdb.connect()
    _seed_world(connection)
    return _build(connection)


# --- an ENABLED action without a window ----------------------------------------


def test_enabled_primary_action_without_window_leaves_spend_only_day_unknown() -> None:
    """DAY_B spends without a conversion. Its snapshot holds Purchase with 30
    days and a second primary action with no window: the day's window is
    unknown on both bases, not Purchase's 30 days labelled observed. The
    fixed ages keep their reported zero and their cost."""
    rows = [PURCHASE_ROW,
            (DAY_A, 1, 505, "NullWinPrimary", "ENABLED", None, True, False, "entity-run")]
    connection = duckdb.connect()
    _seed_world(connection, entity_rows=rows)
    published = _build(connection)
    windows = _rows(connection, "SELECT * FROM int_lookback_windows")
    for basis in ("PRIMARY", "ALL_CONVERSIONS"):
        window = _aggregate_window(windows, DAY_B, basis)
        assert window["click_through_lookback_window_days"] is None, window
        assert window["window_provenance"] == "unavailable", window
        assert window["window_source"] == "settings snapshot"
        assert window["source_snapshot_date"] == DAY_A
        for grain, (keys, cost) in DAY_B_COST.items():
            cells = _cells(published[grain], day=DAY_B, basis=basis, **keys)
            _assert_unknown_window(cells, FIXED_AGES[grain], cost, (grain, basis))
            for row in cells.values():
                assert row["provenance"] in {"measured", "carried"}, (grain, basis, row)
                assert row["cohorted_conversions"] == 0.0
                assert row["cohorted_value"] == 0.0


def test_enabled_non_primary_action_without_window_leaves_only_all_conversions_unknown(
) -> None:
    """The action without a window is not primary: PRIMARY keeps Purchase's 30
    days, ALL_CONVERSIONS, which it belongs to, is unknown."""
    rows = [PURCHASE_ROW,
            (DAY_A, 1, 505, "NullWinOther", "ENABLED", None, False, False, "entity-run")]
    connection = duckdb.connect()
    _seed_world(connection, entity_rows=rows)
    published = _build(connection)
    windows = _rows(connection, "SELECT * FROM int_lookback_windows")
    primary = _aggregate_window(windows, DAY_B, "PRIMARY")
    assert primary["click_through_lookback_window_days"] == 30
    assert primary["window_provenance"] == "observed"
    every = _aggregate_window(windows, DAY_B, "ALL_CONVERSIONS")
    assert every["click_through_lookback_window_days"] is None
    assert every["window_provenance"] == "unavailable"
    cells = _cells(published["campaign"], day=DAY_B, basis="PRIMARY")
    assert {row["window_days"] for row in cells.values()} == {30}
    assert cells[30]["is_window_rung"]
    _assert_unknown_window(
        _cells(published["campaign"], day=DAY_B, basis="ALL_CONVERSIONS"),
        FIXED_AGES["campaign"], 50.0, "campaign ALL_CONVERSIONS")


def test_later_snapshot_without_window_makes_converting_action_unknown() -> None:
    """Lead has 30 days on DAY_A's snapshot and no window on DAY_B's. Lead
    converts on DAY_C: its window is the one of DAY_B's snapshot, which is
    unknown, not DAY_A's 30 days labelled observed."""
    day_b = [(DAY_B, *row[1:]) for row in (PURCHASE_ROW, STORE_VISIT_ROW)] + [
        (DAY_B, 1, 503, "Lead", "ENABLED", None, False, False, "entity-day-b")]
    connection = duckdb.connect()
    _seed_world(connection, entity_rows=[PURCHASE_ROW, STORE_VISIT_ROW, LEAD_ROW] + day_b)
    published = _build(connection)
    windows = _rows(connection, "SELECT * FROM int_lookback_windows")
    lead = [row for row in windows if row["conversion_action_resource_name"] == LEAD]
    assert len(lead) == 1
    assert lead[0]["click_through_lookback_window_days"] is None
    assert lead[0]["window_provenance"] == "unavailable"
    assert lead[0]["source_snapshot_date"] == DAY_B
    for basis in ("PRIMARY", "ALL_CONVERSIONS"):
        window = _aggregate_window(windows, DAY_C, basis)
        assert window["click_through_lookback_window_days"] is None, basis
        assert window["window_provenance"] == "unavailable", basis
    for basis in ("PRIMARY", "ALL_CONVERSIONS", "CONVERSION_ACTION"):
        cells = _cells(published["campaign"], day=DAY_C, basis=basis)
        _assert_unknown_window(cells, FIXED_AGES["campaign"], 100.0, basis)
        # The reported value of the late bucket stays in its age.
        assert [cells[day]["cohorted_value"] for day in (1, 3, 5, 7)] == pytest.approx(
            [0.0, 0.0, 5.0, 5.0])
    # Purchase on DAY_A chooses DAY_A's own snapshot and keeps its window.
    purchase = _aggregate_window(windows, DAY_A, "PRIMARY")
    assert purchase["click_through_lookback_window_days"] == 30
    assert purchase["window_provenance"] == "observed"


@pytest.mark.parametrize("hidden_window", [60, None])
def test_snapshot_where_every_enabled_action_has_a_window_is_unchanged(
    hidden_window: int | None,
) -> None:
    """The world's own snapshot, with its HIDDEN action given a window or
    none: every window row is the one the pipeline wrote before."""
    rows = [PURCHASE_ROW, STORE_VISIT_ROW, LEAD_ROW,
            (DAY_A, 1, 504, "Old goal", "HIDDEN", hidden_window, True, False, "entity-run")]
    connection = duckdb.connect()
    _seed_world(connection, entity_rows=rows)
    found = sorted(
        (row["click_date"], row["metric_basis"], row["conversion_action_resource_name"] or "",
         row["click_through_lookback_window_days"], row["window_provenance"],
         row["source_snapshot_date"], row["window_source"])
        for row in _windows(connection))
    assert found == sorted([
        (DAY_A, "ALL_CONVERSIONS", "", 30, "observed", DAY_A, "converting actions"),
        (DAY_A, "CONVERSION_ACTION", PURCHASE, 30, "observed", DAY_A, "converting actions"),
        (DAY_A, "PRIMARY", "", 30, "observed", DAY_A, "converting actions"),
        (DAY_B, "ALL_CONVERSIONS", "", 45, "observed", DAY_A, "settings snapshot"),
        (DAY_B, "PRIMARY", "", 30, "observed", DAY_A, "settings snapshot"),
        (DAY_C, "ALL_CONVERSIONS", "", 30, "observed", DAY_A, "converting actions"),
        (DAY_C, "CONVERSION_ACTION", LEAD, 30, "observed", DAY_A, "converting actions"),
        (DAY_C, "PRIMARY", "", 30, "observed", DAY_A, "converting actions"),
    ])


# --- actions and spend seen at asset-group or asset grain only ------------------


def _drop_campaign_search_rows(connection: duckdb.DuckDBPyConnection, day: date) -> None:
    """The day's SEARCH rows leave the campaign lag and performance tables; the
    asset-group lag and conversion rows and the campaign volume row stay."""
    connection.execute(
        "DELETE FROM lag_campaign WHERE date = ? AND ad_network_type = 'SEARCH'", [day])
    connection.execute(
        "DELETE FROM int_performance_campaign WHERE date = ? AND ad_network_type = 'SEARCH'",
        [day])


def _report_zero_volume(connection: duckdb.DuckDBPyConnection, grain: str,
                        where: str) -> None:
    """The volume row of DAY_A SEARCH reports count 0 and value 0 while its
    lag rows hold conversions."""
    day = f"date = DATE '{DAY_A}' AND account_id = 1 AND ad_network_type = 'SEARCH' AND {where}"
    connection.execute(
        f"UPDATE volume_{grain} SET conversions = 0, conversions_value = 0, "
        f"all_conversions = 0, all_conversions_value = 0 WHERE {day}")
    connection.execute(
        f"UPDATE int_performance_{grain} SET network_conversions = 0, "
        "network_conversions_value = 0, network_all_conversions = 0, "
        f"network_all_conversions_value = 0 WHERE {day} AND metric_basis = 'NETWORK'")


@pytest.mark.parametrize("day, action", [(DAY_A, PURCHASE), (DAY_C, LEAD)])
def test_action_seen_at_asset_group_grain_only_gets_its_window_and_primary_place(
    full_world: dict[str, list[dict[str, Any]]], day: date, action: str,
) -> None:
    """With the day's SEARCH rows gone from the campaign tables, the action is
    seen in the asset-group lag and conversion rows only. On DAY_A that is
    Purchase (1.7 conversions, value 53.4 in asset group 100, legacy flag
    true); on DAY_C it is Lead, a value-only bucket whose legacy flag is false,
    so its PRIMARY place rests on that value alone. The action keeps its
    30-day window, PRIMARY and ALL_CONVERSIONS keep theirs, and PRIMARY holds
    its lag rows: the asset-group cohort of the day is the full world's."""
    connection = duckdb.connect()
    _seed_world(connection)
    _drop_campaign_search_rows(connection, day)
    published = _build(connection)
    windows = _rows(connection, "SELECT * FROM int_lookback_windows")
    found = [row for row in windows if row["conversion_action_resource_name"] == action]
    assert [(row["click_date"], row["click_through_lookback_window_days"],
             row["window_provenance"], row["window_source"]) for row in found] == [
        (day, 30, "observed", "converting actions")]
    for basis in ("PRIMARY", "ALL_CONVERSIONS"):
        window = _aggregate_window(windows, day, basis)
        assert window["click_through_lookback_window_days"] == 30, basis
        assert window["window_provenance"] == "observed", basis
        assert window["window_source"] == "converting actions", basis
    for group in (100, 101):
        keys = {"click_date": day, "ad_network_type": "SEARCH", "asset_group_id": group}
        rebuilt = _published_slice(published["asset_group"], **keys)
        assert {key[7] for key in rebuilt} == {
            "PRIMARY", "ALL_CONVERSIONS", "CONVERSION_ACTION"}, group
        assert rebuilt == _published_slice(full_world["asset_group"], **keys), group
    primary = _cells(published["asset_group"], day=day, asset_group_id=100)
    assert {row["provenance"] for row in primary.values()} == {"measured"}
    if day == DAY_A:
        assert primary[3]["cohorted_conversions"] == pytest.approx(1.7)
        assert primary[3]["cohorted_value"] == pytest.approx(53.4)
    else:
        assert primary[5]["cohorted_value"] == pytest.approx(3.3)


def test_volume_zero_beside_lag_rows_reads_the_lag_rows_at_both_grains() -> None:
    """Google's volume row says 0 and the lag rows say 1.7. At campaign grain
    the pipeline publishes the lag rows on PRIMARY, as on the named action.
    Seen at asset-group grain only, the same contradiction gives the same
    cells, not a measured zero on PRIMARY beside 1.7 on Purchase."""
    campaign = duckdb.connect()
    _seed_world(campaign)
    _report_zero_volume(campaign, "campaign", "TRUE")
    _report_zero_volume(campaign, "asset_group", "asset_group_id = 100")
    at_campaign = _build(campaign)
    grain_only = duckdb.connect()
    _seed_world(grain_only)
    _drop_campaign_search_rows(grain_only, DAY_A)
    _report_zero_volume(grain_only, "asset_group", "asset_group_id = 100")
    at_group = _build(grain_only)
    expected = {1: (1.1, 35.1), 3: (1.7, 53.4), 5: (1.7, 53.4), 7: (1.7, 53.4),
                14: (1.7, 53.4), 30: (1.7, 53.4)}
    for basis in ("PRIMARY", "ALL_CONVERSIONS", "CONVERSION_ACTION"):
        for name, published in (("campaign grain", at_campaign), ("group only", at_group)):
            cells = _cells(published["asset_group"], day=DAY_A, basis=basis,
                           asset_group_id=100)
            assert set(cells) == set(expected), (name, basis)
            for day, (conversions, value) in expected.items():
                row = cells[day]
                assert row["provenance"] == "measured", (name, basis, row)
                assert row["cohorted_conversions"] == pytest.approx(conversions), (name, basis)
                assert row["cohorted_value"] == pytest.approx(value), (name, basis)
                assert row["window_days"] == 30, (name, basis)
                assert row["window_provenance"] == "observed", (name, basis)
        keys = {"click_date": DAY_A, "ad_network_type": "SEARCH", "asset_group_id": 100}
        assert (_published_slice(at_group["asset_group"], metric_basis=basis, **keys)
                == _published_slice(at_campaign["asset_group"], metric_basis=basis, **keys))
    # At campaign grain the same contradiction publishes the lag rows too.
    campaign_cells = _cells(at_campaign["campaign"], day=DAY_A)
    assert campaign_cells[3]["cohorted_conversions"] == pytest.approx(2.0)
    assert campaign_cells[3]["provenance"] == "measured"


def test_campaign_rows_decide_primary_membership_where_they_exist() -> None:
    """Lead's campaign rows of DAY_C report count 0 and value 0, its
    asset-group rows a value. Where the campaign tables hold an action, its
    asset-group rows add no evidence: Lead, whose legacy flag is false, stays
    out of PRIMARY, as before."""
    connection = duckdb.connect()
    _seed_world(connection)
    for table, value in (("lag_campaign", "conversions_value"),
                         ("int_performance_campaign", "action_conversions_value")):
        column = "conversion_action" if table == "lag_campaign" else (
            "conversion_action_resource_name")
        connection.execute(
            f"UPDATE {table} SET {value} = 0 WHERE date = ? AND {column} = ?", [DAY_C, LEAD])
    connection.execute("UPDATE lag_campaign SET all_conversions_value = 0 "
                       "WHERE date = ? AND conversion_action = ?", [DAY_C, LEAD])
    windows = _windows(connection)
    # No converting action of DAY_C is primary, so its PRIMARY window is the
    # settings snapshot's, as for a day without conversions.
    primary = _aggregate_window(windows, DAY_C, "PRIMARY")
    assert primary["window_source"] == "settings snapshot"
    assert _aggregate_window(windows, DAY_C, "ALL_CONVERSIONS")[
        "window_source"] == "converting actions"


OLD_GOAL = "customers/1/conversionActions/504"
# Old goal enabled with a 60-day window and its legacy flag false: PRIMARY
# holds it only by its reported conversions.
OLD_GOAL_ENABLED = [PURCHASE_ROW, STORE_VISIT_ROW, LEAD_ROW,
                    (DAY_A, 1, 504, "Old goal", "ENABLED", 60, False, False, "entity-run")]


def _old_goal_in_asset_group_100(
    connection: duckdb.DuckDBPyConnection, *, campaign_zero: bool,
) -> None:
    """Old goal converts on DAY_A SEARCH in asset group 100 (3.0 conversions,
    value 30.0, inside two weeks) in the asset-group lag, conversion and
    performance tables. With campaign_zero, the campaign lag and performance
    tables hold a row of it that reports count 0 and value 0."""
    connection.execute(
        "INSERT INTO lag_asset_group VALUES ('lag-run', ?, 1, 10, 100, ?, 'SEARCH', ?, "
        "'Old goal', 'FOURTEEN_TO_TWENTY_ONE_DAYS', 3.0, 30.0, 3.0, 30.0)",
        [LOADED, DAY_A, OLD_GOAL])
    connection.execute(
        "INSERT INTO conv_asset_group VALUES ('conv-run', ?, ?, 1, 10, 100, 'SEARCH', ?, "
        "3.0, 30.0)", [LOADED, DAY_A, OLD_GOAL])
    action_row = (
        "INSERT INTO int_performance_{grain} BY NAME SELECT DATE '{day}' AS date, "
        "1 AS account_id, 10 AS campaign_id, {group} 'SEARCH' AS ad_network_type, "
        "'CONVERSION_ACTION' AS metric_basis, 504 AS conversion_action_id, "
        "'{action}' AS conversion_action_resource_name, "
        "'Old goal' AS conversion_action_name, {amount} AS action_conversions, "
        "{value} AS action_conversions_value, 'UTC' AS time_zone")
    connection.execute(action_row.format(
        grain="asset_group", day=DAY_A, group="100 AS asset_group_id,",
        action=OLD_GOAL, amount=3.0, value=30.0))
    if campaign_zero:
        connection.execute(
            "INSERT INTO lag_campaign VALUES ('lag-run', ?, 1, 10, ?, 'SEARCH', ?, "
            "'Old goal', 'FOURTEEN_TO_TWENTY_ONE_DAYS', 0.0, 0.0, 0.0, 0.0)",
            [LOADED, DAY_A, OLD_GOAL])
        connection.execute(action_row.format(
            grain="campaign", day=DAY_A, group="", action=OLD_GOAL, amount=0.0,
            value=0.0))


def _reconciliation(connection: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    return _assertion(connection, "assert_cohort_reconciliation",
                      reporting_window_days=30)


def test_asset_group_only_primary_action_reconciles_at_the_capped_rung() -> None:
    """Old goal is seen in the asset-group tables only and is primary by its
    conversions there. The PRIMARY window of DAY_A is its 60 days, capped at
    the 30-day reporting window, and the capped rung of asset group 100 holds
    Purchase and Old goal. The reconciliation check reads the same evidence
    and passes."""
    connection = duckdb.connect()
    _seed_world(connection, entity_rows=OLD_GOAL_ENABLED)
    _old_goal_in_asset_group_100(connection, campaign_zero=False)
    published = _build(connection, reporting_window_days=30)
    cells = _cells(published["asset_group"], day=DAY_A, asset_group_id=100)
    rung = cells[30]
    assert rung["is_window_rung"] and rung["window_days"] == 30, rung
    assert rung["window_provenance"] == "capped by reporting window", rung
    assert rung["provenance"] == "measured", rung
    assert rung["cohorted_conversions"] == pytest.approx(4.7)
    assert rung["cohorted_value"] == pytest.approx(83.4)
    result = _reconciliation(connection)
    assert result["passed"] is True, result["detail"]


def test_campaign_row_of_zero_keeps_an_asset_group_action_out_of_primary() -> None:
    """As above, and the campaign tables hold a row of Old goal that reports
    count 0 and value 0. The campaign rows decide: Old goal is not primary,
    the PRIMARY rung of asset group 100 holds Purchase alone, and the
    reconciliation check, which reads the evidence with the same precedence,
    passes on that output."""
    connection = duckdb.connect()
    _seed_world(connection, entity_rows=OLD_GOAL_ENABLED)
    _old_goal_in_asset_group_100(connection, campaign_zero=True)
    published = _build(connection, reporting_window_days=30)
    cells = _cells(published["asset_group"], day=DAY_A, asset_group_id=100)
    rung = cells[30]
    assert rung["is_window_rung"] and rung["window_days"] == 30, rung
    assert rung["window_provenance"] == "observed", rung
    assert rung["cohorted_conversions"] == pytest.approx(1.7)
    assert rung["cohorted_value"] == pytest.approx(53.4)
    result = _reconciliation(connection)
    assert result["passed"] is True, result["detail"]


def test_spend_day_missing_from_the_campaign_tables_keeps_its_settings_window(
    full_world: dict[str, list[dict[str, Any]]],
) -> None:
    """DAY_B of account 1 is gone from the campaign volume and performance
    tables and kept in the asset-group and asset ones. Those cohorts take the
    settings snapshot's windows, as in the full world, not an unknown one."""
    connection = duckdb.connect()
    _seed_world(connection)
    for table in ("volume_campaign", "int_performance_campaign"):
        connection.execute(f"DELETE FROM {table} WHERE date = ? AND account_id = 1", [DAY_B])
    published = _build(connection)
    windows = _rows(connection, "SELECT * FROM int_lookback_windows")
    for basis, days in (("PRIMARY", 30), ("ALL_CONVERSIONS", 45)):
        window = _aggregate_window(windows, DAY_B, basis)
        assert window["click_through_lookback_window_days"] == days, basis
        assert window["window_provenance"] == "observed", basis
        assert window["window_source"] == "settings snapshot", basis
    assert not _cells(published["campaign"], day=DAY_B)
    for grain in ("asset_group", "asset"):
        keys = {"click_date": DAY_B, "account_id": 1}
        rebuilt = _published_slice(published[grain], **keys)
        assert rebuilt, grain
        assert rebuilt == _published_slice(full_world[grain], **keys), grain


# --- two rows for one action on one snapshot date -------------------------------


@pytest.mark.parametrize("older, later", [(60, 30), (30, 60)])
def test_two_runs_on_one_snapshot_date_give_one_window_on_both_paths(
    older: int, later: int,
) -> None:
    """Lead has two rows on DAY_A's snapshot, one per run. The later run's row
    is the action's settings: the converting day DAY_C and the spend-only day
    DAY_B both read its window."""
    rows = [PURCHASE_ROW,
            (DAY_A, 1, 503, "Lead", "ENABLED", older, False, False, "run-2026-08-01-a"),
            (DAY_A, 1, 503, "Lead", "ENABLED", later, False, False, "run-2026-08-01-b")]
    connection = duckdb.connect()
    _seed_world(connection, entity_rows=rows)
    windows = _windows(connection)
    lead = _aggregate_window(
        [row for row in windows if row["conversion_action_resource_name"] == LEAD],
        DAY_C, "CONVERSION_ACTION")
    assert lead["click_through_lookback_window_days"] == later
    assert lead["source_run_id"] == "run-2026-08-01-b"
    # Lead is primary by its value on DAY_C, so it sets both windows of DAY_B.
    for basis in ("PRIMARY", "ALL_CONVERSIONS"):
        window = _aggregate_window(windows, DAY_B, basis)
        assert window["click_through_lookback_window_days"] == later, basis
        assert window["window_source"] == "settings snapshot"
        assert _aggregate_window(windows, DAY_C, basis)[
            "click_through_lookback_window_days"] == later, basis
    assert {row["observed_through"] for row in _cells(
        _build(connection)["campaign"], day=DAY_B).values()} == {LOADED}
