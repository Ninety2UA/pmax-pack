"""Observation inputs the asset cohort cells must not misread.

A stored reading without a number, a first-snapshot marker the run cannot
have seen yet, a success row written for the whole run instead of one
account, and a day the asset performance table lacks. Each test runs the
rendered production chain in DuckDB on the invented world of
test_cohort_spend_days, changes one input, and reads the cells. Every id,
date and figure here is invented.
"""
from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta
from typing import Any

import duckdb
import pytest

import test_cohort_spend_days as spend_days
from test_cohort_fixture import DEFAULT_COHORT_DAYS, MANIFEST_PATH, _insert_query
from pmax_pack.runner import load_manifest
from test_cohort_spend_days import (
    AS_OF,
    COHORT_ASSERTIONS,
    DAY_A,
    DAY_B,
    LOADED,
    _assertion,
    _build,
    _cells,
    _inputs,
    _number_check,
    _rows,
    _seed_world,
)

NO_NUMBER = "observation without a number"
UNKNOWN_SNAPSHOT = "first snapshot unknown"
CELL_COLUMNS = (
    "provenance", "unavailable_reason", "cohorted_conversions", "cohorted_value",
    "maturity", "observed_through", "window_days", "window_provenance",
    "click_day_cost",
)


def _key(row: dict[str, Any]) -> tuple:
    return (row["click_date"], row["account_id"], row["campaign_id"],
            row["asset_group_id"], row["asset_id"], row["field_type"],
            row["ad_network_type"], row["metric_basis"],
            row["conversion_action_resource_name"], row["cohort_day"])


def _by_key(rows: list[dict[str, Any]]) -> dict[tuple, dict[str, Any]]:
    keyed = {_key(row): row for row in rows}
    assert len(keyed) == len(rows), "one row per key and age"
    return keyed


@pytest.fixture(scope="module")
def base_asset_rows() -> dict[tuple, dict[str, Any]]:
    """The published asset cohort of the unchanged world."""
    connection = duckdb.connect()
    _seed_world(connection)
    return _by_key(_build(connection)["asset"])


def _observation_cells(
    connection: duckdb.DuckDBPyConnection, as_of: date,
) -> list[dict[str, Any]]:
    """The observation cells alone, built as of another day."""
    config, ctx = _inputs()
    ctx = replace(ctx, as_of=as_of)
    return _rows(connection, spend_days._duckdb_sql(_insert_query(
        load_manifest(MANIFEST_PATH), config, ctx, "build_int_observation_cells",
        "int_observation_cells"), as_of=as_of))


# --- a stored reading without a number ------------------------------------------

# (column set to NULL, morning of the reading, the age that selects it, how it
# resolved with its number). The reading of 2026-08-05 is carried over the
# missed morning of 2026-08-06 into the age 3 cell of DAY_B.
WITHOUT_A_NUMBER = [
    ("conversions", date(2026, 8, 3), 0, "measured"),
    ("conversions_value", date(2026, 8, 5), 3, "carried"),
]


@pytest.mark.parametrize(("column", "morning", "age", "before"), WITHOUT_A_NUMBER)
def test_reading_without_a_number_is_unavailable(
    base_asset_rows: dict[tuple, dict[str, Any]],
    column: str, morning: date, age: int, before: str,
) -> None:
    """The selected reading exists and holds no number: its cell is
    unavailable with the cost kept, and no older reading takes its place."""
    connection = duckdb.connect()
    _seed_world(connection)
    connection.execute(
        f"UPDATE raw_observations SET {column} = NULL WHERE click_date = ? "
        "AND observed_date = ? AND grain = 'asset' AND asset_id = 1000 "
        "AND metric_basis = 'PRIMARY'", [DAY_B, morning])
    rows = _by_key(_build(connection)["asset"])
    assert set(rows) == set(base_asset_rows)
    changed = {key for key in rows
               if key[0] == DAY_B and key[4] == 1000 and key[7] == "PRIMARY"
               and key[9] == age}
    # One cell on each network the asset spent on that day.
    assert {key[6] for key in changed} == {"SEARCH", "YOUTUBE"}
    for key in changed:
        row, base = rows[key], base_asset_rows[key]
        assert base["provenance"] == before, (key, base)
        assert row["provenance"] == "unavailable", (key, row)
        assert row["unavailable_reason"] == NO_NUMBER, (key, row)
        assert row["cohorted_conversions"] is None and row["cohorted_value"] is None
        assert row["maturity"] is None
        assert row["click_day_cost"] == base["click_day_cost"]
        # The cell still names the reading it found.
        assert row["observed_through"] == datetime.combine(morning, datetime.min.time())
    # Every other cell, the other ages and basis of the key among them, keeps
    # its values.
    for key in set(rows) - changed:
        assert {name: rows[key][name] for name in CELL_COLUMNS} == {
            name: base_asset_rows[key][name] for name in CELL_COLUMNS}, key
    results = {name: _assertion(connection, name) for name in COHORT_ASSERTIONS}
    assert all(result["passed"] is True for result in results.values()), results


def _asset_1000_day_a_last_read_on(
    connection: duckdb.DuckDBPyConnection, morning: date, *, without_a_number: bool,
) -> dict[tuple, dict[str, Any]]:
    """The PRIMARY readings of asset 1000 on DAY_A end on one morning, whose
    reading holds no count when asked; the published asset rows."""
    where = ("click_date = ? AND grain = 'asset' AND asset_id = 1000 "
             "AND metric_basis = 'PRIMARY'")
    connection.execute(
        f"DELETE FROM raw_observations WHERE {where} AND observed_date > ?",
        [DAY_A, morning])
    if without_a_number:
        connection.execute(
            f"UPDATE raw_observations SET conversions = NULL WHERE {where} "
            "AND observed_date = ?", [DAY_A, morning])
    return _by_key(_build(connection)["asset"])


def _asset_1000_day_a(rows: dict[tuple, dict[str, Any]]) -> dict[tuple, dict[str, Any]]:
    return {key: row for key, row in rows.items()
            if key[0] == DAY_A and key[4] == 1000 and key[7] == "PRIMARY"}


def test_seed_reading_without_a_number_still_reads_seed_only_after_its_day() -> None:
    """The first snapshot is 2026-08-02 and its seed reading of DAY_A holds no
    count; no later reading of the key exists. The seed's own day is the
    reading without a number. A later age would never carry the seed, so it
    is seed only, as it is when the seed holds its number."""
    seed = date(2026, 8, 2)

    def build(without_a_number: bool) -> dict[tuple, dict[str, Any]]:
        connection = duckdb.connect()
        _seed_world(connection)
        connection.execute(
            "UPDATE first_snapshot SET first_snapshot_date = ?, run_id = 'obs-0802', "
            "set_at = ? WHERE account_id = 1", [seed, datetime(2026, 8, 2, 4)])
        return _asset_1000_day_a_last_read_on(
            connection, seed, without_a_number=without_a_number)

    rows, numbered = build(True), build(False)
    assert set(rows) == set(numbered)
    cells = _asset_1000_day_a(rows)
    assert {(key[6], key[9]) for key in cells} == {
        (network, age) for network in ("SEARCH", "YOUTUBE") for age in (0, 1, 3, 5, 7)}
    for key, row in cells.items():
        assert row["provenance"] == "unavailable", (key, row)
        assert row["cohorted_conversions"] is None and row["cohorted_value"] is None
        if key[9] == 0:
            assert numbered[key]["provenance"] == "measured", (key, numbered[key])
            assert row["unavailable_reason"] == NO_NUMBER, (key, row)
        else:
            assert row["unavailable_reason"] == "seed only", (key, row)
    for key in set(rows) - {key for key in cells if key[9] == 0}:
        assert {name: rows[key][name] for name in CELL_COLUMNS} == {
            name: numbered[key][name] for name in CELL_COLUMNS}, key


def test_reading_without_a_number_too_old_to_carry_is_a_gap() -> None:
    """The last reading of the key, on 2026-08-02, holds no count. The ages it
    would be carried into, one to five days after it, are without a number;
    age 7, seven days after it, could not take its number in any case and is
    gap exceeded."""
    morning = date(2026, 8, 2)
    connection = duckdb.connect()
    _seed_world(connection)
    cells = _asset_1000_day_a(_asset_1000_day_a_last_read_on(
        connection, morning, without_a_number=True))
    expected = {0: NO_NUMBER, 1: NO_NUMBER, 3: NO_NUMBER, 5: NO_NUMBER, 7: "gap exceeded"}
    assert {(key[6], key[9]) for key in cells} == {
        (network, age) for network in ("SEARCH", "YOUTUBE") for age in expected}
    for key, row in cells.items():
        assert row["provenance"] == "unavailable", (key, row)
        assert row["unavailable_reason"] == expected[key[9]], (key, row)
        assert row["cohorted_conversions"] is None and row["cohorted_value"] is None
        assert row["observed_through"] == datetime.combine(morning, datetime.min.time())


# --- a first-snapshot marker the run cannot have seen ---------------------------

NEW_DAY = date(2026, 8, 11)
NEW_ACCOUNT = (3, 30, 300, 3000)  # account, campaign, asset group, asset


def _add_spend_of_a_new_account(connection: duckdb.DuckDBPyConnection) -> None:
    """Account 3 spends 50.00 on NEW_DAY in every volume and performance table
    and has no observation; its first snapshot is dated after the run day."""
    account, campaign, group, asset = NEW_ACCOUNT
    keys = {"campaign": f"{campaign} AS campaign_id",
            "asset_group": f"{campaign} AS campaign_id, {group} AS asset_group_id",
            "asset": (f"{campaign} AS campaign_id, {group} AS asset_group_id, "
                      f"{asset} AS asset_id, 'HEADLINE' AS field_type")}
    common = f"DATE '{NEW_DAY}' AS date, {account} AS account_id, 'SEARCH' AS ad_network_type"
    for grain, key in keys.items():
        connection.execute(
            f"INSERT INTO volume_{grain} BY NAME SELECT 'volume-run' AS run_id, "
            f"TIMESTAMP '{LOADED}' AS loaded_at, {common}, {key}, 100 AS impressions, "
            "3 AS clicks, 50000000 AS cost_micros, 0.0 AS conversions, "
            "0.0 AS conversions_value, 0.0 AS all_conversions, "
            "0.0 AS all_conversions_value")
        connection.execute(
            f"INSERT INTO int_performance_{grain} BY NAME SELECT {common}, {key}, "
            "'NETWORK' AS metric_basis, 100 AS network_impressions, "
            "3 AS network_clicks, 50.0 AS network_cost, 0.0 AS network_conversions, "
            "0.0 AS network_conversions_value, 0.0 AS network_all_conversions, "
            "0.0 AS network_all_conversions_value, 'UTC' AS time_zone")
    set_at = datetime(2026, 8, 13, 4)
    connection.execute("INSERT INTO first_snapshot VALUES (?, ?, 'obs-0813', ?)",
                       [account, date(2026, 8, 13), set_at])
    connection.execute(
        "INSERT INTO stages VALUES ('obs-0813', ?, 'observe', 'SUCCESS', ?)",
        [account, set_at])


def test_marker_after_the_run_day_keeps_the_asset_row_and_its_cost() -> None:
    """Built as of 2026-08-12, a marker dated 2026-08-13 does not exist for
    the run: the key's age 0 asset row stays with its cost, unavailable, and
    every spending key has its rows at all three grains on both bases."""
    connection = duckdb.connect()
    _seed_world(connection)
    _add_spend_of_a_new_account(connection)
    published = _build(connection)
    account = NEW_ACCOUNT[0]
    for grain in ("campaign", "asset_group"):
        rows = [row for row in published[grain]
                if row["account_id"] == account and row["click_date"] == NEW_DAY]
        assert len(rows) == 12, grain
    for basis in ("PRIMARY", "ALL_CONVERSIONS"):
        cells = _cells(published["asset"], day=NEW_DAY, account=account,
                       basis=basis, asset_id=NEW_ACCOUNT[3])
        assert set(cells) == {0}, basis
        row = cells[0]
        assert float(row["click_day_cost"]) == pytest.approx(50.0)
        assert row["provenance"] == "unavailable"
        assert row["unavailable_reason"] == UNKNOWN_SNAPSHOT
        assert row["cohorted_conversions"] is None and row["cohorted_value"] is None
        assert row["maturity"] is None
    results = {name: _assertion(connection, name) for name in COHORT_ASSERTIONS}
    assert all(result["passed"] is True for result in results.values()), results
    nc = _number_check()
    spending = nc.check_spending_keys(
        nc.DuckDBSource(connection), nc.Datasets(raw="raw", reporting="reporting"),
        NEW_DAY, NEW_DAY, AS_OF, DEFAULT_COHORT_DAYS, examples=10,
    )
    for grain in ("campaign", "asset_group", "asset"):
        for basis in ("PRIMARY", "ALL_CONVERSIONS"):
            assert spending.data["grains"][grain][basis]["missing_keys"] == 0, (
                grain, basis, spending.lines)


def test_marker_inside_the_window_still_drops_the_pre_snapshot_age_0_row(
    base_asset_rows: dict[tuple, dict[str, Any]],
) -> None:
    """The unchanged world: markers of 2026-08-01, built as of 2026-08-12.
    Each age 0 asset row of a spending key is read after the marker and
    measured."""
    zero = [row for key, row in base_asset_rows.items() if key[9] == 0]
    assert {row["account_id"] for row in zero} == {1, 2}
    by_day = {(row["account_id"], row["click_date"], row["asset_id"], row["ad_network_type"],
               row["metric_basis"]): row for row in zero}
    for basis in ("PRIMARY", "ALL_CONVERSIONS"):
        assert by_day[(1, DAY_A, 1000, "SEARCH", basis)]["provenance"] == "measured"
        assert by_day[(2, DAY_B, 2000, "SEARCH", basis)]["provenance"] == "measured"
    assert UNKNOWN_SNAPSHOT not in {row["unavailable_reason"] for row in zero}


def test_marker_of_the_local_day_after_the_run_day_is_seen_with_its_reading() -> None:
    """An account ahead of UTC files its reading and its marker one day after
    as_of. Built as of 2026-08-10, the marker of 2026-08-11 counts while the
    reading of that day exists, and is not seen once that reading is gone."""
    as_of = date(2026, 8, 10)
    marker = as_of + timedelta(days=1)
    connection = duckdb.connect()
    _seed_world(connection)
    _build(connection)
    connection.execute(
        "UPDATE first_snapshot SET first_snapshot_date = ?, run_id = 'obs-0811', "
        "set_at = ? WHERE account_id = 1", [marker, datetime(2026, 8, 11, 4)])

    def account_1_age_0(cells: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [row for row in cells if row["grain"] == "asset"
                and row["account_id"] == 1 and row["cohort_day"] == 0]

    seen = _observation_cells(connection, as_of)
    # Every age 0 reading falls before the marker: the rows are pre-snapshot
    # history and stay out, and the older ages are before the first snapshot.
    assert account_1_age_0(seen) == []
    assert {row["unavailable_reason"] for row in seen
            if row["grain"] == "asset" and row["account_id"] == 1
            and row["click_date"] == DAY_A and row["cohort_day"] == 1} == {
                "before first snapshot"}
    connection.execute(
        "DELETE FROM raw_observations WHERE account_id = 1 AND observed_date = ?",
        [marker])
    unseen = account_1_age_0(_observation_cells(connection, as_of))
    assert unseen
    for row in unseen:
        assert row["provenance"] == "unavailable"
        assert row["unavailable_reason"] == UNKNOWN_SNAPSHOT


# --- a success row written for the whole run ----------------------------------


# (marker date, its run, the reason the marker decides). A marker on the first
# reading's eve proves the age 0 cells; one on 2026-08-05 makes that morning's
# reading a seed, which the age 3 cell of DAY_B carries over 2026-08-06.
MARKERS = [
    (DAY_A, "obs-0801", None),
    (date(2026, 8, 5), "obs-0805", "seed only"),
]


def _asset_rows_with_marker(
    marker: date, run_id: str, *, run_level_only: bool,
) -> dict[tuple, dict[str, Any]]:
    connection = duckdb.connect()
    _seed_world(connection)
    connection.execute(
        "UPDATE first_snapshot SET first_snapshot_date = ?, run_id = ?, set_at = ?",
        [marker, run_id, datetime.combine(marker, datetime.min.time()) + timedelta(hours=4)])
    if run_level_only:
        connection.execute("UPDATE stages SET account_id = NULL WHERE stage = 'observe'")
    return _by_key(_build(connection)["asset"])


@pytest.mark.parametrize(("marker", "run_id", "decided"), MARKERS)
def test_run_level_success_row_proves_the_first_snapshot(
    marker: date, run_id: str, decided: str | None,
) -> None:
    """The observe success rows carry no account id, as the run-level row the
    run engine writes once every account's insert succeeded: the marker is
    proven as the observation runs are, and every asset cell is as with the
    per-account rows."""
    expected = _asset_rows_with_marker(marker, run_id, run_level_only=False)
    rows = _asset_rows_with_marker(marker, run_id, run_level_only=True)
    assert set(rows) == set(expected)
    for key, row in rows.items():
        assert {name: row[name] for name in CELL_COLUMNS} == {
            name: expected[key][name] for name in CELL_COLUMNS}, key
    reasons = {row["unavailable_reason"] for row in expected.values()}
    assert UNKNOWN_SNAPSHOT not in reasons
    if decided is not None:
        assert decided in reasons
    else:
        assert any(key[9] == 0 and row["provenance"] == "measured"
                   for key, row in expected.items())


# --- a day the asset performance table lacks ------------------------------------

LOS_ANGELES = "America/Los_Angeles"


@pytest.fixture
def zoned_build(monkeypatch: pytest.MonkeyPatch) -> None:
    """The shared harness reads TIMESTAMP(observed_date, time_zone) as the
    date's UTC midnight, since its other fixtures are UTC. Here DuckDB
    computes the account's local midnight as BigQuery does."""
    translate = spend_days._duckdb_sql

    def zoned(sql: str, **params: Any) -> str:
        return translate(sql, **params).replace(
            "CAST(observed_date AS TIMESTAMP)",
            "CAST(timezone(COALESCE(time_zone, 'UTC'), CAST(observed_date AS TIMESTAMP)) "
            "AT TIME ZONE 'UTC' AS TIMESTAMP)")

    monkeypatch.setattr(spend_days, "_duckdb_sql", zoned)


def _local_midnight_utc(day: date) -> datetime:
    """Midnight in Los Angeles in August (UTC-7), as a UTC timestamp."""
    return datetime.combine(day, datetime.min.time()) + timedelta(hours=7)


def test_zone_of_a_day_missing_from_the_asset_table(zoned_build: None) -> None:
    """Account 1 reports in Los Angeles and the asset performance table lacks
    DAY_A, which the asset-group table has. The asset cells of DAY_A come from
    the readings alone and still take the account's zone, and each
    asset-group cell takes one zone."""
    connection = duckdb.connect()
    _seed_world(connection)
    for grain in ("campaign", "asset_group", "asset"):
        connection.execute(
            f"UPDATE int_performance_{grain} SET time_zone = ? WHERE account_id = 1",
            [LOS_ANGELES])
    connection.execute(
        "DELETE FROM int_performance_asset WHERE account_id = 1 AND date = ?", [DAY_A])
    _build(connection)
    cells = _rows(connection, """
        SELECT * FROM int_observation_cells
        WHERE account_id = 1 AND click_date = DATE '2026-08-01'
          AND source_refresh_date IS NOT NULL""")
    assert {row["grain"] for row in cells} == {"asset", "asset_group"}
    for row in cells:
        assert row["observed_through"] == _local_midnight_utc(
            row["source_refresh_date"]), row
    assert len(_by_key([row for row in cells if row["grain"] == "asset_group"])) == len(
        [row for row in cells if row["grain"] == "asset_group"])
    mart = _rows(connection, """
        SELECT observed_through, source_refresh_date FROM mart_cohort_asset
        WHERE account_id = 1 AND click_date = DATE '2026-08-01'
          AND source_refresh_date IS NOT NULL""")
    assert mart
    for row in mart:
        assert row["observed_through"] == _local_midnight_utc(row["source_refresh_date"])


def test_asset_group_cells_take_one_zone_when_the_asset_day_is_missing(
    zoned_build: None,
) -> None:
    """Account 2 reports in Los Angeles; the asset performance table lacks its
    DAY_B rows. Each of its asset-group cells is read at local midnight, the
    same on every build."""
    for _ in range(3):
        connection = duckdb.connect()
        _seed_world(connection)
        connection.execute(
            "DELETE FROM int_performance_asset WHERE account_id = 2 AND date = ?", [DAY_B])
        _build(connection)
        cells = _rows(connection, """
            SELECT * FROM int_observation_cells
            WHERE account_id = 2 AND source_refresh_date IS NOT NULL""")
        assert cells and {row["grain"] for row in cells} == {"asset_group"}
        for row in cells:
            assert row["observed_through"] == _local_midnight_utc(
                row["source_refresh_date"]), row
