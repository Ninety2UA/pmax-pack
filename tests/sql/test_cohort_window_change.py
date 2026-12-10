"""A click day's conversion window when the setting changes after the click.

Google counts a conversion whose lag is below the window of the setting in
force at the moment of the conversion. A settings row of snapshot day d may
have come into force on the account's day after the previous row's load, one
day before that row's date at the earliest, and may have stayed in force until
the day after the next row's date. The window of an action for a click day is
the smallest number of days no lag Google may have counted for it reaches.

Each test seeds the one-click-day world of test_cohort_closed_action_buckets
with a settings row of the action for every day from the click date to the
run day, the window changing after the click or not, then reads
int_lookback_windows, or the published cohort tables and the reconciliation
assertion. An uncapped final window rung holds every conversion Google reports
with a known lag, also one in a bucket at or beyond the window.

Every id, date and figure here is invented.
"""
from __future__ import annotations

from datetime import date, timedelta
from typing import Any

import duckdb
import pytest

from harness import MANIFEST_PATH, duckdb_sql, insert_query, render_inputs, rows
from pmax_pack.runner import load_manifest
from test_cohort_closed_action_buckets import (
    AS_OF,
    SHORT,
    _build,
    _cells,
    _figures,
    _lag,
    _reconciliation,
    _seed,
    _snapshot,
)

RUN_AGE = 60
CLICK = AS_OF - timedelta(days=RUN_AGE)
BASES = (("PRIMARY", None), ("ALL_CONVERSIONS", None), ("CONVERSION_ACTION", SHORT))


def _settings(changes: list[tuple[int, int | None]], missing: tuple[int, ...] = (),
              last: int = RUN_AGE) -> list[dict[str, Any]]:
    """One snapshot row of the action for every day from the click date (age
    0) to age `last`, except the ages in `missing`. `changes` lists (age,
    window days), the first at age 0: the rows from that age on show that
    window, until the next change."""
    found = []
    for age in range(last + 1):
        if age in missing:
            continue
        window = [days for start, days in changes if start <= age][-1]
        found.append(dict(_snapshot(SHORT, window), snapshot_date=CLICK + timedelta(days=age),
                          source_run_id=f"settings-{age}"))
    return found


def _seed_converting(connection: duckdb.DuckDBPyConnection,
                     changes: list[tuple[int, int | None]], *,
                     bucket: str = "TWENTY_ONE_TO_THIRTY_DAYS",
                     missing: tuple[int, ...] = (), last: int = RUN_AGE) -> None:
    """The action converts once, worth 50, in Google's lag bucket `bucket`."""
    _seed(connection, click=CLICK,
          lag=[_lag(CLICK, SHORT, bucket, 1.0, 50.0)],
          conv={SHORT: (1.0, 50.0)}, volume=(1.0, 50.0, 1.0, 50.0),
          snapshots=_settings(changes, missing, last))


def _windows(connection: duckdb.DuckDBPyConnection, as_of: date = AS_OF,
             ) -> dict[str, dict[str, Any]]:
    """int_lookback_windows of CLICK rendered as of `as_of`, by metric basis."""
    config, ctx = render_inputs(as_of=as_of, window_start=as_of - timedelta(days=100),
                                cohort_days=[1, 7, 14, 21, 30], run_id="window-run")
    query = insert_query(load_manifest(MANIFEST_PATH), config, ctx,
                         "build_int_lookback_windows", "int_lookback_windows")
    found = rows(connection, duckdb_sql(query, {"as_of": as_of, "run_id": "window-run"}))
    by_basis = {row["metric_basis"]: row for row in found if row["click_date"] == CLICK}
    assert len(by_basis) == len([row for row in found if row["click_date"] == CLICK])
    return by_basis


# --- end to end: the 17-day window lengthened to 30 days on day 8 ---------------


@pytest.fixture(scope="module")
def lengthened() -> tuple[duckdb.DuckDBPyConnection, dict[str, list[dict[str, Any]]]]:
    connection = duckdb.connect(":memory:", config={"threads": 1})
    _seed_converting(connection, [(0, 17), (8, 30)])
    return connection, _build(connection, 90)


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
@pytest.mark.parametrize("basis, action", BASES)
def test_window_lengthened_after_the_click_ends_at_the_new_window_with_the_late_conversion(
    lengthened, grain: str, basis: str, action: int | None,
) -> None:
    """17 days on the click date, 30 from day 8, one conversion on day 24:
    the click day has a 30-day window. No rung sits at D17, every rung below
    30 holds 0, and the D30 window rung holds the conversion."""
    _, published = lengthened
    cells = _cells(published[grain], basis, action)
    assert set(cells) == {1, 7, 14, 21, 30}, cells
    assert {cell["window_days"] for cell in cells.values()} == {30}
    assert [age for age, cell in cells.items() if cell["is_window_rung"]] == [30]
    for age in (1, 7, 14, 21):
        assert _figures(cells[age]) == (0.0, 0.0), (age, cells[age])
    assert _figures(cells[30]) == (1.0, 50.0), cells[30]


def test_reconciliation_passes_with_a_window_lengthened_after_the_click(lengthened) -> None:
    connection, _ = lengthened
    result = _reconciliation(connection, 90)
    assert result["passed"] is True, result["detail"]
    assert result["observed"] == 0
    assert "window-rung totals that do not reconcile: 0 " in result["detail"]


# --- end to end: the 17-day window lengthened to 25 days on day 8 ---------------


@pytest.fixture(scope="module")
def lengthened_off_bucket_end() -> dict[str, list[dict[str, Any]]]:
    connection = duckdb.connect(":memory:", config={"threads": 1})
    _seed_converting(connection, [(0, 17), (8, 25)])
    return _build(connection, 90)


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
@pytest.mark.parametrize("basis, action", BASES)
def test_window_lengthened_to_25_days_puts_the_click_day_total_on_the_d25_window_rung(
    lengthened_off_bucket_end, grain: str, basis: str, action: int | None,
) -> None:
    cells = _cells(lengthened_off_bucket_end[grain], basis, action)
    assert set(cells) == {1, 7, 14, 21, 25}, cells
    assert [age for age, cell in cells.items() if cell["is_window_rung"]] == [25]
    assert _figures(cells[25]) == (1.0, 50.0), cells[25]


# --- end to end: the 90-day window shortened to 30 days on day 31 --------------


@pytest.fixture(scope="module")
def shortened_after_a_bucket_end() -> tuple[duckdb.DuckDBPyConnection,
                                            dict[str, list[dict[str, Any]]]]:
    connection = duckdb.connect(":memory:", config={"threads": 1})
    _seed_converting(connection, [(0, 90), (31, 30)], bucket="THIRTY_TO_FORTY_FIVE_DAYS")
    return connection, _build(connection, 90)


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
@pytest.mark.parametrize("basis, action", BASES)
def test_window_shortened_on_day_31_keeps_the_conversion_of_day_30_on_the_window_rung(
    shortened_after_a_bucket_end, grain: str, basis: str, action: int | None,
) -> None:
    """90 days up to the row of day 30, 30 days from the row of day 31. The
    90-day setting may still be in force on day 32, so a conversion that day
    with a lag up to 33 days counts: Google reports one in the 30 to 45 day
    bucket. The click day has a 33-day window and its D33 rung holds it."""
    _, published = shortened_after_a_bucket_end
    cells = _cells(published[grain], basis, action)
    assert set(cells) == {1, 7, 14, 21, 30, 33}, cells
    assert [age for age, cell in cells.items() if cell["is_window_rung"]] == [33]
    assert _figures(cells[33]) == (1.0, 50.0), cells[33]


def test_reconciliation_passes_with_a_window_shortened_after_a_bucket_end(
    shortened_after_a_bucket_end,
) -> None:
    connection, _ = shortened_after_a_bucket_end
    result = _reconciliation(connection, 90)
    assert result["passed"] is True, result["detail"]
    assert result["observed"] == 0
    assert "window-rung totals that do not reconcile: 0 " in result["detail"]


# --- the final rung holds a conversion in a bucket beyond the window ---------


def _assert_final_rung_holds_it(cells: dict[int, dict[str, Any]], window: int) -> None:
    assert [age for age, cell in cells.items() if cell["is_window_rung"]] == [window]
    assert {cell["window_days"] for cell in cells.values()} == {window}
    final = cells[window]
    assert _figures(final) == (1.0, 50.0), final
    assert final["provenance"] == "measured" and final["maturity"] == "complete", final
    for age, cell in cells.items():
        if age != window:
            assert _figures(cell) == (0.0, 0.0), (age, cell)


def _assert_reconciles(connection: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    result = _reconciliation(connection, 90)
    assert result["passed"] is True, result["detail"]
    assert result["observed"] == 0, result["detail"]
    return result


@pytest.fixture(scope="module")
def one_day_window() -> tuple[duckdb.DuckDBPyConnection, dict[str, list[dict[str, Any]]]]:
    """A steady 1-day window and one conversion in the 1 to 2 day bucket, as
    an engaged-view conversion under its own 3-day window can be."""
    connection = duckdb.connect(":memory:", config={"threads": 1})
    _seed_converting(connection, [(0, 1)], bucket="ONE_TO_TWO_DAYS")
    return connection, _build(connection, 90)


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
@pytest.mark.parametrize("basis, action", BASES)
def test_one_day_window_rung_holds_a_conversion_of_the_next_bucket(
    one_day_window, grain: str, basis: str, action: int | None,
) -> None:
    cells = _cells(one_day_window[1][grain], basis, action)
    assert set(cells) == {1}, cells
    _assert_final_rung_holds_it(cells, 1)


def test_reconciliation_passes_with_a_conversion_after_a_one_day_window(one_day_window) -> None:
    _assert_reconciles(one_day_window[0])


@pytest.fixture(scope="module")
def shortened_to_a_bucket_end() -> tuple[duckdb.DuckDBPyConnection,
                                         dict[str, list[dict[str, Any]]]]:
    """90 days on the click date, 30 from day 28: the 90-day row of day 27 is
    in force up to day 29 at the latest, so the click day's window is 30.
    Google reports one conversion in the 45 to 60 day bucket, as an uploaded
    click conversion of a click made under the 90-day setting can be."""
    connection = duckdb.connect(":memory:", config={"threads": 1})
    _seed_converting(connection, [(0, 90), (28, 30)], bucket="FORTY_FIVE_TO_SIXTY_DAYS")
    return connection, _build(connection, 90)


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
@pytest.mark.parametrize("basis, action", BASES)
def test_window_shortened_to_30_days_keeps_a_later_conversion_on_the_d30_window_rung(
    shortened_to_a_bucket_end, grain: str, basis: str, action: int | None,
) -> None:
    cells = _cells(shortened_to_a_bucket_end[1][grain], basis, action)
    assert set(cells) == {1, 7, 14, 21, 30}, cells
    _assert_final_rung_holds_it(cells, 30)


def test_reconciliation_passes_with_a_conversion_after_a_shortened_window(
    shortened_to_a_bucket_end,
) -> None:
    _assert_reconciles(shortened_to_a_bucket_end[0])


@pytest.fixture(scope="module")
def beyond_window_without_count() -> tuple[duckdb.DuckDBPyConnection,
                                           dict[str, list[dict[str, Any]]]]:
    """The one-day world, its lag row in the 1 to 2 day bucket without a count."""
    connection = duckdb.connect(":memory:", config={"threads": 1})
    _seed(connection, click=CLICK, lag=[_lag(CLICK, SHORT, "ONE_TO_TWO_DAYS", None, 50.0)],
          conv={SHORT: (1.0, 50.0)}, volume=(1.0, 50.0, 1.0, 50.0),
          snapshots=_settings([(0, 1)]))
    return connection, _build(connection, 90)


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
@pytest.mark.parametrize("basis, action", BASES)
def test_final_rung_without_the_count_of_a_later_bucket_is_unavailable(
    beyond_window_without_count, grain: str, basis: str, action: int | None,
) -> None:
    cells = _cells(beyond_window_without_count[1][grain], basis, action)
    assert set(cells) == {1}, cells
    final = cells[1]
    assert final["is_window_rung"]
    assert final["provenance"] == "unavailable", final
    assert final["unavailable_reason"] == "lag row without a number", final
    assert _figures(final) == (None, None) and final["maturity"] is None


def test_reconciliation_excludes_a_final_rung_without_the_count_of_a_later_bucket(
    beyond_window_without_count,
) -> None:
    result = _assert_reconciles(beyond_window_without_count[0])
    assert "unavailable window cells excluded: 6" in result["detail"]


# --- the window table alone --------------------------------------------------


@pytest.mark.parametrize("changes, missing, run_age, expected", [
    pytest.param([(0, 30)], (), None, 30, id="30 unchanged"),
    pytest.param([(0, 17), (8, 30)], (), None, 30, id="17 then 30 from day 8"),
    pytest.param([(0, 17), (8, 25)], (), None, 25, id="17 then 25 from day 8"),
    pytest.param([(0, 30), (6, 10)], (), None, 10, id="30 then 10 from day 6"),
    pytest.param([(0, 30), (10, 10)], (), None, 12, id="30 then 10 from day 10"),
    pytest.param([(0, 30), (20, 10)], (), None, 22, id="30 then 10 from day 20"),
    pytest.param([(0, 30), (22, 10)], (), None, 24, id="30 then 10 from day 22"),
    pytest.param([(0, 90), (31, 30)], (), None, 33, id="90 then 30 from day 31"),
    pytest.param([(0, 90), (28, 30)], (), None, 30, id="90 then 30 from day 28"),
    pytest.param([(0, 30), (15, 7)], (), None, 17, id="30 then 7 from day 15"),
    pytest.param([(0, 30), (11, 7)], (), None, 13, id="30 then 7 from day 11"),
    pytest.param([(0, 10), (15, 30)], (), None, 30, id="10 then 30 from day 15"),
    pytest.param([(0, 10), (32, 30)], (), None, 30, id="10 then 30 from day 32"),
    pytest.param([(0, 10), (33, 30)], (), None, 10, id="10 then 30 from day 33"),
    pytest.param([(0, 10), (40, 30)], (), None, 10, id="10 then 30 from day 40"),
    pytest.param([(0, 30), (6, 10), (15, 20)], (), None, 20,
                 id="30, 10 from day 6, 20 from day 15"),
    pytest.param([(0, 1)], (), None, 1, id="1 unchanged"),
    pytest.param([(0, 90)], (), None, 90, id="90 unchanged"),
    pytest.param([(0, 10), (33, 30)], (32,), None, 30,
                 id="10 then 30 from day 33, no row on day 32"),
    pytest.param([(0, 30), (5, None)], (), None, 30,
                 id="30 then rows without a window from day 5"),
    pytest.param([(0, 17), (8, 30)], (), 5, 17, id="17 then 30 from day 8, run on day 5"),
])
def test_converting_action_window_covers_every_lag_a_setting_in_force_may_have_counted(
    changes: list[tuple[int, int | None]], missing: tuple[int, ...], run_age: int | None,
    expected: int,
) -> None:
    connection = duckdb.connect(":memory:", config={"threads": 1})
    _seed_converting(connection, changes, missing=missing, last=run_age or RUN_AGE)
    as_of = AS_OF if run_age is None else CLICK + timedelta(days=run_age)
    windows = _windows(connection, as_of)
    assert set(windows) == {"PRIMARY", "ALL_CONVERSIONS", "CONVERSION_ACTION"}
    for basis, row in windows.items():
        assert row["click_through_lookback_window_days"] == expected, (basis, row)
        assert row["window_provenance"] == "observed", (basis, row)
        assert row["window_source"] == "converting actions", (basis, row)
        assert row["source_snapshot_date"] == CLICK, (basis, row)


def test_click_date_row_without_a_window_stays_unknown_whatever_a_later_row_holds() -> None:
    connection = duckdb.connect(":memory:", config={"threads": 1})
    _seed_converting(connection, [(0, None), (8, 30)])
    windows = _windows(connection)
    assert set(windows) == {"PRIMARY", "ALL_CONVERSIONS", "CONVERSION_ACTION"}
    for basis, row in windows.items():
        assert row["click_through_lookback_window_days"] is None, (basis, row)
        assert row["window_provenance"] == "unavailable", (basis, row)


@pytest.mark.parametrize("changes, expected", [
    pytest.param([(0, 17), (8, 30)], 30, id="17 then 30 from day 8"),
    pytest.param([(0, 90), (31, 30)], 33, id="90 then 30 from day 31"),
])
def test_day_without_a_converting_action_takes_the_window_of_a_later_setting(
    changes: list[tuple[int, int | None]], expected: int,
) -> None:
    """The click day spends and converts nothing, so its windows come from the
    settings snapshot of the click date, by the same rule."""
    connection = duckdb.connect(":memory:", config={"threads": 1})
    _seed(connection, click=CLICK, lag=[], conv={}, volume=(0.0, 0.0, 0.0, 0.0),
          snapshots=_settings(changes))
    windows = _windows(connection)
    assert set(windows) == {"PRIMARY", "ALL_CONVERSIONS"}
    for basis, row in windows.items():
        assert row["click_through_lookback_window_days"] == expected, (basis, row)
        assert row["window_provenance"] == "observed", (basis, row)
        assert row["window_source"] == "settings snapshot", (basis, row)
        assert row["source_snapshot_date"] == CLICK, (basis, row)


def test_day_without_a_converting_action_stays_unknown_where_the_click_dates_row_has_no_window() -> None:
    connection = duckdb.connect(":memory:", config={"threads": 1})
    _seed(connection, click=CLICK, lag=[], conv={}, volume=(0.0, 0.0, 0.0, 0.0),
          snapshots=_settings([(0, None), (8, 30)]))
    windows = _windows(connection)
    assert set(windows) == {"PRIMARY", "ALL_CONVERSIONS"}
    for basis, row in windows.items():
        assert row["click_through_lookback_window_days"] is None, (basis, row)
        assert row["window_provenance"] == "unavailable", (basis, row)
