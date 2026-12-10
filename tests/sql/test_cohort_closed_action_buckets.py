"""Aggregate rungs over actions with different windows, and lag rows that
carry nothing on a basis.

Each test runs the rendered production chain in DuckDB on a small invented
world (one account, one campaign, one asset group, one asset):
int_lookback_windows, int_lag_prefix, int_observation_cells, the three cohort
marts, publish_reporting and the reconciliation assertion.

- A 30-day action and a 20-day action on one click day. The 20-day action
  reports its conversion in Google's 14 to 21 day bucket, which ends after
  its own window. PRIMARY and ALL_CONVERSIONS count that bucket from the age
  at which the 20-day window has closed; at age 14 it is not counted yet.
- The same under a reporting window of 30 days with a 45-day action, and the
  same beside an action without a known window.
- A spending key whose converting action has no lag row while another
  primary action's lag row carries all-conversions only: its PRIMARY ages are
  unavailable, as for a key with no lag row at all. The same holds for a key
  without cost, and a key without a volume row keeps its lag rows' zero.

Every id, date and figure here is invented.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any

import duckdb
import pytest

from harness import (
    MANIFEST_PATH,
    create_table,
    duckdb_sql,
    insert_query,
    render_inputs,
    rows,
    step,
)
from pmax_pack.runner import load_manifest, render
from test_cohort_fixture import _temporary_query

AS_OF = date(2026, 8, 20)
WINDOW_START = AS_OF - timedelta(days=100)
LOADED = datetime(2026, 8, 20, 3, 0)
LADDER = (1, 7, 14, 21, 30)
GROUP, ASSET = 100, 1000
LONG, SHORT, QUIET = 501, 502, 504

VOLUME_COLUMNS = [
    ("run_id", "VARCHAR"), ("loaded_at", "TIMESTAMP"), ("date", "DATE"),
    ("account_id", "BIGINT"), ("campaign_id", "BIGINT"),
    ("asset_group_id", "BIGINT"), ("asset_id", "BIGINT"),
    ("field_type", "VARCHAR"), ("ad_network_type", "VARCHAR"),
    ("impressions", "BIGINT"), ("clicks", "BIGINT"), ("cost_micros", "BIGINT"),
    ("conversions", "DOUBLE"), ("conversions_value", "DOUBLE"),
    ("all_conversions", "DOUBLE"), ("all_conversions_value", "DOUBLE"),
]
GRAIN_DROP = {"campaign": {"asset_group_id", "asset_id", "field_type"},
              "asset_group": {"asset_id", "field_type"}, "asset": set()}
PERFORMANCE_EXTRA = [
    ("metric_basis", "VARCHAR"), ("conversion_action_id", "BIGINT"),
    ("conversion_action_resource_name", "VARCHAR"), ("conversion_action_name", "VARCHAR"),
    ("network_impressions", "BIGINT"), ("network_clicks", "BIGINT"),
    ("network_cost", "DECIMAL(38,9)"), ("network_conversions", "DOUBLE"),
    ("network_conversions_value", "DOUBLE"), ("network_all_conversions", "DOUBLE"),
    ("network_all_conversions_value", "DOUBLE"), ("action_conversions", "DOUBLE"),
    ("action_conversions_value", "DOUBLE"), ("time_zone", "VARCHAR"),
]
LAG_COLUMNS = [
    ("run_id", "VARCHAR"), ("loaded_at", "TIMESTAMP"), ("account_id", "BIGINT"),
    ("campaign_id", "BIGINT"), ("asset_group_id", "BIGINT"), ("date", "DATE"),
    ("ad_network_type", "VARCHAR"), ("conversion_action", "VARCHAR"),
    ("conversion_action_name", "VARCHAR"), ("conversion_lag_bucket", "VARCHAR"),
    ("conversions", "DOUBLE"), ("conversions_value", "DOUBLE"),
    ("all_conversions", "DOUBLE"), ("all_conversions_value", "DOUBLE"),
]
CONV_COLUMNS = [
    ("run_id", "VARCHAR"), ("loaded_at", "TIMESTAMP"), ("date", "DATE"),
    ("account_id", "BIGINT"), ("campaign_id", "BIGINT"), ("asset_group_id", "BIGINT"),
    ("ad_network_type", "VARCHAR"), ("conversion_action", "VARCHAR"),
    ("conversions", "DOUBLE"), ("conversions_value", "DOUBLE"),
]
ENTITY_COLUMNS = [
    ("snapshot_date", "DATE"), ("account_id", "BIGINT"),
    ("conversion_action_id", "BIGINT"), ("conversion_action_name", "VARCHAR"),
    ("status", "VARCHAR"), ("click_through_lookback_window_days", "BIGINT"),
    ("include_in_conversions_metric", "BOOLEAN"), ("inferred_removed", "BOOLEAN"),
    ("source_run_id", "VARCHAR"), ("primary_for_goal", "BOOLEAN"),
]
OBSERVATION_COLUMNS = [
    ("run_id", "VARCHAR"), ("observed_date", "DATE"), ("account_id", "BIGINT"),
    ("click_date", "DATE"), ("lag", "BIGINT"), ("grain", "VARCHAR"),
    ("campaign_id", "BIGINT"), ("asset_group_id", "BIGINT"), ("asset_id", "BIGINT"),
    ("field_type", "VARCHAR"), ("ad_network_type", "VARCHAR"),
    ("metric_basis", "VARCHAR"), ("conversion_action", "VARCHAR"),
    ("conversion_action_name", "VARCHAR"), ("conversions", "DOUBLE"),
    ("conversions_value", "DOUBLE"),
]
STAGE_COLUMNS = [("run_id", "VARCHAR"), ("account_id", "BIGINT"), ("stage", "VARCHAR"),
                 ("status", "VARCHAR"), ("event_ts", "TIMESTAMP")]
MARKER_COLUMNS = [("account_id", "BIGINT"), ("first_snapshot_date", "DATE"),
                  ("run_id", "VARCHAR"), ("set_at", "TIMESTAMP")]
BASE = {"account_id": 1, "campaign_id": 10, "ad_network_type": "SEARCH",
        "loaded_at": LOADED}


def _resource(action: int) -> str:
    return f"customers/1/conversionActions/{action}"


def _lag(click: date, action: int, bucket: str, conversions: float, value: float,
         all_conversions: float | None = None,
         all_value: float | None = None) -> dict[str, Any]:
    return {**BASE, "run_id": "lag-run", "date": click,
            "conversion_action": _resource(action),
            "conversion_action_name": f"Action {action}",
            "conversion_lag_bucket": bucket, "conversions": conversions,
            "conversions_value": value,
            "all_conversions": conversions if all_conversions is None else all_conversions,
            "all_conversions_value": value if all_value is None else all_value}


def _snapshot(action: int, window: int | None, *, flag: bool = True) -> dict[str, Any]:
    return {"snapshot_date": WINDOW_START, "account_id": 1,
            "conversion_action_id": action, "conversion_action_name": f"Action {action}",
            "status": "ENABLED", "click_through_lookback_window_days": window,
            "include_in_conversions_metric": flag, "inferred_removed": False,
            "source_run_id": "entity-run", "primary_for_goal": None}


def _put(connection: duckdb.DuckDBPyConnection, name: str,
         columns: list[tuple[str, str]], records: list[dict[str, Any]]) -> None:
    names = [column for column, _ in columns]
    create_table(connection, name, columns,
                 [tuple(record.get(column) for column in names) for record in records])


def _seed(connection: duckdb.DuckDBPyConnection, *, click: date,
          lag: list[dict[str, Any]], conv: dict[int, tuple[float, float]],
          volume: tuple[float, float, float, float] | None,
          snapshots: list[dict[str, Any]], cost_micros: int = 40_000_000) -> None:
    """One click day with cost at every grain. The asset-group tables repeat
    the campaign rows for the one asset group; the asset reports no
    conversion and has no observation. Without a volume tuple no grain has a
    volume row."""
    count, value, all_count, all_value = volume or (0.0, 0.0, 0.0, 0.0)
    volume_row = {**BASE, "run_id": "volume-run", "date": click, "impressions": 100,
                  "clicks": 5, "cost_micros": cost_micros, "conversions": count,
                  "conversions_value": value, "all_conversions": all_count,
                  "all_conversions_value": all_value}
    conv_rows = [{**BASE, "run_id": "conv-run", "date": click,
                  "conversion_action": _resource(action), "conversions": figures[0],
                  "conversions_value": figures[1]} for action, figures in conv.items()]
    volumes = [volume_row] if volume is not None else []
    tables = {
        "campaign": (volumes, lag, conv_rows),
        "asset_group": ([{**row, "asset_group_id": GROUP} for row in volumes],
                        [{**row, "asset_group_id": GROUP} for row in lag],
                        [{**row, "asset_group_id": GROUP} for row in conv_rows]),
        "asset": ([{**row, "asset_group_id": GROUP, "asset_id": ASSET,
                    "field_type": "HEADLINE", "conversions": 0.0,
                    "conversions_value": 0.0, "all_conversions": 0.0,
                    "all_conversions_value": 0.0} for row in volumes], [], []),
    }
    for grain, (volumes, lags, convs) in tables.items():
        columns = [column for column in VOLUME_COLUMNS if column[0] not in GRAIN_DROP[grain]]
        _put(connection, f"volume_{grain}", columns, volumes)
        performance = [{
            **row, "metric_basis": "NETWORK", "network_impressions": row["impressions"],
            "network_clicks": row["clicks"], "network_cost": row["cost_micros"] / 1e6,
            "network_conversions": row["conversions"],
            "network_conversions_value": row["conversions_value"],
            "network_all_conversions": row["all_conversions"],
            "network_all_conversions_value": row["all_conversions_value"],
            "time_zone": "UTC",
        } for row in volumes] + [{
            **row, "metric_basis": "CONVERSION_ACTION",
            "conversion_action_id": int(row["conversion_action"].rsplit("/", 1)[1]),
            "conversion_action_resource_name": row["conversion_action"],
            "conversion_action_name": "Action",
            "action_conversions": row["conversions"],
            "action_conversions_value": row["conversions_value"], "time_zone": "UTC",
        } for row in convs]
        performance_columns = [column for column in columns if column[0] in {
            "date", "account_id", "campaign_id", "asset_group_id", "asset_id",
            "field_type", "ad_network_type"}] + PERFORMANCE_EXTRA
        _put(connection, f"int_performance_{grain}", performance_columns, performance)
        connection.execute(f'CREATE VIEW "mart_performance_{grain}" AS '
                           f'SELECT * FROM "int_performance_{grain}"')
        if grain != "asset":
            lag_columns = [column for column in LAG_COLUMNS
                           if grain != "campaign" or column[0] != "asset_group_id"]
            conv_columns = [column for column in CONV_COLUMNS
                            if grain != "campaign" or column[0] != "asset_group_id"]
            _put(connection, f"lag_{grain}", lag_columns, lags)
            _put(connection, f"conv_{grain}", conv_columns, convs)
    _put(connection, "int_entities_conversion_action", ENTITY_COLUMNS, snapshots)
    _put(connection, "raw_observations", OBSERVATION_COLUMNS, [])
    _put(connection, "stages", STAGE_COLUMNS, [])
    _put(connection, "first_snapshot", MARKER_COLUMNS, [])


def _inputs(reporting_window_days: int, ladder: tuple[int, ...] = LADDER):
    return render_inputs(as_of=AS_OF, window_start=WINDOW_START, cohort_days=list(ladder),
                         reporting_window_days=reporting_window_days, run_id="closed-run")


def _build(connection: duckdb.DuckDBPyConnection, reporting_window_days: int,
           ladder: tuple[int, ...] = LADDER) -> dict[str, list[dict[str, Any]]]:
    """Run the chain and publish; return the published campaign and
    asset-group cohort rows."""
    manifest = load_manifest(MANIFEST_PATH)
    config, ctx = _inputs(reporting_window_days, ladder)
    params = {"as_of": AS_OF, "run_id": "closed-run"}

    def materialize(step_name: str, target: str) -> None:
        connection.execute(f'CREATE TABLE "{target}" AS ' + duckdb_sql(
            insert_query(manifest, config, ctx, step_name, target), params))

    materialize("build_int_lookback_windows", "int_lookback_windows")
    connection.execute('CREATE TABLE "lag_prefix_cells" AS ' + duckdb_sql(
        _temporary_query(manifest, config, ctx, "int_lag_prefix", "lag_prefix_cells"),
        params))
    materialize("int_lag_prefix", "int_lag_prefix_campaign")
    materialize("int_lag_prefix", "int_lag_prefix_asset_group")
    materialize("build_int_observation_cells", "int_observation_cells")
    for grain in ("campaign", "asset_group", "asset"):
        materialize(f"build_mart_cohort_{grain}", f"mart_cohort_{grain}")
    published = {}
    for grain in ("campaign", "asset_group"):
        materialize("publish_reporting", f"cohort_{grain}")
        published[grain] = rows(connection, f'SELECT * FROM "cohort_{grain}"')
    return published


def _reconciliation(connection: duckdb.DuckDBPyConnection,
                    reporting_window_days: int) -> dict[str, Any]:
    config, ctx = _inputs(reporting_window_days)
    sql = render(step(load_manifest(MANIFEST_PATH), "assert_cohort_reconciliation"),
                 config, ctx)
    return rows(connection, duckdb_sql(sql, {"as_of": AS_OF, "run_id": "closed-run"}))[0]


def _cells(published_rows: list[dict[str, Any]], basis: str,
           action: int | None = None) -> dict[int, dict[str, Any]]:
    resource = None if action is None else _resource(action)
    return {row["cohort_day"]: row for row in published_rows
            if row["metric_basis"] == basis
            and row["conversion_action_resource_name"] == resource}


def _figures(cell: dict[str, Any]) -> tuple[float, float]:
    return cell["cohorted_conversions"], cell["cohorted_value"]


# The 30-day (or 45-day, or windowless) action reports 2 conversions worth 90
# on the click day; the 20-day action reports 1 worth 50 in the 14 to 21 day
# bucket. Google's click-day total is 3 worth 140.
def _two_window_world(click: date, long_window: int | None,
                      ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    lag = [_lag(click, LONG, "LESS_THAN_ONE_DAY", 2.0, 90.0),
           _lag(click, SHORT, "FOURTEEN_TO_TWENTY_ONE_DAYS", 1.0, 50.0)]
    snapshots = [_snapshot(SHORT, 20)]
    if long_window is not None:
        snapshots.append(_snapshot(LONG, long_window))
    return lag, snapshots


@pytest.fixture(scope="module")
def two_windows() -> tuple[duckdb.DuckDBPyConnection, dict[str, list[dict[str, Any]]]]:
    click = date(2026, 7, 18)
    lag, snapshots = _two_window_world(click, 30)
    connection = duckdb.connect(":memory:", config={"threads": 1})
    _seed(connection, click=click, lag=lag, conv={LONG: (2.0, 90.0), SHORT: (1.0, 50.0)},
          volume=(3.0, 140.0, 3.0, 140.0), snapshots=snapshots)
    return connection, _build(connection, 90)


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
@pytest.mark.parametrize("basis", ["PRIMARY", "ALL_CONVERSIONS"])
def test_aggregate_rungs_count_a_closed_shorter_action_bucket_from_its_window_on(
    two_windows, grain: str, basis: str,
) -> None:
    _, published = two_windows
    cells = _cells(published[grain], basis)
    assert set(cells) == set(LADDER)
    assert cells[30]["is_window_rung"] and cells[30]["window_days"] == 30
    for age in (1, 7, 14):
        assert _figures(cells[age]) == (2.0, 90.0), (age, cells[age])
    for age in (21, 30):
        assert _figures(cells[age]) == (3.0, 140.0), (age, cells[age])
    for cell in cells.values():
        assert cell["provenance"] == "measured" and cell["maturity"] == "complete", cell


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
def test_named_action_rows_keep_their_own_window(two_windows, grain: str) -> None:
    """The 20-day action ends at its D20 window rung, which reads its
    click-day total; its D14 holds nothing yet. The 30-day action holds its
    first-day bucket at every age."""
    _, published = two_windows
    short = _cells(published[grain], "CONVERSION_ACTION", SHORT)
    assert set(short) == {1, 7, 14, 20}
    assert short[20]["is_window_rung"]
    assert _figures(short[20]) == (1.0, 50.0)
    assert _figures(short[14]) == (0.0, 0.0)
    long = _cells(published[grain], "CONVERSION_ACTION", LONG)
    assert set(long) == set(LADDER)
    assert all(_figures(cell) == (2.0, 90.0) for cell in long.values())


def test_reconciliation_passes_when_the_final_rung_holds_the_closed_bucket(
    two_windows,
) -> None:
    connection, _ = two_windows
    result = _reconciliation(connection, 90)
    assert result["passed"] is True, result["detail"]
    assert "window-rung totals that do not reconcile: 0 " in result["detail"]


@pytest.fixture(scope="module")
def capped() -> tuple[duckdb.DuckDBPyConnection, dict[str, list[dict[str, Any]]]]:
    """Reporting window 30; the long action has a 45-day window, so the
    aggregate key ends on a D30 rung capped by the reporting window."""
    click = date(2026, 7, 22)
    lag, snapshots = _two_window_world(click, 45)
    connection = duckdb.connect(":memory:", config={"threads": 1})
    _seed(connection, click=click, lag=lag, conv={LONG: (2.0, 90.0), SHORT: (1.0, 50.0)},
          volume=(3.0, 140.0, 3.0, 140.0), snapshots=snapshots)
    return connection, _build(connection, 30)


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
@pytest.mark.parametrize("basis", ["PRIMARY", "ALL_CONVERSIONS"])
def test_capped_aggregate_rung_holds_the_closed_shorter_action_bucket(
    capped, grain: str, basis: str,
) -> None:
    _, published = capped
    cells = _cells(published[grain], basis)
    assert set(cells) == set(LADDER)
    assert cells[30]["window_provenance"] == "capped by reporting window"
    assert _figures(cells[14]) == (2.0, 90.0)
    assert _figures(cells[21]) == (3.0, 140.0)
    assert _figures(cells[30]) == (3.0, 140.0)
    assert cells[30]["provenance"] == "measured"


def test_reconciliation_fails_a_capped_rung_without_the_closed_shorter_action_bucket(
    capped,
) -> None:
    connection, _ = capped
    assert _reconciliation(connection, 30)["passed"] is True
    cell = ("WHERE metric_basis = 'PRIMARY' AND cohort_day = 30 "
            "AND conversion_action_resource_name IS NULL")
    connection.execute(
        f"UPDATE mart_cohort_campaign SET cohorted_conversions = 2.0, "
        f"cohorted_value = 90.0 {cell}")
    try:
        result = _reconciliation(connection, 30)
        assert result["passed"] is False, result["detail"]
        assert result["observed"] == 1
        assert "window-rung totals that do not reconcile: 1 " in result["detail"]
    finally:
        connection.execute(
            f"UPDATE mart_cohort_campaign SET cohorted_conversions = 3.0, "
            f"cohorted_value = 140.0 {cell}")


@pytest.fixture(scope="module")
def unknown_member() -> tuple[duckdb.DuckDBPyConnection, dict[str, list[dict[str, Any]]]]:
    """The long action has no settings snapshot, so its window and the
    aggregate keys' windows are unknown."""
    click = date(2026, 7, 18)
    lag, snapshots = _two_window_world(click, None)
    connection = duckdb.connect(":memory:", config={"threads": 1})
    _seed(connection, click=click, lag=lag, conv={LONG: (2.0, 90.0), SHORT: (1.0, 50.0)},
          volume=(3.0, 140.0, 3.0, 140.0), snapshots=snapshots)
    return connection, _build(connection, 90)


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
@pytest.mark.parametrize("basis", ["PRIMARY", "ALL_CONVERSIONS"])
def test_unknown_window_aggregate_counts_the_closed_shorter_action_bucket(
    unknown_member, grain: str, basis: str,
) -> None:
    _, published = unknown_member
    cells = _cells(published[grain], basis)
    assert set(cells) == set(LADDER)
    for cell in cells.values():
        assert cell["window_days"] is None and not cell["is_window_rung"], cell
        assert cell["provenance"] == "measured", cell
    assert _figures(cells[14]) == (2.0, 90.0)
    assert _figures(cells[21]) == (3.0, 140.0)
    assert _figures(cells[30]) == (3.0, 140.0)


def test_reconciliation_checks_each_rung_of_a_key_without_a_known_window(
    unknown_member,
) -> None:
    connection, _ = unknown_member
    valid = _reconciliation(connection, 90)
    assert valid["passed"] is True, valid["detail"]
    cell =("WHERE metric_basis = 'ALL_CONVERSIONS' AND cohort_day = 21 "
            "AND conversion_action_resource_name IS NULL")
    connection.execute(
        f"UPDATE mart_cohort_asset_group SET cohorted_conversions = 2.0, "
        f"cohorted_value = 90.0 {cell}")
    try:
        result = _reconciliation(connection, 90)
        assert result["passed"] is False, result["detail"]
        assert result["observed"] == 1
        assert "their rungs that differ from the source buckets: 1;" in result["detail"]
    finally:
        connection.execute(
            f"UPDATE mart_cohort_asset_group SET cohorted_conversions = 3.0, "
            f"cohorted_value = 140.0 {cell}")
    assert "their rungs that differ from the source buckets: 0;" in valid["detail"]


# The converting action has no lag row. A second action, primary by its
# settings flag, has a lag row with all-conversions only.
def _quiet_primary_connection(volume: tuple[float, float, float, float] | None,
                              conv: dict[int, tuple[float, float]], *,
                              cost_micros: int = 40_000_000, quiet_window: int = 30,
                              ) -> tuple[duckdb.DuckDBPyConnection,
                                         dict[str, list[dict[str, Any]]]]:
    click = date(2026, 7, 18)
    connection = duckdb.connect(":memory:", config={"threads": 1})
    _seed(connection, click=click,
          lag=[_lag(click, QUIET, "TWO_TO_THREE_DAYS", 0.0, 0.0, 1.0, 10.0)],
          conv=conv, volume=volume, cost_micros=cost_micros,
          snapshots=[_snapshot(LONG, 30), _snapshot(QUIET, quiet_window)])
    return connection, _build(connection, 90)


def _quiet_primary_world(volume: tuple[float, float, float, float],
                         conv: dict[int, tuple[float, float]],
                         ) -> dict[str, list[dict[str, Any]]]:
    return _quiet_primary_connection(volume, conv)[1]


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
def test_primary_lag_rows_carrying_nothing_beside_reported_conversions_are_unavailable(
    grain: str,
) -> None:
    published = _quiet_primary_world((2.0, 90.0, 3.0, 100.0),
                                     {LONG: (2.0, 90.0), QUIET: (0.0, 0.0)})
    cells = _cells(published[grain], "PRIMARY")
    assert set(cells) == set(LADDER)
    for cell in cells.values():
        assert cell["provenance"] == "unavailable", cell
        assert cell["unavailable_reason"] == "no lag row for reported conversions", cell
        assert cell["cohorted_conversions"] is None and cell["cohorted_value"] is None
        assert cell["maturity"] is None
        assert float(cell["click_day_cost"]) == pytest.approx(40.0)
    # The all-conversions lag row carries a figure: that basis keeps its
    # prefixes, which hold less than the click-day total.
    every = _cells(published[grain], "ALL_CONVERSIONS")
    assert _figures(every[1]) == (0.0, 0.0)
    assert all(_figures(every[age]) == (1.0, 10.0) for age in (7, 14, 21, 30))


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
def test_primary_lag_rows_carrying_nothing_beside_a_reported_zero_stay_measured_zero(
    grain: str,
) -> None:
    published = _quiet_primary_world((0.0, 0.0, 1.0, 10.0), {QUIET: (0.0, 0.0)})
    cells = _cells(published[grain], "PRIMARY")
    assert set(cells) == set(LADDER)
    for cell in cells.values():
        assert cell["provenance"] == "measured", cell
        assert _figures(cell) == (0.0, 0.0)


# The same lag row on a key without cost. Its lag rows give it rows, and its
# volume row is read on each basis as for a key that spent. The volume row
# reports 2 primary conversions worth 90 and the all-conversions the lag row
# holds, and no conversion row names the converting action, so every other
# window rung reconciles.
@pytest.fixture(scope="module")
def zero_cost_reported() -> tuple[duckdb.DuckDBPyConnection,
                                  dict[str, list[dict[str, Any]]]]:
    return _quiet_primary_connection((2.0, 90.0, 1.0, 10.0), {QUIET: (0.0, 0.0)},
                                     cost_micros=0)


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
def test_zero_cost_primary_lag_rows_carrying_nothing_beside_reported_conversions_are_unavailable(
    zero_cost_reported, grain: str,
) -> None:
    _, published = zero_cost_reported
    cells = _cells(published[grain], "PRIMARY")
    assert set(cells) == set(LADDER)
    for cell in cells.values():
        assert cell["provenance"] == "unavailable", cell
        assert cell["unavailable_reason"] == "no lag row for reported conversions", cell
        assert cell["cohorted_conversions"] is None and cell["cohorted_value"] is None
        assert float(cell["click_day_cost"]) == pytest.approx(0.0)
    every = _cells(published[grain], "ALL_CONVERSIONS")
    assert all(_figures(every[age]) == (1.0, 10.0) for age in (7, 14, 21, 30))


def test_reconciliation_passes_the_zero_cost_key_with_unavailable_primary_cells(
    zero_cost_reported,
) -> None:
    connection, _ = zero_cost_reported
    result = _reconciliation(connection, 90)
    assert result["passed"] is True, result["detail"]
    assert "window-rung totals that do not reconcile: 0 " in result["detail"]
    # The PRIMARY window rung at each grain is counted apart, not compared.
    assert "unavailable window cells excluded: 2" in result["detail"]


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
def test_zero_cost_primary_lag_rows_carrying_nothing_beside_a_reported_zero_stay_measured_zero(
    grain: str,
) -> None:
    _, published = _quiet_primary_connection((0.0, 0.0, 1.0, 10.0), {QUIET: (0.0, 0.0)},
                                             cost_micros=0)
    cells = _cells(published[grain], "PRIMARY")
    assert set(cells) == set(LADDER)
    for cell in cells.values():
        assert cell["provenance"] == "measured", cell
        assert _figures(cell) == (0.0, 0.0)


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
@pytest.mark.parametrize("window", [30, 25])
def test_lag_rows_carrying_nothing_without_a_volume_row_keep_their_zero(
    grain: str, window: int,
) -> None:
    """No volume row reports a figure against the key, so its lag rows are
    read as they are. A window of 30 days is a lag bucket boundary and every
    rung holds the lag rows' zero; a 25-day window rung reads the click-day
    total, which has no row. Without a performance row the key is not
    published, so the cohort mart rows are read."""
    connection, _ = _quiet_primary_connection(None, {QUIET: (0.0, 0.0)},
                                              quiet_window=window)
    cells = {row["cohort_day"]: row for row in rows(
        connection, f"SELECT * FROM mart_cohort_{grain} WHERE metric_basis = 'PRIMARY'")}
    assert set(cells) == {age for age in LADDER if age <= window} | {window}
    for age, cell in cells.items():
        if age == 25:
            assert cell["provenance"] == "unavailable", cell
            assert cell["unavailable_reason"] == "no total row for the conversion window"
        else:
            assert cell["provenance"] == "measured", cell
            assert _figures(cell) == (0.0, 0.0)


# The 20-day action reports 1 conversion worth 50 in the 21 to 30 day bucket,
# which starts after its window (the window on record is shorter than the one
# Google counted with). Google reported the conversion, so the aggregate holds
# it once that bucket has ended.
@pytest.fixture(scope="module")
def bucket_after_window() -> tuple[duckdb.DuckDBPyConnection, dict[str, list[dict[str, Any]]]]:
    click = date(2026, 7, 18)
    lag = [_lag(click, LONG, "LESS_THAN_ONE_DAY", 2.0, 90.0),
           _lag(click, SHORT, "TWENTY_ONE_TO_THIRTY_DAYS", 1.0, 50.0)]
    connection = duckdb.connect(":memory:", config={"threads": 1})
    _seed(connection, click=click, lag=lag, conv={LONG: (2.0, 90.0), SHORT: (1.0, 50.0)},
          volume=(3.0, 140.0, 3.0, 140.0),
          snapshots=[_snapshot(SHORT, 20), _snapshot(LONG, 30)])
    return connection, _build(connection, 90)


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
@pytest.mark.parametrize("basis", ["PRIMARY", "ALL_CONVERSIONS"])
def test_aggregate_rungs_count_a_bucket_after_the_action_window_once_it_has_ended(
    bucket_after_window, grain: str, basis: str,
) -> None:
    _, published = bucket_after_window
    cells = _cells(published[grain], basis)
    for age in (1, 7, 14, 21):
        assert _figures(cells[age]) == (2.0, 90.0), (age, cells[age])
    assert _figures(cells[30]) == (3.0, 140.0), cells[30]


def test_reconciliation_passes_when_the_final_rung_holds_the_bucket_after_the_window(
    bucket_after_window,
) -> None:
    connection, _ = bucket_after_window
    result = _reconciliation(connection, 90)
    assert result["passed"] is True, result


# A 30-day action reports 2 conversions worth 90 on the click day; a 7-day
# action reports 1 worth 50 in the 7 to 8 day bucket, which starts at its
# window's end (an engaged-view conversion, counted under a window the
# action's settings do not show). Google's click-day total is 3 worth 140.
@pytest.fixture(scope="module")
def bucket_at_window_end() -> tuple[duckdb.DuckDBPyConnection, dict[str, list[dict[str, Any]]]]:
    click = date(2026, 7, 18)
    lag = [_lag(click, LONG, "LESS_THAN_ONE_DAY", 2.0, 90.0),
           _lag(click, SHORT, "SEVEN_TO_EIGHT_DAYS", 1.0, 50.0)]
    connection = duckdb.connect(":memory:", config={"threads": 1})
    _seed(connection, click=click, lag=lag, conv={LONG: (2.0, 90.0), SHORT: (1.0, 50.0)},
          volume=(3.0, 140.0, 3.0, 140.0),
          snapshots=[_snapshot(SHORT, 7), _snapshot(LONG, 30)])
    return connection, _build(connection, 90)


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
def test_named_final_rung_holds_a_bucket_at_or_after_its_window(
    bucket_at_window_end, grain: str,
) -> None:
    """The 7-day action's D7 window rung holds what Google reports for it with
    a known lag; its D1 keeps the prefix rule."""
    _, published = bucket_at_window_end
    short = _cells(published[grain], "CONVERSION_ACTION", SHORT)
    assert set(short) == {1, 7}
    assert short[7]["is_window_rung"] and short[7]["window_days"] == 7
    assert _figures(short[1]) == (0.0, 0.0)
    assert _figures(short[7]) == (1.0, 50.0), short[7]
    assert short[7]["provenance"] == "measured" and short[7]["maturity"] == "complete"
    long = _cells(published[grain], "CONVERSION_ACTION", LONG)
    assert set(long) == set(LADDER)
    assert all(_figures(cell) == (2.0, 90.0) for cell in long.values())


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
@pytest.mark.parametrize("basis", ["PRIMARY", "ALL_CONVERSIONS"])
def test_aggregate_rungs_keep_the_prefix_rule_beside_a_bucket_after_a_window(
    bucket_at_window_end, grain: str, basis: str,
) -> None:
    """The 7 to 8 day bucket counts on the aggregate once it has ended; the
    D30 window rung holds both actions."""
    _, published = bucket_at_window_end
    cells = _cells(published[grain], basis)
    assert set(cells) == set(LADDER)
    assert [age for age, cell in cells.items() if cell["is_window_rung"]] == [30]
    for age in (1, 7):
        assert _figures(cells[age]) == (2.0, 90.0), (age, cells[age])
    for age in (14, 21, 30):
        assert _figures(cells[age]) == (3.0, 140.0), (age, cells[age])


def test_reconciliation_passes_when_a_named_final_rung_holds_a_bucket_after_its_window(
    bucket_at_window_end,
) -> None:
    connection, _ = bucket_at_window_end
    result = _reconciliation(connection, 90)
    assert result["passed"] is True, result["detail"]
    assert result["observed"] == 0
    assert "window-rung totals that do not reconcile: 0 " in result["detail"]


# Reporting window 30 and a 45-day action with 2 conversions worth 90 on the
# click day and 1 worth 50 in the 30 to 45 day bucket. The D30 rung is capped
# by the reporting window, not a final rung: the action's window goes on, and
# the rung keeps the prefix rule.
@pytest.fixture(scope="module")
def capped_with_a_later_bucket() -> tuple[duckdb.DuckDBPyConnection,
                                          dict[str, list[dict[str, Any]]]]:
    click = date(2026, 7, 22)
    lag = [_lag(click, LONG, "LESS_THAN_ONE_DAY", 2.0, 90.0),
           _lag(click, LONG, "THIRTY_TO_FORTY_FIVE_DAYS", 1.0, 50.0)]
    connection = duckdb.connect(":memory:", config={"threads": 1})
    _seed(connection, click=click, lag=lag, conv={LONG: (3.0, 140.0)},
          volume=(3.0, 140.0, 3.0, 140.0), snapshots=[_snapshot(LONG, 45)])
    return connection, _build(connection, 30)


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
@pytest.mark.parametrize("basis, action", [("PRIMARY", None), ("ALL_CONVERSIONS", None),
                                           ("CONVERSION_ACTION", LONG)])
def test_capped_rung_keeps_the_prefix_rule(
    capped_with_a_later_bucket, grain: str, basis: str, action: int | None,
) -> None:
    _, published = capped_with_a_later_bucket
    cells = _cells(published[grain], basis, action)
    assert set(cells) == set(LADDER)
    assert cells[30]["is_window_rung"]
    assert cells[30]["window_provenance"] == "capped by reporting window"
    assert cells[30]["provenance"] == "measured"
    assert _figures(cells[30]) == (2.0, 90.0), cells[30]


def test_reconciliation_passes_a_capped_rung_without_the_later_bucket(
    capped_with_a_later_bucket,
) -> None:
    connection, _ = capped_with_a_later_bucket
    result = _reconciliation(connection, 30)
    assert result["passed"] is True, result["detail"]
    assert result["observed"] == 0
