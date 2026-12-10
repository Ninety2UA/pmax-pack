"""Spending days with no conversions reach every cohort table.

One invented account world runs through the rendered production chain in
DuckDB: int_lookback_windows, int_lag_prefix, int_observation_cells, the three
cohort marts and publish_reporting. scripts/number_check.py then reads the
published tables the way it reads BigQuery. Every id, date and figure here is
invented.
"""
from __future__ import annotations

import importlib.util
import sys
from dataclasses import replace
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pytest

from pmax_pack.runner import load_manifest, render
from test_cohort_fixture import (
    DEFAULT_COHORT_DAYS,
    MANIFEST_PATH,
    _create_as,
    _create_table,
    _duckdb_sql,
    _insert_query,
    _render_inputs,
    _rows,
    _step,
    _temporary_query,
)

PRODUCT_ROOT = Path(__file__).parents[2]

DAY_A = date(2026, 8, 1)   # conversions on SEARCH, spend without conversions on YOUTUBE
DAY_B = date(2026, 8, 2)   # spend everywhere, no conversion anywhere in the account
DAY_C = date(2026, 8, 3)   # a value-only lag bucket from a flag-false action
AS_OF = date(2026, 8, 12)
WINDOW_START = date(2026, 7, 15)
MISSED_MORNING = date(2026, 8, 6)
LOADED = datetime(2026, 8, 12, 3)

PURCHASE = "customers/1/conversionActions/501"
STORE_VISIT = "customers/1/conversionActions/502"
LEAD = "customers/1/conversionActions/503"

# (account, campaign, asset_group, asset) -> cost per (day, network). One asset
# per asset group, so asset cost equals asset-group cost. Asset group 100 on
# DAY_C YOUTUBE and asset group 102 on DAY_B report a zero cost row: they are
# not spending keys.
ENTITIES = {
    100: (1, 10, 100, 1000),
    101: (1, 10, 101, 1001),
    102: (1, 10, 102, 1002),
    200: (2, 20, 200, 2000),
}
COSTS = {
    (DAY_A, "SEARCH"): {100: "60", 101: "40"},
    (DAY_A, "YOUTUBE"): {100: "25", 101: "15"},
    (DAY_B, "SEARCH"): {100: "30.1", 101: "19.9", 102: "0", 200: "33.3"},
    (DAY_B, "YOUTUBE"): {100: "0.1", 101: "0.2"},
    (DAY_C, "SEARCH"): {100: "70", 101: "30"},
    (DAY_C, "YOUTUBE"): {100: "0", 101: "12"},
}
# Lag buckets per asset group: (day, network, action, bucket, conversions, value).
# Fractional FLOAT64 figures whose sums depend on the order they are added in.
LAG = {
    100: [(DAY_A, "SEARCH", PURCHASE, "LESS_THAN_ONE_DAY", 1.1, 35.1),
          (DAY_A, "SEARCH", PURCHASE, "TWO_TO_THREE_DAYS", 0.6, 18.3),
          (DAY_C, "SEARCH", LEAD, "THREE_TO_FOUR_DAYS", 0.0, 3.3)],
    101: [(DAY_A, "SEARCH", PURCHASE, "LESS_THAN_ONE_DAY", 0.2, 24.9),
          (DAY_A, "SEARCH", PURCHASE, "TWO_TO_THREE_DAYS", 0.1, 11.7),
          (DAY_C, "SEARCH", LEAD, "THREE_TO_FOUR_DAYS", 0.0, 1.7)],
}
# Account 2 reports in a timezone behind UTC: its family A load of 03:00 UTC
# falls on the previous local day.
TIME_ZONES = {1: "UTC", 2: "America/Los_Angeles"}
BUCKET_DAY = {"LESS_THAN_ONE_DAY": 1, "TWO_TO_THREE_DAYS": 3, "THREE_TO_FOUR_DAYS": 4}
# The asset with no observation at all: present on the performance side only.
UNOBSERVED = (DAY_B, 1001, "YOUTUBE")
ACTION_NAMES = {PURCHASE: "Purchase", STORE_VISIT: "Store visit", LEAD: "Lead"}


def _number_check():
    if "number_check" in sys.modules:
        return sys.modules["number_check"]
    spec = importlib.util.spec_from_file_location(
        "number_check", PRODUCT_ROOT / "scripts" / "number_check.py",
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules["number_check"] = module
    spec.loader.exec_module(module)
    return module


def _micros(cost: str) -> int:
    return int(round(float(cost) * 1_000_000))


def _group_lag(group: int, day: date, network: str) -> list[tuple]:
    return [row for row in LAG.get(group, []) if row[0] == day and row[1] == network]


def _group_totals(group: int, day: date, network: str) -> tuple[float, float]:
    rows = _group_lag(group, day, network)
    return sum(row[4] for row in rows), sum(row[5] for row in rows)


def _seed_world(
    connection: duckdb.DuckDBPyConnection,
    *,
    entity_rows: list[tuple] | None = None,
    primary_for_goal: dict[int, bool] | None = None,
) -> None:
    volume_columns = [
        ("run_id", "VARCHAR"), ("loaded_at", "TIMESTAMP"), ("date", "DATE"),
        ("account_id", "BIGINT"), ("campaign_id", "BIGINT"),
        ("asset_group_id", "BIGINT"), ("asset_id", "BIGINT"),
        ("field_type", "VARCHAR"), ("ad_network_type", "VARCHAR"),
        ("impressions", "BIGINT"), ("clicks", "BIGINT"), ("cost_micros", "BIGINT"),
        ("conversions", "DOUBLE"), ("conversions_value", "DOUBLE"),
        ("all_conversions", "DOUBLE"), ("all_conversions_value", "DOUBLE"),
    ]
    grains = {
        "campaign": ["asset_group_id", "asset_id", "field_type"],
        "asset_group": ["asset_id", "field_type"],
        "asset": [],
    }
    performance_extra = [
        ("metric_basis", "VARCHAR"), ("conversion_action_id", "BIGINT"),
        ("conversion_action_resource_name", "VARCHAR"),
        ("conversion_action_name", "VARCHAR"),
        ("network_impressions", "BIGINT"), ("network_clicks", "BIGINT"),
        ("network_cost", "DECIMAL(38,9)"), ("network_conversions", "DOUBLE"),
        ("network_conversions_value", "DOUBLE"),
        ("network_all_conversions", "DOUBLE"),
        ("network_all_conversions_value", "DOUBLE"),
        ("action_conversions", "DOUBLE"), ("action_conversions_value", "DOUBLE"),
        ("time_zone", "VARCHAR"),
    ]
    for grain, dropped in grains.items():
        columns = [column for column in volume_columns if column[0] not in dropped]
        names = [name for name, _ in columns]
        rows: dict[tuple, dict[str, Any]] = {}
        for (day, network), groups in COSTS.items():
            for group, cost in groups.items():
                account, campaign, asset_group, asset = ENTITIES[group]
                conversions, value = _group_totals(group, day, network)
                key = {"campaign": (day, account, campaign, network),
                       "asset_group": (day, account, campaign, asset_group, network),
                       "asset": (day, account, campaign, asset_group, asset, network)}[grain]
                row = rows.setdefault(key, {
                    "run_id": "volume-run", "loaded_at": LOADED, "date": day,
                    "account_id": account, "campaign_id": campaign,
                    "asset_group_id": asset_group, "asset_id": asset,
                    "field_type": "HEADLINE", "ad_network_type": network,
                    "impressions": 0, "clicks": 0, "cost_micros": 0,
                    "conversions": 0.0, "conversions_value": 0.0,
                    "all_conversions": 0.0, "all_conversions_value": 0.0,
                })
                row["impressions"] += 100
                row["clicks"] += 3
                row["cost_micros"] += _micros(cost)
                for measure, amount in (("conversions", conversions),
                                        ("conversions_value", value),
                                        ("all_conversions", conversions),
                                        ("all_conversions_value", value)):
                    row[measure] += amount
        table = {"campaign": "volume_campaign", "asset_group": "volume_asset_group",
                 "asset": "volume_asset"}[grain]
        _create_table(connection, table, columns,
                      [tuple(row[name] for name in names) for row in rows.values()])
        performance_columns = [
            column for column in columns
            if column[0] in {"date", "account_id", "campaign_id", "asset_group_id",
                             "asset_id", "field_type", "ad_network_type"}
        ] + performance_extra
        performance_names = [name for name, _ in performance_columns]
        performance_rows = []
        for row in rows.values():
            performance_rows.append({
                **row, "metric_basis": "NETWORK", "conversion_action_id": None,
                "conversion_action_resource_name": None, "conversion_action_name": None,
                "network_impressions": row["impressions"], "network_clicks": row["clicks"],
                "network_cost": row["cost_micros"] / 1_000_000,
                "network_conversions": row["conversions"],
                "network_conversions_value": row["conversions_value"],
                "network_all_conversions": row["all_conversions"],
                "network_all_conversions_value": row["all_conversions_value"],
                "action_conversions": None, "action_conversions_value": None,
                "time_zone": TIME_ZONES[row["account_id"]],
            })
        if grain in ("campaign", "asset_group"):
            totals = (_action_totals() if grain == "campaign"
                      else _group_action_totals())
            for key, (conversions, value) in totals.items():
                day, network, action = key[0], key[-2], key[-1]
                performance_rows.append({
                    "date": day, "account_id": 1, "campaign_id": 10,
                    "asset_group_id": key[1] if grain == "asset_group" else None,
                    "ad_network_type": network, "metric_basis": "CONVERSION_ACTION",
                    "conversion_action_id": int(action.rsplit("/", 1)[1]),
                    "conversion_action_resource_name": action,
                    "conversion_action_name": ACTION_NAMES[action],
                    "action_conversions": conversions,
                    "action_conversions_value": value, "time_zone": "UTC",
                })
        performance_table = {"campaign": "int_performance_campaign",
                             "asset_group": "int_performance_asset_group",
                             "asset": "int_performance_asset"}[grain]
        _create_table(connection, performance_table, performance_columns, [
            tuple(row.get(name) for name in performance_names) for row in performance_rows
        ])
    _seed_lag(connection)
    _seed_entities(connection, entity_rows, primary_for_goal)
    _seed_observations(connection)


def _action_totals() -> dict[tuple, tuple[float, float]]:
    totals: dict[tuple, list[float]] = {}
    for rows in LAG.values():
        for day, network, action, _bucket, conversions, value in rows:
            entry = totals.setdefault((day, network, action), [0.0, 0.0])
            entry[0] += conversions
            entry[1] += value
    return {key: (values[0], values[1]) for key, values in totals.items()}


def _group_action_totals() -> dict[tuple, tuple[float, float]]:
    totals: dict[tuple, list[float]] = {}
    for group, rows in LAG.items():
        for day, network, action, _bucket, conversions, value in rows:
            entry = totals.setdefault((day, group, network, action), [0.0, 0.0])
            entry[0] += conversions
            entry[1] += value
    return {key: (values[0], values[1]) for key, values in totals.items()}


def _seed_lag(connection: duckdb.DuckDBPyConnection) -> None:
    lag_columns = [
        ("run_id", "VARCHAR"), ("loaded_at", "TIMESTAMP"),
        ("account_id", "BIGINT"), ("campaign_id", "BIGINT"),
        ("asset_group_id", "BIGINT"), ("date", "DATE"),
        ("ad_network_type", "VARCHAR"), ("conversion_action", "VARCHAR"),
        ("conversion_action_name", "VARCHAR"), ("conversion_lag_bucket", "VARCHAR"),
        ("conversions", "DOUBLE"), ("conversions_value", "DOUBLE"),
        ("all_conversions", "DOUBLE"), ("all_conversions_value", "DOUBLE"),
    ]
    group_rows = [
        ("lag-run", LOADED, 1, 10, group, day, network, action, ACTION_NAMES[action],
         bucket, conversions, value, conversions, value)
        for group, rows in LAG.items()
        for day, network, action, bucket, conversions, value in rows
    ]
    _create_table(connection, "lag_asset_group", lag_columns, group_rows)
    campaign: dict[tuple, list[float]] = {}
    for row in group_rows:
        key = row[5:10]
        entry = campaign.setdefault(key, [0.0, 0.0])
        entry[0] += row[10]
        entry[1] += row[11]
    _create_table(
        connection, "lag_campaign",
        [column for column in lag_columns if column[0] != "asset_group_id"],
        [("lag-run", LOADED, 1, 10, *key, conversions, value, conversions, value)
         for key, (conversions, value) in campaign.items()],
    )
    conv_columns = [
        ("run_id", "VARCHAR"), ("loaded_at", "TIMESTAMP"), ("date", "DATE"),
        ("account_id", "BIGINT"), ("campaign_id", "BIGINT"),
        ("asset_group_id", "BIGINT"), ("ad_network_type", "VARCHAR"),
        ("conversion_action", "VARCHAR"), ("conversions", "DOUBLE"),
        ("conversions_value", "DOUBLE"),
    ]
    group_totals: dict[tuple, list[float]] = {}
    for row in group_rows:
        entry = group_totals.setdefault((row[5], row[4], row[6], row[7]), [0.0, 0.0])
        entry[0] += row[10]
        entry[1] += row[11]
    _create_table(connection, "conv_asset_group", conv_columns, [
        ("conv-run", LOADED, day, 1, 10, group, network, action, conversions, value)
        for (day, group, network, action), (conversions, value) in group_totals.items()
    ])
    _create_table(
        connection, "conv_campaign",
        [column for column in conv_columns if column[0] != "asset_group_id"],
        [("conv-run", LOADED, day, 1, 10, network, action, conversions, value)
         for (day, network, action), (conversions, value) in _action_totals().items()],
    )


def _seed_entities(
    connection: duckdb.DuckDBPyConnection,
    entity_rows: list[tuple] | None,
    primary_for_goal: dict[int, bool] | None,
) -> None:
    """Account 1 has one settings snapshot; account 2 has none (unknown window)."""
    columns = [
        ("snapshot_date", "DATE"), ("account_id", "BIGINT"),
        ("conversion_action_id", "BIGINT"), ("conversion_action_name", "VARCHAR"),
        ("status", "VARCHAR"), ("click_through_lookback_window_days", "BIGINT"),
        ("include_in_conversions_metric", "BOOLEAN"),
        ("inferred_removed", "BOOLEAN"), ("source_run_id", "VARCHAR"),
        ("primary_for_goal", "BOOLEAN"),
    ]
    rows = entity_rows if entity_rows is not None else [
        (DAY_A, 1, 501, "Purchase", "ENABLED", 30, True, False, "entity-run"),
        (DAY_A, 1, 502, "Store visit", "ENABLED", 45, False, False, "entity-run"),
        (DAY_A, 1, 503, "Lead", "ENABLED", 30, False, False, "entity-run"),
        (DAY_A, 1, 504, "Old goal", "HIDDEN", 60, True, False, "entity-run"),
    ]
    rows = [row + ((primary_for_goal or {}).get(row[2]),) for row in rows]
    _create_table(connection, "int_entities_conversion_action", columns, rows)


def _observed_values(
    group: int, click: date, network: str, observed: date, action: str | None = None,
) -> tuple[float, float]:
    """Cumulative reading on a morning: a bucket's conversion is visible once it closed."""
    conversions = value = 0.0
    for _day, _network, name, bucket, count, amount in _group_lag(group, click, network):
        if action is not None and name != action:
            continue
        if observed >= click + timedelta(days=BUCKET_DAY[bucket]):
            conversions += count
            value += amount
    return conversions, value


def _seed_observations(connection: duckdb.DuckDBPyConnection) -> None:
    mornings = [DAY_A + timedelta(days=offset) for offset in range(0, 12)]
    stages = [("obs-0801", account, "observe", "SUCCESS", datetime(2026, 8, 1, 4))
              for account in (1, 2)]
    observations = []
    for morning in mornings[1:]:
        if morning == MISSED_MORNING:
            continue
        run_id = f"obs-{morning:%m%d}"
        stages += [(run_id, account, "observe", "SUCCESS", datetime.combine(morning, datetime.min.time()))
                   for account in (1, 2)]
        for (click, network), groups in COSTS.items():
            if click >= morning:
                continue
            for group, cost in groups.items():
                if float(cost) == 0 or (click, ENTITIES[group][3], network) == UNOBSERVED:
                    continue
                account, campaign, asset_group, asset = ENTITIES[group]
                conversions, value = _observed_values(group, click, network, morning)
                for basis in ("PRIMARY", "ALL_CONVERSIONS"):
                    observations.append((
                        run_id, morning, account, click, (morning - click).days,
                        "asset", campaign, asset_group, asset, "HEADLINE", network,
                        basis, None, None, conversions, value,
                    ))
                    # One asset per group: the asset-group reading is the same.
                    observations.append((
                        run_id, morning, account, click, (morning - click).days,
                        "asset_group", campaign, asset_group, None, None, network,
                        basis, None, None, conversions, value,
                    ))
                for action in sorted({row[2] for row in _group_lag(group, click, network)}):
                    conversions, value = _observed_values(group, click, network, morning, action)
                    observations.append((
                        run_id, morning, account, click, (morning - click).days,
                        "asset_group", campaign, asset_group, None, None, network,
                        "CONVERSION_ACTION", action, ACTION_NAMES[action],
                        conversions, value,
                    ))
    _create_table(
        connection, "stages",
        [("run_id", "VARCHAR"), ("account_id", "BIGINT"), ("stage", "VARCHAR"),
         ("status", "VARCHAR"), ("event_ts", "TIMESTAMP")],
        stages,
    )
    _create_table(
        connection, "first_snapshot",
        [("account_id", "BIGINT"), ("first_snapshot_date", "DATE"), ("run_id", "VARCHAR"),
         ("set_at", "TIMESTAMP")],
        [(1, DAY_A, "obs-0801", datetime(2026, 8, 1, 4)),
         (2, DAY_A, "obs-0801", datetime(2026, 8, 1, 4))],
    )
    _create_table(
        connection, "raw_observations",
        [("run_id", "VARCHAR"), ("observed_date", "DATE"), ("account_id", "BIGINT"),
         ("click_date", "DATE"), ("lag", "BIGINT"), ("grain", "VARCHAR"),
         ("campaign_id", "BIGINT"), ("asset_group_id", "BIGINT"), ("asset_id", "BIGINT"),
         ("field_type", "VARCHAR"), ("ad_network_type", "VARCHAR"),
         ("metric_basis", "VARCHAR"), ("conversion_action", "VARCHAR"),
         ("conversion_action_name", "VARCHAR"), ("conversions", "DOUBLE"),
         ("conversions_value", "DOUBLE")],
        observations,
    )


def _inputs(reporting_window_days: int = 90):
    config, ctx = _render_inputs(AS_OF, DEFAULT_COHORT_DAYS)
    config.reporting_window_days = reporting_window_days
    ctx.window_start = WINDOW_START
    return config, ctx


def _build(
    connection: duckdb.DuckDBPyConnection, *, reporting_window_days: int = 90,
) -> dict[str, list[dict[str, Any]]]:
    """Run the production chain and publish; return the published cohort rows."""
    manifest = load_manifest(MANIFEST_PATH)
    config, ctx = _inputs(reporting_window_days)

    def materialize(step: str, target: str) -> None:
        query = _insert_query(manifest, config, ctx, step, target)
        connection.execute(f'DROP TABLE IF EXISTS "{target}"')
        _create_as(connection, target, _duckdb_sql(query, as_of=AS_OF))

    materialize("build_int_lookback_windows", "int_lookback_windows")
    _create_as(connection, "lag_prefix_cells", _duckdb_sql(_temporary_query(
        manifest, config, ctx, "int_lag_prefix", "lag_prefix_cells"), as_of=AS_OF))
    materialize("int_lag_prefix", "int_lag_prefix_campaign")
    materialize("int_lag_prefix", "int_lag_prefix_asset_group")
    materialize("build_int_observation_cells", "int_observation_cells")
    for grain in ("campaign", "asset_group", "asset"):
        materialize(f"build_mart_cohort_{grain}", f"mart_cohort_{grain}")
    connection.execute("CREATE SCHEMA IF NOT EXISTS raw")
    connection.execute("CREATE SCHEMA IF NOT EXISTS reporting")
    published = {}
    for grain in ("campaign", "asset_group", "asset"):
        table = f"cohort_{grain}"
        query = _insert_query(manifest, config, ctx, "publish_reporting", table)
        connection.execute(f'DROP TABLE IF EXISTS reporting."{table}"')
        connection.execute(
            f'CREATE TABLE reporting."{table}" AS {_duckdb_sql(query, as_of=AS_OF)}'
        )
        published[grain] = _rows(connection, f'SELECT * FROM reporting."{table}"')
        connection.execute(
            f'CREATE OR REPLACE VIEW raw."volume_{grain}" AS SELECT * FROM main."volume_{grain}"'
        )
        connection.execute(
            f'CREATE OR REPLACE VIEW reporting."performance_{grain}" AS '
            f'SELECT * FROM main."int_performance_{grain}"'
        )
        connection.execute(
            f'CREATE OR REPLACE VIEW "mart_performance_{grain}" AS '
            f'SELECT * FROM "int_performance_{grain}"'
        )
    return published


COHORT_ASSERTIONS = (
    "assert_cohort_integrity", "assert_cohort_reconciliation",
    "assert_cross_grain_identity", "assert_cohort_observation_reconciliation",
)


def _assertion(
    connection: duckdb.DuckDBPyConnection, name: str, *,
    reporting_window_days: int = 90, mutate: tuple[str, str] | None = None,
) -> dict[str, Any]:
    config, ctx = _inputs(reporting_window_days)
    sql = render(_step(load_manifest(MANIFEST_PATH), name), config, ctx)
    if mutate is not None:
        # The replaced text must be in the SQL, or the mutated run would
        # check the unchanged statement.
        assert mutate[0] in sql
        sql = sql.replace(*mutate)
    return _rows(connection, _duckdb_sql(sql, as_of=AS_OF))[0]


@pytest.fixture(scope="module")
def world() -> tuple[duckdb.DuckDBPyConnection, dict[str, list[dict[str, Any]]]]:
    connection = duckdb.connect()
    _seed_world(connection)
    return connection, _build(connection)


def _cells(rows, *, day, account=1, network="SEARCH", basis="PRIMARY", **keys):
    return {
        row["cohort_day"]: row for row in rows
        if row["click_date"] == day and row["account_id"] == account
        and row["ad_network_type"] == network and row["metric_basis"] == basis
        and all(row[name] == value for name, value in keys.items())
    }


def test_number_check_spending_keys_and_cost_pass(world) -> None:
    connection, _ = world
    nc = _number_check()
    source = nc.DuckDBSource(connection)
    ds = nc.Datasets(raw="raw", reporting="reporting")
    spending = nc.check_spending_keys(
        source, ds, DAY_A, DAY_C, AS_OF, DEFAULT_COHORT_DAYS, examples=10,
    )
    assert spending.status == "PASS", spending.lines
    for grain, keys in (("campaign", 7), ("asset_group", 12), ("asset", 12)):
        for basis in ("PRIMARY", "ALL_CONVERSIONS"):
            entry = spending.data["grains"][grain][basis]
            assert entry["spending_keys"] == keys, (grain, basis)
            assert entry["missing_keys"] == 0, (grain, basis)
    cost = nc.check_cohort_cost(source, ds, DAY_A, DAY_C, atol=1e-9, rtol=1e-9, examples=10)
    assert cost.status == "PASS", cost.lines


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
def test_spend_day_without_lag_rows_reports_zero_at_every_due_age(world, grain: str) -> None:
    """A volume row with cost and no lag row yields a measured zero per rung."""
    _, published = world
    keys = {} if grain == "campaign" else {"asset_group_id": 100}
    expected_cost = 40 if grain == "campaign" else 25
    for basis in ("PRIMARY", "ALL_CONVERSIONS"):
        cells = _cells(published[grain], day=DAY_A, network="YOUTUBE", basis=basis, **keys)
        assert set(cells) == {1, 3, 5, 7, 14, 30}, basis
        for day, row in cells.items():
            assert float(row["click_day_cost"]) == pytest.approx(expected_cost)
            assert row["cohorted_conversions"] == 0.0
            assert row["cohorted_value"] == 0.0
            assert row["provenance"] == "measured"
            assert row["unavailable_reason"] is None
            assert row["window_days"] == 30
            assert row["window_provenance"] == "observed"
            # Final only from the morning after click date + rung.
            assert row["maturity"] == (
                "complete" if DAY_A + timedelta(days=day) < LOADED.date() else "immature")
        assert cells[30]["cohort_label"] == "D30 window"


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
def test_account_day_without_conversions_takes_window_from_settings(world, grain: str) -> None:
    """ENABLED actions on the snapshot set the window; the HIDDEN 60-day one does not."""
    _, published = world
    keys = {} if grain == "campaign" else {"asset_group_id": 101}
    primary = _cells(published[grain], day=DAY_B, basis="PRIMARY", **keys)
    every = _cells(published[grain], day=DAY_B, basis="ALL_CONVERSIONS", **keys)
    assert set(primary) == {1, 3, 5, 7, 14, 30}
    assert set(every) == {1, 3, 5, 7, 14, 30, 45}
    assert {row["window_days"] for row in primary.values()} == {30}
    assert {row["window_days"] for row in every.values()} == {45}
    assert primary[30]["is_window_rung"] and not every[30]["is_window_rung"]
    assert every[45]["is_window_rung"] and every[45]["cohort_label"] == "D45 window"
    for row in [*primary.values(), *every.values()]:
        assert row["window_provenance"] == "observed"
        assert row["cohorted_conversions"] == 0.0 and row["cohorted_value"] == 0.0
        assert row["observed_through"] == LOADED
        assert row["maturity"] in {"complete", "immature"}


def test_value_only_bucket_lands_in_its_age_on_primary(world) -> None:
    """A flag-false action with count 0 and value > 0 still belongs to PRIMARY."""
    _, published = world
    campaign = _cells(published["campaign"], day=DAY_C)
    assert set(campaign) == {1, 3, 5, 7, 14, 30}
    assert [campaign[day]["cohorted_value"] for day in (1, 3, 5, 7, 14, 30)] == pytest.approx([
        0.0, 0.0, 5.0, 5.0, 5.0, 5.0,
    ])
    assert all(row["cohorted_conversions"] == 0.0 for row in campaign.values())
    groups = {group: _cells(published["asset_group"], day=DAY_C, asset_group_id=group)
              for group in (100, 101)}
    for day in (1, 3, 5, 7):
        assert campaign[day]["cohorted_value"] == pytest.approx(
            groups[100][day]["cohorted_value"] + groups[101][day]["cohorted_value"]
        )


def test_unknown_window_keeps_fixed_ages_without_window_rung(world) -> None:
    """Account 2 has no settings snapshot: the window is unknown, the zero is not."""
    _, published = world
    for grain in ("campaign", "asset_group", "asset"):
        for basis in ("PRIMARY", "ALL_CONVERSIONS"):
            cells = _cells(published[grain], day=DAY_B, account=2, basis=basis)
            expected = {1, 3, 5, 7, 14, 30} if grain != "asset" else {0, 1, 3, 5, 7}
            assert set(cells) == expected, (grain, basis)
            for row in cells.values():
                assert row["window_days"] is None
                assert row["window_provenance"] == "unavailable"
                assert not row["is_window_rung"]
                assert "window" not in row["cohort_label"]
                assert row["provenance"] in {"measured", "carried"}
                assert row["cohorted_conversions"] == 0.0
                assert float(row["click_day_cost"]) == pytest.approx(33.3)


def test_asset_rows_publish_stored_zero_missed_morning_and_one_sided_key(world) -> None:
    """The next-morning zero is measured, a missed morning is carried, and a
    spending asset with no observation keeps its cost with unavailable cells."""
    _, published = world
    rows = published["asset"]
    zero = _cells(rows, day=DAY_B, asset_id=1000)
    assert set(zero) == {0, 1, 3, 5, 7}
    assert zero[0]["provenance"] == "measured"
    assert zero[0]["cohorted_conversions"] == 0.0 and zero[0]["cohorted_value"] == 0.0
    assert zero[0]["observed_through"] == datetime(2026, 8, 3)
    assert zero[3]["provenance"] == "carried"
    assert zero[3]["observed_through"] == datetime(2026, 8, 5)
    assert zero[3]["cohorted_conversions"] == 0.0
    assert {row["window_days"] for row in zero.values()} == {30}
    one_sided = _cells(rows, day=UNOBSERVED[0], network=UNOBSERVED[2], asset_id=UNOBSERVED[1])
    assert set(one_sided) == {0, 1, 3, 5, 7}
    for row in one_sided.values():
        assert row["provenance"] == "unavailable"
        assert row["unavailable_reason"] == "gap exceeded"
        assert row["cohorted_conversions"] is None
        assert float(row["click_day_cost"]) == pytest.approx(0.2)
    # A zero-cost asset key is kept where converting actions set the window,
    # as before; a settings-snapshot window adds spending keys only.
    zero_cost = _cells(rows, day=DAY_C, network="YOUTUBE", asset_id=1000)
    assert zero_cost and {row["window_days"] for row in zero_cost.values()} == {30}
    assert all(float(row["click_day_cost"]) == 0 for row in zero_cost.values())
    assert not [row for row in rows if row["asset_id"] == 1002]
    assert not [row for row in published["asset_group"] if row["asset_group_id"] == 102]


def test_fractional_values_agree_across_grains_in_any_order(world) -> None:
    connection, _ = world
    rows = _rows(connection, """
        SELECT c.click_date, c.ad_network_type, c.metric_basis, c.cohort_day,
          c.click_day_cost AS campaign_cost, c.cohorted_value AS campaign_value,
          (SELECT SUM(g.click_day_cost) FROM reporting.cohort_asset_group AS g
            WHERE g.click_date = c.click_date AND g.account_id = c.account_id
              AND g.campaign_id = c.campaign_id AND g.ad_network_type = c.ad_network_type
              AND g.metric_basis = c.metric_basis AND g.cohort_day = c.cohort_day
              AND g.conversion_action_id IS NOT DISTINCT FROM c.conversion_action_id)
            AS group_cost,
          (SELECT SUM(g.cohorted_value ORDER BY g.asset_group_id DESC)
            FROM reporting.cohort_asset_group AS g
            WHERE g.click_date = c.click_date AND g.account_id = c.account_id
              AND g.campaign_id = c.campaign_id AND g.ad_network_type = c.ad_network_type
              AND g.metric_basis = c.metric_basis AND g.cohort_day = c.cohort_day
              AND g.conversion_action_id IS NOT DISTINCT FROM c.conversion_action_id)
            AS group_value,
          c.cohorted_conversions AS campaign_conversions,
          (SELECT SUM(g.cohorted_conversions ORDER BY g.asset_group_id DESC)
            FROM reporting.cohort_asset_group AS g
            WHERE g.click_date = c.click_date AND g.account_id = c.account_id
              AND g.campaign_id = c.campaign_id AND g.ad_network_type = c.ad_network_type
              AND g.metric_basis = c.metric_basis AND g.cohort_day = c.cohort_day
              AND g.conversion_action_id IS NOT DISTINCT FROM c.conversion_action_id)
            AS group_conversions
        FROM reporting.cohort_campaign AS c
    """)
    assert rows
    for row in rows:
        assert float(row["campaign_cost"]) == pytest.approx(float(row["group_cost"]), abs=1e-9)
        assert row["campaign_value"] == pytest.approx(row["group_value"], abs=1e-9)
        assert row["campaign_conversions"] == pytest.approx(row["group_conversions"], abs=1e-9)
    # 0.2 + 1.1 and 1.1 + 0.2 need not be equal bit for bit; 1.3 within tolerance.
    day_one = next(row for row in rows if row["click_date"] == DAY_A
                   and row["ad_network_type"] == "SEARCH"
                   and row["metric_basis"] == "PRIMARY" and row["cohort_day"] == 1)
    assert day_one["group_conversions"] == pytest.approx(1.3, abs=1e-9)
    youtube_b = [row for row in rows if row["click_date"] == DAY_B
                 and row["ad_network_type"] == "YOUTUBE"]
    assert youtube_b and all(float(row["campaign_cost"]) == pytest.approx(0.3) for row in youtube_b)


def test_conversion_day_rows_keep_their_values(world) -> None:
    """Rows that have conversions keep today's rule: bucket prefixes and windows."""
    _, published = world
    primary = _cells(published["campaign"], day=DAY_A)
    assert set(primary) == {1, 3, 5, 7, 14, 30}
    for day, (conversions, value) in {
        1: (1.3, 60.0), 3: (2.0, 90.0), 5: (2.0, 90.0), 7: (2.0, 90.0),
        14: (2.0, 90.0), 30: (2.0, 90.0),
    }.items():
        assert primary[day]["cohorted_conversions"] == pytest.approx(conversions, abs=1e-9)
        assert primary[day]["cohorted_value"] == pytest.approx(value, abs=1e-9)
    assert {row["window_days"] for row in primary.values()} == {30}
    assert {row["observed_through"] for row in primary.values()} == {LOADED}
    assert {row["provenance"] for row in primary.values()} == {"measured"}
    asset = _cells(published["asset"], day=DAY_A, asset_id=1000)
    assert asset[0]["cohorted_conversions"] == pytest.approx(1.1)
    assert asset[3]["cohorted_conversions"] == pytest.approx(1.7)


@pytest.mark.parametrize("case, expected_primary, expected_all", [
    ("not_primary", 30, 60),
    ("flag", 60, 60),
    ("primary_for_goal", 60, 60),
    ("evidence_only", 60, 60),
    ("hidden_flag", 30, 45),
    ("removed_flag", 30, 45),
    ("inferred_removed", 30, 45),
])
def test_snapshot_primary_set_on_a_day_without_conversions(
    case: str, expected_primary: int, expected_all: int,
) -> None:
    """ENABLED and (legacy flag, primary_for_goal, or primary count or value seen)."""
    base = [
        (DAY_A, 1, 501, "Purchase", "ENABLED", 30, True, False, "entity-run"),
        (DAY_A, 1, 502, "Store visit", "ENABLED", 45, False, False, "entity-run"),
        (DAY_A, 1, 503, "Lead", "ENABLED", 30, False, False, "entity-run"),
    ]
    extra = {
        "not_primary": (DAY_A, 1, 505, "Goal", "ENABLED", 60, False, False, "entity-run"),
        "flag": (DAY_A, 1, 505, "Goal", "ENABLED", 60, True, False, "entity-run"),
        "primary_for_goal": (DAY_A, 1, 505, "Goal", "ENABLED", 60, False, False, "entity-run"),
        "evidence_only": (DAY_A, 1, 503, "Lead", "ENABLED", 60, False, False, "entity-run"),
        "hidden_flag": (DAY_A, 1, 505, "Goal", "HIDDEN", 60, True, False, "entity-run"),
        "removed_flag": (DAY_A, 1, 505, "Goal", "REMOVED", 60, True, False, "entity-run"),
        # A tombstone is never a settings action, whatever its other fields say.
        "inferred_removed": (DAY_A, 1, 505, "Goal", "ENABLED", 60, True, True, "entity-run"),
    }[case]
    rows = [row for row in base if row[2] != extra[2]] + [extra]
    connection = duckdb.connect()
    _seed_world(
        connection, entity_rows=rows,
        primary_for_goal={505: True} if case == "primary_for_goal" else None,
    )
    manifest = load_manifest(MANIFEST_PATH)
    config, ctx = _render_inputs(AS_OF, DEFAULT_COHORT_DAYS)
    ctx.window_start = WINDOW_START
    windows = _rows(connection, _duckdb_sql(_insert_query(
        manifest, config, ctx, "build_int_lookback_windows", "int_lookback_windows"), as_of=AS_OF))
    day_b = {row["metric_basis"]: row for row in windows
             if row["click_date"] == DAY_B and row["account_id"] == 1
             and row["metric_basis"] != "CONVERSION_ACTION"}
    assert day_b["PRIMARY"]["click_through_lookback_window_days"] == expected_primary
    assert day_b["PRIMARY"]["window_provenance"] == "observed"
    assert day_b["PRIMARY"]["source_snapshot_date"] == DAY_A
    assert {row["window_source"] for row in day_b.values()} == {"settings snapshot"}
    assert day_b["ALL_CONVERSIONS"]["click_through_lookback_window_days"] == expected_all
    # A conversion day keeps today's evidence rule: action windows of that day.
    day_a = {row["metric_basis"]: row for row in windows
             if row["click_date"] == DAY_A and row["account_id"] == 1
             and row["metric_basis"] != "CONVERSION_ACTION"}
    assert day_a["PRIMARY"]["click_through_lookback_window_days"] == 30
    assert day_a["ALL_CONVERSIONS"]["click_through_lookback_window_days"] == 30
    assert day_a["PRIMARY"]["source_snapshot_date"] == DAY_A
    assert {row["window_source"] for row in windows
            if row["click_date"] == DAY_A} == {"converting actions"}
    assert not any(row["account_id"] == 2 for row in windows)


def test_snapshot_window_before_first_snapshot_is_assumed_current() -> None:
    second = DAY_C + timedelta(days=4)
    later = [
        (DAY_C, 1, 501, "Purchase", "ENABLED", 30, True, False, "entity-run"),
        (DAY_C, 1, 502, "Store visit", "ENABLED", 45, False, False, "entity-run"),
        (second, 1, 501, "Purchase", "ENABLED", 60, True, False, "entity-later"),
        (second, 1, 502, "Store visit", "ENABLED", 90, False, False, "entity-later"),
    ]
    connection = duckdb.connect()
    _seed_world(connection, entity_rows=later)
    manifest = load_manifest(MANIFEST_PATH)
    config, ctx = _render_inputs(AS_OF, DEFAULT_COHORT_DAYS)
    ctx.window_start = WINDOW_START
    windows = _rows(connection, _duckdb_sql(_insert_query(
        manifest, config, ctx, "build_int_lookback_windows", "int_lookback_windows"), as_of=AS_OF))
    day_b = {row["metric_basis"]: row for row in windows
             if row["click_date"] == DAY_B and row["metric_basis"] != "CONVERSION_ACTION"}
    # The first snapshot, not the later one, stands in for earlier click dates:
    # it gives the provenance and the source snapshot. The windows are those
    # of the later snapshot, whose settings are in force five days after the
    # click and still cover the click day at 60 and 90 days.
    assert day_b["PRIMARY"]["window_provenance"] == "assumed-current"
    assert day_b["PRIMARY"]["click_through_lookback_window_days"] == 60
    assert day_b["ALL_CONVERSIONS"]["click_through_lookback_window_days"] == 90
    assert day_b["ALL_CONVERSIONS"]["source_snapshot_date"] == DAY_C


def test_spend_only_refresh_date_is_the_accounts_local_day(world) -> None:
    """A family A load at 03:00 UTC is the previous day in a timezone behind UTC."""
    connection, _ = world
    rows = _rows(connection, """
        SELECT account_id, source_refresh_date, MIN(maturity) AS maturity
        FROM int_lag_prefix_campaign
        WHERE click_date = DATE '2026-08-02' AND metric_basis = 'PRIMARY'
          AND cohort_day = 14
        GROUP BY account_id, source_refresh_date
    """)
    refresh = {row["account_id"]: row["source_refresh_date"] for row in rows}
    assert refresh == {1: date(2026, 8, 12), 2: date(2026, 8, 11)}
    eleven = _rows(connection, """
        SELECT DISTINCT maturity FROM int_lag_prefix_campaign
        WHERE account_id = 2 AND click_date = DATE '2026-08-02' AND cohort_day = 7
    """)
    assert eleven == [{"maturity": "complete"}]


def test_production_cohort_assertions_pass_on_the_spend_day_world(world) -> None:
    connection, _ = world
    results = {name: _assertion(connection, name) for name in COHORT_ASSERTIONS}
    assert all(result["passed"] is True for result in results.values()), results
    assert results["assert_cohort_observation_reconciliation"]["observed"] == 0
    # Spending asset groups keep their observation cells on a settings-window day
    # and on an unknown-window day, so the reconciliation sees those days.
    group_days = _rows(connection, """
        SELECT DISTINCT account_id, asset_group_id FROM int_observation_cells
        WHERE grain = 'asset_group' AND click_date = DATE '2026-08-02'
          AND cohort_day = 0 AND metric_basis = 'PRIMARY'
    """)
    assert {(row["account_id"], row["asset_group_id"]) for row in group_days} == {
        (1, 100), (1, 101), (2, 200),
    }
    detail = results["assert_cohort_observation_reconciliation"]["detail"]
    assert ", below 0, " in detail and "deeper pairs above: 0;" in detail
    # On that day a first bucket restated above the morning reading is the
    # normal case and only counted; one restated below the reading fails.
    cell = ("WHERE click_date = DATE '2026-08-02' AND asset_group_id = 100 "
            "AND ad_network_type = 'SEARCH' AND metric_basis = 'PRIMARY' AND cohort_day = 1")
    connection.execute(f"UPDATE mart_cohort_asset_group SET cohorted_conversions = 0.5 {cell}")
    try:
        later = _assertion(connection, "assert_cohort_observation_reconciliation")
        assert later["passed"] is True and later["observed"] == 0
        assert ", below 1, " in later["detail"]
    finally:
        connection.execute(f"UPDATE mart_cohort_asset_group SET cohorted_conversions = 0.0 {cell}")
    # The morning-after reading of DAY_A holds 1.1; a first bucket of 0.5 is below it.
    reading_day = cell.replace("2026-08-02", "2026-08-01")
    original = connection.execute(
        f"SELECT cohorted_conversions FROM mart_cohort_asset_group {reading_day}"
    ).fetchone()[0]
    assert original == pytest.approx(1.1)
    connection.execute(
        f"UPDATE mart_cohort_asset_group SET cohorted_conversions = 0.5 {reading_day}"
    )
    try:
        above = _assertion(connection, "assert_cohort_observation_reconciliation")
        assert above["passed"] is False and above["observed"] == 1
    finally:
        connection.execute(
            f"UPDATE mart_cohort_asset_group SET cohorted_conversions = ? {reading_day}",
            [original],
        )


def test_capped_window_with_value_only_bucket_reconciles() -> None:
    """A 45-day flag-false action under a 30-day reporting window: its value-only
    bucket counts for PRIMARY in the prefix and in the reconciliation alike."""
    rows = [
        (DAY_A, 1, 501, "Purchase", "ENABLED", 30, True, False, "entity-run"),
        (DAY_A, 1, 502, "Store visit", "ENABLED", 45, False, False, "entity-run"),
        (DAY_A, 1, 503, "Lead", "ENABLED", 45, False, False, "entity-run"),
    ]
    connection = duckdb.connect()
    _seed_world(connection, entity_rows=rows)
    published = _build(connection, reporting_window_days=30)
    capped = _cells(published["campaign"], day=DAY_C)
    assert capped[30]["window_provenance"] == "capped by reporting window"
    assert capped[30]["cohorted_value"] == pytest.approx(5.0)
    results = {name: _assertion(connection, name, reporting_window_days=30)
               for name in COHORT_ASSERTIONS}
    assert all(result["passed"] is True for result in results.values()), results
    count_only = _assertion(
        connection, "assert_cohort_reconciliation", reporting_window_days=30,
        mutate=("\n    OR COALESCE(conversions_value, 0) != 0\n)", "\n)"),
    )
    assert count_only["passed"] is False


# Cohort checks and loose ends. Each test
# runs the production SQL on a world the pipeline built and fails when the
# defect it names is put back.


def _fresh_world(**seed: Any) -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect()
    _seed_world(connection, **seed)
    _build(connection)
    return connection


def _check(
    connection: duckdb.DuckDBPyConnection, name: str, *,
    cohort_days: list[int] | None = None,
) -> dict[str, Any]:
    config, ctx = _inputs()
    if cohort_days is not None:
        config.cohort_days = cohort_days
    sql = render(_step(load_manifest(MANIFEST_PATH), name), config, ctx)
    return _rows(connection, _duckdb_sql(sql, as_of=AS_OF))[0]


def test_cross_grain_check_covers_published_days_presence_cost_and_noise() -> None:
    connection = _fresh_world()
    base = _check(connection, "assert_cross_grain_identity")
    assert base["passed"] is True and base["observed"] == 0
    assert base["detail"].endswith("different windows: 0")
    day_a = ("WHERE click_date = DATE '2026-08-01' AND asset_group_id = 100 "
             "AND ad_network_type = 'SEARCH' AND metric_basis = 'PRIMARY' AND cohort_day = 1")
    # A difference in the last bits of a FLOAT64 sum is no difference.
    connection.execute(
        f"UPDATE mart_cohort_asset_group SET cohorted_value = cohorted_value + 1e-12 {day_a}"
    )
    assert _check(connection, "assert_cross_grain_identity")["passed"] is True
    # A click day older than the largest rung is still a published day.
    connection.execute(
        "UPDATE mart_cohort_asset_group "
        f"SET cohorted_conversions = cohorted_conversions + 0.5 {day_a}"
    )
    shifted = _check(connection, "assert_cross_grain_identity", cohort_days=[0, 1])
    assert shifted["passed"] is False
    assert "cells with differing numbers: 1;" in shifted["detail"]
    connection.execute(
        "UPDATE mart_cohort_asset_group "
        f"SET cohorted_conversions = cohorted_conversions - 0.5 {day_a}"
    )
    # Presence before numbers: a zero campaign cell with no asset-group cell.
    connection.execute(
        "DELETE FROM mart_cohort_asset_group WHERE click_date = DATE '2026-08-02' "
        "AND account_id = 1 AND ad_network_type = 'YOUTUBE' "
        "AND metric_basis = 'PRIMARY' AND cohort_day = 1"
    )
    missing = _check(connection, "assert_cross_grain_identity")
    assert missing["passed"] is False
    assert "campaign cells without asset-group cells: 1;" in missing["detail"]
    # Click-day cost per key.
    connection.execute(
        "UPDATE mart_cohort_asset_group SET click_day_cost = click_day_cost + 1 "
        "WHERE click_date = DATE '2026-08-03' AND asset_group_id = 101 "
        "AND ad_network_type = 'SEARCH'"
    )
    cost = _check(connection, "assert_cross_grain_identity")
    assert "keys with differing click-day cost: 1;" in cost["detail"]


def test_cross_grain_check_leaves_out_rows_of_different_final_windows(monkeypatch) -> None:
    """Asset group 101 also converts a 45-day action: the campaign and that
    group end on D45, asset group 100 on D30. D30 and D45 are left out, the
    ages below 30 hold."""
    monkeypatch.setitem(LAG, 101, LAG[101] + [
        (DAY_A, "SEARCH", STORE_VISIT, "TWO_TO_THREE_DAYS", 0.3, 9.0),
    ])
    connection = _fresh_world()
    windows = {row["asset_group_id"]: row["window_days"] for row in _rows(connection, """
        SELECT DISTINCT asset_group_id, window_days FROM mart_cohort_asset_group
        WHERE click_date = DATE '2026-08-01' AND ad_network_type = 'SEARCH'
          AND metric_basis = 'ALL_CONVERSIONS'""")}
    assert windows == {100: 30, 101: 45}
    result = _check(connection, "assert_cross_grain_identity")
    assert result["passed"] is True, result
    assert result["detail"].endswith("different windows: 4")
    assert _check(connection, "assert_cohort_reconciliation")["passed"] is True


def test_cross_grain_check_leaves_out_the_shortest_window_rung(monkeypatch) -> None:
    """Asset group 100 converts a 7-day action only, and Google reports one of
    its conversions in the 7 to 8 day bucket. Asset group 101 also converts a
    30-day action, so it and the campaign end on D30. D7 is asset group 100's
    final rung and holds that conversion; the campaign's D7 is an age on the
    way to D30 and holds what was reported by day 7. The ages below 7 are
    compared, D7 and the ages after it are left out."""
    monkeypatch.setitem(BUCKET_DAY, "SEVEN_TO_EIGHT_DAYS", 8)
    monkeypatch.setitem(LAG, 100, LAG[100] + [
        (DAY_A, "SEARCH", PURCHASE, "SEVEN_TO_EIGHT_DAYS", 0.4, 12.0),
    ])
    monkeypatch.setitem(LAG, 101, LAG[101] + [
        (DAY_A, "SEARCH", STORE_VISIT, "TWO_TO_THREE_DAYS", 0.3, 9.0),
    ])
    connection = _fresh_world(entity_rows=[
        (DAY_A, 1, 501, "Purchase", "ENABLED", 7, True, False, "entity-run"),
        (DAY_A, 1, 502, "Store visit", "ENABLED", 30, False, False, "entity-run"),
        (DAY_A, 1, 503, "Lead", "ENABLED", 30, False, False, "entity-run"),
    ])
    day_seven = {row["asset_group_id"]: row for row in _rows(connection, """
        SELECT asset_group_id, window_days, is_window_rung, cohorted_conversions
        FROM mart_cohort_asset_group
        WHERE click_date = DATE '2026-08-01' AND ad_network_type = 'SEARCH'
          AND metric_basis = 'ALL_CONVERSIONS' AND cohort_day = 7""")}
    assert {group: (row["window_days"], row["is_window_rung"])
            for group, row in day_seven.items()} == {100: (7, True), 101: (30, False)}
    campaign = _rows(connection, """
        SELECT cohorted_conversions FROM mart_cohort_campaign
        WHERE click_date = DATE '2026-08-01' AND ad_network_type = 'SEARCH'
          AND metric_basis = 'ALL_CONVERSIONS' AND cohort_day = 7""")[0]
    assert day_seven[100]["cohorted_conversions"] == pytest.approx(2.1)
    assert day_seven[101]["cohorted_conversions"] == pytest.approx(0.6)
    assert campaign["cohorted_conversions"] == pytest.approx(2.3)
    result = _check(connection, "assert_cross_grain_identity")
    assert result["passed"] is True, result
    assert "cells with differing numbers: 0;" in result["detail"]
    assert result["detail"].endswith("different windows: 6")
    assert _check(connection, "assert_cohort_reconciliation")["passed"] is True


def test_cohort_reconciliation_checks_presence_and_cost_before_numbers() -> None:
    connection = _fresh_world()
    assert _check(connection, "assert_cohort_reconciliation")["passed"] is True
    # A spending key with no conversion loses its ALL_CONVERSIONS rows: the
    # numbers still agree (zero against zero), the presence check does not.
    connection.execute(
        "DELETE FROM mart_cohort_asset_group WHERE click_date = DATE '2026-08-02' "
        "AND asset_group_id = 100 AND ad_network_type = 'YOUTUBE' "
        "AND metric_basis = 'ALL_CONVERSIONS'"
    )
    missing = _check(connection, "assert_cohort_reconciliation")
    assert missing["passed"] is False and missing["observed"] == 1
    assert "spending keys without PRIMARY or ALL_CONVERSIONS rows: 1;" in missing["detail"]
    connection.execute(
        "UPDATE mart_cohort_campaign SET click_day_cost = click_day_cost + 1 "
        "WHERE click_date = DATE '2026-08-03' AND ad_network_type = 'SEARCH'"
    )
    cost = _check(connection, "assert_cohort_reconciliation")
    assert "keys with differing click-day cost: 1;" in cost["detail"]
    # The window rung of a day older than the largest rung is compared too.
    connection.execute(
        "UPDATE mart_cohort_campaign SET cohorted_conversions = cohorted_conversions + 1 "
        "WHERE click_date = DATE '2026-08-01' AND ad_network_type = 'SEARCH' "
        "AND metric_basis = 'PRIMARY' AND is_window_rung"
    )
    shifted = _check(connection, "assert_cohort_reconciliation", cohort_days=[0, 1])
    assert "window-rung totals that do not reconcile: 1 " in shifted["detail"]


def test_reconciliation_reads_a_full_total_rung_without_adding_unknown_lag(
    monkeypatch,
) -> None:
    """A 28-day window is no bucket boundary, so its rung reads the whole
    performance total, which already holds the unknown-lag conversion."""
    monkeypatch.setitem(LAG, 100, LAG[100] + [
        (DAY_A, "SEARCH", PURCHASE, "UNKNOWN", 0.2, 6.0),
    ])
    monkeypatch.setitem(BUCKET_DAY, "UNKNOWN", 10_000)
    rows = [
        (DAY_A, 1, 501, "Purchase", "ENABLED", 28, True, False, "entity-run"),
        (DAY_A, 1, 502, "Store visit", "ENABLED", 45, False, False, "entity-run"),
        (DAY_A, 1, 503, "Lead", "ENABLED", 30, False, False, "entity-run"),
    ]
    connection = _fresh_world(entity_rows=rows)
    rung = _rows(connection, """
        SELECT cohorted_conversions, unknown_lag_conversions FROM mart_cohort_campaign
        WHERE click_date = DATE '2026-08-01' AND ad_network_type = 'SEARCH'
          AND metric_basis = 'PRIMARY' AND is_window_rung AND cohort_day = 28""")
    assert rung and rung[0]["unknown_lag_conversions"] == pytest.approx(0.2)
    assert rung[0]["cohorted_conversions"] == pytest.approx(2.2)
    result = _check(connection, "assert_cohort_reconciliation")
    assert result["passed"] is True, result


def test_action_without_snapshot_has_an_unavailable_window() -> None:
    """Lead has no snapshot. Its window, and the PRIMARY and
    ALL_CONVERSIONS windows of DAY_C that it feeds, are unknown, not the
    account's largest one; the numbers and the fixed ages stay."""
    rows = [
        (DAY_A, 1, 501, "Purchase", "ENABLED", 30, True, False, "entity-run"),
        (DAY_A, 1, 502, "Store visit", "ENABLED", 45, False, False, "entity-run"),
    ]
    connection = _fresh_world(entity_rows=rows)
    lead = _rows(connection, f"""
        SELECT click_through_lookback_window_days AS window_days, window_provenance
        FROM int_lookback_windows WHERE conversion_action_resource_name = '{LEAD}'""")
    assert lead == [{"window_days": None, "window_provenance": "unavailable"}]
    published = _rows(connection, "SELECT * FROM reporting.cohort_campaign")
    for basis in ("PRIMARY", "ALL_CONVERSIONS", "CONVERSION_ACTION"):
        cells = _cells(published, day=DAY_C, basis=basis)
        assert set(cells) == {1, 3, 5, 7, 14, 30}, basis
        assert {row["window_days"] for row in cells.values()} == {None}
        assert {row["window_provenance"] for row in cells.values()} == {"unavailable"}
        assert [cells[day]["cohorted_value"] for day in (1, 3, 5, 7)] == pytest.approx(
            [0.0, 0.0, 5.0, 5.0])
    assert not _rows(connection, "SELECT 1 FROM int_observation_cells WHERE cohort_day IS NULL")
    for name in COHORT_ASSERTIONS:
        assert _check(connection, name)["passed"] is True, name


def test_snapshot_after_the_run_day_is_not_read() -> None:
    """A rebuild as of AS_OF ignores a snapshot taken after it."""
    later = AS_OF + timedelta(days=2)
    rows = [
        (later, 1, 501, "Purchase", "ENABLED", 30, True, False, "entity-later"),
        (later, 1, 502, "Store visit", "ENABLED", 45, False, False, "entity-later"),
        (later, 1, 503, "Lead", "ENABLED", 30, False, False, "entity-later"),
    ]
    connection = duckdb.connect()
    _seed_world(connection, entity_rows=rows)
    manifest = load_manifest(MANIFEST_PATH)
    config, ctx = _inputs()
    windows = _rows(connection, _duckdb_sql(_insert_query(
        manifest, config, ctx, "build_int_lookback_windows", "int_lookback_windows"), as_of=AS_OF))
    assert windows
    assert {row["window_provenance"] for row in windows} == {"unavailable"}
    assert {row["source_snapshot_date"] for row in windows} == {None}


def test_renamed_action_keeps_the_lookback_name_in_asset_cells() -> None:
    """The asset-group readings and performance rows carry a newer name;
    every cell of the click day takes the lookback table's name."""
    connection = duckdb.connect()
    _seed_world(connection)
    for table, column in (("raw_observations", "conversion_action"),
                          ("int_performance_asset_group", "conversion_action_resource_name")):
        connection.execute(
            f"UPDATE {table} SET conversion_action_name = 'Purchase renamed' "
            f"WHERE {column} = '{PURCHASE}'"
        )
    _build(connection)
    names = _rows(connection, f"""
        SELECT DISTINCT conversion_action_name AS name FROM int_observation_cells
        WHERE conversion_action_resource_name = '{PURCHASE}'""")
    assert names == [{"name": "Purchase"}]


def test_first_snapshot_marker_keeps_its_proof_however_old() -> None:
    """The success row is found near the marker's set_at, not inside a
    window that rolls with the run day; one far from set_at proves nothing."""
    manifest = load_manifest(MANIFEST_PATH)
    config, ctx = _inputs()

    def asset_d0_reasons(connection: duckdb.DuckDBPyConnection) -> set[Any]:
        rows = _rows(connection, _duckdb_sql(_insert_query(
            manifest, config, ctx, "build_int_observation_cells", "int_observation_cells"),
            as_of=AS_OF))
        return {row["unavailable_reason"] for row in rows
                if row["grain"] == "asset" and row["cohort_day"] == 0}

    connection = duckdb.connect()
    _seed_world(connection)
    _build(connection)
    old = datetime(2023, 1, 9, 4)  # more than 37 months before AS_OF
    connection.execute("UPDATE stages SET event_ts = ? WHERE run_id = 'obs-0801'", [old])
    connection.execute("UPDATE first_snapshot SET set_at = ?", [old])
    assert "first snapshot unknown" not in asset_d0_reasons(connection)
    connection.execute("UPDATE first_snapshot SET set_at = ?", [datetime(2026, 8, 1, 4)])
    assert asset_d0_reasons(connection) == {"first snapshot unknown"}


def test_reading_filed_on_the_local_day_after_as_of_is_used() -> None:
    """An account ahead of UTC files its reading on as_of + 1 (local).
    Built as of 08-10, DAY_C's D7 reading of 08-11 lands in its cell."""
    connection = duckdb.connect()
    _seed_world(connection)
    _build(connection)
    manifest = load_manifest(MANIFEST_PATH)
    config, ctx = _inputs()
    as_of = date(2026, 8, 10)
    ctx = replace(ctx, as_of=as_of)
    rows = _rows(connection, _duckdb_sql(_insert_query(
        manifest, config, ctx, "build_int_observation_cells", "int_observation_cells"),
        as_of=as_of))
    d7 = [row for row in rows if row["grain"] == "asset" and row["click_date"] == DAY_C
          and row["asset_id"] == 1000 and row["ad_network_type"] == "SEARCH"
          and row["metric_basis"] == "PRIMARY" and row["cohort_day"] == 7]
    assert len(d7) == 1
    assert d7[0]["provenance"] == "measured"
    assert d7[0]["source_refresh_date"] == as_of + timedelta(days=1)


# A reported zero is a number Google reported, not a fill: only a family A row
# with count 0 and value 0 on a basis turns a missing lag row into zeros.
NO_LAG_ROW = "no lag row for reported conversions"


def _report_conversions_without_lag_rows(connection: duckdb.DuckDBPyConnection) -> None:
    """On DAY_B SEARCH, account 1 reports conversions that no lag row carries.
    Asset group 100: count 1 and value 7 on both bases. Asset group 101: a
    value of 19 with count 0 on PRIMARY, and a reported zero on ALL_CONVERSIONS.
    The campaign row is their sum; the performance marts agree with it."""
    figures = {
        "campaign": ("TRUE", (1.0, 26.0, 1.0, 7.0)),
        "asset_group": ("asset_group_id = 100", (1.0, 7.0, 1.0, 7.0)),
        "asset_group_101": ("asset_group_id = 101", (0.0, 19.0, 0.0, 0.0)),
    }
    for name, (where, (count, value, all_count, all_value)) in figures.items():
        grain = "asset_group" if name.startswith("asset_group") else "campaign"
        day = f"date = DATE '{DAY_B}' AND account_id = 1 AND ad_network_type = 'SEARCH'"
        connection.execute(
            f"UPDATE volume_{grain} SET conversions = ?, conversions_value = ?, "
            f"all_conversions = ?, all_conversions_value = ? WHERE {day} AND {where}",
            [count, value, all_count, all_value],
        )
        connection.execute(
            f"UPDATE int_performance_{grain} SET network_conversions = ?, "
            "network_conversions_value = ?, network_all_conversions = ?, "
            f"network_all_conversions_value = ? WHERE {day} AND {where} "
            "AND metric_basis = 'NETWORK'",
            [count, value, all_count, all_value],
        )


def test_reported_conversions_without_lag_rows_are_unavailable_at_every_age() -> None:
    connection = duckdb.connect()
    _seed_world(connection)
    _report_conversions_without_lag_rows(connection)
    published = _build(connection)
    expected = {
        ("campaign", None, "PRIMARY"): (50.0, {1, 3, 5, 7, 14, 30}),
        ("campaign", None, "ALL_CONVERSIONS"): (50.0, {1, 3, 5, 7, 14, 30, 45}),
        ("asset_group", 100, "PRIMARY"): (30.1, {1, 3, 5, 7, 14, 30}),
        ("asset_group", 100, "ALL_CONVERSIONS"): (30.1, {1, 3, 5, 7, 14, 30, 45}),
        # A value without a count is a reported conversion too.
        ("asset_group", 101, "PRIMARY"): (19.9, {1, 3, 5, 7, 14, 30}),
    }
    for (grain, group, basis), (cost, days) in expected.items():
        keys = {} if group is None else {"asset_group_id": group}
        cells = _cells(published[grain], day=DAY_B, basis=basis, **keys)
        assert set(cells) == days, (grain, group, basis)
        for row in cells.values():
            assert row["provenance"] == "unavailable", (grain, group, basis, row)
            assert row["unavailable_reason"] == NO_LAG_ROW
            assert row["cohorted_conversions"] is None and row["cohorted_value"] is None
            assert row["unknown_lag_conversions"] is None
            assert row["maturity"] is None
            assert float(row["click_day_cost"]) == pytest.approx(cost)
    # A family A row that reports count 0 and value 0 keeps the measured zero.
    reported_zero = _cells(published["asset_group"], day=DAY_B,
                           basis="ALL_CONVERSIONS", asset_group_id=101)
    assert set(reported_zero) == {1, 3, 5, 7, 14, 30, 45}
    for row in reported_zero.values():
        assert row["provenance"] == "measured" and row["unavailable_reason"] is None
        assert row["cohorted_conversions"] == 0.0 and row["cohorted_value"] == 0.0
    for basis in ("PRIMARY", "ALL_CONVERSIONS"):
        other_account = _cells(published["campaign"], day=DAY_B, account=2, basis=basis)
        assert {row["provenance"] for row in other_account.values()} == {"measured"}
    # Keys with lag rows are untouched.
    lagged = _cells(published["campaign"], day=DAY_A, network="SEARCH")
    assert {row["provenance"] for row in lagged.values()} == {"measured"}
    results = {name: _assertion(connection, name) for name in COHORT_ASSERTIONS}
    assert all(result["passed"] is True for result in results.values()), results
    # The campaign cell on ALL_CONVERSIONS is unavailable while asset group 101
    # reports a zero: seven ages have nothing to sum against. The six PRIMARY
    # ages are unavailable on both grains. All are counted apart.
    assert ("cells with an unavailable row on either grain, left out: 13;"
            in results["assert_cross_grain_identity"]["detail"])


def test_account_without_observations_keeps_its_spending_asset_rows() -> None:
    """Account 2 has no observation in the window: its spending asset keeps
    its due rungs with the reported cost, and no reading is invented."""
    connection = duckdb.connect()
    _seed_world(connection)
    connection.execute("DELETE FROM raw_observations WHERE account_id = 2")
    published = _build(connection)
    for basis in ("PRIMARY", "ALL_CONVERSIONS"):
        cells = _cells(published["asset"], day=DAY_B, account=2, basis=basis)
        assert set(cells) == {0, 1, 3, 5, 7}, basis
        for row in cells.values():
            assert row["provenance"] == "unavailable"
            assert row["unavailable_reason"] == "gap exceeded"
            assert row["cohorted_conversions"] is None and row["cohorted_value"] is None
            assert row["maturity"] is None and row["observed_through"] is None
            assert float(row["click_day_cost"]) == pytest.approx(33.3)
    # Account 1 keeps its readings; nothing is carried across accounts.
    kept = _cells(published["asset"], day=DAY_B, asset_id=1000)
    assert kept[0]["provenance"] == "measured"
    results = {name: _assertion(connection, name) for name in COHORT_ASSERTIONS}
    assert all(result["passed"] is True for result in results.values()), results
    # The number check finds every spending asset key on both bases.
    nc = _number_check()
    spending = nc.check_spending_keys(
        nc.DuckDBSource(connection), nc.Datasets(raw="raw", reporting="reporting"),
        DAY_A, DAY_C, AS_OF, DEFAULT_COHORT_DAYS, examples=10,
    )
    for basis in ("PRIMARY", "ALL_CONVERSIONS"):
        assert spending.data["grains"]["asset"][basis]["missing_keys"] == 0, spending.lines
