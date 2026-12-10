"""number_check.py: published tables against raw data and Google Ads exports.

DuckDB stands in for BigQuery behind the same query interface; every table,
name and figure here is invented.
"""
from __future__ import annotations

import importlib.util
import json
import re
import sys
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

PRODUCT = Path(__file__).resolve().parents[2]


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, PRODUCT / "scripts" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


nc = _load("number_check")

AS_OF = date(2026, 3, 10)
FIRST = date(2026, 3, 1)
LAST = date(2026, 3, 9)
AGES = [0, 1, 3]
CAMPAIGN = "Alpha PMax"
GRAIN_KEYS = {
    "campaign": ["account_id", "campaign_id"],
    "asset_group": ["account_id", "campaign_id", "asset_group_id"],
    "asset": ["account_id", "campaign_id", "asset_group_id", "asset_id", "field_type"],
}
ENTITIES = {
    "campaign": [(1, 10)],
    "asset_group": [(1, 10, 100)],
    "asset": [(1, 10, 100, 1000, "HEADLINE"), (1, 10, 100, 1001, "MARKETING_IMAGE")],
}


def _days():
    day = FIRST
    while day <= LAST:
        yield day
        day += timedelta(days=1)


def _metrics(grain: str, entity: tuple, day: date, network: str) -> dict:
    """Deterministic invented figures; YOUTUBE on odd days spends with no conversions."""
    seed = day.day + (7 if network == "SEARCH" else 3)
    if grain == "asset":
        seed += entity[3] % 7
    spends = network == "SEARCH" or day.day % 2 == 1
    converts = network == "SEARCH" and day.day % 3 != 0
    return {
        "impressions": seed * 100,
        "clicks": seed * 3,
        "cost_micros": seed * 1_250_000 if spends else 0,
        "conversions": (0.1 + 0.2) * seed if converts else 0.0,
        "conversions_value": 1.1 * seed if converts else 0.0,
        "all_conversions": 0.5 * seed if converts else 0.0,
        "all_conversions_value": 2.2 * seed if converts else 0.0,
    }


def _due(grain: str, day: date, age: int) -> bool:
    if grain == "asset":
        return day + timedelta(days=age + 1) <= AS_OF
    return age > 0 and day + timedelta(days=age) <= AS_OF


ACTION = "customers/1/conversionActions/5"
# Lag buckets of a converting day as fractions of its seed:
# (bucket, conversions, value, all conversions, all value). The last bucket
# has an unknown lag and never enters a cohort cell.
LAG_SHARES = (("LESS_THAN_ONE_DAY", 0.1, 0.7, 0.2, 1.3),
              ("TWO_TO_THREE_DAYS", 0.05, 0.3, 0.1, 0.4),
              ("UNKNOWN", 1.0, 1.0, 1.0, 1.0))
BUCKET_UPPER = {"LESS_THAN_ONE_DAY": 1, "TWO_TO_THREE_DAYS": 3}


def _lag_rows(grain: str, entity: tuple, day: date, network: str) -> list[dict]:
    """Latest lag rows of a key, after a stale earlier load of its first bucket."""
    values = _metrics(grain, entity, day, network)
    if not values["conversions"]:
        return []
    seed = day.day + 7
    key = dict(zip(GRAIN_KEYS[grain], entity), date=day, ad_network_type=network, conversion_action=ACTION)
    rows = []
    for bucket, conversions, value, all_conversions, all_value in LAG_SHARES:
        row = {**key, "conversion_lag_bucket": bucket, "conversions": conversions * seed,
               "conversions_value": value * seed, "all_conversions": all_conversions * seed,
               "all_conversions_value": all_value * seed}
        if bucket == "LESS_THAN_ONE_DAY":
            rows.append({**row, "conversions": 2 * row["conversions"], "run_id": "old",
                         "loaded_at": datetime(2026, 3, 1)})
        rows.append({**row, "run_id": "new", "loaded_at": datetime(2026, 3, 10, 3)})
    return rows


def _prefix(lag: list[dict], basis: str, age: int) -> tuple[float, float]:
    count, value = ("all_conversions", "all_conversions_value") if basis == "ALL_CONVERSIONS" else (
        "conversions", "conversions_value")
    rows = [r for r in lag if r["run_id"] == "new" and BUCKET_UPPER.get(r["conversion_lag_bucket"], 99) <= age]
    return sum(r[count] for r in rows), sum(r[value] for r in rows)


def _unknown_lag(lag: list[dict], basis: str) -> tuple[float, float]:
    """The unknown-lag sums of a key's latest lag rows on a basis, as the pipeline publishes them."""
    count, value = ("all_conversions", "all_conversions_value") if basis == "ALL_CONVERSIONS" else (
        "conversions", "conversions_value")
    rows = [r for r in lag if r["run_id"] == "new" and r["conversion_lag_bucket"] not in BUCKET_UPPER]
    return sum(r[count] for r in rows), sum(r[value] for r in rows)


def _conv_rows(lag: list[dict]) -> list[dict]:
    """The raw conversion total of the action: every latest bucket, the unknown lag
    included, so it differs from any prefix; after a stale earlier load."""
    latest = [r for r in lag if r["run_id"] == "new"]
    if not latest:
        return []
    key = {k: v for k, v in latest[0].items() if k not in (
        "conversion_lag_bucket", "conversions", "conversions_value", "all_conversions",
        "all_conversions_value", "run_id", "loaded_at")}
    total = {measure: sum(r[measure] for r in latest)
             for measure in ("conversions", "conversions_value", "all_conversions", "all_conversions_value")}
    return [{**key, **{measure: 2 * figure for measure, figure in total.items()},
             "run_id": "old", "loaded_at": datetime(2026, 3, 1)},
            {**key, **total, "run_id": "new", "loaded_at": datetime(2026, 3, 10, 3)}]


def _reading(row: dict, observed: date, run: str) -> dict:
    """The stored asset observation a cell reads on a morning, from one observe run."""
    seed = row["click_date"].day + row["asset_id"] % 7 + (observed - row["click_date"]).days
    scale = 2 if row["metric_basis"] == "ALL_CONVERSIONS" else 1
    if run.endswith("-a"):
        scale *= 3
    return {"run_id": f"obs-{observed:%m%d}{run}", "observed_date": observed,
            "account_id": row["account_id"], "click_date": row["click_date"], "grain": "asset",
            "campaign_id": row["campaign_id"], "asset_group_id": row["asset_group_id"],
            "asset_id": row["asset_id"], "field_type": row["field_type"],
            "ad_network_type": row["ad_network_type"], "metric_basis": row["metric_basis"],
            "conversion_action": None, "conversions": 0.01 * seed * scale,
            "conversions_value": 0.3 * seed * scale}


ACTION_MEASURES = ("conversions", "conversions_value", "all_conversions", "all_conversions_value")
NO_ACTION_FIGURES = {"conversion_action_resource_name": None,
                     **{f"action_{measure}": None for measure in ACTION_MEASURES}}
NETWORK_FIGURES = ("network_impressions", "network_clicks", "network_cost", "network_conversions",
                   "network_conversions_value", "network_all_conversions", "network_all_conversions_value")


def _world() -> dict:
    """Raw, performance and cohort rows that agree with each other."""
    world = {}
    for grain, entities in ENTITIES.items():
        raw, perf, cohort, lag, observations, conv = [], [], [], [], [], []
        for entity in entities:
            for day in _days():
                for network in ("SEARCH", "YOUTUBE"):
                    values = _metrics(grain, entity, day, network)
                    key_lag = _lag_rows(grain, entity, day, network) if grain != "asset" else []
                    lag += key_lag
                    conv += _conv_rows(key_lag)
                    key = dict(zip(GRAIN_KEYS[grain], entity), date=day, ad_network_type=network)
                    stale = {m: (v * 2 if isinstance(v, (int, float)) else v) for m, v in values.items()}
                    raw.append({**key, **stale, "run_id": "old", "loaded_at": datetime(2026, 3, 1)})
                    raw.append({**key, **values, "run_id": "new", "loaded_at": datetime(2026, 3, 10, 3)})
                    cost = Decimal(values["cost_micros"]) / Decimal(1_000_000)
                    perf.append({**key, "campaign_name": CAMPAIGN, "currency_code": "EUR",
                                 "metric_basis": "NETWORK", "conversion_action_id": None,
                                 "network_impressions": values["impressions"],
                                 "network_clicks": values["clicks"], "network_cost": cost,
                                 "network_conversions": round(values["conversions"], 12),
                                 "network_conversions_value": values["conversions_value"],
                                 "network_all_conversions": values["all_conversions"],
                                 "network_all_conversions_value": values["all_conversions_value"],
                                 **NO_ACTION_FIGURES})
                    # The named action's row: the latest raw conversion total of the key.
                    for total in _conv_rows(key_lag)[1:]:
                        perf.append({**key, "campaign_name": CAMPAIGN, "currency_code": "EUR",
                                     "metric_basis": "CONVERSION_ACTION", "conversion_action_id": 5,
                                     "conversion_action_resource_name": ACTION,
                                     **{column: None for column in NETWORK_FIGURES},
                                     **{f"action_{measure}": total[measure] for measure in ACTION_MEASURES}})
                    if not values["cost_micros"]:
                        continue
                    # A lag cell repeats the unknown-lag sums of its key and basis (zero
                    # without an unknown-lag row); an asset cell has no unknown-lag sum.
                    for basis in ("PRIMARY", "ALL_CONVERSIONS"):
                        unknown = (None, None) if grain == "asset" else _unknown_lag(key_lag, basis)
                        for age in AGES:
                            if not _due(grain, day, age):
                                continue
                            row = {**key, "click_date": day, "metric_basis": basis,
                                   "conversion_action_id": None,
                                   "conversion_action_resource_name": None, "cohort_day": age,
                                   "is_window_rung": False, "window_days": 90,
                                   "window_provenance": "observed", "provenance": "measured",
                                   "unavailable_reason": None, "maturity": "complete", "click_day_cost": cost,
                                   "unknown_lag_conversions": unknown[0], "unknown_lag_value": unknown[1]}
                            if grain == "asset":
                                # An earlier observe run of the same morning is not read.
                                observed = day + timedelta(days=age + 1)
                                reading = _reading(row, observed, "-b")
                                observations += [_reading(row, observed, "-a"), reading]
                                count, value = reading["conversions"], reading["conversions_value"]
                            else:
                                count, value = _prefix(key_lag, basis, age)
                            cohort.append({**row, "cohorted_conversions": count, "cohorted_value": value})
                    # The named action of a converting key: its own buckets up to the age.
                    for age in AGES if key_lag else ():
                        if not _due(grain, day, age):
                            continue
                        count, value = _prefix(key_lag, "CONVERSION_ACTION", age)
                        cohort.append({**key, "click_date": day, "metric_basis": "CONVERSION_ACTION",
                                       "conversion_action_id": 5, "conversion_action_resource_name": ACTION,
                                       "cohort_day": age, "is_window_rung": False, "window_days": 90,
                                       "window_provenance": "observed", "provenance": "measured",
                                       "unavailable_reason": None, "maturity": "complete", "click_day_cost": cost,
                                       "unknown_lag_conversions": _unknown_lag(key_lag, "CONVERSION_ACTION")[0],
                                       "unknown_lag_value": _unknown_lag(key_lag, "CONVERSION_ACTION")[1],
                                       "cohorted_conversions": count, "cohorted_value": value})
        for row in cohort:
            row.pop("date")
        world[grain] = {"raw": raw, "perf": perf, "cohort": cohort, "lag": lag,
                        "observations": observations, "conv": conv}
    # The raw settings snapshot: the converting action's 90-day window.
    world["campaign"]["settings"] = [{"snapshot_date": FIRST, "account_id": 1, "conversion_action_id": 5,
                                      "status": "ENABLED", "click_through_lookback_window_days": 90}]
    return world


RAW_TABLE = {"campaign": "volume_campaign", "asset_group": "volume_asset_group", "asset": "volume_asset"}
PERF_TABLE = {"campaign": "performance_campaign", "asset_group": "performance_asset_group",
              "asset": "performance_asset"}
COHORT_TABLE = {"campaign": "cohort_campaign", "asset_group": "cohort_asset_group", "asset": "cohort_asset"}
TYPES = {
    "date": "DATE", "click_date": "DATE", "loaded_at": "TIMESTAMP", "run_id": "VARCHAR",
    "account_id": "BIGINT", "campaign_id": "BIGINT", "asset_group_id": "BIGINT", "asset_id": "BIGINT",
    "field_type": "VARCHAR", "ad_network_type": "VARCHAR", "impressions": "BIGINT", "clicks": "BIGINT",
    "cost_micros": "BIGINT", "campaign_name": "VARCHAR", "currency_code": "VARCHAR",
    "metric_basis": "VARCHAR", "conversion_action_id": "BIGINT", "network_impressions": "BIGINT",
    "network_clicks": "BIGINT", "network_cost": "DECIMAL(38,9)", "cohort_day": "BIGINT",
    "is_window_rung": "BOOLEAN", "window_days": "BIGINT", "provenance": "VARCHAR",
    "unavailable_reason": "VARCHAR", "click_day_cost": "DECIMAL(38,9)", "as_of": "DATE", "cost": "DECIMAL(38,9)",
    "conversion_action_resource_name": "VARCHAR", "window_provenance": "VARCHAR",
    "conversion_action": "VARCHAR", "conversion_lag_bucket": "VARCHAR", "observed_date": "DATE",
    "grain": "VARCHAR", "stage": "VARCHAR", "status": "VARCHAR", "event_ts": "TIMESTAMP",
    "set_at": "TIMESTAMP", "first_snapshot_date": "DATE", "snapshot_date": "DATE",
    "click_through_lookback_window_days": "BIGINT", "maturity": "VARCHAR", "asset_name": "VARCHAR",
    "as_of_date": "DATE", "event": "VARCHAR", "mode": "VARCHAR", "time_zone": "VARCHAR",
}


def _create(con, schema: str, table: str, rows: list[dict], columns: list[str] | None = None) -> None:
    columns = columns or list(rows[0])
    ddl = ", ".join(f"{c} {TYPES.get(c, 'DOUBLE')}" for c in columns)
    con.execute(f"CREATE TABLE {schema}.{table} ({ddl})")
    if rows:
        marks = ", ".join("?" for _ in columns)
        con.executemany(f"INSERT INTO {schema}.{table} VALUES ({marks})",
                        [[row.get(c) for c in columns] for row in rows])


# The run that published the hand-made world's tables.
TOY_RUN = "toy-publish"
SETTINGS_COLUMNS = ["snapshot_date", "account_id", "conversion_action_id", "status",
                    "click_through_lookback_window_days"]


def _build(world: dict) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("CREATE SCHEMA test_raw")
    con.execute("CREATE SCHEMA test_reporting")
    for grain, parts in world.items():
        _create(con, "test_raw", RAW_TABLE[grain], parts["raw"])
        perf = [{**row, "as_of": AS_OF, "run_id": TOY_RUN} for row in parts["perf"]]
        _create(con, "test_reporting", PERF_TABLE[grain], perf)
        cohort = [{**row, "as_of": AS_OF, "run_id": TOY_RUN} for row in parts["cohort"]]
        _create(con, "test_reporting", COHORT_TABLE[grain], cohort)
        if grain != "asset":
            _create(con, "test_raw", f"lag_{grain}", parts["lag"])
            _create(con, "test_raw", f"conv_{grain}", parts["conv"])
    _create(con, "test_raw", "entities_conversion_action", world["campaign"]["settings"], SETTINGS_COLUMNS)
    # Each settings snapshot day is complete: its customer row and a campaign
    # row come from the same load.
    days = sorted({row["snapshot_date"] for row in world["campaign"]["settings"]})
    _create(con, "test_raw", "entities_customer", [
        {"snapshot_date": day, "account_id": 1, "time_zone": "UTC", "run_id": f"entities-{day:%m%d}",
         "loaded_at": datetime.combine(day, datetime.min.time())} for day in days],
        ["snapshot_date", "account_id", "time_zone", "run_id", "loaded_at"])
    _create(con, "test_raw", "entities_campaign", [
        {"snapshot_date": day, "account_id": 1, "campaign_id": 10, "run_id": f"entities-{day:%m%d}",
         "loaded_at": datetime.combine(day, datetime.min.time())} for day in days],
        ["snapshot_date", "account_id", "campaign_id", "run_id", "loaded_at"])
    _create(con, "test_raw", "raw_observations", world["asset"]["observations"])
    # campaign_truth: the campaign NETWORK rows under their own column names;
    # asset_performance: the asset performance rows with their attributes.
    truth = [{**{k: v for k, v in row.items() if k not in NETWORK_FIGURES and k not in NO_ACTION_FIGURES
                 and k not in ("metric_basis", "conversion_action_id")},
              **{column.removeprefix("network_"): row[column] for column in NETWORK_FIGURES}, "as_of": AS_OF,
              "run_id": TOY_RUN}
             for row in world["campaign"]["perf"] if row["metric_basis"] == "NETWORK"]
    _create(con, "test_reporting", "campaign_truth", truth)
    _create(con, "test_reporting", "asset_performance",
            [{**row, "asset_name": f"Asset {row['asset_id']}", "as_of": AS_OF, "run_id": TOY_RUN}
             for row in world["asset"]["perf"]])
    _create(con, "test_raw", "conv_asset", [], ["date", *GRAIN_KEYS["asset"], "ad_network_type", "conversion_action",
                                               *ACTION_MEASURES, "run_id", "loaded_at"])
    return con


DATASETS = nc.Datasets(raw="test_raw", reporting="test_reporting")
# The hand-made world publishes only due rows and carries no window, maturity
# or label columns beyond what checks 1 to 7 read, so check 8 (cohort_rows)
# runs on the pipeline worlds, whose tables the production queries publish.
TOY_CHECKS = tuple(name for name in nc.CHECKS if name != "cohort_rows")


@pytest.fixture
def world():
    return _world()


def _run(world, **kwargs):
    con = _build(world)
    source = nc.DuckDBSource(con)
    kwargs.setdefault("ages", AGES)
    kwargs.setdefault("checks", TOY_CHECKS)
    return {r.name: r for r in nc.run_checks(source, DATASETS, **kwargs)}


def _cohort_values(world):
    result = _run(world).get("cohort_values")
    assert result is not None, "the checker has no cohort_values check"
    return result


def test_consistent_world_passes_every_raw_check(world):
    """The world publishes nine days: a reporting window of 9 days before as_of."""
    results = _run(world, reporting_window_days=9)
    assert {name: r.status for name, r in results.items()} == {
        "raw_performance": "PASS", "spending_keys": "PASS", "cohort_cost": "PASS",
        "provenance": "PASS", "gads": "SKIP", "cohort_values": "PASS",
        "published_as_of": "PASS",
    }
    window = results["raw_performance"].data["window"]
    assert window == {"start": "2026-03-01", "end": "2026-03-09", "as_of": "2026-03-10"}
    # The default interval is the run's: a 90-day reporting window reaches back further.
    assert _run(world)["raw_performance"].data["window"]["start"] == "2025-12-10"


def test_cohort_values_count_every_compared_cell_per_grain_and_basis(world):
    """Stale loads, unknown-lag buckets and earlier observe runs are not read."""
    counts = _cohort_values(world).data["grains"]
    for grain in ENTITIES:
        for basis in ("PRIMARY", "ALL_CONVERSIONS"):
            cells = [r for r in world[grain]["cohort"] if r["metric_basis"] == basis]
            assert counts[grain][basis] == {"compared": len(cells), "skipped": 0, "differ": 0}, (grain, basis)
    converting = [r for r in world["campaign"]["cohort"] if r["cohorted_conversions"]]
    assert converting, "the world has converting cells"


def test_cohort_values_skip_and_count_unavailable_cells(world):
    cell = world["asset"]["cohort"][0]
    cell.update(provenance="unavailable", unavailable_reason="gap exceeded",
                cohorted_conversions=None, cohorted_value=None)
    result = _cohort_values(world)
    assert result.status == "PASS", result.lines
    entry = result.data["grains"]["asset"][cell["metric_basis"]]
    assert entry["skipped"] == 1
    assert f"{entry['compared']} cells compared, 1 unavailable skipped, 0 differ" in "\n".join(result.lines)


def test_window_rung_off_a_bucket_boundary_reads_the_volume_total(world):
    """The raw settings give the action a 20-day window on the click day, which
    ends inside a lag bucket: its rung is the raw volume total. Published
    window columns that call it capped do not change the rule, so the prefix
    there is a difference."""
    template = next(r for r in world["campaign"]["cohort"]
                    if r["metric_basis"] == "PRIMARY" and r["cohort_day"] == 3 and r["cohorted_conversions"])
    _set_window(world, template["click_date"], 20)
    volume = next(r for r in world["campaign"]["raw"] if r["run_id"] == "new" and r["date"] == template["click_date"]
                  and r["ad_network_type"] == template["ad_network_type"])
    # The lag rows were loaded before click date + 20: the pipeline publishes
    # the rung immature, so it is not compared with the volume row.
    rung = {**template, "cohort_day": 20, "is_window_rung": True, "window_days": 20, "maturity": "immature",
            "cohorted_conversions": volume["conversions"], "cohorted_value": volume["conversions_value"]}
    world["campaign"]["cohort"].append(rung)
    assert _cohort_values(world).status == "PASS"
    lag = [r for r in world["campaign"]["lag"] if r["date"] == template["click_date"]
           and r["ad_network_type"] == template["ad_network_type"]]
    rung["window_provenance"] = "capped by reporting window"
    rung["cohorted_conversions"], rung["cohorted_value"] = _prefix(lag, "PRIMARY", 20)
    result = _cohort_values(world)
    assert result.status == "FAIL"
    assert {d["metric"] for d in result.data["differences"]} == {"cohorted_conversions", "cohorted_value"}


@pytest.mark.parametrize("grain, metric", [("campaign", "cohorted_conversions"),
                                           ("asset_group", "cohorted_value"),
                                           ("asset", "cohorted_conversions"),
                                           ("asset", "cohorted_value")])
def test_cohort_values_report_a_corrupted_cell(world, grain, metric):
    cell = next(r for r in world[grain]["cohort"] if r["cohort_day"] == 3 and r[metric])
    cell[metric] += 0.5
    result = _cohort_values(world)
    assert result.status == "FAIL"
    assert result.data["grains"][grain][cell["metric_basis"]]["differ"] == 1
    [difference] = result.data["differences"]
    assert (difference["grain"], difference["metric"]) == (grain, metric)
    assert difference["table"] == pytest.approx(difference["expected"] + 0.5)


def _action_cell(world, grain: str, age: int) -> dict:
    return next(r for r in world[grain]["cohort"] if r["metric_basis"] == "CONVERSION_ACTION"
                and r["cohort_day"] == age and r["cohorted_conversions"])


def test_cohort_values_compare_named_action_cells_and_count_them(world):
    result = _cohort_values(world)
    assert result.status == "PASS", result.lines
    text = "\n".join(result.lines)
    for grain in ("campaign", "asset_group"):
        cells = [r for r in world[grain]["cohort"] if r["metric_basis"] == "CONVERSION_ACTION"]
        assert cells, grain
        assert result.data["grains"][grain].get("CONVERSION_ACTION") == {
            "compared": len(cells), "skipped": 0, "differ": 0}
        assert f"{grain} CONVERSION_ACTION: {len(cells)} cells compared, 0 unavailable skipped, 0 differ" in text


@pytest.mark.parametrize("grain, metric, change", [("campaign", "cohorted_value", 700.0),
                                                   ("campaign", "cohorted_conversions", 0.5),
                                                   ("asset_group", "cohorted_conversions", 0.5),
                                                   ("asset_group", "cohorted_value", 700.0)])
def test_cohort_values_report_a_corrupted_named_action_cell(world, grain, metric, change):
    cell = _action_cell(world, grain, 3)
    cell[metric] += change
    result = _cohort_values(world)
    assert result.status == "FAIL"
    assert result.data["grains"][grain].get("CONVERSION_ACTION", {}).get("differ") == 1
    [difference] = result.data["differences"]
    assert (difference["grain"], difference["basis"], difference["metric"]) == (grain, "CONVERSION_ACTION", metric)
    assert ACTION in difference["cell"]
    assert difference["table"] == pytest.approx(difference["expected"] + change)


def _set_window(world, day: date, days: int, action: int = 5) -> None:
    """A raw settings snapshot giving the action this window from the click
    day on, so the click day's window is this one: the setting in force on
    each later day decides whether a conversion of that day counts. The day
    before keeps the 90 days of the first snapshot."""
    settings = world["campaign"]["settings"]
    settings[:] = [r for r in settings if (r["snapshot_date"], r["conversion_action_id"]) != (day, action)]
    if action == 5 and not any(r["snapshot_date"] < day for r in settings if r["conversion_action_id"] == action):
        settings.append({"snapshot_date": day - timedelta(days=1), "account_id": 1, "conversion_action_id": action,
                         "status": "ENABLED", "click_through_lookback_window_days": 90})
    settings += [{"snapshot_date": day, "account_id": 1, "conversion_action_id": action, "status": "ENABLED",
                  "click_through_lookback_window_days": days}]


def _action_rung(world, days: int) -> tuple[dict, dict]:
    """A final rung on a window off the bucket boundaries, for the named action of a
    converting campaign key; every action cell of that click day ends on the window."""
    template = _action_cell(world, "campaign", 3)
    _set_window(world, template["click_date"], days)
    for row in world["campaign"]["cohort"]:
        if row["metric_basis"] == "CONVERSION_ACTION" and row["click_date"] == template["click_date"]:
            row["window_days"] = days
    total = next(r for r in world["campaign"]["conv"] if r["run_id"] == "new"
                 and r["date"] == template["click_date"] and r["ad_network_type"] == template["ad_network_type"])
    rung = {**template, "cohort_day": days, "is_window_rung": True, "window_days": days,
            "cohorted_conversions": total["conversions"], "cohorted_value": total["conversions_value"]}
    world["campaign"]["cohort"].append(rung)
    return rung, total


def test_named_action_final_rung_on_a_20_day_window_reads_the_action_total(world):
    """20 days ends inside the 14 to 21 day bucket: the rung is the action's raw
    total of the latest load, not the sum of its closed buckets."""
    rung, total = _action_rung(world, 20)
    assert _cohort_values(world).status == "PASS"
    lag = [r for r in world["campaign"]["lag"] if r["date"] == rung["click_date"]
           and r["ad_network_type"] == rung["ad_network_type"]]
    prefix = _prefix(lag, "CONVERSION_ACTION", 20)
    assert prefix[0] != pytest.approx(total["conversions"]), "the total holds the unknown-lag bucket too"
    rung["cohorted_conversions"], rung["cohorted_value"] = prefix
    result = _cohort_values(world)
    assert result.status == "FAIL"
    # The prefix also falls short of the action's conversion row.
    assert {(d["basis"], d["metric"]) for d in result.data["differences"]} == {
        ("CONVERSION_ACTION", "cohorted_conversions"), ("CONVERSION_ACTION", "cohorted_value"),
        ("CONVERSION_ACTION", "action total")}
    expected = {d["metric"]: d["expected"] for d in result.data["differences"] if d["metric"] != "action total"}
    assert expected == {"cohorted_conversions": pytest.approx(total["conversions"]),
                        "cohorted_value": pytest.approx(total["conversions_value"])}


# An aggregate rung's total row is the key's volume row: without it the key
# has no click-day cost and no row at all (check 8), so only a named action's
# rung can lack its total row.
@pytest.mark.parametrize("basis", ["CONVERSION_ACTION"])
def test_measured_final_rung_without_a_total_row_is_a_difference(world, basis):
    """A measured rung that reads a total which no raw row holds is not passed as
    NULL equals NULL; the same rung marked unavailable is skipped."""
    rung, _ = _action_rung(world, 20)
    table = "conv"
    world["campaign"][table] = [r for r in world["campaign"][table] if not (
        r["date"] == rung["click_date"] and r["ad_network_type"] == rung["ad_network_type"])]
    rung["cohorted_conversions"] = rung["cohorted_value"] = None
    result = _cohort_values(world)
    assert result.status == "FAIL"
    [difference] = result.data["differences"]
    assert (difference["basis"], difference["metric"], difference["expected"]) == (
        basis, "window total", "no total row for the conversion window")
    rung.update(provenance="unavailable", unavailable_reason="no total row for the conversion window")
    result = _cohort_values(world)
    assert result.status == "PASS", result.lines
    assert result.data["grains"]["campaign"][basis]["skipped"] == 1


def test_cohort_values_read_only_observe_runs_that_succeeded(world, tmp_path, monkeypatch, capsys):
    """A later observe run of the same morning wins unless the run ledger says it failed."""
    for row in list(world["asset"]["observations"]):
        if row["run_id"].endswith("-b"):
            world["asset"]["observations"].append({**row, "run_id": row["run_id"][:-2] + "-c",
                                                   "conversions": row["conversions"] + 1})
    con = _build(world)
    con.execute("CREATE SCHEMA test_ops")
    runs = sorted({r["run_id"] for r in world["asset"]["observations"]})
    _create(con, "test_ops", "stages", [
        {"run_id": run, "account_id": 1, "stage": "observe", "status": "FAILED" if run.endswith("-c") else "SUCCESS",
         "event_ts": datetime(2026, 3, 1, 4)} for run in runs])
    _create(con, "test_ops", "first_snapshot", [{"account_id": 1, "first_snapshot_date": FIRST,
                                                 "run_id": runs[0], "set_at": datetime(2026, 3, 1, 4)}])
    db = tmp_path / "local.duckdb"
    con.execute(f"ATTACH '{db}' AS out")
    for schema in ("test_raw", "test_reporting", "test_ops"):
        con.execute(f"CREATE SCHEMA out.{schema}")
        for (table,) in con.execute(
            "SELECT table_name FROM duckdb_tables() WHERE database_name = 'memory' AND schema_name = ?",
            [schema],
        ).fetchall():
            con.execute(f"CREATE TABLE out.{schema}.{table} AS SELECT * FROM memory.{schema}.{table}")
    con.execute("DETACH out")
    monkeypatch.delenv("PMAX_CONFIG", raising=False)
    base = ["--duckdb", str(db), "--raw-dataset", "test_raw", "--reporting-dataset", "test_reporting",
            "--ages", "0,1,3", "--checks", "cohort_values", "--json"]
    assert nc.main(base) == 1
    without_ledger = json.loads(capsys.readouterr().out)["checks"][0]
    assert without_ledger["data"]["grains"]["asset"]["PRIMARY"]["differ"] > 0
    assert nc.main(base + ["--ops-dataset", "test_ops"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["ops_dataset"] == "test_ops"
    assert payload["checks"][0]["status"] == "PASS"


def test_float_tolerance_last_bit_passes_and_real_difference_fails(world):
    perf = world["campaign"]["perf"]
    perf[0]["network_conversions_value"] += 1.8e-15
    assert _run(world)["raw_performance"].status == "PASS"
    perf[0]["network_conversions_value"] += 0.01
    result = _run(world)["raw_performance"]
    assert result.status == "FAIL"
    campaign = result.data["grains"]["campaign"]
    assert campaign["differences"]["network_conversions_value"]["count"] == 1
    assert campaign["differences"]["network_conversions_value"]["sum_diff"] == pytest.approx(0.01)


def test_latest_raw_load_wins(world):
    world["campaign"]["raw"] = [r for r in world["campaign"]["raw"] if r["run_id"] == "old"]
    result = _run(world)["raw_performance"]
    assert result.status == "FAIL"
    assert result.data["grains"]["campaign"]["differences"]["network_clicks"]["count"] > 0


def test_key_present_on_one_side_only(world):
    world["asset"]["perf"] = [r for r in world["asset"]["perf"]
                              if not (r["asset_id"] == 1001 and r["date"] == FIRST
                                      and r["ad_network_type"] == "SEARCH")]
    world["campaign"]["raw"] = [r for r in world["campaign"]["raw"]
                                if not (r["date"] == LAST and r["ad_network_type"] == "YOUTUBE")]
    result = _run(world)["raw_performance"]
    assert result.status == "FAIL"
    assert result.data["grains"]["asset"]["only_raw"] == 1
    assert result.data["grains"]["campaign"]["only_table"] == 1
    assert result.data["grains"]["asset_group"]["only_raw"] == 0


def test_spending_key_missing_on_one_basis(world):
    target = (date(2026, 3, 5), "YOUTUBE")
    world["campaign"]["cohort"] = [
        r for r in world["campaign"]["cohort"]
        if not ((r["click_date"], r["ad_network_type"]) == target and r["metric_basis"] == "PRIMARY")
    ]
    result = _run(world)["spending_keys"]
    assert result.status == "FAIL"
    summary = result.data["grains"]["campaign"]
    assert summary["PRIMARY"]["missing_keys"] == 1
    assert summary["ALL_CONVERSIONS"]["missing_keys"] == 0
    expected_cost = Decimal(_metrics("campaign", (1, 10), target[0], "YOUTUBE")["cost_micros"]) / 1_000_000
    assert summary["PRIMARY"]["missing_cost"] == pytest.approx(float(expected_cost))
    by_age = summary["PRIMARY"]["ages"]
    assert by_age["1"]["missing_keys"] == 1
    assert by_age["3"]["missing_keys"] == 1
    assert by_age["1"]["due_keys"] == summary["ALL_CONVERSIONS"]["ages"]["1"]["due_keys"]
    assert "0" not in by_age, "google lag grains have no day 0"
    text = "\n".join(result.lines)
    assert "campaign" in text and "PRIMARY" in text


def test_spending_keys_due_ages_differ_by_counting(world):
    result = _run(world)["spending_keys"]
    asset = result.data["grains"]["asset"]["PRIMARY"]["ages"]
    campaign = result.data["grains"]["campaign"]["PRIMARY"]["ages"]
    spending_asset_keys = len({(r["date"], r["asset_id"], r["ad_network_type"])
                               for r in world["asset"]["raw"] if r["cost_micros"] and r["run_id"] == "new"})
    assert asset["0"]["due_keys"] == spending_asset_keys
    # Day 3 at asset grain needs the fourth morning: the last three click days are not due yet.
    assert asset["3"]["due_keys"] < asset["1"]["due_keys"] < asset["0"]["due_keys"]
    # Google lag day 1 is due for every published click day.
    assert campaign["1"]["due_keys"] == len({(r["date"], r["ad_network_type"]) for r in world["campaign"]["raw"]
                                             if r["cost_micros"] and r["run_id"] == "new"})


def test_rung_beyond_the_action_window_is_not_expected(world):
    """The raw settings give the account's only action a one-day window."""
    world["campaign"]["settings"][0]["click_through_lookback_window_days"] = 1
    for row in world["campaign"]["cohort"]:
        row["window_days"] = 1
    world["campaign"]["cohort"] = [r for r in world["campaign"]["cohort"] if r["cohort_day"] <= 1]
    assert _run(world)["spending_keys"].status == "PASS"


def test_cohort_cost_differs_from_performance_cost(world):
    row = world["asset_group"]["cohort"][0]
    row["click_day_cost"] = row["click_day_cost"] + Decimal("0.50")
    result = _run(world)["cohort_cost"]
    assert result.status == "FAIL"
    assert result.data["grains"]["asset_group"]["mismatched_keys"] == 1
    assert result.data["grains"]["asset_group"]["sum_diff"] == pytest.approx(0.5)


def test_unavailable_cell_without_reason(world):
    world["asset"]["cohort"][0]["provenance"] = "unavailable"
    world["asset"]["cohort"][1]["unavailable_reason"] = "gap exceeded"
    world["campaign"]["cohort"][0]["provenance"] = "unavailable"
    world["campaign"]["cohort"][0]["unavailable_reason"] = "capped by reporting window"
    result = _run(world)["provenance"]
    assert result.status == "FAIL"
    tables = result.data["tables"]
    assert tables["cohort_asset"]["unavailable_without_reason"] == 1
    assert tables["cohort_asset"]["reason_without_unavailable"] == 1
    assert tables["cohort_campaign"]["unavailable_without_reason"] == 0


def test_null_cost_in_a_published_row(world):
    world["campaign"]["cohort"][2]["click_day_cost"] = None
    world["asset"]["perf"][0]["network_cost"] = None
    result = _run(world)["provenance"]
    assert result.status == "FAIL"
    assert result.data["tables"]["cohort_campaign"]["null_cost"] == 1
    assert result.data["tables"]["performance_asset"]["null_cost"] == 1
    assert result.data["tables"]["performance_campaign"]["null_cost"] == 0, "action rows carry no cost"


# ------------------------------------------------ the pipeline-built world
#
# tests/sql/test_cohort_spend_days.py runs the production SQL chain on an
# invented account in DuckDB. These tests read its published tables the way
# the checker reads BigQuery.


@pytest.fixture(scope="module")
def spend_days():
    sql_tests = str(PRODUCT / "tests" / "sql")
    if sql_tests not in sys.path:
        sys.path.insert(0, sql_tests)
    import test_cohort_spend_days

    return test_cohort_spend_days


def _raw_settings(connection) -> None:
    """The settings snapshots the world's pipeline read, where the checker reads raw ones."""
    connection.execute('CREATE OR REPLACE VIEW raw."entities_conversion_action" AS'
                       ' SELECT * FROM main."int_entities_conversion_action"')


def _pipeline_world(spend_days, mutate: str | None = None, **seed):
    """The production chain on the invented account, with its raw and published
    tables where the checker reads them."""
    connection = spend_days._fresh_world(**seed)
    for table in ("lag_campaign", "lag_asset_group", "conv_campaign", "conv_asset_group", "raw_observations"):
        connection.execute(f'CREATE OR REPLACE VIEW raw."{table}" AS SELECT * FROM main."{table}"')
    _raw_settings(connection)
    connection.execute(
        'CREATE OR REPLACE VIEW reporting."performance_campaign" AS SELECT *,'
        f" DATE '{spend_days.AS_OF.isoformat()}' AS as_of FROM main.\"int_performance_campaign\"")
    if mutate:
        connection.execute(mutate)
    return connection


def _publish_performance(connection, config, ctx, params: dict) -> None:
    """Publish the five performance tables through the production INSERT
    queries. The world's performance rows lack descriptive columns (names,
    statuses, asset attributes); the mart views add them as typed NULLs."""
    import harness
    from sqlglot import exp, parse_one

    from pmax_pack.runner import load_manifest

    manifest = load_manifest(harness.MANIFEST_PATH)
    sources = {"performance_campaign": "campaign", "campaign_truth": "campaign",
               "performance_asset_group": "asset_group", "performance_asset": "asset",
               "asset_performance": "asset"}
    needed: dict[str, dict[str, str]] = defaultdict(dict)
    queries = {}
    for table, grain in sources.items():
        query = harness.insert_query(manifest, config, ctx, "publish_reporting", table)
        queries[table] = query
        ddl = (PRODUCT / "src" / "pmax_pack" / "sql" / "reporting" / f"{table}.sql").read_text()
        types = {name: harness.DUCKDB_TYPES.get(kind, "VARCHAR")
                 for kind, name in re.findall(r"CAST\(NULL AS (\w+)\) AS (\w+)", ddl)}
        for column in parse_one(query, read="bigquery").find_all(exp.Column):
            kind = "VARCHAR[]" if column.name == "asset_primary_status_reasons" else types.get(column.name, "VARCHAR")
            needed[grain].setdefault(column.name, kind)
    for grain, columns in needed.items():
        have = {row[0] for row in connection.execute(f'DESCRIBE main."int_performance_{grain}"').fetchall()}
        extra = "".join(f", CAST(NULL AS {kind}) AS {name}" for name, kind in columns.items() if name not in have)
        connection.execute(f'CREATE OR REPLACE VIEW main."mart_performance_{grain}" AS'
                           f' SELECT *{extra} FROM main."int_performance_{grain}"')
    for table, query in queries.items():
        connection.execute(f'DROP VIEW IF EXISTS reporting."{table}"')
        connection.execute(f'DROP TABLE IF EXISTS reporting."{table}"')
        connection.execute(f'CREATE TABLE reporting."{table}" AS {harness.duckdb_sql(query, params)}')


def _full_world(spend_days, mutate: str | None = None, *, reporting_window_days: int = 90,
                prepare: str | None = None, **seed) -> duckdb.DuckDBPyConnection:
    """The production chain on the invented account with every reporting table
    published by the production queries, and its raw tables, settings
    snapshots and run ledger where the checker reads them."""
    connection = duckdb.connect(":memory:", config={"threads": 1})
    spend_days._seed_world(connection, **seed)
    for statement in (prepare or "").split(";\n"):
        if statement.strip():
            connection.execute(statement)
    spend_days._build(connection, reporting_window_days=reporting_window_days)
    config, ctx = spend_days._inputs(reporting_window_days)
    for schema in ("raw", "reporting", "ops"):
        connection.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    for table in ("volume_campaign", "volume_asset_group", "volume_asset", "lag_campaign", "lag_asset_group",
                  "conv_campaign", "conv_asset_group", "raw_observations"):
        connection.execute(f'CREATE OR REPLACE VIEW raw."{table}" AS SELECT * FROM main."{table}"')
    _raw_settings(connection)
    for table in ("stages", "first_snapshot"):
        connection.execute(f'CREATE OR REPLACE VIEW ops."{table}" AS SELECT * FROM main."{table}"')
    _publish_performance(connection, config, ctx, {"as_of": spend_days.AS_OF, "run_id": "fixture-build"})
    if mutate:
        for statement in mutate.split(";\n"):
            connection.execute(statement)
    return connection


def _full_checks(spend_days, *checks: str, mutate: str | None = None, ops: bool = True,
                 reporting_window_days: int = 90, prepare: str | None = None, **seed) -> dict:
    connection = _full_world(spend_days, mutate, reporting_window_days=reporting_window_days, prepare=prepare,
                             **seed)
    ds = nc.Datasets(raw="raw", reporting="reporting", ops="ops" if ops else None)
    results = nc.run_checks(nc.DuckDBSource(connection), ds, ages=spend_days.DEFAULT_COHORT_DAYS,
                            checks=checks or nc.CHECKS, reporting_window_days=reporting_window_days)
    return {r.name: r for r in results}


def _pipeline_checks(spend_days, *checks: str, mutate: str | None = None, **seed) -> dict:
    return _checks_on(spend_days, _pipeline_world(spend_days, mutate, **seed), *checks)


def _checks_on(spend_days, connection, *checks: str) -> dict:
    source = nc.DuckDBSource(connection)
    # Every observe run of this world succeeded; the run ledger filter is
    # covered by test_cohort_values_read_only_observe_runs_that_succeeded.
    ds = nc.Datasets(raw="raw", reporting="reporting")
    results = nc.run_checks(source, ds, ages=spend_days.DEFAULT_COHORT_DAYS, checks=checks)
    return {r.name: r for r in results}


def test_cohort_values_hold_on_the_pipeline_world(spend_days):
    result = _pipeline_checks(spend_days, "cohort_values").get("cohort_values")
    assert result is not None and result.status == "PASS", result and result.lines
    # The run's published days: 90 days before as_of through the day before it.
    window = result.data["window"]
    assert (window["start"], window["end"]) == (
        (spend_days.AS_OF - timedelta(days=90)).isoformat(), (spend_days.AS_OF - timedelta(days=1)).isoformat())
    grains = result.data["grains"]
    for grain in ("campaign", "asset_group", "asset"):
        for basis in ("PRIMARY", "ALL_CONVERSIONS"):
            assert grains[grain][basis]["compared"] > 0, (grain, basis)
    assert grains["asset"]["PRIMARY"]["skipped"] > 0, "the missed morning leaves unavailable asset cells"
    for grain in ("campaign", "asset_group"):
        assert grains[grain].get("CONVERSION_ACTION", {}).get("compared", 0) > 0, grain


@pytest.mark.parametrize("table, cell, change, metric", [
    ("cohort_campaign", "metric_basis = 'PRIMARY' AND conversion_action_id IS NULL AND cohort_day = 3",
     "cohorted_conversions = cohorted_conversions + 0.5", "cohorted_conversions"),
    ("cohort_asset_group", "asset_group_id = 101 AND metric_basis = 'ALL_CONVERSIONS'"
     " AND conversion_action_id IS NULL AND cohort_day = 7", "cohorted_value = cohorted_value + 2.5",
     "cohorted_value"),
    ("cohort_asset", "asset_id = 1000 AND metric_basis = 'PRIMARY' AND cohort_day = 1",
     "cohorted_conversions = cohorted_conversions + 0.5", "cohorted_conversions"),
    ("cohort_asset", "asset_id = 1000 AND metric_basis = 'PRIMARY' AND cohort_day = 3",
     "cohorted_value = cohorted_value + 2.5", "cohorted_value"),
    ("cohort_campaign", "metric_basis = 'CONVERSION_ACTION'"
     " AND conversion_action_resource_name = 'customers/1/conversionActions/501' AND cohort_day = 3",
     "cohorted_value = cohorted_value + 700", "cohorted_value"),
    ("cohort_asset_group", "asset_group_id = 100 AND metric_basis = 'CONVERSION_ACTION'"
     " AND conversion_action_resource_name = 'customers/1/conversionActions/501' AND cohort_day = 1",
     "cohorted_conversions = cohorted_conversions + 0.5", "cohorted_conversions"),
])
def test_cohort_values_catch_a_corrupted_count_or_value(spend_days, table, cell, change, metric):
    where = f"click_date = DATE '{spend_days.DAY_A.isoformat()}' AND ad_network_type = 'SEARCH' AND {cell}"
    result = _pipeline_checks(spend_days, "cohort_values",
                              mutate=f'UPDATE reporting."{table}" SET {change} WHERE {where}').get("cohort_values")
    assert result is not None and result.status == "FAIL"
    [difference] = result.data["differences"]
    assert difference["metric"] == metric
    assert difference["grain"] == table.removeprefix("cohort_")


def test_allow_reports_known_failures_without_failing(world, tmp_path, monkeypatch, capsys):
    world["campaign"]["cohort"] = [r for r in world["campaign"]["cohort"] if r["metric_basis"] != "PRIMARY"]
    con = _build(world)
    db = tmp_path / "local.duckdb"
    con.execute(f"ATTACH '{db}' AS out")
    for schema in ("test_raw", "test_reporting"):
        con.execute(f"CREATE SCHEMA out.{schema}")
        for (table,) in con.execute(
            "SELECT table_name FROM duckdb_tables() WHERE database_name = 'memory' AND schema_name = ?",
            [schema],
        ).fetchall():
            con.execute(f"CREATE TABLE out.{schema}.{table} AS SELECT * FROM memory.{schema}.{table}")
    con.execute("DETACH out")
    monkeypatch.delenv("PMAX_CONFIG", raising=False)
    base = ["--duckdb", str(db), "--raw-dataset", "test_raw", "--reporting-dataset", "test_reporting",
            "--ages", "0,1,3", "--checks", *TOY_CHECKS]
    assert nc.main(base) == 1
    out = capsys.readouterr().out
    assert "FAIL" in out and "spending_keys" in out
    assert nc.main(base + ["--allow", "spending_keys"]) == 0
    out = capsys.readouterr().out
    assert "KNOWN" in out
    assert nc.main(base + ["--allow", "spending_keys", "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    statuses = {c["name"]: c["status"] for c in payload["checks"]}
    assert statuses["spending_keys"] == "KNOWN"
    assert statuses["raw_performance"] == "PASS"
    assert payload["exit_code"] == 0


def test_cli_needs_a_project_or_a_local_file(monkeypatch, capsys):
    monkeypatch.delenv("PMAX_CONFIG", raising=False)
    assert nc.main([]) == 2
    assert "project" in capsys.readouterr().err


# ------------------------------------------------- raw data as of a moment
#
# The real BigQuery query builder runs through main(). A recording client
# keeps every statement and runs it on DuckDB: it accepts the time travel
# clause only where GoogleSQL does (after the table and its alias) and
# drops it, so the checks still execute on the invented world.

PROJECT = "invented-project"
AS_OF_TEXT = "2026-03-10T05:00:00Z"
AS_OF_CLAUSE = "FOR SYSTEM_TIME AS OF TIMESTAMP '2026-03-10 05:00:00+00:00'"
TABLE_REF = re.compile(r"`invented-project\.(\w+)\.(\w+)`(?: AS \w+)?( FOR SYSTEM_TIME AS OF TIMESTAMP '[^']*')?")


REAL_BIGQUERY_SOURCE = nc.BigQuerySource


class _RecordingClient:
    def __init__(self, connection) -> None:
        self.connection = connection
        self.statements: list[str] = []

    def query(self, sql: str, location=None):
        self.statements.append(sql)
        local = TABLE_REF.sub(lambda m: m.group(0).replace(m.group(3) or "", "").replace(
            f"`{PROJECT}.{m.group(1)}.{m.group(2)}`", f'"{m.group(1)}"."{m.group(2)}"'), sql)
        assert "FOR SYSTEM_TIME" not in local, f"the clause is out of place: {sql}"
        cursor = self.connection.execute(local)
        names = [d[0] for d in cursor.description]
        rows = [dict(zip(names, row)) for row in cursor.fetchall()]

        class Job:
            def result(self):
                return rows

        return Job()


def _bigquery_main(world, monkeypatch, *extra: str) -> tuple[int, _RecordingClient]:
    con = _build(world)
    con.execute("CREATE SCHEMA test_ops")
    runs = sorted({r["run_id"] for r in world["asset"]["observations"]})
    _create(con, "test_ops", "stages", [
        {"run_id": run, "account_id": 1, "stage": "observe", "status": "SUCCESS",
         "event_ts": datetime(2026, 3, 1, 4)} for run in runs])
    _create(con, "test_ops", "first_snapshot", [
        {"account_id": 1, "first_snapshot_date": FIRST, "run_id": runs[0], "set_at": datetime(2026, 3, 1, 4)}])
    _create(con, "test_ops", "runs", [{"run_id": TOY_RUN, "event": "EXITED", "mode": "run", "status": "SUCCESS",
                                       "as_of_date": AS_OF, "event_ts": datetime(2026, 3, 10, 5)}])
    client = _RecordingClient(con)
    monkeypatch.setattr(nc, "BigQuerySource", lambda project, location=None, **kwargs: REAL_BIGQUERY_SOURCE(
        project, client, location, **kwargs))
    monkeypatch.delenv("PMAX_CONFIG", raising=False)
    code = nc.main(["--project", PROJECT, "--raw-dataset", "test_raw", "--reporting-dataset", "test_reporting",
                    "--ops-dataset", "test_ops", "--ages", "0,1,3", "--checks", *TOY_CHECKS, *extra])
    return code, client


def _references(statements: list[str]) -> list[tuple[str, str, str | None]]:
    return [(m.group(1), m.group(2), (m.group(3) or "").strip() or None)
            for sql in statements for m in TABLE_REF.finditer(sql)]


def test_raw_as_of_reads_every_raw_and_ops_table_at_that_moment(world, monkeypatch, capsys):
    # One hour east of UTC: read in UTC, with its offset written out, since
    # BigQuery reads a time travel moment without one in America/Los_Angeles.
    code, client = _bigquery_main(world, monkeypatch, "--raw-as-of", "2026-03-10T06:00:00+01:00")
    out = capsys.readouterr().out
    assert code == 0, out
    assert out.splitlines()[0].endswith(f"; raw and ops read as of {AS_OF_TEXT}")
    references = _references(client.statements)
    read = {(dataset, table) for dataset, table, _ in references}
    assert {("test_raw", t) for t in ("volume_campaign", "lag_campaign", "conv_campaign",
                                      "conv_asset_group", "raw_observations")} <= read
    assert {("test_ops", "stages"), ("test_ops", "first_snapshot")} <= read
    for dataset, table, clause in references:
        if dataset in ("test_raw", "test_ops"):
            assert clause == AS_OF_CLAUSE, (dataset, table)
        else:
            assert clause is None, (dataset, table)
    # Every statement names each table at one moment only, as BigQuery requires.
    for sql in client.statements:
        moments: dict[tuple[str, str], set] = defaultdict(set)
        for dataset, table, clause in _references([sql]):
            moments[(dataset, table)].add(clause)
        assert all(len(m) == 1 for m in moments.values()), sql
    code, _ = _bigquery_main(world, monkeypatch, "--raw-as-of", AS_OF_TEXT, "--json",
                             "--checks", "raw_performance")
    assert json.loads(capsys.readouterr().out)["raw_as_of"] == AS_OF_TEXT


def test_without_raw_as_of_no_table_is_read_in_the_past(world, monkeypatch, capsys):
    code, client = _bigquery_main(world, monkeypatch)
    out = capsys.readouterr().out
    assert code == 0, out
    assert "as of 2026-03-10T05" not in out
    assert client.statements and not any("FOR SYSTEM_TIME" in sql for sql in client.statements)


@pytest.mark.parametrize("value, message", [
    ("yesterday", "not an ISO 8601 timestamp"),
    ("2026-03-10T05:00:00", "names no offset"),
    ((datetime.now(timezone.utc) + timedelta(hours=1)).isoformat(), "is in the future"),
])
def test_raw_as_of_refuses_a_bad_value_before_any_query(monkeypatch, capsys, value, message):
    def no_source(*args, **kwargs):
        raise AssertionError("a source was opened before the value was checked")

    monkeypatch.setattr(nc, "BigQuerySource", no_source)
    monkeypatch.delenv("PMAX_CONFIG", raising=False)
    assert nc.main(["--project", PROJECT, "--raw-dataset", "r", "--reporting-dataset", "t",
                    "--raw-as-of", value]) == 2
    assert message in capsys.readouterr().err


def test_raw_as_of_is_refused_for_a_local_duckdb_file(tmp_path, monkeypatch, capsys):
    db = tmp_path / "local.duckdb"
    duckdb.connect(str(db)).close()
    monkeypatch.delenv("PMAX_CONFIG", raising=False)
    assert nc.main(["--duckdb", str(db), "--raw-dataset", "r", "--reporting-dataset", "t",
                    "--raw-as-of", AS_OF_TEXT]) == 2
    assert "local DuckDB file keeps no table history" in capsys.readouterr().err


# ------------------------------------------------------------ export parsing

BOM = "\ufeff"


def _csv(tmp_path, name: str, text: str) -> Path:
    path = tmp_path / name
    path.write_text(BOM + text, encoding="utf-8")
    return path


def test_parse_time_series(tmp_path):
    path = _csv(tmp_path, "series.csv", 'Date,Clicks\n"Mon, Mar 2, 2026",58\n"Tue, Mar 3, 2026","1,213"\n')
    export = nc.parse_export(path)
    assert export.shape == "series"
    assert [(r.start, r.end, r.campaign) for r in export.rows] == [
        (date(2026, 3, 2), date(2026, 3, 2), None), (date(2026, 3, 3), date(2026, 3, 3), None)]
    assert export.rows[1].metrics == {"clicks": Decimal("1213")}


REPORT_HEADER = ("Campaign status,Campaign,Budget,Currency code,Status,Campaign type,Conv. value,"
                 "Conversions,Conv. rate,Cost / conv.,Impr.,Clicks,CTR,Cost,All conv.,All conv. value")


def test_parse_campaign_report_total(tmp_path):
    text = (
        "Campaign report\n"
        '"March 1, 2026 - March 9, 2026"\n'
        f"{REPORT_HEADER}\n"
        'Enabled,Alpha PMax,12.50,EUR,Eligible,Performance Max,48.30,21.45,2.07%,19.88,"52,417","1,036",1.98%,426.42,23.10,55.90\n'
        "Enabled,Beta Search,10.00,EUR,Eligible,Search,1.00,1.00,1.00%,5.00,100,10,10.00%,5.00,1.00,1.00\n"
        'Total: Campaigns, --, --,EUR, --, --,49.30,22.45,2.15%,19.43,"52,517","1,046",1.99%,431.42,24.10,56.90\n'
    )
    export = nc.parse_export(_csv(tmp_path, "total.csv", text))
    assert export.shape == "total"
    assert (export.range_start, export.range_end) == (FIRST, LAST)
    assert len(export.rows) == 1
    row = export.rows[0]
    assert (row.campaign, row.start, row.end, row.currency) == ("Alpha PMax", FIRST, LAST, "EUR")
    assert row.metrics == {
        "conversions_value": Decimal("48.30"), "conversions": Decimal("21.45"),
        "impressions": Decimal("52417"), "clicks": Decimal("1036"), "cost": Decimal("426.42"),
        "all_conversions": Decimal("23.10"), "all_conversions_value": Decimal("55.90"),
    }
    assert export.skipped == ["Beta Search (Search)"]


def test_parse_weekly_report_cuts_first_and_last_week(tmp_path):
    text = (
        "Campaign report\n"
        '"March 4, 2026 - March 17, 2026"\n'
        f"Week,{REPORT_HEADER}\n"
        "2026-03-02,Enabled,Alpha PMax,12.50,EUR,Eligible,Performance Max,1.00,1.00,1%,1,10,2,1%,4.20,1,1\n"
        "2026-03-09,Enabled,Alpha PMax,12.50,EUR,Eligible,Performance Max,1.00,1.00,1%,1,10,2,1%,4.20,1,1\n"
        "2026-03-16,Enabled,Alpha PMax,12.50,EUR,Eligible,Performance Max,1.00,1.00,1%,1,10,2,1%,4.20,1,1\n"
        " --,Total: Campaigns, --, --,EUR, --, --,3,3,1%,1,30,6,1%,12.60,3,3\n"
        "2026-03-09,Total: Campaign,,,EUR,,,1,1,1%,1,10,2,1%,4.20,1,1\n"
    )
    export = nc.parse_export(_csv(tmp_path, "weekly.csv", text))
    assert export.shape == "week"
    assert [(r.start, r.end) for r in export.rows] == [
        (date(2026, 3, 4), date(2026, 3, 8)),
        (date(2026, 3, 9), date(2026, 3, 15)),
        (date(2026, 3, 16), date(2026, 3, 17)),
    ]


def test_parse_daily_report(tmp_path):
    text = (
        "Campaign report\n"
        '"March 1, 2026 - March 2, 2026"\n'
        f"Day,{REPORT_HEADER}\n"
        "2026-03-01,Enabled,Alpha PMax,12.50,EUR,Eligible,Performance Max,1.00,1.00,1%,1,10,2,1%,4.20,1,1\n"
        '"Mon, Mar 2, 2026",Enabled,Alpha PMax,12.50,EUR,Eligible,Performance Max,1.00,1.00,1%,1,10,2,1%,4.20,1,1\n'
        "Total: Campaigns,,,,,,,2,2,1%,1,20,4,1%,8.40,2,2\n"
    )
    export = nc.parse_export(_csv(tmp_path, "daily.csv", text))
    assert export.shape == "day"
    assert [(r.start, r.end) for r in export.rows] == [(FIRST, FIRST), (date(2026, 3, 2), date(2026, 3, 2))]


def test_parse_utf16_tab_separated_export(tmp_path):
    path = tmp_path / "utf16.csv"
    path.write_text("Date\tCost\nMar 2, 2026\t3,517.25\n", encoding="utf-16")
    export = nc.parse_export(path)
    assert export.rows[0].metrics == {"cost": Decimal("3517.25")}


def test_parse_range_line_with_a_typographic_dash(tmp_path):
    text = ("Campaign report\n" '"March 1, 2026 \u2013 March 9, 2026"\n' f"{REPORT_HEADER}\n"
            "Enabled,Alpha PMax,12.50,EUR,Eligible,Performance Max,1,1,1%,1,10,2,1%,4.20,1,1\n")
    export = nc.parse_export(_csv(tmp_path, "dash.csv", text))
    assert (export.range_start, export.range_end) == (FIRST, LAST)


def test_parse_rejects_an_unknown_shape(tmp_path):
    with pytest.raises(ValueError, match="header"):
        nc.parse_export(_csv(tmp_path, "bad.csv", "foo,bar\n1,2\n"))


def _gads_world(world):
    """Table values summed over networks for the invented campaign."""
    totals = {}
    for row in world["campaign"]["perf"]:
        if row["metric_basis"] != "NETWORK":
            continue
        day = totals.setdefault(row["date"], {"cost": Decimal(0), "clicks": 0, "impressions": 0,
                                              "conversions": 0.0, "conversions_value": 0.0})
        day["cost"] += row["network_cost"]
        day["clicks"] += row["network_clicks"]
        day["impressions"] += row["network_impressions"]
        day["conversions"] += row["network_conversions"]
        day["conversions_value"] += row["network_conversions_value"]
    return totals


def _report_line(prefix: str, name: str, kind: str, values: dict) -> str:
    return (f"{prefix}Enabled,{name},12.50,EUR,Eligible,{kind},{values['conversions_value']:.2f},"
            f"{values['conversions']:.2f},1%,1,\"{values['impressions']:,}\",\"{values['clicks']:,}\",1%,"
            f"{values['cost']:.2f},0,0")


def test_gads_daily_report_matches_at_shown_precision(world, tmp_path):
    totals = _gads_world(world)
    header = ("Campaign status,Campaign,Budget,Currency code,Status,Campaign type,Conv. value,"
              "Conversions,Conv. rate,Cost / conv.,Impr.,Clicks,CTR,Cost")
    lines = ["Campaign report", '"March 1, 2026 - March 3, 2026"', f"Day,{header}"]
    for day in (FIRST, date(2026, 3, 2), date(2026, 3, 3)):
        lines.append(_report_line(f"{day.isoformat()},", CAMPAIGN, "Performance Max", totals[day])[:-4])
    lines.append("2026-03-01,Enabled,Beta Search,12.50,EUR,Eligible,Search,1,1,1%,1,1,1,1%,1.00")
    path = _csv(tmp_path, "daily.csv", "\n".join(lines) + "\n")
    result = _run(world, exports=[path])["gads"]
    assert result.status == "PASS", result.lines
    assert "Beta Search" in "\n".join(result.lines)

    lines[3] = lines[3].replace(f"{totals[FIRST]['cost']:.2f}", f"{totals[FIRST]['cost'] + 1:.2f}")
    path.write_text(BOM + "\n".join(lines) + "\n", encoding="utf-8")
    result = _run(world, exports=[path])["gads"]
    assert result.status == "FAIL"
    differences = result.data["files"][0]["differences"]
    assert differences == [{
        "bucket": "2026-03-01", "campaign": CAMPAIGN, "metric": "cost",
        "export": f"{totals[FIRST]['cost'] + 1:.2f}", "table": f"{totals[FIRST]['cost']:.2f}",
    }]


def test_gads_weekly_report_uses_the_cut_week(world, tmp_path):
    totals = _gads_world(world)
    def week(first: date, last: date) -> dict:
        return {k: sum(totals[d][k] for d in _days() if first <= d <= last) for k in totals[FIRST]}

    header = ("Campaign status,Campaign,Budget,Currency code,Status,Campaign type,Conv. value,"
              "Conversions,Conv. rate,Cost / conv.,Impr.,Clicks,CTR,Cost")
    lines = ["Campaign report", '"March 1, 2026 - March 9, 2026"', f"Week,{header}",
             _report_line("2026-02-23,", CAMPAIGN, "Performance Max", week(FIRST, FIRST))[:-4],
             _report_line("2026-03-02,", CAMPAIGN, "Performance Max",
                          week(date(2026, 3, 2), date(2026, 3, 8)))[:-4],
             _report_line("2026-03-09,", CAMPAIGN, "Performance Max", week(LAST, LAST))[:-4]]
    path = _csv(tmp_path, "weekly.csv", "\n".join(lines) + "\n")
    result = _run(world, exports=[path])["gads"]
    assert result.status == "PASS", result.lines
    file = result.data["files"][0]
    assert file["compared_rows"] == 3
    assert file["not_covered"] == []


def test_gads_time_series_sums_all_campaigns_and_rounds_counts_exactly(world, tmp_path):
    totals = _gads_world(world)
    rows = [f'"{d.strftime("%a, %b %-d, %Y")}",{totals[d]["clicks"]}' for d in _days()]
    path = _csv(tmp_path, "series.csv", "Date,Clicks\n" + "\n".join(rows) + "\n")
    assert _run(world, exports=[path])["gads"].status == "PASS"
    rows[0] = rows[0].rsplit(",", 1)[0] + f",{totals[FIRST]['clicks'] + 1}"
    path.write_text(BOM + "Date,Clicks\n" + "\n".join(rows) + "\n", encoding="utf-8")
    result = _run(world, exports=[path])["gads"]
    assert result.status == "FAIL"
    assert result.data["files"][0]["differences"][0]["metric"] == "clicks"


def test_gads_days_outside_the_published_window_are_listed_not_compared(world, tmp_path):
    """A day before the nine published days is listed, not compared; the day
    inside is compared."""
    totals = _gads_world(world)
    path = _csv(tmp_path, "series.csv",
                f'Date,Clicks\n"Sat, Feb 28, 2026",5\n"Sun, Mar 1, 2026",{totals[FIRST]["clicks"]}\n')
    result = _run(world, exports=[path], reporting_window_days=9)["gads"]
    assert result.status == "PASS", result.lines
    assert result.data["files"][0]["not_covered"] == ["2026-02-28"]
    assert result.data["files"][0]["compared_figures"] == 1


def test_gads_export_with_no_row_inside_the_published_days_fails(world, tmp_path):
    """Nothing compared proves nothing: the file fails, its coverage line kept,
    and the exit code is 1."""
    path = _csv(tmp_path, "series.csv", 'Date,Clicks\n"Sat, Feb 28, 2026",5\n')
    results = _run(world, exports=[path], reporting_window_days=9)
    result = results["gads"]
    assert result.status == "FAIL", result.lines
    assert result.data["files"][0]["not_covered"] == ["2026-02-28"]
    assert result.data["files"][0]["compared_rows"] == 0
    text = "\n".join(result.lines)
    assert "1 rows, 0 compared, 1 outside the published window" in text
    assert "no figure inside the published days" in text
    assert nc._exit_code(list(results.values())) == 1


def test_rounding_is_half_up_at_two_decimals():
    assert nc.shown_equal(Decimal("21.46"), 21.455, "conversions")
    assert not nc.shown_equal(Decimal("21.45"), 21.455, "conversions")
    assert nc.shown_equal(Decimal("1036"), 1036, "clicks")
    assert nc.shown_equal(Decimal("0"), 0.0, "conversions")


def test_precision_comes_from_the_exported_figure():
    """Three written decimals are compared at three decimals, not at cents."""
    assert not nc.shown_equal(Decimal("1.234"), 1.231, "conversions")
    assert nc.shown_equal(Decimal("1.234"), 1.2344, "conversions")
    assert nc.shown_equal(Decimal("48.30"), 48.2951, "conversions_value")
    assert not nc.shown_equal(Decimal("48.30"), 48.31, "conversions_value")
    assert nc._shown(1.2306, "conversions", Decimal("1.234")) == "1.231"
    assert nc._shown(1035.0, "clicks", Decimal("1036")) == "1035"


def test_counts_stay_exact():
    assert nc.shown_equal(Decimal("1036"), 1036, "clicks")
    assert nc.shown_equal(Decimal("52417"), 52417.0, "impressions")
    assert not nc.shown_equal(Decimal("1036"), 1035, "clicks")
    assert not nc.shown_equal(Decimal("1036"), 1037, "impressions")


# ------------------------------------- cells whose raw data holds no number
#
# A published cell that claims a number (measured or carried) needs one in the
# raw data: a total row with a count and a value, lag rows with both in the
# summed range, a reading with both. NULL never equals NULL for such a cell.
# An unavailable cell is a difference when the raw data does hold a complete
# number and its reason is one that number refutes.

NO_LAG_ROW = "no lag row for reported conversions"
LAG_ROW_WITHOUT_NUMBER = "lag row without a number"
OBSERVATION_WITHOUT_NUMBER = "observation without a number"
MEASURES = {"cohorted_conversions": "conversions", "cohorted_value": "conversions_value"}


def _unavailable(cell: dict, reason: str) -> None:
    cell.update(provenance="unavailable", unavailable_reason=reason,
                cohorted_conversions=None, cohorted_value=None)


def _final_rung(world, basis: str) -> tuple[dict, dict]:
    """A 20-day final rung of a converting campaign key and the total row it reads."""
    if basis == "CONVERSION_ACTION":
        return _action_rung(world, 20)
    template = next(r for r in world["campaign"]["cohort"] if r["metric_basis"] == "PRIMARY"
                    and r["cohort_day"] == 3 and r["cohorted_conversions"])
    _set_window(world, template["click_date"], 20)
    total = next(r for r in world["campaign"]["raw"] if r["run_id"] == "new"
                 and r["date"] == template["click_date"] and r["ad_network_type"] == template["ad_network_type"])
    rung = {**template, "cohort_day": 20, "is_window_rung": True, "window_days": 20,
            "cohorted_conversions": total["conversions"], "cohorted_value": total["conversions_value"]}
    world["campaign"]["cohort"].append(rung)
    return rung, total


@pytest.mark.parametrize("basis", ["CONVERSION_ACTION", "PRIMARY"])
@pytest.mark.parametrize("metric", ["cohorted_conversions", "cohorted_value"])
def test_measured_final_rung_on_a_total_row_without_a_number_is_a_difference(world, basis, metric):
    """The total row is there but holds no count (or no value): a measured
    rung with NULL in its place is not NULL equals NULL."""
    rung, total = _final_rung(world, basis)
    total[MEASURES[metric]] = None
    rung[metric] = None
    result = _cohort_values(world)
    assert result.status == "FAIL", result.lines
    [difference] = result.data["differences"]
    assert (difference["basis"], difference["metric"], difference["expected"]) == (
        basis, "window total", nc.NO_TOTAL_ROW)
    _unavailable(rung, nc.NO_TOTAL_ROW)
    result = _cohort_values(world)
    assert result.status == "PASS", result.lines
    assert result.data["grains"]["campaign"][basis]["skipped"] == 1


@pytest.mark.parametrize("basis", ["CONVERSION_ACTION", "PRIMARY"])
def test_final_rung_unavailable_for_a_total_row_that_holds_a_number_is_a_difference(world, basis):
    rung, total = _final_rung(world, basis)
    _unavailable(rung, nc.NO_TOTAL_ROW)
    result = _cohort_values(world)
    assert result.status == "FAIL", result.lines
    [difference] = result.data["differences"]
    assert (difference["basis"], difference["metric"], difference["table"]) == (
        basis, "unavailable_reason", nc.NO_TOTAL_ROW)
    assert difference["expected"] == {"cohorted_conversions": pytest.approx(total["conversions"]),
                                      "cohorted_value": pytest.approx(total["conversions_value"])}


def _asset_key_cells(world, cell: dict) -> list[dict]:
    names = ("click_date", "asset_id", "ad_network_type", "metric_basis")
    return [r for r in world["asset"]["cohort"] if all(r[n] == cell[n] for n in names)]


def test_measured_asset_cell_without_any_reading_is_a_difference(world):
    """No stored observation of the key at all: its measured cells, corrupted
    to NULL, were passed as NULL equals NULL."""
    cell = next(r for r in world["asset"]["cohort"] if r["cohort_day"] == 1)
    cells = _asset_key_cells(world, cell)
    for row in cells:
        row["cohorted_conversions"] = row["cohorted_value"] = None
    world["asset"]["observations"] = [r for r in world["asset"]["observations"] if not (
        r["click_date"] == cell["click_date"] and r["asset_id"] == cell["asset_id"]
        and r["ad_network_type"] == cell["ad_network_type"] and r["metric_basis"] == cell["metric_basis"])]
    result = _cohort_values(world)
    assert result.status == "FAIL", result.lines
    assert len(result.data["differences"]) == len(cells) > 1
    assert {(d["metric"], d["expected"]) for d in result.data["differences"]} == {
        ("observation", "no reading")}
    for row in cells:
        _unavailable(row, "gap exceeded")
    assert _cohort_values(world).status == "PASS"


@pytest.mark.parametrize("metric", ["cohorted_conversions", "cohorted_value"])
def test_measured_asset_cell_on_a_reading_without_a_number_is_a_difference(world, metric):
    cell = next(r for r in world["asset"]["cohort"] if r["cohort_day"] == 1)
    observed = cell["click_date"] + timedelta(days=2)
    reading = next(r for r in world["asset"]["observations"] if r["run_id"].endswith("-b")
                   and r["observed_date"] == observed and r["click_date"] == cell["click_date"]
                   and r["asset_id"] == cell["asset_id"] and r["ad_network_type"] == cell["ad_network_type"]
                   and r["metric_basis"] == cell["metric_basis"])
    reading[MEASURES[metric]] = None
    cell[metric] = None
    result = _cohort_values(world)
    assert result.status == "FAIL", result.lines
    [difference] = result.data["differences"]
    assert (difference["metric"], difference["expected"]) == ("observation", OBSERVATION_WITHOUT_NUMBER)
    _unavailable(cell, OBSERVATION_WITHOUT_NUMBER)
    result = _cohort_values(world)
    assert result.status == "PASS", result.lines
    # The same reason on a cell whose reading holds both numbers is refuted.
    other = next(r for r in world["asset"]["cohort"] if r["cohort_day"] == 3)
    _unavailable(other, OBSERVATION_WITHOUT_NUMBER)
    result = _cohort_values(world)
    assert result.status == "FAIL"
    [difference] = result.data["differences"]
    assert (difference["metric"], difference["table"]) == ("unavailable_reason", OBSERVATION_WITHOUT_NUMBER)


def _converting_key(world, grain: str = "campaign") -> tuple[date, str]:
    cell = next(r for r in world[grain]["cohort"] if r["metric_basis"] == "PRIMARY"
                and r["cohort_day"] == 1 and r["cohorted_conversions"])
    return cell["click_date"], cell["ad_network_type"]


def _key_cells(world, grain: str, key: tuple[date, str], bases=("PRIMARY", "CONVERSION_ACTION")) -> list[dict]:
    return [r for r in world[grain]["cohort"] if (r["click_date"], r["ad_network_type"]) == key
            and r["metric_basis"] in bases]


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
@pytest.mark.parametrize("column", ["conversions", "conversions_value"])
def test_null_lag_measure_in_the_summed_range_is_no_zero(world, grain, column):
    """The day-0 bucket holds no count (or no value): every PRIMARY and named
    action cell that sums it has no number. Published with the other buckets
    alone it is a difference; published unavailable it passes."""
    key = _converting_key(world, grain)
    row = next(r for r in world[grain]["lag"] if r["run_id"] == "new" and (r["date"], r["ad_network_type"]) == key
               and r["conversion_lag_bucket"] == "LESS_THAN_ONE_DAY")
    lost = row[column]
    row[column] = None
    cells = _key_cells(world, grain, key)
    metric = {"conversions": "cohorted_conversions", "conversions_value": "cohorted_value"}[column]
    for cell in cells:
        cell[metric] -= lost
    result = _cohort_values(world)
    assert result.status == "FAIL", result.lines
    assert len(result.data["differences"]) == len(cells) == 2 * len([a for a in AGES if a > 0])
    assert {(d["grain"], d["metric"], d["expected"]) for d in result.data["differences"]} == {
        (grain, "lag rows", LAG_ROW_WITHOUT_NUMBER)}
    for cell in cells:
        _unavailable(cell, LAG_ROW_WITHOUT_NUMBER)
    result = _cohort_values(world)
    assert result.status == "PASS", result.lines
    assert result.data["grains"][grain]["PRIMARY"]["skipped"] == len(cells) // 2


def test_null_lag_measure_outside_the_summed_range_keeps_the_number(world):
    """The unknown-lag bucket never enters a prefix, NULL or not."""
    key = _converting_key(world)
    row = next(r for r in world["campaign"]["lag"] if r["run_id"] == "new" and (r["date"], r["ad_network_type"]) == key
               and r["conversion_lag_bucket"] == "UNKNOWN")
    row["conversions"] = row["conversions_value"] = None
    for cell in _key_cells(world, "campaign", key):
        cell.update(unknown_lag_conversions=None, unknown_lag_value=None)
    assert _cohort_values(world).status == "PASS"


def test_lag_row_without_a_number_is_refuted_when_every_row_in_range_holds_both(world):
    key = _converting_key(world)
    cell = next(r for r in _key_cells(world, "campaign", key) if r["metric_basis"] == "PRIMARY")
    expected = (cell["cohorted_conversions"], cell["cohorted_value"])
    _unavailable(cell, LAG_ROW_WITHOUT_NUMBER)
    result = _cohort_values(world)
    assert result.status == "FAIL", result.lines
    [difference] = result.data["differences"]
    assert (difference["metric"], difference["table"]) == ("unavailable_reason", LAG_ROW_WITHOUT_NUMBER)
    assert difference["expected"] == {"cohorted_conversions": pytest.approx(expected[0]),
                                      "cohorted_value": pytest.approx(expected[1])}


def test_a_null_row_of_an_action_with_no_primary_evidence_allows_either_outcome(world):
    """An action whose rows carry no count and no value anywhere that day is
    PRIMARY only by its settings flag, which the checker does not read: its
    NULL row leaves the PRIMARY cell measured (not a member) or unavailable
    (a member). Once a value shows it is a member, measured is a difference."""
    key = _converting_key(world)
    template = next(r for r in world["campaign"]["lag"] if r["run_id"] == "new"
                    and (r["date"], r["ad_network_type"]) == key and r["conversion_lag_bucket"] == "LESS_THAN_ONE_DAY")
    other = {**template, "conversion_action": "customers/1/conversionActions/6", "conversions": None,
             "conversions_value": 0.0, "all_conversions": 0.0, "all_conversions_value": 0.0}
    world["campaign"]["lag"].append(other)
    assert _cohort_values(world).status == "PASS"
    primary = [c for c in _key_cells(world, "campaign", key, ("PRIMARY",))]
    saved = [dict(c) for c in primary]
    for cell in primary:
        _unavailable(cell, LAG_ROW_WITHOUT_NUMBER)
    assert _cohort_values(world).status == "PASS"
    for cell, before in zip(primary, saved):
        cell.update(before)
    other["conversions_value"] = 2.0
    result = _cohort_values(world)
    assert result.status == "FAIL"
    assert {(d["basis"], d["expected"]) for d in result.data["differences"]} == {
        ("PRIMARY", LAG_ROW_WITHOUT_NUMBER)}


def _spend_only_key(world, grain: str = "campaign") -> tuple[date, str]:
    """A YOUTUBE key that spends and converts nothing: no lag row, a zero total."""
    cell = next(r for r in world[grain]["cohort"] if r["ad_network_type"] == "YOUTUBE")
    return cell["click_date"], "YOUTUBE"


def test_no_lag_row_reason_is_refuted_by_a_reported_zero(world):
    key = _spend_only_key(world)
    [cell, *_] = _key_cells(world, "campaign", key, ("PRIMARY",))
    _unavailable(cell, NO_LAG_ROW)
    result = _cohort_values(world)
    assert result.status == "FAIL", result.lines
    [difference] = result.data["differences"]
    assert (difference["metric"], difference["table"], difference["expected"]) == (
        "unavailable_reason", NO_LAG_ROW, {"cohorted_conversions": 0.0, "cohorted_value": 0.0})


def test_measured_zero_without_a_lag_row_for_reported_conversions_is_a_difference(world):
    """The total reports a conversion and no lag row shows when it happened:
    the PRIMARY cells have no number; ALL_CONVERSIONS still reports zero."""
    key = _spend_only_key(world)
    total = next(r for r in world["campaign"]["raw"] if r["run_id"] == "new"
                 and (r["date"], r["ad_network_type"]) == key)
    total["conversions"] = 1.5
    cells = _key_cells(world, "campaign", key, ("PRIMARY",))
    for cell in cells:
        cell.update(unknown_lag_conversions=None, unknown_lag_value=None)
    result = _cohort_values(world)
    assert result.status == "FAIL", result.lines
    assert len(result.data["differences"]) == len(cells)
    assert {(d["basis"], d["metric"], d["expected"]) for d in result.data["differences"]} == {
        ("PRIMARY", "lag rows", NO_LAG_ROW)}
    for cell in cells:
        _unavailable(cell, NO_LAG_ROW)
    assert _cohort_values(world).status == "PASS"


@pytest.mark.parametrize("grain, reason", [
    ("asset", "capped by reporting window"), ("asset", "first snapshot unknown"),
    ("asset", "before first snapshot"), ("asset", "seed only"), ("asset", "gap exceeded"),
    ("asset", "no observation yet"),
])
def test_reasons_the_raw_number_cannot_refute_are_skipped(world, grain, reason):
    cell = next(r for r in world[grain]["cohort"] if r["cohorted_conversions"])
    _unavailable(cell, reason)
    result = _cohort_values(world)
    assert result.status == "PASS", result.lines
    assert result.data["grains"][grain][cell["metric_basis"]]["skipped"] == 1


@pytest.mark.parametrize("grain", ["campaign", "asset"])
def test_an_unavailable_reason_the_checker_does_not_know_is_a_difference(world, grain):
    cell = next(r for r in world[grain]["cohort"] if r["cohorted_conversions"])
    _unavailable(cell, "invented reason")
    result = _cohort_values(world)
    assert result.status == "FAIL"
    [difference] = result.data["differences"]
    assert (difference["metric"], difference["table"]) == ("unavailable_reason", "invented reason")


def test_carried_and_measured_cells_on_complete_raw_data_still_pass(world):
    result = _cohort_values(world)
    assert result.status == "PASS", result.lines
    assert result.data["differences"] == []


# ----------------------------------------- spending keys and the first snapshot


def _with_ops(world, markers: list[tuple[date, datetime]], *, extra_observed: date | None = None,
              proven: bool = True):
    """The synthetic world with a run ledger: every observe run succeeded, and
    each first-snapshot marker (date, set_at) is proved by its own run's
    success row near set_at unless ``proven`` is false."""
    if extra_observed is not None:
        template = next(r for r in world["asset"]["observations"] if r["run_id"].endswith("-b"))
        world["asset"]["observations"].append({**template, "run_id": f"obs-{extra_observed:%m%d}-x",
                                               "observed_date": extra_observed})
    con = _build(world)
    con.execute("CREATE SCHEMA test_ops")
    runs = sorted({r["run_id"] for r in world["asset"]["observations"]})
    stages = [{"run_id": run, "account_id": 1, "stage": "observe", "status": "SUCCESS",
               "event_ts": datetime(2026, 3, 1, 4)} for run in runs]
    snapshots = []
    for index, (day, set_at) in enumerate(markers):
        run = f"marker-{index}"
        snapshots.append({"account_id": 1, "first_snapshot_date": day, "run_id": run, "set_at": set_at})
        stages.append({"run_id": run, "account_id": 1, "stage": "observe", "status": "SUCCESS",
                       "event_ts": set_at if proven else set_at + timedelta(days=5)})
    _create(con, "test_ops", "stages", stages)
    _create(con, "test_ops", "first_snapshot", snapshots,
            ["account_id", "first_snapshot_date", "run_id", "set_at"])
    return con


def _spending(con, ops: str | None = "test_ops"):
    ds = nc.Datasets(raw="test_raw", reporting="test_reporting", ops=ops)
    [result] = nc.run_checks(nc.DuckDBSource(con), ds, ages=AGES, checks=["spending_keys"])
    return result


def _drop_asset_day0(world, before: date) -> int:
    """Remove the age 0 asset rows the pipeline leaves out before a first snapshot."""
    kept = [r for r in world["asset"]["cohort"]
            if not (r["cohort_day"] == 0 and r["click_date"] + timedelta(days=1) < before)]
    dropped = len(world["asset"]["cohort"]) - len(kept)
    world["asset"]["cohort"] = kept
    return dropped


def test_spending_keys_do_not_expect_age_0_asset_rows_before_the_first_snapshot(world):
    first = date(2026, 3, 4)
    assert _drop_asset_day0(world, first) > 0
    con = _with_ops(world, [(first, datetime(2026, 3, 4, 4))])
    result = _spending(con)
    assert result.status == "PASS", result.lines
    left_out = result.data["grains"]["asset"]["left_out_before_first_snapshot"]
    spending_days = {r["date"] for r in world["asset"]["raw"] if r["run_id"] == "new" and r["cost_micros"]}
    assert left_out == len({(r["date"], r["asset_id"], r["ad_network_type"]) for r in world["asset"]["raw"]
                            if r["run_id"] == "new" and r["cost_micros"]
                            and r["date"] + timedelta(days=1) < first}) > 0
    assert spending_days
    assert f"age 0 rows left out before the first snapshot {left_out}" in "\n".join(result.lines)
    # Without the run ledger the marker is unknown and every row is expected.
    assert _spending(con, ops=None).status == "FAIL"


@pytest.mark.parametrize("marker, observed, proven, expected", [
    # Dated after the run day and after the latest observation: the run never saw it.
    (date(2026, 3, 12), None, True, "FAIL"),
    # One day after the run day, with the account's reading of that day: seen.
    (date(2026, 3, 11), date(2026, 3, 11), True, "PASS"),
    # One day after the run day, without a reading of that day: not seen.
    (date(2026, 3, 11), None, True, "FAIL"),
    # No success row of its run near set_at: no proof, no marker.
    (date(2026, 3, 4), None, False, "FAIL"),
], ids=["after the run's reach", "ahead of UTC with its reading", "ahead of UTC without a reading",
        "unproven"])
def test_a_first_snapshot_the_run_cannot_have_seen_does_not_exist(world, marker, observed, proven, expected):
    """A marker the run cannot have seen leaves the age 0 rows in place as
    'first snapshot unknown', so they are expected and their absence fails."""
    _drop_asset_day0(world, date(2026, 3, 4))
    con = _with_ops(world, [(marker, datetime.combine(marker, datetime.min.time()) + timedelta(hours=4))],
                    extra_observed=observed, proven=proven)
    assert _spending(con).status == expected


def test_spending_keys_pass_on_the_pipeline_world_with_a_first_snapshot_inside_the_window(spend_days):
    """The production chain leaves out the age 0 asset rows of click days before
    the first snapshot; the check reads the same marker and expects none of them."""
    connection = duckdb.connect()
    spend_days._seed_world(connection)
    connection.execute(f"UPDATE first_snapshot SET first_snapshot_date = DATE '{spend_days.DAY_C.isoformat()}'")
    spend_days._build(connection)
    for table in ("lag_campaign", "lag_asset_group", "conv_campaign", "conv_asset_group", "raw_observations"):
        connection.execute(f'CREATE OR REPLACE VIEW raw."{table}" AS SELECT * FROM main."{table}"')
    _raw_settings(connection)
    connection.execute(
        'CREATE OR REPLACE VIEW reporting."performance_campaign" AS SELECT *,'
        f" DATE '{spend_days.AS_OF.isoformat()}' AS as_of FROM main.\"int_performance_campaign\"")
    connection.execute("CREATE SCHEMA ops")
    for table in ("stages", "first_snapshot"):
        connection.execute(f'CREATE VIEW ops."{table}" AS SELECT * FROM main."{table}"')
    dropped = connection.execute(
        "SELECT COUNT(*) FROM reporting.cohort_asset WHERE cohort_day = 0 AND click_date = ?",
        [spend_days.DAY_A]).fetchone()[0]
    assert dropped == 0, "the pipeline keeps no age 0 asset row before the first snapshot"
    ds = nc.Datasets(raw="raw", reporting="reporting", ops="ops")
    [result] = nc.run_checks(nc.DuckDBSource(connection), ds, ages=spend_days.DEFAULT_COHORT_DAYS,
                             checks=["spending_keys"])
    assert result.status == "PASS", result.lines
    assert result.data["grains"]["asset"]["left_out_before_first_snapshot"] > 0


# ------------------------------- PRIMARY evidence: the campaign rows decide


LAG_INSERT = ("INSERT INTO {table} (run_id, loaded_at, account_id, campaign_id,{group} date, ad_network_type,"
              " conversion_action, conversion_action_name, conversion_lag_bucket, conversions, conversions_value,"
              " all_conversions, all_conversions_value) VALUES ('lag-run', TIMESTAMP '2026-08-12 03:00:00', 1, 10,"
              "{group_id} DATE '{day}', 'SEARCH', '{action}', 'Lead', 'LESS_THAN_ONE_DAY', {counted}, {all})")


def _lead_lag(spend_days, grain: str, counted: str) -> str:
    """A day-0 lag row of the Lead action (flag false in the settings) on DAY_A SEARCH."""
    return LAG_INSERT.format(
        table="lag_campaign" if grain == "campaign" else "lag_asset_group",
        group="" if grain == "campaign" else " asset_group_id,",
        group_id="" if grain == "campaign" else " 100,",
        day=spend_days.DAY_A.isoformat(), action=spend_days.LEAD, counted=counted, all="1.0, 10.0")


def _world_from_raw(spend_days, *statements: str, entity_rows: list[tuple] | None = None):
    """The production chain on the invented account after the raw rows were changed."""
    connection = duckdb.connect()
    spend_days._seed_world(connection, entity_rows=entity_rows)
    for statement in statements:
        connection.execute(statement)
    spend_days._build(connection)
    for table in ("lag_campaign", "lag_asset_group", "conv_campaign", "conv_asset_group", "raw_observations"):
        connection.execute(f'CREATE OR REPLACE VIEW raw."{table}" AS SELECT * FROM main."{table}"')
    _raw_settings(connection)
    connection.execute(
        'CREATE OR REPLACE VIEW reporting."performance_campaign" AS SELECT *,'
        f" DATE '{spend_days.AS_OF.isoformat()}' AS as_of FROM main.\"int_performance_campaign\"")
    return connection


def _group_primary_d1(spend_days, connection) -> float:
    return connection.execute(
        "SELECT cohorted_conversions FROM reporting.cohort_asset_group WHERE click_date = ?"
        " AND asset_group_id = 100 AND ad_network_type = 'SEARCH' AND metric_basis = 'PRIMARY'"
        " AND cohort_day = 1", [spend_days.DAY_A]).fetchone()[0]


def test_asset_group_rows_are_no_primary_evidence_where_the_campaign_rows_decide(spend_days):
    """The campaign lag row of Lead counts nothing on DAY_A SEARCH; its asset
    group's row counts one. The campaign decides: Lead is no PRIMARY member,
    and the asset-group PRIMARY cells leave it out."""
    connection = _world_from_raw(spend_days, _lead_lag(spend_days, "campaign", "0.0, 0.0"),
                                 _lead_lag(spend_days, "asset_group", "1.0, 10.0"))
    assert _group_primary_d1(spend_days, connection) == pytest.approx(1.1), "the pipeline leaves Lead out"
    result = _checks_on(spend_days, connection, "cohort_values")["cohort_values"]
    assert result.status == "PASS", result.lines
    # Counted or not, a sum the raw rows cannot give is still a difference.
    connection.execute("UPDATE reporting.cohort_asset_group SET cohorted_conversions = 1.6 WHERE click_date = ?"
                       " AND asset_group_id = 100 AND ad_network_type = 'SEARCH' AND metric_basis = 'PRIMARY'"
                       " AND cohort_day = 1", [spend_days.DAY_A])
    result = _checks_on(spend_days, connection, "cohort_values")["cohort_values"]
    assert result.status == "FAIL"
    [difference] = result.data["differences"]
    assert (difference["grain"], difference["basis"], difference["metric"]) == (
        "asset_group", "PRIMARY", "cohorted_conversions")


def test_an_action_the_campaign_rows_leave_open_counts_when_its_settings_flag_says_primary(spend_days):
    """The same rows with Lead PRIMARY by its settings flag: the pipeline
    counts it. The checker reads no settings, so it accepts either sum."""
    entities = [(spend_days.DAY_A, 1, 501, "Purchase", "ENABLED", 30, True, False, "entity-run"),
                (spend_days.DAY_A, 1, 502, "Store visit", "ENABLED", 45, False, False, "entity-run"),
                (spend_days.DAY_A, 1, 503, "Lead", "ENABLED", 30, True, False, "entity-run")]
    connection = _world_from_raw(spend_days, _lead_lag(spend_days, "campaign", "0.0, 0.0"),
                                 _lead_lag(spend_days, "asset_group", "1.0, 10.0"), entity_rows=entities)
    assert _group_primary_d1(spend_days, connection) == pytest.approx(2.1), "the flag makes Lead PRIMARY"
    result = _checks_on(spend_days, connection, "cohort_values")["cohort_values"]
    assert result.status == "PASS", result.lines


def test_asset_group_rows_are_primary_evidence_where_the_campaign_tables_hold_no_row(spend_days):
    connection = _world_from_raw(spend_days, _lead_lag(spend_days, "asset_group", "1.0, 10.0"))
    assert _group_primary_d1(spend_days, connection) == pytest.approx(2.1), "the pipeline counts Lead"
    result = _checks_on(spend_days, connection, "cohort_values")["cohort_values"]
    assert result.status == "PASS", result.lines
    connection.execute("UPDATE reporting.cohort_asset_group SET cohorted_conversions = 1.1 WHERE click_date = ?"
                       " AND asset_group_id = 100 AND ad_network_type = 'SEARCH' AND metric_basis = 'PRIMARY'"
                       " AND cohort_day = 1", [spend_days.DAY_A])
    result = _checks_on(spend_days, connection, "cohort_values")["cohort_values"]
    assert result.status == "FAIL"
    [difference] = result.data["differences"]
    assert (difference["grain"], difference["table"], difference["expected"]) == (
        "asset_group", 1.1, pytest.approx(2.1))


# ------------------------- a refutable reason needs the raw data to allow it


def test_a_lag_cell_relabelled_with_a_reason_its_raw_rows_do_not_allow_is_a_difference(world):
    """The day-0 lag row holds no count: the named action cells have no number,
    for a lag row without a number, not for a missing total row."""
    key = _converting_key(world)
    row = next(r for r in world["campaign"]["lag"] if r["run_id"] == "new"
               and (r["date"], r["ad_network_type"]) == key and r["conversion_lag_bucket"] == "LESS_THAN_ONE_DAY")
    row["conversions"] = None
    cells = _key_cells(world, "campaign", key)
    for cell in cells:
        _unavailable(cell, LAG_ROW_WITHOUT_NUMBER if cell["metric_basis"] == "PRIMARY" else nc.NO_TOTAL_ROW)
    named = [cell for cell in cells if cell["metric_basis"] == "CONVERSION_ACTION"]
    result = _cohort_values(world)
    assert result.status == "FAIL", result.lines
    assert len(result.data["differences"]) == len(named) > 0
    assert {(d["basis"], d["metric"], d["table"], d["expected"]) for d in result.data["differences"]} == {
        ("CONVERSION_ACTION", "unavailable_reason", nc.NO_TOTAL_ROW, LAG_ROW_WITHOUT_NUMBER)}
    for cell in named:
        _unavailable(cell, LAG_ROW_WITHOUT_NUMBER)
    result = _cohort_values(world)
    assert result.status == "PASS", result.lines


def test_an_asset_cell_without_any_reading_is_no_observation_without_a_number(world):
    cell = next(r for r in world["asset"]["cohort"] if r["cohort_day"] == 1)
    cells = _asset_key_cells(world, cell)
    world["asset"]["observations"] = [r for r in world["asset"]["observations"] if not (
        r["click_date"] == cell["click_date"] and r["asset_id"] == cell["asset_id"]
        and r["ad_network_type"] == cell["ad_network_type"] and r["metric_basis"] == cell["metric_basis"])]
    for row in cells:
        _unavailable(row, OBSERVATION_WITHOUT_NUMBER)
    result = _cohort_values(world)
    assert result.status == "FAIL", result.lines
    assert len(result.data["differences"]) == len(cells) > 1
    assert {(d["metric"], d["table"], d["expected"]) for d in result.data["differences"]} == {
        ("unavailable_reason", OBSERVATION_WITHOUT_NUMBER, "no reading")}
    for row in cells:
        _unavailable(row, "gap exceeded")
    assert _cohort_values(world).status == "PASS"


def _empty_reading_key(world, ages: list[int]) -> tuple[list[dict], date]:
    """Asset 1000, SEARCH, PRIMARY, clicked on FIRST: its reading of the D3
    morning holds no count. The D3 cell, on that reading's own day, is
    unavailable for it; cells on the given later ages are added."""
    template = next(r for r in world["asset"]["cohort"] if r["click_date"] == FIRST and r["asset_id"] == 1000
                    and r["ad_network_type"] == "SEARCH" and r["metric_basis"] == "PRIMARY"
                    and r["cohort_day"] == 3)
    observed = FIRST + timedelta(days=4)
    for reading in world["asset"]["observations"]:
        if (reading["click_date"], reading["asset_id"], reading["ad_network_type"], reading["metric_basis"],
                reading["observed_date"]) == (FIRST, 1000, "SEARCH", "PRIMARY", observed):
            reading["conversions"] = None
    _unavailable(template, OBSERVATION_WITHOUT_NUMBER)
    added = [{**template, "cohort_day": age} for age in ages]
    world["asset"]["cohort"] += added
    return added, observed


def _before_seed(world, seed: date, keep: list[dict]) -> None:
    """Every other asset cell whose morning falls before the seed is
    unavailable, as the pipeline publishes it."""
    for cell in world["asset"]["cohort"]:
        if cell["click_date"] + timedelta(days=cell["cohort_day"] + 1) < seed and not any(cell is k for k in keep):
            _unavailable(cell, "before first snapshot")


def _asset_reasons(world, cells: list[dict], reason: str, seed: date | None = None):
    """check 7 once the cells carry the reason; with a seed, the run ledger
    marks that day as the account's first snapshot."""
    for cell in cells:
        _unavailable(cell, reason)
    if seed is None:
        con, ops = _build(world), None
    else:
        _before_seed(world, seed, cells)
        con = _with_ops(world, [(seed, datetime.combine(seed, datetime.min.time()) + timedelta(hours=4))])
        ops = "test_ops"
    ds = nc.Datasets(raw="test_raw", reporting="test_reporting", ops=ops)
    [result] = nc.run_checks(nc.DuckDBSource(con), ds, ages=AGES, checks=["cohort_values"])
    return result


def test_an_older_reading_without_a_number_that_would_be_carried_allows_the_reason(world):
    """Four days back, not the seed: the reading would be carried, so its
    missing count is the reason."""
    [cell], _ = _empty_reading_key(world, [7])
    result = _asset_reasons(world, [cell], OBSERVATION_WITHOUT_NUMBER)
    assert result.status == "PASS", result.lines


def test_a_reading_too_old_to_carry_is_a_gap_whatever_it_holds(world):
    """Six days back, the reading is never read: the cell is a gap exceeded.
    Another key's reading on the cell's morning keeps that morning inside the
    observation stream, so no earlier reason applies."""
    [cell], _ = _empty_reading_key(world, [9])
    other = next(r for r in world["asset"]["observations"] if r["asset_id"] != 1000)
    world["asset"]["observations"].append({**other, "run_id": "obs-late", "observed_date": FIRST + timedelta(days=10)})
    result = _asset_reasons(world, [cell], OBSERVATION_WITHOUT_NUMBER)
    assert result.status == "FAIL", result.lines
    [difference] = result.data["differences"]
    assert (difference["metric"], difference["table"]) == ("unavailable_reason", OBSERVATION_WITHOUT_NUMBER)
    assert "6 days" in difference["expected"]
    assert _asset_reasons(world, [cell], "gap exceeded").status == "PASS"


def test_the_observation_reach_counts_readings_of_clicks_before_the_window(world):
    """The key's reading three days before the D9 morning holds no count, and
    the only observation of that morning belongs to a click day before the
    checked window. The pipeline bounds the account's reach over every click
    date, so the morning is inside the stream and the reading is the reason."""
    [cell], observed = _empty_reading_key(world, [9])
    own = next(r for r in world["asset"]["observations"]
               if (r["click_date"], r["asset_id"], r["ad_network_type"], r["metric_basis"], r["observed_date"])
               == (FIRST, 1000, "SEARCH", "PRIMARY", observed))
    morning = FIRST + timedelta(days=10)
    earlier = morning - timedelta(days=3)
    run_of_that_morning = max(r["run_id"] for r in world["asset"]["observations"] if r["observed_date"] == earlier)
    world["asset"]["observations"] += [
        {**own, "run_id": run_of_that_morning, "observed_date": earlier},
        {**own, "run_id": "obs-early-click", "click_date": FIRST - timedelta(days=3), "observed_date": morning,
         "conversions": 1.0},
    ]
    result = _asset_reasons(world, [cell], OBSERVATION_WITHOUT_NUMBER)
    assert result.status == "PASS", result.lines


def test_many_actions_of_unknown_membership_that_add_nothing_keep_one_sum():
    """Thirty actions whose only lag row closes after the cell's age each add
    zero. The sums stay the known member's own, once."""
    members = {(FIRST, 1, "actions/1")}
    rows = [_lag_row("actions/1", 1.0, 10.0)] + [
        _lag_row(f"actions/{n}", 1.0, 10.0, "TWO_TO_THREE_DAYS") for n in range(100, 130)]
    totals = {"conversions": 1.0, "conversions_value": 10.0, "cost": 1.0}
    outcome = nc._lag_outcome(_lag_cell(), rows, {}, totals, members, 90)
    assert outcome.numbers == ((1.0, 10.0),)
    assert outcome.reasons == frozenset()


def test_a_seed_reading_without_a_number_is_seed_only(world):
    """The empty reading is the account's first snapshot: a later cell that
    would read it is seed only. Its own day still measures it, so the D3
    cell keeps the reason. Without the run ledger the seed is unknown."""
    [cell], observed = _empty_reading_key(world, [7])
    result = _asset_reasons(world, [cell], OBSERVATION_WITHOUT_NUMBER, observed)
    assert result.status == "FAIL", result.lines
    [difference] = result.data["differences"]
    assert (difference["metric"], difference["table"]) == ("unavailable_reason", OBSERVATION_WITHOUT_NUMBER)
    assert "seed" in difference["expected"]
    assert _asset_reasons(world, [cell], OBSERVATION_WITHOUT_NUMBER).status == "PASS"
    assert _asset_reasons(world, [cell], "seed only", observed).status == "PASS"


# ---------------------- a capped rung off a bucket boundary has no number


CAP_REASON = "reporting window is not a lag bucket boundary"


def _cap_rung(world, basis: str, provenance: str) -> dict:
    """A measured D28 window rung of a converting campaign key, holding the sum
    of its closed buckets: the number a checker that sums buckets expects."""
    template = next(r for r in world["campaign"]["cohort"] if r["metric_basis"] == basis
                    and r["cohort_day"] == 3 and r["cohorted_conversions"])
    lag = [r for r in world["campaign"]["lag"] if r["date"] == template["click_date"]
           and r["ad_network_type"] == template["ad_network_type"]]
    count, value = _prefix(lag, basis, 28)
    for row in world["campaign"]["cohort"]:
        if (row["click_date"], row["metric_basis"]) == (template["click_date"], basis):
            row["window_days"] = 28
    rung = {**template, "cohort_day": 28, "is_window_rung": True, "window_days": 28,
            "window_provenance": provenance, "cohorted_conversions": count, "cohorted_value": value}
    world["campaign"]["cohort"].append(rung)
    if provenance != "capped by reporting window":
        # An action whose own window is 28 days reads its raw total.
        total = next(r for r in world["campaign"]["conv" if basis == "CONVERSION_ACTION" else "raw"]
                     if r["run_id"] == "new" and r["date"] == rung["click_date"]
                     and r["ad_network_type"] == rung["ad_network_type"])
        rung.update(cohorted_conversions=total["conversions"], cohorted_value=total["conversions_value"])
    return rung


def _cli_cohort_values(world, tmp_path, monkeypatch, capsys, *, config_days: int, flag_days: int | None = None):
    """check 7 through the command line on a DuckDB file, the reporting window
    read from the config (or the flag)."""
    import yaml

    con = _build(world)
    con.execute("CREATE SCHEMA test_ops")
    runs = sorted({r["run_id"] for r in world["asset"]["observations"]})
    _create(con, "test_ops", "stages", [{"run_id": run, "account_id": 1, "stage": "observe", "status": "SUCCESS",
                                         "event_ts": datetime(2026, 3, 1, 4)} for run in runs])
    _create(con, "test_ops", "first_snapshot", [{"account_id": 1, "first_snapshot_date": FIRST, "run_id": runs[0],
                                                 "set_at": datetime(2026, 3, 1, 4)}])
    db = tmp_path / "local.duckdb"
    db.unlink(missing_ok=True)
    con.execute(f"ATTACH '{db}' AS out")
    for schema in ("test_raw", "test_reporting", "test_ops"):
        con.execute(f"CREATE SCHEMA out.{schema}")
        for (table,) in con.execute(
            "SELECT table_name FROM duckdb_tables() WHERE database_name = 'memory' AND schema_name = ?",
            [schema],
        ).fetchall():
            con.execute(f"CREATE TABLE out.{schema}.{table} AS SELECT * FROM memory.{schema}.{table}")
    con.execute("DETACH out")
    raw = yaml.safe_load((PRODUCT / "config" / "example.yaml").read_text(encoding="utf-8"))
    raw["reporting_window_days"] = config_days
    raw["datasets"].update(raw="test_raw", reporting="test_reporting", ops="test_ops")
    config = tmp_path / "config.yaml"
    config.write_text(yaml.safe_dump(raw), encoding="utf-8")
    monkeypatch.delenv("PMAX_CONFIG", raising=False)
    argv = ["--config", str(config), "--duckdb", str(db), "--ages", "0,1,3", "--checks", "cohort_values", "--json"]
    if flag_days is not None:
        argv += ["--reporting-window-days", str(flag_days)]
    code = nc.main(argv)
    out = capsys.readouterr().out
    return code, (json.loads(out)["checks"][0] if out.strip() else None)


@pytest.mark.parametrize("basis", ["PRIMARY", "CONVERSION_ACTION"])
@pytest.mark.parametrize("provenance", ["capped by reporting window", "observed"],
                         ids=["action window capped", "action window equals the reporting window"])
def test_a_measured_rung_on_a_reporting_window_off_the_bucket_boundaries_is_a_difference(
        world, tmp_path, monkeypatch, capsys, basis, provenance):
    """Reporting window 28 days, the 14 to 21 and 21 to 30 day buckets around
    it: the D28 window rung is unavailable whatever the action's own window
    (30 capped to 28, or 28 itself), so a number in it is a difference."""
    rung = _cap_rung(world, basis, provenance)
    code, check = _cli_cohort_values(world, tmp_path, monkeypatch, capsys, config_days=28)
    assert code == 1 and check["status"] == "FAIL", check and check["lines"]
    [difference] = check["data"]["differences"]
    assert (difference["basis"], difference["metric"], difference["expected"]) == (
        basis, "reporting window", CAP_REASON)
    rung.update(window_provenance="capped by reporting window")
    _unavailable(rung, CAP_REASON)
    code, check = _cli_cohort_values(world, tmp_path, monkeypatch, capsys, config_days=28)
    assert code == 0 and check["status"] == "PASS", check["lines"]
    # Any other reason on that rung is refuted.
    rung["unavailable_reason"] = nc.NO_TOTAL_ROW
    code, check = _cli_cohort_values(world, tmp_path, monkeypatch, capsys, config_days=28)
    assert code == 1
    [difference] = check["data"]["differences"]
    assert (difference["metric"], difference["table"], difference["expected"]) == (
        "unavailable_reason", nc.NO_TOTAL_ROW, CAP_REASON)


def test_a_28_day_action_window_reads_its_total_under_a_longer_reporting_window(
        world, tmp_path, monkeypatch, capsys):
    """Reporting window 90: the same 28-day rung reads the raw total, and the
    flag overrides the config's reporting window."""
    _cap_rung(world, "PRIMARY", "observed")
    code, check = _cli_cohort_values(world, tmp_path, monkeypatch, capsys, config_days=90)
    assert code == 0 and check["status"] == "PASS", check["lines"]
    code, check = _cli_cohort_values(world, tmp_path, monkeypatch, capsys, config_days=90, flag_days=28)
    assert code == 1 and check["status"] == "FAIL"
    code, check = _cli_cohort_values(world, tmp_path, monkeypatch, capsys, config_days=28, flag_days=90)
    assert code == 0 and check["status"] == "PASS", check["lines"]


# ------------------------------ what a key without a known member can hold


def _lag_cell(**overrides):
    cell = {"click_date": FIRST, "account_id": 1, "metric_basis": "PRIMARY",
            "conversion_action_resource_name": None, "cohort_day": 1, "window_days": 30,
            "is_window_rung": False, "window_provenance": "observed"}
    return {**cell, **overrides}


def _lag_row(action: str, count: float, value: float, bucket: str = "LESS_THAN_ONE_DAY") -> dict:
    return {"conversion_action": action, "conversion_lag_bucket": bucket, "conversions": count,
            "conversions_value": value, "all_conversions": count, "all_conversions_value": value}


def test_a_key_with_only_an_action_of_unknown_membership_is_never_a_measured_zero():
    """The volume row reports one conversion and the only lag row belongs to
    an action whose membership rests on its settings flag. Flag false: no lag
    row for the reported conversion. Flag true: the action's own sum. Neither
    gives a measured zero."""
    outcome = nc._lag_outcome(_lag_cell(), [_lag_row("actions/9", 1.0, 10.0)], {},
                              {"conversions": 1.0, "conversions_value": 10.0, "cost": 1.0}, set(), 90)
    assert outcome.numbers == ((1.0, 10.0),)
    assert outcome.reasons == frozenset({"no lag row for reported conversions"})


def test_an_action_of_unknown_membership_with_nothing_inside_the_age_can_be_a_zero():
    """Its only lag row closes after the cell's age: as a member it gives the
    key rows and a zero at this age."""
    outcome = nc._lag_outcome(_lag_cell(), [_lag_row("actions/9", 1.0, 10.0, "TWO_TO_THREE_DAYS")], {},
                              {"conversions": 1.0, "conversions_value": 10.0, "cost": 1.0}, set(), 90)
    assert outcome.numbers == ((0.0, 0.0),)


def test_a_known_member_keeps_the_sum_with_and_without_the_unknown_action():
    members = {(FIRST, 1, "actions/1")}
    outcome = nc._lag_outcome(
        _lag_cell(), [_lag_row("actions/1", 1.1, 35.1), _lag_row("actions/9", 1.0, 10.0)], {},
        {"conversions": 2.1, "conversions_value": 45.1, "cost": 1.0}, members, 90)
    assert outcome.numbers == ((1.1, 35.1), (2.1, 45.1))
    assert outcome.reasons == frozenset()


# ---------------- a reading without a number where an earlier reason applies


def test_a_reading_without_a_number_beyond_the_reporting_window_is_the_cap(world):
    """Age 7 reads the morning of day 8. Under a 7-day reporting window that
    morning is past the window, which the pipeline says first."""
    [cell], _ = _empty_reading_key(world, [7])
    _unavailable(cell, OBSERVATION_WITHOUT_NUMBER)
    ds = nc.Datasets(raw="test_raw", reporting="test_reporting")
    [result] = nc.run_checks(nc.DuckDBSource(_build(world)), ds, ages=AGES, checks=["cohort_values"],
                             reporting_window_days=7)
    assert result.status == "FAIL", result.lines
    [difference] = result.data["differences"]
    assert (difference["metric"], difference["table"]) == ("unavailable_reason", OBSERVATION_WITHOUT_NUMBER)
    assert "capped by reporting window" in difference["expected"]


def test_a_reading_without_a_number_before_the_first_snapshot_is_before_first_snapshot(world):
    """The account's first snapshot is dated after the cell's morning."""
    [cell], _ = _empty_reading_key(world, [7])
    result = _asset_reasons(world, [cell], OBSERVATION_WITHOUT_NUMBER, seed=AS_OF)
    assert result.status == "FAIL", result.lines
    difference = next(d for d in result.data["differences"] if d["table"] == OBSERVATION_WITHOUT_NUMBER
                      and "cohort_day=7" in d["cell"])
    assert "before first snapshot" in difference["expected"]


def test_reporting_window_flag_of_zero_is_refused(world, tmp_path, monkeypatch, capsys):
    code, _ = _cli_cohort_values(world, tmp_path, monkeypatch, capsys, config_days=90, flag_days=0)
    assert code == 2


def test_a_reading_without_a_number_after_the_last_observation_is_no_observation_yet(world):
    """Age 9 reads a morning the observation stream never reached, which the
    pipeline says before it looks at the reading."""
    [cell], _ = _empty_reading_key(world, [9])
    result = _asset_reasons(world, [cell], OBSERVATION_WITHOUT_NUMBER)
    assert result.status == "FAIL", result.lines
    [difference] = result.data["differences"]
    assert "no observation yet" in difference["expected"]
    assert _asset_reasons(world, [cell], "no observation yet").status == "PASS"


# ------------------- a closed shorter action's last bucket (aggregate rungs)


SHORT_ACTION = "customers/1/conversionActions/7"


def _d30_world(world, maturity: str = "immature", short_action: bool = True,
               long_window: int = 30) -> tuple[list[dict], dict]:
    """Campaign, 1 March, SEARCH: the raw settings give the 90-day action of
    the world a 30-day window that day (``long_window``), and (with
    ``short_action``) a 20-day action reports 1 conversion worth 50 in the 14
    to 21 day bucket, which ends after its own window. The D30 window rungs
    of PRIMARY and ALL_CONVERSIONS hold the 30-day action's closed buckets
    plus the 20-day action's last bucket."""
    key = (FIRST, "SEARCH")
    _set_window(world, FIRST, long_window)
    if short_action:
        _set_window(world, FIRST, 20, action=7)
    latest = [r for r in world["campaign"]["lag"] if r["run_id"] == "new" and (r["date"], r["ad_network_type"]) == key]
    extra = (1.0, 50.0) if short_action else (0.0, 0.0)
    bucket = {**latest[0], "conversion_action": SHORT_ACTION, "conversion_lag_bucket": "FOURTEEN_TO_TWENTY_ONE_DAYS",
              "conversions": 1.0, "conversions_value": 50.0, "all_conversions": 1.0, "all_conversions_value": 50.0}
    for row in world["campaign"]["cohort"]:
        if (row["click_date"], row["ad_network_type"]) == key:
            row["window_days"] = 30
    if short_action:
        world["campaign"]["lag"].append(bucket)
        named = [r for r in world["campaign"]["cohort"] if (r["click_date"], r["ad_network_type"]) == key
                 and r["metric_basis"] == "CONVERSION_ACTION"]
        world["campaign"]["cohort"] += [{**row, "conversion_action_resource_name": SHORT_ACTION,
                                         "conversion_action_id": 7, "window_days": 20, "cohorted_conversions": 0.0,
                                         "cohorted_value": 0.0, "unknown_lag_conversions": 0.0,
                                         "unknown_lag_value": 0.0} for row in named]
    template = next(r for r in world["campaign"]["cohort"] if (r["click_date"], r["ad_network_type"]) == key
                    and r["metric_basis"] == "PRIMARY" and r["cohort_day"] == 3)
    unknown = next(r for r in latest if r["conversion_lag_bucket"] == "UNKNOWN")
    rungs = {}
    for basis in ("PRIMARY", "ALL_CONVERSIONS"):
        count, value = _prefix(latest, basis, 30)
        all_basis = basis == "ALL_CONVERSIONS"
        rungs[basis] = {**template, "metric_basis": basis, "cohort_day": 30, "is_window_rung": True,
                        "window_days": 30, "maturity": maturity,
                        "cohorted_conversions": count + extra[0], "cohorted_value": value + extra[1],
                        "unknown_lag_conversions": unknown["all_conversions" if all_basis else "conversions"],
                        "unknown_lag_value": unknown["all_conversions_value" if all_basis else "conversions_value"]}
        world["campaign"]["cohort"].append(rungs[basis])
    return latest + ([bucket] if short_action else []), rungs


def test_an_aggregate_rung_counts_the_last_bucket_of_a_closed_shorter_action(world):
    """At D30 the 20-day action has closed, so its 14 to 21 day bucket counts on
    PRIMARY and ALL_CONVERSIONS. The rung without it is a difference."""
    _, rungs = _d30_world(world)
    result = _cohort_values(world)
    assert result.status == "PASS", result.lines
    for rung in rungs.values():
        rung["cohorted_conversions"] -= 1.0
        rung["cohorted_value"] -= 50.0
    result = _cohort_values(world)
    assert result.status == "FAIL"
    assert {(d["basis"], d["metric"]) for d in result.data["differences"]} == {
        (basis, metric) for basis in ("PRIMARY", "ALL_CONVERSIONS")
        for metric in ("cohorted_conversions", "cohorted_value")}
    expected = {(d["basis"], d["metric"]): d["expected"] for d in result.data["differences"]}
    assert expected[("PRIMARY", "cohorted_value")] == pytest.approx(rungs["PRIMARY"]["cohorted_value"] + 50.0)


def _volume_row(world, key: tuple[date, str]) -> dict:
    return next(r for r in world["campaign"]["raw"] if r["run_id"] == "new" and (r["date"], r["ad_network_type"]) == key)


def _volume_holds_every_bucket(world, lag: list[dict]) -> dict:
    """The volume row of 1 March, SEARCH, as Google totals the lag rows: every bucket, unknown lag included."""
    volume = _volume_row(world, (FIRST, "SEARCH"))
    for column in ("conversions", "conversions_value", "all_conversions", "all_conversions_value"):
        volume[column] = sum(r[column] for r in lag)
    return volume


def test_a_complete_aggregate_window_rung_is_compared_with_the_volume_total(world):
    """The volume row is a second source the prefix rule does not touch. Its
    click-day total equals the complete D30 rung plus its unknown lag; where
    it reports more than the lag rows carry, the rung agrees with the lag rows
    and still fails. A difference inside the reconciliation tolerance passes,
    and an immature rung is not compared."""
    lag, rungs = _d30_world(world, maturity="complete", short_action=False)
    volume = _volume_holds_every_bucket(world, lag)
    assert _cohort_values(world).status == "PASS"
    volume["conversions"] += 2.0
    result = _cohort_values(world)
    assert result.status == "FAIL", result.lines
    [difference] = result.data["differences"]
    assert (difference["basis"], difference["metric"]) == ("PRIMARY", "volume total")
    assert difference["expected"]["conversions"] == pytest.approx(volume["conversions"])
    assert result.data["volume"]["campaign"]["PRIMARY"] == {"compared": 1, "left_out": 0, "differ": 1}
    volume["conversions"] -= 2.0
    volume["conversions_value"] *= 1.005
    assert _cohort_values(world).status == "PASS"
    volume["conversions_value"] *= 1.1
    assert _cohort_values(world).status == "FAIL"
    rungs["PRIMARY"]["maturity"] = "immature"
    assert _cohort_values(world).status == "PASS"


def test_a_rung_capped_by_the_reporting_window_is_left_out_of_the_volume_comparison(world):
    """Under a 30-day reporting window the 90-day action's D30 rung is capped:
    it ends before the action does and is left out."""
    _, rungs = _d30_world(world, maturity="complete", short_action=False, long_window=90)
    for rung in rungs.values():
        rung["window_provenance"] = "capped by reporting window"
    result = _run(world, reporting_window_days=30)["cohort_values"]
    assert result.status == "PASS", result.lines
    assert result.data["volume"]["campaign"]["PRIMARY"] == {"compared": 0, "left_out": 1, "differ": 0}


# ----------------------------- lag rows that carry nothing of the total


ZERO_ACTION = "customers/1/conversionActions/8"


def _zero_lag_row_world(world, conversions: float, value: float) -> list[dict]:
    """Campaign, 1 March, YOUTUBE spends; its only lag row belongs to an action
    with no primary evidence (primary by its settings flag at most) and
    counts all-conversions only. The volume row reports the given primary
    count and value, and 1 all-conversion worth 10, which the lag row carries."""
    key = (FIRST, "YOUTUBE")
    volume = _volume_row(world, key)
    volume.update(conversions=conversions, conversions_value=value, all_conversions=1.0, all_conversions_value=10.0)
    world["campaign"]["lag"].append({
        "account_id": 1, "campaign_id": 10, "date": FIRST, "ad_network_type": "YOUTUBE",
        "conversion_action": ZERO_ACTION, "conversion_lag_bucket": "LESS_THAN_ONE_DAY", "conversions": 0.0,
        "conversions_value": 0.0, "all_conversions": 1.0, "all_conversions_value": 10.0, "run_id": "new",
        "loaded_at": datetime(2026, 3, 10, 3)})
    cells = _key_cells(world, "campaign", key, ("PRIMARY", "ALL_CONVERSIONS"))
    for cell in cells:
        if cell["metric_basis"] == "ALL_CONVERSIONS":
            cell.update(cohorted_conversions=1.0, cohorted_value=10.0)
    return [cell for cell in cells if cell["metric_basis"] == "PRIMARY"]


def test_lag_rows_that_sum_to_nothing_beside_a_reported_total_have_no_number(world):
    """The volume row reports 2 primary conversions worth 90 and the key's lag
    rows on PRIMARY sum to zero: no lag row carries them. A measured zero is a
    difference; unavailable for a missing lag row passes."""
    primary = _zero_lag_row_world(world, 2.0, 90.0)
    for cell in primary:
        cell.update(unknown_lag_conversions=None, unknown_lag_value=None)
    result = _cohort_values(world)
    assert result.status == "FAIL", result.lines
    assert len(result.data["differences"]) == len(primary) > 0
    assert {(d["basis"], d["metric"], d["expected"]) for d in result.data["differences"]} == {
        ("PRIMARY", "lag rows", NO_LAG_ROW)}
    for cell in primary:
        _unavailable(cell, NO_LAG_ROW)
    assert _cohort_values(world).status == "PASS"


def test_lag_rows_that_sum_to_nothing_beside_a_reported_zero_stay_a_measured_zero(world):
    primary = _zero_lag_row_world(world, 0.0, 0.0)
    assert {(c["cohorted_conversions"], c["cohorted_value"]) for c in primary} == {(0.0, 0.0)}
    result = _cohort_values(world)
    assert result.status == "PASS", result.lines
    _unavailable(primary[0], NO_LAG_ROW)
    result = _cohort_values(world)
    assert result.status == "FAIL"
    [difference] = result.data["differences"]
    assert (difference["metric"], difference["table"]) == ("unavailable_reason", NO_LAG_ROW)


# --------------------------- due ages and key presence from the raw inputs


def test_a_window_reported_shorter_than_every_raw_settings_window_does_not_hide_due_rows(world):
    """The key's published rows claim a one-day window and its D3 rows are
    deleted; the raw settings give every action of the account 90 days, so D3
    is due and missing."""
    key = (date(2026, 3, 2), "SEARCH")
    for row in world["campaign"]["cohort"]:
        if (row["click_date"], row["ad_network_type"]) == key:
            row["window_days"] = 1
    world["campaign"]["cohort"] = [r for r in world["campaign"]["cohort"]
                                   if not ((r["click_date"], r["ad_network_type"]) == key and r["cohort_day"] == 3)]
    result = _run(world)["spending_keys"]
    assert result.status == "FAIL", result.lines
    for basis in ("PRIMARY", "ALL_CONVERSIONS"):
        entry = result.data["grains"]["campaign"][basis]
        assert (entry["missing_keys"], entry["ages"]["3"]["missing_keys"]) == (1, 1), basis
    assert result.data["settings_windows"] == {1: 90}


def test_a_spending_key_without_any_lag_grain_row_fails_whatever_the_ladder(world):
    """A ladder of age 0 alone leaves the Google lag grains no due age; a
    spending key that has no row there at all is still missing."""
    key = (date(2026, 3, 2), "SEARCH")
    world["campaign"]["cohort"] = [r for r in world["campaign"]["cohort"]
                                   if (r["click_date"], r["ad_network_type"]) != key]
    result = _run(world, ages=[0])["spending_keys"]
    assert result.status == "FAIL", result.lines
    for basis in ("PRIMARY", "ALL_CONVERSIONS"):
        entry = result.data["grains"]["campaign"][basis]
        assert (entry["missing_keys"], entry["keys_without_rows"]) == (1, 1), basis
        assert result.data["grains"]["asset_group"][basis]["keys_without_rows"] == 0
    assert "without any row" in "\n".join(result.lines)


def test_a_missing_boundary_day_of_the_reporting_window_is_a_difference(world):
    """1 March, the first of the nine published days, is removed from every
    published table. The interval comes from as_of and the reporting window,
    so raw still holds that day's keys and the checks find them missing."""
    for grain in ENTITIES:
        world[grain]["perf"] = [r for r in world[grain]["perf"] if r["date"] != FIRST]
        world[grain]["cohort"] = [r for r in world[grain]["cohort"] if r["click_date"] != FIRST]
    results = _run(world, reporting_window_days=9)
    assert results["raw_performance"].data["window"]["start"] == "2026-03-01"
    assert results["raw_performance"].status == "FAIL"
    assert results["raw_performance"].data["grains"]["campaign"]["only_raw"] == 2
    assert results["spending_keys"].status == "FAIL"


# -------------------- a reading not yet due, against the successful readings


def test_no_observation_yet_on_a_cell_whose_reading_succeeded_is_a_difference(world):
    """A measured asset D1 cell relabelled 'no observation yet' while the run
    ledger shows a successful reading of the account on its morning and later.
    A cell whose morning lies after the account's last successful reading
    keeps the reason."""
    cell = next(r for r in world["asset"]["cohort"] if r["click_date"] == FIRST and r["cohort_day"] == 1)
    late = {**cell, "click_date": LAST, "cohort_day": 3}
    world["asset"]["cohort"].append(late)
    for row in (cell, late):
        _unavailable(row, "no observation yet")
    con = _with_ops(world, [(FIRST, datetime(2026, 3, 1, 4))])
    ds = nc.Datasets(raw="test_raw", reporting="test_reporting", ops="test_ops")
    [result] = nc.run_checks(nc.DuckDBSource(con), ds, ages=AGES, checks=["cohort_values"])
    assert result.status == "FAIL", result.lines
    [difference] = result.data["differences"]
    assert (difference["metric"], difference["table"]) == ("unavailable_reason", "no observation yet")
    assert "cohort_day=1" in difference["cell"]
    wanted = (FIRST, cell["asset_id"], cell["ad_network_type"], cell["metric_basis"], FIRST + timedelta(days=2))
    reading = next(r for r in world["asset"]["observations"] if r["run_id"].endswith("-b") and (
        r["click_date"], r["asset_id"], r["ad_network_type"], r["metric_basis"], r["observed_date"]) == wanted)
    assert difference["expected"] == {"cohorted_conversions": reading["conversions"],
                                      "cohorted_value": reading["conversions_value"]}
    assert result.data["grains"]["asset"][cell["metric_basis"]]["skipped"] == 1


# ------------------------------------ a campaign whose name begins with Total


def test_a_campaign_named_total_fitness_is_kept_and_compared(world, tmp_path):
    """Summary rows carry their label in the first column or the campaign
    column; a campaign whose own name begins with "Total" is a campaign."""
    for row in world["campaign"]["perf"]:
        row["campaign_name"] = "Total Fitness"
    totals = _gads_world(world)
    header = ("Campaign status,Campaign,Budget,Currency code,Status,Campaign type,Conv. value,"
              "Conversions,Conv. rate,Cost / conv.,Impr.,Clicks,CTR,Cost")
    lines = ["Campaign report", '"March 1, 2026 - March 2, 2026"', f"Day,{header}"]
    for day in (FIRST, date(2026, 3, 2)):
        lines.append(_report_line(f"{day.isoformat()},", "Total Fitness", "Performance Max", totals[day])[:-4])
    lines.append("Total: Campaigns,,,,,,,1,1,1%,1,1,1,1%,1.00")
    lines.append(" --,Total: Account,,,EUR,,,1,1,1%,1,1,1,1%,1.00")
    path = _csv(tmp_path, "daily.csv", "\n".join(lines) + "\n")
    export = nc.parse_export(path)
    assert [(r.campaign, r.start) for r in export.rows] == [("Total Fitness", FIRST), ("Total Fitness", date(2026, 3, 2))]
    result = _run(world, exports=[path], reporting_window_days=9)["gads"]
    assert result.status == "PASS", result.lines
    assert result.data["files"][0]["compared_rows"] == 2


# ------------------------------------------------- one row per cohort cell


DAY_A_SEARCH = "click_date = DATE '2026-08-01' AND ad_network_type = 'SEARCH'"


@pytest.mark.parametrize("table, where", [
    ("cohort_asset", f"{DAY_A_SEARCH} AND asset_id = 1000 AND metric_basis = 'PRIMARY' AND cohort_day = 1"),
    ("cohort_campaign", "click_date = DATE '2026-08-01' AND ad_network_type = 'YOUTUBE'"
                        " AND metric_basis = 'PRIMARY' AND cohort_day = 3"),
], ids=["asset cell with a number", "campaign zero cell"])
def test_a_cohort_cell_published_twice_is_a_difference(spend_days, table, where):
    """A second row of one cell doubles it in every sum, also where the cell
    holds zero or sits at asset grain, where no cross-grain sum sees it."""
    result = _pipeline_checks(spend_days, "cohort_values",
                              mutate=f'INSERT INTO reporting."{table}" SELECT * FROM reporting."{table}"'
                                     f" WHERE {where}")["cohort_values"]
    assert result.status == "FAIL", result.lines
    [difference] = result.data["differences"]
    assert (difference["metric"], difference["table"], difference["expected"]) == ("rows per cell", 2, 1)
    grain = table.removeprefix("cohort_")
    assert result.data["side"][grain]["rows per cell"]["differ"] == 1


# ------------------------------- a lag cell's number is measured, never carried


@pytest.mark.parametrize("table, extra", [("cohort_campaign", "")])
def test_a_lag_cell_labelled_carried_is_a_difference(spend_days, table, extra):
    result = _pipeline_checks(
        spend_days, "cohort_values",
        mutate=f"UPDATE reporting.\"{table}\" SET provenance = 'carried'"
               f" WHERE {DAY_A_SEARCH} AND metric_basis = 'PRIMARY' AND cohort_day = 3{extra}",
    )["cohort_values"]
    assert result.status == "FAIL", result.lines
    [difference] = result.data["differences"]
    assert (difference["metric"], difference["table"], difference["expected"]) == (
        "provenance", "carried", "measured")


def test_a_lag_cell_labelled_carried_fails_check_4(spend_days):
    results = _full_checks(
        spend_days, "provenance",
        mutate=f"UPDATE reporting.\"cohort_campaign\" SET provenance = 'carried' WHERE {DAY_A_SEARCH}"
               " AND metric_basis = 'PRIMARY' AND cohort_day = 3")
    assert results["provenance"].status == "FAIL"
    assert results["provenance"].data["tables"]["cohort_campaign"]["unknown_provenance"] == 1


# ------------------- the reporting cap's reason stands on its own rung only


def test_the_reporting_cap_reason_on_an_ordinary_rung_is_a_difference(spend_days):
    """A measured D5 asset-group rung given the reporting cap's reason: the
    rung is no window rung on the reporting window's day, so its number is
    expected instead."""
    result = _pipeline_checks(
        spend_days, "cohort_values",
        mutate="UPDATE reporting.\"cohort_asset_group\" SET provenance = 'unavailable',"
               " unavailable_reason = 'reporting window is not a lag bucket boundary',"
               " cohorted_conversions = NULL, cohorted_value = NULL"
               " WHERE click_date = DATE '2026-08-02' AND asset_group_id = 100 AND ad_network_type = 'SEARCH'"
               " AND metric_basis = 'PRIMARY' AND cohort_day = 5",
    )["cohort_values"]
    assert result.status == "FAIL", result.lines
    [difference] = result.data["differences"]
    assert (difference["metric"], difference["table"]) == ("unavailable_reason", CAP_REASON)
    assert set(difference["expected"]) == {"cohorted_conversions", "cohorted_value"}


# ------------------------------- asset reasons derived from the run ledger


def _ledger_checks(spend_days, *checks: str, mutate: str | None = None) -> dict:
    """The pipeline world read with its run ledger: the stages and the first
    snapshot markers the pipeline read."""
    connection = _pipeline_world(spend_days, mutate)
    connection.execute("CREATE SCHEMA IF NOT EXISTS ops")
    for table in ("stages", "first_snapshot"):
        connection.execute(f'CREATE OR REPLACE VIEW ops."{table}" AS SELECT * FROM main."{table}"')
    ds = nc.Datasets(raw="raw", reporting="reporting", ops="ops")
    results = nc.run_checks(nc.DuckDBSource(connection), ds, ages=spend_days.DEFAULT_COHORT_DAYS, checks=checks)
    return {r.name: r for r in results}


ASSET_D1 = f"{DAY_A_SEARCH} AND asset_id = 1000 AND metric_basis = 'PRIMARY' AND cohort_day = 1"


def test_cohort_values_hold_on_the_pipeline_world_with_the_run_ledger(spend_days):
    result = _ledger_checks(spend_days, "cohort_values")["cohort_values"]
    assert result.status == "PASS", result.lines
    assert result.data["grains"]["asset"]["ALL_CONVERSIONS"]["skipped"] > 0
    assert not any(line.startswith("no ops dataset") for line in result.lines)


@pytest.mark.parametrize("reason", ["seed only"])
def test_an_asset_cell_with_a_reading_given_a_ledger_reason_is_a_difference(spend_days, reason):
    """The measured D1 cell's reading of 3 August holds a number; with the run
    ledger each of these reasons is derived, and none applies to it."""
    result = _ledger_checks(
        spend_days, "cohort_values",
        mutate=f"UPDATE reporting.\"cohort_asset\" SET provenance = 'unavailable', unavailable_reason = '{reason}',"
               f" cohorted_conversions = NULL, cohorted_value = NULL WHERE {ASSET_D1}",
    )["cohort_values"]
    assert result.status == "FAIL", result.lines
    [difference] = result.data["differences"]
    assert (difference["metric"], difference["table"]) == ("unavailable_reason", reason)
    assert set(difference["expected"]) == {"cohorted_conversions", "cohorted_value"}


def test_a_measured_asset_cell_the_ledger_puts_before_the_first_snapshot_is_a_difference(spend_days):
    """A first snapshot marker of 3 August: the D1 cell of 1 August reads the
    morning of 2 August, before it."""
    result = _ledger_checks(
        spend_days, "cohort_values",
        mutate="UPDATE main.\"first_snapshot\" SET first_snapshot_date = DATE '2026-08-03' WHERE account_id = 1",
    )["cohort_values"]
    assert result.status == "FAIL", result.lines
    assert ("provenance", "measured", "before first snapshot") in {
        (d["metric"], d["table"], d["expected"]) for d in result.data["differences"]}


# ------------------ a world whose actions end on 20 and 30 days, one click day


@pytest.fixture(scope="module")
def closed_actions():
    sql_tests = str(PRODUCT / "tests" / "sql")
    if sql_tests not in sys.path:
        sys.path.insert(0, sql_tests)
    import test_cohort_closed_action_buckets

    return test_cohort_closed_action_buckets


CLOSED_CLICK = date(2026, 7, 18)


def _closed_world(cb, mutate: str | None = None, *, seed: dict | None = None,
                  ladder: tuple[int, ...] | None = None, click: date = CLOSED_CLICK) -> duckdb.DuckDBPyConnection:
    """A 30-day and a 20-day action converting on 18 July (the 20-day action
    in its 14 to 21 day bucket), built and published by the production
    chain; the account has no asset observation at all. The account's
    shortest settings window is 20 days, every key's own window 30. ``seed``
    gives other lag, conversion, volume and settings rows for the click day,
    ``ladder`` another ladder and ``click`` another click day."""
    if seed is None:
        lag, snapshots = cb._two_window_world(click, 30)
        seed = {"lag": lag, "conv": {cb.LONG: (2.0, 90.0), cb.SHORT: (1.0, 50.0)},
                "volume": (3.0, 140.0, 3.0, 140.0), "snapshots": snapshots}
    ladder = ladder or cb.LADDER
    connection = duckdb.connect(":memory:", config={"threads": 1})
    cb._seed(connection, click=click, **seed)
    cb._build(connection, 90, ladder)
    config, ctx = cb._inputs(90, ladder)
    params = {"as_of": cb.AS_OF, "run_id": "closed-run"}
    for schema in ("raw", "reporting", "ops"):
        connection.execute(f"CREATE SCHEMA {schema}")
    for table in ("volume_campaign", "volume_asset_group", "volume_asset", "lag_campaign", "lag_asset_group",
                  "conv_campaign", "conv_asset_group", "raw_observations"):
        connection.execute(f'CREATE VIEW raw."{table}" AS SELECT * FROM main."{table}"')
    _raw_settings(connection)
    for table in ("stages", "first_snapshot"):
        connection.execute(f'CREATE VIEW ops."{table}" AS SELECT * FROM main."{table}"')
    for grain in ("campaign", "asset_group"):
        connection.execute(f'CREATE TABLE reporting."cohort_{grain}" AS SELECT * FROM main."cohort_{grain}"')
    connection.execute('CREATE TABLE reporting."cohort_asset" AS ' + cb.duckdb_sql(
        cb.insert_query(cb.load_manifest(cb.MANIFEST_PATH), config, ctx, "publish_reporting", "cohort_asset"),
        params))
    connection.execute('CREATE VIEW reporting."performance_campaign" AS SELECT *,'
                       f" DATE '{cb.AS_OF.isoformat()}' AS as_of FROM main.\"int_performance_campaign\"")
    if mutate:
        connection.execute(mutate)
    return connection


def _closed_checks(cb, *checks: str, mutate: str | None = None, ops: bool = False) -> dict:
    ds = nc.Datasets(raw="raw", reporting="reporting", ops="ops" if ops else None)
    results = nc.run_checks(nc.DuckDBSource(_closed_world(cb, mutate)), ds, ages=list(cb.LADDER), checks=checks)
    return {r.name: r for r in results}


def test_no_observation_yet_on_an_account_without_any_successful_reading_is_a_difference(closed_actions):
    """The account has no observation, so its asset cells are a gap, never a
    reading still to come."""
    cb = closed_actions
    assert _closed_checks(cb, "cohort_values", ops=True)["cohort_values"].status == "PASS"
    result = _closed_checks(
        cb, "cohort_values", ops=True,
        mutate="UPDATE reporting.\"cohort_asset\" SET unavailable_reason = 'no observation yet'"
               " WHERE metric_basis = 'PRIMARY' AND cohort_day = 7",
    )["cohort_values"]
    assert result.status == "FAIL", result.lines
    [difference] = result.data["differences"]
    assert (difference["metric"], difference["table"], difference["expected"]) == (
        "unavailable_reason", "no observation yet", "gap exceeded")


# --------------------------------- a window setting changed after the click

# One click day whose only action converts once, worth 50, in the 21 to 30
# day bucket. Its window is 17 days on the click date and 30 from day 8, so
# the conversion is counted: on day 24 the setting in force is 30 days. The
# ladder holds 17, so a D17 rung exists whichever window the day has.
CHANGE_LADDER = (1, 7, 14, 17, 21, 30)
CHANGE_DAY = CLOSED_CLICK + timedelta(days=8)


def _window_change_world(cb, published_window: int) -> duckdb.DuckDBPyConnection:
    """The world published by the production chain on one settings snapshot
    of the click date with ``published_window`` days; then the settings the
    checker reads say 17 days on the click date and 30 from day 8. Built on
    30 days the tables are those the window rule gives; built on 17 they are
    those the click date's setting alone gives."""
    snapshot = {**cb._snapshot(cb.SHORT, published_window), "snapshot_date": CLOSED_CLICK}
    seed = {"lag": [cb._lag(CLOSED_CLICK, cb.SHORT, "TWENTY_ONE_TO_THIRTY_DAYS", 1.0, 50.0)],
            "conv": {cb.SHORT: (1.0, 50.0)}, "volume": (1.0, 50.0, 1.0, 50.0), "snapshots": [snapshot]}
    connection = _closed_world(cb, seed=seed, ladder=CHANGE_LADDER)
    connection.execute("UPDATE main.int_entities_conversion_action SET click_through_lookback_window_days = 17")
    connection.execute("INSERT INTO main.int_entities_conversion_action SELECT * REPLACE"
                       f" (DATE '{CHANGE_DAY.isoformat()}' AS snapshot_date, 30 AS click_through_lookback_window_days)"
                       " FROM main.int_entities_conversion_action")
    return connection


def _window_change_checks(cb, published_window: int) -> tuple[duckdb.DuckDBPyConnection, dict]:
    connection = _window_change_world(cb, published_window)
    results = nc.run_checks(nc.DuckDBSource(connection), nc.Datasets(raw="raw", reporting="reporting"),
                            ages=list(CHANGE_LADDER), checks=("cohort_values", "cohort_rows"))
    return connection, {r.name: r for r in results}


def test_a_window_lengthened_after_the_click_passes_checks_7_and_8_on_the_longer_window(closed_actions):
    connection, results = _window_change_checks(closed_actions, 30)
    for grain in ("campaign", "asset_group"):
        for basis in ("PRIMARY", "ALL_CONVERSIONS", "CONVERSION_ACTION"):
            cells = {row[0]: row[1:] for row in connection.execute(
                f"SELECT cohort_day, window_days, is_window_rung, cohorted_conversions, cohorted_value"
                f" FROM reporting.\"cohort_{grain}\" WHERE metric_basis = '{basis}'").fetchall()}
            assert set(cells) == set(CHANGE_LADDER), (grain, basis)
            assert {cell[0] for cell in cells.values()} == {30}, (grain, basis)
            assert [day for day, cell in cells.items() if cell[1]] == [30], (grain, basis)
            assert all(cell[2:] == (0.0, 0.0) for day, cell in cells.items() if day < 30), (grain, basis)
            assert cells[30][2:] == (1.0, 50.0), (grain, basis)
    assert results["cohort_values"].status == "PASS", results["cohort_values"].lines
    assert results["cohort_rows"].status == "PASS", results["cohort_rows"].lines


def test_the_pipeline_and_the_checker_agree_on_a_window_lengthened_after_the_click(closed_actions):
    """Both settings snapshots are stored before the production chain runs, so
    the pipeline derives the 30-day window itself and the checker derives it
    again from the same rows."""
    cb = closed_actions
    snapshots = [{**cb._snapshot(cb.SHORT, days), "snapshot_date": day, "source_run_id": f"settings-{days}"}
                 for day, days in ((CLOSED_CLICK, 17), (CHANGE_DAY, 30))]
    seed = {"lag": [cb._lag(CLOSED_CLICK, cb.SHORT, "TWENTY_ONE_TO_THIRTY_DAYS", 1.0, 50.0)],
            "conv": {cb.SHORT: (1.0, 50.0)}, "volume": (1.0, 50.0, 1.0, 50.0), "snapshots": snapshots}
    connection = _closed_world(cb, seed=seed, ladder=CHANGE_LADDER)
    assert connection.execute(
        "SELECT cohort_day, window_days, cohorted_conversions, cohorted_value FROM reporting.\"cohort_campaign\""
        " WHERE metric_basis = 'PRIMARY' AND is_window_rung").fetchall() == [(30, 30, 1.0, 50.0)]
    results = {r.name: r for r in nc.run_checks(
        nc.DuckDBSource(connection), nc.Datasets(raw="raw", reporting="reporting"),
        ages=list(CHANGE_LADDER), checks=("cohort_values", "cohort_rows"))}
    assert results["cohort_values"].status == "PASS", results["cohort_values"].lines
    assert results["cohort_rows"].status == "PASS", results["cohort_rows"].lines


def test_the_click_dates_window_alone_fails_check_8_on_the_window_and_check_7_on_the_value(closed_actions):
    connection, results = _window_change_checks(closed_actions, 17)
    [(rung,)] = connection.execute(
        "SELECT cohort_day FROM reporting.\"cohort_campaign\" WHERE metric_basis = 'PRIMARY' AND is_window_rung"
        " AND window_days = 17 AND cohorted_conversions = 1.0 AND cohorted_value = 50.0").fetchall()
    assert rung == 17
    rows = results["cohort_rows"]
    assert rows.status == "FAIL", rows.lines
    assert any(d["column"] == "window_days" and (d["table"], d["expected"]) == (17, 30)
               for d in rows.data["differences"]), rows.lines
    values = results["cohort_values"]
    assert values.status == "FAIL", values.lines
    assert any(d["metric"] in ("cohorted_conversions", "cohorted_value") and "cohort_day=17" in d["cell"]
               for d in values.data["differences"]), values.lines


def test_the_pipeline_and_the_checker_agree_on_a_window_shortened_after_the_click(closed_actions):
    """90 days on the click date, 30 from the snapshot of day 31. A conversion
    on day 30, while 90 days are in force, has a lag of 30 days and some
    hours and is counted in the 30 to 45 day bucket. The 90-day setting may
    have stayed in force until the load of day 31, the account's day 32 at
    the latest, so the window is 33 days: its rung reads the click-day total
    and holds the conversion."""
    cb = closed_actions
    shortened = CLOSED_CLICK + timedelta(days=31)
    snapshots = [{**cb._snapshot(cb.SHORT, days), "snapshot_date": day, "source_run_id": f"settings-{days}"}
                 for day, days in ((CLOSED_CLICK, 90), (shortened, 30))]
    seed = {"lag": [cb._lag(CLOSED_CLICK, cb.SHORT, "THIRTY_TO_FORTY_FIVE_DAYS", 1.0, 50.0)],
            "conv": {cb.SHORT: (1.0, 50.0)}, "volume": (1.0, 50.0, 1.0, 50.0), "snapshots": snapshots}
    connection = _closed_world(cb, seed=seed, ladder=CHANGE_LADDER)
    assert connection.execute(
        "SELECT cohort_day, window_days, cohorted_conversions, cohorted_value FROM reporting.\"cohort_campaign\""
        " WHERE metric_basis = 'PRIMARY' AND is_window_rung").fetchall() == [(33, 33, 1.0, 50.0)]
    results = {r.name: r for r in nc.run_checks(
        nc.DuckDBSource(connection), nc.Datasets(raw="raw", reporting="reporting"),
        ages=list(CHANGE_LADDER), checks=("cohort_values", "cohort_rows"))}
    assert results["cohort_values"].status == "PASS", results["cohort_values"].lines
    assert results["cohort_rows"].status == "PASS", results["cohort_rows"].lines


# Each schedule gives (first day, window) pairs counted from the click date:
# the action has a settings row on every day from the click date to the run
# day, each showing the window of the latest pair on or before its day, except
# on the days left out (a failed night).
@pytest.mark.parametrize("schedule, missing, run_day, converting, expected", [
    ([(0, 30)], (), None, True, 30),
    ([(0, 17), (8, 30)], (), None, True, 30),
    ([(0, 17), (8, 30)], (), None, False, 30),
    ([(0, 17), (8, 25)], (), None, True, 25),
    ([(0, 30), (6, 10)], (), None, True, 10),
    ([(0, 30), (10, 10)], (), None, True, 12),
    ([(0, 30), (20, 10)], (), None, True, 22),
    ([(0, 30), (22, 10)], (), None, True, 24),
    ([(0, 90), (31, 30)], (), None, True, 33),
    ([(0, 30), (15, 7)], (), None, True, 17),
    ([(0, 30), (11, 7)], (), None, True, 13),
    ([(0, 10), (15, 30)], (), None, True, 30),
    ([(0, 10), (32, 30)], (), None, True, 30),
    ([(0, 10), (33, 30)], (), None, True, 10),
    ([(0, 10), (40, 30)], (), None, True, 10),
    ([(0, 30), (6, 10), (15, 20)], (), None, True, 20),
    ([(0, 1)], (), None, True, 1),
    ([(0, 90)], (), None, True, 90),
    ([(0, 120)], (), None, True, 90),
    ([(0, 10), (33, 30)], (32,), None, True, 30),
    ([(0, 17), (8, 30)], (), 5, True, 17),
], ids=["30 unchanged", "17 then 30 from day 8", "17 then 30 from day 8, a day without a converting action",
        "17 then 25 from day 8", "30 then 10 from day 6", "30 then 10 from day 10", "30 then 10 from day 20",
        "30 then 10 from day 22", "90 then 30 from day 31", "30 then 7 from day 15", "30 then 7 from day 11",
        "10 then 30 from day 15", "10 then 30 from day 32", "10 then 30 from day 33", "10 then 30 from day 40",
        "30, 10 from day 6, 20 from day 15", "1 unchanged", "90 unchanged", "120 unchanged, capped at 90",
        "10 then 30 from day 33, no snapshot on day 32", "17 then 30 from day 8, run day 5"])
def test_the_window_covers_every_lag_google_may_have_counted(
        world, schedule, missing, run_day, converting, expected):
    """On 1 March the action converts; 3 March has no converting action, so the
    account day takes its window from the settings snapshot of the click
    date. A row of day d may have come into force on the account's day after
    the load of the row before it, one day before that row's day at the
    earliest, and may have stayed in force until the account's day after the
    row after it: 30 then 10 from day 20 lets a conversion on day 21 count
    under 30 days, with a lag below 22 days. 10 then 30 from day 33 with no
    snapshot on day 32 lets the 30-day setting count a conversion of day 30,
    with a lag below 31 days, so the window is 30."""
    click = FIRST if converting else date(2026, 3, 3)
    last = 120 if run_day is None else run_day
    world["campaign"]["settings"] = [
        {"snapshot_date": click + timedelta(days=offset), "account_id": 1, "conversion_action_id": 5,
         "status": "ENABLED",
         "click_through_lookback_window_days": [days for first, days in schedule if first <= offset][-1]}
        for offset in range(last + 1) if offset not in missing]
    as_of = click + timedelta(days=last)
    raw = nc._Raw(nc.DuckDBSource(_build(world)), DATASETS, FIRST, LAST, as_of, AGES, 90)
    if converting:
        assert raw.windows.action(click, 1, ACTION).days == expected
    else:
        assert not raw.windows.day_actions.get((click, 1))
        assert raw.windows.aggregate(click, 1, "ALL_CONVERSIONS").days == expected


# ------------------------- a named action's final rung against its own total

# Two actions convert on one click day: a 30-day action, 2.0 worth 90 in its
# 21 to 30 day bucket, and a 21-day action, 1.0 worth 50 in its 14 to 21 day
# bucket. The aggregate rungs end on 30 days and hold both conversions, as the
# volume row does. The 21-day action's conversion row reports 2.0 worth 100,
# one conversion more than its lag rows carry: its final rung holds the 1.0
# of its lag rows, which the lag rule and the volume row both accept, and
# only the action's own total shows the difference.
def test_a_named_action_final_rung_short_of_its_conversion_row_is_a_difference(closed_actions):
    cb = closed_actions
    seed = {"lag": [cb._lag(CLOSED_CLICK, cb.LONG, "TWENTY_ONE_TO_THIRTY_DAYS", 2.0, 90.0),
                    cb._lag(CLOSED_CLICK, cb.SHORT, "FOURTEEN_TO_TWENTY_ONE_DAYS", 1.0, 50.0)],
            "conv": {cb.LONG: (2.0, 90.0), cb.SHORT: (2.0, 100.0)}, "volume": (3.0, 140.0, 3.0, 140.0),
            "snapshots": [cb._snapshot(cb.LONG, 30), cb._snapshot(cb.SHORT, 21)]}
    connection = _closed_world(cb, seed=seed)
    results = {r.name: r for r in nc.run_checks(
        nc.DuckDBSource(connection), nc.Datasets(raw="raw", reporting="reporting"),
        ages=list(cb.LADDER), checks=("cohort_values", "cohort_rows"))}
    assert results["cohort_rows"].status == "PASS", results["cohort_rows"].lines
    values = results["cohort_values"]
    assert values.status == "FAIL", values.lines
    short = cb._resource(cb.SHORT)
    assert sorted((d["grain"], d["metric"], short in d["cell"], "cohort_day=21" in d["cell"], d["table"],
                   d["expected"]) for d in values.data["differences"]) == [
        (grain, "action total", True, True, {"conversions": 1.0, "value": 50.0},
         {"conversions": 2.0, "value": 100.0}) for grain in ("asset_group", "campaign")]
    for grain in ("campaign", "asset_group"):
        assert values.data["action_totals"][grain]["CONVERSION_ACTION"] == {
            "compared": 2, "left_out": 0, "differ": 1}, values.lines
        assert (f"{grain} CONVERSION_ACTION complete window rungs against the action's conversion row:"
                " 2 compared, 0 left out (capped, without an unknown-lag sum, or without a conversion row"
                " holding a count and a value), 1 differ") in values.lines
        assert values.data["volume"][grain]["PRIMARY"]["differ"] == 0


# ------------------- a final window rung holds every bucket of a known lag

# Google can report a conversion in a lag bucket at or beyond the window the
# settings give: an engaged-view conversion under its own window, an
# uploaded click kept under the setting of its click, a setting changed and
# changed back between two loads. The key's final window rung on a bucket
# boundary holds every lag row of a known bucket. Each case gives the click
# day, the seed, and the final rungs that hold the conversion: (basis,
# action, cohort day, conversions, value).
def _final_rung_case(cb, name: str) -> tuple[date, dict, list[tuple]]:
    click = CLOSED_CLICK
    if name == "a 1-day window, a conversion in the 1 to 2 day bucket":
        seed = {"lag": [cb._lag(click, cb.SHORT, "ONE_TO_TWO_DAYS", 1.0, 50.0)],
                "conv": {cb.SHORT: (1.0, 50.0)}, "volume": (1.0, 50.0, 1.0, 50.0),
                "snapshots": [cb._snapshot(cb.SHORT, 1)]}
        rungs = [(basis, action, 1, 1.0, 50.0) for basis, action in (
            ("PRIMARY", None), ("ALL_CONVERSIONS", None), ("CONVERSION_ACTION", cb._resource(cb.SHORT)))]
    elif name == "a 7-day action beside a 30-day one, a conversion in the 7 to 8 day bucket":
        seed = {"lag": [cb._lag(click, cb.LONG, "LESS_THAN_ONE_DAY", 2.0, 90.0),
                        cb._lag(click, cb.SHORT, "SEVEN_TO_EIGHT_DAYS", 1.0, 50.0)],
                "conv": {cb.LONG: (2.0, 90.0), cb.SHORT: (1.0, 50.0)}, "volume": (3.0, 140.0, 3.0, 140.0),
                "snapshots": [cb._snapshot(cb.LONG, 30), cb._snapshot(cb.SHORT, 7)]}
        rungs = [("CONVERSION_ACTION", cb._resource(cb.SHORT), 7, 1.0, 50.0)]
    else:
        # 90 days on the click date and 30 from day 28: the window is 30
        # days. The click day lies 63 days before the run, so a conversion
        # 45 to 60 days after the click can be reported.
        click = CLOSED_CLICK - timedelta(days=30)
        snapshots = [{**cb._snapshot(cb.SHORT, days), "snapshot_date": day, "source_run_id": f"settings-{days}"}
                     for day, days in ((click, 90), (click + timedelta(days=28), 30))]
        seed = {"lag": [cb._lag(click, cb.SHORT, "FORTY_FIVE_TO_SIXTY_DAYS", 1.0, 50.0)],
                "conv": {cb.SHORT: (1.0, 50.0)}, "volume": (1.0, 50.0, 1.0, 50.0), "snapshots": snapshots}
        rungs = [(basis, action, 30, 1.0, 50.0) for basis, action in (
            ("PRIMARY", None), ("ALL_CONVERSIONS", None), ("CONVERSION_ACTION", cb._resource(cb.SHORT)))]
    return click, seed, rungs


FINAL_RUNG_CASES = ["a 1-day window, a conversion in the 1 to 2 day bucket",
                    "a 7-day action beside a 30-day one, a conversion in the 7 to 8 day bucket",
                    "90 days, then 30 from day 28, a conversion in the 45 to 60 day bucket"]


def _set_final_rungs(rungs: list[tuple], figures: tuple[float, float] | None = None) -> str:
    """UPDATE statements that write each final rung's figures (``figures`` for every one when given)."""
    statements = []
    for grain in ("campaign", "asset_group"):
        for basis, action, day, count, value in rungs:
            count, value = figures or (count, value)
            match = "IS NULL" if action is None else f"= '{action}'"
            statements.append(
                f'UPDATE reporting."cohort_{grain}" SET cohorted_conversions = {count}, cohorted_value = {value}'
                f" WHERE is_window_rung AND cohort_day = {day} AND metric_basis = '{basis}'"
                f" AND conversion_action_resource_name {match}")
    return "; ".join(statements)


def _final_rung_checks(cb, name: str, mutate: str | None = None) -> tuple[duckdb.DuckDBPyConnection, dict, list]:
    click, seed, rungs = _final_rung_case(cb, name)
    connection = _closed_world(cb, mutate, seed=seed, click=click)
    results = {r.name: r for r in nc.run_checks(
        nc.DuckDBSource(connection), nc.Datasets(raw="raw", reporting="reporting"),
        ages=list(cb.LADDER), checks=("cohort_values", "cohort_rows"))}
    return connection, results, rungs


def _final_rung_figures(connection, rungs: list[tuple]) -> dict:
    figures = {}
    for grain in ("campaign", "asset_group"):
        for basis, action, day, _, _ in rungs:
            match = "IS NULL" if action is None else f"= '{action}'"
            figures[(grain, basis, day)] = connection.execute(
                f'SELECT cohorted_conversions, cohorted_value FROM reporting."cohort_{grain}"'
                f" WHERE is_window_rung AND cohort_day = {day} AND metric_basis = '{basis}'"
                f" AND conversion_action_resource_name {match}").fetchall()
    return figures


@pytest.mark.parametrize("name", FINAL_RUNG_CASES)
@pytest.mark.parametrize("written", [False, True], ids=["as the pipeline publishes it", "written in"])
def test_a_final_window_rung_holding_every_known_lag_bucket_passes_checks_7_and_8(closed_actions, name, written):
    """The final rung as the production chain publishes it, and the same
    table with the right figures written into the final rung."""
    cb = closed_actions
    _, _, rungs = _final_rung_case(cb, name)
    connection, results, rungs = _final_rung_checks(cb, name, _set_final_rungs(rungs) if written else None)
    assert _final_rung_figures(connection, rungs) == {
        (grain, basis, day): [(count, value)] for grain in ("campaign", "asset_group")
        for basis, _, day, count, value in rungs}
    assert results["cohort_values"].status == "PASS", results["cohort_values"].lines
    assert results["cohort_rows"].status == "PASS", results["cohort_rows"].lines


@pytest.mark.parametrize("name", FINAL_RUNG_CASES)
def test_a_final_window_rung_at_zero_beside_a_known_lag_bucket_fails_check_7(closed_actions, name):
    cb = closed_actions
    _, _, rungs = _final_rung_case(cb, name)
    connection, results, rungs = _final_rung_checks(cb, name, _set_final_rungs(rungs, (0.0, 0.0)))
    assert {row for rows in _final_rung_figures(connection, rungs).values() for row in rows} == {(0.0, 0.0)}
    values = results["cohort_values"]
    assert values.status == "FAIL", values.lines

    def rung_of(cell: str) -> tuple[str, int] | None:
        for basis, action, day, _, _ in rungs:
            if (f"metric_basis={basis}," in cell and f"cohort_day={day}" in cell
                    and f"conversion_action_resource_name={_plain_action(action)}," in cell):
                return basis, day
        return None

    differences = values.data["differences"]
    assert all(rung_of(d["cell"]) is not None for d in differences), differences
    assert all(d["metric"] in ("cohorted_conversions", "cohorted_value", "volume total", "action total")
               for d in differences), differences
    assert {(d["grain"], rung_of(d["cell"]), d["metric"], d["table"], d["expected"]) for d in differences
            if d["metric"].startswith("cohorted_")} == {
        (grain, (basis, day), metric, 0.0, figure) for grain in ("campaign", "asset_group")
        for basis, _, day, count, value in rungs
        for metric, figure in (("cohorted_conversions", count), ("cohorted_value", value))}


def _plain_action(action: str | None) -> str:
    return "None" if action is None else action


# ------------------------------- unknown-lag sums against the raw lag rows


@pytest.mark.parametrize("change", ["unknown_lag_value = unknown_lag_value + 1"])
def test_unknown_lag_sums_that_differ_from_the_raw_lag_rows_are_a_difference(spend_days, change):
    """The raw lag rows of the key hold no unknown bucket, so both sums are 0;
    a NULL there would also take the cell out of the volume comparison."""
    result = _pipeline_checks(
        spend_days, "cohort_values",
        mutate=f"UPDATE reporting.\"cohort_campaign\" SET {change}"
               f" WHERE {DAY_A_SEARCH} AND metric_basis = 'PRIMARY' AND cohort_day = 30",
    )["cohort_values"]
    assert result.status == "FAIL", result.lines
    [difference] = result.data["differences"]
    assert (difference["metric"], difference["expected"]) == ("unknown-lag sums", "conversions 0.0, value 0.0")


# The missing-lag-row rule, which holds at any cost: keep these tests together.


def test_lag_rows_that_carry_nothing_beside_a_reported_figure_have_no_lag_row_at_any_cost():
    """A key without cost whose lag rows each hold a count and a value and sum
    to zero, while its volume row reports one conversion worth 10: no lag row
    carries the conversion, so no age has a number."""
    totals = {"conversions": 1.0, "conversions_value": 10.0, "cost": Decimal(0)}
    outcome = nc._lag_outcome(_lag_cell(), [_lag_row("actions/1", 0.0, 0.0)], {}, totals, {(FIRST, 1, "actions/1")},
                              90)
    assert outcome.numbers == ()
    assert outcome.reasons == frozenset({NO_LAG_ROW})
    assert outcome.unknowns == ((None, None),)


@pytest.mark.parametrize("totals", [
    {"conversions": 0.0, "conversions_value": 0.0, "cost": Decimal(0)},
    None,
], ids=["volume row reports zero", "no volume row"])
def test_lag_rows_that_carry_nothing_stay_a_measured_zero_beside_a_reported_zero_or_no_volume_row(totals):
    outcome = nc._lag_outcome(_lag_cell(), [_lag_row("actions/1", 0.0, 0.0)], {}, totals, {(FIRST, 1, "actions/1")},
                              90)
    assert outcome.numbers == ((0.0, 0.0),)
    assert outcome.reasons == frozenset()


def test_a_lag_row_without_a_number_beside_a_zero_row_keeps_the_zero_before_it():
    """One lag row holds 0 and 0, a later one no count and no value, beside a
    volume row reporting 3 all-conversions worth 100. The rows do not all
    hold a number, so they are no missing lag row: the ages before the empty
    bucket are a measured zero, the ages from it on have a lag row without a
    number."""
    rows = [_lag_row("actions/1", 0.0, 0.0), _lag_row("actions/1", None, None, "TWENTY_ONE_TO_THIRTY_DAYS")]
    totals = {"all_conversions": 3.0, "all_conversions_value": 100.0, "conversions": 0.0,
              "conversions_value": 0.0, "cost": Decimal(1)}
    early = nc._lag_outcome(_lag_cell(metric_basis="ALL_CONVERSIONS", cohort_day=1), rows, {}, totals, set(), 90)
    assert (early.numbers, early.reasons) == (((0.0, 0.0),), frozenset())
    late = nc._lag_outcome(_lag_cell(metric_basis="ALL_CONVERSIONS", cohort_day=30), rows, {}, totals, set(), 90)
    assert (late.numbers, late.reasons) == ((), frozenset({LAG_ROW_WITHOUT_NUMBER}))


def test_an_account_whose_only_reading_precedes_the_window_allows_either_reason(closed_actions):
    """A successful reading of 1 April, long before the reporting window: a
    rebuild whose window starts before it reads it as the account's bound
    and says 'no observation yet', the nightly run has no bound and says
    'gap exceeded'. The raw data cannot tell them apart, so both stand and
    the cells are counted."""
    old_reading = ("INSERT INTO main.\"raw_observations\" (run_id, observed_date, account_id, click_date, grain,"
                   " campaign_id, asset_group_id, asset_id, field_type, ad_network_type, metric_basis,"
                   " conversions, conversions_value) VALUES ('obs-old', DATE '2026-04-01', 1, DATE '2026-03-31',"
                   " 'asset', 10, 100, 1000, 'HEADLINE', 'SEARCH', 'PRIMARY', 0.0, 0.0);"
                   " INSERT INTO main.\"stages\" VALUES ('obs-old', 1, 'observe', 'SUCCESS',"
                   " TIMESTAMP '2026-04-01 04:00:00')")
    for reason in ("gap exceeded", "no observation yet"):
        result = _closed_checks(
            closed_actions, "cohort_values", ops=True,
            mutate=f"{old_reading}; UPDATE reporting.\"cohort_asset\" SET unavailable_reason = '{reason}'"
                   " WHERE metric_basis = 'PRIMARY' AND cohort_day = 7",
        )["cohort_values"]
        assert result.status == "PASS", result.lines
        assert any(line.startswith("asset cells of an account whose only successful readings precede")
                   for line in result.lines)


# ------------------------------- every performance table and its action rows


def _run_sql(world, *statements: str, **kwargs) -> dict:
    """The hand-made world with each statement applied to its tables before the checks."""
    con = _build(world)
    for statement in statements:
        con.execute(statement)
    kwargs.setdefault("ages", AGES)
    kwargs.setdefault("checks", TOY_CHECKS)
    return {r.name: r for r in nc.run_checks(nc.DuckDBSource(con), DATASETS, **kwargs)}


SEARCH_FIRST = f"date = DATE '{FIRST.isoformat()}' AND ad_network_type = 'SEARCH'"


@pytest.mark.parametrize("table, change", [
    ("campaign_truth", "cost = cost + 1"),
    ("asset_performance", "network_conversions_value = network_conversions_value + 7.5"),
])
def test_a_changed_number_of_campaign_truth_or_asset_performance_is_a_difference(world, table, change):
    where = SEARCH_FIRST + (" AND asset_id = 1000" if table == "asset_performance" else "")
    result = _run_sql(world, f"UPDATE test_reporting.{table} SET {change} WHERE {where}")["raw_performance"]
    assert result.status == "FAIL", result.lines
    entry = result.data["tables"][table]["NETWORK"]
    assert sum(item["count"] for item in entry["differences"].values()) == 1


@pytest.mark.parametrize("table, statement", [
    ("campaign_truth", "DELETE FROM test_reporting.campaign_truth WHERE {where}"),
    ("campaign_truth", "INSERT INTO test_reporting.campaign_truth SELECT * FROM test_reporting.campaign_truth"
                       " WHERE {where}"),
])
def test_a_deleted_or_repeated_row_of_campaign_truth_is_a_difference(world, table, statement):
    result = _run_sql(world, statement.format(where=SEARCH_FIRST))["raw_performance"]
    assert result.status == "FAIL", result.lines
    entry = result.data["tables"][table]["NETWORK"]
    assert entry["only_raw"] + entry["only_table"] + entry["repeated_keys"] > 0


def test_campaign_truth_and_asset_performance_pass_on_the_consistent_world(world):
    result = _run(world)["raw_performance"]
    assert result.status == "PASS", result.lines
    for table in ("campaign_truth", "asset_performance"):
        assert result.data["tables"][table]["NETWORK"]["table_keys"] > 0, table
    assert any(line.startswith("descriptive columns") for line in result.lines)


@pytest.mark.parametrize("table", ["performance_campaign"])
@pytest.mark.parametrize("statement", [
    "UPDATE test_reporting.{table} SET action_conversions = action_conversions + 1.5 WHERE {where}",
    "UPDATE test_reporting.{table} SET conversion_action_id = 6 WHERE {where}",
], ids=["count", "action id"])
def test_a_changed_conversion_action_row_of_a_performance_table_is_a_difference(world, table, statement):
    where = f"{SEARCH_FIRST} AND metric_basis = 'CONVERSION_ACTION'"
    result = _run_sql(world, statement.format(table=table, where=where))["raw_performance"]
    assert result.status == "FAIL", result.lines


def test_conversion_action_rows_of_the_performance_tables_pass_on_the_consistent_world(world):
    result = _run(world)["raw_performance"]
    assert result.status == "PASS", result.lines
    for table in ("performance_campaign", "performance_asset_group"):
        assert result.data["tables"][table]["CONVERSION_ACTION"]["table_keys"] > 0, table


ZERO_COPY = ("INSERT INTO test_reporting.{table} SELECT * REPLACE (0 AS network_cost, 0 AS network_clicks,"
             " 0 AS network_impressions, 0.0 AS network_conversions, 0.0 AS network_conversions_value,"
             " 0.0 AS network_all_conversions, 0.0 AS network_all_conversions_value)"
             " FROM test_reporting.{table} WHERE {where}")


# A key split over two rows, one of them holding zeros, keeps every sum
# exact: only the row count shows it.
@pytest.mark.parametrize("statement", [
    ZERO_COPY.replace("{table}", "performance_campaign"),
], ids=["campaign"])
def test_a_network_row_split_in_two_or_published_twice_is_a_difference(world, statement):
    where = f"{SEARCH_FIRST} AND metric_basis = 'NETWORK'"
    result = _run_sql(world, *statement.format(where=where).split("; "))["raw_performance"]
    assert result.status == "FAIL", result.lines
    assert sum(entry["NETWORK"]["repeated_keys"] for entry in result.data["tables"].values()) == 1


@pytest.mark.parametrize("table, extra", [
    ("cohort_asset", " AND asset_id = 1000"),
])
def test_a_provenance_the_pipeline_never_writes_fails_checks_4_and_7(spend_days, table, extra):
    where = f"{DAY_A_SEARCH} AND metric_basis = 'PRIMARY' AND cohort_day = 1{extra}"
    results = _full_checks(
        spend_days, "provenance", "cohort_values",
        mutate=f"UPDATE reporting.\"{table}\" SET provenance = 'other', unavailable_reason = NULL,"
               f" cohorted_conversions = 999999.0, cohorted_value = 999999.0 WHERE {where}")
    assert results["provenance"].status == "FAIL", results["provenance"].lines
    assert results["provenance"].data["tables"][table]["unknown_provenance"] == 1
    result = results["cohort_values"]
    assert result.status == "FAIL", result.lines
    assert any(d["metric"] == "provenance" and d["table"] == "other" for d in result.data["differences"])


def test_every_check_passes_on_the_published_pipeline_world(spend_days):
    results = _full_checks(spend_days)
    assert {name: r.status for name, r in results.items()} == {
        **{name: "PASS" for name in nc.CHECKS}, "gads": "SKIP"}, {
        name: r.lines for name, r in results.items() if r.status not in ("PASS", "SKIP")}


# ------------------------------------------- the published as_of and its run


def _as_of_check(spend_days, *statements: str, **kwargs):
    connection = _full_world(spend_days)
    for statement in statements:
        connection.execute(statement)
    ds = nc.Datasets(raw="raw", reporting="reporting", ops="ops")
    [result] = nc.run_checks(nc.DuckDBSource(connection), ds, ages=spend_days.DEFAULT_COHORT_DAYS,
                             checks=("published_as_of",), **kwargs)
    return result


PUBLISHED = ("performance_campaign", "performance_asset_group", "performance_asset", "asset_performance",
             "campaign_truth", "cohort_campaign", "cohort_asset_group", "cohort_asset")
ROLL_BACK = [f"UPDATE reporting.\"{table}\" SET as_of = as_of - 1" for table in PUBLISHED]


def test_the_published_as_of_passes_against_its_own_run(spend_days):
    result = _as_of_check(spend_days, expected_as_of=spend_days.AS_OF)
    assert result.status == "PASS", result.lines
    assert result.data["run_ids"] == ["fixture-build"]


def test_an_as_of_other_than_the_one_given_is_a_difference(spend_days):
    result = _as_of_check(spend_days, expected_as_of=spend_days.AS_OF + timedelta(days=1))
    assert result.status == "FAIL"
    assert result.data["failures"] == [f"published as_of {spend_days.AS_OF.isoformat()},"
                                       f" --as-of {(spend_days.AS_OF + timedelta(days=1)).isoformat()}"]


def test_one_table_with_a_rolled_back_as_of_is_a_difference(spend_days):
    result = _as_of_check(spend_days, ROLL_BACK[0])
    assert result.status == "FAIL", result.lines
    assert len(result.data["failures"]) == len(PUBLISHED) - 1


def test_the_cli_takes_the_as_of_to_compare(world, tmp_path, monkeypatch, capsys):
    con = _build(world)
    db = tmp_path / "local.duckdb"
    con.execute(f"ATTACH '{db}' AS out")
    for schema in ("test_raw", "test_reporting"):
        con.execute(f"CREATE SCHEMA out.{schema}")
        for (table,) in con.execute(
            "SELECT table_name FROM duckdb_tables() WHERE database_name = 'memory' AND schema_name = ?",
            [schema],
        ).fetchall():
            con.execute(f"CREATE TABLE out.{schema}.{table} AS SELECT * FROM memory.{schema}.{table}")
    con.execute("DETACH out")
    monkeypatch.delenv("PMAX_CONFIG", raising=False)
    base = ["--duckdb", str(db), "--raw-dataset", "test_raw", "--reporting-dataset", "test_reporting",
            "--checks", "published_as_of"]
    assert nc.main([*base, "--as-of", AS_OF.isoformat()]) == 0
    capsys.readouterr()
    assert nc.main([*base, "--as-of", (AS_OF - timedelta(days=1)).isoformat()]) == 1
    assert "--as-of 2026-03-09" in capsys.readouterr().out


# ------------------- asset cells with a number where the ledger says none


# Account 1's observe runs stop after the morning of 5 August.
STOPPED = ("DELETE FROM main.raw_observations WHERE account_id = 1 AND observed_date > DATE '2026-08-05';\n"
           "DELETE FROM main.stages WHERE account_id = 1 AND event_ts > TIMESTAMP '2026-08-05 12:00:00'")
# Account 1's first snapshot is the morning of 5 August.
LATE_SEED = "UPDATE main.first_snapshot SET first_snapshot_date = DATE '2026-08-05' WHERE account_id = 1"


# ------------------------- cohort rows and their columns against the raw data


CAMPAIGN_ROWS = 'reporting."cohort_campaign"'
GROUP_ROWS = 'reporting."cohort_asset_group"'
ASSET_ROWS = 'reporting."cohort_asset"'


def _rows_result(spend_days, mutate: str, **kwargs):
    return _full_checks(spend_days, "cohort_rows", mutate=mutate, **kwargs)["cohort_rows"]


@pytest.mark.parametrize("mutate, column", [
    (f"UPDATE {CAMPAIGN_ROWS} SET window_days = 45 WHERE {DAY_A_SEARCH} AND metric_basis = 'PRIMARY'"
     " AND cohort_day = 1", "window_days"),
    (f"UPDATE {CAMPAIGN_ROWS} SET window_provenance = 'assumed-current' WHERE {DAY_A_SEARCH}"
     " AND metric_basis = 'ALL_CONVERSIONS' AND cohort_day = 30", "window_provenance"),
    (f"UPDATE {CAMPAIGN_ROWS} SET is_window_rung = FALSE WHERE {DAY_A_SEARCH} AND metric_basis = 'PRIMARY'"
     " AND cohort_day = 30", "is_window_rung"),
], ids=["lag window", "lag window provenance", "window rung flag"])
def test_a_window_column_that_differs_from_the_raw_data_fails_check_8(spend_days, mutate, column):
    result = _rows_result(spend_days, mutate)
    assert result.status == "FAIL", result.lines
    assert {d["column"] for d in result.data["differences"]} == {column}


@pytest.mark.parametrize("mutate", [
    # A named action's zero row.
    "DELETE FROM reporting.\"cohort_asset_group\" WHERE click_date = DATE '2026-08-03' AND asset_group_id = 100"
    " AND ad_network_type = 'SEARCH' AND metric_basis = 'CONVERSION_ACTION' AND cohort_day = 1",
], ids=["named zero row"])
def test_a_row_the_raw_data_gives_deleted_fails_check_8(spend_days, mutate):
    result = _rows_result(spend_days, mutate)
    assert result.status == "FAIL", result.lines
    assert {(d["column"], d["table"]) for d in result.data["differences"]} == {("rows", "missing")}


def test_a_row_past_the_window_fails_check_8(spend_days):
    result = _rows_result(
        spend_days, f"INSERT INTO {CAMPAIGN_ROWS} SELECT * REPLACE (45 AS cohort_day, 'D45' AS cohort_label)"
                    f" FROM {CAMPAIGN_ROWS} WHERE {DAY_A_SEARCH} AND metric_basis = 'PRIMARY' AND cohort_day = 30")
    assert result.status == "FAIL"
    [difference] = result.data["differences"]
    assert (difference["column"], difference["table"]) == ("rows", "published")


def test_the_zero_cost_asset_key_is_published_on_the_pipeline_world(spend_days):
    """The pipeline keeps an asset key without cost on a day whose converting
    actions set the window, so check 8 requires its rows."""
    connection = _full_world(spend_days)
    [(rows,)] = connection.execute(f"SELECT COUNT(*) FROM {ASSET_ROWS} WHERE click_date = DATE '2026-08-03'"
                                   " AND ad_network_type = 'YOUTUBE' AND asset_id = 1000"
                                   " AND click_day_cost = 0").fetchall()
    assert rows > 0


def test_a_named_window_cut_to_one_day_does_not_shorten_what_check_7_expects(spend_days):
    """The named action's campaign rows claim a one-day window and repeat the
    D1 figure on every later age; the raw settings give it 30 days."""
    where = f"{DAY_A_SEARCH} AND metric_basis = 'CONVERSION_ACTION'"
    mutate = (f"UPDATE {CAMPAIGN_ROWS} SET window_days = 1 WHERE {where};\n"
              f"UPDATE {CAMPAIGN_ROWS} SET cohorted_conversions = 1.3, cohorted_value = 60.0"
              f" WHERE {where} AND cohort_day > 1")
    results = _full_checks(spend_days, "cohort_values", "cohort_rows", mutate=mutate)
    assert results["cohort_values"].status == "FAIL", results["cohort_values"].lines
    assert results["cohort_rows"].status == "FAIL"


# Without the run ledger check 2 expects every asset age 0 row, so the world
# whose first snapshot falls inside the window is read with the ledger only.
@pytest.mark.parametrize("prepare, ops", [(None, True), (None, False), (STOPPED, True), (STOPPED, False),
                                          (LATE_SEED, True)],
                         ids=["as built", "as built without the ledger", "stopped readings",
                              "stopped readings without the ledger", "late seed"])
@pytest.mark.parametrize("reporting_window_days", [90, 30])
def test_every_check_passes_on_the_published_pipeline_worlds(spend_days, prepare, reporting_window_days, ops):
    entity_rows = None
    if reporting_window_days == 30:
        # 45-day actions under a 30-day reporting window: capped windows.
        entity_rows = [(spend_days.DAY_A, 1, 501, "Purchase", "ENABLED", 30, True, False, "entity-run"),
                       (spend_days.DAY_A, 1, 502, "Store visit", "ENABLED", 45, False, False, "entity-run"),
                       (spend_days.DAY_A, 1, 503, "Lead", "ENABLED", 45, False, False, "entity-run")]
    results = _full_checks(spend_days, prepare=prepare, reporting_window_days=reporting_window_days, ops=ops,
                           entity_rows=entity_rows)
    assert {name: r.status for name, r in results.items()} == {
        **{name: "PASS" for name in nc.CHECKS}, "gads": "SKIP"}, {
        name: r.lines for name, r in results.items() if r.status not in ("PASS", "SKIP")}


# ---------------------------------------- worlds built from the raw entity loads
#
# The worlds above read the settings snapshots from a copy of the built entity
# table. These load the raw entity tables as the loader writes them (customer,
# campaign and conversion action rows of each run, the customer row last),
# build int_complete_snapshot_days, int_entities_customer and
# int_entities_conversion_action with the production SQL one run day at a
# time, give the performance rows the time zone of the customer snapshot the
# performance join picks, then run the rest of the chain. The checker reads
# the built entity tables from the marts schema (main), as the pipeline
# stored them.

def _entity_load(run: str, at: datetime, *, customers=(), campaigns=(), actions=()) -> dict:
    """One raw entity load: customer rows (account, day, zone), campaign rows
    (account, day, campaign) and conversion action rows (day, account, id,
    name, status, window, inclusion flag, primary for goal)."""
    return {"kind": "load", "run": run, "at": at, "customers": list(customers), "campaigns": list(campaigns),
            "actions": list(actions)}


def _entity_build(day: date, run: str, at: datetime, *, succeeded: bool = True, ran: bool = True,
                  mode: str = "run", stage: str = "build", twin: bool = False) -> dict:
    """A build as of a run day, started at a moment, in a run of a mode and
    under a stage name (the older release named it score); ``ran`` says
    whether it replaced the day's entity rows before it ended, ``twin`` that
    it wrote the other marts dataset, which leaves the checked one alone."""
    return {"kind": "build", "day": day, "run": run, "at": at, "succeeded": succeeded, "ran": ran,
            "mode": mode, "stage": stage, "twin": twin}


def _standard_entities(spend_days, entity_rows=None, *, day: date | None = None,
                       zones: dict | None = None) -> list[dict]:
    """The spend-days world's settings snapshot loaded and built on one day:
    account 1 with its actions, account 2 without any (its window unknown)."""
    day = day or spend_days.DAY_A
    zones = zones or spend_days.TIME_ZONES
    rows = entity_rows or [(spend_days.DAY_A, 1, 501, "Purchase", "ENABLED", 30, True, False, "entity-run"),
                           (spend_days.DAY_A, 1, 502, "Store visit", "ENABLED", 45, False, False, "entity-run"),
                           (spend_days.DAY_A, 1, 503, "Lead", "ENABLED", 30, False, False, "entity-run"),
                           (spend_days.DAY_A, 1, 504, "Old goal", "HIDDEN", 60, True, False, "entity-run")]
    at = datetime.combine(day, datetime.min.time()) + timedelta(hours=3)
    return [
        _entity_load("entity-run", at, customers=[(1, day, zones[1]), (2, day, zones[2])],
                     campaigns=[(1, day, 10), (2, day, 20)],
                     actions=[(day, *row[1:8]) for row in rows]),
        _entity_build(day, "entity-run", at + timedelta(hours=2)),
    ]


def _build_entity_day(connection, day: date, run: str) -> None:
    import harness

    from pmax_pack.runner import load_manifest

    manifest = load_manifest(harness.MANIFEST_PATH)
    config, ctx = harness.render_inputs(as_of=day, window_start=None, run_id=run)
    for step_name, target in (("build_int_complete_snapshot_days", "int_complete_snapshot_days"),
                              ("build_int_entities_customer", "int_entities_customer"),
                              ("build_int_entities_conversion_action", "int_entities_conversion_action")):
        query = harness.duckdb_sql(harness.insert_query(manifest, config, ctx, step_name, target),
                                   {"as_of": day, "run_id": run})
        connection.execute(f'CREATE TABLE IF NOT EXISTS main."{target}" AS SELECT * FROM ({query}) WHERE FALSE')
        connection.execute(f"DELETE FROM main.\"{target}\" WHERE snapshot_date = DATE '{day.isoformat()}'")
        connection.execute(f'INSERT INTO main."{target}" {query}')


def _seed_entities_from_raw(connection, events: list[dict], *, as_of: date, ledger: bool = False) -> None:
    """Run the raw entity loads and the entity builds in order, then give each
    performance row the zone of its customer snapshot (the latest stored one
    on or before its date, else the first, among those dated on or before
    as_of), as int_performance_* join it."""
    import harness

    from pmax_pack.schema import RAW_TABLES

    connection.execute('DROP TABLE IF EXISTS main."int_entities_conversion_action"')
    for table in ("entities_customer", "entities_conversion_action"):
        harness.create_table_from_fields(connection, table, RAW_TABLES[table].fields)
    harness.create_table(connection, "entities_campaign", [
        ("run_id", "VARCHAR"), ("loaded_at", "TIMESTAMP"), ("query_hash", "VARCHAR"), ("account_id", "BIGINT"),
        ("campaign_id", "BIGINT"), ("snapshot_date", "DATE")])
    builds = []
    for event in events:
        if event["kind"] == "build":
            builds.append(event)
            if event["ran"] and not event["twin"]:
                _build_entity_day(connection, event["day"], event["run"])
            continue
        run, at = event["run"], event["at"]
        for account, day, campaign in event["campaigns"]:
            connection.execute("INSERT INTO main.entities_campaign VALUES (?, ?, 'q', ?, ?, ?)",
                               [run, at, account, campaign, day])
        for day, account, action, name, status, window, include, goal in event["actions"]:
            connection.execute(
                "INSERT INTO main.entities_conversion_action (run_id, loaded_at, query_hash, account_id,"
                " conversion_action_id, snapshot_date, conversion_action_name, status,"
                " click_through_lookback_window_days, include_in_conversions_metric, primary_for_goal)"
                " VALUES (?, ?, 'q', ?, ?, ?, ?, ?, ?, ?, ?)",
                [run, at, account, action, day, name, status, window, include, goal])
        # The loader writes the customer row after every other row of the load.
        for account, day, zone in event["customers"]:
            connection.execute("INSERT INTO main.entities_customer (run_id, loaded_at, query_hash, account_id,"
                               " snapshot_date, time_zone) VALUES (?, ?, 'q', ?, ?, ?)", [run, at, account, day, zone])
    for grain in ("campaign", "asset_group", "asset"):
        connection.execute(
            f'UPDATE main."int_performance_{grain}" AS p SET time_zone = (SELECT c.time_zone'
            f' FROM main."int_entities_customer" AS c WHERE c.account_id = p.account_id'
            f" AND c.snapshot_date <= DATE '{as_of.isoformat()}'"
            f" ORDER BY CASE WHEN c.snapshot_date <= p.date THEN 0 ELSE 1 END,"
            f" CASE WHEN c.snapshot_date <= p.date THEN c.snapshot_date END DESC NULLS LAST, c.snapshot_date"
            f" LIMIT 1)")
    if ledger:
        connection.execute("CREATE TABLE main.runs (run_id VARCHAR, event VARCHAR, mode VARCHAR, status VARCHAR,"
                           " as_of_date DATE, window_start DATE, event_ts TIMESTAMP)")
        for build in builds:
            connection.execute("INSERT INTO main.runs VALUES (?, 'STARTED', ?, 'RUNNING', ?, ?, ?)",
                               [build["run"], build["mode"], build["day"], build["day"] - timedelta(days=90),
                                build["at"]])
            connection.execute("INSERT INTO main.stages (run_id, account_id, stage, status, event_ts)"
                               " VALUES (?, NULL, ?, 'STARTED', ?)", [build["run"], build["stage"], build["at"]])
            connection.execute("INSERT INTO main.stages (run_id, account_id, stage, status, event_ts)"
                               " VALUES (?, NULL, ?, ?, ?)",
                               [build["run"], build["stage"], "SUCCESS" if build["succeeded"] else "FAILED",
                                build["at"] + timedelta(minutes=20)])


def _entity_world(spend_days, events: list[dict], *, ledger: bool = False, mutate: str | None = None,
                  reporting_window_days: int = 90, prepare: str | None = None,
                  **seed) -> duckdb.DuckDBPyConnection:
    """The production chain on the invented accounts with the raw entity
    loads and builds given, every reporting table published, and its raw
    tables and run ledger where the checker reads them."""
    connection = duckdb.connect(":memory:", config={"threads": 1})
    spend_days._seed_world(connection, **seed)
    for statement in (prepare or "").split(";\n"):
        if statement.strip():
            connection.execute(statement)
    _seed_entities_from_raw(connection, events, as_of=spend_days.AS_OF, ledger=ledger)
    spend_days._build(connection, reporting_window_days=reporting_window_days)
    config, ctx = spend_days._inputs(reporting_window_days)
    for schema in ("raw", "reporting", "ops"):
        connection.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    for table in ("volume_campaign", "volume_asset_group", "volume_asset", "lag_campaign", "lag_asset_group",
                  "conv_campaign", "conv_asset_group", "raw_observations", "entities_customer",
                  "entities_campaign", "entities_conversion_action"):
        connection.execute(f'CREATE OR REPLACE VIEW raw."{table}" AS SELECT * FROM main."{table}"')
    for table in ("stages", "first_snapshot") + (("runs",) if ledger else ()):
        connection.execute(f'CREATE OR REPLACE VIEW ops."{table}" AS SELECT * FROM main."{table}"')
    _publish_performance(connection, config, ctx, {"as_of": spend_days.AS_OF, "run_id": "fixture-build"})
    if ledger:
        # The run that published the world: a nightly run as of the day.
        connection.execute("INSERT INTO main.runs VALUES ('fixture-build', 'EXITED', 'run', 'SUCCESS', ?, ?, ?)",
                           [spend_days.AS_OF, ctx.window_start, datetime.combine(spend_days.AS_OF,
                                                                                datetime.min.time())])
        connection.execute("INSERT INTO main.stages (run_id, account_id, stage, status, event_ts)"
                           " VALUES ('fixture-build', NULL, 'publish', 'SUCCESS', ?)",
                           [datetime.combine(spend_days.AS_OF, datetime.min.time())])
    for statement in (mutate or "").split(";\n"):
        if statement.strip():
            connection.execute(statement)
    return connection


ALL_BUT_GADS = tuple(name for name in nc.CHECKS if name != "gads")


# The schema of the entity worlds that holds the stored entity tables.
MARTS = "main"


def _entity_checks(spend_days, events, *, ledger: bool = False, checks=ALL_BUT_GADS, start=None, end=None,
                   reporting_window_days: int = 90, marts: str | None = MARTS, **kwargs) -> dict:
    connection = _entity_world(spend_days, events, ledger=ledger, reporting_window_days=reporting_window_days,
                               **kwargs)
    return _checks_of(spend_days, connection, checks=checks, start=start, end=end, marts=marts,
                      reporting_window_days=reporting_window_days)


def _checks_of(spend_days, connection, *, checks=ALL_BUT_GADS, start=None, end=None, marts: str | None = MARTS,
               reporting_window_days: int = 90) -> dict:
    ds = nc.Datasets(raw="raw", reporting="reporting", ops="ops", marts=marts)
    results = nc.run_checks(nc.DuckDBSource(connection), ds, ages=spend_days.DEFAULT_COHORT_DAYS, checks=checks,
                            start=start, end=end, reporting_window_days=reporting_window_days)
    return {r.name: r for r in results}


def _failing(results: dict) -> dict:
    return {name: r.lines for name, r in results.items() if r.status not in ("PASS", "SKIP")}


def test_every_check_passes_on_the_world_built_from_the_raw_entity_loads(spend_days):
    results = _entity_checks(spend_days, _standard_entities(spend_days))
    assert not _failing(results), _failing(results)
    rows = results["cohort_rows"]
    assert not any("copy of the entity table" in line for line in rows.lines)


# A lag row of the store visit (45 days, no inclusion flag, no goal flag): a
# custom-goal primary action whose only PRIMARY conversion is on the given day.
def _store_visit_evidence(day: date) -> str:
    return (
        "INSERT INTO main.lag_campaign (run_id, loaded_at, account_id, campaign_id, date, ad_network_type,"
        " conversion_action, conversion_action_name, conversion_lag_bucket, conversions, conversions_value,"
        " all_conversions, all_conversions_value) VALUES ('lag-late', TIMESTAMP '2026-08-12 04:00:00', 1, 10,"
        f" DATE '{day.isoformat()}', 'SEARCH', 'customers/1/conversionActions/502', 'Store visit',"
        " 'LESS_THAN_ONE_DAY', 1.0, 20.0, 1.0, 20.0)")


def _primary_window(connection, day: date, table: str = "cohort_campaign") -> set:
    return {row[0] for row in connection.execute(
        f"SELECT DISTINCT window_days FROM reporting.\"{table}\" WHERE click_date = DATE '{day.isoformat()}'"
        " AND account_id = 1 AND metric_basis = 'PRIMARY'").fetchall()}


def test_primary_evidence_on_the_as_of_day_sets_the_window_of_a_day_without_conversions(spend_days):
    """The store visit's only PRIMARY conversion falls on as_of. The pipeline
    reads evidence through as_of, so the spend-only 2 August takes the store
    visit's 45 days on PRIMARY; the checker must read the same day."""
    events = _standard_entities(spend_days)
    prepare = _store_visit_evidence(spend_days.AS_OF)
    connection = _entity_world(spend_days, events, prepare=prepare)
    assert _primary_window(connection, spend_days.DAY_B) == {45}
    results = _entity_checks(spend_days, events, prepare=prepare)
    assert not _failing(results), _failing(results)


def test_primary_evidence_outside_the_checked_days_still_sets_the_window(spend_days, monkeypatch):
    """The store visit converts on 3 August only; the check reads 2 August
    alone (--start and --end). The evidence still counts: the pipeline reads
    its whole window, whatever days are checked."""
    monkeypatch.setattr(spend_days, "LAG", {
        **spend_days.LAG,
        100: spend_days.LAG[100] + [(spend_days.DAY_C, "SEARCH", spend_days.STORE_VISIT, "LESS_THAN_ONE_DAY",
                                     1.0, 20.0)]})
    events = _standard_entities(spend_days)
    connection = _entity_world(spend_days, events)
    assert _primary_window(connection, spend_days.DAY_B) == {45}
    results = _entity_checks(spend_days, events, start=spend_days.DAY_B, end=spend_days.DAY_B)
    assert not _failing(results), _failing(results)


@pytest.mark.parametrize("window_start, window", [(date(2026, 4, 14), 45), (date(2026, 5, 14), 30)],
                         ids=["rebuild from 14 April", "nightly window"])
def test_primary_evidence_before_the_reporting_window_follows_the_window_start_of_the_run(
        spend_days, monkeypatch, window_start, window):
    """The store visit's only PRIMARY conversion falls on 4 May, before the
    90-day reporting window. A run whose window starts on 14 April reads it
    and gives 2 August 45 days on PRIMARY; a nightly run does not and gives
    30. The run ledger names the window start of the run the tables carry,
    and each table passes against its own run."""
    monkeypatch.setattr(spend_days, "WINDOW_START", window_start)
    prepare = _store_visit_evidence(date(2026, 5, 4))
    connection = _entity_world(spend_days, _standard_entities(spend_days), prepare=prepare, ledger=True)
    assert _primary_window(connection, spend_days.DAY_B) == {window}
    results = _checks_of(spend_days, connection)
    assert not _failing(results), _failing(results)
    assert (f"window start for PRIMARY evidence: {window_start.isoformat()} (the window_start of run"
            f" fixture-build in the run ledger)") in results["cohort_rows"].lines, results["cohort_rows"].lines


def test_without_the_run_ledger_the_window_starts_a_reporting_window_before_as_of(spend_days):
    """Without the run ledger the run's window start is as_of minus the
    reporting window, and the output says that a rebuild with an earlier
    start can differ on rows whose only PRIMARY evidence precedes it."""
    results = _entity_checks(spend_days, _standard_entities(spend_days),
                             prepare=_store_visit_evidence(date(2026, 5, 4)))
    assert not _failing(results), _failing(results)
    assert ("window start for PRIMARY evidence: 2026-05-14 (no run ledger: as_of minus the reporting window; a"
            " rebuild with an earlier start can differ on rows whose only PRIMARY evidence precedes the reporting"
            " window)") in results["cohort_rows"].lines, results["cohort_rows"].lines


def test_a_customer_row_of_a_failed_load_gives_no_time_zone(spend_days):
    """Account 2's only customer row (America/Los_Angeles) comes from a load
    that wrote no campaign row: no complete snapshot day, so the pipeline
    reads its cells in UTC."""
    at = datetime(2026, 8, 10, 3)
    events = _standard_entities(spend_days)
    events[0]["customers"] = [row for row in events[0]["customers"] if row[0] != 2]
    events[0]["campaigns"] = [row for row in events[0]["campaigns"] if row[0] != 2]
    events.append(_entity_load("failed-load", at, customers=[(2, date(2026, 8, 10), "America/Los_Angeles")]))
    events.append(_entity_build(date(2026, 8, 10), "failed-load", at + timedelta(hours=1)))
    connection = _entity_world(spend_days, events)
    [(zone,)] = connection.execute("SELECT DISTINCT time_zone FROM main.int_performance_campaign"
                                   " WHERE account_id = 2").fetchall()
    assert zone is None
    results = _entity_checks(spend_days, events)
    assert not _failing(results), _failing(results)


# Two settings snapshots of account 1 with the same settings: 30 July (the
# purchase on 30 days) before the click days and 5 August after them. The
# click days read 30 July, and the purchase keeps 30 days after the click.
JULY_30, AUGUST_5 = date(2026, 7, 30), date(2026, 8, 5)


def _two_snapshots(spend_days, *, partial_reload: bool) -> list[dict]:
    rows = [(1, 501, "Purchase", "ENABLED", 30, True, False), (1, 502, "Store visit", "ENABLED", 45, False, False),
            (1, 503, "Lead", "ENABLED", 30, False, False)]
    first_at, second_at = datetime(2026, 7, 30, 3), datetime(2026, 8, 5, 3)
    events = [
        _entity_load("load-0730", first_at, customers=[(1, JULY_30, "UTC"), (2, JULY_30, "America/Los_Angeles")],
                     campaigns=[(1, JULY_30, 10), (2, JULY_30, 20)], actions=[(JULY_30, *row) for row in rows]),
        _entity_build(JULY_30, "load-0730", first_at + timedelta(hours=2)),
        _entity_load("load-0805", second_at, customers=[(1, AUGUST_5, "UTC"), (2, AUGUST_5, "America/Los_Angeles")],
                     campaigns=[(1, AUGUST_5, 10), (2, AUGUST_5, 20)],
                     actions=[(AUGUST_5, *row) for row in rows]),
        _entity_build(AUGUST_5, "load-0805", second_at + timedelta(hours=2)),
    ]
    if partial_reload:
        # A later run reloads 30 July: it writes the customer row and fails
        # before the campaign rows and before any build.
        reload_at = datetime(2026, 8, 6, 3)
        events.append(_entity_load("reload-0730", reload_at, customers=[(1, JULY_30, "UTC")]))
    return events


def test_without_the_stored_days_each_day_is_read_from_its_latest_raw_loads(spend_days):
    """Without the marts dataset 30 July is read from its latest raw loads:
    the reload's customer row has no campaign row, so the day is incomplete
    and the click days read 5 August, a snapshot after them. The table built
    before the reload read 30 July and differs, and the output counts the
    day that holds more than one load and says why."""
    rows = _entity_checks(spend_days, _two_snapshots(spend_days, partial_reload=True), marts=None,
                          checks=("cohort_rows",))["cohort_rows"]
    assert rows.status == "FAIL"
    assert ("the stored snapshot days were not read (no marts dataset given): each day is read from the latest load"
            " of each raw table; 1 days hold more than one load, and a table built before a later reload can differ"
            " on rows that rest on such a day") in rows.lines, rows.lines


# --------------------------------------- one reading: the stored snapshot days


LA = "America/Los_Angeles"


def _five_days_around_a_reload(spend_days, stage: str) -> list[dict]:
    """25 to 29 July each loaded complete, 25 July built at once with the
    purchase on 30 days; a reload of account 1's customer row on each of the
    five days, then builds of 26 to 29 July (purchase on 45 days) that read
    it and store account 1 incomplete. The click days read 25 July."""
    rows = [(1, 502, "Store visit", "ENABLED", 45, False, False), (1, 503, "Lead", "ENABLED", 30, False, False)]
    days = [date(2026, 7, 25) + timedelta(days=n) for n in range(5)]
    events = []
    for day in days:
        purchase = (1, 501, "Purchase", "ENABLED", 30 if day == days[0] else 45, True, False)
        events.append(_entity_load(f"load-{day:%m%d}", datetime.combine(day, datetime.min.time()) + timedelta(hours=3),
                                   customers=[(1, day, "UTC"), (2, day, LA)], campaigns=[(1, day, 10), (2, day, 20)],
                                   actions=[(day, *row) for row in (purchase, *rows)]))
    events.append(_entity_build(days[0], "run-0725", datetime(2026, 7, 25, 5), stage=stage))
    reload_at = datetime(2026, 7, 31, 3)
    events.append(_entity_load("reload-0731", reload_at, customers=[(1, day, "UTC") for day in days]))
    for n, day in enumerate(days[1:]):
        events.append(_entity_build(day, f"run-{day:%m%d}", reload_at + timedelta(hours=1 + n), stage=stage))
    return events


@pytest.mark.parametrize("ledger", [False, True], ids=["without the run ledger", "with the score stage ledger"])
def test_five_snapshot_days_built_around_a_reload_pass_as_stored(spend_days, ledger):
    """Five snapshot days with two loads each, one built before the reload
    and four after it: the stored days give the click days 25 July's 30
    days, however many days the loads leave open."""
    events = _five_days_around_a_reload(spend_days, "score")
    connection = _entity_world(spend_days, events, ledger=ledger)
    assert _primary_window(connection, spend_days.DAY_A) == {30}
    results = _checks_of(spend_days, connection)
    assert not _failing(results), _failing(results)


def test_a_member_window_the_stored_day_holds_decides_the_bucket_at_a_custom_age(spend_days, monkeypatch):
    """A ladder with age 20. The lead converts in the 14 to 21 day bucket; the
    build stored it on 18 days, and a complete reload of the day, never
    built, lists it on 30. At age 20 the lead's window has ended and its
    bucket starts inside it, so the ALL_CONVERSIONS D20 cell holds it; on
    30 days it would not. Check 7 reads the stored 18 days."""
    monkeypatch.setattr(spend_days, "DEFAULT_COHORT_DAYS", [0, 1, 7, 14, 20, 30])
    monkeypatch.setattr(spend_days, "BUCKET_DAY", {**spend_days.BUCKET_DAY, "FOURTEEN_TO_TWENTY_ONE_DAYS": 21})
    monkeypatch.setattr(spend_days, "LAG", {
        **spend_days.LAG,
        100: spend_days.LAG[100] + [(spend_days.DAY_A, "SEARCH", spend_days.LEAD, "FOURTEEN_TO_TWENTY_ONE_DAYS",
                                     5.0, 50.0)]})
    built = [(1, 501, "Purchase", "ENABLED", 30, True, False), (1, 502, "Store visit", "ENABLED", 45, False, False),
             (1, 503, "Lead", "ENABLED", 18, False, False)]
    reloaded = [*built[:2], (1, 503, "Lead", "ENABLED", 30, False, False)]
    at = datetime(2026, 7, 30, 3)
    events = [
        _entity_load("load-0730", at, customers=[(1, JULY_30, "UTC"), (2, JULY_30, LA)],
                     campaigns=[(1, JULY_30, 10), (2, JULY_30, 20)], actions=[(JULY_30, *row) for row in built]),
        _entity_build(JULY_30, "load-0730", at + timedelta(hours=2)),
        _entity_load("reload-0730", datetime(2026, 8, 6, 3), customers=[(1, JULY_30, "UTC"), (2, JULY_30, LA)],
                     campaigns=[(1, JULY_30, 10), (2, JULY_30, 20)], actions=[(JULY_30, *row) for row in reloaded]),
    ]
    connection = _entity_world(spend_days, events)
    [(d20,)] = connection.execute(
        f"SELECT cohorted_conversions FROM {CAMPAIGN_ROWS} WHERE {DAY_A_SEARCH} AND metric_basis = 'ALL_CONVERSIONS'"
        " AND cohort_day = 20").fetchall()
    assert d20 == pytest.approx(1.1 + 0.6 + 0.2 + 0.1 + 5.0)
    results = _checks_of(spend_days, connection)
    assert not _failing(results), _failing(results)


def test_a_rebuild_as_of_an_earlier_day_reads_no_later_customer_snapshot(spend_days, monkeypatch):
    """Built as of 8 August. Account 2's only customer snapshot is dated
    12 August, after the run day, so its cells are read in UTC."""
    monkeypatch.setattr(spend_days, "AS_OF", date(2026, 8, 8))
    events = _standard_entities(spend_days)
    events[0]["customers"] = [row for row in events[0]["customers"] if row[0] != 2]
    events[0]["campaigns"] = [row for row in events[0]["campaigns"] if row[0] != 2]
    at = datetime(2026, 8, 12, 3)
    events += [_entity_load("load-0812", at, customers=[(2, date(2026, 8, 12), LA)], campaigns=[(2, date(2026, 8, 12), 20)]),
               _entity_build(date(2026, 8, 12), "load-0812", at + timedelta(hours=2))]
    connection = _entity_world(spend_days, events, ledger=True)
    assert connection.execute("SELECT DISTINCT time_zone FROM main.int_performance_campaign"
                              " WHERE account_id = 2").fetchall() == [(None,)]
    results = _checks_of(spend_days, connection)
    assert not _failing(results), _failing(results)


def test_a_measured_zero_on_primary_where_the_stored_settings_flag_the_action_fails_check_7(spend_days):
    """The stored day flags the purchase for PRIMARY; a complete reload of the
    day, never built, does not. The zero-cost key's purchase lag row carries
    nothing beside a reported conversion, so every PRIMARY age is unavailable
    for a missing lag row, and a measured zero there is a difference."""
    rows = [(1, 501, "Purchase", "ENABLED", 30, True, False), (1, 502, "Store visit", "ENABLED", 45, False, False),
            (1, 503, "Lead", "ENABLED", 30, False, False)]
    unflagged = [(1, 501, "Purchase", "ENABLED", 30, False, False), *rows[1:]]
    events = _two_snapshots(spend_days, partial_reload=False)
    events.append(_entity_load("reload-0730", datetime(2026, 8, 6, 3), customers=[(1, JULY_30, "UTC")],
                               campaigns=[(1, JULY_30, 10)], actions=[(JULY_30, *row) for row in unflagged]))
    connection = _entity_world(spend_days, events, prepare=ZERO_COST_REPORTED)
    assert not _failing(_checks_of(spend_days, connection))
    connection.execute(
        f"UPDATE {GROUP_ROWS} SET provenance = 'measured', unavailable_reason = NULL, cohorted_conversions = 0.0,"
        f" cohorted_value = 0.0, unknown_lag_conversions = 0.0, unknown_lag_value = 0.0, maturity = 'immature'"
        f" WHERE {ZERO_COST_GROUP} AND cohort_day <= 14")
    values = _checks_of(spend_days, connection, checks=("cohort_values",))["cohort_values"]
    assert values.status == "FAIL"
    assert len({d["cell"] for d in values.data["differences"] if d["metric"] == "lag rows"}) == 5, values.lines


def _lead_gone_on_day_b(spend_days) -> list[dict]:
    """The lead listed on 1 August and gone on 2 August, each day loaded and
    built: the build of 2 August writes the lead's removal row."""
    actions = [(501, "Purchase", "ENABLED", 30, True, False), (502, "Store visit", "ENABLED", 45, False, False),
               (503, "Lead", "ENABLED", 30, False, False)]
    events = []
    for day, listed in ((spend_days.DAY_A, actions), (spend_days.DAY_B, actions[:2])):
        run = f"load-{day:%m%d}"
        at = datetime.combine(day, datetime.min.time()) + timedelta(hours=3)
        events += [_entity_load(run, at, customers=[(1, day, spend_days.TIME_ZONES[1]),
                                                    (2, day, spend_days.TIME_ZONES[2])],
                                campaigns=[(1, day, 10), (2, day, 20)],
                                actions=[(day, 1, *row) for row in listed]),
                   _entity_build(day, run, at + timedelta(hours=2))]
    return events


def test_a_stored_day_with_the_removal_row_of_an_action_gone_since_the_day_before_passes(spend_days):
    """The stored 2 August lacks the lead the stored 1 August lists, and holds
    the lead's removal row: the tables built from that state pass."""
    connection = _entity_world(spend_days, _lead_gone_on_day_b(spend_days), ledger=True)
    removals = connection.execute("SELECT snapshot_date, conversion_action_id FROM main.int_entities_conversion_action"
                                  " WHERE inferred_removed").fetchall()
    assert removals == [(spend_days.DAY_B, 503)]
    results = _checks_of(spend_days, connection)
    assert not _failing(results), _failing(results)


# ------------------------------------------------------ cells and rows that pass no more


GAP_ROWS = "provenance = 'unavailable' AND unavailable_reason = 'gap exceeded'"


@pytest.mark.parametrize("figures", ["999999.0, 888888.0", "0.0, NULL"], ids=["both", "count only"])
def test_an_unavailable_asset_cell_with_a_number_fails_checks_4_and_7(spend_days, figures):
    count, value = figures.split(", ")
    results = _full_checks(spend_days, "provenance", "cohort_values", mutate=(
        f"UPDATE {ASSET_ROWS} SET cohorted_conversions = {count}, cohorted_value = {value} WHERE {GAP_ROWS}"))
    assert results["provenance"].status == "FAIL"
    assert results["provenance"].data["tables"]["cohort_asset"]["unavailable_with_number"] == 20
    values = results["cohort_values"]
    assert values.status == "FAIL"
    assert {d["metric"] for d in values.data["differences"]} == {"number on an unavailable cell"}
    assert sum(entry["skipped"] for entry in values.data["grains"]["asset"].values()) == 0


@pytest.mark.parametrize("reason", ["''"], ids=["empty"])
@pytest.mark.parametrize("table", [CAMPAIGN_ROWS], ids=["campaign"])
def test_any_reason_on_a_cell_that_is_not_unavailable_fails_check_4(spend_days, table, reason):
    result = _full_checks(spend_days, "provenance", mutate=(
        f"UPDATE {table} SET unavailable_reason = {reason} WHERE {DAY_A_SEARCH} AND metric_basis = 'PRIMARY'"
        " AND cohort_day = 1 AND provenance <> 'unavailable'"))["provenance"]
    assert result.status == "FAIL"
    assert result.data["tables"][table.split('"')[1]]["reason_without_unavailable"] >= 1


# A performance table and a cohort table (each with its own date column), with
# a row copied to a day outside the published window: as_of itself, and the day
# before the window.
OUTSIDE = [("performance_campaign", "first"), ("cohort_asset", "as_of")]


@pytest.mark.parametrize("table, where", OUTSIDE, ids=[f"{t} {d}" for t, d in OUTSIDE])
def test_a_row_dated_outside_the_published_window_fails_check_9(spend_days, table, where):
    column = "click_date" if table.startswith("cohort_") else "date"
    day = spend_days.AS_OF if where == "as_of" else spend_days.AS_OF - timedelta(days=91)
    result = _as_of_check(spend_days, f"INSERT INTO reporting.\"{table}\" SELECT * REPLACE"
                                      f" (DATE '{day.isoformat()}' AS {column}) FROM reporting.\"{table}\" LIMIT 1")
    assert result.status == "FAIL"
    assert result.data["tables"][table]["outside_window"] == 1
    assert any(f"{table}: 1 rows dated outside the published window" in failure
               for failure in result.data["failures"])


def test_the_published_window_covers_a_day_any_published_table_holds(spend_days):
    """A cohort row on as_of widens the checked days, so the other checks read
    that day's raw rows too."""
    connection = _full_world(spend_days, f"INSERT INTO {CAMPAIGN_ROWS} SELECT * REPLACE"
                                         f" (DATE '{spend_days.AS_OF.isoformat()}' AS click_date)"
                                         f" FROM {CAMPAIGN_ROWS} LIMIT 1")
    first, last, as_of = nc.published_window(nc.DuckDBSource(connection),
                                             nc.Datasets(raw="raw", reporting="reporting"))
    assert (last, as_of) == (spend_days.AS_OF, spend_days.AS_OF)


@pytest.mark.parametrize("statement, table, words", [
    ("UPDATE reporting.\"cohort_campaign\" SET as_of = NULL WHERE click_date = DATE '2026-08-01'",
     "cohort_campaign", "rows without an as_of"),
    ("UPDATE reporting.\"cohort_asset\" SET run_id = NULL", "cohort_asset", "rows without a run_id"),
    ("UPDATE reporting.\"performance_asset\" SET run_id = 'another-run' WHERE date = DATE '2026-08-02'",
     "performance_asset", "2 run ids, one publish writes one"),
], ids=["as_of NULL on some cohort rows", "run_id NULL", "a second run id"])
def test_a_row_without_its_stamp_or_with_another_run_fails_check_9(spend_days, statement, table, words):
    result = _as_of_check(spend_days, statement)
    assert result.status == "FAIL"
    assert [text for text in result.data["failures"] if text.startswith(f"{table}: ") and words in text], (
        result.data["failures"])


AHEAD_AS_OF = date(2026, 8, 10)
# The asset rows of 3 August's age 7: their reading falls on 11 August, the
# morning after as_of, which the account's later reading proves the run read.
DUE_AFTER_AS_OF = ("click_date = DATE '2026-08-03' AND cohort_day = 7")


def test_an_asset_row_due_the_morning_after_as_of_is_required_with_the_run_ledger(spend_days, monkeypatch):
    """Built as of 10 August, the account's reading of 11 August succeeded, so
    the pipeline publishes the rows whose reading falls on that morning.
    Deleting them fails check 8 with the run ledger; without it the raw
    data cannot place that reading, and they stay allowed only."""
    monkeypatch.setattr(spend_days, "AS_OF", AHEAD_AS_OF)
    connection = _full_world(spend_days)
    [(rows,)] = connection.execute(f"SELECT COUNT(*) FROM {ASSET_ROWS} WHERE {DUE_AFTER_AS_OF}").fetchall()
    assert rows > 0
    assert not _failing(_full_checks(spend_days, *ALL_BUT_GADS))
    mutate = f"DELETE FROM {ASSET_ROWS} WHERE {DUE_AFTER_AS_OF}"
    result = _full_checks(spend_days, "cohort_rows", mutate=mutate)["cohort_rows"]
    assert result.status == "FAIL"
    assert {(d["column"], d["table"]) for d in result.data["differences"]} == {("rows", "missing")}
    assert _full_checks(spend_days, "cohort_rows", mutate=mutate, ops=False)["cohort_rows"].status == "PASS"


# A zero-cost asset-group key whose volume row reports a PRIMARY conversion
# that no lag row carries: asset group 100 spends nothing on YOUTUBE on 3 August
# and its only lag row is the purchase (inclusion flag true) with 0 and 0.
ZERO_COST_REPORTED = ";\n".join([
    "INSERT INTO main.lag_asset_group VALUES ('lag-run', TIMESTAMP '2026-08-12 03:00:00', 1, 10, 100,"
    " DATE '2026-08-03', 'YOUTUBE', 'customers/1/conversionActions/501', 'Purchase', 'LESS_THAN_ONE_DAY',"
    " 0.0, 0.0, 0.0, 0.0)",
    "INSERT INTO main.lag_campaign VALUES ('lag-run', TIMESTAMP '2026-08-12 03:00:00', 1, 10, DATE '2026-08-03',"
    " 'YOUTUBE', 'customers/1/conversionActions/501', 'Purchase', 'LESS_THAN_ONE_DAY', 0.0, 0.0, 0.0, 0.0)",
    *(f"UPDATE main.\"{table}\" SET {count} = {count} + 1, {value} = {value} + 10"
      f" WHERE date = DATE '2026-08-03' AND ad_network_type = 'YOUTUBE'{extra}"
      for table, count, value, extra in (
          ("volume_campaign", "conversions", "conversions_value", ""),
          ("volume_asset_group", "conversions", "conversions_value", " AND asset_group_id = 100"),
          ("volume_asset", "conversions", "conversions_value", " AND asset_group_id = 100"),
          ("int_performance_campaign", "network_conversions", "network_conversions_value",
           " AND metric_basis = 'NETWORK'"),
          ("int_performance_asset_group", "network_conversions", "network_conversions_value",
           " AND metric_basis = 'NETWORK' AND asset_group_id = 100"),
          ("int_performance_asset", "network_conversions", "network_conversions_value",
           " AND metric_basis = 'NETWORK' AND asset_group_id = 100"))),
])
ZERO_COST_GROUP = ("click_date = DATE '2026-08-03' AND ad_network_type = 'YOUTUBE' AND asset_group_id = 100"
                   " AND metric_basis = 'PRIMARY'")


def test_a_zero_cost_key_whose_flagged_action_carries_nothing_on_primary_is_never_a_measured_zero(spend_days):
    """The purchase counts on PRIMARY by its inclusion flag, which the raw
    settings decide: its lag rows carry nothing beside a reported conversion,
    so every PRIMARY age is unavailable for a missing lag row. A measured zero
    on the ages the volume comparison does not reach is a difference."""
    connection = _full_world(spend_days, prepare=ZERO_COST_REPORTED)
    assert {row for row in connection.execute(
        f"SELECT DISTINCT provenance, unavailable_reason FROM {GROUP_ROWS} WHERE {ZERO_COST_GROUP}").fetchall()} == {
        ("unavailable", NO_LAG_ROW)}
    assert not _failing(_full_checks(spend_days, *ALL_BUT_GADS, prepare=ZERO_COST_REPORTED))
    result = _full_checks(spend_days, "cohort_values", prepare=ZERO_COST_REPORTED, mutate=(
        f"UPDATE {GROUP_ROWS} SET provenance = 'measured', unavailable_reason = NULL, cohorted_conversions = 0.0,"
        f" cohorted_value = 0.0, unknown_lag_conversions = 0.0, unknown_lag_value = 0.0, maturity = 'immature'"
        f" WHERE {ZERO_COST_GROUP} AND cohort_day <= 14"))["cohort_values"]
    assert result.status == "FAIL"
    lag_rows = {d["cell"] for d in result.data["differences"] if d["metric"] == "lag rows"}
    assert len(lag_rows) == 5, result.lines
