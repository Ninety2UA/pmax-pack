#!/usr/bin/env python3
"""Check the published tables against the raw data and Google Ads exports.

Read-only: every query is a SELECT. Checks against raw, over a date range
(default: the days the run publishes, from as_of minus the reporting window
to the day before as_of, as_of read from performance_campaign; a day any
published table holds outside them is kept, and check 9 fails it):

    1 raw_performance  Every published performance table (the three performance
                       tables, asset_performance, campaign_truth) equals the latest raw
                       rows: NETWORK rows the raw volume row of the key and network,
                       CONVERSION_ACTION rows the raw conversion row of the key,
                       network and action; keys both ways, one row per key, every
                       number column. Descriptive columns (and
                       attribute_provenance, which names their snapshot) are
                       not compared.
    2 spending_keys    Every raw key with cost above zero has its cohort rows on
                       PRIMARY and ALL_CONVERSIONS: a campaign or asset-group key at
                       least one, and every key a row at every configured age that is
                       due, no longer than the reporting window and the account's
                       shortest window in the raw and stored settings rows, except the
                       asset age 0 row of a click day before the account's first
                       snapshot (read from the ops dataset), which the pipeline leaves
                       out.
    3 cohort_cost      Cohort click_day_cost equals the NETWORK cost of the same key.
    4 provenance       An `unavailable` cell has a reason and no count or value, and
                       no other cell has a reason (an empty text is one); every
                       provenance is one the pipeline writes; no published row
                       has a NULL cost.
    7 cohort_values    Campaign and asset-group cohort counts and values (PRIMARY,
                       ALL_CONVERSIONS and every named conversion action, every published
                       age and the final rung) equal the prefix sums of the latest raw lag
                       rows, or the latest raw total where the final rung reads it; a final
                       rung on a bucket boundary, not capped by the reporting window, sums
                       every lag row of a known bucket;
                       measured and carried asset cells equal the stored observation the
                       pipeline selects. A cell that claims a number the raw data does
                       not hold is a difference, and so is an unavailable cell with a
                       number or whose reason the raw data of the cell does not
                       allow; PRIMARY membership comes from the settings snapshots; with the ops
                       dataset every asset reason is derived from the readings, the
                       first snapshot and the latest successful reading. A lag cell
                       with a number is measured, never carried, and its unknown-lag
                       sums equal those of the latest raw lag rows of an unknown
                       bucket. Every cell has one row. A window rung on the reporting
                       window's day (--reporting-window-days, default the config's)
                       off the lag bucket boundaries has no number. Each measured,
                       complete PRIMARY and ALL_CONVERSIONS window rung also equals
                       the click-day total of the volume row, and each named action's
                       rung the click-day total of its conversion row, within the config's
                       campaign_reconciliation tolerance. The rule for each cell rests
                       on the window the raw data gives it.
    8 cohort_rows      Every cohort row the raw data and the config give is published,
                       and no other; window_days, window_provenance and is_window_rung
                       equal what they give. The windows come from the settings
                       snapshots by the rules of int_lookback_windows.sql: the
                       pipeline's stored ones in the marts dataset, else the latest
                       raw load of each day.
    9 published_as_of  All fourteen published tables exist. Every row of a window table
                       is dated inside the published window, every row of
                       asset_approvals is the snapshot of as_of, and every row carries
                       an as_of and a run_id; every table holds one as_of and one
                       run_id, the same in all of them, the as_of is --as-of and the
                       run_id is --expect-run-id when given.
   10 breakdown_coverage
                       The expected accounts (the raw customer snapshot of as_of,
                       campaign_truth and breakdown_coverage in the published window;
                       none at all fails) have, on every published day, one coverage
                       row for each of the five breakdown tables, all of one run; the
                       raw rows of each table and day are the rows of that run, as many
                       as the coverage counts. A raw table the reader cannot find
                       fails; it is not read as a table without rows.
   11 breakdown_tables Each breakdown table equals the covered raw load of its report,
                       summed by every dimension Google returned: the rows each table
                       publishes (product_groups: the units of the Shopping source),
                       keys both ways null-safe, counts exactly, cost in whole micros,
                       conversions within the tolerance, NULL apart from 0; and the
                       attributes it derives as of the day, each with its provenance
                       (campaign name and status, the account currency, country code
                       and name, a listing group's asset group name, path and root flag).
                       It judges coverage on its own: a missing coverage table, raw rows
                       no coverage row of their run counts, a missing raw table and a
                       contracted column the table lacks all fail.
   12 breakdown_cost_bound
                       Breakdown cost per day, account, campaign and network does not
                       exceed campaign_truth's; every key above it is listed, with each
                       table's cost and share of the campaign cost per account and
                       currency, and rows without a cost counted as unavailable.
   13 asset_approvals  asset_approvals of as_of equals a walk over the raw link
                       snapshots on the complete days (--marts-dataset, else the raw
                       rule): links, their names as of that day, statuses, policy
                       state, topic and type pairs, and each status's date and basis.

Checks 10 to 13 judge the published window of as_of whatever --start and
--end say.

and against Google Ads exports (CSV from the Google Ads UI):

    6 gads             Cost, clicks, impressions, conversions, conversion value (and all
                       conversions when present) per campaign and bucket, against
                       performance_campaign summed over networks, at the precision the
                       export shows: counts exactly, every other figure rounded half up
                       to the decimals the exported figure is written with.
                       Only Performance Max campaigns are compared. An export with
                       no figure inside the published days fails.

Floats are never compared bit for bit: values are equal when
|a - b| <= atol + rtol * max(|a|, |b|) (both 1e-9 by default); NULL equals NULL,
except in check 7, where a measured or carried cell needs a number.

Exit codes: 0 when every check passes (checks named in --allow may fail and
are reported as KNOWN), 1 when one fails, 2 on usage or input error.

--raw-as-of reads every table of the raw and ops datasets as it stood at a
past UTC moment (BigQuery time travel, at most seven days back), so a proof
against a rebuild stays reproducible after the next nightly load. Published
and twin tables, and the marts dataset's stored entity tables, are read as
they are.

Usage:
    PMAX_CONFIG=config.yaml python scripts/number_check.py [--twin] [--raw-as-of TIMESTAMP]
        [--as-of DATE] [--expect-run-id RUN] [--marts-dataset DATASET] [--gads FILE ...] [--json]
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import os
import re
import sys
from bisect import bisect_right
from collections import Counter, defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path
from typing import Any

CHECKS = ("raw_performance", "spending_keys", "cohort_cost", "provenance", "gads",
          "cohort_values", "cohort_rows", "published_as_of", "breakdown_coverage", "breakdown_tables",
          "breakdown_cost_bound", "asset_approvals")
TITLES = {
    "raw_performance": "performance tables equal raw",
    "spending_keys": "spending keys present in the cohort tables",
    "cohort_cost": "cohort cost equals performance cost",
    "provenance": "unavailable cells carry a reason and no number; no NULL cost",
    "gads": "Google Ads exports equal performance_campaign",
    "cohort_values": "cohort counts and values equal raw lag rows and observations",
    "cohort_rows": "cohort rows and their windows follow the raw data and the config",
    "published_as_of": "published rows lie in the published window with the as_of and run that publish them",
    "breakdown_coverage": "every expected account and day has one coverage run for the breakdown tables",
    "breakdown_tables": "breakdown tables equal the covered raw load of their report",
    "breakdown_cost_bound": "breakdown cost stays within the campaign's cost",
    "asset_approvals": "asset approvals equal the walk over the raw link snapshots",
}
# Every published table, each with an as_of column the publishing run writes.
# A window table holds the days of the published window; a snapshot table
# holds the as_of day's snapshot only.
SNAPSHOT_TABLES = ("asset_approvals",)
PUBLISHED_TABLES = ("performance_campaign", "performance_asset_group", "performance_asset", "asset_performance",
                    "campaign_truth", "cohort_campaign", "cohort_asset_group", "cohort_asset", "placements",
                    "search_terms", "countries", "products", "product_groups", *SNAPSHOT_TABLES)
WINDOW_TABLES = tuple(table for table in PUBLISHED_TABLES if table not in SNAPSHOT_TABLES)
DEFAULT_AGES = (0, 1, 3, 5, 7, 14, 30)
# The pack's default reporting window (config reporting_window_days).
DEFAULT_REPORTING_WINDOW_DAYS = 90
BASES = ("PRIMARY", "ALL_CONVERSIONS")
DEFAULT_ATOL = 1e-9
DEFAULT_RTOL = 1e-9
# The pack's defaults for its cohort reconciliation check (config tolerances
# campaign_reconciliation and cohort_abs_floor): the lag and volume reports are
# separate Google reports whose fractional counts differ slightly.
DEFAULT_RECONCILIATION_TOLERANCE = 0.01
DEFAULT_COHORT_ABS_FLOOR = 1e-9
DEFAULT_EXAMPLES = 5


@dataclass(frozen=True)
class Grain:
    name: str
    raw: str
    performance: str
    cohort: str
    keys: tuple[str, ...]
    counting: str  # google_lag: Dk needs click day + k; arp_calendar: Dk needs click day + k + 1


GRAINS = (
    Grain("campaign", "volume_campaign", "performance_campaign", "cohort_campaign",
          ("account_id", "campaign_id", "ad_network_type"), "google_lag"),
    Grain("asset_group", "volume_asset_group", "performance_asset_group", "cohort_asset_group",
          ("account_id", "campaign_id", "asset_group_id", "ad_network_type"), "google_lag"),
    Grain("asset", "volume_asset", "performance_asset", "cohort_asset",
          ("account_id", "campaign_id", "asset_group_id", "asset_id", "field_type", "ad_network_type"),
          "arp_calendar"),
)
# raw volume column -> performance NETWORK column
RAW_METRICS = {
    "cost": "network_cost",
    "clicks": "network_clicks",
    "impressions": "network_impressions",
    "conversions": "network_conversions",
    "conversions_value": "network_conversions_value",
    "all_conversions": "network_all_conversions",
    "all_conversions_value": "network_all_conversions_value",
}
COUNT_METRICS = {"clicks", "impressions"}


class UsageError(Exception):
    """Bad arguments or unreadable input; exit code 2."""


# ------------------------------------------------------------------ sources


@dataclass(frozen=True)
class Datasets:
    raw: str
    reporting: str
    # The run ledger; it names the observe runs that succeeded. Without it the
    # latest observation run of a day counts, succeeded or not.
    ops: str | None = None
    # The marts dataset whose stored entity tables (int_complete_snapshot_days,
    # int_entities_conversion_action) hold the settings snapshot days the
    # pipeline built from. Without it each day is read from the latest raw
    # loads.
    marts: str | None = None


class BigQuerySource:
    """Run read-only queries in one project.

    With ``as_of`` every table of the datasets named in ``as_of_datasets`` is
    read as it stood at that moment: its reference carries
    ``FOR SYSTEM_TIME AS OF``, after the alias as GoogleSQL requires.
    """

    def __init__(self, project: str, client: Any = None, location: str | None = None, *,
                 as_of: datetime | None = None, as_of_datasets: Iterable[str] = ()) -> None:
        if client is None:
            from google.cloud import bigquery

            client = bigquery.Client(project=project)
        self.project = project
        self.client = client
        self.location = location
        self.as_of = as_of
        self.as_of_datasets = frozenset(as_of_datasets) if as_of is not None else frozenset()
        self._found: dict[tuple[str, str], bool] = {}

    def ref(self, dataset: str, table: str, alias: str | None = None) -> str:
        text = f"`{self.project}.{dataset}.{table}`"
        if alias:
            text += f" AS {alias}"
        if dataset in self.as_of_datasets:
            text += f" FOR SYSTEM_TIME AS OF {timestamp_literal(self.as_of)}"
        return text

    def query(self, sql: str) -> list[dict[str, Any]]:
        job = self.client.query(sql, location=self.location)
        return [dict(row.items()) for row in job.result()]

    def has_table(self, dataset: str, table: str) -> bool:
        """Whether the table exists, from the catalog as DuckDBSource reads
        it: an installation that predates a table has no such table, and the
        checks report it missing instead of stopping on the query. A table
        read as of an earlier moment is looked up as it is now."""
        return self.exists(dataset, table)

    def exists(self, dataset: str, table: str) -> bool:
        """Whether the table exists now: a published table the checker must
        find is looked up, not assumed."""
        from google.api_core.exceptions import NotFound

        if (dataset, table) not in self._found:
            try:
                self.client.get_table(f"{self.project}.{dataset}.{table}")
                self._found[(dataset, table)] = True
            except NotFound:
                self._found[(dataset, table)] = False
        return self._found[(dataset, table)]


class DuckDBSource:
    """The same interface over DuckDB: each dataset is a schema."""

    def __init__(self, connection: Any) -> None:
        self.connection = connection

    def ref(self, dataset: str, table: str, alias: str | None = None) -> str:
        return f'"{dataset}"."{table}"' + (f" AS {alias}" if alias else "")

    def query(self, sql: str) -> list[dict[str, Any]]:
        cursor = self.connection.execute(sql)
        names = [d[0] for d in cursor.description]
        return [dict(zip(names, row)) for row in cursor.fetchall()]

    def has_table(self, dataset: str, table: str) -> bool:
        """A local copy may hold only some tables."""
        return bool(self.connection.execute(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
            [dataset, table]).fetchone()[0])

    exists = has_table


# ------------------------------------------------------------------ helpers


@dataclass
class CheckResult:
    number: int
    name: str
    status: str  # PASS, FAIL, KNOWN, SKIP
    lines: list[str] = field(default_factory=list)
    data: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {"number": self.number, "name": self.name, "title": TITLES[self.name],
                "status": self.status, "lines": self.lines, "data": _plain(self.data)}


def _plain(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(k): _plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return value


def _num(value: Any) -> float | None:
    if value is None:
        return None
    return float(value)


def close(a: Any, b: Any, atol: float = DEFAULT_ATOL, rtol: float = DEFAULT_RTOL) -> bool:
    """Float-safe equality; NULL equals NULL only."""
    if a is None or b is None:
        return a is None and b is None
    fa, fb = float(a), float(b)
    return abs(fa - fb) <= atol + rtol * max(abs(fa), abs(fb))


def _sql_date(day: date) -> str:
    return f"DATE '{day.isoformat()}'"


def timestamp_literal(moment: datetime) -> str:
    """A GoogleSQL timestamp literal in UTC with its offset written out.

    The offset matters: a FOR SYSTEM_TIME AS OF expression without one is
    read in America/Los_Angeles, not UTC.
    """
    return f"TIMESTAMP '{moment.astimezone(timezone.utc).isoformat(sep=' ')}'"


def parse_raw_as_of(value: str, now: datetime | None = None) -> datetime:
    """An ISO 8601 timestamp with an offset or Z, not in the future, as UTC."""
    try:
        moment = datetime.fromisoformat(value.strip())
    except ValueError as exc:
        raise UsageError(f"--raw-as-of: not an ISO 8601 timestamp: {value!r}") from exc
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise UsageError(f"--raw-as-of: {value!r} names no offset; write it in UTC with Z or +00:00")
    moment = moment.astimezone(timezone.utc)
    if moment > (now or datetime.now(timezone.utc)):
        raise UsageError(f"--raw-as-of: {value!r} is in the future")
    return moment


def _money(value: Any) -> str:
    if value is None:
        return "NULL"
    return f"{Decimal(str(value)).quantize(Decimal('0.01'), ROUND_HALF_UP):,}"


def _key_text(key: tuple, names: Sequence[str]) -> str:
    return ", ".join(f"{n}={_plain(v)}" for n, v in zip(names, key))


def _day_column(table: str) -> str:
    """The date column of a published table: the click date of a cohort table,
    the snapshot date of a snapshot table."""
    if table in SNAPSHOT_TABLES:
        return "snapshot_date"
    return "click_date" if table.startswith("cohort_") else "date"


def published_window(source: Any, ds: Datasets) -> tuple[date, date, date]:
    """The first and last day any published table holds, and the as_of of
    performance_campaign (the day after its last day when it holds none)."""
    rows = source.query(
        f"SELECT MIN(date) AS first_day, MAX(date) AS last_day, MAX(as_of) AS as_of"
        f" FROM {source.ref(ds.reporting, 'performance_campaign')}"
    )
    if not rows or rows[0]["first_day"] is None:
        raise UsageError("performance_campaign is empty: no published window")
    row = rows[0]
    first, last = row["first_day"], row["last_day"]
    as_of = row["as_of"] or last + timedelta(days=1)
    others = [table for table in WINDOW_TABLES
              if table != "performance_campaign" and source.exists(ds.reporting, table)]
    if others:
        for bound in source.query(" UNION ALL ".join(
                f"SELECT MIN({_day_column(t)}) AS first_day, MAX({_day_column(t)}) AS last_day"
                f" FROM {source.ref(ds.reporting, t)}" for t in others)):
            if bound["first_day"] is not None:
                first, last = min(first, bound["first_day"]), max(last, bound["last_day"])
    return first, last, as_of


def _raw_rows(source: Any, ds: Datasets, grain: Grain, start: date, end: date) -> dict[tuple, dict]:
    keys = ", ".join(grain.keys)
    rows = source.query(
        f"SELECT date, {keys}, impressions, clicks, cost_micros, conversions, conversions_value,"
        f" all_conversions, all_conversions_value FROM {source.ref(ds.raw, grain.raw)}"
        f" WHERE date BETWEEN {_sql_date(start)} AND {_sql_date(end)}"
        f" QUALIFY ROW_NUMBER() OVER (PARTITION BY date, {keys} ORDER BY loaded_at DESC, run_id DESC) = 1"
    )
    out = {}
    for row in rows:
        key = (row["date"], *(row[k] for k in grain.keys))
        micros = row["cost_micros"]
        row["cost"] = None if micros is None else Decimal(int(micros)) / Decimal(1_000_000)
        out[key] = row
    return out


def _performance_rows(source: Any, ds: Datasets, grain: Grain, start: date, end: date) -> dict[tuple, dict]:
    keys = ", ".join(grain.keys)
    sums = ", ".join(f"SUM({column}) AS {metric}" for metric, column in RAW_METRICS.items())
    rows = source.query(
        f"SELECT date, {keys}, {sums}, COUNT(*) AS row_count"
        f" FROM {source.ref(ds.reporting, grain.performance)}"
        f" WHERE metric_basis = 'NETWORK' AND date BETWEEN {_sql_date(start)} AND {_sql_date(end)}"
        f" GROUP BY date, {keys}"
    )
    return {(row["date"], *(row[k] for k in grain.keys)): row for row in rows}


# ------------------------------------------------------------------- checks


# raw conversion column -> performance CONVERSION_ACTION column
ACTION_METRICS = {
    "conversions": "action_conversions",
    "conversions_value": "action_conversions_value",
    "all_conversions": "action_all_conversions",
    "all_conversions_value": "action_all_conversions_value",
}
# raw volume column -> campaign_truth column
TRUTH_METRICS = {
    "cost": "cost",
    "clicks": "clicks",
    "impressions": "impressions",
    "conversions": "conversions",
    "conversions_value": "conversions_value",
    "all_conversions": "all_conversions",
    "all_conversions_value": "all_conversions_value",
}
# The raw conversion table of each grain: one row per key, network and
# action, which the performance mart publishes as a CONVERSION_ACTION row.
RAW_CONV = {"campaign": "conv_campaign", "asset_group": "conv_asset_group", "asset": "conv_asset"}
GRAIN_BY_NAME = {grain.name: grain for grain in GRAINS}
# Published table -> (grain, kind). Every number column of each is compared
# with the raw rows; the descriptive columns (names, statuses, currency, asset
# attributes) come from entity snapshots and are not compared.
PERFORMANCE_TABLES = (
    ("performance_campaign", "campaign", "performance"),
    ("performance_asset_group", "asset_group", "performance"),
    ("performance_asset", "asset", "performance"),
    ("asset_performance", "asset", "performance"),
    ("campaign_truth", "campaign", "truth"),
)


def _raw_conv_rows(source: Any, ds: Datasets, grain: Grain, start: date, end: date) -> dict[tuple, dict] | None:
    """The latest raw conversion row of each key, network and action (latest
    loaded_at wins), every column; None when the raw dataset holds no such
    table (a partial local copy)."""
    table = RAW_CONV[grain.name]
    if not source.has_table(ds.raw, table):
        return None
    keys = ", ".join(grain.keys)
    rows = source.query(
        f"SELECT * FROM {source.ref(ds.raw, table)}"
        f" WHERE date BETWEEN {_sql_date(start)} AND {_sql_date(end)}"
        f" QUALIFY ROW_NUMBER() OVER (PARTITION BY date, {keys}, conversion_action"
        f" ORDER BY loaded_at DESC, run_id DESC) = 1"
    )
    return {(row["date"], *(row[k] for k in grain.keys), row["conversion_action"]): row for row in rows}


def _published_rows(source: Any, ds: Datasets, table: str, grain: Grain, kind: str, start: date,
                    end: date) -> tuple[dict[tuple, dict], dict[tuple, dict], int]:
    """The NETWORK rows and the CONVERSION_ACTION rows of a published
    performance table, grouped by key (and action), with their row counts,
    and the number of rows on any other basis."""
    keys = ", ".join(grain.keys)
    dates = f"date BETWEEN {_sql_date(start)} AND {_sql_date(end)}"
    ref = source.ref(ds.reporting, table)
    if kind == "truth":
        sums = ", ".join(f"SUM({column}) AS {column}" for column in TRUTH_METRICS.values())
        rows = source.query(f"SELECT date, {keys}, {sums}, COUNT(*) AS row_count FROM {ref}"
                            f" WHERE {dates} GROUP BY date, {keys}")
        return {(row["date"], *(row[k] for k in grain.keys)): row for row in rows}, {}, 0
    columns = (*RAW_METRICS.values(), *ACTION_METRICS.values())
    sums = ", ".join(f"SUM({column}) AS {column}" for column in columns)
    network = {(row["date"], *(row[k] for k in grain.keys)): row for row in source.query(
        f"SELECT date, {keys}, {sums}, COUNT(*) AS row_count,"
        f" COUNT(conversion_action_resource_name) AS named_rows, COUNT(conversion_action_id) AS id_rows"
        f" FROM {ref} WHERE metric_basis = 'NETWORK' AND {dates} GROUP BY date, {keys}")}
    actions = {(row["date"], *(row[k] for k in grain.keys), row["conversion_action_resource_name"]): row
               for row in source.query(
                   f"SELECT date, {keys}, conversion_action_resource_name, {sums}, COUNT(*) AS row_count,"
                   f" MIN(conversion_action_id) AS low_id, MAX(conversion_action_id) AS high_id"
                   f" FROM {ref} WHERE metric_basis = 'CONVERSION_ACTION' AND {dates}"
                   f" GROUP BY date, {keys}, conversion_action_resource_name")}
    other = source.query(f"SELECT COUNT(*) AS row_count FROM {ref} WHERE {dates}"
                         f" AND (metric_basis IS NULL OR metric_basis NOT IN ('NETWORK', 'CONVERSION_ACTION'))")
    return network, actions, int(other[0]["row_count"] or 0)


def _compare_rows(raw: dict[tuple, dict], table: dict[tuple, dict], expected: Any, *, atol: float, rtol: float
                  ) -> tuple[list, list, list, dict[str, dict], list[tuple[float, tuple, str, Any, Any]], set[str]]:
    """Keys both ways, keys with more than one row, and every number.

    ``expected(raw_row)`` gives the table columns and the values the raw row
    gives them; a raw column the raw table does not have is not compared and
    is named in the returned set."""
    only_raw = sorted(set(raw) - set(table), key=str)
    only_table = sorted(set(table) - set(raw), key=str)
    repeated = sorted((key for key, row in table.items() if int(row["row_count"]) != 1), key=str)
    differences: dict[str, dict] = {}
    worst: list[tuple[float, tuple, str, Any, Any]] = []
    absent: set[str] = set()
    for key in set(raw) & set(table):
        for column, want in expected(raw[key]).items():
            if want is _ABSENT:
                absent.add(column)
                continue
            have = table[key][column]
            if close(want, have, atol, rtol):
                continue
            entry = differences.setdefault(column, {"count": 0, "sum_diff": 0.0})
            entry["count"] += 1
            delta = (_num(have) or 0.0) - (_num(want) or 0.0)
            entry["sum_diff"] += delta
            worst.append((abs(delta), key, column, want, have))
    return only_raw, only_table, repeated, differences, worst, absent


_ABSENT = object()


def check_raw_performance(source, ds, start, end, *, atol, rtol, examples) -> CheckResult:
    """Every published performance table against the latest raw rows.

    The NETWORK rows of performance_campaign, performance_asset_group,
    performance_asset and asset_performance against the latest raw volume
    row of the key and network, and campaign_truth (the NETWORK rows of the
    campaign performance mart) against the same raw volume rows; their
    CONVERSION_ACTION rows against the latest raw conversion row of the key,
    network and action. Keys are compared both ways, each key has one row,
    and every number column is compared: the network figures on a NETWORK
    row (its action figures are NULL), the action figures and the action id
    on a CONVERSION_ACTION row (its network figures are NULL). A row on any
    other basis is a difference.
    """
    result = CheckResult(1, "raw_performance", "PASS")
    grains: dict[str, Any] = {}
    tables: dict[str, Any] = {}
    volume = {grain.name: _raw_rows(source, ds, grain, start, end) for grain in GRAINS}
    conv: dict[str, dict | None] = {}
    absent_tables: set[str] = set()

    def network_expected(row: dict) -> dict[str, Any]:
        out = {column: row[metric] for metric, column in RAW_METRICS.items()}
        out.update({column: None for column in ACTION_METRICS.values()})
        out.update(named_rows=0, id_rows=0)
        return out

    def truth_expected(row: dict) -> dict[str, Any]:
        return {column: row[metric] for metric, column in TRUTH_METRICS.items()}

    def action_expected(row: dict) -> dict[str, Any]:
        out = {column: row.get(metric, _ABSENT) for metric, column in ACTION_METRICS.items()}
        out.update({column: None for column in RAW_METRICS.values()})
        action_id = _action_id(row["conversion_action"])
        out.update(low_id=action_id, high_id=action_id)
        return out

    for table, grain_name, kind in PERFORMANCE_TABLES:
        grain = GRAIN_BY_NAME[grain_name]
        names = ("date", *grain.keys)
        network, actions, other = _published_rows(source, ds, table, grain, kind, start, end)
        raw = volume[grain_name]
        compared = [("NETWORK", raw, network, truth_expected if kind == "truth" else network_expected, names)]
        if kind != "truth":
            if grain_name not in conv:
                conv[grain_name] = _raw_conv_rows(source, ds, grain, start, end)
            if conv[grain_name] is None:
                absent_tables.add(RAW_CONV[grain_name])
            else:
                compared.append(("CONVERSION_ACTION", conv[grain_name], actions, action_expected,
                                 (*names, "conversion_action")))
        entry: dict[str, Any] = {"other_basis_rows": other}
        failed = bool(other)
        for basis, raw_rows, table_rows, expected, key_names in compared:
            only_raw, only_table, repeated, differences, worst, absent = _compare_rows(
                raw_rows, table_rows, expected, atol=atol, rtol=rtol)
            entry[basis] = {"raw_keys": len(raw_rows), "table_keys": len(table_rows), "only_raw": len(only_raw),
                            "only_table": len(only_table), "repeated_keys": len(repeated),
                            "differences": differences, "not_in_raw": sorted(absent)}
            failed = failed or bool(only_raw or only_table or repeated or differences)
            diff_text = "; ".join(f"{m} {e['count']} (sum {e['sum_diff']:+.6g})" for m, e in differences.items())
            line = (f"{table} {basis}: {len(raw_rows)} raw keys, {len(table_rows)} table keys,"
                    f" only raw {len(only_raw)}, only table {len(only_table)}, keys with more than one row"
                    f" {len(repeated)}, values differ: {diff_text or 'none'}")
            if absent:
                line += f"; not in the raw table, so not compared: {', '.join(sorted(absent))}"
            result.lines.append(line)
            for key in only_raw[:examples]:
                result.lines.append(f"  only raw: {_key_text(key, key_names)}")
            for key in only_table[:examples]:
                result.lines.append(f"  only table: {_key_text(key, key_names)}")
            for key in repeated[:examples]:
                result.lines.append(f"  {table_rows[key]['row_count']} rows: {_key_text(key, key_names)}")
            for _, key, column, want, have in sorted(worst, key=lambda item: item[0], reverse=True)[:examples]:
                result.lines.append(f"  {_key_text(key, key_names)}: {column} raw {_plain(want)},"
                                    f" table {_plain(have)}")
        if other:
            result.lines.append(f"{table}: {other} rows on a basis other than NETWORK and CONVERSION_ACTION")
        tables[table] = entry
        if table in {g.performance for g in GRAINS}:
            grains[grain_name] = entry["NETWORK"]
        if failed:
            result.status = "FAIL"
    for table in sorted(absent_tables):
        result.lines.append(f"no {table} table in {ds.raw}: the CONVERSION_ACTION rows of that grain are not"
                            f" compared")
    result.lines.append("descriptive columns (names, statuses, currency, asset attributes) come from entity"
                        " snapshots and are not compared")
    result.data = {"window": {"start": start.isoformat(), "end": end.isoformat()}, "grains": grains,
                   "tables": tables}
    return result


def _ages_for(grain: Grain, ages: Sequence[int]) -> list[int]:
    return sorted({a for a in ages if a > 0 or grain.counting == "arp_calendar"})


def _is_due(grain: Grain, day: date, age: int, as_of: date) -> bool:
    lag = age + (1 if grain.counting == "arp_calendar" else 0)
    return day + timedelta(days=lag) <= as_of


def _utc_moment(value: Any) -> datetime:
    """A timestamp as read from BigQuery (aware) or DuckDB (naive UTC), in UTC."""
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _latest_observations(source, ds, start: date, as_of: date) -> dict[Any, date]:
    """The latest successful observation date of each account, as
    int_observation_cells.sql bounds it: over every click date, up to the
    morning after as_of. The lower bound only prunes. Without the ops dataset
    every observation counts."""
    success = ""
    if ds.ops:
        success = (f" INNER JOIN (SELECT DISTINCT run_id, account_id FROM {source.ref(ds.ops, 'stages')}"
                   f" WHERE stage = 'observe' AND status = 'SUCCESS') AS s ON s.run_id = o.run_id"
                   f" AND (s.account_id IS NULL OR s.account_id = o.account_id)")
    return {row["account_id"]: row["latest"] for row in source.query(
        f"SELECT o.account_id, MAX(o.observed_date) AS latest"
        f" FROM {source.ref(ds.raw, 'raw_observations', 'o')}{success}"
        f" WHERE o.observed_date BETWEEN {_sql_date(start)} AND {_sql_date(as_of + timedelta(days=1))}"
        f" GROUP BY o.account_id")}


def _first_snapshots(source, ds, start: date, as_of: date) -> dict[Any, date] | None:
    """The first snapshot of each account as int_observation_cells.sql reads it.

    A marker counts when a successful observe row of its own run (with the
    marker's account or no account) lies between one day before and two days
    after its set_at, and when it is dated no later than the run's reach: the
    later of as_of and the account's latest successful observation (the
    morning after as_of at most). A marker past that reach does not exist for
    the run. The earliest marker that counts wins. None without the ops
    dataset, where the marker cannot be read.
    """
    if not ds.ops:
        return None
    latest = _latest_observations(source, ds, start, as_of)
    markers = source.query(f"SELECT account_id, first_snapshot_date, run_id, set_at"
                           f" FROM {source.ref(ds.ops, 'first_snapshot')}")
    proofs: dict[Any, list[tuple[Any, datetime]]] = defaultdict(list)
    for row in source.query(
        f"SELECT s.run_id, s.account_id, s.event_ts FROM {source.ref(ds.ops, 'stages', 's')}"
        f" INNER JOIN (SELECT DISTINCT run_id FROM {source.ref(ds.ops, 'first_snapshot')}) AS f"
        f" ON f.run_id = s.run_id WHERE s.stage = 'observe' AND s.status = 'SUCCESS'"
    ):
        if row["event_ts"] is not None:
            proofs[row["run_id"]].append((row["account_id"], _utc_moment(row["event_ts"])))
    first: dict[Any, date] = {}
    for marker in markers:
        day, set_at, account = marker["first_snapshot_date"], marker["set_at"], marker["account_id"]
        if day is None or set_at is None:
            continue
        set_at = _utc_moment(set_at)
        proven = any((stage_account is None or stage_account == account)
                     and set_at - timedelta(days=1) <= event_ts <= set_at + timedelta(days=2)
                     for stage_account, event_ts in proofs.get(marker["run_id"], []))
        reach = max(latest.get(account) or as_of, as_of)
        if proven and day <= reach:
            first[account] = min(day, first.get(account, day))
    return first


SETTINGS_TABLE = "entities_conversion_action"


def _shortest_settings_windows(source, ds, as_of: date, stored: Sequence[dict] = ()) -> dict[Any, int] | None:
    """The shortest click-through window of each account in the raw settings
    snapshots taken on or before as_of, any action and any status.

    Every window the pipeline gives a key is the longest window of some
    actions, or no window at all. An action's window is at least the shortest
    of its rows here, because up to that age every setting still covers the
    click; capped at the reporting window, a key's window is therefore never
    below this one. An account without a
    window here has none to give: its keys keep every configured age up to
    the reporting window. None when the raw dataset holds no settings table
    (a partial local copy): every window then counts as unknown, which
    expects the most rows. The ``stored`` settings rows (the marts dataset's,
    which may name a load raw no longer holds) count too.
    """
    if not source.has_table(ds.raw, SETTINGS_TABLE):
        return None
    out = {row["account_id"]: int(row["shortest"]) for row in source.query(
        f"SELECT account_id, MIN(click_through_lookback_window_days) AS shortest"
        f" FROM {source.ref(ds.raw, SETTINGS_TABLE)}"
        f" WHERE snapshot_date <= {_sql_date(as_of)} AND click_through_lookback_window_days IS NOT NULL"
        f" GROUP BY account_id")}
    for row in stored:
        window = row.get("click_through_lookback_window_days")
        if window is not None and row["snapshot_date"] <= as_of:
            out[row["account_id"]] = min(int(window), out.get(row["account_id"], int(window)))
    return out


_ACTION_ID = re.compile(r"/(\d+)$")


def _action_id(resource_name: Any) -> int | None:
    match = _ACTION_ID.search(resource_name or "")
    return int(match.group(1)) if match else None


def check_spending_keys(source, ds, start, end, as_of, ages, *, examples,
                        reporting_window_days: int = DEFAULT_REPORTING_WINDOW_DAYS,
                        raw: _Raw | None = None) -> CheckResult:
    """Every spending key has its cohort rows on both bases, at every due age.

    The spending keys and the ages come from the raw data and the config,
    never from the tables checked. An age is due for a key when the ladder
    holds it, it is no longer than the reporting window and the account's
    shortest settings window (``_shortest_settings_windows``), and its
    reading date has passed (Google lag grains from D1, assets from D0).

    A campaign or asset-group spending key needs a row on each basis whatever
    its ages: the pipeline publishes its configured rungs before they are
    due, and its final rung when its window is known.

    The asset grain's age 0 row of a click day whose next morning falls
    before the account's first snapshot is left out by the pipeline
    (int_observation_cells.sql), so it is not expected; such keys are counted.
    Without the ops dataset the first snapshot is unknown and every age 0 row
    is expected.
    """
    result = CheckResult(2, "spending_keys", "PASS")
    grains: dict[str, Any] = {}
    worst: list[tuple[Decimal, str]] = []
    first_snapshots = _first_snapshots(source, ds, start, as_of)
    stored = raw.stored.settings if raw is not None else ()
    shortest = _shortest_settings_windows(source, ds, as_of, stored)

    def due_ages(grain: Grain, account: Any) -> list[int]:
        window = None if shortest is None else shortest.get(account)
        bound = reporting_window_days if window is None else min(window, reporting_window_days)
        return [age for age in _ages_for(grain, ages) if age <= bound]

    for grain in GRAINS:
        keys = ", ".join(grain.keys)
        raw = _raw_rows(source, ds, grain, start, end)
        spending = {key: row["cost"] for key, row in raw.items() if row["cost"] and row["cost"] > 0}
        rows = source.query(
            f"SELECT DISTINCT click_date, {keys}, metric_basis, cohort_day"
            f" FROM {source.ref(ds.reporting, grain.cohort)}"
            f" WHERE conversion_action_id IS NULL AND metric_basis IN ('PRIMARY', 'ALL_CONVERSIONS')"
            f" AND click_date BETWEEN {_sql_date(start)} AND {_sql_date(end)}"
        )
        present: dict[tuple, set[int]] = defaultdict(set)
        for row in rows:
            key = (row["click_date"], *(row[k] for k in grain.keys))
            present[(key, row["metric_basis"])].add(int(row["cohort_day"]))
        grain_ages = _ages_for(grain, ages)
        before_first = set()
        if grain.counting == "arp_calendar" and first_snapshots:
            before_first = {key for key in spending if key[1] in first_snapshots
                            and key[0] + timedelta(days=1) < first_snapshots[key[1]]}
        summary: dict[str, Any] = {}
        for basis in BASES:
            per_age = {str(a): {"due_keys": 0, "missing_keys": 0, "missing_cost": Decimal(0)} for a in grain_ages}
            missing_any: dict[tuple, list[Any]] = {}
            without_rows = 0
            for key, cost in spending.items():
                rungs = present.get((key, basis), set())
                if not rungs and grain.counting == "google_lag":
                    without_rows += 1
                    missing_any[key] = ["no row"]
                for age in due_ages(grain, key[1]):
                    if not _is_due(grain, key[0], age, as_of):
                        continue
                    if age == 0 and key in before_first:
                        continue
                    bucket = per_age[str(age)]
                    bucket["due_keys"] += 1
                    if age not in rungs:
                        bucket["missing_keys"] += 1
                        bucket["missing_cost"] += cost
                        missing_any.setdefault(key, []).append(age)
            missing_cost = sum((spending[k] for k in missing_any), Decimal(0))
            summary[basis] = {"spending_keys": len(spending), "missing_keys": len(missing_any),
                              "keys_without_rows": without_rows, "missing_cost": missing_cost, "ages": per_age}
            for key, missed in missing_any.items():
                worst.append((spending[key], f"{grain.name} {basis} {_key_text(key, ('date', *grain.keys))}:"
                                             f" cost {_money(spending[key])}, missing ages {missed}"))
            if missing_any:
                result.status = "FAIL"
        summary["left_out_before_first_snapshot"] = len(before_first)
        grains[grain.name] = summary
        total_cost = sum(spending.values(), Decimal(0))
        line = (f"{grain.name}: {len(spending)} spending keys, cost {_money(total_cost)};"
                f" ages checked {grain_ages} up to the reporting window ({reporting_window_days} days)"
                f" and the account's shortest settings window")
        if grain.counting == "arp_calendar":
            if first_snapshots is None:
                line += "; no ops dataset: the first snapshot is unknown, every age 0 row is expected"
            else:
                line += f"; age 0 rows left out before the first snapshot {len(before_first)}"
        result.lines.append(line)
        for basis in BASES:
            entry = summary[basis]
            ages_text = ", ".join(
                f"D{age} {v['missing_keys']} of {v['due_keys']} (cost {_money(v['missing_cost'])})"
                for age, v in entry["ages"].items())
            result.lines.append(f"  {basis}: {entry['missing_keys']} keys missing at one due age or more"
                                f" ({entry['keys_without_rows']} without any row),"
                                f" cost {_money(entry['missing_cost'])}; {ages_text}")
    if shortest is None:
        result.lines.append(f"no {SETTINGS_TABLE} table in {ds.raw}: every window counts as unknown")
    for _, text in sorted(worst, key=lambda item: item[0], reverse=True)[:examples]:
        result.lines.append(f"  worst: {text}")
    result.data = {"as_of": as_of.isoformat(), "ages": list(ages), "reporting_window_days": reporting_window_days,
                   "settings_windows": shortest, "grains": grains}
    return result


def _cohort_costs(source, ds, grain: Grain, start, end) -> dict[tuple, dict]:
    keys = ", ".join(grain.keys)
    rows = source.query(
        f"SELECT click_date, {keys}, MIN(click_day_cost) AS min_cost, MAX(click_day_cost) AS max_cost,"
        f" COUNT(*) AS row_count FROM {source.ref(ds.reporting, grain.cohort)}"
        f" WHERE click_date BETWEEN {_sql_date(start)} AND {_sql_date(end)}"
        f" GROUP BY click_date, {keys}"
    )
    return {(row["click_date"], *(row[k] for k in grain.keys)): row for row in rows}


def check_cohort_cost(source, ds, start, end, *, atol, rtol, examples) -> CheckResult:
    result = CheckResult(3, "cohort_cost", "PASS")
    grains: dict[str, Any] = {}
    for grain in GRAINS:
        cohort = _cohort_costs(source, ds, grain, start, end)
        perf = _performance_rows(source, ds, grain, start, end)
        mismatched: list[tuple[float, tuple, Any, Any, Any]] = []
        without_performance = 0
        for key, row in cohort.items():
            table_cost = perf.get(key, {}).get("cost")
            if key not in perf:
                without_performance += 1
            if close(row["min_cost"], table_cost, atol, rtol) and close(row["max_cost"], table_cost, atol, rtol):
                continue
            worst_cost = row["max_cost"] if not close(row["max_cost"], table_cost, atol, rtol) else row["min_cost"]
            delta = (_num(worst_cost) or 0.0) - (_num(table_cost) or 0.0)
            mismatched.append((delta, key, row["min_cost"], row["max_cost"], table_cost))
        sum_diff = sum(item[0] for item in mismatched)
        grains[grain.name] = {"cohort_keys": len(cohort), "mismatched_keys": len(mismatched),
                              "without_performance_row": without_performance, "sum_diff": sum_diff}
        result.lines.append(f"{grain.name}: {len(cohort)} cohort keys, {len(mismatched)} with a cost"
                            f" different from performance ({without_performance} without a performance row),"
                            f" sum of differences {sum_diff:+.2f}")
        for delta, key, low, high, table_cost in sorted(mismatched, key=lambda m: abs(m[0]), reverse=True)[:examples]:
            result.lines.append(f"  {_key_text(key, ('date', *grain.keys))}: cohort {_plain(low)}..{_plain(high)},"
                                f" performance {_plain(table_cost)}")
        if mismatched:
            result.status = "FAIL"
    result.data = {"grains": grains}
    return result


def check_provenance(source, ds, *, examples) -> CheckResult:
    result = CheckResult(4, "provenance", "PASS")
    tables: dict[str, Any] = {}
    no_reason = "provenance = 'unavailable' AND (unavailable_reason IS NULL OR TRIM(unavailable_reason) = '')"
    # The pipeline writes a reason on an unavailable cell only: any other cell
    # holds NULL there, so an empty or blank text is a stray reason too.
    stray = "(provenance IS NULL OR provenance <> 'unavailable') AND unavailable_reason IS NOT NULL"
    # An unavailable cell has no number: the pipeline writes NULL count and value.
    with_number = ("provenance = 'unavailable' AND (cohorted_conversions IS NOT NULL"
                   " OR cohorted_value IS NOT NULL)")
    for grain in GRAINS:
        ref = source.ref(ds.reporting, grain.cohort)
        # A lag cell is measured or unavailable; an asset cell can also be
        # carried. Any other label is no provenance the pipeline writes.
        known = ", ".join(f"'{p}'" for p in GRAIN_PROVENANCE[grain.counting])
        unknown = f"provenance IS NOT NULL AND provenance NOT IN ({known})"
        row = source.query(
            f"SELECT COUNT(*) AS row_count,"
            f" SUM(CASE WHEN {no_reason} THEN 1 ELSE 0 END) AS unavailable_without_reason,"
            f" SUM(CASE WHEN {stray} THEN 1 ELSE 0 END) AS reason_without_unavailable,"
            f" SUM(CASE WHEN {with_number} THEN 1 ELSE 0 END) AS unavailable_with_number,"
            f" SUM(CASE WHEN provenance IS NULL THEN 1 ELSE 0 END) AS null_provenance,"
            f" SUM(CASE WHEN {unknown} THEN 1 ELSE 0 END) AS unknown_provenance,"
            f" SUM(CASE WHEN click_day_cost IS NULL THEN 1 ELSE 0 END) AS null_cost FROM {ref}"
        )[0]
        entry = {k: int(row[k] or 0) for k in ("row_count", "unavailable_without_reason",
                                                  "reason_without_unavailable", "unavailable_with_number",
                                                  "null_provenance", "unknown_provenance", "null_cost")}
        tables[grain.cohort] = entry
        if any(entry[k] for k in entry if k != "row_count"):
            keys = ", ".join(grain.keys)
            for bad in source.query(
                f"SELECT click_date, {keys}, metric_basis, cohort_day, provenance, unavailable_reason,"
                f" cohorted_conversions, cohorted_value, click_day_cost FROM {ref} WHERE ({no_reason})"
                f" OR ({stray}) OR ({with_number}) OR provenance IS NULL OR ({unknown}) OR click_day_cost IS NULL"
                f" ORDER BY click_date, {keys}, metric_basis, cohort_day LIMIT {int(examples)}"
            ):
                entry.setdefault("examples", []).append(bad)
    for table, condition in (
        ("performance_campaign", "metric_basis = 'NETWORK' AND network_cost IS NULL"),
        ("performance_asset_group", "metric_basis = 'NETWORK' AND network_cost IS NULL"),
        ("performance_asset", "metric_basis = 'NETWORK' AND network_cost IS NULL"),
        ("asset_performance", "metric_basis = 'NETWORK' AND network_cost IS NULL"),
        ("campaign_truth", "cost IS NULL"),
    ):
        row = source.query(
            f"SELECT COUNT(*) AS row_count, SUM(CASE WHEN {condition} THEN 1 ELSE 0 END) AS null_cost"
            f" FROM {source.ref(ds.reporting, table)}"
        )[0]
        tables[table] = {"row_count": int(row["row_count"] or 0), "null_cost": int(row["null_cost"] or 0)}
    for table, entry in tables.items():
        counts = {k: v for k, v in entry.items() if k not in ("row_count", "examples")}
        bad = {k: v for k, v in counts.items() if v}
        result.lines.append(f"{table}: {entry['row_count']} rows; "
                            + (", ".join(f"{k.replace('_', ' ')} {v}" for k, v in bad.items()) or "clean"))
        for example in entry.get("examples", []):
            result.lines.append(f"  {json.dumps(_plain(example), sort_keys=True)}")
        if bad:
            result.status = "FAIL"
    result.data = {"tables": tables}
    return result


# The last day each lag bucket covers, as int_lag_prefix.sql maps it; any other
# bucket has an unknown lag and never enters a prefix.
LAG_BUCKET_DAYS = {
    "LESS_THAN_ONE_DAY": 1, "ONE_TO_TWO_DAYS": 2, "TWO_TO_THREE_DAYS": 3, "THREE_TO_FOUR_DAYS": 4,
    "FOUR_TO_FIVE_DAYS": 5, "FIVE_TO_SIX_DAYS": 6, "SIX_TO_SEVEN_DAYS": 7, "SEVEN_TO_EIGHT_DAYS": 8,
    "EIGHT_TO_NINE_DAYS": 9, "NINE_TO_TEN_DAYS": 10, "TEN_TO_ELEVEN_DAYS": 11,
    "ELEVEN_TO_TWELVE_DAYS": 12, "TWELVE_TO_THIRTEEN_DAYS": 13, "THIRTEEN_TO_FOURTEEN_DAYS": 14,
    "FOURTEEN_TO_TWENTY_ONE_DAYS": 21, "TWENTY_ONE_TO_THIRTY_DAYS": 30,
    "THIRTY_TO_FORTY_FIVE_DAYS": 45, "FORTY_FIVE_TO_SIXTY_DAYS": 60, "SIXTY_TO_NINETY_DAYS": 90,
}
BUCKET_BOUNDARIES = frozenset(LAG_BUCKET_DAYS.values())
# The day each lag bucket starts on: the end of the bucket before it.
LAG_BUCKET_START = {bucket: max((d for d in BUCKET_BOUNDARIES if d < upper), default=0)
                    for bucket, upper in LAG_BUCKET_DAYS.items()}
AGGREGATE_BASES = frozenset(BASES)
LAG_TABLES = {"campaign": "lag_campaign", "asset_group": "lag_asset_group"}
# The raw total of each named action, which a final rung off a bucket boundary reads.
CONV_TABLES = {"campaign": "conv_campaign", "asset_group": "conv_asset_group"}
# Basis -> (count column, value column) of the raw lag, volume and conversion rows.
BASIS_COLUMNS = {"PRIMARY": ("conversions", "conversions_value"),
                 "ALL_CONVERSIONS": ("all_conversions", "all_conversions_value"),
                 "CONVERSION_ACTION": ("conversions", "conversions_value")}
LAG_BASES = tuple(BASIS_COLUMNS)
VALUE_PROVENANCE = ("measured", "carried")
# The provenance labels each counting writes (int_lag_prefix.sql,
# int_observation_cells.sql); any other label is a difference.
GRAIN_PROVENANCE = {"google_lag": ("measured", "unavailable"),
                    "arp_calendar": ("measured", "carried", "unavailable")}
NO_TOTAL_ROW = "no total row for the conversion window"
NO_LAG_ROW = "no lag row for reported conversions"
LAG_ROW_WITHOUT_NUMBER = "lag row without a number"
OBSERVATION_WITHOUT_NUMBER = "observation without a number"
REPORTING_CAP = "reporting window is not a lag bucket boundary"
# The unavailable reasons each family of cells can carry. A refutable reason
# stands only where the raw data of the cell allows it. Every lag reason is
# refutable: the raw rows, the window columns and the reporting window decide
# each of them. The asset reasons below the first two rest on the first
# snapshot, the account's latest successful reading and the seed, which the
# run ledger decides: with the ops dataset every asset reason is derived as
# int_observation_cells.sql derives it, and without it only these two are
# checked and the others are skipped.
NO_OBSERVATION_YET = "no observation yet"
ASSET_CAP = "capped by reporting window"
FIRST_SNAPSHOT_UNKNOWN = "first snapshot unknown"
BEFORE_FIRST_SNAPSHOT = "before first snapshot"
SEED_ONLY = "seed only"
GAP_EXCEEDED = "gap exceeded"
LAG_REFUTABLE = frozenset({NO_LAG_ROW, LAG_ROW_WITHOUT_NUMBER, NO_TOTAL_ROW, REPORTING_CAP})
ASSET_REFUTABLE = frozenset({OBSERVATION_WITHOUT_NUMBER, NO_OBSERVATION_YET})
ASSET_UNREFUTABLE = frozenset({ASSET_CAP, FIRST_SNAPSHOT_UNKNOWN, BEFORE_FIRST_SNAPSHOT, SEED_ONLY, GAP_EXCEEDED})
ASSET_REASONS = ASSET_REFUTABLE | ASSET_UNREFUTABLE


@dataclass(frozen=True)
class Outcome:
    """What the pipeline can publish for a cell, read from the raw rows.

    ``numbers`` are the counts and values a measured cell may hold: one, or
    one per way of counting the actions whose PRIMARY membership the checker
    cannot tell; empty when the raw data holds no number the cell could
    publish. ``reasons`` are the unavailable reasons the pipeline can give it
    instead; both can be set where the checker cannot tell which applies.
    ``unknowns`` are the unknown-lag sums (count, value) the cell may hold,
    each ``(None, None)`` where the pipeline publishes them as NULL.
    """

    numbers: tuple[tuple[Any, Any], ...]
    reasons: frozenset[str] = frozenset()
    unknowns: tuple[tuple[Any, Any], ...] = ()

    @property
    def number(self) -> tuple[Any, Any] | None:
        """The first number the cell may hold."""
        return self.numbers[0] if self.numbers else None


def _unknown_text(pair: tuple[Any, Any]) -> str:
    return "NULL" if pair == (None, None) else f"conversions {_plain(pair[0])}, value {_plain(pair[1])}"


def _has_number(row: dict | None, count_column: str, value_column: str) -> bool:
    return row is not None and row[count_column] is not None and row[value_column] is not None


def _sql_sum(a: Any, b: Any) -> Any:
    """SUM as SQL adds: a NULL is skipped, and a sum of NULLs alone is NULL."""
    if a is None:
        return b
    return a if b is None else a + b


# The missing-lag-row rule, in one place. On PRIMARY and ALL_CONVERSIONS a key
# whose lag rows on the basis each hold a count and a value and sum to count 0
# and value 0, while its latest volume row reports a count or a value other
# than 0 or holds no number there, has no lag row for its conversions: every
# age is unavailable with NO_LAG_ROW. This holds whatever the key's cost. A
# key with lag rows and no volume row keeps its sums. A key without any lag
# row on the basis has rows only when its cost is above zero, and then has no
# lag row for its conversions under the same volume test.
def _lag_row_missing(has_rows: bool, carries_nothing: bool, spending: bool, reports_figure: bool) -> bool:
    """Whether an aggregate key has no lag row for its reported conversions."""
    if not reports_figure:
        return False
    if not has_rows:
        return spending
    return carries_nothing


def _lag_outcome(cell: dict, buckets: list[dict], windows: dict, totals: dict | None,
                 members: set[tuple], reporting_window_days: int,
                 membership: Any = None) -> Outcome:
    """What int_lag_prefix.sql gives a campaign or asset-group cell.

    A window rung on the reporting window's day whose window is no bucket
    boundary is unavailable, reason the reporting window's cap, whatever the
    raw rows hold: this covers an action window capped to the reporting
    window and an action window equal to it alike.

    The key's rows on the cell's basis: a named action reads its own lag rows,
    ALL_CONVERSIONS every action's, PRIMARY every action that is PRIMARY
    evidence (a nonzero count or value of the action that click day and
    account, in a lag row or a conversion total row; an asset-group row only
    where the campaign tables hold no row of the action for its click date,
    campaign and network) or whose inclusion flag on its chosen settings
    snapshot is true. ``membership(click_date, account, action)`` gives that
    verdict from the settings snapshots (True, False, or None where the
    settings table holds no inclusion flag).
    Without it, or where it gives None, an action without evidence may or
    may not count, and every outcome of either case is accepted. Its campaign
    figures are zero, so they never change a sum; its asset-group figures
    need not be, where its campaign rows decide, so the sum with and the sum
    without each such action are both accepted.

    On PRIMARY and ALL_CONVERSIONS the missing-lag-row rule decides
    (``_lag_row_missing``): a spending key without rows on the basis, and a
    key of any cost whose rows each hold a count and a value and sum to count
    0 and value 0, has no lag row for its conversions when its volume row
    reports any count or value other than 0 (a NULL included); a volume row
    reporting count 0 and value 0 makes its cells a reported zero. A row
    without a number among the key's rows keeps the sums: the bucketed ages
    before it hold them, and the ages whose range holds it have no number.
    A key whose rows sum to less than the total keeps its sums too.

    The unknown-lag sums are the sums of the key's rows on the basis whose
    lag bucket is unknown, 0 and 0 without such a row, and NULL where one of
    them lacks a count or a value or where the key has no lag row for its
    conversions.

    A window rung on a window that is no bucket boundary (and not capped by
    the reporting window) reads the raw total of the key: the volume row for
    PRIMARY and ALL_CONVERSIONS, the action's own conversion row for a named
    action. Without that row, or with a NULL in its count or value, it has
    no number. Every other cell sums the lag buckets that count at the cohort
    age; a lag row in that range with a NULL count or value leaves the cell
    without a number. Lag rows of an unknown lag never enter a sum.

    A window rung on a bucket boundary that is not capped by the reporting
    window is the key's final rung: every lag row of the key and basis with a
    known lag bucket counts on it, whatever the bucket, so with the
    unknown-lag sums it holds the click-day total, as a final rung off a
    boundary does by reading it. Google can report a conversion in a bucket
    at or beyond the window the settings give (an engaged-view conversion
    under its own window, an uploaded click kept under the setting of its
    click, a setting changed and changed back between two loads). Every
    other rung, a rung capped by the reporting window included, counts by
    the rule below.

    A named action's bucket counts once it has closed by the age and by the
    action's own window. On PRIMARY and ALL_CONVERSIONS a bucket counts once
    it has closed by the age, and also once the action's own window has ended
    by the age when the bucket starts inside that window: the last bucket of
    a closed shorter action, which ends after its window, is not lost. An
    unknown action window adds nothing beyond the age.
    """
    window = cell["window_days"]
    age = int(cell["cohort_day"])
    # int_lag_prefix.sql: reporting_cap_unavailable, ahead of every other reason.
    capped = (cell["is_window_rung"] and age == reporting_window_days and window is not None
              and window not in BUCKET_BOUNDARIES)
    basis = cell["metric_basis"]
    count_column, value_column = BASIS_COLUMNS[basis]
    aggregate = basis in AGGREGATE_BASES
    action = None if aggregate else cell["conversion_action_resource_name"]
    rows = [row for row in buckets if action is None or row["conversion_action"] == action]
    if basis == "PRIMARY":
        def verdict(action_name: str) -> bool | None:
            if (cell["click_date"], cell["account_id"], action_name) in members:
                return True
            return None if membership is None else membership(cell["click_date"], cell["account_id"], action_name)

        verdicts = {name: verdict(name) for name in {row["conversion_action"] for row in rows}}
        known = [row for row in rows if verdicts[row["conversion_action"]] is True]
        unsure = [row for row in rows if verdicts[row["conversion_action"]] is None]
    else:
        known, unsure = rows, []
    # The key's final window rung: it holds every lag row of a known bucket.
    final = (cell["is_window_rung"] and cell["window_provenance"] != "capped by reporting window"
             and window is not None)
    reads_total = final and window not in BUCKET_BOUNDARIES
    spending = totals is not None and bool(totals.get("cost")) and totals["cost"] > 0
    reports_figure = totals is not None and not (totals[count_column] == 0 and totals[value_column] == 0)

    def in_range(row: dict) -> bool:
        bucket = row["conversion_lag_bucket"]
        upper = LAG_BUCKET_DAYS.get(bucket)
        if upper is None:
            return False
        if final:
            return True
        action_window = windows.get((cell["click_date"], cell["account_id"], row["conversion_action"]))
        if not aggregate:
            return upper <= min(age, age if action_window is None else action_window)
        return upper <= age or (action_window is not None and action_window <= age
                                and LAG_BUCKET_START[bucket] < action_window)

    def summary(group: list[dict]) -> tuple:
        """The sums inside the age, whether a row inside it lacks a number, the
        sums over every row (as SQL adds them), whether there are rows,
        whether every row holds a count and a value, the unknown-lag sums and
        whether an unknown-lag row lacks a number."""
        inside = [row for row in group if in_range(row)]
        count = sum(row[count_column] for row in inside if row[count_column] is not None)
        value = sum(row[value_column] for row in inside if row[value_column] is not None)
        without_number = any(not _has_number(row, count_column, value_column) for row in inside)
        total_count = total_value = None
        for row in group:
            total_count = _sql_sum(total_count, row[count_column])
            total_value = _sql_sum(total_value, row[value_column])
        every_number = all(_has_number(row, count_column, value_column) for row in group)
        unknown = [row for row in group if row["conversion_lag_bucket"] not in LAG_BUCKET_DAYS]
        unknown_count = float(sum(float(row[count_column]) for row in unknown if row[count_column] is not None))
        unknown_value = float(sum(float(row[value_column]) for row in unknown if row[value_column] is not None))
        unknown_without_number = any(not _has_number(row, count_column, value_column) for row in unknown)
        return (float(count), float(value), without_number, total_count, total_value, bool(group), every_number,
                unknown_count, unknown_value, unknown_without_number)

    def combined(a: tuple, b: tuple) -> tuple:
        return (a[0] + b[0], a[1] + b[1], a[2] or b[2], _sql_sum(a[3], b[3]), _sql_sum(a[4], b[4]),
                a[5] or b[5], a[6] and b[6], a[7] + b[7], a[8] + b[8], a[9] or b[9])

    # Each way of counting the actions of unknown membership, kept without
    # duplicates: an action that adds nothing would otherwise double the list
    # each time. Insertion order keeps the known members' own sum first.
    options = {summary(known): None}
    for unsure_action in sorted({row["conversion_action"] for row in unsure}):
        group = summary([row for row in unsure if row["conversion_action"] == unsure_action])
        for option in list(options):
            options[combined(option, group)] = None

    numbers: list[tuple[Any, Any]] = []
    reasons: set[str] = set()
    unknowns: list[tuple[Any, Any]] = []
    for (count, value, without_number, total_count, total_value, has_rows, every_number,
         unknown_count, unknown_value, unknown_without_number) in options:
        carries_nothing = every_number and total_count == 0 and total_value == 0
        lag_row_missing = aggregate and _lag_row_missing(has_rows, carries_nothing, spending, reports_figure)
        unknown = (None, None) if lag_row_missing or unknown_without_number else (unknown_count, unknown_value)
        if unknown not in unknowns:
            unknowns.append(unknown)
        if capped:
            reasons.add(REPORTING_CAP)
            continue
        if lag_row_missing:
            reasons.add(NO_LAG_ROW)
            continue
        if reads_total:
            if _has_number(totals, count_column, value_column):
                number = (totals[count_column], totals[value_column])
            else:
                reasons.add(NO_TOTAL_ROW)
                continue
        elif without_number:
            reasons.add(LAG_ROW_WITHOUT_NUMBER)
            continue
        else:
            number = (count, value)
        if number not in numbers:
            numbers.append(number)
    return Outcome(tuple(numbers), frozenset(reasons), tuple(unknowns))


def _raw_lag_inputs(source, ds, start: date, end: date) -> tuple[dict[str, dict[tuple, list[dict]]],
                                                                 dict[str, dict[tuple, dict]]]:
    """The latest raw lag rows of each campaign and asset-group key, and the
    latest raw conversion total of each key and action (latest loaded_at wins)."""
    dates = f"BETWEEN {_sql_date(start)} AND {_sql_date(end)}"
    raw_lag: dict[str, dict[tuple, list[dict]]] = {}
    raw_actions: dict[str, dict[tuple, dict]] = {}
    for grain in GRAINS[:2]:
        keys = ", ".join(grain.keys)
        buckets: dict[tuple, list[dict]] = defaultdict(list)
        for row in source.query(
            f"SELECT date, {keys}, conversion_action, conversion_lag_bucket, conversions, conversions_value,"
            f" all_conversions, all_conversions_value"
            f" FROM {source.ref(ds.raw, LAG_TABLES[grain.name])}"
            f" WHERE date {dates} QUALIFY ROW_NUMBER() OVER (PARTITION BY date, {keys}, conversion_action,"
            f" conversion_lag_bucket ORDER BY loaded_at DESC, run_id DESC) = 1"
        ):
            buckets[(row["date"], *(row[k] for k in grain.keys))].append(row)
        raw_lag[grain.name] = buckets
        raw_actions[grain.name] = {
            (row["date"], *(row[k] for k in grain.keys), row["conversion_action"]): row
            for row in source.query(
                f"SELECT date, {keys}, conversion_action, conversions, conversions_value"
                f" FROM {source.ref(ds.raw, CONV_TABLES[grain.name])}"
                f" WHERE date {dates} QUALIFY ROW_NUMBER() OVER (PARTITION BY date, {keys}, conversion_action"
                f" ORDER BY loaded_at DESC, run_id DESC) = 1")}
    return raw_lag, raw_actions


def _action_rows(raw_lag: dict[str, dict[tuple, list[dict]]], raw_actions: dict[str, dict[tuple, dict]],
                 grain_name: str) -> list[dict]:
    rows = [row for buckets in raw_lag[grain_name].values() for row in buckets]
    return rows + list(raw_actions[grain_name].values())


def _primary_members(raw_lag: dict[str, dict[tuple, list[dict]]],
                     raw_actions: dict[str, dict[tuple, dict]]) -> set[tuple]:
    """(click date, account, action) of every action that is PRIMARY evidence.

    As int_lag_prefix.sql and int_lookback_windows.sql read it: an action
    with a nonzero count or value that click day and account, in a lag row or
    a conversion total row. An asset-group row is evidence only where the
    campaign tables hold no row of the action for its click date, account,
    campaign and network; where they hold one, the campaign rows decide,
    whatever they count.
    """
    def campaign_key(row: dict) -> tuple:
        return (row["date"], row["account_id"], row["campaign_id"], row["ad_network_type"], row["conversion_action"])

    evidence = _action_rows(raw_lag, raw_actions, "campaign")
    decided = {campaign_key(row) for row in evidence}
    evidence += [row for row in _action_rows(raw_lag, raw_actions, "asset_group") if campaign_key(row) not in decided]
    return {(row["date"], row["account_id"], row["conversion_action"]) for row in evidence
            if (row["conversions"] or 0) != 0 or (row["conversions_value"] or 0) != 0}


def _observation_runs(source, ds, start: date, as_of: date) -> str:
    """The winning observe run per account and observed date, as int_observation_cells.sql picks it."""
    observations = source.ref(ds.raw, "raw_observations", "o")
    success = ""
    if ds.ops:
        success = (f" INNER JOIN (SELECT DISTINCT run_id, account_id FROM {source.ref(ds.ops, 'stages')}"
                   f" WHERE stage = 'observe' AND status = 'SUCCESS') AS s ON s.run_id = o.run_id"
                   f" AND (s.account_id IS NULL OR s.account_id = o.account_id)")
    return (f"SELECT o.account_id, o.observed_date, MAX(o.run_id) AS run_id FROM {observations}{success}"
            f" WHERE o.observed_date BETWEEN {_sql_date(start)} AND {_sql_date(as_of + timedelta(days=1))}"
            f" AND o.click_date BETWEEN {_sql_date(start)} AND {_sql_date(as_of)}"
            f" GROUP BY o.account_id, o.observed_date")


# ------------------------------------------- windows and rows from the raw data

CUSTOMER_TABLE = "entities_customer"
CAMPAIGN_ENTITY_TABLE = "entities_campaign"
# The entity tables the pipeline stores in the marts dataset, one run day at a
# time: the complete snapshot days and the settings rows of each.
COMPLETE_DAYS_TABLE = "int_complete_snapshot_days"
STORED_SETTINGS_TABLE = "int_entities_conversion_action"
STORED_TABLES = (COMPLETE_DAYS_TABLE, STORED_SETTINGS_TABLE)
# The columns of a settings row the windows and PRIMARY membership read.
SETTINGS_FIELDS = ("conversion_action_name", "status", "click_through_lookback_window_days",
                   "include_in_conversions_metric", "primary_for_goal")
CONVERTING = "converting actions"
FROM_SETTINGS = "settings snapshot"
CAPPED = "capped by reporting window"
UNAVAILABLE_WINDOW = "unavailable"


@dataclass(frozen=True)
class WindowRow:
    """A row of int_lookback_windows: the raw window (not capped), its
    provenance, the chosen snapshot's inclusion flag (actions only) and
    where the window came from."""

    days: int | None
    provenance: str
    include: bool | None = None
    source: str = CONVERTING


def _desc(value: Any) -> tuple:
    """A sort key for DESC NULLS LAST with reverse=True."""
    return (value is not None, value if value is not None else 0)


def _load_key(row: dict) -> tuple:
    """The ORDER BY loaded_at DESC, run_id DESC of raw_latest: the newest load is the greatest key."""
    loaded = row.get("loaded_at")
    return (_desc(_utc_moment(loaded) if loaded is not None else None), _desc(row.get("run_id")))


def _entity_order(rows: list[dict]) -> list[dict]:
    """Settings rows in the order int_lookback_windows reads them per
    snapshot date, account and action: source_run_id DESC NULLS LAST,
    inferred_removed, status, window DESC NULLS LAST, name."""
    rows = sorted(rows, key=lambda r: r.get("conversion_action_name") or "")
    rows.sort(key=lambda r: _desc(r.get("click_through_lookback_window_days")), reverse=True)
    rows.sort(key=lambda r: r.get("status") or "")
    rows.sort(key=lambda r: bool(r.get("inferred_removed")))
    rows.sort(key=lambda r: _desc(r.get("source_run_id")), reverse=True)
    return rows


def _complete_by_rule(customers: list[dict], campaigns: list[dict]) -> bool:
    """Whether int_complete_snapshot_days keeps a day from these raw rows of
    one account and day: one of the latest campaign rows (one per campaign)
    comes from the load of the latest customer row."""
    if not customers:
        return False
    latest = max(customers, key=_load_key)
    newest: dict[Any, dict] = {}
    for row in sorted(campaigns, key=_load_key, reverse=True):
        newest.setdefault(row["campaign_id"], row)
    return any(row["run_id"] == latest["run_id"] for row in newest.values())


def _by_day(rows: Iterable[dict]) -> dict[tuple, list[dict]]:
    grouped: dict[tuple, list[dict]] = defaultdict(list)
    for row in rows:
        grouped[(row["account_id"], row["snapshot_date"])].append(row)
    return grouped


@dataclass
class _RawEntities:
    """The raw customer and campaign loads up to as_of, every load kept, per
    account and snapshot day; None without those raw tables."""

    customers: dict[tuple, list[dict]] | None
    campaigns: dict[tuple, list[dict]] | None

    @classmethod
    def read(cls, source: Any, ds: Datasets, as_of: date) -> _RawEntities:
        customers = campaigns = None
        if source.has_table(ds.raw, CUSTOMER_TABLE) and source.has_table(ds.raw, CAMPAIGN_ENTITY_TABLE):
            customers = _by_day(source.query(
                f"SELECT DISTINCT account_id, snapshot_date, run_id, loaded_at"
                f" FROM {source.ref(ds.raw, CUSTOMER_TABLE)} WHERE snapshot_date <= {_sql_date(as_of)}"))
            campaigns = _by_day(source.query(
                f"SELECT DISTINCT account_id, snapshot_date, campaign_id, run_id, loaded_at"
                f" FROM {source.ref(ds.raw, CAMPAIGN_ENTITY_TABLE)} WHERE snapshot_date <= {_sql_date(as_of)}"))
        return cls(customers, campaigns)


class _Stored:
    """The pipeline's stored snapshot days, read from the marts dataset as
    they are: the complete days of int_complete_snapshot_days up to as_of,
    and the int_entities_conversion_action rows up to as_of (its removal rows
    included). ``available`` is False without a marts dataset or without
    int_complete_snapshot_days in it."""

    def __init__(self, source: Any, ds: Datasets, as_of: date) -> None:
        self.dataset = ds.marts
        self.available = bool(ds.marts) and source.has_table(ds.marts, COMPLETE_DAYS_TABLE)
        self.days = 0
        self.settings: list[dict] = []
        if not self.available:
            return
        missing = [table for table in STORED_TABLES if not source.has_table(ds.marts, table)]
        if missing:
            raise UsageError(f"{ds.marts} holds {COMPLETE_DAYS_TABLE} but not {', '.join(missing)}")
        self.days = len({(row["account_id"], row["snapshot_date"]) for row in source.query(
            f"SELECT DISTINCT account_id, snapshot_date FROM {source.ref(ds.marts, COMPLETE_DAYS_TABLE)}"
            f" WHERE snapshot_date <= {_sql_date(as_of)}")})
        self.settings = source.query(f"SELECT * FROM {source.ref(ds.marts, STORED_SETTINGS_TABLE)}"
                                     f" WHERE snapshot_date <= {_sql_date(as_of)}")
        for row in self.settings:
            for name in (*SETTINGS_FIELDS, "inferred_removed", "source_run_id"):
                row.setdefault(name, None)


class _Settings:
    """The settings rows int_lookback_windows reads (int_entities_conversion_action
    up to as_of, its removal rows included) and the reads it makes of them.

    One row per snapshot date, account and action counts: the first in the
    order of its entity_actions (``_entity_order``). A removal row, and a row
    neither ENABLED nor with a window, names a snapshot date only.
    """

    def __init__(self, rows: list[dict], *, flag_known: bool) -> None:
        self.flag_known = flag_known
        self.entity_actions: dict[tuple, list[tuple[date, dict]]] = defaultdict(list)
        self.on_day: dict[tuple, list[dict]] = defaultdict(list)
        self.snapshot_dates: dict[Any, list[date]] = defaultdict(list)
        latest: dict[tuple, dict] = {}
        for row in _entity_order(rows):
            latest.setdefault((row["snapshot_date"], row["account_id"], row["conversion_action_id"]), row)
        for row in latest.values():
            self.snapshot_dates[row["account_id"]].append(row["snapshot_date"])
            if not row["inferred_removed"] and (row["click_through_lookback_window_days"] is not None
                                                or row["status"] == "ENABLED"):
                self.entity_actions[(row["account_id"], row["conversion_action_id"])].append(
                    (row["snapshot_date"], row))
                self.on_day[(row["account_id"], row["snapshot_date"])].append(row)
        for dates in self.snapshot_dates.values():
            dates[:] = sorted(set(dates))
        for entries in self.entity_actions.values():
            entries.sort(key=lambda entry: entry[0])

    @staticmethod
    def read(source: Any, ds: Datasets, as_of: date) -> tuple[list[dict], bool, bool, list[str]] | None:
        """Every raw settings row up to as_of, latest load first (raw_latest:
        loaded_at, then run id), whether the table is a copy of the entity
        table, whether it carries the inclusion flag, and notes. None without
        the table."""
        if not source.has_table(ds.raw, SETTINGS_TABLE):
            return None
        rows = source.query(f"SELECT * FROM {source.ref(ds.raw, SETTINGS_TABLE)}"
                            f" WHERE snapshot_date <= {_sql_date(as_of)}")
        entity_copy = bool(rows) and "inferred_removed" in rows[0]
        flag_known = not rows or "include_in_conversions_metric" in rows[0]
        for name in (*SETTINGS_FIELDS, "inferred_removed"):
            for row in rows:
                row.setdefault(name, None)
        rows = _entity_order([{**row, "source_run_id": row.get("source_run_id") or row.get("run_id")}
                              for row in rows])
        rows.sort(key=lambda r: _desc(_utc_moment(r["loaded_at"]) if r.get("loaded_at") else None), reverse=True)
        notes = [f"{SETTINGS_TABLE} is a copy of the entity table: read as it is"] if entity_copy else []
        return rows, entity_copy, flag_known, notes

    @staticmethod
    def removals(rows: list[dict], complete: dict[Any, set[date]]) -> list[dict]:
        """A removal row on each complete day that misses an action the
        previous complete day listed, as the entity build writes it."""
        listed: dict[tuple, set[date]] = defaultdict(set)
        for row in rows:
            listed[(row["account_id"], row["conversion_action_id"])].add(row["snapshot_date"])
        out = []
        for (account, action), seen in listed.items():
            days = sorted(complete.get(account, ()))
            for before, day in zip(days, days[1:]):
                if before in seen and day not in seen:
                    out.append({"snapshot_date": day, "account_id": account, "conversion_action_id": action,
                                "conversion_action_name": None, "status": "REMOVED",
                                "click_through_lookback_window_days": None, "include_in_conversions_metric": None,
                                "primary_for_goal": None, "inferred_removed": True, "source_run_id": None})
        return out

    @staticmethod
    def _pick(dates: list[date], day: date) -> date | None:
        """The latest date on or before the day, else the first one."""
        if not dates:
            return None
        index = bisect_right(dates, day)
        return dates[index - 1] if index else dates[0]

    def chosen(self, account: Any, action_id: int | None, day: date) -> tuple[date, dict] | None:
        entries = self.entity_actions.get((account, action_id)) or []
        picked = self._pick([entry[0] for entry in entries], day)
        return None if picked is None else next(entry for entry in entries if entry[0] == picked)

    def day_snapshot(self, account: Any, day: date) -> date | None:
        return self._pick(self.snapshot_dates.get(account, []), day)

    def window(self, account: Any, action_id: int | None, day: date) -> int | None:
        """The window of an action for a click day: the smallest whole number of
        days W such that no conversion Google may have counted for the click
        day can have a lag of W days or more. None where the click date's row
        (``chosen``) has no window.

        Google counts a conversion when its lag is below the window of the
        setting in force at the moment of the conversion. Only the action's
        rows with a window count; a row without one leaves the row before it
        in force. A row of snapshot day d shows the setting at the load of
        day d, some instant of UTC day d, which is the account's day d - 1, d
        or d + 1. Its setting may have come into force just after the load of
        the row before it (day p), so on the account's day p - 1 at the
        earliest, and may have stayed in force until just before the load of
        the row after it (day n), so on the account's day n + 1 at the latest.
        The first row is in force on every day before it, the last one on
        every day after it (the rows end at as_of).

        A conversion on the account's day click + j has a lag above j - 1 and
        below j + 1 days. A row of window w in force on the days click + j for
        j from j_first to j_last therefore lets Google count conversions on
        those of the days with j at most w (a later one has a lag of at least
        w), and their lags stay below min(j + 1, w). So each row whose days
        reach the click day (j_last >= 0) and start by day w (j_first <= w)
        allows lags below min(j_last + 1, w), with j_last unbounded for the
        last row, and W is the largest of these, at most 90. Where the setting
        never changed this is its window."""
        picked = self.chosen(account, action_id, day)
        if picked is None or picked[1]["click_through_lookback_window_days"] is None:
            return None
        rows = [(snapshot, int(row["click_through_lookback_window_days"]))
                for snapshot, row in self.entity_actions[(account, action_id)]
                if row["click_through_lookback_window_days"] is not None]
        longest = 0
        for index, (_, days) in enumerate(rows):
            # The ages of the account days the row's setting may be in force on.
            j_first = None if index == 0 else (rows[index - 1][0] - day).days - 1
            j_last = None if index == len(rows) - 1 else (rows[index + 1][0] - day).days + 1
            if (j_last is not None and j_last < 0) or (j_first is not None and j_first > days):
                continue
            longest = max(longest, days if j_last is None else min(j_last + 1, days))
        return min(90, longest)


@dataclass
class _Reading:
    """The one reading of the settings snapshot days the derivation rests
    on: the settings rows int_lookback_windows reads, and the output lines
    that say where they came from."""

    settings: _Settings
    lines: list[str] = field(default_factory=list)


class _Windows:
    """int_lookback_windows from the raw rows: each action's window on a click
    day, and each account day's PRIMARY and ALL_CONVERSIONS window."""

    def __init__(self, settings: _Settings, day_actions: dict[tuple, set[str]], volume_days: set[tuple],
                 members: set[tuple], seen_primary: dict[Any, frozenset]) -> None:
        self.settings = settings
        self.members = members
        self.volume_days = volume_days
        self.day_actions = day_actions
        # The actions with PRIMARY evidence anywhere in the run's window
        # (seen_primary_actions), per account, as action ids.
        self.seen_primary = seen_primary
        self._actions: dict[tuple, WindowRow] = {}
        self._aggregates: dict[tuple, WindowRow | None] = {}

    def action(self, day: date, account: Any, resource: str) -> WindowRow:
        key = (day, account, resource)
        if key not in self._actions:
            picked = self.settings.chosen(account, _action_id(resource), day)
            if picked is None:
                row = WindowRow(None, UNAVAILABLE_WINDOW)
            else:
                snapshot, entity = picked
                days = entity["click_through_lookback_window_days"]
                provenance = (UNAVAILABLE_WINDOW if days is None
                              else "observed" if snapshot <= day else "assumed-current")
                row = WindowRow(self.settings.window(account, _action_id(resource), day), provenance,
                                entity["include_in_conversions_metric"])
            self._actions[key] = row
        return self._actions[key]

    def contributes(self, day: date, account: Any, resource: str) -> bool:
        """int_lookback_windows.contributes_to_primary of the action that day."""
        return bool(self.action(day, account, resource).include) or (day, account, resource) in self.members

    @staticmethod
    def _combined(rows: list[tuple[int | None, str]], provenance: str | None = None) -> tuple[int | None, str]:
        if any(days is None for days, _ in rows):
            return None, UNAVAILABLE_WINDOW
        if provenance is not None:
            return max(days for days, _ in rows), provenance
        return (max(days for days, _ in rows),
                "assumed-current" if any(p == "assumed-current" for _, p in rows) else "observed")

    def aggregate(self, day: date, account: Any, basis: str) -> WindowRow | None:
        """The account day's window on PRIMARY or ALL_CONVERSIONS, None when
        int_lookback_windows has no row for it."""
        key = (day, account, basis)
        if key not in self._aggregates:
            self._aggregates[key] = self._aggregate(day, account, basis)
        return self._aggregates[key]

    def _aggregate(self, day: date, account: Any, basis: str) -> WindowRow | None:
        actions = sorted(self.day_actions.get((day, account), ()))
        if basis == "PRIMARY":
            actions = [a for a in actions if self.contributes(day, account, a)]
        if actions:
            rows = [(self.action(day, account, a).days, self.action(day, account, a).provenance) for a in actions]
            return WindowRow(*self._combined(rows))
        if (day, account) not in self.volume_days:
            return None
        snapshot = self.settings.day_snapshot(account, day)
        if snapshot is None:
            return None
        enabled = [row for row in self.settings.on_day.get((account, snapshot), []) if row["status"] == "ENABLED"]
        if basis == "PRIMARY":
            enabled = [row for row in enabled if row["include_in_conversions_metric"] or row["primary_for_goal"]
                       or row["conversion_action_id"] in self.seen_primary.get(account, ())]
        if not enabled:
            return None
        # Each enabled action's row of this snapshot is its click date's row.
        rows = [(self.settings.window(account, row["conversion_action_id"], day), "") for row in enabled]
        days, provenance = self._combined(rows, "observed" if snapshot <= day else "assumed-current")
        return WindowRow(days, provenance, source=FROM_SETTINGS)


def _lag_window(days: int | None, provenance: str, reporting_window_days: int) -> tuple[int | None, str]:
    """A lag key's window as int_lag_prefix.sql caps it."""
    if days is None:
        return None, UNAVAILABLE_WINDOW
    if days > reporting_window_days:
        return reporting_window_days, CAPPED
    return days, provenance


def _asset_window(row: WindowRow | None, reporting_window_days: int) -> tuple[int | None, str]:
    """An asset key's window as int_observation_cells.sql caps it."""
    if row is None:
        return None, UNAVAILABLE_WINDOW
    if row.days is None:
        return None, row.provenance
    if row.days >= reporting_window_days:
        return reporting_window_days, CAPPED
    return row.days, row.provenance


@dataclass
class Expected:
    """A cohort row the raw data and the config give, with its window columns."""

    window_days: int | None
    window_provenance: str
    is_window_rung: bool
    required: bool = True
    # A lag key's raw action windows, which the bucket rule reads.
    action_windows: dict | None = None


def _evidence_days(source: Any, ds: Datasets, low: date, high: date) -> dict[tuple[Any, str], date]:
    """The last click day from low to high on which each action of each
    account is PRIMARY evidence, read as int_lookback_windows reads it (see
    ``_primary_members``): the latest raw lag and conversion rows of both lag
    grains, an asset-group row only where the campaign tables hold no row of
    the action for its click day, campaign and network."""
    dates = f"date BETWEEN {_sql_date(low)} AND {_sql_date(high)}"
    parts = []
    for grain in GRAINS[:2]:
        keys = ", ".join(grain.keys)
        for table, partition in ((LAG_TABLES[grain.name], f"{keys}, conversion_action, conversion_lag_bucket"),
                                 (CONV_TABLES[grain.name], f"{keys}, conversion_action")):
            parts.append(
                f"SELECT '{grain.name}' AS grain, date, account_id, campaign_id, ad_network_type,"
                f" conversion_action, conversions, conversions_value FROM (SELECT * FROM"
                f" {source.ref(ds.raw, table)} WHERE {dates} QUALIFY ROW_NUMBER() OVER (PARTITION BY date,"
                f" {partition} ORDER BY loaded_at DESC, run_id DESC) = 1)")
    rows = source.query(
        f"SELECT account_id, conversion_action, MAX(date) AS last_day FROM (SELECT *,"
        f" SUM(CASE WHEN grain = 'campaign' THEN 1 ELSE 0 END) OVER (PARTITION BY date, account_id,"
        f" campaign_id, ad_network_type, conversion_action) AS campaign_rows FROM ({' UNION ALL '.join(parts)}))"
        f" WHERE (grain = 'campaign' OR campaign_rows = 0)"
        f" AND (COALESCE(conversions, 0) != 0 OR COALESCE(conversions_value, 0) != 0)"
        f" GROUP BY account_id, conversion_action")
    return {(row["account_id"], row["conversion_action"]): row["last_day"] for row in rows}


class _Raw:
    """The raw reads several checks share, read once, and the rows and
    windows derived from them under one reading of the settings snapshot
    days (``snapshot``): the stored state of the marts dataset when it holds
    int_complete_snapshot_days, else the raw tables as they are."""

    def __init__(self, source: Any, ds: Datasets, start: date, end: date, as_of: date, ages: Sequence[int],
                 reporting_window_days: int) -> None:
        self.source, self.ds, self.start, self.end, self.as_of = source, ds, start, end, as_of
        self.ages = sorted({int(a) for a in ages})
        self.reporting_window_days = reporting_window_days
        self.window_start = as_of - timedelta(days=reporting_window_days)
        self._cache: dict[str, Any] = {}

    def _get(self, name: str, build: Any) -> Any:
        if name not in self._cache:
            self._cache[name] = build()
        return self._cache[name]

    @property
    def volume(self) -> dict[str, dict[tuple, dict]]:
        return self._get("volume", lambda: {g.name: _raw_rows(self.source, self.ds, g, self.start, self.end)
                                             for g in GRAINS})

    @property
    def has_lag_tables(self) -> bool:
        """Whether the raw dataset holds the lag and conversion tables the
        windows are derived from; a partial local copy may not."""
        return self._get("has_lag", lambda: all(self.source.has_table(self.ds.raw, table) for table in (
            *LAG_TABLES.values(), *CONV_TABLES.values())))

    @property
    def lag_inputs(self) -> tuple[dict, dict]:
        """The latest raw lag and conversion rows over the checked click days
        and the reporting window through as_of, the PRIMARY evidence of
        int_lookback_windows included."""
        return self._get("lag", lambda: _raw_lag_inputs(
            self.source, self.ds, min(self.start, self.window_start), max(self.end, self.as_of)))

    @property
    def members(self) -> set[tuple]:
        return self._get("members", lambda: _primary_members(*self.lag_inputs))

    @property
    def settings_rows(self) -> tuple[list[dict], bool, bool, list[str]]:
        def build() -> tuple[list[dict], bool, bool, list[str]]:
            read = _Settings.read(self.source, self.ds, self.as_of)
            if read is None:
                return [], False, False, [f"no {SETTINGS_TABLE} table in {self.ds.raw}: every action window"
                                          f" is unknown"]
            return read
        return self._get("settings_rows", build)

    @property
    def entities(self) -> _RawEntities:
        return self._get("entities", lambda: _RawEntities.read(self.source, self.ds, self.as_of))

    @property
    def stored(self) -> _Stored:
        return self._get("stored", lambda: _Stored(self.source, self.ds, self.as_of))

    @property
    def snapshot(self) -> _Reading:
        """The one reading every window and PRIMARY membership rests on."""
        return self._get("snapshot", lambda: self._from_stored() if self.stored.available else self._from_raw())

    def _from_stored(self) -> _Reading:
        stored = self.stored
        return _Reading(_Settings(stored.settings, flag_known=True), lines=[
            f"stored snapshot days: {stored.days} complete days up to as_of read from {stored.dataset}"
            f" ({COMPLETE_DAYS_TABLE}), with their settings rows ({STORED_SETTINGS_TABLE})"])

    def _from_raw(self) -> _Reading:
        """Without the stored state: every snapshot day read from the latest
        load of each raw table, as a build would read them now."""
        rows, entity_copy, flag_known, notes = self.settings_rows
        entities = self.entities
        complete: set[tuple] | None = None
        if entities.customers is not None and entities.campaigns is not None:
            complete = {key for key, day_rows in entities.customers.items()
                        if _complete_by_rule(day_rows, entities.campaigns.get(key, []))}
        if entity_copy:
            settings = rows
        else:
            latest: dict[tuple, dict] = {}
            for row in rows:
                if complete is None or (row["account_id"], row["snapshot_date"]) in complete:
                    latest.setdefault((row["snapshot_date"], row["account_id"], row["conversion_action_id"]),
                                      {**row, "inferred_removed": False})
            settings = list(latest.values())
            days: dict[Any, set[date]] = defaultdict(set)
            for account, day in (complete if complete is not None
                                 else {(row["account_id"], row["snapshot_date"]) for row in settings}):
                days[account].add(day)
            settings += _Settings.removals(settings, days)
        loads: dict[tuple, set] = defaultdict(set)
        for table in (entities.customers or {}, entities.campaigns or {},
                      {} if entity_copy else _by_day(rows)):
            for key, day_rows in table.items():
                loads[key] |= {row.get("run_id") for row in day_rows}
        reading = _Reading(_Settings(settings, flag_known=flag_known), lines=list(notes))
        if rows and not entity_copy and entities.customers is None:
            reading.lines.append(f"no {CUSTOMER_TABLE} or {CAMPAIGN_ENTITY_TABLE} table in {self.ds.raw}: every"
                                 f" settings snapshot day counts as complete")
        reason = (f"no marts dataset given" if not self.ds.marts
                  else f"no {COMPLETE_DAYS_TABLE} table in {self.ds.marts}")
        reading.lines.append(
            f"the stored snapshot days were not read ({reason}): each day is read from the latest load of each raw"
            f" table; {sum(1 for runs in loads.values() if len(runs) > 1)} days hold more than one load, and a"
            f" table built before a later reload can differ on rows that rest on such a day")
        return reading

    @property
    def settings(self) -> _Settings:
        return self.snapshot.settings

    @property
    def run_start(self) -> tuple[date, str]:
        """The window start of the run that published the tables, and where
        it comes from: its window_start in the run ledger (runs, read by
        name: a ledger written before the column existed has none), else
        as_of minus the reporting window."""
        def build() -> tuple[date, str]:
            floor = self.window_start
            if not (self.ds.ops and self.source.has_table(self.ds.ops, "runs")):
                return floor, ("no run ledger: as_of minus the reporting window; a rebuild with an earlier start"
                               " can differ on rows whose only PRIMARY evidence precedes the reporting window")
            runs = sorted({row["run_id"] for row in self.source.query(
                f"SELECT DISTINCT run_id FROM {self.source.ref(self.ds.reporting, 'performance_campaign')}")
                if row["run_id"] is not None})
            if len(runs) != 1:
                return floor, f"as_of minus the reporting window: the published tables name {len(runs)} runs"
            literal = "'" + runs[0].replace("'", "''") + "'"
            starts = []
            for row in self.source.query(f"SELECT * FROM {self.source.ref(self.ds.ops, 'runs')}"
                                         f" WHERE run_id = {literal}"):
                value = row.get("window_start")
                if isinstance(value, datetime):
                    value = value.date()
                if isinstance(value, date):
                    starts.append(value)
            if starts:
                return min(starts), f"the window_start of run {runs[0]} in the run ledger"
            return floor, f"as_of minus the reporting window: the run ledger holds no window start of run {runs[0]}"
        return self._get("run_start", build)

    @property
    def seen_primary(self) -> dict[Any, frozenset]:
        """The action ids with PRIMARY evidence in the run's window through
        as_of, per account (int_lookback_windows.seen_primary_actions)."""
        def build() -> dict[Any, frozenset]:
            start = self.run_start[0]
            seen: dict[Any, set] = defaultdict(set)
            for day, account, action in self.members:
                if start <= day <= self.as_of:
                    seen[account].add(_action_id(action))
            self._early = 0
            if start < self.window_start and self.has_lag_tables:
                for (account, action) in _evidence_days(self.source, self.ds, start,
                                                        self.window_start - timedelta(days=1)):
                    if _action_id(action) not in seen[account]:
                        seen[account].add(_action_id(action))
                        self._early += 1
            return {account: frozenset(ids) for account, ids in seen.items()}
        return self._get("seen", build)

    @property
    def windows(self) -> _Windows:
        def build() -> _Windows:
            raw_lag, raw_actions = self.lag_inputs
            day_actions: dict[tuple, set[str]] = defaultdict(set)
            for grain_name in ("campaign", "asset_group"):
                for row in _action_rows(raw_lag, raw_actions, grain_name):
                    if row["conversion_action"] is not None:
                        day_actions[(row["date"], row["account_id"])].add(row["conversion_action"])
            days = {(key[0], key[1]) for rows in self.volume.values() for key in rows}
            return _Windows(self.settings, day_actions, days, self.members, self.seen_primary)
        return self._get("windows", build)

    def primary_member(self, day: date, account: Any, action: str) -> bool | None:
        """Whether the action counts on PRIMARY that click day
        (int_lag_prefix.sql: its inclusion flag on the chosen snapshot, or
        PRIMARY evidence that day); None where the settings table holds no
        inclusion flag."""
        if (day, account, action) in self.members:
            return True
        if not self.settings.flag_known:
            return None
        return self.windows.contributes(day, account, action)

    @property
    def conv_asset(self) -> dict[tuple, dict] | None:
        return self._get("conv_asset", lambda: _raw_conv_rows(self.source, self.ds, GRAINS[2], self.start, self.end))

    def describe(self) -> list[str]:
        """Where the reading comes from, for the output of check 8."""
        lines = list(self.snapshot.lines)
        start, origin = self.run_start
        lines.append(f"window start for PRIMARY evidence: {start.isoformat()} ({origin})")
        if self.seen_primary is not None and getattr(self, "_early", 0):
            lines.append(f"actions whose only PRIMARY evidence precedes the reporting window: {self._early} (the"
                         f" run's window start reads them)")
        return lines


    @property
    def first_snapshots(self) -> dict[Any, date] | None:
        return self._get("first", lambda: _first_snapshots(self.source, self.ds, self.start, self.as_of))

    @property
    def latest_observations(self) -> dict[Any, date]:
        return self._get("latest", lambda: _latest_observations(
            self.source, self.ds, self.as_of - timedelta(days=self.reporting_window_days), self.as_of))

    @property
    def observed_actions(self) -> set[tuple]:
        """The conversion actions the stored asset readings of the winning
        observe runs name, as (click date, asset key, action)."""
        def build() -> set[tuple]:
            grain = GRAINS[2]
            return {
                (row["click_date"], *(row[k] for k in grain.keys), row["conversion_action"])
                for row in self.source.query(
                    f"SELECT DISTINCT o.click_date, {', '.join('o.' + k for k in grain.keys)}, o.conversion_action"
                    f" FROM {self.source.ref(self.ds.raw, 'raw_observations', 'o')}"
                    f" INNER JOIN ({_observation_runs(self.source, self.ds, self.start, self.as_of)}) AS w"
                    f" ON w.account_id = o.account_id AND w.observed_date = o.observed_date AND w.run_id = o.run_id"
                    f" WHERE o.grain = 'asset' AND o.metric_basis = 'CONVERSION_ACTION'"
                    f" AND o.conversion_action IS NOT NULL AND o.click_date BETWEEN {_sql_date(self.start)}"
                    f" AND {_sql_date(self.end)} AND o.observed_date BETWEEN {_sql_date(self.start)}"
                    f" AND {_sql_date(self.as_of + timedelta(days=1))}"
                )
            }
        return self._get("observed_actions", build)

    # ------------------------------------------------------------ lag rows

    def lag_expected(self, grain: Grain) -> dict[tuple, Expected]:
        """Every row int_lag_prefix.sql and the publish step give a campaign or
        asset-group key, by (click date, key, basis, action, age)."""
        return self._get(f"lag_{grain.name}", lambda: self._build_lag(grain))

    def _build_lag(self, grain: Grain) -> dict[tuple, Expected]:
        windows = self.windows
        raw_lag = self.lag_inputs[0]
        volume = self.volume[grain.name]
        R = self.reporting_window_days
        configured = [a for a in self.ages if a > 0]
        out: dict[tuple, Expected] = {}
        made: set[tuple] = set()

        def add(key: tuple, basis: str, action: str | None, raw_window: tuple[int | None, str],
                action_windows: dict) -> None:
            made.add((key, basis))
            window, provenance = _lag_window(*raw_window, R)
            ages = [a for a in configured if a <= (R if window is None else window)]
            if window is not None and window not in ages:
                ages.append(window)
            for age in ages:
                rung = window is not None and age == window
                capped = rung and age == R and window not in BUCKET_BOUNDARIES
                out[(*key, basis, action, age)] = Expected(window, CAPPED if capped else provenance, rung,
                                                           action_windows=action_windows)

        for key, rows in raw_lag[grain.name].items():
            vol = volume.get(key)
            if vol is None or vol["cost_micros"] is None or not (self.start <= key[0] <= self.end):
                continue
            day, account = key[0], key[1]
            by_action: dict[str, list[dict]] = defaultdict(list)
            for row in rows:
                by_action[row["conversion_action"]].append(row)
            action_windows = {(day, account, action): windows.action(day, account, action).days
                              for action in by_action}
            for action in by_action:
                row = windows.action(day, account, action)
                add(key, "CONVERSION_ACTION", action, (row.days, row.provenance), action_windows)
            for basis in BASES:
                members = [a for a in by_action if basis == "ALL_CONVERSIONS" or windows.contributes(day, account, a)]
                if not members:
                    continue
                window = _Windows._combined([(windows.action(day, account, a).days,
                                              windows.action(day, account, a).provenance) for a in members])
                add(key, basis, None, window, action_windows)
        for key, vol in volume.items():
            if not (vol["cost_micros"] and vol["cost_micros"] > 0):
                continue
            for basis in BASES:
                if (key, basis) in made:
                    continue
                row = windows.aggregate(key[0], key[1], basis)
                add(key, basis, None, (None, UNAVAILABLE_WINDOW) if row is None else (row.days, row.provenance), {})
        return out

    # ---------------------------------------------------------- asset rows

    def asset_expected(self) -> dict[tuple, Expected]:
        """Every row int_observation_cells.sql and the publish step give an
        asset key, by (click date, key, basis, action, age). A row the
        pipeline publishes only on a reading the raw data cannot place
        without the run ledger is allowed and not required."""
        return self._get("asset", self._build_asset)

    def _build_asset(self) -> dict[tuple, Expected]:
        windows = self.windows
        R = self.reporting_window_days
        ledger = bool(self.ds.ops)
        first = self.first_snapshots if ledger else None
        out: dict[tuple, Expected] = {}
        actions_by_key: dict[tuple, set[str]] = defaultdict(set)
        for (*key, action) in (self.conv_asset or {}):
            actions_by_key[tuple(key)].add(action)
        observed_actions: dict[tuple, set[str]] = defaultdict(set)
        for (*key, action) in self.observed_actions:
            observed_actions[tuple(key)].add(action)

        def add(key: tuple, basis: str, action: str | None, row: WindowRow | None, required: bool) -> None:
            window, provenance = _asset_window(row, R)
            day, account = key[0], key[1]
            ages = [a for a in self.ages if a <= (R if window is None else window)]
            if window is not None and window not in ages:
                ages.append(window)
            latest = self.latest_observations.get(account) if ledger else None
            reach = max(latest or self.as_of, self.as_of) if ledger else self.as_of + timedelta(days=1)
            for age in ages:
                due = day + timedelta(days=min(age + 1, R))
                if due > reach:
                    continue
                target = day + timedelta(days=age + 1)
                # With the run ledger the reach is the pipeline's own (a reading
                # filed the morning after as_of included), so every row up to it
                # is required; without it a row due after as_of rests on a
                # reading the raw data cannot place.
                need = required and due <= (reach if ledger else self.as_of)
                if age == 0:
                    if not ledger:
                        need = False
                    elif first and first.get(account) is not None and target < first[account]:
                        continue
                out[(*key, basis, action, age)] = Expected(window, provenance, window is not None and age == window,
                                                           required=need)

        for key, vol in self.volume["asset"].items():
            if vol["cost_micros"] is None or not (self.start <= key[0] <= self.end):
                continue
            day, account = key[0], key[1]
            spending = vol["cost_micros"] > 0
            for basis in BASES:
                row = windows.aggregate(day, account, basis)
                if (row is not None and row.source == CONVERTING) or spending:
                    add(key, basis, None, row, True)
            known = windows.day_actions.get((day, account), set())
            for action in actions_by_key.get(key, set()) | observed_actions.get(key, set()):
                if action in known:
                    add(key, "CONVERSION_ACTION", action, windows.action(day, account, action),
                        ledger or action in actions_by_key.get(key, set()))
        return out


def check_cohort_values(source, ds, start, end, as_of, *, atol, rtol, examples,
                        reporting_window_days: int = DEFAULT_REPORTING_WINDOW_DAYS,
                        reconciliation_tolerance: float = DEFAULT_RECONCILIATION_TOLERANCE,
                        reconciliation_floor: float = DEFAULT_COHORT_ABS_FLOOR, ages: Sequence[int] = DEFAULT_AGES,
                        raw: _Raw | None = None) -> CheckResult:
    """Cohort counts and values recomputed from the raw rows the pipeline reads.

    Campaign and asset-group cells (PRIMARY, ALL_CONVERSIONS and every named
    action, every published age and the window rung) against the prefix sums
    of the latest raw lag rows, or the latest raw total where the window rung
    reads it (a window rung on a bucket boundary that is not capped by the
    reporting window sums every lag row of a known bucket, see
    ``_lag_outcome``); asset cells (every basis) against the stored observation the
    pipeline selects: the latest observation of the key on or before the
    morning after click date + age, from the latest successful observe run of
    that day.

    A measured or carried cell is a difference whenever the raw data holds no
    number for it: no total row or a NULL in it, a NULL in a lag row of the
    summed range, a reported total without any lag row, no reading or a NULL
    in it. NULL never equals NULL for a cell that claims a number. A
    campaign or asset-group cell with a number is measured: it has no
    observation to carry. Its unknown-lag sums equal the sums of the key's
    latest raw lag rows of an unknown bucket on the basis (0 and 0 without
    one), and are NULL only where such a row lacks a count or a value or
    where the key has no lag row for its conversions. Every cell (key, basis,
    action, age) has one row at each grain; a second one is a difference.

    An unavailable cell is checked by its reason. Every lag reason (a missing
    lag row, a lag row without a number, a missing total row, the reporting
    window's cap) stands only where the raw data of the cell allows it, and
    is a difference everywhere else: where a complete number exists, and
    where the number is missing for another reason.

    With the ops dataset an asset cell's provenance and reason are derived
    as int_observation_cells.sql derives them, in the same order: the
    reporting window's cap, an unknown first snapshot at age 0, a reading
    date before the first snapshot, a reading date after the account's
    latest successful reading (an account without one has no such bound),
    a selected reading without a count or a value that would supply the
    number, an exact reading (measured), the seed read after its day, a
    reading one to five days older (carried), else a gap. Any other
    provenance or reason is a difference. Without the ops dataset an
    observation without a number needs a selected reading that lacks a count
    or a value and would otherwise supply the number: the reading of the
    target day, or one one to five days older (the seed is unknown, so any
    such reading allows it); the reasons that rest on the run ledger (the
    cap, the first snapshot, the seed, the gap, a reading not yet due) are
    skipped and counted, and the output names them. A reason the checker
    does not know is a difference. Every difference is listed.

    A window rung on the reporting window's day (``reporting_window_days``,
    the config's) whose window is no bucket boundary has no number: a
    measured or carried one is a difference, and so is any reason but the
    reporting window's cap.

    Every measured and complete PRIMARY or ALL_CONVERSIONS window rung is
    also compared with the click-day total of the volume row, and every such
    named action's rung with the click-day total of the action's own
    conversion row; neither rests on the prefix rule (see ``reconcile``). A
    difference beyond ``reconciliation_tolerance`` (relative) and
    ``reconciliation_floor`` (absolute) fails the check.
    """
    del examples  # every difference is listed
    result = CheckResult(7, "cohort_values", "PASS")
    dates = f"BETWEEN {_sql_date(start)} AND {_sql_date(end)}"
    counts: dict[str, dict[str, dict[str, int]]] = {}
    differences: list[dict[str, Any]] = []

    def tally(grain: str, basis: str, name: str) -> None:
        entry = counts.setdefault(grain, {}).setdefault(basis, {"compared": 0, "skipped": 0, "differ": 0})
        entry[name] += 1

    def differ(grain: Grain, cell: dict, names: Sequence[str], metric: str, table: Any, expected: Any) -> None:
        tally(grain.name, cell["metric_basis"], "compared")
        tally(grain.name, cell["metric_basis"], "differ")
        differences.append({"grain": grain.name, "basis": cell["metric_basis"],
                            "cell": _key_text(tuple(cell[n] for n in names), names),
                            "metric": metric, "table": table, "expected": expected})

    def compare(grain: Grain, cell: dict, options: Sequence[tuple[Any, Any]], names: Sequence[str]) -> None:
        """A measured or carried cell against every number the raw data allows; it
        passes when it equals one of them. Otherwise the metrics that differ from
        the closest one are listed, with every allowed figure of that metric."""
        tally(grain.name, cell["metric_basis"], "compared")
        metrics = ("cohorted_conversions", "cohorted_value")

        def missed(option: tuple[Any, Any]) -> list[str]:
            return [m for m, want in zip(metrics, option) if not close(cell[m], want, atol, rtol)]

        closest = min(options, key=lambda option: len(missed(option)))
        if not missed(closest):
            return
        for metric in missed(closest):
            index = metrics.index(metric)
            wants = list(dict.fromkeys(_plain(option[index]) for option in options))
            differences.append({"grain": grain.name, "basis": cell["metric_basis"],
                                "cell": _key_text(tuple(cell[n] for n in names), names),
                                "metric": metric, "table": _plain(cell[metric]),
                                "expected": wants[0] if len(wants) == 1 else " or ".join(map(str, wants))})
        tally(grain.name, cell["metric_basis"], "differ")

    def check_unavailable(grain: Grain, cell: dict, names: Sequence[str], refutable: frozenset[str],
                          unrefutable: frozenset[str], number: tuple[Any, Any] | None,
                          possible: frozenset[str], found: str) -> None:
        """An unavailable cell: skipped when the raw data cannot refute its reason
        or allows it for this cell, a difference otherwise. ``found`` says what
        the raw data holds where it has no number for the cell. A count or a
        value on it is a difference whatever its reason: the pipeline writes
        NULL there, so such a cell is never skipped."""
        figures = (cell["cohorted_conversions"], cell["cohorted_value"])
        if figures != (None, None):
            differ(grain, cell, names, "number on an unavailable cell",
                   {"cohorted_conversions": _plain(figures[0]), "cohorted_value": _plain(figures[1])}, "NULL")
            return
        reason = cell["unavailable_reason"]
        if reason is None or reason in unrefutable or (reason in refutable and reason in possible):
            # A missing reason is reported by check 4.
            tally(grain.name, cell["metric_basis"], "skipped")
        elif reason in refutable:
            expected = found if number is None else {"cohorted_conversions": _plain(number[0]),
                                                     "cohorted_value": _plain(number[1])}
            differ(grain, cell, names, "unavailable_reason", reason, expected)
        else:
            differ(grain, cell, names, "unavailable_reason", reason, "a reason the checker knows")

    volume: dict[str, dict[str, dict[str, int]]] = {}
    named: dict[str, dict[str, dict[str, int]]] = {}

    def reconcile(grain: Grain, cell: dict, names: Sequence[str], total: dict | None) -> None:
        """A measured, complete window rung against the click-day total of the
        key, a source the prefix rule does not touch: the volume row for
        PRIMARY and ALL_CONVERSIONS, as assert_cohort_reconciliation.sql
        compares them, and the action's own conversion row for a named action.
        A rung on a bucket boundary adds its unknown lag, which the total
        holds (one without an unknown-lag sum is left out and counted); a rung
        between boundaries already reads the total. A rung capped by the
        reporting window ends before the action does and is left out and
        counted; the reporting cap's rung has no number. The rung and the
        total are separate Google reports, so they take the reconciliation
        tolerance as their relative tolerance. A missing volume figure counts
        as zero (every aggregate key has its volume row). A named action's
        conversion row may be missing or lack a count or a value while its lag
        rows hold one: such a rung is left out and counted, since the raw data
        then holds no total to compare it with."""
        basis = cell["metric_basis"]
        window, age = cell["window_days"], int(cell["cohort_day"])
        if (not cell["is_window_rung"] or window is None
                or cell["provenance"] != "measured" or cell["maturity"] != "complete"
                or cell["cohorted_conversions"] is None or cell["cohorted_value"] is None
                or (age == reporting_window_days and window not in BUCKET_BOUNDARIES)):
            return
        aggregate = basis in AGGREGATE_BASES
        entry = (volume if aggregate else named).setdefault(grain.name, {}).setdefault(
            basis, {"compared": 0, "left_out": 0, "differ": 0})
        count_column, value_column = BASIS_COLUMNS[basis]
        reads_total = window not in BUCKET_BOUNDARIES
        if (cell["window_provenance"] == "capped by reporting window"
                or (not reads_total and (cell["unknown_lag_conversions"] is None
                                         or cell["unknown_lag_value"] is None))
                or (not aggregate and not _has_number(total, count_column, value_column))):
            entry["left_out"] += 1
            return
        entry["compared"] += 1
        cohort = (float(cell["cohorted_conversions"]) + (0.0 if reads_total else float(cell["unknown_lag_conversions"])),
                  float(cell["cohorted_value"]) + (0.0 if reads_total else float(cell["unknown_lag_value"])))
        reported = tuple(float((total or {}).get(column) or 0.0) for column in (count_column, value_column))
        if all(abs(a - b) <= max(reconciliation_floor, reconciliation_tolerance * abs(b))
               for a, b in zip(cohort, reported)):
            return
        entry["differ"] += 1
        differences.append({"grain": grain.name, "basis": basis,
                            "cell": _key_text(tuple(cell[n] for n in names), names),
                            "metric": "volume total" if aggregate else "action total",
                            "table": {"conversions": cohort[0], "value": cohort[1]},
                            "expected": {"conversions": reported[0], "value": reported[1]}})

    # Checks beside the cell's own number, counted apart: the rows each cell
    # has (the table keeps one additive row per cell, a second one doubles it
    # in every sum) and the unknown-lag sums of the lag cells.
    side: dict[str, dict[str, dict[str, int]]] = {}
    rows_per_cell: dict[str, Counter] = defaultdict(Counter)
    cell_text: dict[tuple, tuple[Grain, dict, Sequence[str]]] = {}

    def side_tally(grain_name: str, name: str, outcome_name: str) -> None:
        entry = side.setdefault(grain_name, {}).setdefault(name, {"compared": 0, "differ": 0})
        entry[outcome_name] += 1

    def count_rows(grain: Grain, cell: dict, names: Sequence[str]) -> None:
        identity = tuple(cell[n] for n in names)
        rows_per_cell[grain.name][identity] += 1
        cell_text.setdefault((grain.name, identity), (grain, cell, names))

    raw = raw or _Raw(source, ds, start, end, as_of, ages, reporting_window_days)
    raw_lag, raw_actions = raw.lag_inputs
    raw_totals = raw.volume
    members = raw.members
    underived: Counter = Counter()

    for grain in GRAINS[:2]:
        keys = ", ".join(grain.keys)
        cohort = source.ref(ds.reporting, grain.cohort)
        derived = raw.lag_expected(grain)
        buckets, totals, action_totals = raw_lag[grain.name], raw_totals[grain.name], raw_actions[grain.name]
        names = ("click_date", *grain.keys, "metric_basis", "conversion_action_resource_name", "cohort_day")
        bases = ", ".join(f"'{basis}'" for basis in LAG_BASES)
        for cell in source.query(
            f"SELECT click_date, {keys}, metric_basis, conversion_action_resource_name, cohort_day,"
            f" is_window_rung, window_days, window_provenance, provenance, unavailable_reason, maturity,"
            f" cohorted_conversions, cohorted_value, unknown_lag_conversions, unknown_lag_value"
            f" FROM {cohort} WHERE metric_basis IN ({bases}) AND click_date {dates}"
        ):
            key = (cell["click_date"], *(cell[k] for k in grain.keys))
            if cell["metric_basis"] == "CONVERSION_ACTION":
                total = action_totals.get((*key, cell["conversion_action_resource_name"]))
            else:
                total = totals.get(key)
            count_rows(grain, cell, names)
            want = derived.get(tuple(cell[n] for n in names))
            if want is None:
                # A row the raw data does not give: check 8 fails it, and it
                # has no window to read its number by.
                underived[grain.name] += 1
                continue
            # The rule for the number rests on the window columns the raw data
            # gives, never on the published ones.
            cell = {**cell, "window_days": want.window_days, "is_window_rung": want.is_window_rung,
                    "window_provenance": want.window_provenance}
            outcome = _lag_outcome(cell, buckets.get(key, []), want.action_windows or {}, total, members,
                                   reporting_window_days, membership=raw.primary_member)
            unknown = (cell["unknown_lag_conversions"], cell["unknown_lag_value"])
            side_tally(grain.name, "unknown-lag sums", "compared")
            if not any(close(unknown[0], want[0], atol, rtol) and close(unknown[1], want[1], atol, rtol)
                       for want in outcome.unknowns):
                side_tally(grain.name, "unknown-lag sums", "differ")
                differences.append({"grain": grain.name, "basis": cell["metric_basis"],
                                    "cell": _key_text(tuple(cell[n] for n in names), names),
                                    "metric": "unknown-lag sums", "table": _unknown_text(unknown),
                                    "expected": " or ".join(_unknown_text(want) for want in outcome.unknowns)})
            if cell["provenance"] == "unavailable":
                check_unavailable(grain, cell, names, LAG_REFUTABLE, frozenset(), outcome.number,
                                  outcome.reasons, "; ".join(sorted(outcome.reasons)))
            elif cell["provenance"] != "measured":
                # A lag cell's number comes from its lag rows or its total; it
                # has no earlier observation to carry.
                expected = "measured" if cell["provenance"] in VALUE_PROVENANCE else "measured or unavailable"
                differ(grain, cell, names, "provenance", cell["provenance"], expected)
            elif outcome.number is None:
                # NULL equals NULL would pass it: a cell that claims a number
                # the raw data does not hold is a difference.
                if REPORTING_CAP in outcome.reasons:
                    metric = "reporting window"
                else:
                    metric = "window total" if NO_TOTAL_ROW in outcome.reasons else "lag rows"
                differ(grain, cell, names, metric, cell["provenance"], "; ".join(sorted(outcome.reasons)))
            else:
                compare(grain, cell, outcome.numbers, names)
            reconcile(grain, cell, names, total)

    grain = GRAINS[2]
    keys = ", ".join(grain.keys)
    stored: dict[tuple, list[dict]] = defaultdict(list)
    for row in source.query(
        f"SELECT o.observed_date, o.click_date, {', '.join('o.' + k for k in grain.keys)}, o.metric_basis,"
        f" o.conversion_action, o.conversions, o.conversions_value"
        f" FROM {source.ref(ds.raw, 'raw_observations', 'o')}"
        f" INNER JOIN ({_observation_runs(source, ds, start, as_of)}) AS w ON w.account_id = o.account_id"
        f" AND w.observed_date = o.observed_date AND w.run_id = o.run_id"
        f" WHERE o.grain = 'asset' AND o.click_date {dates} AND o.observed_date BETWEEN {_sql_date(start)}"
        f" AND {_sql_date(as_of + timedelta(days=1))}"
    ):
        stored[(row["click_date"], *(row[k] for k in grain.keys), row["metric_basis"],
                row["conversion_action"])].append(row)
    names = ("click_date", *grain.keys, "metric_basis", "conversion_action_resource_name", "cohort_day")
    # The seed of each account, read once an asset cell needs it (None
    # without the ops dataset: unknown).
    seeds: list[dict[Any, date] | None] = []

    def first_snapshot(account: Any) -> date | None:
        if not seeds:
            seeds.append(_first_snapshots(source, ds, start, as_of))
        return None if seeds[0] is None else seeds[0].get(account)

    # The latest selected observation date of each account, read once. It is
    # the account's reach over every click date, also one before the window,
    # bounded below by the run's window start as int_observation_cells.sql
    # bounds it: an account whose readings all fall before it has none.
    reach: list[dict[Any, date]] = []

    def latest_observation(account: Any) -> date | None:
        if not reach:
            reach.append(_latest_observations(source, ds, as_of - timedelta(days=reporting_window_days), as_of))
        return reach[0].get(account)

    # The latest successful reading of each account over all time, read only
    # when an account has none inside the reporting window. A rebuild can
    # start its window earlier than the reporting window, and then reads such
    # an older reading as the account's bound: the cell's reason is either
    # 'gap exceeded' or 'no observation yet', and which one the checker cannot
    # tell from the raw data, so both are allowed and the cells are counted.
    reach_any: list[dict[Any, date]] = []
    undecided = [0]

    def has_older_reading(account: Any) -> bool:
        if latest_observation(account) is not None:
            return False
        if not reach_any:
            reach_any.append(_latest_observations(source, ds, date(1900, 1, 1), as_of))
        return reach_any[0].get(account) is not None

    def earlier_reason(cell: dict, target: date) -> str | None:
        """The reason int_observation_cells.sql gives before it looks at the reading."""
        account = cell["account_id"]
        if target > cell["click_date"] + timedelta(days=reporting_window_days):
            return "capped by reporting window"
        seed = first_snapshot(account)
        if ds.ops and int(cell["cohort_day"]) == 0 and seed is None:
            return "first snapshot unknown"
        if seed is not None and target < seed:
            return "before first snapshot"
        latest = latest_observation(account)
        if latest is not None and target > latest:
            return NO_OBSERVATION_YET
        return None

    def resolved(cell: dict, target: date, reading: dict | None) -> tuple[str, str | None]:
        """The provenance and reason int_observation_cells.sql gives the cell, in
        the order its CASE reads them. It rests on the first snapshot and the
        latest successful reading, so it is used only with the ops dataset.
        Without any reading the cell is a gap: an account without a successful
        observation has no latest reading to be waiting for."""
        earlier = earlier_reason(cell, target)
        if earlier is not None:
            return "unavailable", earlier
        if reading is None:
            return "unavailable", GAP_EXCEEDED
        observed = reading["observed_date"]
        gap = (target - observed).days
        seed = first_snapshot(cell["account_id"])
        if (not _has_number(reading, "conversions", "conversions_value")
                and (gap == 0 or (observed != seed and 1 <= gap <= 5))):
            return "unavailable", OBSERVATION_WITHOUT_NUMBER
        if gap == 0:
            return "measured", None
        if observed == seed:
            return "unavailable", SEED_ONLY
        if 1 <= gap <= 5:
            return "carried", None
        return "unavailable", GAP_EXCEEDED

    for cell in source.query(
        f"SELECT click_date, {keys}, metric_basis, conversion_action_resource_name, cohort_day, provenance,"
        f" unavailable_reason, cohorted_conversions, cohorted_value"
        f" FROM {source.ref(ds.reporting, grain.cohort)} WHERE click_date {dates}"
    ):
        count_rows(grain, cell, names)
        target = cell["click_date"] + timedelta(days=int(cell["cohort_day"]) + 1)
        key = (cell["click_date"], *(cell[k] for k in grain.keys), cell["metric_basis"],
               cell["conversion_action_resource_name"])
        readings = [row for row in stored.get(key, []) if row["observed_date"] <= target]
        reading = max(readings, key=lambda row: row["observed_date"]) if readings else None
        complete = _has_number(reading, "conversions", "conversions_value")
        if cell["provenance"] not in GRAIN_PROVENANCE[grain.counting]:
            # A label the pipeline never writes: never skipped as unavailable.
            differ(grain, cell, names, "provenance", cell["provenance"], "measured, carried or unavailable")
            continue
        if ds.ops:
            want, reason = resolved(cell, target, reading)
            if cell["provenance"] not in VALUE_PROVENANCE:
                number = (reading["conversions"], reading["conversions_value"]) if reason is None else None
                found = reason or ""
                if reason is not None and reading is not None:
                    found += f" (reading of {reading['observed_date'].isoformat()}, target {target.isoformat()})"
                allowed = frozenset({reason}) if reason else frozenset()
                if reason == GAP_EXCEEDED and reading is None and has_older_reading(cell["account_id"]):
                    allowed = allowed | {NO_OBSERVATION_YET}
                    undecided[0] += 1
                check_unavailable(grain, cell, names, ASSET_REASONS, frozenset(), number, allowed, found)
            elif reading is None:
                differ(grain, cell, names, "observation", cell["provenance"], "no reading")
            elif reason == OBSERVATION_WITHOUT_NUMBER:
                differ(grain, cell, names, "observation", cell["provenance"], OBSERVATION_WITHOUT_NUMBER)
            elif reason is not None:
                differ(grain, cell, names, "provenance", cell["provenance"], reason)
            elif cell["provenance"] != want:
                differ(grain, cell, names, "provenance", cell["provenance"],
                       f"{want} from the reading of {reading['observed_date'].isoformat()}")
            else:
                compare(grain, cell, [(reading["conversions"], reading["conversions_value"])], names)
            continue
        if cell["provenance"] not in VALUE_PROVENANCE:
            number = (reading["conversions"], reading["conversions_value"]) if complete else None
            possible: frozenset[str] = frozenset()
            found = "no reading"
            if reading is not None and not complete:
                # int_observation_cells.sql: a missing count or value is the
                # reason only where the reading would otherwise supply the
                # number; a seed reading is seed only, an older one a gap.
                observed = reading["observed_date"]
                gap = (target - observed).days
                seed = gap > 0 and first_snapshot(cell["account_id"]) == observed
                earlier = earlier_reason(cell, target)
                if earlier is not None:
                    found = f"a reading without a number on a cell that is {earlier}"
                elif gap == 0 or (gap <= 5 and not seed):
                    possible = frozenset({OBSERVATION_WITHOUT_NUMBER})
                elif seed:
                    found = f"the seed reading of {observed.isoformat()} without a number: seed only"
                else:
                    found = f"a reading of {observed.isoformat()}, {gap} days old, without a number: gap exceeded"
            if cell["unavailable_reason"] == NO_OBSERVATION_YET:
                # Without the run ledger a failed run's reading would count,
                # so the reason is not refuted.
                possible = possible | {NO_OBSERVATION_YET}
            check_unavailable(grain, cell, names, ASSET_REFUTABLE, ASSET_UNREFUTABLE, number, possible, found)
            continue
        if reading is None:
            differ(grain, cell, names, "observation", cell["provenance"], "no reading")
            continue
        if not complete:
            # The selected reading has no number: the cell is unavailable, and
            # an older reading is never read in its place.
            differ(grain, cell, names, "observation", cell["provenance"], OBSERVATION_WITHOUT_NUMBER)
            continue
        gap = (target - reading["observed_date"]).days
        if (gap == 0) != (cell["provenance"] == "measured") or gap > 5:
            differ(grain, cell, names, "provenance", cell["provenance"],
                   f"reading of {reading['observed_date'].isoformat()}")
            continue
        compare(grain, cell, [(reading["conversions"], reading["conversions_value"])], names)

    for grain_name, cells in rows_per_cell.items():
        for identity, rows in cells.items():
            side_tally(grain_name, "rows per cell", "compared")
            if rows > 1:
                side_tally(grain_name, "rows per cell", "differ")
                _, cell, names = cell_text[(grain_name, identity)]
                differences.append({"grain": grain_name, "basis": cell["metric_basis"],
                                    "cell": _key_text(identity, names), "metric": "rows per cell",
                                    "table": rows, "expected": 1})

    for grain_name, bases in counts.items():
        for basis, entry in bases.items():
            result.lines.append(f"{grain_name} {basis}: {entry['compared']} cells compared,"
                                f" {entry['skipped']} unavailable skipped, {entry['differ']} differ")
    for grain_name, bases in volume.items():
        for basis, entry in bases.items():
            result.lines.append(f"{grain_name} {basis} complete window rungs against the volume row:"
                                f" {entry['compared']} compared, {entry['left_out']} left out (capped or without"
                                f" an unknown-lag sum), {entry['differ']} differ")
    for grain_name, bases in named.items():
        for basis, entry in bases.items():
            result.lines.append(f"{grain_name} {basis} complete window rungs against the action's conversion"
                                f" row: {entry['compared']} compared, {entry['left_out']} left out (capped,"
                                f" without an unknown-lag sum, or without a conversion row holding a count"
                                f" and a value), {entry['differ']} differ")
    for grain_name, rows in underived.items():
        result.lines.append(f"{grain_name}: {rows} rows the raw data does not give, numbers not compared"
                            f" (check 8 fails them)")
    for grain_name, checks in side.items():
        entry = checks.get("rows per cell")
        if entry:
            result.lines.append(f"{grain_name} rows per cell: {entry['compared']} cells,"
                                f" {entry['differ']} with more than one row")
        entry = checks.get("unknown-lag sums")
        if entry:
            result.lines.append(f"{grain_name} unknown-lag sums against the raw lag rows: {entry['compared']}"
                                f" compared, {entry['differ']} differ")
    if undecided[0]:
        result.lines.append(f"asset cells of an account whose only successful readings precede the reporting"
                            f" window: {undecided[0]}, each allowed 'gap exceeded' or 'no observation yet'"
                            f" (the run's own window start decides, which the raw data does not hold)")
    if not ds.ops:
        result.lines.append("no ops dataset: the latest observation run of a day counts, succeeded or not;"
                            " the asset reasons 'no observation yet', 'capped by reporting window',"
                            " 'first snapshot unknown', 'before first snapshot', 'seed only' and"
                            " 'gap exceeded' are skipped")
    for diff in differences:
        result.lines.append(f"  {diff['grain']} {diff['cell']}: {diff['metric']} table {diff['table']},"
                            f" expected {diff['expected']}")
    if differences:
        result.status = "FAIL"
    result.data = {"grains": counts, "volume": volume, "action_totals": named, "side": side,
                   "differences": differences}
    return result


def check_published_as_of(source, ds, as_of: date, *, expected: date | None = None,
                          reporting_window_days: int = DEFAULT_REPORTING_WINDOW_DAYS,
                          expected_run_id: str | None = None) -> CheckResult:
    """The published generation: its tables, its days, its as_of and its run id.

    The publish step writes every table in one statement each, a window table
    from as_of minus the reporting window to the day before as_of and a
    snapshot table on the as_of day, with one as_of and one run id on every
    row. So every published table exists, every row of a window table is
    dated inside that window and every row of a snapshot table on as_of, every
    row carries an as_of and a run id, every table holds one as_of, the same
    in all of them, and one run id, the same in all of them. With ``expected``
    (--as-of) the as_of must equal that day, with ``expected_run_id``
    (--expect-run-id) the run id must be that one.
    """
    result = CheckResult(9, "published_as_of", "PASS")
    tables: dict[str, Any] = {}
    failures: list[str] = []
    run_ids: set[str] = set()
    first_day, last_day = as_of - timedelta(days=reporting_window_days), as_of - timedelta(days=1)
    for table in PUBLISHED_TABLES:
        if not source.exists(ds.reporting, table):
            failures.append(f"{table}: missing")
            continue
        ref = source.ref(ds.reporting, table)
        day = _day_column(table)
        low, high = (as_of, as_of) if table in SNAPSHOT_TABLES else (first_day, last_day)
        row = source.query(
            f"SELECT MIN(as_of) AS low, MAX(as_of) AS high, COUNT(*) AS row_count, COUNT(as_of) AS as_of_rows,"
            f" COUNT(run_id) AS run_rows, COUNT(DISTINCT run_id) AS runs, MIN(run_id) AS run,"
            f" SUM(CASE WHEN {day} IS NULL OR {day} < {_sql_date(low)} OR {day} > {_sql_date(high)}"
            f" THEN 1 ELSE 0 END) AS outside, MIN({day}) AS first_day, MAX({day}) AS last_day FROM {ref}")[0]
        if not row["row_count"]:
            continue
        rows = int(row["row_count"])
        entry = {"low": row["low"], "high": row["high"], "rows": rows, "without_as_of": rows - int(row["as_of_rows"]),
                 "without_run_id": rows - int(row["run_rows"]), "run_ids": int(row["runs"]),
                 "outside_window": int(row["outside"] or 0)}
        tables[table] = entry
        if row["low"] != as_of or row["high"] != as_of:
            failures.append(f"{table}: as_of {_plain(row['low'])} to {_plain(row['high'])}, the published"
                            f" window's as_of is {as_of.isoformat()}")
        if entry["without_as_of"]:
            failures.append(f"{table}: {entry['without_as_of']} rows without an as_of")
        if entry["without_run_id"]:
            failures.append(f"{table}: {entry['without_run_id']} rows without a run_id")
        if entry["run_ids"] > 1:
            failures.append(f"{table}: {entry['run_ids']} run ids, one publish writes one")
        elif row["run"] is not None:
            run_ids.add(row["run"])
        if entry["outside_window"] and table in SNAPSHOT_TABLES:
            failures.append(f"{table}: {entry['outside_window']} rows of another snapshot than"
                            f" {as_of.isoformat()} (or without a date); the table holds"
                            f" {_plain(row['first_day'])} to {_plain(row['last_day'])}")
        elif entry["outside_window"]:
            failures.append(f"{table}: {entry['outside_window']} rows dated outside the published window"
                            f" {first_day.isoformat()} to {last_day.isoformat()} (or without a date); the table"
                            f" holds {_plain(row['first_day'])} to {_plain(row['last_day'])}")
    if len(run_ids) > 1:
        failures.append(f"the published tables name {len(run_ids)} runs ({', '.join(sorted(run_ids))}),"
                        f" one publish writes them all")
    result.lines.append(f"published as_of {as_of.isoformat()} (read from performance_campaign);"
                        f" {len(tables)} published tables read; published window {first_day.isoformat()} to"
                        f" {last_day.isoformat()} ({reporting_window_days} days)")
    if expected is not None:
        result.lines.append(f"--as-of {expected.isoformat()}")
        if expected != as_of:
            failures.append(f"published as_of {as_of.isoformat()}, --as-of {expected.isoformat()}")
    if expected_run_id is not None:
        result.lines.append(f"--expect-run-id {expected_run_id}")
        other = sorted(run for run in run_ids if run != expected_run_id)
        if other or not run_ids:
            failures.append(f"the published tables name {', '.join(other) or 'no run'},"
                            f" --expect-run-id {expected_run_id}")
    for failure in failures:
        result.lines.append(f"  {failure}")
    if failures:
        result.status = "FAIL"
    result.data = {"as_of": as_of.isoformat(), "expected": _plain(expected), "expected_run_id": expected_run_id,
                   "tables": tables, "run_ids": sorted(run_ids), "failures": failures}
    return result


WINDOW_COLUMNS = ("window_days", "window_provenance", "is_window_rung")


def check_cohort_rows(source, ds, start, end, as_of, ages=DEFAULT_AGES, *, examples,
                      reporting_window_days: int = DEFAULT_REPORTING_WINDOW_DAYS, raw: _Raw | None = None
                      ) -> CheckResult:
    """The cohort rows themselves, and their window columns, against what the
    raw data and the config give.

    The rows: every row int_lag_prefix.sql, int_observation_cells.sql and the
    publish step give (every key on a basis, every configured age up to the
    key's window and the reporting window and the window rung, before they
    are due at the lag grains; asset rows once their reading is due; named
    actions included, keys without cost included) is published, and no other
    row is. The window comes from the settings snapshots by the rules of
    int_lookback_windows.sql: a named action's from the settings in force
    after the click (``_Settings.window``), an aggregate key's from the
    actions in its lag rows or the account day's window. window_days,
    window_provenance and is_window_rung equal what it gives.

    The settings snapshots are the pipeline's stored ones when the marts
    dataset holds them; without them each day is read from the latest raw
    loads.
    """
    result = CheckResult(8, "cohort_rows", "PASS")
    raw = raw or _Raw(source, ds, start, end, as_of, ages, reporting_window_days)
    dates = f"BETWEEN {_sql_date(start)} AND {_sql_date(end)}"
    counts: dict[str, dict[str, Counter]] = {}
    differences: list[dict[str, Any]] = []

    def note(grain: str, column: str, outcome: str) -> None:
        counts.setdefault(grain, {}).setdefault(column, Counter())[outcome] += 1

    def differ(grain: Grain, cell: dict, names: Sequence[str], column: str, table: Any, expected: Any) -> None:
        note(grain.name, column, "differ")
        differences.append({"grain": grain.name, "cell": _key_text(tuple(cell[n] for n in names), names),
                            "column": column, "table": _plain(table), "expected": _plain(expected)})

    for grain in GRAINS:
        keys = ", ".join(grain.keys)
        names = ("click_date", *grain.keys, "metric_basis", "conversion_action_resource_name", "cohort_day")
        expected = raw.asset_expected() if grain.counting == "arp_calendar" else raw.lag_expected(grain)
        published: set[tuple] = set()
        for cell in source.query(
            f"SELECT click_date, {keys}, metric_basis, conversion_action_resource_name, cohort_day,"
            f" {', '.join(WINDOW_COLUMNS)} FROM {source.ref(ds.reporting, grain.cohort)} WHERE click_date {dates}"
        ):
            identity = tuple(cell[n] for n in names)
            published.add(identity)
            want = expected.get(identity)
            note(grain.name, "rows", "compared")
            if want is None:
                differ(grain, cell, names, "rows", "published", "no row: the raw data and the config give none")
                continue
            for column in WINDOW_COLUMNS:
                note(grain.name, column, "compared")
                if cell[column] != getattr(want, column):
                    differ(grain, cell, names, column, cell[column], getattr(want, column))
        for identity, want in expected.items():
            if identity in published:
                continue
            if not want.required:
                note(grain.name, "rows", "not required: the run ledger decides")
                continue
            differ(grain, dict(zip(names, identity)), names, "rows", "missing", "a row")
    for grain_name, columns in counts.items():
        parts = []
        for column, tally in columns.items():
            text = f"{column} {tally['compared']} compared, {tally['differ']} differ"
            text += "".join(f", {n} {reason}" for reason, n in tally.items() if reason not in ("compared", "differ"))
            parts.append(text)
        result.lines.append(f"{grain_name}: " + "; ".join(parts))
    result.lines += raw.describe()
    if not ds.ops:
        result.lines.append("no ops dataset: asset rows on a reading not yet due by as_of and asset age 0 rows"
                            " are not required")
    result.lines.append("rows the raw data does not give are judged here; check 7 leaves their numbers out")
    listed: Counter = Counter()
    for diff in differences:
        key = (diff["grain"], diff["column"])
        listed[key] += 1
        if listed[key] <= examples:
            result.lines.append(f"  {diff['grain']} {diff['cell']}: {diff['column']} table {diff['table']},"
                                f" expected {diff['expected']}")
    for (grain_name, column), total in listed.items():
        if total > examples:
            result.lines.append(f"  {grain_name} {column}: {total - examples} more differences")
    if differences:
        result.status = "FAIL"
    result.data = {"grains": {g: {c: dict(t) for c, t in cols.items()} for g, cols in counts.items()},
                   "differences": differences}
    return result


# ---------------------------------------------------------- export parsing

EXPORT_METRICS = {
    "cost": "cost",
    "clicks": "clicks",
    "impr.": "impressions",
    "impressions": "impressions",
    "conversions": "conversions",
    "conv.": "conversions",
    "conv. value": "conversions_value",
    "conversion value": "conversions_value",
    "all conv.": "all_conversions",
    "all conversions": "all_conversions",
    "all conv. value": "all_conversions_value",
    "all conversion value": "all_conversions_value",
}
_DATE_FORMATS = ("%Y-%m-%d", "%a, %b %d, %Y", "%A, %B %d, %Y", "%b %d, %Y", "%B %d, %Y", "%d %b %Y",
                 "%d %B %Y", "%b %d %Y")
_RANGE_SPLIT = re.compile(r"\s+[-\u2013\u2014]\s+")


@dataclass
class ExportRow:
    campaign: str | None
    currency: str | None
    start: date
    end: date
    metrics: dict[str, Decimal]

    @property
    def bucket(self) -> str:
        if self.start == self.end:
            return self.start.isoformat()
        return f"{self.start.isoformat()}..{self.end.isoformat()}"


@dataclass
class Export:
    path: Path
    shape: str  # series, total, week, day
    range_start: date | None
    range_end: date | None
    rows: list[ExportRow]
    skipped: list[str]


def parse_date(text: str) -> date | None:
    value = text.strip().strip('"')
    for fmt in _DATE_FORMATS:
        try:
            return datetime.strptime(value, fmt).date()
        except ValueError:
            continue
    return None


def parse_number(text: str | None) -> Decimal | None:
    if text is None:
        return None
    value = text.strip().replace("\u00a0", "").replace(" ", "")
    if value in ("", "--", "-"):
        return None
    value = value.replace(",", "").replace("%", "")
    value = re.sub(r"[^0-9.\-]", "", value)
    if value in ("", "-", "."):
        return None
    try:
        return Decimal(value)
    except InvalidOperation:
        return None


def _decode(path: Path) -> str:
    data = path.read_bytes()
    if data[:2] in (b"\xff\xfe", b"\xfe\xff"):
        return data.decode("utf-16")
    return data.decode("utf-8-sig")


def _is_summary_label(text: str) -> bool:
    label = text.strip().lower()
    return label == "total" or label.startswith("total:")


def parse_export(path: Path | str) -> Export:
    """Parse a Google Ads UI export: a time series, or a campaign report by range, week or day."""
    path = Path(path)
    text = _decode(path)
    first_lines = text.splitlines()[:5]
    # The tab-separated export still quotes its date-range line with commas inside.
    delimiter = "\t" if any("\t" in line for line in first_lines) else ","
    rows = [row for row in csv.reader(io.StringIO(text), delimiter=delimiter)]
    range_start = range_end = None
    header_index = None
    for index, row in enumerate(rows[:10]):
        cells = [c.strip() for c in row]
        if not any(cells):
            continue
        if len([c for c in cells if c]) == 1:
            parts = _RANGE_SPLIT.split(cells[0])
            if len(parts) == 2 and parse_date(parts[0]) and parse_date(parts[1]):
                range_start, range_end = parse_date(parts[0]), parse_date(parts[1])
                continue
            single = parse_date(cells[0])
            if single:
                range_start = range_end = single
            continue
        lowered = [c.lower() for c in cells]
        if any(c in EXPORT_METRICS for c in lowered) and (lowered[0] in ("date", "day", "week") or "campaign" in lowered):
            header_index = index
            break
    if header_index is None:
        raise ValueError(f"{path.name}: no header row with a date or campaign column and a metric")
    header = [c.strip().lower() for c in rows[header_index]]
    first = header[0]
    if first == "week":
        shape = "week"
    elif first == "day" or (first == "date" and "campaign" in header):
        shape = "day"
    elif first == "date":
        shape = "series"
    else:
        shape = "total"
    if shape == "total" and range_start is None:
        raise ValueError(f"{path.name}: a campaign report without a date-range line")
    column = {name: i for i, name in enumerate(header)}
    metric_columns = {EXPORT_METRICS[name]: i for name, i in column.items() if name in EXPORT_METRICS}
    parsed: list[ExportRow] = []
    skipped: list[str] = []
    for row in rows[header_index + 1:]:
        cells = [c.strip() for c in row]
        if not any(cells):
            continue
        # Google writes a summary row's label ("Total: Campaigns", "Total:
        # Account") in a column up to the campaign column: the date column,
        # the status column or the campaign column itself. A campaign named
        # "Total Sales" is a campaign; one whose own name starts with "Total:"
        # reads as a summary row and is skipped.
        if any(_is_summary_label(label) for label in cells[:column.get("campaign", 0) + 1]):
            continue

        def cell(name: str) -> str | None:
            i = column.get(name)
            return cells[i] if i is not None and i < len(cells) else None

        campaign = cell("campaign")
        if shape != "series" and (not campaign or campaign == "--"):
            continue
        campaign_type = cell("campaign type")
        if campaign_type is not None and campaign_type.lower() != "performance max":
            skipped.append(f"{campaign} ({campaign_type})")
            continue
        if shape == "total":
            start, end = range_start, range_end
        else:
            day = parse_date(cells[0])
            if day is None:
                continue
            if shape == "week":
                start, end = day, day + timedelta(days=6)
                if range_start:
                    start = max(start, range_start)
                if range_end:
                    end = min(end, range_end)
            else:
                start = end = day
        metrics = {}
        for metric, i in metric_columns.items():
            value = parse_number(cells[i]) if i < len(cells) else None
            if value is not None:
                metrics[metric] = value
        parsed.append(ExportRow(campaign if shape != "series" else None, cell("currency code"), start, end,
                                metrics))
    return Export(path, shape, range_start, range_end, parsed, sorted(set(skipped)))


def _decimal(value: Any) -> Decimal:
    return Decimal(repr(value) if isinstance(value, float) else str(value))


def _export_step(export_value: Decimal) -> Decimal:
    """One unit of the last decimal the export writes: 0.001 for 1.234, 1 for 1500."""
    return Decimal(1).scaleb(min(export_value.as_tuple().exponent, 0))


def shown_equal(export_value: Decimal, table_value: Any, metric: str) -> bool:
    """Compare at the precision the export shows.

    Counts (clicks, impressions) are exact. Every other figure is the table
    value rounded half up to as many decimals as the exported figure is
    written with: 1.234 is compared to three decimals, 12.50 to two.
    """
    if table_value is None:
        return False
    table = _decimal(table_value)
    if metric in COUNT_METRICS:
        return table == export_value
    return table.quantize(_export_step(export_value), ROUND_HALF_UP) == export_value


def _shown(value: Any, metric: str, export_value: Decimal | None = None) -> str:
    if value is None:
        return "NULL"
    table = _decimal(value)
    if metric in COUNT_METRICS:
        return str(table.quantize(Decimal(1))) if table == table.to_integral_value() else str(table)
    step = _export_step(export_value) if export_value is not None else Decimal("0.01")
    return str(table.quantize(step, ROUND_HALF_UP))


def check_gads(source, ds, exports: Sequence[Path], window: tuple[date, date], *,
               series_campaign: str | None, examples: int) -> CheckResult:
    result = CheckResult(6, "gads", "PASS")
    if not exports:
        result.status = "SKIP"
        result.lines.append("no export given (--gads)")
        return result
    parsed = [parse_export(p) for p in exports]
    days = [d for e in parsed for r in e.rows for d in (r.start, r.end)]
    days += [d for e in parsed for d in (e.range_start, e.range_end) if d]
    if not days:
        # An export given and nothing compared proves nothing.
        result.status = "FAIL"
        result.lines.append("the exports hold no rows: nothing compared")
        result.data = {"files": []}
        return result
    first, last = min(days), max(days)
    metrics_sql = ", ".join(f"SUM({column}) AS {metric}" for metric, column in RAW_METRICS.items())
    rows = source.query(
        f"SELECT date, campaign_name, currency_code, {metrics_sql}"
        f" FROM {source.ref(ds.reporting, 'performance_campaign')}"
        f" WHERE metric_basis = 'NETWORK' AND date BETWEEN {_sql_date(first)} AND {_sql_date(last)}"
        f" GROUP BY date, campaign_name, currency_code"
    )
    table: dict[tuple[str, date], dict[str, Any]] = {}
    currencies: dict[str, set[str]] = defaultdict(set)
    for row in rows:
        entry = table.setdefault((row["campaign_name"], row["date"]), defaultdict(lambda: None))
        for metric in RAW_METRICS:
            if row[metric] is not None:
                entry[metric] = (entry[metric] or 0) + row[metric]
        if row["currency_code"]:
            currencies[row["campaign_name"]].add(row["currency_code"])
    published_start, published_end = window

    def table_sum(campaign: str | None, start: date, end: date, metric: str) -> Any:
        """Sum over networks and days; a campaign without rows in the bucket counts as zero."""
        total: Any = 0
        for (name, day), entry in table.items():
            if start <= day <= end and (campaign is None or name == campaign) and entry[metric] is not None:
                total += entry[metric]
        return total

    files = []
    for export in parsed:
        differences: list[dict[str, str]] = []
        not_covered: list[str] = []
        compared = figures = 0
        for row in export.rows:
            campaign = row.campaign if export.shape != "series" else series_campaign
            if row.start < published_start or row.end > published_end:
                not_covered.append(row.bucket)
                continue
            compared += 1
            if row.currency and campaign and currencies.get(campaign) and currencies[campaign] != {row.currency}:
                differences.append({"bucket": row.bucket, "campaign": campaign or "(all)",
                                    "metric": "currency_code", "export": row.currency,
                                    "table": ",".join(sorted(currencies[campaign]))})
            for metric, value in row.metrics.items():
                figures += 1
                table_value = table_sum(campaign, row.start, row.end, metric)
                if not shown_equal(value, table_value, metric):
                    differences.append({"bucket": row.bucket, "campaign": campaign or "(all)", "metric": metric,
                                        "export": str(value), "table": _shown(table_value, metric, value)})
        if export.shape != "series":
            exported_names = {r.campaign for r in export.rows} | {s.rsplit(" (", 1)[0] for s in export.skipped}
            for name in sorted({n for n, _ in table} - exported_names, key=str):
                lo = max(export.range_start or first, published_start)
                hi = min(export.range_end or last, published_end)
                cost = table_sum(name, lo, hi, "cost")
                if cost:
                    differences.append({"bucket": f"{lo.isoformat()}..{hi.isoformat()}", "campaign": name,
                                        "metric": "campaign absent from export", "export": "",
                                        "table": _shown(cost, "cost")})
        files.append({"path": export.path.name, "shape": export.shape,
                      "range": [_plain(export.range_start), _plain(export.range_end)],
                      "rows": len(export.rows), "compared_rows": compared, "compared_figures": figures,
                      "not_covered": not_covered, "skipped_campaigns": export.skipped,
                      "differences": differences})
        scope = f" campaign {series_campaign!r}" if export.shape == "series" and series_campaign else ""
        result.lines.append(
            f"{export.path.name}: {export.shape}{scope}, {len(export.rows)} rows, {compared} compared,"
            f" {len(not_covered)} outside the published window, {len(differences)} differences")
        if export.shape == "series" and not series_campaign:
            result.lines.append("  a time series names no campaign: compared with all campaigns in the table")
        for item in export.skipped:
            result.lines.append(f"  skipped (not Performance Max): {item}")
        if not_covered:
            result.lines.append(f"  not covered: {', '.join(not_covered[:examples])}"
                                + (" ..." if len(not_covered) > examples else ""))
        for diff in differences:
            result.lines.append(f"  {diff['bucket']} {diff['campaign']} {diff['metric']}: export {diff['export']},"
                                f" table {diff['table']}")
        if not figures:
            # A file that adds no figure inside the published days proves
            # nothing about them; its coverage line above says why.
            result.lines.append("  no figure inside the published days: nothing compared")
        if differences or not figures:
            result.status = "FAIL"
    result.data = {"files": files}
    return result


# ---------------------------------------------------------------- runner


# ------------------------------------------------------- the breakdown reports
#
# Briefed from Google's reports, not from the mart SQL. A breakdown table is
# the covered raw load of its report (the rows of the run its coverage row
# names), summed by every dimension Google returned; the approval table is a
# walk over the raw link snapshots on the complete days.

BREAKDOWN_COVERAGE = "breakdown_coverage"
LINK_TABLE = "entities_asset_group_asset"
COUNTRY_LIST_TABLE = "entities_geo_target_country"
LISTING_GROUP_TABLE = "entities_listing_group_filter"
ASSET_GROUP_ENTITY_TABLE = "entities_asset_group"
ASSET_ENTITY_TABLE = "entities_asset"
UNIT_TYPES = frozenset({"UNIT_INCLUDED", "UNIT_EXCLUDED"})
SEVEN_MEASURES = ("impressions", "clicks", "cost", "conversions", "conversions_value",
                  "all_conversions", "all_conversions_value")
EXACT_MEASURES = frozenset({"impressions", "clicks"})
APPROVAL_STATUSES = ("primary_status", "policy_approval_status", "policy_review_status")
APPROVAL_KEY = ("account_id", "campaign_id", "asset_group_id", "asset_id", "field_type")


def _shopping_leaf(row: dict) -> bool:
    """The rows product_groups publishes: a unit of the Shopping source."""
    return row.get("listing_group_type") in UNIT_TYPES and row.get("listing_source") == "SHOPPING"


@dataclass(frozen=True)
class TableContract:
    """One published breakdown table as Google's report defines it: the raw
    table it comes from, its key (every returned dimension), its measures,
    which raw rows it publishes and which attributes it derives."""

    table: str
    raw: str
    keys: tuple[str, ...]
    measures: tuple[str, ...]
    eligible: Any = None
    attributes: tuple[str, ...] = ("campaign_name", "campaign_status", "attribute_provenance")


_ON_DAY = ("date", "account_id", "campaign_id", "ad_network_type")
# The campaign as of the day with its provenance, and the account currency of
# the day on a table with cost.
_CAMPAIGN = ("campaign_name", "campaign_status", "attribute_provenance")
_WITH_COST = _CAMPAIGN + ("currency_code",)
PRODUCT_DIMENSIONS = ("product_merchant_id", "product_channel", "product_language",
                      "product_feed_label", "product_item_id", "product_title", "product_brand",
                      "product_type_l1", "product_type_l2", "product_type_l3", "product_type_l4",
                      "product_type_l5")
TABLE_CONTRACTS: dict[str, TableContract] = {
    "placements": TableContract(
        "placements", "breakdown_placement",
        _ON_DAY + ("placement_type", "placement", "display_name", "target_url"), ("impressions",)),
    "search_terms": TableContract(
        "search_terms", "breakdown_search_term", _ON_DAY + ("search_term",), SEVEN_MEASURES,
        attributes=_WITH_COST),
    "countries": TableContract(
        "countries", "breakdown_country", _ON_DAY + ("country_criterion_id", "location_targeted"),
        SEVEN_MEASURES, attributes=_WITH_COST + ("country_code", "country_name")),
    "products": TableContract(
        "products", "breakdown_product", _ON_DAY + PRODUCT_DIMENSIONS, SEVEN_MEASURES,
        attributes=_WITH_COST),
    "product_groups": TableContract(
        "product_groups", "breakdown_product_group",
        ("date", "account_id", "campaign_id", "asset_group_id", "ad_network_type",
         "listing_group_filter_id", "listing_group_type", "listing_source"),
        SEVEN_MEASURES, _shopping_leaf,
        _WITH_COST + ("asset_group_name", "asset_group_provenance", "listing_group_path", "is_root",
                      "listing_group_provenance")),
}
# The tables whose cost Google's own report relates to the campaign's: the
# bound is listed for them. Placements report impressions only.
COST_BOUND_TABLES = ("search_terms", "countries", "products", "product_groups")


def _list_found(lines: list[str], found: dict[str, list[str]], examples: int) -> dict[str, int]:
    """Append each kind of failure with its count and first examples; return the counts."""
    for kind, items in found.items():
        lines.append(f"  {kind}: {len(items)}")
        lines += [f"    {item}" for item in items[:examples]]
    return {kind: len(items) for kind, items in found.items()}


def _published_days(as_of: date, reporting_window_days: int) -> list[date]:
    first = as_of - timedelta(days=reporting_window_days)
    return [first + timedelta(days=n) for n in range(reporting_window_days)]


def _sum_present(values: Iterable[Any]) -> Any:
    """SUM as SQL computes it: NULL rows are skipped, and no value is NULL."""
    present = [v for v in values if v is not None]
    return sum(present) if present else None


def _micros(cost: Any) -> Any:
    """A published NUMERIC cost in whole micros, or the exact Decimal when it is not whole."""
    if cost is None:
        return None
    micros = Decimal(str(cost)) * 1_000_000
    return int(micros) if micros == micros.to_integral_value() else micros


def _latest_rows(rows: Iterable[dict], key: Sequence[str]) -> list[dict]:
    """The newest load of each key, as raw_latest keeps it."""
    newest: dict[tuple, dict] = {}
    for row in rows:
        k = tuple(row.get(c) for c in key)
        if k not in newest or _load_key(row) > _load_key(newest[k]):
            newest[k] = row
    return list(newest.values())


class _Complete:
    """The complete snapshot days up to as_of, with the run each day's marker
    names: from int_complete_snapshot_days of --marts-dataset when it has
    one, else by the pack's rule from the raw customer and campaign loads."""

    def __init__(self, source: Any, ds: Datasets, as_of: date) -> None:
        self.marker: dict[tuple[Any, date], Any] = {}
        if ds.marts and source.has_table(ds.marts, COMPLETE_DAYS_TABLE):
            self.origin = f"{ds.marts}.{COMPLETE_DAYS_TABLE}"
            for row in source.query(
                    f"SELECT account_id, snapshot_date, source_run_id"
                    f" FROM {source.ref(ds.marts, COMPLETE_DAYS_TABLE)}"
                    f" WHERE snapshot_date <= {_sql_date(as_of)}"):
                self.marker[(row["account_id"], row["snapshot_date"])] = row["source_run_id"]
            return
        self.origin = "the raw customer and campaign loads"
        entities = _RawEntities.read(source, ds, as_of)
        for day_key, customers in (entities.customers or {}).items():
            if _complete_by_rule(customers, (entities.campaigns or {}).get(day_key, [])):
                self.marker[day_key] = max(customers, key=_load_key)["run_id"]

    def days(self, account: Any) -> list[date]:
        return sorted(day for acct, day in self.marker if acct == account)


class _History:
    """One entity table's snapshots on complete days up to as_of, as its int
    entity table keeps them: each day's newest load, and, given ``removed``,
    a tombstone on the next complete day after a day the entity was seen on
    when that day does not hold it. ``first_seen`` is the first day each
    entity was seen on, which decides the provenance 'assumed-current'."""

    def __init__(self, source: Any, ds: Datasets, as_of: date, complete: "_Complete", table: str,
                 key: Sequence[str], value: Any, removed: Any = None) -> None:
        self.snapshots: dict[tuple, list[tuple[date, Any]]] = defaultdict(list)
        self.first_seen: dict[tuple, date] = {}
        if not source.has_table(ds.raw, table):
            return
        rows = _latest_rows(source.query(
            f"SELECT * FROM {source.ref(ds.raw, table)} WHERE snapshot_date <= {_sql_date(as_of)}"),
            ("snapshot_date", *key))
        seen: dict[tuple, set[date]] = defaultdict(set)
        for row in rows:
            if (row["account_id"], row["snapshot_date"]) not in complete.marker:
                continue
            entity = tuple(row.get(c) for c in key)
            seen[entity].add(row["snapshot_date"])
            self.snapshots[entity].append((row["snapshot_date"], value(row)))
        for entity, days in seen.items():
            self.first_seen[entity] = min(days)
            if removed is None:
                continue
            complete_days = complete.days(entity[0])
            for day in days:
                later = [d for d in complete_days if d > day]
                if later and later[0] not in days:
                    self.snapshots[entity].append((later[0], removed))

    def on(self, entity: tuple, day: date) -> Any:
        """The snapshot of exactly that day, or None."""
        return next((value for d, value in self.snapshots.get(entity, []) if d == day), None)


def _provenance(picked: Any, provenance: str, day: date, first_seen: date | None) -> str:
    """The provenance of an attribute picked as of the day: unavailable without
    a snapshot, assumed-current from a snapshot after the day, else the
    snapshot's own."""
    if picked is None:
        return "unavailable"
    if first_seen is not None and day < first_seen:
        return "assumed-current"
    return provenance


def _as_of_pick(snapshots: Sequence[tuple[date, Any]], day: date, as_of: date) -> Any:
    """The pack's order: the newest snapshot at or before the day, else the
    earliest later one, never one after as_of; None without one."""
    dated = _as_of_pick_dated(snapshots, day, as_of)
    return dated[1] if dated is not None else None


def _as_of_pick_dated(snapshots: Sequence[tuple[date, Any]], day: date,
                      as_of: date) -> tuple[date, Any] | None:
    """_as_of_pick with the day of the snapshot it picked."""
    usable = [(d, v) for d, v in snapshots if d <= as_of]
    before = [(d, v) for d, v in usable if d <= day]
    if before:
        return max(before, key=lambda item: item[0])
    after = [(d, v) for d, v in usable if d > day]
    return min(after, key=lambda item: item[0]) if after else None


def _carried(provenance: str | None, picked_on: date | None, day: date) -> str | None:
    """An observation of an earlier snapshot than the day is carried."""
    if provenance == "observed" and picked_on is not None and picked_on < day:
        return "carried"
    return provenance


class _Attributes:
    """What a published breakdown row derives, read from raw: the campaign's
    name, status and provenance as of the day (a campaign gone on a complete
    day reads as removed, as the entity table writes it), the account currency
    as of the day, the country code and name from the account's country list
    of as_of, and for a listing group its asset group's name and the node's
    path and root flag as of the day, each with its provenance (removed nodes
    are skipped: a removed node keeps its last path)."""

    def __init__(self, source: Any, ds: Datasets, as_of: date, complete: _Complete,
                 tables: Iterable[str]) -> None:
        self.as_of = as_of
        self._picked: dict[tuple, Any] = {}
        self.countries: dict[tuple, tuple] = {}
        tables = set(tables)
        self.campaigns = _History(
            source, ds, as_of, complete, CAMPAIGN_ENTITY_TABLE, ("account_id", "campaign_id"),
            lambda row: (row.get("campaign_name"), row.get("status"), "observed"),
            (None, "REMOVED", "inferred-removed"))
        self.customers = _History(
            source, ds, as_of, complete, CUSTOMER_TABLE, ("account_id",),
            lambda row: row.get("currency_code")) if tables & set(COST_BOUND_TABLES) else None
        self.asset_groups = _History(
            source, ds, as_of, complete, ASSET_GROUP_ENTITY_TABLE,
            ("account_id", "campaign_id", "asset_group_id"),
            lambda row: (row.get("asset_group_name"), "observed"),
            (None, "inferred-removed")) if "product_groups" in tables else None
        self.nodes = _History(
            source, ds, as_of, complete, LISTING_GROUP_TABLE,
            ("account_id", "asset_group_id", "listing_group_filter_id"),
            lambda row: (_listing_group_path(row.get("path_dimensions")),
                         row.get("parent_listing_group_filter") is None)) if "product_groups" in tables else None
        if "countries" in tables and source.has_table(ds.raw, COUNTRY_LIST_TABLE):
            for row in _latest_rows(source.query(
                    f"SELECT * FROM {source.ref(ds.raw, COUNTRY_LIST_TABLE)}"
                    f" WHERE snapshot_date = {_sql_date(as_of)}"),
                    ("snapshot_date", "account_id", "country_criterion_id")):
                self.countries[(row["account_id"], row["country_criterion_id"])] = (
                    row.get("country_code"), row.get("country_name"))

    def _pick_dated(self, history: _History, key: tuple, day: date) -> tuple[date, Any] | None:
        """_as_of_pick_dated of one key and day, worked out once: many rows share them."""
        if (id(history), key, day) not in self._picked:
            self._picked[(id(history), key, day)] = _as_of_pick_dated(
                history.snapshots.get(key, []), day, self.as_of)
        return self._picked[(id(history), key, day)]

    def _pick(self, history: _History, key: tuple, day: date) -> Any:
        dated = self._pick_dated(history, key, day)
        return dated[1] if dated is not None else None

    def expected(self, contract: TableContract, row: dict) -> dict[str, Any]:
        day = row["date"]
        campaign = (row["account_id"], row["campaign_id"])
        # A campaign name of an earlier snapshot than the day's is carried,
        # as the breakdown marts label it; a removal keeps its own label.
        campaign_on, picked = self._pick_dated(self.campaigns, campaign, day) or (None, None)
        name, status, provenance = picked or (None, None, None)
        out = {"campaign_name": name, "campaign_status": status,
               "attribute_provenance": _carried(
                   _provenance(picked, provenance, day, self.campaigns.first_seen.get(campaign)),
                   campaign_on, day)}
        if "currency_code" in contract.attributes:
            out["currency_code"] = self._pick(self.customers, (row["account_id"],), day)
        if contract.table == "countries":
            code, country = self.countries.get(
                (row["account_id"], row["country_criterion_id"]), (None, None))
            out.update(country_code=code, country_name=country)
        if contract.table == "product_groups":
            # A name or path taken from an earlier snapshot than the day's is
            # carried; a removal and a later snapshot keep their own labels.
            group = (row["account_id"], row["campaign_id"], row["asset_group_id"])
            group_on, picked = self._pick_dated(self.asset_groups, group, day) or (None, None)
            group_name, group_provenance = picked or (None, None)
            node = (row["account_id"], row["asset_group_id"], row["listing_group_filter_id"])
            node_on, node_picked = self._pick_dated(self.nodes, node, day) or (None, None)
            path, root = node_picked or (None, None)
            out.update(asset_group_name=group_name,
                       asset_group_provenance=_carried(
                           _provenance(picked, group_provenance, day,
                                       self.asset_groups.first_seen.get(group)), group_on, day),
                       listing_group_path=path, is_root=root,
                       listing_group_provenance=_carried(
                           _provenance(node_picked, "observed", day,
                                       self.nodes.first_seen.get(node)), node_on, day))
        return out


def _listing_group_path(dimensions: Any) -> str:
    """The path text of a node, in Google's order: each dimension with its
    level or index, and `everything else` for the node no sibling names."""
    if isinstance(dimensions, str):
        dimensions = json.loads(dimensions)
    parts = []
    for d in sorted(dimensions or [], key=lambda d: d.get("position") or 0):
        if d.get("dimension") is None:
            continue
        label = d["dimension"]
        for extra in (d.get("level"), d.get("attribute_index")):
            if extra is not None:
                label += f" {extra}"
        value = "everything else" if d.get("is_everything_else") else (d.get("value") or "")
        parts.append(f"{label}: {value}")
    return " > ".join(parts)


class _Covered:
    """The coverage of the published window and the raw rows of each
    breakdown table in it."""

    def __init__(self, source: Any, ds: Datasets, days: Sequence[date]) -> None:
        self.days = list(days)
        low, high = _sql_date(self.days[0]), _sql_date(self.days[-1])
        self.findings: tuple | None = None
        self.rows: dict[tuple, list[dict]] = defaultdict(list)
        self.present = source.has_table(ds.raw, BREAKDOWN_COVERAGE)
        if self.present:
            for row in source.query(
                    f"SELECT table_name, account_id, date, run_id, row_count"
                    f" FROM {source.ref(ds.raw, BREAKDOWN_COVERAGE)}"
                    f" WHERE date BETWEEN {low} AND {high}"):
                self.rows[(row["table_name"], row["account_id"], row["date"])].append(row)
        self.raw: dict[str, list[dict]] = {}
        # A raw table the reader cannot find is an input that is missing, not
        # a table without rows: the checks report it.
        self.absent = [contract.raw for contract in TABLE_CONTRACTS.values()
                       if not source.has_table(ds.raw, contract.raw)]
        for contract in TABLE_CONTRACTS.values():
            columns = dict.fromkeys((*contract.keys, *("cost_micros" if m == "cost" else m
                                                        for m in contract.measures), "run_id"))
            self.raw[contract.raw] = source.query(
                f"SELECT {', '.join(columns)} FROM {source.ref(ds.raw, contract.raw)}"
                f" WHERE date BETWEEN {low} AND {high}"
            ) if source.has_table(ds.raw, contract.raw) else []

    def run(self, table: str, account: Any, day: date) -> Any:
        rows = self.rows.get((table, account, day), [])
        return rows[0]["run_id"] if len(rows) == 1 else None

    def uncovered(self, contract: TableContract) -> int:
        """Raw rows of the window that no single coverage row of their run counts."""
        return sum(1 for row in self.raw[contract.raw]
                   if row["run_id"] is None
                   or row["run_id"] != self.run(contract.raw, row["account_id"], row["date"]))

    def covered(self, contract: TableContract) -> list[dict]:
        """The raw rows of the covered load that the table publishes."""
        rows = [row for row in self.raw[contract.raw]
                if row["run_id"] is not None
                and row["run_id"] == self.run(contract.raw, row["account_id"], row["date"])]
        return [row for row in rows if contract.eligible is None or contract.eligible(row)]


def _expected_accounts(source: Any, ds: Datasets, as_of: date, covered: _Covered) -> dict[str, set]:
    days = covered.days
    sets: dict[str, set] = {"customer snapshot": set(), "campaign_truth": set(), "breakdown_coverage": set()}
    if source.has_table(ds.raw, CUSTOMER_TABLE):
        sets["customer snapshot"] = {row["account_id"] for row in source.query(
            f"SELECT DISTINCT account_id FROM {source.ref(ds.raw, CUSTOMER_TABLE)}"
            f" WHERE snapshot_date = {_sql_date(as_of)}")}
    if source.exists(ds.reporting, "campaign_truth"):
        sets["campaign_truth"] = {row["account_id"] for row in source.query(
            f"SELECT DISTINCT account_id FROM {source.ref(ds.reporting, 'campaign_truth')}"
            f" WHERE date BETWEEN {_sql_date(days[0])} AND {_sql_date(days[-1])}")}
    sets["breakdown_coverage"] = {account for _, account, _ in covered.rows}
    return sets


def _coverage_findings(source, ds, as_of: date, covered: _Covered) -> tuple[dict, set, list]:
    """Check 10's rules over the published window: the expected accounts and
    (kind, tables, text) for every breach, tables naming the breakdown tables
    it concerns or None for the whole window. Read once per covered window."""
    if covered.findings is not None:
        return covered.findings
    tables = [contract.raw for contract in TABLE_CONTRACTS.values()]
    findings: list[tuple[str, tuple | None, str]] = []
    sets = _expected_accounts(source, ds, as_of, covered)
    accounts = set().union(*sets.values())
    if not covered.present:
        findings.append(("no coverage table", None, f"{ds.raw}.{BREAKDOWN_COVERAGE} is missing"))
    for table in covered.absent:
        findings.append(("raw table missing", (table,), f"{ds.raw}.{table}"))
    if not accounts:
        findings.append(("no expected account", None,
                         "no account in the raw customer snapshot, campaign_truth or breakdown_coverage"))
    for (table, account, day), rows in sorted(covered.rows.items(), key=str):
        if table not in tables:
            findings.append(("coverage of a table the pack does not publish", (table,),
                             f"{table} {account} {day}"))
        if len(rows) > 1:
            findings.append(("second coverage row", (table,), f"{table} account {account} {day}"))
    for account in sorted(accounts, key=str):
        for day in covered.days:
            runs = {row["run_id"] for table in tables
                    for row in covered.rows.get((table, account, day), [])}
            missing = [table for table in tables if not covered.rows.get((table, account, day))]
            if missing:
                findings.append(("no coverage", tuple(missing),
                                 f"account {account} {day}: {', '.join(missing)}"))
            if len(runs) > 1:
                findings.append(("two coverage runs", None,
                                 f"account {account} {day}: {', '.join(sorted(map(str, runs)))}"))
    for table in tables:
        counts: Counter = Counter((row["account_id"], row["date"], row["run_id"])
                                  for row in covered.raw[table])
        for (account, day, run), count in sorted(counts.items(), key=str):
            if covered.run(table, account, day) != run:
                findings.append(("raw rows of another run than their coverage row", (table,),
                                 f"{table} account {account} {day}: {count} rows of run {run}"))
        for (name, account, day), rows in covered.rows.items():
            if name != table or len(rows) != 1:
                continue
            have = counts.get((account, day, rows[0]["run_id"]), 0)
            if have != int(rows[0]["row_count"]):
                findings.append(("raw count differs from the coverage count", (table,),
                                 f"{table} account {account} {day}: {have} raw rows,"
                                 f" coverage {rows[0]['row_count']}"))
    covered.findings = (sets, accounts, findings)
    return covered.findings


def check_breakdown_coverage(source, ds, as_of: date, *, reporting_window_days: int,
                             examples: int, covered: _Covered | None = None) -> CheckResult:
    """Every expected account and day of the published window holds one
    coverage row per breakdown table, all from one run, and the raw rows of
    each table and day are exactly the rows of that run its coverage counts."""
    result = CheckResult(10, "breakdown_coverage", "PASS")
    covered = covered or _Covered(source, ds, _published_days(as_of, reporting_window_days))
    sets, accounts, findings = _coverage_findings(source, ds, as_of, covered)
    result.lines.append(
        f"expected accounts: {len(accounts)} (customer snapshot of {as_of.isoformat()}:"
        f" {len(sets['customer snapshot'])}, campaign_truth: {len(sets['campaign_truth'])},"
        f" breakdown_coverage: {len(sets['breakdown_coverage'])}); {len(covered.days)} published days")
    failures: dict[str, list[str]] = defaultdict(list)
    for kind, _tables, text in findings:
        failures[kind].append(text)
    counts = _list_found(result.lines, failures, examples)
    if failures:
        result.status = "FAIL"
    result.data = {"accounts": sorted(map(str, accounts)), "days": len(covered.days), "failures": counts}
    return result


def _compare_breakdown(contract: TableContract, raw_rows: list[dict], published: list[dict],
                       attributes: _Attributes | None, *, atol: float, rtol: float
                       ) -> dict[str, list[str]]:
    keys = contract.keys
    summed: dict[tuple, dict] = {}
    for row in raw_rows:
        summed.setdefault(tuple(row.get(c) for c in keys), {"rows": []})["rows"].append(row)
    expected: dict[tuple, dict] = {}
    for key, group in summed.items():
        want = {}
        for measure in contract.measures:
            column = "cost_micros" if measure == "cost" else measure
            want[measure] = _sum_present(row.get(column) for row in group["rows"])
        expected[key] = {**dict(zip(keys, key)), **want}
    have: dict[tuple, list[dict]] = defaultdict(list)
    for row in published:
        have[tuple(row.get(c) for c in keys)].append(row)
    found: dict[str, list[str]] = defaultdict(list)
    for key in sorted(set(expected) - set(have), key=str):
        found["raw key missing from the table"].append(_key_text(key, keys))
    for key in sorted(set(have) - set(expected), key=str):
        found["published key without a covered raw row it may publish"].append(_key_text(key, keys))
    for key in sorted(set(have) & set(expected), key=str):
        rows = have[key]
        if len(rows) > 1:
            found["published key repeated"].append(f"{_key_text(key, keys)}: {len(rows)} rows")
            continue
        row, want = rows[0], expected[key]
        for measure in contract.measures:
            published_value, raw_value = row.get(measure), want[measure]
            if measure == "cost":
                same = _micros(published_value) == raw_value
                shown = (f"{_plain(_micros(published_value))} micros", f"{_plain(raw_value)} micros")
            elif measure in EXACT_MEASURES:
                same = published_value == raw_value
                shown = (_plain(published_value), _plain(raw_value))
            else:
                same = close(published_value, raw_value, atol, rtol)
                shown = (_plain(published_value), _plain(raw_value))
            if not same:
                found[f"{measure} differs"].append(
                    f"{_key_text(key, keys)}: published {shown[0]}, raw {shown[1]}")
        if attributes is not None:
            for column, value in attributes.expected(contract, row).items():
                if column in contract.attributes and row.get(column) != value:
                    found[f"{column} differs"].append(
                        f"{_key_text(key, keys)}: published {_plain(row.get(column))!r},"
                        f" as of the day {_plain(value)!r}")
    return found


# Check 11 states these itself: a missing coverage or raw table.
_REPORTED_BY_CHECK_11 = frozenset({"no coverage table", "raw table missing"})


def check_breakdown_tables(source, ds, as_of: date, *, reporting_window_days: int, atol: float,
                           rtol: float, examples: int, covered: _Covered | None = None,
                           complete: _Complete | None = None) -> CheckResult:
    """Each published breakdown table against the covered raw load of its
    report: every key both ways, null-safe; counts exactly, cost in whole
    micros, conversions within the tolerance, NULL and zero told apart; and
    the attributes it derives as of the day."""
    result = CheckResult(11, "breakdown_tables", "PASS")
    days = _published_days(as_of, reporting_window_days)
    covered = covered or _Covered(source, ds, days)
    complete = complete or _Complete(source, ds, as_of)
    attributes = _Attributes(source, ds, as_of, complete, TABLE_CONTRACTS)
    _sets, _accounts, coverage = _coverage_findings(source, ds, as_of, covered)
    summary: dict[str, dict] = {}
    if not covered.present:
        # Without coverage nothing is covered, and zero against zero would pass.
        result.lines.append(f"{ds.raw}.{BREAKDOWN_COVERAGE}: missing")
        result.status = "FAIL"
    for contract in TABLE_CONTRACTS.values():
        if not source.exists(ds.reporting, contract.table):
            result.lines.append(f"{contract.table}: missing")
            summary[contract.table] = {"missing": True}
            result.status = "FAIL"
            continue
        columns = dict.fromkeys((*contract.keys, *contract.measures, *contract.attributes))
        found: dict[str, list[str]] = defaultdict(list)
        try:
            # Each contracted column by name: a column the table lacks fails
            # even when the table holds no row of the window.
            published = source.query(
                f"SELECT {', '.join(columns)} FROM {source.ref(ds.reporting, contract.table)}"
                f" WHERE date BETWEEN {_sql_date(days[0])} AND {_sql_date(days[-1])}")
        except Exception as exc:  # noqa: BLE001
            published = None
            found["a contracted column cannot be read"].append(str(exc).splitlines()[0])
        if contract.raw in covered.absent:
            found["raw table missing"].append(f"{ds.raw}.{contract.raw}")
        # Check 10's coverage rules for this table, so check 11 run alone
        # never compares an empty table with raw rows its coverage disowns.
        for kind, concerns, text in coverage:
            if kind not in _REPORTED_BY_CHECK_11 and (concerns is None or contract.raw in concerns):
                found[f"coverage: {kind}"].append(text)
        uncovered = covered.uncovered(contract)
        if uncovered:
            found["raw rows no coverage row of their run counts"].append(
                f"{contract.raw}: {uncovered} rows")
        raw_rows = covered.covered(contract)
        if published is not None:
            for kind, items in _compare_breakdown(contract, raw_rows, published, attributes,
                                                  atol=atol, rtol=rtol).items():
                found[kind].extend(items)
        else:
            published = []
        result.lines.append(f"{contract.table}: {len(published)} published rows, {len(raw_rows)}"
                            f" covered raw rows it may publish"
                            + ("" if found else ", equal"))
        summary[contract.table] = {"published": len(published), "raw": len(raw_rows),
                                   "failures": _list_found(result.lines, found, examples)}
        if found:
            result.status = "FAIL"
    result.lines.append(f"attributes as of the day read with the complete days of {complete.origin}")
    result.data = {"tables": summary}
    return result


def check_breakdown_cost_bound(source, ds, as_of: date, *, reporting_window_days: int,
                               examples: int) -> CheckResult:
    """Breakdown cost per day, account, campaign and network against
    campaign_truth: every key above the campaign's cost is listed, with the
    share of the campaign cost each table covers. Product conversions are
    compared the same way and printed, not judged; impressions and clicks are
    never compared with the campaign."""
    result = CheckResult(12, "breakdown_cost_bound", "PASS")
    days = _published_days(as_of, reporting_window_days)
    window = f"date BETWEEN {_sql_date(days[0])} AND {_sql_date(days[-1])}"
    if not source.exists(ds.reporting, "campaign_truth"):
        result.status = "FAIL"
        result.lines.append("campaign_truth is missing")
        return result
    group = ", ".join(_ON_DAY)
    # Keyed by the day's currency too: a cost compares only with a campaign
    # cost of its own currency, and an account that changed currency in the
    # window has one base per currency.
    campaign = {(*(row[c] for c in _ON_DAY), row["currency_code"]): row
                for row in source.query(
                    f"SELECT {group}, currency_code, SUM(cost) AS cost, SUM(conversions) AS conversions"
                    f" FROM {source.ref(ds.reporting, 'campaign_truth')} WHERE {window}"
                    f" GROUP BY {group}, currency_code")}
    currencies: dict[tuple, set] = defaultdict(set)
    for key in campaign:
        currencies[key[:-1]].add(key[-1])
    # The campaign cost of the window per account and currency: costs are
    # never summed across accounts or currencies.
    base: dict[tuple, Decimal] = defaultdict(Decimal)
    for key, row in campaign.items():
        if row["cost"] is not None and key[-1] is not None:
            base[(key[1], key[-1])] += Decimal(str(row["cost"]))
    over: dict[str, list[str]] = {}
    for table in COST_BOUND_TABLES:
        if not source.exists(ds.reporting, table):
            result.lines.append(f"{table}: missing")
            over[table] = ["missing"]
            continue
        rows = source.query(
            f"SELECT {group}, currency_code, SUM(cost) AS cost, COUNT(cost) AS costed,"
            f" COUNT(*) AS row_count, SUM(conversions) AS conversions"
            f" FROM {source.ref(ds.reporting, table)} WHERE {window} GROUP BY {group}, currency_code")
        above = []
        conversions_above = 0
        # Per account and currency: the cost Google gave, and the rows whose
        # cost is unavailable, which are not counted as 0.
        totals: dict[tuple, dict] = {}
        for row in rows:
            key = tuple(row[c] for c in _ON_DAY)
            currency = row["currency_code"]
            entry = totals.setdefault((row["account_id"], currency),
                                      {"cost": Decimal(0), "rows": 0, "unavailable": 0, "costed": 0})
            entry["rows"] += int(row["row_count"])
            entry["unavailable"] += int(row["row_count"]) - int(row["costed"])
            entry["costed"] += int(row["costed"])
            camp = campaign.get((*key, currency)) if currency is not None else None
            camp_cost = Decimal(str(camp["cost"])) if camp and camp["cost"] is not None else None
            if row["cost"] is not None:
                cost = Decimal(str(row["cost"]))
                entry["cost"] += cost
                if cost > 0 and (camp_cost is None or cost > camp_cost):
                    if camp_cost is not None:
                        against = _money(camp_cost)
                    elif currency is None:
                        against = "none: the cost has no currency"
                    elif currencies.get(key, set()) - {currency}:
                        others = ", ".join(sorted(str(c) for c in currencies[key] - {currency}))
                        against = f"none in {currency}: the campaign reports {others}"
                    else:
                        against = "none"
                    above.append(f"{_key_text(key, _ON_DAY)}: {_money(cost)} against {against}")
            if table == "products" and camp and not close(row["conversions"], camp["conversions"]) and \
                    (row["conversions"] or 0) > (camp["conversions"] or 0):
                conversions_above += 1
        result.lines.append(f"{table}: {len(rows)} campaign days, {len(above)} above the campaign")
        for (account, currency), entry in sorted(totals.items(), key=str):
            cost = _money(entry["cost"]) if entry["costed"] else "unavailable"
            account_base = base.get((account, currency)) if currency is not None else None
            if not entry["costed"]:
                share = "no share"
            elif currency is None:
                share = "no share: the cost has no currency"
            elif account_base:
                share = (f"{float(entry['cost'] / account_base):.1%} of the window's campaign cost"
                         f" {_money(account_base)}")
            elif any(other == account for other, _ in base):
                share = f"no share: no campaign cost in {currency}"
            else:
                share = "no share: no campaign cost"
            missing = (f"; {entry['unavailable']} of {entry['rows']} rows without a cost"
                       if entry["unavailable"] else "")
            result.lines.append(f"    account {account} {currency or 'no currency'}: cost {cost},"
                                f" {share}{missing}")
        result.lines += [f"    {item}" for item in above[:examples]]
        if table == "products":
            result.lines.append(f"  products: {conversions_above} campaign days with conversions above the"
                                f" campaign's (printed, not judged)")
        if above:
            over[table] = above
    if over:
        result.status = "FAIL"
    result.data = {"above": {table: len(items) for table, items in over.items()},
                   "above_keys": {table: list(items) for table, items in over.items()}}
    return result


def _topics_text(entries: Any) -> tuple[str, int]:
    if isinstance(entries, str):
        entries = json.loads(entries)
    pairs = sorted({(e.get("topic"), e.get("type")) for e in entries or []},
                   key=lambda p: ((p[0] is not None, p[0] or ""), (p[1] is not None, p[1] or "")))
    return ", ".join(f"{t or ''}: {k or ''}" for t, k in pairs), len(pairs)


LINKS_UNVERIFIED = "links of as_of not verified by its complete-day marker"
SUPPLIERS_UNVERIFIED = "asset or asset group rows of as_of not from the run its complete-day marker names"


# The source columns the walk reads, each by name: a column a raw table
# lacks fails check 13 even on a day without links.
APPROVAL_LINK_COLUMNS = ("snapshot_date", *APPROVAL_KEY, "run_id", "loaded_at", "status",
                         "primary_status", "primary_status_reasons", "policy_approval_status",
                         "policy_review_status", "policy_topic_entries", "policy_summary_collected")
APPROVAL_ASSET_COLUMNS = ("snapshot_date", "account_id", "campaign_id", "asset_group_id", "asset_id",
                          "run_id", "loaded_at", "asset_type", "text", "asset_name")


def expected_approvals(source, ds, as_of: date, complete: _Complete) -> tuple[dict[tuple, dict], dict]:
    """The approval row of every link of the as_of snapshot, by the walk over
    the raw link snapshots.

    A day is known for an account when it is complete, the account has link
    rows that day, and every one of them comes from the run the day's marker
    names; for the policy statuses its rows must also carry the policy fields.
    A status's date is the first day of the run of consecutive known days that
    ends at as_of and carries the same value; the day before decides the basis.
    Only the links of a known as_of are expected, as the mart builds them;
    the second value lists the accounts with links of as_of that are not
    known (no marker, or a row of another run), and the accounts whose
    links of as_of take their text or names from rows of another run: each
    link needs the asset row of as_of from the marker's run, and the asset
    group row of as_of, when there is one, must come from it too. The names
    come from the snapshots of as_of: the campaign's name and status
    (removed when it is gone that day), the asset group's name, and the
    asset's type and its text, or its name when it has no text."""
    if not source.has_table(ds.raw, LINK_TABLE):
        return {}, {}
    campaigns = _History(source, ds, as_of, complete, CAMPAIGN_ENTITY_TABLE, ("account_id", "campaign_id"),
                         lambda row: (row.get("campaign_name"), row.get("status")), (None, "REMOVED"))
    groups = _History(source, ds, as_of, complete, ASSET_GROUP_ENTITY_TABLE,
                      ("account_id", "campaign_id", "asset_group_id"),
                      lambda row: row.get("asset_group_name"))
    assets: dict[tuple, dict] = {}
    if source.has_table(ds.raw, ASSET_ENTITY_TABLE):
        asset_key = ("account_id", "campaign_id", "asset_group_id", "asset_id")
        for row in _latest_rows(source.query(
                f"SELECT {', '.join(APPROVAL_ASSET_COLUMNS)} FROM {source.ref(ds.raw, ASSET_ENTITY_TABLE)}"
                f" WHERE snapshot_date = {_sql_date(as_of)}"), ("snapshot_date", *asset_key)):
            assets[tuple(row.get(c) for c in asset_key)] = row
    links = _latest_rows(source.query(
        f"SELECT {', '.join(APPROVAL_LINK_COLUMNS)} FROM {source.ref(ds.raw, LINK_TABLE)}"
        f" WHERE snapshot_date <= {_sql_date(as_of)}"),
        ("snapshot_date", *APPROVAL_KEY))
    by_day = _by_day(links)
    known: dict[tuple, bool] = {}
    for day_key, run in complete.marker.items():
        rows = by_day.get(day_key, [])
        if rows and all(row["run_id"] == run for row in rows):
            known[day_key] = all(bool(row.get("policy_summary_collected")) for row in rows)
    first_known: dict[Any, dict[str, date]] = defaultdict(dict)
    for (account, day), policy in sorted(known.items(), key=lambda item: item[0][1]):
        first_known[account].setdefault("primary", day)
        if policy:
            first_known[account].setdefault("policy", day)
    link_on = {(row["snapshot_date"], *(row.get(c) for c in APPROVAL_KEY)): row for row in links}
    group_runs: dict[tuple, Any] = {}
    if source.has_table(ds.raw, ASSET_GROUP_ENTITY_TABLE):
        group_key = ("account_id", "campaign_id", "asset_group_id")
        for row in _latest_rows(source.query(
                f"SELECT snapshot_date, {', '.join(group_key)}, run_id, loaded_at"
                f" FROM {source.ref(ds.raw, ASSET_GROUP_ENTITY_TABLE)}"
                f" WHERE snapshot_date = {_sql_date(as_of)}"), ("snapshot_date", *group_key)):
            group_runs[tuple(row.get(c) for c in group_key)] = row["run_id"]
    unverified: dict[str, list] = {LINKS_UNVERIFIED: sorted(
        {row["account_id"] for row in links
         if row["snapshot_date"] == as_of and (row["account_id"], as_of) not in known}, key=str)}
    suppliers = set()
    for row in links:
        if row["snapshot_date"] != as_of or (row["account_id"], as_of) not in known:
            continue
        key = tuple(row.get(c) for c in APPROVAL_KEY)
        run = complete.marker.get((row["account_id"], as_of))
        asset = assets.get(key[:4])
        if asset is None or asset.get("run_id") != run or group_runs.get(key[:3], run) != run:
            suppliers.add(row["account_id"])
    unverified[SUPPLIERS_UNVERIFIED] = sorted(suppliers, key=str)
    expected: dict[tuple, dict] = {}
    for row in links:
        if row["snapshot_date"] != as_of or (row["account_id"], as_of) not in known:
            continue
        key = tuple(row.get(c) for c in APPROVAL_KEY)
        # Policy fields count as collected only when every link row of the day carries them.
        collected = bool(row.get("policy_summary_collected")) and known[(row["account_id"], as_of)]
        campaign_name, campaign_status = campaigns.on(key[:2], as_of) or (None, None)
        asset = assets.get(key[:4], {})
        reasons = row.get("primary_status_reasons")
        out: dict[str, Any] = {"campaign_name": campaign_name, "campaign_status": campaign_status,
                               "asset_group_name": groups.on(key[:3], as_of),
                               "asset_type": asset.get("asset_type"),
                               "asset_text_or_name": asset.get("text") or asset.get("asset_name") or None,
                               "primary_status_reasons_text": None if reasons is None else ", ".join(reasons),
                               "status": row.get("status"), "primary_status": row.get("primary_status"),
                               "policy_approval_status": row.get("policy_approval_status") if collected else None,
                               "policy_review_status": row.get("policy_review_status") if collected else None}
        if not collected:
            out["policy_state"] = "not-collected"
        elif row.get("policy_approval_status") is None and row.get("policy_review_status") is None:
            out["policy_state"] = "not-reported"
        else:
            out["policy_state"] = "collected"
        if out["policy_state"] == "collected":
            out["policy_topics_text"], out["policy_topic_count"] = _topics_text(row.get("policy_topic_entries"))
        else:
            out["policy_topics_text"] = out["policy_topic_count"] = None
        for status in APPROVAL_STATUSES:
            policy = status != "primary_status"
            value = row.get(status)
            if policy and not collected:
                out[f"{status}_since"], out[f"{status}_basis"] = None, "not-collected"
                continue
            if value is None:
                out[f"{status}_since"], out[f"{status}_basis"] = None, "not-reported"
                continue

            def counts(day: date) -> bool:
                link = link_on.get((day, *key))
                if link is None or link.get(status) != value:
                    return False
                day_known = known.get((key[0], day))
                if day_known is None:
                    return False
                return not policy or (day_known and bool(link.get("policy_summary_collected")))

            since = as_of
            while counts(since - timedelta(days=1)):
                since -= timedelta(days=1)
            before = since - timedelta(days=1)
            before_known = known.get((key[0], before))
            if before_known is None or (policy and not before_known):
                first = first_known[key[0]].get("policy" if policy else "primary")
                basis = "after-gap" if first is not None and first < before else "coverage-start"
            else:
                previous = link_on.get((before, *key))
                if previous is None:
                    basis = "link-first-seen"
                elif previous.get(status) is None:
                    basis = "first-reported"
                else:
                    basis = "change-observed"
            out[f"{status}_since"], out[f"{status}_basis"] = since, basis
        expected[key] = out
    return expected, unverified


APPROVAL_COLUMNS = ("campaign_name", "campaign_status", "asset_group_name", "asset_type", "asset_text_or_name",
                    "primary_status_reasons_text",
                    "status", "primary_status", "policy_approval_status", "policy_review_status",
                    "policy_state", "policy_topics_text", "policy_topic_count",
                    *(f"{s}_{part}" for s in APPROVAL_STATUSES for part in ("since", "basis")))


def check_asset_approvals(source, ds, as_of: date, *, examples: int,
                          complete: _Complete | None = None) -> CheckResult:
    """asset_approvals of snapshot_date = as_of against the walk over the raw
    link snapshots: the links of the snapshot, their statuses, the policy
    state, the topic and type pairs kept together, and each status's date and
    basis."""
    result = CheckResult(13, "asset_approvals", "PASS")
    if not source.exists(ds.reporting, "asset_approvals"):
        result.status = "FAIL"
        result.lines.append("asset_approvals: missing")
        return result
    if not source.has_table(ds.raw, LINK_TABLE):
        result.status = "FAIL"
        result.lines.append(f"{ds.raw}.{LINK_TABLE}: missing")
        return result
    complete = complete or _Complete(source, ds, as_of)
    try:
        expected, unverified = expected_approvals(source, ds, as_of, complete)
    except Exception as exc:  # noqa: BLE001
        result.status = "FAIL"
        result.lines.append(f"a source column of the walk cannot be read: {str(exc).splitlines()[0]}")
        return result
    published: dict[tuple, list[dict]] = defaultdict(list)
    columns = ", ".join(dict.fromkeys((*APPROVAL_KEY, *APPROVAL_COLUMNS)))
    for row in source.query(f"SELECT {columns} FROM {source.ref(ds.reporting, 'asset_approvals')}"
                            f" WHERE snapshot_date = {_sql_date(as_of)}"):
        published[tuple(row.get(c) for c in APPROVAL_KEY)].append(row)
    found: dict[str, list[str]] = defaultdict(list)
    for finding, accounts in unverified.items():
        for account in accounts:
            found[finding].append(f"account_id={account}")
    for key in sorted(set(expected) - set(published), key=str):
        found["link of the snapshot missing from the table"].append(_key_text(key, APPROVAL_KEY))
    for key in sorted(set(published) - set(expected), key=str):
        found["published link not in the snapshot"].append(_key_text(key, APPROVAL_KEY))
    for key in sorted(set(published) & set(expected), key=str):
        rows = published[key]
        if len(rows) > 1:
            found["published link repeated"].append(_key_text(key, APPROVAL_KEY))
            continue
        for column in APPROVAL_COLUMNS:
            have, want = rows[0].get(column), expected[key][column]
            if have != want:
                found[f"{column} differs"].append(
                    f"{_key_text(key, APPROVAL_KEY)}: published {_plain(have)!r}, raw walk {_plain(want)!r}")
    result.lines.append(f"{sum(len(rows) for rows in published.values())} published links of"
                        f" {as_of.isoformat()}, {len(expected)} in the raw snapshot; complete days"
                        f" from {complete.origin}")
    counts = _list_found(result.lines, found, examples)
    if found:
        result.status = "FAIL"
    result.data = {"published": sum(len(rows) for rows in published.values()), "expected": len(expected),
                   "failures": counts}
    return result


def run_checks(
    source: Any,
    ds: Datasets,
    *,
    start: date | None = None,
    end: date | None = None,
    ages: Sequence[int] = DEFAULT_AGES,
    exports: Sequence[Path] = (),
    allow: Iterable[str] = (),
    checks: Iterable[str] = CHECKS,
    series_campaign: str | None = None,
    atol: float = DEFAULT_ATOL,
    rtol: float = DEFAULT_RTOL,
    examples: int = DEFAULT_EXAMPLES,
    reporting_window_days: int = DEFAULT_REPORTING_WINDOW_DAYS,
    reconciliation_tolerance: float = DEFAULT_RECONCILIATION_TOLERANCE,
    reconciliation_floor: float = DEFAULT_COHORT_ABS_FLOOR,
    expected_as_of: date | None = None,
    expected_run_id: str | None = None,
) -> list[CheckResult]:
    first, last, as_of = published_window(source, ds)
    # The days the run publishes, from as_of minus the reporting window to the
    # day before as_of: a boundary day missing from every published table is
    # still read from raw. A published day outside them is kept.
    published = (min(first, as_of - timedelta(days=reporting_window_days)), max(last, as_of - timedelta(days=1)))
    start = start or published[0]
    end = end or published[1]
    wanted = set(checks)
    results: list[CheckResult] = []
    raw = _Raw(source, ds, start, end, as_of, ages, reporting_window_days)
    if "raw_performance" in wanted:
        results.append(check_raw_performance(source, ds, start, end, atol=atol, rtol=rtol, examples=examples))
    if "spending_keys" in wanted:
        results.append(check_spending_keys(source, ds, start, end, as_of, ages, examples=examples,
                                           reporting_window_days=reporting_window_days, raw=raw))
    if "cohort_cost" in wanted:
        results.append(check_cohort_cost(source, ds, start, end, atol=atol, rtol=rtol, examples=examples))
    if "provenance" in wanted:
        results.append(check_provenance(source, ds, examples=examples))
    if "gads" in wanted:
        results.append(check_gads(source, ds, exports, published, series_campaign=series_campaign,
                                  examples=examples))
    if "cohort_values" in wanted:
        results.append(check_cohort_values(source, ds, start, end, as_of, atol=atol, rtol=rtol,
                                           examples=examples, reporting_window_days=reporting_window_days,
                                           reconciliation_tolerance=reconciliation_tolerance,
                                           reconciliation_floor=reconciliation_floor, ages=ages, raw=raw))
    if "cohort_rows" in wanted:
        results.append(check_cohort_rows(source, ds, start, end, as_of, ages, examples=examples,
                                         reporting_window_days=reporting_window_days, raw=raw))
    if "published_as_of" in wanted:
        results.append(check_published_as_of(source, ds, as_of, expected=expected_as_of,
                                             reporting_window_days=reporting_window_days,
                                             expected_run_id=expected_run_id))
    covered = complete = None
    if wanted & {"breakdown_coverage", "breakdown_tables"}:
        covered = _Covered(source, ds, _published_days(as_of, reporting_window_days))
    if wanted & {"breakdown_tables", "asset_approvals"}:
        complete = _Complete(source, ds, as_of)
    if "breakdown_coverage" in wanted:
        results.append(check_breakdown_coverage(source, ds, as_of, reporting_window_days=reporting_window_days,
                                                examples=examples, covered=covered))
    if "breakdown_tables" in wanted:
        results.append(check_breakdown_tables(source, ds, as_of, reporting_window_days=reporting_window_days,
                                              atol=atol, rtol=rtol, examples=examples, covered=covered,
                                              complete=complete))
    if "breakdown_cost_bound" in wanted:
        results.append(check_breakdown_cost_bound(source, ds, as_of, reporting_window_days=reporting_window_days,
                                                  examples=examples))
    if "asset_approvals" in wanted:
        results.append(check_asset_approvals(source, ds, as_of, examples=examples, complete=complete))
    window = {"start": start.isoformat(), "end": end.isoformat(), "as_of": as_of.isoformat()}
    allowed = set(allow)
    for result in results:
        result.data["window"] = window
        if result.status == "FAIL" and result.name in allowed:
            result.status = "KNOWN"
    return results


def render_text(results: Sequence[CheckResult], header: str) -> str:
    lines = [header, ""]
    for result in results:
        lines.append(f"{result.number:<2} {result.name:<20} {result.status:<5} {TITLES[result.name]}")
        lines += [f"    {line}" for line in result.lines]
        lines.append("")
    return "\n".join(lines)


def _exit_code(results: Sequence[CheckResult]) -> int:
    return 1 if any(r.status == "FAIL" for r in results) else 0


def _parse_date_arg(value: str | None) -> date | None:
    if value is None:
        return None
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise UsageError(f"not an ISO date: {value}") from exc


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--config", help="pack config (default: $PMAX_CONFIG)")
    parser.add_argument("--project", help="Google Cloud project (default: the config's)")
    parser.add_argument("--location", help="BigQuery location (default: found from the tables)")
    parser.add_argument("--raw-dataset", help="raw dataset (default: the config's)")
    parser.add_argument("--reporting-dataset", help="published tables (default: the config's reporting)")
    parser.add_argument("--ops-dataset", help="run ledger naming the observe runs that succeeded"
                                              " (default: the config's ops)")
    parser.add_argument("--marts-dataset", help="the stored entity tables that hold the settings snapshot days"
                                                " the pipeline built from (default: the config's marts)")
    parser.add_argument("--twin", action="store_true", help="read the config's reporting_verify and marts_verify"
                                                            " datasets")
    parser.add_argument("--duckdb", help="read a local DuckDB file instead of BigQuery (datasets are schemas)")
    parser.add_argument("--raw-as-of", metavar="TIMESTAMP",
                        help="read the raw and ops datasets as they stood at this UTC moment, ISO 8601 with"
                             " an offset or Z (BigQuery time travel, at most seven days back); published"
                             " and twin tables are read as they are")
    parser.add_argument("--as-of", dest="as_of",
                        help="the as_of the published tables must carry, ISO date (default: not compared)")
    parser.add_argument("--expect-run-id", dest="expect_run_id",
                        help="the run id the published tables must carry (default: not compared)")
    parser.add_argument("--start", help="first click date (default: as_of minus the reporting window)")
    parser.add_argument("--end", help="last click date (default: the day before as_of)")
    parser.add_argument("--ages", help="cohort ages, comma-separated (default: the config's cohort_days)")
    parser.add_argument("--reporting-window-days", type=int,
                        help="reporting window in days (default: the config's reporting_window_days,"
                             f" else {DEFAULT_REPORTING_WINDOW_DAYS})")
    parser.add_argument("--gads", nargs="+", default=[], help="Google Ads CSV exports")
    parser.add_argument("--series-campaign", help="campaign name a time-series export belongs to")
    parser.add_argument("--checks", nargs="+", choices=CHECKS, default=list(CHECKS), help="checks to run")
    parser.add_argument("--allow", nargs="+", default=[], choices=CHECKS, help="checks known to fail")
    parser.add_argument("--atol", type=float, default=DEFAULT_ATOL, help="absolute tolerance")
    parser.add_argument("--rtol", type=float, default=DEFAULT_RTOL, help="relative tolerance")
    parser.add_argument("--examples", type=int, default=DEFAULT_EXAMPLES, help="worst examples per check")
    parser.add_argument("--json", action="store_true", help="machine-readable output")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return 0 if exc.code in (0, None) else 2
    try:
        raw_as_of = None
        if args.raw_as_of is not None:
            if args.duckdb:
                raise UsageError("--raw-as-of reads BigQuery time travel; a local DuckDB file keeps no"
                                 " table history, so the option cannot apply to --duckdb")
            raw_as_of = parse_raw_as_of(args.raw_as_of)
        config = None
        source_path = args.config or os.environ.get("PMAX_CONFIG")
        if source_path:
            from pmax_pack.config import load_config

            config = load_config(source_path)
        datasets = config.datasets if config else None
        raw = args.raw_dataset or (datasets.raw if datasets else None)
        reporting = args.reporting_dataset or (
            (datasets.reporting_verify if args.twin else datasets.reporting) if datasets else None)
        ops = args.ops_dataset or (datasets.ops if datasets else None)
        marts = args.marts_dataset or (
            (datasets.marts_verify if args.twin else datasets.marts) if datasets else None)
        if args.duckdb:
            import duckdb

            if not Path(args.duckdb).is_file():
                raise UsageError(f"no DuckDB file at {args.duckdb}")
            source: Any = DuckDBSource(duckdb.connect(args.duckdb, read_only=True))
            where = args.duckdb
        else:
            project = args.project or (config.deployment.project if config else None)
            if not project:
                raise UsageError("no project: pass --project or set PMAX_CONFIG (or use --duckdb)")
            source = BigQuerySource(project, location=args.location, as_of=raw_as_of,
                                    as_of_datasets=[d for d in (raw, ops) if d and d != marts])
            where = project
        if not raw or not reporting:
            raise UsageError("no datasets: pass --raw-dataset and --reporting-dataset or set PMAX_CONFIG")
        if raw_as_of is not None and reporting in (raw, ops):
            raise UsageError(f"--raw-as-of: the published dataset {reporting} is also the raw or ops"
                             " dataset, and published tables are read as they are")
        if raw_as_of is not None and marts and marts in (raw, ops):
            raise UsageError(f"--raw-as-of: the marts dataset {marts} is also the raw or ops dataset, and the"
                             " stored entity tables are read as they are")
        if args.ages:
            try:
                ages = [int(a) for a in args.ages.split(",") if a.strip()]
            except ValueError as exc:
                raise UsageError(f"--ages: {exc}") from exc
        else:
            ages = list(config.cohort_days) if config else list(DEFAULT_AGES)
        reporting_window_days = (
            args.reporting_window_days if args.reporting_window_days is not None
            else (config.reporting_window_days if config else DEFAULT_REPORTING_WINDOW_DAYS))
        if reporting_window_days <= 0:
            raise UsageError(f"--reporting-window-days: {reporting_window_days} is not a positive day count")
        reconciliation_tolerance = (config.tolerances.campaign_reconciliation if config
                                    else DEFAULT_RECONCILIATION_TOLERANCE)
        reconciliation_floor = config.tolerances.cohort_abs_floor if config else DEFAULT_COHORT_ABS_FLOOR
        exports = [Path(p) for p in args.gads]
        for path in exports:
            if not path.is_file():
                raise UsageError(f"no export at {path}")
        ds = Datasets(raw=raw, reporting=reporting, ops=ops, marts=marts)
        results = run_checks(
            source, ds, start=_parse_date_arg(args.start), end=_parse_date_arg(args.end), ages=ages,
            exports=exports, allow=args.allow, checks=args.checks, series_campaign=args.series_campaign,
            atol=args.atol, rtol=args.rtol, examples=args.examples, reporting_window_days=reporting_window_days,
            reconciliation_tolerance=reconciliation_tolerance, reconciliation_floor=reconciliation_floor,
            expected_as_of=_parse_date_arg(args.as_of), expected_run_id=args.expect_run_id,
        )
    except (UsageError, ValueError, OSError) as exc:
        print(f"number_check: {exc}", file=sys.stderr)
        return 2
    code = _exit_code(results)
    as_of_text = raw_as_of.isoformat().replace("+00:00", "Z") if raw_as_of else None
    if args.json:
        print(json.dumps({"source": where, "raw_dataset": raw, "reporting_dataset": reporting,
                          "ops_dataset": ops, "marts_dataset": marts, "raw_as_of": as_of_text, "ages": ages,
                          "reporting_window_days": reporting_window_days,
                          "checks": [r.as_dict() for r in results], "exit_code": code}, indent=2, sort_keys=True))
    else:
        window = results[0].data["window"] if results else {}
        header = (f"number check: {reporting} against {raw}"
                  + (f" and the stored snapshot days of {marts}" if marts else "")
                  + f" ({where}); click dates {window.get('start')}"
                  f" to {window.get('end')}, as_of {window.get('as_of')}; ages {ages};"
                  f" reporting window {reporting_window_days} days")
        if as_of_text:
            header += f"; raw and ops read as of {as_of_text}"
        print(render_text(results, header))
        print("PASS" if code == 0 else "FAIL")
    return code


if __name__ == "__main__":
    sys.exit(main())
