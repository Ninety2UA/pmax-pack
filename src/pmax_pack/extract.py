"""Gaarf-report adapter, disk staging, and checkpointed backfill.

iter_report_rows adapts reports one row at a time. Query workers spool the
account union per table, and flush_staged writes only after every required
account succeeded.

Backfill split: monthly chunks extract and checkpoint families
A, B, and C only. Family D entity snapshots are taken exactly once per run
at the run's as-of date and are never backdated to chunk ends.
pending_chunks is called with required_families {A, B, C}.

Family E, the date-windowed breakdown reports, has a path of its own: it is
fetched first, in date chunks, checked against each query's extraction
contract, and landed in bounded parts (land_breakdowns), so its memory peak
is over before families A to D open their spools. The monthly backfill never
fetches it, and it writes no checkpoint.
"""
from __future__ import annotations

import calendar
import hashlib
import json
import logging
import re
import resource
import sys
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryFile
from threading import Lock, local
from typing import Any, Iterable, Iterator

from dateutil.relativedelta import relativedelta

from pmax_pack.ads_client import (
    AccountExtractionError,
    Overlay,
    fetch_family,
    worker_fetcher,
)
from pmax_pack.config import Config
from pmax_pack.ledger import LeaseLost
from pmax_pack.redact import redact
from pmax_pack.runner import RunTerminated
from pmax_pack.termination import STATE, check_stop

log = logging.getLogger(__name__)

QUERIES_DIR = Path(__file__).resolve().parent / "queries"
GRANULAR_MONTHS = 37
FACT_FAMILIES = ("A", "B", "C")
# The families extract_accounts fetches; family E is landed by land_breakdowns.
POOLED_FAMILIES = ("A", "B", "C", "D")
EXTRACTION_WORKERS = 8
# Family E: tables fetched at once, and the spool size that cuts a part early.
BREAKDOWN_WORKERS = 2
PART_LIMIT_BYTES = 64 * 1024 * 1024

QUERY_FAMILIES: dict[str, tuple[str, ...]] = {
    "A": ("volume_campaign", "volume_asset_group", "volume_asset"),
    "B": ("conv_campaign", "conv_asset_group", "conv_asset"),
    "C": ("lag_campaign", "lag_asset_group"),
    "D": (
        "entities_campaign",
        "entities_asset_group",
        "entities_asset_group_asset",
        "entities_asset_group_signal",
        "entities_campaign_asset",
        "entities_customer_asset",
        "entities_conversion_action",
        "entities_customer",
        "entities_geo_target_country",
        "entities_listing_group_filter",
    ),
    # The breakdown reports: one query per raw table, named after the table.
    "E": ("breakdown_placement", "breakdown_search_term", "breakdown_country",
          "breakdown_product", "breakdown_product_group"),
}

# One Google Ads query whose rows feed several raw tables. The asset and
# the asset-group-asset tables were two queries with the same FROM and WHERE
# (one row per asset_group_asset link); each table keeps its own columns.
SPLIT_QUERIES: dict[str, tuple[str, ...]] = {
    "entities_asset_group_asset": ("entities_asset_group_asset", "entities_asset"),
}


def query_tables(name: str) -> tuple[str, ...]:
    """The raw tables a query's rows land in."""
    return SPLIT_QUERIES.get(name, (name,))


# Existing queries that select a repeated composite field: gaarf collapses
# those to "Not set", so their rows go through the overlay.
OVERLAY_QUERIES = frozenset({"entities_campaign", "entities_asset_group",
                             "entities_asset_group_asset"})
# Messages whose absence empties the fields under them, per query.
OVERLAY_GATES: dict[str, frozenset[str]] = {
    "entities_asset_group_asset": frozenset({"asset_group_asset.policy_summary"}),
}
COLLECTED_MARKERS: dict[str, str] = {
    "entities_asset_group_asset": "policy_summary_collected",
}
# Columns a query outside the contracts reads with field presence: the
# parent ids of a split row, so a link Google sent without its asset group
# reads NULL and stops the run instead of reading the default 0.
OVERLAY_PRESENCE: dict[str, frozenset[str]] = {
    "entities_asset_group_asset": frozenset(
        {"account_id", "campaign_id", "asset_group_id", "asset_id"}),
}
# Entry fields a split query's repeated column must carry: the overlay reads
# them with presence, and an entry without one cannot be shown as Google
# sent it, so the run stops instead of storing it.
REQUIRED_ENTRY_FIELDS: dict[str, dict[str, tuple[str, ...]]] = {
    "entities_asset_group_asset": {"policy_topic_entries": ("topic",)},
}


class ExtractionContractError(RuntimeError):
    """A row broke its query's extraction contract; the run stops before it is loaded."""


@dataclass(frozen=True)
class ExtractionContract:
    """What one query stores, checks and drops, and how emptiness is read.

    The stored columns are the columns of the query's raw tables. ``unstored``
    names columns that are selected, checked against a required value and
    dropped. ``presence`` names the columns read with field presence from the
    v25 descriptor ("all" for every column): a field with presence that Google
    left unset is NULL, an explicit 0, false or empty text stays; a plain enum
    has none and keeps the name Google returned. ``null_when_empty`` names plain
    text fields Google documents as null for some rows. With
    ``account_from_request`` the account id is the one the request was sent
    for. ``chunk_days`` is the fetch chunk of a breakdown table (None: the
    whole window).
    """

    tables: tuple[str, ...]
    unstored: tuple[tuple[str, str], ...] = ()
    presence: str | frozenset[str] = "all"
    account_from_request: bool = False
    null_when_empty: frozenset[str] = frozenset()
    chunk_days: int | None = None

    def overlay(self) -> Overlay:
        return Overlay(presence=None if self.presence == "all" else frozenset(self.presence))


# The contract of each query that has one. Families A to D keep their own
# adapter (iter_report_rows) and their counted rejection, except a family D
# query with a contract, whose rows the contract reads.
CONTRACTS: dict[str, ExtractionContract] = {
    # Fields with presence (the placement, its name and URL, the metric) are
    # NULL when Google left them unset; the placement type is a plain enum.
    "breakdown_placement": ExtractionContract(
        tables=("breakdown_placement",),
        unstored=(("advertising_channel_type", "PERFORMANCE_MAX"),),
        chunk_days=7,
    ),
    # The campaign is an attributed resource of the search term view: the
    # channel is filtered, not selected. The term and every metric have
    # presence and are NULL when Google left them unset.
    "breakdown_search_term": ExtractionContract(
        tables=("breakdown_search_term",),
        chunk_days=7,
    ),
    # The country id and the targeting flag have presence: an unset id is not
    # 0 and an unset flag not false. The whole window is one fetch.
    "breakdown_country": ExtractionContract(
        tables=("breakdown_country",),
        unstored=(("advertising_channel_type", "PERFORMANCE_MAX"),),
    ),
    # The feed label allows no account field beside it: the account is the one
    # the request was sent for. Every product field but the channel has
    # presence; the channel is a plain enum. The whole window is one fetch.
    "breakdown_product": ExtractionContract(
        tables=("breakdown_product",),
        unstored=(("advertising_channel_type", "PERFORMANCE_MAX"),),
        account_from_request=True,
    ),
    # The campaign is an attributed resource of the product group view: the
    # channel is filtered, not selected. The node's type and source are plain
    # enums and keep the names Google returned; every metric has presence.
    "breakdown_product_group": ExtractionContract(
        tables=("breakdown_product_group",),
    ),
    # The listing group tree, one snapshot per account and night. The parent
    # is a plain text Google documents as null for a root; the path comes from
    # the path normalizer.
    "entities_listing_group_filter": ExtractionContract(
        tables=("entities_listing_group_filter",),
        null_when_empty=frozenset({"parent_listing_group_filter"}),
    ),
    # A family D snapshot whose resource allows no account field: the account
    # is the one the request was sent for.
    "entities_geo_target_country": ExtractionContract(
        tables=("entities_geo_target_country",),
        account_from_request=True,
    ),
}


def contract_filled(contract: ExtractionContract, *, snapshot: bool) -> set[str]:
    """The stored columns the extractor writes itself: the load columns, the
    account of the request when the resource allows no account field, and
    the snapshot day of an entity snapshot."""
    filled = {"run_id", "loaded_at", "query_hash"}
    if contract.account_from_request:
        filled.add("account_id")
    if snapshot:
        filled.add("snapshot_date")
    return filled


_ACCOUNT_TEXT = re.compile(r"\d+|\d{3}-\d{3}-\d{4}")


def _account_number(value: Any) -> int | None:
    """An account id as a number: a positive integer, its digits, or its
    digits in the 123-456-7890 form. Anything else (a flag, a fraction, a
    sign, hyphens elsewhere) is no account."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value > 0 else None
    if isinstance(value, str) and _ACCOUNT_TEXT.fullmatch(value.strip()):
        number = int(value.strip().replace("-", ""))
        return number if number > 0 else None
    return None


def same_account(returned: Any, requested: Any) -> bool:
    """Whether a row's account is the one the request was sent for. Both must
    be validly written account ids before they are compared."""
    number = _account_number(returned)
    return number is not None and number == _account_number(requested)


def query_overlay(name: str) -> Overlay | None:
    """The overlay a query's rows need: from its contract, or for a composite."""
    contract = CONTRACTS.get(name)
    if contract is not None:
        return contract.overlay()
    if name in OVERLAY_QUERIES:
        return Overlay(presence=OVERLAY_PRESENCE.get(name, frozenset()),
                       gates=OVERLAY_GATES.get(name, frozenset()))
    return None


_INTEGER_TEXT = re.compile(r"-?\d+")
# The largest integer every float holds exactly; a float above it may be a
# rounded id already.
_EXACT_FLOAT = 2 ** 53


def _exact_int(value: Any, column: str) -> int:
    """An integer column's value exactly as Google sent it: a fraction, a
    flag, a float past exact range or text that is not an integer is not an
    integer, and storing int() of it would change the value without a word."""
    if isinstance(value, bool):
        raise ExtractionContractError(f"{column}: not an integer: {value!r}")
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer() and abs(value) <= _EXACT_FLOAT:
        return int(value)
    if isinstance(value, Decimal) and value.is_finite() and value == value.to_integral_value():
        return int(value)
    if isinstance(value, str) and _INTEGER_TEXT.fullmatch(value.strip()):
        return int(value.strip())
    raise ExtractionContractError(f"{column}: not an integer: {value!r}")


def _coerce(value: Any, field: Any) -> Any:
    """One value by its raw column type, never by its name."""
    if value is None:
        return None
    if field.mode == "REPEATED":
        return _as_list(value)
    kind = field.field_type
    if kind in ("INT64", "INTEGER"):
        return _exact_int(value, field.name)
    if kind in ("FLOAT", "FLOAT64"):
        return float(value)
    if kind in ("BOOL", "BOOLEAN"):
        if not isinstance(value, bool):
            raise ExtractionContractError(f"{field.name}: not a boolean: {type(value).__name__}")
        return value
    if kind == "DATE":
        return _as_iso_date(value)
    if kind == "RECORD":
        return _as_list([value])[0] if isinstance(value, dict) else _jsonable_element(value)
    return value if isinstance(value, str) else str(_jsonable_element(value))


def contract_rows(
    report: Any,
    name: str,
    contract: ExtractionContract,
    *,
    account: str,
    run_id: str,
    loaded_at: datetime | str,
    query_hash: str,
    chunk: tuple[date, date] | None = None,
    snapshot_date: date | None = None,
) -> Iterator[dict[str, dict[str, Any]]]:
    """Yield each row of one answer as {raw table: stored row}.

    An answer that is missing, of another kind than column names with rows,
    or names a column twice, and a row of another width than the names, a
    row with a column no table declares, without a selected column, of another account
    than the request, without a required column, without a date, dated
    outside its chunk, or with another value in an unstored column raise
    ExtractionContractError: nothing is dropped or invented in silence, and
    the run stops before the part is loaded. An answer without rows is valid.
    """
    from pmax_pack.schema import RAW_TABLES

    rows = _strict_dicts(report, name, account)
    specs = [RAW_TABLES[table] for table in contract.tables]
    unstored = dict(contract.unstored)
    declared = {f.name for spec in specs for f in spec.fields} | set(unstored)
    selected = declared - contract_filled(contract, snapshot=snapshot_date is not None)
    loaded = _as_loaded_at(loaded_at)
    for row in rows:
        missing = sorted(selected - set(row))
        if contract.account_from_request:
            row["account_id"] = account
        elif not same_account(row.get("account_id"), account):
            raise ExtractionContractError(
                f"{name}: row of account {row.get('account_id')!r} in the answer for {account}"
            )
        if snapshot_date is not None:
            row["snapshot_date"] = snapshot_date.isoformat()
        undeclared = sorted(set(row) - declared)
        if undeclared:
            raise ExtractionContractError(f"{name}: undeclared column(s) {', '.join(undeclared)}")
        if missing:
            raise ExtractionContractError(f"{name}: row without column(s) {', '.join(missing)}")
        for column, required in unstored.items():
            if row.get(column) != required:
                raise ExtractionContractError(
                    f"{name}: {column} is {row.get(column)!r}, not {required!r}"
                )
        for column in contract.null_when_empty:
            if row.get(column) == "":
                row[column] = None
        row["run_id"], row["loaded_at"], row["query_hash"] = run_id, loaded, query_hash
        out: dict[str, dict[str, Any]] = {}
        for spec in specs:
            stored = {}
            for field_ in spec.fields:
                value = _coerce(row.get(field_.name), field_)
                if value is None and field_.mode == "REQUIRED":
                    raise ExtractionContractError(f"{name}: {spec.name} row without {field_.name}")
                stored[field_.name] = value
            if spec.partition_field == "date" and chunk is not None:
                day = date.fromisoformat(stored["date"])
                if not chunk[0] <= day <= chunk[1]:
                    raise ExtractionContractError(
                        f"{name}: row dated {day} outside its chunk {chunk[0]}..{chunk[1]}"
                    )
            out[spec.name] = stored
        yield out


_INT_KEYS = {
    "account_id",
    "campaign_id",
    "asset_group_id",
    "asset_id",
    "budget_id",
    "conversion_action_id",
    "impressions",
    "clicks",
    "cost_micros",
    "budget_amount_micros",
    "image_height_pixels",
    "image_width_pixels",
    "click_through_lookback_window_days",
    "view_through_lookback_window_days",
}
_STRING_ID_KEYS = {"video_id"}
# The API returns an unset signal audience as "", which would count as a signal.
_EMPTY_AS_NULL_KEYS = {"audience"}
_FLOAT_KEYS = {
    "conversions",
    "conversions_value",
    "all_conversions",
    "all_conversions_value",
}
_DATE_KEYS = {"date", "snapshot_date"}
_META_KEYS = ("run_id", "loaded_at", "query_hash")


def query_path(name: str) -> Path:
    return QUERIES_DIR / f"{name}.sql"


def load_query(name: str) -> str:
    return query_path(name).read_text(encoding="utf-8")


def all_query_texts() -> list[str]:
    """Return the family A, B, C texts that determine checkpoint validity."""
    names: list[str] = []
    for family in FACT_FAMILIES:
        names.extend(QUERY_FAMILIES[family])
    return [load_query(name) for name in names]


def _jsonable_element(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(k): _jsonable_element(v) for k, v in value.items()}
    name = getattr(value, "name", None)
    if isinstance(name, str) and not isinstance(value, type):
        return name
    if hasattr(value, "keys"):
        try:
            return {str(k): _jsonable_element(v) for k, v in dict(value).items()}
        except Exception:
            return str(value)
    return str(value)


def _as_list(value: Any) -> list[Any]:
    if value is None:
        return []
    if isinstance(value, list):
        return [_jsonable_element(v) for v in value]
    if isinstance(value, tuple):
        return [_jsonable_element(v) for v in value]
    return [_jsonable_element(value)]


def _as_int(value: Any) -> int | None:
    if value in (None, ""):
        return None
    return int(value)


def _as_float(value: Any) -> float | None:
    if value in (None, ""):
        return None
    return float(value)


def _as_iso_date(value: Any) -> str | None:
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return str(value)[:10]


def _as_loaded_at(value: datetime | str) -> str:
    if isinstance(value, str):
        return value
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()


def _strict_dicts(report: Any, name: str, account: Any) -> Iterator[dict[str, Any]]:
    """The rows of one answer as dicts, read strictly before any projection
    or conversion: the answer must be column names with rows, the names
    unique, and every row as wide as the names. A name given twice would
    keep only one of its values, and a row of another width would drop or
    misplace one, so either stops the run. No rows is a valid answer, and so
    is a NULL Google sent."""
    if report is None:
        raise ExtractionContractError(f"{name}: no answer for account {account}")
    names = getattr(report, "column_names", None)
    results = getattr(report, "results", None)
    if (not isinstance(names, (list, tuple)) or not all(isinstance(n, str) for n in names)
            or not isinstance(results, (list, tuple))):
        raise ExtractionContractError(
            f"{name}: the answer for account {account} is a {type(report).__name__}, "
            "not column names with rows")
    twice = sorted({n for n in names if list(names).count(n) > 1})
    if twice:
        raise ExtractionContractError(f"{name}: column(s) {', '.join(twice)} named twice")
    for row in results:
        if not isinstance(row, (list, tuple)) or len(row) != len(names):
            width = len(row) if isinstance(row, (list, tuple)) else type(row).__name__
            raise ExtractionContractError(
                f"{name}: a row of {width} values under {len(names)} column names")
        yield dict(zip(names, row))


def _report_dicts(report: Any) -> Iterator[dict[str, Any]]:
    if report is None:
        return
    results = getattr(report, "results", None)
    names = getattr(report, "column_names", None)
    if results is not None and names is not None:
        for row in results:
            yield dict(zip(names, row))
        return
    if hasattr(report, "__iter__"):
        for row in report:
            yield row.to_dict() if hasattr(row, "to_dict") else dict(row)
        return
    to_list = getattr(report, "to_list", None)
    if callable(to_list):
        yield from to_list(row_type="dict")


def iter_report_rows(
    report: Any,
    run_id: str,
    loaded_at: datetime | str,
    query_hash: str,
) -> Iterator[dict[str, Any]]:
    """Yield JSON-serializable rows without copying the report into a list.

    Repeated fields stay lists (nested dicts kept as dicts). Money is
    micros INT64. Numeric Google Ads ids are INT64; video_id stays STRING.
    Dates are ISO strings. Every row carries run_id, loaded_at, query_hash.
    """
    loaded = _as_loaded_at(loaded_at)
    for raw in _report_dicts(report):
        yield _converted(raw, run_id, loaded, query_hash)


def _converted(raw: dict[str, Any], run_id: str, loaded: str, query_hash: str, *,
               exact: bool = False) -> dict[str, Any]:
    """One answer row with JSON-serializable values and its load columns.
    With ``exact`` an integer column takes only an exact integer."""
    row: dict[str, Any] = {}
    for key, value in raw.items():
        if key in _META_KEYS:
            continue
        if isinstance(value, (list, tuple)):
            row[key] = _as_list(value)
        elif key in _STRING_ID_KEYS:
            row[key] = None if value in (None, "") else str(value)
        elif key in _EMPTY_AS_NULL_KEYS and value == "":
            row[key] = None
        elif key in _INT_KEYS or key.endswith("_id") or key.endswith("_micros"):
            if exact:
                row[key] = None if value in (None, "") else _exact_int(value, key)
            else:
                row[key] = _as_int(value)
        elif key in _FLOAT_KEYS:
            row[key] = _as_float(value)
        elif key in _DATE_KEYS:
            row[key] = _as_iso_date(value)
        elif isinstance(value, dict):
            row[key] = _as_list([value])
        else:
            row[key] = _jsonable_element(value)
    row["run_id"] = run_id
    row["loaded_at"] = loaded
    row["query_hash"] = query_hash
    return row


class RowSpool:
    """Own NDJSON with append-time date bounds and a count of missing fact dates."""

    def __init__(self) -> None:
        self.file = TemporaryFile(mode="w+b")
        self.min_day: date | None = None
        self.max_day: date | None = None
        self.null_date_count = 0
        self._count = 0

    def append(self, row: dict[str, Any]) -> None:
        """Append a row without retaining its dictionary."""
        raw = row.get("date") or row.get("snapshot_date")
        day = date.fromisoformat(str(raw)[:10]) if raw else None
        self.file.seek(0, 2)
        self.file.write((json.dumps(row, separators=(",", ":")) + "\n").encode("utf-8"))
        self._count += 1
        # Entity rows use snapshot_date for bounds, but cannot qualify as a
        # valid fact spool solely because they carry that snapshot date.
        if not row.get("date"):
            self.null_date_count += 1
        if day is not None:
            self.min_day = min(self.min_day, day) if self.min_day else day
            self.max_day = max(self.max_day, day) if self.max_day else day

    def extend(self, rows: Iterable[dict[str, Any]]) -> None:
        for row in rows:
            self.append(row)

    def __iter__(self) -> Iterator[dict[str, Any]]:
        self.file.seek(0)
        for line in self.file:
            yield json.loads(line)

    def __len__(self) -> int:
        return self._count

    def close(self) -> None:
        self.file.close()


def close_staging(staging: dict[tuple[str, date], Any]) -> None:
    """Release every owned spool, including after extraction or load failure."""
    for rows in staging.values():
        close = getattr(rows, "close", None)
        if callable(close):
            close()
    staging.clear()


def extract_accounts(
    *,
    fetcher: Any,
    accounts: list[str],
    window_start: date,
    window_end: date,
    run_id: str,
    loaded_at: datetime,
    staging: dict[tuple[str, date], RowSpool],
    families: Iterable[str] = POOLED_FAMILIES,
    snapshot_date: date | None = None,
    api_version: str = "v25",
) -> None:
    """Pool disjoint table queries and publish spools only after all succeed.

    Family E is never pooled here: land_breakdowns fetches it first.
    """
    families = tuple(family for family in families if family != "E")
    macros = {
        "start_date": window_start.isoformat(),
        "end_date": window_end.isoformat(),
        "api_version": api_version,
    }
    snap = snapshot_date or window_end
    workers = local()
    spools: list[RowSpool] = []
    spool_lock = Lock()

    def extract_query(
        family: str, name: str,
    ) -> list[tuple[tuple[str, date], RowSpool]]:
        tables = query_tables(name)
        targets = [(table, RowSpool()) for table in tables]
        with spool_lock:
            spools.extend(spool for _, spool in targets)
        # A split query writes each table only the columns of its schema.
        columns = _split_columns(tables) if len(tables) > 1 else None
        account = accounts[0] if accounts else ""
        try:
            if not hasattr(workers, "fetcher"):
                workers.fetcher = worker_fetcher(fetcher)
            sql = load_query(name)
            qhash = hashlib.sha256(sql.encode("utf-8")).hexdigest()
            is_entity = family == "D"
            overlay = query_overlay(name)
            contract = CONTRACTS.get(name)
            for account in accounts:
                report = fetch_family(
                    workers.fetcher, sql, account, macros, overlay=overlay,
                )
                if contract is not None:
                    for split in contract_rows(
                        report, name, contract, account=str(account), run_id=run_id,
                        loaded_at=loaded_at, query_hash=qhash,
                        snapshot_date=snap if is_entity else None,
                    ):
                        for table, spool in targets:
                            spool.append(split[table])
                    del report
                    continue
                marker = COLLECTED_MARKERS.get(name)
                if columns is not None:
                    # A split answer is read strictly and each row checked
                    # against both tables before it is converted, projected
                    # or marked collected.
                    loaded = _as_loaded_at(loaded_at)
                    for raw in _strict_dicts(report, name, account):
                        _check_split_row(name, raw, columns, marker, str(account))
                        row = _converted(raw, run_id, loaded, qhash, exact=True)
                        if is_entity:
                            row["snapshot_date"] = snap.isoformat()
                        if marker is not None:
                            row[marker] = True
                        for table, spool in targets:
                            spool.append(
                                {key: value for key, value in row.items()
                                 if key in columns[table]}
                            )
                    del report
                    continue
                for row in iter_report_rows(report, run_id, loaded_at, qhash):
                    if is_entity:
                        row["snapshot_date"] = snap.isoformat()
                    if marker is not None:
                        row[marker] = True
                    # A fact row without a date is staged too: the loader
                    # rejects and counts it instead of a silent drop.
                    targets[0][1].append(row)
                del report
            day = snap if is_entity else window_end
            return [((table, day), spool) for table, spool in targets]
        except AccountExtractionError:
            raise
        except Exception as exc:
            raise AccountExtractionError(str(account), exc) from exc

    if not accounts:
        return
    completed: dict[tuple[str, date], RowSpool] = {}
    try:
        pool = ThreadPoolExecutor(max_workers=EXTRACTION_WORKERS)
        # SIGTERM leaves running streams behind instead of joining them, so
        # the exit row and the lease release land inside the grace.
        join_workers = True
        try:
            futures = [
                pool.submit(extract_query, family, name)
                for family in families
                for name in QUERY_FAMILIES[family]
            ]
            try:
                for future in as_completed(futures):
                    for key, spool in future.result():
                        completed[key] = spool
            except BaseException as exc:
                for future in futures:
                    future.cancel()
                join_workers = not isinstance(exc, RunTerminated)
                raise
        finally:
            stopping = STATE.stopping or not join_workers
            pool.shutdown(wait=not stopping, cancel_futures=stopping)
        for key, spool in completed.items():
            if key in staging:
                staging[key].extend(spool)
                spool.close()
            else:
                staging[key] = spool
    except BaseException as exc:
        if not (STATE.stopping or isinstance(exc, RunTerminated)):
            for spool in spools:
                spool.close()
        # else: abandoned workers may still write to their spools; the
        # temporary files are unlinked already and go with the process.
        close_staging(staging)
        raise


def monthly_chunks(start: date, end: date) -> list[str]:
    chunks: list[str] = []
    year, month = start.year, start.month
    while date(year, month, 1) <= end:
        chunks.append(f"{year:04d}-{month:02d}")
        month += 1
        if month == 13:
            year += 1
            month = 1
    return chunks


def chunk_bounds(chunk: str, window_start: date, window_end: date) -> tuple[date, date]:
    year_s, month_s = chunk.split("-", 1)
    year, month = int(year_s), int(month_s)
    first = date(year, month, 1)
    last = date(year, month, calendar.monthrange(year, month)[1])
    return max(first, window_start), min(last, window_end)


def wall_start(run_date: date) -> date:
    return run_date - relativedelta(months=GRANULAR_MONTHS)


@dataclass
class BackfillPlan:
    start: date
    wall: date
    clamped: bool
    chunks: list[str]
    pending: list[str]
    checkpoint_hash: str
    pending_by_account: dict[str, list[str]] = field(default_factory=dict)


def checkpoint_hash_for(config: Config) -> str:
    from pmax_pack.pipeline import compute_checkpoint_hash

    return compute_checkpoint_hash(
        all_query_texts(), config.api_version
    )


def _resolved_accounts(config: Config, accounts: Iterable[str] | None) -> list[str]:
    if accounts is not None:
        return [str(a) for a in accounts]
    return [str(a) for a in config.accounts]


def backfill_plan(
    config: Config,
    run_date: date,
    ledger: Any,
    accounts: Iterable[str] | None = None,
    checkpoint_hash: str | None = None,
) -> BackfillPlan:
    """start = max(start_date, run_date - 37 months); monthly pending chunks.

    `accounts` is the resolved set. When `checkpoint_hash` is passed
    (the run-start hash), this function does not read query files.
    Pending state is derived per selected plan account; required families are
    A, B, C (family D is a once-per-run as-of snapshot, not a chunk). Frozen
    chunks are queried once by the report collector that consumes them.
    Window storage has no history chunks or checkpoint reads.
    """
    if config.storage == "window":
        return BackfillPlan(
            start=run_date - timedelta(days=config.reporting_window_days),
            wall=wall_start(run_date), clamped=False, chunks=[], pending=[],
            checkpoint_hash=(
                checkpoint_hash if checkpoint_hash is not None
                else checkpoint_hash_for(config)
            ),
        )
    wall = wall_start(run_date)
    start = config.start_date
    clamped = False
    if start < wall:
        start = wall
        clamped = True
        log.info(
            "start_date clamped to the 37-month granular-data wall: %s",
            start.isoformat(),
        )
    chunks = monthly_chunks(start, run_date)
    ck_hash = checkpoint_hash if checkpoint_hash is not None else checkpoint_hash_for(config)
    resolved = _resolved_accounts(config, accounts)
    pending_by_account: dict[str, list[str]] = {}
    pending: list[str] = []
    seen: set[str] = set()
    for account in resolved:
        acct_pending = ledger.pending_chunks(
            account,
            wall,
            ck_hash,
            chunks,
            FACT_FAMILIES,
        )
        pending_by_account[str(account)] = list(acct_pending)
        for chunk in acct_pending:
            if chunk not in seen:
                pending.append(chunk)
                seen.add(chunk)
    return BackfillPlan(
        start=start,
        wall=wall,
        clamped=clamped,
        chunks=chunks,
        pending=pending,
        checkpoint_hash=ck_hash,
        pending_by_account=pending_by_account,
    )


def record_ledger_error(
    ledger: Any,
    run_id: str,
    stage: str,
    account_id: str | int | None,
    error: str,
    now: datetime | None = None,
) -> None:
    """Pass ledger error text through redact() before write."""
    ledger.stage_finished(
        run_id,
        stage,
        "FAILED",
        account_id,
        None,
        redact(error),
        now=now,
    )


def _table_specs_for(families: Iterable[str]) -> dict[str, Any]:
    from pmax_pack.schema import RAW_TABLES

    return {
        table: RAW_TABLES[table]
        for fam in families
        for name in QUERY_FAMILIES[fam]
        for table in query_tables(name)
        if table in RAW_TABLES
    }


def _check_split_row(name: str, row: dict[str, Any], columns: dict[str, frozenset[str]],
                     marker: str | None, account: str) -> None:
    """A row of a query split over several raw tables, checked against all of
    them before it is converted or projected: every column of either table
    must be in the answer (but the load columns, the snapshot day and the
    collected marker the extractor writes), no other column may be, the
    account must be the request's, and a column either table requires (a
    parent id) must hold a value. A projection would otherwise drop a stray
    column and store a missing one as unset, with its marker saying the
    fields were asked for, and a parent Google did not send would load as
    NULL or as the default 0."""
    from pmax_pack.schema import RAW_TABLES

    written = {*_META_KEYS, "snapshot_date", marker}
    declared = frozenset().union(*columns.values())
    undeclared = sorted(set(row) - declared)
    if undeclared:
        raise ExtractionContractError(f"{name}: undeclared column(s) {', '.join(undeclared)}")
    missing = sorted(declared - set(row) - written)
    if missing:
        raise ExtractionContractError(f"{name}: row without column(s) {', '.join(missing)}")
    required = sorted({field.name for table in columns for field in RAW_TABLES[table].fields
                       if field.mode == "REQUIRED"} - written)
    unset = [column for column in required if row.get(column) in (None, "")]
    if unset:
        raise ExtractionContractError(f"{name}: row without {', '.join(unset)}")
    if not same_account(row.get("account_id"), account):
        raise ExtractionContractError(
            f"{name}: row of account {row.get('account_id')!r} in the answer for {account}"
        )
    for column, keys in REQUIRED_ENTRY_FIELDS.get(name, {}).items():
        for entry in row.get(column) or ():
            unset = [key for key in keys if entry.get(key) is None]
            if unset:
                raise ExtractionContractError(
                    f"{name}: an entry of {column} without {', '.join(unset)}"
                )


def _split_columns(tables: Iterable[str]) -> dict[str, frozenset[str]]:
    from pmax_pack.schema import RAW_TABLES

    return {
        table: frozenset(field.name for field in RAW_TABLES[table].fields)
        for table in tables
    }


def run_backfill(
    *,
    config: Config,
    run_date: date,
    ledger: Any,
    fetcher: Any,
    bq_client: Any,
    accounts: list[str],
    plan_accounts: list[str] | None = None,
    run_id: str,
    loaded_at: datetime,
    families: Iterable[str] = FACT_FAMILIES,
    checkpoint_hash: str | None = None,
    plan: BackfillPlan | None = None,
    lease: Any | None = None,
    now_fn: Callable[[], datetime] | None = None,
    include_entities: bool = True,
    rejected: dict[str, int] | None = None,
) -> int:
    """Extract pending A/B/C chunks, flush, checkpoint; then one D snapshot.

    Chunks never extract family D. After every pending chunk succeeds,
    family D is queried once at `run_date` (as-of) and flushed. Checkpoints
    carry only A/B/C. ``plan_accounts`` scopes checkpoint reads, while every
    resolved ``account`` is extracted, union-written, and checkpointed. A
    failed flush does not write checkpoints. The lease renews (at most one
    object write per few seconds) before each swap and each entity partition
    write. Run mode skips the trailing snapshot because its
    extraction stage already pulled family D. Window storage skips fact chunks
    but an explicit backfill still sweeps landing tables and snapshots family D.
    """
    from pmax_pack.loader import flush_staged, sweep_landing_tables

    if "E" in tuple(families):
        raise ValueError(
            "the monthly backfill never fetches family E: the breakdown reports "
            "are fetched for the night's window only"
        )
    if include_entities:
        sweep_landing_tables(
            bq_client,
            project=config.deployment.project,
            dataset=config.datasets.raw,
            run_id=run_id,
        )

    selected_plan = plan or backfill_plan(
        config,
        run_date,
        ledger,
        accounts=plan_accounts if plan_accounts is not None else accounts,
        checkpoint_hash=checkpoint_hash,
    )
    clock = now_fn or (lambda: datetime.now(timezone.utc))
    family_list = tuple(fam for fam in families if fam != "D") or FACT_FAMILIES
    fact_specs = _table_specs_for(family_list)
    entity_specs = _table_specs_for(("D",))
    before_swap = (lambda: lease.renew(clock())) if lease is not None else None
    load_jobs = 0
    for chunk in selected_plan.pending:
        start, end = chunk_bounds(chunk, selected_plan.start, run_date)
        staging: dict[tuple[str, date], RowSpool] = {}
        log.info(
            "backfill chunk %s accounts=%s window=%s..%s families=%s",
            chunk,
            ",".join(accounts),
            start.isoformat(),
            end.isoformat(),
            ",".join(family_list),
        )
        try:
            extract_accounts(
                fetcher=fetcher,
                accounts=accounts,
                window_start=start,
                window_end=end,
                run_id=run_id,
                loaded_at=loaded_at,
                staging=staging,
                families=family_list,
                snapshot_date=None,
                api_version=config.api_version,
            )
            n = flush_staged(
                bq_client,
                staging,
                project=config.deployment.project,
                dataset=config.datasets.raw,
                window_start=start,
                window_end=end,
                specs=fact_specs,
                run_id=run_id,
                as_of=run_date,
                storage=config.storage,
                env=config.env,
                now_fn=clock,
                before_swap=before_swap,
                rejected=rejected,
                chunk=chunk,
                stage="backfill",
                location=config.deployment.bigquery_location,
            )
        except AccountExtractionError as exc:
            record_ledger_error(ledger, run_id, "backfill", exc.account, str(exc))
            raise
        finally:
            # After SIGTERM load workers may still read these spools.
            if not STATE.stopping:
                close_staging(staging)
        load_jobs += n
        for account in accounts:
            for family in family_list:
                ledger.checkpoint_done(
                    account,
                    chunk,
                    family,
                    selected_plan.checkpoint_hash,
                    run_id,
                    # Stamp the completion, not the stage start.
                    now=clock(),
                )
    if not include_entities:
        return load_jobs
    entity_staging: dict[tuple[str, date], RowSpool] = {}
    try:
        extract_accounts(
            fetcher=fetcher,
            accounts=accounts,
            window_start=run_date,
            window_end=run_date,
            run_id=run_id,
            loaded_at=loaded_at,
            staging=entity_staging,
            families=("D",),
            snapshot_date=run_date,
            api_version=config.api_version,
        )
        load_jobs += flush_staged(
            bq_client,
            entity_staging,
            project=config.deployment.project,
            dataset=config.datasets.raw,
            window_start=run_date,
            window_end=run_date,
            specs=entity_specs,
            run_id=run_id,
            as_of=run_date,
            storage=config.storage,
            env=config.env,
            now_fn=clock,
            before_swap=before_swap,
            chunk="snapshot",
            stage="backfill",
            location=config.deployment.bigquery_location,
        )
    except AccountExtractionError as exc:
        record_ledger_error(ledger, run_id, "backfill", exc.account, str(exc))
        raise
    finally:
        # After SIGTERM load workers may still read these spools.
        if not STATE.stopping:
            close_staging(entity_staging)
    return load_jobs


# --- family E: the breakdown reports ---------------------------------------


def date_chunks(start: date, end: date, days: int | None) -> list[tuple[date, date]]:
    """Consecutive date ranges of ``days`` days covering start..end once."""
    if days is None:
        return [(start, end)]
    if days < 1:
        raise ValueError("a chunk is at least one day")
    chunks = []
    cursor = start
    while cursor <= end:
        stop = min(cursor + timedelta(days=days - 1), end)
        chunks.append((cursor, stop))
        cursor = stop + timedelta(days=1)
    return chunks


def memory_peak(spool_bytes: int = 0) -> dict[str, Any]:
    """The process's memory peak and where the figure comes from.

    Cloud Run counts files written to the filesystem as memory, so the figure
    that can pass a budget is the peak of the container's memory group. Where
    the kernel exposes none, the peak resident size plus the peak spool bytes
    is reported, and the source says that this figure sees less.
    """
    for path in ("/sys/fs/cgroup/memory.peak",
                 "/sys/fs/cgroup/memory/memory.max_usage_in_bytes"):
        try:
            with open(path, encoding="ascii") as handle:
                return {"peak_bytes": int(handle.read().strip()),
                        "source": f"memory group ({path})"}
        except (OSError, ValueError):
            continue
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # Linux reports kilobytes, macOS bytes.
    rss_bytes = rss if sys.platform == "darwin" else rss * 1024
    return {
        "peak_bytes": rss_bytes + spool_bytes,
        "source": "peak resident size plus peak spool bytes (sees less than the memory group)",
    }


@dataclass
class BreakdownLanding:
    """What land_breakdowns put in the run's landing tables."""

    tables: tuple[str, ...]
    accounts: tuple[str, ...]
    window_start: date
    window_end: date
    landing: dict[str, str]
    coverage_landing: str
    stats: dict[str, dict[str, int]]
    peak_spool_bytes: int = 0


def _join_workers(pool: ThreadPoolExecutor, futures: list[Any]) -> None:
    """Wait for every worker; the first error cancels the queued ones.

    SIGTERM leaves the running workers behind at once. Any other error waits
    for them, then raises the strongest error any worker met: a stop before a
    lost lease before the first ordinary error. A run that lost its lease in
    one worker while another failed must leave as a lost lease, or the
    failure hook would read and publish for a run that no longer owns it.
    """
    try:
        for future in as_completed(futures):
            future.result()
    except BaseException as exc:
        for future in futures:
            future.cancel()
        if STATE.stopping or isinstance(exc, RunTerminated):
            pool.shutdown(wait=False, cancel_futures=True)
            raise
        pool.shutdown(wait=True, cancel_futures=True)
        met = [f.exception() for f in futures if f.done() and not f.cancelled()]
        for kind in (RunTerminated, LeaseLost):
            if isinstance(exc, kind):
                raise
            stronger = next((e for e in met if isinstance(e, kind)), None)
            if stronger is not None:
                raise stronger from exc
        raise
    pool.shutdown(wait=True)


def land_breakdowns(
    *,
    fetcher: Any,
    client: Any,
    accounts: list[str],
    window_start: date,
    window_end: date,
    run_id: str,
    loaded_at: datetime,
    project: str,
    dataset: str,
    location: str = "EU",
    env: str = "prod",
    before_load: Callable[[], None] | None = None,
    now_fn: Callable[[], datetime] | None = None,
    tables: Iterable[str] | None = None,
    part_limit_bytes: int = PART_LIMIT_BYTES,
    workers: int = BREAKDOWN_WORKERS,
    api_version: str = "v25",
    timeout_seconds: float | None = None,
) -> BreakdownLanding | None:
    """Fetch family E for every account and land it in bounded parts.

    Each worker owns one table at a time and works through its date chunks in
    order, account by account: fetch one chunk for one account, check it
    against the contract, count its rows per day and append them to the open
    spool. The spool is loaded as one part (an append to the run's landing
    table) when the chunk is done for every account, or earlier at the part
    limit; a part without rows starts no job. The row count each part's job
    reports must equal the rows spooled. When every table is landed, one
    coverage row per table, resolved account and day of the window (zero rows
    included) goes to the coverage landing table. ``before_load`` (the lease
    check) runs before every part. A lost lease and SIGTERM leave this
    function as themselves, never wrapped.
    """
    from pmax_pack import loader
    from pmax_pack.labels import job_labels
    from pmax_pack.schema import BREAKDOWN_COVERAGE, BREAKDOWN_TABLES, RAW_TABLES

    names = tuple(BREAKDOWN_TABLES if tables is None else tables)
    if not names or not accounts:
        return None
    clock = now_fn or (lambda: datetime.now(timezone.utc))
    labels = job_labels(run_id, env, "extract")
    timeout = loader.DEFAULT_LOAD_TIMEOUT_SECONDS if timeout_seconds is None else timeout_seconds
    loader.ensure_dataset(client, project, dataset, location=location)
    for table in (*names, BREAKDOWN_COVERAGE):
        loader.ensure_table(client, RAW_TABLES[table], project=project, dataset=dataset)
    landing = {
        table: loader.create_landing_table(
            client, RAW_TABLES[table], project=project, dataset=dataset,
            run_id=run_id, chunk="family_e", now=clock(),
        )
        for table in (*names, BREAKDOWN_COVERAGE)
    }
    counts: Counter = Counter()
    stats: dict[str, dict[str, int]] = {}
    hashes: dict[str, str] = {}
    lock = Lock()
    open_bytes = {"now": 0, "peak": 0}
    worker_state = local()

    def track(delta: int) -> None:
        with lock:
            open_bytes["now"] += delta
            open_bytes["peak"] = max(open_bytes["peak"], open_bytes["now"])

    def land_part(table: str, spool: RowSpool, size: int) -> int:
        try:
            if not len(spool):
                return 0
            if before_load is not None:
                before_load()
            loader.append_landing_part(
                client, landing[table], spool, RAW_TABLES[table],
                labels=labels, timeout_seconds=timeout,
            )
            return 1
        finally:
            spool.close()
            track(-size)

    def land_table(table: str) -> None:
        contract = CONTRACTS[table]
        if not hasattr(worker_state, "fetcher"):
            worker_state.fetcher = worker_fetcher(fetcher)
        sql = load_query(table)
        qhash = hashlib.sha256(sql.encode("utf-8")).hexdigest()
        overlay = contract.overlay()
        chunks = date_chunks(window_start, window_end, contract.chunk_days)
        table_stats = {"chunks_planned": len(chunks), "chunks_fetched": 0,
                       "parts_loaded": 0, "rows": 0}
        local_counts: Counter = Counter()
        for chunk_start, chunk_end in chunks:
            macros = {"start_date": chunk_start.isoformat(),
                      "end_date": chunk_end.isoformat(), "api_version": api_version}
            spool = RowSpool()
            size = 0
            try:
                for account in accounts:
                    check_stop()
                    report = fetch_family(
                        worker_state.fetcher, sql, account, macros, overlay=overlay,
                    )
                    for stored in contract_rows(
                        report, table, contract, account=str(account), run_id=run_id,
                        loaded_at=loaded_at, query_hash=qhash,
                        chunk=(chunk_start, chunk_end),
                    ):
                        row = stored[table]
                        spool.append(row)
                        local_counts[(table, str(row["account_id"]), row["date"])] += 1
                        grown = spool.file.tell()
                        track(grown - size)
                        size = grown
                        if size >= part_limit_bytes:
                            full, full_size = spool, size
                            spool, size = RowSpool(), 0
                            table_stats["parts_loaded"] += land_part(table, full, full_size)
                    del report
                last, last_size = spool, size
                spool, size = None, 0
                table_stats["parts_loaded"] += land_part(table, last, last_size)
            finally:
                if spool is not None:
                    spool.close()
                    track(-size)
            table_stats["chunks_fetched"] += 1
        table_stats["rows"] = sum(local_counts.values())
        with lock:
            counts.update(local_counts)
            stats[table] = table_stats
            hashes[table] = qhash

    pool = ThreadPoolExecutor(max_workers=max(1, min(workers, len(names))))
    _join_workers(pool, [pool.submit(land_table, table) for table in names])
    coverage = RowSpool()
    loaded = _as_loaded_at(loaded_at)
    days = (window_end - window_start).days + 1
    try:
        for table in names:
            for account in accounts:
                for offset in range(days):
                    day = (window_start + timedelta(days=offset)).isoformat()
                    coverage.append({
                        "run_id": run_id, "loaded_at": loaded, "query_hash": hashes[table],
                        "table_name": table, "account_id": int(account), "date": day,
                        "row_count": counts.get((table, str(account), day), 0),
                    })
        if before_load is not None:
            before_load()
        loader.append_landing_part(
            client, landing[BREAKDOWN_COVERAGE], coverage, RAW_TABLES[BREAKDOWN_COVERAGE],
            labels=labels, timeout_seconds=timeout,
        )
    finally:
        coverage.close()
    return BreakdownLanding(
        tables=names, accounts=tuple(str(a) for a in accounts),
        window_start=window_start, window_end=window_end,
        landing={table: landing[table] for table in names},
        coverage_landing=landing[BREAKDOWN_COVERAGE],
        stats=stats, peak_spool_bytes=open_bytes["peak"],
    )
