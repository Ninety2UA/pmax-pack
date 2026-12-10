"""Row helpers that only tests use; production stages rows in extract_accounts."""
from __future__ import annotations

from collections.abc import Iterable
from datetime import date, datetime
from typing import Any

from pmax_pack.extract import RowSpool, iter_report_rows


def report_to_rows(
    report: Any,
    run_id: str,
    loaded_at: datetime | str,
    query_hash: str,
) -> list[dict[str, Any]]:
    """Return adapted rows as a list."""
    return list(iter_report_rows(report, run_id, loaded_at, query_hash))


def fetched_date_range(rows: Iterable[dict[str, Any]]) -> tuple[date | None, date | None]:
    first = last = None
    for row in rows:
        raw = row.get("date") or row.get("snapshot_date")
        if raw in (None, ""):
            continue
        day = date.fromisoformat(str(raw)[:10])
        first = min(first, day) if first is not None else day
        last = max(last, day) if last is not None else day
    return first, last


def stage_rows(
    staging: dict[tuple[str, date], RowSpool],
    table: str,
    day: date,
    rows: Iterable[dict[str, Any]],
) -> None:
    """Accumulate the per-(table, day) union across accounts.

    An empty row list still creates the key so a successful zero-row
    entity snapshot can flush a complete, empty day partition.
    """
    key = (table, day)
    if key not in staging:
        staging[key] = RowSpool()
    staging[key].extend(rows)
