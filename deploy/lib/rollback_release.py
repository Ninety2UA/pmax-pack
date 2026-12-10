"""What this release changes for the release it can roll back to.

Phase 88 rehearses the rollback to the release that was live before the
upgrade (the anchor named in rollback-anchor.txt). Two facts about the
candidate decide how the anchor's own rebuild can run against the twin, and
both are declared here, once per release, instead of in the phase:

- ADDED_COLUMNS: columns the upgrade adds to tables the anchor still writes
  with positional INSERTs. The rollback drops them before the anchor runs,
  and phase 88 drops the marts ones from the twin and re-adds them after.
  A raw column is listed for the live rollback only: raw is shared with the
  live job, so the twin rehearsal never alters it.
- RETIRED_TABLES: tables the anchor writes and the candidate no longer does.
  "refill" tables hold history the anchor reads but writes one day at a time,
  so the rollback refills the missing days first; "rewrite" tables are
  rewritten across the window by the anchor's own run.

The next release replaces these lists (and RELEASE / ANCHOR_RELEASE) and
leaves phase 88 alone; either list may be empty. tests/unit/test_rollback_release.py
checks the lists against phase 68's migration and the candidate's DDL.

Usage (prints SQL for the marts verify twin only; the refill check also reads raw):
    rollback_release.py twin-sql --project P --twin DATASET --action drop|restore|check
    rollback_release.py refill-check-sql --project P --twin DATASET --raw DATASET \
        --first-day YYYY-MM-DD --last-day YYYY-MM-DD
    rollback_release.py added-column-count
    rollback_release.py refill-tables
"""
from __future__ import annotations

import argparse
from datetime import date
import re
import sys

RELEASE = "v2.2.0"
ANCHOR_RELEASE = "v2.1.0"

# (dataset role, table, column, type), in the order phase 68 adds them.
ADDED_COLUMNS = (
    ("marts", "int_entities_conversion_action", "primary_for_goal", "BOOL"),
    ("marts", "int_lookback_windows", "window_source", "STRING"),
    ("raw", "entities_conversion_action", "primary_for_goal", "BOOL"),
)

ENTITY_KINDS = ("campaign", "asset_group", "asset_group_asset", "asset", "asset_group_signal",
                "campaign_asset", "customer_asset", "conversion_action", "customer")

# table -> "refill" | "rewrite"
RETIRED_TABLES = {
    **{f"stg_entities_{kind}": "refill" for kind in ENTITY_KINDS},
    **{f"stg_{kind}_{grain}": "rewrite"
       for kind, grains in (("volume", ("campaign", "asset_group", "asset")),
                            ("conv", ("campaign", "asset_group", "asset")),
                            ("lag", ("campaign", "asset_group")))
       for grain in grains},
    "mart_asset_performance": "rewrite",
    "mart_campaign_truth": "rewrite",
}

_NAME = re.compile(r"[A-Za-z0-9_-]+")
BT = "`"


def refill_tables() -> list[str]:
    return [table for table, role in RETIRED_TABLES.items() if role == "refill"]


def twin_columns() -> list[tuple[str, str, str]]:
    return [(table, column, kind) for role, table, column, kind in ADDED_COLUMNS if role == "marts"]


def twin_sql(project: str, twin: str, action: str) -> str:
    """drop: remove the added marts columns from the twin before the anchor runs.

    restore: put the twin back into the candidate's shape: re-add those columns
    (ADD COLUMN appends, and each is the last column of its candidate DDL) and
    drop every retired table, which the candidate never writes.

    ADD and DROP COLUMN take no IF EXISTS before the table name (GoogleSQL DDL),
    so a script guard on the twin's INFORMATION_SCHEMA.TABLES skips an absent table.
    """
    _plain(project, twin)
    if action == "check":
        # One row: how many added columns the twin holds again, and how many
        # retired tables are left. Restored means all of the first, none of the
        # second. An empty list counts as 0 rather than an empty IN ().
        columns = ", ".join(f"'{table}.{column}'" for table, column, _ in twin_columns())
        tables = ", ".join(f"'{table}'" for table in RETIRED_TABLES)
        restored = (f"(SELECT COUNT(*) FROM {BT}{project}.{twin}.INFORMATION_SCHEMA.COLUMNS{BT} "
                    f"WHERE CONCAT(table_name, '.', column_name) IN ({columns}))" if columns else "0")
        retired = (f"(SELECT COUNT(*) FROM {BT}{project}.{twin}.INFORMATION_SCHEMA.TABLES{BT} "
                   f"WHERE table_name IN ({tables}))" if tables else "0")
        return f"SELECT {restored} AS restored_columns, {retired} AS retired_tables\n"
    if action not in ("drop", "restore"):
        raise SystemExit(f"rollback_release: unknown action {action!r}")
    lines = []
    for table, column, kind in twin_columns():
        change = (f"DROP COLUMN IF EXISTS {column}" if action == "drop"
                  else f"ADD COLUMN IF NOT EXISTS {column} {kind}")
        lines.append(f"IF EXISTS (SELECT 1 FROM {BT}{project}.{twin}.INFORMATION_SCHEMA.TABLES{BT} "
                     f"WHERE table_name = '{table}') THEN")
        lines.append(f"  ALTER TABLE {BT}{project}.{twin}.{table}{BT} {change};")
        lines.append("END IF;")
    if action == "restore":
        lines.extend(f"DROP TABLE IF EXISTS {BT}{project}.{twin}.{table}{BT};" for table in RETIRED_TABLES)
    # Nothing to change prints nothing; phase 88 then runs no statement.
    return "\n".join(lines) + "\n" if lines else ""


def _plain(*values: str) -> None:
    for value in values:
        if not _NAME.fullmatch(value):
            raise SystemExit(f"rollback_release: not a plain identifier: {value!r}")


def refill_check_sql(project: str, twin: str, raw: str, first_day: str, last_day: str) -> str:
    """One row proving the twin refill, as rollback step 2 decides it
    (docs/migrations/v2.2.0.md, Rollback).

    Every complete (account, snapshot day) between the two days must appear in
    each of the nine stg_entities_* twin tables. A kind with no row there is
    still refillable when raw holds rows for it (`refillable_missing`); with no
    raw rows the kind was empty that day when raw entities_customer holds the
    account and day, and otherwise the raw day is gone (`raw_gaps`). Raw is
    only read.
    """
    _plain(project, twin, raw)
    first, last = (date.fromisoformat(day).isoformat() for day in (first_day, last_day))
    window = f"snapshot_date BETWEEN DATE '{first}' AND DATE '{last}'"
    staged = "\n  UNION ALL ".join(
        f"SELECT DISTINCT '{kind}' AS entity, account_id, snapshot_date "
        f"FROM {BT}{project}.{twin}.stg_entities_{kind}{BT} WHERE {window}" for kind in ENTITY_KINDS)
    raw_counts = "\n  UNION ALL ".join(
        f"SELECT '{kind}' AS entity, account_id, snapshot_date, COUNT(*) AS raw_rows "
        f"FROM {BT}{project}.{raw}.entities_{kind}{BT} WHERE {window} GROUP BY 2, 3" for kind in ENTITY_KINDS)
    kinds = ", ".join(f"'{kind}'" for kind in ENTITY_KINDS)
    return (f"WITH complete AS (\n  SELECT DISTINCT account_id, snapshot_date "
            f"FROM {BT}{project}.{twin}.int_complete_snapshot_days{BT} WHERE {window}\n),\n"
            f"staged AS (\n  {staged}\n),\nraw_counts AS (\n  {raw_counts}\n),\n"
            f"missing AS (\n  SELECT e AS entity, c.account_id, c.snapshot_date, IFNULL(r.raw_rows, 0) AS raw_rows\n"
            f"  FROM complete AS c\n  CROSS JOIN UNNEST([{kinds}]) AS e\n"
            f"  LEFT JOIN staged AS s\n    ON s.entity = e AND s.account_id = c.account_id "
            f"AND s.snapshot_date = c.snapshot_date\n"
            f"  LEFT JOIN raw_counts AS r\n    ON r.entity = e AND r.account_id = c.account_id "
            f"AND r.snapshot_date = c.snapshot_date\n  WHERE s.entity IS NULL\n)\n"
            f"SELECT COUNTIF(m.raw_rows > 0) AS refillable_missing,\n"
            f"  COUNTIF(m.raw_rows = 0 AND k.account_id IS NULL) AS raw_gaps\n"
            f"FROM missing AS m\nLEFT JOIN (SELECT account_id, snapshot_date FROM raw_counts "
            f"WHERE entity = 'customer') AS k\n"
            f"  ON k.account_id = m.account_id AND k.snapshot_date = m.snapshot_date\n")


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="rollback_release.py")
    sub = parser.add_subparsers(dest="command", required=True)
    sql = sub.add_parser("twin-sql")
    sql.add_argument("--project", required=True)
    sql.add_argument("--twin", required=True)
    sql.add_argument("--action", required=True, choices=("drop", "restore", "check"))
    check = sub.add_parser("refill-check-sql")
    for name in ("--project", "--twin", "--raw", "--first-day", "--last-day"):
        check.add_argument(name, required=True)
    sub.add_parser("added-column-count")
    sub.add_parser("refill-tables")
    args = parser.parse_args(argv)
    if args.command == "twin-sql":
        sys.stdout.write(twin_sql(args.project, args.twin, args.action))
    elif args.command == "refill-check-sql":
        sys.stdout.write(refill_check_sql(args.project, args.twin, args.raw, args.first_day, args.last_day))
    elif args.command == "added-column-count":
        print(len(twin_columns()))
    else:
        print(" ".join(refill_tables()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
