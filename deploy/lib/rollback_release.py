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
- ADDED_TABLES: tables the upgrade adds, by dataset role ("raw", "marts",
  "view", "reporting"), in the order phase 68 creates them before it
  validates. A raw table is created through the loader's ensure_table, the
  rest through the manifest's own DDL steps.
- RETIRED_TABLES: tables the anchor writes and the candidate no longer does.
  "refill" tables hold history the anchor reads but writes one day at a time,
  so the rollback refills the missing days first; "rewrite" tables are
  rewritten across the window by the anchor's own run.

Each release pair is one Declaration. DECLARATION names the pair this tree
upgrades and rolls back, and the module-level names below it (RELEASE,
ANCHOR_RELEASE and the lists) are read from it; every function and phase reads
those names. The next release adds its own pair, points DECLARATION at it and
leaves phase 88 alone; any list may be empty. The pairs before it stay as
history, so their tests keep checking what those releases declared.
tests/unit/test_rollback_release.py checks the lists against phase 68's
migration, the candidate's DDL and manifest, and the anchor's source.

Usage (prints SQL for the marts verify twin only; the refill check also reads raw):
    rollback_release.py twin-sql --project P --twin DATASET --action drop|restore|check
    rollback_release.py refill-check-sql --project P --twin DATASET --raw DATASET \
        --first-day YYYY-MM-DD --last-day YYYY-MM-DD [--declared JSON]
    rollback_release.py added-column-count
    rollback_release.py refill-tables     (one JSON array of table names; [] for none)
"""
from __future__ import annotations

import argparse
from datetime import date
import json
import re
import sys
from typing import Mapping, NamedTuple


class Declaration(NamedTuple):
    """What one release adds and retires for the release it rolls back to."""

    release: str
    anchor_release: str
    # (dataset role, table, column, type), in the order phase 68 adds them.
    added_columns: tuple[tuple[str, str, str, str], ...]
    # (dataset role, table), in the order phase 68 creates them.
    added_tables: tuple[tuple[str, str], ...]
    # The reporting DDL steps the anchor already has; phase 68 sends these and
    # the added reporting tables as one named list.
    anchor_reporting_ddl: tuple[str, ...]
    # table -> "refill" | "rewrite"
    retired_tables: Mapping[str, str]


# The eight reporting tables v2.1.0 and v2.2.0 both create.
_EIGHT_REPORTING_DDL = (
    "performance_campaign", "performance_asset_group", "performance_asset",
    "asset_performance", "campaign_truth", "cohort_campaign", "cohort_asset_group",
    "cohort_asset",
)

ENTITY_KINDS = ("campaign", "asset_group", "asset_group_asset", "asset", "asset_group_signal",
                "campaign_asset", "customer_asset", "conversion_action", "customer")

# History: v2.2.0 over v2.1.0, as v2.2.0 declared it. v2.2.0 retired the nine
# stg_entities_* history tables (refilled on a rollback) and the tables the
# v2.1.0 run rewrites, and added three columns. It had no list of added
# tables: its phase 68 sent the eight reporting DDL steps both releases have.
V2_2_0_OVER_V2_1_0 = Declaration(
    release="v2.2.0",
    anchor_release="v2.1.0",
    added_columns=(
        ("marts", "int_entities_conversion_action", "primary_for_goal", "BOOL"),
        ("marts", "int_lookback_windows", "window_source", "STRING"),
        ("raw", "entities_conversion_action", "primary_for_goal", "BOOL"),
    ),
    added_tables=(),
    anchor_reporting_ddl=_EIGHT_REPORTING_DDL,
    retired_tables={
        **{f"stg_entities_{kind}": "refill" for kind in ENTITY_KINDS},
        **{f"stg_{kind}_{grain}": "rewrite"
           for kind, grains in (("volume", ("campaign", "asset_group", "asset")),
                                ("conv", ("campaign", "asset_group", "asset")),
                                ("lag", ("campaign", "asset_group")))
           for grain in grains},
        "mart_asset_performance": "rewrite",
        "mart_campaign_truth": "rewrite",
    },
)

# This release: v2.3.0 over v2.2.0. It adds the policy summary of the asset
# links, four nullable columns at the end of raw entities_asset_group_asset,
# and no marts column. It adds five breakdown reports and the asset approvals
# report: the raw tables, marts, the listing group int table and its view,
# and six reporting tables. It retires no table, so a rollback refills nothing.
V2_3_0_OVER_V2_2_0 = Declaration(
    release="v2.3.0",
    anchor_release="v2.2.0",
    added_columns=(
        ("raw", "entities_asset_group_asset", "policy_approval_status", "STRING"),
        ("raw", "entities_asset_group_asset", "policy_review_status", "STRING"),
        ("raw", "entities_asset_group_asset", "policy_topic_entries",
         "ARRAY<STRUCT<topic STRING, type STRING>>"),
        ("raw", "entities_asset_group_asset", "policy_summary_collected", "BOOL"),
    ),
    added_tables=(
        ("raw", "breakdown_coverage"),
        ("raw", "breakdown_placement"),
        ("marts", "mart_placement"),
        ("reporting", "placements"),
        ("raw", "breakdown_search_term"),
        ("marts", "mart_search_term"),
        ("reporting", "search_terms"),
        ("raw", "breakdown_country"),
        ("raw", "entities_geo_target_country"),
        ("marts", "mart_country"),
        ("reporting", "countries"),
        ("raw", "breakdown_product"),
        ("marts", "mart_product"),
        ("reporting", "products"),
        ("raw", "breakdown_product_group"),
        ("raw", "entities_listing_group_filter"),
        ("marts", "int_entities_listing_group_filter"),
        ("view", "v_int_entities_listing_group_filter"),
        ("marts", "mart_product_group"),
        ("reporting", "product_groups"),
        ("marts", "mart_asset_approvals"),
        ("reporting", "asset_approvals"),
    ),
    anchor_reporting_ddl=_EIGHT_REPORTING_DDL,
    retired_tables={},
)

# The pair this tree upgrades and rolls back.
DECLARATION = V2_3_0_OVER_V2_2_0

RELEASE = DECLARATION.release
ANCHOR_RELEASE = DECLARATION.anchor_release
ADDED_COLUMNS = DECLARATION.added_columns
ADDED_TABLES = DECLARATION.added_tables
ANCHOR_REPORTING_DDL = DECLARATION.anchor_reporting_ddl
RETIRED_TABLES = DECLARATION.retired_tables

# Phase 68 marks each release's ADD COLUMN lines with this comment, so the
# comparison with ADDED_COLUMNS reads this release's lines only.
RELEASE_MARK = "-- columns added by release "
# Any text that adds a column, in any case and spacing: a release section's
# statement that holds it is read in full or refused.
_ANY_ADD = re.compile(r"\bADD\s+COLUMN\b", re.IGNORECASE)
# One ALTER TABLE may add several columns, each clause after a comma.
_ALTER_ADD = re.compile(r"ALTER\s+TABLE\s+`[^`.\s]+\.(\w+)\.(\w+)`\s+(.+)", re.DOTALL)
_ADD_CLAUSE = re.compile(r"ADD\s+COLUMN\s+IF\s+NOT\s+EXISTS\s+(\w+)\s+(.+)", re.DOTALL)
_SCALAR = re.compile(r"[A-Z][A-Z0-9_]*")
_FIELD = re.compile(r"(\w+)\s+(.+)", re.DOTALL)

_NAME = re.compile(r"[A-Za-z0-9_-]+")
# The form of a refill table name; phase 88 holds the declared list to it too.
REFILL_TABLE = re.compile(r"stg_entities_[a-z_]+")
BT = "`"


ROLES = ("refill", "rewrite")


def refill_tables() -> list[str]:
    """The refill tables, after the declaration is checked: every role is
    refill or rewrite, and every refill table is a stg_entities_* name. A
    misspelled role is an error here, never a table quietly left out."""
    for table, role in RETIRED_TABLES.items():
        if role not in ROLES:
            raise SystemExit(f"rollback_release: {table} has the role {role!r}, not refill or rewrite")
        if not _NAME.fullmatch(table):
            raise SystemExit(f"rollback_release: not a plain table name: {table!r}")
    tables = [table for table, role in RETIRED_TABLES.items() if role == "refill"]
    for table in tables:
        if not REFILL_TABLE.fullmatch(table):
            raise SystemExit(f"rollback_release: not a stg_entities_* refill table: {table!r}")
    return tables


def handed_over(text: str) -> list[str]:
    """The refill list a caller captured from `refill-tables`, refused unless
    it is exactly the declared list. Each consumer of that list runs this, so
    the list phase 88 checked is the list every step uses."""
    try:
        tables = json.loads(text)
    except ValueError:
        tables = None
    if tables != refill_tables():
        raise SystemExit("rollback_release: the refill list handed over is not the one this release declares")
    return tables


def reporting_ddl_steps() -> tuple[str, ...]:
    """The reporting DDL steps phase 68 sends: the anchor's and the added ones."""
    return (*ANCHOR_REPORTING_DDL,
            *(table for role, table in ADDED_TABLES if role == "reporting"))


def _top_level(text: str, separator: str) -> list[str]:
    """``text`` split on ``separator`` outside <...> and (...); unbalanced
    brackets are refused."""
    parts, depth, start = [], 0, 0
    for at, char in enumerate(text):
        if char in "<(":
            depth += 1
        elif char in ">)":
            depth -= 1
            if depth < 0:
                raise ValueError(f"unbalanced brackets in {text!r}")
        elif char == separator and depth == 0:
            parts.append(text[start:at])
            start = at + 1
    if depth:
        raise ValueError(f"unbalanced brackets in {text!r}")
    return [*parts, text[start:]]


def _column_type(text: str) -> str:
    """A column type as GoogleSQL writes it, spacing made plain: a scalar
    without parameters, ARRAY<type> or STRUCT<name type, ...>, then an
    optional NOT NULL. Anything else is refused."""
    text = " ".join(text.split())
    required = text.endswith(" NOT NULL")
    if required:
        text = text[:-len(" NOT NULL")].rstrip()
    if _SCALAR.fullmatch(text):
        kind = text
    elif (match := re.fullmatch(r"(ARRAY|STRUCT)\s*<(.*)>", text)) is not None:
        inner = match[2].strip()
        if match[1] == "ARRAY":
            kind = f"ARRAY<{_column_type(inner)}>"
        else:
            fields = []
            for part in _top_level(inner, ","):
                field = _FIELD.fullmatch(part.strip())
                if field is None:
                    raise ValueError(f"not a STRUCT field: {part.strip()!r}")
                fields.append(f"{field[1]} {_column_type(field[2])}")
            kind = f"STRUCT<{', '.join(fields)}>"
    else:
        raise ValueError(f"not a column type this reader knows: {text!r}")
    return f"{kind} NOT NULL" if required else kind


def _added_by(statement: str) -> list[tuple[str, str, str, str]]:
    """The columns one ALTER TABLE statement adds, every clause read in full."""
    match = _ALTER_ADD.fullmatch(statement.strip())
    if match is None:
        raise ValueError("not ALTER TABLE `project.dataset.table` followed by its clauses")
    added = []
    for clause in _top_level(match[3], ","):
        read = _ADD_CLAUSE.fullmatch(clause.strip())
        if read is None:
            raise ValueError(f"not an ADD COLUMN IF NOT EXISTS clause: {' '.join(clause.split())!r}")
        added.append((match[1], match[2], read[1], _column_type(read[2])))
    return added


def release_add_columns(script: str, release: str = RELEASE) -> list[tuple[str, str, str, str]]:
    """(dataset, table, column, type) of each column one release adds.

    A release's section follows its RELEASE_MARK comment line up to the next
    mark; other comment lines in it are left out. The section is read by
    statement, each ended by a semicolon, whatever its lines and spacing. A
    statement may add several columns, and a type may be a repeated record,
    such as ARRAY<STRUCT<topic STRING, type STRING>>. A statement of the
    section that adds a column and is not read in full stops the reader, as
    does an add with no semicolon after it.
    """
    section: list[str] = []
    current = None
    for line in script.splitlines():
        text = line.strip()
        if text.startswith(RELEASE_MARK):
            current = text[len(RELEASE_MARK):].strip()
            continue
        if current == release and not text.startswith("--"):
            section.append(line)
    *statements, rest = "\n".join(section).split(";")
    if _ANY_ADD.search(rest):
        raise SystemExit(f"rollback_release: release {release} adds a column in text with no semicolon after "
                         f"it: {' '.join(rest.split())[:200]!r}")
    columns = []
    for statement in statements:
        if not _ANY_ADD.search(statement):
            continue
        try:
            columns.extend(_added_by(statement))
        except ValueError as exc:
            raise SystemExit(f"rollback_release: release {release} has a statement this reader cannot read in "
                             f"full ({exc}): {' '.join(statement.split())[:300]!r}") from None
    return columns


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
    refill_tables()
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


def refill_check_sql(project: str, twin: str, raw: str, first_day: str, last_day: str,
                     declared: str | None = None) -> str:
    """One row proving the twin refill, as rollback step 2 decides it
    (docs/migrations/v2.2.0.md, Rollback).

    Every complete (account, snapshot day) between the two days must appear in
    each stg_entities_* twin table refill_tables() declares. A kind with no row
    there is still refillable when raw holds rows for it (`refillable_missing`);
    with no raw rows the kind was empty that day when raw entities_customer
    holds the account and day, and otherwise the raw day is gone (`raw_gaps`).
    Raw is only read. When the list leaves stg_entities_customer out, raw
    entities_customer is read on its own for that last test. For v2.2.0's nine
    tables the SQL is the one this check has always rendered.
    """
    _plain(project, twin, raw)
    tables = refill_tables() if declared is None else handed_over(declared)
    if not tables:
        raise SystemExit("rollback_release: no refill table is declared, so there is nothing to check")
    kinds = [table.removeprefix("stg_entities_") for table in tables]
    first, last = (date.fromisoformat(day).isoformat() for day in (first_day, last_day))
    window = f"snapshot_date BETWEEN DATE '{first}' AND DATE '{last}'"
    staged = "\n  UNION ALL ".join(
        f"SELECT DISTINCT '{kind}' AS entity, account_id, snapshot_date "
        f"FROM {BT}{project}.{twin}.stg_entities_{kind}{BT} WHERE {window}" for kind in kinds)
    raw_counts = "\n  UNION ALL ".join(
        f"SELECT '{kind}' AS entity, account_id, snapshot_date, COUNT(*) AS raw_rows "
        f"FROM {BT}{project}.{raw}.entities_{kind}{BT} WHERE {window} GROUP BY 2, 3" for kind in kinds)
    names = ", ".join(f"'{kind}'" for kind in kinds)
    if "customer" in kinds:
        customer_cte = ""
        customer_rows = "(SELECT account_id, snapshot_date FROM raw_counts WHERE entity = 'customer')"
    else:
        # One row per account and day: a day raw holds twice must not double the join.
        customer_cte = (f"customer_days AS (\n  SELECT DISTINCT account_id, snapshot_date "
                        f"FROM {BT}{project}.{raw}.entities_customer{BT} WHERE {window}\n),\n")
        customer_rows = "customer_days"
    return (f"WITH complete AS (\n  SELECT DISTINCT account_id, snapshot_date "
            f"FROM {BT}{project}.{twin}.int_complete_snapshot_days{BT} WHERE {window}\n),\n"
            f"staged AS (\n  {staged}\n),\nraw_counts AS (\n  {raw_counts}\n),\n{customer_cte}"
            f"missing AS (\n  SELECT e AS entity, c.account_id, c.snapshot_date, IFNULL(r.raw_rows, 0) AS raw_rows\n"
            f"  FROM complete AS c\n  CROSS JOIN UNNEST([{names}]) AS e\n"
            f"  LEFT JOIN staged AS s\n    ON s.entity = e AND s.account_id = c.account_id "
            f"AND s.snapshot_date = c.snapshot_date\n"
            f"  LEFT JOIN raw_counts AS r\n    ON r.entity = e AND r.account_id = c.account_id "
            f"AND r.snapshot_date = c.snapshot_date\n  WHERE s.entity IS NULL\n)\n"
            f"SELECT COUNTIF(m.raw_rows > 0) AS refillable_missing,\n"
            f"  COUNTIF(m.raw_rows = 0 AND k.account_id IS NULL) AS raw_gaps\n"
            f"FROM missing AS m\nLEFT JOIN {customer_rows} AS k\n"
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
    check.add_argument("--declared", help="the JSON array refill-tables printed; refused unless it is the declaration")
    sub.add_parser("added-column-count")
    sub.add_parser("refill-tables")
    args = parser.parse_args(argv)
    if args.command == "twin-sql":
        sys.stdout.write(twin_sql(args.project, args.twin, args.action))
    elif args.command == "refill-check-sql":
        sys.stdout.write(refill_check_sql(args.project, args.twin, args.raw, args.first_day, args.last_day,
                                          args.declared))
    elif args.command == "added-column-count":
        print(len(twin_columns()))
    else:
        print(json.dumps(refill_tables()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
