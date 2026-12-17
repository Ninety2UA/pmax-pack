#!/usr/bin/env python3
"""Compare two versions of the pack's tables and say exactly what changed.

Two subcommands:

    snapshot  Read tables from one BigQuery dataset (table reads only, never a
              write) into a local DuckDB file.
    diff      Compare two snapshots table by table on each table's key columns:
              rows only in A, rows only in B, and for rows in both the columns
              that differ, with counts and, for numeric columns, the sum of the
              differences (B minus A).

Floats are never compared bit for bit: FLOAT64 sums move in the last bit
between runs. A float pair is equal when |a - b| <= atol + rtol * max(|a|, |b|).
Integers, NUMERIC money, text, dates and lists compare exactly; NULL equals NULL.

Exit codes: 0 identical (or every difference inside --expect), 1 different,
2 usage or input error.

Usage:
    PMAX_CONFIG=config.yaml python scripts/twin_diff.py snapshot --out DIR [--twin] [--with-marts]
    python scripts/twin_diff.py diff DIR_A DIR_B [--expect FILE] [--json]
"""
from __future__ import annotations

import argparse
import base64
import json
import math
import os
import sys
import tempfile
from collections.abc import Iterable, Iterator, Sequence
from datetime import date, datetime, time, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb

PRODUCT = Path(__file__).resolve().parents[1]
DDL_ROOT = PRODUCT / "src" / "pmax_pack" / "sql" / "ddl"
SNAPSHOT_FILE = "snapshot.duckdb"
META_TABLE = "_snapshot_meta"

PUBLISHED_TABLES = (
    "performance_campaign",
    "performance_asset_group",
    "performance_asset",
    "asset_performance",
    "campaign_truth",
    "cohort_campaign",
    "cohort_asset_group",
    "cohort_asset",
    "placements",
    "search_terms",
    "countries",
    "products",
    "product_groups",
    "asset_approvals",
)

# The identifying columns of each published table. The reporting views group
# by more columns (names, statuses), but those follow from these ids, so a
# renamed campaign shows as a changed column, not as one removed and one added row.
_PERFORMANCE_KEY = ["date", "account_id", "campaign_id", "metric_basis", "ad_network_type",
                    "conversion_action_id"]
_ASSET_KEY = ["date", "account_id", "campaign_id", "asset_group_id", "asset_id", "field_type",
              "metric_basis", "ad_network_type", "conversion_action_id"]
_COHORT_TAIL = ["ad_network_type", "metric_basis", "conversion_action_id", "cohort_day",
                "is_window_rung", "cohort_counting"]
_BREAKDOWN_KEY = ["date", "account_id", "campaign_id", "ad_network_type"]
_PRODUCT_KEY = ["product_merchant_id", "product_channel", "product_language", "product_feed_label",
                "product_item_id", "product_title", "product_brand", "product_type_l1",
                "product_type_l2", "product_type_l3", "product_type_l4", "product_type_l5"]
KEYS: dict[str, list[str]] = {
    "performance_campaign": _PERFORMANCE_KEY,
    "performance_asset_group": _PERFORMANCE_KEY[:3] + ["asset_group_id"] + _PERFORMANCE_KEY[3:],
    "performance_asset": _ASSET_KEY,
    "asset_performance": _ASSET_KEY,
    "campaign_truth": ["date", "account_id", "campaign_id", "ad_network_type"],
    "cohort_campaign": ["click_date", "account_id", "campaign_id"] + _COHORT_TAIL,
    "cohort_asset_group": ["click_date", "account_id", "campaign_id", "asset_group_id"] + _COHORT_TAIL,
    "cohort_asset": ["click_date", "account_id", "campaign_id", "asset_group_id", "asset_id",
                     "field_type"] + _COHORT_TAIL,
    # The breakdown reports: every returned dimension is part of the key.
    "placements": _BREAKDOWN_KEY + ["placement_type", "placement", "display_name", "target_url"],
    "search_terms": _BREAKDOWN_KEY + ["search_term"],
    "countries": _BREAKDOWN_KEY + ["country_criterion_id", "location_targeted"],
    "products": _BREAKDOWN_KEY + _PRODUCT_KEY,
    "product_groups": ["date", "account_id", "campaign_id", "asset_group_id", "ad_network_type",
                       "listing_group_filter_id", "listing_group_type", "listing_source"],
    "asset_approvals": ["snapshot_date", "account_id", "campaign_id", "asset_group_id", "asset_id",
                        "field_type"],
}
# The marts behind them, by the name the mart prefix leaves.
KEYS.update({"placement": KEYS["placements"], "search_term": KEYS["search_terms"],
             "country": KEYS["countries"], "product": KEYS["products"],
             "product_group": KEYS["product_groups"]})
DEFAULT_IGNORE = ("run_id",)
DEFAULT_ATOL = 1e-9
DEFAULT_RTOL = 1e-9
DEFAULT_EXAMPLES = 3

_INTEGER_TYPES = {"TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT", "UTINYINT",
                  "USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT"}
_APPROX_TYPES = {"FLOAT", "DOUBLE", "REAL"}

_BQ_TO_DUCKDB = {
    "STRING": "VARCHAR",
    "INTEGER": "BIGINT",
    "INT64": "BIGINT",
    "FLOAT": "DOUBLE",
    "FLOAT64": "DOUBLE",
    "NUMERIC": "DECIMAL(38,9)",
    "BIGNUMERIC": "VARCHAR",
    "BOOLEAN": "BOOLEAN",
    "BOOL": "BOOLEAN",
    "DATE": "DATE",
    "DATETIME": "TIMESTAMP",
    "TIMESTAMP": "TIMESTAMP",
    "TIME": "TIME",
    "BYTES": "VARCHAR",
    "JSON": "VARCHAR",
    "GEOGRAPHY": "VARCHAR",
    "RECORD": "VARCHAR",
    "STRUCT": "VARCHAR",
}


class UsageError(Exception):
    """Bad arguments or unreadable input; exit code 2."""


def mart_tables() -> tuple[str, ...]:
    """The mart tables the pack declares with a DDL file."""
    return tuple(sorted(path.stem for path in DDL_ROOT.glob("mart_*.sql")))


def key_for(table: str, columns: Sequence[str], override: dict[str, list[str]] | None = None) -> list[str]:
    """Return the key columns for a table present in `columns`."""
    if override and table in override:
        return list(override[table])
    base = table[len("mart_"):] if table.startswith("mart_") else table
    if base in KEYS:
        return [column for column in KEYS[base] if column in columns]
    return []


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


# ---------------------------------------------------------------- snapshot


class BigQueryReader:
    """Read-only access to one project: table schemas and table reads."""

    def __init__(self, project: str, client: Any = None) -> None:
        if client is None:
            from google.cloud import bigquery

            client = bigquery.Client(project=project)
        self.project = project
        self.client = client

    def _table(self, dataset: str, table: str) -> Any:
        return self.client.get_table(f"{self.project}.{dataset}.{table}")

    def schema(self, dataset: str, table: str) -> list[tuple[str, str, str]]:
        return [(field.name, field.field_type, field.mode or "NULLABLE")
                for field in self._table(dataset, table).schema]

    def rows(self, dataset: str, table: str) -> Iterator[dict[str, Any]]:
        bq_table = self._table(dataset, table)
        for row in self.client.list_rows(bq_table, page_size=50_000):
            yield dict(row.items())

    def describe(self, dataset: str) -> str:
        return f"{self.project}.{dataset}"


def _duckdb_type(field_type: str, mode: str) -> str:
    base = _BQ_TO_DUCKDB.get(field_type.upper(), "VARCHAR")
    if mode.upper() == "REPEATED":
        return "VARCHAR[]" if base == "VARCHAR" and field_type.upper() in {"RECORD", "STRUCT", "JSON"} else base + "[]"
    return base


def _json_value(value: Any, field_type: str) -> Any:
    if value is None:
        return None
    kind = field_type.upper()
    if isinstance(value, list):
        return [_json_value(item, field_type) for item in value]
    if kind in {"RECORD", "STRUCT", "JSON"}:
        return json.dumps(value, default=str, sort_keys=True)
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc).replace(tzinfo=None)
        return value.isoformat(sep=" ")
    if isinstance(value, (date, time)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, bytes):
        return base64.b64encode(value).decode("ascii")
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def snapshot(reader: Any, dataset: str, tables: Iterable[str], out_dir: Path) -> Path:
    """Copy each table of one dataset into OUT_DIR/snapshot.duckdb; return the file path."""
    return write_snapshot(reader, [(dataset, table) for table in tables], out_dir)


def write_snapshot(reader: Any, plan: Sequence[tuple[str, str]], out_dir: Path) -> Path:
    """Copy each (dataset, table) into OUT_DIR/snapshot.duckdb; return the file path."""
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    target = out_dir / SNAPSHOT_FILE
    if target.exists():
        target.unlink()
    taken_at = datetime.now(timezone.utc).replace(tzinfo=None)
    with duckdb.connect(str(target)) as con:
        con.execute(
            f"CREATE TABLE {META_TABLE} (table_name VARCHAR, source VARCHAR, row_count BIGINT,"
            " taken_at TIMESTAMP, schema_json VARCHAR)"
        )
        for dataset, table in plan:
            schema = reader.schema(dataset, table)
            columns = [(name, _duckdb_type(kind, mode), kind) for name, kind, mode in schema]
            ddl = ", ".join(f"{_quote(name)} {duck}" for name, duck, _ in columns)
            con.execute(f"CREATE TABLE {_quote(table)} ({ddl})")
            count = 0
            with tempfile.NamedTemporaryFile(
                "w", suffix=".jsonl", dir=out_dir, delete=False, encoding="utf-8"
            ) as handle:
                staging = Path(handle.name)
                for row in reader.rows(dataset, table):
                    record = {name: _json_value(row.get(name), kind) for name, _, kind in columns}
                    handle.write(json.dumps(record) + "\n")
                    count += 1
            try:
                if count:
                    spec = "{" + ", ".join(
                        f"{json.dumps(name)}: {json.dumps(duck)}" for name, duck, _ in columns
                    ) + "}"
                    con.execute(
                        f"INSERT INTO {_quote(table)} SELECT * FROM read_json(?, "
                        f"format = 'newline_delimited', columns = {spec})",
                        [str(staging)],
                    )
            finally:
                staging.unlink(missing_ok=True)
            con.execute(
                f"INSERT INTO {META_TABLE} VALUES (?, ?, ?, ?, ?)",
                [table, reader.describe(dataset), count, taken_at, json.dumps(schema)],
            )
    return target


# -------------------------------------------------------------------- diff


def _resolve(path: Path | str) -> Path:
    path = Path(path)
    if path.is_dir():
        path = path / SNAPSHOT_FILE
    if not path.is_file():
        raise UsageError(f"no snapshot at {path}")
    return path


def _columns(con: duckdb.DuckDBPyConnection, alias: str) -> dict[str, dict[str, str]]:
    rows = con.execute(
        "SELECT table_name, column_name, data_type FROM duckdb_columns()"
        " WHERE database_name = ? AND schema_name = 'main' ORDER BY table_name, column_index",
        [alias],
    ).fetchall()
    tables: dict[str, dict[str, str]] = {}
    for table, column, kind in rows:
        if table == META_TABLE:
            continue
        tables.setdefault(table, {})[column] = kind
    return tables


def _kind(data_type: str) -> str:
    upper = data_type.upper()
    if upper in _INTEGER_TYPES:
        return "integer"
    if upper in _APPROX_TYPES:
        return "approx"
    if upper.startswith("DECIMAL"):
        # Money is NUMERIC: two decimals are equal only when they are equal.
        return "decimal"
    return "exact"


def _plain(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if isinstance(value, Decimal):
        # A NUMERIC keeps every digit: as a float, two costs one micro apart
        # would print as the same number.
        return str(value)
    if isinstance(value, (date, datetime, time)):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return [_plain(item) for item in value]
    if isinstance(value, dict):
        return {str(k): _plain(v) for k, v in value.items()}
    return str(value)


def _diff_table(
    con: duckdb.DuckDBPyConnection,
    table: str,
    cols_a: dict[str, str],
    cols_b: dict[str, str],
    *,
    ignore: set[str],
    keys: dict[str, list[str]] | None,
    atol: float,
    rtol: float,
    examples: int,
) -> dict[str, Any]:
    common = [column for column in cols_a if column in cols_b]
    result: dict[str, Any] = {
        "columns_only_a": [c for c in cols_a if c not in cols_b and c not in ignore],
        "columns_only_b": [c for c in cols_b if c not in cols_a and c not in ignore],
        "type_changes": {c: [cols_a[c], cols_b[c]] for c in common
                         if cols_a[c] != cols_b[c] and c not in ignore},
    }
    key = key_for(table, common, keys)
    if not key:
        key = [c for c in common if c not in ignore
               and _kind(cols_a[c]) not in ("approx", "decimal")
               and _kind(cols_b[c]) not in ("approx", "decimal")]
    compared = [c for c in common if c not in key and c not in ignore]
    result["key"] = key
    q = _quote
    order = ", ".join(f"{q(c)} NULLS FIRST" for c in compared) or "1"
    partition = ", ".join(q(c) for c in key) or "1"

    def side(alias: str) -> str:
        return (f"SELECT *, ROW_NUMBER() OVER (PARTITION BY {partition} ORDER BY {order}) AS __ord"
                f" FROM {alias}.main.{q(table)}")

    join = " AND ".join([f"A.{q(c)} IS NOT DISTINCT FROM B.{q(c)}" for c in key] + ["A.__ord = B.__ord"])
    select = ["A.__ord IS NOT NULL AS __in_a", "B.__ord IS NOT NULL AS __in_b"]
    select += [f"COALESCE(A.{q(c)}, B.{q(c)}) AS {q('k_' + c)}" for c in key]
    for c in compared:
        select += [f"A.{q(c)} AS {q('a_' + c)}", f"B.{q(c)} AS {q('b_' + c)}"]
    con.execute(f"CREATE OR REPLACE TEMP TABLE __joined AS SELECT {', '.join(select)}"
                f" FROM ({side('a')}) A FULL OUTER JOIN ({side('b')}) B ON {join}")
    for alias, label in (("a", "duplicate_keys_a"), ("b", "duplicate_keys_b")):
        result[label] = con.execute(
            f"SELECT COUNT(*) FROM (SELECT 1 FROM {alias}.main.{q(table)} GROUP BY {partition}"
            " HAVING COUNT(*) > 1)"
        ).fetchone()[0]
    result["rows_a"], result["rows_b"], result["only_a"], result["only_b"] = con.execute(
        "SELECT COUNT(*) FILTER (WHERE __in_a), COUNT(*) FILTER (WHERE __in_b),"
        " COUNT(*) FILTER (WHERE __in_a AND NOT __in_b), COUNT(*) FILTER (WHERE __in_b AND NOT __in_a)"
        " FROM __joined"
    ).fetchone()
    key_select = ", ".join(f"{q('k_' + c)} AS {q(c)}" for c in key) or "NULL AS __no_key"
    for flag, label in (("__in_a AND NOT __in_b", "only_a_examples"), ("__in_b AND NOT __in_a", "only_b_examples")):
        cursor = con.execute(f"SELECT {key_select} FROM __joined WHERE {flag} ORDER BY ALL LIMIT {int(examples)}")
        names = [d[0] for d in cursor.description]
        result[label] = [{n: _plain(v) for n, v in zip(names, row)} for row in cursor.fetchall()]

    changed: dict[str, Any] = {}
    for c in compared:
        a, b = q("a_" + c), q("b_" + c)
        kinds = {_kind(cols_a[c]), _kind(cols_b[c])}
        numeric = kinds <= {"integer", "approx", "decimal"}
        if numeric and "approx" in kinds:
            da, db = f"CAST({a} AS DOUBLE)", f"CAST({b} AS DOUBLE)"
            differs = (f"NOT (({a} IS NULL AND {b} IS NULL) OR ({a} IS NOT NULL AND {b} IS NOT NULL"
                       f" AND ABS({da} - {db}) <= {atol!r} + {rtol!r} * GREATEST(ABS({da}), ABS({db}))))")
        elif numeric or cols_a[c] == cols_b[c]:
            differs = f"{a} IS DISTINCT FROM {b}"
        else:
            differs = f"CAST({a} AS VARCHAR) IS DISTINCT FROM CAST({b} AS VARCHAR)"
        where = f"__in_a AND __in_b AND ({differs})"
        # Without a float column the difference is summed exactly, as the
        # columns are compared; with one, as a float.
        exact = numeric and "approx" not in kinds
        if exact:
            rows, total = con.execute(
                f"SELECT COUNT(*), SUM({b} - {a}) FROM __joined WHERE {where}").fetchone()
        elif numeric:
            rows, total = con.execute(
                f"SELECT COUNT(*), SUM(CAST({b} AS DOUBLE) - CAST({a} AS DOUBLE)) FROM __joined WHERE {where}"
            ).fetchone()
        else:
            rows, total = con.execute(f"SELECT COUNT(*), NULL FROM __joined WHERE {where}").fetchone()
        if not rows:
            continue
        entry: dict[str, Any] = {"rows": rows}
        ranking = [q("k_" + k) + " NULLS FIRST" for k in key] or ["1"]
        if exact:
            entry["sum_diff"] = total if total is not None else 0
            ranking.insert(0, f"ABS(COALESCE({b}, 0) - COALESCE({a}, 0)) DESC")
        elif numeric:
            entry["sum_diff"] = float(total or 0.0)
            ranking.insert(0, f"ABS(COALESCE(CAST({b} AS DOUBLE), 0) - COALESCE(CAST({a} AS DOUBLE), 0)) DESC")
        cursor = con.execute(
            f"SELECT {key_select}, {a} AS __a, {b} AS __b FROM __joined WHERE {where}"
            f" ORDER BY {', '.join(ranking)} LIMIT {int(examples)}"
        )
        names = [d[0] for d in cursor.description]
        entry["examples"] = [
            {"key": {n: _plain(v) for n, v in zip(names[:-2], row[:-2])},
             "a": _plain(row[-2]), "b": _plain(row[-1])}
            for row in cursor.fetchall()
        ]
        changed[c] = entry
    result["changed_columns"] = changed
    result["identical"] = not (
        result["only_a"] or result["only_b"] or changed or result["columns_only_a"]
        or result["columns_only_b"] or result["type_changes"]
    )
    return result


def diff_snapshots(
    path_a: Path | str,
    path_b: Path | str,
    *,
    tables: Sequence[str] | None = None,
    ignore: Iterable[str] = (),
    keys: dict[str, list[str]] | None = None,
    atol: float = DEFAULT_ATOL,
    rtol: float = DEFAULT_RTOL,
    examples: int = DEFAULT_EXAMPLES,
    include_run_id: bool = False,
) -> dict[str, Any]:
    """Compare two snapshot files; return a JSON-ready result."""
    file_a, file_b = _resolve(path_a), _resolve(path_b)
    ignored = set(ignore) | (set() if include_run_id else set(DEFAULT_IGNORE))
    con = duckdb.connect()
    try:
        con.execute(f"ATTACH {_literal(str(file_a))} AS a (READ_ONLY)")
        con.execute(f"ATTACH {_literal(str(file_b))} AS b (READ_ONLY)")
        cols_a, cols_b = _columns(con, "a"), _columns(con, "b")
        names = list(tables) if tables else sorted(set(cols_a) | set(cols_b))
        out: dict[str, Any] = {}
        for table in names:
            if table not in cols_a or table not in cols_b:
                missing = "a" if table not in cols_a else "b"
                if table not in cols_a and table not in cols_b:
                    missing = "both"
                out[table] = {"missing": missing, "identical": False}
                continue
            out[table] = _diff_table(con, table, cols_a[table], cols_b[table], ignore=ignored,
                                     keys=keys, atol=atol, rtol=rtol, examples=examples)
    finally:
        con.close()
    return {
        "a": str(file_a),
        "b": str(file_b),
        "ignored_columns": sorted(ignored),
        "atol": atol,
        "rtol": rtol,
        "tables": out,
        "identical": all(t["identical"] for t in out.values()),
    }


# ------------------------------------------------------------- expectations


def check_expectations(result: dict[str, Any], expect: dict[str, Any]) -> list[str]:
    """Return every difference outside the expected list (empty when inside)."""
    allowed = expect.get("tables", {}) if isinstance(expect, dict) else {}
    outside: list[str] = []
    for table, diff in result["tables"].items():
        spec = allowed.get(table, {})
        if diff.get("missing"):
            if spec.get("missing") != diff["missing"]:
                outside.append(f"{table}: table missing in {diff['missing']}")
            continue
        for field, label in (("only_b", "added_keys"), ("only_a", "removed_keys")):
            want = int(spec.get(label, 0))
            if diff[field] != want:
                outside.append(f"{table}: {label.replace('_', ' ')} {diff[field]}, expected {want}")
        for field, label in (("columns_only_b", "columns_added"), ("columns_only_a", "columns_removed")):
            if sorted(diff[field]) != sorted(spec.get(label, [])):
                outside.append(f"{table}: {label.replace('_', ' ')} {diff[field]}, expected {spec.get(label, [])}")
        for column in diff["type_changes"]:
            if column not in spec.get("type_changes", []):
                outside.append(f"{table}: {column} type changed, not listed")
        listed = spec.get("changed_columns", [])
        counts = listed if isinstance(listed, dict) else {}
        listed_names = set(listed)
        for column, entry in diff["changed_columns"].items():
            if column not in listed_names:
                outside.append(f"{table}: {column} changed, not listed ({entry['rows']} rows)")
            elif column in counts and int(counts[column]) != entry["rows"]:
                outside.append(f"{table}: {column} changed in {entry['rows']} rows, expected {counts[column]}")
        for column in sorted(listed_names - set(diff["changed_columns"])):
            outside.append(f"{table}: {column} listed, did not change")
    for table in sorted(set(allowed) - set(result["tables"])):
        outside.append(f"{table}: listed in the expect file, not compared")
    return outside


# ------------------------------------------------------------------ output


def _fmt(value: Any) -> str:
    if isinstance(value, float):
        return f"{value:.10g}"
    return str(value)


def render_text(result: dict[str, Any], outside: list[str] | None = None) -> str:
    lines = [f"A: {result['a']}", f"B: {result['b']}",
             f"ignored columns: {', '.join(result['ignored_columns']) or 'none'};"
             f" atol {result['atol']:g}, rtol {result['rtol']:g}", ""]
    header = f"{'table':<34} {'rows A':>8} {'rows B':>8} {'only A':>7} {'only B':>7}  changed columns"
    lines += [header, "-" * len(header)]
    for table, diff in result["tables"].items():
        if diff.get("missing"):
            lines.append(f"{table:<34} missing in {diff['missing']}")
            continue
        changed = ", ".join(f"{c} ({e['rows']})" for c, e in diff["changed_columns"].items()) or "-"
        lines.append(f"{table:<34} {diff['rows_a']:>8} {diff['rows_b']:>8} {diff['only_a']:>7}"
                     f" {diff['only_b']:>7}  {changed}")
    details = []
    for table, diff in result["tables"].items():
        if diff.get("missing") or diff["identical"]:
            continue
        details.append(f"{table} (key: {', '.join(diff['key'])})")
        for label in ("columns_only_a", "columns_only_b"):
            if diff[label]:
                details.append(f"  {label.replace('_', ' ')}: {', '.join(diff[label])}")
        for column, kinds in diff["type_changes"].items():
            details.append(f"  type of {column}: {kinds[0]} -> {kinds[1]}")
        for label in ("only_a_examples", "only_b_examples"):
            for example in diff[label]:
                details.append(f"  {label.split('_examples')[0].replace('_', ' ')}: {json.dumps(example)}")
        for column, entry in diff["changed_columns"].items():
            total = f", sum of differences {_fmt(entry['sum_diff'])}" if "sum_diff" in entry else ""
            details.append(f"  {column}: {entry['rows']} rows{total}")
            for example in entry["examples"]:
                details.append(f"    {json.dumps(example['key'])}: {_fmt(example['a'])} -> {_fmt(example['b'])}")
        if diff["duplicate_keys_a"] or diff["duplicate_keys_b"]:
            details.append(f"  duplicate keys: A {diff['duplicate_keys_a']}, B {diff['duplicate_keys_b']}")
    if details:
        lines += ["", *details]
    lines.append("")
    if outside is None:
        lines.append("IDENTICAL" if result["identical"] else "DIFFERENT")
    elif outside:
        lines += ["Outside the expected differences:", *[f"  {item}" for item in outside], "FAIL"]
    else:
        lines.append("PASS: every difference is inside the expected list")
    return "\n".join(lines)


# --------------------------------------------------------------------- cli


def _config(path: str | None) -> Any:
    source = path or os.environ.get("PMAX_CONFIG")
    if not source:
        return None
    from pmax_pack.config import load_config

    return load_config(source)


def _parse_keys(values: Sequence[str]) -> dict[str, list[str]]:
    keys = {}
    for value in values:
        table, sep, columns = value.partition("=")
        if not sep or not columns:
            raise UsageError(f"--key {value!r}: use TABLE=col1,col2")
        keys[table] = [c.strip() for c in columns.split(",") if c.strip()]
    return keys


def _cmd_snapshot(args: argparse.Namespace) -> int:
    config = _config(args.config)
    project = args.project or (config.deployment.project if config else None)
    if not project:
        raise UsageError("no project: pass --project or set PMAX_CONFIG")
    datasets = config.datasets if config else None
    reporting = args.dataset or (
        (datasets.reporting_verify if args.twin else datasets.reporting) if datasets else None)
    if not reporting:
        raise UsageError("no reporting dataset: pass --dataset or set PMAX_CONFIG")
    tables = list(args.tables) if args.tables else list(PUBLISHED_TABLES)
    reader = BigQueryReader(project)
    plan = [(reporting, table) for table in tables]
    if args.with_marts:
        marts = args.marts_dataset or (
            (datasets.marts_verify if args.twin else datasets.marts) if datasets else None)
        if not marts:
            raise UsageError("no marts dataset: pass --marts-dataset or set PMAX_CONFIG")
        plan += [(marts, table) for table in mart_tables()]
    target = write_snapshot(reader, plan, Path(args.out))
    print(f"snapshot written: {target} ({len(plan)} tables)")
    return 0


def _cmd_diff(args: argparse.Namespace) -> int:
    result = diff_snapshots(
        args.a, args.b, tables=args.tables or None, ignore=args.ignore,
        keys=_parse_keys(args.key), atol=args.atol, rtol=args.rtol, examples=args.examples,
        include_run_id=args.include_run_id,
    )
    outside = None
    if args.expect:
        try:
            expect = json.loads(Path(args.expect).read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise UsageError(f"--expect: {exc}") from exc
        outside = check_expectations(result, expect)
        result["outside_expected"] = outside
    if args.json:
        print(json.dumps(result, indent=2, sort_keys=True, default=_plain))
    else:
        print(render_text(result, outside))
    if outside is not None:
        return 0 if not outside else 1
    return 0 if result["identical"] else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    snap = sub.add_parser("snapshot", help="copy tables from BigQuery into a local DuckDB file")
    snap.add_argument("--out", required=True, help="output folder (gets snapshot.duckdb)")
    snap.add_argument("--config", help="pack config (default: $PMAX_CONFIG)")
    snap.add_argument("--project", help="Google Cloud project (default: the config's)")
    snap.add_argument("--dataset", help="reporting dataset (default: the config's)")
    snap.add_argument("--marts-dataset", help="marts dataset for --with-marts (default: the config's)")
    snap.add_argument("--twin", action="store_true",
                      help="default to the config's reporting_verify and marts_verify datasets")
    snap.add_argument("--with-marts", action="store_true", help="add the mart tables")
    snap.add_argument("--tables", nargs="+", help="tables to copy (default: the fourteen published tables)")
    diff = sub.add_parser("diff", help="compare two snapshots")
    diff.add_argument("a", help="snapshot folder or .duckdb file A (before)")
    diff.add_argument("b", help="snapshot folder or .duckdb file B (after)")
    diff.add_argument("--tables", nargs="+", help="only these tables")
    diff.add_argument("--ignore", nargs="+", default=[], help="more columns to ignore (run_id always is)")
    diff.add_argument("--include-run-id", action="store_true", help="compare run_id too")
    diff.add_argument("--key", action="append", default=[], metavar="TABLE=COLS",
                      help="key columns for a table, comma-separated")
    diff.add_argument("--atol", type=float, default=DEFAULT_ATOL, help="absolute tolerance")
    diff.add_argument("--rtol", type=float, default=DEFAULT_RTOL, help="relative tolerance")
    diff.add_argument("--examples", type=int, default=DEFAULT_EXAMPLES, help="examples per difference")
    diff.add_argument("--expect", help="JSON file of allowed differences per table")
    diff.add_argument("--json", action="store_true", help="machine-readable output")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return int(exc.code or 0) if exc.code in (0, None) else 2
    try:
        if args.command == "snapshot":
            return _cmd_snapshot(args)
        return _cmd_diff(args)
    except (UsageError, ValueError, duckdb.Error) as exc:
        print(f"twin_diff: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
