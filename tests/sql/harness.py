"""The one harness that runs the product's BigQuery SQL in local DuckDB.

Every test that executes rendered SQL goes through `duckdb_statements` (or one
of the wrappers below it), so a BigQuery construct DuckDB reads differently is
fixed once, in `_REWRITES`, for every fixture. Unit tests import it as
`sql.harness`; the tests in this folder import it as `harness`.
"""
from __future__ import annotations

import os
import re
import uuid
from collections.abc import Callable, Iterable, Mapping
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, TypeVar

import duckdb
from sqlglot import exp, parse, parse_one

from pmax_pack.config import Datasets, Tolerances
from pmax_pack.pipeline import RunContext
from pmax_pack.runner import Manifest, Step, render

PRODUCT_ROOT = Path(__file__).parents[2]
MANIFEST_PATH = PRODUCT_ROOT / "src" / "pmax_pack" / "manifest.yaml"

# A rendered three-part name `project.dataset.table` becomes the local table
# `table`: every fixture keeps its tables in one schema. Backticks keep it an
# identifier in BigQuery's dialect (double quotes would make it a string).
_THREE_PART = re.compile(r"`[^`]+\.([A-Za-z_][A-Za-z0-9_]*)`")

# BigQuery field types as DuckDB column types, for tables built from a schema.
DUCKDB_TYPES = {
    "INTEGER": "BIGINT", "INT64": "BIGINT", "FLOAT": "DOUBLE", "FLOAT64": "DOUBLE",
    "NUMERIC": "DECIMAL(38, 9)", "STRING": "VARCHAR", "DATE": "DATE",
    "TIMESTAMP": "TIMESTAMP", "BOOLEAN": "BOOLEAN", "BOOL": "BOOLEAN",
}


def localize(sql: str) -> str:
    """Replace each rendered three-part table name with its local name."""
    return _THREE_PART.sub(lambda match: f"`{match.group(1)}`", sql)


def literal(value: Any, kind: str | None = None) -> str:
    """One query parameter as a BigQuery SQL literal.

    `kind` is the parameter's BigQuery type when it comes from a job config;
    otherwise the Python type decides. A timestamp stays a quoted string:
    DuckDB casts it to the column it meets, as BigQuery casts the parameter.
    """
    if value is None:
        return "NULL"
    if kind == "DATE" or (
        kind is None and isinstance(value, date) and not isinstance(value, datetime)
    ):
        return f"DATE '{value}'"
    if kind in {"INT64", "FLOAT64", "NUMERIC"}:
        return str(value)
    if kind == "BOOL" or isinstance(value, bool):
        return "TRUE" if value in (True, "true", "TRUE") else "FALSE"
    if kind is None and isinstance(value, (int, float)):
        return str(value)
    if kind is None and isinstance(value, (list, tuple)):
        return "[" + ", ".join(literal(item) for item in value) + "]"
    text = str(value).replace("\\", "\\\\").replace("'", "\\'")
    return f"'{text}'"


def job_parameters(job_config: Any) -> dict[str, str]:
    """A job config's query parameters as SQL literals, by name."""
    bound: dict[str, str] = {}
    for parameter in getattr(job_config, "query_parameters", None) or ():
        if hasattr(parameter, "values"):
            kind = getattr(parameter, "array_type", None)
            bound[parameter.name] = "[" + ", ".join(
                literal(item, kind) for item in parameter.values
            ) + "]"
        else:
            bound[parameter.name] = literal(parameter.value, parameter.type_)
    return bound


def bind(sql: str, params: Mapping[str, Any]) -> str:
    """Put each `@name` parameter into the text as a literal.

    A value that is already a literal (from `job_parameters`) goes in as it is.
    """
    for name, value in params.items():
        text = value if isinstance(value, _Literal) else literal(value)
        sql = re.sub(rf"@{name}\b", lambda _match, text=text: text, sql)
    return sql


class _Literal(str):
    """SQL text that `bind` must not quote again."""


def _count_if_counts_zero(tree: exp.Expression) -> exp.Expression:
    # BigQuery COUNTIF counts zero on empty input; DuckDB COUNT_IF yields NULL.
    # COUNT(IF(...)) keeps the BigQuery answer for an empty reconciliation set.
    for count_if in list(tree.find_all(exp.CountIf)):
        count_if.replace(exp.Count(this=exp.If(
            this=count_if.this.copy(), true=exp.Literal.number(1),
        )))
    return tree


def _numeric_keeps_its_scale(tree: exp.Expression) -> exp.Expression:
    # BigQuery NUMERIC is DECIMAL(38, 9); sqlglot writes a bare DECIMAL, which
    # DuckDB reads as DECIMAL(18, 3) and so rounds money to a thousandth.
    for kind in list(tree.find_all(exp.DataType)):
        if kind.this == exp.DataType.Type.DECIMAL and not kind.expressions:
            kind.set("expressions", [exp.DataTypeParam(this=exp.Literal.number(38)),
                                     exp.DataTypeParam(this=exp.Literal.number(9))])
    return tree


# Text rewrites of the DuckDB SQL that sqlglot writes, each for one gap.
_REWRITES: tuple[tuple[str, str], ...] = (
    # sqlglot writes every BigQuery TIMESTAMP as TIMESTAMPTZ, and DuckDB's
    # Python adapter needs the optional pytz package to return one. Every
    # fixture is UTC, so a local TIMESTAMP keeps the values.
    ("TIMESTAMPTZ", "TIMESTAMP"),
    # The observation SQL turns a date into the account's midnight; with the
    # UTC fixtures that is the date itself, which DuckDB reads without a zone.
    ("TIMESTAMP(observed_date, COALESCE(time_zone, 'UTC'))",
     "CAST(observed_date AS TIMESTAMP)"),
    # A snapshot MERGE inserts by position (`INSERT ROW`); DuckDB spells that
    # `INSERT BY POSITION`.
    ("THEN INSERT ROW", "THEN INSERT BY POSITION"),
    # sqlglot keeps BigQuery's SAFE. prefix on SAFE.PARSE_DATETIME; DuckDB's
    # NULL-on-failure parse is TRY_STRPTIME.
    ("SAFE.STRPTIME", "TRY_STRPTIME"),
)


# --- translation memo ---------------------------------------------------------

# The tests translate the same few hundred texts thousands of times, and the
# parse is most of that time. A translation is a function of the exact text
# sqlglot parses, so that text is the key: a key built from parameter values
# would take True for 1 and a quoted literal for its plain text. Only strings
# are stored, and every call returns a fresh list. PMAX_TEST_SQL_MEMO=0
# translates on every call; =compare translates on every call and fails when
# the stored value differs from the fresh one.
_SQL_MEMO_MODES = ("1", "0", "compare")
_STATEMENTS_MEMO: dict[str, tuple[str, ...]] = {}
_INSERT_QUERY_MEMO: dict[tuple[str, str], str] = {}


def _sql_memo_mode() -> str:
    mode = os.environ.get("PMAX_TEST_SQL_MEMO") or "1"
    if mode not in _SQL_MEMO_MODES:
        raise ValueError(f"PMAX_TEST_SQL_MEMO must be one of {', '.join(_SQL_MEMO_MODES)}, not {mode!r}")
    return mode


_T = TypeVar("_T")


def _memoized(memo: dict[Any, _T], key: Any, translate: Callable[[], _T]) -> _T:
    mode = _sql_memo_mode()
    if mode == "1" and key in memo:
        return memo[key]
    fresh = translate()
    if mode == "0":
        return fresh
    stored = memo.setdefault(key, fresh)
    if stored != fresh:
        raise AssertionError(f"the stored translation of this text differs from a fresh one:\n{key}\n"
                             f"stored: {stored!r}\nfresh: {fresh!r}")
    return fresh


def _translate(text: str) -> tuple[str, ...]:
    statements = []
    for tree in parse(text, read="bigquery"):
        if tree is None:
            continue
        duck = _numeric_keeps_its_scale(_count_if_counts_zero(tree)).sql(dialect="duckdb")
        for old, new in _REWRITES:
            duck = duck.replace(old, new)
        statements.append(duck)
    return tuple(statements)


# The tests that read the parsed trees themselves parse the same rendered
# texts thousands of times. A text's trees are kept and each call gets its own
# copies, so a caller that changes a tree changes only its own. A text that
# does not parse raises on every call and is never kept. The mode is the
# translation memo's: =0 parses on every call, =compare parses on every call,
# hands out copies of the kept trees and fails when those differ from the fresh
# ones in their full dumps, comments included, or in the SQL they generate.
_TREES_MEMO: dict[tuple[str, str], tuple[exp.Expression | None, ...]] = {}


def _copies(trees: Iterable[exp.Expression | None]) -> list[exp.Expression | None]:
    return [None if tree is None else tree.copy() for tree in trees]


def _parsed(
    kind: str, sql: str, parse_text: Callable[[], list[exp.Expression | None]],
) -> list[exp.Expression | None]:
    mode = _sql_memo_mode()
    key = (kind, sql)
    if mode == "1" and key in _TREES_MEMO:
        return _copies(_TREES_MEMO[key])
    fresh = parse_text()
    if mode == "0":
        return fresh
    kept = _TREES_MEMO.setdefault(key, tuple(_copies(fresh)))
    if mode == "1":
        return fresh
    handed = _copies(kept)
    # A dump leaves out empty arguments that still change the generated SQL.
    dumps = [[None if tree is None else (tree.dump(), tree.sql(dialect="bigquery")) for tree in trees]
             for trees in (handed, fresh)]
    if dumps[0] != dumps[1]:
        raise AssertionError(f"the kept trees of this text differ from a fresh parse:\n{sql}")
    return handed


def parse_bigquery(sql: str) -> list[exp.Expression | None]:
    """What `sqlglot.parse(sql, read="bigquery")` returns, parsed once per text."""
    return _parsed("parse", sql, lambda: parse(sql, read="bigquery"))


def parse_one_bigquery(sql: str) -> exp.Expression:
    """What `sqlglot.parse_one(sql, read="bigquery")` returns, parsed once per text."""
    (tree,) = _parsed("parse_one", sql, lambda: [parse_one(sql, read="bigquery")])
    return tree


def duckdb_statements(sql: str, params: Mapping[str, Any] | None = None) -> list[str]:
    """Every statement of rendered BigQuery SQL, as DuckDB will run it."""
    text = bind(localize(sql), params or {})
    return list(_memoized(_STATEMENTS_MEMO, text, lambda: _translate(text)))


def duckdb_sql(sql: str, params: Mapping[str, Any] | None = None) -> str:
    """The one statement of rendered BigQuery SQL, as DuckDB will run it."""
    statements = duckdb_statements(sql, params)
    assert len(statements) == 1, f"expected one statement, got {len(statements)}"
    return statements[0]


def rows(connection: duckdb.DuckDBPyConnection, sql: str) -> list[dict[str, Any]]:
    """Run DuckDB SQL and return its rows as dicts."""
    cursor = connection.execute(sql)
    names = [item[0] for item in cursor.description]
    return [dict(zip(names, values)) for values in cursor.fetchall()]


def run(
    connection: duckdb.DuckDBPyConnection, sql: str,
    params: Mapping[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Run rendered BigQuery SQL; return the rows of its last statement."""
    result: list[dict[str, Any]] = []
    for statement in duckdb_statements(sql, params):
        cursor = connection.execute(statement)
        if cursor.description is None:
            result = []
            continue
        names = [item[0] for item in cursor.description]
        result = [dict(zip(names, values)) for values in cursor.fetchall()]
    return result


def create_table(
    connection: duckdb.DuckDBPyConnection,
    name: str,
    columns: Iterable[tuple[str, str]],
    rows: Iterable[tuple[Any, ...]] | None = None,
    *,
    replace: bool = False,
) -> None:
    """Create a local table from (column, DuckDB type) pairs and fill it."""
    columns = list(columns)
    if replace:
        connection.execute(f'DROP TABLE IF EXISTS "{name}"')
    definition = ", ".join(f'"{column}" {kind}' for column, kind in columns)
    connection.execute(f'CREATE TABLE "{name}" ({definition})')
    insert_rows(connection, f'"{name}"', [kind for _, kind in columns], rows or ())


# --- fixture rows -------------------------------------------------------------

# Rows per INSERT statement. One statement per row was most of the time some
# fixtures spent building their tables.
FIXTURE_BATCH_ROWS = 100
_FIXTURE_INSERT_MODES = ("batch", "rowwise", "compare")


def _fixture_insert_mode() -> str:
    mode = os.environ.get("PMAX_TEST_FIXTURE_INSERT") or "batch"
    if mode not in _FIXTURE_INSERT_MODES:
        raise ValueError(f"PMAX_TEST_FIXTURE_INSERT must be one of {', '.join(_FIXTURE_INSERT_MODES)}, not {mode!r}")
    return mode


def _insert_rowwise(connection: duckdb.DuckDBPyConnection, table: str, width: int, rows: list[Any]) -> None:
    """One statement per row, as the fixtures always inserted."""
    placeholders = ", ".join("?" for _ in range(width))
    connection.executemany(f"INSERT INTO {table} VALUES ({placeholders})", rows)


def _insert_batched(
    connection: duckdb.DuckDBPyConnection, table: str, kinds: list[str], rows: list[Any],
) -> None:
    # Only plain tuples and lists of the table's width are flattened: a string
    # or a dict is a sequence too, and a short row next to a long one would
    # fill a row of the batch from its neighbour. Any other shape takes the
    # row-wise path, which refuses it as it always has.
    if not all(type(row) in (tuple, list) and len(row) == len(kinds) for row in rows):
        _insert_rowwise(connection, table, len(kinds), rows)
        return
    # Every value is cast to its column's type, so its type never depends on
    # the other rows of the batch.
    row_marks = "(" + ", ".join(f"CAST(? AS {kind})" for kind in kinds) + ")"
    for start in range(0, len(rows), FIXTURE_BATCH_ROWS):
        batch = rows[start:start + FIXTURE_BATCH_ROWS]
        try:
            connection.execute(f"INSERT INTO {table} VALUES " + ", ".join([row_marks] * len(batch)),
                               [value for row in batch for value in row])
        except Exception as error:
            # A failed statement stores nothing; this batch and the rows after
            # it take the row-wise path, which keeps the rows before a bad one
            # and raises its error, as it always has. That needs autocommit:
            # inside the caller's own transaction the failed statement has
            # ended the transaction, no row of it can stay, and the statement's
            # own error is the one to raise.
            try:
                _insert_rowwise(connection, table, len(kinds), rows[start:])
            except duckdb.TransactionException:
                raise error from None
            return


def _table_state(connection: duckdb.DuckDBPyConnection, table: str) -> tuple[list[str], list[list[tuple[str, str]]]]:
    cursor = connection.execute(f"SELECT * FROM {table} ORDER BY rowid")
    kinds = [str(item[1]) for item in cursor.description]
    return kinds, [[(type(value).__name__, repr(value)) for value in row] for row in cursor.fetchall()]


def _positioned_rows_differ(connection: duckdb.DuckDBPyConnection, one: str, other: str) -> bool:
    """True when the two tables hold different values in some rowid position,
    compared in SQL: two values DuckDB tells apart can reach Python as one."""
    positioned = "SELECT row_number() OVER (ORDER BY rowid) AS fixture_row_position, * FROM {}"
    left, right = positioned.format(one), positioned.format(other)
    (count,) = connection.execute(
        f"SELECT (SELECT count(*) FROM ({left} EXCEPT ALL {right})) + "
        f"(SELECT count(*) FROM ({right} EXCEPT ALL {left}))").fetchone()
    return count != 0


def _insert_compared(
    connection: duckdb.DuckDBPyConnection, table: str, kinds: list[str], rows: list[Any],
) -> None:
    """Insert by batches into the table and row by row into a copy of it, and
    fail on any difference in the rows, their Python types, the column types
    or the error. Not for use inside a transaction of the caller's: the first
    refused row would end it before the other path runs."""
    columns = [item[0] for item in connection.execute(f"SELECT * FROM {table} LIMIT 0").description]
    if "rowid" in (column.lower() for column in columns):
        raise ValueError(f"PMAX_TEST_FIXTURE_INSERT=compare cannot check {table}: "
                         "its own column rowid hides the row position")
    schema, _, name = table.rpartition(".")
    schema, name = schema.strip('"'), name.strip('"')
    # A temporary table lives in schema main of its own database and is what a
    # plain name means when both kinds have it.
    (ddl,) = connection.execute(
        "SELECT sql FROM duckdb_tables() WHERE table_name = $name AND CASE WHEN temporary "
        "THEN $schema IN ('', 'main') ELSE database_name = current_database() "
        "AND schema_name = coalesce(nullif($schema, ''), current_schema()) END ORDER BY temporary DESC",
        {"name": name, "schema": schema},
    ).fetchone()
    # A name of its own, so the copy never meets a table of the caller's.
    shadow = f'"fixture_insert_rowwise_copy_{uuid.uuid4().hex}"'
    connection.execute(re.sub(r'^CREATE (?:TEMP )?TABLE (?:"[^"]*"|[^\s(."]+)(?:\.(?:"[^"]*"|[^\s(."]+))?\(',
                              f"CREATE TEMP TABLE {shadow}(", ddl, count=1))
    try:
        connection.execute(f"INSERT INTO {shadow} SELECT * FROM {table} ORDER BY rowid")
        expected_error: BaseException | None = None
        try:
            _insert_rowwise(connection, shadow, len(kinds), rows)
        except Exception as error:  # compared below
            expected_error = error
        batched_error: BaseException | None = None
        try:
            _insert_batched(connection, table, kinds, rows)
        except Exception as error:  # compared below, then raised
            batched_error = error
        expected, actual = _table_state(connection, shadow), _table_state(connection, table)
        # The copy's name stands for the table's own in the row-wise error.
        errors = [(type(error).__name__, str(error).replace(shadow.strip('"'), name)) if error else None
                  for error in (expected_error, batched_error)]
        if expected != actual or errors[0] != errors[1] or _positioned_rows_differ(connection, shadow, table):
            rows_a, rows_b = expected[1], actual[1]
            first = next((index for index in range(max(len(rows_a), len(rows_b)))
                          if rows_a[index:index + 1] != rows_b[index:index + 1]), None)
            raise AssertionError(
                f"fixture insert into {table} differs by batch from row by row: columns {expected[0]} / "
                f"{actual[0]}, rows {len(rows_a)} / {len(rows_b)}, first different row {first}, "
                f"errors {errors[0]} / {errors[1]}")
        if batched_error is not None:
            raise batched_error
    finally:
        connection.execute(f"DROP TABLE IF EXISTS temp.main.{shadow}")


def insert_rows(
    connection: duckdb.DuckDBPyConnection, table: str, kinds: Iterable[str], rows: Iterable[Any],
) -> None:
    """Insert fixture rows into `table`, named as the caller writes it
    (`"name"` or `schema.table`), whose columns have the DuckDB types `kinds`.

    Up to FIXTURE_BATCH_ROWS rows go in with one statement, each value cast to
    its column's type; a row of another shape, and every row from a statement
    that fails, take the row-wise path that raises what it always raised.
    PMAX_TEST_FIXTURE_INSERT=rowwise inserts every row on its own, as before;
    =compare does both and fails on any difference.
    """
    mode = _fixture_insert_mode()
    kinds, rows = list(kinds), list(rows)
    if not rows:
        return
    if mode == "rowwise":
        _insert_rowwise(connection, table, len(kinds), rows)
    elif mode == "compare":
        _insert_compared(connection, table, kinds, rows)
    else:
        _insert_batched(connection, table, kinds, rows)


def duckdb_type(field: Any) -> str:
    """One BigQuery schema field as a DuckDB column type: a RECORD is a STRUCT
    of its fields, and a REPEATED field a list of its type."""
    if field.field_type == "RECORD":
        kind = "STRUCT(" + ", ".join(
            f'"{sub.name}" {duckdb_type(sub)}' for sub in field.fields) + ")"
    else:
        kind = DUCKDB_TYPES[field.field_type]
    return kind + "[]" if field.mode == "REPEATED" else kind


def create_table_from_fields(
    connection: duckdb.DuckDBPyConnection, name: str, fields: Iterable[Any],
) -> None:
    """Create a local table from BigQuery schema fields."""
    create_table(connection, name, [(field.name, duckdb_type(field)) for field in fields])


class QueryJob:
    """The part of a BigQuery query job a reader uses: `result()` rows."""

    total_bytes_processed = 0
    job_id = "duckdb-job"

    def __init__(self, result_rows: list[dict[str, Any]]) -> None:
        self._rows = result_rows

    def result(self, timeout: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        return self._rows


class DuckDBQueryClient:
    """A BigQuery client whose `query` runs the SQL in DuckDB, so a reader is
    checked by its result and not by a substring of its text."""

    def __init__(self, connection: duckdb.DuckDBPyConnection | None = None) -> None:
        self.connection = connection or duckdb.connect(":memory:", config={"threads": 1})

    def query(self, sql: str, job_config: Any = None, **kwargs: Any) -> QueryJob:
        bound = {name: _Literal(text) for name, text in job_parameters(job_config).items()}
        return QueryJob(run(self.connection, sql, bound))


def query_rows_runner(connection: duckdb.DuckDBPyConnection):
    """A stand-in for the product's `_query_rows(client, sql, params, ...)`."""

    def query_rows(client: Any, sql: str, params: Mapping[str, Any], *args: Any,
                   **kwargs: Any) -> list[dict[str, Any]]:
        return run(connection, sql, params)

    return query_rows


# --- rendering the manifest -------------------------------------------------


def render_inputs(
    *,
    as_of: date = date(2026, 8, 25),
    window_start: date | None = date(2026, 8, 1),
    window_end: date | None = None,
    run_id: str = "fixture-run",
    mode: str = "rebuild",
    accounts: Iterable[str] = ("1",),
    cohort_days: Iterable[int] = (1, 7, 30),
    reporting_window_days: int = 90,
    storage: str = "window",
    **config_fields: Any,
) -> tuple[SimpleNamespace, RunContext]:
    """Offline render inputs: a config namespace and a run context.

    `window_start=None` means a one-day window at as_of. Extra keywords become
    config fields (for example `env` or `restatement_margin_days`).
    """
    config = SimpleNamespace(
        deployment=SimpleNamespace(project="fixture-project"),
        datasets=Datasets(),
        cohort_days=list(cohort_days),
        reporting_window_days=reporting_window_days,
        storage=storage,
        tolerances=Tolerances(),
        **config_fields,
    )
    accounts = list(accounts)
    ctx = RunContext(
        run_id=run_id,
        mode=mode,
        as_of=as_of,
        accounts_configured=accounts,
        accounts_resolved=list(accounts),
        image_digest="sha256:fixture",
        credential_fingerprint="fixture",
        checkpoint_hash="fixture",
        window_start=as_of if window_start is None else window_start,
        window_end=window_end or as_of,
        timezone="UTC",
        dry_run=True,
    )
    return config, ctx


def step(manifest: Manifest, name: str) -> Step:
    """The manifest step with this name."""
    return next(item for item in manifest.steps if item.name == name)


def write_target(statement: exp.Expression) -> str | None:
    """The table an INSERT or a snapshot MERGE writes, else None."""
    if isinstance(statement, (exp.Insert, exp.Merge)):
        return statement.this.find(exp.Table).name
    return None


def write_source(statement: exp.Expression) -> exp.Expression:
    """The query whose rows an INSERT or a MERGE ... ON FALSE writes."""
    if isinstance(statement, exp.Merge):
        return statement.args["using"].this
    return statement.expression


def insert_query(
    manifest: Manifest, config: Any, ctx: RunContext, step_name: str, target_name: str,
) -> str:
    """The SELECT body of one rendered production INSERT or MERGE."""
    rendered = render(step(manifest, step_name), config, ctx)

    def translate() -> str:
        for statement in parse(rendered, read="bigquery"):
            if write_target(statement) == target_name:
                return write_source(statement).sql(dialect="bigquery")
        raise AssertionError(f"{step_name}: INSERT into {target_name} not found")

    return _memoized(_INSERT_QUERY_MEMO, (rendered, target_name), translate)
