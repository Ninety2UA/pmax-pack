"""The one harness that runs the product's BigQuery SQL in local DuckDB.

Every test that executes rendered SQL goes through `duckdb_statements` (or one
of the wrappers below it), so a BigQuery construct DuckDB reads differently is
fixed once, in `_REWRITES`, for every fixture. Unit tests import it as
`sql.harness`; the tests in this folder import it as `harness`.
"""
from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import duckdb
from sqlglot import exp, parse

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


def duckdb_statements(sql: str, params: Mapping[str, Any] | None = None) -> list[str]:
    """Every statement of rendered BigQuery SQL, as DuckDB will run it."""
    text = bind(localize(sql), params or {})
    statements = []
    for tree in parse(text, read="bigquery"):
        if tree is None:
            continue
        duck = _count_if_counts_zero(tree).sql(dialect="duckdb")
        for old, new in _REWRITES:
            duck = duck.replace(old, new)
        statements.append(duck)
    return statements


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
    values = list(rows or ())
    if values:
        placeholders = ", ".join("?" for _ in columns)
        connection.executemany(f'INSERT INTO "{name}" VALUES ({placeholders})', values)


def create_table_from_fields(
    connection: duckdb.DuckDBPyConnection, name: str, fields: Iterable[Any],
) -> None:
    """Create a local table from BigQuery schema fields."""
    create_table(connection, name, [
        (field.name, DUCKDB_TYPES[field.field_type]) for field in fields
    ])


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
    for statement in parse(rendered, read="bigquery"):
        if write_target(statement) == target_name:
            return write_source(statement).sql(dialect="bigquery")
    raise AssertionError(f"{step_name}: INSERT into {target_name} not found")
