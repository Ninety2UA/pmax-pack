"""Empty breakdown tables for a DuckDB world that holds only some of them.

The shared breakdown checks read every breakdown table. A test about one
report creates its own tables with rows and calls this for the rest: each
missing raw breakdown table from its raw spec, each missing breakdown mart
from its production DDL step.
"""
from __future__ import annotations

from typing import Any

import duckdb
from sql import harness

from pmax_pack import schema
from pmax_pack.runner import Manifest, render

# The mart each raw breakdown table builds.
BREAKDOWN_MARTS = {
    "breakdown_placement": "mart_placement",
    "breakdown_search_term": "mart_search_term",
    "breakdown_country": "mart_country",
    "breakdown_product": "mart_product",
    "breakdown_product_group": "mart_product_group",
}


def _exists(connection: duckdb.DuckDBPyConnection, table: str) -> bool:
    return bool(connection.execute(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?", [table],
    ).fetchone()[0])


def ensure_breakdown_tables(
    connection: duckdb.DuckDBPyConnection, manifest: Manifest, config: Any, ctx: Any,
) -> None:
    assert set(BREAKDOWN_MARTS) == set(schema.BREAKDOWN_TABLES)
    for raw, mart in BREAKDOWN_MARTS.items():
        if not _exists(connection, raw):
            harness.create_table_from_fields(connection, raw, schema.RAW_TABLES[raw].fields)
        if not _exists(connection, mart):
            ddl = render(harness.step(manifest, mart), config, ctx)
            connection.execute(harness.duckdb_sql(ddl))
