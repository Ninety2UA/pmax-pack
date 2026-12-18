#!/usr/bin/env python3
"""Create what this release adds, before phase 68 validates the manifest.

Phase 68 imports this module. A per-statement dry run cannot see a table that
an earlier statement would have created, and a rebuild reads raw tables no
load has made yet, so the release's own tables exist before the dry run:

- each added raw table (rollback_release.ADDED_TABLES, role "raw") through
  pmax_pack.loader.ensure_table, the function a first deploy uses, so the
  layout is the one a first deploy gives it and no type is translated by hand;
- one empty stand-in landing table per breakdown table and for their coverage,
  in the parity scratch dataset, for the dry run of the family E swap script,
  which no manifest step holds.

The added marts and reporting tables come from the manifest's own DDL steps,
sent by phase 68 with the reporting DDL. Before anything is created, each of
those steps is checked (``checked_schema``): its role's kind and dataset, its
own name as the target, and one statement of the allowed form, a layout-only
CREATE TABLE IF NOT EXISTS or a CREATE OR REPLACE VIEW. An added object that
already exists is compared with that layout: a difference stops the phase, an
identical one is kept and not sent again. A raw table is read before it is
created, so a second launch creates none. A stand-in is dropped and created
again, so a retry never validates against an older layout. In plan mode each
creation is printed and nothing is read or sent.
"""
from __future__ import annotations

from datetime import datetime, timezone
import re
from typing import Any, NamedTuple

from rollback_release import ADDED_TABLES, reporting_ddl_steps

STAND_IN_RUN = "migration-dry-run"


def added(role: str) -> list[str]:
    return [table for table_role, table in ADDED_TABLES if table_role == role]


# The kind and dataset each role's step must have.
ROLE_SHAPES = {"marts": ("ddl", "marts"), "view": ("view", "marts"),
               "reporting": ("ddl", "reporting")}


def ddl_steps(manifest: Any) -> list[Any]:
    """The DDL steps phase 68 sends as one script: added marts tables, the
    added views, then the named reporting list, each in that order. A step of
    another kind or dataset than its role's stops the phase."""
    by_name = {step.name: step for step in manifest.steps}
    names = [*added("marts"), *added("view")]
    missing = [name for name in names if name not in by_name]
    if missing:
        raise SystemExit(f"phase 68: no manifest step creates {', '.join(missing)}")
    expected = list(reporting_ddl_steps())
    reporting = [step.name for step in manifest.steps
                 if step.target_dataset == "reporting" and step.kind == "ddl"]
    if sorted(reporting) != sorted(expected):
        absent = sorted(set(expected) - set(reporting))
        unknown = sorted(set(reporting) - set(expected))
        raise SystemExit(
            "migration requires the named reporting DDL steps"
            + (f"; missing: {', '.join(absent)}" if absent else "")
            + (f"; not named: {', '.join(unknown)}" if unknown else "")
        )
    steps = [by_name[name] for name in names] + [
        step for step in manifest.steps if step.name in set(expected)
        and step.target_dataset == "reporting" and step.kind == "ddl"]
    for step in steps:
        role = _role(step.name)
        kind, dataset = ROLE_SHAPES[role]
        if (step.kind, step.target_dataset) != (kind, dataset):
            raise SystemExit(f"phase 68: step {step.name} is a {step.kind} step in "
                             f"{step.target_dataset}; its role {role} needs a {kind} step in {dataset}")
    return steps


def _role(name: str) -> str:
    roles = [role for role, table in ADDED_TABLES if table == name and role != "raw"]
    return roles[0] if roles else "reporting"


class Layout(NamedTuple):
    """What an added object must look like: a table's columns, partition and
    clustering, or a view's query with its whitespace collapsed, with the
    object's kind and its partition interval."""

    columns: tuple = ()
    partition: str | None = None
    clustering: tuple[str, ...] = ()
    view: str | None = None
    kind: str = "TABLE"
    partition_type: str | None = None


_COMPARED = {"columns": ("columns",), "partition": ("partition", "partition_type"),
             "clustering": ("clustering",), "view": ("view",), "kind": ("kind",)}


class SchemaItem(NamedTuple):
    step: Any
    ref: str
    sql: str
    layout: Layout


_TABLE_DDL = re.compile(
    r"CREATE TABLE IF NOT EXISTS `(?P<ref>[^`]+)`"
    r"(?:\s+PARTITION BY (?P<partition>\w+))?"
    r"(?:\s+CLUSTER BY (?P<clustering>\w+(?:,\s*\w+)*))?"
    r"\s+AS\s+SELECT\s+(?P<columns>.+?)\s+LIMIT 0", re.S)
_VIEW_DDL = re.compile(r"CREATE OR REPLACE VIEW `(?P<ref>[^`]+)` AS\s+(?P<query>.+)", re.S)
_COLUMN = re.compile(r"CAST\(NULL AS (?P<type>.+)\) AS (?P<name>\w+)", re.S)
_LEGACY_TYPES = {"INTEGER": "INT64", "FLOAT": "FLOAT64", "BOOLEAN": "BOOL", "RECORD": "STRUCT"}
# The column types a layout statement may name, without parameters.
_PRIMITIVES = frozenset({"STRING", "BYTES", "INT64", "FLOAT64", "NUMERIC", "BIGNUMERIC", "BOOL", "DATE",
                         "DATETIME", "TIME", "TIMESTAMP", "JSON", "GEOGRAPHY", *_LEGACY_TYPES})


def _split(text: str) -> list[str]:
    """Split on the commas outside brackets."""
    parts, depth, start = [], 0, 0
    for index, char in enumerate(text):
        depth += char in "(<"
        depth -= char in ")>"
        if char == "," and depth == 0:
            parts.append(text[start:index].strip())
            start = index + 1
    parts.append(text[start:].strip())
    return parts


def _type(text: str) -> tuple:
    """(type, mode, subfields) of one SQL type, as a schema field holds it.
    Only a whole supported primitive, ARRAY or STRUCT type is one: anything
    after it, or any other text, is refused."""
    text = " ".join(text.split())
    if text.startswith("ARRAY<") and text.endswith(">") and _closes_at_end(text, 5):
        kind, mode, fields = _type(text[6:-1])
        if mode == "REPEATED":
            raise ValueError(f"an ARRAY of an ARRAY: {text}")
        return kind, "REPEATED", fields
    if text.startswith("STRUCT<") and text.endswith(">") and _closes_at_end(text, 6):
        fields = []
        for part in _split(text[7:-1]):
            name, _, inner = part.partition(" ")
            if not re.fullmatch(r"[A-Za-z_]\w*", name):
                raise ValueError(f"a STRUCT field without a name: {part!r}")
            fields.append((name, *_type(inner)))
        return "STRUCT", "NULLABLE", tuple(fields)
    if text not in _PRIMITIVES:
        raise ValueError(f"not a column type: {text!r}")
    return _LEGACY_TYPES.get(text, text), "NULLABLE", ()


def _closes_at_end(text: str, opening: int) -> bool:
    """Whether the bracket at ``opening`` closes with the last character."""
    depth = 0
    for index in range(opening, len(text)):
        depth += text[index] in "(<"
        depth -= text[index] in ")>"
        if depth == 0:
            return index == len(text) - 1
    return False


def _fields(schema: Any) -> tuple:
    """The same shape for a live table's schema fields."""
    return tuple((field.name, _LEGACY_TYPES.get(field.field_type, field.field_type),
                  field.mode or "NULLABLE", _fields(field.fields)) for field in schema)


def expected_layout(step: Any, sql: str, ref: str) -> Layout:
    """The layout one checked statement gives its target; anything else stops."""
    sql = sql.strip()
    if step.kind == "view":
        match = _VIEW_DDL.fullmatch(sql)
        if not match or match["ref"] != ref:
            raise SystemExit(f"phase 68: step {step.name} is not one CREATE OR REPLACE VIEW of {ref}")
        return Layout(view=" ".join(match["query"].split()), kind="VIEW")
    match = _TABLE_DDL.fullmatch(sql)
    if not match or match["ref"] != ref:
        raise SystemExit(f"phase 68: step {step.name} is not one layout-only CREATE TABLE IF NOT EXISTS of {ref}")
    columns = []
    for part in _split(match["columns"]):
        column = _COLUMN.fullmatch(part)
        try:
            columns.append((column["name"], *_type(column["type"])))
        except (TypeError, ValueError):
            raise SystemExit(f"phase 68: step {step.name} selects {part!r},"
                             " not CAST(NULL AS type) AS name with one supported type") from None
    clustering = tuple(name.strip() for name in (match["clustering"] or "").split(",") if name.strip())
    if (match["partition"], clustering) != (step.partition_field, tuple(step.clustering_fields)):
        raise SystemExit(f"phase 68: step {step.name} does not partition and cluster as its manifest entry says")
    return Layout(tuple(columns), match["partition"], clustering,
                  partition_type="DAY" if match["partition"] else None)


def checked_schema(manifest: Any, config: Any, ctx: Any, render: Any) -> list[SchemaItem]:
    """Each DDL step with its one statement and layout, checked before anything
    is created: its role's kind and dataset, its own name as the target and one
    statement of the allowed form."""
    from pmax_pack.statements import statements

    items = []
    for step in ddl_steps(manifest):
        ref = f"{config.deployment.project}.{getattr(config.datasets, step.target_dataset)}.{step.name}"
        parts = statements(render(step, config, ctx))
        if len(parts) != 1:
            raise SystemExit(f"phase 68: step {step.name} renders {len(parts)} statements, not one")
        items.append(SchemaItem(step, ref, parts[0], expected_layout(step, parts[0], ref)))
    return items


def live_layout(table: Any) -> Layout:
    """The layout of an object as BigQuery describes it, its kind included:
    a materialized view or a snapshot is no table of this release."""
    kind = getattr(table, "table_type", None)
    if getattr(table, "view_query", None):
        return Layout(view=" ".join(table.view_query.split()), kind=kind)
    partitioning = table.time_partitioning
    return Layout(_fields(table.schema), partitioning.field if partitioning else None,
                  tuple(table.clustering_fields or ()), kind=kind,
                  partition_type=partitioning.type_ if partitioning else None)


def _raw_layout(spec: Any) -> Layout:
    return Layout(_fields(spec.fields), spec.partition_field, tuple(spec.clustering_fields),
                  partition_type=spec.partition_type if spec.partition_field else None)


def existing(client: Any, expected: dict[str, Layout]) -> set[str]:
    """The added objects that exist with their layout; one with another layout
    stops the phase before anything is created or sent."""
    from google.api_core.exceptions import NotFound

    identical, conflicts = set(), []
    for ref, layout in expected.items():
        try:
            live = live_layout(client.get_table(ref))
        except NotFound:
            continue
        if live == layout:
            identical.add(ref)
        else:
            # The partition is its field and its interval together.
            differs = [name for name, fields in _COMPARED.items()
                       if any(getattr(live, f) != getattr(layout, f) for f in fields)]
            conflicts.append(f"{ref} ({', '.join(differs)} differ)")
    if conflicts:
        raise SystemExit("phase 68: an added object exists with another layout: " + "; ".join(conflicts)
                         + ". Compare it with this release's DDL before relaunching.")
    return identical


def _added_layouts(config: Any, schema: list[SchemaItem]) -> dict[str, Layout]:
    from pmax_pack.schema import RAW_TABLES

    project, raw = config.deployment.project, config.datasets.raw
    layouts = {f"{project}.{raw}.{table}": _raw_layout(RAW_TABLES[table]) for table in added("raw")}
    names = {table for role, table in ADDED_TABLES if role != "raw"}
    layouts.update({item.ref: item.layout for item in schema if item.step.name in names})
    return layouts


def _client(config: Any) -> Any:
    from google.cloud import bigquery

    return bigquery.Client(project=config.deployment.project, location=config.deployment.bigquery_location)


def to_send(config: Any, schema: list[SchemaItem], *, plan: bool, client: Any = None) -> list[SchemaItem]:
    """The checked DDL less the added objects that exist with their layout."""
    if plan:
        return list(schema)
    identical = existing(client or _client(config), _added_layouts(config, schema))
    for item in schema:
        if item.ref in identical:
            print(f"KEEP  {item.ref} (exists with this layout)", flush=True)
    return [item for item in schema if item.ref not in identical]


def stand_ins(config: Any) -> dict[str, str]:
    """The stand-in landing table of each breakdown table and of the coverage."""
    from pmax_pack import loader
    from pmax_pack.schema import BREAKDOWN_COVERAGE, BREAKDOWN_TABLES

    if not BREAKDOWN_TABLES:
        return {}
    project, scratch = config.deployment.project, config.datasets.parity_scratch
    return {
        table: f"{project}.{scratch}.{loader._landing_name(table, STAND_IN_RUN, 'family_e')}"
        for table in (*BREAKDOWN_TABLES, BREAKDOWN_COVERAGE)
    }


def create(config: Any, *, plan: bool, schema: list[SchemaItem] = (), client: Any = None,
           now: datetime | None = None) -> None:
    """Compare the added objects that exist, then create the added raw tables
    and the swap's stand-ins; print each."""
    from pmax_pack import loader
    from pmax_pack.schema import RAW_TABLES

    project, raw = config.deployment.project, config.datasets.raw
    tables = added("raw")
    unknown = [table for table in tables if table not in RAW_TABLES]
    if unknown:
        raise SystemExit(f"phase 68: no raw spec for {', '.join(unknown)}")
    standing = stand_ins(config)
    heading = "PLAN" if plan else "EXECUTE"
    for table in tables:
        print(f"{heading}  CREATE raw table {project}.{raw}.{table} (ensure_table)", flush=True)
    for table, ref in standing.items():
        print(f"{heading}  CREATE stand-in {ref} for {table} (24 hour expiry)", flush=True)
    if plan:
        return
    client = client or _client(config)
    existing(client, _added_layouts(config, list(schema)))
    for table in tables:
        loader.ensure_table(client, RAW_TABLES[table], project=project, dataset=raw)
    clock = now or datetime.now(timezone.utc)
    for table, ref in standing.items():
        client.delete_table(ref, not_found_ok=True)
        loader.create_landing_table(client, RAW_TABLES[table], project=project,
                                    dataset=config.datasets.parity_scratch, run_id=STAND_IN_RUN, chunk="family_e",
                                    now=clock)


_ASSERT = re.compile(r"ASSERT\s+(?P<condition>.+?)\s+AS\s+'[^']*'", re.S | re.I)


def swap_item(config: Any) -> list[tuple[str, str, int]]:
    """The family E swap script against the stand-ins, split as the manifest's
    steps are: each statement alone, an ASSERT as the SELECT of its condition."""
    from pmax_pack import loader
    from pmax_pack.schema import BREAKDOWN_COVERAGE, BREAKDOWN_TABLES
    from pmax_pack.statements import dry_run_statements

    standing = stand_ins(config)
    if not standing:
        return []
    sql = loader.family_e_swap_sql(
        project=config.deployment.project, dataset=config.datasets.raw,
        tables=BREAKDOWN_TABLES,
        landing={table: standing[table] for table in BREAKDOWN_TABLES},
        coverage_landing=standing[BREAKDOWN_COVERAGE],
        accounts=[str(account) for account in config.accounts],
        window_mode=config.storage == "window",
    )
    items = []
    for number, statement in dry_run_statements(sql):
        check = _ASSERT.fullmatch(statement)
        items.append((f"{loader.SWAP_FAMILY_E} statement {number}",
                      f"SELECT ({check['condition']})" if check else statement,
                      loader.FAMILY_E_SWAP_MAXIMUM_BYTES_BILLED))
    return items
