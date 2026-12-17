"""Every INSERT maps its SELECT onto the target columns by name and order.

BigQuery fills target columns by position, with or without a column list, so a
same-typed swap in a SELECT writes wrong values without an error. This test
renders the production manifest, takes each target's columns from its ddl step
(or from the INSERT's column list), and compares them position by position with
the names the SELECT projects. A projection without a name cannot be compared
and is allowed; an unaliased @run_id stands for a run id column.
"""
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlglot import exp

from pmax_pack.pipeline import RunContext
from pmax_pack.runner import Manifest, load_manifest, render
from harness import parse_bigquery, render_inputs

PRODUCT_ROOT = Path(__file__).parents[2]
MANIFEST = PRODUCT_ROOT / "src" / "pmax_pack" / "manifest.yaml"
RUN_ID_COLUMNS = {"run_id", "built_by_run_id"}


def _inputs() -> tuple[SimpleNamespace, RunContext]:
    return render_inputs(cohort_days=[0, 1, 7, 30])


def _first_select(query: exp.Expression) -> exp.Select:
    """The first branch of a set operation names the columns."""
    while isinstance(query, (exp.Union, exp.Subquery)):
        query = query.this
    assert isinstance(query, exp.Select), query.sql()[:80]
    return query


def _projected(query: exp.Expression) -> list[str | None]:
    names: list[str | None] = []
    for item in _first_select(query).expressions:
        if isinstance(item, exp.Star) or (
            isinstance(item, exp.Column) and isinstance(item.this, exp.Star)
        ):
            raise AssertionError("SELECT * cannot be checked by name")
        if isinstance(item, (exp.Parameter, exp.Placeholder)):
            names.append("@" + item.name)
        elif isinstance(item, (exp.Alias, exp.Column)):
            names.append(item.alias_or_name)
        else:
            names.append(None)
    return names


def _ddl_columns(manifest: Manifest) -> dict[str, list[str]]:
    config, ctx = _inputs()
    columns: dict[str, list[str]] = {}
    for step in manifest.steps:
        if step.kind != "ddl":
            continue
        create = parse_bigquery(render(step, config, ctx))[0]
        assert isinstance(create, exp.Create), step.name
        columns[step.name] = [str(name) for name in _projected(create.expression)]
    return columns


def _inserts(manifest: Manifest, config: SimpleNamespace, ctx: RunContext):
    for step in manifest.steps:
        if step.kind != "table":
            continue
        for statement in parse_bigquery(render(step, config, ctx)):
            if isinstance(statement, (exp.Insert, exp.Merge)):
                yield step.name, statement


def _mismatches(manifest: Manifest, config: SimpleNamespace, ctx: RunContext) -> list[str]:
    ddl = _ddl_columns(manifest)
    problems: list[str] = []
    for step_name, insert in _inserts(manifest, config, ctx):
        table = insert.this.find(exp.Table).name
        if isinstance(insert.this, exp.Schema):
            targets = [column.name for column in insert.this.expressions]
            assert set(targets) <= set(ddl[table]), (step_name, table)
        else:
            targets = ddl[table]
        merge = isinstance(insert, exp.Merge)
        # A snapshot MERGE inserts its source rows by position (INSERT ROW).
        projected = _projected(insert.args["using"].this if merge else insert.expression)
        label = f"{step_name} -> {table}"
        if len(projected) != len(targets):
            problems.append(f"{label}: {len(projected)} values for {len(targets)} columns")
            continue
        for position, (target, name) in enumerate(zip(targets, projected), start=1):
            if name is None:
                if merge:
                    # A MERGE source is a subquery: every column carries its name.
                    problems.append(f"{label}: column {position} ({target}) has no name")
                continue
            if name == "@run_id" and target in RUN_ID_COLUMNS:
                continue
            if name != target:
                problems.append(f"{label}: column {position} is {target}, SELECT gives {name}")
    return problems


def test_every_insert_projects_its_target_columns_in_order() -> None:
    manifest = load_manifest(MANIFEST)
    config, ctx = _inputs()
    inserts = list(_inserts(manifest, config, ctx))
    merges = [item for item in inserts if isinstance(item[1], exp.Merge)]
    positional = [item for item in inserts
                  if isinstance(item[1], exp.Insert) and not isinstance(item[1].this, exp.Schema)]
    listed = [item for item in inserts if isinstance(item[1].this, exp.Schema)]
    # 21 snapshot MERGEs (the listing group int table among them), 7
    # positional inserts (the window tables) and 25 inserts with a column
    # list: 14, per breakdown report its mart build and its publish insert,
    # and the asset approvals publish insert.
    assert (len(merges), len(positional), len(listed)) == (21, 7, 25)
    assert _mismatches(manifest, config, ctx) == []


@pytest.mark.parametrize(
    ("step_name", "original", "swapped"),
    [
        (
            "build_mart_performance_campaign",
            "network_impressions,\n  network_clicks,",
            "network_clicks,\n  network_impressions,",
        ),
        (
            "build_mart_bp_extended",
            "google_parity_score, ad_strength_action_item_count,",
            "ad_strength_action_item_count, google_parity_score,",
        ),
    ],
    ids=["positional", "positional-score"],
)
def test_a_same_typed_swap_is_reported(
    tmp_path: Path, step_name: str, original: str, swapped: str,
) -> None:
    """The check fails on the defect it exists for: two columns swapped."""
    from dataclasses import replace

    manifest = load_manifest(MANIFEST)
    step = next(item for item in manifest.steps if item.name == step_name)
    source = step.sql_path.read_text(encoding="utf-8")
    # The swap must land exactly once, or the check below would read the
    # unchanged template.
    assert source.count(original) == 1, step_name
    mutated = tmp_path / step.sql_path.name
    mutated.write_text(source.replace(original, swapped), encoding="utf-8")
    manifest = replace(manifest, steps=tuple(
        replace(item, sql_path=mutated) if item.name == step_name else item
        for item in manifest.steps
    ))
    config, ctx = _inputs()
    problems = _mismatches(manifest, config, ctx)
    assert problems and all(step_name in problem for problem in problems)


def test_a_column_list_insert_with_swapped_values_is_reported(tmp_path: Path) -> None:
    """A column list does not protect against a swapped SELECT (values go by position)."""
    from dataclasses import replace

    manifest = load_manifest(MANIFEST)
    step = next(item for item in manifest.steps if item.name == "publish_reporting")
    source = step.sql_path.read_text(encoding="utf-8")
    original = "  network_impressions AS impressions,\n  network_clicks AS clicks,"
    # The swap must land exactly once, or the check below would read the
    # unchanged template.
    assert source.count(original) == 1
    mutated = tmp_path / step.sql_path.name
    mutated.write_text(source.replace(
        original,
        "  network_clicks AS clicks,\n  network_impressions AS impressions,",
    ), encoding="utf-8")
    manifest = replace(manifest, steps=tuple(
        replace(item, sql_path=mutated) if item.name == "publish_reporting" else item
        for item in manifest.steps
    ))
    config, ctx = _inputs()
    problems = _mismatches(manifest, config, ctx)
    assert problems and all("campaign_truth" in problem for problem in problems)
