"""Render every manifest SQL step with fixture inputs and parse it as BigQuery SQL.

CI runs this instead of feeding raw templates to sqlglot: two steps carry Jinja
blocks that only exist after rendering. Rendering uses the product's strict
renderer with a fixture config and run context, so the check never touches a
project, a credential, or a network.

It also refuses what BigQuery refuses and the local SQL engine of the tests
runs: an outer join (LEFT, RIGHT or FULL) whose ON condition has no plain
equality between a column of each side among its AND terms. BigQuery refused
assert_breakdown_reconciliation on 2026-12-16 for a FULL OUTER JOIN on
IS NOT DISTINCT FROM alone.
"""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import sqlglot
from sqlglot import exp

from pmax_pack.config import (
    DEFAULT_COHORT_DAYS,
    DEFAULT_REPORTING_WINDOW_DAYS,
    Datasets,
    Tolerances,
)
from pmax_pack.pipeline import RunContext
from pmax_pack.runner import load_manifest, render

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "src" / "pmax_pack" / "manifest.yaml"
SQL_ROOT = ROOT / "src" / "pmax_pack" / "sql"


def _sides(operand: exp.Expression, right: str) -> set[str]:
    """Which side of a join each column of ``operand`` names: right, left, or
    unknown for a column without a table."""
    return {("unknown" if not column.table else "right" if column.table == right else "left")
            for column in operand.find_all(exp.Column)}


def outer_join_refusals(sql: str) -> list[str]:
    """Each outer join in ``sql`` whose ON condition holds no plain equality
    of a left-side column with a right-side one among its AND terms."""
    refusals = []
    for tree in sqlglot.parse(sql, dialect="bigquery"):
        if tree is None:
            continue
        for join in tree.find_all(exp.Join):
            on = join.args.get("on")
            if join.side not in ("LEFT", "RIGHT", "FULL") or on is None:
                continue
            right = join.this.alias_or_name
            terms = list(on.flatten()) if isinstance(on, exp.And) else [on]
            if not any(isinstance(term, exp.EQ)
                       and {frozenset(_sides(term.left, right)), frozenset(_sides(term.right, right))}
                       == {frozenset({"left"}), frozenset({"right"})}
                       for term in terms):
                refusals.append(f"{join.side} OUTER JOIN {right} ON {on.sql(dialect='bigquery')[:200]}: "
                                "BigQuery needs a plain equality of a column of each side")
    return refusals


def main() -> int:
    manifest = load_manifest(MANIFEST)
    as_of = date(2026, 1, 31)
    config = SimpleNamespace(
        deployment=SimpleNamespace(project="fixture-project"),
        datasets=Datasets(),
        cohort_days=list(DEFAULT_COHORT_DAYS),
        reporting_window_days=DEFAULT_REPORTING_WINDOW_DAYS,
        storage="window",
        tolerances=Tolerances(),
    )
    ctx = RunContext(
        run_id="fixture-parse",
        mode="rebuild",
        as_of=as_of,
        accounts_configured=["1"],
        accounts_resolved=["1"],
        image_digest="sha256:fixture",
        credential_fingerprint="fixture",
        checkpoint_hash="fixture",
        window_start=as_of,
        window_end=as_of,
        timezone="UTC",
        dry_run=True,
    )
    step_paths = {step.sql_path.resolve() for step in manifest.steps}
    failures: list[str] = []
    for step in manifest.steps:
        try:
            sql = render(step, config, ctx)
            sqlglot.parse(sql, dialect="bigquery")
        except Exception as exc:  # noqa: BLE001 - report every failing step
            message = str(exc).splitlines() or ["(no message)"]
            failures.append(f"{step.name}: {message[0]}")
            continue
        failures.extend(f"{step.name}: {refusal}" for refusal in outer_join_refusals(sql))
    stray = sorted(
        str(path.relative_to(ROOT))
        for path in SQL_ROOT.rglob("*.sql")
        if path.resolve() not in step_paths
    )
    for path in stray:
        failures.append(f"{path}: SQL file is not a manifest step")
    print(f"rendered and parsed {len(manifest.steps)} manifest steps")
    for failure in failures:
        print(f"FAIL {failure}", file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
