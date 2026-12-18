"""Render the stg_entities_* refill statements of the release rolled back to.

The tables are the ones this release declares for its rollback
(rollback_release.refill_tables(), the default of --tables); --tables may name
a part of that list and nothing outside it. The anchor's manifest must hold a
build_<table> step for each, and in twin mode the <table> DDL step too.

One renderer serves two callers that must never swap targets:

- `--target live`: deploy/rollback-refill-entity-staging.sh, the operator's
  rollback step. The statements write the configured marts dataset. The
  helper runs them only on a terminal, after the operator's typed yes and a
  PAUSED Scheduler read; this module never runs anything.
- `--target twin`: phase 88's anchor rehearsal. The statements write the
  configured marts_verify twin. The config is rewritten so `marts` names the
  twin before rendering, the twin must differ from marts and reporting, and
  every rendered write must name the twin, so no twin rendering can reach
  the live marts. Twin mode also renders the tables' own DDL (CREATE TABLE
  IF NOT EXISTS): the candidate never creates them in the twin.

The statements are the old release's own: its runner and config parser are
imported from the checkout, never from this tree. Every refill statement must
write one stg_entities_* table, for snapshot_date = @as_of only.

Before anything is rendered, every build_stg_entities_* table build of the
anchor's manifest (a `table` step writing marts; an assertion or a view by
that name counts for nothing) whose table this release's own manifest (the
candidate) no longer builds must be a declared refill table: history the anchor reads but the
candidate stopped writing would otherwise stay unfilled after a rollback.
`--check-history --checkout DIR` makes that check alone, also when the release
declares no refill table; phase 88 runs it before any twin write. `--declared
JSON` hands over the list a caller captured from `rollback_release.py
refill-tables`; it is refused unless it is the declared list, so the list the
caller checked is the one rendered here.

Prints one line: PROJECT DATASET REGION ENV BUILD_STEPS DDL_STEPS, where each
step list is name:bytes_cap,... and DDL_STEPS is `none` in live mode.
"""
from __future__ import annotations

import argparse
from dataclasses import replace
from datetime import date
from pathlib import Path
import re
import sys
from types import SimpleNamespace

import yaml

import rollback_release

DEFAULT_CAP = 10737418240
# This release's own manifest, beside the library in the product tree.
CANDIDATE_MANIFEST = Path(__file__).resolve().parents[2] / "src/pmax_pack/manifest.yaml"
WRITE = re.compile(
    r"(?:DELETE FROM|INSERT INTO|MERGE(?: INTO)?|UPDATE|TRUNCATE TABLE|"
    r"CREATE (?:OR REPLACE )?TABLE(?: IF NOT EXISTS)?|DROP TABLE(?: IF EXISTS)?|ALTER TABLE)\s+(`[^`]+`)",
    re.I,
)


def _anchor_modules(checkout: str):
    source = Path(checkout).resolve() / "src"
    sys.path.insert(0, str(source))
    from pmax_pack import config as old_config, runner as old_runner

    for module in (old_config, old_runner):
        if not Path(module.__file__).resolve().is_relative_to(source):
            raise SystemExit("rollback-refill: renderer imported code outside the checkout")
    return source, old_config, old_runner


def _table_build(name: object, kind: object, target: object) -> bool:
    """A build_<table> step that builds a marts table: kind `table`, writing
    marts (the default). An assertion or a view by that name builds nothing."""
    return isinstance(name, str) and name.startswith("build_") and kind == "table" and target == "marts"


def _candidate_builds(path: Path) -> set[str]:
    """The marts tables the candidate's manifest builds, from its table build steps."""
    try:
        steps = yaml.safe_load(path.read_text(encoding="utf-8"))["steps"]
        built = [(step["name"], step.get("kind"), step.get("target_dataset", "marts")) for step in steps]
    except (OSError, yaml.YAMLError, KeyError, TypeError, AttributeError) as error:
        raise SystemExit(f"rollback-refill: cannot read the candidate manifest: {error}") from None
    if not all(isinstance(name, str) for name, _kind, _target in built):
        raise SystemExit("rollback-refill: the candidate manifest has a step without a name")
    return {name.removeprefix("build_") for name, kind, target in built if _table_build(name, kind, target)}


def check_history(manifest, declared: list[str], candidate: Path = CANDIDATE_MANIFEST) -> None:
    """Refuse unless every stg_entities_* history table the anchor builds and the
    candidate does not is declared for refill. Only table builds into marts
    count, in both manifests."""
    anchor = {step.name.removeprefix("build_") for step in manifest.steps
              if step.name.startswith("build_stg_entities_")
              and _table_build(step.name, step.kind, getattr(step, "target_dataset", "marts"))}
    undeclared = sorted(anchor - _candidate_builds(candidate) - set(declared))
    if undeclared:
        raise SystemExit("rollback-refill: the anchor builds history the candidate no longer writes and "
                         f"this release does not declare for refill: {', '.join(undeclared)}")


def render(checkout: str, config_path: str, out_dir: str, first_day: str, target: str,
           tables: list[str] | None = None, candidate: Path = CANDIDATE_MANIFEST,
           handed: str | None = None) -> str:
    declared = rollback_release.refill_tables() if handed is None else rollback_release.handed_over(handed)
    tables = declared if tables is None else tables
    if not tables:
        raise SystemExit("rollback-refill: no refill table to render")
    undeclared = sorted(set(tables) - set(declared))
    if undeclared:
        raise SystemExit(f"rollback-refill: this release declares no refill of {', '.join(undeclared)}")
    source, old_config, old_runner = _anchor_modules(checkout)
    manifest = old_runner.load_manifest(source / "pmax_pack/manifest.yaml")
    check_history(manifest, declared, candidate)
    day = date.fromisoformat(first_day)
    config = old_config.load_config(config_path, run_date=day)
    if target == "twin":
        twin = config.datasets.marts_verify
        if not twin or twin in (config.datasets.marts, config.datasets.reporting):
            raise SystemExit("rollback-refill: the twin must be a dataset apart from marts and reporting")
        config = replace(config, datasets=replace(config.datasets, marts=twin))
    elif target != "live":
        raise SystemExit(f"rollback-refill: unknown target {target!r}")
    # Manifest order, which is the order the anchor itself runs them in.
    builds = [step for step in manifest.steps if step.name.removeprefix("build_") in tables
              and _table_build(step.name, step.kind, getattr(step, "target_dataset", "marts"))]
    ddls = [step for step in manifest.steps if step.name in tables and step.kind == "ddl"]
    for kind, steps, name in (("build", builds, "build_{}"), ("DDL", ddls, "{}")):
        if kind == "DDL" and target != "twin":
            continue
        missing = sorted(set(tables) - {step.name.removeprefix("build_") for step in steps})
        if missing or len(steps) != len(tables):
            raise SystemExit(f"rollback-refill: the checkout has no single {kind} step "
                             + ", ".join(name.format(table) for table in (missing or tables)))
    ctx = SimpleNamespace(as_of=day, window_start=day, run_id="rollback-refill")
    project, dataset = config.deployment.project, config.datasets.marts
    output = Path(out_dir)
    output.mkdir(parents=True, exist_ok=True)

    def cap(step) -> str:
        return f"{step.name}:{getattr(step, 'maximum_bytes_billed', None) or DEFAULT_CAP}"

    ddl_plan = []
    for step in ddls if target == "twin" else ():
        sql = old_runner.render(step, config, ctx)
        expected = f"`{project}.{dataset}.{step.name}`"
        if set(WRITE.findall(sql)) != {expected} or not sql.startswith(f"CREATE TABLE IF NOT EXISTS {expected}"):
            raise SystemExit(f"rollback-refill: {step.name} DDL does not only create {expected}")
        (output / f"{step.name}.sql").write_text(sql + "\n", encoding="utf-8")
        ddl_plan.append(cap(step))
    build_plan = []
    for step in builds:
        table = step.name.removeprefix("build_")
        sql = old_runner.render(step, config, ctx)
        expected = f"`{project}.{dataset}.{table}`"
        writes = set(WRITE.findall(sql))
        if writes != {expected}:
            raise SystemExit(f"rollback-refill: {step.name} writes {sorted(writes)}, not only {expected}")
        if f"DELETE FROM {expected} WHERE snapshot_date = @as_of" not in sql:
            raise SystemExit(f"rollback-refill: {step.name} does not replace snapshot_date = @as_of only")
        if re.search(r"@(?!as_of\b)\w+", sql):
            raise SystemExit(f"rollback-refill: {step.name} needs a parameter other than @as_of")
        (output / f"{step.name}.sql").write_text(sql + "\n", encoding="utf-8")
        build_plan.append(cap(step))
    return " ".join((project, dataset, config.deployment.region, config.env,
                     ",".join(build_plan), ",".join(ddl_plan) or "none"))


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="entity_staging_refill.py")
    parser.add_argument("--checkout", required=True)
    parser.add_argument("--check-history", action="store_true",
                        help="only check the anchor's history builds against the declared refill tables")
    parser.add_argument("--config")
    parser.add_argument("--out-dir")
    parser.add_argument("--first-day")
    parser.add_argument("--target", choices=("live", "twin"))
    parser.add_argument("--tables", help="comma-separated refill tables (default: all the release declares)")
    parser.add_argument("--candidate-manifest", type=Path, default=CANDIDATE_MANIFEST,
                        help="this release's manifest (default: the one beside this library)")
    parser.add_argument("--declared",
                        help="the JSON array refill-tables printed; refused unless it is the declaration")
    args = parser.parse_args(argv)
    if args.check_history:
        declared = (rollback_release.refill_tables() if args.declared is None
                    else rollback_release.handed_over(args.declared))
        source, _config, old_runner = _anchor_modules(args.checkout)
        check_history(old_runner.load_manifest(source / "pmax_pack/manifest.yaml"),
                      declared, args.candidate_manifest)
        return 0
    for name in ("config", "out_dir", "first_day", "target"):
        if getattr(args, name) is None:
            parser.error(f"--{name.replace('_', '-')} is required")
    tables = None if args.tables is None else [name for name in args.tables.split(",") if name]
    print(render(args.checkout, args.config, args.out_dir, args.first_day, args.target, tables,
                 args.candidate_manifest, args.declared))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
