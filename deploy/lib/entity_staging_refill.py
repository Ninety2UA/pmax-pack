"""Render the stg_entities_* refill statements of the release rolled back to.

One renderer serves two callers that must never swap targets:

- `--target live`: deploy/rollback-refill-entity-staging.sh, the operator's
  rollback step. The statements write the configured marts dataset. The
  helper runs them only on a terminal, after the operator's typed yes and a
  PAUSED Scheduler read; this module never runs anything.
- `--target twin`: phase 88's anchor rehearsal. The statements write the
  configured marts_verify twin. The config is rewritten so `marts` names the
  twin before rendering, the twin must differ from marts and reporting, and
  every rendered write must name the twin, so no twin rendering can reach
  the live marts. Twin mode also renders the nine tables' own DDL (CREATE
  TABLE IF NOT EXISTS): the candidate never creates them in the twin.

The statements are the old release's own: its runner and config parser are
imported from the checkout, never from this tree. Every refill statement must
write one stg_entities_* table, for snapshot_date = @as_of only.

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

ENTITY_TABLES = 9
DEFAULT_CAP = 10737418240
WRITE = re.compile(
    r"(?:DELETE FROM|INSERT INTO|MERGE(?: INTO)?|UPDATE|TRUNCATE TABLE|"
    r"CREATE (?:OR REPLACE )?TABLE(?: IF NOT EXISTS)?|DROP TABLE(?: IF EXISTS)?|ALTER TABLE)\s+(`[^`]+`)",
    re.I,
)


def render(checkout: str, config_path: str, out_dir: str, first_day: str, target: str) -> str:
    source = Path(checkout).resolve() / "src"
    sys.path.insert(0, str(source))
    from pmax_pack import config as old_config, runner as old_runner

    for module in (old_config, old_runner):
        if not Path(module.__file__).resolve().is_relative_to(source):
            raise SystemExit("rollback-refill: renderer imported code outside the checkout")
    day = date.fromisoformat(first_day)
    config = old_config.load_config(config_path, run_date=day)
    if target == "twin":
        twin = config.datasets.marts_verify
        if not twin or twin in (config.datasets.marts, config.datasets.reporting):
            raise SystemExit("rollback-refill: the twin must be a dataset apart from marts and reporting")
        config = replace(config, datasets=replace(config.datasets, marts=twin))
    elif target != "live":
        raise SystemExit(f"rollback-refill: unknown target {target!r}")
    manifest = old_runner.load_manifest(source / "pmax_pack/manifest.yaml")
    builds = [step for step in manifest.steps if step.name.startswith("build_stg_entities_")]
    if len(builds) != ENTITY_TABLES:
        raise SystemExit(f"rollback-refill: the checkout has {len(builds)} stg_entities build steps, "
                         f"not {ENTITY_TABLES}")
    tables = [step.name.removeprefix("build_") for step in builds]
    ddls = [step for step in manifest.steps if step.name in tables and step.kind == "ddl"]
    if target == "twin" and len(ddls) != ENTITY_TABLES:
        raise SystemExit(f"rollback-refill: the checkout has {len(ddls)} stg_entities DDL steps, "
                         f"not {ENTITY_TABLES}")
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
    parser.add_argument("--config", required=True)
    parser.add_argument("--out-dir", required=True)
    parser.add_argument("--first-day", required=True)
    parser.add_argument("--target", required=True, choices=("live", "twin"))
    args = parser.parse_args(argv)
    print(render(args.checkout, args.config, args.out_dir, args.first_day, args.target))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
