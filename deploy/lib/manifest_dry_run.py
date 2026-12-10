#!/usr/bin/env python3
"""Dry-run every rendered manifest statement through one BigQuery client.

Phase 68 imports this module to validate every manifest statement against the
live marts right after its schema migration. Run by hand, it validates the same
statements against the configured twin datasets (`marts_verify` and
`reporting_verify`) instead:

    uv run python deploy/lib/manifest_dry_run.py --config CONFIG.yaml --as-of YYYY-MM-DD

It writes nothing: every statement is a BigQuery dry run under the operator's
own credentials, with each step's byte cap and the `twin-dry-run` job labels.
The twin tables exist only after a phase-88 rehearsal and expire with the
twin's seven-day table default, so run it within a week of one. A statement
that does not validate stops the run with its name and the BigQuery error. No
schedule calls this entry point and it creates no dataset.
"""
from __future__ import annotations

import argparse
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable

# The splitter lives in the package, so the runtime dry run uses it too.
from pmax_pack.statements import UnvalidatedConstruct, dry_run_statements, statements

__all__ = ["manifest_items", "statements", "twin_config", "validate"]

DEFAULT_CAP = 10737418240


def manifest_items(manifest: Any, config: Any, ctx: Any, render: Callable[..., str],
                   toposort: Callable[..., list[Any]]) -> list[tuple[str, str, int]]:
    """Every rendered statement as (name, sql, byte cap), in dependency order.

    Google documents that script dry runs stop at DDL and do not support TEMP
    TABLE. Each statement is validated alone and a temporary relation's SELECT
    is inlined into its consumers, without creating any validation tables
    (``pmax_pack.statements.dry_run_statements``).
    https://docs.cloud.google.com/bigquery/docs/multi-statement-queries#dry-run
    """
    items: list[tuple[str, str, int]] = []
    for step in toposort(manifest.steps):
        try:
            split = dry_run_statements(render(step, config, ctx))
        except UnvalidatedConstruct:
            raise SystemExit(f"unvalidated script construct in {step.name}") from None
        for index, sql in split:
            items.append((f"{step.name} statement {index}", sql,
                          step.maximum_bytes_billed or DEFAULT_CAP))
    return items


def validate(items: list[tuple[str, str, int]], *, config: Any, day: date,
             labels: dict[str, str], plan: bool, run_id: str) -> None:
    """Dry-run every statement through one BigQuery client in this process.

    One client replaces a bq start-up per statement. A dry run that does not
    validate raises before the next statement, so the first error stops the run.
    """
    location = config.deployment.bigquery_location
    if plan:
        for name, sql, cap in items:
            print(f"PLAN  VALIDATE  {name} (BigQuery client dry run, location {location}, "
                  f"maximum_bytes_billed={cap})", flush=True)
            print("PLAN  " + sql, flush=True)
        return
    from google.cloud import bigquery

    client = bigquery.Client(project=config.deployment.project, location=location)
    for name, sql, cap in items:
        print(f"VALIDATE  {name}", flush=True)
        parameters = []
        if "@as_of" in sql:
            parameters.append(bigquery.ScalarQueryParameter("as_of", "DATE", day))
        if "@run_id" in sql:
            parameters.append(bigquery.ScalarQueryParameter("run_id", "STRING", run_id))
        job = client.query(sql, job_config=bigquery.QueryJobConfig(
            dry_run=True, use_query_cache=False, use_legacy_sql=False,
            maximum_bytes_billed=cap, labels=labels, query_parameters=parameters))
        if job.errors:
            raise SystemExit(f"dry run failed for {name}: {job.errors}")


def twin_config(config: Any) -> Any:
    """The same config with marts and reporting pointed at their twins."""
    return replace(config, datasets=replace(
        config.datasets, marts=config.datasets.marts_verify,
        reporting=config.datasets.reporting_verify))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="manifest_dry_run.py", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", required=True, type=Path, help="validated deployment config")
    parser.add_argument("--as-of", required=True, type=date.fromisoformat, help="ISO as_of date")
    parser.add_argument("--plan", action="store_true", help="print the statements without a dry run")
    args = parser.parse_args(argv)

    import pmax_pack
    from pmax_pack.config import load_config
    from pmax_pack.labels import job_labels
    from pmax_pack.runner import load_manifest, render, toposort

    config = twin_config(load_config(str(args.config)))
    if config.datasets.marts == config.datasets.raw:
        raise SystemExit("the twin marts dataset must differ from raw")
    manifest = load_manifest(Path(pmax_pack.__file__).parent / "manifest.yaml")
    ctx = SimpleNamespace(as_of=args.as_of, run_id="twin-dry-run",
                          window_start=args.as_of - timedelta(days=config.reporting_window_days))
    items = manifest_items(manifest, config, ctx, render, toposort)
    labels = job_labels(f"twin-dry-run-{args.as_of.isoformat()}", config.env, "twin-dry-run")
    validate(items, config=config, day=args.as_of, labels=labels, plan=args.plan,
             run_id="twin-dry-run")
    print(f"{len(items)} statements {'listed' if args.plan else 'validated'} against "
          f"{config.datasets.marts} and {config.datasets.reporting}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
