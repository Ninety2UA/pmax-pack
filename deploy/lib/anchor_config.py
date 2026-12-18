"""Validate the rollback anchor's config with the anchor's own parser.

Phase 00 (signed upgrade pass) and phase 88 both call this before anything is
written. The anchor is the release that was live before the upgrade; its
config is the one that was live with it (by default the config the ladder
read, since an upgrade never replaces the config object). The anchor's
parser is loaded from the verified checkout's source, never from this tree,
so candidate defaults cannot stand in for the anchor's.

The anchor rebuild writes only the twin datasets its own config names, so the
config must name this deployment's project, raw, ops, marts_verify and
reporting_verify datasets, accounts and report bucket, and its twins must
differ from its live marts and reporting.

Prints, as one JSON object, the candidate reporting days the anchor's own
rebuild leaves uncovered ("days") and the rule that gave the figure
("source"). Phase 88 runs the anchor's rebuild with no window override, and a
release whose config has reporting_window_days (v2.1.0 and later) rebuilds
as_of minus that many days through as_of, so the figure is the candidate
width minus the anchor's reporting window ("anchor_reporting_window"). An
older anchor without that setting rebuilds only its cohort window, the
largest cohort day plus the restatement margin ("anchor_cohort_window"), a
config-derived reference that live click-through lookbacks can make smaller
or larger.

`route` checks the history rebuild a rollback to the anchor runs. The
rollback launches the anchor's ladder on the deployment's config object. On an
incremental deployment the anchor's phase 70 starts its history rebuild at the
later of the config's start_date and the anchor's wall (anchor
deploy/phases/70-first-run.sh:33-43), and the anchor's rebuild refuses a start
later than the run day less reporting_window_days (anchor
src/pmax_pack/cli.py:138-155). This release moves such a start back to that
floor; the anchor does not. Both figures come from the anchor's own code in
the checkout: its config parser and its wall_start. Prints one line for an
incremental config and exits 1 when the anchor would refuse. Phase 00 runs it
on every launch of an upgrade, and the rollback inventory's launch-day runs it
again in the rollback's step 2.

usage: anchor_config.py CURRENT_CONFIG ANCHOR_CONFIG ANCHOR_PRODUCT_ROOT RUN_DAY WINDOW_DAYS
       anchor_config.py route CONFIG ANCHOR_PRODUCT_ROOT RUN_DAY
"""
from __future__ import annotations

import ast
from datetime import date, timedelta
import json
from pathlib import Path
import sys
from types import ModuleType
from typing import Callable

from dateutil.relativedelta import relativedelta

from pmax_pack.config import load_config


def anchor_parser(checkout: str) -> ModuleType:
    # Load the verified source directly so candidate defaults and ignored
    # bytecode cannot replace the parser contract of the anchor.
    source_root = Path(checkout).resolve() / "src"
    source = (source_root / "pmax_pack/config.py").resolve()
    if not source.is_relative_to(source_root):
        raise SystemExit("anchor config parser is outside verified checkout")
    module = ModuleType("rehearsal_anchor_config")
    module.__file__ = str(source)
    sys.modules[module.__name__] = module
    exec(compile(source.read_bytes(), str(source), "exec"), module.__dict__)
    return module


def anchor_wall_start(checkout: str) -> Callable[[date], date]:
    """The anchor's own wall_start, compiled from the checkout's extract.py
    with only the GRANULAR_MONTHS constant it reads; nothing else of that
    module runs."""
    source_root = Path(checkout).resolve() / "src"
    source = (source_root / "pmax_pack/extract.py").resolve()
    if not source.is_relative_to(source_root) or not source.is_file():
        raise SystemExit("cannot read the anchor's wall: no src/pmax_pack/extract.py in the anchor checkout")
    tree = ast.parse(source.read_bytes(), str(source))
    constant = [node for node in tree.body if isinstance(node, ast.Assign)
                and any(isinstance(target, ast.Name) and target.id == "GRANULAR_MONTHS" for target in node.targets)]
    function = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "wall_start"]
    if len(constant) != 1 or len(function) != 1:
        raise SystemExit("cannot read the anchor's wall: extract.py must define GRANULAR_MONTHS and wall_start once")
    namespace: dict = {"relativedelta": relativedelta, "date": date}
    try:
        exec(compile(ast.Module(body=[*constant, *function], type_ignores=[]), str(source), "exec"), namespace)
    except Exception as exc:  # the anchor's code, outside this tree
        raise SystemExit(f"cannot read the anchor's wall: {exc}") from None
    return namespace["wall_start"]


def history_route(checkout: str, config_path: str, run_day: date) -> tuple[bool, str]:
    """(the anchor's history rebuild of RUN_DAY would run, the line that says
    so). A window config has no history rebuild: (True, "")."""
    anchor = anchor_parser(checkout).load_config(config_path, run_date=run_day)
    if getattr(anchor, "storage", "window") != "incremental":
        return True, ""
    start = anchor.start_date
    window = int(anchor.reporting_window_days)
    floor = run_day - timedelta(days=window)
    if start > run_day:
        return False, (f"the anchor's history rebuild of {run_day.isoformat()} cannot run: its phase 70 refuses "
                       f"start_date {start.isoformat()}, after the run day")
    wall = anchor_wall_start(checkout)(run_day)
    history = max(start, wall)
    figures = (f"the anchor's history rebuild of {run_day.isoformat()} starts at {history.isoformat()} "
               f"(start_date {start.isoformat()}, wall {wall.isoformat()}); the nightly floor is "
               f"{floor.isoformat()} ({run_day.isoformat()} less reporting_window_days {window})")
    if history <= floor:
        return True, figures + ": the anchor's rebuild accepts it"
    first = start + timedelta(days=window)
    accepted = max(start, anchor_wall_start(checkout)(first)) <= first
    return False, (figures + ": the anchor's rebuild refuses a start later than the floor"
                   + (f"; the first run day it accepts is {first.isoformat()}" if accepted else ""))


def route_main(argv: list[str]) -> int:
    config_path, checkout, run_day = argv
    passed, line = history_route(checkout, config_path, date.fromisoformat(run_day))
    if line:
        print(f"rollback route: {line}", flush=True)
    return 0 if passed else 1


def main(argv: list[str]) -> int:
    if argv[:1] == ["route"]:
        return route_main(argv[1:])
    current_path, anchor_path, checkout, run_day, window_days = argv
    current = load_config(current_path)
    anchor = anchor_parser(checkout).load_config(anchor_path, run_date=date.fromisoformat(run_day))
    if anchor.deployment.project != current.deployment.project:
        raise SystemExit("anchor config project must match the current deployment")
    if not hasattr(anchor.datasets, "reporting_verify"):
        # Such a release publishes a twin rebuild into live reporting.
        raise SystemExit("anchor config has no datasets.reporting_verify; its twin rebuild would reach live reporting")
    for key in ("raw", "ops", "marts_verify", "reporting_verify"):
        if getattr(anchor.datasets, key) != getattr(current.datasets, key):
            raise SystemExit(f"anchor config datasets.{key} must match the current deployment")
    if anchor.datasets.marts_verify in (anchor.datasets.marts, anchor.datasets.reporting) or \
            anchor.datasets.reporting_verify in (anchor.datasets.marts, anchor.datasets.reporting):
        raise SystemExit("anchor config twins must differ from its live marts and reporting")
    if anchor.accounts != current.accounts:
        raise SystemExit("anchor config accounts must match the current deployment")
    # The anchor uploads its report there, and phase 88 reads it back from there.
    if anchor.buckets.report_bucket != current.buckets.report_bucket:
        raise SystemExit("anchor config buckets.report_bucket must match the current deployment")
    # The anchor's own parser says how wide its rebuild is. getattr, because a
    # release older than v2.1.0 has no reporting window setting at all.
    reporting_window_days = getattr(anchor, "reporting_window_days", None)
    if reporting_window_days is not None:
        covered = int(reporting_window_days)
        source = "anchor_reporting_window"
    else:
        covered = max(anchor.cohort_days) + anchor.restatement_margin_days
        source = "anchor_cohort_window"
    print(json.dumps({"days": max(0, int(window_days) - covered), "source": source}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
