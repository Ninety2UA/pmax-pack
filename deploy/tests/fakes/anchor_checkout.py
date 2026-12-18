"""An anchor product root for the ladder's harnesses, without the anchor's code.

Phase 88 runs the anchor's own config parser, manifest and runner from the
checkout (deploy/lib/anchor_config.py, deploy/lib/entity_staging_refill.py);
its rebuild is the fakes' (deploy/tests/fakes/rehearsal_fake.py). The
checkout holds the candidate's config parser, a manifest with the anchor's
(v2.2.0) step names, which tell the candidate's new steps, and a runner whose
manifest builds the stg_entities_* history tables it is given.
"""
from __future__ import annotations

import json
import shutil
from pathlib import Path

import yaml

ANCHOR_RUNNER_TEMPLATE = '''from pathlib import Path
from types import SimpleNamespace

TABLES = %r

def load_manifest(path):
    steps = []
    for table in TABLES:
        steps.append(SimpleNamespace(name=table, kind="ddl", maximum_bytes_billed=None))
        steps.append(SimpleNamespace(name="build_" + table, kind="table", maximum_bytes_billed=None))
    return SimpleNamespace(steps=steps)

def render(step, config, ctx):
    target = f"`{config.deployment.project}.{config.datasets.marts}.{step.name.removeprefix('build_')}`"
    if step.kind == "ddl":
        return f"CREATE TABLE IF NOT EXISTS {target}\\nPARTITION BY snapshot_date\\nAS\\nSELECT CAST(NULL AS DATE) AS snapshot_date LIMIT 0"
    return ("-- Rebuild " + step.name + "\\nBEGIN TRANSACTION;\\n"
            f"DELETE FROM {target} WHERE snapshot_date = @as_of;\\n"
            f"INSERT INTO {target} SELECT * FROM raw WHERE snapshot_date = @as_of;\\nCOMMIT TRANSACTION;")
'''


def make(anchor: Path, product: Path, tables: list[str]) -> Path:
    """The checkout at ANCHOR, from the candidate PRODUCT root, building TABLES."""
    package = anchor / "src/pmax_pack"
    package.mkdir(parents=True)
    for name in ("__init__.py", "manifest.yaml", "cli.py"):
        (package / name).touch()
    (anchor / "pyproject.toml").touch()
    steps = json.loads((product / "deploy/tests/fixtures/anchor-manifest-steps.json").read_text())["steps"]
    (package / "manifest.yaml").write_text(yaml.safe_dump({"steps": [{"name": name} for name in steps]}))
    shutil.copyfile(product / "src/pmax_pack/config.py", package / "config.py")
    (package / "runner.py").write_text(ANCHOR_RUNNER_TEMPLATE % (list(tables),))
    return anchor
