"""deploy/lib/rollback_release.py and deploy/lib/entity_staging_refill.py.

The declared list of what this release adds and retires must match the
candidate's own DDL and manifest; the shared refill renderer must keep its
twin route off the live marts. Phase 68 adding exactly the declared columns
and each caller using its own route run on the fakes in
deploy/tests/test_deploy_plan.sh and deploy/tests/test_deploy_rehearsal.sh.
"""
from __future__ import annotations

import importlib.util
import io
import json
import re
import subprocess
import sys
import tarfile
from pathlib import Path

import duckdb
import pytest
import yaml

from sql.harness import duckdb_sql

PRODUCT = Path(__file__).resolve().parents[2]
LIB = PRODUCT / "deploy" / "lib"
V210 = "202c0eaf5f6870063c7fd6707f5655e3baff42f6"


def _module(name: str):
    spec = importlib.util.spec_from_file_location(name, LIB / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


release = _module("rollback_release")


# The DuckDB type each BigQuery column type of a twin column reads as.
_DUCKDB_TYPE = {"BOOL": "BOOLEAN", "STRING": "VARCHAR", "INT64": "BIGINT",
                "FLOAT64": "DOUBLE", "DATE": "DATE", "TIMESTAMP": "TIMESTAMP"}


def test_each_twin_column_is_the_last_column_of_its_candidate_ddl():
    # ADD COLUMN appends, so the restore puts the twin back in the candidate's order.
    for table, column, kind in release.twin_columns():
        ddl = (PRODUCT / f"src/pmax_pack/sql/int/{table}_ddl.sql").read_text(encoding="utf-8")
        cursor = duckdb.connect(":memory:").execute(duckdb_sql(ddl, {}))
        assert cursor.fetchall() == []
        name, duck_type = cursor.description[-1][:2]
        assert (name, str(duck_type)) == (column, _DUCKDB_TYPE[kind]), table


def test_retired_tables_are_absent_from_the_candidate_manifest():
    manifest = yaml.safe_load((PRODUCT / "src/pmax_pack/manifest.yaml").read_text(encoding="utf-8"))
    names = {step["name"] for step in manifest["steps"]}
    text = "\n".join(path.read_text(encoding="utf-8") for path in (PRODUCT / "src/pmax_pack/sql").rglob("*.sql"))
    for table in release.RETIRED_TABLES:
        assert table not in names
        # No statement of the candidate may name a retired table; a search of
        # every SQL file is the only place that absence shows.
        assert not re.search(rf"\.{table}\b", text), table
    assert len(release.refill_tables()) == 9
    assert set(release.RETIRED_TABLES.values()) == {"refill", "rewrite"}


def test_retired_tables_are_what_v210_writes_and_the_candidate_does_not(tmp_path: Path):
    archive = subprocess.run(["git", "-C", str(PRODUCT), "archive", "--format=tar", V210, "--", "src"],
                             capture_output=True, check=False)
    if archive.returncode != 0:
        pytest.skip("the v2.1.0 commit is not in this clone")
    with tarfile.open(fileobj=io.BytesIO(archive.stdout)) as handle:
        handle.extractall(tmp_path, filter="data")

    def written(package: Path) -> set[str]:
        tables = set()
        for step in yaml.safe_load((package / "manifest.yaml").read_text(encoding="utf-8"))["steps"]:
            if step["kind"] == "ddl":
                tables.add(step["name"])
            sql = (package / "sql" / step["sql"]).read_text(encoding="utf-8")
            tables.update(re.findall(
                r"(?:INSERT INTO|CREATE (?:OR REPLACE )?TABLE(?: IF NOT EXISTS)?|MERGE(?: INTO)?|TRUNCATE TABLE|"
                r"DELETE FROM)\s+`\{\{ ?project ?\}\}\.\{\{ ?marts_dataset ?\}\}\.(\w+)`", sql))
        return tables

    # The two releases' statements run only in BigQuery; the tables each
    # writes are read from their text.
    anchor = written(tmp_path / "src/pmax_pack")
    candidate = written(PRODUCT / "src/pmax_pack")
    assert anchor - candidate == set(release.RETIRED_TABLES)


def test_twin_sql_names_only_the_twin():
    for action in ("drop", "restore", "check"):
        sql = release.twin_sql("test-pmax-project", "pmax_marts_verify", action)
        # These statements alter BigQuery tables and read INFORMATION_SCHEMA,
        # which DuckDB cannot run; the tables a statement names are its safety
        # property, read from the text.
        assert set(re.findall(r"`([^`]+)`", sql)) <= {
            "test-pmax-project.pmax_marts_verify." + name for name in
            ["INFORMATION_SCHEMA.TABLES", "INFORMATION_SCHEMA.COLUMNS",
             *release.RETIRED_TABLES, *(table for table, _, _ in release.twin_columns())]}
    drop = release.twin_sql("p", "t", "drop")
    assert drop.count("DROP COLUMN IF EXISTS") == 2 and "DROP TABLE" not in drop
    restore = release.twin_sql("p", "t", "restore")
    assert restore.count("ADD COLUMN IF NOT EXISTS") == 2
    assert restore.count("DROP TABLE IF EXISTS") == len(release.RETIRED_TABLES)
    with pytest.raises(SystemExit):
        release.twin_sql("p", "t`; DROP TABLE x", "drop")


_lint_spec = importlib.util.spec_from_file_location("lint_plan_commands", PRODUCT / "scripts/lint_plan_commands.py")
lint = importlib.util.module_from_spec(_lint_spec)
_lint_spec.loader.exec_module(lint)


@pytest.mark.parametrize("columns,tables", [((), {}), ((), None), (None, {})])
def test_a_release_with_nothing_added_or_retired_renders_valid_sql(monkeypatch, columns, tables):
    if columns is not None:
        monkeypatch.setattr(release, "ADDED_COLUMNS", columns)
    if tables is not None:
        monkeypatch.setattr(release, "RETIRED_TABLES", tables)
    check = release.twin_sql("p", "t", "check")
    assert "IN ()" not in check and lint.check_sql(check) == []
    if columns is not None:
        assert "0 AS restored_columns" in check and release.twin_sql("p", "t", "drop") == ""
    if tables is not None:
        assert "0 AS retired_tables" in check
    restore = release.twin_sql("p", "t", "restore")
    assert restore == "" if columns is not None and tables is not None else lint.check_sql(restore) == []


def test_the_refill_check_reads_all_nine_history_tables_and_their_raw_tables():
    sql = release.refill_check_sql("test-pmax-project", "pmax_marts_verify", "pmax_raw", "2026-12-01", "2026-12-03")
    assert lint.check_sql(sql) == []
    read = lint.read_tables(sql)
    assert read == {"test-pmax-project.pmax_marts_verify.int_complete_snapshot_days",
                    *(f"test-pmax-project.pmax_marts_verify.{table}" for table in release.refill_tables()),
                    *(f"test-pmax-project.pmax_raw.{table.removeprefix('stg_')}" for table in release.refill_tables())}
    # Nineteen tables: phase 88 runs it under its scan cap, not the 100 MiB check cap.
    assert lint.bytes_floor(sql) == 19 * lint.BYTES_PER_TABLE > 104857600
    # Phase 88 reads these two output columns by name; the check reads
    # nineteen BigQuery tables, so its output names are read as text.
    assert "AS refillable_missing" in sql and "AS raw_gaps" in sql
    for bad in (("p", "t`x", "r", "2026-12-01", "2026-12-01"), ("p", "t", "r", "2026-12-01' OR '1", "2026-12-01")):
        with pytest.raises((SystemExit, ValueError)):
            release.refill_check_sql(*bad)


# --- shared refill renderer ---------------------------------------------------

CONFIG_PY = '''
from dataclasses import dataclass
from types import SimpleNamespace
import yaml


@dataclass(frozen=True)
class Datasets:
    marts: str
    marts_verify: str
    reporting: str = "pmax_reporting"


@dataclass(frozen=True)
class Config:
    deployment: object
    datasets: Datasets
    env: str = "verify"


def load_config(path, *, run_date=None):
    data = yaml.safe_load(open(path, encoding="utf-8"))
    return Config(SimpleNamespace(project=data["project"], region="europe-west1"),
                  Datasets(marts=data["marts"], marts_verify=data["twin"]))
'''
RUNNER_PY = '''
from pathlib import Path
from types import SimpleNamespace
import json

def load_manifest(path):
    return SimpleNamespace(steps=[SimpleNamespace(**step) for step in json.loads(Path(path).read_text())])

def render(step, config, ctx):
    target = f"`{config.deployment.project}.{config.datasets.marts}.{step.name.removeprefix('build_')}`"
    if step.kind == "ddl":
        return f"CREATE TABLE IF NOT EXISTS {target}\\nAS SELECT 1"
    extra = "\\nDELETE FROM `x.y.int_entities_campaign` WHERE TRUE;" if LEAKY and step.name.endswith("customer") else ""
    return f"BEGIN TRANSACTION;\\nDELETE FROM {target} WHERE snapshot_date = @as_of;\\nINSERT INTO {target} SELECT 1;{extra}\\nCOMMIT TRANSACTION;"
'''


def _checkout(tmp_path: Path, *, leaky_live: bool = False) -> Path:
    package = tmp_path / "old" / "src" / "pmax_pack"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text("", encoding="utf-8")
    (package / "config.py").write_text(CONFIG_PY, encoding="utf-8")
    runner = f"LEAKY = {leaky_live}\n" + RUNNER_PY
    (package / "runner.py").write_text(runner, encoding="utf-8")
    steps = []
    for table in release.refill_tables():
        steps.append({"name": table, "kind": "ddl", "maximum_bytes_billed": None})
        steps.append({"name": "build_" + table, "kind": "table", "maximum_bytes_billed": None})
    (package / "manifest.yaml").write_text(json.dumps(steps), encoding="utf-8")
    return tmp_path / "old"


def _render(tmp_path: Path, checkout: Path, target: str, twin: str = "pmax_marts_verify"):
    config = tmp_path / "config.yaml"
    config.write_text(f"project: test-pmax-project\nmarts: pmax_marts\ntwin: {twin}\n", encoding="utf-8")
    return subprocess.run([sys.executable, str(LIB / "entity_staging_refill.py"), "--checkout", str(checkout),
                           "--config", str(config), "--out-dir", str(tmp_path / target), "--first-day",
                           "2026-12-01", "--target", target], capture_output=True, text=True, check=False)


def test_twin_route_renders_ddl_and_refill_for_the_twin_only(tmp_path: Path):
    result = _render(tmp_path, _checkout(tmp_path), "twin")
    assert result.returncode == 0, result.stderr
    project, dataset, _, _, builds, ddls = result.stdout.split()
    assert (project, dataset) == ("test-pmax-project", "pmax_marts_verify")
    assert len(builds.split(",")) == 9 and len(ddls.split(",")) == 9
    for path in (tmp_path / "twin").glob("*.sql"):
        assert "pmax_marts`" not in path.read_text() and ".pmax_marts." not in path.read_text()


def test_live_route_renders_only_the_refill(tmp_path: Path):
    result = _render(tmp_path, _checkout(tmp_path), "live")
    assert result.returncode == 0, result.stderr
    assert result.stdout.split()[1] == "pmax_marts" and result.stdout.split()[5] == "none"
    assert len(list((tmp_path / "live").glob("*.sql"))) == 9


def test_twin_route_refuses_a_twin_that_is_the_live_marts(tmp_path: Path):
    result = _render(tmp_path, _checkout(tmp_path), "twin", twin="pmax_marts")
    assert result.returncode != 0
    assert "apart from marts and reporting" in result.stderr


def test_a_statement_writing_another_table_is_refused(tmp_path: Path):
    result = _render(tmp_path, _checkout(tmp_path, leaky_live=True), "live")
    assert result.returncode != 0 and "build_stg_entities_customer writes" in result.stderr


def test_the_target_has_no_default():
    result = subprocess.run([sys.executable, str(LIB / "entity_staging_refill.py"), "--checkout", "x",
                             "--config", "y", "--out-dir", "z", "--first-day", "2026-12-01"],
                            capture_output=True, text=True, check=False)
    assert result.returncode == 2 and "--target" in result.stderr


def test_v210_renders_its_twin_refill(tmp_path: Path):
    archive = subprocess.run(["git", "-C", str(PRODUCT), "archive", "--format=tar", V210, "--", "src", "config"],
                             capture_output=True, check=False)
    if archive.returncode != 0:
        pytest.skip("the v2.1.0 commit is not in this clone")
    root = tmp_path / "v2.1.0"
    with tarfile.open(fileobj=io.BytesIO(archive.stdout)) as handle:
        handle.extractall(root, filter="data")
    result = subprocess.run(
        [sys.executable, str(LIB / "entity_staging_refill.py"), "--checkout", str(root),
         "--config", str(root / "config/example.yaml"), "--out-dir", str(tmp_path / "sql"),
         "--first-day", "2026-12-01", "--target", "twin"],
        capture_output=True, text=True, check=False, cwd=PRODUCT)
    assert result.returncode == 0, result.stderr
    _, dataset, _, _, builds, ddls = result.stdout.split()
    assert dataset == "pmax_marts_verify"
    assert sorted(entry.split(":")[0] for entry in ddls.split(",")) == sorted(release.refill_tables())
    for path in (tmp_path / "sql").glob("*.sql"):
        text = path.read_text(encoding="utf-8")
        assert re.findall(r"`your-project-id\.(\w+)\.stg_entities_\w+`", text) and \
            set(re.findall(r"`your-project-id\.(\w+)\.stg_entities_\w+`", text)) == {"pmax_marts_verify"}
