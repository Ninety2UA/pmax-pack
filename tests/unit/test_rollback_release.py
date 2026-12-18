"""deploy/lib/rollback_release.py and deploy/lib/entity_staging_refill.py.

The declared list of what this release adds and retires must match the
candidate's own DDL and manifest and the anchor's source; the shared refill
renderer must keep its twin route off the live marts. Phase 68 adding exactly
the declared columns and each caller using its own route run on the fakes in
deploy/tests/test_deploy_plan.sh and deploy/tests/test_deploy_rehearsal.sh.

The pair in force is v2.3.0 over v2.2.0, which retires nothing. The tests of
the v2.2.0 over v2.1.0 pair, kept as history in the module, put that pair in
force: in this process through the `kept` fixture, in a subprocess through a
copy of the library (tests/kept_release.py).
"""
from __future__ import annotations

import importlib.util
import io
import json
import re
import subprocess
import sys
import shutil
import tarfile
from types import SimpleNamespace
from pathlib import Path

import duckdb
import pytest
import yaml

from kept_release import copy_kept_lib, kept_tree
from sql.harness import duckdb_sql

PRODUCT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "deploy" / "tests"))
from history_commits import V210_COMMIT, V220_COMMIT, archive, commit_present, show  # noqa: E402
LIB = PRODUCT / "deploy" / "lib"
V210 = "202c0eaf5f6870063c7fd6707f5655e3baff42f6"
# The commit the live release v2.2.0 was built from: the anchor of this release.
V220 = V220_COMMIT


def _module(name: str):
    spec = importlib.util.spec_from_file_location(name, LIB / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


release = _module("rollback_release")
KEPT = release.V2_2_0_OVER_V2_1_0


@pytest.fixture
def kept(monkeypatch):
    """The v2.2.0 over v2.1.0 pair, kept as history, in force in this process."""
    monkeypatch.setattr(release, "DECLARATION", KEPT)
    for name, field in (("RELEASE", "release"), ("ANCHOR_RELEASE", "anchor_release"),
                        ("ADDED_COLUMNS", "added_columns"), ("ADDED_TABLES", "added_tables"),
                        ("ANCHOR_REPORTING_DDL", "anchor_reporting_ddl"), ("RETIRED_TABLES", "retired_tables")):
        monkeypatch.setattr(release, name, getattr(KEPT, field))
    return KEPT


def _kept_lib() -> Path:
    return kept_tree() / "deploy" / "lib"


# The DuckDB type each BigQuery column type of a twin column reads as.
_DUCKDB_TYPE = {"BOOL": "BOOLEAN", "STRING": "VARCHAR", "INT64": "BIGINT",
                "FLOAT64": "DOUBLE", "DATE": "DATE", "TIMESTAMP": "TIMESTAMP"}


def test_each_twin_column_is_the_last_column_of_its_candidate_ddl(kept):
    # ADD COLUMN appends, so the restore puts the twin back in the candidate's order.
    for table, column, kind in release.twin_columns():
        ddl = (PRODUCT / f"src/pmax_pack/sql/int/{table}_ddl.sql").read_text(encoding="utf-8")
        cursor = duckdb.connect(":memory:").execute(duckdb_sql(ddl, {}))
        assert cursor.fetchall() == []
        name, duck_type = cursor.description[-1][:2]
        assert (name, str(duck_type)) == (column, _DUCKDB_TYPE[kind]), table


def test_retired_tables_are_absent_from_the_candidate_manifest(kept):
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


def test_retired_tables_are_what_v210_writes_and_the_candidate_does_not(tmp_path: Path, kept):
    if not commit_present(PRODUCT, V210):
        pytest.skip("the v2.1.0 commit is not in this clone")
    with tarfile.open(fileobj=io.BytesIO(archive(PRODUCT, V210, ["src"]))) as handle:
        handle.extractall(tmp_path, filter="data")
    # The two releases' statements run only in BigQuery; the tables each
    # writes are read from their text.
    anchor = _written(tmp_path / "src/pmax_pack")
    candidate = _written(PRODUCT / "src/pmax_pack")
    assert anchor - candidate == set(release.RETIRED_TABLES)


def _written(package: Path) -> set[str]:
    """The marts tables a release's manifest creates or writes."""
    tables = set()
    for step in yaml.safe_load((package / "manifest.yaml").read_text(encoding="utf-8"))["steps"]:
        if step["kind"] == "ddl":
            tables.add(step["name"])
        sql = (package / "sql" / step["sql"]).read_text(encoding="utf-8")
        tables.update(re.findall(
            r"(?:INSERT INTO|CREATE (?:OR REPLACE )?TABLE(?: IF NOT EXISTS)?|MERGE(?: INTO)?|TRUNCATE TABLE|"
            r"DELETE FROM)\s+`\{\{ ?project ?\}\}\.\{\{ ?marts_dataset ?\}\}\.(\w+)`", sql))
    return tables


def test_twin_sql_names_only_the_twin(kept):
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
def test_a_release_with_nothing_added_or_retired_renders_valid_sql(monkeypatch, kept, columns, tables):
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


def test_the_refill_check_reads_all_nine_history_tables_and_their_raw_tables(kept):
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



# sha256 of the refill check for v2.2.0's nine tables with these arguments, as
# it was before the check followed the declared list. The nine render the same
# bytes, so nothing moves in the check, its byte floor or the rehearsal.
NINE_TABLE_CHECK_SHA256 = "e362f4cbf4dd66f3e4ee351730320ddcfec662d25176b605be04b60c49353418"


def _declare(monkeypatch, *tables: str) -> None:
    """Make the release declare these refill tables and one rewrite table."""
    monkeypatch.setattr(release, "RETIRED_TABLES",
                        {**{table: "refill" for table in tables}, "mart_campaign_truth": "rewrite"})


def test_the_nine_tables_render_the_check_byte_for_byte(kept):
    import hashlib
    sql = release.refill_check_sql("test-pmax-project", "pmax_marts_verify", "pmax_raw", "2026-12-01", "2026-12-03")
    assert hashlib.sha256(sql.encode()).hexdigest() == NINE_TABLE_CHECK_SHA256


def test_a_subset_without_the_customer_table_reads_raw_customer_on_its_own(monkeypatch):
    _declare(monkeypatch, "stg_entities_campaign", "stg_entities_asset")
    sql = release.refill_check_sql("p", "t", "r", "2026-12-01", "2026-12-03")
    assert lint.check_sql(sql) == []
    assert lint.read_tables(sql) == {"p.t.int_complete_snapshot_days", "p.t.stg_entities_campaign",
                                     "p.t.stg_entities_asset", "p.r.entities_campaign", "p.r.entities_asset",
                                     "p.r.entities_customer"}
    assert "UNNEST(['campaign', 'asset'])" in sql
    assert "SELECT DISTINCT account_id, snapshot_date FROM `p.r.entities_customer`" in sql


def test_a_subset_with_the_customer_table_takes_its_rows_from_the_raw_union(monkeypatch):
    _declare(monkeypatch, "stg_entities_customer", "stg_entities_campaign")
    sql = release.refill_check_sql("p", "t", "r", "2026-12-01", "2026-12-03")
    assert lint.check_sql(sql) == []
    assert lint.read_tables(sql) == {"p.t.int_complete_snapshot_days", "p.t.stg_entities_customer",
                                     "p.t.stg_entities_campaign", "p.r.entities_customer", "p.r.entities_campaign"}
    assert "UNNEST(['customer', 'campaign'])" in sql
    assert "FROM raw_counts WHERE entity = 'customer'" in sql
    import hashlib
    assert hashlib.sha256(sql.encode()).hexdigest() != NINE_TABLE_CHECK_SHA256


@pytest.mark.parametrize("tables", [(), ("entities_campaign",), ("stg_entities_Campaign",),
                                    ("stg_entities_campaign`; DROP TABLE x",)])
def test_the_check_refuses_an_empty_or_foreign_list(monkeypatch, tables):
    _declare(monkeypatch, *tables)
    with pytest.raises(SystemExit):
        release.refill_check_sql("p", "t", "r", "2026-12-01", "2026-12-03")


# The fixture: accounts A and B; A complete on two days, B on the first.
_DAY1, _DAY2 = "2026-12-01", "2026-12-02"
_COMPLETE = [("A", _DAY1), ("B", _DAY1), ("A", _DAY2)]


def _run_check(sql: str, twin: dict[str, list], raw: dict[str, list]) -> dict:
    """Run a rendered check on the fixture engine over (account, day) rows."""
    from datetime import date
    from sql.harness import create_table, run
    connection = duckdb.connect(":memory:")
    local = sql.replace("`p.t.", "`twin__").replace("`p.r.", "`raw__")
    tables = {"twin__int_complete_snapshot_days": _COMPLETE,
              **{f"twin__{name}": rows for name, rows in twin.items()},
              **{f"raw__{name}": rows for name, rows in raw.items()}}
    for name, rows in tables.items():
        create_table(connection, name, [("account_id", "VARCHAR"), ("snapshot_date", "DATE")],
                     [(account, date.fromisoformat(day)) for account, day in rows])
    [row] = run(connection, local)
    return {key: int(value) for key, value in row.items()}


@pytest.mark.parametrize("customer_twice", [False, True])
def test_the_subset_check_counts_gaps_on_the_fixture_engine(monkeypatch, customer_twice):
    # By hand: (A, day 2) campaign has raw rows and no twin row, so it is
    # refillable; (B, day 1) asset has no raw row, but raw customer holds
    # B on day 1, so the kind was empty; (A, day 2) asset has no raw row and
    # raw customer lacks A on day 2, so the raw day is gone.
    _declare(monkeypatch, "stg_entities_campaign", "stg_entities_asset")
    customer = [("A", _DAY1), ("B", _DAY1)] * (2 if customer_twice else 1)
    result = _run_check(release.refill_check_sql("p", "t", "r", _DAY1, _DAY2),
                        twin={"stg_entities_campaign": [("A", _DAY1), ("B", _DAY1)],
                              "stg_entities_asset": [("A", _DAY1)]},
                        raw={"entities_campaign": [("A", _DAY1), ("B", _DAY1), ("A", _DAY2)],
                             "entities_asset": [("A", _DAY1)], "entities_customer": customer})
    assert result == {"refillable_missing": 1, "raw_gaps": 1}


@pytest.mark.parametrize("customer_twice", [False, True])
def test_the_subset_check_with_customer_counts_gaps_on_the_fixture_engine(monkeypatch, customer_twice):
    # By hand: (A, day 2) campaign is refillable; (A, day 2) customer has no
    # twin row and no raw row, and raw customer lacks A on day 2: a gone day.
    # (B, day 1) campaign has no raw row, but raw customer holds B that day.
    _declare(monkeypatch, "stg_entities_customer", "stg_entities_campaign")
    customer = [("A", _DAY1), ("B", _DAY1)] * (2 if customer_twice else 1)
    result = _run_check(release.refill_check_sql("p", "t", "r", _DAY1, _DAY2),
                        twin={"stg_entities_customer": [("A", _DAY1), ("B", _DAY1)],
                              "stg_entities_campaign": [("A", _DAY1)]},
                        raw={"entities_campaign": [("A", _DAY1), ("A", _DAY2)], "entities_customer": customer})
    assert result == {"refillable_missing": 1, "raw_gaps": 1}


def test_the_nine_table_check_counts_gaps_on_the_fixture_engine(kept):
    # By hand: every kind of (A, day 2) is missing from the twin; campaign has
    # raw rows there (refillable) and the other eight have none on a day raw
    # customer lacks (customer itself included): eight gone days.
    kinds = [table.removeprefix("stg_entities_") for table in release.refill_tables()]
    sql = release.refill_check_sql("p", "t", "r", _DAY1, _DAY2)
    result = _run_check(sql, twin={f"stg_entities_{kind}": [("A", _DAY1), ("B", _DAY1)] for kind in kinds},
                        raw={**{f"entities_{kind}": [] for kind in kinds},
                             "entities_campaign": [("A", _DAY2)]})
    assert result == {"refillable_missing": 1, "raw_gaps": len(kinds) - 1}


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


def _checkout(tmp_path: Path, *, leaky_live: bool = False, lacks: str = "",
              tables: tuple[str, ...] | None = None, extra_steps: tuple[dict, ...] = ()) -> Path:
    package = tmp_path / "old" / "src" / "pmax_pack"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text("", encoding="utf-8")
    (package / "config.py").write_text(CONFIG_PY, encoding="utf-8")
    runner = f"LEAKY = {leaky_live}\n" + RUNNER_PY
    (package / "runner.py").write_text(runner, encoding="utf-8")
    steps = []
    for table in release.refill_tables() if tables is None else tables:
        if table == lacks:
            continue
        steps.append({"name": table, "kind": "ddl", "maximum_bytes_billed": None})
        steps.append({"name": "build_" + table, "kind": "table", "maximum_bytes_billed": None})
    steps.extend(extra_steps)
    (package / "manifest.yaml").write_text(json.dumps(steps), encoding="utf-8")
    return tmp_path / "old"


CANDIDATE = PRODUCT / "src/pmax_pack/manifest.yaml"


def _render(tmp_path: Path, checkout: Path, target: str, twin: str = "pmax_marts_verify",
            tables: str | None = None, lib: Path | None = None, candidate: Path = CANDIDATE):
    """Run the renderer; by default with the kept v2.2.0 pair in force, whose
    nine refill tables the stand-in anchor builds."""
    lib = _kept_lib() if lib is None else lib
    config = tmp_path / "config.yaml"
    config.write_text(f"project: test-pmax-project\nmarts: pmax_marts\ntwin: {twin}\n", encoding="utf-8")
    extra = [] if tables is None else ["--tables", tables]
    return subprocess.run([sys.executable, str(lib / "entity_staging_refill.py"), "--checkout", str(checkout),
                           "--config", str(config), "--out-dir", str(tmp_path / target), "--first-day",
                           "2026-12-01", "--target", target, "--candidate-manifest", str(candidate), *extra],
                          capture_output=True, text=True, check=False)


def _check_history(checkout: Path, lib: Path | None = None, candidate: Path = CANDIDATE,
                   declared: str | None = None):
    lib = _kept_lib() if lib is None else lib
    extra = [] if declared is None else ["--declared", declared]
    return subprocess.run([sys.executable, str(lib / "entity_staging_refill.py"), "--checkout", str(checkout),
                           "--check-history", "--candidate-manifest", str(candidate), *extra],
                          capture_output=True, text=True, check=False)


def _library_declaring(tmp_path: Path, *tables: str) -> Path:
    """A copy of deploy/lib whose release declares these refill tables.

    The renderer runs as a subprocess, so a patch in this process would not
    reach it: the variant is a file of its own."""
    lib = tmp_path / "variant-lib"
    shutil.copytree(LIB, lib, ignore=shutil.ignore_patterns("__pycache__"))
    source = (lib / "rollback_release.py").read_text(encoding="utf-8")
    declared = "RETIRED_TABLES = {\n" + "".join(f"    {table!r}: 'refill',\n" for table in tables) + \
        "    'mart_campaign_truth': 'rewrite',\n}\n"
    variant = re.sub(r"^RETIRED_TABLES = DECLARATION\.retired_tables\n", lambda _: declared, source, count=1,
                     flags=re.M)
    assert variant != source
    (lib / "rollback_release.py").write_text(variant, encoding="utf-8")
    return lib


def test_twin_route_renders_ddl_and_refill_for_the_twin_only(tmp_path: Path, kept):
    result = _render(tmp_path, _checkout(tmp_path), "twin")
    assert result.returncode == 0, result.stderr
    project, dataset, _, _, builds, ddls = result.stdout.split()
    assert (project, dataset) == ("test-pmax-project", "pmax_marts_verify")
    assert len(builds.split(",")) == 9 and len(ddls.split(",")) == 9
    for path in (tmp_path / "twin").glob("*.sql"):
        assert "pmax_marts`" not in path.read_text() and ".pmax_marts." not in path.read_text()


def test_live_route_renders_only_the_refill(tmp_path: Path, kept):
    result = _render(tmp_path, _checkout(tmp_path), "live")
    assert result.returncode == 0, result.stderr
    assert result.stdout.split()[1] == "pmax_marts" and result.stdout.split()[5] == "none"
    assert len(list((tmp_path / "live").glob("*.sql"))) == 9


def test_twin_route_refuses_a_twin_that_is_the_live_marts(tmp_path: Path, kept):
    result = _render(tmp_path, _checkout(tmp_path), "twin", twin="pmax_marts")
    assert result.returncode != 0
    assert "apart from marts and reporting" in result.stderr


def test_a_statement_writing_another_table_is_refused(tmp_path: Path, kept):
    result = _render(tmp_path, _checkout(tmp_path, leaky_live=True), "live")
    assert result.returncode != 0 and "build_stg_entities_customer writes" in result.stderr


def test_the_target_has_no_default():
    result = subprocess.run([sys.executable, str(LIB / "entity_staging_refill.py"), "--checkout", "x",
                             "--config", "y", "--out-dir", "z", "--first-day", "2026-12-01"],
                            capture_output=True, text=True, check=False)
    assert result.returncode == 2 and "--target" in result.stderr


def test_v210_renders_its_twin_refill(tmp_path: Path, kept):
    if not commit_present(PRODUCT, V210):
        pytest.skip("the v2.1.0 commit is not in this clone")
    root = tmp_path / "v2.1.0"
    with tarfile.open(fileobj=io.BytesIO(archive(PRODUCT, V210, ["src", "config"]))) as handle:
        handle.extractall(root, filter="data")
    result = subprocess.run(
        [sys.executable, str(_kept_lib() / "entity_staging_refill.py"), "--checkout", str(root),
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


def _rendered_builds(result) -> list[str]:
    return [entry.split(":")[0] for entry in result.stdout.split()[4].split(",")]


def test_the_renderer_renders_only_the_tables_asked_for(tmp_path: Path, kept):
    result = _render(tmp_path, _checkout(tmp_path), "twin", tables="stg_entities_asset,stg_entities_campaign")
    assert result.returncode == 0, result.stderr
    # Manifest order, whatever order the tables were asked in.
    assert _rendered_builds(result) == ["build_stg_entities_campaign", "build_stg_entities_asset"]
    assert [entry.split(":")[0] for entry in result.stdout.split()[5].split(",")] == \
        ["stg_entities_campaign", "stg_entities_asset"]
    assert sorted(path.stem for path in (tmp_path / "twin").glob("*.sql")) == sorted(
        ["build_stg_entities_campaign", "build_stg_entities_asset", "stg_entities_campaign", "stg_entities_asset"])


def test_the_renderer_defaults_to_the_declared_list(tmp_path: Path):
    tables = ("stg_entities_customer", "stg_entities_campaign")
    lib = _library_declaring(tmp_path, *tables)
    # The anchor builds these two in its own manifest order.
    result = _render(tmp_path, _checkout(tmp_path, tables=tuple(reversed(tables))), "live", lib=lib)
    assert result.returncode == 0, result.stderr
    assert _rendered_builds(result) == ["build_stg_entities_campaign", "build_stg_entities_customer"]


@pytest.mark.parametrize("target", ["twin", "live"])
@pytest.mark.parametrize("case", ["undeclared", "anchor_lacks", "empty", "empty_declaration"])
def test_the_renderer_refuses_a_table_it_cannot_render(tmp_path: Path, kept, target, case):
    checkout = _checkout(tmp_path, lacks="stg_entities_customer" if case == "anchor_lacks" else "")
    tables = {"undeclared": "stg_entities_campaign,stg_entities_unknown", "anchor_lacks": "stg_entities_customer",
              "empty": "", "empty_declaration": None}[case]
    lib = _library_declaring(tmp_path) if case == "empty_declaration" else _kept_lib()
    result = _render(tmp_path, checkout, target, tables=tables, lib=lib)
    assert result.returncode != 0
    assert "rollback-refill:" in result.stderr
    assert not (tmp_path / target).exists() or not list((tmp_path / target).glob("*.sql"))


def test_the_refill_tables_command_prints_one_json_array(kept):
    run = [sys.executable, str(_kept_lib() / "rollback_release.py"), "refill-tables"]
    result = subprocess.run(run, capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    assert result.stdout.count("\n") == 1
    assert json.loads(result.stdout) == release.refill_tables()


def test_a_misspelled_role_is_an_error_at_the_source(tmp_path: Path):
    lib = copy_kept_lib(tmp_path / "misspelled")
    source = (lib / "rollback_release.py").read_text(encoding="utf-8")
    variant = source.replace('"mart_campaign_truth": "rewrite",', '"mart_campaign_truth": "rewite",')
    assert variant != source
    (lib / "rollback_release.py").write_text(variant, encoding="utf-8")
    for command in (["refill-tables"], ["twin-sql", "--project", "p", "--twin", "t", "--action", "restore"]):
        result = subprocess.run([sys.executable, str(lib / "rollback_release.py"), *command],
                                capture_output=True, text=True, check=False)
        assert result.returncode != 0 and "'rewite'" in result.stderr, command
        assert result.stdout == ""


def _candidate(tmp_path: Path, *tables: str, kind: str = "table", target: str | None = None) -> Path:
    """A candidate manifest that still builds these stg_entities_* tables (or
    holds steps of another kind or dataset by those names)."""
    path = tmp_path / "candidate.yaml"
    where = {} if target is None else {"target_dataset": target}
    steps = [{"name": "mart_campaign_truth", "kind": "ddl"}] + [
        {"name": "build_" + t, "kind": kind, **where} for t in tables]
    path.write_text(yaml.safe_dump({"version": 2, "steps": steps}), encoding="utf-8")
    return path


@pytest.mark.parametrize("target", ["twin", "live", "check"])
def test_an_anchor_history_table_the_release_does_not_declare_is_refused(tmp_path: Path, kept, target):
    # Ten history builds in the anchor, nine declared: the tenth would stay unfilled.
    checkout = _checkout(tmp_path, tables=(*release.refill_tables(), "stg_entities_extra"))
    result = _check_history(checkout) if target == "check" else _render(tmp_path, checkout, target)
    assert result.returncode != 0
    assert "stg_entities_extra" in result.stderr and "does not declare for refill" in result.stderr
    assert target == "check" or not (tmp_path / target).exists() or not list((tmp_path / target).glob("*.sql"))


def test_an_empty_declaration_is_refused_while_the_anchor_builds_history(tmp_path: Path, kept):
    lib = _library_declaring(tmp_path)
    result = _check_history(_checkout(tmp_path), lib=lib)
    assert result.returncode != 0 and "stg_entities_campaign" in result.stderr
    # An anchor without history builds needs no refill.
    empty = tmp_path / "plain"
    empty.mkdir()
    result = _check_history(_checkout(empty, tables=()), lib=lib)
    assert result.returncode == 0, result.stderr


def test_a_subset_declaration_passes_when_the_candidate_still_builds_the_rest(tmp_path: Path, kept):
    declared = ("stg_entities_campaign", "stg_entities_asset")
    lib = _library_declaring(tmp_path, *declared)
    rest = [t for t in release.refill_tables() if t not in declared]
    candidate = _candidate(tmp_path, *rest)
    checkout = _checkout(tmp_path)
    assert _check_history(checkout, lib=lib, candidate=candidate).returncode == 0
    result = _render(tmp_path, checkout, "twin", lib=lib, candidate=candidate)
    assert result.returncode == 0, result.stderr
    assert _rendered_builds(result) == ["build_stg_entities_campaign", "build_stg_entities_asset"]
    # The same subset against a candidate that dropped one more table refuses.
    result = _check_history(checkout, lib=lib, candidate=_candidate(tmp_path, *rest[1:]))
    assert result.returncode != 0 and rest[0] in result.stderr


def test_an_unreadable_candidate_manifest_refuses(tmp_path: Path, kept):
    broken = tmp_path / "broken.yaml"
    broken.write_text("steps: [", encoding="utf-8")
    result = _check_history(_checkout(tmp_path), candidate=broken)
    assert result.returncode != 0 and "candidate manifest" in result.stderr


def test_only_table_builds_into_marts_count_in_the_history_check(tmp_path: Path, kept):
    nine = release.refill_tables()
    # An assertion or a view named like a history build adds nothing to the anchor's history.
    for kind in ("assertion", "view"):
        folder = tmp_path / kind
        folder.mkdir()
        checkout = _checkout(folder, extra_steps=({"name": "build_stg_entities_extra", "kind": kind,
                                                   "maximum_bytes_billed": None},))
        result = _check_history(checkout)
        assert result.returncode == 0, (kind, result.stderr)
    # A real tenth history build is still refused.
    folder = tmp_path / "table"
    folder.mkdir()
    result = _check_history(_checkout(folder, extra_steps=({"name": "build_stg_entities_extra", "kind": "table",
                                                            "maximum_bytes_billed": None},)))
    assert result.returncode != 0 and "stg_entities_extra" in result.stderr
    # Steps of another kind or dataset in the candidate exempt nothing.
    lib = _library_declaring(tmp_path)
    for kind, target in (("assertion", None), ("view", None), ("table", "reporting")):
        candidate = _candidate(tmp_path, *nine, kind=kind, target=target)
        result = _check_history(_checkout(tmp_path / f"anchor-{kind}-{target}"), lib=lib, candidate=candidate)
        assert result.returncode != 0 and "stg_entities_campaign" in result.stderr, (kind, target)
    # The candidate's real table builds still do.
    assert _check_history(_checkout(tmp_path / "anchor-real"), lib=lib,
                          candidate=_candidate(tmp_path, *nine)).returncode == 0


def test_each_consumer_refuses_a_handed_over_list_that_is_not_the_declaration(tmp_path: Path, kept):
    declared = json.dumps(release.refill_tables())
    checkout = _checkout(tmp_path)
    for handed in ("[]", json.dumps(release.refill_tables()[:1]), "not json", json.dumps(release.refill_tables()[::-1])):
        result = _check_history(checkout, declared=handed)
        assert result.returncode != 0 and "not the one this release declares" in result.stderr, handed
        rendered = subprocess.run([sys.executable, str(_kept_lib() / "entity_staging_refill.py"), "--checkout", str(checkout),
                                   "--config", str(tmp_path / "missing.yaml"), "--out-dir", str(tmp_path / "out"),
                                   "--first-day", "2026-12-01", "--target", "twin", "--declared", handed],
                                  capture_output=True, text=True, check=False)
        assert rendered.returncode != 0 and "not the one this release declares" in rendered.stderr, handed
        assert not (tmp_path / "out").exists()
        check = subprocess.run([sys.executable, str(_kept_lib() / "rollback_release.py"), "refill-check-sql",
                                "--project", "p", "--twin", "t", "--raw", "r", "--first-day", "2026-12-01",
                                "--last-day", "2026-12-02", "--declared", handed],
                               capture_output=True, text=True, check=False)
        assert check.returncode != 0 and check.stdout == "", handed
    assert _check_history(checkout, declared=declared).returncode == 0
    check = subprocess.run([sys.executable, str(_kept_lib() / "rollback_release.py"), "refill-check-sql",
                            "--project", "p", "--twin", "t", "--raw", "r", "--first-day", "2026-12-01",
                            "--last-day", "2026-12-02", "--declared", declared],
                           capture_output=True, text=True, check=False)
    assert check.returncode == 0 and check.stdout == release.refill_check_sql("p", "t", "r", "2026-12-01", "2026-12-02")


# --- the pair in force: v2.3.0 over the live v2.2.0 ---------------------------


@pytest.fixture(scope="module")
def v220(tmp_path_factory) -> Path:
    """The source of v2.2.0, the live release this one rolls back to."""
    if not commit_present(PRODUCT, V220):
        pytest.skip("the v2.2.0 commit is not in this clone")
    root = tmp_path_factory.mktemp("v2.2.0")
    with tarfile.open(fileobj=io.BytesIO(archive(PRODUCT, V220, ["src", "config"]))) as handle:
        handle.extractall(root, filter="data")
    return root


def _raw_fields(src: Path) -> dict[str, list[dict]]:
    """Each raw table's fields as the release at `src` declares them, read by
    that release's own schema module in a process of its own."""
    code = ("import json, sys\nsys.path.insert(0, sys.argv[1])\nfrom pmax_pack.schema import RAW_TABLES\n"
            "print(json.dumps({name: [field.to_api_repr() for field in spec.fields]"
            " for name, spec in RAW_TABLES.items()}))")
    result = subprocess.run([sys.executable, "-I", "-c", code, str(src)], capture_output=True, text=True,
                            check=False)
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def _ddl_and_views(package: Path) -> dict[tuple[str, str], tuple[str, str]]:
    """(dataset, name) -> (kind, SQL) of each ddl and view step of a manifest."""
    steps = yaml.safe_load((package / "manifest.yaml").read_text(encoding="utf-8"))["steps"]
    return {(step.get("target_dataset", "marts"), step["name"]):
            (step["kind"], (package / "sql" / step["sql"]).read_text(encoding="utf-8"))
            for step in steps if step["kind"] in ("ddl", "view")}


def test_the_pair_in_force_is_v230_over_the_live_v220():
    assert release.DECLARATION is release.V2_3_0_OVER_V2_2_0
    assert (release.RELEASE, release.ANCHOR_RELEASE) == ("v2.3.0", "v2.2.0")
    assert release.ADDED_COLUMNS == (
        ("raw", "entities_asset_group_asset", "policy_approval_status", "STRING"),
        ("raw", "entities_asset_group_asset", "policy_review_status", "STRING"),
        ("raw", "entities_asset_group_asset", "policy_topic_entries", "ARRAY<STRUCT<topic STRING, type STRING>>"),
        ("raw", "entities_asset_group_asset", "policy_summary_collected", "BOOL"),
    )
    # No marts column, so the twin rehearsal drops and re-adds nothing, and no
    # retired table, so a rollback refills nothing.
    assert release.twin_columns() == []
    assert dict(release.RETIRED_TABLES) == {} and release.refill_tables() == []
    assert release.ANCHOR_REPORTING_DDL == KEPT.anchor_reporting_ddl
    # The history keeps what v2.2.0 declared.
    assert (KEPT.release, KEPT.anchor_release) == ("v2.2.0", "v2.1.0")
    assert len([table for table, role in KEPT.retired_tables.items() if role == "refill"]) == 9


def test_the_twin_sql_of_the_pair_in_force_changes_nothing_and_checks_without_a_list():
    assert release.twin_sql("p", "t", "drop") == ""
    assert release.twin_sql("p", "t", "restore") == ""
    check = release.twin_sql("test-pmax-project", "pmax_marts_verify", "check")
    assert check == "SELECT 0 AS restored_columns, 0 AS retired_tables\n"
    assert lint.check_sql(check) == []
    with pytest.raises(SystemExit, match="no refill table is declared"):
        release.refill_check_sql("p", "t", "r", "2026-12-01", "2026-12-03")


def test_the_commands_phase_88_reads_print_the_empty_forms():
    def run(*command):
        result = subprocess.run([sys.executable, str(LIB / "rollback_release.py"), *command],
                                capture_output=True, text=True, check=False)
        assert result.returncode == 0, result.stderr
        return result.stdout
    assert run("refill-tables") == "[]\n"
    assert run("added-column-count") == "0\n"
    assert run("twin-sql", "--project", "p", "--twin", "t", "--action", "drop") == ""
    assert run("twin-sql", "--project", "p", "--twin", "t", "--action", "restore") == ""
    assert run("twin-sql", "--project", "p", "--twin", "t", "--action", "check") == \
        "SELECT 0 AS restored_columns, 0 AS retired_tables\n"


def test_the_added_columns_are_what_v230_appends_to_the_v220_raw_tables(v220):
    from pmax_pack.schema import RAW_TABLES

    anchor = _raw_fields(v220 / "src")
    candidate = {name: [field.to_api_repr() for field in spec.fields] for name, spec in RAW_TABLES.items()}
    grown = {name: candidate[name][len(fields):] for name, fields in anchor.items() if candidate[name] != fields}
    # Every raw table both releases have keeps v2.2.0's fields in order; the
    # one that grows gains the declared columns at its end, nullable.
    for name, fields in anchor.items():
        assert candidate[name][:len(fields)] == fields, name
    assert [(table, field["name"]) for table, fields in grown.items() for field in fields] == \
        [(table, column) for _, table, column, _ in release.ADDED_COLUMNS]
    assert all(field.get("mode", "NULLABLE") in ("NULLABLE", "REPEATED") for fields in grown.values()
               for field in fields)
    assert {role for role, *_ in release.ADDED_COLUMNS} == {"raw"}


def test_v220_and_v230_create_every_shared_marts_and_reporting_table_alike(v220):
    # A column v2.3.0 added to a table v2.2.0 writes positionally would break
    # v2.2.0's rebuild after a rollback; none is added, so none is declared.
    anchor = _ddl_and_views(v220 / "src/pmax_pack")
    candidate = _ddl_and_views(PRODUCT / "src/pmax_pack")
    shared = [key for key in anchor if anchor[key][0] == "ddl"]
    assert len(shared) == 40 and all(candidate[key][0] == "ddl" for key in shared)

    def columns(sql: str) -> list[tuple[str, str]]:
        cursor = duckdb.connect(":memory:").execute(duckdb_sql(sql, {}))
        return [(name, str(kind)) for name, kind, *_ in cursor.description]

    for key in shared:
        assert columns(candidate[key][1]) == columns(anchor[key][1]), key


def test_v220_writes_nothing_v230_stops_writing(v220):
    assert _written(v220 / "src/pmax_pack") - _written(PRODUCT / "src/pmax_pack") == set(release.RETIRED_TABLES) == set()


def test_the_v220_anchor_builds_no_history_the_empty_declaration_leaves_out(v220):
    # Phase 88's history check with the list it reads from refill-tables.
    result = subprocess.run([sys.executable, str(LIB / "entity_staging_refill.py"), "--checkout", str(v220),
                             "--check-history", "--candidate-manifest", str(CANDIDATE), "--declared", "[]"],
                            capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr


def test_the_added_tables_are_everything_v230_creates_that_v220_does_not(v220):
    from pmax_pack.schema import RAW_TABLES

    anchor, candidate = _ddl_and_views(v220 / "src/pmax_pack"), _ddl_and_views(PRODUCT / "src/pmax_pack")
    new_raw = set(RAW_TABLES) - set(_raw_fields(v220 / "src"))
    new_steps = {name for _, name in set(candidate) - set(anchor)}
    assert [table for role, table in release.ADDED_TABLES if role == "raw"] == \
        [table for table in (t for _, t in release.ADDED_TABLES) if table in new_raw]
    assert {table for role, table in release.ADDED_TABLES if role == "raw"} == new_raw
    assert {table for role, table in release.ADDED_TABLES if role != "raw"} == new_steps


def test_the_added_tables_by_name_dataset_and_kind_each_once():
    from pmax_pack import cli
    from pmax_pack.runner import load_manifest
    from pmax_pack.schema import BREAKDOWN_COVERAGE, BREAKDOWN_TABLES, RAW_TABLES

    added = release.ADDED_TABLES
    names = [table for _, table in added]
    assert len(names) == len(set(names)) == 22
    by_role = {role: [table for kind, table in added if kind == role] for role in ("raw", "marts", "view", "reporting")}
    assert sum(len(tables) for tables in by_role.values()) == len(added)
    # Eight raw tables: the five breakdown tables, their coverage and the two
    # new snapshots, each a raw spec the loader's ensure_table creates.
    assert sorted(by_role["raw"]) == sorted([*BREAKDOWN_TABLES, BREAKDOWN_COVERAGE,
                                             "entities_geo_target_country", "entities_listing_group_filter"])
    for table in by_role["raw"]:
        assert RAW_TABLES[table].dataset_key == "raw", table
    snapshots = [table for table in by_role["raw"] if RAW_TABLES[table].partition_field == "snapshot_date"]
    assert sorted(snapshots) == ["entities_geo_target_country", "entities_listing_group_filter"]
    # Six marts, the listing group int table and its view, six reports: each a
    # manifest step of its role's kind in its role's dataset.
    assert sorted(by_role["marts"]) == sorted(["mart_placement", "mart_search_term", "mart_country", "mart_product",
                                               "mart_product_group", "mart_asset_approvals",
                                               "int_entities_listing_group_filter"])
    assert by_role["view"] == ["v_int_entities_listing_group_filter"]
    assert sorted(by_role["reporting"]) == sorted(["placements", "search_terms", "countries", "products",
                                                   "product_groups", "asset_approvals"])
    steps = {step.name: step for step in load_manifest(cli._MANIFEST_PATH).steps}
    shapes = {"marts": ("ddl", "marts"), "view": ("view", "marts"), "reporting": ("ddl", "reporting")}
    for role, (kind, dataset) in shapes.items():
        for table in by_role[role]:
            assert (steps[table].kind, steps[table].target_dataset) == (kind, dataset), table
    # Fourteen reporting DDL steps in all, the anchor's eight first, each once,
    # and exactly the manifest's.
    reporting = release.reporting_ddl_steps()
    assert len(reporting) == len(set(reporting)) == 14
    assert reporting[:8] == release.ANCHOR_REPORTING_DDL
    assert sorted(reporting) == sorted(step.name for step in steps.values()
                                       if step.kind == "ddl" and step.target_dataset == "reporting")


def _reads(sql: str) -> set[str]:
    """The tables a statement reads: raw through the latest-load macros, the
    rest by their dataset."""
    return (set(re.findall(r"raw_latest(?:_load)?\('(\w+)'", sql))
            | set(re.findall(r"\{\{ ?\w+_dataset ?\}\}\.(\w+)`", sql)))


def test_the_added_tables_come_in_dependency_order():
    from pmax_pack import cli
    from pmax_pack.runner import load_manifest

    steps = {step.name: step for step in load_manifest(cli._MANIFEST_PATH).steps}
    publish = steps["publish_reporting"].sql_path.read_text(encoding="utf-8")
    names = [table for _, table in release.ADDED_TABLES]
    seen: set[str] = set()
    for role, table in release.ADDED_TABLES:
        if role == "raw":
            reads = set()
        elif role == "reporting":
            # The publish statement of this one report, up to the next report's.
            [segment] = re.findall(rf"TRUNCATE TABLE `\{{\{{ project \}}\}}\.\{{\{{ reporting_dataset \}}\}}\.{table}`"
                                   r".*?(?=TRUNCATE TABLE|COMMIT TRANSACTION)", publish, re.S)
            reads = _reads(segment) - {table}
            assert reads & set(names), table
        else:
            writers = [steps[name] for name in (table, "build_" + table) if name in steps]
            reads = set().union(*(_reads(step.sql_path.read_text(encoding="utf-8")) for step in writers)) - {table}
        # Every added table a writer reads is created before it.
        assert reads & set(names) <= seen, (table, sorted(reads & set(names) - seen))
        seen.add(table)
    # The int table comes before its view, the view before the mart that reads it.
    assert names.index("int_entities_listing_group_filter") < names.index("v_int_entities_listing_group_filter") \
        < names.index("mart_product_group")


def test_window_retention_holds_the_eleven_new_date_tables_and_no_snapshot():
    from dataclasses import replace

    from pmax_pack import cli, retention
    from pmax_pack.config import load_config
    from pmax_pack.runner import load_manifest

    config = load_config(str(PRODUCT / "config" / "example.yaml"))
    assert config.storage == "window"
    manifest = load_manifest(cli._MANIFEST_PATH)
    added = {table for _, table in release.ADDED_TABLES}

    def expiring(config, target_dataset=None):
        expected = retention.expected_retention(config, manifest, target_dataset)
        new = {table: days for table, days in expected.items() if table.rsplit(".", 1)[1] in added}
        return {table: days for table, days in new.items() if days is not None}, new

    project = config.deployment.project
    live, new = expiring(config)
    window = config.reporting_window_days + 1
    raw = [f"{project}.{config.datasets.raw}.{table}"
           for table in ("breakdown_placement", "breakdown_search_term", "breakdown_country", "breakdown_product",
                         "breakdown_product_group", "breakdown_coverage")]
    marts = ["mart_placement", "mart_search_term", "mart_country", "mart_product", "mart_product_group"]
    assert live == {**{table: window for table in raw},
                    **{f"{project}.{config.datasets.marts}.{table}": window for table in marts}}
    # The snapshot tables, the snapshot marts and the reports keep no expiry.
    kept_forever = sorted(table.rsplit(".", 1)[1] for table, days in new.items() if days is None)
    assert kept_forever == sorted(["entities_geo_target_country", "entities_listing_group_filter",
                                   "int_entities_listing_group_filter", "mart_asset_approvals", "placements",
                                   "search_terms", "countries", "products", "product_groups", "asset_approvals"])
    # The twin holds the five marts with the same value.
    twin, _ = expiring(config, config.datasets.marts_verify)
    assert twin == {f"{project}.{config.datasets.marts_verify}.{table}": window for table in marts}
    # incremental mode expires none of them.
    incremental = replace(config, storage="incremental")
    assert expiring(incremental) == ({}, {table: None for table in new})
    assert expiring(incremental, config.datasets.marts_verify)[0] == {}


# --- what this release adds -----------------------------------------------------


def test_this_releases_add_column_lines_are_read_with_a_repeated_record_type():
    script = (
        f"{release.RELEASE_MARK}v2.1.0\n"
        "ALTER TABLE `p.m.t` ADD COLUMN IF NOT EXISTS old_column STRING;\n"
        f"{release.RELEASE_MARK}v9.9.9\n"
        "ALTER TABLE `p.r.links` ADD COLUMN IF NOT EXISTS policy_topics "
        "ARRAY<STRUCT<topic STRING, type STRING>>;\n"
        "ALTER TABLE `p.r.links` ADD COLUMN IF NOT EXISTS approval STRING;\n"
        "ALTER TABLE `p.r.assets` ADD COLUMN IF NOT EXISTS review STRING, ADD COLUMN IF NOT EXISTS "
        "entries ARRAY<STRUCT<topic STRING, type STRING>>, ADD COLUMN IF NOT EXISTS collected BOOL;\n"
    )
    assert release.release_add_columns(script, "v9.9.9") == [
        ("r", "links", "policy_topics", "ARRAY<STRUCT<topic STRING, type STRING>>"),
        ("r", "links", "approval", "STRING"),
        ("r", "assets", "review", "STRING"),
        ("r", "assets", "entries", "ARRAY<STRUCT<topic STRING, type STRING>>"),
        ("r", "assets", "collected", "BOOL"),
    ]
    assert release.release_add_columns(script, "v2.1.0") == [("m", "t", "old_column", "STRING")]


RECORD = "ARRAY<STRUCT<topic STRING, type STRING>>"


@pytest.mark.parametrize("statements", [
    # Odd spacing around the commas and before the semicolon.
    "ALTER TABLE `p.r.a` ADD COLUMN IF NOT EXISTS a STRING, ADD COLUMN IF NOT EXISTS b BOOL ;",
    "ALTER TABLE `p.r.a` ADD COLUMN IF NOT EXISTS a STRING ,ADD COLUMN IF NOT EXISTS b BOOL;",
    "ALTER TABLE `p.r.a`  ADD COLUMN IF NOT EXISTS a STRING,  ADD COLUMN IF NOT EXISTS b BOOL;",
    "ALTER TABLE `p.r.a` ADD COLUMN IF NOT EXISTS a STRING,ADD COLUMN IF NOT EXISTS b BOOL;",
    # One statement over several lines, a comment line among them.
    "ALTER TABLE `p.r.a`\n  ADD COLUMN IF NOT EXISTS a STRING,\n  -- the flag\n  ADD COLUMN IF NOT EXISTS b BOOL\n;",
    # Two statements on one line.
    "ALTER TABLE `p.r.a` ADD COLUMN IF NOT EXISTS a STRING; ALTER TABLE `p.r.a` ADD COLUMN IF NOT EXISTS b BOOL;",
])
def test_a_release_is_read_by_statement_whatever_its_lines_and_spacing(statements):
    script = f"{release.RELEASE_MARK}v9.9.9\n{statements}\n{release.RELEASE_MARK}v9.9.10\n"
    assert release.release_add_columns(script, "v9.9.9") == [("r", "a", "a", "STRING"), ("r", "a", "b", "BOOL")]


@pytest.mark.parametrize("written", [
    RECORD, "ARRAY<STRUCT<topic STRING,type STRING>>", "ARRAY< STRUCT< topic STRING , type STRING > >",
    "ARRAY<STRUCT<topic STRING,\n    type STRING>>",
])
def test_a_record_type_spread_over_spaces_and_lines_reads_as_one_type_and_keeps_the_next_column(written):
    script = (f"{release.RELEASE_MARK}v9.9.9\nALTER TABLE `p.r.a` ADD COLUMN IF NOT EXISTS entries {written},"
              "  ADD COLUMN IF NOT EXISTS b ARRAY<STRING>;\n")
    assert release.release_add_columns(script, "v9.9.9") == [("r", "a", "entries", RECORD),
                                                             ("r", "a", "b", "ARRAY<STRING>")]


@pytest.mark.parametrize("statement, needle", [
    ("ALTER TABLE `p.r.a` ADD COLUMN IF NOT EXISTS a STRING, ADD COLUMN b BOOL;", "ADD COLUMN IF NOT EXISTS clause"),
    ("ALTER TABLE `p.r.a` ADD COLUMN b BOOL;", "ADD COLUMN IF NOT EXISTS clause"),
    ("ALTER TABLE `p.r.a` ADD COLUMN IF NOT EXISTS code STRING(64);", "column type"),
    ("ALTER TABLE `p.r.a` ADD COLUMN IF NOT EXISTS amount NUMERIC(10, 2);", "column type"),
    ("ALTER TABLE `p.r.a` ADD COLUMN IF NOT EXISTS a STRING OPTIONS(description='x'), "
     "ADD COLUMN IF NOT EXISTS b BOOL;", "column type"),
    ("ALTER TABLE `p.r.a` ADD COLUMN IF NOT EXISTS a STRING, SET OPTIONS (description = 'x');",
     "ADD COLUMN IF NOT EXISTS clause"),
    ("ALTER TABLE `p.r.a` ADD COLUMN IF NOT EXISTS a ARRAY<STRUCT<topic STRING>;", "unbalanced"),
    ("ALTER TABLE `p.r.a` ADD COLUMN IF NOT EXISTS a string;", "column type"),
    ("alter table `p.r.a` add column if not exists a STRING;", "ALTER TABLE `project.dataset.table`"),
    ("ALTER TABLE IF EXISTS `p.r.a` ADD COLUMN IF NOT EXISTS a STRING;", "ALTER TABLE `project.dataset.table`"),
    ("ALTER TABLE `r.a` ADD COLUMN IF NOT EXISTS a STRING;", "ALTER TABLE `project.dataset.table`"),
    ("ALTER TABLE `p.r.a` ADD COLUMN IF NOT EXISTS a STRING, ADD COLUMN IF NOT EXISTS b BOOL",
     "no semicolon after it"),
])
def test_an_add_the_reader_cannot_read_in_full_stops_it(statement, needle):
    script = f"{release.RELEASE_MARK}v9.9.9\n{statement}\n{release.RELEASE_MARK}v9.9.10\n"
    with pytest.raises(SystemExit, match=re.escape(needle)):
        release.release_add_columns(script, "v9.9.9")


def test_only_the_releases_own_section_is_read():
    # Text before the first mark and other releases' sections are not this
    # release's adds, however they are written.
    script = ("PLAN  proof: ALTER TABLE `p.s.copy` ADD COLUMN IF NOT EXISTS a STRING(9);\n"
              f"{release.RELEASE_MARK}v9.9.8\nALTER TABLE `p.r.a` ADD COLUMN old STRING;\n"
              f"{release.RELEASE_MARK}v9.9.9\nALTER TABLE `p.r.a` ADD COLUMN IF NOT EXISTS a STRING;\n"
              "ALTER TABLE IF EXISTS `p.m.t` SET OPTIONS (partition_expiration_days = NULL);\n' \nPLAN  done\n")
    assert release.release_add_columns(script, "v9.9.9") == [("r", "a", "a", "STRING")]
    with pytest.raises(SystemExit, match="ADD COLUMN IF NOT EXISTS clause"):
        release.release_add_columns(script, "v9.9.8")


def test_the_named_reporting_list_is_the_anchors_and_the_added_ones(monkeypatch):
    monkeypatch.setattr(release, "ADDED_TABLES", (("raw", "x"), ("reporting", "new_report")))
    assert release.reporting_ddl_steps() == (*release.ANCHOR_REPORTING_DDL, "new_report")


def _added_tables_module():
    sys.path.insert(0, str(LIB))
    try:
        return _module("create_added_tables")
    finally:
        sys.path.remove(str(LIB))


class _CreatingClient:
    """Creates as BigQuery does: with exists_ok an existing table stays as it is."""

    def __init__(self):
        self.tables = {}
        self.created = []
        self.deleted = []

    def get_table(self, ref):
        from google.api_core.exceptions import NotFound

        if ref not in self.tables:
            raise NotFound(ref)
        table = self.tables[ref]
        from google.cloud import bigquery

        # BigQuery describes every object with its type.
        if isinstance(table, bigquery.Table) and table.table_type is None:
            return bigquery.Table.from_api_repr({**table.to_api_repr(), "type": "TABLE"})
        return table

    def create_table(self, table, exists_ok=False):
        ref = f"{table.project}.{table.dataset_id}.{table.table_id}"
        self.created.append((ref, exists_ok))
        if exists_ok and ref in self.tables:
            return self.tables[ref]
        self.tables[ref] = table
        return table

    def delete_table(self, ref, not_found_ok=False):
        self.deleted.append(ref)
        self.tables.pop(ref, None)


def _invented_breakdowns(monkeypatch):
    from google.cloud.bigquery import SchemaField

    from pmax_pack import schema

    spec = schema._raw_spec("breakdown_alpha", [
        SchemaField("account_id", "INT64", "REQUIRED"),
        SchemaField("date", "DATE", "REQUIRED"),
        SchemaField("entries", "RECORD", "REPEATED", fields=[
            SchemaField("topic", "STRING", "REQUIRED"), SchemaField("type", "STRING")]),
    ], "date", ["account_id"], "an invented breakdown table")
    monkeypatch.setitem(schema.RAW_TABLES, "breakdown_alpha", spec)
    monkeypatch.setattr(schema, "BREAKDOWN_TABLES", ("breakdown_alpha",))
    return spec


def test_an_added_raw_table_gets_the_layout_a_first_deploy_gives_it(monkeypatch, capsys):
    from pmax_pack import loader
    from pmax_pack.config import Datasets

    spec = _invented_breakdowns(monkeypatch)
    module = _added_tables_module()
    monkeypatch.setattr(module, "ADDED_TABLES", (("raw", "breakdown_alpha"),))
    config = SimpleNamespace(deployment=SimpleNamespace(project="p", bigquery_location="EU"),
                             datasets=Datasets(), accounts=["1"], storage="window",
                             reporting_window_days=90)
    phase68, first_deploy = _CreatingClient(), _CreatingClient()
    module.create(config, plan=False, client=phase68)
    loader.ensure_table(first_deploy, spec, project="p", dataset=config.datasets.raw)
    ref = f"p.{config.datasets.raw}.breakdown_alpha"
    made, expected = phase68.tables[ref], first_deploy.tables[ref]
    assert made.to_api_repr() == expected.to_api_repr()
    (entries,) = [field for field in made.schema if field.name == "entries"]
    assert entries.mode == "REPEATED" and entries.fields[0].mode == "REQUIRED"
    stand_ins = [r for r in phase68.tables if f".{config.datasets.parity_scratch}." in r]
    assert len(stand_ins) == 2
    # A second launch finds the raw table and creates it no more; the two
    # stand-ins are dropped and created again.
    before = dict(phase68.tables)
    phase68.created.clear()
    phase68.deleted.clear()
    module.create(config, plan=False, client=phase68)
    assert phase68.tables.keys() == before.keys()
    assert sorted(phase68.created) == sorted((ref, True) for ref in stand_ins)
    assert sorted(phase68.deleted) == sorted(stand_ins)
    assert "EXECUTE  CREATE raw table" in capsys.readouterr().out


def test_the_swap_dry_run_binds_its_window_and_names_the_stand_ins(monkeypatch):
    from datetime import date

    from pmax_pack.config import Datasets

    _invented_breakdowns(monkeypatch)
    module = _added_tables_module()
    dry = _module("manifest_dry_run")
    config = SimpleNamespace(deployment=SimpleNamespace(project="p", bigquery_location="EU"),
                             datasets=Datasets(), accounts=["1", "2"], storage="window",
                             reporting_window_days=90)
    items = module.swap_item(config)
    # Split as a manifest step is: the five checks as the SELECT of their
    # condition, then each DELETE and INSERT alone, without the transaction.
    assert [name for name, _, _ in items] == [
        f"swap_family_e statement {number}" for number in (1, 2, 3, 4, 5, 7, 8, 9, 10)]
    assert all(cap > 0 for _, _, cap in items)
    kinds = [sql.split(None, 1)[0] for _, sql, _ in items]
    assert kinds == ["SELECT"] * 5 + ["DELETE", "INSERT"] * 2
    assert not any(word in sql for _, sql, _ in items for word in ("ASSERT", "BEGIN", "COMMIT"))
    sql = "\n".join(sql for _, sql, _ in items)
    standing = module.stand_ins(config)
    assert set(standing) == {"breakdown_alpha", "breakdown_coverage"}
    assert all(f"`{ref}`" in sql and f".{Datasets().parity_scratch}." in ref
               for ref in standing.values())
    seen = {}

    class Client:
        def __init__(self, project=None, location=None):
            pass

        def query(self, sql, job_config=None):
            seen.update({p.name: p.value for p in job_config.query_parameters})
            return SimpleNamespace(errors=None)

    from google.cloud import bigquery
    monkeypatch.setattr(bigquery, "Client", Client)
    day = date(2026, 8, 25)
    dry.validate(items, config=config, day=day, labels={}, plan=False, run_id="r")
    assert seen == {"as_of": day, "window_start": date(2026, 5, 27), "window_end": day,
                    "run_id": "r"}


def test_the_swap_dry_run_names_a_bad_last_insert(monkeypatch):
    from datetime import date

    from google.cloud import bigquery

    from pmax_pack.config import Datasets

    _invented_breakdowns(monkeypatch)
    module = _added_tables_module()
    dry = _module("manifest_dry_run")
    config = SimpleNamespace(deployment=SimpleNamespace(project="p", bigquery_location="EU"),
                             datasets=Datasets(), accounts=["1"], storage="window",
                             reporting_window_days=90)
    coverage = f"INSERT INTO `p.{Datasets().raw}.breakdown_coverage`"

    class Client:
        def __init__(self, project=None, location=None):
            pass

        def query(self, sql, job_config=None):
            return SimpleNamespace(errors=["Inserted row has wrong column count"] if sql.startswith(coverage)
                                   else None)

    monkeypatch.setattr(bigquery, "Client", Client)
    items = module.swap_item(config)
    assert items[-1][1].startswith(coverage)
    with pytest.raises(SystemExit, match="dry run failed for swap_family_e statement 10: "):
        dry.validate(items, config=config, day=date(2026, 8, 25), labels={}, plan=False, run_id="r")


def test_a_retry_validates_the_swap_against_stand_ins_of_the_candidate_layout(monkeypatch):
    from google.cloud import bigquery

    from pmax_pack.config import Datasets

    spec = _invented_breakdowns(monkeypatch)
    module = _added_tables_module()
    monkeypatch.setattr(module, "ADDED_TABLES", ())
    config = SimpleNamespace(deployment=SimpleNamespace(project="p", bigquery_location="EU"),
                             datasets=Datasets(), accounts=["1"], storage="window",
                             reporting_window_days=90)
    client = _CreatingClient()
    ref = module.stand_ins(config)["breakdown_alpha"]
    # A stand-in left by an earlier launch, made from an older layout.
    client.tables[ref] = bigquery.Table(ref, schema=[bigquery.SchemaField("account_id", "INT64")])
    module.create(config, plan=False, client=client)
    assert [field.name for field in client.tables[ref].schema] == [field.name for field in spec.fields]


def _schema_world(monkeypatch):
    from datetime import date

    from pmax_pack import cli
    from pmax_pack.config import load_config
    from pmax_pack.runner import load_manifest

    module = _added_tables_module()
    config = load_config(str(PRODUCT / "config" / "example.yaml"))
    ctx = SimpleNamespace(as_of=date(2026, 8, 25), window_start=date(2026, 5, 27),
                          run_id="migration-dry-run")
    return module, load_manifest(cli._MANIFEST_PATH), config, ctx


@pytest.mark.parametrize("fault, message", [
    ("kind", "step mart_placement is a table step in marts; its role marts needs a ddl step in marts"),
    ("dataset", "step v_int_entities_listing_group_filter is a view step in reporting; "
                "its role view needs a view step in marts"),
    ("second statement", "step mart_placement renders 2 statements, not one"),
    ("target", "step mart_placement is not one layout-only CREATE TABLE IF NOT EXISTS of"),
    ("not layout only", "step mart_placement selects"),
    ("view", "step v_int_entities_listing_group_filter is not one CREATE OR REPLACE VIEW of"),
])
def test_each_schema_step_is_checked_before_anything_is_created(monkeypatch, fault, message):
    from dataclasses import replace

    from pmax_pack.runner import render

    module, manifest, config, ctx = _schema_world(monkeypatch)
    assert len(module.checked_schema(manifest, config, ctx, render)) == 22
    steps = list(manifest.steps)
    index = next(i for i, step in enumerate(steps) if step.name == "mart_placement")
    if fault == "kind":
        steps[index] = replace(steps[index], kind="table")
    if fault == "dataset":
        view = next(i for i, step in enumerate(steps) if step.kind == "view"
                    and step.name == "v_int_entities_listing_group_filter")
        steps[view] = replace(steps[view], target_dataset="reporting")
    manifest = replace(manifest, steps=tuple(steps))

    def faulty(step, config, ctx):
        sql = render(step, config, ctx)
        if fault == "second statement" and step.name == "mart_placement":
            return sql + ";\nDELETE FROM `x.y.z` WHERE TRUE"
        if fault == "target" and step.name == "mart_placement":
            return sql.replace(".mart_placement`", ".mart_other`")
        if fault == "not layout only" and step.name == "mart_placement":
            return sql.replace("LIMIT 0", "FROM `x.y.z` LIMIT 0")
        if fault == "view" and step.kind == "view":
            return sql.replace("CREATE OR REPLACE VIEW", "CREATE VIEW IF NOT EXISTS")
        return sql

    with pytest.raises(SystemExit, match=re.escape(message)):
        module.checked_schema(manifest, config, ctx, faulty)


def _live(item, **changes):
    """A table or view as BigQuery holds it after the item's statement ran."""
    from google.cloud import bigquery

    table = bigquery.Table(item.ref)
    table._properties["type"] = changes.get("kind", "VIEW" if item.layout.view is not None else "TABLE")
    if item.layout.view is not None:
        table.view_query = changes.get("view", "\n  " + item.layout.view.replace(" ", "\n  "))
        return table

    def field(name, kind, mode, fields):
        legacy = {"INT64": "INTEGER", "BOOL": "BOOLEAN", "FLOAT64": "FLOAT", "STRUCT": "RECORD"}
        return bigquery.SchemaField(name, legacy.get(kind, kind), None if mode == "NULLABLE" else mode,
                                    fields=[field(*sub) for sub in fields])

    columns = list(item.layout.columns)
    if "column" in changes:
        name, kind = changes["column"]
        columns = [(n, kind if n == name else k, m, f) for n, k, m, f in columns]
    table.schema = [field(*column) for column in columns]
    table.time_partitioning = bigquery.TimePartitioning(
        field=item.layout.partition, type_=changes.get("partition_type", "DAY"))
    table.clustering_fields = list(changes.get("clustering", item.layout.clustering))
    return table


def test_an_added_object_that_exists_is_kept_when_identical_and_stops_the_phase_otherwise(monkeypatch, capsys):
    from pmax_pack.runner import render

    module, manifest, config, ctx = _schema_world(monkeypatch)
    schema = module.checked_schema(manifest, config, ctx, render)
    by_name = {item.step.name: item for item in schema}
    client = _CreatingClient()
    # The legacy type names and modes the API returns compare as equal, and a
    # view's whitespace does not matter.
    for name in ("mart_asset_approvals", "v_int_entities_listing_group_filter", "asset_approvals"):
        client.tables[by_name[name].ref] = _live(by_name[name])
    client.tables[by_name["performance_campaign"].ref] = object()
    sent = module.to_send(config, schema, plan=False, client=client)
    assert [item.step.name for item in schema if item not in sent] == [
        "mart_asset_approvals", "v_int_entities_listing_group_filter", "asset_approvals"]
    assert "KEEP  your-project-id.pmax_marts.mart_asset_approvals (exists with this layout)" in capsys.readouterr().out
    assert module.to_send(config, schema, plan=True, client=None) == schema
    for name, changes, differs in [
        ("mart_asset_approvals", {"column": ("policy_topic_count", "STRING")}, "columns"),
        ("mart_placement", {"clustering": ("account_id",)}, "clustering"),
        ("v_int_entities_listing_group_filter", {"view": "SELECT 1"}, "view"),
    ]:
        client.tables[by_name[name].ref] = _live(by_name[name], **changes)
        with pytest.raises(SystemExit, match=re.escape(f"{by_name[name].ref} ({differs} differ)")):
            module.to_send(config, schema, plan=False, client=client)
        client.tables[by_name[name].ref] = _live(by_name[name])


def test_an_added_raw_table_with_another_layout_stops_the_phase_before_any_creation(monkeypatch):
    from google.cloud import bigquery

    from pmax_pack.config import Datasets

    _invented_breakdowns(monkeypatch)
    module = _added_tables_module()
    monkeypatch.setattr(module, "ADDED_TABLES", (("raw", "breakdown_alpha"),))
    config = SimpleNamespace(deployment=SimpleNamespace(project="p", bigquery_location="EU"),
                             datasets=Datasets(), accounts=["1"], storage="window",
                             reporting_window_days=90)
    client = _CreatingClient()
    ref = f"p.{Datasets().raw}.breakdown_alpha"
    client.tables[ref] = bigquery.Table(ref, schema=[bigquery.SchemaField("account_id", "INT64")])
    with pytest.raises(SystemExit, match=re.escape(f"{ref} (columns, partition, clustering differ)")):
        module.create(config, plan=False, client=client)
    assert client.created == [] and client.deleted == []


def test_an_added_object_of_another_interval_or_kind_stops_the_phase(monkeypatch):
    """The partition is compared with its interval, and the object with its
    kind: a monthly table on the expected field, a materialized view where
    the release makes a table, or a table where it makes a view, is not the
    object this release makes."""
    from pmax_pack.runner import render

    module, manifest, config, ctx = _schema_world(monkeypatch)
    schema = module.checked_schema(manifest, config, ctx, render)
    by_name = {item.step.name: item for item in schema}
    client = _CreatingClient()
    for name in ("mart_asset_approvals", "mart_placement", "v_int_entities_listing_group_filter"):
        client.tables[by_name[name].ref] = _live(by_name[name])
    module.to_send(config, schema, plan=False, client=client)
    for name, changes, differs in [
        ("mart_placement", {"partition_type": "MONTH"}, "partition"),
        ("mart_asset_approvals", {"kind": "MATERIALIZED_VIEW"}, "kind"),
        ("v_int_entities_listing_group_filter", {"kind": "TABLE"}, "kind"),
    ]:
        client.tables[by_name[name].ref] = _live(by_name[name], **changes)
        with pytest.raises(SystemExit, match=re.escape(f"{by_name[name].ref} ({differs} differ)")):
            module.to_send(config, schema, plan=False, client=client)
        client.tables[by_name[name].ref] = _live(by_name[name])


def test_an_added_raw_table_partitioned_by_month_stops_the_phase(monkeypatch):
    from pmax_pack.config import Datasets

    _invented_breakdowns(monkeypatch)
    module = _added_tables_module()
    monkeypatch.setattr(module, "ADDED_TABLES", (("raw", "breakdown_alpha"),))
    config = SimpleNamespace(deployment=SimpleNamespace(project="p", bigquery_location="EU"),
                             datasets=Datasets(), accounts=["1"], storage="window",
                             reporting_window_days=90)
    client = _CreatingClient()
    module.create(config, plan=False, client=client)
    ref = f"p.{config.datasets.raw}.breakdown_alpha"
    client.tables[ref].time_partitioning.type_ = "MONTH"
    client.created.clear()
    with pytest.raises(SystemExit, match=re.escape(f"{ref} (partition differ)")):
        module.create(config, plan=False, client=client)
    assert client.created == []


@pytest.mark.parametrize("column", [
    "CAST(NULL AS INT64) + CAST(NULL AS INT64) + (SELECT COUNT(*) FROM `x.y.z`) AS row_count",
    "CAST(NULL AS INT64) AS row_count, CAST(NULL AS INT64) + 1 AS extra",
    "CAST(NULL AS INT64 OR TRUE) AS row_count",
    "CAST(NULL AS STRING(10)) AS row_count",
    "CAST(NULL AS ARRAY<INT64>) + CAST(NULL AS ARRAY<INT64>) AS row_count",
    "CAST(NULL AS STRUCT<a INT64> ) AS row_count, (SELECT 1) AS b",
], ids=["sum and subquery", "expression column", "trailing tokens", "parameterized type",
        "array expression", "struct and subquery"])
def test_a_layout_column_takes_one_complete_supported_type_only(column):
    module = _added_tables_module()
    step = SimpleNamespace(name="mart_alpha", kind="ddl", partition_field="date", clustering_fields=())
    ref = "p.pmax_marts.mart_alpha"
    sql = (f"CREATE TABLE IF NOT EXISTS `{ref}` PARTITION BY date AS SELECT CAST(NULL AS DATE) AS date,"
           f" {column} LIMIT 0")
    with pytest.raises(SystemExit, match=re.escape("step mart_alpha selects")):
        module.expected_layout(step, sql, ref)


def test_every_supported_layout_type_reads_as_its_schema_field():
    module = _added_tables_module()
    step = SimpleNamespace(name="mart_alpha", kind="ddl", partition_field="date", clustering_fields=())
    ref = "p.pmax_marts.mart_alpha"
    sql = (f"CREATE TABLE IF NOT EXISTS `{ref}` PARTITION BY date AS SELECT CAST(NULL AS DATE) AS date,"
           " CAST(NULL AS INTEGER) AS n, CAST(NULL AS ARRAY<STRUCT<topic STRING, inner STRUCT<k INT64>>>) AS e"
           " LIMIT 0")
    layout = module.expected_layout(step, sql, ref)
    assert layout.columns == (
        ("date", "DATE", "NULLABLE", ()), ("n", "INT64", "NULLABLE", ()),
        ("e", "STRUCT", "REPEATED", (("topic", "STRING", "NULLABLE", ()),
                                     ("inner", "STRUCT", "NULLABLE", (("k", "INT64", "NULLABLE", ()),)))))
    assert (layout.partition, layout.partition_type, layout.kind) == ("date", "DAY", "TABLE")
