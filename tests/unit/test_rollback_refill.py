"""deploy/rollback-refill-entity-staging.sh with fakes.

A stand-in old-release checkout supplies the nine staging statements and a
fake bq and gcloud on PATH record every call; nothing reaches a cloud project.
--apply is driven through a pseudo-terminal, the only route it accepts.

The helper refills what the v2.2.0 over v2.1.0 pair retired. That pair is kept
as history in deploy/lib/rollback_release.py, so the helper runs from a copy of
the deploy tree with it in force (tests/kept_release.py); the pair in force,
v2.3.0 over v2.2.0, retires nothing and has nothing to refill.
"""
from __future__ import annotations

import errno
import io
import json
import os
import pty
import select
import stat
import subprocess
import sys
import tarfile
import time
from datetime import date
from pathlib import Path

import pytest

from kept_release import kept_tree

PRODUCT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "deploy" / "tests"))
from history_commits import V210_COMMIT, V220_COMMIT, archive, commit_present, show  # noqa: E402
HELPER = kept_tree() / "deploy" / "rollback-refill-entity-staging.sh"
V210 = "202c0eaf5f6870063c7fd6707f5655e3baff42f6"
TABLES = ("campaign", "asset_group", "asset_group_asset", "asset", "asset_group_signal",
          "campaign_asset", "customer_asset", "conversion_action", "customer")
DAYS = ("2026-12-03", "2026-12-01", "2026-12-02")

CONFIG_PY = '''
from types import SimpleNamespace
import yaml

def load_config(path, *, run_date=None):
    data = yaml.safe_load(open(path, encoding="utf-8"))
    return SimpleNamespace(deployment=SimpleNamespace(project=data["project"], region=data["region"]),
                           datasets=SimpleNamespace(marts=data["marts"]), env=data["env"])
'''
RUNNER_PY = '''
from pathlib import Path
from types import SimpleNamespace
import yaml

def load_manifest(path):
    data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    root = Path(path).parent / "sql"
    return SimpleNamespace(steps=tuple(SimpleNamespace(name=item["name"], kind=item["kind"],
        sql_path=root / item["sql"], maximum_bytes_billed=item.get("maximum_bytes_billed"))
        for item in data["steps"]))

def render(step, config, ctx):
    text = step.sql_path.read_text(encoding="utf-8")
    return (text.replace("{{ project }}", config.deployment.project)
                .replace("{{ marts_dataset }}", config.datasets.marts).strip())
'''
STATEMENT = '''-- Rebuild {table}.
BEGIN TRANSACTION;
DELETE FROM `{{{{ project }}}}.{{{{ marts_dataset }}}}.{table}` WHERE snapshot_date = @as_of;
INSERT INTO `{{{{ project }}}}.{{{{ marts_dataset }}}}.{table}` SELECT * FROM raw WHERE snapshot_date = @as_of;
COMMIT TRANSACTION;
'''


def _checkout(tmp_path: Path, *, foreign: str | None = None) -> Path:
    root = tmp_path / "old-release"
    package = root / "src" / "pmax_pack"
    (package / "sql").mkdir(parents=True)
    (package / "__init__.py").write_text("", encoding="utf-8")
    (package / "config.py").write_text(CONFIG_PY, encoding="utf-8")
    (package / "runner.py").write_text(RUNNER_PY, encoding="utf-8")
    steps = []
    for table in TABLES:
        name = f"stg_entities_{table}"
        text = STATEMENT.format(table=name)
        if foreign == table:
            text += "DELETE FROM `{{ project }}.{{ marts_dataset }}.int_entities_campaign` WHERE TRUE;\n"
        (package / "sql" / f"{name}.sql").write_text(text, encoding="utf-8")
        steps.append({"name": f"build_{name}", "kind": "table", "sql": f"{name}.sql"})
    steps.append({"name": "build_int_entities_campaign", "kind": "table", "sql": "stg_entities_campaign.sql"})
    (package / "manifest.yaml").write_text(json.dumps({"steps": steps}), encoding="utf-8")
    return root


def _fake_cli(tmp_path: Path) -> Path:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    bq = bin_dir / "bq"
    # Real bq prints its error on stdout and exits non-zero.
    bq.write_text(
        "#!/usr/bin/env bash\n"
        'statement="$(cat)"\n'
        'printf \'%s|%s\\n\' "$*" "${statement%%$\'\\n\'*}" >>"$FAKE_BQ_LOG"\n'
        'if [[ -n "${FAKE_BQ_FAIL:-}" && "$*" == *"$FAKE_BQ_FAIL"* && "$statement" == *"$FAKE_BQ_FAIL_TABLE"* ]]; then\n'
        '  echo "BigQuery error in query operation: Access Denied: Table raw: fake refusal"; exit 1\n'
        "fi\n", encoding="utf-8")
    gcloud = bin_dir / "gcloud"
    gcloud.write_text(
        "#!/usr/bin/env bash\n"
        'printf \'%s\\n\' "$*" >>"$FAKE_GCLOUD_LOG"\n'
        'if [[ -n "${FAKE_SCHEDULER_FAIL:-}" ]]; then\n'
        '  echo "ERROR: (gcloud.scheduler.jobs.describe) PERMISSION_DENIED: fake" >&2; exit 1\n'
        "fi\n"
        'echo "${FAKE_SCHEDULER_STATE:-PAUSED}"\n', encoding="utf-8")
    for tool in (bq, gcloud):
        tool.chmod(tool.stat().st_mode | stat.S_IXUSR)
    return bin_dir


def _config(tmp_path: Path) -> Path:
    config = tmp_path / "old-config.yaml"
    config.write_text("project: test-pmax-project\nmarts: pmax_marts\nregion: europe-west1\nenv: verify\n",
                      encoding="utf-8")
    return config


def _environment(tmp_path: Path, env: dict[str, str] | None) -> dict[str, str]:
    bin_dir = tmp_path / "bin" if (tmp_path / "bin").exists() else _fake_cli(tmp_path)
    environment = {key: value for key, value in os.environ.items()
                   if not key.startswith(("PMAX_", "CLOUDSDK_"))}
    # The copied tree holds no project, so uv runs the helper's Python in this one.
    environment.update({"VIRTUAL_ENV": sys.prefix, "PATH": f"{bin_dir}:{os.environ['PATH']}",
                        "FAKE_BQ_LOG": str(tmp_path / "bq.log"),
                        "FAKE_GCLOUD_LOG": str(tmp_path / "gcloud.log"), **(env or {})})
    return environment


def _command(tmp_path: Path, checkout: Path, *extra: str) -> list[str]:
    days = [arg for day in DAYS for arg in ("--day", day)]
    return ["bash", str(HELPER), "--project", "test-pmax-project", "--location", "EU",
            "--checkout", str(checkout), "--config", str(_config(tmp_path)),
            "--work-dir", str(tmp_path / "work"), *days, *extra]


def _run(tmp_path: Path, checkout: Path, *extra: str, env: dict[str, str] | None = None):
    return subprocess.run(_command(tmp_path, checkout, *extra), env=_environment(tmp_path, env),
                          stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False)


def _run_on_terminal(tmp_path: Path, checkout: Path, answer: str, env: dict[str, str] | None = None):
    """--apply on a pseudo-terminal: answer the typed-yes prompt, return (status, output)."""
    master, slave = pty.openpty()
    process = subprocess.Popen(_command(tmp_path, checkout, "--apply"), env=_environment(tmp_path, env),
                               stdin=slave, stdout=slave, stderr=slave, close_fds=True)
    os.close(slave)
    captured, answered = bytearray(), False
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        ready, _, _ = select.select([master], [], [], 0.25)
        if ready:
            try:
                chunk = os.read(master, 4096)
            except OSError as error:  # Linux: EIO once the child closed the terminal
                if error.errno != errno.EIO:
                    raise
                chunk = b""
            if not chunk and process.poll() is not None:
                break
            captured.extend(chunk)
        if not answered and b"Type yes: " in captured:
            os.write(master, (answer + "\n").encode())
            answered = True
        if process.poll() is not None and not ready:
            break
    os.close(master)
    status = process.wait(timeout=10)
    return status, captured.decode(errors="replace").replace("\r\n", "\n")


def _bq_calls(tmp_path: Path) -> list[str]:
    log = tmp_path / "bq.log"
    return log.read_text(encoding="utf-8").splitlines() if log.exists() else []


def _gcloud_calls(tmp_path: Path) -> list[str]:
    log = tmp_path / "gcloud.log"
    return log.read_text(encoding="utf-8").splitlines() if log.exists() else []


def test_plan_prints_nine_labelled_capped_statements_per_day_oldest_first(tmp_path: Path):
    result = _run(tmp_path, _checkout(tmp_path))
    assert result.returncode == 0, result.stderr
    lines = [line for line in result.stdout.splitlines() if line.startswith("PLAN  bq ")]
    assert len(lines) == 9 * len(DAYS)
    days = [line.split("--parameter=as_of:DATE:")[1].split()[0] for line in lines]
    assert days == sorted(days)
    for line in lines:
        assert line.startswith("PLAN  bq --headless=true --project_id=test-pmax-project --location=EU query ")
        # The env label comes from the config the rolled-back release runs with.
        for flag in ("--use_legacy_sql=false", "--maximum_bytes_billed=10737418240", "--label=app:pmax",
                     "--label=env:verify", "--label=stage:rollback-refill"):
            assert flag in line
    assert ("PLAN  gcloud scheduler jobs describe pmax-pack-daily --project=test-pmax-project "
            "--location=europe-west1 --format=value\\(state\\) --quiet") in result.stdout
    assert _bq_calls(tmp_path) == [] and _gcloud_calls(tmp_path) == []


def test_relative_paths_resolve_from_the_callers_directory(tmp_path: Path):
    checkout = _checkout(tmp_path)
    _config(tmp_path)
    caller = tmp_path / "caller"
    caller.mkdir()
    days = [arg for day in DAYS for arg in ("--day", day)]
    result = subprocess.run(
        ["bash", str(HELPER), "--project", "test-pmax-project", "--location", "EU",
         "--checkout", os.path.relpath(checkout, caller), "--config", "../old-config.yaml",
         "--work-dir", "relative-work", *days],
        cwd=caller, env=_environment(tmp_path, None), stdin=subprocess.DEVNULL,
        capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    assert len(list((caller / "relative-work" / "rollback-refill-sql").glob("*.sql"))) == 9


def test_apply_without_a_terminal_refuses_before_any_call(tmp_path: Path):
    checkout = _checkout(tmp_path)
    for extra, env, message in (
            (("--apply",), None, "needs the operator's typed yes on a terminal"),
            # The old non-interactive route is gone: listing it changes nothing.
            (("--apply",), {"PMAX_CONFIRMED_PHASES": "rollback-refill"}, "there is no non-interactive route"),
            (("--yes",), None, "--yes is not supported")):
        result = _run(tmp_path, checkout, *extra, env=env)
        assert result.returncode != 0
        assert message in result.stderr
        assert _bq_calls(tmp_path) == [] and _gcloud_calls(tmp_path) == []


def test_a_declined_prompt_runs_nothing(tmp_path: Path):
    status, output = _run_on_terminal(tmp_path, _checkout(tmp_path), "no")
    assert status != 0 and "operator declined the refill" in output
    assert _bq_calls(tmp_path) == [] and _gcloud_calls(tmp_path) == []


@pytest.mark.parametrize("env,message", [
    ({"FAKE_SCHEDULER_STATE": "ENABLED"}, "is ENABLED, not PAUSED"),
    ({"FAKE_SCHEDULER_FAIL": "1"}, "could not read Scheduler job pmax-pack-daily"),
])
def test_apply_stops_unless_scheduler_is_proven_paused(tmp_path: Path, env, message):
    status, output = _run_on_terminal(tmp_path, _checkout(tmp_path), "yes", env)
    assert status != 0 and message in output
    assert len(_gcloud_calls(tmp_path)) == 1
    assert _bq_calls(tmp_path) == []


def test_one_failing_day_stops_the_loop_and_names_the_days_done(tmp_path: Path):
    status, output = _run_on_terminal(tmp_path, _checkout(tmp_path), "yes",
                                      {"FAKE_BQ_FAIL": "run_id:rollback-refill-2026-12-02",
                                       "FAKE_BQ_FAIL_TABLE": "stg_entities_asset_group_signal"})
    assert status == 1
    # What bq said (on its stdout) reaches the operator.
    assert "BigQuery error in query operation: Access Denied: Table raw: fake refusal" in output
    assert "STOPPED at 2026-12-02" in output
    assert "days done: 2026-12-01" in output
    assert "days not done (rerun them, oldest first): 2026-12-02 2026-12-03" in output
    calls = _bq_calls(tmp_path)
    assert len(calls) == 9 + 5
    assert not any("2026-12-03" in call for call in calls)


def test_apply_with_the_typed_yes_runs_every_day(tmp_path: Path):
    status, output = _run_on_terminal(tmp_path, _checkout(tmp_path), "yes")
    assert status == 0, output
    assert "days done: 2026-12-01 2026-12-02 2026-12-03" in output
    assert len(_bq_calls(tmp_path)) == 27
    assert all("--label=env:verify" in call for call in _bq_calls(tmp_path))


def test_a_statement_writing_another_table_is_refused(tmp_path: Path):
    result = _run(tmp_path, _checkout(tmp_path, foreign="customer"))
    assert result.returncode != 0
    assert "build_stg_entities_customer writes" in result.stderr
    assert _bq_calls(tmp_path) == []


def test_the_current_release_is_refused_as_an_old_checkout(tmp_path: Path):
    result = _run(tmp_path, PRODUCT)
    assert result.returncode != 0
    assert "could not render the nine staging statements" in result.stderr


def test_v210_renders_its_nine_staging_statements(tmp_path: Path):
    if not commit_present(PRODUCT, V210):
        pytest.skip("the v2.1.0 commit is not in this clone")
    root = tmp_path / "v2.1.0"
    with tarfile.open(fileobj=io.BytesIO(archive(PRODUCT, V210, ["src"]))) as handle:
        handle.extractall(root, filter="data")
    example = show(PRODUCT, f"{V210}:./config/example.yaml")
    config = tmp_path / "v210.yaml"
    config.write_text(example, encoding="utf-8")
    environment = {key: value for key, value in os.environ.items()
                   if not key.startswith(("PMAX_", "CLOUDSDK_"))}
    environment["VIRTUAL_ENV"] = sys.prefix
    result = subprocess.run(
        ["bash", str(HELPER), "--project", "your-project-id", "--location", "EU",
         "--checkout", str(root), "--config", str(config), "--work-dir", str(tmp_path / "work"),
         "--day", "2026-12-01"],
        env=environment, stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    rendered = sorted((tmp_path / "work" / "rollback-refill-sql").glob("*.sql"))
    assert [path.stem for path in rendered] == sorted(f"build_stg_entities_{t}" for t in TABLES)
    for path in rendered:
        table = path.stem.removeprefix("build_")
        assert _refill_result(path.read_text(encoding="utf-8"), table) == {
            (date(2026, 11, 30), "kept"), (date(2026, 12, 1), "a-late")}, table


def _refill_result(sql: str, table: str) -> set:
    """Run one rendered staging statement in DuckDB for the day 2026-12-01.

    The raw table holds two loads of one key on that day (the later load has
    the smaller run_id) and a row of another day; the staging table holds a
    stale row of that day and a row of another day. The datasets stay in the
    local table names, and a same-named table stands in for any other
    dataset, so a statement that reads or writes elsewhere changes the
    answer. Returns the staging rows as (snapshot_date, run_id).
    """
    import duckdb
    from sqlglot import exp, parse_one
    from sql.harness import DUCKDB_TYPES, create_table, run

    from pmax_pack.schema import RAW_LATEST_KEYS, RAW_TABLES

    raw = table.removeprefix("stg_")
    local = (sql.replace("`your-project-id.pmax_marts.", "`marts__")
             .replace("`your-project-id.pmax_raw.", "`raw__"))
    connection = duckdb.connect(":memory:")
    fields = RAW_TABLES[raw].fields
    keys = [name for name in RAW_LATEST_KEYS[raw] if name != "snapshot_date"]
    kinds = {field.name: field.field_type for field in fields}

    def key_values(name: str) -> object:
        return "k" if kinds[name] == "STRING" else 1

    def insert(name: str, rows: list[tuple]) -> None:
        columns = ["snapshot_date", "run_id", "loaded_at", *keys]
        connection.executemany(
            f'INSERT INTO "{name}" ({", ".join(columns)}) VALUES ({", ".join("?" for _ in columns)})',
            [(*row, *(key_values(k) for k in keys)) for row in rows])

    def duck_type(field) -> str:
        if field.field_type == "RECORD":
            kind = "STRUCT(" + ", ".join(f'"{f.name}" {duck_type(f)}' for f in field.fields) + ")"
        else:
            kind = DUCKDB_TYPES[field.field_type]
        return kind + "[]" if field.mode == "REPEATED" else kind

    for name in (f"raw__{raw}", raw):
        create_table(connection, name, [(field.name, duck_type(field)) for field in fields])
    insert(f"raw__{raw}", [(date(2026, 12, 1), "z-early", "2026-12-01 10:00:00"),
                           (date(2026, 12, 1), "a-late", "2026-12-01 11:00:00"),
                           (date(2026, 11, 30), "other-day", "2026-12-01 12:00:00")])
    insert(raw, [(date(2026, 12, 1), "decoy", "2026-12-02 00:00:00")])
    # The staging table has the columns the statement inserts, in its order.
    [write] = [tree for tree in (parse_one(part, read="bigquery") for part in local.split(";")
                                 if "INSERT INTO" in part) if isinstance(tree, exp.Insert)]
    select = write.expression.sql(dialect="bigquery")
    for name in (f"marts__{table}", table):
        run(connection, f"CREATE TABLE `{name}` AS {select} LIMIT 0", {"as_of": date(2026, 12, 1)})
    insert(f"marts__{table}", [(date(2026, 12, 1), "stale", "2026-11-01 00:00:00"),
                               (date(2026, 11, 30), "kept", "2026-11-30 00:00:00")])
    run(connection, local, {"as_of": date(2026, 12, 1)})
    return set(connection.execute(f'SELECT snapshot_date, run_id FROM "marts__{table}"').fetchall())
