"""The hand-run twin dry run and the phase-68 dry-run helpers."""
from __future__ import annotations

import importlib.util
import re
import sys
import threading
import time
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

PRODUCT = Path(__file__).resolve().parents[2]
MODULE = PRODUCT / "deploy" / "lib" / "manifest_dry_run.py"
EXAMPLE = PRODUCT / "config" / "example.yaml"


def _module():
    spec = importlib.util.spec_from_file_location("manifest_dry_run", MODULE)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["manifest_dry_run"] = module
    spec.loader.exec_module(module)
    return module


class _FakeClient:
    instances: list["_FakeClient"] = []
    fail_on: str | None = None

    def __init__(self, project=None, location=None):
        self.project, self.location, self.jobs = project, location, []
        _FakeClient.instances.append(self)

    def query(self, sql, job_config=None):
        self.jobs.append((sql, job_config))
        errors = [{"message": "injected"}] if self.fail_on and self.fail_on in sql else None
        return SimpleNamespace(errors=errors)


@pytest.fixture
def fake_client(monkeypatch):
    from google.cloud import bigquery

    _FakeClient.instances = []
    _FakeClient.fail_on = None
    monkeypatch.setattr(bigquery, "Client", _FakeClient)
    return _FakeClient


def test_twin_dry_run_validates_every_statement_against_the_twins_only(fake_client, capsys):
    module = _module()
    assert module.main(["--config", str(EXAMPLE), "--as-of", "2026-12-01"]) == 0
    (client,) = fake_client.instances
    assert client.location == "EU"
    sqls = [sql for sql, _ in client.jobs]
    assert len(sqls) > 50
    for sql, config in client.jobs:
        assert config.dry_run is True
        assert config.labels["stage"] == "twin-dry-run"
        assert isinstance(config.maximum_bytes_billed, int)
    joined = "\n".join(sqls)
    # Writes go to the twins; the live marts and reporting datasets never appear.
    assert "pmax_marts_verify." in joined and "pmax_reporting_verify." in joined
    assert not re.search(r"\bpmax_marts\.", joined)
    assert not re.search(r"\bpmax_reporting\.", joined)
    assert "statements validated against pmax_marts_verify and pmax_reporting_verify" in capsys.readouterr().out


def test_twin_dry_run_stops_at_the_first_statement_that_does_not_validate(fake_client):
    module = _module()
    fake_client.fail_on = "pmax_marts_verify"
    with pytest.raises(SystemExit, match="dry run failed for "):
        module.main(["--config", str(EXAMPLE), "--as-of", "2026-12-01"])
    (client,) = fake_client.instances
    assert len(client.jobs) == 1


def test_plan_lists_statements_without_a_client(fake_client, capsys):
    module = _module()
    assert module.main(["--config", str(EXAMPLE), "--as-of", "2026-12-01", "--plan"]) == 0
    assert fake_client.instances == []
    out = capsys.readouterr().out
    assert "PLAN  VALIDATE  " in out and "location EU" in out


def test_statement_splitter_keeps_literals_and_drops_comments():
    module = _module()
    sql = "SELECT ';' AS a; -- c;\n/* x; */ SELECT `t;1`.b FROM x;\nSELECT \"\"\"a;b\"\"\""
    assert module.statements(sql) == ["SELECT ';' AS a", "SELECT `t;1`.b FROM x",
                                      'SELECT """a;b"""']
    with pytest.raises(ValueError):
        module.statements("SELECT 'open")


class _ScriptedClient:
    """A client whose dry runs wait, fail or raise per statement, counted in flight."""

    instances: list["_ScriptedClient"] = []
    script: dict[str, tuple[str, threading.Event | None]] = {}

    def __init__(self, project=None, location=None):
        self.jobs, self.lock, self.in_flight, self.most = [], threading.Lock(), 0, 0
        _ScriptedClient.instances.append(self)

    def query(self, sql, job_config=None):
        with self.lock:
            self.jobs.append((sql, job_config.maximum_bytes_billed, dict(job_config.labels),
                              sorted((p.name, p.value) for p in job_config.query_parameters)))
            self.in_flight += 1
            self.most = max(self.most, self.in_flight)
        try:
            action, gate = self.script.get(sql, ("ok", None))
            if gate is not None:
                assert gate.wait(10), "a gate was never opened"
            else:
                time.sleep(0.005)
            if action == "raise":
                raise RuntimeError(f"client raised for {sql}")
            return SimpleNamespace(errors=[{"message": "injected"}] if action == "errors" else None)
        finally:
            with self.lock:
                self.in_flight -= 1


@pytest.fixture
def scripted_client(monkeypatch):
    from google.cloud import bigquery

    _ScriptedClient.instances = []
    _ScriptedClient.script = {}
    monkeypatch.setattr(bigquery, "Client", _ScriptedClient)
    return _ScriptedClient


def _validate(module, items, workers):
    from pmax_pack.config import load_config

    module.validate(items, config=load_config(str(EXAMPLE)), day=date(2026, 12, 1),
                    labels={"stage": "test"}, plan=False, run_id="test-run", max_workers=workers)


def _manifest_items(module):
    import pmax_pack
    from pmax_pack.config import load_config
    from pmax_pack.runner import load_manifest, render, toposort

    config = module.twin_config(load_config(str(EXAMPLE)))
    manifest = load_manifest(Path(pmax_pack.__file__).parent / "manifest.yaml")
    ctx = SimpleNamespace(as_of=date(2026, 12, 1), run_id="twin-dry-run",
                          window_start=date(2026, 12, 1) - timedelta(days=config.reporting_window_days))
    return module.manifest_items(manifest, config, ctx, render, toposort)


def test_workers_submit_the_statements_of_the_serial_sweep(scripted_client, capsys):
    module = _module()
    items = _manifest_items(module)
    _validate(module, items, 1)
    (serial,) = scripted_client.instances
    _validate(module, items, 8)
    parallel = scripted_client.instances[1]
    assert len(serial.jobs) == len(items)
    assert sorted(parallel.jobs, key=repr) == sorted(serial.jobs, key=repr)
    assert [(sql, cap) for sql, cap, _labels, _params in serial.jobs] == [(sql, cap) for _n, sql, cap in items]
    validated = [line for line in capsys.readouterr().out.splitlines() if line.startswith("VALIDATE  ")]
    expected = [f"VALIDATE  {name}" for name, _sql, _cap in items]
    assert validated == expected + expected


def _numbered(count):
    return [(f"s{i}", f"SELECT {i}", 1000 + i) for i in range(count)]


def test_workers_keep_at_most_their_number_in_flight_and_print_in_order(scripted_client, capsys):
    module = _module()
    _validate(module, _numbered(60), 4)
    (client,) = scripted_client.instances
    assert len(client.jobs) == 60
    assert 2 <= client.most <= 4
    assert capsys.readouterr().out.splitlines() == [f"VALIDATE  s{i}" for i in range(60)]


def test_the_lowest_failure_wins_when_a_later_one_returns_first(scripted_client, capsys):
    module = _module()
    early = threading.Event()
    scripted_client.script = {"SELECT 0": ("errors", early), "SELECT 1": ("errors", None)}
    threading.Timer(0.3, early.set).start()
    with pytest.raises(SystemExit, match=r"^dry run failed for s0: "):
        _validate(module, _numbered(10), 2)
    (client,) = scripted_client.instances
    # No statement was handed out after the failure of s1, and s0 was waited for.
    assert sorted(sql for sql, *_ in client.jobs) == ["SELECT 0", "SELECT 1"]
    assert client.in_flight == 0
    assert capsys.readouterr().out.splitlines() == ["VALIDATE  s0", "VALIDATE  s1"]


def test_a_client_that_raises_late_loses_to_an_earlier_failed_job(scripted_client):
    module = _module()
    early = threading.Event()
    scripted_client.script = {"SELECT 2": ("errors", early), "SELECT 3": ("raise", None)}
    threading.Timer(0.3, early.set).start()
    with pytest.raises(SystemExit, match=r"^dry run failed for s2: "):
        _validate(module, _numbered(10), 2)
    (client,) = scripted_client.instances
    assert sorted(sql for sql, *_ in client.jobs) == [f"SELECT {i}" for i in range(4)]
    assert client.in_flight == 0


def test_a_raise_alone_ends_the_sweep_naming_its_statement(scripted_client):
    module = _module()
    scripted_client.script = {"SELECT 5": ("raise", None)}
    with pytest.raises(SystemExit, match=r"^dry run failed for s5: client raised for SELECT 5$"):
        _validate(module, _numbered(30), 4)


def test_a_statement_handed_out_while_a_worker_fails_is_not_started(scripted_client, monkeypatch):
    module = _module()
    gate = threading.Event()
    scripted_client.script = {"SELECT 1": ("errors", gate)}

    class SlowHandOut(module.ThreadPoolExecutor):
        def submit(self, fn, *args, **kwargs):
            if args[0] == "s2":
                # s1 fails after the loop saw no failure and before s2 reaches a worker.
                gate.set()
                time.sleep(0.3)
            return super().submit(fn, *args, **kwargs)

    monkeypatch.setattr(module, "ThreadPoolExecutor", SlowHandOut)
    with pytest.raises(SystemExit, match=r"^dry run failed for s1: "):
        _validate(module, _numbered(10), 4)
    (client,) = scripted_client.instances
    assert sorted(sql for sql, *_ in client.jobs) == ["SELECT 0", "SELECT 1"]


def test_a_statement_prepared_while_a_worker_fails_is_not_sent(scripted_client, monkeypatch):
    from google.cloud import bigquery

    module = _module()
    s1_may_fail = threading.Event()
    scripted_client.script = {"SELECT 1": ("errors", s1_may_fail)}
    real_config = bigquery.QueryJobConfig

    def slow_config(*args, **kwargs):
        # s2 is being prepared when s1 fails, and its preparation ends after.
        if kwargs.get("maximum_bytes_billed") == 1002:
            s1_may_fail.set()
            time.sleep(0.5)
        return real_config(*args, **kwargs)

    monkeypatch.setattr(bigquery, "QueryJobConfig", slow_config)
    with pytest.raises(SystemExit, match=r"^dry run failed for s1: "):
        _validate(module, _numbered(10), 4)
    (client,) = scripted_client.instances
    sent = sorted(sql for sql, *_ in client.jobs)
    assert "SELECT 1" in sent and "SELECT 2" not in sent, sent
    assert client.in_flight == 0


def test_one_worker_stops_at_the_first_failure_without_a_pool(scripted_client, monkeypatch):
    module = _module()
    monkeypatch.setattr(module, "ThreadPoolExecutor", None)
    scripted_client.script = {"SELECT 3": ("errors", None)}
    with pytest.raises(SystemExit, match=r"^dry run failed for s3: "):
        _validate(module, _numbered(10), 1)
    (client,) = scripted_client.instances
    assert [sql for sql, *_ in client.jobs] == [f"SELECT {i}" for i in range(4)]


@pytest.mark.parametrize("workers", [0, 33])
def test_a_worker_count_out_of_range_is_refused_before_a_client(scripted_client, workers):
    module = _module()
    with pytest.raises(SystemExit, match="max_workers must be from 1 to 32"):
        _validate(module, _numbered(3), workers)
    assert scripted_client.instances == []
