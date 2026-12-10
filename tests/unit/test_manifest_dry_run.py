"""The hand-run twin dry run and the phase-68 dry-run helpers."""
from __future__ import annotations

import importlib.util
import re
import sys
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
