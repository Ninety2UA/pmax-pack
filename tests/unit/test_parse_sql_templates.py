"""The rendered-SQL parse gate must be provable locally, not only in CI."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
from pathlib import Path

import pytest

PRODUCT_ROOT = Path(__file__).parents[2]
SCRIPT = PRODUCT_ROOT / "scripts" / "parse_sql_templates.py"


def _load_module():
    spec = importlib.util.spec_from_file_location("parse_sql_templates", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_script_renders_and_parses_every_manifest_step():
    result = subprocess.run(
        [sys.executable, str(SCRIPT)],
        capture_output=True,
        text=True,
        check=False,
        cwd=PRODUCT_ROOT,
    )
    assert result.returncode == 0, result.stderr
    assert "rendered and parsed 119 manifest steps" in result.stdout


def test_failure_path_reports_step_and_survives_empty_messages(monkeypatch):
    module = _load_module()

    def broken_parse(sql, dialect=None):
        raise ValueError("")

    monkeypatch.setattr(module.sqlglot, "parse", broken_parse)
    exit_code = module.main()
    assert exit_code == 1


@pytest.mark.parametrize(("sql", "refused"), [
    # BigQuery refused this one on 2026-12-16: no plain equality at all.
    ("SELECT 1 FROM a AS l FULL OUTER JOIN b AS r ON l.k IS NOT DISTINCT FROM r.k", True),
    ("SELECT 1 FROM a AS l FULL OUTER JOIN b AS r ON l.k IS NOT DISTINCT FROM r.k AND l.d IS NOT DISTINCT FROM r.d",
     True),
    ("SELECT 1 FROM a AS l RIGHT JOIN b AS r ON l.k < r.k", True),
    ("SELECT 1 FROM a AS l LEFT JOIN b AS r ON l.k <= r.k AND l.d > r.d", True),
    # An equality of one side with itself, or a column without its table, proves nothing.
    ("SELECT 1 FROM a AS l FULL OUTER JOIN b AS r ON l.k = l.d", True),
    ("SELECT 1 FROM a AS l FULL OUTER JOIN b AS r ON k = d", True),
    ("SELECT 1 FROM a AS l FULL OUTER JOIN b AS r ON l.k = r.k OR l.d = r.d", True),
    # One plain equality of the two sides carries the rest, as BigQuery runs it.
    ("SELECT 1 FROM a AS l FULL OUTER JOIN b AS r ON l.k = r.k", False),
    ("SELECT 1 FROM a AS l FULL OUTER JOIN b AS r ON l.k = r.k AND l.d IS NOT DISTINCT FROM r.d", False),
    ("SELECT 1 FROM a AS l LEFT JOIN b AS r ON r.k = l.k AND l.d <= r.d", False),
    ("SELECT 1 FROM a FULL OUTER JOIN b USING (k)", False),
    ("SELECT 1 FROM a AS l JOIN b AS r ON l.k IS NOT DISTINCT FROM r.k", False),
    ("SELECT 1 FROM a AS l CROSS JOIN b AS r", False),
    ("SELECT 1 FROM a AS l FULL OUTER JOIN (SELECT k FROM b) AS r ON l._key = r._key", False),
])
def test_an_outer_join_needs_a_plain_equality_of_its_two_sides(sql, refused):
    module = _load_module()
    assert bool(module.outer_join_refusals(sql)) is refused


def test_a_step_with_such_a_join_fails_the_gate(monkeypatch, capsys):
    module = _load_module()
    real = module.render

    def render(step, config, ctx):
        sql = real(step, config, ctx)
        if step.name == "assert_breakdown_reconciliation":
            sql = "SELECT 1 FROM a AS l FULL OUTER JOIN b AS r ON l.k IS NOT DISTINCT FROM r.k"
        return sql
    monkeypatch.setattr(module, "render", render)
    assert module.main() == 1
    assert ("FAIL assert_breakdown_reconciliation: FULL OUTER JOIN r ON l.k IS NOT DISTINCT FROM r.k: "
            "BigQuery needs a plain equality of a column of each side") in capsys.readouterr().err
