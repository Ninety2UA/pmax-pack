"""The plan lint loads sqlglot only when it parses.

The rehearsal and the live ladder fake gcloud and bq with one process per
call. Each of those processes loads the lint, and most of them parse nothing.
"""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

LINT = Path(__file__).resolve().parents[2] / "scripts" / "lint_plan_commands.py"

PROBE = """
import importlib.util, sys
spec = importlib.util.spec_from_file_location("lint_plan_commands", sys.argv[1])
lint = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lint)
print("sqlglot" in sys.modules)
print(lint.check_sql("SELECT 1"), "sqlglot" in sys.modules)
"""


def test_the_lint_loads_sqlglot_only_to_parse():
    # A fresh interpreter: this process may have loaded sqlglot already.
    result = subprocess.run([sys.executable, "-c", PROBE, str(LINT)], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == ["False", "[] True"]


@pytest.mark.parametrize("call,answer", [
    ("lint.read_tables('SELECT a FROM `p.d.t`')", "{'p.d.t'}"),
    ("lint.at_most_default_rows('SELECT a FROM t')", "False"),
    ("lint.at_most_default_rows('SELECT COUNT(*) FROM t')", "True"),
    ("lint.bytes_cap_findings('SELECT a FROM `p.d.t`', 1)",
     "['Query exceeded limit for bytes billed: 1. 10485760 or higher required.']"),
    # This one takes a tree, so its caller has loaded sqlglot.
    ("lint._top_level_aggregate(__import__('sqlglot').parse_one('SELECT SUM(a) FROM t').expressions[0])", "True"),
    ("lint._top_level_aggregate(__import__('sqlglot').parse_one('SELECT a FROM t').expressions[0])", "False"),
])
def test_each_function_that_parses_loads_sqlglot_itself(call: str, answer: str):
    # One call per fresh interpreter, so no other function did the import for it.
    probe = PROBE.rsplit("print(", 1)[0] + f"print({call})\n"
    result = subprocess.run([sys.executable, "-c", probe, str(LINT)], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == ["False", answer]
