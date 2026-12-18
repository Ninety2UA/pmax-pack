"""The plan harness's BigQuery fakes keep their call log whole under threads.

Phase 68's dry run (deploy/lib/manifest_dry_run.py) calls one client from up to
24 threads, and the harness's fake client reads its call log (U11_LOG) back on
every query. On Linux a read can return the first part of a line that another
thread is still writing, and the dry run then stops with "Unterminated string
starting at: line 1 column 32". These tests call each fake from 24 threads
with long statements and fail on any error. On macOS the race does not show,
so they pass there either way; the Linux runner is where they bite.
"""
from __future__ import annotations

import ast
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import sys
from typing import Any, Callable

from google.cloud import bigquery
import pytest

ROOT = Path(__file__).resolve().parents[2]
HARNESS = ROOT / "deploy" / "tests" / "test_deploy_plan.sh"
sys.path.insert(0, str(ROOT / "deploy" / "tests" / "fakes"))

import proof_bigquery  # noqa: E402

# On Linux about 1 call in 450 read a cut line from the old fakes. Many short
# rounds keep each round's log, which every call reads in full, small: 4000
# calls cost a few seconds and miss the race about once in a few thousand runs.
THREADS = 24
CALLS = 50
BATCHES = 80
# A statement this long spans several pages of the log file.
STATEMENT = "SELECT 1 /* " + "x" * 20000 + " */"


def migration_dry_prelude() -> str:
    """The code the harness's uv shim puts before a step that carries MIGRATION_DRY_CLIENT."""
    text = HARNESS.read_text()
    start = text.index("if '# MIGRATION_DRY_CLIENT' in code:")
    body = text[text.index('prelude = """', start) + len("prelude = "):]
    return ast.literal_eval(body[: body.index('"""', 3) + 3])


def hammer(log: Path, call: Callable[[], Any]) -> list[str]:
    """Each error of BATCHES rounds of CALLS calls on THREADS threads, a fresh log for each round."""
    errors: list[str] = []

    def one(_: int) -> None:
        try:
            call()
        except Exception as error:  # noqa: BLE001 - every error is the finding
            errors.append(repr(error)[:200])

    for _ in range(BATCHES):
        log.write_text("")
        with ThreadPoolExecutor(THREADS) as pool:
            list(pool.map(one, range(CALLS)))
    return errors


def test_migration_dry_client_reads_only_whole_log_lines_under_threads(tmp_path: Path,
                                                                        monkeypatch: pytest.MonkeyPatch) -> None:
    log = tmp_path / "u11.log"
    monkeypatch.setenv("U11_LOG", str(log))
    monkeypatch.setenv("U11_SOURCE_ROOT", str(ROOT))
    # The prelude replaces bigquery.Client; the monkeypatch puts it back.
    monkeypatch.setattr(bigquery, "Client", bigquery.Client)
    namespace: dict[str, Any] = {}
    exec(compile(migration_dry_prelude(), "<migration-dry>", "exec"), namespace)
    client = namespace["FakeDryClient"]("test-pmax-project", "EU")
    config = bigquery.QueryJobConfig(dry_run=True, maximum_bytes_billed=10485760, labels={})

    errors = hammer(log, lambda: client.query(STATEMENT, job_config=config))

    assert errors == [], f"{len(errors)} of {BATCHES * CALLS} dry runs failed, first: {errors[0]}"


def test_proof_client_reads_only_whole_log_lines_under_threads(tmp_path: Path,
                                                               monkeypatch: pytest.MonkeyPatch) -> None:
    log = tmp_path / "u11.log"
    monkeypatch.setenv("U11_LOG", str(log))
    monkeypatch.delenv("PROOF_FAULT", raising=False)

    def call() -> None:
        proof_bigquery._log({"command": "proof_sql", "args": [STATEMENT]})
        proof_bigquery.live_columns()

    errors = hammer(log, call)

    assert errors == [], f"{len(errors)} of {BATCHES * CALLS} calls failed, first: {errors[0]}"
    assert len(log.read_text().splitlines()) == CALLS
    assert os.path.getsize(log) > CALLS * len(STATEMENT)
