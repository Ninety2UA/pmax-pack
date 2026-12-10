# Shared fixtures for pmax-pack unit tests.
from __future__ import annotations

from typing import Any

import pytest

from fakes import FakeBQClient, FakeStorageClient


@pytest.fixture(autouse=True)
def _reset_termination_state(monkeypatch):
    """SIGTERM state is process-wide; no test may leak it into the next.

    ``cli._exit_now`` is ``os._exit`` in production; here it only records the
    code, so a terminated ``cli.main`` returns to the test instead of ending
    the test process.
    """
    from pmax_pack import cli
    from pmax_pack.termination import STATE

    STATE.reset()
    exits: list[int] = []
    monkeypatch.setattr(cli, "_exit_now", exits.append)
    yield exits
    STATE.reset()


def pytest_configure(config: pytest.Config) -> None:
    """Register the trusted BigQuery scratch marker without editing project config."""
    config.addinivalue_line(
        "markers",
        "bq_scratch: requires PMAX_CI_SCRATCH_PROJECT and trusted CI credentials",
    )


def load_gaql_fixture(name: str) -> list[dict[str, Any]]:
    """Load one anonymized GAQL family fixture (list of row dicts)."""
    import json
    from pathlib import Path

    path = Path(__file__).resolve().parent / "fixtures" / "gaql" / f"{name}.json"
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, list):
        raise ValueError(f"{name}: expected a JSON list")
    return payload


def load_gaql_fixture_through_adapter_and_loader(
    client: Any,
    name: str,
    *,
    run_id: str = "run-1",
    loaded_at: Any = None,
    query_hash: str = "qhash",
    partition_date: Any = None,
) -> list[dict[str, Any]]:
    """Shared fixture loader: report_to_rows then load_rows (Approach 4)."""
    from datetime import date, datetime, timezone

    from row_helpers import report_to_rows
    from pmax_pack.loader import load_rows
    from pmax_pack.schema import RAW_TABLES

    spec = RAW_TABLES[name]
    raw_rows = load_gaql_fixture(name)
    stamp = loaded_at or datetime(2026, 8, 26, 12, 0, 0, tzinfo=timezone.utc)
    adapted = report_to_rows(raw_rows, run_id, stamp, query_hash)
    day = partition_date
    if day is None:
        key = spec.partition_field
        raw = adapted[0].get(key) if adapted else None
        day = date.fromisoformat(str(raw)[:10]) if raw else date(2026, 8, 26)
    load_rows(
        client,
        f"example-project.pmax_raw.{name}",
        adapted,
        spec.fields,
        day,
        "WRITE_TRUNCATE",
        partition_field=spec.partition_field,
    )
    return adapted


@pytest.fixture
def bq_client() -> FakeBQClient:
    return FakeBQClient()


@pytest.fixture
def storage_store() -> dict[str, dict[str, Any]]:
    return {}


@pytest.fixture
def storage_client(storage_store: dict[str, dict[str, Any]]) -> FakeStorageClient:
    return FakeStorageClient(storage_store)
