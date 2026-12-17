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

    The job registry must already be empty when a test starts: the previous
    test's teardown reset it, so anything on it now was written afterwards by
    a worker thread that test released and did not join. The registry is
    reset either way, so only the test that meets the leak fails.
    """
    from pmax_pack import cli
    from pmax_pack.termination import STATE

    with STATE._lock:
        jobs = [
            (type(entry.job).__name__, getattr(entry.job, "job_id", None), entry.timeout)
            for entry in STATE._jobs
        ]
        in_flight = [submission.timeout for submission in STATE._in_flight]
        abandoned = [submission.timeout for submission in STATE._abandoned]
    STATE.reset()
    if jobs or in_flight or abandoned:
        pytest.fail(
            "the termination registry did not start clean: "
            f"registered jobs (type, job id, timeout s) {jobs}, "
            f"submissions in flight (timeout s) {in_flight}, "
            f"abandoned submissions (timeout s) {abandoned}. A worker thread of "
            "an earlier test in this process wrote them after that test's "
            "reset: the earlier test must join the workers it releases before "
            "it returns.",
            pytrace=False,
        )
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
    """Shared fixture loader: adapt the rows as production does, then load_rows.

    A table fed by a query with an extraction contract is read through that
    contract, as the extractor reads it: values by column type, the account of
    the request where the query selects none, the unstored columns checked and
    dropped. Every other table goes through report_to_rows.
    """
    from datetime import date, datetime, timezone

    from row_helpers import report_to_rows
    from pmax_pack.extract import CONTRACTS, contract_rows
    from pmax_pack.loader import load_rows
    from pmax_pack.schema import RAW_TABLES

    spec = RAW_TABLES[name]
    raw_rows = load_gaql_fixture(name)
    stamp = loaded_at or datetime(2026, 8, 26, 12, 0, 0, tzinfo=timezone.utc)
    query = next((q for q, contract in CONTRACTS.items() if name in contract.tables), None)
    if query is None:
        adapted = report_to_rows(raw_rows, run_id, stamp, query_hash)
    else:
        contract = CONTRACTS[query]
        account = str(load_gaql_fixture("breakdown_coverage")[0]["account_id"])
        snapshot = None
        if spec.partition_field == "snapshot_date":
            snapshot = partition_date or date(2026, 8, 26)
        answer = [{**row, **dict(contract.unstored)} for row in raw_rows]
        from fakes import FakeReport

        adapted = [tables[name] for tables in contract_rows(
            FakeReport(answer), query, contract, account=account, run_id=run_id, loaded_at=stamp,
            query_hash=query_hash, snapshot_date=snapshot)]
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


@pytest.fixture
def families_a_to_d_only(monkeypatch):
    """For a test that stubs or skips the extract stage's breakdown path: the
    pack then has no breakdown table, so the load stage reads no coverage."""
    from pmax_pack import schema

    monkeypatch.setattr(schema, "BREAKDOWN_TABLES", ())
