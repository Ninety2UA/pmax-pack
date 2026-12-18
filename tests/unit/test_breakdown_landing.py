"""The breakdown reports' shared path: contract, landing by parts, one swap.

Two invented breakdown tables stand in for the report tables, so these tests
hold before any report exists. The client keeps its tables in DuckDB and runs
the swap script there, its ASSERT statements included.
"""
from __future__ import annotations

import hashlib
import io
import json
import logging
import re
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest
from fakes import FakeReport, TableKeepingBQ
from google.cloud.bigquery import SchemaField

from pmax_pack import extract, loader, schema
from pmax_pack.extract import ExtractionContract, ExtractionContractError, contract_rows
from pmax_pack.ledger import LeaseLost

PROJECT, RAW = "fixture-project", "pmax_raw"
RUN, LOADED = "run-1", datetime(2026, 8, 26, 3, 0, tzinfo=timezone.utc)
START, END = date(2026, 8, 1), date(2026, 8, 20)
ACCOUNTS = ["111", "222"]


def _spec(name: str) -> schema.TableSpec:
    return schema._raw_spec(name, [
        SchemaField("account_id", "INT64", "REQUIRED"),
        SchemaField("campaign_id", "INT64", "REQUIRED"),
        SchemaField("date", "DATE", "REQUIRED"),
        SchemaField("label", "STRING"),
        SchemaField("clicks", "INT64"),
        SchemaField("active", "BOOL"),
    ], "date", ["account_id", "campaign_id"], "an invented breakdown table")


@pytest.fixture
def tables(monkeypatch):
    """Two breakdown tables with a contract each; the fetch answers from `answers`."""
    names = ("breakdown_alpha", "breakdown_beta")
    for name in names:
        monkeypatch.setitem(schema.RAW_TABLES, name, _spec(name))
        monkeypatch.setitem(extract.CONTRACTS, name, ExtractionContract(
            tables=(name,), unstored=(("channel", "PERFORMANCE_MAX"),), chunk_days=7,
        ))
    monkeypatch.setattr(schema, "BREAKDOWN_TABLES", names)
    monkeypatch.setattr(extract, "load_query", lambda name: f"SELECT 1 -- {name}")
    state = SimpleNamespace(answers={}, fetches=[], fail=None)

    def fetch(fetcher, sql, account, macros, overlay=None, **kwargs):
        name = sql.split("-- ")[1]
        start, end = (date.fromisoformat(macros[k]) for k in ("start_date", "end_date"))
        state.fetches.append((name, account, start, end, overlay))
        if state.fail is not None:
            state.fail(name, account, start)
        rows = [dict(row) for row in state.answers.get((name, account), [])
                if start <= date.fromisoformat(row["date"]) <= end]
        return FakeReport(rows)

    monkeypatch.setattr(extract, "fetch_family", fetch)
    state.names = names
    return state


def _row(account: str, day: date, campaign: int = 7, **extra) -> dict:
    return {"account_id": int(account), "campaign_id": campaign, "date": day.isoformat(),
            "label": "x", "clicks": 1, "active": True, "channel": "PERFORMANCE_MAX", **extra}


def _every_day(account: str, start: date = START, end: date = END, per_day: int = 1) -> list:
    return [_row(account, start + timedelta(days=offset), campaign=n)
            for offset in range((end - start).days + 1) for n in range(per_day)]


def _land(client, **kwargs):
    arguments = dict(fetcher=object(), client=client, accounts=ACCOUNTS, window_start=START,
                     window_end=END, run_id=RUN, loaded_at=LOADED, project=PROJECT,
                     dataset=RAW, now_fn=lambda: LOADED)
    return extract.land_breakdowns(**(arguments | kwargs))


def _swap(client, landed, **kwargs):
    arguments = dict(project=PROJECT, dataset=RAW, run_id=RUN, as_of=END + timedelta(days=1),
                     storage="incremental", now_fn=lambda: LOADED)
    return loader.swap_family_e(client, landed, **(arguments | kwargs))


def _raw(client, name):
    return client.rows(f"{PROJECT}.{RAW}.{name}")


def _seed_raw(client, tables):
    """Raw tables and coverage holding an earlier run's rows."""
    earlier = _land(client, run_id="run-0", tables=tables.names)
    _swap(client, earlier, run_id="run-0")
    return {name: _raw(client, name) for name in (*tables.names, "breakdown_coverage")}


def _part_loads(client, name):
    return [load for load in client.loads if f"_{name}_" in load["destination"]
            and "breakdown_coverage" not in load["destination"]]


def test_a_window_of_twenty_days_in_chunks_of_seven_lands_three_parts_and_swaps_once(tables):
    client = TableKeepingBQ()
    for name in tables.names:
        for account in ACCOUNTS:
            tables.answers[(name, account)] = _every_day(account)
    landed = _land(client)
    for name in tables.names:
        fetched = sorted((a, s, e) for n, a, s, e, _ in tables.fetches if n == name)
        for account in ACCOUNTS:
            ranges = [(s, e) for a, s, e in fetched if a == account]
            assert ranges == [(date(2026, 8, 1), date(2026, 8, 7)),
                              (date(2026, 8, 8), date(2026, 8, 14)),
                              (date(2026, 8, 15), date(2026, 8, 20))]
        assert len(_part_loads(client, name)) == 3
        assert landed.stats[name] == {"chunks_planned": 3, "chunks_fetched": 3,
                                      "parts_loaded": 3, "rows": 40}
    assert _swap(client, landed) == 1
    swaps = [q for q in client.queries if "BEGIN TRANSACTION" in q["sql"]]
    assert len(swaps) == 1
    for name in tables.names:
        assert len(_raw(client, name)) == 40
    assert len(_raw(client, "breakdown_coverage")) == 2 * 2 * 20


def test_rows_past_the_part_limit_inside_one_chunk_load_as_two_parts(tables):
    client = TableKeepingBQ()
    one_chunk = dict(window_start=START, window_end=START + timedelta(days=6))
    for account in ACCOUNTS:
        tables.answers[("breakdown_alpha", account)] = _every_day(
            account, START, START + timedelta(days=6), per_day=3)
    first_account_bytes = sum(
        len(json.dumps(row, separators=(",", ":"))) + 1
        for row in contract_rows(
            FakeReport(tables.answers[("breakdown_alpha", "111")]), "breakdown_alpha",
            extract.CONTRACTS["breakdown_alpha"], account="111", run_id=RUN,
            loaded_at=LOADED, query_hash=hashlib.sha256(
                b"SELECT 1 -- breakdown_alpha").hexdigest(),
        ) for row in row.values()
    )
    landed = _land(client, tables=("breakdown_alpha",), part_limit_bytes=first_account_bytes,
                   **one_chunk)
    parts = _part_loads(client, "breakdown_alpha")
    assert len(parts) == 2
    assert {row["account_id"] for row in parts[0]["rows"]} == {111}
    landing = client.rows(landed.landing["breakdown_alpha"])
    assert len(landing) == 2 * 7 * 3
    assert len({(r["account_id"], r["campaign_id"], r["date"]) for r in landing}) == 42


def test_a_failure_in_the_second_chunk_changes_no_raw_table_and_the_sweep_takes_the_landing(
    tables,
):
    client = TableKeepingBQ()
    for name in tables.names:
        for account in ACCOUNTS:
            tables.answers[(name, account)] = _every_day(account)
    before = _seed_raw(client, tables)

    def fail(name, account, start):
        if start == date(2026, 8, 8):
            raise RuntimeError("the second chunk failed")

    tables.fail = fail
    with pytest.raises(RuntimeError, match="second chunk"):
        _land(client)
    for name in (*tables.names, "breakdown_coverage"):
        assert _raw(client, name) == before[name]
    left = [ref for ref in client.tables if loader.LANDING_PREFIX in ref]
    assert left
    for ref in left:
        client.tables[ref].expires = LOADED + timedelta(hours=24)
    dropped = loader.sweep_landing_tables(client, project=PROJECT, dataset=RAW, run_id="run-2")
    assert dropped == len(left)


def test_a_part_whose_load_job_reports_another_count_stops_the_run(tables):
    client = TableKeepingBQ()
    tables.answers[("breakdown_alpha", "111")] = _every_day("111")
    client.report_rows = 0
    with pytest.raises(loader.PartCountMismatch, match="reported 0 rows"):
        _land(client, tables=("breakdown_alpha",), accounts=["111"])


def test_a_landing_table_that_holds_a_part_twice_fails_the_count_check_and_swaps_nothing(
    tables,
):
    client = TableKeepingBQ()
    for name in tables.names:
        for account in ACCOUNTS:
            tables.answers[(name, account)] = _every_day(account)
    before = _seed_raw(client, tables)
    landed = _land(client)
    landing = landed.landing["breakdown_beta"]
    first_part = [load for load in _part_loads(client, "breakdown_beta")
                  if load["destination"] == landing][0]["rows"]
    client.load_table_from_file(
        io.BytesIO("".join(json.dumps(r) + "\n" for r in first_part).encode()),
        landing,
    )
    with pytest.raises(RuntimeError, match="exactly the counted rows"):
        _swap(client, landed)
    for name in (*tables.names, "breakdown_coverage"):
        assert _raw(client, name) == before[name]


@pytest.mark.parametrize("where, change, message", [
    ("breakdown_beta", "SET run_id = 'run-9'", "rows of another run"),
    ("coverage", "SET run_id = 'run-9'", "rows of another run"),
    ("coverage", "SET row_count = -1 WHERE date = DATE '2026-08-05'", "negative or missing"),
], ids=["a landing row of another run", "a coverage row of another run",
        "a negative coverage count"])
def test_a_landing_the_swap_cannot_trust_keeps_the_previous_raw_generation(
        tables, where, change, message):
    """The counts can match while a landing row comes from another run, and a
    negative coverage count escapes the count check, which reads positive
    counts only: the swap refuses both before it deletes a raw row."""
    client = TableKeepingBQ()
    for name in tables.names:
        for account in ACCOUNTS:
            tables.answers[(name, account)] = _every_day(account)
    before = _seed_raw(client, tables)
    landed = _land(client)
    target = landed.coverage_landing if where == "coverage" else landed.landing[where]
    client.connection.execute(f'UPDATE "{target.rsplit(".", 1)[1]}" {change}')
    with pytest.raises(RuntimeError, match=message):
        _swap(client, landed)
    for name in (*tables.names, "breakdown_coverage"):
        assert _raw(client, name) == before[name]


def test_a_negative_count_on_a_day_without_rows_keeps_the_previous_raw_generation(tables):
    """A day Google returned no rows for lands no row, so the count check,
    which joins positive counts only, has nothing to compare: only the
    negative-count check stops a coverage of -1 for that day."""
    client = TableKeepingBQ()
    empty = date(2026, 8, 5)
    for name in tables.names:
        for account in ACCOUNTS:
            tables.answers[(name, account)] = [
                row for row in _every_day(account)
                if not (name == "breakdown_beta" and account == "222"
                        and row["date"] == empty.isoformat())
            ]
    before = _seed_raw(client, tables)
    landed = _land(client)
    coverage = landed.coverage_landing.rsplit(".", 1)[1]
    where = ("table_name = 'breakdown_beta' AND account_id = 222 "
             f"AND date = DATE '{empty.isoformat()}'")
    assert client.connection.execute(
        f'SELECT row_count FROM "{coverage}" WHERE {where}').fetchall() == [(0,)]
    client.connection.execute(f'UPDATE "{coverage}" SET row_count = -1 WHERE {where}')
    with pytest.raises(RuntimeError, match="negative or missing"):
        _swap(client, landed)
    for name in (*tables.names, "breakdown_coverage"):
        assert _raw(client, name) == before[name]


def test_a_coverage_landing_without_one_day_of_one_account_swaps_nothing(tables):
    client = TableKeepingBQ()
    tables.answers[("breakdown_alpha", "111")] = _every_day("111")
    landed = _land(client, tables=("breakdown_alpha",))
    client.connection.execute(
        f'DELETE FROM "{landed.coverage_landing.rsplit(".", 1)[1]}" '
        "WHERE account_id = 222 AND date = DATE '2026-08-05'"
    )
    with pytest.raises(RuntimeError, match="one row per table, account and day"):
        _swap(client, landed)
    assert _raw(client, "breakdown_alpha") == []


def test_a_swap_whose_third_insert_fails_leaves_every_raw_table_unchanged(tables):
    client = TableKeepingBQ()
    for name in tables.names:
        for account in ACCOUNTS:
            tables.answers[(name, account)] = _every_day(account)
    before = _seed_raw(client, tables)
    landed = _land(client, run_id="run-1")
    script = loader.family_e_swap_sql(
        project=PROJECT, dataset=RAW, tables=landed.tables, landing=landed.landing,
        coverage_landing=landed.coverage_landing, accounts=landed.accounts, window_mode=False,
    )
    statements = [s.strip() for s in re.split(r";\s*\n", script) if s.strip()]
    inserts = [n for n, s in enumerate(statements, start=1) if s.startswith("INSERT")]
    assert len(inserts) == 3
    client.fail_statement = inserts[2]
    with pytest.raises(Exception, match="injected failure"):
        _swap(client, landed)
    for name in (*tables.names, "breakdown_coverage"):
        assert _raw(client, name) == before[name]


def test_a_failed_drop_after_the_commit_leaves_the_run_successful(tables, caplog):
    client = TableKeepingBQ()
    tables.answers[("breakdown_alpha", "111")] = _every_day("111")
    landed = _land(client, tables=("breakdown_alpha",), accounts=["111"])
    client.delete_error = RuntimeError("drop refused")
    with caplog.at_level(logging.WARNING, logger=loader.log.name):
        assert _swap(client, landed) == 1
    assert len(_raw(client, "breakdown_alpha")) == 20
    assert "the sweep takes it" in caplog.text
    assert landed.landing["breakdown_alpha"] in client.tables


def test_a_chunk_without_rows_starts_no_load_job_and_its_days_count_zero(tables):
    client = TableKeepingBQ()
    tables.answers[("breakdown_alpha", "111")] = _every_day("111", START, date(2026, 8, 7))
    landed = _land(client, tables=("breakdown_alpha",), accounts=["111"])
    assert len(_part_loads(client, "breakdown_alpha")) == 1
    assert landed.stats["breakdown_alpha"]["parts_loaded"] == 1
    _swap(client, landed)
    coverage = {row["date"]: row["row_count"] for row in _raw(client, "breakdown_coverage")}
    assert len(coverage) == 20
    assert all(coverage[START + timedelta(days=n)] == (1 if n < 7 else 0) for n in range(20))


def test_a_lease_taken_over_between_two_parts_stops_the_next_part(tables):
    client = TableKeepingBQ()
    tables.answers[("breakdown_alpha", "111")] = _every_day("111")
    checks = []

    def renew():
        checks.append(1)
        if len(checks) == 2:
            raise LeaseLost("lease taken over")

    with pytest.raises(LeaseLost):
        _land(client, tables=("breakdown_alpha",), accounts=["111"], before_load=renew)
    assert len(_part_loads(client, "breakdown_alpha")) == 1


@pytest.mark.parametrize("first", ["error", "lease"])
def test_a_lease_lost_in_one_worker_wins_over_an_error_in_another(tables, first):
    """Two workers fail: one fetch with an ordinary error, the other part's
    lease check with a lost lease. Whichever comes first, the landing leaves
    as the lost lease, so the run never reports or publishes as a failure
    it no longer owns."""
    import threading
    import time

    from pmax_pack.pipeline import _run_failure_hook

    client = TableKeepingBQ()
    tables.answers[("breakdown_beta", "111")] = _every_day("111")
    beta_fetched, error_raised, lease_lost = (threading.Event() for _ in range(3))

    def fail(name, account, start):
        if name == "breakdown_beta":
            beta_fetched.set()
            return
        assert beta_fetched.wait(5)
        if first == "lease":
            assert lease_lost.wait(5)
            time.sleep(0.1)
        error_raised.set()
        raise RuntimeError("fetch failed")

    def renew():
        if first == "error":
            assert error_raised.wait(5)
            time.sleep(0.1)
        lease_lost.set()
        raise LeaseLost("lease taken over")

    tables.fail = fail
    with pytest.raises(LeaseLost) as raised:
        _land(client, tables=tables.names, accounts=["111"], before_load=renew, workers=2)
    assert error_raised.is_set() and lease_lost.is_set()
    hooked = []
    _run_failure_hook(hooked.append, raised.value)
    assert hooked == []


def test_a_lease_taken_over_before_the_swap_stops_the_swap(tables):
    client = TableKeepingBQ()
    tables.answers[("breakdown_alpha", "111")] = _every_day("111")
    landed = _land(client, tables=("breakdown_alpha",), accounts=["111"])

    def lost():
        raise LeaseLost("lease taken over")

    with pytest.raises(LeaseLost):
        _swap(client, landed, before_swap=lost)
    assert not [q for q in client.queries if "BEGIN TRANSACTION" in q["sql"]]


def test_in_window_mode_a_swap_after_as_of_in_utc_is_refused(tables):
    client = TableKeepingBQ()
    tables.answers[("breakdown_alpha", "111")] = _every_day("111")
    landed = _land(client, tables=("breakdown_alpha",), accounts=["111"])
    as_of = END
    late = datetime.combine(as_of + timedelta(days=1), datetime.min.time(), timezone.utc)
    with pytest.raises(RuntimeError, match="UTC-date rule"):
        _swap(client, landed, storage="window", as_of=as_of, now_fn=lambda: late)
    assert not client.queries
    client.server_date = as_of + timedelta(days=1)
    with pytest.raises(RuntimeError, match="UTC-date rule"):
        _swap(client, landed, storage="window", as_of=as_of)
    assert _raw(client, "breakdown_alpha") == []


def test_no_load_passes_a_job_id_and_the_swap_job_id_starts_with_the_run(tables):
    client = TableKeepingBQ()
    tables.answers[("breakdown_alpha", "111")] = _every_day("111")
    landed = _land(client, tables=("breakdown_alpha",), accounts=["111"])
    _swap(client, landed)
    assert client.loads and all("job_id" not in load["kwargs"] for load in client.loads)
    (swap,) = [q for q in client.queries if "BEGIN TRANSACTION" in q["sql"]]
    assert swap["job_id_prefix"].startswith("pmax_run-1_swap_family_e_")


@pytest.mark.parametrize(("row", "message"), [
    (_row("111", date(2026, 8, 9)), "outside its chunk"),
    ({**_row("111", START), "date": None}, "without date"),
    (_row("111", START, channel="SEARCH"), "channel is 'SEARCH'"),
    (_row("111", START, surprise=1), "undeclared column"),
])
def test_a_row_that_breaks_the_contract_fails_before_its_part_is_loaded(tables, row, message):
    client = TableKeepingBQ()
    original = extract.fetch_family

    def answer(fetcher, sql, account, macros, overlay=None, **kwargs):
        original(fetcher, sql, account, macros, overlay=overlay)
        return FakeReport([row])

    extract.fetch_family = answer
    try:
        with pytest.raises(ExtractionContractError, match=message):
            _land(client, tables=("breakdown_alpha",), accounts=["111"])
    finally:
        extract.fetch_family = original
    assert not _part_loads(client, "breakdown_alpha")


def test_a_split_query_projects_each_column_to_its_own_table(tables, monkeypatch):
    monkeypatch.setitem(schema.RAW_TABLES, "breakdown_side", schema._raw_spec(
        "breakdown_side", [SchemaField("account_id", "INT64", "REQUIRED"),
                           SchemaField("date", "DATE", "REQUIRED"),
                           SchemaField("side_text", "STRING")],
        "date", ["account_id"], "the other half of a split query"))
    contract = ExtractionContract(tables=("breakdown_alpha", "breakdown_side"))
    common = dict(account="111", run_id=RUN, loaded_at=LOADED, query_hash="h")
    (row,) = contract_rows(FakeReport([{**_row("111", START), "side_text": "s"}]), "split",
                           ExtractionContract(tables=contract.tables,
                                              unstored=(("channel", "PERFORMANCE_MAX"),)),
                           **common)
    assert row["breakdown_side"]["side_text"] == "s"
    assert "side_text" not in row["breakdown_alpha"]
    assert "label" not in row["breakdown_side"]
    with pytest.raises(ExtractionContractError, match="undeclared column"):
        list(contract_rows(FakeReport([{**_row("111", START), "neither": 1}]), "split",
                           contract, **common))


def test_unset_stays_null_and_an_explicit_zero_or_false_stays(tables):
    contract = ExtractionContract(tables=("breakdown_alpha",), null_when_empty=frozenset({"label"}))
    rows = [
        {"account_id": 111, "campaign_id": 1, "date": "2026-08-01", "label": None,
         "clicks": None, "active": None},
        {"account_id": 111, "campaign_id": 2, "date": "2026-08-01", "label": "",
         "clicks": 0, "active": False},
    ]
    stored = [r["breakdown_alpha"] for r in contract_rows(
        FakeReport(rows), "q", contract, account="111", run_id=RUN, loaded_at=LOADED,
        query_hash="h")]
    assert (stored[0]["label"], stored[0]["clicks"], stored[0]["active"]) == (None, None, None)
    assert (stored[1]["label"], stored[1]["clicks"], stored[1]["active"]) == (None, 0, False)


def test_a_text_id_is_stored_unchanged(tables):
    contract = ExtractionContract(tables=("breakdown_alpha",))
    rows = [{"account_id": 111, "campaign_id": 1, "date": "2026-08-01", "label": text,
             "clicks": None, "active": None} for text in ("SKU-42A", "00123")]
    stored = [r["breakdown_alpha"]["label"] for r in contract_rows(
        FakeReport(rows), "q", contract, account="111", run_id=RUN, loaded_at=LOADED,
        query_hash="h")]
    assert stored == ["SKU-42A", "00123"]


def test_a_query_that_takes_the_account_from_the_request_gives_each_account_its_id(tables):
    contract = ExtractionContract(tables=("breakdown_alpha",), account_from_request=True)
    answer = [{"campaign_id": 1, "date": "2026-08-01", "label": None, "clicks": None, "active": None}]
    ids = [next(contract_rows(FakeReport(answer), "q", contract, account=account, run_id=RUN,
                              loaded_at=LOADED, query_hash="h"))["breakdown_alpha"]["account_id"]
           for account in ACCOUNTS]
    assert ids == [111, 222]


def test_the_fetch_of_a_contracted_query_goes_through_the_overlay(tables):
    client = TableKeepingBQ()
    _land(client, tables=("breakdown_alpha",), accounts=["111"])
    assert tables.fetches and all(
        overlay is not None and overlay.presence is None for *_, overlay in tables.fetches)


def test_a_run_whose_only_load_work_is_family_e_still_swaps(tables):
    from pmax_pack.pipeline import bind_load_stage

    client = TableKeepingBQ()
    tables.answers[("breakdown_alpha", "111")] = _every_day("111")
    landed = _land(client, tables=("breakdown_alpha",), accounts=["111"])
    stage = bind_load_stage(bq_client=client, staging={}, project=PROJECT, dataset=RAW,
                            now_fn=lambda: LOADED, storage="incremental", breakdowns={"landed": landed})
    ctx = SimpleNamespace(run_id=RUN, as_of=END + timedelta(days=1), mode="rebuild",
                          window_start=START, window_end=END, accounts_resolved=["111"])
    detail = stage.fn(ctx)
    assert detail["load_path_jobs"] == 1
    assert len(_raw(client, "breakdown_alpha")) == 20
    assert detail["memory"]["source"] and detail["memory"]["peak_bytes"] > 0


def test_a_run_whose_family_e_was_skipped_fails_at_the_coverage_read_and_a_rebuild_passes(
    tables, monkeypatch,
):
    from pmax_pack.pipeline import bind_load_stage

    monkeypatch.setattr(schema, "BREAKDOWN_TABLES", ("breakdown_alpha",))
    client = TableKeepingBQ()
    tables.answers[("breakdown_alpha", "111")] = _every_day("111")
    earlier = _land(client, run_id="run-0", tables=("breakdown_alpha",), accounts=["111"])
    _swap(client, earlier, run_id="run-0")
    ctx = SimpleNamespace(run_id=RUN, as_of=END + timedelta(days=1), mode="run",
                          window_start=START, window_end=END, accounts_resolved=["111"])
    stage = bind_load_stage(bq_client=client, staging={}, project=PROJECT, dataset=RAW,
                            now_fn=lambda: LOADED, storage="incremental", breakdowns={})
    with pytest.raises(loader.NightCoverageIncomplete, match="not this run's single row"):
        stage.fn(ctx)
    ctx.mode = "rebuild"
    assert "coverage_rows" not in stage.fn(ctx)
    ctx.mode, ctx.run_id = "run", "run-0"
    assert stage.fn(ctx)["coverage_rows"] == 20


def test_family_e_is_landed_and_its_spools_closed_before_families_a_to_d_open_one(
    tables, monkeypatch,
):
    from pmax_pack.pipeline import bind_extract_stage

    opened: list = []
    real = extract.RowSpool

    class Watched(real):
        def __init__(self):
            super().__init__()
            opened.append(self)

    monkeypatch.setattr(extract, "RowSpool", Watched)
    tables.answers[("breakdown_alpha", "111")] = _every_day("111")
    seen = {}

    def families_a_to_d(**kwargs):
        seen["open_breakdown_spools"] = [s for s in opened if not s.file.closed]
        seen["families"] = kwargs["families"]

    monkeypatch.setattr(extract, "extract_accounts", families_a_to_d)
    breakdowns: dict = {}
    stage = bind_extract_stage(fetcher=object(), staging={}, loaded_at_fn=lambda: LOADED,
                               bq_client=TableKeepingBQ(), project=PROJECT, dataset=RAW,
                               now_fn=lambda: LOADED, breakdowns=breakdowns)
    ctx = SimpleNamespace(run_id=RUN, as_of=END, mode="run", window_start=START,
                          window_end=END, accounts_resolved=["111"])
    detail = stage.fn(ctx)
    assert opened and seen["open_breakdown_spools"] == []
    assert "E" not in seen["families"]
    assert breakdowns["landed"].tables == tables.names
    assert set(detail["breakdowns"]) == set(tables.names)
    assert detail["memory"]["source"]


def test_a_stop_during_family_e_leaves_its_workers_as_the_pool_of_families_a_to_d_does(
    tables, monkeypatch,
):
    from pmax_pack.termination import RunTerminated

    shutdowns = []
    real_pool = extract.ThreadPoolExecutor

    class Pool(real_pool):
        def shutdown(self, wait=True, *, cancel_futures=False):
            shutdowns.append((wait, cancel_futures))
            return super().shutdown(wait=wait, cancel_futures=cancel_futures)

    monkeypatch.setattr(extract, "ThreadPoolExecutor", Pool)

    def stop(name, account, start):
        raise RunTerminated("SIGTERM")

    tables.fail = stop
    with pytest.raises(RunTerminated):
        _land(TableKeepingBQ())
    assert shutdowns == [(False, True)]


def test_a_row_of_another_account_than_the_request_stops_the_run(tables):
    """Both accounts are in scope: the second account's rows sent for the
    first request would be counted for the second twice."""
    tables.answers[("breakdown_alpha", "111")] = _every_day("222")
    tables.answers[("breakdown_alpha", "222")] = _every_day("222")
    with pytest.raises(Exception, match="row of account 222 in the answer for 111"):
        _land(TableKeepingBQ(), tables=("breakdown_alpha",))


def _alpha(rows, report=None, **kwargs):
    contract = ExtractionContract(tables=("breakdown_alpha",))
    return list(contract_rows(FakeReport(rows) if report is None else report, "q", contract,
                              account="111", run_id=RUN, loaded_at=LOADED, query_hash="h", **kwargs))


def test_a_selected_column_missing_from_the_answer_is_refused_not_stored_as_unset(tables):
    full = {"account_id": 111, "campaign_id": 1, "date": "2026-08-01", "label": None,
            "clicks": 3, "active": False}
    assert _alpha([full])[0]["breakdown_alpha"]["clicks"] == 3
    with pytest.raises(ExtractionContractError, match="row without column"):
        _alpha([{k: v for k, v in full.items() if k != "clicks"}])


def test_a_missing_answer_is_refused_and_an_answer_without_rows_is_valid(tables):
    assert _alpha([]) == []
    with pytest.raises(ExtractionContractError, match="no answer for account 111"):
        list(contract_rows(None, "q", ExtractionContract(tables=("breakdown_alpha",)),
                           account="111", run_id=RUN, loaded_at=LOADED, query_hash="h"))


def test_an_answer_that_names_a_column_twice_is_refused(tables):
    twice = SimpleNamespace(
        column_names=["account_id", "campaign_id", "date", "label", "clicks", "clicks", "active"],
        results=[[111, 1, "2026-08-01", None, 3, 4, False]])
    with pytest.raises(ExtractionContractError, match="clicks named twice"):
        _alpha([], report=twice)


_ALPHA_COLUMNS = ["account_id", "campaign_id", "date", "label", "clicks", "active"]


@pytest.mark.parametrize("answer, message", [
    ([{"account_id": 111, "campaign_id": 1, "date": "2026-08-01", "label": None, "clicks": 3,
       "active": None}], "is a list, not column names with rows"),
    (SimpleNamespace(column_names=_ALPHA_COLUMNS, results=None), "is a SimpleNamespace, not column"),
    (SimpleNamespace(to_list=lambda **kwargs: []), "is a SimpleNamespace, not column names"),
    (SimpleNamespace(column_names=_ALPHA_COLUMNS, results=[[111, 1, "2026-08-01", None, 3, None, "x"]]),
     "a row of 7 values under 6 column names"),
    (SimpleNamespace(column_names=_ALPHA_COLUMNS, results=[[111, 1, "2026-08-01", None, 3]]),
     "a row of 5 values under 6 column names"),
], ids=["rows without names", "no rows at all", "rows only as dicts", "a surplus value", "a value short"])
def test_an_answer_that_is_not_column_names_with_rows_of_their_width_is_refused(tables, answer, message):
    """A value with no name, or a name with no value, cannot be stored as
    Google sent it; an answer of another kind cannot show its names."""
    with pytest.raises(ExtractionContractError, match=message):
        _alpha([], report=answer)


def test_an_answer_with_names_and_no_rows_and_a_null_google_sent_are_valid(tables):
    assert _alpha([], report=SimpleNamespace(column_names=_ALPHA_COLUMNS, results=[])) == []
    (row,) = _alpha([], report=SimpleNamespace(
        column_names=_ALPHA_COLUMNS, results=[[111, 1, "2026-08-01", None, None, None]]))
    assert (row["breakdown_alpha"]["clicks"], row["breakdown_alpha"]["active"]) == (None, None)


@pytest.mark.parametrize("clicks", [Decimal("2.5"), float(2 ** 60), "2.5", "two"],
                         ids=["a decimal fraction", "a float past exact range", "fraction text", "text"])
def test_an_integer_column_takes_only_an_exact_integer(tables, clicks):
    row = {"account_id": 111, "campaign_id": 1, "date": "2026-08-01", "label": None,
           "clicks": clicks, "active": None}
    with pytest.raises(ExtractionContractError, match="clicks: not an integer"):
        _alpha([row])
    for exact, value in ((Decimal("2"), 2), ("12", 12), (2 ** 60, 2 ** 60)):
        assert _alpha([dict(row, clicks=exact)])[0]["breakdown_alpha"]["clicks"] == value


@pytest.mark.parametrize("returned, requested, same", [
    (1234567890, "1234567890", True), ("123-456-7890", "1234567890", True),
    (1234567890, "123-456-7890", True), (-1234567890, "1234567890", False),
    ("-1234567890", "1234567890", False), ("1-234567890", "1234567890", False),
    (True, "1", False), (1234567890.0, "1234567890", False), (None, "1234567890", False),
], ids=["number", "hyphenated", "hyphenated request", "negative number", "negative text",
        "hyphen elsewhere", "flag", "float", "none"])
def test_an_account_compares_only_when_both_are_validly_written(returned, requested, same):
    assert extract.same_account(returned, requested) is same


@pytest.mark.parametrize("clicks", [1.5, True], ids=["a fraction", "a flag"])
def test_a_value_that_is_no_integer_is_refused_in_an_integer_column(tables, clicks):
    row = {"account_id": 111, "campaign_id": 1, "date": "2026-08-01", "label": None,
           "clicks": clicks, "active": None}
    with pytest.raises(ExtractionContractError, match="clicks: not an integer"):
        _alpha([row])
    assert _alpha([dict(row, clicks=2.0)])[0]["breakdown_alpha"]["clicks"] == 2
