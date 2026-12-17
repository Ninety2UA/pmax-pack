"""Extract, staging, backfill, and report_to_rows tests. Proof-first for U2."""
from __future__ import annotations

import json
import re
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from pmax_pack.ads_client import AccountExtractionError
from pmax_pack.config import parse_config
from pmax_pack.extract import (
    FACT_FAMILIES,
    QUERY_FAMILIES,
    query_tables,
    all_query_texts,
    backfill_plan,
    checkpoint_hash_for,
    chunk_bounds,
    run_backfill,
)
from pmax_pack.ledger import Ledger
from pmax_pack.loader import flush_staged
from fakes import ChunkLedger, FakeReport, RecordingBQ
from row_helpers import report_to_rows, stage_rows

ACCOUNT = "1234567890"
ACCOUNT_B = "2345678901"
CAMPAIGN_ID = 11122233344
NOW = datetime(2026, 8, 26, 12, 0, 0, tzinfo=timezone.utc)
RUN_ID = "run-1"
QUERY_HASH = "abc123"


def _valid_raw(**overrides):
    raw = {
        "accounts": [ACCOUNT],
        "bulk_expansion": False,
        "deployment": {"project": "example-project", "region": "europe-west1"},
        "buckets": {
            "report_bucket": "report-bucket",
            "config_bucket": "config-bucket",
        },
        "api_version": "v25",
        "storage": "incremental",
        "start_date": "2026-05-01",
    }
    raw.update(overrides)
    return raw


class FakeFetcher:
    def __init__(self, by_account=None, fail_account=None):
        self.by_account = by_account or {}
        self.fail_account = fail_account
        self.calls: list[str] = []

    def fetch(self, query_specification, customer_ids=None, args=None, **kwargs):
        account = customer_ids[0] if isinstance(customer_ids, list) else customer_ids
        account = str(account)
        self.calls.append(account)
        if self.fail_account and account == str(self.fail_account):
            raise RuntimeError(f"boom for {account}")
        rows = self.by_account.get(account, [])
        return FakeReport(rows)


def _volume_row(account, day, conversions, **extra):
    row = {
        "account_id": int(account),
        "campaign_id": CAMPAIGN_ID,
        "date": day,
        "ad_network_type": "SEARCH",
        "impressions": 10,
        "clicks": 2,
        "cost_micros": 1000,
        "conversions": conversions,
        "conversions_value": 50.0,
        "all_conversions": conversions,
        "all_conversions_value": 50.0,
    }
    row.update(extra)
    return row


def test_report_to_rows_keeps_lists_and_coerces_types():
    report = FakeReport(
        [
            {
                "account_id": "1234567890",
                "campaign_id": str(CAMPAIGN_ID),
                "date": "2026-08-20",
                "cost_micros": "1500",
                "impressions": 10,
                "primary_status_reasons": ["PAUSED", "LIMITED"],
                "asset_automation_settings": [
                    {
                        "asset_automation_type": "TEXT_ASSET_AUTOMATION",
                        "asset_automation_status": "OPTED_IN",
                    }
                ],
            }
        ]
    )
    rows = report_to_rows(report, RUN_ID, NOW, QUERY_HASH)
    assert len(rows) == 1
    row = rows[0]
    assert row["account_id"] == 1234567890
    assert isinstance(row["account_id"], int)
    assert row["campaign_id"] == CAMPAIGN_ID
    assert row["cost_micros"] == 1500
    assert isinstance(row["cost_micros"], int)
    assert row["date"] == "2026-08-20"
    assert row["primary_status_reasons"] == ["PAUSED", "LIMITED"]
    assert isinstance(row["asset_automation_settings"], list)
    assert "|" not in str(row["primary_status_reasons"])
    assert row["run_id"] == RUN_ID
    assert row["query_hash"] == QUERY_HASH
    assert "loaded_at" in row


def test_stage_rows_unions_accounts_per_table_day():
    staging: dict = {}
    stage_rows(
        staging,
        "volume_campaign",
        date(2026, 8, 20),
        [_volume_row(ACCOUNT, "2026-08-20", 1)],
    )
    stage_rows(
        staging,
        "volume_campaign",
        date(2026, 8, 20),
        [_volume_row(ACCOUNT_B, "2026-08-20", 2)],
    )
    key = ("volume_campaign", date(2026, 8, 20))
    accounts = {r["account_id"] for r in staging[key]}
    assert accounts == {int(ACCOUNT), int(ACCOUNT_B)}


def test_stage_rows_tracks_bounds_and_null_fact_dates_as_rows_arrive():
    from pmax_pack.extract import close_staging

    staging = {}
    key = ("volume_campaign", date(2026, 8, 26))
    stage_rows(staging, *key, [])
    spool = staging[key]
    try:
        assert (spool.min_day, spool.max_day, spool.null_date_count) == (None, None, 0)
        stage_rows(staging, *key, [{"date": "2026-08-25"}])
        assert (spool.min_day, spool.max_day, spool.null_date_count) == (
            date(2026, 8, 25), date(2026, 8, 25), 0,
        )
        stage_rows(staging, *key, [
            {"date": "2026-08-23"}, {"date": None}, {}, {"date": "2026-08-27"},
        ])
        assert (spool.min_day, spool.max_day, spool.null_date_count) == (
            date(2026, 8, 23), date(2026, 8, 27), 2,
        )
        assert len(spool) == 5
    finally:
        close_staging(staging)


def test_two_accounts_one_partition_failure_leaves_partition_untouched(families_a_to_d_only):
    """A failure on the second account issues no load for that day.

    Drives the real extract-then-load stage sequence with staged rows
    present after the first account succeeds.
    """
    from datetime import date

    from pmax_pack.ads_client import AccountExtractionError
    from pmax_pack.ledger import Ledger, Lease
    from pmax_pack.pipeline import RunContext, bind_extract_stage, bind_load_stage, run_stages

    client = RecordingBQ()
    staging: dict = {}
    fetcher = FakeFetcher(
        by_account={ACCOUNT: [_volume_row(ACCOUNT, "2026-08-20", 1)]},
        fail_account=ACCOUNT_B,
    )
    from fakes import FakeBQClient, FakeStorageClient

    ledger_bq = FakeBQClient()
    ledger = Ledger(ledger_bq, "example-project", "pmax_ops", now_fn=lambda: NOW)
    store: dict = {}
    lease = Lease(FakeStorageClient(store), "report-bucket", "lease.json")
    ctx = RunContext(
        run_id=RUN_ID,
        mode="run",
        as_of=date(2026, 8, 26),
        accounts_configured=[ACCOUNT, ACCOUNT_B],
        accounts_resolved=[ACCOUNT, ACCOUNT_B],
        image_digest="sha256:abc",
        credential_fingerprint="deadbeef0123",
        checkpoint_hash="hash1",
        window_start=date(2026, 8, 20),
        window_end=date(2026, 8, 20),
        timezone="UTC",
        dry_run=False,
    )
    stages = [
        bind_extract_stage(
            fetcher=fetcher,
            staging=staging,
            loaded_at_fn=lambda: NOW,
        ),
        bind_load_stage(
            bq_client=client,
            staging=staging,
            project="example-project",
            dataset="pmax_raw",
        ),
    ]
    with pytest.raises(AccountExtractionError):
        run_stages(stages, ctx, ledger, lease, now_fn=lambda: NOW)
    assert staging == {}
    assert client.loads == []


def test_extract_accounts_union_then_one_flush():
    client = RecordingBQ()
    staging: dict = {}
    from pmax_pack.extract import extract_accounts
    from pmax_pack.schema import RAW_TABLES

    fetcher = FakeFetcher(
        by_account={
            ACCOUNT: [_volume_row(ACCOUNT, "2026-08-20", 1)],
            ACCOUNT_B: [_volume_row(ACCOUNT_B, "2026-08-20", 9)],
        }
    )
    extract_accounts(
        fetcher=fetcher,
        accounts=[ACCOUNT, ACCOUNT_B],
        window_start=date(2026, 8, 20),
        window_end=date(2026, 8, 20),
        run_id=RUN_ID,
        loaded_at=NOW,
        staging=staging,
        families=("A",),
    )
    n = flush_staged(
        client,
        staging,
        project="example-project",
        dataset="pmax_raw",
        window_start=date(2026, 8, 20),
        specs={k: v for k, v in RAW_TABLES.items() if k.startswith("volume_")},
    )
    dests = [load["destination"] for load in client.loads]
    vol = [d for d in dests if "volume_campaign" in d]
    assert len(vol) == 1
    assert "$" not in vol[0]
    rows = next(load["rows"] for load in client.loads if "volume_campaign" in load["destination"])
    accounts = {r["account_id"] for r in rows}
    assert accounts == {int(ACCOUNT), int(ACCOUNT_B)}
    assert len(client.loads) == len(client.queries) == 3
    assert n == 6


def test_backfill_ae12_skips_completed_june_july(monkeypatch):
    cfg = parse_config(_valid_raw(start_date="2026-06-01"))
    ledger = ChunkLedger(
        pending={ACCOUNT: ["2026-08"]},
    )
    fetched: list[tuple[str, str]] = []

    def fake_extract(**kwargs):
        start = kwargs["window_start"]
        fetched.append((start.isoformat(), kwargs["window_end"].isoformat()))
        staging = kwargs["staging"]
        stage_rows(
            staging,
            "volume_campaign",
            date(2026, 8, 1),
            [
                report_to_rows(
                    FakeReport([_volume_row(ACCOUNT, "2026-08-01", 1)]),
                    RUN_ID,
                    NOW,
                    QUERY_HASH,
                )[0]
            ],
        )

    monkeypatch.setattr("pmax_pack.extract.extract_accounts", fake_extract)
    client = RecordingBQ()
    run_backfill(
        config=cfg,
        run_date=date(2026, 8, 26),
        ledger=ledger,
        fetcher=object(),
        bq_client=client,
        accounts=[ACCOUNT],
        run_id=RUN_ID,
        loaded_at=NOW,
        families=FACT_FAMILIES,
    )
    assert fetched
    starts = [s for s, _ in fetched]
    assert any(s.startswith("2026-08") for s in starts)
    assert not any(s.startswith("2026-06") or s.startswith("2026-07") for s in starts)
    chunks_done = {c for _, c, _, _, _ in ledger.done}
    assert "2026-08" in chunks_done
    assert "2026-06" not in chunks_done
    assert "2026-07" not in chunks_done


def test_backfill_failure_on_august_keeps_prior_checkpoints(monkeypatch):
    cfg = parse_config(_valid_raw(start_date="2026-06-01"))
    ledger = ChunkLedger(pending={ACCOUNT: ["2026-06", "2026-07", "2026-08"]})
    calls = []

    def fake_extract(**kwargs):
        start = kwargs["window_start"].isoformat()
        calls.append(start)
        if start.startswith("2026-08"):
            from pmax_pack.ads_client import AccountExtractionError

            raise AccountExtractionError(ACCOUNT, RuntimeError("august failed"))
        staging = kwargs["staging"]
        day = kwargs["window_start"]
        stage_rows(
            staging,
            "volume_campaign",
            day,
            [
                report_to_rows(
                    FakeReport([_volume_row(ACCOUNT, start, 1)]),
                    RUN_ID,
                    NOW,
                    QUERY_HASH,
                )[0]
            ],
        )

    monkeypatch.setattr("pmax_pack.extract.extract_accounts", fake_extract)
    client = RecordingBQ()
    with pytest.raises(Exception):
        run_backfill(
            config=cfg,
            run_date=date(2026, 8, 26),
            ledger=ledger,
            fetcher=object(),
            bq_client=client,
            accounts=[ACCOUNT],
            run_id=RUN_ID,
            loaded_at=NOW,
            families=FACT_FAMILIES,
        )
    chunks_done = {c for _, c, _, _, _ in ledger.done}
    assert "2026-06" in chunks_done
    assert "2026-07" in chunks_done
    assert "2026-08" not in chunks_done


def test_backfill_renews_lease_before_every_swap_and_checkpoint(monkeypatch):
    cfg = parse_config(_valid_raw(start_date="2026-06-01"))
    ledger = ChunkLedger(pending={ACCOUNT: ["2026-06", "2026-07"]})

    def fake_extract(**kwargs):
        return None

    class RecordingLease:
        def __init__(self):
            self.done_counts: list[int] = []

        def renew(self, now):
            self.done_counts.append(len(ledger.done))

    monkeypatch.setattr("pmax_pack.extract.extract_accounts", fake_extract)

    def fake_flush(*args, **kwargs):
        assert kwargs["chunk"] in {"2026-06", "2026-07"}
        assert kwargs["window_start"] == chunk_bounds(
            kwargs["chunk"], cfg.start_date, date(2026, 8, 26)
        )[0]
        kwargs["before_swap"]()
        kwargs["before_swap"]()
        return 4

    monkeypatch.setattr("pmax_pack.loader.flush_staged", fake_flush)
    lease = RecordingLease()
    run_backfill(
        config=cfg,
        run_date=date(2026, 8, 26),
        ledger=ledger,
        fetcher=object(),
        bq_client=RecordingBQ(),
        accounts=[ACCOUNT],
        run_id=RUN_ID,
        loaded_at=NOW,
        families=FACT_FAMILIES,
        checkpoint_hash="precomputed",
        lease=lease,
        now_fn=lambda: NOW,
        include_entities=False,
    )
    assert lease.done_counts == [0, 0, 3, 3]


def test_backfill_lease_renewal_failure_prevents_swap_and_checkpoint(monkeypatch):
    cfg = parse_config(_valid_raw(start_date="2026-06-01"))
    ledger = ChunkLedger(pending={ACCOUNT: ["2026-06", "2026-07"]})
    monkeypatch.setattr("pmax_pack.extract.extract_accounts", lambda **kwargs: None)
    monkeypatch.setattr(
        "pmax_pack.loader.flush_staged", lambda *args, **kwargs: kwargs["before_swap"]()
    )

    class RaisingLease:
        def renew(self, now):
            assert ledger.done == []
            raise RuntimeError("lease renewal failed")

    with pytest.raises(RuntimeError, match="lease renewal failed"):
        run_backfill(
            config=cfg,
            run_date=date(2026, 8, 26),
            ledger=ledger,
            fetcher=object(),
            bq_client=RecordingBQ(),
            accounts=[ACCOUNT],
            run_id=RUN_ID,
            loaded_at=NOW,
            families=FACT_FAMILIES,
            checkpoint_hash="precomputed",
            lease=RaisingLease(),
            now_fn=lambda: NOW,
        )
    assert ledger.done == []


def test_start_older_than_37_months_is_clamped_and_logged(caplog):
    cfg = parse_config(_valid_raw(start_date="2019-01-01"))
    ledger = ChunkLedger(pending={ACCOUNT: []})
    with caplog.at_level("INFO"):
        plan = backfill_plan(cfg, date(2026, 8, 26), ledger)
    assert plan.clamped is True
    assert plan.start == date(2023, 7, 26)
    assert "37" in caplog.text
    assert "2019-01-01" not in [plan.start.isoformat()]


def test_start_date_change_adjusts_chunks_without_changing_hash() -> None:
    cfg = parse_config(_valid_raw(start_date="2026-06-01"))
    ledger = ChunkLedger()
    plan_a = backfill_plan(cfg, date(2026, 8, 26), ledger)
    cfg_b = parse_config(_valid_raw(start_date="2026-07-01"))
    plan_b = backfill_plan(cfg_b, date(2026, 8, 26), ledger)
    assert plan_a.checkpoint_hash == plan_b.checkpoint_hash
    assert "2026-06" in plan_a.chunks
    assert "2026-06" not in plan_b.chunks


def test_default_start_checkpoint_hash_is_stable_across_run_days() -> None:
    default_raw = _valid_raw()
    default_raw.pop("start_date")
    first = parse_config(default_raw, run_date=date(2026, 8, 29))
    second = parse_config(default_raw, run_date=date(2026, 8, 30))
    explicit_first = parse_config(
        _valid_raw(start_date="2026-05-01"),
        run_date=date(2026, 8, 26),
    )
    explicit_second = parse_config(
        _valid_raw(start_date="2026-06-01"),
        run_date=date(2026, 8, 26),
    )

    assert first.start_date != second.start_date
    assert checkpoint_hash_for(first) == checkpoint_hash_for(second)
    assert explicit_first.start_date != explicit_second.start_date
    configs = (first, second, explicit_first, explicit_second)
    assert len({checkpoint_hash_for(cfg) for cfg in configs}) == 1


@pytest.mark.parametrize(
    ("query_name", "changes_hash"),
    [
        (name, family in FACT_FAMILIES)
        for family, names in QUERY_FAMILIES.items()
        for name in names
    ],
)
def test_checkpoint_hash_depends_only_on_each_fact_query(
    query_name: str,
    changes_hash: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from pmax_pack.extract import load_query

    cfg = parse_config(_valid_raw())
    original = checkpoint_hash_for(cfg)

    def edited_query(name: str) -> str:
        return load_query(name) + ("\n-- changed" if name == query_name else "")

    monkeypatch.setattr(
        "pmax_pack.extract.load_query", edited_query,
    )
    assert (checkpoint_hash_for(cfg) != original) is changes_hash


def test_checkpoint_query_texts_include_only_fact_families(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loaded: list[str] = []
    monkeypatch.setattr(
        "pmax_pack.extract.load_query", lambda name: loaded.append(name) or name,
    )
    expected = [name for family in FACT_FAMILIES for name in QUERY_FAMILIES[family]]
    assert all_query_texts() == expected
    assert loaded == expected


def test_checkpoint_hash_changes_with_api_version() -> None:
    assert checkpoint_hash_for(parse_config(_valid_raw(api_version="v25"))) != (
        checkpoint_hash_for(parse_config(_valid_raw(api_version="v24")))
    )


def test_earlier_start_reuses_completed_chunks_but_foreign_hash_does_not(
    bq_client: Any,
) -> None:
    run = date(2026, 8, 26)
    original = parse_config(_valid_raw(start_date="2026-06-01"), run_date=run)
    earlier = parse_config(_valid_raw(start_date="2026-05-01"), run_date=run)
    ledger = Ledger(bq_client, "example-project", "pmax_ops")
    bq_client.query_rows = [
        {
            "chunk": chunk,
            "family": family,
            "checkpoint_hash": checkpoint_hash_for(original),
        }
        for chunk in ("2026-06", "2026-07", "2026-08")
        for family in FACT_FAMILIES
    ]
    assert backfill_plan(original, run, ledger).pending == []
    assert backfill_plan(earlier, run, ledger).pending == ["2026-05"]
    assert backfill_plan(
        earlier, run, ledger, checkpoint_hash="foreign-hash",
    ).pending == ["2026-05", "2026-06", "2026-07", "2026-08"]


def test_default_incremental_run_fetches_complete_first_month_before_checkpoint(
    bq_client: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    run = date(2026, 8, 26)
    raw = _valid_raw()
    raw.pop("start_date")
    cfg = parse_config(raw, run_date=run)
    ledger = Ledger(bq_client, "example-project", "pmax_ops")
    fetched: list[tuple[date, date]] = []

    def record_extract(**kwargs: Any) -> None:
        if tuple(kwargs["families"]) == FACT_FAMILIES:
            fetched.append((kwargs["window_start"], kwargs["window_end"]))

    monkeypatch.setattr("pmax_pack.extract.extract_accounts", record_extract)
    monkeypatch.setattr("pmax_pack.loader.flush_staged", lambda *a, **k: 0)
    monkeypatch.setattr("pmax_pack.loader.sweep_landing_tables", lambda *a, **k: 0)
    run_backfill(
        config=cfg,
        run_date=run,
        ledger=ledger,
        fetcher=None,
        bq_client=bq_client,
        accounts=cfg.accounts,
        run_id=RUN_ID,
        loaded_at=NOW,
    )
    assert fetched == [
        (date(2026, 5, 1), date(2026, 5, 31)),
        (date(2026, 6, 1), date(2026, 6, 30)),
        (date(2026, 7, 1), date(2026, 7, 31)),
        (date(2026, 8, 1), run),
    ]
    bq_client.query_rows = [
        row
        for table, rows in bq_client.inserts
        if table.endswith(".load_checkpoints")
        for row in rows
    ]
    assert len(bq_client.query_rows) == 12
    same_month = parse_config(_valid_raw(start_date="2026-05-01"), run_date=run)
    assert backfill_plan(same_month, run, ledger).pending == []
    earlier = parse_config(_valid_raw(start_date="2026-04-01"), run_date=run)
    assert backfill_plan(earlier, run, ledger).pending == ["2026-04"]


def test_zero_row_account_does_not_crash():
    from pmax_pack.extract import extract_accounts

    staging: dict = {}
    fetcher = FakeFetcher(by_account={ACCOUNT: []})
    extract_accounts(
        fetcher=fetcher,
        accounts=[ACCOUNT],
        window_start=date(2026, 8, 1),
        window_end=date(2026, 8, 20),
        run_id=RUN_ID,
        loaded_at=NOW,
        staging=staging,
        families=("A",),
    )
    assert staging == {} or all(not v for v in staging.values())


def test_all_empty_success_replaces_the_fetched_fact_partition():
    from pmax_pack.extract import extract_accounts
    from pmax_pack.loader import load_rows
    from pmax_pack.schema import RAW_TABLES

    day = date(2026, 8, 20)
    spec = RAW_TABLES["volume_campaign"]
    client = RecordingBQ()
    stale = report_to_rows(
        FakeReport([_volume_row(ACCOUNT, day.isoformat(), 7)]),
        "run-stale",
        NOW,
        QUERY_HASH,
    )
    load_rows(
        client,
        "example-project.pmax_raw.volume_campaign",
        stale,
        spec.fields,
        day,
        "WRITE_TRUNCATE",
        partition_field="date",
    )
    staging: dict = {}
    extract_accounts(
        fetcher=FakeFetcher(by_account={ACCOUNT: []}),
        accounts=[ACCOUNT],
        window_start=day,
        window_end=day,
        run_id=RUN_ID,
        loaded_at=NOW,
        staging=staging,
        families=("A",),
    )
    flush_staged(
        client,
        staging,
        project="example-project",
        dataset="pmax_raw",
        window_start=day,
        specs={"volume_campaign": spec},
    )

    assert len(client.loads) == 2
    assert client.loads[-1]["rows"] == []
    assert client.loads[-1]["job_config"].write_disposition == "WRITE_TRUNCATE"
    assert "$" not in client.loads[-1]["destination"]
    assert len(client.queries) == 1
    parameters = client.queries[0]["job_config"].query_parameters
    assert {parameter.value for parameter in parameters} == {day}


def test_empty_chunk_checkpoints_without_loads(monkeypatch):
    cfg = parse_config(_valid_raw(start_date="2026-08-01"))
    ledger = ChunkLedger(pending={ACCOUNT: ["2026-08"]})

    def fake_extract(**kwargs):
        return None

    monkeypatch.setattr("pmax_pack.extract.extract_accounts", fake_extract)
    client = RecordingBQ()
    run_backfill(
        config=cfg,
        run_date=date(2026, 8, 26),
        ledger=ledger,
        fetcher=object(),
        bq_client=client,
        accounts=[ACCOUNT],
        run_id=RUN_ID,
        loaded_at=NOW,
        families=("A",),
    )
    assert client.loads == []
    assert ledger.done
    assert all(t[1] == "2026-08" for t in ledger.done)


def test_ledger_error_canary_is_redacted_before_write():
    from pmax_pack.extract import record_ledger_error

    canary = "1/" + "/0canaryCANARY0canaryCANARY0000"
    refresh_key = "refresh" + "_token"
    ledger = ChunkLedger()
    record_ledger_error(
        ledger, RUN_ID, "extract", ACCOUNT, f"failed {refresh_key}: {canary}"
    )
    assert ledger.errors
    assert canary not in ledger.errors[0]
    assert "<redacted:refresh_token>" in ledger.errors[0]


def test_paused_campaign_rows_not_deleted_when_absent_from_later_window():
    """AE5: previously loaded paused-campaign day is outside the replace bound."""
    client = RecordingBQ()
    from pmax_pack.schema import RAW_TABLES
    from pmax_pack.loader import load_rows

    spec = RAW_TABLES["volume_campaign"]
    yesterday = [
        report_to_rows(
            FakeReport([_volume_row(ACCOUNT, "2026-08-01", 3)]),
            "run-old",
            NOW,
            QUERY_HASH,
        )[0]
    ]
    load_rows(
        client,
        "example-project.pmax_raw.volume_campaign",
        yesterday,
        spec.fields,
        date(2026, 8, 1),
        "WRITE_TRUNCATE",
        partition_field="date",
    )
    today_rows = [
        report_to_rows(
            FakeReport([_volume_row(ACCOUNT, "2026-08-20", 1)]),
            RUN_ID,
            NOW,
            QUERY_HASH,
        )[0]
    ]
    staging = {("volume_campaign", date(2026, 8, 20)): today_rows}
    flush_staged(
        client,
        staging,
        project="example-project",
        dataset="pmax_raw",
        window_start=date(2026, 8, 10),
        specs={"volume_campaign": spec},
    )
    assert len(client.queries) == 1
    parameters = client.queries[0]["job_config"].query_parameters
    assert {parameter.value for parameter in parameters} == {
        date(2026, 8, 10), date(2026, 8, 20)
    }
    truncated_aug1 = [
        load
        for load in client.loads[1:]
        if load["destination"].endswith("volume_campaign$20260801")
    ]
    assert truncated_aug1 == []


def test_extract_and_load_use_no_garf_writer_and_one_load_primitive(monkeypatch):
    """Extraction and both load paths run without importing a garf BigQuery
    writer, and every file load is submitted from loader._load_file."""
    import builtins
    import threading

    from pmax_pack import loader
    from pmax_pack.extract import extract_accounts
    from pmax_pack.loader import load_rows
    from pmax_pack.schema import RAW_TABLES

    banned = ("garf.bigquery", "garf_io", "gaarf.bq_executor", "garf_executors")
    real_import = builtins.__import__
    imported: list[str] = []

    def guarded_import(name, globals=None, locals=None, fromlist=(), level=0):
        imported.append(name)
        if name.startswith(banned) or any(
            f"{name}.{item}".startswith(banned) for item in fromlist or ()
        ):
            raise AssertionError(f"garf BigQuery writer imported: {name}")
        return real_import(name, globals, locals, fromlist, level)

    inside = threading.local()
    load_file = loader._load_file

    def tracked_load_file(*args, **kwargs):
        inside.active = True
        try:
            return load_file(*args, **kwargs)
        finally:
            inside.active = False

    class PrimitiveOnlyBQ(RecordingBQ):
        def load_table_from_file(self, *args, **kwargs):
            assert getattr(inside, "active", False), "file load outside loader._load_file"
            return super().load_table_from_file(*args, **kwargs)

    monkeypatch.setattr(loader, "_load_file", tracked_load_file)
    monkeypatch.setattr(builtins, "__import__", guarded_import)
    client = PrimitiveOnlyBQ()
    staging: dict = {}
    extract_accounts(
        fetcher=FakeFetcher(by_account={ACCOUNT: [_volume_row(ACCOUNT, "2026-08-20", 1)]}),
        accounts=[ACCOUNT], window_start=date(2026, 8, 20), window_end=date(2026, 8, 20),
        run_id=RUN_ID, loaded_at=NOW, staging=staging, families=("A",),
    )
    spec = RAW_TABLES["volume_campaign"]
    flush_staged(
        client, staging, project="example-project", dataset="pmax_raw",
        window_start=date(2026, 8, 20), specs={"volume_campaign": spec},
    )
    rows = report_to_rows(
        FakeReport([_volume_row(ACCOUNT, "2026-08-20", 1)]), RUN_ID, NOW, QUERY_HASH,
    )
    load_rows(
        client, "example-project.pmax_raw.volume_campaign", rows, spec.fields,
        date(2026, 8, 20), "WRITE_TRUNCATE", partition_field="date",
    )
    monkeypatch.setattr(builtins, "__import__", real_import)
    assert len(client.loads) == 2
    # The extraction path did import its Ads modules through the guard.
    assert any(name.startswith("gaarf") for name in imported)


def test_every_gaql_fixture_through_report_to_rows():
    """Every family A to D fixture must survive report_to_rows (video_id is STRING).

    Family E rows and a family D query with a contract go through their
    contracts instead, and the coverage table has no query.
    """
    from conftest import load_gaql_fixture
    from pmax_pack.extract import CONTRACTS, POOLED_FAMILIES

    tables = {t for f in POOLED_FAMILIES for q in QUERY_FAMILIES[f] for t in query_tables(q)
              if q not in CONTRACTS}
    assert len(tables) == 17
    for name in sorted(tables):
        rows = load_gaql_fixture(name)
        adapted = report_to_rows(rows, RUN_ID, NOW, QUERY_HASH)
        assert len(adapted) == len(rows)
        for row in adapted:
            if "video_id" in row and row["video_id"] not in (None, ""):
                assert isinstance(row["video_id"], str)


def test_video_id_int_coercion_mutation_is_impossible():
    report = FakeReport(
        [{"account_id": "1", "asset_id": "2", "video_id": "AbCdeFgHijK"}]
    )
    row = report_to_rows(report, RUN_ID, NOW, QUERY_HASH)[0]
    assert row["video_id"] == "AbCdeFgHijK"


def test_backfill_plan_includes_expanded_child_without_checkpoints():
    cfg = parse_config(_valid_raw(accounts=[ACCOUNT]))
    child = ACCOUNT_B
    ledger = ChunkLedger(pending={ACCOUNT: []})
    plan = backfill_plan(
        cfg,
        date(2026, 8, 26),
        ledger,
        accounts=[ACCOUNT, child],
        checkpoint_hash="precomputed",
    )
    assert child in plan.pending_by_account
    assert plan.pending_by_account[child]
    assert ACCOUNT in plan.pending_by_account
    assert plan.pending_by_account[ACCOUNT] == []
    assert any(c in plan.pending for c in plan.pending_by_account[child])


def test_backfill_account_scopes_plan_but_writes_resolved_union(monkeypatch):
    cfg = parse_config(_valid_raw(accounts=[ACCOUNT, ACCOUNT_B], start_date="2026-08-01"))
    ledger = ChunkLedger(
        pending={ACCOUNT: ["2026-08"], ACCOUNT_B: ["2026-06"]}
    )

    def fake_extract(**kwargs):
        if tuple(kwargs["families"]) == ("D",):
            return
        for account in kwargs["accounts"]:
            rows = report_to_rows(
                FakeReport([_volume_row(account, "2026-08-01", 1)]),
                RUN_ID,
                NOW,
                QUERY_HASH,
            )
            stage_rows(
                kwargs["staging"],
                "volume_campaign",
                date(2026, 8, 1),
                rows,
            )

    monkeypatch.setattr("pmax_pack.extract.extract_accounts", fake_extract)
    client = RecordingBQ()
    run_backfill(
        config=cfg,
        run_date=date(2026, 8, 26),
        ledger=ledger,
        fetcher=object(),
        bq_client=client,
        accounts=[ACCOUNT, ACCOUNT_B],
        plan_accounts=[ACCOUNT],
        run_id=RUN_ID,
        loaded_at=NOW,
        families=("A",),
        checkpoint_hash="precomputed",
    )
    assert ledger.pending_calls == [ACCOUNT]
    partition = next(
        load
        for load in client.loads
        if "volume_campaign" in load["destination"] and "$" not in load["destination"]
    )
    assert {row["account_id"] for row in partition["rows"]} == {
        int(ACCOUNT),
        int(ACCOUNT_B),
    }
    assert {(item[0], item[1]) for item in ledger.done} == {
        (ACCOUNT, "2026-08"),
        (ACCOUNT_B, "2026-08"),
    }


def test_backfill_plan_no_query_file_reads_when_hash_passed(monkeypatch):
    reads: list[str] = []
    monkeypatch.setattr(
        "pmax_pack.extract.load_query", lambda n: reads.append(n) or "SELECT 1"
    )
    monkeypatch.setattr(
        "pmax_pack.extract.all_query_texts", lambda: reads.append("all") or ["x"]
    )
    monkeypatch.setattr(
        "pmax_pack.extract.checkpoint_hash_for",
        lambda c: reads.append("hash") or "nope",
    )
    cfg = parse_config(_valid_raw())
    ledger = ChunkLedger(pending={ACCOUNT: []})
    plan = backfill_plan(
        cfg,
        date(2026, 8, 26),
        ledger,
        accounts=[ACCOUNT],
        checkpoint_hash="precomputed",
    )
    assert plan.checkpoint_hash == "precomputed"
    assert reads == []


def test_backfill_chunks_facts_only_one_entity_snapshot_at_asof(monkeypatch):
    cfg = parse_config(_valid_raw(start_date="2026-06-01"))
    ledger = ChunkLedger(pending={ACCOUNT: ["2026-06", "2026-07", "2026-08"]})
    seen: list[tuple] = []

    def fake_extract(**kwargs):
        seen.append(
            (
                tuple(kwargs["families"]),
                kwargs.get("snapshot_date"),
                kwargs["window_end"],
            )
        )

    monkeypatch.setattr("pmax_pack.extract.extract_accounts", fake_extract)
    client = RecordingBQ()
    run_backfill(
        config=cfg,
        run_date=date(2026, 8, 26),
        ledger=ledger,
        fetcher=object(),
        bq_client=client,
        accounts=[ACCOUNT],
        run_id=RUN_ID,
        loaded_at=NOW,
        checkpoint_hash="precomputed",
    )
    chunk_calls = [s for s in seen if s[0] != ("D",)]
    assert len(chunk_calls) == 3
    assert all(s[0] == FACT_FAMILIES for s in chunk_calls)
    d_calls = [s for s in seen if s[0] == ("D",)]
    assert len(d_calls) == 1
    assert d_calls[0][1] == date(2026, 8, 26)
    assert d_calls[0][2] == date(2026, 8, 26)
    families_done = {fam for _a, _c, fam, _h, _r in ledger.done}
    assert families_done == {"A", "B", "C"}
    assert "D" not in families_done


def test_flush_failure_writes_no_checkpoint(monkeypatch):
    cfg = parse_config(_valid_raw(start_date="2026-08-01"))
    ledger = ChunkLedger(pending={ACCOUNT: ["2026-08"]})

    def fake_extract(**kwargs):
        staging = kwargs["staging"]
        stage_rows(
            staging,
            "volume_campaign",
            date(2026, 8, 1),
            [
                report_to_rows(
                    FakeReport([_volume_row(ACCOUNT, "2026-08-01", 1)]),
                    RUN_ID,
                    NOW,
                    QUERY_HASH,
                )[0]
            ],
        )

    monkeypatch.setattr("pmax_pack.extract.extract_accounts", fake_extract)

    class RaisingBQ(RecordingBQ):
        def load_table_from_file(self, file_obj, destination, job_config=None, **kwargs):
            raise RuntimeError("load failed")

    class RecordingLease:
        def __init__(self):
            self.renewals = 0

        def renew(self, now):
            self.renewals += 1

    lease = RecordingLease()
    with pytest.raises(RuntimeError, match="load failed"):
        run_backfill(
            config=cfg,
            run_date=date(2026, 8, 26),
            ledger=ledger,
            fetcher=object(),
            bq_client=RaisingBQ(),
            accounts=[ACCOUNT],
            run_id=RUN_ID,
            loaded_at=NOW,
            families=("A",),
            checkpoint_hash="precomputed",
            lease=lease,
            now_fn=lambda: NOW,
        )
    assert ledger.done == []
    assert lease.renewals == 0


def test_empty_entity_table_stages_empty_snapshot_key():
    from pmax_pack.extract import extract_accounts
    from pmax_pack.schema import RAW_TABLES

    staging: dict = {}
    fetcher = FakeFetcher(by_account={ACCOUNT: []})
    snap = date(2026, 8, 26)
    extract_accounts(
        fetcher=fetcher,
        accounts=[ACCOUNT],
        window_start=snap,
        window_end=snap,
        run_id=RUN_ID,
        loaded_at=NOW,
        staging=staging,
        families=("D",),
        snapshot_date=snap,
    )
    key = ("entities_asset_group_signal", snap)
    assert key in staging
    assert list(staging[key]) == []
    client = RecordingBQ()
    n = flush_staged(
        client,
        staging,
        project="example-project",
        dataset="pmax_raw",
        window_start=snap,
        specs={"entities_asset_group_signal": RAW_TABLES["entities_asset_group_signal"]},
    )
    dests = [load["destination"] for load in client.loads]
    assert "example-project.pmax_raw.entities_asset_group_signal$20260826" in dests
    assert client.loads[0]["rows"] == []
    assert n == 1


def test_failed_account_discards_entity_staging():
    from pmax_pack.extract import extract_accounts

    staging: dict = {}
    fetcher = FakeFetcher(
        by_account={ACCOUNT: []},
        fail_account=ACCOUNT_B,
    )
    snap = date(2026, 8, 26)
    with pytest.raises(AccountExtractionError):
        extract_accounts(
            fetcher=fetcher,
            accounts=[ACCOUNT, ACCOUNT_B],
            window_start=snap,
            window_end=snap,
            run_id=RUN_ID,
            loaded_at=NOW,
            staging=staging,
            families=("D",),
            snapshot_date=snap,
        )
    # A failed account closes all private spools without publishing a union.
    assert staging == {}


def test_loaded_at_renders_utc_under_europe_berlin(monkeypatch):
    import os
    import time

    old = os.environ.get("TZ")
    monkeypatch.setenv("TZ", "Europe/Berlin")
    time.tzset()
    try:
        row = report_to_rows(
            FakeReport([{"account_id": "1"}]), RUN_ID, NOW, QUERY_HASH
        )[0]
        assert row["loaded_at"] == "2026-08-26T12:00:00+00:00"
        # An aware NON-UTC input must normalize to +00:00, not
        # merely render its own offset (pins astimezone(timezone.utc)).
        plus2 = NOW.replace(tzinfo=timezone(timedelta(hours=2)))
        row2 = report_to_rows(
            FakeReport([{"account_id": "1"}]), RUN_ID, plus2, QUERY_HASH
        )[0]
        assert row2["loaded_at"] == "2026-08-26T10:00:00+00:00"
    finally:
        if old is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = old
        time.tzset()


def test_queries_have_no_campaign_or_asset_group_status_predicates():
    import re

    root = Path(__file__).resolve().parents[2] / "src" / "pmax_pack" / "queries"
    predicate = re.compile(
        r"\bWHERE\b[\s\S]*\b(campaign\.status|asset_group\.status)\b",
        re.I,
    )
    hits = []
    for path in sorted(root.glob("*.sql")):
        if predicate.search(path.read_text(encoding="utf-8")):
            hits.append(path.name)
    assert hits == []


def test_planted_status_filter_mutation_is_caught():
    import re

    root = Path(__file__).resolve().parents[2] / "src" / "pmax_pack" / "queries"
    predicate = re.compile(
        r"\bWHERE\b[\s\S]*\b(campaign\.status|asset_group\.status)\b",
        re.I,
    )
    text = (root / "volume_campaign.sql").read_text(encoding="utf-8")
    planted = text.replace(
        "WHERE campaign.advertising_channel_type = 'PERFORMANCE_MAX'",
        "WHERE campaign.advertising_channel_type = 'PERFORMANCE_MAX'\n"
        "  AND campaign.status = 'ENABLED'",
    )
    # GAQL runs only against the Google Ads API, so the query file is read
    # as text; the planted copy shows the pattern can match.
    assert not predicate.search(text)
    assert predicate.search(planted)


def test_validate_gaql_from_customer_mutation_is_caught(tmp_path):
    import importlib.util
    import shutil

    product = Path(__file__).resolve().parents[2]
    src = product / "src" / "pmax_pack" / "queries"
    dest = tmp_path / "queries"
    shutil.copytree(src, dest)
    path = dest / "entities_campaign.sql"
    path.write_text(
        path.read_text(encoding="utf-8").replace("FROM campaign", "FROM customer"),
        encoding="utf-8",
    )
    spec = importlib.util.spec_from_file_location(
        "validate_gaql", product / "scripts" / "validate_gaql.py"
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    errors = mod.validate_queries(dest, "v25")
    blob = "\n".join(errors)
    assert errors
    assert "entities_campaign.sql" in blob
    assert "FROM customer" in blob or "not selectable FROM customer" in blob


def test_populated_composite_protos_preserve_both_subfields():
    from google.ads.googleads.v25.enums.types.ad_strength_action_item_type import (
        AdStrengthActionItemTypeEnum,
    )
    from google.ads.googleads.v25.enums.types.asset_automation_status import (
        AssetAutomationStatusEnum,
    )
    from google.ads.googleads.v25.enums.types.asset_automation_type import (
        AssetAutomationTypeEnum,
    )
    from google.ads.googleads.v25.enums.types.campaign_primary_status_reason import (
        CampaignPrimaryStatusReasonEnum,
    )
    from google.ads.googleads.v25.resources.types.asset_group import AdStrengthActionItem
    from google.ads.googleads.v25.resources.types.campaign import Campaign
    from google.ads.googleads.v25.services.types.google_ads_service import GoogleAdsRow
    from gaarf.parsers import GoogleAdsRowParser
    from gaarf.query_editor import QuerySpecification

    from pmax_pack.ads_client import parse_google_ads_row

    setting = Campaign.AssetAutomationSetting()
    setting.asset_automation_type = (
        AssetAutomationTypeEnum.AssetAutomationType.TEXT_ASSET_AUTOMATION
    )
    setting.asset_automation_status = (
        AssetAutomationStatusEnum.AssetAutomationStatus.OPTED_IN
    )
    item = AdStrengthActionItem()
    item.action_item_type = AdStrengthActionItemTypeEnum.AdStrengthActionItemType.ADD_ASSET
    row = GoogleAdsRow()
    row.campaign.id = CAMPAIGN_ID
    row.campaign.asset_automation_settings.append(setting)
    row.campaign.primary_status_reasons.append(
        CampaignPrimaryStatusReasonEnum.CampaignPrimaryStatusReason.CAMPAIGN_PAUSED
    )
    row.asset_group.id = 9
    row.asset_group.asset_coverage.ad_strength_action_items.append(item)
    query = """
SELECT
  campaign.id AS campaign_id,
  campaign.asset_automation_settings AS asset_automation_settings,
  campaign.primary_status_reasons AS primary_status_reasons,
  asset_group.asset_coverage.ad_strength_action_items AS ad_strength_action_items
FROM campaign
"""
    spec = QuerySpecification(text=query, title="t", api_version="v25").generate()
    parser = GoogleAdsRowParser(spec)
    raw = parser.parse_ads_row(row)
    assert raw[1] == ["Not set"] or "Not set" in str(raw[1])
    parsed = parse_google_ads_row(parser, row)
    as_dict = dict(zip(parser.column_names, parsed))
    settings = as_dict["asset_automation_settings"]
    assert settings != ["Not set"]
    assert "Not set" not in str(settings)
    assert settings[0]["asset_automation_type"] == "TEXT_ASSET_AUTOMATION"
    assert settings[0]["asset_automation_status"] == "OPTED_IN"
    items = as_dict["ad_strength_action_items"]
    assert "Not set" not in str(items)
    assert items[0]["action_item_type"] == "ADD_ASSET"
    assert "add_asset_details" in items[0]
    assert as_dict["primary_status_reasons"] == ["CAMPAIGN_PAUSED"]
    rows = report_to_rows([as_dict], RUN_ID, NOW, QUERY_HASH)
    landed = rows[0]["asset_automation_settings"]
    assert isinstance(landed[0], dict)
    assert landed[0]["asset_automation_type"] == "TEXT_ASSET_AUTOMATION"
    assert [["Not set"]] != [landed]


def test_all_queries_use_bounded_workers_with_distinct_real_fetchers(monkeypatch):
    from threading import Barrier, Lock, get_ident
    from types import SimpleNamespace

    from fakes import full_answer_row
    from gaarf.report_fetcher import AdsReportFetcher
    from pmax_pack.extract import CONTRACTS, QUERY_FAMILIES, extract_accounts, load_query, query_tables

    by_text = {load_query(name): name for names in QUERY_FAMILIES.values() for name in names}
    barrier = Barrier(8, timeout=2)
    lock = Lock()
    seen = []
    active = peak = 0

    def fetch(self, query, **kwargs):
        nonlocal active, peak
        with lock:
            seen.append((get_ident(), self, query))
            first_wave = len(seen) <= 8
            active += 1
            peak = max(peak, active)
        try:
            if first_wave:
                barrier.wait()
            # A query with a contract, or split over two raw tables, answers
            # every column it selects: the extractor refuses a missing one.
            name = by_text[query]
            if name in CONTRACTS or len(query_tables(name)) > 1:
                return FakeReport([full_answer_row(name, ACCOUNT, "2026-08-20")])
            return FakeReport([{"account_id": ACCOUNT, "date": "2026-08-20"}])
        finally:
            with lock:
                active -= 1

    monkeypatch.setattr(AdsReportFetcher, "fetch", fetch)
    original = AdsReportFetcher(api_client=SimpleNamespace())
    original_parser = original._parse_batch
    staging = {}
    extract_accounts(
        fetcher=original, accounts=[ACCOUNT],
        window_start=date(2026, 8, 1), window_end=date(2026, 8, 26),
        run_id=RUN_ID, loaded_at=NOW, staging=staging,
    )
    # The asset and asset-group-asset tables share one query (19 -> 18).
    assert len(seen) == 18
    assert peak == 8
    assert len({id(worker) for _, worker, _ in seen}) == 8
    assert all(worker is not original for _, worker, _ in seen)
    for thread in {thread for thread, _, _ in seen}:
        assert len({id(worker) for tid, worker, _ in seen if tid == thread}) == 1
    assert original._parse_batch == original_parser
    assert len(staging) == 19
    for spool in staging.values():
        spool.close()


def test_extraction_spools_rows_without_materializing_report_dicts():
    from pmax_pack.extract import RowSpool, extract_accounts

    class LazyReport:
        column_names = ["account_id", "date"]

        @property
        def results(self):
            return ([ACCOUNT, day] for day in ("2026-08-20", None, "2026-08-21"))

        def to_list(self, **kwargs):
            pytest.fail("pooled extraction must not build a report dict list")

    class Fetcher:
        def fetch(self, *args, **kwargs):
            return LazyReport()

    staging = {}
    extract_accounts(
        fetcher=Fetcher(), accounts=[ACCOUNT, ACCOUNT_B],
        window_start=date(2026, 8, 1), window_end=date(2026, 8, 26),
        run_id=RUN_ID, loaded_at=NOW, staging=staging, families=("A",),
    )
    assert len(staging) == 3
    for (table, day), spool in staging.items():
        assert isinstance(spool, RowSpool)
        assert day == date(2026, 8, 26)
        # A dateless fact row is staged and counted, so the loader can
        # reject it by name instead of extraction dropping it silently.
        assert len(spool) == 6
        assert spool.null_date_count == 2
        assert spool.max_day == date(2026, 8, 21)
        assert spool.file.fileno() >= 0
        assert {row["date"] for row in spool} == {"2026-08-20", "2026-08-21", None}
        spool.close()
        assert spool.file.closed


def test_row_adapter_yields_before_reading_next_source_row():
    from pmax_pack.extract import iter_report_rows

    def rows():
        yield {"account_id": ACCOUNT}
        raise RuntimeError("second row requested")

    converted = iter_report_rows(rows(), RUN_ID, NOW, QUERY_HASH)
    assert next(converted)["account_id"] == int(ACCOUNT)
    with pytest.raises(RuntimeError, match="second row requested"):
        next(converted)


def test_query_failure_closes_all_worker_spools_without_publishing_staging(monkeypatch):
    from pmax_pack import extract

    created = []
    original = extract.RowSpool

    def tracked_spool():
        spool = original()
        created.append(spool)
        return spool

    monkeypatch.setattr(extract, "RowSpool", tracked_spool)
    staging = {}
    with pytest.raises(AccountExtractionError):
        extract.extract_accounts(
            fetcher=FakeFetcher(fail_account=ACCOUNT_B),
            accounts=[ACCOUNT, ACCOUNT_B],
            window_start=date(2026, 8, 1), window_end=date(2026, 8, 26),
            run_id=RUN_ID, loaded_at=NOW, staging=staging,
        )
    assert staging == {}
    assert created
    assert all(spool.file.closed for spool in created)


def test_backfill_can_skip_trailing_family_d_in_run_mode(monkeypatch):
    seen = []
    monkeypatch.setattr(
        "pmax_pack.extract.extract_accounts",
        lambda **kwargs: seen.append(tuple(kwargs["families"])),
    )
    run_backfill(
        config=parse_config(_valid_raw(start_date="2026-08-01")),
        run_date=date(2026, 8, 26), ledger=ChunkLedger(),
        fetcher=object(), bq_client=RecordingBQ(), accounts=[ACCOUNT],
        run_id=RUN_ID, loaded_at=NOW, include_entities=False,
    )
    assert seen == [FACT_FAMILIES]


@pytest.mark.parametrize("failure", ["before_commit", "after_commit"])
def test_backfill_failed_commit_boundary_retries_without_duplicates(monkeypatch, failure):
    from fakes import SwapRunningBQ as TransactionBQ

    client = TransactionBQ()
    target = "example-project.pmax_raw.volume_campaign"
    cfg = parse_config(_valid_raw(start_date="2026-08-01"))

    class FailingLedger(ChunkLedger):
        fail_checkpoint = failure == "after_commit"

        def checkpoint_done(self, *args, **kwargs):
            assert len(client.data[target]) == 1
            if self.fail_checkpoint:
                raise RuntimeError("injected after COMMIT before checkpoint")
            super().checkpoint_done(*args, **kwargs)

    ledger = FailingLedger(pending={ACCOUNT: ["2026-08"]})

    def fake_extract(**kwargs):
        stage_rows(
            kwargs["staging"], "volume_campaign", kwargs["window_end"],
            report_to_rows(
                [_volume_row(ACCOUNT, "2026-08-01", 3)], RUN_ID, NOW, QUERY_HASH
            ),
        )

    monkeypatch.setattr("pmax_pack.extract.extract_accounts", fake_extract)
    client.fail_before_commit = failure == "before_commit"
    args = dict(
        config=cfg, run_date=date(2026, 8, 26), ledger=ledger,
        fetcher=object(), bq_client=client, accounts=[ACCOUNT],
        run_id=RUN_ID, loaded_at=NOW, include_entities=False,
    )
    with pytest.raises(RuntimeError, match="COMMIT"):
        run_backfill(**args)
    assert ledger.done == []
    assert len(client.data.get(target, [])) == (failure == "after_commit")
    client.fail_before_commit = False
    ledger.fail_checkpoint = False
    assert run_backfill(**args) == 2
    assert len(client.data[target]) == 1
    assert client.data[target][0]["conversions"] == 3
    assert len(ledger.done) == 3
    assert len(client.loads) == len(client.queries) == 2
    for job in client.loads + client.queries:
        assert job["job_config"].labels == {
            "app": "pmax", "env": "prod", "run_id": RUN_ID, "stage": "backfill",
        }


def test_two_chunk_backfill_swaps_each_chunk_bounds_and_preserves_prior_rows(monkeypatch):
    from fakes import SwapRunningBQ as TransactionBQ

    client = TransactionBQ()
    target = "example-project.pmax_raw.volume_campaign"
    cfg = parse_config(_valid_raw(start_date="2026-06-01"))
    run_date = date(2026, 7, 26)
    ledger = ChunkLedger(pending={ACCOUNT: ["2026-06", "2026-07"]})

    def fake_extract(**kwargs):
        start, end = kwargs["window_start"], kwargs["window_end"]
        if tuple(kwargs["families"]) == ("D",):
            stage_rows(
                kwargs["staging"], "entities_customer", end,
                [{"account_id": int(ACCOUNT), "snapshot_date": end.isoformat()}],
            )
        else:
            stage_rows(
                kwargs["staging"], "volume_campaign", end,
                report_to_rows(
                    [_volume_row(ACCOUNT, day.isoformat(), 3) for day in (start, end)],
                    RUN_ID, NOW, QUERY_HASH,
                ),
            )

    monkeypatch.setattr("pmax_pack.extract.extract_accounts", fake_extract)
    assert run_backfill(
        config=cfg, run_date=run_date, ledger=ledger, fetcher=object(),
        bq_client=client, accounts=[ACCOUNT], run_id=RUN_ID, loaded_at=NOW,
    ) == 5
    assert len(client.queries) == 2
    for query, chunk in zip(client.queries, ("2026-06", "2026-07")):
        params = {p.name: p.value for p in query["job_config"].query_parameters}
        start, end = chunk_bounds(chunk, cfg.start_date, run_date)
        assert params["window_start"] == start
        assert params["window_end"] == end
    assert {str(row["date"]) for row in client.data[target]} == {
        "2026-06-01", "2026-06-30", "2026-07-01", "2026-07-26",
    }
    assert len(client.data[target]) == 4
    assert len(ledger.done) == 6
    assert len(client.loads) == 3
    for job in client.loads + client.queries:
        assert job["job_config"].labels["stage"] == "backfill"


def test_stale_generation_lease_blocks_backfill_swap(monkeypatch):
    from fakes import FakeStorageClient
    from google.api_core.exceptions import PreconditionFailed
    from pmax_pack.ledger import Lease

    store = {}
    storage = FakeStorageClient(store)
    lease = Lease(storage, "report-bucket", "lease.json")
    assert lease.acquire(RUN_ID, "first_run", NOW)
    blob = storage.bucket("report-bucket").blob("lease.json")
    blob.upload_from_string("{}", if_generation_match=lease.generation)
    client = RecordingBQ()
    ledger = ChunkLedger(pending={ACCOUNT: ["2026-08"]})

    def fake_extract(**kwargs):
        stage_rows(
            kwargs["staging"], "volume_campaign", kwargs["window_end"],
            report_to_rows(
                [_volume_row(ACCOUNT, "2026-08-01", 3)], RUN_ID, NOW, QUERY_HASH
            ),
        )

    monkeypatch.setattr("pmax_pack.extract.extract_accounts", fake_extract)
    with pytest.raises(PreconditionFailed):
        run_backfill(
            config=parse_config(_valid_raw(start_date="2026-08-01")),
            run_date=date(2026, 8, 26), ledger=ledger,
            fetcher=object(), bq_client=client, accounts=[ACCOUNT],
            run_id=RUN_ID, loaded_at=NOW, include_entities=False,
            lease=lease, now_fn=lambda: NOW,
        )
    assert len(client.loads) == 1
    assert client.queries == []
    assert ledger.done == []


def test_window_backfill_plan_is_empty_and_never_reads_checkpoints():
    config = parse_config(_valid_raw(storage="window"), run_date=NOW.date())
    ledger = ChunkLedger()
    plan = backfill_plan(config, NOW.date(), ledger)
    assert plan.chunks == plan.pending == []
    assert plan.pending_by_account == {}
    assert ledger.pending_calls == []


@pytest.mark.parametrize("storage", ["window", "incremental"])
def test_backfill_stage_records_actual_pending_counts(monkeypatch, bq_client, storage):
    from pmax_pack.pipeline import bind_backfill_stage
    from types import SimpleNamespace
    config = parse_config(_valid_raw(storage=storage, start_date="2026-07-01"), run_date=NOW.date())
    ledger = Ledger(bq_client, "example-project", "pmax_ops")
    def fake_backfill(**kwargs):
        bq_client.query_rows = [
            {"chunk": chunk, "family": family, "checkpoint_hash": "fixture-hash"}
            for chunk in ("2026-07", "2026-08") for family in FACT_FAMILIES
        ]
        return 4 if storage == "incremental" else 0
    monkeypatch.setattr("pmax_pack.extract.run_backfill", fake_backfill)
    stage = bind_backfill_stage(
        config=config, ledger=ledger, fetcher=object(), bq_client=bq_client,
        loaded_at_fn=lambda: NOW, lease=None, now_fn=lambda: NOW,
    )
    detail = stage.fn(SimpleNamespace(
        as_of=NOW.date(), accounts_resolved=[ACCOUNT], run_id=RUN_ID,
        checkpoint_hash="fixture-hash", mode="run",
    ))
    assert detail == {"load_path_jobs": 4 if storage == "incremental" else 0,
                      "plan_accounts": [ACCOUNT],
                      "pending_before": 2 if storage == "incremental" else 0,
                      "pending_after": 0, "rejected_rows": {}}


def test_reset_chunk_is_relanded_without_touching_neighbours(monkeypatch):
    from fakes import CheckpointBQ
    from fakes import SwapRunningBQ as TransactionBQ
    config = parse_config(_valid_raw(start_date="2026-06-01"), run_date=NOW.date())
    ledger = Ledger(CheckpointBQ(), "example-project", "pmax_ops", now_fn=lambda: NOW)
    for chunk in ("2026-06", "2026-07", "2026-08"):
        for family in FACT_FAMILIES:
            ledger.checkpoint_done(ACCOUNT, chunk, family, checkpoint_hash_for(config), "prior")
    ledger.reset_checkpoint(ACCOUNT, "2026-07", "reset-run")
    plan = backfill_plan(config, NOW.date(), ledger)
    assert plan.pending == ["2026-07"]
    client = TransactionBQ()
    target = "example-project.pmax_raw.volume_campaign"
    client.data[target] = [
        _volume_row(ACCOUNT, day, 99) for day in ("2026-06-30", "2026-07-01", "2026-08-01")
    ]
    def extract_chunk(**kwargs):
        assert kwargs["window_start"] == date(2026, 7, 1)
        assert kwargs["window_end"] == date(2026, 7, 31)
        stage_rows(kwargs["staging"], "volume_campaign", date(2026, 7, 31),
                   report_to_rows([_volume_row(ACCOUNT, "2026-07-01", 3)], RUN_ID, NOW, QUERY_HASH))
    monkeypatch.setattr("pmax_pack.extract.extract_accounts", extract_chunk)
    run_backfill(
        config=config, run_date=NOW.date(), ledger=ledger, fetcher=object(),
        bq_client=client, accounts=[ACCOUNT], run_id=RUN_ID, loaded_at=NOW,
        plan=plan, include_entities=False,
    )
    assert {row["date"]: row["conversions"] for row in client.data[target]} == {
        "2026-06-30": 99, "2026-07-01": 3, "2026-08-01": 99,
    }
    assert backfill_plan(config, NOW.date(), ledger).pending == []


def test_window_backfill_snapshots_entities_once_without_fact_chunks(monkeypatch):
    config = parse_config(_valid_raw(storage="window"), run_date=NOW.date())
    events = []
    monkeypatch.setattr("pmax_pack.loader.sweep_landing_tables", lambda *a, **k: events.append("sweep"))
    def extract(**kwargs):
        events.append("extract")
        assert kwargs["families"] == ("D",)
        assert kwargs["snapshot_date"] == NOW.date()
        assert kwargs["window_start"] == kwargs["window_end"] == NOW.date()
    monkeypatch.setattr("pmax_pack.extract.extract_accounts", extract)
    monkeypatch.setattr("pmax_pack.loader.flush_staged", lambda *a, **k: events.append("flush") or 1)
    assert run_backfill(
        config=config, run_date=NOW.date(), ledger=object(), fetcher=object(),
        bq_client=object(), accounts=[ACCOUNT], run_id=RUN_ID, loaded_at=NOW,
    ) == 1
    assert events == ["sweep", "extract", "flush"]


def test_backfill_checkpoint_is_stamped_at_completion_not_stage_start(monkeypatch):
    """A checkpoint records when its chunk finished, not when the stage began."""
    cfg = parse_config(_valid_raw(start_date="2026-06-01"))
    stamps: list[Any] = []

    class StampingLedger(ChunkLedger):
        def checkpoint_done(self, account_id, chunk, family, checkpoint_hash,
                            run_id, now=None):
            stamps.append(now)
            super().checkpoint_done(
                account_id, chunk, family, checkpoint_hash, run_id, now=now,
            )

    ledger = StampingLedger(pending={ACCOUNT: ["2026-08"]})
    monkeypatch.setattr("pmax_pack.extract.extract_accounts", lambda **kwargs: None)
    finished = NOW + timedelta(hours=3)
    run_backfill(
        config=cfg,
        run_date=date(2026, 8, 26),
        ledger=ledger,
        fetcher=object(),
        bq_client=RecordingBQ(),
        accounts=[ACCOUNT],
        run_id=RUN_ID,
        loaded_at=NOW,
        families=FACT_FAMILIES,
        now_fn=lambda: finished,
    )
    assert stamps
    assert all(stamp == finished for stamp in stamps)


def test_signal_fixture_rows_reach_raw_with_an_empty_audience_as_null():
    """The API returns one signal per row, the unset field as "".

    The adapter maps an empty audience to NULL, so a search-theme row never
    reaches the audience count; an empty search theme stays as returned.
    """
    import json

    raw = json.loads(
        (Path(__file__).parents[1] / "fixtures" / "gaql" / "entities_asset_group_signal.json")
        .read_text(encoding="utf-8")
    )
    assert sorted((row["audience"] == "", row["search_theme"] == "") for row in raw) == [
        (False, True), (True, False),
    ]
    rows = report_to_rows(raw, RUN_ID, NOW, QUERY_HASH)
    theme = next(row for row in rows if row["search_theme"])
    audience = next(row for row in rows if row["audience"])
    assert theme["audience"] is None
    assert audience["search_theme"] == ""
    assert audience["audience"].startswith("Audience ")


def test_run_terminated_does_not_join_running_extraction_streams(monkeypatch):
    """SIGTERM during extraction leaves a stalled stream behind instead of
    joining it, so the exit row and the lease release fit the grace period."""
    import threading
    import time

    from pmax_pack.extract import extract_accounts
    from pmax_pack.runner import RunTerminated

    release = threading.Event()
    stalled = threading.Event()
    first = QUERY_FAMILIES["A"][0]

    def fetch(fetcher, sql, account, macros, **kwargs):
        if sql == first:
            stalled.set()
            release.wait(timeout=30)
            return []
        stalled.wait(timeout=10)
        raise RunTerminated("terminated by SIGTERM (cancel or task timeout)")

    import pmax_pack.extract as extract_module

    closed: list = []

    class RecordingSpool(extract_module.RowSpool):
        def close(self):
            closed.append(self)
            super().close()

    monkeypatch.setattr("pmax_pack.extract.RowSpool", RecordingSpool)
    monkeypatch.setattr("pmax_pack.extract.load_query", lambda name: name)
    monkeypatch.setattr("pmax_pack.extract.fetch_family", fetch)
    monkeypatch.setattr("pmax_pack.extract.worker_fetcher", lambda fetcher: fetcher)
    staging: dict = {}
    began = time.monotonic()
    try:
        with pytest.raises(RunTerminated):
            extract_accounts(
                fetcher=object(), accounts=[ACCOUNT], window_start=date(2026, 8, 1),
                window_end=date(2026, 8, 26), run_id=RUN_ID, loaded_at=NOW,
                staging=staging, families=("A",),
            )
        assert time.monotonic() - began < 5
        assert not release.is_set()
        assert staging == {}
        # No spool is closed under a worker that may still write.
        assert closed == []
    finally:
        release.set()


def test_one_asset_link_query_lands_both_tables_with_their_old_rows():
    """The asset and asset-group-asset tables come from one Google Ads
    call; each spool holds exactly the columns and values the two former
    queries produced for the same links. The link table also gets the policy
    summary and the collected marker; the asset table gets none of them."""
    from pmax_pack.extract import (
        close_staging, extract_accounts, iter_report_rows, load_query, query_tables,
    )
    from pmax_pack.schema import RAW_TABLES

    link = {"account_id": ACCOUNT, "campaign_id": "11", "asset_group_id": "22",
            "asset_id": "33"}
    links = [
        {**link, "field_type": "HEADLINE", "status": "ENABLED",
         "primary_status": "ELIGIBLE", "primary_status_reasons": ["NONE"],
         "source": "ADVERTISER", "asset_name": "", "asset_type": "TEXT",
         "orientation": "UNSPECIFIED", "text": "Hello", "image_url": "",
         "image_height_pixels": "", "image_width_pixels": "", "video_id": "",
         "video_title": "", "policy_approval_status": "APPROVED_LIMITED",
         "policy_review_status": "REVIEWED",
         "policy_topic_entries": [{"topic": "TRADEMARKS", "type": "LIMITED"}]},
        {**link, "asset_id": "34", "field_type": "MARKETING_IMAGE",
         "status": "ENABLED", "primary_status": "ELIGIBLE",
         "primary_status_reasons": [], "source": "ADVERTISER",
         "asset_name": "img", "asset_type": "IMAGE", "orientation": "LANDSCAPE",
         "text": "", "image_url": "https://example.invalid/a.png",
         "image_height_pixels": "628", "image_width_pixels": "1200",
         "video_id": "", "video_title": "", "policy_approval_status": None,
         "policy_review_status": None, "policy_topic_entries": []},
    ]
    merged = load_query("entities_asset_group_asset")
    calls = []

    class Fetcher:
        def fetch(self, query, **kwargs):
            calls.append(query)
            return FakeReport([dict(row) for row in links] if query == merged else [])

    staging = {}
    extract_accounts(
        fetcher=Fetcher(), accounts=[ACCOUNT], window_start=date(2026, 8, 1),
        window_end=date(2026, 8, 26), run_id=RUN_ID, loaded_at=NOW,
        staging=staging, families=("D",), snapshot_date=date(2026, 8, 26),
    )
    assert calls.count(merged) == 1
    assert query_tables("entities_asset_group_asset") == (
        "entities_asset_group_asset", "entities_asset",
    )
    full = list(iter_report_rows(links, RUN_ID, NOW, "h"))
    for table in ("entities_asset_group_asset", "entities_asset"):
        columns = {field.name for field in RAW_TABLES[table].fields}
        landed = list(staging[(table, date(2026, 8, 26))])
        assert [set(row) for row in landed] == [columns, columns]
        for row, source in zip(landed, full):
            for key in columns - {"query_hash", "snapshot_date", "policy_summary_collected"}:
                assert row[key] == source[key], (table, key)
            assert row["snapshot_date"] == "2026-08-26"
            if table == "entities_asset_group_asset":
                assert row["policy_summary_collected"] is True
    policy = {"policy_approval_status", "policy_review_status", "policy_topic_entries",
              "policy_summary_collected"}
    assert policy <= {field.name for field in RAW_TABLES["entities_asset_group_asset"].fields}
    assert not policy & {field.name for field in RAW_TABLES["entities_asset"].fields}
    close_staging(staging)


def test_the_backfill_never_fetches_family_e(monkeypatch):
    """Family E is fetched only by the night's own landing: the monthly
    backfill refuses it, and an existing ledger with nothing pending fetches
    nothing and writes no family E checkpoint."""
    cfg = parse_config(_valid_raw(start_date="2026-06-01"))
    ledger = ChunkLedger(pending={ACCOUNT: []})
    common = dict(config=cfg, run_date=date(2026, 8, 26), ledger=ledger, fetcher=object(),
                  bq_client=RecordingBQ(), accounts=[ACCOUNT], run_id=RUN_ID, loaded_at=NOW,
                  checkpoint_hash="precomputed", now_fn=lambda: NOW, include_entities=False)
    with pytest.raises(ValueError, match="never fetches family E"):
        run_backfill(families=(*FACT_FAMILIES, "E"), **common)
    fetched: list = []
    monkeypatch.setattr("pmax_pack.extract.extract_accounts",
                        lambda **kwargs: fetched.append(kwargs["families"]))
    run_backfill(families=FACT_FAMILIES, **common)
    assert fetched == []
    assert backfill_plan(cfg, date(2026, 8, 26), ledger).pending == []
    assert not [done for done in ledger.done if done[2] == "E"]


def test_the_country_list_carries_the_account_of_each_request():
    """A family D query with a contract: no account field in the answer, the
    account each request went to on every row, and an undeclared column fails."""
    from pmax_pack.extract import extract_accounts, load_query

    geo = load_query("entities_geo_target_country")
    answers = {ACCOUNT: [{"country_criterion_id": 2276, "country_name": "Germany",
                          "country_code": "DE", "target_type": "Country", "status": "ENABLED"}],
               ACCOUNT_B: [{"country_criterion_id": 2756, "country_name": "Schweiz",
                            "country_code": "CH", "target_type": "Country", "status": "ENABLED"}]}

    class Fetcher:
        def fetch(self, query, customer_ids=None, args=None, **kwargs):
            account = customer_ids if isinstance(customer_ids, str) else customer_ids[0]
            return FakeReport([dict(r) for r in answers[str(account)]] if query == geo else [])

    staging: dict = {}
    extract_accounts(
        fetcher=Fetcher(), accounts=[ACCOUNT, ACCOUNT_B], window_start=date(2026, 8, 1),
        window_end=date(2026, 8, 25), run_id=RUN_ID, loaded_at=NOW, staging=staging,
        families=("D",),
    )
    try:
        (spool,) = [s for (table, _), s in staging.items() if table == "entities_geo_target_country"]
        rows = sorted(spool, key=lambda row: row["account_id"])
    finally:
        for spool in staging.values():
            spool.close()
    assert [(r["account_id"], r["country_criterion_id"], r["snapshot_date"]) for r in rows] == [
        (int(ACCOUNT), 2276, "2026-08-25"), (int(ACCOUNT_B), 2756, "2026-08-25")]
    answers[ACCOUNT][0]["customer_id"] = 1
    with pytest.raises(AccountExtractionError, match="undeclared column"):
        extract_accounts(
            fetcher=Fetcher(), accounts=[ACCOUNT], window_start=date(2026, 8, 1),
            window_end=date(2026, 8, 25), run_id=RUN_ID, loaded_at=NOW, staging={},
            families=("D",),
        )


def test_the_product_contract_takes_the_account_of_the_request_and_keeps_google_values():
    """No account field in the product answer: every row carries the account
    the request went to. The item id stays text, an unset brand stays NULL, an
    empty brand stays empty, the channel keeps the name Google returned, and
    another channel type than Performance Max fails the extract."""
    from pmax_pack.extract import CONTRACTS, ExtractionContractError, contract_rows

    base = {"campaign_id": 10, "advertising_channel_type": "PERFORMANCE_MAX",
            "date": "2026-08-20", "ad_network_type": "SEARCH", "product_merchant_id": 500,
            "product_channel": "UNSPECIFIED", "product_language": "languageConstants/1001",
            "product_feed_label": "DE", "product_title": "Title", "product_type_l1": None,
            "product_type_l2": None, "product_type_l3": None, "product_type_l4": None,
            "product_type_l5": None, "impressions": 4, "clicks": 0, "cost_micros": 0,
            "conversions": None, "conversions_value": None, "all_conversions": None,
            "all_conversions_value": None}
    answer = [{**base, "product_item_id": "00123", "product_brand": None},
              {**base, "product_item_id": "SKU-42A", "product_brand": ""}]
    contract = CONTRACTS["breakdown_product"]
    rows = [r["breakdown_product"] for r in contract_rows(
        FakeReport(answer), "breakdown_product", contract, account=ACCOUNT, run_id=RUN_ID,
        loaded_at=NOW, query_hash="h", chunk=(date(2026, 8, 1), date(2026, 8, 25)))]
    assert [(r["account_id"], r["product_item_id"], r["product_brand"]) for r in rows] == [
        (int(ACCOUNT), "00123", None), (int(ACCOUNT), "SKU-42A", "")]
    assert {r["product_channel"] for r in rows} == {"UNSPECIFIED"}
    assert (rows[0]["clicks"], rows[0]["cost_micros"], rows[0]["conversions"]) == (0, 0, None)
    assert "advertising_channel_type" not in rows[0]
    with pytest.raises(ExtractionContractError, match="advertising_channel_type is 'SHOPPING'"):
        list(contract_rows(
            FakeReport([{**answer[0], "advertising_channel_type": "SHOPPING"}]),
            "breakdown_product", contract, account=ACCOUNT, run_id=RUN_ID, loaded_at=NOW,
            query_hash="h"))


@pytest.mark.parametrize("answer, message", [
    (None, "entities_asset_group_asset: no answer for account"),
    ("surplus", "a row of 22 values under 21 column names"),
    ("fraction", "asset_id: not an integer: 7.5"),
    ("no group", "entities_asset_group_asset: row without asset_group_id"),
], ids=["no answer", "a surplus value", "a fractional asset id", "no asset group"])
def test_a_split_answer_google_could_not_have_sent_stops_the_run(answer, message):
    """The asset and link split stages two tables from one answer. No answer
    would stage no asset and no link, a surplus value would be dropped, a
    fractional id stored truncated and a link without its group as group 0."""
    from fakes import full_answer_row
    from pmax_pack.extract import extract_accounts, load_query

    row = full_answer_row("entities_asset_group_asset", ACCOUNT, "2026-08-20")
    report: Any = None
    if answer == "surplus":
        report = SimpleNamespace(column_names=list(row), results=[[*row.values(), "extra"]])
    elif answer == "fraction":
        report = FakeReport([dict(row, asset_id=7.5)])
    elif answer == "no group":
        report = FakeReport([dict(row, asset_group_id=None)])
    link_query = load_query("entities_asset_group_asset")

    class Fetcher:
        def fetch(self, query, **kwargs):
            return report if query == link_query else FakeReport([])

    staging: dict = {}
    with pytest.raises(Exception, match=re.escape(message)):
        extract_accounts(fetcher=Fetcher(), accounts=[ACCOUNT], window_start=date(2026, 8, 1),
                         window_end=date(2026, 8, 20), run_id=RUN_ID, loaded_at=NOW,
                         staging=staging, families=("D",))
    for spool in staging.values():
        spool.close()


@pytest.mark.parametrize("change, message", [
    ("drop", "row without column(s) policy_approval_status, policy_review_status, policy_topic_entries"),
    ("extra", "undeclared column(s) stray"),
    ("account", "row of account"),
], ids=["policy columns missing", "a stray column", "another account"])
def test_a_split_answer_is_checked_against_both_tables_before_it_is_projected(change, message):
    """The link query lands in two raw tables. A row without the policy
    columns would be stored with the marker saying they were asked for, and
    a stray column would be dropped by the projection."""
    from fakes import full_answer_row
    from pmax_pack.extract import extract_accounts, load_query

    row = full_answer_row("entities_asset_group_asset", ACCOUNT, "2026-08-20")
    if change == "drop":
        for column in ("policy_approval_status", "policy_review_status", "policy_topic_entries"):
            del row[column]
    elif change == "extra":
        row["stray"] = 1
    else:
        row["account_id"] = int(ACCOUNT_B)
    link_query = load_query("entities_asset_group_asset")

    class Fetcher:
        def fetch(self, query, **kwargs):
            return FakeReport([dict(row)] if query == link_query else [])

    staging: dict = {}
    with pytest.raises(Exception, match=re.escape(message)):
        extract_accounts(fetcher=Fetcher(), accounts=[ACCOUNT], window_start=date(2026, 8, 1),
                         window_end=date(2026, 8, 20), run_id=RUN_ID, loaded_at=NOW,
                         staging=staging, families=("D",))
    for spool in staging.values():
        spool.close()
