"""Ledger, ops schema, lease, and checkpoint tests. Proof-first for U11-fix."""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest
from google.api_core.exceptions import NotFound, PreconditionFailed

from fakes import CheckpointBQ
from sql.harness import DuckDBQueryClient
from pmax_pack.ledger import LEASE_BUDGET, Ledger, Lease
from pmax_pack.redact import redact
from pmax_pack.schema import OBSERVATION_TABLE, OPS_TABLES, TableSpec

CANARY_REFRESH = "1/" + "/0canaryCANARY0canaryCANARY0000"
NOW = datetime(2026, 8, 26, 12, 0, 0, tzinfo=timezone.utc)
ACCOUNT = "1234567890"
PROJECT = "example-project"
FAMILIES = ("A", "B", "C", "D")


def _REFRESH_LINE() -> str:
    return "refresh" + "_token: " + CANARY_REFRESH


def _ledger(bq_client, **kwargs) -> Ledger:
    kwargs.setdefault("now_fn", lambda: NOW)
    return Ledger(bq_client, PROJECT, "pmax_ops", **kwargs)


def _params(job_config) -> dict:
    return {p.name: p.value for p in job_config.query_parameters}


# --- schema ---


def test_ops_tables_cover_required_names_and_partitioning():
    expected = {
        "runs",
        "stages",
        "load_checkpoints",
        "assertion_results",
        "schema_version",
        "first_snapshot",
        "lease_events",
    }
    assert set(OPS_TABLES) == expected
    for name, spec in OPS_TABLES.items():
        assert isinstance(spec, TableSpec)
        assert spec.name == name
        assert spec.dataset_key == "ops"
        assert spec.partition_type == "DAY"
        assert spec.partition_field
        assert spec.clustering_fields
        assert spec.fields


def test_ops_google_ads_ids_are_int64_and_placeholders_exist():
    runs = OPS_TABLES["runs"]
    by_name = {f.name: f for f in runs.fields}
    assert by_name["accounts_configured"].field_type in {"INT64", "INTEGER"}
    assert by_name["accounts_configured"].mode == "REPEATED"
    assert by_name["accounts_resolved"].field_type in {"INT64", "INTEGER"}
    stages = OPS_TABLES["stages"]
    stage_fields = {f.name: f for f in stages.fields}
    assert stage_fields["account_id"].field_type in {"INT64", "INTEGER"}
    ck = {f.name: f for f in OPS_TABLES["load_checkpoints"].fields}
    assert ck["account_id"].field_type in {"INT64", "INTEGER"}
    snap = {f.name: f for f in OPS_TABLES["first_snapshot"].fields}
    assert snap["account_id"].field_type in {"INT64", "INTEGER"}
    assert OBSERVATION_TABLE is not None
    assert OBSERVATION_TABLE.name == "raw_observations"
    assert OBSERVATION_TABLE.partition_field == "observed_date"
    assert OBSERVATION_TABLE.dataset_key == "raw"
    assert OPS_TABLES["runs"].clustering_fields == ["run_id"]
    assert OPS_TABLES["load_checkpoints"].clustering_fields == ["account_id"]
    assert OPS_TABLES["first_snapshot"].clustering_fields == ["account_id"]


def test_runs_and_stages_are_event_tables_on_event_ts():
    assert OPS_TABLES["runs"].partition_field == "event_ts"
    assert OPS_TABLES["stages"].partition_field == "event_ts"
    assert OPS_TABLES["assertion_results"].partition_field == "event_ts"
    run_names = [f.name for f in OPS_TABLES["runs"].fields]
    assert "event" in run_names
    assert "status" in run_names
    assert "error" in run_names
    assert "report_uri" in run_names


def test_lease_events_table_spec_is_append_only_day_partitioned():
    spec = OPS_TABLES["lease_events"]
    assert spec.partition_field == "event_ts"
    assert spec.partition_type == "DAY"
    assert spec.clustering_fields == ["run_id"]
    names = [f.name for f in spec.fields]
    assert names == [
        "run_id",
        "event",
        "holder",
        "mode",
        "expires_at",
        "generation",
        "prior_run_id",
        "event_ts",
    ]
    by_name = {f.name: f for f in spec.fields}
    assert by_name["prior_run_id"].mode == "NULLABLE"
    assert by_name["generation"].field_type in {"INT64", "INTEGER"}
    assert by_name["event_ts"].mode == "REQUIRED"


# --- streaming inserts ---


def test_run_started_streams_running_row(bq_client):
    ledger = _ledger(bq_client)
    ledger.run_started(
        run_id="r1",
        mode="run",
        as_of_date=date(2026, 8, 26),
        accounts_configured=[ACCOUNT],
        accounts_resolved=[ACCOUNT],
        window_start=date(2026, 5, 28),
        window_end=date(2026, 8, 26),
        image_digest="sha256:abc",
        credential_fingerprint="deadbeef0123",
        checkpoint_hash="hash1",
        now=NOW,
    )
    assert len(bq_client.inserts) == 1
    table, rows = bq_client.inserts[0]
    assert table == f"{PROJECT}.pmax_ops.runs"
    row = rows[0]
    assert row["run_id"] == "r1"
    assert row["event"] == "STARTED"
    assert row["status"] == "RUNNING"
    assert row["mode"] == "run"
    assert row["accounts_configured"] == [1234567890]
    assert row["accounts_resolved"] == [1234567890]
    assert "INSERT" not in "".join(bq_client.queries).upper()


def test_run_exited_failed_redacts_canary_in_error(bq_client):
    ledger = _ledger(bq_client)
    ledger.run_exited(
        run_id="r1",
        mode="run",
        status="FAILED",
        as_of_date=date(2026, 8, 26),
        accounts_configured=[ACCOUNT],
        accounts_resolved=[ACCOUNT],
        window_start=date(2026, 5, 28),
        window_end=date(2026, 8, 26),
        image_digest="sha256:abc",
        credential_fingerprint="deadbeef0123",
        checkpoint_hash="hash1",
        stage_reached="extract",
        error=f"ads client boom {_REFRESH_LINE()}",
        report_uri=None,
        now=NOW,
    )
    row = bq_client.inserts[0][1][0]
    assert row["event"] == "EXITED"
    assert row["status"] == "FAILED"
    assert row["stage_reached"] == "extract"
    assert CANARY_REFRESH not in row["error"]
    assert "<redacted:refresh_token>" in row["error"]
    assert row["error"] == redact(f"ads client boom {_REFRESH_LINE()}")


def test_insert_rows_json_errors_raise(bq_client):
    bq_client.insert_errors = [{"index": 0, "errors": [{"reason": "invalid"}]}]
    ledger = Ledger(bq_client, PROJECT, "pmax_ops", now_fn=lambda: NOW)
    with pytest.raises(RuntimeError, match="streaming insert failed"):
        ledger.stage_started("r1", "extract", account_id=None, now=NOW)


def test_checkpoint_done_streams_load_checkpoints_row(bq_client):
    ledger = _ledger(bq_client)
    ledger.checkpoint_done(
        account_id=ACCOUNT,
        chunk="2026-06",
        family="A",
        checkpoint_hash="hash1",
        run_id="r1",
        now=NOW,
    )
    table, rows = bq_client.inserts[0]
    assert table.endswith(".load_checkpoints")
    assert rows[0]["chunk"] == "2026-06"
    assert rows[0]["family"] == "A"
    assert rows[0]["account_id"] == 1234567890
    assert rows[0]["checkpoint_hash"] == "hash1"


def test_set_first_snapshot_writes_once_and_skips_update(bq_client):
    ledger = _ledger(bq_client)
    bq_client.query_rows = []
    ledger.set_first_snapshot(ACCOUNT, date(2026, 8, 1), "r1", now=NOW)
    assert len(bq_client.inserts) == 1
    assert bq_client.inserts[0][0].endswith(".first_snapshot")
    bq_client.query_rows = [
        {
            "account_id": 1234567890,
            "first_snapshot_date": date(2026, 8, 1),
            "run_id": "r1",
        }
    ]
    ledger.set_first_snapshot(ACCOUNT, date(2026, 8, 2), "r2", now=NOW)
    assert len(bq_client.inserts) == 1


def test_assertion_result_streams_hard_soft(bq_client):
    ledger = _ledger(bq_client)
    ledger.assertion_result(
        run_id="r1",
        assertion="empty_required_table",
        severity="HARD",
        passed=False,
        observed=0,
        expected=">0",
        detail="pmax_marts.mart_campaign empty",
        now=NOW,
    )
    row = bq_client.inserts[0][1][0]
    assert row["severity"] == "HARD"
    assert row["passed"] is False


def test_assertion_results_share_one_streaming_insert(bq_client):
    """One insert, each row with its own values; the event times step
    in the order given, so a reader that sorts by event time and then by name
    lists the checks in manifest order."""
    ledger = _ledger(bq_client)
    ledger.assertion_results("r1", [], now=NOW)
    assert bq_client.inserts == []
    ledger.assertion_results("r1", [
        {"assertion": "z_first", "severity": "HARD", "passed": True,
         "observed": 0, "expected": 0, "detail": None},
        {"assertion": "a_second", "severity": "SOFT", "passed": False,
         "observed": 3, "expected": None, "detail": "three rows"},
    ], now=NOW)
    assert len(bq_client.inserts) == 1
    rows = bq_client.inserts[0][1]
    assert [(r["assertion"], r["severity"], r["passed"], r["observed"],
             r["expected"], r["detail"]) for r in rows] == [
        ("z_first", "HARD", True, "0", "0", None),
        ("a_second", "SOFT", False, "3", None, "three rows"),
    ]
    by_reader = sorted(rows, key=lambda r: (r["event_ts"], r["assertion"]))
    assert [r["assertion"] for r in by_reader] == ["z_first", "a_second"]
    first, second = (datetime.fromisoformat(r["event_ts"]) for r in rows)
    assert second - first == timedelta(microseconds=1)
    assert {r["run_id"] for r in rows} == {"r1"}


def test_central_insert_redacts_free_text_canaries(bq_client):
    ledger = _ledger(bq_client)
    planted = _REFRESH_LINE()
    ledger.stage_finished(
        "r1",
        "extract",
        "FAILED",
        account_id=None,
        detail=planted,
        error=None,
        now=NOW,
    )
    ledger.assertion_result(
        run_id="r1",
        assertion="recon",
        severity="SOFT",
        passed=False,
        observed=planted,
        expected=planted,
        detail=planted,
        now=NOW,
    )
    ledger.run_exited(
        run_id="r1",
        mode="run",
        status="FAILED",
        as_of_date=date(2026, 8, 26),
        accounts_configured=[ACCOUNT],
        accounts_resolved=[ACCOUNT],
        window_start=date(2026, 5, 28),
        window_end=date(2026, 8, 26),
        image_digest="sha256:abc",
        credential_fingerprint="deadbeef0123",
        checkpoint_hash="hash1",
        stage_reached=planted,
        error=None,
        report_uri=planted,
        now=NOW,
    )
    leaked = []
    for _table, rows in bq_client.inserts:
        for row in rows:
            for key, value in row.items():
                if isinstance(value, str) and CANARY_REFRESH in value:
                    leaked.append((key, value))
    assert leaked == []


def test_lease_event_streams_append_only_row(bq_client):
    ledger = _ledger(bq_client)
    ledger.lease_event(
        run_id="r1",
        event="ACQUIRED",
        holder="pmax-pack",
        mode="run",
        expires_at=NOW + timedelta(hours=7),
        generation=1,
        prior_run_id=None,
        now=NOW,
    )
    table, rows = bq_client.inserts[0]
    assert table.endswith(".lease_events")
    row = rows[0]
    assert row["event"] == "ACQUIRED"
    assert row["run_id"] == "r1"
    assert row["generation"] == 1
    assert row["prior_run_id"] is None


# --- readers ---


def test_unfinished_runs_query_filters_latest_running(bq_client):
    ledger = _ledger(bq_client)
    bq_client.query_rows = [{"run_id": "r9", "status": "RUNNING"}]
    rows = ledger.unfinished_runs()
    assert rows[0]["run_id"] == "r9"
    # Which runs count as unfinished is run in DuckDB in
    # test_unfinished_runs_reads_the_ops_ledger_and_keeps_runs_still_running.
    config = bq_client.job_configs[0]
    import pmax_pack.ledger as ledger_mod

    assert config.maximum_bytes_billed == ledger_mod.DEFAULT_MAXIMUM_BYTES_BILLED
    params = _params(config)
    assert params["lookback_start"] == date(2026, 8, 12)


def test_checkpoint_written_under_different_hash_is_ignored(bq_client):
    ledger = _ledger(bq_client)
    bq_client.query_rows = [
        {
            "chunk": "2026-06",
            "family": "A",
            "checkpoint_hash": "old-hash",
            "completed_at": NOW,
        }
    ]
    pending = ledger.pending_chunks(
        ACCOUNT,
        wall_start=date(2023, 7, 1),
        checkpoint_hash="new-hash",
        configured_chunks=["2026-06", "2026-07"],
        required_families=FAMILIES,
    )
    assert pending == ["2026-06", "2026-07"]


def test_hash_change_with_wall_past_chunk_reports_frozen(bq_client):
    ledger = _ledger(bq_client)
    bq_client.query_rows = [
        {
            "chunk": "2022-01",
            "family": "A",
            "checkpoint_hash": "old-hash",
            "completed_at": NOW,
        },
        {
            "chunk": "2026-06",
            "family": "A",
            "checkpoint_hash": "old-hash",
            "completed_at": NOW,
        },
    ]
    wall = date(2023, 7, 26)
    pending = ledger.pending_chunks(
        ACCOUNT,
        wall_start=wall,
        checkpoint_hash="new-hash",
        configured_chunks=["2022-01", "2026-06"],
        required_families=FAMILIES,
    )
    frozen = ledger.frozen_chunks(
        ACCOUNT,
        wall_start=wall,
        configured_chunks=["2022-01", "2026-06"],
    )
    assert "2022-01" not in pending
    assert "2026-06" in pending
    assert frozen == ["2022-01"]


def test_empty_configured_chunks_returns_empty(bq_client):
    ledger = _ledger(bq_client)
    bq_client.query_rows = [
        {
            "chunk": "2026-06",
            "family": "A",
            "checkpoint_hash": "hash1",
            "completed_at": NOW,
        }
    ]
    assert (
        ledger.pending_chunks(
            ACCOUNT,
            wall_start=date(2023, 1, 1),
            checkpoint_hash="hash1",
            configured_chunks=[],
            required_families=FAMILIES,
        )
        == []
    )
    assert (
        ledger.frozen_chunks(
            ACCOUNT,
            wall_start=date(2023, 1, 1),
            configured_chunks=[],
        )
        == []
    )


def test_pending_partial_family_a_only_leaves_month_pending(bq_client):
    ledger = _ledger(bq_client)
    bq_client.query_rows = [
        {
            "chunk": "2026-06",
            "family": "A",
            "checkpoint_hash": "hash1",
            "completed_at": NOW,
        }
    ]
    pending = ledger.pending_chunks(
        ACCOUNT,
        wall_start=date(2023, 1, 1),
        checkpoint_hash="hash1",
        configured_chunks=["2026-06"],
        required_families=FAMILIES,
    )
    assert pending == ["2026-06"]


def test_pending_all_four_families_same_hash_removes_month(bq_client):
    ledger = _ledger(bq_client)
    bq_client.query_rows = [
        {
            "chunk": "2026-06",
            "family": family,
            "checkpoint_hash": "hash1",
            "completed_at": NOW,
        }
        for family in FAMILIES
    ]
    pending = ledger.pending_chunks(
        ACCOUNT,
        wall_start=date(2023, 1, 1),
        checkpoint_hash="hash1",
        configured_chunks=["2026-06", "2026-07"],
        required_families=FAMILIES,
    )
    assert pending == ["2026-07"]


def test_pending_torn_write_a_b_only_leaves_month_pending(bq_client):
    ledger = _ledger(bq_client)
    bq_client.query_rows = [
        {
            "chunk": "2026-06",
            "family": family,
            "checkpoint_hash": "hash1",
            "completed_at": NOW,
        }
        for family in ("A", "B")
    ]
    pending = ledger.pending_chunks(
        ACCOUNT,
        wall_start=date(2023, 1, 1),
        checkpoint_hash="hash1",
        configured_chunks=["2026-06"],
        required_families=FAMILIES,
    )
    assert pending == ["2026-06"]


def test_latest_checkpoints_partition_includes_hash_so_a_history_survives() -> None:
    """A chunk completed under hash-a and later under hash-b is still
    complete for hash-a: the latest checkpoint is taken per hash."""
    client = DuckDBQueryClient()
    client.connection.execute(
        "CREATE TABLE load_checkpoints (account_id BIGINT, chunk VARCHAR, "
        "family VARCHAR, checkpoint_hash VARCHAR, run_id VARCHAR, completed_at TIMESTAMP)"
    )
    client.connection.execute("INSERT INTO load_checkpoints VALUES " + ", ".join(
        f"({ACCOUNT}, '2026-06', '{family}', '{digest}', 'r', TIMESTAMP '{at}')"
        for family in FAMILIES
        for digest, at in (("hash-a", "2026-08-01 00:00:00"), ("hash-b", "2026-08-01 01:00:00"))
    ))
    ledger = Ledger(client, PROJECT, "pmax_ops", now_fn=lambda: NOW)
    for digest in ("hash-a", "hash-b"):
        assert ledger.pending_chunks(
            ACCOUNT, wall_start=date(2023, 1, 1), checkpoint_hash=digest,
            configured_chunks=["2026-06"], required_families=FAMILIES,
        ) == []
    assert ledger.pending_chunks(
        ACCOUNT, wall_start=date(2023, 1, 1), checkpoint_hash="hash-c",
        configured_chunks=["2026-06"], required_families=FAMILIES,
    ) == ["2026-06"]


def test_frozen_behind_wall_never_loaded_chunk_is_not_reported(bq_client):
    ledger = _ledger(bq_client)
    bq_client.query_rows = [
        {
            "chunk": "2022-01",
            "family": "A",
            "checkpoint_hash": "old-hash",
            "completed_at": NOW,
        }
    ]
    frozen = ledger.frozen_chunks(
        ACCOUNT,
        wall_start=date(2023, 7, 26),
        configured_chunks=["2022-01", "2022-02"],
    )
    assert frozen == ["2022-01"]


def test_pending_and_frozen_issue_only_select_jobs_and_pin_query_count(
    bq_client,
):
    ledger = _ledger(bq_client)
    bq_client.query_rows = [
        {
            "chunk": "2022-01",
            "family": "A",
            "checkpoint_hash": "old-hash",
            "completed_at": NOW,
        }
    ]
    ledger.pending_chunks(
        ACCOUNT,
        wall_start=date(2023, 7, 26),
        checkpoint_hash="new-hash",
        configured_chunks=["2022-01", "2026-06"],
        required_families=FAMILIES,
    )
    ledger.frozen_chunks(
        ACCOUNT,
        wall_start=date(2023, 7, 26),
        configured_chunks=["2022-01", "2026-06"],
    )
    assert len(bq_client.queries) == 2
    # The same two readers in DuckDB leave the checkpoint table as it was.
    client = DuckDBQueryClient()
    client.connection.execute(
        "CREATE TABLE load_checkpoints (account_id BIGINT, chunk VARCHAR, "
        "family VARCHAR, checkpoint_hash VARCHAR, run_id VARCHAR, completed_at TIMESTAMP)"
    )
    client.connection.execute(
        f"INSERT INTO load_checkpoints VALUES ({ACCOUNT}, '2022-01', 'A', 'old-hash', 'r', "
        "TIMESTAMP '2026-08-01 00:00:00')"
    )
    before = client.connection.execute("SELECT * FROM load_checkpoints").fetchall()
    duck = Ledger(client, PROJECT, "pmax_ops", now_fn=lambda: NOW)
    duck.pending_chunks(ACCOUNT, wall_start=date(2023, 7, 26), checkpoint_hash="new-hash",
                        configured_chunks=["2022-01", "2026-06"], required_families=FAMILIES)
    duck.frozen_chunks(ACCOUNT, wall_start=date(2023, 7, 26),
                       configured_chunks=["2022-01", "2026-06"])
    assert client.connection.execute("SELECT * FROM load_checkpoints").fetchall() == before


class _OpsDatasetClient(DuckDBQueryClient):
    """Runs the reader in DuckDB, keeping the ops dataset in the local table
    name: a read of the same table in any other dataset meets a decoy."""

    def query(self, sql, job_config=None, **kwargs):
        return super().query(sql.replace(f"`{PROJECT}.pmax_ops.", "`ops__"), job_config, **kwargs)


def test_unfinished_runs_reads_the_ops_ledger_and_keeps_runs_still_running():
    client = _OpsDatasetClient()
    for table, rows in (
        ("ops__runs", [
            ("r1", "STARTED", "RUNNING", "2026-08-25 03:00:00"),
            ("r2", "STARTED", "RUNNING", "2026-08-25 03:00:00"),
            ("r2", "EXITED", "SUCCESS", "2026-08-25 04:00:00"),
            # Exit written in the same instant as the start: the exit is latest.
            ("r4", "STARTED", "RUNNING", "2026-08-25 05:00:00"),
            ("r4", "EXITED", "SUCCESS", "2026-08-25 05:00:00"),
            # Older than the 14-day lookback.
            ("r3", "STARTED", "RUNNING", "2026-08-01 03:00:00"),
        ]),
        # The same table name outside the ops dataset.
        ("runs", [("r9", "STARTED", "RUNNING", "2026-08-25 03:00:00")]),
    ):
        client.connection.execute(
            f"CREATE TABLE {table} (run_id VARCHAR, event VARCHAR, status VARCHAR, event_ts TIMESTAMP)")
        client.connection.executemany(f"INSERT INTO {table} VALUES (?, ?, ?, ?)", rows)
    ledger = Ledger(client, PROJECT, "pmax_ops", now_fn=lambda: NOW)
    before = client.connection.execute("SELECT * FROM ops__runs ORDER BY ALL").fetchall()
    assert [row["run_id"] for row in ledger.unfinished_runs()] == ["r1"]
    # The reader only reads.
    assert client.connection.execute("SELECT * FROM ops__runs ORDER BY ALL").fetchall() == before


def test_first_snapshot_success_counts_only_near_the_marker():
    """The observe success of a marker's run proves it only from one day before
    the marker was set to two days after; the first proven marker wins."""
    client = DuckDBQueryClient()
    client.connection.execute(
        "CREATE TABLE first_snapshot (account_id BIGINT, first_snapshot_date DATE, "
        "run_id VARCHAR, set_at TIMESTAMP)"
    )
    client.connection.execute(
        "CREATE TABLE stages (run_id VARCHAR, stage VARCHAR, status VARCHAR, "
        "account_id BIGINT, event_ts TIMESTAMP)"
    )
    client.connection.execute(
        "INSERT INTO first_snapshot VALUES "
        f"({ACCOUNT}, DATE '2026-08-01', 'run-early-success', TIMESTAMP '2026-08-01 04:00:00'), "
        f"({ACCOUNT}, DATE '2026-08-02', 'run-late-success', TIMESTAMP '2026-08-02 04:00:00'), "
        f"({ACCOUNT}, DATE '2026-08-03', 'run-proven', TIMESTAMP '2026-08-03 04:00:00')"
    )
    client.connection.execute(
        "INSERT INTO stages VALUES "
        f"('run-early-success', 'observe', 'SUCCESS', {ACCOUNT}, TIMESTAMP '2026-07-31 03:00:00'), "
        f"('run-late-success', 'observe', 'SUCCESS', {ACCOUNT}, TIMESTAMP '2026-08-04 05:00:00'), "
        f"('run-proven', 'observe', 'SUCCESS', {ACCOUNT}, TIMESTAMP '2026-08-05 03:59:00')"
    )
    ledger = Ledger(client, PROJECT, "pmax_ops", now_fn=lambda: NOW)
    assert ledger.first_snapshot_date(ACCOUNT) == date(2026, 8, 3)


def test_first_snapshot_marker_is_proven_by_the_run_level_success_row():
    """A success row without an account id is the run-level row, written once
    every account of the run succeeded. It proves the run's marker, as it does
    in the cohort SQL; another run's row, another account's row of the same
    run and a failed run-level row do not."""
    client = DuckDBQueryClient()
    client.connection.execute(
        "CREATE TABLE first_snapshot (account_id BIGINT, first_snapshot_date DATE, "
        "run_id VARCHAR, set_at TIMESTAMP)"
    )
    client.connection.execute(
        "CREATE TABLE stages (run_id VARCHAR, stage VARCHAR, status VARCHAR, "
        "account_id BIGINT, event_ts TIMESTAMP)"
    )
    client.connection.execute(
        "INSERT INTO first_snapshot VALUES "
        f"({ACCOUNT}, DATE '2026-07-30', 'run-other-account', TIMESTAMP '2026-07-30 04:00:00'), "
        f"({ACCOUNT}, DATE '2026-08-01', 'run-failed', TIMESTAMP '2026-08-01 04:00:00'), "
        f"({ACCOUNT}, DATE '2026-08-02', 'run-level', TIMESTAMP '2026-08-02 04:00:00')"
    )
    client.connection.execute(
        "INSERT INTO stages VALUES "
        f"('run-other-account', 'observe', 'SUCCESS', {int(ACCOUNT) + 1}, "
        "TIMESTAMP '2026-07-30 04:01:00'), "
        "('run-failed', 'observe', 'FAILED', NULL, TIMESTAMP '2026-08-01 04:01:00'), "
        "('run-other', 'observe', 'SUCCESS', NULL, TIMESTAMP '2026-08-01 04:02:00'), "
        "('run-level', 'observe', 'SUCCESS', NULL, TIMESTAMP '2026-08-02 04:01:00')"
    )
    ledger = Ledger(client, PROJECT, "pmax_ops", now_fn=lambda: NOW)
    assert ledger.first_snapshot_date(ACCOUNT) == date(2026, 8, 2)


def test_first_snapshot_date_reader_sql(bq_client):
    ledger = _ledger(bq_client)
    bq_client.query_rows = [{"first_snapshot_date": date(2026, 8, 1)}]
    got = ledger.first_snapshot_date(ACCOUNT)
    assert got == date(2026, 8, 1)
    sql = bq_client.queries[0]
    # No window that rolls with today's date: a property of the text, which an
    # execution shows only for the dates its rows hold. Which success row
    # proves a marker is run in DuckDB in the tests around this one.
    assert "CURRENT_DATE" not in sql


def test_first_snapshot_marker_older_than_37_months_keeps_its_proof():
    """A marker whose observe success is years old is still found, so the
    reader never answers None and lets a new marker dated today be written."""
    client = DuckDBQueryClient()
    client.connection.execute(
        "CREATE TABLE first_snapshot (account_id BIGINT, first_snapshot_date DATE, "
        "run_id VARCHAR, set_at TIMESTAMP)"
    )
    client.connection.execute(
        "CREATE TABLE stages (run_id VARCHAR, stage VARCHAR, status VARCHAR, "
        "account_id BIGINT, event_ts TIMESTAMP)"
    )
    client.connection.execute(
        "INSERT INTO first_snapshot VALUES "
        f"({ACCOUNT}, DATE '2022-01-02', 'run-old', TIMESTAMP '2022-01-02 04:00:00'), "
        f"({ACCOUNT}, DATE '2022-01-05', 'run-orphan', TIMESTAMP '2022-01-05 04:00:00')"
    )
    client.connection.execute(
        "INSERT INTO stages VALUES "
        f"('run-old', 'observe', 'SUCCESS', {ACCOUNT}, TIMESTAMP '2022-01-02 04:00:05')"
    )
    ledger = Ledger(client, PROJECT, "pmax_ops", now_fn=lambda: NOW)
    assert ledger.first_snapshot_date(ACCOUNT) == date(2022, 1, 2)


def test_checkpoint_readers_ask_only_for_their_chunks_and_hash_with_unchanged_answers():
    """The reader filters by chunk (and hash for pending) in SQL; the
    answers equal the ones computed from the account's whole history."""
    client = DuckDBQueryClient()
    client.connection.execute(
        "CREATE TABLE load_checkpoints (account_id BIGINT, chunk VARCHAR, "
        "family VARCHAR, checkpoint_hash VARCHAR, run_id VARCHAR, completed_at TIMESTAMP)"
    )
    history = [
        ("2022-01", "A", "old-hash"), ("2022-02", "A", "new-hash"),
        ("2026-05", "A", "new-hash"), ("2026-05", "B", "new-hash"),
        ("2026-05", "C", "new-hash"), ("2026-05", "D", "new-hash"),
        ("2026-06", "A", "new-hash"),
        ("2026-06", "B", "old-hash"), ("2026-06", "C", "new-hash"),
        ("2026-07", "A", "old-hash"), ("2026-07", "B", "old-hash"),
        ("2026-07", "C", "old-hash"), ("2026-08", "A", "new-hash"),
    ]
    values = ", ".join(
        f"({ACCOUNT}, '{chunk}', '{family}', '{digest}', 'r', TIMESTAMP '2026-08-01 00:00:00')"
        for chunk, family, digest in history
    )
    client.connection.execute(f"INSERT INTO load_checkpoints VALUES {values}")
    client.connection.execute(
        f"INSERT INTO load_checkpoints VALUES ({int(ACCOUNT) + 1}, '2026-07', 'A', "
        "'new-hash', 'r', TIMESTAMP '2026-08-01 00:00:00')"
    )
    queries = []
    original = client.query

    def recording(sql, job_config=None):
        queries.append((sql, {p.name for p in job_config.query_parameters}))
        return original(sql, job_config=job_config)

    client.query = recording
    ledger = Ledger(client, PROJECT, "pmax_ops", now_fn=lambda: NOW)
    configured = ["2022-01", "2022-02", "2026-05", "2026-06", "2026-07"]
    wall = date(2023, 7, 26)
    pending = ledger.pending_chunks(ACCOUNT, wall, "new-hash", configured, FAMILIES)
    frozen = ledger.frozen_chunks(ACCOUNT, wall, configured)

    have: dict[str, set[str]] = {}
    for chunk, family, digest in history:
        if digest == "new-hash":
            have.setdefault(chunk, set()).add(family)
    open_chunks = [c for c in configured if c >= "2023-07"]
    assert pending == [c for c in open_chunks if not set(FAMILIES) <= have.get(c, set())]
    assert pending == ["2026-06", "2026-07"]
    assert frozen == ["2022-01", "2022-02"]
    (pending_sql, pending_params), (frozen_sql, frozen_params) = queries
    # The answers above match the whole history either way; only the text
    # shows that the chunk and hash filters run in BigQuery, which keeps the
    # rows it returns to the asked chunks.
    assert "chunk IN UNNEST(@chunks)" in pending_sql
    assert "checkpoint_hash = @checkpoint_hash" in pending_sql
    assert pending_params == {"account_id", "chunks", "checkpoint_hash"}
    assert "chunk IN UNNEST(@chunks)" in frozen_sql
    assert frozen_params == {"account_id", "chunks"}
    # Nothing open, or nothing behind the wall: no query at all.
    assert ledger.pending_chunks(ACCOUNT, wall, "new-hash", ["2022-01"], FAMILIES) == []
    assert ledger.frozen_chunks(ACCOUNT, wall, ["2026-07"]) == []
    assert len(queries) == 2


def test_default_clock_samples_fresh_per_event(bq_client):
    """With now omitted, the injected now_fn is sampled fresh
    at every event write (distinct, increasing event_ts)."""
    ticks = iter(
        datetime(2026, 8, 26, 12, 0, 0, i * 1000, tzinfo=timezone.utc)
        for i in range(1, 10)
    )
    ledger = Ledger(bq_client, PROJECT, "pmax_ops", now_fn=lambda: next(ticks))
    ledger.stage_started("r1", "extract", None)
    ledger.stage_finished("r1", "extract", "SUCCESS", None, None, None)
    ledger.stage_started("r1", "load", None)
    rows = [r for t, rs in bq_client.inserts for r in rs if t.endswith(".stages")]
    stamps = [r["event_ts"] for r in rows]
    assert len(stamps) == 3
    assert stamps == sorted(stamps)
    assert len(set(stamps)) == 3
    assert all("." in s for s in stamps)


def test_first_snapshot_reader_takes_each_accounts_earliest_proved_marker():
    """Of two markers with an observe success, the reader answers the earlier
    one, and another account's earlier marker does not count."""
    client = DuckDBQueryClient()
    client.connection.execute(
        "CREATE TABLE first_snapshot (account_id BIGINT, first_snapshot_date DATE, "
        "run_id VARCHAR, set_at TIMESTAMP)"
    )
    client.connection.execute(
        "CREATE TABLE stages (run_id VARCHAR, stage VARCHAR, status VARCHAR, "
        "account_id BIGINT, event_ts TIMESTAMP)"
    )
    other = int(ACCOUNT) + 1
    client.connection.execute(
        "INSERT INTO first_snapshot VALUES "
        f"({ACCOUNT}, DATE '2026-08-05', 'run-late', TIMESTAMP '2026-08-05 04:00:00'), "
        f"({ACCOUNT}, DATE '2026-08-02', 'run-early', TIMESTAMP '2026-08-02 04:00:00'), "
        f"({other}, DATE '2026-07-01', 'run-other', TIMESTAMP '2026-07-01 04:00:00')"
    )
    client.connection.execute(
        "INSERT INTO stages VALUES "
        f"('run-late', 'observe', 'SUCCESS', {ACCOUNT}, TIMESTAMP '2026-08-05 04:00:05'), "
        f"('run-early', 'observe', 'SUCCESS', {ACCOUNT}, TIMESTAMP '2026-08-02 04:00:05'), "
        f"('run-other', 'observe', 'SUCCESS', {other}, TIMESTAMP '2026-07-01 04:00:05')"
    )
    ledger = Ledger(client, PROJECT, "pmax_ops", now_fn=lambda: NOW)
    assert ledger.first_snapshot_date(ACCOUNT) == date(2026, 8, 2)


# --- lease ---


def test_two_simultaneous_acquisitions_yield_one_holder(storage_client, storage_store):
    a = Lease(storage_client, "report-bucket", "lease.json")
    b = Lease(storage_client, "report-bucket", "lease.json")
    assert a.acquire("run-a", "run", NOW) is True
    assert b.acquire("run-b", "run", NOW) is False
    body = storage_store["lease.json"]["data"]
    assert "run-a" in body
    assert a.holder["run_id"] == "run-a"


def test_expired_lease_is_taken_over_and_reported_as_crash(storage_client):
    first = Lease(storage_client, "report-bucket", "lease.json")
    acquired_at = NOW - timedelta(hours=8)
    assert first.acquire("run-old", "run", acquired_at) is True
    later = NOW
    second = Lease(storage_client, "report-bucket", "lease.json")
    assert second.acquire("run-new", "run", later) is True
    assert second.crashed_run is not None
    assert second.crashed_run["run_id"] == "run-old"
    assert second.holder["run_id"] == "run-new"


def test_lease_expiry_exactly_at_now_is_expired(storage_client):
    first = Lease(storage_client, "report-bucket", "lease.json")
    acquired_at = NOW - LEASE_BUDGET["run"]
    assert first.acquire("run-old", "run", acquired_at) is True
    expires_at = datetime.fromisoformat(first.holder["expires_at"])
    assert expires_at == NOW
    second = Lease(storage_client, "report-bucket", "lease.json")
    assert second.acquire("run-new", "run", NOW) is True
    assert second.crashed_run["run_id"] == "run-old"


def test_renew_after_stale_generation_raises(storage_client):
    lease = Lease(storage_client, "report-bucket", "lease.json")
    assert lease.acquire("run-a", "run", NOW) is True
    thief = Lease(storage_client, "report-bucket", "lease.json")
    thief.acquire("run-thief", "run", NOW + timedelta(hours=8))
    with pytest.raises(PreconditionFailed):
        lease.renew(NOW + timedelta(hours=8, minutes=1))


def test_release_deletes_with_generation_match(storage_client, storage_store):
    lease = Lease(storage_client, "report-bucket", "lease.json")
    lease.acquire("run-a", "run", NOW)
    assert "lease.json" in storage_store
    lease.release()
    assert "lease.json" not in storage_store


def test_lease_budgets_per_mode(storage_client):
    lease = Lease(storage_client, "report-bucket", "lease.json")
    lease.acquire("r", "first_run", NOW)
    expires = datetime.fromisoformat(lease.holder["expires_at"])
    assert expires - NOW == timedelta(hours=25)
    lease.release()
    lease.acquire("r", "parity", NOW)
    expires = datetime.fromisoformat(lease.holder["expires_at"])
    assert expires - NOW == timedelta(hours=2)
    lease.release()
    lease.acquire("r", "rebuild", NOW)
    expires = datetime.fromisoformat(lease.holder["expires_at"])
    assert expires - NOW == timedelta(hours=7)


def test_acquire_is_only_writer_of_lease_object(storage_client, storage_store):
    lease = Lease(storage_client, "report-bucket", "lease.json")
    lease.acquire("r", "run", NOW)
    gen_after_acquire = storage_store["lease.json"]["generation"]
    lease.renew(NOW + timedelta(minutes=5))
    assert storage_store["lease.json"]["generation"] == gen_after_acquire + 1
    body = storage_store["lease.json"]["data"]
    assert "run_id" in body
    assert "mode" in body
    assert "acquired_at" in body
    assert "expires_at" in body
    assert "holder" in body
    parsed = json.loads(body)
    first_expiry = datetime.fromisoformat(parsed["expires_at"])
    assert first_expiry > NOW


def test_lost_takeover_race_clears_crashed_run():
    class _LostTakeover:
        def bucket(self, name: str):
            return self

        def blob(self, object_name: str):
            return self

        def upload_from_string(
            self,
            data,
            content_type="text/plain",
            client=None,
            predefined_acl=None,
            if_generation_match=None,
        ):
            raise PreconditionFailed("lost race")

        def reload(self, client=None, projection=None):
            self.generation = 9

        def download_as_text(
            self,
            client=None,
            start=None,
            end=None,
            raw_download=False,
            encoding=None,
        ):
            return json.dumps(
                {
                    "run_id": "crashed",
                    "mode": "run",
                    "acquired_at": (NOW - timedelta(hours=8)).isoformat(),
                    "expires_at": (NOW - timedelta(hours=1)).isoformat(),
                    "holder": "pmax-pack",
                }
            )

        def delete(self, client=None, if_generation_match=None):
            return None

    lease = Lease(_LostTakeover(), "report-bucket", "lease.json")
    assert lease.acquire("run-new", "run", NOW) is False
    assert lease.crashed_run is None


def test_acquire_retries_create_when_holder_deleted_mid_race():
    class _DeleteBetweenCalls:
        def __init__(self) -> None:
            self.uploads = 0
            self.generation = 0
            self._data = None

        def bucket(self, name: str):
            return self

        def blob(self, object_name: str):
            return self

        def upload_from_string(
            self,
            data,
            content_type="text/plain",
            client=None,
            predefined_acl=None,
            if_generation_match=None,
        ):
            self.uploads += 1
            if self.uploads == 1:
                raise PreconditionFailed("exists")
            assert if_generation_match == 0
            self.generation = 1
            self._data = data

        def reload(self, client=None, projection=None):
            raise NotFound("object deleted mid-race")

        def download_as_text(
            self,
            client=None,
            start=None,
            end=None,
            raw_download=False,
            encoding=None,
        ):
            raise NotFound("object deleted mid-race")

        def delete(self, client=None, if_generation_match=None):
            return None

    fake = _DeleteBetweenCalls()
    lease = Lease(fake, "report-bucket", "lease.json")
    assert lease.acquire("run-new", "run", NOW) is True
    assert fake.uploads == 2
    assert lease.holder["run_id"] == "run-new"


def test_tests_directory_has_no_private_project_id():
    needle = "pmax-" + "real-data"
    root = Path(__file__).resolve().parents[1]
    hits = []
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        if path.suffix not in {".py", ".md", ".txt", ".yml", ".yaml", ".toml"}:
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            continue
        if needle in text:
            hits.append(str(path.relative_to(root)))
    assert hits == []


def test_checkpoint_reset_deletes_all_hashes_for_only_one_account_chunk():
    import json
    client = CheckpointBQ()
    ledger = Ledger(client, "example-project", "pmax_ops", now_fn=lambda: NOW)
    for account in (101, 202):
        for chunk in ("2026-06", "2026-07", "2026-08"):
            for family in ("A", "B", "C"):
                for checkpoint_hash in ("old", "current"):
                    ledger.checkpoint_done(account, chunk, family, checkpoint_hash, "load")
    ledger.reset_checkpoint(101, "2026-07", "reset-run")
    assert ledger.pending_chunks(101, date(2023, 7, 1), "current",
                                 ["2026-06", "2026-07", "2026-08"], ("A", "B", "C")) == ["2026-07"]
    assert ledger.pending_chunks(202, date(2023, 7, 1), "current",
                                 ["2026-06", "2026-07", "2026-08"], ("A", "B", "C")) == []
    assert client.connection.execute("SELECT COUNT(*) FROM load_checkpoints").fetchone()[0] == 30
    event = client.connection.execute("SELECT run_id, stage, status, account_id, detail FROM stages").fetchone()
    assert event[:4] == ("reset-run", "checkpoint_reset", "SUCCESS", 101)
    assert json.loads(event[4]) == {"chunk": "2026-07"}
    assert client.metadata_reads == ["example-project.pmax_ops.load_checkpoints"]
    # That the delete and its event commit together is run in
    # test_checkpoint_reset_rolls_back_if_event_cannot_be_recorded.


def test_checkpoint_reset_rolls_back_if_event_cannot_be_recorded():
    import duckdb
    client = CheckpointBQ()
    ledger = Ledger(client, "example-project", "pmax_ops", now_fn=lambda: NOW)
    ledger.checkpoint_done(101, "2026-07", "A", "current", "load")
    client.connection.execute("DROP TABLE stages")
    with pytest.raises(duckdb.Error, match="stages"):
        ledger.reset_checkpoint(101, "2026-07", "reset-run")
    assert client.connection.execute("SELECT COUNT(*) FROM load_checkpoints").fetchone()[0] == 1


@pytest.mark.parametrize("buffer", [{}, {"estimated_rows": 3}])
def test_checkpoint_reset_refuses_present_streaming_buffer(buffer):
    client = CheckpointBQ()
    client.streaming_buffer = buffer
    ledger = Ledger(client, "example-project", "pmax_ops", now_fn=lambda: NOW)
    ledger.checkpoint_done(101, "2026-07", "A", "current", "load")
    with pytest.raises(RuntimeError, match="streaming buffer") as exc:
        ledger.reset_checkpoint(101, "2026-07", "reset-run")
    assert "90 minutes" in str(exc.value) and "re-run" in str(exc.value)
    assert client.queries == []
    assert client.connection.execute("SELECT COUNT(*) FROM load_checkpoints").fetchone()[0] == 1
    assert client.connection.execute("SELECT COUNT(*) FROM stages").fetchone()[0] == 0


@pytest.mark.parametrize("at_result", [False, True])
def test_checkpoint_reset_classifies_streaming_buffer_bad_request(monkeypatch, at_result):
    from google.api_core.exceptions import BadRequest
    from types import SimpleNamespace
    client = CheckpointBQ()
    ledger = Ledger(client, "example-project", "pmax_ops", now_fn=lambda: NOW)
    ledger.checkpoint_done(101, "2026-07", "A", "current", "load")
    error = BadRequest("UPDATE or DELETE would affect rows in the streaming buffer")
    if at_result:
        def fail_result(timeout=None):
            raise error
        monkeypatch.setattr(client, "query", lambda *a, **k: SimpleNamespace(result=fail_result))
    else:
        client.query_error = error
    with pytest.raises(RuntimeError, match="streaming buffer") as exc:
        ledger.reset_checkpoint(101, "2026-07", "reset-run")
    assert "90 minutes" in str(exc.value) and "re-run" in str(exc.value)
    assert client.connection.execute("SELECT COUNT(*) FROM load_checkpoints").fetchone()[0] == 1
    assert client.connection.execute("SELECT COUNT(*) FROM stages").fetchone()[0] == 0


@pytest.mark.parametrize("method", ["unfinished", "snapshot", "pending", "frozen", "reset"])
def test_every_ledger_query_has_runtime_labels(bq_client, method):
    from types import SimpleNamespace
    from pmax_pack.labels import label_value
    run_id = "Run / With Spaces"
    ledger = Ledger(bq_client, "example-project", "pmax_ops", env="ci", run_id=run_id)
    bq_client.tables["example-project.pmax_ops.load_checkpoints"] = SimpleNamespace(streaming_buffer=None)
    if method == "unfinished":
        ledger.unfinished_runs()
    elif method == "snapshot":
        ledger.first_snapshot_date(101)
    elif method == "pending":
        ledger.pending_chunks(101, date(2023, 7, 1), "hash", ["2026-07"], ("A",))
    elif method == "frozen":
        # A chunk behind the wall, else the reader has nothing to ask.
        ledger.frozen_chunks(101, date(2023, 7, 1), ["2022-01"])
    else:
        ledger.reset_checkpoint(101, "2026-07", run_id)
    assert len(bq_client.job_configs) == 1
    assert bq_client.job_configs[0].labels == {
        "app": "pmax", "env": "ci", "run_id": label_value(run_id), "stage": "checkpoint",
    }


# --- Bounded lease, read-only ownership check, bounded ledger reads ---


def test_renew_extends_the_expiry_and_throttles_object_writes(
    storage_client, storage_store,
):
    """A renewal extends by the budget (a 24 hour first run is not taken over);
    inside the write throttle it only checks ownership (Cloud Storage limit)."""
    lease = Lease(storage_client, "report-bucket", "lease.json")
    assert lease.acquire("run-a", "run", NOW)
    generation = storage_store["lease.json"]["generation"]
    lease.renew(NOW + timedelta(seconds=1))
    assert storage_store["lease.json"]["generation"] == generation
    lease.renew(NOW + timedelta(hours=5))
    body = json.loads(storage_store["lease.json"]["data"])
    assert body["expires_at"] == (NOW + timedelta(hours=5) + LEASE_BUDGET["run"]).isoformat()
    assert storage_store["lease.json"]["generation"] == generation + 1


@pytest.mark.parametrize("left", [timedelta(0), Lease.WRITE_MARGIN - timedelta(seconds=1)])
def test_renew_and_verify_refuse_inside_the_write_margin(storage_client, left):
    """A write that starts after a passing check cannot outlive the lease."""
    from pmax_pack.ledger import LeaseLost

    lease = Lease(storage_client, "report-bucket", "lease.json")
    assert lease.acquire("run-a", "parity", NOW)
    at = NOW + LEASE_BUDGET["parity"] - left
    with pytest.raises(LeaseLost, match="write margin"):
        lease.renew(at)
    with pytest.raises(LeaseLost, match="write margin"):
        lease.verify(at)


def test_drain_keeps_the_lease_briefly_instead_of_deleting_it(
    storage_client, storage_store,
):
    lease = Lease(storage_client, "report-bucket", "lease.json")
    assert lease.acquire("run-a", "run", NOW)
    lease.drain(NOW + timedelta(hours=1))
    body = json.loads(storage_store["lease.json"]["data"])
    assert body["expires_at"] == (NOW + timedelta(hours=1) + Lease.DRAIN).isoformat()
    assert body["run_id"] == "run-a"


def test_verify_reads_without_writing(storage_client, storage_store):
    lease = Lease(storage_client, "report-bucket", "lease.json")
    assert lease.acquire("run-a", "run", NOW)
    generation = storage_store["lease.json"]["generation"]
    lease.verify(NOW + timedelta(hours=1))
    assert storage_store["lease.json"]["generation"] == generation


@pytest.mark.parametrize("lost", ["taken_over", "deleted", "expired"])
def test_verify_refuses_a_lease_this_run_no_longer_owns(
    storage_client, storage_store, lost,
):
    from pmax_pack.ledger import LeaseLost

    lease = Lease(storage_client, "report-bucket", "lease.json")
    assert lease.acquire("run-a", "run", NOW)
    now = NOW + timedelta(hours=1)
    if lost == "taken_over":
        storage_store["lease.json"]["generation"] += 1
    elif lost == "deleted":
        del storage_store["lease.json"]
    else:
        now = NOW + LEASE_BUDGET["run"]
    with pytest.raises(LeaseLost):
        lease.verify(now)


def test_ledger_reads_carry_a_job_and_wait_timeout(bq_client):
    from pmax_pack.ledger import LEDGER_QUERY_TIMEOUT_SECONDS

    ledger = _ledger(bq_client)
    ledger.unfinished_runs()
    assert int(bq_client.job_configs[0].job_timeout_ms) == LEDGER_QUERY_TIMEOUT_SECONDS * 1000
    assert bq_client.query_jobs[0].result_timeouts == [LEDGER_QUERY_TIMEOUT_SECONDS]


# --- the lease reader used by a live retention apply and the stale-run sweep ---


def _lease_object(storage_store, **body) -> None:
    storage_store["lease.json"] = {"data": json.dumps(body), "generation": 4}


def test_live_lease_holder_names_the_run_of_an_unexpired_lease(storage_client, storage_store):
    from pmax_pack.ledger import live_lease_holder

    _lease_object(storage_store, run_id="run-a", expires_at=(NOW + timedelta(hours=1)).isoformat())
    assert live_lease_holder(storage_client, "report-bucket", "lease.json", NOW) == "run-a"
    _lease_object(storage_store, run_id="run-a", expires_at=(NOW - timedelta(minutes=1)).isoformat())
    assert live_lease_holder(storage_client, "report-bucket", "lease.json", NOW) is None
    del storage_store["lease.json"]
    assert live_lease_holder(storage_client, "report-bucket", "lease.json", NOW) is None


@pytest.mark.parametrize("run_id", [None, "", 7], ids=["no run id", "empty run id", "run id not text"])
def test_an_unexpired_lease_that_names_no_run_is_not_a_free_lease(
    storage_client, storage_store, run_id,
):
    """Someone holds the lease, and nobody can say who: the reader refuses
    instead of answering 'no holder'."""
    from pmax_pack.ledger import live_lease_holder

    body = {"expires_at": (NOW + timedelta(hours=1)).isoformat()}
    if run_id is not None:
        body["run_id"] = run_id
    _lease_object(storage_store, **body)
    with pytest.raises(ValueError, match="names no run"):
        live_lease_holder(storage_client, "report-bucket", "lease.json", NOW)
    # Once it has expired, nobody holds it, run id or not.
    _lease_object(storage_store, **{**body, "expires_at": (NOW - timedelta(minutes=1)).isoformat()})
    assert live_lease_holder(storage_client, "report-bucket", "lease.json", NOW) is None


def test_a_run_does_not_sweep_stale_runs_while_an_unexpired_lease_names_no_run(
    monkeypatch, bq_client, storage_client, storage_store,
):
    """The run's sweep closes a stale RUNNING run only when no live lease may
    still belong to it. A verification lease that is unexpired and names no
    run may belong to that run, so nothing is closed; the same lease once
    expired lets the sweep close it."""
    import test_cli_modes as modes
    from pmax_pack import cli
    import pmax_pack.runner as runner

    def run(expires_at: datetime) -> list[dict]:
        bq_client.inserts.clear()
        storage_store.clear()
        storage_store["lease-pmax_marts_verify.json"] = {
            "data": json.dumps({"mode": "rebuild", "expires_at": expires_at.isoformat()}),
            "generation": 2,
        }
        assert cli.main(["rebuild", "--as-of", "2026-08-25", "--target-dataset", "pmax_marts"]) == 0
        return [row for row in modes._ledger_rows(bq_client, "runs") if row["run_id"] == "killed-run"]

    modes._runtime_harness(monkeypatch, bq_client, storage_client)
    monkeypatch.setattr(runner, "run_manifest", lambda *a, **k: [])
    monkeypatch.setattr(cli, "_reporting_publish_preflight", lambda *a, **k: {
        "decision": "fixture", "requested_as_of": "2026-08-25",
        "published_as_of": None, "allow_older_as_of": False,
    })
    bq_client.query_rows_by_marker["AND status = 'RUNNING'"] = [{
        "run_id": "killed-run", "mode": "rebuild", "status": "RUNNING",
        "as_of_date": "2026-08-23", "accounts_configured": [1234567890],
        "accounts_resolved": [1234567890], "window_start": "2026-05-25",
        "window_end": "2026-08-23", "image_digest": "sha256:fixture",
        "credential_fingerprint": "fixture-fingerprint", "checkpoint_hash": "hash",
        "event_ts": datetime.now(timezone.utc) - timedelta(hours=30),
    }]
    now = datetime.now(timezone.utc)
    assert run(now + timedelta(hours=2)) == [], "a run closed while an unexpired lease may be its"
    closed = run(now - timedelta(minutes=5))
    assert [(row["event"], row["status"]) for row in closed] == [("EXITED", "FAILED")]


@pytest.mark.parametrize("run_id", ["   ", "\t", " \n "], ids=["spaces", "a tab", "a line break"])
def test_an_unexpired_lease_whose_run_id_is_only_white_space_names_no_run(
    storage_client, storage_store, run_id,
):
    """A run id of white space names nobody either: the stale-run sweep would
    take it for a known holder and could close the live run that holds the
    lease, so the reader refuses as it does for a missing run id."""
    from pmax_pack.ledger import live_lease_holder

    _lease_object(storage_store, run_id=run_id, expires_at=(NOW + timedelta(hours=1)).isoformat())
    with pytest.raises(ValueError, match="names no run"):
        live_lease_holder(storage_client, "report-bucket", "lease.json", NOW)
    # A real run id with white space around it is still a holder, kept as written.
    _lease_object(storage_store, run_id=" run-a ", expires_at=(NOW + timedelta(hours=1)).isoformat())
    assert live_lease_holder(storage_client, "report-bucket", "lease.json", NOW) == " run-a "
