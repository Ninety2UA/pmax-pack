"""Observation log and seeding tests. Failure paths first (U13)."""
from __future__ import annotations

import io
import logging
import re
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import duckdb
import pytest
from fastavro import parse_schema, reader, writer
from google.cloud import bigquery

from fakes import FakeBQClient, FakeQueryJob
from sql.harness import create_table, duckdb_sql
from pmax_pack.ledger import DEFAULT_MAXIMUM_BYTES_BILLED, Ledger
from pmax_pack.observe import (
    DEFAULT_EXPORT_TIMEOUT_SECONDS,
    OBSERVATION_COLUMNS,
    observation_export_source,
    observation_export_sql,
    observation_export_uri,
    observation_insert_sql,
    observation_select_sql,
    observe_accounts,
    selected_observations_sql,
)
from pmax_pack.pipeline import (
    RunContext,
    bind_load_stage,
    bind_observe_stage,
    run_stages,
    stages_for_mode,
)
from pmax_pack.redact import redact
from pmax_pack.schema import OBSERVATION_TABLE, TableSpec

CANARY_REFRESH = "1/" + "/0canaryCANARY0canaryCANARY0000"
NOW = datetime(2026, 9, 1, 12, 0, 0, tzinfo=timezone.utc)
ACCOUNT = "1234567890"
ACCOUNT_ID = 1234567890
ACCOUNT_B = "1234567891"
ACCOUNT_B_ID = 1234567891
PROJECT = "example-project"
RAW = "pmax_raw"
OPS = "pmax_ops"
BUCKET = "report-bucket"
AS_OF = date(2026, 9, 1)
WINDOW_START = date(2026, 7, 26)
WINDOW_END = date(2026, 8, 31)
FORBIDDEN_VOLATILE = re.compile(
    r"\b(?:CURRENT_DATE|CURRENT_TIMESTAMP|CURRENT_DATETIME|GENERATE_UUID|RAND|SESSION_USER)\s*\(",
    re.IGNORECASE,
)


def _insert_sql() -> str:
    return observation_insert_sql(PROJECT, RAW, OPS)


def _select_sql() -> str:
    return observation_select_sql(PROJECT, RAW, OPS)


def _duckdb_sql(sql: str, params: dict[str, Any]) -> str:
    return duckdb_sql(sql, params)


def _create_table(connection, name, columns, rows=None) -> None:
    create_table(connection, name, columns, rows, replace=True)


def _obs_columns() -> list[tuple[str, str]]:
    kinds = {
        "run_id": "VARCHAR",
        "observed_date": "DATE",
        "account_id": "BIGINT",
        "click_date": "DATE",
        "lag": "BIGINT",
        "grain": "VARCHAR",
        "campaign_id": "BIGINT",
        "asset_group_id": "BIGINT",
        "asset_id": "BIGINT",
        "field_type": "VARCHAR",
        "ad_network_type": "VARCHAR",
        "metric_basis": "VARCHAR",
        "conversion_action": "VARCHAR",
        "conversion_action_name": "VARCHAR",
        "conversions": "DOUBLE",
        "conversions_value": "DOUBLE",
    }
    return [(name, kinds[name]) for name in OBSERVATION_COLUMNS]


def _volume_columns(grain: str) -> list[tuple[str, str]]:
    cols = [
        ("run_id", "VARCHAR"),
        ("account_id", "BIGINT"),
        ("campaign_id", "BIGINT"),
        ("date", "DATE"),
        ("ad_network_type", "VARCHAR"),
        ("conversions", "DOUBLE"),
        ("conversions_value", "DOUBLE"),
        ("all_conversions", "DOUBLE"),
        ("all_conversions_value", "DOUBLE"),
    ]
    if grain in {"asset_group", "asset"}:
        cols.insert(3, ("asset_group_id", "BIGINT"))
    if grain == "asset":
        cols.insert(4, ("asset_id", "BIGINT"))
        cols.insert(5, ("field_type", "VARCHAR"))
    return cols


def _conv_columns(grain: str) -> list[tuple[str, str]]:
    cols = _volume_columns(grain)
    cols.append(("conversion_action", "VARCHAR"))
    cols.append(("conversion_action_name", "VARCHAR"))
    return cols


def _seed_empty_sources(connection: duckdb.DuckDBPyConnection) -> None:
    _create_table(connection, "raw_observations", _obs_columns())
    _create_table(
        connection,
        "stages",
        [
            ("run_id", "VARCHAR"),
            ("stage", "VARCHAR"),
            ("status", "VARCHAR"),
            ("account_id", "BIGINT"),
        ],
    )
    for grain, volume, conv in (
        ("campaign", "volume_campaign", "conv_campaign"),
        ("asset_group", "volume_asset_group", "conv_asset_group"),
        ("asset", "volume_asset", "conv_asset"),
    ):
        _create_table(connection, volume, _volume_columns(grain))
        _create_table(connection, conv, _conv_columns(grain))
    _create_table(
        connection,
        "entities_customer",
        [
            ("run_id", "VARCHAR"),
            ("account_id", "BIGINT"),
            ("snapshot_date", "DATE"),
        ],
    )
    _create_table(
        connection,
        "entities_campaign",
        [
            ("run_id", "VARCHAR"),
            ("account_id", "BIGINT"),
            ("campaign_id", "BIGINT"),
            ("snapshot_date", "DATE"),
        ],
    )
    _create_table(
        connection,
        "entities_asset_group",
        [
            ("run_id", "VARCHAR"),
            ("account_id", "BIGINT"),
            ("campaign_id", "BIGINT"),
            ("asset_group_id", "BIGINT"),
            ("snapshot_date", "DATE"),
        ],
    )
    _create_table(
        connection,
        "entities_asset_group_asset",
        [
            ("run_id", "VARCHAR"),
            ("account_id", "BIGINT"),
            ("campaign_id", "BIGINT"),
            ("asset_group_id", "BIGINT"),
            ("asset_id", "BIGINT"),
            ("field_type", "VARCHAR"),
            ("snapshot_date", "DATE"),
        ],
    )


def _stage_columns() -> list[tuple[str, str]]:
    return [
        ("run_id", "VARCHAR"),
        ("stage", "VARCHAR"),
        ("status", "VARCHAR"),
        ("account_id", "BIGINT"),
    ]


def _params(**overrides: Any) -> dict[str, Any]:
    base = {
        "run_id": "run-seed",
        "account_id": ACCOUNT_ID,
        "observed_date": AS_OF,
        "snapshot_date": AS_OF,
        "window_start": WINDOW_START,
        "window_end": WINDOW_END,
    }
    base.update(overrides)
    return base


def _execute_select(
    connection: duckdb.DuckDBPyConnection,
    params: dict[str, Any],
    sql: str | None = None,
) -> list[tuple[Any, ...]]:
    rendered = _duckdb_sql(sql or _select_sql(), params)
    return connection.execute(rendered).fetchall()


def _execute_insert(
    connection: duckdb.DuckDBPyConnection,
    params: dict[str, Any],
    sql: str | None = None,
) -> None:
    rendered = _duckdb_sql(sql or _insert_sql(), params)
    connection.execute(rendered)


def _obs_row(
    *,
    run_id: str,
    observed_date: date,
    click_date: date,
    conversions: float,
    grain: str = "asset",
    campaign_id: int = 11,
    asset_group_id: int | None = 22,
    asset_id: int | None = 33,
    field_type: str | None = "HEADLINE",
    metric_basis: str = "PRIMARY",
    conversion_action: str | None = None,
    ad_network_type: str = "SEARCH",
    account_id: int = ACCOUNT_ID,
) -> tuple[Any, ...]:
    lag = (observed_date - click_date).days
    return (
        run_id,
        observed_date,
        account_id,
        click_date,
        lag,
        grain,
        campaign_id,
        asset_group_id,
        asset_id,
        field_type,
        ad_network_type,
        metric_basis,
        conversion_action,
        None if conversion_action is None else "Purchase",
        conversions,
        conversions * 10.0,
    )


def _volume_asset_row(
    run_id: str,
    click_date: date,
    conversions: float,
    *,
    campaign_id: int = 11,
    asset_group_id: int = 22,
    asset_id: int = 33,
    field_type: str = "HEADLINE",
) -> tuple[Any, ...]:
    return (
        run_id,
        ACCOUNT_ID,
        campaign_id,
        asset_group_id,
        asset_id,
        field_type,
        click_date,
        "SEARCH",
        conversions,
        conversions * 10.0,
        conversions,
        conversions * 10.0,
    )


def _ctx(**overrides: Any) -> RunContext:
    base = dict(
        run_id="run-seed",
        mode="run",
        as_of=AS_OF,
        accounts_configured=[ACCOUNT],
        accounts_resolved=[ACCOUNT],
        image_digest="sha256:abc",
        credential_fingerprint="deadbeef0123",
        checkpoint_hash="hash1",
        window_start=WINDOW_START,
        window_end=WINDOW_END,
        timezone="Europe/Zagreb",
        dry_run=False,
    )
    base.update(overrides)
    return RunContext(**base)


def _observe(bq_client: FakeBQClient, **kwargs: Any) -> dict[str, int]:
    ledger = Ledger(bq_client, PROJECT, OPS, now_fn=lambda: NOW)
    defaults = dict(
        bq_client=bq_client,
        ledger=ledger,
        project=PROJECT,
        raw_dataset=RAW,
        ops_dataset=OPS,
        report_bucket=BUCKET,
        accounts=[ACCOUNT],
        run_id="run-seed",
        observed_dates={ACCOUNT: AS_OF},
        snapshot_date=AS_OF,
        window_start=WINDOW_START,
        window_end=WINDOW_END,
        dry_run=False,
    )
    defaults.update(kwargs)
    return observe_accounts(**defaults)


def _avro_schema() -> dict[str, Any]:
    date_type: dict[str, Any] = {"type": "int", "logicalType": "date"}
    return {
        "type": "record",
        "name": "RawObservation",
        "fields": [
            {"name": "run_id", "type": "string"},
            {"name": "observed_date", "type": date_type},
            {"name": "account_id", "type": "long"},
            {"name": "click_date", "type": date_type},
            {"name": "lag", "type": "long"},
            {"name": "grain", "type": "string"},
            {"name": "campaign_id", "type": "long"},
            {"name": "asset_group_id", "type": ["null", "long"]},
            {"name": "asset_id", "type": ["null", "long"]},
            {"name": "field_type", "type": ["null", "string"]},
            {"name": "ad_network_type", "type": ["null", "string"]},
            {"name": "metric_basis", "type": "string"},
            {"name": "conversion_action", "type": ["null", "string"]},
            {"name": "conversion_action_name", "type": ["null", "string"]},
            {"name": "conversions", "type": ["null", "double"]},
            {"name": "conversions_value", "type": ["null", "double"]},
        ],
    }


def _obs_tuple_to_record(row: tuple[Any, ...]) -> dict[str, Any]:
    return {name: row[i] for i, name in enumerate(OBSERVATION_COLUMNS)}


def _record_to_obs_tuple(record: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(record[name] for name in OBSERVATION_COLUMNS)


def _avro_roundtrip(rows: list[tuple[Any, ...]]) -> list[tuple[Any, ...]]:
    schema = parse_schema(_avro_schema())
    buf = io.BytesIO()
    writer(buf, schema, [_obs_tuple_to_record(row) for row in rows])
    buf.seek(0)
    loaded = list(reader(buf))
    return [_record_to_obs_tuple(record) for record in loaded]


def _selected_stats(
    connection: duckdb.DuckDBPyConnection,
) -> tuple[int, int, date | None]:
    sql = selected_observations_sql(PROJECT, RAW, OPS)
    rows = connection.execute(_duckdb_sql(sql, {})).fetchall()
    dates = [row[OBSERVATION_COLUMNS.index("observed_date")] for row in rows]
    latest = max(dates) if dates else None
    return len(rows), len(set(dates)), latest


def _complete_asset_snapshot(
    connection: duckdb.DuckDBPyConnection,
    run_id: str,
    observed_date: date,
    asset_ids: list[int],
) -> None:
    _create_table(
        connection,
        "entities_customer",
        [
            ("run_id", "VARCHAR"),
            ("account_id", "BIGINT"),
            ("snapshot_date", "DATE"),
        ],
        [(run_id, ACCOUNT_ID, observed_date)],
    )
    _create_table(
        connection,
        "entities_asset_group_asset",
        [
            ("run_id", "VARCHAR"),
            ("account_id", "BIGINT"),
            ("campaign_id", "BIGINT"),
            ("asset_group_id", "BIGINT"),
            ("asset_id", "BIGINT"),
            ("field_type", "VARCHAR"),
            ("snapshot_date", "DATE"),
        ],
        [
            (run_id, ACCOUNT_ID, 11, 22, asset_id, "HEADLINE", observed_date)
            for asset_id in asset_ids
        ],
    )


# --- failure paths first ---


@pytest.mark.parametrize(
    "observed_date",
    [AS_OF - timedelta(days=1), AS_OF + timedelta(days=1)],
)
def test_local_observed_date_uses_utc_snapshot_partition_and_never_negative_lag(
    observed_date: date,
) -> None:
    connection = duckdb.connect(":memory:")
    _seed_empty_sources(connection)
    prior_day = min(observed_date, AS_OF) - timedelta(days=1)
    valid_click = prior_day - timedelta(days=10)
    _create_table(
        connection,
        "raw_observations",
        _obs_columns(),
        [
            _obs_row(
                run_id="run-prior",
                observed_date=prior_day,
                click_date=valid_click,
                conversions=5.0,
            ),
            _obs_row(
                run_id="run-future",
                observed_date=AS_OF,
                click_date=AS_OF,
                conversions=9.0,
            ),
        ],
    )
    _create_table(
        connection,
        "stages",
        _stage_columns(),
        [
            ("run-prior", "observe", "SUCCESS", ACCOUNT_ID),
            ("run-future", "observe", "SUCCESS", ACCOUNT_ID),
        ],
    )
    _complete_asset_snapshot(connection, "run-today", AS_OF, [33])
    if observed_date < AS_OF:
        _create_table(
            connection,
            "volume_asset",
            _volume_columns("asset"),
            [_volume_asset_row("run-today", AS_OF, 7.0)],
        )

    rows = _execute_select(
        connection,
        _params(
            run_id="run-today",
            observed_date=observed_date,
            snapshot_date=AS_OF,
            window_start=valid_click,
            window_end=AS_OF,
        ),
    )
    zero = next(
        row
        for row in rows
        if row[OBSERVATION_COLUMNS.index("click_date")] == valid_click
        and row[OBSERVATION_COLUMNS.index("conversions")] == 0
    )
    assert zero[OBSERVATION_COLUMNS.index("lag")] >= 0
    assert all(row[OBSERVATION_COLUMNS.index("lag")] >= 0 for row in rows)


def test_observe_excludes_lag_zero_and_rows_older_than_bound() -> None:
    connection = duckdb.connect(":memory:")
    _seed_empty_sources(connection)
    _create_table(connection, "volume_asset", _volume_columns("asset"), [
        _volume_asset_row("run-today", AS_OF - timedelta(days=lag), 7.0)
        for lag in (0, 1, 38, 39)
    ])
    _complete_asset_snapshot(connection, "run-today", AS_OF, [33])
    rows = _execute_select(connection, _params(
        run_id="run-today", observed_date=AS_OF, snapshot_date=AS_OF,
        window_start=AS_OF - timedelta(days=38), window_end=AS_OF,
    ))
    assert {row[OBSERVATION_COLUMNS.index("lag")] for row in rows} == {1, 38}


def test_first_snapshot_failure_cannot_publish_observe_success(monkeypatch) -> None:
    calls: list[str] = []

    class FailingLedger:
        def set_first_snapshot(self, *args, **kwargs) -> None:
            calls.append("first_snapshot")
            raise RuntimeError("marker failed")

        def stage_finished(self, *args, **kwargs) -> None:
            calls.append("success")

    monkeypatch.setattr("pmax_pack.observe.ensure_table", lambda *args, **kwargs: None)
    monkeypatch.setattr("pmax_pack.observe.run_query", lambda *args, **kwargs: None)

    with pytest.raises(RuntimeError, match="marker failed"):
        observe_accounts(
            bq_client=object(),
            ledger=FailingLedger(),
            project=PROJECT,
            raw_dataset=RAW,
            ops_dataset=OPS,
            report_bucket=BUCKET,
            accounts=[ACCOUNT],
            run_id="run-seed",
            observed_dates={ACCOUNT: AS_OF},
            snapshot_date=AS_OF,
            window_start=WINDOW_START,
            window_end=WINDOW_END,
        )

    assert calls == ["first_snapshot"]


def test_orphaned_first_snapshot_is_ignored_and_retry_becomes_seed(
    monkeypatch,
) -> None:
    class SeedAwareBQ(FakeBQClient):
        def query(self, query: str, job_config: Any = None, **kwargs: Any) -> Any:
            if ".first_snapshot`" not in query:
                return super().query(query, job_config=job_config, **kwargs)
            markers = [
                row
                for table, rows in self.inserts
                if table.endswith(".first_snapshot")
                for row in rows
            ]
            successes = {
                (row["account_id"], row["run_id"])
                for table, rows in self.inserts
                if table.endswith(".stages")
                for row in rows
                if row.get("stage") == "observe"
                and row.get("status") == "SUCCESS"
            }
            if "INNER JOIN" in query:
                markers = [
                    row
                    for row in markers
                    if (row["account_id"], row["run_id"]) in successes
                ]
            markers.sort(key=lambda row: row["set_at"])
            rows = (
                [{"first_snapshot_date": markers[0]["first_snapshot_date"]}]
                if markers
                else []
            )
            self.queries.append(query)
            self.job_configs.append(job_config)
            return FakeQueryJob(rows, query=query)

    class FailFirstSuccessLedger(Ledger):
        fail_next_success = True

        def stage_finished(self, *args: Any, **kwargs: Any) -> None:
            if self.fail_next_success:
                self.fail_next_success = False
                raise RuntimeError("observe success ledger write failed")
            super().stage_finished(*args, **kwargs)

    monkeypatch.setattr("pmax_pack.observe.ensure_table", lambda *args, **kwargs: None)
    monkeypatch.setattr("pmax_pack.observe.run_query", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        "pmax_pack.observe._export_partition", lambda *args, **kwargs: None
    )
    client = SeedAwareBQ()
    ledger = FailFirstSuccessLedger(client, PROJECT, OPS)
    with pytest.raises(RuntimeError, match="observe success ledger write failed"):
        observe_accounts(
            bq_client=client,
            ledger=ledger,
            project=PROJECT,
            raw_dataset=RAW,
            ops_dataset=OPS,
            report_bucket=BUCKET,
            accounts=[ACCOUNT],
            run_id="run-orphan",
            observed_dates={ACCOUNT: AS_OF},
            snapshot_date=AS_OF,
            window_start=WINDOW_START,
            window_end=WINDOW_END,
        )

    retry_day = AS_OF + timedelta(days=1)
    observe_accounts(
        bq_client=client,
        ledger=ledger,
        project=PROJECT,
        raw_dataset=RAW,
        ops_dataset=OPS,
        report_bucket=BUCKET,
        accounts=[ACCOUNT],
        run_id="run-retry",
        observed_dates={ACCOUNT: retry_day},
        snapshot_date=retry_day,
        window_start=WINDOW_START,
        window_end=retry_day,
    )

    markers = [
        row
        for table, rows in client.inserts
        if table.endswith(".first_snapshot")
        for row in rows
    ]
    assert [row["first_snapshot_date"] for row in markers] == [
        AS_OF.isoformat(),
        retry_day.isoformat(),
    ]
    assert ledger.first_snapshot_date(ACCOUNT) == retry_day


@pytest.fixture(scope="module")
def spend_days():
    """tests/sql/test_cohort_spend_days.py: the production cohort chain on an
    invented two-account world in DuckDB."""
    sql_tests = str(Path(__file__).resolve().parents[1] / "sql")
    if sql_tests not in sys.path:
        sys.path.insert(0, sql_tests)
    import test_cohort_spend_days

    return test_cohort_spend_days


@pytest.mark.parametrize(
    ("proof", "marker_unknown"),
    [("own_account", False), ("other_account_only", True), ("run_level", False)],
)
def test_first_snapshot_marker_is_proven_by_its_own_account_or_the_whole_run(
    spend_days, proof: str, marker_unknown: bool,
) -> None:
    """Both accounts' markers name run obs-0801. A success row of that run
    for account 2 alone does not prove account 1's marker, so account 1's
    asset D0 cells stay `first snapshot unknown`; its own success row or the
    run-level row (no account id) proves it."""
    connection = duckdb.connect()
    spend_days._seed_world(connection)
    if proof == "other_account_only":
        connection.execute(
            "DELETE FROM stages WHERE run_id = 'obs-0801' AND account_id = 1")
    if proof == "run_level":
        connection.execute("DELETE FROM stages WHERE run_id = 'obs-0801'")
        connection.execute(
            "INSERT INTO stages (run_id, account_id, stage, status, event_ts) VALUES "
            "('obs-0801', NULL, 'observe', 'SUCCESS', TIMESTAMP '2026-08-01 04:00:00')")
    spend_days._build(connection)
    cells = spend_days._rows(connection, """
        SELECT account_id, unavailable_reason FROM int_observation_cells
        WHERE grain = 'asset' AND cohort_day = 0""")
    reasons = {
        account: {row["unavailable_reason"] for row in cells if row["account_id"] == account}
        for account in (1, 2)
    }
    assert reasons[1] and reasons[2]
    if marker_unknown:
        assert reasons[1] == {"first snapshot unknown"}
    else:
        assert "first snapshot unknown" not in reasons[1]
    assert "first snapshot unknown" not in reasons[2]


def test_crashed_run_partial_row_set_is_not_selected():
    connection = duckdb.connect(":memory:")
    _seed_empty_sources(connection)
    click = date(2026, 8, 20)
    _create_table(
        connection,
        "raw_observations",
        _obs_columns(),
        [
            _obs_row(run_id="run-1", observed_date=AS_OF, click_date=click, conversions=5.0),
            _obs_row(
                run_id="run-2",
                observed_date=AS_OF,
                click_date=click,
                conversions=99.0,
            ),
        ],
    )
    _create_table(
        connection,
        "stages",
        _stage_columns(),
        [("run-1", "observe", "SUCCESS", ACCOUNT_ID), ("run-2", "observe", "STARTED", ACCOUNT_ID)],
    )
    sql = selected_observations_sql(PROJECT, RAW, OPS)
    rendered = _duckdb_sql(sql, {})
    rows = connection.execute(rendered).fetchall()
    run_ids = {row[0] for row in rows}
    conversions = {row[OBSERVATION_COLUMNS.index("conversions")] for row in rows}
    assert run_ids == {"run-1"}
    assert 99.0 not in conversions
    # The stages table here has no event_ts column, so the query running at
    # all shows the selection never orders by a timestamp. Once run-2
    # succeeds, the greater run id wins the day.
    connection.execute("UPDATE stages SET status = 'SUCCESS' WHERE run_id = 'run-2'")
    rows = connection.execute(rendered).fetchall()
    assert {row[0] for row in rows} == {"run-2"}
    assert {row[OBSERVATION_COLUMNS.index("conversions")] for row in rows} == {99.0}


def test_winning_run_keeps_complete_three_row_set():
    connection = duckdb.connect(":memory:")
    _seed_empty_sources(connection)
    clicks = [date(2026, 8, 18), date(2026, 8, 19), date(2026, 8, 20)]
    _create_table(
        connection,
        "raw_observations",
        _obs_columns(),
        [
            _obs_row(
                run_id="run-win",
                observed_date=AS_OF,
                click_date=click,
                conversions=float(i + 1),
            )
            for i, click in enumerate(clicks)
        ],
    )
    _create_table(
        connection,
        "stages",
        _stage_columns(),
        [("run-win", "observe", "SUCCESS", ACCOUNT_ID)],
    )
    rows = connection.execute(
        _duckdb_sql(selected_observations_sql(PROJECT, RAW, OPS), {})
    ).fetchall()
    assert len(rows) == 3
    assert {row[0] for row in rows} == {"run-win"}
    assert {
        row[OBSERVATION_COLUMNS.index("click_date")] for row in rows
    } == set(clicks)


def test_review_probe_two_click_dates_from_one_success_run_both_survive():
    connection = duckdb.connect(":memory:")
    _seed_empty_sources(connection)
    _create_table(
        connection,
        "raw_observations",
        _obs_columns(),
        [
            _obs_row(
                run_id="run-win",
                observed_date=AS_OF,
                click_date=date(2026, 8, 20),
                conversions=5.0,
            ),
            _obs_row(
                run_id="run-win",
                observed_date=AS_OF,
                click_date=date(2026, 8, 21),
                conversions=7.0,
            ),
        ],
    )
    _create_table(
        connection,
        "stages",
        _stage_columns(),
        [("run-win", "observe", "SUCCESS", ACCOUNT_ID)],
    )
    rows = connection.execute(
        _duckdb_sql(selected_observations_sql(PROJECT, RAW, OPS), {})
    ).fetchall()
    clicks = {row[OBSERVATION_COLUMNS.index("click_date")] for row in rows}
    assert len(rows) == 2
    assert clicks == {date(2026, 8, 20), date(2026, 8, 21)}


def test_same_day_rerun_after_seed_does_not_create_carry_sources():
    connection = duckdb.connect(":memory:")
    first_snapshot = AS_OF
    click = date(2026, 8, 20)
    _create_table(
        connection,
        "raw_observations",
        _obs_columns(),
        [
            _obs_row(
                run_id="run-1",
                observed_date=first_snapshot,
                click_date=click,
                conversions=3.0,
            ),
            _obs_row(
                run_id="run-2",
                observed_date=first_snapshot,
                click_date=click,
                conversions=4.0,
            ),
        ],
    )
    _create_table(
        connection,
        "stages",
        _stage_columns(),
        [
            ("run-1", "observe", "SUCCESS", ACCOUNT_ID),
            ("run-2", "observe", "SUCCESS", ACCOUNT_ID),
        ],
    )
    _create_table(
        connection,
        "first_snapshot",
        [
            ("account_id", "BIGINT"),
            ("first_snapshot_date", "DATE"),
            ("run_id", "VARCHAR"),
        ],
        [(ACCOUNT_ID, first_snapshot, "run-1")],
    )
    sql = selected_observations_sql(PROJECT, RAW, OPS)
    selected = connection.execute(_duckdb_sql(sql, {})).fetchall()
    assert len(selected) == 1
    assert selected[0][0] == "run-2"
    observed_date = selected[0][OBSERVATION_COLUMNS.index("observed_date")]
    assert observed_date == first_snapshot


def test_partial_family_d_day_does_not_materialize_removed_zeros():
    connection = duckdb.connect(":memory:")
    _seed_empty_sources(connection)
    click = date(2026, 8, 20)
    prior = date(2026, 8, 31)
    _create_table(
        connection,
        "raw_observations",
        _obs_columns(),
        [
            _obs_row(
                run_id="run-prior",
                observed_date=prior,
                click_date=click,
                conversions=8.0,
            )
        ],
    )
    _create_table(
        connection,
        "stages",
        _stage_columns(),
        [("run-prior", "observe", "SUCCESS", ACCOUNT_ID)],
    )
    _create_table(
        connection,
        "entities_customer",
        [
            ("run_id", "VARCHAR"),
            ("account_id", "BIGINT"),
            ("snapshot_date", "DATE"),
        ],
        [("run-today", ACCOUNT_ID, AS_OF)],
    )
    rows = _execute_select(connection, _params(run_id="run-today"))
    zeros = [
        row
        for row in rows
        if row[OBSERVATION_COLUMNS.index("conversions")] == 0
        and row[OBSERVATION_COLUMNS.index("asset_id")] == 33
    ]
    assert zeros == []


def test_export_failure_warns_and_does_not_fail_the_run(bq_client, caplog):
    bq_client.extract_error = RuntimeError(
        "extract failed refresh" + "_token: " + CANARY_REFRESH
    )
    with caplog.at_level(logging.WARNING):
        result = _observe(bq_client)
    assert result["observe_jobs"] == 1
    assert result["export_warnings"] == 1
    blob = caplog.text
    assert CANARY_REFRESH not in blob
    assert "<redacted:refresh_token>" in blob or redact(
        "extract failed refresh" + "_token: " + CANARY_REFRESH
    ) in blob
    inserts = [table for table, _ in bq_client.inserts]
    assert any(table.endswith(".first_snapshot") for table in inserts)


# --- AE11 and value tests ---


def test_ae11_seeding_writes_one_observation_per_click_day_at_current_lag():
    connection = duckdb.connect(":memory:")
    _seed_empty_sources(connection)
    days = []
    day = WINDOW_START
    while day <= WINDOW_END:
        days.append(day)
        day += timedelta(days=1)
    assert len(days) == 37
    volume_rows = [_volume_asset_row("run-seed", click, 1.0) for click in days]
    _create_table(connection, "volume_asset", _volume_columns("asset"), volume_rows)
    rows = _execute_select(connection, _params())
    primary = [
        row
        for row in rows
        if row[OBSERVATION_COLUMNS.index("metric_basis")] == "PRIMARY"
        and row[OBSERVATION_COLUMNS.index("grain")] == "asset"
    ]
    click_dates = sorted(
        {row[OBSERVATION_COLUMNS.index("click_date")] for row in primary}
    )
    assert click_dates == days
    lags = {
        row[OBSERVATION_COLUMNS.index("click_date")]: row[
            OBSERVATION_COLUMNS.index("lag")
        ]
        for row in primary
    }
    assert lags == {day: (AS_OF - day).days for day in days}
    observed = {row[OBSERVATION_COLUMNS.index("observed_date")] for row in primary}
    assert observed == {AS_OF}


def test_zero_rows_only_for_prior_nonzero_and_present_complete_entity():
    connection = duckdb.connect(":memory:")
    _seed_empty_sources(connection)
    click = date(2026, 8, 20)
    prior = date(2026, 8, 31)
    _create_table(
        connection,
        "raw_observations",
        _obs_columns(),
        [
            _obs_row(
                run_id="run-prior",
                observed_date=prior,
                click_date=click,
                conversions=6.0,
                asset_id=33,
            ),
            _obs_row(
                run_id="run-prior",
                observed_date=prior,
                click_date=click,
                conversions=7.0,
                asset_id=44,
            ),
        ],
    )
    _create_table(
        connection,
        "stages",
        _stage_columns(),
        [("run-prior", "observe", "SUCCESS", ACCOUNT_ID)],
    )
    _create_table(
        connection,
        "entities_customer",
        [
            ("run_id", "VARCHAR"),
            ("account_id", "BIGINT"),
            ("snapshot_date", "DATE"),
        ],
        [("run-today", ACCOUNT_ID, AS_OF)],
    )
    _create_table(
        connection,
        "entities_asset_group_asset",
        [
            ("run_id", "VARCHAR"),
            ("account_id", "BIGINT"),
            ("campaign_id", "BIGINT"),
            ("asset_group_id", "BIGINT"),
            ("asset_id", "BIGINT"),
            ("field_type", "VARCHAR"),
            ("snapshot_date", "DATE"),
        ],
        [("run-today", ACCOUNT_ID, 11, 22, 33, "HEADLINE", AS_OF)],
    )
    _create_table(
        connection,
        "volume_asset",
        _volume_columns("asset"),
        [_volume_asset_row("run-today", date(2026, 8, 21), 2.0, asset_id=55)],
    )
    rows = _execute_select(connection, _params(run_id="run-today"))
    by_asset = {}
    for row in rows:
        if row[OBSERVATION_COLUMNS.index("metric_basis")] != "PRIMARY":
            continue
        if row[OBSERVATION_COLUMNS.index("grain")] != "asset":
            continue
        by_asset[
            (
                row[OBSERVATION_COLUMNS.index("asset_id")],
                row[OBSERVATION_COLUMNS.index("click_date")],
            )
        ] = row[OBSERVATION_COLUMNS.index("conversions")]
    assert by_asset[(33, click)] == 0
    assert (44, click) not in by_asset
    assert by_asset[(55, date(2026, 8, 21))] == 2.0


def test_never_observed_key_stays_absent_even_when_entity_present():
    connection = duckdb.connect(":memory:")
    _seed_empty_sources(connection)
    _create_table(
        connection,
        "entities_customer",
        [
            ("run_id", "VARCHAR"),
            ("account_id", "BIGINT"),
            ("snapshot_date", "DATE"),
        ],
        [("run-today", ACCOUNT_ID, AS_OF)],
    )
    _create_table(
        connection,
        "entities_asset_group_asset",
        [
            ("run_id", "VARCHAR"),
            ("account_id", "BIGINT"),
            ("campaign_id", "BIGINT"),
            ("asset_group_id", "BIGINT"),
            ("asset_id", "BIGINT"),
            ("field_type", "VARCHAR"),
            ("snapshot_date", "DATE"),
        ],
        [("run-today", ACCOUNT_ID, 11, 22, 99, "HEADLINE", AS_OF)],
    )
    rows = _execute_select(connection, _params(run_id="run-today"))
    asset_ids = {row[OBSERVATION_COLUMNS.index("asset_id")] for row in rows}
    assert 99 not in asset_ids


def _synthetic_zero_assets(asset_order: list[int]) -> set[int]:
    connection = duckdb.connect(":memory:")
    _seed_empty_sources(connection)
    click = date(2026, 8, 20)
    prior = date(2026, 8, 31)
    _create_table(
        connection,
        "raw_observations",
        _obs_columns(),
        [
            _obs_row(
                run_id="run-prior",
                observed_date=prior,
                click_date=click,
                conversions=float(asset_id),
                asset_id=asset_id,
            )
            for asset_id in asset_order
        ],
    )
    _create_table(
        connection,
        "stages",
        _stage_columns(),
        [("run-prior", "observe", "SUCCESS", ACCOUNT_ID)],
    )
    _complete_asset_snapshot(connection, "run-today", AS_OF, list(asset_order))
    rows = _execute_select(connection, _params(run_id="run-today"))
    zeros: set[int] = set()
    for row in rows:
        if row[OBSERVATION_COLUMNS.index("metric_basis")] != "PRIMARY":
            continue
        if row[OBSERVATION_COLUMNS.index("grain")] != "asset":
            continue
        if row[OBSERVATION_COLUMNS.index("conversions")] != 0:
            continue
        zeros.add(row[OBSERVATION_COLUMNS.index("asset_id")])
    return zeros


def test_bounded_zeros_independent_of_physical_insertion_order():
    forward = [33, 44, 55]
    reversed_order = [55, 44, 33]
    assert _synthetic_zero_assets(forward) == set(forward)
    assert _synthetic_zero_assets(reversed_order) == set(reversed_order)


def test_prior_nonzero_on_two_dates_yields_one_synthetic_zero():
    connection = duckdb.connect(":memory:")
    _seed_empty_sources(connection)
    click = date(2026, 8, 20)
    _create_table(
        connection,
        "raw_observations",
        _obs_columns(),
        [
            _obs_row(
                run_id="run-a",
                observed_date=date(2026, 8, 30),
                click_date=click,
                conversions=6.0,
                asset_id=33,
            ),
            _obs_row(
                run_id="run-b",
                observed_date=date(2026, 8, 31),
                click_date=click,
                conversions=7.0,
                asset_id=33,
            ),
        ],
    )
    _create_table(
        connection,
        "stages",
        _stage_columns(),
        [
            ("run-a", "observe", "SUCCESS", ACCOUNT_ID),
            ("run-b", "observe", "SUCCESS", ACCOUNT_ID),
        ],
    )
    _complete_asset_snapshot(connection, "run-today", AS_OF, [33])
    rows = _execute_select(connection, _params(run_id="run-today"))
    zeros = [
        row
        for row in rows
        if row[OBSERVATION_COLUMNS.index("metric_basis")] == "PRIMARY"
        and row[OBSERVATION_COLUMNS.index("grain")] == "asset"
        and row[OBSERVATION_COLUMNS.index("asset_id")] == 33
        and row[OBSERVATION_COLUMNS.index("conversions")] == 0
    ]
    assert len(zeros) == 1


def test_observation_log_scans_stop_at_the_window_start_with_unchanged_rows():
    """Both scans of the observation log and the MAX(run_id) read are
    bounded by the window start; readings observed earlier cannot reach a
    click day in the window, so the inserted rows are the same."""
    sql = _select_sql()
    # The bound limits the partitions BigQuery scans, which DuckDB cannot
    # show, so the text is the only place to see that both scans carry it.
    # The rows below show the bound changes no inserted row.
    assert sql.count("o.observed_date >= @window_start") == 2
    unbounded = sql.replace(" AND o.observed_date >= @window_start", "").replace(
        "  WHERE o.observed_date >= @window_start\n", "",
    )
    assert "observed_date >= @window_start" not in unbounded
    connection = duckdb.connect(":memory:")
    _seed_empty_sources(connection)
    before = WINDOW_START - timedelta(days=3)
    _create_table(
        connection,
        "raw_observations",
        _obs_columns(),
        [
            # Observed before the window: its click day is older still.
            _obs_row(run_id="run-old", observed_date=before,
                     click_date=before - timedelta(days=2), conversions=4.0, asset_id=33),
            # Observed inside the window, a click day inside it: carried as a zero.
            _obs_row(run_id="run-a", observed_date=date(2026, 8, 30),
                     click_date=date(2026, 8, 20), conversions=6.0, asset_id=33),
            _obs_row(run_id="run-a", observed_date=date(2026, 8, 30),
                     click_date=WINDOW_START, conversions=2.0, asset_id=34),
        ],
    )
    _create_table(
        connection,
        "stages",
        _stage_columns(),
        [
            ("run-old", "observe", "SUCCESS", ACCOUNT_ID),
            ("run-a", "observe", "SUCCESS", ACCOUNT_ID),
        ],
    )
    _complete_asset_snapshot(connection, "run-today", AS_OF, [33, 34])
    params = _params(run_id="run-today")
    bounded_rows = _execute_select(connection, params)
    assert sorted(bounded_rows, key=repr) == sorted(
        _execute_select(connection, params, unbounded), key=repr,
    )
    zeros = {
        row[OBSERVATION_COLUMNS.index("asset_id")]
        for row in bounded_rows
        if row[OBSERVATION_COLUMNS.index("conversions")] == 0
    }
    assert zeros == {33, 34}


def test_prior_zero_observation_does_not_spawn_a_new_zero():
    connection = duckdb.connect(":memory:")
    _seed_empty_sources(connection)
    click = date(2026, 8, 20)
    prior = date(2026, 8, 31)
    _create_table(
        connection,
        "raw_observations",
        _obs_columns(),
        [
            _obs_row(
                run_id="run-prior",
                observed_date=prior,
                click_date=click,
                conversions=0.0,
                asset_id=33,
            )
        ],
    )
    _create_table(
        connection,
        "stages",
        _stage_columns(),
        [("run-prior", "observe", "SUCCESS", ACCOUNT_ID)],
    )
    _complete_asset_snapshot(connection, "run-today", AS_OF, [33])
    rows = _execute_select(connection, _params(run_id="run-today"))
    asset_rows = [
        row
        for row in rows
        if row[OBSERVATION_COLUMNS.index("asset_id")] == 33
    ]
    assert asset_rows == []


def test_avro_export_request_and_restore_drill_matches_fixture_rows(bq_client):
    result = _observe(bq_client)
    assert result["export_warnings"] == 0
    exports = [
        (query, config)
        for query, config in zip(bq_client.queries, bq_client.job_configs)
        if "EXPORT DATA" in query
    ]
    assert len(exports) == 1
    sql, job_config = exports[0]
    # EXPORT DATA runs only in BigQuery, so its options are read as text:
    # Avro to this account's object, from the table without a partition
    # decorator (a query FROM refuses one). Which rows it exports is run in
    # test_account_filtered_export_isolates_each_account.
    assert "$" not in sql.split("OPTIONS", 1)[1]
    assert "format='AVRO'" in sql
    assert observation_export_uri(BUCKET, ACCOUNT, AS_OF) in sql
    assert observation_export_source(PROJECT, RAW, AS_OF) in sql
    params = {p.name: p.value for p in job_config.query_parameters}
    assert params["account_id"] == ACCOUNT_ID
    export_jobs = [job for job in bq_client.query_jobs if "EXPORT DATA" in job.query]
    assert export_jobs[0].result_timeouts == [DEFAULT_EXPORT_TIMEOUT_SECONDS]
    fixture = [
        _obs_row(
            run_id="run-seed",
            observed_date=AS_OF,
            click_date=date(2026, 8, 20),
            conversions=1.0,
        ),
        _obs_row(
            run_id="run-seed",
            observed_date=AS_OF,
            click_date=date(2026, 8, 21),
            conversions=2.0,
        ),
    ]
    reloaded = _avro_roundtrip(fixture)
    assert len(reloaded) == len(fixture)
    assert reloaded == fixture


def test_next_day_adds_second_observed_date_and_counts_never_decrease():
    connection = duckdb.connect(":memory:")
    _seed_empty_sources(connection)
    click1 = date(2026, 8, 20)
    click2 = date(2026, 8, 21)
    _create_table(
        connection,
        "volume_asset",
        _volume_columns("asset"),
        [_volume_asset_row("run-1", click1, 1.0)],
    )
    _execute_insert(connection, _params(run_id="run-1", observed_date=AS_OF))
    connection.execute(
        'INSERT INTO "stages" VALUES (?, ?, ?, ?)',
        ["run-1", "observe", "SUCCESS", ACCOUNT_ID],
    )
    first_n, first_days, first_latest = _selected_stats(connection)
    assert first_days == 1
    assert first_latest == AS_OF
    assert first_n > 0
    _create_table(
        connection,
        "volume_asset",
        _volume_columns("asset"),
        [
            _volume_asset_row("run-2", click1, 1.0),
            _volume_asset_row("run-2", click2, 1.0),
        ],
    )
    day2 = date(2026, 9, 2)
    _execute_insert(
        connection,
        _params(run_id="run-2", observed_date=day2),
    )
    connection.execute(
        'INSERT INTO "stages" VALUES (?, ?, ?, ?)',
        ["run-2", "observe", "SUCCESS", ACCOUNT_ID],
    )
    n, days, latest = _selected_stats(connection)
    assert days == 2
    assert n > first_n
    assert latest is not None and first_latest is not None
    assert latest > first_latest
    assert days >= first_days


# --- schema, SQL contract, wiring ---


def test_observation_table_fills_placeholder():
    assert isinstance(OBSERVATION_TABLE, TableSpec)
    assert OBSERVATION_TABLE.name == "raw_observations"
    assert OBSERVATION_TABLE.dataset_key == "raw"
    assert OBSERVATION_TABLE.partition_field == "observed_date"
    assert OBSERVATION_TABLE.partition_type == "DAY"
    assert OBSERVATION_TABLE.clustering_fields[0] == "account_id"
    names = [field.name for field in OBSERVATION_TABLE.fields]
    assert names == list(OBSERVATION_COLUMNS)
    assert "seed" not in names
    by_name = {field.name: field for field in OBSERVATION_TABLE.fields}
    assert by_name["account_id"].field_type in {"INT64", "INTEGER"}
    assert by_name["campaign_id"].field_type in {"INT64", "INTEGER"}
    assert by_name["lag"].field_type in {"INT64", "INTEGER"}


def _family_a_and_b_sources(
    connection: duckdb.DuckDBPyConnection, click: date, run_ids: tuple[str, ...],
) -> None:
    """One click day per grain, account and loading run: family A reports 3
    primary and 5 all conversions, family B two actions of 1 each."""
    actions = ("customers/1/conversionActions/8", "customers/1/conversionActions/9")
    pairs = [(run_id, account) for run_id in run_ids for account in (ACCOUNT_ID, ACCOUNT_B_ID)]
    for grain, keys in (
        ("campaign", ()), ("asset_group", (22,)), ("asset", (22, 33, "HEADLINE")),
    ):
        _create_table(connection, f"volume_{grain}", _volume_columns(grain), [
            (run_id, account, 11, *keys, click, "SEARCH", 3.0, 30.0, 5.0, 50.0)
            for run_id, account in pairs
        ])
        _create_table(connection, f"conv_{grain}", _conv_columns(grain), [
            (run_id, account, 11, *keys, click, "SEARCH", 1.0, 10.0, 1.0, 10.0,
             action, "Purchase")
            for run_id, account in pairs
            for action in actions
        ])


def _table_contents(connection: duckdb.DuckDBPyConnection) -> dict[str, list[tuple]]:
    names = [row[0] for row in connection.execute("SHOW TABLES").fetchall()]
    return {
        name: sorted(connection.execute(f'SELECT * FROM "{name}"').fetchall(), key=repr)
        for name in names
    }


def test_insert_stamps_rows_from_its_parameters_and_only_appends():
    """The INSERT is one parameterized job: run twice with other parameters
    it stamps each row set with that run, account and observed day, keeps
    the rows already in the log, and changes no other table."""
    connection = duckdb.connect(":memory:")
    _seed_empty_sources(connection)
    click = date(2026, 8, 20)
    _family_a_and_b_sources(connection, click, ("run-a", "run-b"))
    earlier = _obs_row(run_id="run-earlier", observed_date=date(2026, 8, 25),
                       click_date=click, conversions=4.0)
    _create_table(connection, "raw_observations", _obs_columns(), [earlier])
    before = _table_contents(connection)
    calls = [
        _params(run_id="run-a"),
        _params(run_id="run-b", account_id=ACCOUNT_B_ID,
                observed_date=AS_OF + timedelta(days=1)),
    ]
    landed: list[tuple] = []
    for params in calls:
        _execute_insert(connection, params)
        rows = connection.execute(
            "SELECT * FROM raw_observations WHERE run_id = ?", [params["run_id"]],
        ).fetchall()
        # Three grains, each with two bases and two actions, from this run's
        # rows of this account only.
        assert len(rows) == 12
        column = OBSERVATION_COLUMNS.index
        for row in rows:
            assert row[column("account_id")] == params["account_id"]
            assert row[column("observed_date")] == params["observed_date"]
            assert row[column("lag")] == (params["observed_date"] - click).days
        assert {
            (row[column("grain")], row[column("metric_basis")]) for row in rows
        } == {
            (grain, basis)
            for grain in ("campaign", "asset_group", "asset")
            for basis in ("PRIMARY", "ALL_CONVERSIONS", "CONVERSION_ACTION")
        }
        landed.extend(rows)
    after = _table_contents(connection)
    assert after.pop("raw_observations") == sorted([earlier, *landed], key=repr)
    before.pop("raw_observations")
    assert after == before


def test_family_a_not_summed_from_family_b():
    """PRIMARY and ALL_CONVERSIONS come from the volume rows (3 and 5), never
    from the sum of the action rows (2 and 2); each action keeps its own row."""
    connection = duckdb.connect(":memory:")
    _seed_empty_sources(connection)
    click = date(2026, 8, 20)
    _family_a_and_b_sources(connection, click, ("run-seed",))
    column = OBSERVATION_COLUMNS.index
    rows = _execute_select(connection, _params())
    for grain in ("campaign", "asset_group", "asset"):
        readings = sorted(
            (row[column("metric_basis")], row[column("conversion_action")],
             row[column("conversions")], row[column("conversions_value")])
            for row in rows if row[column("grain")] == grain
        )
        assert readings == [
            ("ALL_CONVERSIONS", None, 5.0, 50.0),
            ("CONVERSION_ACTION", "customers/1/conversionActions/8", 1.0, 10.0),
            ("CONVERSION_ACTION", "customers/1/conversionActions/9", 1.0, 10.0),
            ("PRIMARY", None, 3.0, 30.0),
        ], grain


def test_observe_calls_run_query_with_real_signature(bq_client, monkeypatch):
    seen: list[dict[str, Any]] = []

    def fake_run_query(
        client: Any,
        sql: str,
        params: Any,
        maximum_bytes_billed: int,
        dry_run: bool,
        timeout_seconds: float | None,
        job_labels: Any,
        job_id_prefix: str | None = None,
        *,
        load_path: bool = False,
    ) -> Any:
        seen.append(
            {
                "sql": sql,
                "params": dict(params),
                "maximum_bytes_billed": maximum_bytes_billed,
                "dry_run": dry_run,
                "timeout_seconds": timeout_seconds,
                "job_labels": dict(job_labels),
            }
        )
        return type("R", (), {"bytes_processed": 0, "rows": iter(()), "job_id": "j1"})()

    monkeypatch.setattr("pmax_pack.observe.run_query", fake_run_query)
    local_date = AS_OF + timedelta(days=1)
    _observe(
        bq_client,
        observed_dates={ACCOUNT: local_date},
        snapshot_date=AS_OF,
    )
    assert len(seen) == 1
    call = seen[0]
    assert call["params"]["run_id"] == "run-seed"
    assert call["params"]["account_id"] == ACCOUNT_ID
    assert call["params"]["observed_date"] == local_date
    assert call["params"]["snapshot_date"] == AS_OF
    assert call["params"]["snapshot_date"] != call["params"]["observed_date"]
    assert call["maximum_bytes_billed"] == DEFAULT_MAXIMUM_BYTES_BILLED
    assert call["dry_run"] is False
    assert call["job_labels"] == {"app": "pmax", "env": "prod", "run_id": "run-seed"}
    assert call["sql"].startswith("INSERT INTO")


def test_observe_stage_binds_after_load_before_backfill(
    bq_client, storage_client, families_a_to_d_only,
):
    names = list(stages_for_mode("run"))
    assert names.index("load") < names.index("observe") < names.index("backfill")
    stage = bind_observe_stage(
        bq_client=bq_client,
        ledger=Ledger(bq_client, PROJECT, OPS, now_fn=lambda: NOW),
        project=PROJECT,
        raw_dataset=RAW,
        ops_dataset=OPS,
        report_bucket=BUCKET,
    )
    assert stage.name == "observe"
    order: list[str] = []

    def mark(name: str):
        def _fn(ctx: RunContext) -> None:
            order.append(name)

        return _fn

    from pmax_pack.pipeline import Stage

    load = bind_load_stage(
        bq_client=bq_client,
        staging={},
        project=PROJECT,
        dataset=RAW,
    )
    observe = bind_observe_stage(
        bq_client=bq_client,
        ledger=Ledger(bq_client, PROJECT, OPS, now_fn=lambda: NOW),
        project=PROJECT,
        raw_dataset=RAW,
        ops_dataset=OPS,
        report_bucket=BUCKET,
    )
    backfill = Stage("backfill", mark("backfill"))
    ledger = Ledger(bq_client, PROJECT, OPS, now_fn=lambda: NOW)
    from pmax_pack.ledger import Lease

    lease = Lease(storage_client, BUCKET, "lease.json")
    status = run_stages(
        [load, observe, backfill],
        _ctx(),
        ledger,
        lease,
        now_fn=lambda: NOW,
    )
    assert status == "SUCCESS"
    stage_rows = [row for table, rows in bq_client.inserts if table.endswith(".stages") for row in rows]
    sequence = [
        (row["stage"], row["status"], row["account_id"]) for row in stage_rows
    ]
    assert sequence == [
        ("load", "STARTED", None),
        ("load", "SUCCESS", None),
        ("observe", "STARTED", None),
        ("observe", "SUCCESS", ACCOUNT_ID),
        ("observe", "SUCCESS", None),
        ("backfill", "STARTED", None),
        ("backfill", "SUCCESS", None),
    ]


def test_first_snapshot_write_once_on_successful_observe(bq_client):
    _observe(bq_client, run_id="run-seed")
    first_inserts = [
        rows[0]
        for table, rows in bq_client.inserts
        if table.endswith(".first_snapshot")
    ]
    assert len(first_inserts) == 1
    assert first_inserts[0]["first_snapshot_date"] == AS_OF.isoformat()
    bq_client.query_rows = [
        {"first_snapshot_date": AS_OF, "account_id": ACCOUNT_ID, "run_id": "run-seed"}
    ]
    _observe(bq_client, run_id="run-again")
    first_inserts = [
        rows[0]
        for table, rows in bq_client.inserts
        if table.endswith(".first_snapshot")
    ]
    assert len(first_inserts) == 1


def test_landed_includes_primary_all_conversions_and_named_action():
    connection = duckdb.connect(":memory:")
    _seed_empty_sources(connection)
    click = date(2026, 8, 20)
    _create_table(
        connection,
        "volume_asset",
        _volume_columns("asset"),
        [
            (
                "run-seed",
                ACCOUNT_ID,
                11,
                22,
                33,
                "HEADLINE",
                click,
                "SEARCH",
                1.0,
                10.0,
                2.0,
                20.0,
            )
        ],
    )
    _create_table(
        connection,
        "conv_asset",
        _conv_columns("asset"),
        [
            (
                "run-seed",
                ACCOUNT_ID,
                11,
                22,
                33,
                "HEADLINE",
                click,
                "SEARCH",
                1.0,
                10.0,
                1.0,
                10.0,
                "customers/1/conversionActions/9",
                "Purchase",
            )
        ],
    )
    rows = _execute_select(connection, _params())
    bases = {
        (
            row[OBSERVATION_COLUMNS.index("metric_basis")],
            row[OBSERVATION_COLUMNS.index("conversions")],
            row[OBSERVATION_COLUMNS.index("conversion_action")],
        )
        for row in rows
        if row[OBSERVATION_COLUMNS.index("grain")] == "asset"
    }
    assert ("PRIMARY", 1.0, None) in bases
    assert ("ALL_CONVERSIONS", 2.0, None) in bases
    assert ("CONVERSION_ACTION", 1.0, "customers/1/conversionActions/9") in bases


def _dummy_query_result() -> Any:
    return type("R", (), {"bytes_processed": 0, "rows": iter(()), "job_id": "j1"})()


def test_account_filtered_export_isolates_each_account(bq_client):
    result = _observe(
        bq_client,
        accounts=[ACCOUNT, ACCOUNT_B],
        observed_dates={ACCOUNT: AS_OF, ACCOUNT_B: AS_OF},
    )
    assert result["observe_jobs"] == 2
    exports = [
        (query, config)
        for query, config in zip(bq_client.queries, bq_client.job_configs)
        if "EXPORT DATA" in query
    ]
    assert len(exports) == 2
    connection = duckdb.connect(":memory:")
    click = date(2026, 8, 20)
    _create_table(connection, "raw_observations", _obs_columns(), [
        _obs_row(run_id="run-seed", observed_date=day, click_date=click,
                 conversions=1.0, account_id=account)
        for account in (ACCOUNT_ID, ACCOUNT_B_ID)
        for day in (AS_OF - timedelta(days=1), AS_OF)
    ])
    by_account: dict[int, str] = {}
    for sql, job_config in exports:
        params = {p.name: p.value for p in job_config.query_parameters}
        account_id = int(params["account_id"])
        by_account[account_id] = sql
        rows = connection.execute(
            _duckdb_sql(sql.split(") AS\n", 1)[1], params)).fetchall()
        assert {
            (row[OBSERVATION_COLUMNS.index("account_id")],
             row[OBSERVATION_COLUMNS.index("observed_date")]) for row in rows
        } == {(account_id, AS_OF)}
        # EXPORT DATA runs only in BigQuery, so its target object and the
        # absence of a partition decorator are read as text.
        assert "$" not in sql.split("OPTIONS", 1)[1]
        assert observation_export_uri(BUCKET, str(account_id), AS_OF) in sql
        assert observation_export_sql(
            PROJECT, RAW, BUCKET, str(account_id), AS_OF
        ) == sql
    assert set(by_account) == {ACCOUNT_ID, ACCOUNT_B_ID}
    assert observation_export_uri(BUCKET, ACCOUNT_B, AS_OF) not in by_account[ACCOUNT_ID]
    assert observation_export_uri(BUCKET, ACCOUNT, AS_OF) not in by_account[ACCOUNT_B_ID]
    fixture_a = [
        _obs_row(
            run_id="run-seed",
            observed_date=AS_OF,
            click_date=date(2026, 8, 20),
            conversions=1.0,
            account_id=ACCOUNT_ID,
        )
    ]
    fixture_b = [
        _obs_row(
            run_id="run-seed",
            observed_date=AS_OF,
            click_date=date(2026, 8, 20),
            conversions=9.0,
            account_id=ACCOUNT_B_ID,
            asset_id=77,
        )
    ]
    restored_a = _avro_roundtrip(fixture_a)
    restored_b = _avro_roundtrip(fixture_b)
    assert restored_a == fixture_a
    assert restored_b == fixture_b
    assert {row[OBSERVATION_COLUMNS.index("account_id")] for row in restored_a} == {
        ACCOUNT_ID
    }
    assert {row[OBSERVATION_COLUMNS.index("account_id")] for row in restored_b} == {
        ACCOUNT_B_ID
    }


def test_first_snapshot_marker_precedes_success_and_export(bq_client):
    result = _observe(bq_client)
    assert result["export_warnings"] == 0
    stage_idx = next(
        i
        for i, (kind, payload) in enumerate(bq_client.calls)
        if kind == "insert_rows_json" and str(payload).endswith(".stages")
    )
    export_idx = next(
        i
        for i, (kind, payload) in enumerate(bq_client.calls)
        if kind == "query" and "EXPORT DATA" in str(payload)
    )
    seed_idx = next(
        i
        for i, (kind, payload) in enumerate(bq_client.calls)
        if kind == "insert_rows_json" and str(payload).endswith(".first_snapshot")
    )
    assert seed_idx < stage_idx < export_idx
    stage_rows = [
        row
        for table, rows in bq_client.inserts
        if table.endswith(".stages")
        for row in rows
    ]
    assert stage_rows[0]["status"] == "SUCCESS"
    assert stage_rows[0]["account_id"] == ACCOUNT_ID
    assert stage_rows[0]["stage"] == "observe"


def test_non_returning_export_job_warns_and_run_succeeds(bq_client, caplog):
    bq_client.extract_hangs = True
    with caplog.at_level(logging.WARNING):
        result = _observe(bq_client)
    assert result["observe_jobs"] == 1
    assert result["export_warnings"] == 1
    export_jobs = [job for job in bq_client.query_jobs if "EXPORT DATA" in job.query]
    assert len(export_jobs) == 1
    assert export_jobs[0].result_timeouts == [DEFAULT_EXPORT_TIMEOUT_SECONDS]
    assert "observation avro export failed" in caplog.text
    snapshots = [
        row
        for table, rows in bq_client.inserts
        if table.endswith(".first_snapshot")
        for row in rows
    ]
    assert len(snapshots) == 1


def test_sibling_insert_failure_seeds_only_successful_account(
    bq_client, monkeypatch
):
    fail_second = {"on": True}

    def fake_run_query(
        client: Any,
        sql: str,
        params: Any,
        maximum_bytes_billed: int,
        dry_run: bool,
        timeout_seconds: float | None,
        job_labels: Any,
    ) -> Any:
        if fail_second["on"] and int(params["account_id"]) == ACCOUNT_B_ID:
            raise RuntimeError("insert failed")
        return _dummy_query_result()

    monkeypatch.setattr("pmax_pack.observe.run_query", fake_run_query)
    with pytest.raises(RuntimeError, match="insert failed"):
        _observe(
            bq_client,
            accounts=[ACCOUNT, ACCOUNT_B],
            observed_dates={ACCOUNT: AS_OF, ACCOUNT_B: AS_OF},
        )
    snapshots = [
        row
        for table, rows in bq_client.inserts
        if table.endswith(".first_snapshot")
        for row in rows
    ]
    assert [row["account_id"] for row in snapshots] == [ACCOUNT_ID]
    assert snapshots[0]["first_snapshot_date"] == AS_OF.isoformat()
    success_accounts = [
        row["account_id"]
        for table, rows in bq_client.inserts
        if table.endswith(".stages")
        for row in rows
        if row["status"] == "SUCCESS"
    ]
    assert success_accounts == [ACCOUNT_ID]
    fail_second["on"] = False
    retry_day = date(2026, 9, 2)
    _observe(
        bq_client,
        accounts=[ACCOUNT_B],
        observed_dates={ACCOUNT_B: retry_day},
        run_id="run-retry",
    )
    snapshots = [
        row
        for table, rows in bq_client.inserts
        if table.endswith(".first_snapshot")
        for row in rows
    ]
    by_account = {
        row["account_id"]: row["first_snapshot_date"] for row in snapshots
    }
    assert by_account[ACCOUNT_ID] == AS_OF.isoformat()
    assert by_account[ACCOUNT_B_ID] == retry_day.isoformat()


def test_per_account_observed_dates_change_params_and_lags(
    bq_client, monkeypatch
):
    seen: list[dict[str, Any]] = []

    def fake_run_query(
        client: Any,
        sql: str,
        params: Any,
        maximum_bytes_billed: int,
        dry_run: bool,
        timeout_seconds: float | None,
        job_labels: Any,
    ) -> Any:
        seen.append(dict(params))
        return _dummy_query_result()

    monkeypatch.setattr("pmax_pack.observe.run_query", fake_run_query)
    day_a = date(2026, 9, 1)
    day_b = date(2026, 9, 2)
    _observe(
        bq_client,
        accounts=[ACCOUNT, ACCOUNT_B],
        observed_dates={ACCOUNT: day_a, ACCOUNT_B: day_b},
    )
    by_account = {call["account_id"]: call["observed_date"] for call in seen}
    assert by_account == {ACCOUNT_ID: day_a, ACCOUNT_B_ID: day_b}
    click = date(2026, 8, 20)
    connection = duckdb.connect(":memory:")
    _seed_empty_sources(connection)
    _create_table(
        connection,
        "volume_asset",
        _volume_columns("asset"),
        [_volume_asset_row("run-seed", click, 1.0)],
    )
    rows_a = _execute_select(connection, _params(observed_date=day_a))
    rows_b = _execute_select(connection, _params(observed_date=day_b))

    def _lag(rows: list[tuple[Any, ...]]) -> int:
        primary = [
            row
            for row in rows
            if row[OBSERVATION_COLUMNS.index("metric_basis")] == "PRIMARY"
            and row[OBSERVATION_COLUMNS.index("grain")] == "asset"
            and row[OBSERVATION_COLUMNS.index("click_date")] == click
        ]
        assert len(primary) == 1
        return int(primary[0][OBSERVATION_COLUMNS.index("lag")])

    assert _lag(rows_a) == (day_a - click).days
    assert _lag(rows_b) == (day_b - click).days
    assert _lag(rows_a) != _lag(rows_b)

def test_selection_requires_the_accounts_own_success_event():
    """SUCCESS for account A only must select only A's rows even
    when the run also landed rows for account B (per-account event keying)."""
    con = duckdb.connect()
    _seed_empty_sources(con)
    _create_table(
        con,
        "raw_observations",
        _obs_columns(),
        [
            _obs_row(
                run_id="run-seed",
                observed_date=AS_OF,
                click_date=AS_OF - timedelta(days=2),
                conversions=2.0,
                account_id=ACCOUNT_ID,
            ),
            _obs_row(
                run_id="run-seed",
                observed_date=AS_OF,
                click_date=AS_OF - timedelta(days=2),
                conversions=5.0,
                account_id=ACCOUNT_B_ID,
            ),
        ],
    )
    _create_table(
        con,
        "stages",
        _stage_columns(),
        [("run-seed", "observe", "SUCCESS", ACCOUNT_ID)],
    )
    sql = selected_observations_sql(PROJECT, RAW, OPS)
    rows = con.execute(_duckdb_sql(sql, {})).fetchall()
    idx = list(OBSERVATION_COLUMNS).index("account_id")
    accounts = {row[idx] for row in rows}
    assert ACCOUNT_ID in accounts
    assert ACCOUNT_B_ID not in accounts


def test_binder_override_map_changes_an_accounts_observed_date(bq_client):
    """The documented observed_date_by_account override is honored."""
    from datetime import date as _date

    from pmax_pack.pipeline import RunContext, bind_observe_stage

    ledger = Ledger(bq_client, PROJECT, OPS, now_fn=lambda: NOW)
    override_date = _date(2026, 8, 30)
    stage = bind_observe_stage(
        bq_client=bq_client,
        ledger=ledger,
        project=PROJECT,
        raw_dataset=RAW,
        ops_dataset=OPS,
        report_bucket=BUCKET,
        observed_date_by_account={ACCOUNT_B: override_date},
    )
    ctx = _ctx(accounts_resolved=[ACCOUNT, ACCOUNT_B])
    stage.fn(ctx)
    insert_dates = set()
    parameter_pairs: set[tuple[str, str]] = set()
    for cfg in bq_client.job_configs:
        values = {
            prm.name: str(prm.value)
            for prm in getattr(cfg, "query_parameters", []) or []
        }
        for prm in getattr(cfg, "query_parameters", []) or []:
            if prm.name == "observed_date":
                insert_dates.add(str(prm.value))
        if "observed_date" in values and "snapshot_date" in values:
            parameter_pairs.add(
                (values["observed_date"], values["snapshot_date"])
            )
    assert str(AS_OF) in insert_dates
    assert str(override_date) in insert_dates
    assert (str(override_date), str(AS_OF)) in parameter_pairs


def test_binder_future_local_day_keeps_explicit_utc_snapshot_date(bq_client):
    """A future local observed day must not replace the run snapshot partition."""
    from pmax_pack.pipeline import bind_observe_stage

    ledger = Ledger(bq_client, PROJECT, OPS, now_fn=lambda: NOW)
    future_local_date = AS_OF + timedelta(days=1)
    stage = bind_observe_stage(
        bq_client=bq_client,
        ledger=ledger,
        project=PROJECT,
        raw_dataset=RAW,
        ops_dataset=OPS,
        report_bucket=BUCKET,
        observed_date_by_account={ACCOUNT: future_local_date},
        snapshot_date=AS_OF,
    )

    stage.fn(_ctx())

    parameter_pairs = {
        (values["observed_date"], values["snapshot_date"])
        for cfg in bq_client.job_configs
        if (
            values := {
                prm.name: str(prm.value)
                for prm in getattr(cfg, "query_parameters", []) or []
            }
        )
        and "observed_date" in values
        and "snapshot_date" in values
    }
    assert (str(future_local_date), str(AS_OF)) in parameter_pairs


def test_two_account_exports_both_carry_bounded_timeouts(bq_client):
    """Every account's export result() is bounded, not just the first."""
    _observe(
        bq_client,
        accounts=[ACCOUNT, ACCOUNT_B],
        observed_dates={ACCOUNT: AS_OF, ACCOUNT_B: AS_OF},
    )
    export_jobs = [job for job in bq_client.query_jobs if "EXPORT DATA" in job.query]
    assert len(export_jobs) == 2
    for job in export_jobs:
        assert job.result_timeouts == [DEFAULT_EXPORT_TIMEOUT_SECONDS]


def test_export_holds_only_this_runs_row_set_when_the_partition_has_two(bq_client):
    """An earlier run's rows in the same partition stay out of the archive."""
    _observe(bq_client, run_id="run-2")
    exports = [
        (query, config)
        for query, config in zip(bq_client.queries, bq_client.job_configs)
        if "EXPORT DATA" in query
    ]
    assert len(exports) == 1
    sql, job_config = exports[0]
    params = {p.name: p.value for p in job_config.query_parameters}
    connection = duckdb.connect(":memory:")
    click = date(2026, 8, 20)
    _create_table(
        connection,
        "raw_observations",
        _obs_columns(),
        [
            _obs_row(run_id="run-1", observed_date=AS_OF, click_date=click, conversions=5.0),
            _obs_row(run_id="run-2", observed_date=AS_OF, click_date=click, conversions=7.0),
        ],
    )
    select = sql.split(") AS\n", 1)[1]
    rows = connection.execute(_duckdb_sql(select, params)).fetchall()
    assert {row[OBSERVATION_COLUMNS.index("run_id")] for row in rows} == {"run-2"}
    assert len(rows) == 1


def test_export_projection_matches_observation_columns():
    """The export SELECT list is exactly OBSERVATION_COLUMNS, so
    the fastavro drill (built from OBSERVATION_COLUMNS) cannot drift from the
    export SQL silently."""
    sql = observation_export_sql(PROJECT, RAW, BUCKET, ACCOUNT, AS_OF)
    connection = duckdb.connect(":memory:")
    # The log's columns in another order: the export must name its own.
    _create_table(connection, "raw_observations", list(reversed(_obs_columns())))
    cursor = connection.execute(_duckdb_sql(
        sql.split(") AS\n", 1)[1],
        {"observed_date": AS_OF, "account_id": ACCOUNT_ID, "run_id": "run-seed"}))
    assert [column[0] for column in cursor.description] == list(OBSERVATION_COLUMNS)


def test_binder_observation_bound_uses_each_accounts_local_day(bq_client):
    stage = bind_observe_stage(
        bq_client=bq_client, ledger=Ledger(bq_client, PROJECT, OPS),
        project=PROJECT, raw_dataset=RAW, ops_dataset=OPS, report_bucket=BUCKET,
        observed_date_by_account={str(ACCOUNT_ID): AS_OF + timedelta(days=1)},
        observation_days=38,
    )
    ctx = _ctx(window_start=AS_OF - timedelta(days=90))
    stage.fn(ctx)
    cfg = next(cfg for sql, cfg in zip(bq_client.queries, bq_client.job_configs)
               if sql.startswith("INSERT INTO"))
    params = {p.name: p.value for p in cfg.query_parameters}
    assert params["window_start"] == AS_OF + timedelta(days=1) - timedelta(days=38)
    assert params["window_start"] > ctx.window_start
    assert params["observed_date"] == AS_OF + timedelta(days=1)
    assert params["window_end"] == ctx.window_end


@pytest.mark.parametrize(("local_offset", "expected_offset"), [(-1, 0), (1, 1)])
def test_binder_local_day_clamps_only_below_fetch_start(
    monkeypatch, local_offset, expected_offset,
):
    captured = {}
    def observe(**kwargs):
        captured.update(kwargs)
        return {"observe_jobs": 1, "export_warnings": 0}
    monkeypatch.setattr("pmax_pack.observe.observe_accounts", observe)
    ctx = _ctx(window_start=AS_OF - timedelta(days=30), window_end=AS_OF)
    stage = bind_observe_stage(
        bq_client=object(), ledger=object(), project=PROJECT, raw_dataset=RAW,
        ops_dataset=OPS, report_bucket=BUCKET, observation_days=30,
        observed_date_by_account={ACCOUNT: AS_OF + timedelta(days=local_offset)},
    )
    stage.fn(ctx)
    assert captured["window_start"] == ctx.window_start + timedelta(days=expected_offset)


def test_trailing_local_day_never_synthesizes_zero_before_fetch(monkeypatch):
    with duckdb.connect() as connection:
        _seed_empty_sources(connection)
        fetch_start = AS_OF - timedelta(days=30)
        missing_day = fetch_start - timedelta(days=1)
        observed_date = AS_OF - timedelta(days=1)
        _create_table(connection, "raw_observations", _obs_columns(), [
            _obs_row(run_id="run-prior", observed_date=observed_date - timedelta(days=1),
                     click_date=day, conversions=6.0, asset_id=33)
            for day in (missing_day, fetch_start)
        ])
        _create_table(connection, "stages", _stage_columns(), [
            ("run-prior", "observe", "SUCCESS", ACCOUNT_ID),
        ])
        _complete_asset_snapshot(connection, "run-today", AS_OF, [33])
        rows = []
        def execute_observe(**kwargs):
            rows.extend(_execute_select(connection, _params(
                run_id="run-today", observed_date=observed_date, snapshot_date=AS_OF,
                window_start=kwargs["window_start"], window_end=kwargs["window_end"],
            )))
            return {"observe_jobs": 1, "export_warnings": 0}
        monkeypatch.setattr("pmax_pack.observe.observe_accounts", execute_observe)
        stage = bind_observe_stage(
            bq_client=object(), ledger=object(), project=PROJECT, raw_dataset=RAW,
            ops_dataset=OPS, report_bucket=BUCKET, observation_days=30,
            observed_date_by_account={ACCOUNT: observed_date},
        )
        stage.fn(_ctx(window_start=fetch_start, window_end=AS_OF))
        click_dates = {row[OBSERVATION_COLUMNS.index("click_date")] for row in rows}
        assert click_dates == {fetch_start}
        assert all(row[OBSERVATION_COLUMNS.index("conversions")] == 0 for row in rows)


def test_prior_lag_zero_never_carries_as_synthetic_zero():
    with duckdb.connect() as connection:
        _seed_empty_sources(connection)
        _create_table(connection, "raw_observations", _obs_columns(), [
            _obs_row(run_id="run-prior", observed_date=AS_OF,
                     click_date=AS_OF - timedelta(days=lag), conversions=6.0, asset_id=33)
            for lag in (0, 1)
        ])
        _create_table(connection, "stages", _stage_columns(), [
            ("run-prior", "observe", "SUCCESS", ACCOUNT_ID),
        ])
        _complete_asset_snapshot(connection, "run-today", AS_OF, [33])
        rows = _execute_select(connection, _params(run_id="run-today", window_end=AS_OF))
        assert {row[OBSERVATION_COLUMNS.index("lag")] for row in rows} == {1}
        assert all(row[OBSERVATION_COLUMNS.index("conversions")] == 0 for row in rows)


def test_observe_and_export_jobs_share_env_labels_and_bytes_cap(bq_client):
    from pmax_pack.labels import label_value
    run_id = "Run / With Spaces"
    stage = bind_observe_stage(
        bq_client=bq_client, ledger=Ledger(bq_client, PROJECT, OPS),
        project=PROJECT, raw_dataset=RAW, ops_dataset=OPS, report_bucket=BUCKET,
        env="verify", maximum_bytes_billed=1234, observation_days=30,
    )
    stage.fn(_ctx(run_id=run_id))
    jobs = [(sql, cfg) for sql, cfg in zip(bq_client.queries, bq_client.job_configs)
            if sql.startswith("INSERT INTO") or sql.startswith("EXPORT DATA")]
    assert len(jobs) == 2
    for sql, cfg in jobs:
        assert cfg.labels == {"app": "pmax", "env": "verify", "run_id": label_value(run_id)}
        assert cfg.maximum_bytes_billed == 1234


def test_binder_two_local_days_keep_each_accounts_bound_and_observed_date(bq_client):
    local_dates = {ACCOUNT: AS_OF - timedelta(days=1), ACCOUNT_B: AS_OF + timedelta(days=1)}
    ctx = _ctx(
        accounts_configured=[ACCOUNT, ACCOUNT_B],
        accounts_resolved=[ACCOUNT, ACCOUNT_B],
        window_start=AS_OF - timedelta(days=90),
    )
    stage = bind_observe_stage(
        bq_client=bq_client, ledger=Ledger(bq_client, PROJECT, OPS),
        project=PROJECT, raw_dataset=RAW, ops_dataset=OPS, report_bucket=BUCKET,
        observed_date_by_account=local_dates, observation_days=38,
    )
    assert stage.fn(ctx) == {"observe_jobs": 2, "export_warnings": 0}
    inserted = [
        {param.name: param.value for param in cfg.query_parameters}
        for sql, cfg in zip(bq_client.queries, bq_client.job_configs)
        if sql.startswith("INSERT INTO")
    ]
    assert len(inserted) == 2
    assert {
        params["account_id"]: (params["window_start"], params["observed_date"])
        for params in inserted
    } == {
        ACCOUNT_ID: (AS_OF - timedelta(days=39), AS_OF - timedelta(days=1)),
        ACCOUNT_B_ID: (AS_OF - timedelta(days=37), AS_OF + timedelta(days=1)),
    }
    assert all(params["window_start"] > ctx.window_start for params in inserted)
    assert all(params["window_end"] == ctx.window_end for params in inserted)
