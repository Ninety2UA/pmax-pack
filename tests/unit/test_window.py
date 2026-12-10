"""Daily window derivation and rendered DML contract."""
from __future__ import annotations

import re
from datetime import date, timedelta
from types import SimpleNamespace

import duckdb
import pytest
from google.api_core.exceptions import NotFound
from sqlglot import exp, parse

from sql.harness import create_table_from_fields, run

from pmax_pack import cli
from pmax_pack.config import Datasets, Tolerances
from pmax_pack.pipeline import RunContext
from pmax_pack.runner import load_manifest, render
from pmax_pack.schema import RAW_TABLES


# The raw tables the observation depth query reads.
_DEPTH_TABLES = (
    "entities_customer", "entities_conversion_action", "conv_campaign", "conv_asset_group",
    "lag_campaign", "lag_asset_group",
)


def _config() -> SimpleNamespace:
    return SimpleNamespace(
        deployment=SimpleNamespace(project="fixture-project"),
        datasets=Datasets(),
        cohort_days=[1, 7, 30, 90],
        reporting_window_days=90,
        storage="window",
        env="ci",
        restatement_margin_days=7,
        tolerances=Tolerances(),
        api_version="v25",
    )


def test_window_uses_longest_complete_family_d_lookback(monkeypatch) -> None:
    captured_sql: list[str] = []

    def family_d_window(_client, sql, *args, **kwargs):
        captured_sql.append(sql)
        return [{"max_window_days": 30, "account_count": 1}]

    monkeypatch.setattr(
        cli,
        "_query_rows",
        family_d_window,
    )

    contract = cli._window_contract(
        object(),
        project="fixture-project",
        raw_dataset="pmax_raw",
        ops_dataset="pmax_ops",
        accounts=["1234567890"],
        as_of=date(2026, 8, 25),
        cohort_days=[1, 7, 30, 90],
        restatement_margin_days=7,
        run_id="fixture-run",
        config=_config(),
    )

    assert contract.window_start == date(2026, 5, 27)
    assert contract.window_days == 90
    assert contract.observation_days == 90
    assert contract.window_source == "reporting_window"
    assert contract.observation_source == "family_d"
    # The customer snapshot and its action rows each carry the 37-month
    # bound, and the action rows join the snapshot on its day, so either bound
    # alone keeps an older snapshot out: dropping one changes no row. Each
    # also limits the partitions BigQuery scans, which only the text can show.
    # Which rows win, both bounds included, is executed in
    # test_window_query_reads_the_latest_complete_snapshot_from_its_own_load.
    for alias in ("a", "c"):
        assert (
            f"{alias}.snapshot_date BETWEEN DATE_SUB(@as_of, INTERVAL 37 MONTH) "
            "AND @as_of"
        ) in captured_sql[0]


def _snapshot_choice_rows(sql: str, params: dict[str, object]) -> list[dict[str, object]]:
    """Two complete snapshots of one account, the later one written by two
    successful loads, plus loads and snapshots that must not count.

    The as_of day is 2026-08-25, so 37 months back is 2023-07-25.
    """
    connection = duckdb.connect(":memory:")
    for table in _DEPTH_TABLES:
        create_table_from_fields(connection, table, RAW_TABLES[table].fields)
    connection.execute(
        """
        CREATE TABLE stages (run_id VARCHAR, status VARCHAR, stage VARCHAR,
          account_id BIGINT, event_ts TIMESTAMP);
        INSERT INTO stages VALUES
          ('load-0824', 'SUCCESS', 'load', NULL, TIMESTAMP '2026-08-24 10:00:00'),
          ('load-0825-a', 'SUCCESS', 'load', NULL, TIMESTAMP '2026-08-25 09:00:00'),
          ('load-0825-b', 'SUCCESS', 'load', NULL, TIMESTAMP '2026-08-25 10:00:00'),
          -- Its first event succeeded, its last failed: the last event decides.
          ('load-0825-c', 'SUCCESS', 'load', NULL, TIMESTAMP '2026-08-25 11:00:00'),
          ('load-0825-c', 'FAILED', 'load', NULL, TIMESTAMP '2026-08-25 11:30:00'),
          -- A success older than 37 months does not count.
          ('load-0825-d', 'SUCCESS', 'load', NULL, TIMESTAMP '2023-07-01 10:00:00'),
          ('load-2023', 'SUCCESS', 'load', NULL, TIMESTAMP '2026-08-20 10:00:00');
        INSERT INTO entities_customer (account_id, snapshot_date, run_id) VALUES
          (101, DATE '2026-08-24', 'load-0824'),
          (101, DATE '2026-08-25', 'load-0825-a'),
          (101, DATE '2026-08-25', 'load-0825-b'),
          (101, DATE '2026-08-25', 'load-0825-c'),
          (101, DATE '2026-08-25', 'load-0825-d'),
          -- A snapshot older than 37 months is not read.
          (202, DATE '2023-07-01', 'load-2023');
        INSERT INTO entities_conversion_action
          (account_id, snapshot_date, run_id, conversion_action_id,
           click_through_lookback_window_days, status) VALUES
          (101, DATE '2026-08-24', 'load-0824', 1, 90, 'ENABLED'),
          (101, DATE '2026-08-25', 'load-0825-a', 1, 60, 'ENABLED'),
          (101, DATE '2026-08-25', 'load-0825-b', 1, 30, 'ENABLED'),
          (101, DATE '2026-08-25', 'load-0825-c', 1, 7, 'ENABLED'),
          (101, DATE '2026-08-25', 'load-0825-d', 1, 3, 'ENABLED'),
          (202, DATE '2023-07-01', 'load-2023', 1, 45, 'ENABLED');
        """
    )
    return run(connection, sql, {"as_of": params["as_of"]})


def test_window_query_reads_the_latest_complete_snapshot_from_its_own_load(monkeypatch) -> None:
    """The window query runs in DuckDB. The latest snapshot day wins over an
    earlier one, and of two successful loads of that day the greater run_id;
    its actions come from that load only. A load whose last event failed, a
    success older than 37 months and a snapshot older than 37 months do not
    count."""
    executed: list[dict[str, object]] = []

    def query(_client, sql, params, **kwargs):
        rows = _snapshot_choice_rows(sql, params)
        executed.extend(rows)
        return rows

    monkeypatch.setattr(cli, "_query_rows", query)
    config = _config()
    config.reporting_window_days = 20
    cli._window_contract(
        object(), config=config, project="fixture-project", raw_dataset="pmax_raw",
        ops_dataset="pmax_ops", accounts=["101", "202"], as_of=date(2026, 8, 25),
        cohort_days=[1, 7], restatement_margin_days=7, run_id="fixture-run",
    )
    [row] = executed
    assert [(a["account_id"], a["window_days"]) for a in row["actions"]] == [(101, 30)]
    assert row["account_count"] == 1


def test_observation_falls_back_to_config_without_narrowing_reporting_window(monkeypatch) -> None:
    monkeypatch.setattr(cli, "_query_rows", lambda *args, **kwargs: [])

    fallback = cli._window_contract(
        object(),
        project="fixture-project",
        raw_dataset="pmax_raw",
        ops_dataset="pmax_ops",
        accounts=["1234567890"],
        as_of=date(2026, 8, 25),
        cohort_days=[1, 7, 30, 90],
        restatement_margin_days=7,
        run_id="fixture-run",
        config=_config(),
    )
    bounded = cli._window_contract(
        object(),
        project="fixture-project",
        raw_dataset="pmax_raw",
        ops_dataset="pmax_ops",
        accounts=["1234567890"],
        as_of=date(2026, 8, 25),
        cohort_days=[1, 7, 30, 90],
        restatement_margin_days=7,
        run_id="fixture-run",
        config=_config(),
    )

    assert fallback.window_start == date(2026, 5, 27)
    assert fallback.window_days == 90
    assert fallback.observation_days == 90
    assert fallback.observation_source == "config_fallback"
    assert bounded.window_start == fallback.window_start
    assert bounded.window_days == 90
    assert bounded.observation_source == "config_fallback"


def test_window_not_found_is_first_deploy_config_fallback(monkeypatch) -> None:
    def missing_tables(*args, **kwargs):
        raise NotFound("raw tables absent")

    monkeypatch.setattr(cli, "_query_rows", missing_tables)
    contract = cli._window_contract(
        object(),
        project="fixture-project",
        raw_dataset="pmax_raw",
        ops_dataset="pmax_ops",
        accounts=["1234567890"],
        as_of=date(2026, 8, 25),
        cohort_days=[1, 7, 30, 90],
        restatement_margin_days=7,
        run_id="fixture-run",
        config=_config(),
    )

    assert contract.window_start == date(2026, 5, 27)
    assert contract.observation_source == "config_fallback"
    assert contract.window_reason == "raw tables absent"


def _duckdb_window_rows(
    sql: str,
    params: dict[str, object],
    *,
    complete: bool,
) -> list[dict[str, object]]:
    connection = duckdb.connect(":memory:")
    for table in _DEPTH_TABLES:
        create_table_from_fields(connection, table, RAW_TABLES[table].fields)
    connection.execute(
        """
        CREATE TABLE stages (
          run_id VARCHAR, status VARCHAR, stage VARCHAR,
          account_id BIGINT, event_ts TIMESTAMP
        );
        INSERT INTO stages VALUES
          ('z-load-stale', 'SUCCESS', 'load', NULL, TIMESTAMP '2022-08-25 10:00:00'),
          ('load-backdated', 'SUCCESS', 'load', NULL, TIMESTAMP '2026-08-23 10:00:00'),
          ('load-old', 'SUCCESS', 'load', NULL, TIMESTAMP '2026-08-24 10:00:00'),
          ('load-latest', 'SUCCESS', 'load', NULL, TIMESTAMP '2026-08-25 10:00:00');
        INSERT INTO entities_customer (account_id, snapshot_date, run_id) VALUES
          (101, DATE '2026-08-24', 'load-old'),
          (101, DATE '2026-08-25', 'z-load-stale'),
          (101, DATE '2026-08-25', 'load-latest'),
          (202, DATE '2022-08-25', 'load-backdated');
        INSERT INTO entities_conversion_action (account_id, snapshot_date, run_id, conversion_action_id, click_through_lookback_window_days, status) VALUES
          -- REMOVED in the older complete snapshot and not converting, so it
          -- never qualified inside the reporting window and does not size the
          -- depth; an action ENABLED there would (see the retired-action cases).
          (101, DATE '2026-08-24', 'load-old', 1, 90, 'REMOVED'),
          (101, DATE '2026-08-25', 'z-load-stale', 2, 365, 'ENABLED'),
          (101, DATE '2026-08-25', 'load-latest', 3, 30, 'ENABLED'),
          (101, DATE '2026-08-25', 'load-latest', 4, 45, 'ENABLED'),
          (202, DATE '2022-08-25', 'load-backdated', 5, 730, 'ENABLED');
        """
    )
    if complete:
        connection.execute(
            """
            INSERT INTO entities_customer (account_id, snapshot_date, run_id) VALUES
              (202, DATE '2026-08-25', 'load-latest');
            INSERT INTO entities_conversion_action (account_id, snapshot_date, run_id, conversion_action_id, click_through_lookback_window_days, status) VALUES
              (202, DATE '2026-08-25', 'load-latest', 6, 20, 'ENABLED'),
              (202, DATE '2026-08-25', 'load-latest', 7, 60, 'ENABLED')
            """
        )
    return run(connection, sql, {"as_of": params["as_of"]})


@pytest.mark.parametrize(
    ("complete", "expected_source", "expected_days"),
    [
        (True, "family_d", 68),
        (False, "config_fallback", 38),
    ],
)
def test_window_derivation_sql_executes_maxima_and_account_completeness(
    monkeypatch,
    complete: bool,
    expected_source: str,
    expected_days: int,
) -> None:
    executed_rows = []
    def query(_client, sql, params, **kwargs):
        rows = _duckdb_window_rows(sql, params, complete=complete)
        executed_rows.extend(rows)
        return rows
    monkeypatch.setattr(cli, "_query_rows", query)
    config = _config()
    config.reporting_window_days = 120
    contract = cli._window_contract(
        object(),
        project="fixture-project",
        raw_dataset="pmax_raw",
        ops_dataset="pmax_ops",
        accounts=["101", "202"],
        as_of=date(2026, 8, 25),
        cohort_days=[1, 7, 30],
        restatement_margin_days=7,
        run_id="fixture-run",
        config=config,
    )

    assert contract.observation_source == expected_source
    assert contract.observation_days == expected_days

    actions = executed_rows[0]["actions"]
    actual = {(action["account_id"], action["window_days"]) for action in actions}
    expected_actions = {(101, 30), (101, 45)}
    if complete:
        expected_actions |= {(202, 20), (202, 60)}
    assert actual == expected_actions


def test_rendered_click_keyed_statements_rebuild_the_context_window() -> None:
    manifest = load_manifest(cli._MANIFEST_PATH)
    config = _config()
    ctx = RunContext(
        run_id="fixture-run",
        mode="rebuild",
        as_of=date(2026, 8, 25),
        accounts_configured=["1234567890"],
        accounts_resolved=["1234567890"],
        image_digest="sha256:fixture",
        credential_fingerprint="fixture",
        checkpoint_hash="fixture",
        window_start=date(2026, 5, 27),
        window_end=date(2026, 8, 25),
        timezone="UTC",
        dry_run=True,
    )
    click_keyed = {
        "build_int_performance_asset",
        "build_int_performance_asset_group",
        "build_int_performance_campaign",
        "build_int_lookback_windows",
        "int_lag_prefix",
        "build_int_observation_cells",
        "build_mart_performance_campaign",
        "build_mart_performance_asset_group",
        "build_mart_performance_asset",
        "build_mart_cohort_campaign",
        "build_mart_cohort_asset_group",
        "build_mart_cohort_asset",
    }
    by_name = {step.name: step for step in manifest.steps}
    for name in click_keyed:
        rendered = render(by_name[name], config, ctx)
        # The two-sided bound limits the partitions BigQuery scans, which DuckDB
        # cannot show.
        assert "DATE_SUB(@as_of, INTERVAL 90 DAY)" in rendered, name
        assert "AND @as_of" in rendered, name
        partition_field = by_name[name].partition_field
        assert partition_field is not None
        assert re.search(
            rf"\b{partition_field}\s*=\s*@as_of\b", rendered, re.IGNORECASE
        ) is None, name
        delete_count = rendered.upper().count("DELETE FROM")
        window_predicates = re.findall(
            r"BETWEEN\s+DATE_SUB\(@as_of,\s*INTERVAL 90 DAY\)\s+AND\s+@as_of",
            rendered,
            re.IGNORECASE,
        )
        assert len(window_predicates) >= delete_count + 1, name

    # Raw entity snapshots are read by night or by history, never by window.
    for name in (
        "build_int_complete_snapshot_days",
        "build_int_entities_asset",
        "build_int_entities_asset_group",
        "build_int_entities_asset_group_signal",
        "build_int_entities_campaign_asset",
        "build_int_entities_campaign",
        "build_int_entities_conversion_action",
        "build_int_entities_customer_asset",
        "build_int_entities_customer",
    ):
        snapshot_sql = render(by_name[name], config, ctx)
        # Which snapshot partitions a statement reads is a BigQuery scan
        # property DuckDB cannot show.
        assert "snapshot_date = @as_of" in snapshot_sql
        assert "DATE_SUB(@as_of" not in snapshot_sql
    assert "v_performance_campaign" not in by_name
    assert "DATE_SUB(@as_of" not in render(
        by_name["v_int_entities_campaign"], config, ctx
    )


def _partitioned_click_sources(
    manifest: object,
    config: object,
    ctx: RunContext,
) -> dict[str, str]:
    sources = {
        name: spec.partition_field
        for name, spec in RAW_TABLES.items()
        if spec.partition_field in {"date", "click_date"}
    }
    for step in manifest.steps:
        if step.partition_field not in {"date", "click_date"}:
            continue
        for statement in parse(render(step, config, ctx), read="bigquery"):
            if isinstance(statement, exp.Insert):
                sources[statement.this.name] = step.partition_field
    return sources


def _assert_insert_sources_have_two_sided_windows(
    insert: exp.Insert,
    *,
    step_name: str,
    partitioned_sources: dict[str, str],
) -> None:
    for table in insert.expression.find_all(exp.Table):
        partition_column = partitioned_sources.get(table.name)
        if partition_column is None:
            continue
        select = table.find_ancestor(exp.Select)
        assert select is not None, (step_name, table.name)
        where = select.args.get("where")
        assert where is not None, (step_name, table.name, "missing WHERE")
        alias = table.alias_or_name
        bounds = [
            predicate
            for predicate in where.find_all(exp.Between)
            if isinstance(predicate.this, exp.Column)
            and predicate.this.name.lower() == partition_column
            and predicate.this.table in {"", alias}
        ]
        assert bounds, (step_name, table.name, partition_column)
        for predicate in bounds:
            assert predicate.args["low"].sql(dialect="bigquery") == (
                "DATE_SUB(@as_of, INTERVAL '90' DAY)"
            ), (step_name, table.name)
            assert predicate.args["high"].sql(dialect="bigquery") == (
                "@as_of"
            ), (step_name, table.name)


def test_every_as_of_click_date_predicate_has_two_sided_window_bounds() -> None:
    """Reject a missing source filter even when other INSERTs stay bounded."""
    manifest = load_manifest(cli._MANIFEST_PATH)
    config = _config()
    ctx = RunContext(
        run_id="fixture-run",
        mode="rebuild",
        as_of=date(2026, 8, 25),
        accounts_configured=["1234567890"],
        accounts_resolved=["1234567890"],
        image_digest="sha256:fixture",
        credential_fingerprint="fixture",
        checkpoint_hash="fixture",
        window_start=date(2026, 5, 27),
        window_end=date(2026, 8, 25),
        timezone="UTC",
        dry_run=True,
    )
    click_keyed = {
        "build_int_performance_asset",
        "build_int_performance_asset_group",
        "build_int_performance_campaign",
        "build_int_lookback_windows",
        "int_lag_prefix",
        "build_int_observation_cells",
        "build_mart_performance_campaign",
        "build_mart_performance_asset_group",
        "build_mart_performance_asset",
        "build_mart_cohort_campaign",
        "build_mart_cohort_asset_group",
        "build_mart_cohort_asset",
    }
    partitioned_sources = _partitioned_click_sources(manifest, config, ctx)
    inspected = 0

    for step in manifest.steps:
        if step.name not in click_keyed:
            continue
        for statement in parse(render(step, config, ctx), read="bigquery"):
            if not isinstance(statement, exp.Insert):
                continue
            _assert_insert_sources_have_two_sided_windows(
                statement,
                step_name=step.name,
                partitioned_sources=partitioned_sources,
            )
            inspected += 1

    assert inspected > 0


@pytest.mark.parametrize(
    ("source", "reason", "expected_anomaly"),
    [
        ("family_d", "latest complete family D", None),
        (
            "config_fallback",
            "raw tables absent",
            "observation bound fallback: raw tables absent",
        ),
    ],
)
def test_window_source_is_recorded_as_dedicated_report_line(
    monkeypatch,
    source: str,
    reason: str,
    expected_anomaly: str | None,
) -> None:
    state = cli._ExecutionState(
        window=cli._WindowContract(
            window_start=date(2026, 5, 27),
            window_days=90,
            window_source="reporting_window",
            observation_days=38,
            observation_source=source,
            window_reason=reason,
        )
    )
    captured: dict[str, object] = {}
    monkeypatch.setattr(cli, "_assertion_checks", lambda *args: [])
    monkeypatch.setattr(cli, "_table_metrics", lambda *args: [])
    monkeypatch.setattr(cli, "_cohort_metrics", lambda *args: ([], [], []))
    monkeypatch.setattr(cli, "_asset_participation_ratios", lambda *args: [])
    monkeypatch.setattr(cli, "_latest_parity", lambda *args: None)
    monkeypatch.setattr(
        cli,
        "_report_details",
        lambda *args: {
            "snapshot_gaps": [],
            "stale_cells": [],
            "frozen_chunks": [],
            "null_cost_cells": [],
            "anomalies": [],
        },
    )

    def capture_source(**kwargs):
        captured.update(kwargs)
        return object()

    monkeypatch.setattr(cli, "_report_source", capture_source)
    monkeypatch.setattr(
        "pmax_pack.report.build_report",
        lambda source: SimpleNamespace(source=source),
    )
    monkeypatch.setattr("pmax_pack.report.write_report", lambda *args, **k: "gs://report")
    ctx = SimpleNamespace(run_id="fixture-run")
    config = SimpleNamespace(buckets=SimpleNamespace(report_bucket="report-bucket"))

    cli._write_runtime_report(
        state=state,
        ctx=ctx,
        config=config,
        bq_client=object(),
        storage_client=object(),
        ledger=object(),
        lease=SimpleNamespace(crashed_run=None),
    )

    window_check = next(
        check for check in captured["checks"] if check.name == "window_contract"
    )
    assert window_check.passed is True
    assert window_check.observed == "reporting_window"
    assert window_check.expected == 90
    assert reason in window_check.detail
    assert "observation_bound=38" in window_check.detail
    anomalies = captured["details"]["anomalies"]
    if expected_anomaly is None:
        assert anomalies == []
    else:
        assert expected_anomaly in anomalies


@pytest.mark.parametrize(
    ("reporting", "rungs", "longest", "complete", "expected"),
    [(120, [0, 7, 30], 30, True, 38), (120, [0, 7, 30], 90, True, 98),
     (30, [0, 7, 30], 90, True, 30), (120, [0, 90], 30, True, 98),
     (120, [0, 90], 90, False, 98),
     (120, [0, 7, 30], 90, False, 38)],
)
def test_observation_bound_formula(monkeypatch, reporting, rungs, longest, complete, expected):
    config = _config()
    config.reporting_window_days = reporting
    monkeypatch.setattr(cli, "_query_rows", lambda *a, **k: [{
        "max_window_days": longest, "account_count": 1 if complete else 0,
    }])
    result = cli._window_contract(
        object(), config=config, project="fixture-project", raw_dataset="pmax_raw",
        ops_dataset="pmax_ops", accounts=["101"], as_of=date(2026, 8, 25),
        cohort_days=rungs, restatement_margin_days=7, run_id="fixture-run",
    )
    assert result.window_start == date(2026, 8, 25) - timedelta(days=reporting)
    assert result.window_days == reporting
    assert result.window_source == "reporting_window"
    assert result.observation_days == expected


@pytest.mark.parametrize(("reporting", "margin", "expected"), [
    (30, 7, ["unmeasurable rungs D30-D90", "full-margin coverage lost D23-D90"]),
    (90, 7, ["unmeasurable rungs D90-D90", "full-margin coverage lost D83-D90"]),
    (97, 7, ["unmeasurable rungs none", "full-margin coverage lost D90-D90"]),
    (97, 6, []), (98, 7, []),
])
def test_forfeited_action_report_ranges(monkeypatch, reporting, margin, expected):
    config = _config()
    config.reporting_window_days = reporting
    config.buckets = SimpleNamespace(report_bucket="fixture-bucket")
    monkeypatch.setattr(cli, "_query_rows", lambda *a, **k: [{
        "account_count": 1, "max_window_days": 90,
        "actions": [
            {"account_id": 101, "conversion_action_id": 5, "name": "Long action", "window_days": 90, "status": "ENABLED"},
            {"account_id": 101, "conversion_action_id": 6, "name": "Other long action", "window_days": 90, "status": "ENABLED"},
            {"account_id": 101, "conversion_action_id": 7, "name": "Short action", "window_days": 7, "status": "ENABLED"},
        ],
    }])
    contract = cli._window_contract(
        object(), config=config, project="fixture-project", raw_dataset="pmax_raw",
        ops_dataset="pmax_ops", accounts=["101"], as_of=date(2026, 8, 25),
        cohort_days=[0, 7, 30], restatement_margin_days=margin, run_id="fixture-run",
    )
    state = cli._ExecutionState(window=contract)
    captured = {}
    monkeypatch.setattr(cli, "_report_source", lambda **kwargs: captured.update(kwargs))
    monkeypatch.setattr("pmax_pack.report.build_report", lambda source: object())
    monkeypatch.setattr("pmax_pack.report.write_report", lambda *a, **k: "gs://fixture/report")
    cli._write_runtime_report(
        state=state, ctx=SimpleNamespace(dry_run=True), config=config,
        bq_client=object(), storage_client=object(), ledger=object(),
        lease=SimpleNamespace(crashed_run=None),
    )
    warnings = [c for c in captured["checks"] if c.name == "forfeited_action"]
    # The two identical consequences are one grouped warning.
    assert len(warnings) == (1 if expected else 0)
    for check in warnings:
        assert check.severity == "SOFT" and not check.passed
        assert check.detail.startswith("2 enabled action(s), window=90;")
        assert "Long action" in check.detail and "Other long action" in check.detail
        assert all(value in check.detail for value in expected)


def _retired_action_rows(
    sql: str, params: dict[str, object], case: str,
) -> list[dict[str, object]]:
    """One account, one ENABLED 30-day action and one 90-day action that is
    HIDDEN on the latest snapshot; ``case`` says what else the 90-day one did.

    The early snapshot is complete (its customer row exists and its load
    succeeded) unless the case says otherwise.
    """
    connection = duckdb.connect(":memory:")
    for table in _DEPTH_TABLES:
        create_table_from_fields(connection, table, RAW_TABLES[table].fields)
    latest_retired = {
        # Two cases: the latest snapshot drops the row, or lists it
        # with a shorter window.
        "enabled_earlier_row_removed": "",
        "converting_row_removed": "",
        "incomplete_evidence_row_removed": "",
        "enabled_earlier_window_shortened":
            ",\n          (101, DATE '2026-08-25', 'load-latest', 2, 'Retired', 30, 'HIDDEN')",
    }.get(case, ",\n          (101, DATE '2026-08-25', 'load-latest', 2, 'Retired', 90, 'HIDDEN')")
    connection.execute(
        f"""
        CREATE TABLE stages (run_id VARCHAR, status VARCHAR, stage VARCHAR,
          account_id BIGINT, event_ts TIMESTAMP);
        INSERT INTO stages VALUES
          ('load-early', 'SUCCESS', 'load', NULL, TIMESTAMP '2026-08-01 10:00:00'),
          ('load-latest', 'SUCCESS', 'load', NULL, TIMESTAMP '2026-08-25 10:00:00');
        INSERT INTO entities_customer (account_id, snapshot_date, run_id) VALUES
          (101, DATE '2026-08-25', 'load-latest');
        INSERT INTO entities_conversion_action
          (account_id, snapshot_date, run_id, conversion_action_id,
           conversion_action_name, click_through_lookback_window_days, status) VALUES
          (101, DATE '2026-08-25', 'load-latest', 1, 'Short', 30, 'ENABLED'){latest_retired};
        """
    )
    if case not in {"enabled_in_incomplete_snapshot", "incomplete_evidence_row_removed"}:
        connection.execute(
            "INSERT INTO entities_customer (account_id, snapshot_date, run_id) "
            "VALUES (101, DATE '2026-08-01', 'load-early')"
        )
    early_status = "HIDDEN" if case == "converting_row_removed" else "ENABLED"
    if case != "hidden_only":
        connection.execute(
            "INSERT INTO entities_conversion_action (account_id, snapshot_date, "
            "run_id, conversion_action_id, click_through_lookback_window_days, status) "
            f"VALUES (101, DATE '2026-08-01', 'load-early', 2, 90, '{early_status}')"
        )
    if case in {"converting_in_window", "converting_row_removed"}:
        connection.execute(
            "INSERT INTO conv_campaign (account_id, campaign_id, date, "
            "conversion_action, conversions) VALUES "
            "(101, 7, DATE '2026-07-20', 'customers/101/conversionActions/2', 1.0)"
        )
    if case == "converting_in_window":
        # Only the conversions qualify it: the early snapshot lists it HIDDEN.
        connection.execute(
            "UPDATE entities_conversion_action SET status = 'HIDDEN' "
            "WHERE snapshot_date = DATE '2026-08-01'"
        )
    return run(connection, sql, {"as_of": params["as_of"]})


@pytest.mark.parametrize(
    ("case", "expected_days"),
    [
        ("hidden_only", 38),
        ("enabled_in_window", 98),
        ("converting_in_window", 98),
        # Retiring the action from the latest snapshot keeps the depth.
        ("enabled_earlier_row_removed", 98),
        ("enabled_earlier_window_shortened", 98),
        ("converting_row_removed", 98),
        # ENABLED evidence on a snapshot without its customer row still keeps
        # an action of the latest snapshot, with its latest window ...
        ("enabled_in_incomplete_snapshot", 98),
        # ... but its window there is not trusted for an action the latest
        # snapshot no longer lists.
        ("incomplete_evidence_row_removed", 38),
    ],
)
def test_observation_depth_counts_only_live_or_recent_actions(
    monkeypatch, case, expected_days,
):
    """An action hidden today still sizes the depth when it was ENABLED or
    converting inside the reporting window, with the window it had then; one
    that was neither does not."""
    monkeypatch.setattr(
        cli, "_query_rows",
        lambda _client, sql, params, **kwargs: _retired_action_rows(sql, params, case),
    )
    config = _config()
    config.reporting_window_days = 120
    contract = cli._window_contract(
        object(), config=config, project="fixture-project", raw_dataset="pmax_raw",
        ops_dataset="pmax_ops", accounts=["101"], as_of=date(2026, 8, 25),
        cohort_days=[1, 7, 30], restatement_margin_days=7, run_id="fixture-run",
    )
    assert contract.observation_days == expected_days



# Action 2 on two complete snapshots of account 101 (2026-08-01 and
# 2026-08-25): (window, status) on each, None where the snapshot does not
# list it, and the grain whose rows hold its one conversion of 2026-07-20.
_DEPTH_RULE_CASES = {
    # The latest snapshot lists no action at all.
    "latest_snapshot_lists_no_action": ((90, "ENABLED"), None, None),
    "latest_snapshot_lists_no_action_nothing_qualifies": ((90, "HIDDEN"), None, None),
    # The conversion reached only the asset-group table.
    "converting_at_asset_group_grain_only": ((90, "HIDDEN"), (90, "HIDDEN"), "asset_group"),
    "converting_at_campaign_grain": ((90, "HIDDEN"), (90, "HIDDEN"), "campaign"),
    "asset_group_row_without_a_conversion": ((90, "HIDDEN"), (90, "HIDDEN"), "asset_group_zero"),
    # The only evidence is a lag row, at one grain or the other.
    "converting_in_campaign_lag_rows_only": ((90, "HIDDEN"), (90, "HIDDEN"), "lag_campaign"),
    "converting_in_asset_group_lag_rows_only":
        ((90, "HIDDEN"), (90, "HIDDEN"), "lag_asset_group"),
    "lag_row_without_a_conversion": ((90, "HIDDEN"), (90, "HIDDEN"), "lag_campaign_zero"),
    # ENABLED now with 30 days, HIDDEN with 90 days earlier.
    "enabled_now_longer_window_while_hidden": ((90, "HIDDEN"), (30, "ENABLED"), None),
    "hidden_on_both_snapshots": ((90, "HIDDEN"), (30, "HIDDEN"), None),
}


def _depth_rule_rows(
    sql: str, params: dict[str, object], case: str,
) -> list[dict[str, object]]:
    early, latest, conversion = _DEPTH_RULE_CASES[case]
    connection = duckdb.connect(":memory:")
    for table in _DEPTH_TABLES:
        create_table_from_fields(connection, table, RAW_TABLES[table].fields)
    connection.execute(
        """
        CREATE TABLE stages (run_id VARCHAR, status VARCHAR, stage VARCHAR,
          account_id BIGINT, event_ts TIMESTAMP);
        INSERT INTO stages VALUES
          ('load-early', 'SUCCESS', 'load', NULL, TIMESTAMP '2026-08-01 10:00:00'),
          ('load-latest', 'SUCCESS', 'load', NULL, TIMESTAMP '2026-08-25 10:00:00');
        INSERT INTO entities_customer (account_id, snapshot_date, run_id) VALUES
          (101, DATE '2026-08-01', 'load-early'),
          (101, DATE '2026-08-25', 'load-latest');
        """
    )
    for day, run_id, listed in (
        ("2026-08-01", "load-early", early), ("2026-08-25", "load-latest", latest),
    ):
        if listed is None:
            continue
        connection.execute(
            "INSERT INTO entities_conversion_action (account_id, snapshot_date, run_id, "
            "conversion_action_id, click_through_lookback_window_days, status) "
            f"VALUES (101, DATE '{day}', '{run_id}', 2, {listed[0]}, '{listed[1]}')"
        )
    action = "'customers/101/conversionActions/2'"
    if conversion == "campaign":
        connection.execute(
            "INSERT INTO conv_campaign (account_id, campaign_id, date, conversion_action, "
            f"conversions) VALUES (101, 7, DATE '2026-07-20', {action}, 1.0)"
        )
    if conversion in {"asset_group", "asset_group_zero"}:
        amount = "1.0" if conversion == "asset_group" else "0.0"
        connection.execute(
            "INSERT INTO conv_asset_group (account_id, campaign_id, asset_group_id, date, "
            "conversion_action, conversions, conversions_value, all_conversions, "
            f"all_conversions_value) VALUES (101, 7, 70, DATE '2026-07-20', {action}, "
            f"{amount}, {amount}, {amount}, {amount})"
        )
    if conversion in {"lag_campaign", "lag_campaign_zero"}:
        amount = "1.0" if conversion == "lag_campaign" else "0.0"
        connection.execute(
            "INSERT INTO lag_campaign (account_id, campaign_id, date, conversion_action, "
            "conversion_lag_bucket, conversions, conversions_value, all_conversions, "
            f"all_conversions_value) VALUES (101, 7, DATE '2026-07-20', {action}, "
            f"'TWO_TO_THREE_DAYS', {amount}, {amount}, {amount}, {amount})"
        )
    if conversion == "lag_asset_group":
        # All conversions only: a conversion of any kind is evidence.
        connection.execute(
            "INSERT INTO lag_asset_group (account_id, campaign_id, asset_group_id, date, "
            "conversion_action, conversion_lag_bucket, conversions, conversions_value, "
            "all_conversions, all_conversions_value) VALUES (101, 7, 70, "
            f"DATE '2026-07-20', {action}, 'TWO_TO_THREE_DAYS', 0.0, 0.0, 1.0, 10.0)"
        )
    return run(connection, sql, {"as_of": params["as_of"]})


@pytest.mark.parametrize(
    ("case", "expected_days", "expected_source"),
    [
        ("latest_snapshot_lists_no_action", 98, "family_d"),
        ("latest_snapshot_lists_no_action_nothing_qualifies", 38, "config_fallback"),
        ("converting_at_asset_group_grain_only", 98, "family_d"),
        ("converting_at_campaign_grain", 98, "family_d"),
        ("asset_group_row_without_a_conversion", 38, "config_fallback"),
        ("converting_in_campaign_lag_rows_only", 98, "family_d"),
        ("converting_in_asset_group_lag_rows_only", 98, "family_d"),
        ("lag_row_without_a_conversion", 38, "config_fallback"),
        ("enabled_now_longer_window_while_hidden", 98, "family_d"),
        ("hidden_on_both_snapshots", 38, "config_fallback"),
    ],
)
def test_observation_depth_counts_complete_accounts_both_grains_and_the_longest_window(
    monkeypatch, case, expected_days, expected_source,
):
    """The account is complete from its customer snapshot even when that
    snapshot lists no action; a conversion at asset-group grain qualifies an
    action as one at campaign grain does, and a conversion in the lag rows of
    either grain as one in the conversion rows; and a qualifying action counts
    with the longest window it had on a complete snapshot inside the
    reporting window, whatever its status there."""
    executed: list[dict[str, object]] = []

    def query(_client, sql, params, **kwargs):
        rows = _depth_rule_rows(sql, params, case)
        executed.extend(rows)
        return rows

    monkeypatch.setattr(cli, "_query_rows", query)
    config = _config()
    config.reporting_window_days = 120
    contract = cli._window_contract(
        object(), config=config, project="fixture-project", raw_dataset="pmax_raw",
        ops_dataset="pmax_ops", accounts=["101"], as_of=date(2026, 8, 25),
        cohort_days=[1, 7, 30], restatement_margin_days=7, run_id="fixture-run",
    )
    assert executed[0]["account_count"] == 1
    assert (contract.observation_days, contract.observation_source) == (
        expected_days, expected_source,
    )

# Action 2 of account 101 on the snapshots of each case: (day, complete,
# window, status). The run day is 2026-08-25 and the reporting window is 120
# days, so the window opens on 2026-04-27 and 37 months back is 2023-07-25.
# The action converts on 2026-06-01 unless the case says it does not.
_PRE_WINDOW_CASES = {
    # 90 days in force when the window opens, 30 days from a snapshot inside it.
    "shortened_inside_the_window": (
        [("2026-04-01", True, 90, "ENABLED"), ("2026-07-01", True, 30, "ENABLED")], True),
    # The snapshot dated on the first day of the window is the one in force.
    "snapshot_on_the_first_day": (
        [("2026-04-01", True, 90, "ENABLED"), ("2026-04-27", True, 30, "ENABLED"),
         ("2026-07-01", True, 30, "ENABLED")], True),
    # Only the action's latest row before the window counts, not an older one.
    "older_pre_window_snapshot": (
        [("2026-03-01", True, 90, "ENABLED"), ("2026-04-10", True, 30, "ENABLED"),
         ("2026-07-01", True, 30, "ENABLED")], True),
    # An incomplete snapshot is passed over for the complete one before it.
    "incomplete_pre_window_snapshot": (
        [("2026-04-01", True, 90, "ENABLED"), ("2026-04-10", False, 30, "ENABLED"),
         ("2026-07-01", True, 30, "ENABLED")], True),
    # ENABLED only on the snapshot in force when the window opens, without a
    # conversion: it qualifies the action.
    "enabled_only_when_the_window_opens": (
        [("2026-04-01", True, 90, "ENABLED"), ("2026-07-01", True, 90, "HIDDEN")], False),
    # A snapshot older than 37 months is not read.
    "pre_window_snapshot_beyond_37_months": (
        [("2023-07-01", True, 90, "ENABLED"), ("2026-07-01", True, 30, "ENABLED")], True),
    # The account's latest complete snapshot before the window does not list
    # the action (status None: no row); the action's own latest row before
    # the window, with 90 days, still sizes the depth of an action that
    # converts inside the window.
    "missing_from_the_snapshot_in_force": (
        [("2026-04-01", True, 90, "ENABLED"), ("2026-04-10", True, None, None),
         ("2026-07-01", True, 30, "ENABLED")], True),
    # The action's own latest row is the one read, not an older, longer one.
    "missing_from_the_snapshot_in_force_after_a_shorter_row": (
        [("2026-03-01", True, 90, "ENABLED"), ("2026-04-01", True, 30, "ENABLED"),
         ("2026-04-10", True, None, None), ("2026-07-01", True, 30, "ENABLED")], True),
    # A row without a window is passed over unless it is ENABLED, as in the
    # cohort tables: a HIDDEN one leaves the 90-day row as the latest ...
    "hidden_row_without_a_window_before_the_window": (
        [("2026-04-01", True, 90, "ENABLED"), ("2026-04-05", True, None, "HIDDEN"),
         ("2026-04-10", True, None, None), ("2026-07-01", True, 30, "ENABLED")], True),
    # ... and an ENABLED one is the latest row and adds no window.
    "enabled_row_without_a_window_before_the_window": (
        [("2026-04-01", True, 90, "ENABLED"), ("2026-04-05", True, None, "ENABLED"),
         ("2026-04-10", True, None, None), ("2026-07-01", True, 30, "ENABLED")], True),
    # An old ENABLED row is the action's only row and it does not convert:
    # the old row never makes an action qualify.
    "only_an_old_enabled_row_without_a_conversion": (
        [("2026-04-01", True, 90, "ENABLED"), ("2026-04-10", True, None, None)], False),
    # The old row sits on a snapshot without its customer row: not read.
    "old_row_on_an_incomplete_snapshot": (
        [("2026-04-01", False, 90, "ENABLED"), ("2026-04-10", True, None, None),
         ("2026-07-01", True, 30, "ENABLED")], True),
    # The action's own latest row is older than 37 months: not read.
    "old_row_beyond_37_months": (
        [("2023-07-01", True, 90, "ENABLED"), ("2026-04-10", True, None, None),
         ("2026-07-01", True, 30, "ENABLED")], True),
    # ENABLED without a window on a complete snapshot inside the window, and
    # no conversion: the ENABLED row qualifies the action, and its own latest
    # row before the window gives it 90 days.
    "enabled_without_a_window_inside_the_window": (
        [("2026-04-01", True, 90, "ENABLED"), ("2026-04-10", True, None, None),
         ("2026-07-01", True, None, "ENABLED")], False),
    # ENABLED without a window on one complete snapshot of the window and
    # HIDDEN with 90 days on another, in either order: the action qualifies
    # and counts with the longest window of the window's snapshots. The
    # latest snapshot does not list the action in the first case.
    "enabled_without_a_window_then_hidden_with_a_longer_one": (
        [("2026-05-01", True, None, "ENABLED"), ("2026-06-01", True, 90, "HIDDEN"),
         ("2026-07-01", True, None, None)], False),
    "hidden_with_a_longer_window_then_enabled_without_one": (
        [("2026-05-01", True, 90, "HIDDEN"), ("2026-07-01", True, None, "ENABLED")], False),
    # ENABLED without a window on the snapshot in force when the window
    # opens, which is a complete snapshot of the window: it qualifies too.
    "enabled_without_a_window_when_the_window_opens": (
        [("2026-04-10", True, None, "ENABLED"), ("2026-07-01", True, 90, "HIDDEN"),
         ("2026-08-01", True, None, None)], False),
    # ENABLED without a window on a snapshot inside the window that lacks its
    # customer row: an ENABLED row dated inside the window qualifies the
    # action on a complete snapshot or not, and its 90 days come from the
    # complete snapshot in force when the window opens.
    "enabled_without_a_window_on_an_incomplete_snapshot": (
        [("2026-04-01", True, 90, "HIDDEN"), ("2026-06-01", False, None, "ENABLED"),
         ("2026-07-01", True, None, None)], False),
    # Never ENABLED on a snapshot of the window and no conversion: nothing
    # qualifies the action, so its 90 days add nothing. Here the row inside
    # the window is HIDDEN without a window ...
    "hidden_without_a_window_inside_the_window": (
        [("2026-04-01", True, 90, "ENABLED"), ("2026-04-10", True, None, None),
         ("2026-07-01", True, None, "HIDDEN")], False),
    # ... and here the ENABLED row is dated before the snapshot in force.
    "enabled_without_a_window_only_before_the_window": (
        [("2026-04-01", True, 90, "HIDDEN"), ("2026-04-05", True, None, "ENABLED"),
         ("2026-04-10", True, None, None), ("2026-07-01", True, None, None)], False),
}


def _pre_window_rows(
    sql: str, params: dict[str, object], case: str,
) -> list[dict[str, object]]:
    snapshots, converts = _PRE_WINDOW_CASES[case]
    connection = duckdb.connect(":memory:")
    for table in _DEPTH_TABLES:
        create_table_from_fields(connection, table, RAW_TABLES[table].fields)
    connection.execute(
        "CREATE TABLE stages (run_id VARCHAR, status VARCHAR, stage VARCHAR, "
        "account_id BIGINT, event_ts TIMESTAMP)"
    )
    for day, complete, window, status in snapshots:
        run_id = f"load-{day}"
        # Every load succeeded inside the 37-month bound of the stage events,
        # so only the snapshot day decides which snapshot is read.
        connection.execute(
            "INSERT INTO stages VALUES "
            f"('{run_id}', 'SUCCESS', 'load', NULL, TIMESTAMP '2026-08-20 10:00:00')"
        )
        if complete:
            connection.execute(
                "INSERT INTO entities_customer (account_id, snapshot_date, run_id) "
                f"VALUES (101, DATE '{day}', '{run_id}')"
            )
        if status is None:
            # The snapshot does not list the action.
            continue
        window_sql = "NULL" if window is None else window
        connection.execute(
            "INSERT INTO entities_conversion_action (account_id, snapshot_date, run_id, "
            "conversion_action_id, click_through_lookback_window_days, status) "
            f"VALUES (101, DATE '{day}', '{run_id}', 2, {window_sql}, '{status}')"
        )
    if converts:
        connection.execute(
            "INSERT INTO conv_campaign (account_id, campaign_id, date, conversion_action, "
            "conversions) VALUES (101, 7, DATE '2026-06-01', "
            "'customers/101/conversionActions/2', 1.0)"
        )
    return run(connection, sql, {"as_of": params["as_of"]})


@pytest.mark.parametrize(
    ("case", "expected_days", "expected_source"),
    [
        ("shortened_inside_the_window", 98, "family_d"),
        ("snapshot_on_the_first_day", 38, "family_d"),
        ("older_pre_window_snapshot", 38, "family_d"),
        ("incomplete_pre_window_snapshot", 98, "family_d"),
        ("enabled_only_when_the_window_opens", 98, "family_d"),
        ("pre_window_snapshot_beyond_37_months", 38, "family_d"),
        ("missing_from_the_snapshot_in_force", 98, "family_d"),
        ("missing_from_the_snapshot_in_force_after_a_shorter_row", 38, "family_d"),
        ("hidden_row_without_a_window_before_the_window", 98, "family_d"),
        ("enabled_row_without_a_window_before_the_window", 38, "family_d"),
        ("only_an_old_enabled_row_without_a_conversion", 38, "config_fallback"),
        ("old_row_on_an_incomplete_snapshot", 38, "family_d"),
        ("old_row_beyond_37_months", 38, "family_d"),
        ("enabled_without_a_window_inside_the_window", 98, "family_d"),
        ("enabled_without_a_window_then_hidden_with_a_longer_one", 98, "family_d"),
        ("hidden_with_a_longer_window_then_enabled_without_one", 98, "family_d"),
        ("enabled_without_a_window_when_the_window_opens", 98, "family_d"),
        ("hidden_without_a_window_inside_the_window", 38, "config_fallback"),
        ("enabled_without_a_window_on_an_incomplete_snapshot", 98, "family_d"),
        ("enabled_without_a_window_only_before_the_window", 38, "config_fallback"),
    ],
)
def test_observation_depth_reads_the_complete_snapshot_in_force_when_the_window_opens(
    monkeypatch, case, expected_days, expected_source,
):
    """For each account the latest complete snapshot on or before the first
    day of the reporting window counts as a snapshot of the window, for the
    ENABLED test and for the longest window, within the 37-month bound; an
    ENABLED row on a complete snapshot of the window, or on any snapshot dated
    inside it, qualifies an action with or without a window on that row; and an
    action that qualifies also counts with the window of its own latest row on
    a complete snapshot on or before that day, which never qualifies it."""
    monkeypatch.setattr(
        cli, "_query_rows",
        lambda _client, sql, params, **kwargs: _pre_window_rows(sql, params, case),
    )
    config = _config()
    config.reporting_window_days = 120
    contract = cli._window_contract(
        object(), config=config, project="fixture-project", raw_dataset="pmax_raw",
        ops_dataset="pmax_ops", accounts=["101"], as_of=date(2026, 8, 25),
        cohort_days=[1, 7, 30], restatement_margin_days=7, run_id="fixture-run",
    )
    assert (contract.observation_days, contract.observation_source) == (
        expected_days, expected_source,
    )


def test_forfeited_warnings_name_enabled_actions_and_count_the_rest(monkeypatch):
    """Hidden and removed actions are one INFO summary line, not warnings."""
    config = _config()
    config.buckets = SimpleNamespace(report_bucket="fixture-bucket")
    monkeypatch.setattr(cli, "_query_rows", lambda *a, **k: [{
        "account_count": 1, "max_window_days": 90,
        "actions": [
            {"account_id": 101, "conversion_action_id": 5, "name": "Live",
             "window_days": 90, "status": "ENABLED"},
            {"account_id": 101, "conversion_action_id": 6, "name": "Hidden",
             "window_days": 90, "status": "HIDDEN"},
            {"account_id": 101, "conversion_action_id": 7, "name": "Gone",
             "window_days": 90, "status": "REMOVED"},
        ],
    }])
    contract = cli._window_contract(
        object(), config=config, project="fixture-project", raw_dataset="pmax_raw",
        ops_dataset="pmax_ops", accounts=["101"], as_of=date(2026, 8, 25),
        cohort_days=[0, 7, 30], restatement_margin_days=7, run_id="fixture-run",
    )
    captured = {}
    monkeypatch.setattr(cli, "_report_source", lambda **kwargs: captured.update(kwargs))
    monkeypatch.setattr("pmax_pack.report.build_report", lambda source: object())
    monkeypatch.setattr("pmax_pack.report.write_report", lambda *a, **k: "gs://fixture/report")
    cli._write_runtime_report(
        state=cli._ExecutionState(window=contract), ctx=SimpleNamespace(dry_run=True),
        config=config, bq_client=object(), storage_client=object(), ledger=object(),
        lease=SimpleNamespace(crashed_run=None),
    )
    warnings = [c for c in captured["checks"] if c.name == "forfeited_action"]
    assert len(warnings) == 1
    assert "Live" in warnings[0].detail
    assert "Hidden" not in warnings[0].detail and "Gone" not in warnings[0].detail
    (summary,) = [c for c in captured["checks"] if c.name == "forfeited_action_inactive"]
    assert summary.passed and summary.severity == "INFO" and summary.observed == 2
