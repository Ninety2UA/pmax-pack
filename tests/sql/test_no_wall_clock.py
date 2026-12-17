"""All rendered SQL is deterministic from @as_of and @run_id."""
from __future__ import annotations

import re
from datetime import date
from pathlib import Path

import pytest
import duckdb
from sqlglot import exp
from sqlglot import parse

from pmax_pack.runner import load_manifest, render
from python_sql_strings import python_strings
from harness import duckdb_sql, render_inputs

PRODUCT_ROOT = Path(__file__).parents[2]
MANIFEST = PRODUCT_ROOT / "src" / "pmax_pack" / "manifest.yaml"
FORBIDDEN_NAMES = (
    "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "CURRENT_DATETIME",
    "GENERATE_UUID", "RAND", "RANDOM", "SESSION_USER",
)
FORBIDDEN = re.compile(
    r"\b(?:" + "|".join(FORBIDDEN_NAMES) + r")\s*\(", re.IGNORECASE,
)
# BigQuery accepts CURRENT_DATE and its siblings without parentheses, so
# the rendered check walks the parsed tree instead of matching text.
VOLATILE_NODES = (
    exp.CurrentDate, exp.CurrentTime, exp.CurrentTimestamp, exp.CurrentDatetime,
    exp.Rand, exp.Uuid, exp.SessionUser,
)
# A word match over the Python modules' SQL strings, parentheses optional.
PYTHON_FORBIDDEN = re.compile(r"\b(?:" + "|".join(FORBIDDEN_NAMES) + r")\b")
# Each wall-clock call the Python lane writes on purpose, with its reason.
PYTHON_WALL_CLOCK_ALLOWED = {
    ("loader.py", "CURRENT_DATE"): (
        "The window swap asserts the real UTC date has not passed as_of; "
        "reading the clock is the point of that guard."
    ),
}


def _inputs():
    return render_inputs(accounts=["1234567890"], restatement_margin_days=7)


def _parsed_statements() -> list[tuple[str, exp.Expression]]:
    config, ctx = _inputs()
    manifest = load_manifest(MANIFEST)
    out = []
    for step in manifest.steps:
        for statement in parse(render(step, config, ctx), read="bigquery"):
            if statement is not None:
                out.append((step.name, statement))
    return out


def _rendered_statements() -> list[tuple[str, str]]:
    return [
        (name, statement.sql(dialect="bigquery"))
        for name, statement in _parsed_statements()
    ]


def _volatile_calls(statement: exp.Expression) -> list[str]:
    """Wall-clock, random and session functions anywhere in one statement."""
    found = [type(node).__name__ for node in statement.find_all(*VOLATILE_NODES)]
    found += [
        node.name for node in statement.find_all(exp.Anonymous)
        if node.name.upper() in FORBIDDEN_NAMES
    ]
    return found


def test_no_rendered_statement_has_wall_clock_or_random_function() -> None:
    # A wall-clock read returns the run day's answer on the day a test runs,
    # so no executed run can show that a statement holds none; the parsed
    # tree and the text of every statement are read instead.
    for name, statement in _parsed_statements():
        assert not _volatile_calls(statement), name
    for name, sql in _rendered_statements():
        assert not FORBIDDEN.search(sql), name


@pytest.mark.parametrize(
    "planted",
    [
        "SELECT CURRENT_DATE AS planted",
        "SELECT CURRENT_TIMESTAMP AS planted",
        "SELECT 1 FROM t WHERE d = CURRENT_DATE",
        "SELECT CURRENT_DATE('UTC') AS planted",
        "SELECT GENERATE_UUID() AS planted",
        "SELECT SESSION_USER() AS planted",
        "SELECT RAND() AS planted",
    ],
)
def test_ast_check_sees_calls_the_text_pattern_missed(planted: str) -> None:
    """A bare CURRENT_DATE is a call in BigQuery; the tree check finds it."""
    (statement,) = parse(planted, read="bigquery")
    assert _volatile_calls(statement), planted


def _python_wall_clock(strings) -> set[tuple[str, str]]:
    return {
        (string.module, match.group(0))
        for string in strings
        for match in PYTHON_FORBIDDEN.finditer(string.text)
    }


def test_python_built_sql_has_only_the_documented_wall_clock_calls() -> None:
    """SQL written in the package's Python modules gets the same check."""
    assert _python_wall_clock(python_strings()) == set(PYTHON_WALL_CLOCK_ALLOWED)
    for reason in PYTHON_WALL_CLOCK_ALLOWED.values():
        assert reason.strip()


def test_python_pass_sees_a_planted_call_and_skips_docstrings(tmp_path: Path) -> None:
    (tmp_path / "planted.py").write_text(
        '"""Never CURRENT_DATE() in module prose."""\n'
        "def build(table):\n"
        '    """Nor CURRENT_TIMESTAMP in a docstring."""\n'
        '    return f"SELECT * FROM `{table}` WHERE d = CURRENT_DATE"\n',
        encoding="utf-8",
    )
    assert _python_wall_clock(python_strings(tmp_path)) == {
        ("planted.py", "CURRENT_DATE"),
    }


def test_no_rendered_statement_has_where_without_from() -> None:
    # A rule over the text of every rendered statement, most of which read
    # BigQuery tables the DuckDB harness does not hold.
    for name, sql in _rendered_statements():
        upper = sql.upper()
        if " WHERE " in f" {upper} ":
            assert " FROM " in f" {upper} ", name


def test_volatility_self_mutation_is_detected() -> None:
    for planted in (
        "SELECT CURRENT_DATE() AS planted",
        "SELECT CURRENT_TIME() AS planted",
    ):
        with pytest.raises(AssertionError):
            assert not FORBIDDEN.search(planted)


def _assertion_sql(
    name: str, *, restatement_margin_days: int = 7,
    cohort_days: list[int] | None = None,
) -> str:
    config, ctx = _inputs()
    config.restatement_margin_days = restatement_margin_days
    if cohort_days is not None:
        config.cohort_days = cohort_days
    manifest = load_manifest(MANIFEST)
    step = next(step for step in manifest.steps if step.name == name)
    return duckdb_sql(render(step, config, ctx), {"as_of": ctx.as_of})


def _result(connection: duckdb.DuckDBPyConnection, name: str) -> bool:
    row = _assertion_row(connection, name)
    return bool(row[0])


def _assertion_row(
    connection: duckdb.DuckDBPyConnection,
    name: str,
) -> tuple[object, ...]:
    row = connection.execute(_assertion_sql(name)).fetchone()
    assert row is not None
    return row


def test_r18_reconciliation_assertions_are_manifested_with_soft_severity() -> None:
    manifest = load_manifest(MANIFEST)
    by_name = {step.name: step for step in manifest.steps}
    for name in (
        "assert_asset_not_over_campaign",
        "assert_campaign_reconciliation",
        "assert_cross_grain_identity",
        "assert_cohort_reconciliation",
        "assert_serving_budget_has_cost",
    ):
        assert by_name[name].severity == "SOFT"
    assert by_name["assert_required_tables_nonempty"].severity == "HARD"


_PERFORMANCE_TABLES = """
CREATE TABLE mart_performance_campaign (
  date DATE, account_id BIGINT, campaign_id BIGINT, ad_network_type VARCHAR,
  metric_basis VARCHAR, network_impressions BIGINT, network_clicks BIGINT,
  network_cost DECIMAL(20, 6), network_conversions DOUBLE,
  network_conversions_value DOUBLE, network_all_conversions DOUBLE,
  network_all_conversions_value DOUBLE, action_conversions DOUBLE,
  action_conversions_value DOUBLE, action_all_conversions DOUBLE,
  action_all_conversions_value DOUBLE
);
CREATE TABLE mart_performance_asset (
  date DATE, account_id BIGINT, campaign_id BIGINT, asset_id BIGINT,
  ad_network_type VARCHAR, metric_basis VARCHAR,
  network_conversions DOUBLE, network_conversions_value DOUBLE,
  network_all_conversions DOUBLE, network_all_conversions_value DOUBLE
);
CREATE TABLE volume_campaign (
  run_id VARCHAR, loaded_at TIMESTAMP, date DATE, account_id BIGINT,
  campaign_id BIGINT, ad_network_type VARCHAR, impressions BIGINT,
  clicks BIGINT, cost_micros BIGINT, conversions DOUBLE,
  conversions_value DOUBLE, all_conversions DOUBLE, all_conversions_value DOUBLE
);
"""
# Published window for as_of 2026-08-25: 2026-05-27 through 2026-08-24. The
# rebuild window starts 2026-08-01, so 2026-06-15 is published but older.
_LAST_PUBLISHED = date(2026, 8, 24)
_OLDER_PUBLISHED = date(2026, 6, 15)
_RUN_DAY = date(2026, 8, 25)
# Two accounts and two campaigns with distinct values per key.
_KEYS = ((1, 7, 100, 10, 5_000_000, 10.0), (2, 8, 300, 40, 12_345_678, 25.5))


def _seed_performance(con: duckdb.DuckDBPyConnection) -> None:
    """Marts equal to the latest raw load; an older raw load disagrees."""
    con.execute(_PERFORMANCE_TABLES)
    for day in (_OLDER_PUBLISHED, _LAST_PUBLISHED, _RUN_DAY):
        for account, campaign, impressions, clicks, micros, conversions in _KEYS:
            values = (impressions, clicks, conversions, conversions * 2,
                      conversions + 1, conversions * 3)
            con.execute(
                "INSERT INTO volume_campaign VALUES "
                "('run-a', TIMESTAMP '2026-08-25 01:00:00', ?, ?, ?, 'SEARCH', "
                "?, ?, ?, ?, ?, ?, ?)",
                [day, account, campaign, impressions + 1, clicks + 1, micros + 5_000,
                 conversions + 4, conversions, conversions, conversions],
            )
            con.execute(
                "INSERT INTO volume_campaign VALUES "
                "('run-b', TIMESTAMP '2026-08-25 02:00:00', ?, ?, ?, 'SEARCH', "
                "?, ?, ?, ?, ?, ?, ?)",
                [day, account, campaign, values[0], values[1], micros, *values[2:]],
            )
            con.execute(
                "INSERT INTO mart_performance_campaign VALUES "
                "(?, ?, ?, 'SEARCH', 'NETWORK', ?, ?, ?, ?, ?, ?, ?, "
                "NULL, NULL, NULL, NULL)",
                [day, account, campaign, values[0], values[1], micros / 1_000_000,
                 *values[2:]],
            )
            # Per-action rows carry the same totals on the action family.
            con.execute(
                "INSERT INTO mart_performance_campaign VALUES "
                "(?, ?, ?, 'SEARCH', 'CONVERSION_ACTION', NULL, NULL, NULL, "
                "NULL, NULL, NULL, NULL, ?, ?, ?, ?)",
                [day, account, campaign, *values[2:]],
            )
            con.execute(
                "INSERT INTO mart_performance_asset VALUES "
                "(?, ?, ?, 41, 'SEARCH', 'NETWORK', ?, ?, ?, ?), "
                "(?, ?, ?, 42, 'SEARCH', 'NETWORK', ?, ?, ?, ?)",
                [day, account, campaign, *values[2:],
                 day, account, campaign, *(value / 2 for value in values[2:])],
            )


def test_campaign_reconciliation_reads_raw_over_the_published_window() -> None:
    """The mart is checked against the latest raw load on every published day."""
    con = duckdb.connect()
    _seed_performance(con)
    assert _result(con, "assert_campaign_reconciliation") is True

    # A restated raw load the mart never saw fails the check: comparing the
    # campaign mart with a copy of itself could not see this.
    con.execute(
        "INSERT INTO volume_campaign SELECT 'run-c', TIMESTAMP '2026-08-25 03:00:00', "
        "* EXCLUDE (run_id, loaded_at) REPLACE (clicks + 1 AS clicks) "
        "FROM volume_campaign WHERE run_id = 'run-b' AND date = ? AND account_id = 2",
        [_LAST_PUBLISHED],
    )
    assert _result(con, "assert_campaign_reconciliation") is False
    con.execute("DELETE FROM volume_campaign WHERE run_id = 'run-c'")

    # A published day older than the rebuild window is still checked.
    con.execute(
        "UPDATE mart_performance_campaign SET network_impressions = 1 "
        "WHERE date = ? AND account_id = 1 AND metric_basis = 'NETWORK'",
        [_OLDER_PUBLISHED],
    )
    assert _result(con, "assert_campaign_reconciliation") is False
    con.execute(
        "UPDATE mart_performance_campaign SET network_impressions = 100 "
        "WHERE date = ? AND account_id = 1 AND metric_basis = 'NETWORK'",
        [_OLDER_PUBLISHED],
    )
    assert _result(con, "assert_campaign_reconciliation") is True

    # Cost holds to the micro: two micros fail. (DuckDB divides the NUMERIC
    # micros in floating point, so the exact one-micro edge is BigQuery's.)
    con.execute(
        "UPDATE mart_performance_campaign SET network_cost = 5.000002 "
        "WHERE date = ? AND account_id = 1 AND metric_basis = 'NETWORK'",
        [_LAST_PUBLISHED],
    )
    assert _result(con, "assert_campaign_reconciliation") is False
    con.execute(
        "UPDATE mart_performance_campaign SET network_cost = 5 "
        "WHERE date = ? AND account_id = 1 AND metric_basis = 'NETWORK'",
        [_LAST_PUBLISHED],
    )

    # The run day is partial and never published, so it is not judged.
    con.execute(
        "UPDATE mart_performance_campaign SET network_clicks = 0 WHERE date = ?",
        [_RUN_DAY],
    )
    assert _result(con, "assert_campaign_reconciliation") is True


def test_asset_not_over_campaign_checks_every_published_day() -> None:
    """One asset's credit above its campaign fails on any published day."""
    con = duckdb.connect()
    _seed_performance(con)
    assert _result(con, "assert_asset_not_over_campaign") is True

    rendered = _assertion_sql("assert_asset_not_over_campaign")
    mutant = rendered.replace("MAX(network_conversions)", "SUM(network_conversions)")
    assert mutant != rendered
    assert bool(con.execute(mutant).fetchone()[0]) is False

    con.execute(
        "UPDATE mart_performance_asset SET network_conversions = 26 "
        "WHERE date = ? AND account_id = 2 AND asset_id = 41",
        [_OLDER_PUBLISHED],
    )
    assert _result(con, "assert_asset_not_over_campaign") is False
    con.execute(
        "UPDATE mart_performance_asset SET network_conversions = 25.5 "
        "WHERE date = ? AND account_id = 2 AND asset_id = 41",
        [_OLDER_PUBLISHED],
    )
    con.execute(
        "UPDATE mart_performance_asset SET network_conversions = 99 WHERE date = ?",
        [_RUN_DAY],
    )
    assert _result(con, "assert_asset_not_over_campaign") is True


def _seed_entity_marts(con: duckdb.DuckDBPyConnection) -> None:
    for table, keys in (
        ("mart_entities_campaign", "campaign_id BIGINT"),
        ("mart_entities_asset_group", "campaign_id BIGINT, asset_group_id BIGINT"),
        ("mart_entities_asset", "campaign_id BIGINT, asset_group_id BIGINT, "
                                "asset_id BIGINT, field_type VARCHAR"),
        ("mart_entities_asset_group_signal", "campaign_id BIGINT, "
                                             "asset_group_id BIGINT, signal_resource_name VARCHAR"),
        ("mart_entities_campaign_asset", "campaign_id BIGINT, "
                                         "asset_resource_name VARCHAR, field_type VARCHAR"),
        ("mart_entities_conversion_action", "conversion_action_id BIGINT"),
        ("int_entities_listing_group_filter", "campaign_id BIGINT, asset_group_id BIGINT, "
                                              "listing_group_filter_id BIGINT"),
    ):
        con.execute(
            f"CREATE TABLE {table} (snapshot_date DATE, account_id BIGINT, "
            f"{keys}, inferred_removed BOOLEAN)"
        )


def test_family_coherence_uses_relative_tolerance_on_published_days() -> None:
    """The HARD coherence check, executed on published days."""
    con = duckdb.connect()
    _seed_performance(con)
    _seed_entity_marts(con)
    assert _result(con, "assert_family_coherence") is True

    def set_action(day: date, account: int, conversions: float) -> None:
        con.execute(
            "UPDATE mart_performance_campaign SET action_conversions = ? "
            "WHERE date = ? AND account_id = ? AND metric_basis = 'CONVERSION_ACTION'",
            [conversions, day, account],
        )

    # campaign_reconciliation is a 1 percent fraction: 25.5 against 25.7 is
    # within it (an absolute 0.01 would fail), 26.0 is not.
    set_action(_LAST_PUBLISHED, 2, 25.7)
    assert _result(con, "assert_family_coherence") is True
    set_action(_LAST_PUBLISHED, 2, 26.0)
    assert _result(con, "assert_family_coherence") is False
    set_action(_LAST_PUBLISHED, 2, 25.5)
    # An older published day is judged; the partial run day is not.
    set_action(_OLDER_PUBLISHED, 1, 12.0)
    assert _result(con, "assert_family_coherence") is False
    set_action(_OLDER_PUBLISHED, 1, 10.0)
    set_action(_RUN_DAY, 1, 12.0)
    assert _result(con, "assert_family_coherence") is True

    # The tombstone half still reads the run day's snapshot.
    con.execute(
        "INSERT INTO mart_entities_campaign VALUES "
        "(?, 1, 7, FALSE), (?, 1, 7, TRUE)", [_RUN_DAY, _RUN_DAY],
    )
    assert _result(con, "assert_family_coherence") is False


def test_family_coherence_refuses_a_listing_group_observed_and_removed_on_one_day() -> None:
    con = duckdb.connect()
    _seed_performance(con)
    _seed_entity_marts(con)
    con.execute("INSERT INTO int_entities_listing_group_filter VALUES "
                "(?, 1, 7, 20, 300, FALSE), (?, 1, 7, 20, 300, TRUE)",
                [_OLDER_PUBLISHED, _OLDER_PUBLISHED])
    assert _result(con, "assert_family_coherence") is True
    con.execute("INSERT INTO int_entities_listing_group_filter VALUES "
                "(?, 1, 7, 20, 300, FALSE), (?, 1, 7, 20, 300, TRUE)", [_RUN_DAY, _RUN_DAY])
    assert _result(con, "assert_family_coherence") is False


def test_cross_grain_and_cohort_reconciliation_value_proofs() -> None:
    """Both checks read the published day before as_of and compare with a tolerance."""
    con = duckdb.connect()
    con.execute(
        """
CREATE TABLE mart_cohort_campaign (
  click_date DATE, account_id BIGINT, campaign_id BIGINT,
  ad_network_type VARCHAR, metric_basis VARCHAR,
  conversion_action_resource_name VARCHAR, cohort_day BIGINT,
  is_window_rung BOOLEAN, window_days BIGINT, click_day_cost DECIMAL(38, 9),
  cohorted_conversions DOUBLE, cohorted_value DOUBLE,
  unknown_lag_conversions DOUBLE, unknown_lag_value DOUBLE
);
CREATE TABLE mart_cohort_asset_group (
  click_date DATE, account_id BIGINT, campaign_id BIGINT, asset_group_id BIGINT,
  ad_network_type VARCHAR, metric_basis VARCHAR,
  conversion_action_resource_name VARCHAR, cohort_day BIGINT,
  is_window_rung BOOLEAN, window_days BIGINT, click_day_cost DECIMAL(38, 9),
  cohorted_conversions DOUBLE, cohorted_value DOUBLE,
  unknown_lag_conversions DOUBLE, unknown_lag_value DOUBLE
);
CREATE TABLE mart_performance_campaign (
  date DATE, account_id BIGINT, campaign_id BIGINT, ad_network_type VARCHAR,
  metric_basis VARCHAR, conversion_action_resource_name VARCHAR,
  network_cost DECIMAL(38, 9),
  network_conversions DOUBLE, network_conversions_value DOUBLE,
  network_all_conversions DOUBLE, network_all_conversions_value DOUBLE,
  action_conversions DOUBLE, action_conversions_value DOUBLE
);
CREATE TABLE mart_performance_asset_group (
  date DATE, account_id BIGINT, campaign_id BIGINT, asset_group_id BIGINT,
  ad_network_type VARCHAR, metric_basis VARCHAR,
  conversion_action_resource_name VARCHAR, network_cost DECIMAL(38, 9),
  network_conversions DOUBLE, network_conversions_value DOUBLE,
  network_all_conversions DOUBLE, network_all_conversions_value DOUBLE,
  action_conversions DOUBLE, action_conversions_value DOUBLE
);
INSERT INTO mart_cohort_campaign VALUES
  (DATE '2026-08-24', 1, 7, 'SEARCH', 'PRIMARY', NULL, 7, TRUE, 7, 10, 9, 18, 1, 2),
  (DATE '2026-08-24', 1, 7, 'SEARCH', 'ALL_CONVERSIONS', NULL, 7, TRUE, 7, 10,
    9, 18, 1, 2);
INSERT INTO mart_cohort_asset_group VALUES
  (DATE '2026-08-24', 1, 7, 70, 'SEARCH', 'PRIMARY', NULL, 7, TRUE, 7, 4, 4, 8, 0.5, 1),
  (DATE '2026-08-24', 1, 7, 71, 'SEARCH', 'PRIMARY', NULL, 7, TRUE, 7, 6, 5, 10, 0.5, 1),
  (DATE '2026-08-24', 1, 7, 70, 'SEARCH', 'ALL_CONVERSIONS',
    NULL, 7, TRUE, 7, 4, 4, 8, 0.5, 1),
  (DATE '2026-08-24', 1, 7, 71, 'SEARCH', 'ALL_CONVERSIONS',
    NULL, 7, TRUE, 7, 6, 5, 10, 0.5, 1);
INSERT INTO mart_performance_campaign VALUES
  (DATE '2026-08-24', 1, 7, 'SEARCH', 'NETWORK', NULL, 10, 10, 20, 10, 20, 0, 0);
INSERT INTO mart_performance_asset_group VALUES
  (DATE '2026-08-24', 1, 7, 70, 'SEARCH', 'NETWORK', NULL, 4, 4.5, 9, 4.5, 9, 0, 0),
  (DATE '2026-08-24', 1, 7, 71, 'SEARCH', 'NETWORK', NULL, 6, 5.5, 11, 5.5, 11, 0, 0);
"""
    )
    con.execute(
        "ALTER TABLE mart_cohort_campaign ADD COLUMN provenance VARCHAR DEFAULT 'measured'"
    )
    con.execute(
        "ALTER TABLE mart_cohort_asset_group ADD COLUMN provenance VARCHAR DEFAULT 'measured'"
    )
    for table in ("mart_cohort_campaign", "mart_cohort_asset_group"):
        con.execute(f"ALTER TABLE {table} ADD COLUMN unavailable_reason VARCHAR")
    for grain in ("campaign", "asset_group"):
        con.execute(
            f"ALTER TABLE mart_cohort_{grain} ADD COLUMN "
            "window_provenance VARCHAR DEFAULT 'observed'"
        )
        group_column = "asset_group_id BIGINT, " if grain == "asset_group" else ""
        con.execute(
            f"CREATE TABLE lag_{grain} ("
            "run_id VARCHAR, loaded_at TIMESTAMP, "
            f"date DATE, account_id BIGINT, campaign_id BIGINT, {group_column}"
            "ad_network_type VARCHAR, conversion_action VARCHAR, "
            "conversion_lag_bucket VARCHAR, conversions DOUBLE, "
            "conversions_value DOUBLE, all_conversions DOUBLE, "
            "all_conversions_value DOUBLE)"
        )
    con.execute(
        "CREATE TABLE int_lookback_windows (click_date DATE, account_id BIGINT, "
        "metric_basis VARCHAR, conversion_action_resource_name VARCHAR, "
        "click_through_lookback_window_days BIGINT, "
        "include_in_conversions_metric BOOLEAN)"
    )
    assert _result(con, "assert_cross_grain_identity") is True
    assert _result(con, "assert_cohort_reconciliation") is True

    # Summing in another order moves the last bits; that is no difference.
    con.execute(
        "UPDATE mart_cohort_asset_group SET cohorted_value = 8 + 1e-13 "
        "WHERE asset_group_id = 70"
    )
    assert _result(con, "assert_cross_grain_identity") is True
    con.execute(
        "UPDATE mart_cohort_asset_group SET cohorted_conversions = 4.5 "
        "WHERE asset_group_id = 70"
    )
    assert _result(con, "assert_cross_grain_identity") is False
    con.execute(
        "UPDATE mart_cohort_asset_group SET cohorted_conversions = 4 "
        "WHERE asset_group_id = 70"
    )
    # A cell that is NULL on one grain only still fails, whatever reason it
    # carries, unless its reported conversions have no lag row.
    con.execute("BEGIN")
    con.execute(
        "UPDATE mart_cohort_campaign SET cohorted_conversions = NULL, "
        "cohorted_value = NULL, unavailable_reason = 'gap exceeded'"
    )
    assert _result(con, "assert_cross_grain_identity") is False
    con.execute(
        "UPDATE mart_cohort_campaign SET "
        "unavailable_reason = 'no lag row for reported conversions'"
    )
    assert _result(con, "assert_cross_grain_identity") is True
    con.execute("ROLLBACK")
    con.execute(
        "UPDATE mart_cohort_campaign SET unknown_lag_conversions = 0"
    )
    assert _result(con, "assert_cohort_reconciliation") is False


REQUIRED_FACT_TABLES = (
    ("mart_performance_campaign", "date"),
    ("mart_performance_asset_group", "date"),
    ("int_lag_prefix_campaign", "click_date"),
    ("int_lag_prefix_asset_group", "click_date"),
    ("mart_cohort_campaign", "click_date"),
    ("mart_cohort_asset_group", "click_date"),
)


def _required_tables_connection() -> duckdb.DuckDBPyConnection:
    """The tables the required-tables check reads, empty, for two accounts
    on their first run. The entity tables the check must not read are not
    created, so a read of one fails the query."""
    con = duckdb.connect()
    con.execute(
        """
CREATE TABLE mart_entities_customer (snapshot_date DATE, account_id BIGINT);
CREATE TABLE first_snapshot (account_id BIGINT, first_snapshot_date DATE);
CREATE TABLE mart_entities_campaign (
  snapshot_date DATE, account_id BIGINT, campaign_id BIGINT, status VARCHAR,
  start_date_time TIMESTAMP, first_seen_date DATE, inferred_removed BOOLEAN
);
CREATE TABLE mart_performance_campaign (date DATE);
CREATE TABLE mart_performance_asset_group (date DATE);
CREATE TABLE int_lag_prefix_campaign (click_date DATE);
CREATE TABLE int_lag_prefix_asset_group (click_date DATE);
CREATE TABLE mart_cohort_campaign (click_date DATE);
CREATE TABLE mart_cohort_asset_group (click_date DATE);
INSERT INTO mart_entities_customer VALUES
  (DATE '2026-08-25', 1), (DATE '2026-08-25', 2);
INSERT INTO first_snapshot VALUES (1, DATE '2026-08-25'), (2, DATE '2026-08-25');
"""
    )
    return con


def test_required_tables_real_lag_names_and_configured_first_run_bounds() -> None:
    """The first-run downgrade rests on Ads facts, and NULL is never exempt."""
    con = _required_tables_connection()

    # First run with no campaign row at all: the verdict is NULL, never exempt.
    assert _result(con, "assert_required_tables_nonempty") is False

    def campaigns(*rows: tuple[int, int, str, str]) -> None:
        con.execute("DELETE FROM mart_entities_campaign")
        for account, campaign, status, start in rows:
            # first_seen_date is the run day on any first run; it is no evidence.
            con.execute(
                "INSERT INTO mart_entities_campaign VALUES "
                "(DATE '2026-08-25', ?, ?, ?, CAST(? AS TIMESTAMP), DATE '2026-08-25', FALSE)",
                [account, campaign, status, start],
            )

    # Every enabled campaign starts on the run day: nothing could spend yet.
    campaigns((1, 7, "ENABLED", "2026-08-25 00:00:00"), (2, 8, "PAUSED", "2026-01-01 00:00:00"))
    assert _result(con, "assert_required_tables_nonempty") is True
    # An enabled campaign that started weeks ago should have data.
    campaigns((1, 7, "ENABLED", "2026-08-25 00:00:00"), (2, 8, "ENABLED", "2026-06-01 00:00:00"))
    assert _result(con, "assert_required_tables_nonempty") is False
    # No enabled campaign at all.
    campaigns((1, 7, "PAUSED", "2026-06-01 00:00:00"), (2, 8, "PAUSED", "2026-06-01 00:00:00"))
    assert _result(con, "assert_required_tables_nonempty") is True
    # One account is past its first run: no downgrade.
    con.execute("UPDATE first_snapshot SET first_snapshot_date = DATE '2026-07-01' WHERE account_id = 2")
    assert _result(con, "assert_required_tables_nonempty") is False

    for table, field in REQUIRED_FACT_TABLES:
        con.execute(f"INSERT INTO {table} ({field}) VALUES (DATE '2026-08-25')")
    assert _result(con, "assert_required_tables_nonempty") is True
    # Each of the six tables is required on its own, the two lag tables
    # under their real names included.
    for table, field in REQUIRED_FACT_TABLES:
        con.execute(f"DELETE FROM {table}")
        assert _result(con, "assert_required_tables_nonempty") is False, table
        con.execute(f"INSERT INTO {table} ({field}) VALUES (DATE '2026-08-25')")


def test_required_table_window_tracks_run_context_not_config_margin() -> None:
    """The run window starts 24 days before the run day. A margin of 13 days
    on a 30-day ladder would reach 43 days back; a row 30 days back does not
    count, and one 20 days back does."""
    con = _required_tables_connection()
    con.execute(
        "UPDATE first_snapshot SET first_snapshot_date = DATE '2026-07-01' "
        "WHERE account_id = 2"
    )
    sql = _assertion_sql("assert_required_tables_nonempty", restatement_margin_days=13)

    def fact_rows_on(day: str) -> bool:
        for table, field in REQUIRED_FACT_TABLES:
            con.execute(f"DELETE FROM {table}")
            con.execute(f"INSERT INTO {table} ({field}) VALUES (DATE '{day}')")
        return bool(con.execute(sql).fetchone()[0])

    assert fact_rows_on("2026-07-26") is False
    assert fact_rows_on("2026-08-05") is True


def test_serving_budget_has_cost_judges_the_last_complete_day() -> None:
    """Status and cost of the day before as_of; the partial run day is not judged."""
    con = duckdb.connect()
    con.execute(
        """
CREATE TABLE mart_entities_campaign (
  snapshot_date DATE, account_id BIGINT, campaign_id BIGINT,
  status VARCHAR, budget_amount DOUBLE, inferred_removed BOOLEAN
);
CREATE TABLE mart_performance_campaign (
  date DATE, account_id BIGINT, campaign_id BIGINT, metric_basis VARCHAR,
  network_cost DOUBLE
);
INSERT INTO mart_entities_campaign VALUES
  (DATE '2026-08-24', 1, 7, 'ENABLED', 100, FALSE),
  (DATE '2026-08-25', 1, 7, 'ENABLED', 100, FALSE),
  (DATE '2026-08-24', 2, 8, 'PAUSED', 50, FALSE),
  (DATE '2026-08-25', 2, 8, 'ENABLED', 50, FALSE);
INSERT INTO mart_performance_campaign VALUES
  (DATE '2026-08-24', 1, 7, 'NETWORK', 3.5);
"""
    )
    # Campaign 8 was paused on the last complete day and enabled on the run
    # day, which has no complete cost yet: neither is a violation.
    assert _result(con, "assert_serving_budget_has_cost") is True
    con.execute("UPDATE mart_performance_campaign SET metric_basis = 'CONVERSION_ACTION'")
    assert _result(con, "assert_serving_budget_has_cost") is False
    con.execute("UPDATE mart_performance_campaign SET metric_basis = 'NETWORK', network_cost = 0")
    assert _result(con, "assert_serving_budget_has_cost") is False


def test_cohort_observation_alarm_is_d0_d1_anchored_and_full_outer() -> None:
    """Only a day-0 reading above the first bucket fails; one below is counted."""
    con = duckdb.connect()
    con.execute(
        """
CREATE TABLE int_observation_cells (
  click_date DATE, account_id BIGINT, campaign_id BIGINT,
  asset_group_id BIGINT, ad_network_type VARCHAR, metric_basis VARCHAR,
  conversion_action_resource_name VARCHAR, cohort_day BIGINT,
  cohorted_conversions DOUBLE, cohorted_value DOUBLE,
  grain VARCHAR, provenance VARCHAR
);
CREATE TABLE mart_cohort_asset_group (
  click_date DATE, account_id BIGINT, campaign_id BIGINT,
  asset_group_id BIGINT, ad_network_type VARCHAR, metric_basis VARCHAR,
  conversion_action_resource_name VARCHAR, cohort_day BIGINT,
  cohorted_conversions DOUBLE, cohorted_value DOUBLE, provenance VARCHAR,
  unknown_lag_conversions DOUBLE, unknown_lag_value DOUBLE
);
INSERT INTO int_observation_cells VALUES
  (DATE '2026-08-24', 1, 7, 70, 'SEARCH', 'PRIMARY', NULL, 0,
    2, 4, 'asset_group', 'measured'),
  (DATE '2026-08-24', 1, 7, 70, 'SEARCH', 'PRIMARY', NULL, 1,
    5, 10, 'asset_group', 'measured'),
  (DATE '2026-08-24', 1, 7, 71, 'SEARCH', 'PRIMARY', NULL, 0,
    NULL, NULL, 'asset_group', 'unavailable'),
  (DATE '2026-08-24', 1, 7, 72, 'SEARCH', 'PRIMARY', NULL, 0,
    3, 6, 'asset_group', 'carried');
INSERT INTO mart_cohort_asset_group VALUES
  (DATE '2026-08-24', 1, 7, 70, 'SEARCH', 'PRIMARY', NULL, 1, 2, 4, 'measured', 0, 0),
  (DATE '2026-08-24', 1, 7, 70, 'SEARCH', 'PRIMARY', NULL, 2, 9, 18, 'measured', 0, 0),
  (DATE '2026-08-24', 1, 7, 71, 'SEARCH', 'PRIMARY', NULL, 1, 9, 18, 'measured', 0, 0),
  (DATE '2026-08-24', 1, 7, 72, 'SEARCH', 'PRIMARY', NULL, 1, 3, 6, 'measured', 0, 0);
"""
    )
    rendered = _assertion_sql(
        "assert_cohort_observation_reconciliation", cohort_days=[0, 1, 2, 3],
    )
    row = con.execute(rendered).fetchone()
    assert bool(row[0]) is True
    assert int(row[1]) == 0
    assert "compared 2 (reading only 0, bucket only 0), below 0, equal 2;" in row[3]

    # The unavailable reading of asset group 71 stays out; without the
    # exclusion it would count as a missing reading below its bucket.
    mutant = rendered.replace("WHERE u.click_date IS NULL", "WHERE TRUE")
    assert mutant != rendered
    mutated = con.execute(mutant).fetchone()
    assert "compared 3 (reading only 0, bucket only 1), below 1, equal 2;" in mutated[3]

    # Google filing more later is the normal case: counted, never failed.
    con.execute(
        "UPDATE mart_cohort_asset_group SET cohorted_conversions = 4 "
        "WHERE cohort_day = 1 AND asset_group_id = 70"
    )
    row = con.execute(rendered).fetchone()
    assert bool(row[0]) is True
    assert "below 1, equal 1;" in row[3]

    con.execute(
        "UPDATE mart_cohort_asset_group SET cohorted_conversions = 1 "
        "WHERE cohort_day = 1"
    )
    row = con.execute(rendered).fetchone()
    assert bool(row[0]) is False
    assert int(row[1]) == 2

    con.execute("DELETE FROM mart_cohort_asset_group WHERE cohort_day = 1")
    assert bool(con.execute(rendered).fetchone()[0]) is False


def test_cohort_observation_bound_adds_the_unknown_lag_sum() -> None:
    """The reading holds the conversions Google files under an unknown lag, so
    the bound is the first bucket plus the key's unknown-lag sum; a lag cell
    without that sum has no bound and is left out and counted."""
    con = duckdb.connect()
    con.execute(
        """
CREATE TABLE int_observation_cells (
  click_date DATE, account_id BIGINT, campaign_id BIGINT,
  asset_group_id BIGINT, ad_network_type VARCHAR, metric_basis VARCHAR,
  conversion_action_resource_name VARCHAR, cohort_day BIGINT,
  cohorted_conversions DOUBLE, cohorted_value DOUBLE,
  grain VARCHAR, provenance VARCHAR
);
CREATE TABLE mart_cohort_asset_group (
  click_date DATE, account_id BIGINT, campaign_id BIGINT,
  asset_group_id BIGINT, ad_network_type VARCHAR, metric_basis VARCHAR,
  conversion_action_resource_name VARCHAR, cohort_day BIGINT,
  cohorted_conversions DOUBLE, cohorted_value DOUBLE, provenance VARCHAR,
  unknown_lag_conversions DOUBLE, unknown_lag_value DOUBLE
);
INSERT INTO int_observation_cells VALUES
  (DATE '2026-08-24', 1, 7, 70, 'SEARCH', 'ALL_CONVERSIONS', NULL, 0,
    5, 10, 'asset_group', 'measured');
INSERT INTO mart_cohort_asset_group VALUES
  (DATE '2026-08-24', 1, 7, 70, 'SEARCH', 'ALL_CONVERSIONS', NULL, 1, 3, 6,
    'measured', 2, 4);
"""
    )
    rendered = _assertion_sql(
        "assert_cohort_observation_reconciliation", cohort_days=[0, 1, 2, 3],
    )
    # 5 and 10 read on the morning after; 3 and 6 in the first bucket plus 2
    # and 4 under an unknown lag: the reading equals its bound.
    row = con.execute(rendered).fetchone()
    assert bool(row[0]) is True and int(row[1]) == 0
    assert "compared 1 (reading only 0, bucket only 0), below 0, equal 1;" in row[3]
    assert row[3].endswith("pairs left out without an unknown-lag sum: 0")

    # One unknown-lag conversion fewer and the reading is above its bound.
    con.execute("UPDATE mart_cohort_asset_group SET unknown_lag_conversions = 1")
    row = con.execute(rendered).fetchone()
    assert bool(row[0]) is False and int(row[1]) == 1

    # Without an unknown-lag sum the pair has no bound: left out and counted.
    con.execute("UPDATE mart_cohort_asset_group SET unknown_lag_conversions = NULL")
    row = con.execute(rendered).fetchone()
    assert bool(row[0]) is True and int(row[1]) == 0
    assert "compared 0 (reading only 0, bucket only 0)" in row[3]
    assert row[3].endswith("pairs left out without an unknown-lag sum: 1")
