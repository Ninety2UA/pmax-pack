"""Report collector SQL run in DuckDB: unknown-lag share, gap examples, report day.

Each case runs the collector's own SQL.
"""
from __future__ import annotations

from datetime import date, timedelta
from types import SimpleNamespace

import duckdb
import pytest
from sql.harness import query_rows_runner

from pmax_pack import cli

AS_OF = date(2026, 8, 26)
CONFIG = SimpleNamespace(
    deployment=SimpleNamespace(project="fixture-project"),
    datasets=SimpleNamespace(marts="pmax_marts", ops="pmax_ops"),
    storage="window",
)
CTX = SimpleNamespace(
    run_id="run-fixture", as_of=AS_OF, window_start=AS_OF - timedelta(days=90),
    window_end=AS_OF, accounts_resolved=["1234567890"],
)
_COHORT_COLUMNS = (
    "click_date DATE, account_id BIGINT, campaign_id BIGINT, "
    "asset_group_id BIGINT, asset_id BIGINT, field_type VARCHAR, "
    "ad_network_type VARCHAR, conversion_action_id BIGINT, metric_basis VARCHAR, "
    "cohort_day BIGINT, is_window_rung BOOLEAN, window_days BIGINT, "
    "window_provenance VARCHAR, cohorted_conversions DOUBLE, "
    "unknown_lag_conversions DOUBLE, unavailable_reason VARCHAR, maturity VARCHAR, "
    "observed_through TIMESTAMP, missing_cost_cell_count BIGINT, "
    "stale_cell_count BIGINT, provenance VARCHAR"
)


_duckdb_runner = query_rows_runner


def _cohort_tables(connection) -> None:
    for grain in ("campaign", "asset_group", "asset"):
        connection.execute(f"CREATE TABLE mart_cohort_{grain} ({_COHORT_COLUMNS})")


def _campaign_cell(connection, *, day, window_rung, cohorted, unknown, network="SEARCH",
                   reason=None, provenance="measured"):
    connection.execute(
        "INSERT INTO mart_cohort_campaign (click_date, account_id, campaign_id, "
        "ad_network_type, metric_basis, cohort_day, is_window_rung, window_days, "
        "window_provenance, cohorted_conversions, unknown_lag_conversions, "
        "unavailable_reason, maturity, missing_cost_cell_count, stale_cell_count, "
        "provenance) VALUES (?, 1234567890, 7, ?, 'PRIMARY', ?, ?, 90, 'observed', "
        "?, ?, ?, 'complete', 0, 0, ?)",
        [AS_OF - timedelta(days=10), network, day, window_rung, cohorted, unknown,
         reason, provenance],
    )


@pytest.mark.parametrize(
    "ladder",
    [[(1, 1.0), (7, 3.0), (30, 6.0)], [], [(14, 5.0)]],
    ids=["three-rungs", "window-rung-only", "one-rung"],
)
def test_unknown_lag_share_does_not_change_with_the_ladder(monkeypatch, ladder):
    """2 unknown-lag conversions against 8 within the window is 0.2,
    however many rungs the ladder has."""
    with duckdb.connect() as connection:
        _cohort_tables(connection)
        for day, cohorted in ladder:
            _campaign_cell(connection, day=day, window_rung=False, cohorted=cohorted,
                           unknown=2.0)
        _campaign_cell(connection, day=90, window_rung=True, cohorted=8.0, unknown=2.0)
        monkeypatch.setattr(cli, "_query_rows", _duckdb_runner(connection))
        unknown, _coverage, _assumed = cli._cohort_metrics(object(), CONFIG, CTX)
    assert [round(row["share"], 9) for row in unknown] == [0.2]


def test_gap_examples_name_the_network_so_no_example_repeats(monkeypatch):
    """Two cells that differ only by network were two identical lines."""
    with duckdb.connect() as connection:
        _cohort_tables(connection)
        connection.execute(
            "CREATE TABLE mart_entities_campaign (account_id BIGINT, campaign_id BIGINT, "
            "status VARCHAR, budget_amount DOUBLE, snapshot_date DATE, "
            "inferred_removed BOOLEAN)"
        )
        connection.execute(
            "CREATE TABLE mart_performance_campaign (account_id BIGINT, campaign_id BIGINT, "
            "network_cost DOUBLE, date DATE, metric_basis VARCHAR)"
        )
        for network in ("SEARCH", "YOUTUBE"):
            _campaign_cell(connection, day=7, window_rung=False, cohorted=None,
                           unknown=0.0, network=network, reason="missing snapshot",
                           provenance="unavailable")
        monkeypatch.setattr(cli, "_query_rows", _duckdb_runner(connection))
        details = cli._report_details(
            object(), CONFIG, CTX, SimpleNamespace(frozen_chunks=lambda *a: []),
        )
    examples = details["gap_examples"]
    assert len(examples) == 2
    assert len(set(examples)) == 2
    assert any("network=SEARCH" in line for line in examples)
    assert any("network=YOUTUBE" in line for line in examples)


def test_participation_and_anomaly_sections_read_the_last_complete_day(monkeypatch):
    """Both sections read as_of - 1, the newest published day."""
    seen: list[dict] = []

    def capture(client, sql, params, **kwargs):
        if "mart_performance_asset" in sql or "mart_entities_campaign" in sql:
            seen.append(dict(params))
        return []

    monkeypatch.setattr(cli, "_query_rows", capture)
    cli._asset_participation_ratios(object(), CONFIG, CTX)
    cli._report_details(object(), CONFIG, CTX, SimpleNamespace(frozen_chunks=lambda *a: []))
    assert seen == [{"report_day": AS_OF - timedelta(days=1)}] * 2


# mart_campaign_truth and mart_asset_performance are retired. They were copies:
# mart_campaign_truth held the NETWORK rows of the campaign performance chain
# with network_* renamed, and mart_asset_performance copied
# mart_performance_asset. Each pair maps one retired-table fragment of the
# collector SQL (left) to the fragment that reads the kept mart (right).
_RETIRED_READS = (
    (
        """    SUM(conversions) AS conversions,
    SUM(conversions_value) AS conversions_value,
    SUM(all_conversions) AS all_conversions,
    SUM(all_conversions_value) AS all_conversions_value
  FROM `{project}.{dataset}.mart_campaign_truth`
  WHERE date = @report_day
  GROUP BY""",
        """    SUM(network_conversions) AS conversions,
    SUM(network_conversions_value) AS conversions_value,
    SUM(network_all_conversions) AS all_conversions,
    SUM(network_all_conversions_value) AS all_conversions_value
  FROM `{project}.{dataset}.mart_performance_campaign`
  WHERE date = @report_day
    AND metric_basis = 'NETWORK'
  GROUP BY""",
    ),
    (
        "FROM `{project}.{dataset}.mart_asset_performance`",
        "FROM `{project}.{dataset}.mart_performance_asset`",
    ),
    (
        """SELECT account_id, campaign_id, SUM(cost) AS cost
  FROM `{project}.{dataset}.mart_campaign_truth`
  WHERE date = @report_day
  GROUP BY""",
        """SELECT account_id, campaign_id, SUM(network_cost) AS cost
  FROM `{project}.{dataset}.mart_performance_campaign`
  WHERE date = @report_day AND metric_basis = 'NETWORK'
  GROUP BY""",
    ),
)


def _retired_mart_fixture(connection) -> None:
    """Two accounts, two networks, NETWORK and action rows, a zero-cost campaign."""
    day = AS_OF - timedelta(days=1)
    connection.execute(
        "CREATE TABLE mart_performance_campaign (date DATE, account_id BIGINT, "
        "campaign_id BIGINT, metric_basis VARCHAR, ad_network_type VARCHAR, "
        "network_cost DOUBLE, network_conversions DOUBLE, "
        "network_conversions_value DOUBLE, network_all_conversions DOUBLE, "
        "network_all_conversions_value DOUBLE)"
    )
    connection.execute(
        "CREATE TABLE mart_performance_asset (date DATE, account_id BIGINT, "
        "asset_id BIGINT, metric_basis VARCHAR, ad_network_type VARCHAR, "
        "network_conversions DOUBLE, network_conversions_value DOUBLE, "
        "network_all_conversions DOUBLE, network_all_conversions_value DOUBLE)"
    )
    connection.execute(
        "CREATE TABLE mart_entities_campaign (account_id BIGINT, campaign_id BIGINT, "
        "status VARCHAR, budget_amount DOUBLE, snapshot_date DATE, "
        "inferred_removed BOOLEAN)"
    )
    connection.executemany(
        "INSERT INTO mart_performance_campaign VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (day, 1111111111, 1, "NETWORK", "SEARCH", 5.0, 2.0, 20.0, 3.0, 30.0),
            (day, 1111111111, 1, "NETWORK", "YOUTUBE", 4.0, 1.0, 10.0, 1.5, 15.0),
            (day, 1111111111, 1, "PRIMARY", "SEARCH", 50.0, 9.0, 90.0, 9.0, 90.0),
            (day, 1111111111, 2, "NETWORK", "SEARCH", 0.0, 0.0, 0.0, 0.0, 0.0),
            (day, 2222222222, 1, "NETWORK", "SEARCH", 7.0, 4.0, 40.0, 5.0, 50.0),
            (day - timedelta(days=1), 2222222222, 3, "NETWORK", "SEARCH",
             9.0, 1.0, 1.0, 1.0, 1.0),
        ],
    )
    connection.executemany(
        "INSERT INTO mart_performance_asset VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (day, 1111111111, 10, "NETWORK", "SEARCH", 1.5, 12.0, 2.0, 20.0),
            (day, 1111111111, 11, "NETWORK", "SEARCH", 1.5, 12.0, 2.0, 20.0),
            (day, 1111111111, 10, "PRIMARY", "SEARCH", 9.0, 9.0, 9.0, 9.0),
            (day, 2222222222, 12, "NETWORK", "YOUTUBE", 3.0, 30.0, 4.0, 40.0),
        ],
    )
    connection.executemany(
        "INSERT INTO mart_entities_campaign VALUES (?, ?, 'ENABLED', ?, ?, FALSE)",
        [(1111111111, 1, 10.0, day), (1111111111, 2, 10.0, day),
         (2222222222, 1, 10.0, day), (2222222222, 3, 10.0, day)],
    )
    # The retired copies, as their deleted build SQL produced them.
    connection.execute(
        "CREATE TABLE mart_campaign_truth AS SELECT date, account_id, campaign_id, "
        "ad_network_type, network_cost AS cost, network_conversions AS conversions, "
        "network_conversions_value AS conversions_value, "
        "network_all_conversions AS all_conversions, "
        "network_all_conversions_value AS all_conversions_value "
        "FROM mart_performance_campaign WHERE metric_basis = 'NETWORK'"
    )
    connection.execute(
        "CREATE TABLE mart_asset_performance AS SELECT * FROM mart_performance_asset"
    )


def test_collectors_read_the_kept_marts_with_unchanged_results(monkeypatch):
    """The participation and zero-cost sections give the same rows from the
    kept marts as the old SQL gave from the retired copies over the same data."""
    rewritten: set[int] = set()

    def collect(as_retired: bool):
        with duckdb.connect() as connection:
            _cohort_tables(connection)
            _retired_mart_fixture(connection)
            if not as_retired:
                # Without the retired copies, any read of them fails the run.
                connection.execute("DROP TABLE mart_campaign_truth")
                connection.execute("DROP TABLE mart_asset_performance")
            else:
                # Without the kept marts, a read the rewrite missed fails the run.
                connection.execute("DROP TABLE mart_performance_campaign")
                connection.execute("DROP TABLE mart_performance_asset")
            run = _duckdb_runner(connection)

            def query_rows(client, sql, params, **kwargs):
                if as_retired:
                    for index, (old, new) in enumerate(_RETIRED_READS):
                        names = {"project": "fixture-project", "dataset": "pmax_marts"}
                        if new.format(**names) in sql:
                            rewritten.add(index)
                        sql = sql.replace(new.format(**names), old.format(**names))
                return run(client, sql, params, **kwargs)

            monkeypatch.setattr(cli, "_query_rows", query_rows)
            participation = cli._asset_participation_ratios(object(), CONFIG, CTX)
            details = cli._report_details(
                object(), CONFIG, CTX, SimpleNamespace(frozen_chunks=lambda *a: []),
            )
        return participation, details

    new_participation, new_details = collect(as_retired=False)
    old_participation, old_details = collect(as_retired=True)
    # Each kept read ran, so each one was turned back into its retired form.
    assert rewritten == set(range(len(_RETIRED_READS)))
    assert new_participation and new_details["anomalies"]
    assert new_participation == old_participation
    assert new_details == old_details
    assert any("1111111111" in line for line in new_details["anomalies"])


def _empty_breakdown_notes(coverage, mart_rows=()):
    """The note each empty breakdown table gets from coverage rows of
    (table_name, date, row_count) and product group mart rows of
    (date, node_scope, listing_source)."""
    connection = duckdb.connect()
    connection.execute("CREATE TABLE breakdown_coverage (table_name VARCHAR, date DATE, row_count BIGINT)")
    for row in coverage:
        connection.execute("INSERT INTO breakdown_coverage VALUES (?, ?, ?)", list(row))
    connection.execute("CREATE TABLE mart_product_group (date DATE, node_scope VARCHAR, listing_source VARCHAR)")
    for row in mart_rows:
        connection.execute("INSERT INTO mart_product_group VALUES (?, ?, ?)", list(row))
    config = SimpleNamespace(deployment=SimpleNamespace(project="fixture-project"),
                             datasets=SimpleNamespace(raw="pmax_raw", marts="pmax_marts"),
                             reporting_window_days=90)
    rows = [{"table_name": f"pmax_reporting.{name}", "row_count": 0}
            for name in ("placements", "product_groups")]
    rows += [{"table_name": "mart_placement", "row_count": 0}]
    original = cli._query_rows
    cli._query_rows = _duckdb_runner(connection)
    try:
        cli._explain_empty_breakdowns(object(), config, CTX, rows)
    finally:
        cli._query_rows = original
    return {row["table_name"].rsplit(".", 1)[-1]: row.get("expectation_note") for row in rows}


def test_an_empty_published_breakdown_reads_the_coverage_of_its_published_days():
    # Coverage on the run day only: the marts are built from it, the
    # published tables, which end the day before, were never loaded.
    notes = _empty_breakdown_notes([("breakdown_placement", AS_OF, 4),
                                    ("breakdown_product_group", AS_OF, 4)])
    assert notes == {"placements": "not loaded: no coverage in the window",
                     "product_groups": "not loaded: no coverage in the window",
                     "mart_placement": None}
    # Published days covered with no rows: the source returned none; the
    # mart, whose run day holds rows, gets no note.
    yesterday = AS_OF - timedelta(days=1)
    notes = _empty_breakdown_notes([("breakdown_placement", yesterday, 0),
                                    ("breakdown_placement", AS_OF, 3)])
    assert notes["placements"] == "the source returned no rows"
    assert notes["mart_placement"] is None


def test_an_empty_product_groups_table_says_when_no_shopping_leaf_was_loaded():
    yesterday = AS_OF - timedelta(days=1)
    coverage = [("breakdown_product_group", yesterday, 3)]
    notes = _empty_breakdown_notes(coverage, [(yesterday, "subdivision", "SHOPPING"),
                                              (yesterday, "leaf", "WEBPAGE")])
    assert notes["product_groups"] == "the loaded rows hold no Shopping leaf"
    # A Shopping leaf in the mart leaves the empty table unexplained.
    notes = _empty_breakdown_notes(coverage, [(yesterday, "leaf", "SHOPPING")])
    assert notes["product_groups"] is None
