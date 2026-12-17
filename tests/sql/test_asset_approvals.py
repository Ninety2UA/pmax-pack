"""The asset approvals report: the approval state of every link of the
snapshot, and for each status the first day the pack stored its value with
the basis of that date. The production SQL runs as rendered in DuckDB.

Days are August 2026 by number. A world names its link rows per day; a day
in `complete` is a complete snapshot day whose marker names the run `r<day>`.
Each link row comes with the asset row and the asset group row of its day,
loaded by the same run, as the split asset query and the asset group query
load them. Every id, topic and figure here is invented.
"""
from __future__ import annotations

from datetime import date, timedelta
from typing import Any

import duckdb
import pytest
from sql import harness

from pmax_pack import schema
from pmax_pack.runner import load_manifest

MANIFEST = load_manifest(harness.MANIFEST_PATH)
KEY = ("account_id", "campaign_id", "asset_group_id", "asset_id", "field_type")


def day(n: int) -> date:
    return date(2026, 8, 1) + timedelta(days=n - 1)


class World:
    def __init__(self) -> None:
        self.connection = duckdb.connect()
        self.connection.execute("SET TimeZone = 'UTC'")
        for table in ("entities_asset_group_asset", "entities_asset", "entities_asset_group"):
            harness.create_table_from_fields(self.connection, table, schema.RAW_TABLES[table].fields)
        self.connection.execute(
            "CREATE TABLE int_complete_snapshot_days (account_id BIGINT, snapshot_date DATE, "
            "source_run_id VARCHAR, built_by_run_id VARCHAR)")

    def complete(self, *days: int, account: int = 1, run: str | None = None) -> None:
        for n in days:
            self.connection.execute(
                "INSERT INTO int_complete_snapshot_days VALUES (?, ?, ?, 'b')",
                [account, day(n), run or f"r{n}"])

    def link(self, n: int, asset: int = 7, *, account: int = 1, primary: str | None = "ELIGIBLE",
             approval: str | None = "APPROVED", review: str | None = "REVIEWED",
             entries: list[tuple[str, str]] = (), collected: bool | None = True,
             run: str | None = None, field_type: str | None = "HEADLINE",
             siblings: bool = True) -> None:
        if siblings:
            self.sibling(n, asset, account=account, run=run or f"r{n}")
        if collected is None:
            approval = review = None
            entries = ()
        self.connection.execute(
            "INSERT INTO entities_asset_group_asset (run_id, loaded_at, query_hash, account_id, "
            "campaign_id, asset_group_id, asset_id, snapshot_date, field_type, status, "
            "primary_status, primary_status_reasons, source, policy_approval_status, "
            "policy_review_status, policy_topic_entries, policy_summary_collected) VALUES "
            "(?, TIMESTAMP '2026-08-01 03:00:00', 'h', ?, 10, 20, ?, ?, ?, 'ENABLED', ?, "
            "['NONE'], 'ADVERTISER', ?, ?, ?, ?)",
            [run or f"r{n}", account, asset, day(n), field_type, primary, approval, review,
             [{"topic": t, "type": k} for t, k in entries], collected])

    def sibling(self, n: int, asset: int, *, account: int, run: str) -> None:
        """The asset row and the asset group row of a link's day, unless the
        day already holds them."""
        (assets,) = self.connection.execute(
            "SELECT COUNT(*) FROM entities_asset WHERE snapshot_date = ? AND account_id = ? "
            "AND asset_id = ?", [day(n), account, asset]).fetchone()
        if not assets:
            self.connection.execute(
                "INSERT INTO entities_asset (run_id, loaded_at, query_hash, account_id, campaign_id, "
                "asset_group_id, asset_id, snapshot_date, asset_name, asset_type, text) VALUES "
                "(?, TIMESTAMP '2026-08-01 03:00:00', 'h', ?, 10, 20, ?, ?, 'Name', 'TEXT', 'Text')",
                [run, account, asset, day(n)])
        (groups,) = self.connection.execute(
            "SELECT COUNT(*) FROM entities_asset_group WHERE snapshot_date = ? AND account_id = ?",
            [day(n), account]).fetchone()
        if not groups:
            self.connection.execute(
                "INSERT INTO entities_asset_group (run_id, loaded_at, query_hash, account_id, "
                "campaign_id, asset_group_id, snapshot_date, asset_group_name) VALUES "
                "(?, TIMESTAMP '2026-08-01 03:00:00', 'h', ?, 10, 20, ?, 'Group')",
                [run, account, day(n)])

    def reload(self, table: str, n: int, run: str) -> None:
        """A reload of one raw table's partition of day n by another run."""
        self.connection.execute(
            f"UPDATE {table} SET run_id = ?, loaded_at = TIMESTAMP '2026-08-02 03:00:00' "
            "WHERE snapshot_date = ?", [run, day(n)])

    def links(self, days: range | list[int], asset: int = 7, **kwargs: Any) -> None:
        for n in days:
            self.link(n, asset, **kwargs)

    def mart(self, as_of: int) -> dict[int, dict[str, Any]]:
        config, ctx = harness.render_inputs(as_of=day(as_of), window_start=day(as_of) - timedelta(days=30),
                                            run_id="build")
        query = harness.insert_query(MANIFEST, config, ctx, "build_mart_asset_approvals",
                                     "mart_asset_approvals")
        rows = harness.rows(self.connection, harness.duckdb_sql(
            query, {"as_of": day(as_of), "run_id": ctx.run_id}))
        return {row["asset_id"]: row for row in rows}


def since(row: dict[str, Any], status: str) -> tuple[Any, Any]:
    return row[f"{status}_since"], row[f"{status}_basis"]


APPROVAL, REVIEW, PRIMARY = "policy_approval_status", "policy_review_status", "primary_status"


def test_topics_are_distinct_pairs_in_topic_order():
    world = World()
    world.complete(1)
    world.link(1, entries=[("TRADEMARKS", "LIMITED"), ("ALCOHOL", "LIMITED"),
                           ("TRADEMARKS", "LIMITED"), ("ALCOHOL", "PROHIBITED")])
    row = world.mart(1)[7]
    assert [(t["topic"], t["type"]) for t in row["policy_topics"]] == [
        ("ALCOHOL", "LIMITED"), ("ALCOHOL", "PROHIBITED"), ("TRADEMARKS", "LIMITED")]
    assert row["policy_topics_text"] == "ALCOHOL: LIMITED, ALCOHOL: PROHIBITED, TRADEMARKS: LIMITED"
    assert (row["policy_topic_count"], row["policy_state"]) == (3, "collected")


def test_a_summary_without_entries_is_collected_with_an_empty_text_and_count_zero():
    world = World()
    world.complete(1)
    world.link(1)
    row = world.mart(1)[7]
    assert (row["policy_topics_text"], row["policy_topic_count"], row["policy_state"]) == (
        "", 0, "collected")


def test_a_link_google_sent_no_summary_for_is_not_reported_with_no_dates():
    world = World()
    world.complete(1, 2)
    world.links([1, 2], approval=None, review=None)
    row = world.mart(2)[7]
    assert row["policy_state"] == "not-reported"
    assert (row[APPROVAL], row[REVIEW], row["policy_topic_count"]) == (None, None, None)
    assert since(row, APPROVAL) == (None, "not-reported")
    assert since(row, REVIEW) == (None, "not-reported")
    assert since(row, PRIMARY) == (day(1), "coverage-start")


def test_a_link_loaded_before_the_policy_fields_is_not_collected_and_keeps_its_primary_history():
    world = World()
    world.complete(1, 2, 3)
    world.links([1, 2, 3], collected=None)
    row = world.mart(3)[7]
    assert row["policy_state"] == "not-collected"
    assert since(row, APPROVAL) == (None, "not-collected")
    assert since(row, REVIEW) == (None, "not-collected")
    assert since(row, PRIMARY) == (day(1), "coverage-start")


def test_a_rebuild_as_of_a_day_before_the_policy_fields_marks_every_link_not_collected():
    world = World()
    world.complete(1, 2, 3, 4)
    world.links([1, 2], collected=None)
    world.links([1, 2], asset=8, collected=None)
    world.links([3, 4])
    world.links([3, 4], asset=8)
    rows = world.mart(2)
    assert {row["policy_state"] for row in rows.values()} == {"not-collected"}
    assert {since(row, APPROVAL) for row in rows.values()} == {(None, "not-collected")}


def test_a_changed_approval_is_dated_on_the_day_it_was_first_stored():
    world = World()
    world.complete(1, 2, 3, 4, 5)
    world.links([1, 2, 3], approval="APPROVED")
    world.links([4, 5], approval="DISAPPROVED")
    assert since(world.mart(5)[7], APPROVAL) == (day(4), "change-observed")


def test_a_status_first_reported_after_a_day_without_one():
    world = World()
    world.complete(2, 3, 4)
    world.link(2, approval="APPROVED")
    world.link(3, approval=None)
    world.link(4, approval="APPROVED")
    assert since(world.mart(4)[7], APPROVAL) == (day(4), "first-reported")


def test_one_value_since_the_first_collected_day_is_a_lower_bound():
    world = World()
    world.complete(1, 2, 3, 4)
    world.links([1, 2], collected=None)
    world.links([3, 4])
    row = world.mart(4)[7]
    assert since(row, APPROVAL) == (day(3), "coverage-start")
    assert since(row, PRIMARY) == (day(1), "coverage-start")


def test_a_link_first_stored_after_a_known_day_without_it_is_first_seen():
    world = World()
    world.complete(1, 2, 3)
    world.links([1, 2, 3], asset=8)
    world.link(3)
    row = world.mart(3)[7]
    assert since(row, APPROVAL) == (day(3), "link-first-seen")
    assert since(row, REVIEW) == (day(3), "link-first-seen")
    assert since(row, PRIMARY) == (day(3), "link-first-seen")


@pytest.mark.parametrize(("first_day", "basis"), [(2, "coverage-start"), (1, "after-gap")])
def test_a_day_without_any_link_row_is_not_known(first_day, basis):
    world = World()
    world.complete(*range(first_day, 4))
    if first_day == 1:
        world.link(1, asset=8)
    world.link(3)
    assert since(world.mart(3)[7], APPROVAL) == (day(3), basis)


def test_a_link_back_after_a_known_absence_is_first_seen_again():
    world = World()
    world.complete(1, 2, 3, 4)
    world.links([1, 2, 3, 4], asset=8)
    world.links([1, 2, 4])
    assert since(world.mart(4)[7], APPROVAL) == (day(4), "link-first-seen")


def test_a_missing_snapshot_between_equal_values_starts_the_run_after_it():
    world = World()
    world.complete(1, 2, 3, 4, 6, 7)
    world.links([1, 2, 3, 4, 6, 7])
    assert since(world.mart(7)[7], APPROVAL) == (day(6), "after-gap")


def test_a_day_whose_link_rows_come_from_another_run_is_not_known():
    world = World()
    world.complete(1, 2, 4)
    world.complete(3, run="r3")
    world.links([1, 2, 4], asset=8)
    world.links([1, 2, 4])
    world.link(3, asset=8, run="other")
    world.link(3, run="other")
    rows = world.mart(4)
    assert since(rows[7], APPROVAL) == (day(4), "after-gap")
    assert since(rows[8], APPROVAL) == (day(4), "after-gap")


def test_a_link_older_than_the_policy_fields_has_their_first_night_as_its_policy_date():
    world = World()
    history = list(range(1, 21))
    world.complete(*history, 21, 22)
    world.links(history, collected=None)
    world.links([21, 22])
    row = world.mart(22)[7]
    assert since(row, APPROVAL) == (day(21), "coverage-start")
    assert since(row, REVIEW) == (day(21), "coverage-start")
    assert since(row, PRIMARY) == (day(1), "coverage-start")
    assert row["primary_status_since"] < row["policy_approval_status_since"]


def test_a_link_created_after_the_policy_fields_is_first_seen_for_all_three():
    world = World()
    world.complete(1, 2, 3)
    world.links([1, 2, 3], asset=8, collected=None)
    world.complete(4, 5)
    world.links([4, 5], asset=8)
    world.link(5)
    row = world.mart(5)[7]
    assert {since(row, s) for s in (APPROVAL, REVIEW, PRIMARY)} == {(day(5), "link-first-seen")}


def test_a_review_change_under_a_steady_approval_gives_two_dates():
    world = World()
    world.complete(1, 2, 3)
    world.link(1, review="UNDER_REVIEW")
    world.links([2, 3], review="REVIEWED")
    row = world.mart(3)[7]
    assert since(row, APPROVAL) == (day(1), "coverage-start")
    assert since(row, REVIEW) == (day(2), "change-observed")


def test_only_links_of_the_snapshot_of_the_day_are_built():
    world = World()
    world.complete(1, 2)
    world.links([1, 2], asset=8)
    world.link(1)
    assert set(world.mart(2)) == {8}


def test_a_rebuild_as_of_an_earlier_day_reads_no_later_snapshot():
    world = World()
    world.complete(1, 2, 3)
    world.links([1, 2], approval="APPROVED")
    world.link(3, approval="DISAPPROVED")
    row = world.mart(2)[7]
    assert (row[APPROVAL], since(row, APPROVAL)) == ("APPROVED", (day(1), "coverage-start"))


def test_published_rows_carry_the_names_of_the_same_snapshot():
    from test_reporting_fixture import execute_reporting_step

    world = World()
    world.complete(1, 2)
    world.links([1, 2])
    config, ctx = harness.render_inputs(as_of=day(2), window_start=day(1), run_id="build")
    connection = world.connection
    for step in ("mart_asset_approvals", "asset_approvals", "int_entities_campaign",
                 "int_entities_asset_group", "int_entities_asset", "v_int_entities_campaign",
                 "v_int_entities_asset_group", "v_int_entities_asset"):
        execute_reporting_step(connection, MANIFEST, config, ctx, step)
    connection.execute("INSERT INTO mart_asset_approvals BY NAME " + harness.duckdb_sql(
        harness.insert_query(MANIFEST, config, ctx, "build_mart_asset_approvals",
                             "mart_asset_approvals"), {"as_of": day(2), "run_id": "build"}))
    for n, name in ((1, "Old name"), (2, "New name")):
        connection.execute(
            "INSERT INTO int_entities_campaign (snapshot_date, account_id, campaign_id, "
            "campaign_name, status, attribute_provenance, inferred_removed) "
            "VALUES (?, 1, 10, ?, 'ENABLED', 'observed', FALSE)",
            [day(n), name])
        connection.execute(
            "INSERT INTO int_entities_asset_group (snapshot_date, account_id, campaign_id, "
            "asset_group_id, asset_group_name, inferred_removed) VALUES (?, 1, 10, 20, ?, FALSE)",
            [day(n), f"Group {n}"])
        connection.execute(
            "INSERT INTO int_entities_asset (snapshot_date, account_id, campaign_id, asset_group_id, "
            "asset_id, field_type, asset_type, text, inferred_removed) "
            "VALUES (?, 1, 10, 20, 7, 'HEADLINE', 'TEXT', ?, FALSE)",
            [day(n), f"Text {n}"])
    query = harness.insert_query(MANIFEST, config, ctx, "publish_reporting", "asset_approvals")
    (row,) = harness.rows(connection, harness.duckdb_sql(query, {"as_of": day(2), "run_id": "build"}))
    assert (row["campaign_name"], row["campaign_status"], row["asset_group_name"],
            row["asset_text_or_name"]) == ("New name", "ENABLED", "Group 2", "Text 2")
    assert (row["primary_status_reasons_text"], row["policy_topics_text"]) == ("NONE", "")
    assert (row["snapshot_date"], row["as_of"]) == (day(2), day(2))


def test_links_of_the_run_day_from_another_run_than_its_marker_are_not_built():
    """A reload replaced the links of day 2 and stopped before the customer
    and campaign loads: the marker of day 2 still names the first run. The
    disapproval of the failed run is not published with an exact date."""
    world = World()
    world.complete(1, 2)
    world.link(1)
    world.link(2, approval="DISAPPROVED", run="failed")
    assert world.mart(2) == {}
    unmarked = World()
    unmarked.complete(1)
    unmarked.links([1, 2])
    assert unmarked.mart(2) == {}


def test_a_run_day_whose_links_do_not_all_carry_the_policy_fields_is_not_collected_for_any():
    world = World()
    world.complete(1, 2)
    world.links([1, 2])
    world.link(2, asset=8, collected=None)
    rows = world.mart(2)
    assert {rows[a]["policy_state"] for a in (7, 8)} == {"not-collected"}
    assert since(rows[7], APPROVAL) == (None, "not-collected")
    assert since(rows[7], PRIMARY) == (day(1), "coverage-start")


def test_a_link_without_a_field_type_keeps_its_dates():
    world = World()
    world.complete(1, 2)
    world.links([1, 2], field_type=None)
    row = world.mart(2)[7]
    assert since(row, PRIMARY) == (day(1), "coverage-start")
    assert since(row, APPROVAL) == (day(1), "coverage-start")


def test_the_history_is_read_with_the_compared_columns_only():
    config, ctx = harness.render_inputs(as_of=day(2), window_start=day(1), run_id="build")
    query = harness.insert_query(MANIFEST, config, ctx, "build_mart_asset_approvals",
                                 "mart_asset_approvals")
    head, _ = " ".join(query.split()).split("entities_asset_group_asset` WHERE snapshot_date <= @as_of")
    history = head.rsplit("SELECT", 1)[1]
    assert "*" not in history and "policy_topic_entries" not in history
    assert "primary_status_reasons" not in history


def _verified(world: World, as_of: int) -> dict[str, Any]:
    from pmax_pack.runner import render

    config, ctx = harness.render_inputs(as_of=day(as_of), window_start=day(as_of) - timedelta(days=30),
                                        run_id="build")
    step = harness.step(MANIFEST, "assert_asset_approvals_verified")
    return harness.run(world.connection, render(step, config, ctx), {"as_of": day(as_of)})[0]


def test_the_hard_check_stops_on_links_of_the_run_day_the_marker_does_not_verify():
    world = World()
    world.complete(1, 2)
    world.complete(2, account=2)
    world.links([1, 2])
    assert _verified(world, 2)["passed"] is True
    world.link(2, asset=8, run="failed")
    failed = _verified(world, 2)
    assert (failed["passed"], failed["observed"]) == (False, 1)
    assert failed["detail"].endswith("accounts: 1")
    unmarked = World()
    unmarked.complete(1)
    unmarked.links([1, 2])
    assert _verified(unmarked, 2)["passed"] is False


@pytest.mark.parametrize("table", ["entities_asset_group_asset", "entities_asset", "entities_asset_group"],
                         ids=["links", "assets", "asset groups"])
def test_a_reload_of_one_partition_by_another_run_stops_the_hard_check(table):
    """A retry replaced one raw table's partition of the run day and stopped
    before the customer and campaign loads: the marker still names the first
    run. Neither the status nor the text and names of the other run publish."""
    world = World()
    world.complete(1, 2)
    world.links([1, 2])
    assert _verified(world, 2)["passed"] is True
    world.reload(table, 2, "retry")
    failed = _verified(world, 2)
    assert (failed["passed"], failed["observed"]) == (False, 1)
    assert failed["detail"].endswith("accounts: 1")
    # A rebuild of day 1, whose partitions were not touched, still passes.
    assert _verified(world, 1)["passed"] is True


def test_a_link_without_its_asset_row_stops_the_hard_check_and_one_without_its_group_does_not():
    world = World()
    world.complete(1)
    world.link(1, siblings=False)
    assert _verified(world, 1)["passed"] is False
    # The asset row is there, with no text and no name: a missing attribute,
    # not a missing row. No asset group row was loaded: no name publishes.
    world.connection.execute(
        "INSERT INTO entities_asset (run_id, loaded_at, query_hash, account_id, campaign_id, "
        "asset_group_id, asset_id, snapshot_date) VALUES "
        "('r1', TIMESTAMP '2026-08-01 03:00:00', 'h', 1, 10, 20, 7, ?)", [day(1)])
    assert _verified(world, 1)["passed"] is True


def test_a_marker_without_a_run_never_verifies():
    world = World()
    world.complete(1, run="r1")
    world.links([1])
    world.connection.execute("UPDATE int_complete_snapshot_days SET source_run_id = NULL")
    failed = _verified(world, 1)
    assert (failed["passed"], failed["observed"]) == (False, 1)


@pytest.mark.parametrize("text, name, label", [
    ("Text", "Name", "Text"), ("", "Name", "Name"), ("", "", None), (None, None, None)],
    ids=["text", "name when no text", "neither sent", "neither stored"])
def test_the_asset_label_is_its_text_else_its_name_else_unavailable(text, name, label):
    from test_reporting_fixture import execute_reporting_step

    world = World()
    world.complete(1)
    world.link(1)
    config, ctx = harness.render_inputs(as_of=day(1), window_start=day(1), run_id="build")
    connection = world.connection
    for step in ("mart_asset_approvals", "asset_approvals", "int_entities_campaign",
                 "int_entities_asset_group", "int_entities_asset", "v_int_entities_campaign",
                 "v_int_entities_asset_group", "v_int_entities_asset"):
        execute_reporting_step(connection, MANIFEST, config, ctx, step)
    connection.execute("INSERT INTO mart_asset_approvals BY NAME " + harness.duckdb_sql(
        harness.insert_query(MANIFEST, config, ctx, "build_mart_asset_approvals",
                             "mart_asset_approvals"), {"as_of": day(1), "run_id": "build"}))
    connection.execute(
        "INSERT INTO int_entities_asset (snapshot_date, account_id, campaign_id, asset_group_id, "
        "asset_id, field_type, asset_type, text, asset_name, inferred_removed) "
        "VALUES (?, 1, 10, 20, 7, 'HEADLINE', 'TEXT', ?, ?, FALSE)", [day(1), text, name])
    query = harness.insert_query(MANIFEST, config, ctx, "publish_reporting", "asset_approvals")
    (row,) = harness.rows(connection, harness.duckdb_sql(query, {"as_of": day(1), "run_id": "build"}))
    assert row["asset_text_or_name"] == label
