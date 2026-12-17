"""twin_diff.py: snapshot two table sets and report exactly what changed.

All tables are small invented DuckDB fixtures; nothing reaches BigQuery.
"""
from __future__ import annotations

import importlib.util
import json
import sys
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

PRODUCT = Path(__file__).resolve().parents[2]


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, PRODUCT / "scripts" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


td = _load("twin_diff")

CAMPAIGN_DDL = (
    "CREATE TABLE performance_campaign (date DATE, account_id BIGINT, campaign_id BIGINT,"
    " campaign_name VARCHAR, metric_basis VARCHAR, ad_network_type VARCHAR,"
    " conversion_action_id BIGINT, network_cost DECIMAL(38,9), network_clicks BIGINT,"
    " network_conversions DOUBLE, as_of DATE, run_id VARCHAR)"
)


def _db(path: Path, rows: list[tuple], ddl: str = CAMPAIGN_DDL, table: str = "performance_campaign") -> Path:
    with duckdb.connect(str(path)) as con:
        con.execute(ddl)
        if rows:
            marks = ", ".join("?" for _ in rows[0])
            con.executemany(f"INSERT INTO {table} VALUES ({marks})", rows)
    return path


def _row(day=1, network="SEARCH", cost="1.50", clicks=3, conv=0.1 + 0.2, run="run-a",
         name="Alpha", action=None):
    return (date(2026, 1, day), 101, 202, name, "NETWORK", network, action,
            Decimal(cost), clicks, conv, date(2026, 2, 1), run)


def _diff(tmp_path, rows_a, rows_b, **kwargs):
    a = _db(tmp_path / "a.duckdb", rows_a)
    b = _db(tmp_path / "b.duckdb", rows_b)
    return td.diff_snapshots(a, b, **kwargs)


def test_float_tolerance_ignores_last_bit_differences(tmp_path):
    result = _diff(tmp_path, [_row(conv=0.1 + 0.2)], [_row(conv=0.3 + 1.8e-15)])
    table = result["tables"]["performance_campaign"]
    assert table["identical"] is True
    assert result["identical"] is True


def test_float_beyond_tolerance_is_a_change_with_its_sum(tmp_path):
    result = _diff(tmp_path, [_row(conv=0.3), _row(day=2, conv=1.0)],
                   [_row(conv=0.30001), _row(day=2, conv=1.5)])
    table = result["tables"]["performance_campaign"]
    assert table["identical"] is False
    changed = table["changed_columns"]["network_conversions"]
    assert changed["rows"] == 2
    assert changed["sum_diff"] == pytest.approx(0.50001)
    assert len(changed["examples"]) == 2


def test_a_decimal_cost_compares_exactly(tmp_path):
    """Two NUMERIC costs one millionth apart differ: the float tolerance is
    for float columns, and money is compared as stored."""
    result = _diff(tmp_path, [_row(cost="1000.000000")], [_row(cost="1000.000001")])
    changed = result["tables"]["performance_campaign"]["changed_columns"]
    assert changed["network_cost"]["rows"] == 1
    assert result["identical"] is False


def test_a_decimal_difference_is_printed_and_summed_exactly(tmp_path):
    """Two large costs one micro apart: the examples keep every digit and the
    difference is one micro, in the result and in the text."""
    result = _diff(tmp_path, [_row(cost="123456789012.123456")], [_row(cost="123456789012.123457")])
    changed = result["tables"]["performance_campaign"]["changed_columns"]["network_cost"]
    assert changed["sum_diff"] == Decimal("0.000001")
    (example,) = changed["examples"]
    assert Decimal(example["a"]) == Decimal("123456789012.123456")
    assert Decimal(example["b"]) == Decimal("123456789012.123457")
    text = td.render_text(json.loads(json.dumps(result, default=td._plain)))
    assert "sum of differences 0.000001" in text, text
    assert "123456789012.123456" in text and "123456789012.123457" in text, text


def test_tolerances_are_configurable(tmp_path):
    result = _diff(tmp_path, [_row(conv=1.0)], [_row(conv=1.0001)], rtol=1e-3)
    assert result["identical"] is True


def test_key_present_on_one_side_only(tmp_path):
    result = _diff(tmp_path, [_row(day=1), _row(day=2)], [_row(day=1), _row(day=3)])
    table = result["tables"]["performance_campaign"]
    assert table["only_a"] == 1
    assert table["only_b"] == 1
    assert table["changed_columns"] == {}
    assert table["only_a_examples"][0]["date"] == "2026-01-02"
    assert table["only_b_examples"][0]["date"] == "2026-01-03"


def test_null_equals_null_and_null_differs_from_value(tmp_path):
    result = _diff(tmp_path, [_row(conv=None), _row(day=2, conv=None)],
                   [_row(conv=None), _row(day=2, conv=0.0)])
    changed = result["tables"]["performance_campaign"]["changed_columns"]
    assert changed["network_conversions"]["rows"] == 1


def test_run_id_is_ignored_by_default_and_more_columns_on_request(tmp_path):
    result = _diff(tmp_path, [_row(run="one")], [_row(run="two")])
    assert result["identical"] is True
    a = tmp_path / "a.duckdb"
    b = tmp_path / "b.duckdb"
    with duckdb.connect(str(b)) as con:
        con.execute("UPDATE performance_campaign SET as_of = DATE '2026-03-01'")
    assert td.diff_snapshots(a, b)["identical"] is False
    assert td.diff_snapshots(a, b, ignore=["as_of"])["identical"] is True


def test_text_change_is_reported_without_moving_the_key(tmp_path):
    result = _diff(tmp_path, [_row(name="Alpha")], [_row(name="Alpha renamed")])
    table = result["tables"]["performance_campaign"]
    assert table["only_a"] == table["only_b"] == 0
    assert table["changed_columns"]["campaign_name"]["rows"] == 1
    assert "sum_diff" not in table["changed_columns"]["campaign_name"]


def test_null_key_columns_still_match(tmp_path):
    result = _diff(tmp_path, [_row(action=None)], [_row(action=None)])
    assert result["tables"]["performance_campaign"]["only_a"] == 0
    assert result["identical"] is True


def test_duplicate_keys_pair_up_in_order(tmp_path):
    rows = [_row(cost="1.00"), _row(cost="2.00")]
    result = _diff(tmp_path, rows, list(reversed(rows)))
    table = result["tables"]["performance_campaign"]
    assert table["duplicate_keys_a"] == 1
    assert result["identical"] is True


def test_table_missing_on_one_side(tmp_path):
    a = _db(tmp_path / "a.duckdb", [_row()])
    b = tmp_path / "b.duckdb"
    duckdb.connect(str(b)).close()
    result = td.diff_snapshots(a, b)
    assert result["tables"]["performance_campaign"]["missing"] == "b"
    assert result["identical"] is False


def test_column_added_on_one_side(tmp_path):
    a = _db(tmp_path / "a.duckdb", [_row()])
    b = _db(tmp_path / "b.duckdb", [_row()])
    with duckdb.connect(str(b)) as con:
        con.execute("ALTER TABLE performance_campaign ADD COLUMN extra VARCHAR")
    table = td.diff_snapshots(a, b)["tables"]["performance_campaign"]
    assert table["columns_only_b"] == ["extra"]
    assert table["identical"] is False


def test_unknown_table_uses_explicit_key(tmp_path):
    ddl = "CREATE TABLE custom (k BIGINT, v DOUBLE)"
    a = _db(tmp_path / "a.duckdb", [(1, 1.0), (2, 2.0)], ddl, "custom")
    b = _db(tmp_path / "b.duckdb", [(1, 1.0), (2, 2.5)], ddl, "custom")
    table = td.diff_snapshots(a, b, keys={"custom": ["k"]})["tables"]["custom"]
    assert table["key"] == ["k"]
    assert table["changed_columns"]["v"]["rows"] == 1


def test_expect_file_passes_only_listed_differences(tmp_path):
    result = _diff(tmp_path, [_row(day=1)], [_row(day=1, cost="2.00"), _row(day=2)])
    expect = {"tables": {"performance_campaign": {"added_keys": 1, "changed_columns": ["network_cost"]}}}
    assert td.check_expectations(result, expect) == []
    wrong = {"tables": {"performance_campaign": {"added_keys": 2, "changed_columns": ["network_clicks"]}}}
    outside = td.check_expectations(result, wrong)
    text = "\n".join(outside)
    assert "added keys 1, expected 2" in text
    assert "network_cost changed, not listed" in text
    assert "network_clicks listed, did not change" in text


def test_expect_file_can_pin_row_counts(tmp_path):
    result = _diff(tmp_path, [_row(day=1), _row(day=2)], [_row(day=1, cost="9"), _row(day=2, cost="9")])
    ok = {"tables": {"performance_campaign": {"changed_columns": {"network_cost": 2}}}}
    assert td.check_expectations(result, ok) == []
    bad = {"tables": {"performance_campaign": {"changed_columns": {"network_cost": 1}}}}
    assert td.check_expectations(result, bad) != []


def test_unlisted_table_with_differences_is_outside(tmp_path):
    result = _diff(tmp_path, [_row()], [_row(clicks=4)])
    assert td.check_expectations(result, {"tables": {}}) != []


def test_main_exit_codes_and_json(tmp_path, capsys):
    a = _db(tmp_path / "a.duckdb", [_row()])
    b = _db(tmp_path / "b.duckdb", [_row()])
    assert td.main(["diff", str(a), str(b)]) == 0
    capsys.readouterr()
    c = _db(tmp_path / "c.duckdb", [_row(clicks=9)])
    assert td.main(["diff", str(a), str(c), "--json"]) == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["identical"] is False
    assert payload["tables"]["performance_campaign"]["changed_columns"]["network_clicks"]["rows"] == 1
    expect = tmp_path / "expect.json"
    expect.write_text(json.dumps({"tables": {"performance_campaign": {"changed_columns": ["network_clicks"]}}}))
    assert td.main(["diff", str(a), str(c), "--expect", str(expect)]) == 0
    out = capsys.readouterr().out
    assert "network_clicks" in out
    assert "PASS" in out


def test_main_prints_a_short_table(tmp_path, capsys):
    a = _db(tmp_path / "a.duckdb", [_row()])
    b = _db(tmp_path / "b.duckdb", [_row(cost="2.25"), _row(day=5)])
    assert td.main(["diff", str(a), str(b)]) == 1
    out = capsys.readouterr().out
    assert "performance_campaign" in out
    assert "network_cost" in out
    assert "DIFFERENT" in out


class FakeReader:
    """Stand-in for BigQuery: a schema and rows per table, as the client returns them."""

    def __init__(self, tables):
        self.tables = tables
        self.reads = []

    def schema(self, dataset, table):
        return self.tables[table]["schema"]

    def rows(self, dataset, table):
        self.reads.append((dataset, table))
        return iter(self.tables[table]["rows"])

    def describe(self, dataset):
        return f"fake:{dataset}"


def _fake_tables():
    schema = [
        ("click_date", "DATE", "NULLABLE"),
        ("campaign_id", "INTEGER", "NULLABLE"),
        ("click_day_cost", "NUMERIC", "NULLABLE"),
        ("cohorted_value", "FLOAT", "NULLABLE"),
        ("is_window_rung", "BOOLEAN", "NULLABLE"),
        ("observed_through", "TIMESTAMP", "NULLABLE"),
        ("reasons", "STRING", "REPEATED"),
        ("run_id", "STRING", "NULLABLE"),
    ]
    rows = [
        {"click_date": date(2026, 1, 1), "campaign_id": 1, "click_day_cost": Decimal("12.345678901"),
         "cohorted_value": 0.1, "is_window_rung": True,
         "observed_through": datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc),
         "reasons": ["a", "b"], "run_id": "r1"},
        {"click_date": date(2026, 1, 2), "campaign_id": 1, "click_day_cost": None,
         "cohorted_value": None, "is_window_rung": None, "observed_through": None,
         "reasons": [], "run_id": "r1"},
    ]
    return {"cohort_campaign": {"schema": schema, "rows": rows}}


def test_snapshot_writes_typed_tables_that_diff_as_identical(tmp_path):
    reader = FakeReader(_fake_tables())
    out_a = td.snapshot(reader, "ds_a", ["cohort_campaign"], tmp_path / "snap_a")
    out_b = td.snapshot(reader, "ds_b", ["cohort_campaign"], tmp_path / "snap_b")
    assert reader.reads == [("ds_a", "cohort_campaign"), ("ds_b", "cohort_campaign")]
    with duckdb.connect(str(out_a), read_only=True) as con:
        types = dict(con.execute(
            "SELECT column_name, data_type FROM duckdb_columns() WHERE table_name = 'cohort_campaign'"
        ).fetchall())
        assert types["click_day_cost"] == "DECIMAL(38,9)"
        assert types["reasons"] == "VARCHAR[]"
        assert types["observed_through"] == "TIMESTAMP"
        cost, reasons, seen = con.execute(
            "SELECT click_day_cost, reasons, observed_through FROM cohort_campaign WHERE campaign_id = 1"
            " AND click_date = DATE '2026-01-01'"
        ).fetchone()
        assert cost == Decimal("12.345678901")
        assert reasons == ["a", "b"]
        assert seen == datetime(2026, 1, 2, 3, 4, 5)
        meta = con.execute("SELECT table_name, source, row_count FROM _snapshot_meta").fetchall()
        assert meta == [("cohort_campaign", "fake:ds_a", 2)]
    result = td.diff_snapshots(tmp_path / "snap_a", tmp_path / "snap_b")
    assert result["identical"] is True
    assert "_snapshot_meta" not in result["tables"]


def test_snapshot_of_an_empty_table(tmp_path):
    tables = _fake_tables()
    tables["cohort_campaign"]["rows"] = []
    out = td.snapshot(FakeReader(tables), "ds", ["cohort_campaign"], tmp_path / "snap")
    with duckdb.connect(str(out), read_only=True) as con:
        assert con.execute("SELECT COUNT(*) FROM cohort_campaign").fetchone() == (0,)


def test_default_table_lists():
    assert td.PUBLISHED_TABLES == (
        "performance_campaign", "performance_asset_group", "performance_asset",
        "asset_performance", "campaign_truth", "cohort_campaign",
        "cohort_asset_group", "cohort_asset", "placements", "search_terms", "countries",
        "products", "product_groups", "asset_approvals",
    )
    assert "mart_cohort_asset" in td.mart_tables()
    assert td.key_for("mart_cohort_campaign", ["click_date", "account_id", "campaign_id",
                                                "ad_network_type", "metric_basis", "conversion_action_id",
                                                "cohort_day", "is_window_rung", "cohort_counting"]) == [
        "click_date", "account_id", "campaign_id", "ad_network_type", "metric_basis",
        "conversion_action_id", "cohort_day", "is_window_rung", "cohort_counting"]


def test_snapshot_cli_needs_a_project(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("PMAX_CONFIG", raising=False)
    assert td.main(["snapshot", "--out", str(tmp_path / "s")]) == 2
    assert "project" in capsys.readouterr().err


def test_the_breakdown_tables_and_their_marts_share_one_key():
    """A snapshot of the fourteen tables is one command, and a breakdown mart
    is compared on the key of the table it publishes."""
    assert len(td.PUBLISHED_TABLES) == 14
    assert all(table in td.KEYS for table in td.PUBLISHED_TABLES)
    columns = ["date", "account_id", "campaign_id", "asset_group_id", "ad_network_type",
               "listing_group_filter_id", "listing_group_type", "listing_source", "node_scope",
               "cost"]
    assert td.key_for("mart_product_group", columns) == td.key_for("product_groups", columns) == [
        "date", "account_id", "campaign_id", "asset_group_id", "ad_network_type",
        "listing_group_filter_id", "listing_group_type", "listing_source"]
    assert {"mart_placement", "mart_search_term", "mart_country", "mart_product",
            "mart_product_group", "mart_asset_approvals"} <= set(td.mart_tables())
    assert td.key_for("mart_asset_approvals", ["snapshot_date", "account_id", "campaign_id",
                                               "asset_group_id", "asset_id", "field_type"]) == [
        "snapshot_date", "account_id", "campaign_id", "asset_group_id", "asset_id", "field_type"]


def test_the_counts_in_help_and_docs_follow_the_code():
    import re

    words = {7: "seven", 8: "eight", 14: "fourteen"}
    published = words[len(td.PUBLISHED_TABLES)]
    snap = next(action for action in td.build_parser()._subparsers._group_actions[0].choices["snapshot"]._actions
                if "--tables" in action.option_strings)
    assert f"the {published} published tables" in snap.help
    operations = (PRODUCT / "docs" / "operations.md").read_text()
    assert f"`snapshot` copies the {published} published tables" in operations
    views = words[len(list((PRODUCT / "src" / "pmax_pack" / "sql" / "views").glob("v_int_entities_*.sql")))]
    model = " ".join((PRODUCT / "docs" / "data-model.md").read_text().split())
    assert f"{views.capitalize()} internal helper views in" in model
    assert f"The {views} `v_int_entities_*` helper views" in model
    assert not re.search(r"\b(?:Seven|seven) (?:internal helper|`v_int_entities_\*` helper) views", model)
