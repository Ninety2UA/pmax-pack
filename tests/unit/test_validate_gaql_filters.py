"""validate_gaql.py checks the fields after FROM, not only SELECT."""
from __future__ import annotations

import importlib.util
import shutil
from pathlib import Path

import pytest

PRODUCT = Path(__file__).resolve().parents[2]
SCRIPT = PRODUCT / "scripts" / "validate_gaql.py"
QUERY = PRODUCT / "src" / "pmax_pack" / "queries" / "conv_campaign.sql"
FILTER = "campaign.advertising_channel_type = 'PERFORMANCE_MAX'"


def _module():
    spec = importlib.util.spec_from_file_location("validate_gaql", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _errors(tmp_path: Path, replacement: str | None) -> list[str]:
    queries = tmp_path / "queries"
    queries.mkdir()
    target = queries / QUERY.name
    shutil.copy(QUERY, target)
    if replacement is not None:
        text = target.read_text(encoding="utf-8")
        assert FILTER in text
        target.write_text(text.replace(FILTER, replacement), encoding="utf-8")
    return _module().validate_queries(queries, "v25")


def test_real_filter_fields_pass(tmp_path: Path):
    assert _errors(tmp_path, None) == []


def test_unknown_filter_field_fails(tmp_path: Path):
    errors = _errors(tmp_path, "campaign.advertising_channel_tipe = 'PERFORMANCE_MAX'")
    assert any("unknown filter field campaign.advertising_channel_tipe" in e for e in errors), errors


def test_filter_field_from_a_resource_not_joinable_fails(tmp_path: Path):
    errors = _errors(tmp_path, "ad_group.status = 'ENABLED'")
    assert any("filter field ad_group.status is not selectable FROM campaign" in e
               for e in errors), errors


def test_quoted_literals_are_not_read_as_fields(tmp_path: Path):
    assert _errors(tmp_path, FILTER + " AND campaign.name = 'campaign.not_a_field'") == []


def test_comments_after_from_are_not_read_as_fields(tmp_path: Path):
    first, second = tmp_path / "commented", tmp_path / "filtered"
    first.mkdir()
    second.mkdir()
    assert _errors(first, FILTER + "\n  -- ad_group.status is not filtered here") == []
    # The same token outside the comment is still a finding.
    errors = _errors(second, FILTER + " AND ad_group.status = 'ENABLED'")
    assert any("ad_group.status" in e for e in errors), errors


def _rewritten(tmp_path: Path, name: str, old: str, new: str) -> list[str]:
    queries = tmp_path / "queries"
    queries.mkdir()
    source = QUERY.with_name(f"{name}.sql")
    text = source.read_text(encoding="utf-8")
    assert old in text
    (queries / source.name).write_text(text.replace(old, new), encoding="utf-8")
    return _module().validate_queries(queries, "v25")


def test_every_query_in_the_pack_passes_the_contract_checks():
    queries = QUERY.parent
    assert _module().validate_queries(queries, "v25") == []


def test_a_query_without_the_performance_max_filter_fails(tmp_path: Path):
    errors = _rewritten(tmp_path, "conv_campaign", FILTER, "campaign.status = 'ENABLED'")
    assert "conv_campaign.sql: no Performance Max filter" in errors


def test_an_account_level_query_needs_no_performance_max_filter(tmp_path: Path):
    errors = _rewritten(tmp_path, "entities_customer", "customer.manager AS manager",
                        "customer.manager AS manager")
    assert errors == []


def test_a_field_without_an_alias_fails(tmp_path: Path):
    errors = _rewritten(tmp_path, "entities_customer", "customer.manager AS manager",
                        "customer.manager")
    assert any("field without an alias: customer.manager" in e for e in errors), errors


def test_an_alias_that_is_no_raw_column_fails(tmp_path: Path):
    errors = _rewritten(tmp_path, "entities_customer", "customer.manager AS manager",
                        "customer.manager AS is_manager")
    assert any("alias is_manager is no column of entities_customer" in e
               for e in errors), errors


def test_a_declared_unstored_column_passes_and_an_undeclared_one_fails(
    tmp_path: Path, monkeypatch,
):
    from pmax_pack import extract

    first, second = tmp_path / "declared", tmp_path / "undeclared"
    first.mkdir()
    second.mkdir()
    added = ("customer.manager AS manager",
             "customer.manager AS manager,\n  customer.test_account AS test_flag")
    assert any("alias test_flag" in e for e in _rewritten(second, "entities_customer", *added))
    monkeypatch.setitem(extract.CONTRACTS, "entities_customer", extract.ExtractionContract(
        tables=("entities_customer",), unstored=(("test_flag", False),)))
    assert _rewritten(first, "entities_customer", *added) == []


def test_the_placement_view_refuses_any_metric_but_impressions(tmp_path: Path):
    errors = _rewritten(tmp_path, "breakdown_placement", "metrics.impressions AS impressions",
                        "metrics.impressions AS impressions,\n  metrics.clicks AS clicks")
    assert any("metrics.clicks on performance_max_placement_view: Google reports impressions only"
               in e for e in errors), errors


def test_the_search_term_view_refuses_a_keyword_segment(tmp_path: Path):
    errors = _rewritten(tmp_path, "breakdown_search_term",
                        "campaign_search_term_view.search_term AS search_term",
                        "campaign_search_term_view.search_term AS search_term,\n"
                        "  segments.keyword.info.text AS keyword_text")
    assert any("segments.keyword.info.text on campaign_search_term_view: a keyword segment "
               "removes every Performance Max row" in e for e in errors), errors


def test_the_country_list_refuses_a_customer_field(tmp_path: Path):
    errors = _rewritten(tmp_path, "entities_geo_target_country",
                        "geo_target_constant.status AS status",
                        "geo_target_constant.status AS status,\n  customer.id AS account_id")
    assert any("customer.id on geo_target_constant: the country list selects no customer field"
               in e for e in errors), errors


def test_the_product_query_refuses_a_customer_field_beside_the_feed_label(tmp_path: Path):
    errors = _rewritten(tmp_path, "breakdown_product", "campaign.id AS campaign_id",
                        "customer.id AS account_id,\n  campaign.id AS campaign_id")
    assert any("customer.id beside segments.product_feed_label: Google's field page excludes "
               "the pair" in e for e in errors), errors


def test_a_contracted_query_that_leaves_a_stored_column_out_fails(tmp_path: Path):
    errors = _rewritten(tmp_path, "breakdown_search_term", "  metrics.cost_micros AS cost_micros,\n", "")
    assert any("column cost_micros of breakdown_search_term is not selected" in e
               for e in errors), errors


def test_a_contracted_query_that_selects_one_alias_twice_fails(tmp_path: Path):
    errors = _rewritten(tmp_path, "breakdown_search_term", "metrics.cost_micros AS cost_micros",
                        "metrics.cost_micros AS clicks")
    assert any("alias clicks is selected more than once" in e for e in errors), errors
    assert any("column cost_micros of breakdown_search_term is not selected" in e
               for e in errors), errors


def test_a_split_query_that_leaves_a_column_of_either_table_out_fails(tmp_path: Path):
    errors = _rewritten(
        tmp_path, "entities_asset_group_asset",
        "  asset_group_asset.policy_summary.approval_status AS policy_approval_status,\n", "")
    assert any("column policy_approval_status of entities_asset_group_asset, entities_asset"
               " is not selected" in e for e in errors), errors


def test_a_contracted_query_with_two_metric_aliases_exchanged_fails(tmp_path: Path):
    """Each alias is still selected once, so membership alone passes: the
    source of each metric must be its own field."""
    errors = _rewritten(
        tmp_path, "breakdown_search_term",
        "  metrics.clicks AS clicks,\n  metrics.cost_micros AS cost_micros,\n",
        "  metrics.cost_micros AS clicks,\n  metrics.clicks AS cost_micros,\n")
    assert "breakdown_search_term.sql: alias clicks selects metrics.cost_micros, not metrics.clicks" in errors
    assert ("breakdown_search_term.sql: alias cost_micros selects metrics.clicks, not metrics.cost_micros"
            in errors)


def test_a_contracted_metric_under_an_unstored_name_fails(tmp_path: Path):
    errors = _rewritten(tmp_path, "breakdown_search_term", "metrics.conversions AS conversions,",
                        "metrics.conversions AS conversions, metrics.clicks AS search_term,")
    assert any("metrics.clicks is selected as search_term, not clicks" in e for e in errors), errors


@pytest.mark.parametrize("name, owned", [
    ("breakdown_search_term", "run_id"),
    ("breakdown_search_term", "query_hash"),
    ("entities_asset_group_asset", "snapshot_date"),
    ("entities_asset_group_asset", "policy_summary_collected"),
])
def test_a_selection_under_a_column_the_extractor_writes_fails(tmp_path: Path, name: str, owned: str):
    anchor = "SELECT\n"
    errors = _rewritten(tmp_path, name, anchor, f"{anchor}  customer.id AS {owned},\n")
    assert f"{name}.sql: alias {owned} is a column the extractor writes" in errors, errors
