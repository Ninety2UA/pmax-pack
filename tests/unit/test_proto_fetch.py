"""Real v25 protobuf rows through gaarf's own fetch and parse.

The extraction pins hand the extractor parsed dictionaries, so they cannot see
the overlay. Here the API client streams GoogleAdsRow messages and the unpatched
AdsReportFetcher parses them with the overlay the extractor patches in, for each
composite field and each absent-message case.
"""
from __future__ import annotations

import re
from datetime import date, datetime, timezone
from types import SimpleNamespace
from typing import Any, Callable

import pytest
from gaarf.api_clients import BaseClient, GoogleAdsApiClient
from gaarf.report_fetcher import AdsReportFetcher
from google.ads.googleads.v25.services.types.google_ads_service import GoogleAdsRow

from pmax_pack.extract import ExtractionContractError, extract_accounts

ACCOUNT = "1234567890"
NOW = datetime(2026, 8, 26, 12, 0, 0, tzinfo=timezone.utc)
DAY = date(2026, 8, 26)


class ProtoAdsClient(GoogleAdsApiClient):
    """A v25 client whose stream answers the GoogleAdsRow messages ``answer``
    gives for a query's GAQL text, in one batch."""

    def __init__(self, answer: Callable[[str], list[GoogleAdsRow]]):
        BaseClient.__init__(self, "v25")
        self.answer = answer

    def get_response(self, entity_id: str, query_text: str, **kwargs: Any):
        return [SimpleNamespace(results=self.answer(query_text), query_resource_consumption=0)]


def _extract(resource: str, rows: list[GoogleAdsRow]) -> dict:
    """Family D through the real fetcher: the query ``FROM resource`` answers
    ``rows``, every other query nothing."""
    def answer(query_text: str) -> list[GoogleAdsRow]:
        return rows if re.search(rf"FROM\s+{resource}\b", query_text) else []

    staging: dict = {}
    extract_accounts(
        fetcher=AdsReportFetcher(api_client=ProtoAdsClient(answer)), accounts=[ACCOUNT],
        window_start=date(2026, 8, 1), window_end=DAY, run_id="run-1", loaded_at=NOW,
        staging=staging, families=("D",), snapshot_date=DAY,
    )
    return staging


def _landed(staging: dict, table: str) -> list[dict]:
    rows = list(staging[(table, DAY)])
    for spool in staging.values():
        spool.close()
    return rows


def _row(**fields: Any) -> GoogleAdsRow:
    return GoogleAdsRow(customer={"id": int(ACCOUNT)}, **fields)


def test_asset_automation_settings_land_from_the_proto():
    row = _row(campaign={"id": 5, "asset_automation_settings": [
        {"asset_automation_type": "TEXT_ASSET_AUTOMATION", "asset_automation_status": "OPTED_IN"},
    ]})
    [landed] = _landed(_extract("campaign", [row]), "entities_campaign")
    assert landed["asset_automation_settings"] == [
        {"asset_automation_type": "TEXT_ASSET_AUTOMATION", "asset_automation_status": "OPTED_IN"},
    ]


def test_ad_strength_action_items_land_from_the_proto():
    row = _row(campaign={"id": 5}, asset_group={"id": 9, "asset_coverage": {
        "ad_strength_action_items": [{"action_item_type": "ADD_ASSET"}],
    }})
    [landed] = _landed(_extract("asset_group", [row]), "entities_asset_group")
    [item] = landed["ad_strength_action_items"]
    assert item["action_item_type"] == "ADD_ASSET"


def _link(entries: list[dict]) -> GoogleAdsRow:
    return _row(
        campaign={"id": 5}, asset_group={"id": 9}, asset={"id": 7, "name": "", "type_": "TEXT"},
        asset_group_asset={"field_type": "HEADLINE", "policy_summary": {
            "approval_status": "APPROVED_LIMITED", "review_status": "REVIEWED",
            "policy_topic_entries": entries,
        }},
    )


def test_policy_topic_entries_land_from_the_proto_with_an_explicit_empty_topic_kept():
    row = _link([{"topic": "TRADEMARKS", "type_": "LIMITED"}, {"topic": "", "type_": "LIMITED"}])
    [landed] = _landed(_extract("asset_group_asset", [row]), "entities_asset_group_asset")
    assert landed["policy_topic_entries"] == [
        {"topic": "TRADEMARKS", "type": "LIMITED"}, {"topic": "", "type": "LIMITED"},
    ]
    assert (landed["policy_approval_status"], landed["policy_summary_collected"]) == (
        "APPROVED_LIMITED", True)


def test_a_policy_entry_without_a_topic_stops_the_run():
    """An absent topic is not an empty one: the pair cannot be shown as Google
    sent it, so the run stops instead of storing an empty text."""
    row = _link([{"type_": "LIMITED"}, {"topic": "", "type_": "LIMITED"}])
    with pytest.raises(Exception, match="an entry of policy_topic_entries without topic"):
        _extract("asset_group_asset", [row])


def test_a_listing_group_path_lands_from_the_proto():
    row = _row(campaign={"id": 5}, asset_group={"id": 9}, asset_group_listing_group_filter={
        "id": 11, "type_": "UNIT_INCLUDED", "listing_source": "SHOPPING",
        "path": {"dimensions": [{"product_brand": {"value": "acme"}}]},
    })
    [landed] = _landed(_extract("asset_group_listing_group_filter", [row]),
                       "entities_listing_group_filter")
    assert [(d["dimension"], d["value"]) for d in landed["path_dimensions"]] == [
        ("PRODUCT_BRAND", "acme")]
    assert (landed["asset_group_id"], landed["listing_group_filter_id"]) == (9, 11)


def test_an_id_of_a_message_google_did_not_send_lands_null_not_zero():
    """The group id has no presence bit; without the asset group message its
    0 is a default, so it lands NULL. A sent message keeps an explicit 0."""
    absent = _row(campaign={"id": 5}, asset_group_listing_group_filter={
        "id": 11, "type_": "UNIT_INCLUDED", "listing_source": "SHOPPING"})
    zero = _row(campaign={"id": 5}, asset_group={"id": 0, "name": "g"},
                asset_group_listing_group_filter={
                    "id": 12, "type_": "UNIT_INCLUDED", "listing_source": "SHOPPING"})
    landed = _landed(_extract("asset_group_listing_group_filter", [absent, zero]),
                     "entities_listing_group_filter")
    assert [(r["listing_group_filter_id"], r["asset_group_id"]) for r in landed] == [
        (11, None), (12, 0)]


def test_a_product_group_row_without_its_asset_group_stops_the_run():
    """The product group breakdown requires the group id: a row of a unit
    whose asset group message Google did not send is refused, not stored
    under group 0."""
    from pmax_pack.ads_client import fetch_family
    from pmax_pack.extract import CONTRACTS, contract_rows, load_query

    row = _row(
        campaign={"id": 5}, segments={"date": "2026-08-20", "ad_network_type": "SEARCH"},
        asset_group_listing_group_filter={"id": 11, "type_": "UNIT_INCLUDED",
                                          "listing_source": "SHOPPING"},
        metrics={"impressions": 3},
    )
    contract = CONTRACTS["breakdown_product_group"]
    report = fetch_family(
        AdsReportFetcher(api_client=ProtoAdsClient(lambda _: [row])),
        load_query("breakdown_product_group"), ACCOUNT,
        {"start_date": "2026-08-01", "end_date": "2026-08-25"}, overlay=contract.overlay(),
    )
    with pytest.raises(ExtractionContractError, match="row without asset_group_id"):
        list(contract_rows(report, "breakdown_product_group", contract, account=ACCOUNT,
                           run_id="run-1", loaded_at=NOW, query_hash="h",
                           chunk=(date(2026, 8, 1), date(2026, 8, 25))))


def test_a_link_without_its_asset_group_stops_the_run_and_an_explicit_zero_does_not():
    """A link row Google sent without its asset group message would read the
    group id as the default 0. It stops the run, while a link whose asset
    group message Google sent with an explicit 0 lands with 0."""
    absent = _row(campaign={"id": 5}, asset={"id": 7, "type_": "TEXT"},
                  asset_group_asset={"field_type": "HEADLINE"})
    with pytest.raises(Exception, match="entities_asset_group_asset: row without asset_group_id"):
        _extract("asset_group_asset", [absent])
    zero = _row(campaign={"id": 5}, asset_group={"id": 0}, asset={"id": 7, "type_": "TEXT"},
                asset_group_asset={"field_type": "HEADLINE"})
    [landed] = _landed(_extract("asset_group_asset", [zero]), "entities_asset_group_asset")
    assert (landed["campaign_id"], landed["asset_group_id"], landed["asset_id"]) == (5, 0, 7)


def test_a_product_group_row_without_its_asset_group_stops_the_landing():
    """The same refusal through the production landing entry point, which
    looks up the contract's overlay itself."""
    from fakes import TableKeepingBQ

    from pmax_pack.extract import land_breakdowns

    row = _row(
        campaign={"id": 5}, segments={"date": "2026-08-20", "ad_network_type": "SEARCH"},
        asset_group_listing_group_filter={"id": 11, "type_": "UNIT_INCLUDED",
                                          "listing_source": "SHOPPING"},
        metrics={"impressions": 3},
    )

    def answer(query_text: str) -> list[GoogleAdsRow]:
        return [row] if re.search(r"FROM\s+asset_group_product_group_view\b", query_text) else []

    with pytest.raises(Exception, match="breakdown_product_group row without asset_group_id"):
        land_breakdowns(
            fetcher=AdsReportFetcher(api_client=ProtoAdsClient(answer)), client=TableKeepingBQ(),
            accounts=[ACCOUNT], window_start=date(2026, 8, 20), window_end=date(2026, 8, 20),
            run_id="run-1", loaded_at=NOW, project="p", dataset="raw", now_fn=lambda: NOW,
            tables=["breakdown_product_group"], workers=1,
        )


def test_a_split_answer_naming_a_column_twice_stops_before_the_marker_is_set():
    """gaarf keys a row by alias: an answer that names a policy column twice
    would keep the second value and mark the row collected."""
    from gaarf.report import GaarfReport

    from fakes import full_answer_row
    from pmax_pack.extract import load_query

    row = full_answer_row("entities_asset_group_asset", ACCOUNT, "2026-08-26")
    names = [*row, "policy_approval_status"]

    class Fetcher:
        def fetch(self, query, **kwargs):
            if query == load_query("entities_asset_group_asset"):
                return GaarfReport(results=[[*row.values(), "DISAPPROVED"]], column_names=names)
            return GaarfReport(results=[], column_names=["account_id"])

    with pytest.raises(Exception, match="column\\(s\\) policy_approval_status named twice"):
        extract_accounts(fetcher=Fetcher(), accounts=[ACCOUNT], window_start=DAY, window_end=DAY,
                         run_id="run-1", loaded_at=NOW, staging={}, families=("D",),
                         snapshot_date=DAY)
