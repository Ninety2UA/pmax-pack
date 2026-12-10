"""Offline fixture parity harness, kept under tests/ so it stays out of the wheel.

Fixture parity renders production score SQL plus a documented DuckDB rendering
of the byte-pinned reference chain from committed synthetic inputs, and never
constructs a credential or reads pmax_marts. ``run_fixture_parity_bq`` runs
the same fixtures through BigQuery scratch; its one caller is the operator's
query quota measurement in deploy/iam.md, run by hand with ADC.
Live parity (``pmax-pack parity --source live``) stays in pmax_pack.parity.
"""
from __future__ import annotations

import json
from datetime import date
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Mapping, Sequence

import pmax_pack
from pmax_pack.config import DEFAULT_TOLERANCE_PARITY
from pmax_pack.labels import job_labels
from pmax_pack.parity import (
    GOOGLE_BQ_CHAIN,
    GOOGLE_GAQL_TABLES,
    REFERENCE_ROOT,
    ParityError,
    ParityResult,
    _INPUT_COLUMNS,
    _ensure_scratch_dataset,
    _live_score_rows,
    cleanup_scratch,
    compare_scores,
    execute_google_chain_live,
    rewrite_reference_bq,
)

FIXTURE_ROOT = Path(__file__).parent / "fixtures" / "parity"
MANIFEST_PATH = Path(pmax_pack.__file__).parent / "manifest.yaml"

REQUIRED_RULE_BRANCHES = frozenset(
    {
        "campaign.url.opted_out",
        "campaign.url.opted_in",
        "campaign.url.unknown",
        "campaign.audience.present",
        "campaign.audience.absent",
        "campaign.sitelinks.below_4",
        "campaign.sitelinks.at_4",
        "campaign.geo.both_presence_or_interest",
        "campaign.geo.mixed",
        "campaign.geo.neither_presence_or_interest",
        "asset_group.video.below_3",
        "asset_group.video.at_3",
        "asset_group.text.descriptions.below_4",
        "asset_group.text.descriptions.at_4",
        "asset_group.text.headlines.below_11",
        "asset_group.text.headlines.at_11",
        "asset_group.text.long_headlines.below_2",
        "asset_group.text.long_headlines.at_2",
        "asset_group.image.landscape.below_4",
        "asset_group.image.landscape.at_4",
        "asset_group.image.square.below_4",
        "asset_group.image.square.at_4",
        "asset_group.image.portrait.below_4",
        "asset_group.image.portrait.at_4",
        "asset_group.image.square_logo.absent",
        "asset_group.image.square_logo.present",
        "asset_group.image.landscape_logo.absent",
        "asset_group.image.landscape_logo.present",
        "asset_group.ad_strength.UNSPECIFIED",
        "asset_group.ad_strength.UNKNOWN",
        "asset_group.ad_strength.PENDING",
        "asset_group.ad_strength.NO_ADS",
        "asset_group.ad_strength.POOR",
        "asset_group.ad_strength.AVERAGE",
        "asset_group.ad_strength.GOOD",
        "asset_group.ad_strength.EXCELLENT",
    }
)


_DUCK_TYPE = {
    "DATE": "DATE",
    "INT64": "BIGINT",
    "STRING": "VARCHAR",
    "FLOAT64": "DOUBLE",
    "BOOL": "BOOLEAN",
}


def _create_fixture_table(
    connection: Any,
    schema: str | None,
    name: str,
    columns: Sequence[tuple[str, str]],
    rows: Sequence[Mapping[str, Any]],
) -> None:
    target = f'"{schema}"."{name}"' if schema else f'"{name}"'
    definition = ", ".join(
        f'"{column}" {_DUCK_TYPE.get(kind, kind)}' for column, kind in columns
    )
    connection.execute(f"CREATE TABLE {target} ({definition})")
    if not rows:
        return
    placeholders = ", ".join("?" for _ in columns)
    names = [column for column, _kind in columns]
    connection.executemany(
        f"INSERT INTO {target} VALUES ({placeholders})",
        [tuple(row.get(column) for column in names) for row in rows],
    )


def _fixture_rows(payload: Mapping[str, Any]) -> tuple[
    dict[str, list[dict[str, Any]]], dict[str, list[dict[str, Any]]]
]:
    run_date = date.fromisoformat(str(payload["date"]))
    account = payload["account"]
    account_id = int(account["account_id"])
    account_name = str(account["account_name"])
    google = {name: [] for name in GOOGLE_GAQL_TABLES}
    ours = {
        "mart_entities_campaign": [],
        "mart_entities_asset_group": [],
        "mart_entities_asset": [],
        "mart_entities_asset_group_signal": [],
        "mart_entities_campaign_asset": [],
        "int_entities_customer_asset": [],
    }
    google["ocid_mapping"].append(
        {"customer_id": account_id, "ocid": str(account["ocid"])}
    )
    next_asset = 9000000000
    for index in range(int(payload.get("customer_sitelinks", 0))):
        asset_id = next_asset
        next_asset += 1
        google["customerasset"].append(
            {
                "account_name": account_name,
                "campaign_id": None,
                "account_id": account_id,
                "asset": f"customers/{account_id}/assets/{asset_id}",
                "asset_type": "SITELINK",
                "asset_primary_status": "ELIGIBLE",
                "asset_status": "ENABLED",
            }
        )
        ours["int_entities_customer_asset"].append(
            {
                "snapshot_date": run_date,
                "account_id": account_id,
                "asset_id": asset_id,
                "asset_resource_name": f"customers/{account_id}/assets/{asset_id}",
                "field_type": "SITELINK",
                "status": "ENABLED",
                "primary_status": "ELIGIBLE",
                "primary_status_reasons": [],
            }
        )
    for campaign in payload["campaigns"]:
        campaign_id = int(campaign["campaign_id"])
        campaign_name = str(campaign["campaign_name"])
        campaign_status = str(campaign["status"])
        enabled_campaign = campaign_status == "ENABLED"
        ours["mart_entities_campaign"].append(
            {
                "snapshot_date": run_date,
                "account_id": account_id,
                "campaign_id": campaign_id,
                "campaign_name": campaign_name,
                "status": campaign_status,
                "advertising_channel_type": "PERFORMANCE_MAX",
                "positive_geo_target_type": campaign["positive_geo_target_type"],
                "negative_geo_target_type": campaign["negative_geo_target_type"],
                "url_expansion_opt_out": campaign.get(
                    "ours_url_expansion_opt_out"
                ),
                "inferred_removed": False,
            }
        )
        if enabled_campaign:
            google["campaign_settings"].append(
                {
                    "date": run_date,
                    "account_id": account_id,
                    "account_name": account_name,
                    "campaign_id": campaign_id,
                    "campaign_name": campaign_name,
                    "campaign_status": campaign_status,
                    "url_expansion_opt_out": campaign[
                        "google_url_expansion_opt_out"
                    ],
                    "positive_geo_target_type": campaign[
                        "positive_geo_target_type"
                    ],
                    "negative_geo_target_type": campaign[
                        "negative_geo_target_type"
                    ],
                    "cost": 0,
                    "conversions": 0.0,
                    "conversions_value": 0.0,
                    "all_conversions_value": 0.0,
                }
            )
        for index in range(int(campaign.get("campaign_sitelinks", 0))):
            asset_id = next_asset
            next_asset += 1
            if enabled_campaign:
                google["campaignasset"].append(
                    {
                        "account_name": account_name,
                        "campaign_id": campaign_id,
                        "account_id": account_id,
                        "campaign_name": campaign_name,
                        "campaign_type": "PERFORMANCE_MAX",
                        "campaign_status": campaign_status,
                        "asset_type": "SITELINK",
                    }
                )
            ours["mart_entities_campaign_asset"].append(
                {
                    "snapshot_date": run_date,
                    "account_id": account_id,
                    "campaign_id": campaign_id,
                    "asset_id": asset_id,
                    "field_type": "SITELINK",
                    "inferred_removed": False,
                }
            )
        for group in campaign["asset_groups"]:
            group_id = int(group["asset_group_id"])
            group_status = str(group.get("status", "ENABLED"))
            enabled_group = enabled_campaign and group_status == "ENABLED"
            ours["mart_entities_asset_group"].append(
                {
                    "snapshot_date": run_date,
                    "account_id": account_id,
                    "campaign_id": campaign_id,
                    "asset_group_id": group_id,
                    "asset_group_name": group["asset_group_name"],
                    "status": group_status,
                    "ad_strength": group["ad_strength"],
                    "ad_strength_action_items": group.get("action_items", []),
                    "inferred_removed": False,
                }
            )
            if enabled_group:
                google["assetgroupsummary"].append(
                    {
                        "date": run_date,
                        "asset_group_id": group_id,
                        "asset_group_name": group["asset_group_name"],
                        "asset_group_status": group_status,
                        "campaign_id": campaign_id,
                        "campaign_name": campaign_name,
                        "account_id": account_id,
                        "account_name": account_name,
                        "ad_strength": group["ad_strength"],
                    }
                )
            for audience_index in range(int(group.get("audiences", 0))):
                audience = f"audiences/{group_id}-{audience_index}"
                if enabled_group:
                    google["assetgroupsignal"].append(
                        {
                            "audience_signals": audience,
                            "campaign_id": campaign_id,
                            "asset_group_id": group_id,
                        }
                    )
                ours["mart_entities_asset_group_signal"].append(
                    {
                        "snapshot_date": run_date,
                        "account_id": account_id,
                        "campaign_id": campaign_id,
                        "asset_group_id": group_id,
                        "audience": audience,
                        "inferred_removed": False,
                    }
                )
            for _ in range(int(group.get("search_themes", 0))):
                ours["mart_entities_asset_group_signal"].append(
                    {
                        "snapshot_date": run_date,
                        "account_id": account_id,
                        "campaign_id": campaign_id,
                        "asset_group_id": group_id,
                        "audience": "",
                        "inferred_removed": False,
                    }
                )
            asset_specs = (
                ("HEADLINE", int(group["counts"].get("headline", 0)), "TEXT", 0, 0),
                ("LONG_HEADLINE", int(group["counts"].get("long_headline", 0)), "TEXT", 0, 0),
                ("DESCRIPTION", int(group["counts"].get("description", 0)), "TEXT", 0, 0),
                ("MARKETING_IMAGE", int(group["counts"].get("landscape", 0)), "IMAGE", 628, 1200),
                ("SQUARE_MARKETING_IMAGE", int(group["counts"].get("square", 0)), "IMAGE", 1200, 1200),
                ("PORTRAIT_MARKETING_IMAGE", int(group["counts"].get("portrait", 0)), "IMAGE", 1200, 960),
                ("LOGO", int(group["counts"].get("square_logo", 0)), "IMAGE", 1200, 1200),
                ("LOGO", int(group["counts"].get("landscape_logo", 0)), "IMAGE", 300, 1200),
                ("YOUTUBE_VIDEO", int(group["counts"].get("video", 0)), "YOUTUBE_VIDEO", 0, 0),
            )
            reason_seed = list(group.get("asset_primary_status_reasons", []))
            first_asset = True
            for field_type, count, asset_type, height, width in asset_specs:
                for asset_index in range(count):
                    asset_id = next_asset
                    next_asset += 1
                    text_value = (
                        f"Fixture {field_type} {asset_index}"
                        if asset_type == "TEXT"
                        else None
                    )
                    video_id = (
                        f"video{asset_id}" if asset_type == "YOUTUBE_VIDEO" else None
                    )
                    reasons = reason_seed if first_asset else []
                    first_asset = False
                    if enabled_group:
                        google["assetgroupasset"].append(
                            {
                                "date": run_date,
                                "asset_group_id": group_id,
                                "asset_group_name": group["asset_group_name"],
                                "asset_group_status": group_status,
                                "campaign_id": campaign_id,
                                "campaign_name": campaign_name,
                                "asset_id": asset_id,
                                "account_id": account_id,
                                "account_name": account_name,
                                "asset_type": asset_type,
                                "asset_sub_type": field_type,
                                "image_height": height or None,
                                "image_width": width or None,
                                "text_asset_text": text_value,
                                "video_id": video_id,
                                "video_title": (
                                    f"Fixture video {asset_index}"
                                    if video_id
                                    else None
                                ),
                            }
                        )
                    ours["mart_entities_asset"].append(
                        {
                            "snapshot_date": run_date,
                            "account_id": account_id,
                            "campaign_id": campaign_id,
                            "asset_group_id": group_id,
                            "asset_id": asset_id,
                            "field_type": field_type,
                            "status": "ENABLED",
                            "primary_status_reasons": reasons,
                            "source": "ADVERTISER",
                            "asset_type": asset_type,
                            "text": text_value,
                            "image_height_pixels": height or None,
                            "image_width_pixels": width or None,
                            "video_id": video_id,
                            "inferred_removed": False,
                        }
                    )
    for asset in payload.get("ours_only_assets", []):
        ours["mart_entities_asset"].append(
            {
                "snapshot_date": run_date,
                "account_id": account_id,
                "campaign_id": int(asset["campaign_id"]),
                "asset_group_id": int(asset["asset_group_id"]),
                "asset_id": int(asset["asset_id"]),
                "field_type": str(asset["field_type"]),
                "status": str(asset["status"]),
                "primary_status_reasons": list(
                    asset.get("primary_status_reasons", [])
                ),
                "source": str(asset["source"]),
                "asset_type": str(asset["asset_type"]),
                "text": asset.get("text"),
                "image_height_pixels": asset.get("image_height_pixels"),
                "image_width_pixels": asset.get("image_width_pixels"),
                "video_id": asset.get("video_id"),
                "inferred_removed": False,
            }
        )
    return google, ours


_OUR_FIXTURE_COLUMNS: dict[str, tuple[tuple[str, str], ...]] = {
    "mart_entities_campaign": (
        ("snapshot_date", "DATE"), ("account_id", "INT64"),
        ("campaign_id", "INT64"), ("campaign_name", "STRING"),
        ("status", "STRING"), ("advertising_channel_type", "STRING"),
        ("positive_geo_target_type", "STRING"),
        ("negative_geo_target_type", "STRING"),
        ("url_expansion_opt_out", "BOOL"), ("inferred_removed", "BOOL"),
    ),
    "mart_entities_asset_group": (
        ("snapshot_date", "DATE"), ("account_id", "INT64"),
        ("campaign_id", "INT64"), ("asset_group_id", "INT64"),
        ("asset_group_name", "STRING"), ("status", "STRING"),
        ("ad_strength", "STRING"), ("ad_strength_action_items", "VARCHAR[]"),
        ("inferred_removed", "BOOL"),
    ),
    "mart_entities_asset": (
        ("snapshot_date", "DATE"), ("account_id", "INT64"),
        ("campaign_id", "INT64"), ("asset_group_id", "INT64"),
        ("asset_id", "INT64"), ("field_type", "STRING"),
        ("status", "STRING"), ("primary_status_reasons", "VARCHAR[]"),
        ("source", "STRING"), ("asset_type", "STRING"),
        ("text", "STRING"), ("image_height_pixels", "INT64"),
        ("image_width_pixels", "INT64"), ("video_id", "STRING"),
        ("inferred_removed", "BOOL"),
    ),
    "mart_entities_asset_group_signal": (
        ("snapshot_date", "DATE"), ("account_id", "INT64"),
        ("campaign_id", "INT64"), ("asset_group_id", "INT64"),
        ("audience", "STRING"), ("inferred_removed", "BOOL"),
    ),
    "mart_entities_campaign_asset": (
        ("snapshot_date", "DATE"), ("account_id", "INT64"),
        ("campaign_id", "INT64"), ("asset_id", "INT64"),
        ("field_type", "STRING"), ("inferred_removed", "BOOL"),
    ),
    "int_entities_customer_asset": (
        ("snapshot_date", "DATE"), ("account_id", "INT64"),
        ("asset_id", "INT64"), ("asset_resource_name", "STRING"),
        ("field_type", "STRING"), ("status", "STRING"),
        ("primary_status", "STRING"),
        ("primary_status_reasons", "VARCHAR[]"),
    ),
}


def _render_our_fixture_marts(connection: Any, run_date: date) -> None:
    from sqlglot import exp, parse

    from pmax_pack.runner import load_manifest, render
    from sql.harness import duckdb_sql, render_inputs

    config, ctx = render_inputs(
        as_of=run_date, window_start=None, run_id="fixture-parity", mode="parity",
        accounts=[],
    )
    manifest = load_manifest(MANIFEST_PATH)
    by_name = {step.name: step for step in manifest.steps}
    for name in ("mart_bp_campaign", "mart_bp_asset_group", "mart_bp_extended"):
        rendered = render(by_name[f"build_{name}"], config, ctx)
        # A score mart rebuild is one MERGE ... ON FALSE; its source
        # query is the table content.
        writes = [
            statement
            for statement in parse(rendered, read="bigquery")
            if isinstance(statement, exp.Merge)
        ]
        if len(writes) != 1:
            raise ParityError(f"{name}: expected one rendered MERGE")
        query = writes[0].args["using"].this.sql(dialect="bigquery")
        try:
            statement = duckdb_sql(query, {"as_of": run_date, "run_id": "fixture-parity"})
        except AssertionError as exc:
            raise ParityError(f"{name}: expected one DuckDB SELECT") from exc
        connection.execute(f'CREATE TABLE "{name}" AS {statement}')


def _render_google_fixture_chain(connection: Any, run_date: date) -> None:
    from sqlglot import parse, transpile

    for name in GOOGLE_BQ_CHAIN:
        text = (REFERENCE_ROOT / "bq_queries" / name).read_text(encoding="utf-8")
        text = rewrite_reference_bq(text, run_date)
        text = text.replace("`{bq_dataset}_bq.", "`pmax_ci_scratch_bq.")
        text = text.replace("`{bq_dataset}.", "`pmax_ci_scratch.")
        for statement in parse(text, read="bigquery"):
            rendered = transpile(
                statement.sql(dialect="bigquery"),
                read="bigquery",
                write="duckdb",
            )
            if len(rendered) != 1:
                raise ParityError(f"{name}: non-transpilable statement")
            connection.execute(rendered[0])


def _duck_rows(connection: Any, sql: str) -> list[dict[str, Any]]:
    cursor = connection.execute(sql)
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def _fixture_score_rows(
    connection: Any, run_date: date
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int]:
    suffix = run_date.strftime("%Y%m%d")
    google_campaigns = _duck_rows(
        connection,
        f"""
SELECT 'campaign' AS entity_type, b.account_id, b.campaign_id,
  NULL AS asset_group_id, 'campaign_bp_score' AS metric,
  b.campaign_bp_score AS score, b.campaign_bp_score AS raw_score,
  ROUND((
    cd.audience_signals_score
    + IF(cd.missing_sitelinks = 0, 1.0, cd.missing_sitelinks / 4.0)
    + CASE
        WHEN cd.positive_geo_target_type_configured_good = 'X'
          AND cd.negative_geo_target_type_configured_good = 'X' THEN 0.0
        WHEN cd.positive_geo_target_type_configured_good = 'Yes'
          AND cd.negative_geo_target_type_configured_good = 'Yes' THEN 1.0
        ELSE 0.5
      END
  ) / 3.0, 2) AS score_without_url
FROM pmax_ci_scratch_bq.campaignbpscore_{suffix} AS b
JOIN pmax_ci_scratch_bq.campaign_data AS cd
  USING (date, account_id, campaign_id)
""",
    )
    google_assets: list[dict[str, Any]] = []
    for row in _duck_rows(
        connection,
        """
SELECT account_id, campaign_id, asset_group_id, video_score, text_score,
  image_score, ROUND((video_score + text_score + image_score) / 3.0, 2)
    AS asset_group_bp_score
FROM pmax_ci_scratch_bq.assetgroupbestpractices
WHERE recommendation_type = 'Recommended'
""",
    ):
        for metric in (
            "video_score",
            "text_score",
            "image_score",
            "asset_group_bp_score",
        ):
            google_assets.append(
                {
                    "entity_type": "asset_group",
                    "account_id": row["account_id"],
                    "campaign_id": row["campaign_id"],
                    "asset_group_id": row["asset_group_id"],
                    "metric": metric,
                    "score": row[metric],
                }
            )
    ours_campaigns = _duck_rows(
        connection,
        """
SELECT 'campaign' AS entity_type, account_id, campaign_id,
  NULL AS asset_group_id, 'campaign_bp_score' AS metric,
  campaign_bp_score AS score, url_expansion_known
FROM mart_bp_campaign
WHERE campaign_status = 'ENABLED'
""",
    )
    ours_assets: list[dict[str, Any]] = []
    for row in _duck_rows(
        connection,
        """
SELECT account_id, campaign_id, asset_group_id, video_score, text_score,
  image_score, asset_group_bp_score
FROM mart_bp_asset_group
WHERE campaign_status = 'ENABLED' AND asset_group_status = 'ENABLED'
""",
    ):
        for metric in (
            "video_score",
            "text_score",
            "image_score",
            "asset_group_bp_score",
        ):
            ours_assets.append(
                {
                    "entity_type": "asset_group",
                    "account_id": row["account_id"],
                    "campaign_id": row["campaign_id"],
                    "asset_group_id": row["asset_group_id"],
                    "metric": metric,
                    "score": row[metric],
                }
            )
    paused = _duck_rows(
        connection,
        """
SELECT
  (SELECT COUNT(*) FROM mart_bp_campaign WHERE campaign_status != 'ENABLED')
  +
  (SELECT COUNT(*) FROM mart_bp_asset_group
    WHERE campaign_status != 'ENABLED' OR asset_group_status != 'ENABLED')
    AS paused_excluded
""",
    )[0]["paused_excluded"]
    return google_campaigns + google_assets, ours_campaigns + ours_assets, int(paused)


def _derive_fixture_coverage(payload: Mapping[str, Any]) -> frozenset[str]:
    """Reconstruct covered branches from eligible ours-side fixture rows."""
    _google, ours = _fixture_rows(payload)
    campaigns = {
        (row["account_id"], row["campaign_id"]): row
        for row in ours["mart_entities_campaign"]
        if row["status"] == "ENABLED"
        and row["advertising_channel_type"] == "PERFORMANCE_MAX"
        and not row["inferred_removed"]
    }
    groups = {
        (row["account_id"], row["campaign_id"], row["asset_group_id"]): row
        for row in ours["mart_entities_asset_group"]
        if row["status"] == "ENABLED"
        and (row["account_id"], row["campaign_id"]) in campaigns
        and not row["inferred_removed"]
    }
    eligible_assets: dict[tuple[int, int, int], list[Mapping[str, Any]]] = {}
    for row in ours["mart_entities_asset"]:
        key = (row["account_id"], row["campaign_id"], row["asset_group_id"])
        if (
            key in groups
            and row["status"] == "ENABLED"
            and row["source"] == "ADVERTISER"
            and not row["inferred_removed"]
        ):
            eligible_assets.setdefault(key, []).append(row)

    signals_by_campaign: dict[tuple[int, int], set[str]] = {}
    for row in ours["mart_entities_asset_group_signal"]:
        group_key = (
            row["account_id"],
            row["campaign_id"],
            row["asset_group_id"],
        )
        if group_key in groups and row["audience"]:
            signals_by_campaign.setdefault(group_key[:2], set()).add(
                str(row["audience"])
            )

    customer_sitelinks: dict[int, int] = {}
    for row in ours["int_entities_customer_asset"]:
        if row["field_type"] == "SITELINK":
            customer_sitelinks[row["account_id"]] = (
                customer_sitelinks.get(row["account_id"], 0) + 1
            )
    campaign_sitelinks: dict[tuple[int, int], int] = {}
    for row in ours["mart_entities_campaign_asset"]:
        key = (row["account_id"], row["campaign_id"])
        if key in campaigns and row["field_type"] == "SITELINK":
            campaign_sitelinks[key] = campaign_sitelinks.get(key, 0) + 1

    covered: set[str] = set()
    for key, campaign in campaigns.items():
        url_value = campaign["url_expansion_opt_out"]
        if url_value is None:
            covered.add("campaign.url.unknown")
        elif url_value:
            covered.add("campaign.url.opted_out")
        else:
            covered.add("campaign.url.opted_in")

        audience_branch = (
            "present" if signals_by_campaign.get(key) else "absent"
        )
        covered.add(f"campaign.audience.{audience_branch}")
        sitelinks = customer_sitelinks.get(key[0], 0) + campaign_sitelinks.get(
            key, 0
        )
        covered.add(
            "campaign.sitelinks.at_4"
            if sitelinks >= 4
            else "campaign.sitelinks.below_4"
        )
        positive_good = (
            campaign["positive_geo_target_type"] == "PRESENCE_OR_INTEREST"
        )
        negative_good = (
            campaign["negative_geo_target_type"] == "PRESENCE_OR_INTEREST"
        )
        if positive_good and negative_good:
            geo_branch = "both_presence_or_interest"
        elif not positive_good and not negative_good:
            geo_branch = "neither_presence_or_interest"
        else:
            geo_branch = "mixed"
        covered.add(f"campaign.geo.{geo_branch}")

    for key, group in groups.items():
        assets = eligible_assets.get(key, [])

        def count_field(field_type: str) -> int:
            return sum(row["field_type"] == field_type for row in assets)

        count_headlines = sum(
            row["field_type"] in {"HEADLINE", "LONG_HEADLINE"}
            for row in assets
        )
        threshold_branches = {
            "asset_group.video": (
                sum(row["asset_type"] == "YOUTUBE_VIDEO" for row in assets),
                3,
            ),
            "asset_group.text.descriptions": (count_field("DESCRIPTION"), 4),
            "asset_group.text.headlines": (count_headlines, 11),
            "asset_group.text.long_headlines": (
                count_field("LONG_HEADLINE"),
                2,
            ),
            "asset_group.image.landscape": (
                count_field("MARKETING_IMAGE"),
                4,
            ),
            "asset_group.image.square": (
                count_field("SQUARE_MARKETING_IMAGE"),
                4,
            ),
            "asset_group.image.portrait": (
                count_field("PORTRAIT_MARKETING_IMAGE"),
                4,
            ),
        }
        for family, (observed, threshold) in threshold_branches.items():
            covered.add(
                f"{family}.at_{threshold}"
                if observed >= threshold
                else f"{family}.below_{threshold}"
            )
        square_logos = sum(
            row["field_type"] == "LOGO"
            and row["image_width_pixels"] == row["image_height_pixels"]
            for row in assets
        )
        landscape_logos = sum(
            row["field_type"] == "LOGO"
            and row["image_height_pixels"] not in (None, 0)
            and round(
                row["image_width_pixels"] / row["image_height_pixels"], 2
            )
            == 4
            for row in assets
        )
        covered.add(
            "asset_group.image.square_logo.present"
            if square_logos
            else "asset_group.image.square_logo.absent"
        )
        covered.add(
            "asset_group.image.landscape_logo.present"
            if landscape_logos
            else "asset_group.image.landscape_logo.absent"
        )
        covered.add(f"asset_group.ad_strength.{group['ad_strength']}")
    return frozenset(covered)


def _assert_fixture_coverage(payload: Mapping[str, Any]) -> None:
    declared = frozenset(str(item) for item in payload.get("coverage", []))
    derived = _derive_fixture_coverage(payload)
    declared_missing = sorted(derived - declared)
    declared_extra = sorted(declared - derived)
    missing = sorted(REQUIRED_RULE_BRANCHES - derived)
    extra = sorted(derived - REQUIRED_RULE_BRANCHES)
    if declared_missing or declared_extra or missing or extra:
        raise ParityError(
            "fixture coverage drift: "
            f"declared_missing={declared_missing}, "
            f"declared_extra={declared_extra}, missing={missing}, extra={extra}"
        )


def _assert_known_scores(connection: Any, expected_path: Path) -> None:
    expected = json.loads(expected_path.read_text(encoding="utf-8"))
    campaigns = {
        str(row["campaign_id"]): Decimal(str(row["campaign_bp_score"]))
        for row in _duck_rows(connection, "SELECT * FROM mart_bp_campaign")
    }
    assets = {
        str(row["asset_group_id"]): {
            key: Decimal(str(row[key]))
            for key in (
                "video_score",
                "text_score",
                "image_score",
                "asset_group_bp_score",
            )
        }
        for row in _duck_rows(connection, "SELECT * FROM mart_bp_asset_group")
    }
    expected_campaigns = {
        key: Decimal(str(value)) for key, value in expected["campaigns"].items()
    }
    expected_assets = {
        key: {metric: Decimal(str(value)) for metric, value in scores.items()}
        for key, scores in expected["asset_groups"].items()
    }
    if campaigns != expected_campaigns or assets != expected_assets:
        raise ParityError(
            f"known score table drift: campaigns={campaigns}, asset_groups={assets}"
        )


def build_fixture_connection(fixture_root: Path = FIXTURE_ROOT) -> Any:
    """Materialize both fixture score surfaces and return the DuckDB handle."""
    import duckdb

    payload = json.loads((fixture_root / "source.json").read_text(encoding="utf-8"))
    _assert_fixture_coverage(payload)
    run_date = date.fromisoformat(str(payload["date"]))
    google, ours = _fixture_rows(payload)
    connection = duckdb.connect()
    connection.execute("CREATE SCHEMA pmax_ci_scratch")
    connection.execute("CREATE SCHEMA pmax_ci_scratch_bq")
    for name in GOOGLE_GAQL_TABLES:
        _create_fixture_table(
            connection,
            "pmax_ci_scratch",
            name,
            _INPUT_COLUMNS[name],
            google[name],
        )
    for name, rows in ours.items():
        _create_fixture_table(
            connection,
            None,
            name,
            _OUR_FIXTURE_COLUMNS[name],
            rows,
        )
    _render_google_fixture_chain(connection, run_date)
    _render_our_fixture_marts(connection, run_date)
    _assert_known_scores(connection, fixture_root / "expected.json")
    return connection


def _bigquery_schema(columns: Sequence[tuple[str, str]]) -> list[Any]:
    from google.cloud.bigquery import SchemaField

    schema = []
    for name, kind in columns:
        if kind == "VARCHAR[]":
            schema.append(SchemaField(name, "STRING", mode="REPEATED"))
        else:
            schema.append(SchemaField(name, kind))
    return schema


def _run_our_fixture_chain_bq(
    client: Any,
    *,
    project: str,
    dataset: str,
    run_date: date,
    created_tables: set[str] | None = None,
) -> None:
    from google.cloud import bigquery

    from pmax_pack.config import Datasets, Tolerances
    from pmax_pack.pipeline import RunContext
    from pmax_pack.runner import load_manifest, render

    config = SimpleNamespace(
        deployment=SimpleNamespace(project=project),
        datasets=Datasets(marts=dataset),
        cohort_days=[1, 7, 30],
        reporting_window_days=90,
        storage="window",
        tolerances=Tolerances(),
    )
    ctx = RunContext(
        run_id="fixture-parity-bq",
        mode="parity",
        as_of=run_date,
        accounts_configured=[],
        accounts_resolved=[],
        image_digest="sha256:fixture",
        credential_fingerprint="fixture",
        checkpoint_hash="fixture",
        window_start=run_date,
        window_end=run_date,
        timezone="UTC",
        dry_run=False,
    )
    manifest = load_manifest(MANIFEST_PATH)
    by_name = {step.name: step for step in manifest.steps}
    # Each score table is created by its ddl step, then filled by its build step.
    chain = tuple(
        step
        for table in ("mart_bp_campaign", "mart_bp_asset_group", "mart_bp_extended")
        for step in (table, f"build_{table}")
    )
    # Parity never publishes; refuse before the first query so the chain
    # is all-or-nothing rather than failing after earlier steps ran in scratch.
    for name in chain:
        if by_name[name].target_dataset != "marts":
            raise ValueError(
                f"parity never publishes: step {name} targets "
                f"{by_name[name].target_dataset}"
            )
    for name in chain:
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("as_of", "DATE", run_date),
                bigquery.ScalarQueryParameter(
                    "run_id", "STRING", "fixture-parity-bq"
                ),
            ],
            maximum_bytes_billed=10 * 1024 * 1024 * 1024,
        )
        client.query(render(by_name[name], config, ctx), job_config=job_config).result()
        if created_tables is not None and by_name[name].kind == "ddl":
            created_tables.add(name)


def run_fixture_parity_bq(
    *,
    bq_client: Any,
    project: str,
    fixture_root: Path = FIXTURE_ROOT,
    input_dataset: str = "pmax_ci_scratch",
    output_dataset: str = "pmax_ci_scratch_bq",
    tolerance: float | Decimal = DEFAULT_TOLERANCE_PARITY,
    created_tables: dict[str, set[str]] | None = None,
) -> ParityResult:
    """Run committed fixtures against the operator's BigQuery scratch only."""
    # This fixed-name path has no in-process serialization. The quota procedure
    # in deploy/iam.md forbids a concurrent fixture invocation, so no second run
    # clobbers pmax_ci_scratch or pmax_ci_scratch_bq. The ladder no longer
    # creates these datasets; _ensure_scratch_dataset creates them on demand.
    from pmax_pack.loader import load_rows

    payload = json.loads((fixture_root / "source.json").read_text(encoding="utf-8"))
    _assert_fixture_coverage(payload)
    run_date = date.fromisoformat(str(payload["date"]))
    account = int(payload["account"]["account_id"])
    google, ours = _fixture_rows(payload)
    primary_error: BaseException | None = None
    caller_owns_cleanup = created_tables is not None
    if created_tables is None:
        created_tables = {}
    created_tables.setdefault(input_dataset, set())
    created_tables.setdefault(output_dataset, set())
    try:
        _ensure_scratch_dataset(bq_client, project, input_dataset)
        _ensure_scratch_dataset(bq_client, project, output_dataset)
        for name in GOOGLE_GAQL_TABLES:
            load_rows(
                bq_client,
                f"{project}.{input_dataset}.{name}",
                google[name],
                _bigquery_schema(_INPUT_COLUMNS[name]),
                run_date,
                "WRITE_TRUNCATE",
            )
            created_tables[input_dataset].add(name)
        for name, rows in ours.items():
            load_rows(
                bq_client,
                f"{project}.{input_dataset}.{name}",
                rows,
                _bigquery_schema(_OUR_FIXTURE_COLUMNS[name]),
                run_date,
                "WRITE_TRUNCATE",
                partition_field="snapshot_date",
            )
            created_tables[input_dataset].add(name)
        execute_google_chain_live(
            bq_client=bq_client,
            project=project,
            input_dataset=input_dataset,
            output_dataset=output_dataset,
            run_date=run_date,
            created_tables=created_tables[output_dataset],
        )
        _run_our_fixture_chain_bq(
            bq_client,
            project=project,
            dataset=input_dataset,
            run_date=run_date,
            created_tables=created_tables[input_dataset],
        )
        google_rows, our_rows, paused = _live_score_rows(
            bq_client,
            project=project,
            marts_dataset=input_dataset,
            google_dataset=output_dataset,
            account=account,
            run_date=run_date,
            labels=job_labels("fixture-parity-bq", "ci", "parity"),
        )
        return compare_scores(
            google_rows,
            our_rows,
            tolerance=tolerance,
            paused_excluded=paused,
        )
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        if not caller_owns_cleanup:
            try:
                cleanup_scratch(bq_client, project, created_tables)
            except Exception:
                if primary_error is None:
                    raise


def run_fixture_parity(
    *,
    fixture_root: Path = FIXTURE_ROOT,
    seeded_mismatch: bool = False,
    tolerance: float | Decimal = DEFAULT_TOLERANCE_PARITY,
) -> ParityResult:
    """Run both score chains offline from committed synthetic fixtures."""
    payload = json.loads((fixture_root / "source.json").read_text(encoding="utf-8"))
    run_date = date.fromisoformat(str(payload["date"]))
    connection = build_fixture_connection(fixture_root)
    google_rows, our_rows, paused = _fixture_score_rows(connection, run_date)
    if seeded_mismatch:
        mismatch = json.loads(
            (fixture_root / "seeded_mismatch.json").read_text(encoding="utf-8")
        )
        for row in google_rows:
            if all(row.get(key) == value for key, value in mismatch["match"].items()):
                row["score"] = Decimal(str(row["score"])) + Decimal(
                    str(mismatch["delta"])
                )
                row["raw_score"] = row["score"]
                break
        else:
            raise ParityError("seeded mismatch target was not found")
    return compare_scores(
        google_rows,
        our_rows,
        tolerance=tolerance,
        paused_excluded=paused,
    )
