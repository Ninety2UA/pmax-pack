"""Ops table specs for pMax Performance Pack.

TableSpec plus OPS_TABLES live here so ensure_table and the
ledger share one schema. RAW_TABLES is the extension point for families
A-D. OBSERVATION_TABLE is the extension point for the append-only
observation log. Google Ads ids are INT64. Event tables are append-only.
"""
from __future__ import annotations

from dataclasses import dataclass

from google.cloud.bigquery import SchemaField


@dataclass
class TableSpec:
    """Partitioned BigQuery table: schema, partition, and clustering."""

    name: str
    dataset_key: str
    fields: list[SchemaField]
    partition_field: str
    partition_type: str
    clustering_fields: list[str]
    description: str


def _sf(name: str, field_type: str, mode: str = "NULLABLE") -> SchemaField:
    return SchemaField(name, field_type, mode=mode)


def _record(name: str, fields: list[SchemaField], mode: str = "REPEATED") -> SchemaField:
    return SchemaField(name, "RECORD", mode=mode, fields=fields)


RUNS_FIELDS = [
    _sf("run_id", "STRING", "REQUIRED"),
    _sf("event", "STRING", "REQUIRED"),
    _sf("mode", "STRING"),
    _sf("status", "STRING", "REQUIRED"),
    _sf("as_of_date", "DATE"),
    _sf("accounts_configured", "INT64", "REPEATED"),
    _sf("accounts_resolved", "INT64", "REPEATED"),
    _sf("window_start", "DATE"),
    _sf("window_end", "DATE"),
    _sf("image_digest", "STRING"),
    _sf("credential_fingerprint", "STRING"),
    _sf("checkpoint_hash", "STRING"),
    _sf("stage_reached", "STRING"),
    _sf("error", "STRING"),
    _sf("report_uri", "STRING"),
    _sf("event_ts", "TIMESTAMP", "REQUIRED"),
]

STAGES_FIELDS = [
    _sf("run_id", "STRING", "REQUIRED"),
    _sf("stage", "STRING", "REQUIRED"),
    _sf("status", "STRING", "REQUIRED"),
    _sf("account_id", "INT64"),
    _sf("detail", "STRING"),
    _sf("error", "STRING"),
    _sf("event_ts", "TIMESTAMP", "REQUIRED"),
]

LOAD_CHECKPOINTS_FIELDS = [
    _sf("account_id", "INT64", "REQUIRED"),
    _sf("chunk", "STRING", "REQUIRED"),
    _sf("family", "STRING", "REQUIRED"),
    _sf("checkpoint_hash", "STRING", "REQUIRED"),
    _sf("run_id", "STRING"),
    _sf("completed_at", "TIMESTAMP", "REQUIRED"),
]

ASSERTION_RESULTS_FIELDS = [
    _sf("run_id", "STRING", "REQUIRED"),
    _sf("assertion", "STRING", "REQUIRED"),
    _sf("severity", "STRING", "REQUIRED"),
    _sf("passed", "BOOL", "REQUIRED"),
    _sf("observed", "STRING"),
    _sf("expected", "STRING"),
    _sf("detail", "STRING"),
    _sf("event_ts", "TIMESTAMP", "REQUIRED"),
]

SCHEMA_VERSION_FIELDS = [
    _sf("version", "STRING", "REQUIRED"),
    _sf("applied_at", "TIMESTAMP", "REQUIRED"),
    _sf("run_id", "STRING"),
]

FIRST_SNAPSHOT_FIELDS = [
    _sf("account_id", "INT64", "REQUIRED"),
    _sf("first_snapshot_date", "DATE", "REQUIRED"),
    _sf("run_id", "STRING", "REQUIRED"),
    _sf("set_at", "TIMESTAMP", "REQUIRED"),
]

LEASE_EVENTS_FIELDS = [
    _sf("run_id", "STRING", "REQUIRED"),
    _sf("event", "STRING", "REQUIRED"),
    _sf("holder", "STRING"),
    _sf("mode", "STRING"),
    _sf("expires_at", "TIMESTAMP"),
    _sf("generation", "INT64"),
    _sf("prior_run_id", "STRING"),
    _sf("event_ts", "TIMESTAMP", "REQUIRED"),
]

OPS_TABLES: dict[str, TableSpec] = {
    "runs": TableSpec(
        name="runs",
        dataset_key="ops",
        fields=RUNS_FIELDS,
        partition_field="event_ts",
        partition_type="DAY",
        clustering_fields=["run_id"],
        description=(
            "Append-only run events (STARTED, EXITED). State is latest-per-run_id."
        ),
    ),
    "stages": TableSpec(
        name="stages",
        dataset_key="ops",
        fields=STAGES_FIELDS,
        partition_field="event_ts",
        partition_type="DAY",
        clustering_fields=["run_id"],
        description="Append-only per-stage events (STARTED, SUCCESS, FAILED).",
    ),
    "load_checkpoints": TableSpec(
        name="load_checkpoints",
        dataset_key="ops",
        fields=LOAD_CHECKPOINTS_FIELDS,
        partition_field="completed_at",
        partition_type="DAY",
        clustering_fields=["account_id"],
        description=(
            "Completed account-month-family loads keyed by checkpoint hash."
        ),
    ),
    "assertion_results": TableSpec(
        name="assertion_results",
        dataset_key="ops",
        fields=ASSERTION_RESULTS_FIELDS,
        partition_field="event_ts",
        partition_type="DAY",
        clustering_fields=["run_id"],
        description="Hard and soft validation assertion outcomes for a run.",
    ),
    "schema_version": TableSpec(
        name="schema_version",
        dataset_key="ops",
        fields=SCHEMA_VERSION_FIELDS,
        partition_field="applied_at",
        partition_type="DAY",
        clustering_fields=["run_id"],
        description="Applied schema version events.",
    ),
    "first_snapshot": TableSpec(
        name="first_snapshot",
        dataset_key="ops",
        fields=FIRST_SNAPSHOT_FIELDS,
        partition_field="set_at",
        partition_type="DAY",
        clustering_fields=["account_id"],
        description=(
            "Account first_snapshot_date, written once and never updated (KTD4)."
        ),
    ),
    "lease_events": TableSpec(
        name="lease_events",
        dataset_key="ops",
        fields=LEASE_EVENTS_FIELDS,
        partition_field="event_ts",
        partition_type="DAY",
        clustering_fields=["run_id"],
        description=(
            "Append-only lease events (ACQUIRED, RENEWED, RELEASED, "
            "TAKEOVER, SKIPPED)."
        ),
    ),
}

def _meta_fields() -> list[SchemaField]:
    return [
        _sf("run_id", "STRING", "REQUIRED"),
        _sf("loaded_at", "TIMESTAMP", "REQUIRED"),
        _sf("query_hash", "STRING", "REQUIRED"),
    ]


def _volume_metrics() -> list[SchemaField]:
    return [
        _sf("impressions", "INT64"),
        _sf("clicks", "INT64"),
        _sf("cost_micros", "INT64"),
        _sf("conversions", "FLOAT"),
        _sf("conversions_value", "FLOAT"),
        _sf("all_conversions", "FLOAT"),
        _sf("all_conversions_value", "FLOAT"),
    ]


def _conv_metrics() -> list[SchemaField]:
    return [
        _sf("conversions", "FLOAT"),
        _sf("conversions_value", "FLOAT"),
        _sf("all_conversions", "FLOAT"),
        _sf("all_conversions_value", "FLOAT"),
    ]


def _raw_spec(
    name: str,
    fields: list[SchemaField],
    partition_field: str,
    clustering_fields: list[str],
    description: str,
) -> TableSpec:
    return TableSpec(
        name=name,
        dataset_key="raw",
        fields=_meta_fields() + fields,
        partition_field=partition_field,
        partition_type="DAY",
        clustering_fields=clustering_fields,
        description=description,
    )


# Families A-D (partition by date or snapshot_date, cluster account_id,
# campaign_id, then the grain key).
RAW_TABLES: dict[str, TableSpec] = {
    "volume_campaign": _raw_spec(
        "volume_campaign",
        [
            _sf("account_id", "INT64", "REQUIRED"),
            _sf("campaign_id", "INT64", "REQUIRED"),
            _sf("campaign_name", "STRING"),
            _sf("date", "DATE", "REQUIRED"),
            _sf("ad_network_type", "STRING"),
            *_volume_metrics(),
        ],
        "date",
        ["account_id", "campaign_id"],
        "Family A: PMax volume by network at campaign grain.",
    ),
    "volume_asset_group": _raw_spec(
        "volume_asset_group",
        [
            _sf("account_id", "INT64", "REQUIRED"),
            _sf("campaign_id", "INT64", "REQUIRED"),
            _sf("asset_group_id", "INT64", "REQUIRED"),
            _sf("asset_group_name", "STRING"),
            _sf("date", "DATE", "REQUIRED"),
            _sf("ad_network_type", "STRING"),
            *_volume_metrics(),
        ],
        "date",
        ["account_id", "campaign_id", "asset_group_id"],
        "Family A: PMax volume by network at asset-group grain.",
    ),
    "volume_asset": _raw_spec(
        "volume_asset",
        [
            _sf("account_id", "INT64", "REQUIRED"),
            _sf("campaign_id", "INT64", "REQUIRED"),
            _sf("asset_group_id", "INT64"),
            _sf("asset_id", "INT64", "REQUIRED"),
            _sf("field_type", "STRING", "REQUIRED"),
            _sf("date", "DATE", "REQUIRED"),
            _sf("ad_network_type", "STRING"),
            *_volume_metrics(),
        ],
        "date",
        ["account_id", "campaign_id", "asset_id", "field_type"],
        "Family A: PMax volume by network at asset-link grain.",
    ),
    "conv_campaign": _raw_spec(
        "conv_campaign",
        [
            _sf("account_id", "INT64", "REQUIRED"),
            _sf("campaign_id", "INT64", "REQUIRED"),
            _sf("campaign_name", "STRING"),
            _sf("date", "DATE", "REQUIRED"),
            _sf("ad_network_type", "STRING"),
            _sf("conversion_action", "STRING"),
            _sf("conversion_action_name", "STRING"),
            *_conv_metrics(),
        ],
        "date",
        ["account_id", "campaign_id"],
        "Family B: conversion basis by network and action at campaign grain.",
    ),
    "conv_asset_group": _raw_spec(
        "conv_asset_group",
        [
            _sf("account_id", "INT64", "REQUIRED"),
            _sf("campaign_id", "INT64", "REQUIRED"),
            _sf("asset_group_id", "INT64", "REQUIRED"),
            _sf("asset_group_name", "STRING"),
            _sf("date", "DATE", "REQUIRED"),
            _sf("ad_network_type", "STRING"),
            _sf("conversion_action", "STRING"),
            _sf("conversion_action_name", "STRING"),
            *_conv_metrics(),
        ],
        "date",
        ["account_id", "campaign_id", "asset_group_id"],
        "Family B: conversion basis by network and action at asset-group grain.",
    ),
    "conv_asset": _raw_spec(
        "conv_asset",
        [
            _sf("account_id", "INT64", "REQUIRED"),
            _sf("campaign_id", "INT64", "REQUIRED"),
            _sf("asset_group_id", "INT64"),
            _sf("asset_id", "INT64", "REQUIRED"),
            _sf("field_type", "STRING", "REQUIRED"),
            _sf("date", "DATE", "REQUIRED"),
            _sf("ad_network_type", "STRING"),
            _sf("conversion_action", "STRING"),
            _sf("conversion_action_name", "STRING"),
            *_conv_metrics(),
        ],
        "date",
        ["account_id", "campaign_id", "asset_id", "field_type"],
        "Family B: conversion basis by network and action at asset-link grain.",
    ),
    "lag_campaign": _raw_spec(
        "lag_campaign",
        [
            _sf("account_id", "INT64", "REQUIRED"),
            _sf("campaign_id", "INT64", "REQUIRED"),
            _sf("campaign_name", "STRING"),
            _sf("date", "DATE", "REQUIRED"),
            _sf("ad_network_type", "STRING"),
            _sf("conversion_action", "STRING"),
            _sf("conversion_action_name", "STRING"),
            _sf("conversion_lag_bucket", "STRING"),
            _sf("conversions", "FLOAT"),
            _sf("conversions_value", "FLOAT"),
            _sf("all_conversions", "FLOAT"),
            _sf("all_conversions_value", "FLOAT"),
        ],
        "date",
        ["account_id", "campaign_id"],
        "Family C: conversion lag buckets at campaign grain.",
    ),
    "lag_asset_group": _raw_spec(
        "lag_asset_group",
        [
            _sf("account_id", "INT64", "REQUIRED"),
            _sf("campaign_id", "INT64", "REQUIRED"),
            _sf("asset_group_id", "INT64", "REQUIRED"),
            _sf("asset_group_name", "STRING"),
            _sf("date", "DATE", "REQUIRED"),
            _sf("ad_network_type", "STRING"),
            _sf("conversion_action", "STRING"),
            _sf("conversion_action_name", "STRING"),
            _sf("conversion_lag_bucket", "STRING"),
            _sf("conversions", "FLOAT"),
            _sf("conversions_value", "FLOAT"),
            _sf("all_conversions", "FLOAT"),
            _sf("all_conversions_value", "FLOAT"),
        ],
        "date",
        ["account_id", "campaign_id", "asset_group_id"],
        "Family C: conversion lag buckets at asset-group grain.",
    ),
    "entities_campaign": _raw_spec(
        "entities_campaign",
        [
            _sf("account_id", "INT64", "REQUIRED"),
            _sf("campaign_id", "INT64", "REQUIRED"),
            _sf("snapshot_date", "DATE", "REQUIRED"),
            _sf("campaign_name", "STRING"),
            _sf("status", "STRING"),
            _sf("primary_status", "STRING"),
            _sf("primary_status_reasons", "STRING", "REPEATED"),
            _sf("advertising_channel_type", "STRING"),
            _record(
                "asset_automation_settings",
                [
                    _sf("asset_automation_type", "STRING"),
                    _sf("asset_automation_status", "STRING"),
                ],
            ),
            _sf("positive_geo_target_type", "STRING"),
            _sf("negative_geo_target_type", "STRING"),
            _sf("start_date_time", "STRING"),
            _sf("end_date_time", "STRING"),
            _sf("budget_id", "INT64"),
            _sf("budget_amount_micros", "INT64"),
            _sf("budget_explicitly_shared", "BOOL"),
            _sf("budget_period", "STRING"),
            # Absent from google-ads v25 GAQL (validate_gaql is the offline
            # gate). NULLABLE BOOL for comparison against a later API pin
            # / pMaximizer url-expansion parity rule.
            _sf("url_expansion_opt_out", "BOOL"),
        ],
        "snapshot_date",
        ["account_id", "campaign_id"],
        "Family D: PMax campaign settings snapshot.",
    ),
    "entities_asset_group": _raw_spec(
        "entities_asset_group",
        [
            _sf("account_id", "INT64", "REQUIRED"),
            _sf("campaign_id", "INT64", "REQUIRED"),
            _sf("asset_group_id", "INT64", "REQUIRED"),
            _sf("snapshot_date", "DATE", "REQUIRED"),
            _sf("asset_group_name", "STRING"),
            _sf("status", "STRING"),
            _sf("primary_status", "STRING"),
            _sf("primary_status_reasons", "STRING", "REPEATED"),
            _sf("ad_strength", "STRING"),
            _record(
                "ad_strength_action_items",
                [
                    _sf("action_item_type", "STRING"),
                    _record(
                        "add_asset_details",
                        [
                            _sf("asset_field_type", "STRING"),
                            _sf("asset_count", "INT64"),
                            _sf("video_aspect_ratio_requirement", "STRING"),
                        ],
                        mode="NULLABLE",
                    ),
                ],
            ),
            _sf("final_urls", "STRING", "REPEATED"),
        ],
        "snapshot_date",
        ["account_id", "campaign_id", "asset_group_id"],
        "Family D: asset group attributes snapshot.",
    ),
    "entities_asset_group_asset": _raw_spec(
        "entities_asset_group_asset",
        [
            _sf("account_id", "INT64", "REQUIRED"),
            _sf("campaign_id", "INT64", "REQUIRED"),
            _sf("asset_group_id", "INT64", "REQUIRED"),
            _sf("asset_id", "INT64", "REQUIRED"),
            _sf("snapshot_date", "DATE", "REQUIRED"),
            _sf("field_type", "STRING"),
            _sf("status", "STRING"),
            _sf("primary_status", "STRING"),
            _sf("primary_status_reasons", "STRING", "REPEATED"),
            _sf("source", "STRING"),
            # The policy summary, at the end so older rows keep their layout.
            # A row with a summary holds Google's enum names; a row without
            # one has both statuses NULL. policy_summary_collected is true on
            # every row loaded since the fields are asked for: a NULL marks a
            # row from before, whose empty entries say nothing.
            _sf("policy_approval_status", "STRING"),
            _sf("policy_review_status", "STRING"),
            _record("policy_topic_entries", [_sf("topic", "STRING"), _sf("type", "STRING")]),
            _sf("policy_summary_collected", "BOOL"),
        ],
        "snapshot_date",
        ["account_id", "campaign_id", "asset_id", "field_type"],
        "Family D: asset-group asset links (no performance_label).",
    ),
    "entities_asset": _raw_spec(
        "entities_asset",
        [
            _sf("account_id", "INT64", "REQUIRED"),
            _sf("campaign_id", "INT64"),
            _sf("asset_group_id", "INT64"),
            _sf("asset_id", "INT64", "REQUIRED"),
            _sf("snapshot_date", "DATE", "REQUIRED"),
            _sf("asset_name", "STRING"),
            _sf("asset_type", "STRING"),
            _sf("orientation", "STRING"),
            _sf("text", "STRING"),
            _sf("image_url", "STRING"),
            _sf("image_height_pixels", "INT64"),
            _sf("image_width_pixels", "INT64"),
            _sf("video_id", "STRING"),
            _sf("video_title", "STRING"),
        ],
        "snapshot_date",
        ["account_id", "campaign_id", "asset_id"],
        "Family D: asset attributes snapshot.",
    ),
    "entities_asset_group_signal": _raw_spec(
        "entities_asset_group_signal",
        [
            _sf("account_id", "INT64", "REQUIRED"),
            _sf("campaign_id", "INT64"),
            _sf("asset_group_id", "INT64", "REQUIRED"),
            _sf("snapshot_date", "DATE", "REQUIRED"),
            _sf("signal_resource_name", "STRING"),
            _sf("approval_status", "STRING"),
            _sf("audience", "STRING"),
            _sf("search_theme", "STRING"),
        ],
        "snapshot_date",
        ["account_id", "campaign_id", "asset_group_id"],
        "Family D: asset-group audience signals snapshot.",
    ),
    "entities_campaign_asset": _raw_spec(
        "entities_campaign_asset",
        [
            _sf("account_id", "INT64", "REQUIRED"),
            _sf("campaign_id", "INT64", "REQUIRED"),
            _sf("asset_id", "INT64"),
            _sf("snapshot_date", "DATE", "REQUIRED"),
            _sf("asset_resource_name", "STRING"),
            _sf("advertising_channel_type", "STRING"),
            _sf("field_type", "STRING"),
            _sf("status", "STRING"),
            _sf("primary_status", "STRING"),
            _sf("primary_status_reasons", "STRING", "REPEATED"),
        ],
        "snapshot_date",
        ["account_id", "campaign_id", "asset_id"],
        "Family D: campaign-level assets (sitelinks and others).",
    ),
    "entities_customer_asset": _raw_spec(
        "entities_customer_asset",
        [
            _sf("account_id", "INT64", "REQUIRED"),
            _sf("asset_id", "INT64"),
            _sf("snapshot_date", "DATE", "REQUIRED"),
            _sf("asset_resource_name", "STRING", "REQUIRED"),
            _sf("field_type", "STRING"),
            _sf("status", "STRING"),
            _sf("primary_status", "STRING"),
            _sf("primary_status_reasons", "STRING", "REPEATED"),
        ],
        "snapshot_date",
        ["account_id", "asset_id", "field_type"],
        "Family D: account-level assets needed for sitelink score parity.",
    ),
    "entities_conversion_action": _raw_spec(
        "entities_conversion_action",
        [
            _sf("account_id", "INT64", "REQUIRED"),
            _sf("conversion_action_id", "INT64", "REQUIRED"),
            _sf("snapshot_date", "DATE", "REQUIRED"),
            _sf("conversion_action_name", "STRING"),
            _sf("category", "STRING"),
            _sf("counting_type", "STRING"),
            _sf("status", "STRING"),
            _sf("click_through_lookback_window_days", "INT64"),
            _sf("view_through_lookback_window_days", "INT64"),
            _sf("include_in_conversions_metric", "BOOL"),
            _sf("conversion_action_type", "STRING"),
            # Added after the first installs; the deploy migration adds the
            # column to older raw tables. SQL reads it by name, tolerating its
            # absence, so a rebuild works from raw loaded before it.
            _sf("primary_for_goal", "BOOL"),
        ],
        "snapshot_date",
        ["account_id", "conversion_action_id"],
        "Family D: conversion action settings including both lookback windows.",
    ),
    "entities_customer": _raw_spec(
        "entities_customer",
        [
            _sf("account_id", "INT64", "REQUIRED"),
            _sf("snapshot_date", "DATE", "REQUIRED"),
            _sf("descriptive_name", "STRING"),
            _sf("currency_code", "STRING"),
            _sf("time_zone", "STRING"),
            _sf("status", "STRING"),
            _sf("manager", "BOOL"),
        ],
        "snapshot_date",
        ["account_id"],
        "Family D: customer currency, timezone, and descriptive name.",
    ),
}

# The date-windowed breakdown reports (family E). Their rows are landed in
# parts and swapped with their coverage in one transaction; a reader takes the
# rows of the load the coverage names (runner.raw_latest_load), so two returned
# rows that share every key are both kept.
BREAKDOWN_TABLES: tuple[str, ...] = (
    "breakdown_placement", "breakdown_search_term", "breakdown_country",
    "breakdown_product", "breakdown_product_group",
)
BREAKDOWN_COVERAGE = "breakdown_coverage"

# One row per breakdown table, account and day of a night's fetch window, a day
# without rows included (row_count 0): the run that loaded it and how many rows.
RAW_TABLES[BREAKDOWN_COVERAGE] = _raw_spec(
    BREAKDOWN_COVERAGE,
    [
        _sf("table_name", "STRING", "REQUIRED"),
        _sf("account_id", "INT64", "REQUIRED"),
        _sf("date", "DATE", "REQUIRED"),
        _sf("row_count", "INT64", "REQUIRED"),
    ],
    "date",
    ["account_id", "table_name"],
    "Family E: which load holds each breakdown table, account and day, and its row count.",
)


# The sites, apps and videos a Performance Max campaign showed on, per day and
# network. Google reports impressions only. An unset placement, display name or
# target URL stays NULL; the placement type is stored as the name Google returned.
RAW_TABLES["breakdown_placement"] = _raw_spec(
    "breakdown_placement",
    [
        _sf("account_id", "INT64", "REQUIRED"),
        _sf("campaign_id", "INT64", "REQUIRED"),
        _sf("date", "DATE", "REQUIRED"),
        _sf("ad_network_type", "STRING"),
        _sf("placement_type", "STRING"),
        _sf("placement", "STRING"),
        _sf("display_name", "STRING"),
        _sf("target_url", "STRING"),
        _sf("placement_resource_name", "STRING"),
        _sf("impressions", "INT64"),
    ],
    "date",
    ["account_id", "campaign_id"],
    "Family E: impressions per placement, campaign, network and day.",
)


# The searches that triggered a Performance Max campaign, per day and network,
# with the seven volume measures. Terms keep the case and spacing Google
# returned; an unset term or measure stays NULL.
RAW_TABLES["breakdown_search_term"] = _raw_spec(
    "breakdown_search_term",
    [
        _sf("account_id", "INT64", "REQUIRED"),
        _sf("campaign_id", "INT64", "REQUIRED"),
        _sf("date", "DATE", "REQUIRED"),
        _sf("ad_network_type", "STRING"),
        _sf("search_term", "STRING"),
        *_volume_metrics(),
    ],
    "date",
    ["account_id", "campaign_id"],
    "Family E: the seven volume measures per search term, campaign, network and day.",
)


# Where the users were, per country, campaign, network and day, and whether the
# campaign targets that location. An unset country id or targeting flag stays
# NULL, never 0 or false.
RAW_TABLES["breakdown_country"] = _raw_spec(
    "breakdown_country",
    [
        _sf("account_id", "INT64", "REQUIRED"),
        _sf("campaign_id", "INT64", "REQUIRED"),
        _sf("date", "DATE", "REQUIRED"),
        _sf("ad_network_type", "STRING"),
        _sf("country_criterion_id", "INT64"),
        _sf("location_targeted", "BOOL"),
        *_volume_metrics(),
    ],
    "date",
    ["account_id", "campaign_id"],
    "Family E: the seven volume measures per user country, campaign, network and day.",
)

# The products of a Performance Max campaign's ads, per day and network, with
# the seven volume measures. A product is its merchant, channel, language, feed
# label and item id, with the title, brand and type levels Google returned for
# the day. Every product field but the channel has presence: an unset one stays
# NULL and an empty text stays empty. The channel is a plain enum and keeps the
# name Google returned. The item id is text, so leading zeros stay.
RAW_TABLES["breakdown_product"] = _raw_spec(
    "breakdown_product",
    [
        _sf("account_id", "INT64", "REQUIRED"),
        _sf("campaign_id", "INT64", "REQUIRED"),
        _sf("date", "DATE", "REQUIRED"),
        _sf("ad_network_type", "STRING"),
        _sf("product_merchant_id", "INT64"),
        _sf("product_channel", "STRING"),
        _sf("product_language", "STRING"),
        _sf("product_feed_label", "STRING"),
        _sf("product_item_id", "STRING"),
        _sf("product_title", "STRING"),
        _sf("product_brand", "STRING"),
        _sf("product_type_l1", "STRING"),
        _sf("product_type_l2", "STRING"),
        _sf("product_type_l3", "STRING"),
        _sf("product_type_l4", "STRING"),
        _sf("product_type_l5", "STRING"),
        *_volume_metrics(),
    ],
    "date",
    ["account_id", "campaign_id"],
    "Family E: the seven volume measures per product, campaign, network and day.",
)

# The listing groups of a Performance Max asset group that took the spend, per
# day and network, with the seven volume measures. The node's type and listing
# source are plain enums and keep the names Google returned (UNSPECIFIED
# included); an unset measure stays NULL.
RAW_TABLES["breakdown_product_group"] = _raw_spec(
    "breakdown_product_group",
    [
        _sf("account_id", "INT64", "REQUIRED"),
        _sf("campaign_id", "INT64", "REQUIRED"),
        _sf("asset_group_id", "INT64", "REQUIRED"),
        _sf("date", "DATE", "REQUIRED"),
        _sf("ad_network_type", "STRING"),
        _sf("listing_group_filter_id", "INT64"),
        _sf("listing_group_type", "STRING"),
        _sf("listing_source", "STRING"),
        *_volume_metrics(),
    ],
    "date",
    ["account_id", "campaign_id"],
    "Family E: the seven volume measures per listing group, asset group, network and day.",
)

# The listing group tree of each Performance Max asset group, one snapshot per
# account and night. A root has no parent (NULL) and an empty path: Google's
# path leaves out the root. Each path dimension is a record in Google's order.
RAW_TABLES["entities_listing_group_filter"] = _raw_spec(
    "entities_listing_group_filter",
    [
        _sf("account_id", "INT64", "REQUIRED"),
        _sf("snapshot_date", "DATE", "REQUIRED"),
        _sf("campaign_id", "INT64"),
        _sf("asset_group_id", "INT64"),
        _sf("listing_group_filter_id", "INT64"),
        _sf("listing_group_type", "STRING"),
        _sf("listing_source", "STRING"),
        _sf("parent_listing_group_filter", "STRING"),
        _record("path_dimensions", [
            _sf("position", "INT64"),
            _sf("dimension", "STRING"),
            _sf("value", "STRING"),
            _sf("level", "STRING"),
            _sf("attribute_index", "STRING"),
            _sf("is_everything_else", "BOOL"),
        ]),
    ],
    "snapshot_date",
    ["account_id", "asset_group_id", "listing_group_filter_id"],
    "Family D: the listing group tree of each asset group, with each node's path.",
)

# Google's country list, one snapshot per account and night like every family
# D table. The query selects no account field (the resource allows none): the
# extractor writes the account the request was sent for.
RAW_TABLES["entities_geo_target_country"] = _raw_spec(
    "entities_geo_target_country",
    [
        _sf("account_id", "INT64", "REQUIRED"),
        _sf("snapshot_date", "DATE", "REQUIRED"),
        _sf("country_criterion_id", "INT64"),
        _sf("country_name", "STRING"),
        _sf("country_code", "STRING"),
        _sf("target_type", "STRING"),
        _sf("status", "STRING"),
    ],
    "snapshot_date",
    ["account_id", "country_criterion_id"],
    "Family D: the country names and ISO codes of Google's geo targets.",
)

# The natural key of each raw table. A raw table can hold an earlier and a
# corrected row for one key; the transform reads only the latest load per key
# (newest loaded_at, then the greatest run_id), through runner.raw_latest.
RAW_LATEST_KEYS: dict[str, tuple[str, ...]] = {
    "volume_campaign": (
        "date", "account_id", "campaign_id", "ad_network_type",
    ),
    "volume_asset_group": (
        "date", "account_id", "campaign_id", "asset_group_id", "ad_network_type",
    ),
    "volume_asset": (
        "date", "account_id", "campaign_id", "asset_group_id", "asset_id",
        "field_type", "ad_network_type",
    ),
    "conv_campaign": (
        "date", "account_id", "campaign_id", "ad_network_type",
        "conversion_action",
    ),
    "conv_asset_group": (
        "date", "account_id", "campaign_id", "asset_group_id",
        "ad_network_type", "conversion_action",
    ),
    "conv_asset": (
        "date", "account_id", "campaign_id", "asset_group_id", "asset_id",
        "field_type", "ad_network_type", "conversion_action",
    ),
    "lag_campaign": (
        "date", "account_id", "campaign_id", "ad_network_type",
        "conversion_action", "conversion_lag_bucket",
    ),
    "lag_asset_group": (
        "date", "account_id", "campaign_id", "asset_group_id",
        "ad_network_type", "conversion_action", "conversion_lag_bucket",
    ),
    "entities_campaign": ("snapshot_date", "account_id", "campaign_id"),
    "entities_asset_group": (
        "snapshot_date", "account_id", "campaign_id", "asset_group_id",
    ),
    "entities_asset_group_asset": (
        "snapshot_date", "account_id", "campaign_id", "asset_group_id",
        "asset_id", "field_type",
    ),
    "entities_asset": (
        "snapshot_date", "account_id", "campaign_id", "asset_group_id",
        "asset_id",
    ),
    "entities_asset_group_signal": (
        "snapshot_date", "account_id", "campaign_id", "asset_group_id",
        "signal_resource_name",
    ),
    "entities_listing_group_filter": (
        "snapshot_date", "account_id", "campaign_id", "asset_group_id",
        "listing_group_filter_id",
    ),
    "entities_campaign_asset": (
        "snapshot_date", "account_id", "campaign_id", "asset_resource_name",
        "field_type",
    ),
    "entities_customer_asset": (
        "snapshot_date", "account_id", "asset_resource_name", "field_type",
    ),
    "entities_conversion_action": (
        "snapshot_date", "account_id", "conversion_action_id",
    ),
    "entities_customer": ("snapshot_date", "account_id"),
    "entities_geo_target_country": ("snapshot_date", "account_id", "country_criterion_id"),
}

# Append-only observation log. Partitioned by observed_date; never
# expire; never rewrite. Seed identity is observed_date = first_snapshot_date
# in the ledger, not a stored flag.
OBSERVATION_TABLE: TableSpec = TableSpec(
    name="raw_observations",
    dataset_key="raw",
    fields=[
        _sf("run_id", "STRING", "REQUIRED"),
        _sf("observed_date", "DATE", "REQUIRED"),
        _sf("account_id", "INT64", "REQUIRED"),
        _sf("click_date", "DATE", "REQUIRED"),
        _sf("lag", "INT64", "REQUIRED"),
        _sf("grain", "STRING", "REQUIRED"),
        _sf("campaign_id", "INT64", "REQUIRED"),
        _sf("asset_group_id", "INT64"),
        _sf("asset_id", "INT64"),
        _sf("field_type", "STRING"),
        _sf("ad_network_type", "STRING"),
        _sf("metric_basis", "STRING", "REQUIRED"),
        _sf("conversion_action", "STRING"),
        _sf("conversion_action_name", "STRING"),
        _sf("conversions", "FLOAT"),
        _sf("conversions_value", "FLOAT"),
    ],
    partition_field="observed_date",
    partition_type="DAY",
    clustering_fields=["account_id", "campaign_id", "asset_id"],
    description=(
        "Append-only observation log: one row set per (observed_date, run_id, "
        "account) as a projection of family A (PRIMARY and ALL_CONVERSIONS) "
        "and family B (CONVERSION_ACTION) raw partitions. Never expire, never "
        "rewrite (KTD4)."
    ),
)
