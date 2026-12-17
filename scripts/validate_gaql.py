#!/usr/bin/env python3
"""Offline GAQL field validation against the pinned Google Ads API version.

Uses gaarf's query parser plus google.ads.googleads.{version} GoogleAdsRow
field metadata. No credentials. Exits non-zero naming the query and field
on an unknown field, a field illegal for the FROM resource, an incompatible
segment pairing, a selected field without an alias, an alias that is no
column of the query's raw tables nor a declared unstored column, or a query
without the Performance Max filter that is not one of the account-level
queries.
"""
from __future__ import annotations

import argparse
import operator
import re
import sys
from pathlib import Path

from gaarf.api_clients import BaseClient
from gaarf.exceptions import GaarfException
from gaarf.query_editor import QuerySpecification

QUERIES_DIR = (
    Path(__file__).resolve().parent.parent / "src" / "pmax_pack" / "queries"
)

VOLUME_METRICS = {
    "metrics.impressions",
    "metrics.clicks",
    "metrics.cost_micros",
}
CONV_SEGMENTS = {
    "segments.conversion_action",
    "segments.conversion_action_name",
    "segments.conversion_lag_bucket",
}
LAG_FORBIDDEN_RESOURCES = {"asset_group_asset", "campaign_asset", "asset"}

# Account-level queries: their rows belong to no campaign, so they carry no
# Performance Max filter. Every other query filters on the channel type.
PMAX_EXEMPT = frozenset({
    "entities_customer",
    "entities_customer_asset",
    "entities_conversion_action",
    "entities_geo_target_country",
})
PMAX_FILTER = re.compile(
    r"\bcampaign\.advertising_channel_type\s*=\s*'PERFORMANCE_MAX'", re.IGNORECASE,
)

# Attributed resources selectable with each FROM resource (v25 proto layout
# plus the Google Ads GAQL join rules used by this pack).
JOINABLE: dict[str, frozenset[str]] = {
    "campaign": frozenset(
        {
            "campaign",
            "customer",
            "campaign_budget",
            "bidding_strategy",
            "metrics",
            "segments",
        }
    ),
    "asset_group": frozenset(
        {"asset_group", "campaign", "customer", "metrics", "segments"}
    ),
    "asset_group_asset": frozenset(
        {
            "asset_group_asset",
            "asset_group",
            "asset",
            "campaign",
            "customer",
            "metrics",
            "segments",
        }
    ),
    "campaign_asset": frozenset(
        {
            "campaign_asset",
            "campaign",
            "asset",
            "customer",
            "metrics",
            "segments",
        }
    ),
    "customer_asset": frozenset(
        {"customer_asset", "asset", "customer", "metrics", "segments"}
    ),
    "conversion_action": frozenset(
        {"conversion_action", "customer", "metrics", "segments"}
    ),
    "customer": frozenset({"customer", "metrics", "segments"}),
    "asset_group_signal": frozenset(
        {
            "asset_group_signal",
            "asset_group",
            "campaign",
            "customer",
            "metrics",
            "segments",
        }
    ),
    "asset": frozenset({"asset", "customer", "metrics", "segments"}),
    "performance_max_placement_view": frozenset(
        {"performance_max_placement_view", "campaign", "customer", "metrics", "segments"}
    ),
    "campaign_search_term_view": frozenset(
        {"campaign_search_term_view", "campaign", "customer", "metrics", "segments"}
    ),
    "user_location_view": frozenset(
        {"user_location_view", "campaign", "customer", "metrics", "segments"}
    ),
    "shopping_performance_view": frozenset(
        {"shopping_performance_view", "campaign", "customer", "metrics", "segments"}
    ),
    "asset_group_product_group_view": frozenset(
        {"asset_group_product_group_view", "asset_group_listing_group_filter", "asset_group",
         "campaign", "customer", "metrics", "segments"}
    ),
    "asset_group_listing_group_filter": frozenset(
        {"asset_group_listing_group_filter", "asset_group", "campaign", "customer"}
    ),
    # Google's geo targets allow no account field beside them.
    "geo_target_constant": frozenset({"geo_target_constant"}),
}

# Google reports impressions only on the placement view.
PLACEMENT_METRICS = frozenset({"metrics.impressions"})

DUMMY_MACROS = {
    "start_date": "2020-01-01",
    "end_date": "2020-01-31",
    "api_version": "v25",
}


def _is_field(name: str, client: BaseClient) -> bool:
    try:
        operator.attrgetter(name)(client.google_ads_row)
        return True
    except AttributeError:
        return False


def _field_root(field: str) -> str:
    return field.split(".", 1)[0]


def _resource_selectable_paths(resource: str, client: BaseClient) -> set[str] | None:
    """Attribute paths on the FROM resource proto, or None if unknown."""
    row = client.google_ads_row
    if not hasattr(row, resource):
        return None
    proto = getattr(row, resource)
    meta = getattr(type(proto), "meta", None)
    if meta is None:
        return None
    return set(meta.fields)


def validate_query(path: Path, api_version: str, client: BaseClient) -> list[str]:
    errors: list[str] = []
    text = path.read_text(encoding="utf-8")
    try:
        spec = QuerySpecification(
            text=text,
            title=path.stem,
            args={"macro": {**DUMMY_MACROS, "api_version": api_version}},
            api_version=api_version,
        ).generate()
    except GaarfException as exc:
        return [f"{path.name}: parse error: {exc}"]
    resource = spec.resource_name
    if not hasattr(client.google_ads_row, resource):
        errors.append(f"{path.name}: unknown resource {resource}")
    allowed = JOINABLE.get(resource)
    if allowed is None:
        errors.append(f"{path.name}: no join allowlist for FROM {resource}")
        allowed = frozenset({resource, "metrics", "segments", "customer"})
    resource_attrs = _resource_selectable_paths(resource, client)
    fields = list(spec.fields or [])
    for field in fields:
        lookup = field.replace(".type_", ".type") if field.endswith(".type_") else field
        if not _is_field(lookup, client) and not _is_field(field, client):
            errors.append(f"{path.name}: unknown field {field}")
            continue
        root = _field_root(field)
        if root not in allowed:
            errors.append(
                f"{path.name}: field {field} is not selectable FROM {resource}"
            )
            continue
        if resource_attrs is not None and root == resource:
            rest = field[len(root) + 1 :] if "." in field else ""
            first = rest.split(".", 1)[0] if rest else ""
            if first and first not in resource_attrs:
                errors.append(
                    f"{path.name}: field {field} is not an attribute of {resource}"
                )
    # Fields after FROM (WHERE, ORDER BY) are checked like SELECT fields,
    # so a mistyped or non-joinable filter field fails offline too.
    query_text = getattr(spec, "query_text", "") or ""
    tail = re.split(rf"\bFROM\s+{re.escape(resource)}\b", query_text, maxsplit=1,
                    flags=re.IGNORECASE)
    if len(tail) == 2:
        # Quoted literals and -- comments carry no field names.
        clause = re.sub(r"'[^']*'|\"[^\"]*\"|--[^\n]*", "''", tail[1])
        for field in sorted(set(re.findall(r"\b[a-z_]+(?:\.[a-z_0-9]+)+\b", clause))):
            lookup = field.replace(".type_", ".type") if field.endswith(".type_") else field
            if not _is_field(lookup, client) and not _is_field(field, client):
                errors.append(f"{path.name}: unknown filter field {field}")
            elif _field_root(field) not in allowed:
                errors.append(
                    f"{path.name}: filter field {field} is not selectable FROM {resource}"
                )
    errors.extend(_contract_errors(path, text, spec, tail[1] if len(tail) == 2 else ""))
    field_set = {f.replace(".type_", ".type") for f in fields}
    if field_set & VOLUME_METRICS and field_set & CONV_SEGMENTS:
        errors.append(
            f"{path.name}: incompatible segments: conversion segments cannot "
            "share a query with clicks, cost, or impressions"
        )
    if resource == "performance_max_placement_view":
        for field in sorted(f for f in field_set if f.startswith("metrics.")):
            if field not in PLACEMENT_METRICS:
                errors.append(
                    f"{path.name}: {field} on performance_max_placement_view: "
                    "Google reports impressions only"
                )
    if resource == "geo_target_constant":
        for field in sorted(f for f in field_set if _field_root(f) == "customer"):
            errors.append(
                f"{path.name}: {field} on geo_target_constant: the country list selects no "
                "customer field; the extractor writes the account of the request"
            )
    if "segments.product_feed_label" in field_set:
        for field in sorted(f for f in field_set if _field_root(f) == "customer"):
            errors.append(
                f"{path.name}: {field} beside segments.product_feed_label: Google's field "
                "page excludes the pair; the extractor writes the account of the request"
            )
    if resource == "campaign_search_term_view":
        for field in sorted(f for f in field_set if f.startswith("segments.keyword.")):
            errors.append(
                f"{path.name}: {field} on campaign_search_term_view: "
                "a keyword segment removes every Performance Max row"
            )
    if (
        resource in LAG_FORBIDDEN_RESOURCES
        and "segments.conversion_lag_bucket" in field_set
    ):
        errors.append(
            f"{path.name}: incompatible segment segments.conversion_lag_bucket "
            f"on resource {resource}"
        )
    return errors


def _select_items(text: str) -> list[str]:
    """The items of the SELECT list, comments removed."""
    clean = re.sub(r"--[^\n]*", "", text)
    match = re.search(r"\bSELECT\b(.*?)\bFROM\b", clean, flags=re.IGNORECASE | re.DOTALL)
    if match is None:
        return []
    return [item.strip() for item in match[1].split(",") if item.strip()]


def _selected_columns(name: str, contract: object, tables: tuple[str, ...]) -> set[str]:
    """The columns a contracted or split query must select: the columns of its
    raw tables and its unstored columns, but those the extractor writes."""
    from pmax_pack.extract import COLLECTED_MARKERS, contract_filled
    from pmax_pack.schema import RAW_TABLES

    columns = {field.name for table in tables for field in RAW_TABLES[table].fields}
    snapshot = RAW_TABLES[tables[0]].partition_field == "snapshot_date"
    if contract is not None:
        return (columns - contract_filled(contract, snapshot=snapshot)) | {
            column for column, _ in contract.unstored}
    return columns - {"run_id", "loaded_at", "query_hash", "snapshot_date",
                      COLLECTED_MARKERS.get(name)}


# The source of each metric a contracted query stores: a selection of another
# field under one of these names would store it as that metric.
CONTRACT_METRICS = {name: f"metrics.{name}" for name in (
    "impressions", "clicks", "cost_micros", "conversions", "conversions_value",
    "all_conversions", "all_conversions_value")}


def _owned_aliases(name: str, contract: object, tables: tuple[str, ...]) -> set[str]:
    """The columns the extractor writes itself, which no selection may name."""
    from pmax_pack.extract import COLLECTED_MARKERS, contract_filled
    from pmax_pack.schema import RAW_TABLES

    snapshot = RAW_TABLES[tables[0]].partition_field == "snapshot_date"
    owned = (contract_filled(contract, snapshot=snapshot) if contract is not None
             else {"run_id", "loaded_at", "query_hash"} | ({"snapshot_date"} if snapshot else set()))
    marker = COLLECTED_MARKERS.get(name)
    return owned | ({marker} if marker else set())


def _contract_errors(path: Path, text: str, spec: object, after_from: str) -> list[str]:
    """The pack's own rules: aliases, raw columns and the Performance Max filter."""
    from pmax_pack.extract import CONTRACTS, query_tables
    from pmax_pack.schema import RAW_TABLES

    name = path.stem
    errors = [
        f"{path.name}: field without an alias: {item}"
        for item in _select_items(text)
        if not re.fullmatch(r"\S+\s+AS\s+[a-z_][a-z0-9_]*", item, flags=re.IGNORECASE)
    ]
    tables = query_tables(name)
    missing = [table for table in tables if table not in RAW_TABLES]
    if missing:
        errors.append(f"{path.name}: no raw table {', '.join(missing)}")
    else:
        contract = CONTRACTS.get(name)
        allowed = {field.name for table in tables for field in RAW_TABLES[table].fields}
        allowed |= {column for column, _ in (contract.unstored if contract else ())}
        virtual = set(getattr(spec, "virtual_columns", {}) or {})
        aliases = list(getattr(spec, "column_names", []))
        for alias in aliases:
            if alias not in virtual and alias not in allowed:
                errors.append(
                    f"{path.name}: alias {alias} is no column of {', '.join(tables)}"
                    " and no declared unstored column"
                )
        for alias in sorted(set(aliases) & _owned_aliases(name, contract, tables)):
            errors.append(f"{path.name}: alias {alias} is a column the extractor writes")
        if contract is not None:
            # Each stored metric comes from its own field, both ways: two
            # aliases exchanged would store clicks as cost and cost as clicks.
            for item in _select_items(text):
                selection = re.fullmatch(r"(\S+)\s+AS\s+(\w+)", item, flags=re.IGNORECASE)
                if selection is None:
                    continue
                source, alias = selection[1].lower(), selection[2]
                want = CONTRACT_METRICS.get(alias)
                if want is not None and source != want:
                    errors.append(f"{path.name}: alias {alias} selects {source}, not {want}")
                elif source in CONTRACT_METRICS.values() and alias != source.removeprefix("metrics."):
                    errors.append(f"{path.name}: {source} is selected as {alias},"
                                  f" not {source.removeprefix('metrics.')}")
        if contract is not None or len(tables) > 1:
            # Every column the query stores is selected exactly once: a column
            # it leaves out would be stored as unset, a second alias would
            # replace the first.
            for alias in sorted({a for a in aliases if aliases.count(a) > 1}):
                errors.append(f"{path.name}: alias {alias} is selected more than once")
            for column in sorted(_selected_columns(name, contract, tables) - set(aliases)):
                errors.append(f"{path.name}: column {column} of {', '.join(tables)} is not selected")
    clause = re.sub(r"--[^\n]*", "", after_from)
    if name not in PMAX_EXEMPT and not PMAX_FILTER.search(clause):
        errors.append(f"{path.name}: no Performance Max filter")
    return errors


def validate_queries(queries_dir: Path, api_version: str) -> list[str]:
    client = BaseClient(api_version)
    errors: list[str] = []
    paths = sorted(queries_dir.glob("*.sql"))
    if not paths:
        return [f"no SQL queries found under {queries_dir}"]
    for path in paths:
        errors.extend(validate_query(path, api_version, client))
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api-version", default="v25")
    parser.add_argument(
        "--queries-dir",
        default=str(QUERIES_DIR),
        help="directory of .sql query files",
    )
    args = parser.parse_args(argv)
    version = args.api_version
    if not version.startswith("v"):
        version = f"v{version}"
    errors = validate_queries(Path(args.queries_dir), version)
    if errors:
        for line in errors:
            print(line, file=sys.stderr)
        return 1
    print(f"OK: all queries valid for {version}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
