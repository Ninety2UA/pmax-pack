"""Pinned reference parity harness for the live source.

The module has no pandas or gaarf-bq import at import time. Google's BigQuery
executor is loaded only by the live reference-chain path. The offline fixture
harness lives in tests/parity_fixture_harness.py and does not ship in the wheel.
"""
from __future__ import annotations

import json
import operator
import os
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

from pmax_pack.config import (
    DEFAULT_TOLERANCE_PARITY,
    SCRATCH_DATASET_SUFFIXES,
    require_configured_account,
)
from pmax_pack.labels import job_labels, tagged_run_id

REFERENCE_COMMIT = "9790e8a585b6e6f76851efed3e9b42ad87d8d97c"
PARITY_API_VERSION = "v25"
SCRATCH_TABLE_EXPIRATION_MS = 24 * 60 * 60 * 1000
REFERENCE_ROOT = Path(__file__).parent / "reference" / "best_practices"
# SHA-256 over the pinned GAQL inputs, then the BigQuery chain, in table order.
# tests/unit/test_parity.py recomputes it from the reference files.
REFERENCE_QUERY_HASH = (
    "239226e4370d2e3f1f9d59473bca03ebdc3b52e0313200a3c0eeb719d9040528"
)

GOOGLE_GAQL_TABLES = (
    "assetgroupasset",
    "assetgroupsummary",
    "assetgroupsignal",
    "campaign_settings",
    "campaignasset",
    "customerasset",
    "ocid_mapping",
    "conversion_category",
    "conversion_custom",
    "custom_goal_names",
)
GOOGLE_BQ_CHAIN = (
    "01-image_assets.sql",
    "02-primary_conversion_action_pmax.sql",
    "03-primary_conversion_action_search.sql",
    "04-text_assets.sql",
    "05-video_assets.sql",
    "07-campaign_data.sql",
    "09-bpscore.sql",
    "10-assetgroupbestpractices.sql",
)
GOOGLE_BQ_OUTPUT_TABLES = {
    "01-image_assets.sql": "image_assets",
    "02-primary_conversion_action_pmax.sql": (
        "primary_conversion_action_pmax"
    ),
    "03-primary_conversion_action_search.sql": (
        "primary_conversion_action_search"
    ),
    "04-text_assets.sql": "text_assets",
    "05-video_assets.sql": "video_assets",
    "07-campaign_data.sql": "campaign_data",
    "09-bpscore.sql": "campaignbpscore_{date}",
    "10-assetgroupbestpractices.sql": "assetgroupbestpractices",
}

GAARF_JS_URL_EXPRESSION = (
    "`some(campaign.asset_automation_settings, f(s) = "
    "equalText(s.asset_automation_type, "
    "'FINAL_URL_EXPANSION_TEXT_ASSET_AUTOMATION') and "
    "equalText(s.asset_automation_status,'OPTED_OUT'))` as "
    "url_expansion_opt_out"
)
GAARF_PYTHON_URL_REPLACEMENT = (
    "campaign.asset_automation_settings AS asset_automation_settings"
)
GAARF_JS_DATE_EXPRESSION = "${format(today(),'yyyyMMdd')}"


class ParityError(RuntimeError):
    """Raised when the harness cannot produce an honest parity verdict."""


@dataclass(frozen=True)
class ScoreRow:
    """One comparable score metric for a campaign or asset group."""

    entity_type: str
    account_id: int
    campaign_id: int
    metric: str
    score: Decimal
    asset_group_id: int | None = None
    raw_score: Decimal | None = None
    score_without_url: Decimal | None = None
    url_expansion_known: bool | None = None

    @property
    def entity_key(self) -> tuple[str, int, int, int | None]:
        return (
            self.entity_type,
            self.account_id,
            self.campaign_id,
            self.asset_group_id,
        )

    @property
    def metric_key(self) -> tuple[str, int, int, int | None, str]:
        return (*self.entity_key, self.metric)


@dataclass(frozen=True)
class ScoreMismatch:
    entity_type: str
    account_id: int
    campaign_id: int
    asset_group_id: int | None
    metric: str
    google_score: Decimal | None
    our_score: Decimal | None
    difference: Decimal | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "entity_type": self.entity_type,
            "account_id": self.account_id,
            "campaign_id": self.campaign_id,
            "asset_group_id": self.asset_group_id,
            "metric": self.metric,
            "google_score": _decimal_json(self.google_score),
            "our_score": _decimal_json(self.our_score),
            "difference": _decimal_json(self.difference),
        }


@dataclass
class ParityResult:
    passed: bool
    tolerance: Decimal
    matched_metrics: int
    google_entities: int
    our_enabled_entities: int
    ours_only_entities: list[tuple[str, int, int, int | None]] = field(
        default_factory=list
    )
    google_missing_in_ours: list[tuple[str, int, int, int | None]] = field(
        default_factory=list
    )
    mismatches: list[ScoreMismatch] = field(default_factory=list)
    rule_differences: list[str] = field(default_factory=list)
    paused_excluded: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "passed": self.passed,
            "tolerance": str(self.tolerance),
            "matched_metrics": self.matched_metrics,
            "google_entities": self.google_entities,
            "our_enabled_entities": self.our_enabled_entities,
            "ours_only_entities": [list(key) for key in self.ours_only_entities],
            "google_missing_in_ours": [
                list(key) for key in self.google_missing_in_ours
            ],
            "mismatches": [item.to_dict() for item in self.mismatches],
            "rule_differences": list(self.rule_differences),
            "paused_excluded": self.paused_excluded,
        }


def _decimal_json(value: Decimal | None) -> str | None:
    return None if value is None else str(value)


def _decimal(value: Any) -> Decimal:
    if value is None:
        raise ParityError("score is NULL")
    return Decimal(str(value))


def _score_row(row: Mapping[str, Any]) -> ScoreRow:
    return ScoreRow(
        entity_type=str(row["entity_type"]),
        account_id=int(row["account_id"]),
        campaign_id=int(row["campaign_id"]),
        asset_group_id=(
            None
            if row.get("asset_group_id") is None
            else int(row["asset_group_id"])
        ),
        metric=str(row["metric"]),
        score=_decimal(row["score"]),
        raw_score=(
            None if row.get("raw_score") is None else _decimal(row["raw_score"])
        ),
        score_without_url=(
            None
            if row.get("score_without_url") is None
            else _decimal(row["score_without_url"])
        ),
        url_expansion_known=(
            None
            if row.get("url_expansion_known") is None
            else bool(row["url_expansion_known"])
        ),
    )


def _url_rule_difference_marker(row: ScoreRow) -> str:
    return f"campaign {row.account_id}/{row.campaign_id}:"


def _url_rule_difference_line(
    row: ScoreRow, comparable_google_score: Decimal
) -> str:
    raw = row.score if row.raw_score is None else row.raw_score
    return (
        f"{_url_rule_difference_marker(row)} "
        "URL expansion unavailable under production API v25; "
        f"Google raw={raw}, comparable_without_url={comparable_google_score}"
    )


def compare_scores(
    google_rows: Iterable[Mapping[str, Any] | ScoreRow],
    our_rows: Iterable[Mapping[str, Any] | ScoreRow],
    *,
    tolerance: float | Decimal = DEFAULT_TOLERANCE_PARITY,
    paused_excluded: int = 0,
) -> ParityResult:
    """Compare enabled populations and scores at an inclusive frozen boundary."""
    tol = _decimal(tolerance)
    if tol < 0:
        raise ValueError("tolerance must be non-negative")
    google = [row if isinstance(row, ScoreRow) else _score_row(row) for row in google_rows]
    ours = [row if isinstance(row, ScoreRow) else _score_row(row) for row in our_rows]
    google_by_metric = {row.metric_key: row for row in google}
    ours_by_metric = {row.metric_key: row for row in ours}
    if len(google_by_metric) != len(google):
        raise ParityError("duplicate Google score metric key")
    if len(ours_by_metric) != len(ours):
        raise ParityError("duplicate local score metric key")

    google_entities = {row.entity_key for row in google}
    our_entities = {row.entity_key for row in ours}
    missing = sorted(google_entities - our_entities)
    ours_only = sorted(our_entities - google_entities)
    mismatches: list[ScoreMismatch] = []
    rule_differences: list[str] = []
    required_rule_difference_markers: set[str] = set()
    matched = 0

    for key in sorted(google_by_metric):
        google_row = google_by_metric[key]
        our_row = ours_by_metric.get(key)
        if our_row is None:
            if google_row.entity_key not in missing:
                mismatches.append(
                    _mismatch(google_row, None, None)
                )
            continue
        comparable_google_score = google_row.score
        if (
            google_row.entity_type == "campaign"
            and our_row.url_expansion_known is False
        ):
            if google_row.score_without_url is None:
                raise ParityError(
                    "unknown local URL-expansion rule lacks Google non-URL score"
                )
            comparable_google_score = google_row.score_without_url
            required_rule_difference_markers.add(
                _url_rule_difference_marker(google_row)
            )
            rule_differences.append(
                _url_rule_difference_line(google_row, comparable_google_score)
            )
        difference = abs(comparable_google_score - our_row.score)
        if difference <= tol:
            matched += 1
        else:
            mismatches.append(
                _mismatch(google_row, our_row, difference, comparable_google_score)
            )

    missing_rule_differences = {
        marker
        for marker in required_rule_difference_markers
        if not any(
            isinstance(line, str) and line.startswith(marker)
            for line in rule_differences
        )
    }
    # Nothing compared is not a pass: two empty inputs prove nothing.
    result = ParityResult(
        passed=(
            matched > 0
            and not missing
            and not mismatches
            and not missing_rule_differences
        ),
        tolerance=tol,
        matched_metrics=matched,
        google_entities=len(google_entities),
        our_enabled_entities=len(our_entities),
        ours_only_entities=ours_only,
        google_missing_in_ours=missing,
        mismatches=mismatches,
        rule_differences=rule_differences,
        paused_excluded=paused_excluded,
    )
    return result


def _mismatch(
    google: ScoreRow,
    ours: ScoreRow | None,
    difference: Decimal | None,
    google_score: Decimal | None = None,
) -> ScoreMismatch:
    return ScoreMismatch(
        entity_type=google.entity_type,
        account_id=google.account_id,
        campaign_id=google.campaign_id,
        asset_group_id=google.asset_group_id,
        metric=google.metric,
        google_score=google.score if google_score is None else google_score,
        our_score=None if ours is None else ours.score,
        difference=difference,
    )


def derive_url_expansion_opt_out(settings: Any) -> bool:
    """Implement Google's pinned some(...) expression over composite rows."""
    for item in settings or []:
        if isinstance(item, Mapping):
            kind = item.get("asset_automation_type")
            status = item.get("asset_automation_status")
        else:
            kind = getattr(item, "asset_automation_type", None)
            status = getattr(item, "asset_automation_status", None)
        kind_name = getattr(kind, "name", kind)
        status_name = getattr(status, "name", status)
        if (
            str(kind_name) == "FINAL_URL_EXPANSION_TEXT_ASSET_AUTOMATION"
            and str(status_name) == "OPTED_OUT"
        ):
            return True
    return False


def rewrite_google_gaql(name: str, text: str) -> str:
    """Adapt the one gaarf-JS composite expression for Python gaarf."""
    if name != "campaign_settings":
        return text
    count = text.count(GAARF_JS_URL_EXPRESSION)
    if count != 1:
        raise ParityError(
            "campaign_settings.sql rewrite drift: expected one pinned "
            f"gaarf-JS expression, found {count}"
        )
    return text.replace(GAARF_JS_URL_EXPRESSION, GAARF_PYTHON_URL_REPLACEMENT)


def rewrite_reference_bq(text: str, run_date: date) -> str:
    """Replace the pinned gaarf-JS date expression before gaarf-bq."""
    count = text.count(GAARF_JS_DATE_EXPRESSION)
    if count:
        if count != 1:
            raise ParityError("unexpected repeated gaarf-JS date expression")
        text = text.replace(GAARF_JS_DATE_EXPRESSION, run_date.strftime("%Y%m%d"))
    if re.search(r"\$\{[^}]+\}", text):
        raise ParityError("unrecognized gaarf-JS template expression")
    return text


def audit_reference_rewrites(root: Path = REFERENCE_ROOT) -> dict[str, list[str]]:
    """Fail F4-style re-sync when new runtime expressions appear upstream."""
    bq_expressions: list[str] = []
    for path in sorted((root / "bq_queries").glob("*.sql")):
        bq_expressions.extend(re.findall(r"\$\{[^}]+\}", path.read_text()))
    gaql_expressions: list[str] = []
    for path in sorted((root / "google_ads_queries").glob("*.sql")):
        gaql_expressions.extend(re.findall(r"`[^`]+`", path.read_text()))
    expected_bq = [GAARF_JS_DATE_EXPRESSION]
    expected_gaql = [GAARF_JS_URL_EXPRESSION.split(" as ", 1)[0]]
    if sorted(bq_expressions) != sorted(expected_bq):
        raise ParityError(
            f"reference BigQuery rewrite set drifted: {sorted(bq_expressions)}"
        )
    if sorted(gaql_expressions) != sorted(expected_gaql):
        raise ParityError(
            f"reference GAQL rewrite set drifted: {sorted(gaql_expressions)}"
        )
    return {"bq": bq_expressions, "gaql": gaql_expressions}


def validate_reference_gaql(
    api_version: str = PARITY_API_VERSION,
    root: Path = REFERENCE_ROOT,
) -> list[str]:
    """Validate every pinned input field against installed offline protos."""
    from gaarf.api_clients import BaseClient
    from gaarf.exceptions import GaarfException
    from gaarf.query_editor import QuerySpecification

    client = BaseClient(api_version)
    errors: list[str] = []
    macros = {"start_date": "2026-08-25", "end_date": "2026-08-25"}
    for name in GOOGLE_GAQL_TABLES:
        path = root / "google_ads_queries" / f"{name}.sql"
        text = rewrite_google_gaql(name, path.read_text(encoding="utf-8"))
        try:
            spec = QuerySpecification(
                text=text,
                title=name,
                args={"macro": macros},
                api_version=api_version,
            ).generate()
        except GaarfException as exc:
            errors.append(f"{name}.sql: parse error: {exc}")
            continue
        for field_name in spec.fields or []:
            try:
                operator.attrgetter(field_name)(client.google_ads_row)
            except AttributeError:
                errors.append(f"{name}.sql: unknown {api_version} field {field_name}")
    return errors


def reference_query_hash() -> str:
    """Return the pinned reference hash; reports and phase 80 read it."""
    return REFERENCE_QUERY_HASH


_INPUT_COLUMNS: dict[str, tuple[tuple[str, str], ...]] = {
    "assetgroupasset": (
        ("date", "DATE"), ("asset_group_id", "INT64"),
        ("asset_group_name", "STRING"), ("asset_group_status", "STRING"),
        ("campaign_id", "INT64"), ("campaign_name", "STRING"),
        ("asset_id", "INT64"), ("account_id", "INT64"),
        ("account_name", "STRING"), ("asset_type", "STRING"),
        ("asset_sub_type", "STRING"), ("image_file_size", "INT64"),
        ("image_url", "STRING"), ("text_asset_text", "STRING"),
        ("image_height", "INT64"), ("image_width", "INT64"),
        ("video_id", "STRING"), ("video_title", "STRING"),
        ("cost", "FLOAT64"), ("impressions", "INT64"),
        ("clicks", "INT64"), ("conversions", "FLOAT64"),
        ("conversions_value", "FLOAT64"),
    ),
    "assetgroupsummary": (
        ("date", "DATE"), ("asset_group_id", "INT64"),
        ("asset_group_name", "STRING"), ("asset_group_status", "STRING"),
        ("campaign_id", "INT64"), ("campaign_name", "STRING"),
        ("account_id", "INT64"), ("account_name", "STRING"),
        ("ad_strength", "STRING"), ("clicks", "INT64"),
        ("conversions", "FLOAT64"), ("all_conversions", "FLOAT64"),
        ("cost", "INT64"), ("conversions_value", "FLOAT64"),
        ("impressions", "INT64"), ("ctr", "FLOAT64"),
        ("value_per_all_conversions", "FLOAT64"),
        ("value_per_conversion", "FLOAT64"),
        ("all_conversions_value", "FLOAT64"),
    ),
    "assetgroupsignal": (
        ("audience_signals", "STRING"), ("campaign_id", "INT64"),
        ("asset_group_id", "INT64"),
    ),
    "campaign_settings": (
        ("date", "DATE"), ("account_id", "INT64"),
        ("account_name", "STRING"), ("campaign_id", "INT64"),
        ("campaign_name", "STRING"), ("campaign_status", "STRING"),
        ("url_expansion_opt_out", "BOOL"), ("bidding_strategy", "STRING"),
        ("budget_amount", "INT64"), ("total_budget", "INT64"),
        ("budget_type", "STRING"), ("is_shared_budget", "BOOL"),
        ("budget_period", "STRING"), ("bidding_strategy_mcv_troas", "FLOAT64"),
        ("bidding_strategy_troas", "FLOAT64"),
        ("bidding_strategy_mc_tcpa", "INT64"),
        ("bidding_strategy_tcpa", "INT64"), ("campaign_mc_tcpa", "INT64"),
        ("campaign_tcpa", "INT64"), ("campaign_mcv_troas", "FLOAT64"),
        ("campaign_troas", "FLOAT64"), ("gmc_id", "INT64"),
        ("optiscore", "FLOAT64"), ("negative_geo_target_type", "STRING"),
        ("positive_geo_target_type", "STRING"), ("cost", "INT64"),
        ("conversions", "FLOAT64"), ("conversions_value", "FLOAT64"),
        ("all_conversions_value", "FLOAT64"),
    ),
    "campaignasset": (
        ("account_name", "STRING"), ("campaign_id", "INT64"),
        ("account_id", "INT64"), ("campaign_name", "STRING"),
        ("campaign_type", "STRING"), ("campaign_status", "STRING"),
        ("asset_type", "STRING"),
    ),
    "customerasset": (
        ("account_name", "STRING"), ("campaign_id", "INT64"),
        ("account_id", "INT64"), ("asset", "STRING"),
        ("asset_type", "STRING"), ("asset_primary_status", "STRING"),
        ("asset_status", "STRING"),
    ),
    "ocid_mapping": (("customer_id", "INT64"), ("ocid", "STRING")),
    "conversion_category": (
        ("campaign_id", "INT64"), ("account_id", "INT64"),
        ("conversion_name", "STRING"), ("campaign_type", "STRING"),
    ),
    "conversion_custom": (
        ("campaign_id", "INT64"), ("custom_conversion_goal_id", "INT64"),
        ("account_id", "INT64"), ("campaign_type", "STRING"),
    ),
    "custom_goal_names": (
        ("account_id", "INT64"), ("custom_conversion_goal_id", "INT64"),
        ("custom_conversion_goal_name", "STRING"),
    ),
}


def _report_rows(report: Any) -> list[dict[str, Any]]:
    if report is None:
        return []
    if isinstance(report, list):
        return [dict(row) for row in report]
    to_list = getattr(report, "to_list", None)
    if callable(to_list):
        return [dict(row) for row in to_list(row_type="dict")]
    raise ParityError(f"unexpected Google Ads report type: {type(report).__name__}")


def _project_google_rows(name: str, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    columns = [column for column, _kind in _INPUT_COLUMNS[name]]
    out: list[dict[str, Any]] = []
    for source in rows:
        row = dict(source)
        if name == "campaign_settings":
            row["url_expansion_opt_out"] = derive_url_expansion_opt_out(
                row.pop("asset_automation_settings", [])
            )
        out.append({column: row.get(column) for column in columns})
    return out


def _ensure_scratch_dataset(
    client: Any, project: str, dataset: str, location: str = "EU",
) -> None:
    if not dataset.endswith(SCRATCH_DATASET_SUFFIXES):
        raise ParityError(
            f"scratch dataset name must end with _scratch or _scratch_bq: {dataset}"
        )
    from google.api_core.exceptions import NotFound
    from google.cloud import bigquery

    dataset_id = f"{project}.{dataset}"
    try:
        existing = client.get_dataset(dataset_id)
    except NotFound:
        existing = bigquery.Dataset(dataset_id)
        existing.location = location
        existing.default_table_expiration_ms = SCRATCH_TABLE_EXPIRATION_MS
        client.create_dataset(existing, exists_ok=True)
        return
    if (
        getattr(existing, "default_table_expiration_ms", None)
        != SCRATCH_TABLE_EXPIRATION_MS
    ):
        existing.default_table_expiration_ms = SCRATCH_TABLE_EXPIRATION_MS
        client.update_dataset(existing, ["default_table_expiration_ms"])


def load_google_inputs_live(
    *,
    bq_client: Any,
    project: str,
    dataset: str,
    account: str,
    run_date: date,
    credential_path: str | None = None,
    api_version: str = PARITY_API_VERSION,
    created_tables: set[str] | None = None,
) -> None:
    """Run pinned GAQL through gaarf and land exact table names via load_rows."""
    from google.cloud.bigquery import SchemaField
    from gaarf.report_fetcher import AdsReportFetcher

    from pmax_pack.ads_client import build_client, composite_overlay, fetch_family
    from pmax_pack.loader import load_rows

    ads_client = build_client(credential_path, api_version)
    fetcher = AdsReportFetcher(api_client=ads_client)
    macros = {"start_date": run_date.isoformat(), "end_date": run_date.isoformat()}
    for name in GOOGLE_GAQL_TABLES:
        path = REFERENCE_ROOT / "google_ads_queries" / f"{name}.sql"
        query = rewrite_google_gaql(name, path.read_text(encoding="utf-8"))
        report = fetch_family(
            fetcher, query, account, macros, overlay=composite_overlay(query),
        )
        rows = _project_google_rows(name, _report_rows(report))
        schema = [SchemaField(column, kind) for column, kind in _INPUT_COLUMNS[name]]
        load_rows(
            bq_client,
            f"{project}.{dataset}.{name}",
            rows,
            schema,
            run_date,
            "WRITE_TRUNCATE",
        )
        if created_tables is not None:
            created_tables.add(name)


def execute_google_chain_live(
    *,
    bq_client: Any,
    project: str,
    input_dataset: str,
    output_dataset: str,
    run_date: date,
    created_tables: set[str] | None = None,
    location: str = "EU",
) -> None:
    """Execute the byte-pinned chain through gaarf-bq, imported lazily."""
    if output_dataset != f"{input_dataset}_bq":
        raise ParityError(
            "pinned chain requires output scratch dataset to be input_dataset + '_bq'"
        )
    try:
        from gaarf.executors.bq_executor import BigQueryExecutor
    except ImportError as exc:
        raise ParityError(
            "gaarf-bq requires the dev dependency group (including pandas)"
        ) from exc
    executor = BigQueryExecutor(project_id=project, location=location)
    executor._client = bq_client
    executor.preprocessors = {}
    params = {"macro": {"bq_dataset": f"{project}.{input_dataset}"}}
    for name in GOOGLE_BQ_CHAIN:
        text = (REFERENCE_ROOT / "bq_queries" / name).read_text(encoding="utf-8")
        executor.execute(name, rewrite_reference_bq(text, run_date), params)
        if created_tables is not None:
            created_tables.add(
                GOOGLE_BQ_OUTPUT_TABLES[name].format(
                    date=run_date.strftime("%Y%m%d")
                )
            )


def cleanup_scratch(
    client: Any,
    project: str,
    created_tables: Mapping[str, Iterable[str]],
) -> None:
    """Drop only current-run tables from explicitly named scratch datasets."""
    if not isinstance(created_tables, Mapping):
        raise ParityError(
            "created_tables must be a mapping of scratch dataset names "
            "to current-run table names"
        )
    invalid = [
        dataset
        for dataset in created_tables
        if not dataset.endswith(SCRATCH_DATASET_SUFFIXES)
    ]
    if invalid:
        raise ParityError(
            "scratch cleanup refused non-scratch dataset: "
            + ", ".join(sorted(invalid))
        )
    failures: list[str] = []
    for dataset, tables in created_tables.items():
        dataset_id = f"{project}.{dataset}"
        for table in sorted(set(tables)):
            target = f"{dataset_id}.{table}"
            try:
                client.delete_table(target, not_found_ok=True)
            except Exception as exc:
                failures.append(f"{target}: delete failed: {exc}")
    if failures:
        raise ParityError("scratch cleanup failed: " + "; ".join(failures))


def _query_rows(
    client: Any, sql: str, params: Mapping[str, Any], labels: Mapping[str, str],
) -> list[dict[str, Any]]:
    """Run one comparison read through the runner's labelled, capped primitive."""
    from pmax_pack.runner import DEFAULT_MAXIMUM_BYTES_BILLED, run_query

    result = run_query(
        client, sql, params, DEFAULT_MAXIMUM_BYTES_BILLED, False, None, labels,
    )
    return [
        dict(row.items()) if hasattr(row, "items") else dict(row)
        for row in result.rows
    ]


def _live_score_rows(
    client: Any,
    *,
    project: str,
    marts_dataset: str,
    google_dataset: str,
    account: int,
    run_date: date,
    labels: Mapping[str, str],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int]:
    suffix = run_date.strftime("%Y%m%d")
    google_campaigns = _query_rows(
        client,
        f"""
SELECT 'campaign' AS entity_type, b.account_id, b.campaign_id,
  CAST(NULL AS INT64) AS asset_group_id, 'campaign_bp_score' AS metric,
  b.campaign_bp_score AS score, b.campaign_bp_score AS raw_score,
  ROUND((
    cd.audience_signals_score
    + IF(cd.missing_sitelinks = 0, 1.0, SAFE_DIVIDE(cd.missing_sitelinks, 4.0))
    + CASE
        WHEN cd.positive_geo_target_type_configured_good = 'X'
          AND cd.negative_geo_target_type_configured_good = 'X' THEN 0.0
        WHEN cd.positive_geo_target_type_configured_good = 'Yes'
          AND cd.negative_geo_target_type_configured_good = 'Yes' THEN 1.0
        ELSE 0.5
      END
  ) / 3.0, 2) AS score_without_url
FROM `{project}.{google_dataset}.campaignbpscore_{suffix}` AS b
-- Google's chain can repeat a campaign in campaign_data; join each campaign
-- once so one score is never compared twice as a duplicate key.
JOIN (
  SELECT DISTINCT date, account_id, campaign_id, audience_signals_score,
    missing_sitelinks, positive_geo_target_type_configured_good,
    negative_geo_target_type_configured_good
  FROM `{project}.{google_dataset}.campaign_data`
) AS cd
  USING (date, account_id, campaign_id)
WHERE b.account_id = @account
""",
        {"account": account},
        labels,
    )
    google_asset_groups = _query_rows(
        client,
        f"""
WITH scores AS (
  SELECT account_id, campaign_id, asset_group_id, recommendation_type,
    video_score, text_score, image_score,
    ROUND((video_score + text_score + image_score) / 3.0, 2)
      AS asset_group_bp_score
  FROM `{project}.{google_dataset}.assetgroupbestpractices`
)
SELECT 'asset_group' AS entity_type, account_id, campaign_id, asset_group_id,
  metric, score
FROM scores
UNPIVOT(score FOR metric IN (
  video_score, text_score, image_score, asset_group_bp_score
))
WHERE account_id = @account AND recommendation_type = 'Recommended'
""",
        {"account": account},
        labels,
    )
    ours_campaigns = _query_rows(
        client,
        f"""
SELECT 'campaign' AS entity_type, account_id, campaign_id,
  CAST(NULL AS INT64) AS asset_group_id, 'campaign_bp_score' AS metric,
  campaign_bp_score AS score, url_expansion_known
FROM `{project}.{marts_dataset}.mart_bp_campaign`
WHERE snapshot_date = @run_date AND account_id = @account
  AND campaign_status = 'ENABLED'
""",
        {"run_date": run_date, "account": account},
        labels,
    )
    ours_asset_groups = _query_rows(
        client,
        f"""
WITH scores AS (
  SELECT account_id, campaign_id, asset_group_id, video_score, text_score,
    image_score, asset_group_bp_score
  FROM `{project}.{marts_dataset}.mart_bp_asset_group`
  WHERE snapshot_date = @run_date AND account_id = @account
    AND campaign_status = 'ENABLED' AND asset_group_status = 'ENABLED'
)
SELECT 'asset_group' AS entity_type, account_id, campaign_id, asset_group_id,
  metric, score
FROM scores
UNPIVOT(score FOR metric IN (
  video_score, text_score, image_score, asset_group_bp_score
))
""",
        {"run_date": run_date, "account": account},
        labels,
    )
    paused = _query_rows(
        client,
        f"""
SELECT
  (SELECT COUNT(*) FROM `{project}.{marts_dataset}.mart_bp_campaign`
    WHERE snapshot_date = @run_date AND account_id = @account
      AND campaign_status != 'ENABLED')
  +
  (SELECT COUNT(*) FROM `{project}.{marts_dataset}.mart_bp_asset_group`
    WHERE snapshot_date = @run_date AND account_id = @account
      AND (campaign_status != 'ENABLED' OR asset_group_status != 'ENABLED'))
  AS paused_excluded
""",
        {"run_date": run_date, "account": account},
        labels,
    )
    return (
        google_campaigns + google_asset_groups,
        ours_campaigns + ours_asset_groups,
        int(paused[0]["paused_excluded"]),
    )


def parity_run_id(account: str, run_date: date) -> str:
    """The run id of one account and day, tagged with PMAX_RUN_ID when that is set."""
    return tagged_run_id(f"parity-{account}-{run_date.isoformat()}")


def run_live_parity(
    *,
    config: Any,
    bq_client: Any,
    ledger: Any,
    account: str,
    run_date: date,
    image_digest: str,
    credential_path: str | None = None,
    lease: Any = None,
    compare_fn: Callable[..., ParityResult] = compare_scores,
) -> ParityResult:
    """Run both live surfaces, write one ledger event, and always clean tables."""
    # Before any lease, scratch write or Ads request.
    require_configured_account(config, account)
    project = config.deployment.project
    input_dataset = config.datasets.parity_scratch
    output_dataset = config.datasets.parity_scratch_bq
    run_id = parity_run_id(account, run_date)
    result: ParityResult | None = None
    primary_error: BaseException | None = None
    lease_acquired = False
    scratch_owned = lease is None
    created_tables: dict[str, set[str]] = {
        input_dataset: set(),
        output_dataset: set(),
    }
    now = datetime.now(timezone.utc)
    try:
        if lease is not None:
            lease_acquired = lease.acquire(run_id, "parity", now)
            holder = lease.holder or {}
            if not lease_acquired:
                ledger.lease_event(
                    run_id, "SKIPPED", holder.get("holder"),
                    holder.get("mode"), holder.get("expires_at"),
                    getattr(lease, "observed_generation", None), None, now=now,
                )
                raise ParityError("parity lease held by another run")
            ledger.lease_event(
                run_id,
                "TAKEOVER" if lease.crashed_run is not None else "ACQUIRED",
                holder.get("holder"),
                holder.get("mode"),
                holder.get("expires_at"),
                lease.generation,
                (
                    lease.crashed_run.get("run_id")
                    if lease.crashed_run is not None
                    else None
                ),
                now=now,
            )
            scratch_owned = True
        location = config.deployment.bigquery_location
        _ensure_scratch_dataset(bq_client, project, input_dataset, location)
        _ensure_scratch_dataset(bq_client, project, output_dataset, location)
        load_google_inputs_live(
            bq_client=bq_client,
            project=project,
            dataset=input_dataset,
            account=account,
            run_date=run_date,
            credential_path=credential_path,
            # The configured version, so parity reads what the nightly reads.
            api_version=config.api_version,
            created_tables=created_tables[input_dataset],
        )
        execute_google_chain_live(
            bq_client=bq_client,
            project=project,
            input_dataset=input_dataset,
            output_dataset=output_dataset,
            run_date=run_date,
            created_tables=created_tables[output_dataset],
            location=location,
        )
        google_rows, our_rows, paused = _live_score_rows(
            bq_client,
            project=project,
            marts_dataset=config.datasets.marts,
            google_dataset=output_dataset,
            account=int(account),
            run_date=run_date,
            labels=job_labels(run_id, "parity", "parity"),
        )
        result = compare_fn(
            google_rows,
            our_rows,
            tolerance=config.tolerances.parity,
            paused_excluded=paused,
        )
        detail = json.dumps(
            {
                "date": run_date.isoformat(),
                "passed": result.passed,
                "image_digest": image_digest,
                "query_hash": reference_query_hash(),
                "api_version": config.api_version,
                "reference_commit": REFERENCE_COMMIT,
                "result": result.to_dict(),
            },
            sort_keys=True,
        )
        ledger.stage_finished(
            run_id,
            "parity",
            "SUCCESS" if result.passed else "FAILED",
            account,
            detail,
            None if result.passed
            else "parity compared no metric" if (
                result.matched_metrics == 0
                and not result.mismatches
                and not result.google_missing_in_ours
            )
            else "parity mismatch",
        )
        return result
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        from pmax_pack.pipeline import settle_lease
        from pmax_pack.termination import STATE, enter_settlement

        # Final settlement: SIGTERM is ignored from here on.
        enter_settlement()
        cleanup_error: BaseException | None = None
        # After SIGTERM the scratch tables are left to their dataset's
        # default expiration; the lease settles inside the grace instead.
        if scratch_owned and not STATE.stopping:
            try:
                cleanup_scratch(
                    bq_client, project, created_tables
                )
            except Exception as exc:
                cleanup_error = exc
        # The generation, not a local flag: a SIGTERM right after the
        # acquiring write still settles the lease.
        if lease is not None and lease.generation is not None:
            settle_lease(
                ledger, lease, run_id, lambda: datetime.now(timezone.utc),
            )
        if primary_error is None and cleanup_error is not None:
            raise cleanup_error


def cli_main(*, source: str | None, account: str | None, run_date: str | None) -> int:
    """Single CLI call target used by pmax_pack.cli."""
    if (source or "live") != "live":
        raise ValueError("parity: only --source live is installed")
    if not account or not re.fullmatch(r"\d{10}", account):
        raise ValueError("parity live: --account must be a 10-digit customer id")
    if not run_date:
        raise ValueError("parity live: --date is required")
    day = date.fromisoformat(run_date)
    from google.cloud import bigquery, storage

    from pmax_pack.config import load_config
    from pmax_pack.ledger import Ledger, Lease

    config_source = os.environ.get("PMAX_CONFIG", "config.yaml")
    config = load_config(config_source, run_date=day)
    # Before any client is built; run_live_parity checks again.
    require_configured_account(config, account)
    from pmax_pack.runner import InstrumentedClient, JobAccounting

    # Every parity job goes through the tracked client, so a SIGTERM cancels
    # it and the lease drains instead of being released under it.
    accounting = JobAccounting(run_id=parity_run_id(account, day), env="parity")
    accounting.set_stage("parity")
    client = InstrumentedClient(
        bigquery.Client(project=config.deployment.project), accounting,
    )
    ledger = Ledger(client, config.deployment.project, config.datasets.ops)
    lease = Lease(storage.Client(project=config.deployment.project),
                  config.buckets.report_bucket, "lease.json")
    result = run_live_parity(
        config=config,
        bq_client=client,
        ledger=ledger,
        account=account,
        run_date=day,
        image_digest=os.environ.get("PMAX_IMAGE_DIGEST", "unknown"),
        lease=lease,
    )
    print(json.dumps(result.to_dict(), sort_keys=True))
    return 0 if result.passed else 1
