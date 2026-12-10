"""validate_gaql.py checks the fields after FROM, not only SELECT."""
from __future__ import annotations

import importlib.util
import shutil
from pathlib import Path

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
    assert _errors(tmp_path, "campaign.name = 'campaign.not_a_field'") == []


def test_comments_after_from_are_not_read_as_fields(tmp_path: Path):
    first, second = tmp_path / "commented", tmp_path / "filtered"
    first.mkdir()
    second.mkdir()
    assert _errors(first, FILTER + "\n  -- ad_group.status is not filtered here") == []
    # The same token outside the comment is still a finding.
    errors = _errors(second, FILTER + " AND ad_group.status = 'ENABLED'")
    assert any("ad_group.status" in e for e in errors), errors
