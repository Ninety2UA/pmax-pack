"""Privacy canaries for the committed GAQL fixtures and the tests directory.

The fixtures were produced once by a capture anonymizer that has since been
removed because it had no caller. These checks guard the committed
files themselves, so they stay without the script.
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

PRODUCT = Path(__file__).resolve().parents[2]
FIXTURES = PRODUCT / "tests" / "fixtures" / "gaql"
# The synthetic source account the anonymizer re-keyed from; it must not survive.
SRC_ACCOUNT = 1110001110


def _private_terms() -> list[str]:
    """All scrub terms from the publish-excluded private file; skip when absent
    (public checkout). Sensitive values never appear in published source."""
    terms_path = PRODUCT / "deployments" / "scrub-terms.txt"
    if not terms_path.exists():
        pytest.skip("private scrub-terms file absent (public checkout)")
    return [
        line.strip()
        for line in terms_path.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.startswith("#")
    ]


def numeric_private_terms() -> list[str]:
    return [term for term in _private_terms() if term.isdigit() and len(term) >= 9]


def test_fixtures_hold_no_private_terms_and_cover_every_raw_table():
    assert FIXTURES.is_dir()
    files = sorted(p for p in FIXTURES.glob("*.json") if p.name != "MANIFEST.json")
    assert files, "expected anonymized gaql fixtures"
    manifest_path = FIXTURES / "MANIFEST.json"
    assert manifest_path.is_file()
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert "row_counts" in manifest
    blob = manifest_path.read_text(encoding="utf-8")
    assert str(SRC_ACCOUNT) not in blob
    for path in files:
        text = path.read_text(encoding="utf-8")
        assert "1//0" not in text
        for term in _private_terms():
            assert term.lower() not in text.lower()
    from pmax_pack.schema import RAW_TABLES

    assert {p.stem for p in files} == set(RAW_TABLES)


def test_tests_directory_has_no_runtime_assembled_real_ids():
    """Private-id canary. The sensitive ids live ONLY in the publish-excluded
    deployments/scrub-terms.txt (never in published source, joined or split);
    on a public checkout without that file the canary skips."""
    numeric_ids = numeric_private_terms()
    assert numeric_ids, "expected numeric private ids among the scrub terms"
    root = Path(__file__).resolve().parents[1]
    hits = []
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        if path.suffix not in {".py", ".md", ".txt", ".yml", ".yaml", ".toml", ".json"}:
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            continue
        if any(term in text for term in numeric_ids):
            hits.append(str(path.relative_to(root)))
    assert hits == []
