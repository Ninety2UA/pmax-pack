"""What the new reports must leave exactly as it was.

Three pins, recorded before the report tables were added:

- the checkpoint hash of the monthly fact chunks, so no existing checkpoint
  is fetched again;
- the rendered text of every manifest step that feeds the eight existing
  published tables, and of the eight publish statements that write them;
- the rows each of the sixteen existing Google Ads queries spools from its
  fixture answer in tests/fixtures/gaql/.

The twin comparison of two rebuilds cannot see a change in extraction, since
both rebuilds read raw that one run loaded. These pins can. A pin file is
written once, by `python tests/unit/test_existing_pins.py --record`, and a
test never rewrites it.
"""
from __future__ import annotations

import hashlib
import json
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

PRODUCT = Path(__file__).resolve().parents[2]
PINS = PRODUCT / "tests" / "fixtures" / "pins"
sys.path.insert(0, str(PRODUCT / "tests"))

# The eight tables published before the report tables were added.
EXISTING_REPORTING = (
    "performance_campaign", "performance_asset_group", "performance_asset",
    "asset_performance", "campaign_truth", "cohort_campaign",
    "cohort_asset_group", "cohort_asset",
)
# The sixteen Google Ads queries of families A to D before the reports.
EXISTING_QUERIES = (
    "volume_campaign", "volume_asset_group", "volume_asset",
    "conv_campaign", "conv_asset_group", "conv_asset",
    "lag_campaign", "lag_asset_group",
    "entities_campaign", "entities_asset_group", "entities_asset_group_asset",
    "entities_asset_group_signal", "entities_campaign_asset",
    "entities_customer_asset", "entities_conversion_action", "entities_customer",
)
# Columns a raw table of an existing query gained in this release. Each one
# must be named here; any other new column fails the extraction pin.
ADDED_RAW_COLUMNS: dict[str, frozenset[str]] = {
    "entities_asset_group_asset": frozenset({
        "policy_approval_status", "policy_review_status", "policy_topic_entries",
        "policy_summary_collected",
    }),
}
# Raw tables whose query text changed in this release: their rows carry a new
# query_hash, which is the only value the pin then leaves out.
# The asset link query gained the policy summary; both of its tables carry
# its hash.
QUERY_TEXT_CHANGED: frozenset[str] = frozenset({"entities_asset_group_asset", "entities_asset"})


def _digest(value: Any) -> str:
    text = value if isinstance(value, str) else json.dumps(value, sort_keys=True, default=str)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def checkpoint_hash() -> str:
    from pmax_pack.extract import all_query_texts
    from pmax_pack.pipeline import compute_checkpoint_hash

    return compute_checkpoint_hash(all_query_texts(), "v25")


def lineage() -> dict[str, str]:
    """Rendered text of every existing non-assertion step and publish statement."""
    from sql.harness import MANIFEST_PATH, render_inputs
    from pmax_pack.runner import load_manifest, render
    from pmax_pack.statements import statements

    pinned = json.loads((PINS / "existing_lineage.json").read_text()) if (
        PINS / "existing_lineage.json").exists() else None
    config, ctx = render_inputs(as_of=date(2026, 8, 25), window_start=date(2026, 5, 27))
    manifest = load_manifest(MANIFEST_PATH)
    names = (set(pinned["steps"]) if pinned else
             {s.name for s in manifest.steps if s.kind != "assertion" and s.name != "publish_reporting"})
    out: dict[str, str] = {}
    for step in manifest.steps:
        if step.name in names:
            out[f"step:{step.name}"] = _digest(render(step, config, ctx))
    publish = next(s for s in manifest.steps if s.name == "publish_reporting")
    parts = statements(render(publish, config, ctx))
    for table in EXISTING_REPORTING:
        ref = f".{table}`"
        written = [p for p in parts
                   if (p.lstrip().startswith("TRUNCATE") or p.lstrip().startswith("INSERT"))
                   and ref in p.split("\n", 1)[0]]
        assert len(written) == 2, (table, len(written))
        out[f"publish:{table}"] = _digest("\n;\n".join(written))
    return out


def extraction() -> dict[str, dict[str, Any]]:
    """Rows each existing query spools from its fixture answer, per raw table."""
    from conftest import load_gaql_fixture
    from fakes import FakeReport
    from pmax_pack.extract import extract_accounts, load_query, query_tables

    by_text: dict[str, list[dict]] = {}
    for name in EXISTING_QUERIES:
        answer: list[dict] = []
        tables = query_tables(name)
        fixtures = [load_gaql_fixture(table) for table in tables]
        for parts in zip(*fixtures):
            row: dict = {}
            for part in parts:
                row.update(part)
            answer.append(row)
        by_text[load_query(name)] = answer

    class Fetcher:
        # A query the release added to families A to D answers no rows: the
        # pin is about the existing ones.
        def fetch(self, query, customer_ids=None, args=None, **kwargs):
            return FakeReport([dict(r) for r in by_text.get(query, [])])

    staging: dict = {}
    # The fixture rows are of one account; the request names it, as the
    # extractor refuses a row of another account.
    account = str(load_gaql_fixture("entities_asset_group_asset")[0]["account_id"])
    extract_accounts(
        fetcher=Fetcher(), accounts=[account], window_start=date(2026, 8, 1),
        window_end=date(2026, 8, 25), run_id="pin-run",
        loaded_at=datetime(2026, 8, 25, 12, tzinfo=timezone.utc), staging=staging,
        families=("A", "B", "C", "D"),
    )
    out: dict[str, dict[str, Any]] = {}
    try:
        for (table, _day), spool in staging.items():
            rows = list(spool)
            columns = sorted({key for row in rows for key in row})
            out[table] = {"columns": columns, "rows": rows}
    finally:
        for spool in staging.values():
            spool.close()
    return out


def test_checkpoint_hash_is_the_pinned_one():
    pinned = json.loads((PINS / "checkpoint_hash.json").read_text())
    assert checkpoint_hash() == pinned["checkpoint_hash"]


def test_lineage_of_the_eight_existing_tables_is_byte_for_byte_the_pinned_one():
    pinned = json.loads((PINS / "existing_lineage.json").read_text())
    current = lineage()
    expected = {f"step:{name}": value for name, value in pinned["steps"].items()}
    expected |= {f"publish:{name}": value for name, value in pinned["publish"].items()}
    changed = sorted(key for key in expected if current.get(key) != expected[key])
    assert not changed, f"changed lineage: {changed}"


def test_lineage_pin_holds_the_ddl_of_the_existing_marts_and_reporting_tables():
    pinned = json.loads((PINS / "existing_lineage.json").read_text())["steps"]
    for table in EXISTING_REPORTING:
        assert table in pinned
    for mart in ("mart_performance_campaign", "mart_performance_asset_group",
                 "mart_performance_asset", "mart_cohort_campaign",
                 "mart_cohort_asset_group", "mart_cohort_asset"):
        assert mart in pinned and f"build_{mart}" in pinned


def test_rows_the_sixteen_existing_queries_spool_are_the_pinned_rows():
    from pmax_pack.extract import QUERY_FAMILIES, query_tables

    pinned = json.loads((PINS / "existing_extraction.json").read_text())
    current = extraction()
    added = {table for family in ("A", "B", "C", "D") for name in QUERY_FAMILIES[family]
             if name not in EXISTING_QUERIES for table in query_tables(name)}
    assert set(current) == set(pinned) | added
    assert all(current[table]["rows"] == [] for table in added)
    for table, entry in pinned.items():
        now = current[table]
        added = set(now["columns"]) - set(entry["columns"])
        assert added <= ADDED_RAW_COLUMNS.get(table, frozenset()), (table, added)
        assert set(entry["columns"]) <= set(now["columns"]), table
        columns = [k for k in entry["columns"]
                   if not (k == "query_hash" and table in QUERY_TEXT_CHANGED)]
        projected = [{k: (row.get(k) if k in columns else pinned_hash(table, entry))
                      for k in entry["columns"] if k in row} for row in now["rows"]]
        assert _digest(projected) == entry["sha256"], table


def pinned_hash(table: str, entry: dict) -> str:
    """The query hash the pin recorded for a table whose query text changed."""
    return entry["query_hash"]


def _record() -> None:
    PINS.mkdir(parents=True, exist_ok=True)
    (PINS / "checkpoint_hash.json").write_text(
        json.dumps({"checkpoint_hash": checkpoint_hash()}, indent=2) + "\n")
    current = lineage()
    (PINS / "existing_lineage.json").write_text(json.dumps({
        "steps": {k[5:]: v for k, v in sorted(current.items()) if k.startswith("step:")},
        "publish": {k[8:]: v for k, v in sorted(current.items()) if k.startswith("publish:")},
    }, indent=2) + "\n")
    rows = extraction()
    (PINS / "existing_extraction.json").write_text(json.dumps({
        table: {"columns": entry["columns"],
                "sha256": _digest([{k: r.get(k) for k in entry["columns"] if k in r}
                                   for r in entry["rows"]]),
                "query_hash": entry["rows"][0]["query_hash"] if entry["rows"] else None}
        for table, entry in sorted(rows.items())
    }, indent=2) + "\n")



# The line of campaign_as_of that labels a name of an earlier snapshot.
CARRIED_LINE = ("      WHEN e.attribute_provenance = 'observed' AND e.snapshot_date < s.date"
                " THEN 'carried'\n")
BREAKDOWN_MART_BUILDS = {"build_mart_placement", "build_mart_search_term", "build_mart_country",
                         "build_mart_product", "build_mart_product_group"}


def _rendered(storage: str) -> dict[str, str]:
    """The digest of every manifest step and of each existing publish pair."""
    from sql.harness import MANIFEST_PATH, render_inputs
    from pmax_pack.runner import load_manifest, render
    from pmax_pack.statements import statements

    config, ctx = render_inputs(as_of=date(2026, 8, 25), window_start=date(2026, 5, 27),
                                storage=storage)
    manifest = load_manifest(MANIFEST_PATH)
    out = {f"step:{step.name}": _digest(render(step, config, ctx)) for step in manifest.steps}
    publish = next(s for s in manifest.steps if s.name == "publish_reporting")
    parts = statements(render(publish, config, ctx))
    for table in EXISTING_REPORTING:
        out[f"publish:{table}"] = _digest("\n;\n".join(
            p for p in parts if (p.lstrip().startswith("TRUNCATE") or p.lstrip().startswith("INSERT"))
            and f".{table}`" in p.split("\n", 1)[0]))
    return out


def test_the_carried_campaign_label_changes_the_five_breakdown_mart_builds_only(monkeypatch):
    """Without the carried line every step renders as before the label
    change; with it, in both storage modes, the five breakdown mart builds
    differ and nothing else: no existing step and none of the eight
    published outputs."""
    from pmax_pack import runner

    with_label = {storage: _rendered(storage) for storage in ("window", "incremental")}
    real = runner._campaign_as_of

    def without_carried(project: str, marts_dataset: str):
        bound = real(project, marts_dataset)

        def campaign_as_of(facts: str) -> str:
            sql = bound(facts)
            assert CARRIED_LINE in sql
            return sql.replace(CARRIED_LINE, "")

        return campaign_as_of

    monkeypatch.setattr(runner, "_campaign_as_of", without_carried)
    for storage, current in with_label.items():
        before = _rendered(storage)
        changed = {key for key in current if current[key] != before[key]}
        assert changed == {f"step:{name}" for name in BREAKDOWN_MART_BUILDS}, (storage, changed)
    # None of the five is a step the eight existing outputs are pinned on.
    pinned = json.loads((PINS / "existing_lineage.json").read_text())
    assert not BREAKDOWN_MART_BUILDS & set(pinned["steps"])

if __name__ == "__main__":
    if sys.argv[1:] == ["--record"]:
        sys.path.insert(0, str(PRODUCT / "tests" / "sql"))
        _record()
