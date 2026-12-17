"""The memory stress script runs both stages end to end at a small size."""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

from pmax_pack.extract import POOLED_FAMILIES, QUERY_FAMILIES

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "stress_breakdown_extract.py"


def test_the_stress_run_lands_every_chunk_retries_one_fetch_and_reports_each_stage():
    result = subprocess.run(
        [sys.executable, str(SCRIPT), "--accounts", "2", "--rows", "70", "--row-bytes", "200",
         "--window-days", "20", "--fact-rows-per-day", "3"],
        capture_output=True, text=True, timeout=300, check=False,
    )
    assert result.returncode == 0, result.stderr
    report = json.loads(result.stdout)
    assert report["retried_fetch"] is True
    # The chunks of a 21-day window per breakdown table (three of 7 days, or
    # the whole window), two accounts, one retry, and every query of families
    # A to D once per account.
    chunks = {"breakdown_placement": 3, "breakdown_search_term": 3, "breakdown_country": 1,
              "breakdown_product": 1, "breakdown_product_group": 1}
    assert set(report["breakdowns"]) == set(chunks)
    queries = sum(len(QUERY_FAMILIES[family]) for family in POOLED_FAMILIES)
    assert report["fetches"] == sum(chunks.values()) * 2 + 1 + queries * 2
    for name, stats in report["breakdowns"].items():
        assert stats == {"chunks_planned": chunks[name], "chunks_fetched": chunks[name],
                         "parts_loaded": chunks[name], "rows": 2 * 21 * 10}
    # The load stage runs as a night's run: it reads the coverage back, one
    # row per breakdown table, account and day of the 21-day window, each
    # from answers of the account the request named.
    assert (report["coverage_reads"], report["coverage_rows"]) == (1, 5 * 2 * 21)
    assert set(report["peaks"]) == {"extract", "load"}
    assert all(peak["peak_bytes"] > 0 and peak["source"] for peak in report["peaks"].values())
    if not report["peaks"]["extract"]["source"].startswith("memory group"):
        assert report["verdict"].startswith("diagnosis only")
