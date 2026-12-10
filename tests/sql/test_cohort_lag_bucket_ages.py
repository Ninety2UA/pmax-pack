"""Each Google lag bucket counts from the age at which it ends.

The rendered production chain runs in DuckDB on one invented click day with
one lag row in every bucket Google reports, plus one of unknown lag, for one
90-day action under a 90-day reporting window. The ladder holds every bucket
boundary, so each age shows which buckets its prefix sums. Each bucket holds
one conversion and a value that is a distinct power of two, so a prefix's
value names exactly the buckets it holds.

Every id, date and figure here is invented.
"""
from __future__ import annotations

from datetime import date
from typing import Any

import duckdb
import pytest

from test_cohort_closed_action_buckets import (
    LONG, _build, _cells, _lag, _seed, _snapshot,
)

# Google's lag buckets in order, each with the day on which it ends.
BUCKETS = (
    ("LESS_THAN_ONE_DAY", 1), ("ONE_TO_TWO_DAYS", 2), ("TWO_TO_THREE_DAYS", 3),
    ("THREE_TO_FOUR_DAYS", 4), ("FOUR_TO_FIVE_DAYS", 5), ("FIVE_TO_SIX_DAYS", 6),
    ("SIX_TO_SEVEN_DAYS", 7), ("SEVEN_TO_EIGHT_DAYS", 8), ("EIGHT_TO_NINE_DAYS", 9),
    ("NINE_TO_TEN_DAYS", 10), ("TEN_TO_ELEVEN_DAYS", 11),
    ("ELEVEN_TO_TWELVE_DAYS", 12), ("TWELVE_TO_THIRTEEN_DAYS", 13),
    ("THIRTEEN_TO_FOURTEEN_DAYS", 14), ("FOURTEEN_TO_TWENTY_ONE_DAYS", 21),
    ("TWENTY_ONE_TO_THIRTY_DAYS", 30), ("THIRTY_TO_FORTY_FIVE_DAYS", 45),
    ("FORTY_FIVE_TO_SIXTY_DAYS", 60), ("SIXTY_TO_NINETY_DAYS", 90),
)
UNKNOWN_VALUE = float(2 ** len(BUCKETS))
LADDER = tuple(day for _, day in BUCKETS)


@pytest.fixture(scope="module")
def every_bucket() -> dict[str, list[dict[str, Any]]]:
    click = date(2026, 5, 23)
    lag = [_lag(click, LONG, bucket, 1.0, float(2 ** index))
           for index, (bucket, _) in enumerate(BUCKETS)]
    lag.append(_lag(click, LONG, "UNKNOWN", 1.0, UNKNOWN_VALUE))
    count = float(len(lag))
    value = float(2 ** (len(BUCKETS) + 1) - 1)
    connection = duckdb.connect(":memory:", config={"threads": 1})
    _seed(connection, click=click, lag=lag, conv={LONG: (count, value)},
          volume=(count, value, count, value), snapshots=[_snapshot(LONG, 90)])
    return _build(connection, 90, LADDER)


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
@pytest.mark.parametrize("basis", ["CONVERSION_ACTION", "PRIMARY", "ALL_CONVERSIONS"])
def test_each_lag_bucket_counts_from_the_age_at_which_it_ends(
    every_bucket, grain: str, basis: str,
) -> None:
    cells = _cells(every_bucket[grain], basis, LONG if basis == "CONVERSION_ACTION" else None)
    assert set(cells) == set(LADDER)
    for age in LADDER:
        held = [index for index, (_, end) in enumerate(BUCKETS) if end <= age]
        cell = cells[age]
        assert cell["provenance"] == "measured", cell
        assert cell["cohorted_conversions"] == float(len(held)), (age, cell)
        assert cell["cohorted_value"] == float(sum(2 ** index for index in held)), (age, cell)


@pytest.mark.parametrize("grain", ["campaign", "asset_group"])
def test_a_bucket_of_unknown_lag_counts_at_no_age(every_bucket, grain: str) -> None:
    cells = _cells(every_bucket[grain], "CONVERSION_ACTION", LONG)
    for cell in cells.values():
        assert cell["cohorted_value"] < UNKNOWN_VALUE, cell
        assert (cell["unknown_lag_conversions"], cell["unknown_lag_value"]) == (
            1.0, UNKNOWN_VALUE,
        ), cell
