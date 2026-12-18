"""The per-statement dry-run splitter shared by the runtime and phase 68."""
from __future__ import annotations

import re
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest

from pmax_pack.statements import UnvalidatedConstruct, dry_run_statements, statements

PRODUCT = Path(__file__).resolve().parents[2]


def test_splitter_keeps_literals_and_drops_comments():
    sql = "SELECT ';' AS a; -- c;\n/* x; */ SELECT `t;1`.b FROM x;\nSELECT \"\"\"a;b\"\"\""
    assert statements(sql) == ["SELECT ';' AS a", "SELECT `t;1`.b FROM x",
                               'SELECT """a;b"""']
    with pytest.raises(ValueError):
        statements("SELECT 'open")
    with pytest.raises(ValueError):
        statements("SELECT 1 /* open")


def test_transaction_keywords_are_left_out_and_numbers_count_them():
    sql = "BEGIN TRANSACTION; DELETE FROM t WHERE TRUE; INSERT INTO t SELECT 1; COMMIT TRANSACTION"
    assert dry_run_statements(sql) == [
        (2, "DELETE FROM t WHERE TRUE"), (3, "INSERT INTO t SELECT 1"),
    ]


def test_a_temp_table_is_validated_as_its_select_and_inlined_where_read():
    sql = ("CREATE TEMP TABLE cells AS SELECT 1 AS c; "
           "INSERT INTO t SELECT c FROM cells; INSERT INTO u SELECT c from cells AS x")
    assert dry_run_statements(sql) == [
        (1, "SELECT 1 AS c"),
        (2, "INSERT INTO t SELECT c FROM (SELECT 1 AS c) AS cells"),
        (3, "INSERT INTO u SELECT c FROM (SELECT 1 AS c) AS cells AS x"),
    ]


@pytest.mark.parametrize("statement", [
    "DECLARE x INT64 DEFAULT 1", "CALL p.d.proc()", "EXECUTE IMMEDIATE 'SELECT 1'",
    "IF TRUE THEN SELECT 1; END IF", "FOR r IN (SELECT 1) DO SELECT 1; END FOR",
    "WHILE FALSE DO SELECT 1; END WHILE", "CREATE TEMP FUNCTION f() AS (1)",
])
def test_a_construct_that_cannot_be_dry_run_alone_is_refused(statement):
    with pytest.raises(UnvalidatedConstruct) as caught:
        dry_run_statements(f"SELECT 1; {statement}")
    assert caught.value.number == 2


@pytest.mark.parametrize("storage", ["window", "incremental"])
def test_every_manifest_step_splits_without_an_unvalidated_construct(storage):
    from pmax_pack.config import (
        DEFAULT_COHORT_DAYS, DEFAULT_REPORTING_WINDOW_DAYS, Datasets, Tolerances,
    )
    from pmax_pack.runner import load_manifest, render

    manifest = load_manifest(PRODUCT / "src" / "pmax_pack" / "manifest.yaml")
    config = SimpleNamespace(
        deployment=SimpleNamespace(project="fixture-project"), datasets=Datasets(),
        cohort_days=list(DEFAULT_COHORT_DAYS),
        reporting_window_days=DEFAULT_REPORTING_WINDOW_DAYS,
        storage=storage, tolerances=Tolerances(), env="ci",
    )
    ctx = SimpleNamespace(as_of=date(2026, 1, 31), run_id="fixture",
                          window_start=date(2025, 11, 2))
    assert len(manifest.steps) == 119
    scripts = 0
    for step in manifest.steps:
        sql = render(step, config, ctx)
        split = dry_run_statements(sql)
        assert split, step.name
        if len(statements(sql)) > 1:
            scripts += 1
        temporary = re.findall(r"CREATE TEMP TABLE (\w+)", sql, flags=re.IGNORECASE)
        for _, statement in split:
            assert not re.match(r"(BEGIN|COMMIT|CREATE TEMP)\b", statement, re.I), step.name
            for name in temporary:
                # A temporary relation is read only through its inlined SELECT.
                bare = re.sub(rf"\) AS {name}\b", "", statement)
                assert not re.search(rf"\b{name}\b(?!\.)", bare), (step.name, name)
    # Each breakdown mart build is a script too.
    assert scripts == 18
