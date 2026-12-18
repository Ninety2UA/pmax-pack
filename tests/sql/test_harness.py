"""The SQL harness's own helpers: fixture rows by batch store what row by row stores.

Each test builds the same table twice, once through the batch path and once
row by row as the fixtures always inserted, and compares the rows in rowid
order, the Python type of every value, the column types and the error.
"""
from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal

import duckdb
import pytest
from sqlglot import exp, parse, parse_one
from sqlglot.errors import ParseError

import harness
from pmax_pack.runner import load_manifest

COLUMNS = [("n", "DECIMAL(38,9)"), ("d", "DATE"), ("t", "TIMESTAMP"), ("b", "BOOLEAN"), ("s", "VARCHAR"),
           ("i", "BIGINT")]


def _build(rows, mode, monkeypatch, columns=COLUMNS, target=None):
    """The table's state and the error, or None, after inserting `rows` in `mode`."""
    monkeypatch.setenv("PMAX_TEST_FIXTURE_INSERT", mode)
    connection = duckdb.connect()
    if target is None:
        definition = ", ".join(f'"{name}" {kind}' for name, kind in columns)
        connection.execute(f'CREATE TABLE "fixture" ({definition})')
        target = '"fixture"'
    else:
        connection.execute("CREATE SCHEMA raw")
        connection.execute(f"CREATE TABLE {target} ({', '.join(f'{n} {k}' for n, k in columns)})")
    error = None
    try:
        harness.insert_rows(connection, target, [kind for _, kind in columns], rows)
    except Exception as caught:  # compared by class
        error = type(caught)
    return harness._table_state(connection, target), error


def _same(rows, monkeypatch, **kwargs):
    batched = _build(rows, "batch", monkeypatch, **kwargs)
    rowwise = _build(rows, "rowwise", monkeypatch, **kwargs)
    assert batched == rowwise
    return batched


def _row(index, **change):
    row = {"n": Decimal("1.5") + index, "d": date(2026, 8, 1), "t": datetime(2026, 8, 1, 5, 0),
           "b": index % 2 == 0, "s": f"text {index}", "i": index}
    row.update(change)
    return tuple(row[name] for name, _ in COLUMNS)


def test_mixed_numbers_in_a_decimal_column_store_the_same(monkeypatch):
    rows = [_row(0, n=Decimal("2.25")), _row(1, n=1.75), _row(2, n=3), _row(3, n=None)]
    (kinds, stored), error = _same(rows, monkeypatch)
    assert error is None and kinds[0] == "DECIMAL(38,9)"
    assert [value[0][0] for value in stored] == ["Decimal", "Decimal", "Decimal", "NoneType"]


def test_dates_and_timestamps_as_values_text_and_null_store_the_same(monkeypatch):
    rows = [_row(0), _row(1, d="2026-08-02", t="2026-08-02 06:00:00"), _row(2, d=None, t=None)]
    (_, stored), error = _same(rows, monkeypatch)
    assert error is None
    assert [row[1] for row in stored] == [("date", repr(date(2026, 8, 1))), ("date", repr(date(2026, 8, 2))),
                                         ("NoneType", "None")]


def test_a_null_in_every_column_booleans_and_text_store_the_same(monkeypatch):
    rows = [tuple(None if position == column else value for position, value in enumerate(_row(column)))
            for column in range(len(COLUMNS))]
    (_, stored), error = _same(rows, monkeypatch)
    assert error is None and len(stored) == len(COLUMNS)


@pytest.mark.parametrize("count", [0, 1, 100, 101, 250])
def test_rows_across_the_batch_boundary_keep_their_order(monkeypatch, count):
    (_, stored), error = _same([_row(index) for index in range(count)], monkeypatch)
    assert error is None
    assert [row[5] for row in stored] == [("int", str(index)) for index in range(count)]


@pytest.mark.parametrize("bad", ["short", "long"])
def test_a_row_of_the_wrong_width_raises_and_keeps_what_row_by_row_keeps(monkeypatch, bad):
    rows = [_row(index) for index in range(5)]
    rows[3] = rows[3][:-1] if bad == "short" else rows[3] + ("extra",)
    _, error = _same(rows, monkeypatch)
    assert error is not None


def test_rows_that_would_flatten_into_a_valid_batch_still_raise(monkeypatch):
    columns = [("a", "BIGINT"), ("b", "BIGINT")]
    (_, stored), error = _same([(1,), (2, 3, 4)], monkeypatch, columns=columns)
    assert error is not None and stored == []


@pytest.mark.parametrize("rows", [["ab"], [{"a": 1, "b": 2}]], ids=["string", "dict"])
def test_rows_that_are_not_tuples_or_lists_take_the_row_by_row_path(monkeypatch, rows):
    columns = [("a", "VARCHAR"), ("b", "VARCHAR")]
    # Flattened, "ab" would store ("a", "b") and the dict its keys.
    batched = _build(rows, "batch", monkeypatch, columns=columns)
    assert batched == _build(rows, "rowwise", monkeypatch, columns=columns)
    assert batched[0][1] != [[("str", "'a'"), ("str", "'b'")]]


def test_a_value_that_cannot_convert_keeps_the_rows_before_it(monkeypatch):
    rows = [_row(index) for index in range(250)]
    rows[149] = _row(149, i="not a number")
    (_, stored), error = _same(rows, monkeypatch)
    assert error is duckdb.ConversionException
    assert len(stored) == 149


def test_a_schema_qualified_target_stores_the_same(monkeypatch):
    (_, stored), error = _same([_row(index) for index in range(3)], monkeypatch, target="raw.rows")
    assert error is None and len(stored) == 3


def test_rowwise_sends_no_batch_statement(monkeypatch):
    statements = []

    class Recording:
        def __init__(self, connection):
            self.connection = connection

        def execute(self, sql, *args):
            statements.append(sql)
            return self.connection.execute(sql, *args)

        def executemany(self, sql, *args):
            statements.append(sql)
            return self.connection.executemany(sql, *args)

    monkeypatch.setenv("PMAX_TEST_FIXTURE_INSERT", "rowwise")
    connection = duckdb.connect()
    connection.execute('CREATE TABLE "t" (a BIGINT)')
    harness.insert_rows(Recording(connection), '"t"', ["BIGINT"], [(1,), (2,)])
    assert statements == ['INSERT INTO "t" VALUES (?)']
    monkeypatch.setenv("PMAX_TEST_FIXTURE_INSERT", "batch")
    statements.clear()
    harness.insert_rows(Recording(connection), '"t"', ["BIGINT"], [(3,), (4,)])
    assert statements == ['INSERT INTO "t" VALUES (CAST(? AS BIGINT)), (CAST(? AS BIGINT))']


def test_compare_fails_when_the_two_paths_differ(monkeypatch):
    monkeypatch.setenv("PMAX_TEST_FIXTURE_INSERT", "compare")
    connection = duckdb.connect()
    connection.execute('CREATE TABLE "t" (a BIGINT, b VARCHAR)')
    harness.insert_rows(connection, '"t"', ["BIGINT", "VARCHAR"], [(1, "x"), (2, "y")])
    assert connection.execute('SELECT * FROM "t" ORDER BY rowid').fetchall() == [(1, "x"), (2, "y")]
    original = harness._insert_batched

    def reversed_batches(connection, table, kinds, rows):
        original(connection, table, kinds, list(reversed(rows)))

    monkeypatch.setattr(harness, "_insert_batched", reversed_batches)
    with pytest.raises(AssertionError, match="differs by batch from row by row"):
        harness.insert_rows(connection, '"t"', ["BIGINT", "VARCHAR"], [(3, "p"), (4, "q")])


def test_an_unknown_mode_is_an_error(monkeypatch):
    monkeypatch.setenv("PMAX_TEST_FIXTURE_INSERT", "fast")
    with pytest.raises(ValueError, match="PMAX_TEST_FIXTURE_INSERT"):
        harness.insert_rows(duckdb.connect(), '"t"', ["BIGINT"], [(1,)])


# --- translation memo ---------------------------------------------------------

MEMO_TEXT = "SELECT 1 AS translation_memo_probe WHERE @flag"


@pytest.fixture
def counted_parse(monkeypatch):
    """Fresh memos and a count of the parses the harness makes."""
    monkeypatch.setattr(harness, "_STATEMENTS_MEMO", {})
    monkeypatch.setattr(harness, "_INSERT_QUERY_MEMO", {})
    calls = []
    real = harness.parse

    def parse(text, **kwargs):
        calls.append(text)
        return real(text, **kwargs)

    monkeypatch.setattr(harness, "parse", parse)
    return calls


def _uncached(monkeypatch, sql, params):
    monkeypatch.setenv("PMAX_TEST_SQL_MEMO", "0")
    try:
        return harness.duckdb_statements(sql, params)
    finally:
        monkeypatch.delenv("PMAX_TEST_SQL_MEMO")


def test_a_second_call_with_the_same_text_returns_the_first_result_without_a_parse(counted_parse, monkeypatch):
    monkeypatch.delenv("PMAX_TEST_SQL_MEMO", raising=False)
    first = harness.duckdb_statements(MEMO_TEXT, {"flag": True})
    second = harness.duckdb_statements(MEMO_TEXT, {"flag": True})
    assert second == first
    assert second is not first
    assert len(counted_parse) == 1


@pytest.mark.parametrize("one, other", [
    pytest.param(True, 1, id="True against 1"),
    pytest.param(harness._Literal("'a'"), "'a'", id="a quoted literal against its plain text"),
])
def test_parameter_values_that_compare_equal_are_two_entries_with_their_own_results(
        counted_parse, monkeypatch, one, other):
    monkeypatch.delenv("PMAX_TEST_SQL_MEMO", raising=False)
    sql = "SELECT @value AS v"
    assert harness.duckdb_statements(sql, {"value": one}) == _uncached(monkeypatch, sql, {"value": one})
    assert harness.duckdb_statements(sql, {"value": other}) == _uncached(monkeypatch, sql, {"value": other})
    assert len(harness._STATEMENTS_MEMO) == 2


def test_changing_a_returned_list_does_not_change_the_next_result(counted_parse, monkeypatch):
    monkeypatch.delenv("PMAX_TEST_SQL_MEMO", raising=False)
    first = harness.duckdb_statements(MEMO_TEXT, {"flag": True})
    expected = list(first)
    first.append("DROP TABLE changed_by_the_caller")
    first[0] = "changed by the caller"
    assert harness.duckdb_statements(MEMO_TEXT, {"flag": True}) == expected


def test_memo_off_parses_on_every_call(counted_parse, monkeypatch):
    monkeypatch.setenv("PMAX_TEST_SQL_MEMO", "0")
    results = [harness.duckdb_statements(MEMO_TEXT, {"flag": True}) for _ in range(3)]
    assert results[0] == results[1] == results[2]
    assert len(counted_parse) == 3
    assert harness._STATEMENTS_MEMO == {}


def test_compare_parses_on_every_call_and_fails_on_a_changed_stored_value(counted_parse, monkeypatch):
    monkeypatch.setenv("PMAX_TEST_SQL_MEMO", "compare")
    expected = harness.duckdb_statements(MEMO_TEXT, {"flag": True})
    assert harness.duckdb_statements(MEMO_TEXT, {"flag": True}) == expected
    assert len(counted_parse) == 2
    (key,) = harness._STATEMENTS_MEMO
    harness._STATEMENTS_MEMO[key] = ("SELECT 2",)
    with pytest.raises(AssertionError, match="differs from a fresh one"):
        harness.duckdb_statements(MEMO_TEXT, {"flag": True})


def test_a_text_that_does_not_parse_raises_on_every_call_and_is_not_stored(counted_parse, monkeypatch):
    monkeypatch.delenv("PMAX_TEST_SQL_MEMO", raising=False)
    for _ in range(2):
        with pytest.raises(ParseError):
            harness.duckdb_statements("SELECT FROM WHERE (")
    assert len(counted_parse) == 2
    assert harness._STATEMENTS_MEMO == {}


def test_an_unknown_memo_mode_is_an_error(monkeypatch):
    monkeypatch.setenv("PMAX_TEST_SQL_MEMO", "yes")
    with pytest.raises(ValueError, match="PMAX_TEST_SQL_MEMO"):
        harness.duckdb_statements(MEMO_TEXT, {"flag": True})


def test_the_harness_under_both_import_names_gives_equal_results(monkeypatch):
    import sql.harness as unit_harness

    monkeypatch.delenv("PMAX_TEST_SQL_MEMO", raising=False)
    assert unit_harness is not harness
    for params in ({"flag": True}, {"flag": False}):
        assert unit_harness.duckdb_statements(MEMO_TEXT, params) == harness.duckdb_statements(MEMO_TEXT, params)


def test_insert_query_reuses_the_body_of_a_rendered_text_and_raises_each_time_for_a_missing_target(
        counted_parse, monkeypatch):
    monkeypatch.delenv("PMAX_TEST_SQL_MEMO", raising=False)
    manifest = load_manifest(harness.MANIFEST_PATH)
    config, ctx = harness.render_inputs()
    first = harness.insert_query(manifest, config, ctx, "publish_reporting", "cohort_asset")
    parses = len(counted_parse)
    assert harness.insert_query(manifest, config, ctx, "publish_reporting", "cohort_asset") == first
    assert len(counted_parse) == parses
    monkeypatch.setenv("PMAX_TEST_SQL_MEMO", "0")
    assert harness.insert_query(manifest, config, ctx, "publish_reporting", "cohort_asset") == first
    for _ in range(2):
        with pytest.raises(AssertionError, match="INSERT into no_such_table not found"):
            harness.insert_query(manifest, config, ctx, "publish_reporting", "no_such_table")
    assert "no_such_table" not in {target for _, target in harness._INSERT_QUERY_MEMO}


# --- parse memo ---------------------------------------------------------------

PARSE_TEXT = "SELECT a /* kept */ FROM t; INSERT INTO u SELECT b FROM v -- end\n"


def _dumps(trees):
    return [None if tree is None else tree.dump() for tree in trees]


@pytest.fixture
def counted_trees(monkeypatch):
    """A fresh tree memo and a count of the parses the harness makes."""
    monkeypatch.setattr(harness, "_TREES_MEMO", {})
    monkeypatch.delenv("PMAX_TEST_SQL_MEMO", raising=False)
    calls = []
    for name in ("parse", "parse_one"):
        real = getattr(harness, name)

        def counted(text, real=real, **kwargs):
            calls.append(text)
            return real(text, **kwargs)

        monkeypatch.setattr(harness, name, counted)
    return calls


def test_two_parses_of_a_text_give_equal_trees_that_are_not_the_same_objects(counted_trees):
    first = harness.parse_bigquery(PARSE_TEXT)
    second = harness.parse_bigquery(PARSE_TEXT)
    assert _dumps(second) == _dumps(first) == _dumps(parse(PARSE_TEXT, read="bigquery"))
    assert all(a is not b for a, b in zip(first, second))
    assert len(counted_trees) == 1


def test_parse_one_keeps_its_answers_for_one_statement_a_block_and_comments(counted_trees):
    for text in ("SELECT 1 /* one */", PARSE_TEXT):
        expected = parse_one(text, read="bigquery").dump()
        assert harness.parse_one_bigquery(text).dump() == expected
        assert harness.parse_one_bigquery(text).dump() == expected
    assert len(counted_trees) == 2


@pytest.mark.parametrize("text", ["", ";"])
def test_empty_input_answers_as_sqlglot_does_on_every_call(counted_trees, text):
    for _ in range(2):
        assert harness.parse_bigquery(text) == parse(text, read="bigquery") == [None]
        with pytest.raises(ParseError, match="No expression was parsed"):
            harness.parse_one_bigquery(text)


def test_changing_a_tree_that_was_handed_out_does_not_change_the_next_trees(counted_trees):
    expected = _dumps(harness.parse_bigquery(PARSE_TEXT))
    changed = harness.parse_bigquery(PARSE_TEXT)
    changed[0].set("where", exp.Where(this=exp.false()))
    changed[1].this.replace(exp.to_table("changed_by_the_caller"))
    changed.append(None)
    assert _dumps(harness.parse_bigquery(PARSE_TEXT)) == expected
    one = harness.parse_one_bigquery(PARSE_TEXT)
    one.expressions[0].add_comments(["changed by the caller"])
    assert harness.parse_one_bigquery(PARSE_TEXT).dump() == parse_one(PARSE_TEXT, read="bigquery").dump()


def test_a_text_that_does_not_parse_raises_on_every_call_and_is_never_kept(counted_trees):
    for _ in range(2):
        with pytest.raises(ParseError):
            harness.parse_bigquery("SELECT FROM WHERE (")
        with pytest.raises(ParseError):
            harness.parse_one_bigquery("SELECT FROM WHERE (")
    assert len(counted_trees) == 4
    assert harness._TREES_MEMO == {}


def test_parse_memo_off_parses_on_every_call(counted_trees, monkeypatch):
    monkeypatch.setenv("PMAX_TEST_SQL_MEMO", "0")
    for _ in range(3):
        harness.parse_bigquery(PARSE_TEXT)
        harness.parse_one_bigquery(PARSE_TEXT)
    assert len(counted_trees) == 6
    assert harness._TREES_MEMO == {}


def test_parse_compare_fails_when_a_kept_tree_differs_even_in_a_comment(counted_trees, monkeypatch):
    monkeypatch.setenv("PMAX_TEST_SQL_MEMO", "compare")
    harness.parse_bigquery(PARSE_TEXT)
    harness.parse_bigquery(PARSE_TEXT)
    assert len(counted_trees) == 2
    (key,) = harness._TREES_MEMO
    kept = harness._TREES_MEMO[key][0]
    kept.expressions[0].comments = [" changed "]
    assert kept == parse(PARSE_TEXT, read="bigquery")[0]
    with pytest.raises(AssertionError, match="differ from a fresh parse"):
        harness.parse_bigquery(PARSE_TEXT)


def test_parse_compare_fails_when_a_kept_tree_generates_other_sql(counted_trees, monkeypatch):
    # An empty argument list leaves the dump as it was and still changes the SQL.
    monkeypatch.setenv("PMAX_TEST_SQL_MEMO", "compare")
    text = "CREATE TABLE x (a ARRAY<INT64>)"
    harness.parse_bigquery(text)
    (kept,) = harness._TREES_MEMO[("parse", text)]
    array = next(node for node in kept.find_all(exp.DataType) if node.this == exp.DataType.Type.ARRAY)
    before = kept.dump()
    array.set("values", [])
    assert kept.dump() == before
    with pytest.raises(AssertionError, match="differ from a fresh parse"):
        harness.parse_bigquery(text)


def test_compare_fails_when_values_differ_only_inside_duckdb(monkeypatch):
    # DATE 'infinity' and 9999-12-31 reach Python as the same date.
    monkeypatch.setenv("PMAX_TEST_FIXTURE_INSERT", "compare")
    connection = duckdb.connect()
    connection.execute('CREATE TABLE "t" (d DATE)')
    original = harness._insert_batched

    def reversed_batches(connection, table, kinds, rows):
        original(connection, table, kinds, list(reversed(rows)))

    monkeypatch.setattr(harness, "_insert_batched", reversed_batches)
    with pytest.raises(AssertionError, match="differs by batch from row by row"):
        harness.insert_rows(connection, '"t"', ["DATE"], [("infinity",), (date(9999, 12, 31),)])


def test_compare_keeps_a_fixture_that_shares_the_name_of_its_copy(monkeypatch):
    monkeypatch.setenv("PMAX_TEST_FIXTURE_INSERT", "compare")
    connection = duckdb.connect()
    harness.create_table(connection, "fixture_insert_rowwise_copy", [("a", "BIGINT")], [(1,), (2,)])
    assert connection.execute('SELECT a FROM "fixture_insert_rowwise_copy" ORDER BY rowid').fetchall() == [(1,), (2,)]
    assert connection.execute("SELECT count(*) FROM duckdb_tables() WHERE temporary").fetchone() == (0,)


def test_a_deep_expression_parses_as_sqlglot_parses_it_cold_and_warm(counted_trees):
    # Too deep to generate SQL from, and the tests that only parse need none.
    text = "SELECT 1" + " / 2 * 3" * 200
    (expected,) = parse(text, read="bigquery")
    with pytest.raises(RecursionError):
        expected.sql(dialect="bigquery")
    for _ in range(2):
        (tree,) = harness.parse_bigquery(text)
        assert sum(1 for _ in tree.walk()) == sum(1 for _ in expected.walk())
    assert len(counted_trees) == 1


def test_parse_compare_hands_out_what_a_warm_call_hands_out(counted_trees, monkeypatch):
    # A warm copy that shares its nodes lets a caller change the kept trees,
    # which are a tuple; the first copy of a fresh parse is a real one.
    monkeypatch.setenv("PMAX_TEST_SQL_MEMO", "compare")
    real = harness._copies
    monkeypatch.setattr(harness, "_copies", lambda trees: list(trees) if type(trees) is tuple else real(trees))
    harness.parse_bigquery(PARSE_TEXT)[0].set("where", exp.Where(this=exp.false()))
    with pytest.raises(AssertionError, match="differ from a fresh parse"):
        harness.parse_bigquery(PARSE_TEXT)


def test_parse_compare_checks_the_copies_it_hands_out(counted_trees, monkeypatch):
    monkeypatch.setenv("PMAX_TEST_SQL_MEMO", "compare")
    harness.parse_bigquery(PARSE_TEXT)

    def losing_comments(trees):
        copies = [tree.copy() for tree in trees]
        for node in copies[0].walk():
            node.comments = None
        return copies

    monkeypatch.setattr(harness, "_copies", losing_comments)
    with pytest.raises(AssertionError, match="differ from a fresh parse"):
        harness.parse_bigquery(PARSE_TEXT)


def test_an_unknown_insert_mode_is_an_error_without_rows_too(monkeypatch):
    monkeypatch.setenv("PMAX_TEST_FIXTURE_INSERT", "fast")
    with pytest.raises(ValueError, match="PMAX_TEST_FIXTURE_INSERT"):
        harness.insert_rows(duckdb.connect(), '"t"', ["BIGINT"], [])


@pytest.mark.parametrize("column", ["rowid", "ROWID"])
def test_compare_refuses_a_table_whose_own_column_hides_the_row_position(monkeypatch, column):
    monkeypatch.setenv("PMAX_TEST_FIXTURE_INSERT", "compare")
    connection = duckdb.connect()
    connection.execute(f'CREATE TABLE "t" ("{column}" BIGINT)')
    with pytest.raises(ValueError, match="hides the row position"):
        harness.insert_rows(connection, '"t"', ["BIGINT"], [(1,), (2,)])
    assert connection.execute('SELECT count(*) FROM "t"').fetchone() == (0,)


@pytest.mark.parametrize("target", ['"t"', "main.t"])
@pytest.mark.parametrize("permanent_too", [False, True])
def test_compare_works_on_a_temporary_table(monkeypatch, target, permanent_too):
    monkeypatch.setenv("PMAX_TEST_FIXTURE_INSERT", "compare")
    connection = duckdb.connect()
    if permanent_too:
        connection.execute("CREATE TABLE t (other VARCHAR, columns VARCHAR)")
    connection.execute("CREATE TEMP TABLE t (a BIGINT NOT NULL)")
    harness.insert_rows(connection, target, ["BIGINT"], [(1,), (2,)])
    assert connection.execute("SELECT a FROM temp.t ORDER BY rowid").fetchall() == [(1,), (2,)]
    # The copy keeps the constraint: both paths refuse the NULL alike.
    with pytest.raises(duckdb.ConstraintException):
        harness.insert_rows(connection, target, ["BIGINT"], [(3,), (None,)])
    assert connection.execute("SELECT a FROM temp.t ORDER BY rowid").fetchall() == [(1,), (2,), (3,)]


@pytest.mark.parametrize("mode", ["rowwise", "batch"])
def test_a_bad_value_inside_a_transaction_raises_its_own_error(monkeypatch, mode):
    monkeypatch.setenv("PMAX_TEST_FIXTURE_INSERT", mode)
    connection = duckdb.connect()
    connection.execute("CREATE TABLE t (a BIGINT)")
    connection.execute("BEGIN TRANSACTION")
    with pytest.raises(duckdb.ConversionException, match="Could not convert string 'bad' to INT64"):
        harness.insert_rows(connection, "t", ["BIGINT"], [(1,), ("bad",)])
    connection.execute("ROLLBACK")
    assert connection.execute("SELECT count(*) FROM t").fetchone() == (0,)


def test_a_bigquery_numeric_keeps_nine_decimal_places_in_duckdb():
    """NUMERIC is DECIMAL(38, 9): a micro survives a cast. DuckDB divides two
    decimals as a double, and a cost of six decimals comes back exact once it
    is stored as NUMERIC again, as a mart column stores it."""
    connection = duckdb.connect()
    sql = harness.duckdb_sql(
        "SELECT CAST(CAST(1234567 AS NUMERIC) / CAST(1000000 AS NUMERIC) AS NUMERIC) AS cost, "
        "CAST(0.000001 AS NUMERIC) AS micro, CAST(1.5 AS NUMERIC(20, 2)) AS kept")
    assert connection.execute(sql).fetchone() == (
        Decimal("1.234567"), Decimal("0.000001"), Decimal("1.50"))


def test_a_table_from_schema_fields_keeps_records_and_repeated_fields():
    from google.cloud.bigquery import SchemaField

    connection = duckdb.connect()
    harness.create_table_from_fields(connection, "links", [
        SchemaField("reasons", "STRING", mode="REPEATED"),
        SchemaField("entries", "RECORD", mode="REPEATED", fields=[
            SchemaField("topic", "STRING"), SchemaField("type", "STRING")]),
        SchemaField("status", "STRING"),
    ])
    connection.execute("INSERT INTO links VALUES (['A', 'B'], [{'topic': 'T', 'type': 'L'}], 'X')")
    assert connection.execute("SELECT reasons, entries[1].type, status FROM links").fetchone() == (
        ["A", "B"], "L", "X")
