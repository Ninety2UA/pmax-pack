"""Split a rendered manifest step into the statements a dry run can validate.

BigQuery documents that a dry run of a multi-statement query stops at the
first DDL statement and does not support TEMP TABLE, so a script's later
statements are never looked at:
https://docs.cloud.google.com/bigquery/docs/multi-statement-queries#dry-run

``dry_run_statements`` therefore lists each statement on its own: the
transaction keywords are left out, a ``CREATE TEMP TABLE x AS <select>`` is
validated as its SELECT, and that SELECT is inlined where a later statement
reads ``FROM x``. A construct it cannot validate this way raises
``UnvalidatedConstruct``. No validation table is ever created.

The runtime dry run (``runner.run_manifest``) and the phase-68 and twin dry
runs (``deploy/lib/manifest_dry_run.py``) share this module.
"""
from __future__ import annotations

import re

TRANSACTION_KEYWORDS = frozenset({"BEGIN TRANSACTION", "COMMIT TRANSACTION"})
_TEMP_TABLE = re.compile(
    r"CREATE TEMP TABLE ([A-Za-z_][A-Za-z_0-9]*) AS\s+(.+)",
    flags=re.IGNORECASE | re.DOTALL,
)
_UNVALIDATED = re.compile(
    r"(?:CREATE TEMP|DECLARE|CALL|EXECUTE|IF|FOR|WHILE)\b", flags=re.IGNORECASE,
)


class UnvalidatedConstruct(ValueError):
    """A statement a per-statement dry run cannot validate."""

    def __init__(self, number: int, statement: str) -> None:
        self.number = number
        head = " ".join(statement.split()[:3])
        super().__init__(f"statement {number} ({head} ...) cannot be dry run alone")


def statements(sql: str) -> list[str]:
    """Split on unquoted semicolons, retaining literals and dropping comments."""
    result, parts = [], []
    cursor = 0
    while cursor < len(sql):
        char = sql[cursor]
        if sql.startswith("--", cursor) or char == "#":
            end = sql.find("\n", cursor)
            cursor = len(sql) if end < 0 else end + 1
            parts.append("\n")
        elif sql.startswith("/*", cursor):
            end = sql.find("*/", cursor + 2)
            if end < 0:
                raise ValueError("unterminated SQL comment")
            cursor = end + 2
            parts.append(" ")
        elif char in ("'", '"', "`"):
            delimiter = char * 3 if sql.startswith(char * 3, cursor) else char
            start = cursor
            cursor += len(delimiter)
            while cursor < len(sql):
                if sql[cursor] == "\\":
                    cursor += 2
                elif sql.startswith(delimiter, cursor):
                    cursor += len(delimiter)
                    break
                else:
                    cursor += 1
            else:
                raise ValueError("unterminated quoted SQL")
            parts.append(sql[start:cursor])
        elif char == ";":
            if "".join(parts).strip():
                result.append("".join(parts).strip())
            parts = []
            cursor += 1
        else:
            parts.append(char)
            cursor += 1
    if "".join(parts).strip():
        result.append("".join(parts).strip())
    return result


def dry_run_statements(sql: str) -> list[tuple[int, str]]:
    """The statements to dry run for one rendered step, as (number, sql).

    ``number`` is the statement's 1-based position in the script, counting the
    transaction keywords, so an error names the statement an operator sees.
    """
    items: list[tuple[int, str]] = []
    temporary: dict[str, str] = {}
    for number, statement in enumerate(statements(sql), 1):
        if statement.upper() in TRANSACTION_KEYWORDS:
            continue
        match = _TEMP_TABLE.fullmatch(statement)
        if match:
            temporary[match[1]] = match[2]
            statement = match[2]
        else:
            for name, query in temporary.items():
                statement = re.sub(
                    rf"\bFROM\s+{re.escape(name)}\b",
                    lambda _, query=query, name=name: f"FROM ({query}) AS {name}",
                    statement, flags=re.IGNORECASE,
                )
        if _UNVALIDATED.match(statement):
            raise UnvalidatedConstruct(number, statement)
        items.append((number, statement))
    return items
