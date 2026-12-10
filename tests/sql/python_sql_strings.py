"""SQL text written in the package's Python modules, for the SQL lints.

The manifest templates are not the only SQL the pipeline submits: the
observe, ledger, loader, parity and CLI modules build statements in Python.
This helper hands those strings to the same checks the templates get.
"""
from __future__ import annotations

import ast
from dataclasses import dataclass
from pathlib import Path

PACKAGE = Path(__file__).parents[2] / "src" / "pmax_pack"
# An f-string field becomes this identifier, so `{project}.{dataset}.table`
# still parses as a three-part table name.
PLACEHOLDER = "placeholder_x"


@dataclass(frozen=True)
class PythonString:
    """One string literal or f-string from a package module (no docstrings)."""

    module: str
    line: int
    text: str


def _docstring_ids(tree: ast.AST) -> set[int]:
    owners = (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)
    return {
        id(node.body[0].value)
        for node in ast.walk(tree)
        if isinstance(node, owners)
        and node.body
        and isinstance(node.body[0], ast.Expr)
        and isinstance(node.body[0].value, ast.Constant)
    }


def python_strings(package: Path = PACKAGE) -> list[PythonString]:
    """Every whole string literal and f-string in the package's modules."""
    out = []
    for path in sorted(package.glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        skip = _docstring_ids(tree)
        for node in ast.walk(tree):
            if isinstance(node, ast.JoinedStr):
                skip.update(id(value) for value in node.values)
        for node in ast.walk(tree):
            if id(node) in skip:
                continue
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                text = node.value
            elif isinstance(node, ast.JoinedStr):
                text = "".join(
                    value.value if isinstance(value, ast.Constant) else PLACEHOLDER
                    for value in node.values
                )
            else:
                continue
            out.append(PythonString(path.name, node.lineno, text))
    return out
