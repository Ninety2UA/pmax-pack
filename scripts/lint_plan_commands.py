#!/usr/bin/env python3
"""Check every gcloud and bq command a ladder plan prints.

Reads `deploy/deploy.sh --plan` output. For each printed gcloud command the
command path and every flag must exist in the installed Cloud SDK's static
command tree (data/cli/gcloud_completions.py). For each printed bq command the
global flags must come before the subcommand and exist in data/cli/bq.json, and
the subcommand flags must appear in `bq help SUBCOMMAND`. The SQL of every
printed `bq query` must parse with sqlglot in the BigQuery dialect; the bodies
of procedural blocks (IF ... THEN ... END IF, FOR ... DO ... END FOR) are
unwrapped first so the statements inside them are parsed too. A printed
`--maximum_bytes_billed` must cover 10 MiB for every table and INFORMATION_SCHEMA
view each statement reads, summed over the statements of one command: the
minimum on-demand BigQuery bills per table, and a cap bounds a script whole.

Offline and read-only: nothing is cached, nothing reaches a project. The SDK
root comes from CLOUDSDK_ROOT_DIR or the resolved `gcloud` on PATH.

Usage:
    python3 scripts/lint_plan_commands.py PLAN_OUTPUT [PLAN_OUTPUT ...]
"""
from __future__ import annotations

import functools
import importlib.util
import json
import logging
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any

# sqlglot takes most of this file's start time and only the functions that
# parse need it, so each of them imports it itself.
if TYPE_CHECKING:
    from sqlglot import exp

# Leaves the plan prints whose arguments are not a CLI call.
STDIN_NOTE = re.compile(r"^<")
# A printed CLI call: gcloud or bq, optionally behind `env` settings.
CLI_LINE = re.compile(r"^PLAN  (?:env(?: -u \S+| [A-Za-z_][A-Za-z0-9_]*=\S*)* )?(?:gcloud|bq) ")


def split_bash_quoted(line: str) -> list[str]:
    """Split one line of bash `printf %q` words back into arguments."""
    words: list[str] = []
    current: list[str] = []
    started = False
    i = 0
    escapes = {"n": "\n", "t": "\t", "r": "\r", "\\": "\\", "'": "'", '"': '"', "a": "\a",
               "b": "\b", "e": "\x1b", "f": "\f", "v": "\v"}
    while i < len(line):
        ch = line[i]
        if ch == " " and not started:
            i += 1
            continue
        if ch == " ":
            words.append("".join(current))
            current, started = [], False
            i += 1
            continue
        started = True
        if line.startswith("$'", i):
            i += 2
            while i < len(line) and line[i] != "'":
                if line[i] == "\\" and i + 1 < len(line):
                    nxt = line[i + 1]
                    if nxt in escapes:
                        current.append(escapes[nxt])
                        i += 2
                        continue
                    if nxt == "x":
                        current.append(chr(int(line[i + 2:i + 4], 16)))
                        i += 4
                        continue
                    if nxt in "01234567":
                        digits = re.match(r"[0-7]{1,3}", line[i + 1:]).group(0)
                        current.append(chr(int(digits, 8)))
                        i += 1 + len(digits)
                        continue
                current.append(line[i])
                i += 1
            i += 1
        elif ch == "'":
            end = line.find("'", i + 1)
            if end < 0:
                raise ValueError("unterminated quote")
            current.append(line[i + 1:end])
            i = end + 1
        elif ch == "\\" and i + 1 < len(line):
            current.append(line[i + 1])
            i += 2
        else:
            current.append(ch)
            i += 1
    if started:
        words.append("".join(current))
    return words


def sdk_root() -> Path:
    explicit = os.environ.get("CLOUDSDK_ROOT_DIR")
    if explicit:
        return Path(explicit)
    # Test harnesses put fake gcloud and bq first on PATH; the real SDK is the
    # first gcloud whose install holds the static command tree.
    for directory in os.environ.get("PATH", "").split(os.pathsep):
        candidate = Path(directory) / "gcloud"
        if candidate.is_file():
            root = Path(os.path.realpath(candidate)).parent.parent
            if (root / "data/cli/gcloud_completions.py").is_file():
                return root
    raise SystemExit("lint_plan_commands: no Cloud SDK install found; the lint needs its command tree")


@functools.lru_cache(maxsize=1)
def gcloud_tree() -> dict[str, Any]:
    path = sdk_root() / "data/cli/gcloud_completions.py"
    spec = importlib.util.spec_from_file_location("gcloud_static_tree", path)
    if spec is None or spec.loader is None:
        raise SystemExit(f"lint_plan_commands: cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.STATIC_COMPLETION_CLI_TREE


@functools.lru_cache(maxsize=1)
def bq_tree() -> dict[str, Any]:
    return json.loads((sdk_root() / "data/cli/bq.json").read_text(encoding="utf-8"))


HELP_FLAG = re.compile(r"^\s+(?:-[A-Za-z],)?--(?:\[no\])?([a-z_][a-z0-9_]*)\b", re.M)


@functools.lru_cache(maxsize=None)
def _bq_help(*args: str) -> dict[str, bool]:
    """Flag name -> True when absl lists it as boolean (`--[no]name`)."""
    bq = str(sdk_root() / "bin/bq")
    result = subprocess.run([bq, *args], capture_output=True, text=True, check=False,
                            stdin=subprocess.DEVNULL)
    # `bq help` exits 1 after printing the help. Any other end, such as a
    # signal, can leave the list short, and a short list refuses valid flags.
    if result.returncode not in (0, 1):
        raise SystemExit(f"lint_plan_commands: `bq {' '.join(args)}` did not finish (exit {result.returncode})")
    flags = {match.group(1): "[no]" in match.group(0) for match in HELP_FLAG.finditer(result.stdout)}
    if not flags:
        raise SystemExit(f"lint_plan_commands: `bq {' '.join(args)}` listed no flags")
    return flags


@functools.lru_cache(maxsize=None)
def bq_command_flags(command: str) -> frozenset[str]:
    return frozenset(_bq_help("help", command))


@functools.lru_cache(maxsize=1)
def _bq_global_types() -> dict[str, bool]:
    # bq.json omits some global flags (--quiet), so `bq --help` is read too.
    types = dict(_bq_help("--help"))
    for flag, spec in bq_tree().get("flags", {}).items():
        types.setdefault(flag.lstrip("-"), spec.get("type") == "bool")
    return types


@functools.lru_cache(maxsize=1)
def bq_global_flags() -> frozenset[str]:
    return frozenset(_bq_global_types())


def _bq_takes_value(name: str, command: str | None) -> bool:
    """True when `--name` (no `=`) consumes the next word as its value."""
    types = _bq_help("help", command) if command else _bq_global_types()
    if name.startswith("no") and types.get(name[2:]) is True:
        return False
    return types.get(name) is False


def gcloud_words(args: list[str]) -> list[str]:
    """The command path and positionals of a gcloud call, skipping the value
    word of every space-separated value flag (`--project p`)."""
    tree = gcloud_tree()
    node = tree
    words = []
    index = 0
    while index < len(args) and not args[index].startswith("-") and args[index] in node.get("commands", {}):
        node = node["commands"][args[index]]
        words.append(args[index])
        index += 1
    flags = {**tree.get("flags", {}), **node.get("flags", {})}
    while index < len(args):
        arg = args[index]
        index += 1
        if arg.startswith("-"):
            name, has_value, _ = arg.partition("=")
            if not has_value and flags.get(name) not in (None, "bool") and index < len(args):
                index += 1
            continue
        words.append(arg)
    return words


def bq_words(args: list[str]) -> tuple[str | None, list[str]]:
    """The subcommand and positionals of a bq call, skipping the value word of
    every space-separated value flag (`--location EU`)."""
    index = 0
    while index < len(args) and args[index].startswith("-"):
        name, has_value, _ = args[index].lstrip("-").partition("=")
        index += 1
        if not has_value and _bq_takes_value(name, None):
            index += 1
    if index >= len(args):
        return None, []
    command = args[index]
    known = command in bq_tree().get("commands", {})
    positionals = []
    rest = args[index + 1:]
    position = 0
    while position < len(rest):
        arg = rest[position]
        position += 1
        if arg.startswith("-"):
            name, has_value, _ = arg.lstrip("-").partition("=")
            if not has_value and known and _bq_takes_value(name, command):
                position += 1
            continue
        if not STDIN_NOTE.match(arg):
            positionals.append(arg)
    return command, positionals


def _gcloud_flag_known(name: str, node: dict[str, Any], root: dict[str, Any]) -> bool:
    flags = {**root.get("flags", {}), **node.get("flags", {})}
    if name in flags:
        return True
    if name.startswith("--no-") and flags.get("--" + name[5:]) == "bool":
        return True
    return False


def check_gcloud(args: list[str]) -> list[str]:
    tree = gcloud_tree()
    node = tree
    path = ["gcloud"]
    index = 0
    while index < len(args) and not args[index].startswith("-") and args[index] in node.get("commands", {}):
        node = node["commands"][args[index]]
        path.append(args[index])
        index += 1
    findings = []
    if node.get("commands") and len(path) > 1 and not node.get("flags"):
        findings.append(f"{' '.join(path)}: not a command (a group)")
    if len(path) == 1:
        return [f"gcloud {args[:1]}: unknown command"]
    flags = {**tree.get("flags", {}), **node.get("flags", {})}
    while index < len(args):
        arg = args[index]
        index += 1
        if not arg.startswith("--"):
            continue
        name, has_value, _ = arg.partition("=")
        if not _gcloud_flag_known(name, node, tree):
            findings.append(f"{' '.join(path)}: unknown flag {name}")
            continue
        if not has_value and flags.get(name) not in (None, "bool") and index < len(args):
            index += 1  # the value is the next word
    return findings


def check_bq(args: list[str]) -> tuple[list[str], str | None]:
    tree = bq_tree()
    global_flags = bq_global_flags()
    findings = []
    index = 0
    while index < len(args) and args[index].startswith("--"):
        name, has_value, _ = args[index][2:].partition("=")
        bare = name[2:] if name.startswith("no") and name[2:] in global_flags else name
        if bare not in global_flags:
            findings.append(f"bq: unknown global flag --{name}")
        index += 1
        if not has_value and _bq_takes_value(name, None):
            index += 1
    if index >= len(args):
        return findings + ["bq: no subcommand"], None
    command = args[index]
    if command not in tree.get("commands", {}):
        return findings + [f"bq: unknown subcommand {command}"], None
    known = bq_command_flags(command)
    sql = None
    for arg in args[index + 1:]:
        if arg.startswith("--"):
            name = arg[2:].split("=", 1)[0]
            bare = name[2:] if name.startswith("no") and name[2:] in known else name
            if bare in global_flags and bare not in known:
                findings.append(f"bq {command}: global flag --{bare} after the subcommand")
            elif bare not in known:
                findings.append(f"bq {command}: unknown flag --{name}")
    _, positionals = bq_words(args)
    if command == "query" and positionals:
        sql = positionals[-1]
    return findings, sql


def _mask_literals(text: str) -> str:
    """The text with quoted and backticked spans and comments blanked, same length."""
    return re.sub(r"'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"|`[^`]*`|--[^\n]*|#[^\n]*|/\*.*?\*/",
                  lambda match: " " * len(match.group(0)), text, flags=re.S)


def split_statements(sql: str) -> list[str]:
    """Split a script on `;` outside quotes, backticks and comments."""
    masked = _mask_literals(sql)
    pieces, start = [], 0
    for index, char in enumerate(masked):
        if char == ";":
            pieces.append(sql[start:index])
            start = index + 1
    pieces.append(sql[start:])
    return [piece.strip() for piece in pieces if _mask_literals(piece).strip()]


# A procedural header: its condition or loop query becomes a checkable query.
_HEADERS = {
    "IF": ("THEN", re.compile(r"^\s*IF\s+(.*)\s+THEN$", re.I | re.S), r"SELECT \1"),
    "ELSEIF": ("THEN", re.compile(r"^\s*ELSEIF\s+(.*)\s+THEN$", re.I | re.S), r"SELECT \1"),
    "WHILE": ("DO", re.compile(r"^\s*WHILE\s+(.*)\s+DO$", re.I | re.S), r"SELECT \1"),
    "FOR": ("DO", re.compile(r"^\s*FOR\s+\w+\s+IN\s*(\(.*\))\s*DO$", re.I | re.S), r"SELECT * FROM \1"),
}
_MODELLED = re.compile(
    r"\s*(SELECT|WITH|INSERT|UPDATE|DELETE|MERGE|CREATE|DROP|ALTER|TRUNCATE"
    # A block header that was not opened up is not a statement to pass on.
    r"|IF|ELSEIF|WHILE|FOR)\b", re.I)
_LEADING_KEYWORD = re.compile(r"\s*(ELSEIF|IF|WHILE|FOR|ELSE|LOOP|BEGIN|END)\b", re.I)
_WORD_OR_PAREN = re.compile(r"[()]|\b\w+\b")


def _header_end(masked: str, target: str) -> int | None:
    """End of the THEN or DO that closes a header, outside parentheses and
    outside CASE ... END expressions."""
    depth = case = 0
    for match in _WORD_OR_PAREN.finditer(masked):
        word = match.group(0).upper()
        if word == "(":
            depth += 1
        elif word == ")":
            depth -= 1
        elif depth == 0:
            if word == "CASE":
                case += 1
            elif word == "END" and case:
                case -= 1
            elif word == target and not case:
                return match.end()
    return None


def unwrap_procedural(sql: str) -> list[str]:
    """The statements of a BigQuery script with procedural blocks opened up:
    an IF or WHILE condition becomes `SELECT condition`, a FOR loop's query is
    checked as a query, and the block keywords (ELSE, LOOP, BEGIN, END IF,
    END FOR) are dropped, so every statement inside a block body is parsed on
    its own. CASE ... THEN ... ELSE ... END inside a statement is left alone."""
    statements = []
    for piece in split_statements(sql):
        rest = piece
        while rest.strip():
            masked = _mask_literals(rest)
            match = _LEADING_KEYWORD.match(masked)
            keyword = match.group(1).upper() if match else None
            if keyword is None or (keyword == "BEGIN" and re.match(r"\s*BEGIN\s+TRANSACTION\b", masked, re.I)):
                statements.append(rest.strip())
                break
            if keyword == "END":
                break  # END, END IF, END FOR, END WHILE, END LOOP close a block
            if keyword in ("ELSE", "LOOP", "BEGIN"):
                rest = rest[match.end():]
                continue
            target, pattern, replacement = _HEADERS[keyword]
            end = _header_end(masked, target)
            if end is None:
                statements.append(rest.strip())  # let the parser report it
                break
            # From the keyword itself: a comment before it would otherwise
            # keep the header from matching and leave its condition unchecked.
            header = rest[match.start(1):end]
            statements.append(pattern.sub(replacement, header).strip() if pattern.match(header) else header.strip())
            rest = rest[end:]
    return statements


def check_sql(sql: str) -> list[str]:
    import sqlglot
    from sqlglot import exp
    from sqlglot.errors import ParseError

    logging.getLogger("sqlglot").setLevel(logging.ERROR)
    statements = unwrap_procedural(sql)
    if not statements:
        return ["SQL is empty"]
    for statement in statements:
        try:
            parsed = sqlglot.parse(statement, read="bigquery")
        except ParseError as error:
            first = str(error).splitlines()[0]
            return [f"SQL does not parse as BigQuery: {first[:160]}"]
        if not any(node is not None for node in parsed):
            return ["SQL is empty"]
        # sqlglot keeps a statement it cannot parse as an opaque Command
        # instead of raising; for the statement kinds it models, that is a
        # parse failure (EXECUTE IMMEDIATE and the like stay Commands).
        if _MODELLED.match(_mask_literals(statement)) and any(isinstance(node, exp.Command) for node in parsed):
            return [f"SQL does not parse as BigQuery: unparsed statement {statement[:120]!r}"]
    return []


# On-demand BigQuery bills at least 10 MiB for every table a query reads, an
# INFORMATION_SCHEMA view included, and refuses a job whose minimum is above
# its --maximum_bytes_billed before it runs.
BYTES_PER_TABLE = 10485760


def read_tables(statement: str) -> set[str]:
    """Distinct tables and INFORMATION_SCHEMA views one statement reads."""
    import sqlglot
    from sqlglot import exp
    from sqlglot.errors import ParseError

    # The table a statement creates, inserts into, drops or alters is written, not read.
    write_targets = (exp.Create, exp.Insert, exp.Drop, exp.Alter)
    logging.getLogger("sqlglot").setLevel(logging.ERROR)
    try:
        parsed = sqlglot.parse(statement, read="bigquery")
    except ParseError:
        return set()
    tables: set[str] = set()
    for tree in parsed:
        if tree is None:
            continue
        ctes = {cte.alias_or_name for cte in tree.find_all(exp.CTE)}
        for table in tree.find_all(exp.Table):
            # INSERT INTO t (columns) wraps the target in a Schema node.
            node = table.parent if isinstance(table.parent, exp.Schema) else table
            if isinstance(node.parent, write_targets) and node.arg_key == "this":
                continue
            parts = [part.name for part in table.parts]
            if len(parts) == 1 and parts[0] in ctes:
                continue
            if parts:
                tables.add(".".join(parts))
    return tables


def bytes_floor(sql: str) -> int:
    """The smallest --maximum_bytes_billed the whole of SQL fits under.

    A cap bounds a script as a whole, so the floors of its statements add
    up: each statement bills at least its tables' minimum.
    """
    return sum(len(read_tables(statement)) * BYTES_PER_TABLE
               for statement in unwrap_procedural(sql))


def bytes_cap(args: list[str]) -> int | None:
    """The --maximum_bytes_billed value of a bq call, or None when it sets none."""
    for index, arg in enumerate(args):
        name, has_value, value = arg.partition("=")
        if name == "--maximum_bytes_billed":
            value = value if has_value else (args[index + 1] if index + 1 < len(args) else "")
            return int(value) if value.isdigit() else None
    return None


def bytes_cap_findings(sql: str, cap: int | None) -> list[str]:
    """BigQuery's own refusal when the cap is below the per-table floor."""
    if cap is None:
        return []
    floor = bytes_floor(sql)
    if floor > cap:
        return [f"Query exceeded limit for bytes billed: {cap}. {floor} or higher required."]
    return []


# `bq query` prints at most --max_rows rows, 100 when the flag is absent
# (bq help query), and drops the rest without an error.
BQ_DEFAULT_MAX_ROWS = 100


def _top_level_aggregate(projection: exp.Expression) -> bool:
    """True when the projection aggregates over the whole result: an
    aggregate that is not inside a window or a subquery of its own."""
    from sqlglot import exp

    for node in projection.walk():
        if isinstance(node, exp.AggFunc):
            parent = node.parent
            while parent is not None and parent is not projection.parent:
                if isinstance(parent, (exp.Window, exp.Subquery, exp.Select)):
                    break
                parent = parent.parent
            else:
                return True
    return False


def at_most_default_rows(statement: str) -> bool:
    """True when the statement can print no more than bq's default 100 rows:
    it returns no rows (DDL, DML), or its result is one row by its shape (no
    FROM, an aggregate without GROUP BY, QUALIFY ROW_NUMBER() OVER (ORDER BY
    ...) = 1 with no PARTITION BY), or a LIMIT of 100 or less."""
    import sqlglot
    from sqlglot import exp
    from sqlglot.errors import ParseError

    logging.getLogger("sqlglot").setLevel(logging.ERROR)
    try:
        tree = sqlglot.parse_one(statement, read="bigquery")
    except ParseError:
        return False
    if not isinstance(tree, exp.Query):
        return True
    limit = tree.args.get("limit")
    if isinstance(limit, exp.Limit) and isinstance(limit.expression, exp.Literal) \
            and not limit.expression.is_string and int(limit.expression.this) <= BQ_DEFAULT_MAX_ROWS:
        return True
    if not isinstance(tree, exp.Select):
        return False
    # sqlglot names the FROM clause "from_" (older releases: "from").
    if not (tree.args.get("from_") or tree.args.get("from")):
        return True
    qualify = tree.args.get("qualify")
    if qualify is not None and isinstance(qualify.this, exp.EQ):
        window, value = qualify.this.this, qualify.this.expression
        if isinstance(window, exp.Window) and isinstance(window.this, exp.RowNumber) \
                and not window.args.get("partition_by") and isinstance(value, exp.Literal) \
                and value.this == "1":
            return True
    if tree.args.get("group") or tree.args.get("distinct"):
        return False
    return bool(tree.expressions) and all(_top_level_aggregate(column) for column in tree.expressions)


def row_bound_findings(args: list[str], sql: str) -> list[str]:
    """A JSON read whose rows a phase parses must not lose rows silently:
    it sets --max_rows, or its last statement prints at most 100 rows."""
    if "--format=json" not in args or any(
            arg == "-n" or arg.split("=", 1)[0] == "--max_rows" for arg in args):
        return []
    statements = unwrap_procedural(sql)
    if not statements or at_most_default_rows(statements[-1]):
        return []
    return [f"a --format=json read without --max_rows can return more than bq's default "
            f"{BQ_DEFAULT_MAX_ROWS} rows, and bq drops the rest silently"]


def lint_line(line: str) -> list[str]:
    words = split_bash_quoted(line[len("PLAN  "):])
    while words and (words[0] == "env" or re.fullmatch(r"-u|[A-Z_][A-Z0-9_]*=.*", words[0])):
        if words[0] == "-u":
            words = words[2:]
            continue
        words = words[1:]
    if not words:
        return []
    if words[0] == "gcloud":
        return check_gcloud(words[1:])
    if words[0] == "bq":
        findings, sql = check_bq(words[1:])
        if sql is not None:
            findings += check_sql(sql)
            findings += [f"bq query: {finding}" for finding in bytes_cap_findings(sql, bytes_cap(words[1:]))]
            findings += [f"bq query: {finding}" for finding in row_bound_findings(words[1:], sql)]
        return findings
    return []


def lint_files(paths: list[Path]) -> tuple[int, list[str]]:
    checked = 0
    findings: list[str] = []
    for path in paths:
        lines = path.read_text(encoding="utf-8").splitlines()
        number = 0
        while number < len(lines):
            line = lines[number]
            number += 1
            if not CLI_LINE.match(line):
                continue
            # A shlex-quoted statement can span lines; join until the words close.
            while True:
                try:
                    split_bash_quoted(line[len("PLAN  "):])
                    break
                except ValueError:
                    if number >= len(lines):
                        findings.append(f"{path.name}:{number}: unterminated quoted word")
                        break
                    line += "\n" + lines[number]
                    number += 1
            checked += 1
            findings += [f"{path.name}:{number}: {finding}" for finding in lint_line(line)]
    return checked, findings


def main(argv: list[str] | None = None) -> int:
    paths = [Path(arg) for arg in (sys.argv[1:] if argv is None else argv)]
    if not paths:
        print(__doc__.strip().splitlines()[-1], file=sys.stderr)
        return 2
    checked, findings = lint_files(paths)
    if findings:
        print("lint_plan_commands: FAILED")
        for finding in findings:
            print("  " + finding)
        return 1
    if checked == 0:
        print("lint_plan_commands: no gcloud or bq command found in the plan output")
        return 1
    print(f"lint_plan_commands: OK ({checked} printed commands checked)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
