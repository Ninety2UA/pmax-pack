"""The commands the operator copies: the README's preview, the install and
upgrade guides, and docs/migrations/v2.3.0.md, held to the code that consumes them.

Each command is read from the page's bash blocks, with its continuation lines
joined. A ladder command may name only flags deploy/deploy.sh parses and only
PMAX_ variables the ladder or the pack reads; a pmax-pack command must parse with the
CLI's own parser; a script's flags must be ones it declares. Prose is not
pinned here.
"""
from __future__ import annotations

from pathlib import Path
import re
import shlex
import sys

import pytest

PRODUCT = Path(__file__).resolve().parents[2]
README = PRODUCT / "README.md"
INSTALL = PRODUCT / "docs/install.md"
UPGRADE = PRODUCT / "docs/upgrade.md"
PAGE = PRODUCT / "docs/migrations/v2.3.0.md"
LADDER = PRODUCT / "deploy/deploy.sh"
UPGRADE_SECTION = "## Upgrade from v2.2.x to v2.3.0"


def _commands(text: str) -> list[str]:
    """Every command of the text's bash blocks, continuation lines joined."""
    found = []
    for block in re.findall(r"```bash\n(.*?)```", text, re.S):
        joined = re.sub(r"\\\n\s*", " ", block)
        for line in joined.splitlines():
            line = line.strip()
            if line and not line.startswith("#"):
                found.append(line)
    return found


def _words(command: str) -> list[str]:
    return shlex.split(command.replace("</dev/null", ""), comments=True)


def _split(words: list[str]) -> tuple[dict[str, str], list[str]]:
    """The VAR=value words in front of the program (after an optional env), and the program."""
    values = {}
    rest = list(words)
    if rest[:1] == ["env"]:
        rest = rest[1:]
    while rest:
        name, separator, value = rest[0].partition("=")
        if not separator or not re.fullmatch(r"[A-Z_][A-Z0-9_]*", name):
            break
        values[name] = value
        rest = rest[1:]
    return values, rest


def _assignments(words: list[str]) -> dict[str, str]:
    return _split(words)[0]


def _ladder_commands(text: str) -> list[list[str]]:
    return [_words(command) for command in _commands(text) if "deploy/deploy.sh" in command]


def _section(text: str, heading: str) -> str:
    start = text.index(heading + "\n")
    rest = text[start + len(heading) + 1:]
    following = re.search(r"^#{1,3} ", rest, re.M)
    return rest[:following.start()] if following else rest


def _ladder_flags() -> set[str]:
    """The flags deploy.sh accepts: each case of its argument loop that does not die."""
    source = LADDER.read_text(encoding="utf-8")
    return {flag for flag, body in re.findall(r"^\s+(--[a-z-]+)\)\s*(.*)$", source, re.M)
            if not body.lstrip().startswith("die")}


def _ladder_reads(name: str) -> bool:
    sources = [LADDER, *sorted((PRODUCT / "deploy/phases").glob("*.sh")), *sorted((PRODUCT / "deploy/lib").glob("*")),
               *sorted((PRODUCT / "src/pmax_pack").glob("*.py"))]
    pattern = re.compile(r"\$\{?" + re.escape(name) + r"\b|environ(?:\.get)?\(\s*['\"]" + re.escape(name) + r"['\"]"
                         r"|environ\[\s*['\"]" + re.escape(name) + r"['\"]")
    return any(path.is_file() and pattern.search(path.read_text(encoding="utf-8", errors="replace"))
               for path in sources)


def _script_flags(path: Path) -> set[str]:
    return set(re.findall(r"add_argument\(\s*\"(--[a-z0-9-]+)\"", path.read_text(encoding="utf-8")))


def _pmax_pack_accepts(arguments: list[str]) -> bool:
    sys.path.insert(0, str(PRODUCT / "src"))
    from pmax_pack.cli import _build_parser

    try:
        _build_parser().parse_args(arguments)
    except SystemExit:
        return False
    return True


def _problems(words: list[str]) -> list[str]:
    """What a command names that the program it runs does not accept."""
    values, program = _split(words)
    problems = []
    if not program or program[0] in ("gcloud", "bq"):
        return problems
    for name in values:
        if name.startswith("PMAX_") and not _ladder_reads(name):
            problems.append(f"{name} is read by neither the ladder nor the pack")
    if "deploy/deploy.sh" in words:
        flags = _ladder_flags()
        problems += [f"deploy.sh does not accept {word}" for word in words
                     if word.startswith("--") and word not in flags]
    elif "pmax-pack" in program:
        arguments = [word if not word.startswith("$") else "placeholder" for word in
                     program[program.index("pmax-pack") + 1:]]
        if not _pmax_pack_accepts(arguments):
            problems.append(f"pmax-pack does not accept {' '.join(arguments)}")
    elif "python" in program:
        script = next((word for word in program if word.endswith(".py")), None)
        if script is None:
            problems.append("a python command names no script")
        else:
            declared = _script_flags(PRODUCT / script)
            problems += [f"{script} does not declare {word}" for word in program
                         if word.startswith("--") and word.split("=", 1)[0] not in declared]
    return problems


# --- the README and the two guides ----------------------------------------------------


def test_every_upgrade_command_of_the_guides_names_the_anchor_checkout():
    upgrades = [words for page in (INSTALL, UPGRADE) for words in _ladder_commands(page.read_text(encoding="utf-8"))
                if "--upgrade" in words]
    assert len(upgrades) == 2
    for words in upgrades:
        assert _assignments(words).get("PMAX_ANCHOR_CHECKOUT"), words


def test_the_readme_only_previews_the_ladder():
    [preview] = _ladder_commands(README.read_text(encoding="utf-8"))
    assert "--plan" in preview and "--upgrade" not in preview
    assert not _assignments(preview)


def test_the_upgrade_is_one_detached_launch_that_waits_for_the_operator():
    launches = _ladder_commands(_section(UPGRADE.read_text(encoding="utf-8"), UPGRADE_SECTION))
    [launch] = launches
    values = _assignments(launch)
    assert values.get("PMAX_ANCHOR_CHECKOUT") and values.get("PMAX_RETENTION_CONFIRMED")
    # Both phases listed: without one of them the launch would end at its stop.
    assert {"89-retention", "95-resume"} <= set(values["PMAX_CONFIRMED_PHASES"].split(","))
    assert "85-review" not in values["PMAX_CONFIRMED_PHASES"]
    # A launch refuses a signature and a confirmation from its environment.
    assert not {"PMAX_SIGNED_REVIEW", "PMAX_ALERT_CONFIRMED", "PMAX_SKIPPED_ALERT_SILENT"} & set(values)
    # Nobody sets the run day on a forward launch.
    assert "PMAX_RUN_DAY" not in values


@pytest.mark.parametrize("page", [README, INSTALL, UPGRADE], ids=lambda page: page.stem)
def test_every_command_of_a_guide_is_one_its_program_accepts(page):
    ladder = _ladder_commands(page.read_text(encoding="utf-8"))
    assert ladder
    for words in ladder:
        assert not _problems(words), words


# --- the migration page ---------------------------------------------------------------


def test_every_command_step_of_the_migration_page_names_what_its_program_accepts():
    commands = [_words(command) for command in _commands(PAGE.read_text(encoding="utf-8"))]
    # A shell array assignment is a value, not a command.
    checked = [words for words in commands if not re.match(r"[A-Z_]+=\(", words[0])]
    programs = [_split(words)[1] for words in checked]
    assert any("deploy/deploy.sh" in program for program in programs)
    assert any("pmax-pack" in program for program in programs)
    assert any(word.endswith(".py") for program in programs for word in program)
    for words in checked:
        assert not _problems(words), words


@pytest.mark.parametrize("command", [
    "PMAX_ANCHOR_CHECKOUT=/a bash deploy/deploy.sh --project p --no-such-flag",
    "PMAX_NO_SUCH_INPUT=1 bash deploy/deploy.sh --project p --upgrade",
    "bash deploy/deploy.sh --project p --yes",
    "env PMAX_CONFIG=/c uv run pmax-pack retention --no-such-flag",
    "env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= uv run python deploy/lib/rollback_inventory.py inventory --no-such-flag",
])
def test_a_flag_or_input_the_program_does_not_accept_is_found(command):
    assert _problems(_words(command))


# --- counts of the current state ----------------------------------------------------------

STALE_COUNTS = re.compile(
    r"\b(?:eight|8)\s+(?:published\s+|dashboard\s+|materiali[sz]ed\s+|reporting\s+|looker\s+)?tables\b"
    r"|\ball\s+eight\b|\b(?:16|sixteen)\s+(?:gaql\s+)?quer|\b(?:17|seventeen)[-\s](?:raw|worker)", re.I)


def test_no_current_document_states_the_counts_before_the_six_tables():
    """The README and the guides describe the pack as it is: 23 queries, 25
    raw tables and fourteen published tables. The migration and release pages
    of earlier releases keep the counts of their day."""
    current = [README, *sorted((PRODUCT / "docs").glob("*.md"))]
    stale = [(path.name, match.group(0)) for path in current
             for match in STALE_COUNTS.finditer(path.read_text(encoding="utf-8"))]
    assert not stale
    assert STALE_COUNTS.search("The pack publishes eight tables for Looker Studio.")
