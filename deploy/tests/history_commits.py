"""The cases that read an earlier release's source from git history.

They check out the source of v2.3.0, v2.2.0 or v2.1.0, or of the recorded
rollback anchor, by its commit. The public export and the public repository have none
of the source repository's history, so there these cases skip, and their
harnesses list the skip as known. In the source repository, where the product
folder sits at PRODUCT_PREFIX, the commit must be there: an absent one (a
shallow clone) fails the case instead.

`commit_present` decides; `archive` and `show` read the source. Every git call
here runs without the caller's GIT_* variables, so an inherited GIT_DIR or
object directory cannot point it at another repository, and any git error
fails the case. `python3 history_commits.py run ROOT` runs every such case in
the source tree and refuses a skip, a failure or a case that did not run;
`make history-cases` and scripts/publish.sh run it before the gates of the
export, where they skip.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import tempfile
from collections import Counter
import xml.etree.ElementTree as ElementTree
from pathlib import Path

PRODUCT_PREFIX = "products/pmax-performance-pack/"
V230_COMMIT = "21396dc688bece57b3cfa491f63d13a02528c347"
V220_COMMIT = "011587f117f4f3f11022460bddb28c02f2c6a0a2"
V210_COMMIT = "202c0eaf5f6870063c7fd6707f5655e3baff42f6"

PLAN_CASE = "MigrationRetentionDeployTests.test_phase68_proof_drives_the_v220_source_as_the_anchor"
# The rehearsal cases that read a release's source by its commit, then the two
# that read the recorded rollback anchor's.
REHEARSAL_COMMIT_CASES = (
    "RehearsalTests.test_the_v220_source_as_anchor_checkout_rehearses_the_pair_in_force",
    "RehearsalTests.test_v210_config_parser_fits_the_twin_contract",
)
REHEARSAL_CASES = REHEARSAL_COMMIT_CASES + (
    "RehearsalTests.test_anchor_keeps_legacy_default_cohort_days",
    "RehearsalTests.test_recorded_anchor_fields_define_the_uncovered_days",
)
# The unit test files whose cases read an earlier release's source.
UNIT_FILES = (
    "tests/unit/test_rollback_route.py",
    "tests/unit/test_rollback_release.py",
    "tests/unit/test_anchor_compatibility.py",
    "tests/unit/test_rollback_refill.py",
    "tests/unit/test_release_proof.py",
)


def git(where: Path | str, *args: str, text: bool = True) -> subprocess.CompletedProcess:
    """`git -C where ARGS` without any GIT_* variable of the caller."""
    environment = {name: value for name, value in os.environ.items() if not name.startswith("GIT_")}
    return subprocess.run(["git", "-C", str(where), *args], capture_output=True, text=text, check=False,
                          env=environment)


def commit_present(where: Path | str, commit: str) -> bool:
    """True when the repository at `where` holds `commit`, a full 40-character
    id. False only when git reports it absent (exit 1, nothing on stderr) in a
    repository whose root is the product folder, as in the public export.
    Raises AssertionError for an absent commit anywhere else, the source
    repository included, and for any other git result."""
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ValueError(f"{commit!r} is not a full commit id")
    prefix = git(where, "rev-parse", "--show-prefix")
    if prefix.returncode != 0:
        raise AssertionError(f"git rev-parse --show-prefix exited {prefix.returncode} in {where}: "
                             f"{prefix.stderr.strip()}")
    found = git(where, "rev-parse", "--verify", "--quiet", commit + "^{commit}")
    if found.returncode == 0:
        return True
    if found.returncode != 1 or found.stderr.strip():
        raise AssertionError(f"git rev-parse --verify exited {found.returncode} for {commit}: "
                             f"{found.stderr.strip()}")
    if prefix.stdout.strip():
        raise AssertionError(f"commit {commit} is absent from the repository at {where}, whose product folder "
                             f"is {prefix.stdout.strip()!r}, not its root; the source repository must hold it "
                             "(a shallow clone?), so fetch the full history")
    return False


def archive(where: Path | str, commit: str, paths: list[str] | tuple[str, ...]) -> bytes:
    """The tar of `paths` at `commit`; a failed archive fails the case."""
    result = git(where, "archive", "--format=tar", commit, "--", *paths, text=False)
    if result.returncode != 0:
        raise AssertionError(f"git archive {commit} exited {result.returncode}: "
                             f"{result.stderr.decode(errors='replace').strip()}")
    return result.stdout


def show(where: Path | str, spec: str) -> str:
    """`git show SPEC`; a failed show fails the case."""
    result = git(where, "show", spec)
    if result.returncode != 0:
        raise AssertionError(f"git show {spec} exited {result.returncode}: {result.stderr.strip()}")
    return result.stdout


def _clean_environment() -> dict[str, str]:
    # The cases run as a gate would run them: no variable picks other cases or
    # another source tree, the harness runs each case in this process, and no
    # nested `uv run` reads an env file that could bring such a variable back.
    narrowing = ("U11_CASE", "U18_CASE", "U11_TESTS_ONLY", "U18_TESTS_ONLY", "PMAX_TEST_SHARD_RESULT",
                 "PMAX_TEST_LEDGER", "U18_SOURCE_ROOT", "REHEARSAL_SOURCE_ROOT", "PYTEST_ADDOPTS", "UV_ENV_FILE")
    environment = {name: value for name, value in os.environ.items() if name not in narrowing}
    environment["UV_NO_ENV_FILE"] = "1"
    return environment


def _plan_problems(root: Path, environment: dict[str, str], folder: Path) -> list[str]:
    sys.path.insert(0, str(root / "deploy/tests"))
    from parallel_cases import check_child
    result_path = folder / "plan.json"
    plan = subprocess.run(
        ["bash", str(root / "deploy/tests/test_deploy_plan.sh"), "--shard", "u11", str(result_path), PLAN_CASE],
        cwd=root, env=environment, stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False)
    # No known skip: here a skip does not prove the case. The result is held
    # to what the child printed.
    problems, _ = check_child([PLAN_CASE], plan.returncode, result_path, {}, output=plan.stdout + plan.stderr)
    return [f"{PLAN_CASE}: {'; '.join(problems)}\n{plan.stdout}{plan.stderr}"] if problems else []


def _rehearsal_problems(root: Path, environment: dict[str, str], folder: Path) -> list[str]:
    sys.path.insert(0, str(root / "deploy/tests"))
    from parallel_cases import check_skip_report
    report = folder / "rehearsal-skips.json"
    rehearsal = subprocess.run(
        ["bash", str(root / "deploy/tests/test_deploy_rehearsal.sh"), *REHEARSAL_CASES],
        cwd=root, env={**environment, "REHEARSAL_SKIPS": str(report)},
        stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False)
    names = [case.split(".", 1)[1] for case in REHEARSAL_CASES]
    problems = check_skip_report(rehearsal.stderr, report, names, {})
    if rehearsal.returncode != 0:
        problems.insert(0, f"exited {rehearsal.returncode}")
    return [f"{', '.join(REHEARSAL_CASES)}: {'; '.join(problems)}\n{rehearsal.stdout}{rehearsal.stderr}"] \
        if problems else []


def _junit_key(node_id: str) -> tuple[str, str, str]:
    """A collected node id as (file, junit classname, junit name)."""
    head, bracket, parameters = node_id.partition("[")
    parts = head.split("::")
    module = parts[0].removesuffix(".py").replace("/", ".")
    return parts[0], ".".join([module, *parts[1:-1]]), parts[-1] + bracket + parameters


def coverage_problems(collected: list[str], junit: Path) -> tuple[list[str], dict[str, int]]:
    """Hold pytest's per-node report to the node ids it collected: every one
    passed once, none skipped, failed or added. Returns the problems and the
    cases that passed per file."""
    try:
        testcases = list(ElementTree.parse(junit).getroot().iter("testcase"))
    except (OSError, ElementTree.ParseError):
        return [f"no readable report at {junit}"], {}
    passed: Counter = Counter()
    others: list[str] = []
    for testcase in testcases:
        key = (testcase.get("classname", ""), testcase.get("name", ""))
        verdicts = [child.tag for child in testcase if child.tag in ("skipped", "failure", "error")]
        if verdicts:
            others.append(f"{'.'.join(key)} ({', '.join(verdicts)})")
        else:
            passed[key] += 1
    expected = Counter(_junit_key(node)[1:] for node in collected)
    problems = []
    if others:
        problems.append("not passed: " + "; ".join(sorted(others)))
    if passed != expected:
        missing, extra = expected - passed, passed - expected
        problems.append(f"{sum(missing.values())} collected cases did not pass, {sum(extra.values())} were "
                        f"not collected: " + "; ".join(".".join(key) for key in list(missing)[:5]))
    files = Counter(_junit_key(node)[0] for node in collected)
    for name in UNIT_FILES:
        if not files[name]:
            problems.append(f"{name} collected no case")
    return problems, {name: files[name] for name in UNIT_FILES}


def _unit_problems(root: Path, environment: dict[str, str], folder: Path) -> tuple[list[str], dict[str, int]]:
    """Run the unit files and prove each ran every case it collects."""
    pytest = ["uv", "run", "--no-env-file", "pytest", "-p", "no:cacheprovider"]
    collect = subprocess.run([*pytest, "--collect-only", "-q", *UNIT_FILES], cwd=root, env=environment,
                             stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False)
    collected = [line for line in collect.stdout.splitlines() if "::" in line]
    junit = folder / "unit.xml"
    unit = subprocess.run([*pytest, "-q", "-rs", "-n", "4", "--junitxml", str(junit), *UNIT_FILES], cwd=root,
                          env=environment, stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False)
    problems, files = coverage_problems(collected, junit) if collect.returncode == 0 else (
        [f"collection exited {collect.returncode}"], {})
    if unit.returncode != 0:
        problems.insert(0, f"exited {unit.returncode}")
    if problems:
        return [f"{', '.join(UNIT_FILES)}: {'; '.join(problems)}\n{collect.stderr}{unit.stdout}{unit.stderr}"], files
    return [], files


def run_cases(root: Path) -> tuple[list[str], dict[str, int]]:
    """Run the history cases in the source tree at `root`: every reason they do
    not prove themselves, empty when each ran and passed without a skip, and
    how many cases ran, per harness and unit test file."""
    environment = _clean_environment()
    with tempfile.TemporaryDirectory(prefix="history-cases-") as name:
        folder = Path(name)
        problems = _plan_problems(root, environment, folder) + _rehearsal_problems(root, environment, folder)
        unit_problems, files = _unit_problems(root, environment, folder)
    return problems + unit_problems, {"plan harness": 1, "rehearsal harness": len(REHEARSAL_CASES), **files}


def main(argv: list[str]) -> int:
    if len(argv) != 2 or argv[0] != "run":
        print("usage: history_commits.py run PRODUCT_ROOT", file=sys.stderr)
        return 2
    problems, ran = run_cases(Path(argv[1]).resolve())
    for problem in problems:
        print("FAILED " + problem, file=sys.stderr)
    if not problems:
        parts = ", ".join(f"{name} {count}" for name, count in ran.items())
        print(f"history cases: {sum(ran.values())} ran and passed, none skipped ({parts})", file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
