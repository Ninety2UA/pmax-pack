"""One gate list: `make gates` runs the canonical gates, and CI calls it."""
from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

PRODUCT = Path(__file__).resolve().parents[2]
WORKFLOW = PRODUCT / ".github" / "workflows" / "pr.yml"

# The plan harness leaves the rehearsal to its own target under make.
PLAN_LINE = "bash deploy/tests/test_deploy_plan.sh --skip-rehearsal </dev/null"
REHEARSAL_LINE = "bash deploy/tests/test_deploy_rehearsal.sh </dev/null"

CANONICAL = (
    "uv run pytest -q",
    REHEARSAL_LINE,
    PLAN_LINE,
    "bash deploy/tests/test_deploy_review.sh </dev/null",
    "bash deploy/tests/test_deploy_first_run.sh </dev/null",
    "bash deploy/tests/test_deploy_live_ladder.sh </dev/null",
    "uv run python scripts/lint_dataset_refs.py",
    "uv run python scripts/scrub_check.py .",
)

# Every command that is a gate of its own: the canonical list, the GAQL check
# and the template parse.
STAND_ALONE = CANONICAL + (
    "uv run python scripts/validate_gaql.py --api-version v25",
    "uv run python scripts/parse_sql_templates.py",
)
GATE_SCRIPTS = ("lint_dataset_refs.py", "validate_gaql.py", "parse_sql_templates.py", "scrub_check.py")


# A make that started these tests passes its own command-line variables to
# every make below it through these; the recipe under test must not see them.
_OUTER_MAKE = ("MAKEFLAGS", "MFLAGS", "MAKELEVEL", "MAKEOVERRIDES")

# What narrows or redirects a run by hand; the full targets refuse each one.
NARROWING = (
    "U11_CASE", "U18_CASE", "PMAX_TEST_BASELINE_CASES", "U11_PHASE70_CASE",
    "U11_TESTS_ONLY", "U18_TESTS_ONLY", "PMAX_TEST_BASELINE_DIGEST_ONLY",
    "PHASES", "U18_SOURCE_ROOT", "REHEARSAL_SOURCE_ROOT", "PYTEST_ADDOPTS",
)


def _make_n(*args: str, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    if shutil.which("make") is None:
        pytest.skip("make is not installed")
    # This pytest run may itself be a narrowed one.
    given = {key: value for key, value in os.environ.items() if key not in NARROWING} if env is None else env
    clean = {key: value for key, value in given.items() if key not in _OUTER_MAKE}
    return subprocess.run(
        ["make", "-n", *args],
        capture_output=True,
        text=True,
        check=False,
        cwd=str(PRODUCT),
        env=clean,
    )


def _gate_recipe(workers: str | None = "1") -> list[str]:
    # `uv run` exports UV as its own absolute path; pin the name so the
    # printed recipe reads as the documented commands. The worker count is
    # pinned too, so the recipe does not depend on the machine's cores;
    # None leaves it to the environment and the cores, as CI runs it.
    pinned = () if workers is None else (f"PMAX_TEST_WORKERS={workers}",)
    result = _make_n("gates", "UV=uv", *pinned)
    assert result.returncode == 0, result.stdout + result.stderr
    return [ln.strip() for ln in result.stdout.splitlines() if ln.strip()]


def _starts_a_gate(line: str) -> bool:
    """True when a CI line runs a part of the gates by any spelling."""
    if re.search(r"(^|[\s/])pytest(\s|$)", line):
        return True
    if re.search(r"deploy/tests/test_deploy_\w+\.sh", line):
        return True
    if any(f"scripts/{name}" in line for name in GATE_SCRIPTS):
        return True
    words = line.split()
    while words and "=" in words[0]:
        words = words[1:]
    if words[:1] == ["make"]:
        targets = [word for word in words[1:] if not word.startswith("-") and "=" not in word]
        return any(target in ("gates", "test", "lint", "scrub") or target.startswith("deploy-test")
                   for target in targets)
    return False


def _repeated_gates(runs: list[str]) -> list[str]:
    """The CI steps that run a gate besides the one `make -j4 gates`."""
    recipe = set(_gate_recipe("1")) | set(_gate_recipe("2"))
    rest = list(runs)
    if "make -j4 gates" in rest:
        rest.remove("make -j4 gates")
    return [
        run for run in rest
        if any(line.strip() in recipe or line.strip() in STAND_ALONE or _starts_a_gate(line.strip())
               for line in run.splitlines() if line.strip())
    ]


def test_make_gates_runs_every_canonical_gate():
    recipe = _gate_recipe()
    for command in CANONICAL:
        assert command in recipe, f"make gates does not run: {command}"


def test_make_gates_order():
    recipe = _gate_recipe()
    # Unit tests before the slow deploy harness; the dataset lint before the
    # SQL render-and-parse, as the CI steps ran them before `make gates`.
    assert recipe.index("uv run pytest -q") < recipe.index(PLAN_LINE)
    assert recipe.index("uv run python scripts/lint_dataset_refs.py") < recipe.index(
        "uv run python scripts/parse_sql_templates.py"
    )
    # Every check CI ran as its own step before `make gates` existed stays in it.
    assert "uv run python scripts/validate_gaql.py --api-version v25" in recipe


@pytest.mark.parametrize("workers", ["2", None], ids=["two workers", "as configured"])
def test_make_gates_runs_every_canonical_gate_once_on_the_workers(workers: str | None):
    # CI and the export run the recipe with several workers: only the pytest
    # line may differ from the one-process recipe, and every gate runs once.
    recipe = [re.sub(r"^uv run pytest -q -n [1-9][0-9]* --dist worksteal$", "uv run pytest -q", line)
              for line in _gate_recipe(workers)]
    for command in CANONICAL + ("uv run python scripts/validate_gaql.py --api-version v25",):
        assert recipe.count(command) == 1, f"make gates runs {recipe.count(command)} times: {command}"
    assert recipe.index("uv run pytest -q") < recipe.index(PLAN_LINE)
    assert recipe.index("uv run python scripts/lint_dataset_refs.py") < recipe.index(
        "uv run python scripts/parse_sql_templates.py"
    )


@pytest.mark.parametrize("target", ["gates", "deploy-test"])
def test_the_rehearsal_runs_wherever_the_plan_harness_skips_it(target: str):
    result = _make_n(target, "UV=uv")
    assert result.returncode == 0, result.stdout + result.stderr
    recipe = [line.strip() for line in result.stdout.splitlines()]
    plan = [line for line in recipe if "deploy/tests/test_deploy_plan.sh" in line]
    assert len(plan) == 1, plan
    assert recipe.count(REHEARSAL_LINE) == ("--skip-rehearsal" in plan[0]), recipe


def test_make_deploy_test_runs_every_harness_once():
    result = _make_n("deploy-test", "UV=uv")
    assert result.returncode == 0, result.stdout + result.stderr
    ran = [line.strip() for line in result.stdout.splitlines() if "deploy/tests/" in line]
    assert ran == [
        REHEARSAL_LINE,
        PLAN_LINE,
        "bash deploy/tests/test_deploy_live_ladder.sh </dev/null",
        "bash deploy/tests/test_deploy_first_run.sh </dev/null",
        "bash deploy/tests/test_deploy_review.sh </dev/null",
    ]
    # A harness file that no target runs would be a gate that never runs.
    files = {path.name for path in (PRODUCT / "deploy" / "tests").glob("test_deploy_*.sh")}
    assert files == {re.search(r"test_deploy_\w+\.sh", line).group(0) for line in ran}


def test_make_test_runs_pytest_on_the_workers():
    assert "uv run pytest -q" in _gate_recipe("1")
    several = _gate_recipe("2")
    assert "uv run pytest -q -n 2 --dist worksteal" in several
    assert "uv run pytest -q" not in several


def test_a_worker_count_from_the_environment_is_kept():
    result = _make_n("test", "UV=uv", env={**os.environ, "PMAX_TEST_WORKERS": "4"})
    assert result.returncode == 0, result.stderr
    assert "uv run pytest -q -n 4 --dist worksteal" in result.stdout.splitlines()


@pytest.mark.parametrize("value", ["0", "two", "-1", ""])
def test_a_worker_count_that_is_not_a_positive_integer_stops_make(value: str):
    result = _make_n("test", "UV=uv", f"PMAX_TEST_WORKERS={value}")
    assert result.returncode != 0
    assert "PMAX_TEST_WORKERS must be a positive integer" in result.stderr
    assert "pytest" not in result.stdout


@pytest.mark.parametrize("source", ["command line", "environment"])
@pytest.mark.parametrize("name", ["PMAX_TEST_WORKERS", "PMAX_TEST_REHEARSAL_WORKERS"])
@pytest.mark.parametrize("value", ["0", "08", "two", "", "2 3", "2\n3", "2\nfoo", "2'", "$(CORES)"])
def test_both_worker_counts_are_checked_by_name_wherever_they_are_set(name: str, value: str, source: str):
    other = {"PMAX_TEST_WORKERS", "PMAX_TEST_REHEARSAL_WORKERS"} - {name}
    env = {key: text for key, text in os.environ.items() if key not in (*NARROWING, name, *other)}
    if source == "environment":
        result = _make_n("test", env={**env, name: value})
    else:
        result = _make_n("test", f"{name}={value}", env=env)
    assert result.returncode != 0
    assert f"{name} must be a positive integer" in result.stderr
    # Refused before any use: no shell complaint, no other name, no recipe.
    assert "syntax error" not in result.stderr and other.pop() not in result.stderr
    assert result.stdout == ""


@pytest.mark.parametrize("name,target", [(name, "gates") for name in NARROWING] + [
    ("U11_CASE", target) for target in (
        "deploy-test", "deploy-test-rehearsal", "deploy-test-plan", "deploy-test-review",
        "deploy-test-first-run", "deploy-test-live")])
def test_a_full_target_refuses_a_narrowed_run(name: str, target: str):
    env = {key: value for key, value in os.environ.items() if key not in NARROWING}
    for result in (_make_n(target, env={**env, name: "1"}), _make_n(target, f"{name}=1", env=env)):
        assert result.returncode != 0
        assert f"{name} is set" in result.stderr and "run the harness file" in result.stderr
        assert result.stdout == ""
    # Set to nothing it narrows nothing.
    assert _make_n(target, env={**env, name: ""}).returncode == 0


def test_every_selector_a_harness_reads_is_refused():
    tests = PRODUCT / "deploy" / "tests"
    read = set()
    for path in (*tests.glob("*.sh"), *tests.glob("*.py")):
        text = path.read_text(encoding="utf-8")
        read |= set(re.findall(r"\$\{?([A-Z][A-Z0-9_]*_(?:CASES?|ONLY|SOURCE_ROOT))\b", text))
        read |= set(re.findall(r"environ(?:\.get\(|\[)['\"]([A-Z][A-Z0-9_]*_(?:CASES?|ONLY|SOURCE_ROOT))\b", text))
    # The u11 suite sets this one for its own child processes and reads it nowhere else.
    read.discard("U11_SOURCE_ROOT")
    assert read and read <= set(NARROWING), read - set(NARROWING)


def test_ci_runs_make_gates_and_repeats_no_gate():
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    runs = [
        step.get("run", "").strip()
        for job in workflow["jobs"].values()
        for step in job["steps"]
    ]
    # The same target, with make running its parts side by side.
    assert "make -j4 gates" in runs
    # A gate listed again as its own CI step would let the two lists drift.
    duplicated = _repeated_gates(runs)
    assert not duplicated, duplicated


@pytest.mark.parametrize("step", [
    "uv run pytest -q",
    "uv run pytest -q -n 2 --dist worksteal",
    "uv run python -m pytest tests/unit",
    "make test",
    "make -j2 lint scrub",
    "make gates",
    "make -j2 gates",
    "PMAX_TEST_WORKERS=1 make test",
    "make deploy-test-plan",
    "bash deploy/tests/test_deploy_plan.sh </dev/null",
    "bash deploy/tests/test_deploy_rehearsal.sh",
    "uv run python scripts/validate_gaql.py --api-version v25",
    "set -e\nuv sync --locked\nuv run python scripts/scrub_check.py .",
])
def test_a_ci_step_that_runs_a_gate_again_is_a_repeat(step: str):
    assert _repeated_gates(["make -j4 gates", "uv sync --locked", step]) == [step]


def test_the_release_export_runs_the_gates_as_ci_does():
    # publish.sh gates every push; without -j4 its parts ran one after the other.
    script = (PRODUCT / "scripts" / "publish.sh").read_text(encoding="utf-8")
    assert 'make UV=uv -j4 gates </dev/null' in script
    assert 'make gates </dev/null' not in script and 'make UV=uv gates </dev/null' not in script
