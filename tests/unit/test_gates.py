"""One gate list: `make gates` runs the canonical gates, and CI calls it."""
from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

PRODUCT = Path(__file__).resolve().parents[2]
WORKFLOW = PRODUCT / ".github" / "workflows" / "pr.yml"

CANONICAL = (
    "uv run pytest -q",
    "bash deploy/tests/test_deploy_plan.sh </dev/null",
    "bash deploy/tests/test_deploy_review.sh </dev/null",
    "bash deploy/tests/test_deploy_first_run.sh </dev/null",
    "bash deploy/tests/test_deploy_live_ladder.sh </dev/null",
    "uv run python scripts/lint_dataset_refs.py",
    "uv run python scripts/scrub_check.py .",
)


def _gate_recipe() -> list[str]:
    if shutil.which("make") is None:
        pytest.skip("make is not installed")
    # `uv run` exports UV as its own absolute path; pin the name so the
    # printed recipe reads as the documented commands.
    result = subprocess.run(
        ["make", "-n", "gates", "UV=uv"],
        capture_output=True,
        text=True,
        check=False,
        cwd=str(PRODUCT),
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return [ln.strip() for ln in result.stdout.splitlines() if ln.strip()]


def test_make_gates_runs_every_canonical_gate():
    recipe = _gate_recipe()
    for command in CANONICAL:
        assert command in recipe, f"make gates does not run: {command}"


def test_make_gates_order():
    recipe = _gate_recipe()
    # Unit tests before the slow deploy harness; the dataset lint before the
    # SQL render-and-parse, as the CI steps ran them before `make gates`.
    assert recipe.index("uv run pytest -q") < recipe.index(
        "bash deploy/tests/test_deploy_plan.sh </dev/null"
    )
    assert recipe.index("uv run python scripts/lint_dataset_refs.py") < recipe.index(
        "uv run python scripts/parse_sql_templates.py"
    )
    # Every check CI ran as its own step before `make gates` existed stays in it.
    assert "uv run python scripts/validate_gaql.py --api-version v25" in recipe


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
    recipe = set(_gate_recipe())
    duplicated = [run for run in runs if run in recipe]
    assert not duplicated, duplicated
