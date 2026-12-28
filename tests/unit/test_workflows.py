"""PR workflow contract tests. Parses pr.yml with PyYAML."""
from __future__ import annotations

import re
from pathlib import Path

import yaml

PRODUCT = Path(__file__).resolve().parents[2]
WORKFLOW = PRODUCT / ".github" / "workflows" / "pr.yml"
TRUSTED_WORKFLOW = PRODUCT / ".github" / "workflows" / "trusted.yml"
USES_PIN = re.compile(r"uses:\s*\S+@([0-9a-f]{40})\s+#\s*v\S+")


def test_f3_pr_yml_contract():
    text = WORKFLOW.read_text(encoding="utf-8")
    data = yaml.safe_load(text)

    assert data["permissions"] == {"contents": "read"}
    assert "id-token" not in text
    assert "pull_request_target" not in text

    # PyYAML 1.1 treats the GitHub key `on` as boolean True.
    triggers = data.get("on", data.get(True))
    assert triggers is not None
    assert "pull_request" in triggers
    assert "main" in triggers["push"]["branches"]

    uses_lines = [ln for ln in text.splitlines() if "uses:" in ln]
    assert uses_lines
    for line in uses_lines:
        assert USES_PIN.search(line), f"unpinned or uncommented uses: {line}"

    # The workflow runs only on GitHub, so its steps are read as text.
    assert "fetch-depth: 0" in text
    assert "--no-git --exit-code 1" in text
    assert "detect --source . --exit-code 1" in text
    assert "# v5.4.2" in text
    assert (
        "5bc41815076e6ed6ef8fbecc9d9b75bcae31f39029ceb55da08086315316e3ba"
        in text
    )
    assert "sha256sum -c" in text

    jobs = data["jobs"]
    gates_step_found = False
    for job in jobs.values():
        assert "permissions" not in job
        for step in job.get("steps", []):
            # The scrub, like every gate, runs through `make gates`
            # (tests/unit/test_gates.py pins the recipe).
            if step.get("run") == "make -j4 gates":
                gates_step_found = True
    assert gates_step_found

def test_f3_gitleaks_scans_before_dependency_sync():
    """The 2026-08-26 first CI run failed because uv sync ran before gitleaks,
    so the scan swept .venv where linux dependency wheels carry sample key
    material. The tree scans must run on the pristine checkout."""
    text = WORKFLOW.read_text(encoding="utf-8")
    data = yaml.safe_load(text)
    names = [s["name"] for s in data["jobs"]["test"]["steps"]]
    assert names.index("Gitleaks working tree") < names.index("Sync locked dependencies")
    assert names.index("Gitleaks git history") < names.index("Sync locked dependencies")


def test_gates_run_after_dependency_sync() -> None:
    """Unit tests, the deploy harness and the dataset lint all run inside
    `make gates`; tests/unit/test_gates.py pins their order in the recipe."""
    data = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    steps = data["jobs"]["test"]["steps"]
    runs = [step.get("run") for step in steps]

    # The one gate target, with make running its parts side by side.
    assert runs.count("make -j4 gates") == 1
    names = [step["name"] for step in steps]
    # The audit takes seconds: a finding ends the run before the long gates.
    assert names.index("Sync locked dependencies") < names.index(AUDIT_STEP) < runs.index("make -j4 gates")


def test_no_workflow_federates_to_gcp() -> None:
    # v2.0.1 dropped the trusted parity workflow: public CI is fixture-only and
    # never requests an OIDC token or a GCP credential. Real-data parity runs
    # from the operator's deploy ladder (phase 80).
    assert not TRUSTED_WORKFLOW.exists()
    assert not (WORKFLOW.parent / "trusted.yaml").exists()
    paths = sorted(
        p
        for ext in ("*.yml", "*.yaml")
        for p in WORKFLOW.parent.glob(ext)
    )
    assert paths
    for path in paths:
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            # A non-UTF-8 sidecar (macOS AppleDouble) is not a workflow.
            continue
        assert "google-github-actions/auth" not in text, path
        assert "id-token" not in text, path
        assert "workload_identity_provider" not in text, path


AUDIT_STEP = "Dependency audit (locked versions)"

# Stands in for uv on PATH. An export runs the real uv against this product's
# uv.lock (or, with EXPORT_EMPTY set, writes an empty file); `uv run` stands in
# for the auditor: it keeps the file it was asked to audit and its arguments,
# and exits with AUDIT_EXIT. Any other call fails the step.
UV_STUB = """#!/usr/bin/env bash
set -euo pipefail
case "$1" in
  export)
    if [ -n "${EXPORT_EMPTY:-}" ]; then
      out=""; prev=""
      for arg in "$@"; do [ "$prev" = "--output-file" ] && out="$arg"; prev="$arg"; done
      : > "$out"
      exit 0
    fi
    exec "$REAL_UV" "$@" ;;
  run)
    prev=""
    for arg in "$@"; do [ "$prev" = "--requirement" ] && cp "$arg" "$AUDITED"; prev="$arg"; done
    printf '%s\\n' "$@" > "$AUDIT_ARGS"
    exit "$AUDIT_EXIT" ;;
esac
echo "unexpected uv call: $*" >&2
exit 97
"""


def _audit_step() -> dict:
    data = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    steps = data["jobs"]["test"]["steps"]
    names = [step["name"] for step in steps]
    assert names.index("Sync locked dependencies") < names.index(AUDIT_STEP)
    return steps[names.index(AUDIT_STEP)]


def _run_audit(tmp_path: Path, *, audit_exit: int, empty_export: bool = False):
    """Run the step's own script in bash, with the stub as the only uv on PATH."""
    import os
    import shutil
    import subprocess

    real_uv = os.environ.get("UV") or shutil.which("uv")
    assert real_uv, "uv is needed to export the lockfile"
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    stub = bin_dir / "uv"
    stub.write_text(UV_STUB, encoding="utf-8")
    stub.chmod(0o755)
    runner_temp = tmp_path / "runner"
    runner_temp.mkdir()
    env = {
        "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
        "HOME": os.environ.get("HOME", str(tmp_path)),
        "RUNNER_TEMP": str(runner_temp),
        "REAL_UV": real_uv,
        "UV_OFFLINE": "1",
        "AUDITED": str(tmp_path / "audited.txt"),
        "AUDIT_ARGS": str(tmp_path / "audit-args.txt"),
        "AUDIT_EXIT": str(audit_exit),
    }
    if empty_export:
        env["EXPORT_EMPTY"] = "1"
    return subprocess.run(["bash", "-c", _audit_step()["run"]], cwd=PRODUCT, env=env,
                          capture_output=True, text=True, timeout=120)


def test_dependency_audit_step_audits_every_locked_group_with_hashes(tmp_path: Path) -> None:
    """The step exports uv.lock, development groups included, and hands the
    hashed list to the auditor of the locked audit group."""
    step = _audit_step()
    assert "uses" not in step and "continue-on-error" not in step
    done = _run_audit(tmp_path, audit_exit=0)
    assert done.returncode == 0, done.stderr
    audited = (tmp_path / "audited.txt").read_text(encoding="utf-8")
    pinned = {line.split("==", 1)[0].strip() for line in audited.splitlines() if "==" in line}
    assert {"pytest", "duckdb", "sqlglot"} <= pinned, "development packages are audited"
    assert "pip-audit" in pinned, "every group is audited, the auditor's own included"
    assert "google-cloud-bigquery" in pinned, "runtime packages are audited"
    assert "pmax-pack" not in pinned
    assert "--hash=sha256:" in audited
    args = (tmp_path / "audit-args.txt").read_text(encoding="utf-8").split()
    assert args[:4] == ["run", "--locked", "--only-group", "audit"]
    assert {"--require-hashes", "--disable-pip"} <= set(args)


def test_dependency_audit_step_fails_when_the_audit_fails(tmp_path: Path) -> None:
    done = _run_audit(tmp_path, audit_exit=1)
    assert done.returncode == 2, (done.returncode, done.stderr)  # make's exit for a failed recipe


def test_dependency_audit_step_fails_on_an_empty_export(tmp_path: Path) -> None:
    done = _run_audit(tmp_path, audit_exit=0, empty_export=True)
    assert done.returncode == 2
    assert "lockfile export is empty" in done.stderr
    assert not (tmp_path / "audited.txt").exists(), "nothing reaches the auditor"


def test_audit_group_pins_the_auditor_and_is_locked() -> None:
    """The audit group holds one exactly pinned pip-audit, and uv.lock carries
    it with hashes, so CI installs no unlocked auditor dependency."""
    import tomllib

    pyproject = tomllib.loads((PRODUCT / "pyproject.toml").read_text(encoding="utf-8"))
    group = pyproject["dependency-groups"]["audit"]
    assert len(group) == 1 and re.fullmatch(r"pip-audit==\d+\.\d+\.\d+", group[0]), group
    version = group[0].split("==", 1)[1]
    lock = tomllib.loads((PRODUCT / "uv.lock").read_text(encoding="utf-8"))
    packages = {package["name"]: package for package in lock["package"]}
    assert packages["pip-audit"]["version"] == version
    assert all(wheel.get("hash", "").startswith("sha256:") for wheel in packages["pip-audit"]["wheels"])
    assert packages["pmax-pack"]["dev-dependencies"]["audit"] == [{"name": "pip-audit"}]
