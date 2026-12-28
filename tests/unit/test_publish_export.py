"""publish.sh export tests. Target is a local bare repo only."""
from __future__ import annotations

import os
import shutil
import stat
import subprocess
from pathlib import Path

import pytest

PRODUCT = Path(__file__).resolve().parents[2]
PUBLISH = PRODUCT / "scripts" / "publish.sh"
EXCLUDE = PRODUCT / "scripts" / "publish-exclude.txt"
INCLUDE = PRODUCT / "scripts" / "publish-include.txt"
SCRUB = PRODUCT / "scripts" / "scrub_check.py"
FILTER = PRODUCT / "scripts" / "publish_filter.py"
REDACT = PRODUCT / "src" / "pmax_pack" / "redact.py"
PRIVATE_TERMS = PRODUCT / "deployments" / "scrub-terms.txt"

# Stand-in gate targets for the mini product: the passing one reports where it
# ran and leaves a file behind, so a test can prove the gates ran in a copy of
# the export and that nothing they write reaches the push.
# The history-cases target stands in for the cases that need the source
# repository's history and reports where it ran.
# The audit target stands in for the check of the locked versions.
PASSING_AUDIT = 'audit:\n\t@echo "AUDIT_RAN_IN=$$(pwd)"\n'
FAILING_AUDIT = 'audit:\n\t@echo "AUDIT_RAN_IN=$$(pwd)"\n\t@exit 1\n'
PASSING_HISTORY = PASSING_AUDIT + 'history-cases:\n\t@echo "HISTORY_RAN_IN=$$(pwd)"\n'
FAILING_HISTORY = PASSING_AUDIT + 'history-cases:\n\t@echo "HISTORY_RAN_IN=$$(pwd)"\n\t@exit 4\n'
PASSING_GATES = (
    "gates:\n"
    '\t@echo "GATES_RAN_IN=$$(pwd)"\n'
    "\t@echo gate output >gate-artifact.txt\n"
) + PASSING_HISTORY
FAILING_GATES = 'gates:\n\t@echo "GATES_RAN_IN=$$(pwd)"\n\t@exit 3\n' + PASSING_HISTORY


def _chmod_exec(path: Path) -> None:
    path.chmod(path.stat().st_mode | stat.S_IEXEC)


def _git(root: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(root), *args],
        capture_output=True,
        text=True,
        check=check,
    )


def _mini_product(tmp_path: Path) -> Path:
    root = tmp_path / "product"
    scripts = root / "scripts"
    scripts.mkdir(parents=True)
    shutil.copy(PUBLISH, scripts / "publish.sh")
    shutil.copy(SCRUB, scripts / "scrub_check.py")
    shutil.copy(EXCLUDE, scripts / "publish-exclude.txt")
    shutil.copy(INCLUDE, scripts / "publish-include.txt")
    if FILTER.is_file():
        shutil.copy(FILTER, scripts / "publish_filter.py")
    pack = root / "src" / "pmax_pack"
    pack.mkdir(parents=True)
    shutil.copy(REDACT, pack / "redact.py")
    (pack / "__init__.py").write_text("", encoding="utf-8")
    _chmod_exec(scripts / "publish.sh")
    _chmod_exec(scripts / "scrub_check.py")
    (root / "AGENTS.md").write_text("os anatomy, do not publish\n", encoding="utf-8")
    (root / "CLAUDE.md").write_text("stub\n", encoding="utf-8")
    (root / "GEMINI.md").write_text("stub\n", encoding="utf-8")
    (root / "INDEX.md").write_text("os index\n", encoding="utf-8")
    (root / "STATUS.md").write_text("os status\n", encoding="utf-8")
    (root / "GOALS.md").write_text("os goals\n", encoding="utf-8")
    (root / "RUNBOOK.md").write_text("os runbook\n", encoding="utf-8")
    (root / "TASKS.md").write_text("os tasks\n", encoding="utf-8")
    (root / "README.md").write_text("published readme\n", encoding="utf-8")
    (root / "LICENSE").write_text("apache\n", encoding="utf-8")
    (root / "NOTICE").write_text("notice\n", encoding="utf-8")
    (root / "CODEOWNERS").write_text("@Ninety2UA\n", encoding="utf-8")
    (root / "config").mkdir()
    (root / "config" / "example.yaml").write_text(
        "accounts: ['1234567890']\n", encoding="utf-8"
    )
    (root / "src" / "hello.py").write_text("print(1)\n", encoding="utf-8")
    (root / "deployments").mkdir()
    (root / "deployments" / "private.yaml").write_text("private\n", encoding="utf-8")
    (root / "plans").mkdir()
    (root / "plans" / "INDEX.md").write_text("plans\n", encoding="utf-8")
    (root / "learnings").mkdir()
    (root / "learnings" / "INDEX.md").write_text("learnings\n", encoding="utf-8")
    (root / "status-history").mkdir()
    (root / "status-history" / "2026-08.md").write_text("moved status\n", encoding="utf-8")
    (root / "docs").mkdir()
    (root / "docs" / "INDEX.md").write_text("docs index should publish\n", encoding="utf-8")
    (root / ".gitignore").write_text("ignored.dat\n.env\n", encoding="utf-8")
    (root / "Makefile").write_text(PASSING_GATES, encoding="utf-8")
    subprocess.run(
        ["git", "init", "-q", "--initial-branch=main", str(root)],
        check=True,
        capture_output=True,
    )
    _git(root, "add", "-A")
    _git(
        root,
        "-c",
        "user.email=pmax-pack@ninety2.example",
        "-c",
        "user.name=pmax-pack publish",
        "commit",
        "-q",
        "-m",
        "seed",
    )
    return root


def _run_publish(root: Path, args: list[str], extra: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, **(extra or {})}
    # A stand-in uv: the mini product has no lock file to build from.
    tools = root.parent / "tools"
    tools.mkdir(exist_ok=True)
    # `uv fail` stands in for a uv step that fails.
    (tools / "uv").write_text('#!/bin/sh\necho "UV_RAN=$* IN=$(pwd)"\n[ "$1" != fail ] || exit 5\n'
                              '[ ! -e "$UV_FAILS" ]\n', encoding="utf-8")
    _chmod_exec(tools / "uv")
    env["PATH"] = f"{tools}{os.pathsep}{env['PATH']}"
    env["UV_FAILS"] = str(tools / "uv-fails")
    env["GIT_AUTHOR_NAME"] = "pmax-pack publish"
    env["GIT_AUTHOR_EMAIL"] = "pmax-pack@ninety2.example"
    env["GIT_COMMITTER_NAME"] = "pmax-pack publish"
    env["GIT_COMMITTER_EMAIL"] = "pmax-pack@ninety2.example"
    return subprocess.run(
        ["bash", str(root / "scripts" / "publish.sh"), *args],
        capture_output=True,
        text=True,
        check=False,
        cwd=str(root),
        env=env,
    )


def _seed_bare(tmp_path: Path) -> Path:
    src = tmp_path / "seed-src"
    src.mkdir()
    (src / "README.md").write_text("old main from prior publish\n", encoding="utf-8")
    subprocess.run(
        ["git", "init", "-q", "--initial-branch=main", str(src)],
        check=True,
        capture_output=True,
    )
    subprocess.run(["git", "-C", str(src), "add", "-A"], check=True, capture_output=True)
    subprocess.run(
        [
            "git",
            "-C",
            str(src),
            "-c",
            "user.email=pmax-pack@ninety2.example",
            "-c",
            "user.name=pmax-pack publish",
            "commit",
            "-q",
            "-m",
            "prior main",
        ],
        check=True,
        capture_output=True,
    )
    bare = tmp_path / "target.git"
    subprocess.run(
        ["git", "clone", "-q", "--bare", str(src), str(bare)],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "--git-dir", str(bare), "symbolic-ref", "HEAD", "refs/heads/main"],
        check=True,
        capture_output=True,
    )
    return bare


def test_tracked_path_under_no_published_root_fails_the_export(tmp_path: Path):
    root = _mini_product(tmp_path)
    (root / "handover").mkdir()
    (root / "handover" / "notes.md").write_text("private handover\n", encoding="utf-8")
    (root / "audit-2027-01.md").write_text("private audit\n", encoding="utf-8")
    _git(root, "add", "-A")
    _git(root, "-c", "user.email=pmax-pack@ninety2.example", "-c", "user.name=pmax-pack publish",
         "commit", "-q", "-m", "private files")
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    result = _run_publish(
        root,
        ["--target", str(tmp_path / "target.git"), "--mode", "release", "--version", "v0.0.0",
         "--terms", str(terms), "--dry-run"],
    )
    blob = result.stdout + result.stderr
    assert result.returncode != 0, blob
    assert "handover/notes.md" in blob
    assert "EXPORT_TREE:" not in blob
    # The deny list still skips a known private root without failing.
    assert "audit-2027-01.md" not in blob


def test_dry_run_excludes_os_anatomy_deployments_plans_learnings(tmp_path: Path):
    root = _mini_product(tmp_path)
    (root / "stray.txt").write_text("untracked stray\n", encoding="utf-8")
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    target = tmp_path / "target.git"
    result = _run_publish(
        root,
        [
            "--target",
            str(target),
            "--mode",
            "release",
            "--version",
            "v0.0.0",
            "--terms",
            str(terms),
            "--dry-run",
        ],
    )
    assert result.returncode == 0, result.stdout + result.stderr
    tree = result.stdout + result.stderr
    assert "./INDEX.md" not in tree
    assert "AGENTS.md" not in tree
    assert "CLAUDE.md" not in tree
    assert "GEMINI.md" not in tree
    assert "STATUS.md" not in tree
    assert "GOALS.md" not in tree
    assert "RUNBOOK.md" not in tree
    assert "TASKS.md" not in tree
    assert "deployments" not in tree
    assert "./plans/" not in tree and "plans/INDEX.md" not in tree
    assert "./learnings/" not in tree and "learnings/INDEX.md" not in tree
    assert "status-history" not in tree
    assert "README.md" in tree
    assert "LICENSE" in tree
    assert "example.yaml" in tree
    assert "docs/INDEX.md" in tree
    assert "stray.txt" not in tree


def test_planted_term_fails_publish(tmp_path: Path):
    root = _mini_product(tmp_path)
    planted = "X9PlantedClientNameForScrubTestX9"
    readme = root / "README.md"
    readme.write_text(f"hello {planted}\n", encoding="utf-8")
    _git(root, "add", "README.md")
    _git(
        root,
        "-c",
        "user.email=pmax-pack@ninety2.example",
        "-c",
        "user.name=pmax-pack publish",
        "commit",
        "-q",
        "-m",
        "plant",
    )
    terms = tmp_path / "terms.txt"
    terms.write_text(planted + "\n", encoding="utf-8")
    target = tmp_path / "target.git"
    result = _run_publish(
        root,
        [
            "--target",
            str(target),
            "--mode",
            "release",
            "--version",
            "v0.0.0",
            "--terms",
            str(terms),
            "--dry-run",
        ],
    )
    assert result.returncode == 1
    blob = result.stdout + result.stderr
    assert planted not in blob


def test_release_push_carries_only_the_published_tree(tmp_path: Path):
    root = _mini_product(tmp_path)
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    bare = _seed_bare(tmp_path)
    result = _run_publish(
        root,
        [
            "--target",
            str(bare),
            "--mode",
            "release",
            "--version",
            "v0.1.0",
            "--terms",
            str(terms),
        ],
    )
    assert result.returncode == 0, result.stdout + result.stderr
    clone = tmp_path / "clone"
    subprocess.run(
        ["git", "clone", "--branch", "release/v0.1.0", str(bare), str(clone)],
        check=True,
        capture_output=True,
    )
    names = {p.name for p in clone.iterdir() if p.name != ".git"}
    assert "README.md" in names
    assert "LICENSE" in names
    assert "AGENTS.md" not in names
    assert "deployments" not in names
    assert "plans" not in names


def test_e1_untracked_env_never_exported(tmp_path: Path):
    root = _mini_product(tmp_path)
    env_key = "DEVELOPER" + "_TOKEN"
    env_val = "should-never-export"
    (root / ".env").write_text(env_key + "=" + env_val + "\n", encoding="utf-8")
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    result = _run_publish(
        root,
        [
            "--target",
            str(tmp_path / "t.git"),
            "--mode",
            "release",
            "--version",
            "v0.0.0",
            "--terms",
            str(terms),
            "--dry-run",
        ],
    )
    assert result.returncode == 0, result.stdout + result.stderr
    tree = result.stdout + result.stderr
    assert ".env" not in tree


def test_e1_tracked_env_never_exported(tmp_path: Path):
    root = _mini_product(tmp_path)
    (root / ".env").write_text("FOO=bar\n", encoding="utf-8")
    _git(root, "add", "-f", ".env")
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    result = _run_publish(
        root,
        [
            "--target",
            str(tmp_path / "t.git"),
            "--mode",
            "release",
            "--version",
            "v0.0.0",
            "--terms",
            str(terms),
            "--dry-run",
        ],
    )
    assert result.returncode == 0, result.stdout + result.stderr
    tree = result.stdout + result.stderr
    assert ".env" not in tree


def test_e1_ignored_file_never_exported(tmp_path: Path):
    root = _mini_product(tmp_path)
    (root / "ignored.dat").write_text("ignored payload\n", encoding="utf-8")
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    result = _run_publish(
        root,
        [
            "--target",
            str(tmp_path / "t.git"),
            "--mode",
            "release",
            "--version",
            "v0.0.0",
            "--terms",
            str(terms),
            "--dry-run",
        ],
    )
    assert result.returncode == 0, result.stdout + result.stderr
    tree = result.stdout + result.stderr
    assert "ignored.dat" not in tree
    assert "README.md" in tree


def test_e1_dirty_tree_refuses_without_dry_run(tmp_path: Path):
    root = _mini_product(tmp_path)
    (root / "README.md").write_text("dirty tracked change\n", encoding="utf-8")
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    bare = _seed_bare(tmp_path)
    result = _run_publish(
        root,
        [
            "--target",
            str(bare),
            "--mode",
            "release",
            "--version",
            "v0.0.0",
            "--terms",
            str(terms),
        ],
    )
    assert result.returncode == 1
    blob = result.stdout + result.stderr
    assert "uncommitted" in blob.lower() or "refusing" in blob.lower()


def test_a4_publish_empty_terms_exits_1_before_git(tmp_path: Path):
    root = _mini_product(tmp_path)
    terms = tmp_path / "empty.txt"
    terms.write_text("", encoding="utf-8")
    bare = _seed_bare(tmp_path)
    before = subprocess.run(
        ["git", "--git-dir", str(bare), "rev-parse", "main"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    result = _run_publish(
        root,
        [
            "--target",
            str(bare),
            "--mode",
            "release",
            "--version",
            "v0.0.0",
            "--terms",
            str(terms),
        ],
    )
    assert result.returncode == 1
    after = subprocess.run(
        ["git", "--git-dir", str(bare), "rev-parse", "main"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    assert after == before


def test_e2_release_leaves_main_creates_branch(tmp_path: Path):
    root = _mini_product(tmp_path)
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    bare = _seed_bare(tmp_path)
    old = subprocess.run(
        ["git", "--git-dir", str(bare), "rev-parse", "main"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    result = _run_publish(
        root,
        [
            "--target",
            str(bare),
            "--mode",
            "release",
            "--version",
            "v0.1.0",
            "--terms",
            str(terms),
        ],
    )
    assert result.returncode == 0, result.stdout + result.stderr
    new_main = subprocess.run(
        ["git", "--git-dir", str(bare), "rev-parse", "main"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    assert new_main == old
    parent = subprocess.run(
        ["git", "--git-dir", str(bare), "rev-parse", "release/v0.1.0^"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    assert parent == old
    blob = result.stdout + result.stderr
    assert "gh pr create" in blob
    assert "release/v0.1.0" in blob


def test_e2_bogus_mode_exits_2(tmp_path: Path):
    root = _mini_product(tmp_path)
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    result = _run_publish(
        root,
        [
            "--target",
            str(tmp_path / "t.git"),
            "--mode",
            "bogus",
            "--version",
            "v0.0.0",
            "--terms",
            str(terms),
        ],
    )
    assert result.returncode == 2


def _refs(bare: Path) -> str:
    return subprocess.run(
        ["git", "--git-dir", str(bare), "for-each-ref", "--format=%(refname) %(objectname)"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout


def test_skeleton_mode_is_refused_and_nothing_is_pushed(tmp_path: Path):
    """The orphan replace of the public main is gone: only a release publishes."""
    root = _mini_product(tmp_path)
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    bare = _seed_bare(tmp_path)
    before = _refs(bare)
    result = _run_publish(root, _push_args(bare, terms, "skeleton"))
    blob = result.stdout + result.stderr
    assert result.returncode == 2, blob
    assert "usage: publish.sh" in result.stderr
    assert "GATES_RAN_IN=" not in blob
    assert _refs(bare) == before


def test_mode_defaults_to_release(tmp_path: Path):
    root = _mini_product(tmp_path)
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    bare = _seed_bare(tmp_path)
    main_before = _rev(bare, "refs/heads/main").stdout.strip()
    args = [arg for arg in _push_args(bare, terms, "release") if arg not in ("--mode", "release")]
    result = _run_publish(root, args)
    assert result.returncode == 0, result.stdout + result.stderr
    assert _rev(bare, "refs/heads/main").stdout.strip() == main_before
    assert _rev(bare, "refs/heads/release/v0.1.0").returncode == 0


def test_e4_dry_run_over_real_product_folder(tmp_path: Path):
    listed = subprocess.run(
        ["git", "-C", str(PRODUCT), "ls-files", "--", "."],
        capture_output=True,
        text=True,
        check=False,
    )
    tracked = [ln for ln in listed.stdout.splitlines() if ln]
    if not tracked:
        pytest.skip(
            "product folder has zero tracked files in this checkout; "
            "the export dry run expects git ls-files output"
        )
    terms = tmp_path / "e4-terms.txt"
    # Assembled at runtime: this file is part of the export the term scan runs
    # over, so the term must never appear as a contiguous literal in its source.
    terms.write_text("Invented" + "E4Publish" + "TermX9Z\n", encoding="utf-8")
    result = subprocess.run(
        [
            "bash",
            str(PUBLISH),
            "--target",
            "/tmp/pmax-pack-e4.git",
            "--mode",
            "release",
            "--version",
            "v0.0.0",
            "--terms",
            str(terms),
            "--dry-run",
        ],
        capture_output=True,
        text=True,
        check=False,
        cwd=str(PRODUCT),
    )
    tree = result.stdout + result.stderr
    assert result.returncode == 0, tree
    for name in (
        "AGENTS.md",
        "CLAUDE.md",
        "GEMINI.md",
        "INDEX.md",
        "STATUS.md",
        "GOALS.md",
        "RUNBOOK.md",
        "TASKS.md",
        "deployments",
        "plans/",
        "learnings/",
        "status-history/",
    ):
        if name.endswith("/"):
            assert name not in tree
        else:
            assert f"/{name}" not in tree and f"./{name}" not in tree
    for name in (
        "README.md",
        "LICENSE",
        "NOTICE",
        "CODEOWNERS",
        "src/",
        "tests/",
        "scripts/",
        ".github/",
        "example.yaml",
        "uv.lock",
        "docs/credentials.md",
        "scripts/mint_refresh_token.py",
    ):
        assert name in tree


def _rev(bare: Path, ref: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "--git-dir", str(bare), "rev-parse", "--verify", "--quiet", ref],
        capture_output=True,
        text=True,
        check=False,
    )


def _commit_all(root: Path, message: str) -> None:
    _git(root, "add", "-A")
    _git(
        root,
        "-c",
        "user.email=pmax-pack@ninety2.example",
        "-c",
        "user.name=pmax-pack publish",
        "commit",
        "-q",
        "-m",
        message,
    )


def _push_args(bare: Path, terms: Path, mode: str) -> list[str]:
    return [
        "--target",
        str(bare),
        "--mode",
        mode,
        "--version",
        "v0.1.0",
        "--terms",
        str(terms),
    ]


def test_dry_run_never_runs_gates(tmp_path: Path):
    root = _mini_product(tmp_path)
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    bare = _seed_bare(tmp_path)
    result = _run_publish(root, [*_push_args(bare, terms, "release"), "--dry-run"])
    blob = result.stdout + result.stderr
    assert result.returncode == 0, blob
    assert "GATES_RAN_IN=" not in blob
    assert _rev(bare, "refs/heads/release/v0.1.0").returncode != 0


def test_release_push_runs_gates_in_a_copy_of_the_export(tmp_path: Path):
    root = _mini_product(tmp_path)
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    bare = _seed_bare(tmp_path)
    result = _run_publish(root, _push_args(bare, terms, "release"))
    blob = result.stdout + result.stderr
    assert result.returncode == 0, blob
    ran_in = [
        ln.split("=", 1)[1] for ln in blob.splitlines() if ln.startswith("GATES_RAN_IN=")
    ]
    assert len(ran_in) == 1, blob
    gates_dir = Path(ran_in[0])
    assert gates_dir.resolve() != root.resolve()
    # The throwaway copy is removed once the publish ends.
    assert not gates_dir.exists()
    pushed = subprocess.run(
        ["git", "--git-dir", str(bare), "ls-tree", "-r", "--name-only", "release/v0.1.0"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.splitlines()
    assert "Makefile" in pushed
    assert "README.md" in pushed
    assert "gate-artifact.txt" not in pushed
    assert "AGENTS.md" not in pushed


def test_failing_gates_block_the_push(tmp_path: Path):
    root = _mini_product(tmp_path)
    (root / "Makefile").write_text(FAILING_GATES, encoding="utf-8")
    _commit_all(root, "gates fail")
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    bare = _seed_bare(tmp_path)
    main_before = _rev(bare, "refs/heads/main").stdout.strip()
    result = _run_publish(root, _push_args(bare, terms, "release"))
    blob = result.stdout + result.stderr
    assert result.returncode == 1, blob
    assert "GATES_RAN_IN=" in blob
    assert "make gates failed" in blob
    assert _rev(bare, "refs/heads/main").stdout.strip() == main_before
    assert _rev(bare, "refs/heads/release/v0.1.0").returncode != 0


def test_a_failing_audit_blocks_the_push_before_the_long_checks(tmp_path: Path):
    root = _mini_product(tmp_path)
    (root / "Makefile").write_text(PASSING_GATES.replace(PASSING_AUDIT, FAILING_AUDIT), encoding="utf-8")
    _commit_all(root, "audit fails")
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    bare = _seed_bare(tmp_path)
    result = _run_publish(root, _push_args(bare, terms, "release"))
    blob = result.stdout + result.stderr
    assert result.returncode == 1, blob
    assert "AUDIT_RAN_IN=" in blob and "HISTORY_RAN_IN=" not in blob and "GATES_RAN_IN=" not in blob
    assert "the dependency audit failed" in blob
    assert _rev(bare, "refs/heads/release/v0.1.0").returncode != 0


def test_the_history_cases_run_in_the_source_tree_before_the_gates(tmp_path: Path):
    root = _mini_product(tmp_path)
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    bare = _seed_bare(tmp_path)
    result = _run_publish(root, _push_args(bare, terms, "release"))
    assert result.returncode == 0, result.stdout + result.stderr
    steps = [ln for ln in result.stdout.splitlines() if ln.startswith(("HISTORY_RAN_IN=", "GATES_RAN_IN="))]
    assert [step.split("=", 1)[0] for step in steps] == ["HISTORY_RAN_IN", "GATES_RAN_IN"], steps
    assert Path(steps[0].split("=", 1)[1]).resolve() == root.resolve()


def test_failing_history_cases_block_the_push_before_the_gates(tmp_path: Path):
    root = _mini_product(tmp_path)
    (root / "Makefile").write_text(PASSING_GATES.replace(PASSING_HISTORY, FAILING_HISTORY), encoding="utf-8")
    _commit_all(root, "history cases fail")
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    bare = _seed_bare(tmp_path)
    result = _run_publish(root, _push_args(bare, terms, "release"))
    blob = result.stdout + result.stderr
    assert result.returncode == 1, blob
    assert "HISTORY_RAN_IN=" in blob and "GATES_RAN_IN=" not in blob
    assert "the history cases failed or skipped in the source tree" in blob
    assert _rev(bare, "refs/heads/release/v0.1.0").returncode != 0


def test_the_environment_is_built_before_the_gates_start(tmp_path: Path):
    root = _mini_product(tmp_path)
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    bare = _seed_bare(tmp_path)
    result = _run_publish(root, _push_args(bare, terms, "release"))
    assert result.returncode == 0, result.stdout + result.stderr
    steps = [ln for ln in result.stdout.splitlines() if ln.startswith(("UV_RAN=", "GATES_RAN_IN="))]
    assert len(steps) == 2, steps
    built, ran = steps[0].split(" IN="), steps[1].split("GATES_RAN_IN=")
    assert built[0] == "UV_RAN=sync --locked" and built[1] == ran[1]


def test_an_environment_that_cannot_be_built_blocks_the_push(tmp_path: Path):
    root = _mini_product(tmp_path)
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    bare = _seed_bare(tmp_path)
    (tmp_path / "tools").mkdir()
    (tmp_path / "tools" / "uv-fails").touch()
    result = _run_publish(root, _push_args(bare, terms, "release"))
    assert result.returncode == 1 and "uv sync --locked failed" in result.stderr, result.stdout + result.stderr
    assert "GATES_RAN_IN=" not in result.stdout
    assert _rev(bare, "refs/heads/release/v0.1.0").returncode != 0


def test_missing_gates_target_blocks_the_push(tmp_path: Path):
    root = _mini_product(tmp_path)
    # The history cases pass, so the push stops at the missing gates target.
    (root / "Makefile").write_text(PASSING_HISTORY, encoding="utf-8")
    _commit_all(root, "no gates target")
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    bare = _seed_bare(tmp_path)
    result = _run_publish(root, _push_args(bare, terms, "release"))
    blob = result.stdout + result.stderr
    assert result.returncode == 1, blob
    assert "HISTORY_RAN_IN=" in blob
    assert "make gates failed inside the exported tree" in blob
    assert _rev(bare, "refs/heads/release/v0.1.0").returncode != 0


# The same failing steps, run through $(UV), which an exported UV could replace.
UV_HISTORY = PASSING_AUDIT + 'UV ?= uv\nhistory-cases:\n\t@echo "HISTORY_RAN_IN=$$(pwd)"\n\t$(UV) fail\n'
UV_GATES = 'UV ?= uv\ngates:\n\t@echo "GATES_RAN_IN=$$(pwd)"\n\t$(UV) fail\n' + PASSING_HISTORY


@pytest.mark.parametrize("inherited,failing", [
    ({"MAKEFLAGS": "n"}, "history"), ({"MAKEFLAGS": "n"}, "gates"),
    ({"MAKEFLAGS": "i"}, "history"), ({"MAKEFLAGS": "i"}, "gates"),
    ({"UV": "true"}, "uv history"), ({"UV": "true"}, "uv gates"),
    ("MAKEFLAGS += -n\n", "history"), ("MAKEFLAGS += -n\n", "gates"),
    (".IGNORE:\n", "history"), (".IGNORE:\n", "gates"),
    ({"MAKEFLAGS": "n"}, "audit"), ({"MAKEFLAGS": "i"}, "audit"),
], ids=["dry run, failing history cases", "dry run, failing gates", "ignored errors, failing history cases",
        "ignored errors, failing gates", "UV=true, failing history cases", "UV=true, failing gates",
        "MAKEFILES dry run, failing history cases", "MAKEFILES dry run, failing gates",
        "MAKEFILES .IGNORE, failing history cases", "MAKEFILES .IGNORE, failing gates",
        "dry run, failing audit", "ignored errors, failing audit"])
def test_inherited_make_flags_cannot_pass_a_failing_step(tmp_path: Path, inherited, failing: str):
    # A dry run skips the recipes, ignored errors swallow their exit, and a
    # replaced uv or an extra makefile changes what runs; each would let a
    # failing step pass.
    root = _mini_product(tmp_path)
    makefile = {"gates": FAILING_GATES, "history": PASSING_GATES.replace(PASSING_HISTORY, FAILING_HISTORY),
                "uv history": PASSING_GATES.replace(PASSING_HISTORY, "") + UV_HISTORY,
                "uv gates": UV_GATES,
                "audit": PASSING_GATES.replace(PASSING_AUDIT, FAILING_AUDIT)}[failing]
    (root / "Makefile").write_text(makefile, encoding="utf-8")
    _commit_all(root, f"failing {failing}")
    if isinstance(inherited, str):
        extra = tmp_path / "extra.mk"
        extra.write_text(inherited, encoding="utf-8")
        inherited = {"MAKEFILES": str(extra)}
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    bare = _seed_bare(tmp_path)
    result = _run_publish(root, _push_args(bare, terms, "release"), {**inherited, "MAKELEVEL": "1"})
    assert result.returncode == 1, result.stdout + result.stderr
    assert _rev(bare, "refs/heads/release/v0.1.0").returncode != 0


def test_no_step_reads_an_inherited_uv_env_file(tmp_path: Path):
    # An env file a nested `uv run` reads could bring back a variable that
    # narrows a run; both make steps run with none.
    root = _mini_product(tmp_path)
    seen = '\t@echo "{0}_ENV=$${{UV_ENV_FILE-unset}} {0}_NO_ENV=$${{UV_NO_ENV_FILE-unset}}"\n'
    gates = PASSING_GATES.replace("gate-artifact.txt\n", "gate-artifact.txt\n" + seen.format("GATES"))
    (root / "Makefile").write_text(gates + seen.format("HISTORY"), encoding="utf-8")
    _commit_all(root, "report the env file")
    terms = tmp_path / "terms.txt"
    terms.write_text("UnrelatedDenylistTerm\n", encoding="utf-8")
    bare = _seed_bare(tmp_path)
    env_file = tmp_path / "narrow.env"
    env_file.write_text("PYTEST_ADDOPTS=-k nothing\n", encoding="utf-8")
    result = _run_publish(root, _push_args(bare, terms, "release"), {"UV_ENV_FILE": str(env_file)})
    assert result.returncode == 0, result.stdout + result.stderr
    for step in ("HISTORY", "GATES"):
        assert f"{step}_ENV=unset {step}_NO_ENV=1" in result.stdout, result.stdout


def test_the_history_cases_target_runs_the_history_module():
    assert "history-cases:\n\t$(UV) run --no-env-file python deploy/tests/history_commits.py run .\n" in \
        (PRODUCT / "Makefile").read_text(encoding="utf-8")


def test_dry_run_export_passes_the_private_term_list(tmp_path: Path):
    """Run the real export against the private term list, so a term that would
    leak shows up at the next test run rather than at release. The list is
    private and excluded from the export, so the public tree skips."""
    if not PRIVATE_TERMS.is_file():
        pytest.skip("deployments/scrub-terms.txt absent (public export)")
    listed = subprocess.run(
        ["git", "-C", str(PRODUCT), "ls-files", "--", "."],
        capture_output=True,
        text=True,
        check=False,
    )
    if not [ln for ln in listed.stdout.splitlines() if ln]:
        pytest.skip("product folder has zero tracked files in this checkout")
    target = tmp_path / "never-pushed.git"
    result = subprocess.run(
        [
            "bash",
            str(PUBLISH),
            *_push_args(target, PRIVATE_TERMS, "release"),
            "--dry-run",
        ],
        capture_output=True,
        text=True,
        check=False,
        cwd=str(PRODUCT),
    )
    # scrub_check names files and line numbers, never the matched term.
    assert result.returncode == 0, result.stdout + result.stderr
    assert "EXPORT_TREE:" in result.stdout
    assert "GATES_RAN_IN=" not in result.stdout + result.stderr
    assert not target.exists()


def test_make_publish_dry_run_lists_the_release_export_and_pushes_nothing(tmp_path: Path):
    """The Makefile target is the release dry run: no tag, branch or push is needed or made."""
    if shutil.which("make") is None:
        pytest.skip("make is not installed")
    listed = subprocess.run(
        ["git", "-C", str(PRODUCT), "ls-files", "--", "."],
        capture_output=True,
        text=True,
        check=False,
    )
    if not [ln for ln in listed.stdout.splitlines() if ln]:
        pytest.skip("product folder has zero tracked files in this checkout")
    terms = tmp_path / "terms.txt"
    # Assembled at runtime for the same reason as the real-folder dry run above.
    terms.write_text("Invented" + "MakeDryRun" + "TermQ7\n", encoding="utf-8")
    target = tmp_path / "never-pushed.git"
    result = subprocess.run(
        ["make", "-s", "publish-dry-run", f"TARGET={target}", f"TERMS={terms}"],
        capture_output=True,
        text=True,
        check=False,
        cwd=str(PRODUCT),
    )
    blob = result.stdout + result.stderr
    assert result.returncode == 0, blob
    assert "EXPORT_TREE:" in result.stdout
    assert "GATES_RAN_IN=" not in blob and "running make gates" not in blob
    assert not target.exists()


def test_filter_classifies_every_path_before_copying_any(tmp_path: Path):
    src = tmp_path / "src"
    (src / "src").mkdir(parents=True)
    (src / "src" / "kept.py").write_text("x = 1\n", encoding="utf-8")
    (src / "handover.md").write_text("private\n", encoding="utf-8")
    dst = tmp_path / "dst"
    dst.mkdir()
    command = ["python3", str(FILTER), "--exclude", str(EXCLUDE), "--include", str(INCLUDE),
               "--src", str(src), "--dst", str(dst)]
    # The unknown path comes last, after a published one.
    result = subprocess.run(command, input=b"src/kept.py\0handover.md\0",
                            capture_output=True, check=False)
    assert result.returncode == 1, result.stderr
    assert b"handover.md" in result.stderr
    assert list(dst.rglob("*")) == []
    clean = subprocess.run(command, input=b"src/kept.py\0", capture_output=True, check=False)
    assert clean.returncode == 0, clean.stderr
    assert (dst / "src" / "kept.py").is_file()
