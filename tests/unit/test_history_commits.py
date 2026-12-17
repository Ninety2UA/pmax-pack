"""The cases that check out an earlier release's source by its commit skip
only where the source repository's history is missing by design.

A stand-in git on PATH plays each state for the commits it is given: absent
from a repository whose root is the product folder (the export), absent from
the source repository (a shallow clone), absent with an error on stderr, a git
error, and present (also with a failing archive or show). Every other git call goes
to the real git, so the tests run the same in a repository without history.
"""
from __future__ import annotations

import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

PRODUCT = Path(__file__).resolve().parents[2]
TESTS = PRODUCT / "deploy" / "tests"
PLAN_HARNESS = TESTS / "test_deploy_plan.sh"
REHEARSAL_HARNESS = TESTS / "test_deploy_rehearsal.sh"


def _module():
    spec = importlib.util.spec_from_file_location("history_commits_under_test", TESTS / "history_commits.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


history = _module()
REASONS = {history.V220_COMMIT: "the v2.2.0 commit is not in this clone",
           history.V210_COMMIT: "the v2.1.0 commit is not in this clone"}
CASES = {history.V220_COMMIT: history.REHEARSAL_COMMIT_CASES[0],
         history.V210_COMMIT: history.REHEARSAL_COMMIT_CASES[1]}
# The command each rehearsal case reads its commit's source with.
RETRIEVAL = {history.V220_COMMIT: "archive", history.V210_COMMIT: "show"}

STAND_IN = """#!/bin/sh
for commit in $STAND_IN_COMMITS; do
  case "$*" in
    *"rev-parse --verify --quiet $commit^{{commit}}"*)
      case "$STAND_IN_GIT" in
        export|source) exit 1 ;;
        stderr) echo "error: object directory /nonexistent does not exist" >&2; exit 1 ;;
        error) echo "fatal: not a git repository" >&2; exit 128 ;;
        *) echo "$commit"; exit 0 ;;
      esac ;;
    *"archive --format=tar $commit "*)
      if [ "$STAND_IN_GIT" = archive ]; then echo "fatal: archive failed" >&2; exit 128; fi ;;
    *"show $commit:"*)
      if [ "$STAND_IN_GIT" = show ]; then echo "fatal: show failed" >&2; exit 128; fi ;;
  esac
done
case "$*" in
  *"rev-parse --show-prefix"*)
    case "$STAND_IN_GIT" in
      source) echo products/pmax-performance-pack/; exit 0 ;;
      export|stderr) echo; exit 0 ;;
    esac ;;
esac
exec {real} "$@"
"""


def _environment(tmp_path: Path, mode: str, commits=(history.V220_COMMIT,)) -> dict[str, str]:
    tools = tmp_path / "tools"
    tools.mkdir(exist_ok=True)
    git = tools / "git"
    git.write_text(STAND_IN.format(real=shutil.which("git")), encoding="utf-8")
    git.chmod(0o755)
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(("PMAX_", "U11_", "U18_", "REHEARSAL_", "CLOUDSDK_", "GIT_"))}
    return {**env, "PATH": f"{tools}{os.pathsep}{env['PATH']}", "STAND_IN_GIT": mode,
            "STAND_IN_COMMITS": " ".join(commits)}


def _use(monkeypatch, environment: dict[str, str]) -> None:
    for name, value in environment.items():
        monkeypatch.setenv(name, value)


def _fixture_git(*args: str) -> subprocess.CompletedProcess:
    """git for a fixture, without the caller's GIT_* variables, so an
    inherited GIT_DIR cannot make it write to the caller's repository."""
    environment = {name: value for name, value in os.environ.items() if not name.startswith("GIT_")}
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True, env=environment)


def _repository(path: Path, product: str = "") -> Path:
    """A repository with one commit and the product folder at `product`."""
    _fixture_git("init", "-q", str(path))
    git_dir = Path(_fixture_git("-C", str(path), "rev-parse", "--absolute-git-dir").stdout.strip())
    assert git_dir.resolve().is_relative_to(path.resolve()), git_dir
    folder = path / product
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "README.md").write_text("product\n", encoding="utf-8")
    _fixture_git("-C", str(path), "add", "-A")
    _fixture_git("-C", str(path), "-c", "user.email=t@example.invalid", "-c", "user.name=t",
                 "commit", "-q", "-m", "seed")
    return folder


def test_a_fixture_repository_never_writes_to_an_inherited_git_dir(tmp_path: Path, monkeypatch):
    caller = tmp_path / "caller"
    _fixture_git("init", "-q", str(caller))
    monkeypatch.setenv("GIT_DIR", str(caller / ".git"))
    folder = _repository(tmp_path / "fixture")
    assert (tmp_path / "fixture" / ".git").is_dir() and folder == tmp_path / "fixture"
    # The caller's repository has no commit and nothing staged.
    assert subprocess.run(["git", "--git-dir", str(caller / ".git"), "rev-parse", "--verify", "--quiet", "HEAD"],
                          capture_output=True).returncode == 1
    assert _fixture_git("--git-dir", str(caller / ".git"), "ls-files").stdout == ""


def test_the_commits_are_full_ids():
    for commit in (history.V220_COMMIT, history.V210_COMMIT):
        assert len(commit) == 40
    with pytest.raises(ValueError):
        history.commit_present(PRODUCT, history.V220_COMMIT[:9])


@pytest.mark.parametrize("mode,expected", [
    ("present", True),
    ("export", False),
    ("source", AssertionError),
    ("error", AssertionError),
    # Exit 1 with an error is no proof of absence.
    ("stderr", AssertionError),
])
def test_only_an_absent_commit_outside_the_source_repository_may_skip(tmp_path: Path, monkeypatch, mode, expected):
    _use(monkeypatch, _environment(tmp_path, mode))
    if expected is AssertionError:
        with pytest.raises(AssertionError):
            history.commit_present(PRODUCT, history.V220_COMMIT)
    else:
        assert history.commit_present(PRODUCT, history.V220_COMMIT) is expected


def test_a_repository_that_lacks_the_commit_at_its_root_may_skip(tmp_path: Path):
    assert history.commit_present(_repository(tmp_path / "export"), history.V220_COMMIT) is False


def test_a_product_folder_below_any_other_prefix_fails_on_an_absent_commit(tmp_path: Path):
    folder = _repository(tmp_path / "other", "nested/pack")
    with pytest.raises(AssertionError, match="'nested/pack/'"):
        history.commit_present(folder, history.V220_COMMIT)


@pytest.mark.parametrize("redirect", ["source", "empty"])
def test_an_inherited_git_dir_cannot_turn_the_source_repository_into_an_export(
        tmp_path: Path, monkeypatch, redirect: str):
    # A shallow source repository: the product folder below products/, no v2.2.0.
    folder = _repository(tmp_path / "source", history.PRODUCT_PREFIX)
    target = tmp_path / "source" / ".git"
    if redirect == "empty":
        _fixture_git("init", "-q", str(tmp_path / "empty"))
        target = tmp_path / "empty" / ".git"
    # git exports GIT_DIR without GIT_WORK_TREE to what a linked worktree's
    # hook, alias or `rebase --exec` starts.
    monkeypatch.setenv("GIT_DIR", str(target))
    with pytest.raises(AssertionError, match="absent from the repository"):
        history.commit_present(folder, history.V220_COMMIT)


@pytest.mark.parametrize("environment", [{}, {"GIT_DIR": "/nonexistent"}], ids=["no repository", "bad GIT_DIR"])
def test_no_repository_is_a_failure_not_a_skip(tmp_path: Path, monkeypatch, environment):
    for name, value in environment.items():
        monkeypatch.setenv(name, value)
    with pytest.raises(AssertionError):
        history.commit_present(tmp_path, history.V220_COMMIT)


@pytest.mark.parametrize("command", ["archive", "show"])
def test_a_failed_read_of_the_source_fails(tmp_path: Path, monkeypatch, command: str):
    _use(monkeypatch, _environment(tmp_path, command))
    with pytest.raises(AssertionError, match=f"git {command}"):
        if command == "archive":
            history.archive(PRODUCT, history.V220_COMMIT, ["src"])
        else:
            history.show(PRODUCT, history.V220_COMMIT + ":products/pmax-performance-pack/README.md")


@pytest.mark.parametrize("mode,outcome", [
    ("export", f"known skip {REASONS[history.V220_COMMIT]!r}"),
    ("source", "FAIL"),
    ("stderr", "FAIL"),
    ("archive", "FAIL"),
    ("error", "FAIL"),
])
def test_the_plan_case_skips_only_for_a_missing_history(tmp_path: Path, mode: str, outcome: str):
    result_path = tmp_path / "result.json"
    run = subprocess.run(["bash", str(PLAN_HARNESS), "--shard", "u11", str(result_path), history.PLAN_CASE],
                         capture_output=True, text=True, stdin=subprocess.DEVNULL, cwd=PRODUCT,
                         env=_environment(tmp_path, mode), timeout=600)
    payload = json.loads(result_path.read_text(encoding="utf-8"))
    assert [(case["id"], case["outcome"]) for case in payload["cases"]] == [(history.PLAN_CASE, outcome)], run.stdout
    skipped = outcome.startswith("known skip")
    assert payload["skips"] == ([{"id": history.PLAN_CASE, "reason": REASONS[history.V220_COMMIT]}]
                                if skipped else [])
    assert (run.returncode == 0) == skipped, run.stdout + run.stderr


def _rehearse(tmp_path: Path, environment: dict[str, str], cases) -> tuple[subprocess.CompletedProcess, dict]:
    report = tmp_path / "skips.json"
    run = subprocess.run(["bash", str(REHEARSAL_HARNESS), *cases], capture_output=True, text=True,
                         stdin=subprocess.DEVNULL, cwd=PRODUCT,
                         env={**environment, "REHEARSAL_SKIPS": str(report)}, timeout=600)
    return run, json.loads(report.read_text(encoding="utf-8"))


@pytest.mark.parametrize("commit", [history.V220_COMMIT, history.V210_COMMIT], ids=["v2.2.0", "v2.1.0"])
@pytest.mark.parametrize("mode", ["export", "source", "stderr", "retrieval", "error"])
def test_each_rehearsal_history_case_skips_only_for_a_missing_history(tmp_path: Path, commit: str, mode: str):
    mode = RETRIEVAL[commit] if mode == "retrieval" else mode
    case = CASES[commit]
    run, report = _rehearse(tmp_path, _environment(tmp_path, mode, (commit,)), [case])
    name = case.split(".", 1)[1]
    skips = [{"case": name, "reason": REASONS[commit]}] if mode == "export" else []
    assert report == {"ran": 1, "cases": [name], "skips": skips}, run.stdout + run.stderr
    assert (run.returncode == 0) == (mode == "export"), run.stdout + run.stderr


def test_without_the_history_both_rehearsal_history_cases_skip(tmp_path: Path):
    run, report = _rehearse(tmp_path, _environment(tmp_path, "export", tuple(CASES)), list(CASES.values()))
    assert run.returncode == 0, run.stdout + run.stderr
    assert sorted(report["skips"], key=lambda skip: skip["case"]) == sorted(
        ({"case": CASES[commit].split(".", 1)[1], "reason": REASONS[commit]} for commit in CASES),
        key=lambda skip: skip["case"])


def _stub_root(tmp_path: Path, harness: str, script: str) -> Path:
    """A product root with the real runner and a stand-in harness."""
    root = tmp_path / "root"
    (root / "deploy" / "tests").mkdir(parents=True)
    shutil.copy(TESTS / "parallel_cases.py", root / "deploy" / "tests" / "parallel_cases.py")
    (root / "deploy" / "tests" / harness).write_text(script, encoding="utf-8")
    return root


def test_the_history_run_reads_the_plan_result_strictly(tmp_path: Path):
    # The case reads ok, but the child's run did not succeed.
    payload = {"complete": True, "successful": False, "skips": [],
               "cases": [{"id": history.PLAN_CASE, "outcome": "ok", "line": "x"}]}
    root = _stub_root(tmp_path, "test_deploy_plan.sh", f"printf '%s' '{json.dumps(payload)}' >\"$3\"\n")
    problems = history._plan_problems(root, dict(os.environ), tmp_path)
    assert len(problems) == 1 and "the child's run did not succeed" in problems[0], problems


@pytest.mark.parametrize("printed,problem", [
    ('x ... skipped "a"\\nRan 1 test in 0.1s\\n\\nOK (skipped=1)\\n', "it printed skips ['a'] and reported []"),
    ("x ... FAIL\\nRan 1 test in 0.1s\\n\\nFAILED (failures=1)\\n", "it printed FAILED (failures=1)"),
    ("", "it printed no summary"),
], ids=["printed skip", "printed failure", "no summary"])
def test_the_history_run_holds_the_plan_result_to_its_output(tmp_path: Path, printed: str, problem: str):
    # The result file is clean; what the child printed is not.
    payload = {"complete": True, "successful": True, "skips": [],
               "cases": [{"id": history.PLAN_CASE, "outcome": "ok", "line": "x"}]}
    script = f"printf '{printed}' >&2\nprintf '%s' '{json.dumps(payload)}' >\"$3\"\n"
    root = _stub_root(tmp_path, "test_deploy_plan.sh", script)
    problems = history._plan_problems(root, dict(os.environ), tmp_path)
    assert len(problems) == 1 and problem in problems[0], problems


def test_the_history_run_checks_the_rehearsal_report_against_its_output(tmp_path: Path):
    # The run printed two skips; its report holds none.
    names = [case.split(".", 1)[1] for case in history.REHEARSAL_CASES]
    report = {"ran": len(names), "cases": names, "skips": []}
    script = ("printf 'a ... skipped %s\\nb ... skipped %s\\nRan 4 tests in 1.0s\\n\\nOK (skipped=2)\\n' "
              "\"'one'\" \"'two'\" >&2\n"
              f"printf '%s' '{json.dumps(report)}' >\"$REHEARSAL_SKIPS\"\n")
    root = _stub_root(tmp_path, "test_deploy_rehearsal.sh", script)
    problems = history._rehearsal_problems(root, dict(os.environ), tmp_path)
    assert len(problems) == 1, problems
    assert "it printed skips ['one', 'two'] and reported []" in problems[0]
    assert "its summary counts 2 skips and it reported 0" in problems[0]


def test_the_history_run_refuses_a_skip(tmp_path: Path):
    # Without the history every case skips, and the run that a release starts
    # in the source tree must refuse that.
    env = _environment(tmp_path, "export", tuple(CASES))
    run = subprocess.run([sys.executable, str(TESTS / "history_commits.py"), "run", str(PRODUCT)],
                         capture_output=True, text=True, stdin=subprocess.DEVNULL, cwd=PRODUCT, env=env,
                         timeout=900)
    assert run.returncode == 1, run.stderr
    assert f"unexpected skips: {history.PLAN_CASE}: {REASONS[history.V220_COMMIT]}" in run.stderr
    assert f"{CASES[history.V220_COMMIT].split('.', 1)[1]}: {REASONS[history.V220_COMMIT]}" in run.stderr
    assert "'skipped': 0" not in run.stderr and history.UNIT_FILES[0] in run.stderr


def _junit(path: Path, cases: list[tuple[str, str, str]]) -> Path:
    """A junit report with (classname, name, verdict) test cases; verdict is
    '' for a pass or skipped, failure or error."""
    rows = "".join(f'<testcase classname="{c}" name="{n}">' + (f"<{v}/>" if v else "") + "</testcase>"
                   for c, n, v in cases)
    path.write_text(f'<testsuites><testsuite tests="{len(cases)}">{rows}</testsuite></testsuites>',
                    encoding="utf-8")
    return path


COLLECTED = [f"{history.UNIT_FILES[0]}::test_a", f"{history.UNIT_FILES[0]}::test_b[x::y]",
             *(f"{name}::Class::test_c" for name in history.UNIT_FILES[1:])]


def _classname(name: str, cls: str = "") -> str:
    return name.removesuffix(".py").replace("/", ".") + (f".{cls}" if cls else "")


ALL_PASSED = [(_classname(history.UNIT_FILES[0]), "test_a", ""), (_classname(history.UNIT_FILES[0]), "test_b[x::y]", ""),
              *((_classname(name, "Class"), "test_c", "") for name in history.UNIT_FILES[1:])]


@pytest.mark.parametrize("cases,problem", [
    (ALL_PASSED, None),
    (ALL_PASSED[1:], "1 collected cases did not pass"),
    ([(*ALL_PASSED[0][:2], "skipped"), *ALL_PASSED[1:]], "not passed: "),
    ([*ALL_PASSED, (_classname(history.UNIT_FILES[0]), "test_extra", "")], "1 were not collected"),
], ids=["every case passed", "one case did not run", "one case skipped", "one case not collected"])
def test_the_unit_leg_proves_each_collected_case_passed(tmp_path: Path, cases, problem):
    problems, files = history.coverage_problems(COLLECTED, _junit(tmp_path / "unit.xml", cases))
    assert files == {history.UNIT_FILES[0]: 2, **{name: 1 for name in history.UNIT_FILES[1:]}}
    if problem is None:
        assert problems == []
    else:
        assert any(problem in found for found in problems), problems


def test_the_unit_leg_needs_every_file_to_collect_a_case(tmp_path: Path):
    problems, _ = history.coverage_problems(COLLECTED[:2], _junit(tmp_path / "unit.xml", ALL_PASSED[:2]))
    assert f"{history.UNIT_FILES[1]} collected no case" in problems


def test_the_unit_leg_runs_every_case_whatever_env_file_the_caller_names(tmp_path: Path, monkeypatch):
    # An env file that `uv run` would read narrows pytest to one case.
    env_file = tmp_path / "narrow.env"
    env_file.write_text("PYTEST_ADDOPTS=-k test_the_anchor_step_fixture_is_the_anchors_manifest\n", encoding="utf-8")
    monkeypatch.setenv("UV_ENV_FILE", str(env_file))
    monkeypatch.delenv("UV_NO_ENV_FILE", raising=False)
    environment = history._clean_environment()
    assert "UV_ENV_FILE" not in environment and environment["UV_NO_ENV_FILE"] == "1"
    problems, files = history._unit_problems(PRODUCT, {**environment, "UV_ENV_FILE": str(env_file)}, tmp_path)
    # Narrowed, pytest would collect one case. Without the source repository's
    # history the files skip, so only the collection is checked here.
    assert all(count > 1 for count in files.values()), files
    assert not any("collected no case" in problem or re.search(r"\b[1-9][0-9]* were not collected", problem)
                   for problem in problems), problems


def test_a_refused_unit_skip_shows_its_reason(tmp_path: Path):
    # Without the history the unit files skip; the refusal names the reason.
    problems, _ = history._unit_problems(PRODUCT, _environment(tmp_path, "export", tuple(CASES)), tmp_path)
    assert len(problems) == 1 and "SKIPPED [" in problems[0], problems
    assert REASONS[history.V220_COMMIT] in problems[0]


def _calls_commit_present(source: str) -> set[str]:
    """The test cases, as Class.test or test, whose body calls commit_present
    directly or through a helper of their class or module."""
    import ast
    import re
    tree = None
    for body in re.findall(r"<<'(\w+)'\n(.*?)^\1$", source, re.S | re.M) or [("", source)]:
        try:
            tree = ast.parse(body[1])
        except SyntaxError:
            continue
        if "commit_present" in body[1]:
            break
    functions: dict[str, tuple[str, ast.AST]] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef):
            for item in node.body:
                if isinstance(item, ast.FunctionDef):
                    functions[f"{node.name}.{item.name}"] = (node.name, item)
    for item in tree.body:
        if isinstance(item, ast.FunctionDef):
            functions[item.name] = ("", item)

    def calls(item):
        names = set()
        for node in ast.walk(item):
            if isinstance(node, ast.Call):
                target = node.func
                names.add(target.attr if isinstance(target, ast.Attribute) else getattr(target, "id", ""))
            if isinstance(node, ast.arg):
                names.add(node.arg)  # a pytest fixture used as a parameter
        return names

    reach = {key for key, (_, item) in functions.items() if "commit_present" in calls(item)}
    changed = True
    while changed:
        changed = False
        for key, (cls, item) in functions.items():
            short = {other.split(".")[-1] for other in reach}
            if key not in reach and calls(item) & short:
                reach.add(key)
                changed = True
    return {key for key in reach if key.split(".")[-1].startswith("test_")}


def test_every_case_that_reads_history_is_a_history_case():
    plan = _calls_commit_present(PLAN_HARNESS.read_text(encoding="utf-8"))
    assert plan == {history.PLAN_CASE}
    rehearsal = _calls_commit_present(REHEARSAL_HARNESS.read_text(encoding="utf-8"))
    assert rehearsal == set(history.REHEARSAL_CASES)
    readers = {f"tests/unit/{path.name}" for path in (PRODUCT / "tests" / "unit").glob("test_*.py")
               if path.name != "test_history_commits.py" and "commit_present(" in path.read_text(encoding="utf-8")}
    assert readers == set(history.UNIT_FILES)
    for name in history.UNIT_FILES:
        assert _calls_commit_present((PRODUCT / name).read_text(encoding="utf-8")), name
