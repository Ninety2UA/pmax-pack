"""The shard runner of the deploy harnesses proves what every child ran.

Stand-in children are small Python scripts: each is told which ids it was
given and what it should do instead (run them, skip one, run one twice, die),
so every way a child can drop or swap a case is shown to fail the run.
"""
from __future__ import annotations

import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import textwrap
import unittest
from io import StringIO
from pathlib import Path

import pytest

PRODUCT = Path(__file__).resolve().parents[2]
RUNNER = PRODUCT / "deploy" / "tests" / "parallel_cases.py"
PLAN_HARNESS = PRODUCT / "deploy" / "tests" / "test_deploy_plan.sh"
FIRST_RUN_HARNESS = PRODUCT / "deploy" / "tests" / "test_deploy_first_run.sh"


def _runner():
    spec = importlib.util.spec_from_file_location("parallel_cases_under_test", RUNNER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


parallel_cases = _runner()

# A stand-in child: `CHILD RESULT MODE ID...` writes a result file for MODE.
CHILD = textwrap.dedent('''
    import json, os, signal, sys
    result, mode, *ids = sys.argv[1:]
    print("child output for", " ".join(ids), flush=True)
    if mode == "signal" and ids[0] == "C.test_a":
        os.kill(os.getpid(), signal.SIGKILL)
    outcomes = {name: "ok" for name in ids}
    ran = list(ids)
    if mode == "twice" and "C.test_a" in ids:
        ran = ["C.test_a" if name == "C.test_b" else name for name in ran]
    if mode == "repeat" and "C.test_a" in ids:
        ran.append("C.test_a")
    if mode == "once":
        ran = list(dict.fromkeys(ran))
    if mode == "foreign" and ids:
        ran.append("C.test_zz")
    if mode == "swap" and "C.test_a" in ids:
        ran = ["C.test_other" if name == "C.test_a" else name for name in ran]
    for bad in ("FAIL", "ERROR", "skipped 'no'"):
        if mode == bad.split()[0].lower() and "C.test_a" in ids:
            outcomes["C.test_a"] = bad
    skips = []
    if mode == "skipped" and "C.test_a" in ids:
        skips = [{"id": "C.test_a", "reason": "no"}]
    if mode in ("knownskip", "twoskips", "noevent", "period") and "C.test_a" in ids:
        outcomes["C.test_a"] = "known skip 'no history'"
        skips = {"knownskip": [{"id": "C.test_a", "reason": "no history"}],
                 "period": [{"id": "C.test_a", "reason": "no history"}],
                 "twoskips": [{"id": "C.test_a", "reason": "other"}, {"id": "C.test_a", "reason": "no history"}],
                 "noevent": []}[mode]
    successful = mode != "teardown"
    cases = [{"id": name, "outcome": outcomes.get(name, "ok"),
              "line": f"{name.split('.')[1]} (__main__.{name}) ... {outcomes.get(name, 'ok')}"} for name in ran]
    # What unittest prints for the run, as the report says, but in the modes
    # whose output disagrees with their report.
    printed = [skip["reason"] for skip in skips]
    summary = "FAILED (failures=1)" if any(o in ("FAIL", "ERROR") for o in outcomes.values()) else "OK"
    if mode == "printedskip" and "C.test_a" in ids:
        printed, summary = ["no"], "OK (skipped=2)"
    elif mode == "period" and "C.test_a" in ids:
        printed = [reason + "." for reason in printed]
    elif mode == "printedfail" and "C.test_a" in ids:
        summary = "FAILED (failures=1)"
    elif printed and summary == "OK":
        summary = f"OK (skipped={len(printed)})"
    for reason in printed:
        print(f"test_a (__main__.C.test_a) ... skipped {reason!r}")
    print(f"Ran {len(ran)} tests in 0.001s\\n\\n{summary}", flush=True)
    if mode == "nofile" and "C.test_a" in ids:
        sys.exit(0)
    if mode == "half" and "C.test_a" in ids:
        open(result, "w").write(json.dumps({"complete": True, "successful": successful, "cases": cases})[:20]); sys.exit(0)
    payload = {"complete": True, "successful": successful, "cases": cases, "skips": skips}
    if mode == "noskips":
        del payload["skips"]
    open(result, "w").write(json.dumps(payload))
    sys.exit(3 if mode == "exit" and "C.test_a" in ids else 0)
''')

IDS = ["C.test_a", "C.test_b", "C.test_c", "C.test_d"]


def _run(tmp_path: Path, mode: str, workers: int = 2, ids=IDS, known_skips=None) -> tuple[int, str]:
    child = tmp_path / "child.py"
    child.write_text(CHILD)
    stream = StringIO()

    def command(shard, result):
        return [sys.executable, str(child), str(result), mode, *shard]

    code = parallel_cases.run_parallel(ids, workers, command, stream=stream, known_skips=known_skips or {})
    return code, stream.getvalue()


@pytest.mark.parametrize("workers", [1, 2, 9])
def test_the_deal_covers_every_id_once(workers: int):
    ids = [f"C.test_{index:02d}" for index in range(7)]
    shards = parallel_cases.deal(ids, workers)
    assert len(shards) == min(workers, len(ids))
    assert sorted(name for shard in shards for name in shard) == ids


def test_ids_are_class_qualified_and_sorted():
    import types

    module = types.ModuleType("suite_under_test")

    class Second(unittest.TestCase):
        def test_b(self): pass
        def test_a(self): pass

    class First(unittest.TestCase):
        def test_z(self): pass

    module.Second, module.First = Second, First
    assert parallel_cases.suite_ids(module) == ["First.test_z", "Second.test_a", "Second.test_b"]


def test_a_good_run_prints_every_line_in_name_order(tmp_path: Path):
    code, output = _run(tmp_path, "good")
    assert code == 0, output
    lines = output.splitlines()
    assert lines[:4] == [f"test_{x} (__main__.C.test_{x}) ... ok" for x in "abcd"]
    assert lines[4] == "-" * 70
    assert lines[5].startswith("Ran 4 tests in ")
    assert lines[-1] == "OK"


def test_every_child_runs_with_one_worker_and_none_of_the_parents_state(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("PMAX_TEST_WORKERS", "7")
    monkeypatch.setenv("PMAX_TEST_LEDGER", str(tmp_path / "ledger"))
    monkeypatch.setenv("BASH_ENV", str(tmp_path / "functions.sh"))
    seen = tmp_path / "seen"
    seen.mkdir()
    child = tmp_path / "child.py"
    child.write_text(CHILD)

    def command(shard, result):
        return ["bash", "-c", 'echo "$PMAX_TEST_WORKERS ${PMAX_TEST_LEDGER-unset} ${BASH_ENV-unset}" >"$1"; shift; exec "$@"',
                "child", str(seen / shard[0]), sys.executable, str(child), str(result), "good", *shard]

    assert parallel_cases.run_parallel(IDS, 2, command, stream=StringIO()) == 0
    assert [path.read_text() for path in sorted(seen.iterdir())] == ["1 unset unset\n"] * 2


@pytest.mark.parametrize("mode,named", [
    ("twice", ["missing: C.test_b", "repeated: C.test_a"]),
    ("repeat", ["repeated: C.test_a"]),
    ("foreign", ["foreign: C.test_zz"]),
    ("swap", ["missing: C.test_a", "foreign: C.test_other"]),
    ("fail", ["not ok: C.test_a (FAIL)"]),
    ("error", ["not ok: C.test_a (ERROR)"]),
    ("skipped", ["not ok: C.test_a (skipped 'no')"]),
    ("exit", ["exited 3"]),
    ("nofile", ["wrote no complete result, missing: C.test_a, C.test_c"]),
    ("half", ["wrote no complete result, missing: C.test_a, C.test_c"]),
    ("signal", ["exited -9", "missing: C.test_a, C.test_c"]),
    ("teardown", ["the child's run did not succeed"]),
    ("noskips", ["wrote no complete result, missing: C.test_a, C.test_c"]),
    # The report is clean, but the child printed a skip and its count.
    ("printedskip", ["it printed skips ['no'] and reported []", "its summary counts 2 skips and it reported 0"]),
    ("printedfail", ["it printed FAILED (failures=1)"]),
])
def test_a_child_that_does_not_prove_its_cases_fails_the_run(tmp_path: Path, mode: str, named: list[str]):
    # Two workers deal a and c to the first child, b and d to the second;
    # "twice" needs a and b in one child, so it runs with one worker.
    code, output = _run(tmp_path, mode, workers=1 if mode == "twice" else 2)
    assert code == 1, output
    assert output.splitlines()[-1].startswith("FAILED (")
    for text in named:
        assert text in output, output
    assert "child output for" in output


def test_a_failed_subtest_is_recorded_as_a_failed_case(tmp_path: Path):
    class Sample(unittest.TestCase):
        def test_sub(self):
            with self.subTest(case=1):
                self.assertEqual(1, 2)

        def test_fine(self):
            pass

    result = parallel_cases.RecordingResult(unittest.runner._WritelnDecorator(StringIO()), True, 2)
    unittest.TestLoader().loadTestsFromTestCase(Sample).run(result)
    outcomes = {name: record["outcome"] for name, record in result.records.items()}
    assert outcomes == {"Sample.test_fine": "ok", "Sample.test_sub": "FAIL"}


def test_a_skipped_subtest_or_case_is_not_ok():
    """unittest calls the whole run a success with a skip or an expected
    failure in it; the suite's verdict does not."""
    class Sample(unittest.TestCase):
        def test_sub_skip(self):
            with self.subTest(case=1):
                self.skipTest("not here")

        def test_skip(self):
            self.skipTest("never")

        @unittest.expectedFailure
        def test_expected(self):
            self.assertEqual(1, 2)

    result = parallel_cases.RecordingResult(unittest.runner._WritelnDecorator(StringIO()), True, 2)
    unittest.TestLoader().loadTestsFromTestCase(Sample).run(result)
    outcomes = {name: record["outcome"] for name, record in result.records.items()}
    assert outcomes == {"Sample.test_sub_skip": "skipped 'not here'", "Sample.test_skip": "skipped 'never'",
                        "Sample.test_expected": "expected failure"}
    assert result.not_ok() == sorted(f"{name} ({outcome})" for name, outcome in outcomes.items())
    assert result.wasSuccessful() and not parallel_cases._verdict(result)


def test_a_skip_passes_only_for_a_case_and_reason_the_suite_lists():
    class Sample(unittest.TestCase):
        def test_listed(self):
            self.skipTest("no history")

        def test_sub_listed(self):
            with self.subTest(case=1):
                self.skipTest("no history")

        def test_other_case(self):
            self.skipTest("no history")

        def test_other_reason(self):
            self.skipTest("something else")

        def test_reason_with_suffix(self):
            self.skipTest("no history.")

        def test_reason_cut_short(self):
            self.skipTest("no histor")

    known = {"Sample.test_listed": ("no history",), "Sample.test_sub_listed": ("no history",),
             "Sample.test_other_reason": ("no history",), "Sample.test_reason_with_suffix": ("no history",),
             "Sample.test_reason_cut_short": ("no history",)}
    result = parallel_cases.recording(known)(unittest.runner._WritelnDecorator(StringIO()), True, 2)
    unittest.TestLoader().loadTestsFromTestCase(Sample).run(result)
    outcomes = {name: record["outcome"] for name, record in result.records.items()}
    assert outcomes == {"Sample.test_listed": "known skip 'no history'",
                        "Sample.test_sub_listed": "known skip 'no history'",
                        "Sample.test_other_case": "skipped 'no history'",
                        "Sample.test_other_reason": "skipped 'something else'",
                        "Sample.test_reason_with_suffix": "skipped 'no history.'",
                        "Sample.test_reason_cut_short": "skipped 'no histor'"}
    assert result.not_ok() == ["Sample.test_other_case (skipped 'no history')",
                               "Sample.test_other_reason (skipped 'something else')",
                               "Sample.test_reason_cut_short (skipped 'no histor')",
                               "Sample.test_reason_with_suffix (skipped 'no history.')"]
    assert not parallel_cases._verdict(result)


@pytest.mark.parametrize("known", [{"Sample.test_a": ["no history"]}, {"Sample.test_a": ()},
                                   {"Sample.test_a": ("",)}, {"Sample.test_a": "no history"}])
def test_a_malformed_known_skip_list_is_refused(known):
    with pytest.raises(ValueError):
        parallel_cases.recording(known)


@pytest.mark.parametrize("known,passes", [
    ({"C.test_a": ("no history",)}, True),
    ({}, False),
    ({"C.test_b": ("no history",)}, False),
    ({"C.test_a": ("another reason",)}, False),
    ({"C.test_a": ("no history.",)}, False),
    ({"C.test_a": ("no histor",)}, False),
], ids=["listed", "unlisted", "other case", "other reason", "listed reason with a suffix",
        "listed reason cut short"])
def test_the_parent_accepts_a_childs_known_skip_only_when_it_lists_it(tmp_path: Path, known, passes: bool):
    # The parent checks the child's word against its own list.
    code, output = _run(tmp_path, "knownskip", known_skips=known)
    assert (code == 0) == passes, output
    assert ("not ok: C.test_a (known skip 'no history')" in output) == (not passes), output
    if passes:
        # The summary counts the known skips it accepted.
        assert output.splitlines()[-1] == "OK (known skips=1)", output


@pytest.mark.parametrize("known,problem", [
    # The case ends on its listed reason, but it skipped for another before.
    ({"C.test_a": ("no history",)}, "unexpected skips: C.test_a: other"),
], ids=["an earlier unlisted skip"])
def test_the_parent_checks_every_skip_a_child_saw(tmp_path: Path, known, problem: str):
    code, output = _run(tmp_path, "twoskips", known_skips=known)
    assert code == 1 and problem in output, output
    # Both reasons listed: each skip proves out.
    code, output = _run(tmp_path, "twoskips", known_skips={"C.test_a": ("no history", "other")})
    assert code == 0, output


def test_a_printed_reason_must_be_the_reported_one(tmp_path: Path):
    # The child printed the listed reason with an extra period and reported the listed one.
    code, output = _run(tmp_path, "period", known_skips={"C.test_a": ("no history",)})
    assert code == 1 and "it printed skips ['no history.'] and reported ['no history']" in output, output


def test_a_known_skip_the_child_did_not_report_as_a_skip_fails(tmp_path: Path):
    code, output = _run(tmp_path, "noevent", known_skips={"C.test_a": ("no history",)})
    assert code == 1 and "known skips without their skip: C.test_a (known skip 'no history')" in output, output


def test_a_child_reports_each_skip_with_its_reason(tmp_path: Path):
    """The real child writes every skip it saw, even one a later known skip of
    the same case would otherwise stand for."""
    script = tmp_path / "suite.py"
    script.write_text(SUITE.format(folder=str(RUNNER.parent), body="\n        with self.subTest(case=1): "
                                   "self.skipTest('other')\n        self.skipTest('no history')",
                                   known=", known_skips={'Sample.test_a': ('no history', 'other')}"))
    result_path = tmp_path / "result.json"
    env = {key: value for key, value in os.environ.items() if not key.startswith("PMAX_TEST_")}
    run = subprocess.run([sys.executable, str(script), "Sample.test_a"], capture_output=True, text=True,
                         env={**env, "PMAX_TEST_SHARD_RESULT": str(result_path)})
    assert run.returncode == 0, run.stderr
    assert json.loads(result_path.read_text())["skips"] == [
        {"id": "Sample.test_a", "reason": "other"}, {"id": "Sample.test_a", "reason": "no history"}]


@pytest.mark.parametrize("body,passes", [
    # A known skip holds only until the case reports anything else.
    ("with self.subTest(case=1): self.skipTest('no history')\n"
     "        with self.subTest(case=2): self.skipTest('other')", False),
    ("with self.subTest(case=1): self.skipTest('no history')\n"
     "        self.skipTest('other')", False),
    ("with self.subTest(case=1): self.skipTest('other')\n"
     "        with self.subTest(case=2): self.skipTest('no history')", False),
    ("with self.subTest(case=1): self.skipTest('other')\n"
     "        self.skipTest('no history')", False),
    ("with self.subTest(case=1): self.skipTest('no history')\n"
     "        with self.subTest(case=2): self.fail('late')", False),
    ("with self.subTest(case=1): self.skipTest('no history')\n"
     "        with self.subTest(case=2): self.skipTest('no history')", True),
    ("with self.subTest(case=1): self.skipTest('no history')\n"
     "        self.skipTest('no history')", True),
], ids=["listed then unlisted subtest", "listed subtest then unlisted case", "unlisted then listed subtest",
        "unlisted subtest then listed case", "listed subtest then a failure", "two listed subtests",
        "listed subtest then listed case"])
@pytest.mark.parametrize("workers", ["1", "3"])
def test_a_known_skip_never_hides_a_later_outcome(tmp_path: Path, body: str, passes: bool, workers: str):
    code, stderr = _suite_run(tmp_path, workers, body, ", known_skips={'Sample.test_a': ('no history',)}")
    assert (code == 0) == passes, stderr


def test_a_deal_that_gives_a_case_twice_fails_whatever_the_child_ran(tmp_path: Path, monkeypatch):
    # The child runs what it was given, or the case once: neither may pass.
    monkeypatch.setattr(parallel_cases, "deal", lambda ids, workers: [[ids[0], ids[0]], list(ids[1:])])
    code, output = _run(tmp_path, "good")
    assert code == 1 and "5 ran for 4" in output, output
    code, output = _run(tmp_path, "once")
    assert code == 1 and "missing: C.test_a" in output, output


def test_a_case_that_starts_twice_is_listed_twice():
    class Sample(unittest.TestCase):
        def test_a(self): pass
        def test_b(self): pass

    result = parallel_cases.RecordingResult(unittest.runner._WritelnDecorator(StringIO()), True, 2)
    unittest.TestSuite([Sample("test_a"), Sample("test_b"), Sample("test_a")]).run(result)
    assert [case["id"] for case in result.cases()] == ["Sample.test_a", "Sample.test_b", "Sample.test_a"]


def test_a_class_fixture_that_fails_is_listed_beside_the_cases():
    class Sample(unittest.TestCase):
        @classmethod
        def tearDownClass(cls): raise RuntimeError("late")
        def test_a(self): pass

    result = parallel_cases.RecordingResult(unittest.runner._WritelnDecorator(StringIO()), True, 2)
    unittest.TestLoader().loadTestsFromTestCase(Sample).run(result)
    assert [case["outcome"] for case in result.cases()] == ["ok", "ERROR"]
    assert not parallel_cases._verdict(result)


# A harness suite as the harnesses end one, run with one worker.
SUITE = """
import sys, unittest
sys.path.insert(0, {folder!r})
from parallel_cases import run_suite

class Sample(unittest.TestCase):
    def test_a(self): {body}
    def test_b(self): pass

run_suite("sample", sys.argv[1:]{known})
"""


@pytest.mark.parametrize("body,named,code,ledger", [
    ("pass", [], 0, "sample\t2\n"),
    ("pass", ["Sample.test_b"], 0, "sample\t1\n"),
    ("self.fail()", [], 1, ""),
    ("self.skipTest('no')", [], 1, ""),
    ("self._outcome.result.stop()", [], 1, ""),
], ids=["good", "named", "failed", "skipped", "stopped early"])
def test_a_suite_in_one_process_passes_only_when_every_case_ran(
        tmp_path: Path, body: str, named: list[str], code: int, ledger: str):
    written = tmp_path / "ledger"
    written.touch()
    env = {key: value for key, value in os.environ.items() if not key.startswith("PMAX_TEST_")}
    result = subprocess.run(
        [sys.executable, "-c", SUITE.format(folder=str(RUNNER.parent), body=body, known=""), *named],
        capture_output=True, text=True, env={**env, "PMAX_TEST_LEDGER": str(written)})
    assert result.returncode == code, result.stderr
    assert written.read_text() == ledger


def _suite_run(tmp_path: Path, workers: str, body: str, known: str) -> tuple[int, str]:
    """Run SUITE with test_a's body and run_suite's extra arguments on
    `workers`, as a harness runs it: a shard starts the harness again."""
    env = {key: value for key, value in os.environ.items() if not key.startswith("PMAX_TEST_")}
    script = tmp_path / "suite.py"
    script.write_text(SUITE.format(folder=str(RUNNER.parent), body="\n        " + body, known=known))
    harness = tmp_path / "harness.sh"
    harness.write_text(f'export PMAX_TEST_SHARD_RESULT="$3"\nshift 3\nexec {sys.executable} {script} "$@"\n')
    result = subprocess.run([sys.executable, str(script)], capture_output=True, text=True,
                            env={**env, "PMAX_TEST_WORKERS": workers, "PMAX_TEST_HARNESS": str(harness)})
    return result.returncode, result.stderr


@pytest.mark.parametrize("known", ["['no history']", "()", "('',)", "'no history'"],
                         ids=["list", "empty", "empty reason", "string"])
@pytest.mark.parametrize("workers", ["1", "3"])
def test_run_suite_refuses_a_malformed_known_skip_list_before_any_case(tmp_path: Path, known: str, workers: str):
    code, stderr = _suite_run(tmp_path, workers, "pass", f", known_skips={{'Sample.test_a': {known}}}")
    assert code == 1 and "must be a tuple of reasons" in stderr, stderr
    assert "Ran " not in stderr


@pytest.mark.parametrize("workers", ["1", "3"])
@pytest.mark.parametrize("body,known,code", [
    ("self.skipTest('no history')", ", known_skips={'Sample.test_a': ('no history',)}", 0),
    ("self.skipTest('no history')", ", known_skips={'Sample.test_b': ('no history',)}", 1),
    ("self.skipTest('other')", ", known_skips={'Sample.test_a': ('no history',)}", 1),
    ("pass", ", known_skips={'Sample.test_zz': ('no history',)}", 1),
], ids=["listed", "other case", "other reason", "no such case"])
def test_a_suite_passes_a_skip_only_when_it_lists_it(tmp_path: Path, workers: str, body: str, known: str, code: int):
    written = tmp_path / "ledger"
    written.touch()
    env = {key: value for key, value in os.environ.items() if not key.startswith("PMAX_TEST_")}
    script = tmp_path / "suite.py"
    script.write_text(SUITE.format(folder=str(RUNNER.parent), body=body, known=known))
    # A shard starts the harness again as `bash HARNESS --shard ...`; this one
    # starts the suite script with the case ids it was given.
    harness = tmp_path / "harness.sh"
    harness.write_text(f'export PMAX_TEST_SHARD_RESULT="$3"\nshift 3\nexec {sys.executable} {script} "$@"\n')
    result = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True,
        env={**env, "PMAX_TEST_LEDGER": str(written), "PMAX_TEST_WORKERS": workers,
             "PMAX_TEST_HARNESS": str(harness)})
    assert result.returncode == code, result.stderr
    assert written.read_text() == ("sample\t2\n" if code == 0 else "")
    if "test_zz" in known:
        assert "known_skips names no case of the suite: Sample.test_zz" in result.stderr


@pytest.mark.parametrize("workers", ["1", "3"])
def test_a_suite_without_a_case_fails(tmp_path: Path, workers: str):
    written = tmp_path / "ledger"
    written.touch()
    env = {key: value for key, value in os.environ.items() if not key.startswith("PMAX_TEST_")}
    empty = SUITE.format(folder=str(RUNNER.parent), body="pass", known="").replace("def test_", "def check_")
    result = subprocess.run(
        [sys.executable, "-c", empty], capture_output=True, text=True,
        env={**env, "PMAX_TEST_LEDGER": str(written), "PMAX_TEST_WORKERS": workers, "PMAX_TEST_HARNESS": "unused"})
    assert result.returncode == 1 and "FAILED (no case ran)" in result.stderr, result.stderr
    assert "\nOK" not in result.stderr
    assert written.read_text() == ""


def test_the_runner_refuses_an_empty_list():
    output = StringIO()
    assert parallel_cases.run_parallel([], 3, lambda shard, result: ["false"], stream=output) == 1
    assert output.getvalue() == "FAILED (no case ran)\n"


def _hand_run(harness: Path, **selectors: str) -> subprocess.CompletedProcess[str]:
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(("PMAX_", "U11_", "U18_", "CLOUDSDK_"))}
    return subprocess.run(["bash", str(harness)], capture_output=True, text=True, stdin=subprocess.DEVNULL,
                          env={**env, **selectors})


@pytest.mark.parametrize("value,code", [
    ("LookerDeployTests.test_organization_required", 0),
    ("LookerDeployTests.test_organization_required ", 1),
    ("-k organization_required", 1),
    ("LookerDeployTests.test_organization_required LookerDeployTests.test_every_phase_reads", 1),
])
def test_a_looker_selector_by_hand_is_one_case_name(value: str, code: int):
    result = _hand_run(PLAN_HARNESS, U18_TESTS_ONLY="1", U18_CASE=value)
    assert result.returncode == code, result.stderr
    # The one-case suite before it reports first.
    assert result.stderr.rstrip().splitlines()[-1].startswith("FAILED" if code else "OK"), result.stderr
    assert result.stderr.count("Ran 1 test in") == 2 or code, result.stderr


def test_a_shard_runs_every_case_it_is_given(tmp_path: Path):
    ids = ["LookerDeployTests.test_organization_required",
           "LookerDeployTests.test_positive_control_skips_non_table_objects"]
    written = tmp_path / "result.json"
    result = subprocess.run(["bash", str(PLAN_HARNESS), "--shard", "u18", str(written), *ids],
                            capture_output=True, text=True, stdin=subprocess.DEVNULL)
    assert parallel_cases.check_child(ids, result.returncode, written)[0] == [], result.stderr


@pytest.mark.parametrize("harness,selectors", [
    (PLAN_HARNESS, {"U11_TESTS_ONLY": "1",
                    "U11_CASE": "MigrationRetentionDeployTests.test_config_generation_missing_or_invalid_refuses_record"}),
    (FIRST_RUN_HARNESS, {"PMAX_TEST_BASELINE_DIGEST_ONLY": "1",
                         "PMAX_TEST_BASELINE_CASES":
                             "BaselineDigestContracts.test_plan_writes_nothing_and_prints_build_leaf"}),
], ids=["u11", "baseline"])
def test_a_harness_run_by_hand_still_takes_its_selector(harness: Path, selectors: dict[str, str]):
    # make refuses these (test_gates.py).
    result = _hand_run(harness, **selectors)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "Ran 1 test in" in result.stderr


LIVE_HARNESS = PRODUCT / "deploy" / "tests" / "test_deploy_live_ladder.sh"


def _live_function(name: str) -> str:
    return re.search(rf"^{name}\(\) \{{\n.*?^\}}\n", LIVE_HARNESS.read_text(encoding="utf-8"), re.M | re.S).group(0)


@pytest.mark.parametrize("workers", [1, 2, 6])
@pytest.mark.parametrize("failing", ["", "first", "third", "fourth"])
def test_one_failing_route_fails_the_live_ladder(workers: int, failing: str):
    # The failing route ends at once and the others later, so a wait that keeps
    # only the last status, or none, misses it.
    script = "\n".join([
        "set -euo pipefail", 'fail() { echo "FAIL: $*" >&2; exit 1; }',
        'run_route() { [[ "$1" != "$FAILING" ]] || exit 7; sleep 0.2; }',
        f"route_workers={workers}; running_routes=''; running_count=0",
        _live_function("start_route"), _live_function("finish_routes"),
        "for route in first second third fourth; do start_route $route seed; done", "finish_routes", "echo finished"])
    result = subprocess.run(["bash", "-c", script], capture_output=True, text=True,
                            env={**os.environ, "FAILING": failing})
    assert ("finished" in result.stdout) == (failing == ""), result
    assert (result.returncode == 0) == (failing == ""), result
    if failing and workers > 1:
        assert f"did not run to its end on: {failing}\n" in result.stderr


def test_the_live_ladders_copy_ignores_bytecode_and_reports_a_file_it_cannot_read(tmp_path: Path):
    root = tmp_path / "product"
    for name in ("deploy/lib/real.py", "deploy/lib/__pycache__/real.pyc", "README.md", ".gitignore"):
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(name)
    script = "set -euo pipefail\n" + _live_function("make_root") + 'make_root "$1"\necho copied\n'
    # GNU tar exits 1 when a folder changes while it reads it, as this one does.
    tar = tmp_path / "bin" / "tar"
    tar.parent.mkdir()
    tar.write_text("#!/bin/sh\n/usr/bin/env -i PATH=/usr/bin:/bin tar \"$@\"\nexit 1\n")
    tar.chmod(0o755)
    env = {**os.environ, "ROOT": str(root), "FAKE_PYTHON": sys.executable,
           "PATH": f"{tar.parent}{os.pathsep}{os.environ['PATH']}"}
    copied = subprocess.run(["bash", "-c", script, "bash", str(tmp_path / "copy")], capture_output=True, text=True, env=env)
    assert copied.returncode == 0, copied.stderr
    files = {str(path.relative_to(tmp_path / "copy")) for path in (tmp_path / "copy").rglob("*")}
    assert files == {"README.md", ".gitignore", "deploy", "deploy/lib", "deploy/lib/real.py"}
    assert not (tmp_path / "copy" / "deploy").is_symlink()
    (root / "deploy" / "lib" / "real.py").chmod(0)
    try:
        if os.access(root / "deploy" / "lib" / "real.py", os.R_OK):
            pytest.skip("this user reads every file")
        failed = subprocess.run(["bash", "-c", script, "bash", str(tmp_path / "second")],
                                capture_output=True, text=True, env=env)
    finally:
        (root / "deploy" / "lib" / "real.py").chmod(0o644)
    assert failed.returncode != 0 and "copied" not in failed.stdout


# The rehearsal harness in a product folder of its own, cut down to two cases.
QUICK_CASE = "test_caller_environment_is_scrubbed"
KNOWN_CASE = "test_anchor_keeps_legacy_default_cohort_days"


def _small_rehearsal(tmp_path: Path, plant: dict[str, str], replace: dict[str, str] | None = None,
                     extra: str = "") -> Path:
    root = tmp_path / "product"
    shutil.copytree(PRODUCT / "deploy", root / "deploy", ignore=shutil.ignore_patterns("__pycache__"))
    (root / "src").symlink_to(PRODUCT / "src")
    harness = root / "deploy" / "tests" / "test_deploy_rehearsal.sh"
    text = harness.read_text(encoding="utf-8")
    for name, body in plant.items():
        text, count = re.subn(rf"(    def {name}\(self\):\n)", lambda found: found.group(1) + body, text)
        assert count == 1, name
    for old, new in (replace or {}).items():
        text, count = re.subn(old, new, text, flags=re.M)
        assert count == 1, old
    kept = (QUICK_CASE, KNOWN_CASE)
    cut = (f"for _name in unittest.TestLoader().getTestCaseNames(RehearsalTests):\n"
           f"    if _name not in {kept!r}: delattr(RehearsalTests, _name)\nLONG_CASES = ()\n"
           f"KNOWN_SKIPS = {{_name: _reasons for _name, _reasons in KNOWN_SKIPS.items() if _name in {kept!r}}}\n"
           f"{extra}\n")
    assert text.count('if __name__ == "__main__":\n') == 1
    harness.write_text(text.replace('if __name__ == "__main__":\n', cut + 'if __name__ == "__main__":\n'),
                       encoding="utf-8")
    return harness


@pytest.mark.parametrize("workers", ["1", "2"])
@pytest.mark.parametrize("planted,passes", [
    ({}, True),
    ({QUICK_CASE: "        self.skipTest('planted skip')\n"}, False),
    ({QUICK_CASE: "        with self.subTest(case=1): self.skipTest('planted skip')\n"}, False),
    # A known reason covers its own cases only, and a known case its own reasons.
    ({QUICK_CASE: "        self.skipTest('recorded rollback anchor is unavailable')\n"}, False),
    ({KNOWN_CASE: "        self.skipTest('planted skip')\n"}, False),
], ids=["known skip", "case", "subtest", "known reason elsewhere", "other reason"])
def test_the_rehearsal_accepts_only_its_known_skips(tmp_path: Path, planted: dict[str, str], passes: bool, workers: str):
    # The folder holds no rollback anchor record, so the known case skips.
    harness = _small_rehearsal(tmp_path, planted)
    env = {key: value for key, value in os.environ.items() if not key.startswith(("PMAX_", "REHEARSAL_"))}
    result = subprocess.run(["bash", str(harness)], capture_output=True, text=True, stdin=subprocess.DEVNULL,
                            cwd=PRODUCT, env={**env, "PMAX_TEST_REHEARSAL_WORKERS": workers})
    assert (result.returncode == 0) == passes, result.stderr
    assert ("unexpected skips: " in result.stderr) == (not passes), result.stderr
    if passes:
        assert "OK (skipped=1)" in result.stderr


# The child's own check of its skips, switched off: only the parent can catch them.
CHILD_CHECK_OFF = {r"^    unexpected = unexpected_skips\(skips\)$": "    unexpected = []"}


@pytest.mark.parametrize("replace,planted,problem", [
    (CHILD_CHECK_OFF, {QUICK_CASE: "        self.skipTest('planted skip')\n"},
     "unexpected skips: test_caller_environment_is_scrubbed: planted skip"),
    ({**CHILD_CHECK_OFF, r"^    if report:$": "    if False:"}, {}, "wrote no skip report"),
    ({r'^    report = os.environ.get\("REHEARSAL_SKIPS"\)$': '    report = os.environ.get("REHEARSAL_SKIPS")\n'
      '    skips = [skip for skip in skips if skip[1] != "planted skip"]'},
     {QUICK_CASE: "        self.skipTest('planted skip')\n"},
     "it printed skips ['planted skip'] and reported []"),
    # The child prints one reason and reports another, the listed one.
    ({**CHILD_CHECK_OFF, r'^            \{"case": name, "reason": reason\} for name, reason in skips\]\}\), encoding="utf-8"\)$':
      '            {"case": name, "reason": reason.rstrip(".")} for name, reason in skips]}), encoding="utf-8")'},
     {KNOWN_CASE: "        self.skipTest('recorded rollback anchor is unavailable.')\n"},
     "it printed skips ['recorded rollback anchor is unavailable.'] and reported "
     "['recorded rollback anchor is unavailable']"),
], ids=["unlisted skip, child exits 0", "no skip report", "skip left out of the report", "printed reason differs"])
def test_the_rehearsal_parent_checks_each_childs_skips_itself(tmp_path: Path, replace, planted, problem: str):
    harness = _small_rehearsal(tmp_path, planted, replace)
    env = {key: value for key, value in os.environ.items() if not key.startswith(("PMAX_", "REHEARSAL_"))}
    result = subprocess.run(["bash", str(harness)], capture_output=True, text=True, stdin=subprocess.DEVNULL,
                            cwd=PRODUCT, env={**env, "PMAX_TEST_REHEARSAL_WORKERS": "2"})
    assert result.returncode == 1, result.stderr
    assert problem in result.stderr, result.stderr


@pytest.mark.parametrize("extra,problem", [
    ("KNOWN_SKIPS['test_no_such_case'] = ('x',)", "KNOWN_SKIPS names no case: test_no_such_case"),
    (f"KNOWN_SKIPS[{QUICK_CASE!r}] = ['x']", f"KNOWN_SKIPS[{QUICK_CASE!r}] must be a tuple of reasons"),
    (f"KNOWN_SKIPS[{QUICK_CASE!r}] = ()", f"KNOWN_SKIPS[{QUICK_CASE!r}] must be a tuple of reasons"),
], ids=["no such case", "a list", "no reason"])
@pytest.mark.parametrize("workers", ["1", "2"])
def test_the_rehearsal_refuses_a_malformed_known_skip_list_before_any_case(
        tmp_path: Path, extra: str, problem: str, workers: str):
    harness = _small_rehearsal(tmp_path, {}, extra=extra)
    env = {key: value for key, value in os.environ.items() if not key.startswith(("PMAX_", "REHEARSAL_"))}
    result = subprocess.run(["bash", str(harness)], capture_output=True, text=True, stdin=subprocess.DEVNULL,
                            cwd=PRODUCT, env={**env, "PMAX_TEST_REHEARSAL_WORKERS": workers})
    assert result.returncode == 1 and problem in result.stderr, result.stderr
    assert "Ran " not in result.stderr


@pytest.mark.parametrize("output,report,problem", [
    # The summary of a failed run counts its skips too.
    ("x ... skipped 'a'\nRan 1 test in 0.1s\n\nFAILED (failures=1, skipped=1)\n",
     {"ran": 1, "cases": ["test_x"], "skips": []}, "its summary counts 1 skips and it reported 0"),
    ("x ... skipped 'a'\ny ... skipped 'a'\nRan 2 tests in 0.1s\n\nOK (skipped=2)\n",
     {"ran": 2, "cases": ["test_x", "test_y"], "skips": []}, "it printed skips ['a', 'a'] and reported []"),
    ("Ran 1 test in 0.1s\n\nOK\n", {"ran": 1, "cases": ["test_other"], "skips": []},
     "its skip report ran 1: test_other, not test_x"),
    ("Ran 1 test in 0.1s\n\nOK\n", {"ran": 1, "skips": []}, "wrote no skip report"),
    # A failed test in the output, whatever the report and exit code say.
    ("test_x (__main__.RehearsalTests.test_x) ... FAIL\nRan 1 test in 0.1s\n\nFAILED (failures=1)\n",
     {"ran": 1, "cases": ["test_x"], "skips": []}, "it printed FAILED (failures=1)"),
    ("nothing ran\n", {"ran": 1, "cases": ["test_x"], "skips": []}, "it printed no summary"),
], ids=["failed summary", "both skips left out", "other case", "no case list", "printed failure", "no summary"])
def test_a_skip_report_must_match_the_printed_run(tmp_path: Path, output: str, report, problem: str):
    path = tmp_path / "report.json"
    path.write_text(json.dumps(report))
    cases = report.get("cases") if report.get("cases") != ["test_other"] else ["test_x"]
    problems = parallel_cases.check_skip_report(output, path, cases or ["test_x"], {"test_x": ("a",), "test_y": ("a",)})
    assert any(problem in found for found in problems), problems


def test_the_live_ladder_refuses_a_worker_count_that_is_no_number():
    # bash 3.2 ends a script on an unbound name inside (( )) with exit 0.
    harness = (PRODUCT / "deploy" / "tests" / "test_deploy_live_ladder.sh").read_text(encoding="utf-8")
    lines = harness.splitlines()
    start = lines.index('route_workers="${PMAX_TEST_WORKERS:-1}"')
    check = "fail() { echo \"FAIL: $*\" >&2; exit 1; }\n" + "\n".join(lines[start:start + 2]) + "\necho started"
    for value, code in (("two", 1), ("0", 1), ("08", 1), ("3", 0), ("", 0)):
        result = subprocess.run(["bash", "-c", "set -euo pipefail\n" + check], capture_output=True, text=True,
                                env={**os.environ, "PMAX_TEST_WORKERS": value})
        assert (result.returncode, "started" in result.stdout) == (code, code == 0), (value, result)


@pytest.mark.parametrize("rows,problem", [
    ("u11\t3\n", "suite u18 finished 0 times"),
    ("u11\t3\nu18\t2\nu18\t2\n", "suite u18 finished 2 times"),
    ("u11\t3\nu18\t0\n", "suite u18 ran no case"),
    ("u11\t3\nu18\t2\nother\t1\n", "unexpected suites: other"),
])
def test_the_ledger_needs_every_suite_once_with_a_case(tmp_path: Path, rows: str, problem: str):
    ledger = tmp_path / "ledger"
    ledger.write_text(rows)
    assert problem in parallel_cases.check_ledger(ledger, ["u11", "u18"])
    good = tmp_path / "good"
    good.write_text("u11\t3\nu18\t2\n")
    assert parallel_cases.check_ledger(good, ["u11", "u18"]) == []


@pytest.mark.parametrize("harness,args", [
    (PLAN_HARNESS, ["--bogus"]),
    (PLAN_HARNESS, ["--shard", "nosuite", "x"]),
    (PLAN_HARNESS, ["--shard", "u11", "result"]),
    (PLAN_HARNESS, ["--skip-rehearsal", "extra"]),
    (FIRST_RUN_HARNESS, ["--skip-rehearsal"]),
    (FIRST_RUN_HARNESS, ["--shard", "u11", "result", "Case.test_a"]),
])
def test_a_harness_refuses_an_unknown_argument_before_any_work(tmp_path: Path, harness: Path, args: list[str]):
    # Without a usable temporary folder any setup before the refusal fails.
    result = subprocess.run(["bash", str(harness), *args], capture_output=True, text=True,
                            stdin=subprocess.DEVNULL, timeout=60, cwd=tmp_path,
                            env={**os.environ, "TMPDIR": str(tmp_path / "absent")})
    assert result.returncode == 2, result.stdout + result.stderr
    assert "usage:" in result.stderr
    assert "PASS" not in result.stdout + result.stderr


def test_the_children_together_must_run_the_whole_suite(tmp_path: Path, monkeypatch):
    """A deal that drops a case gives each child a list it runs faithfully;
    the run still fails, because the ids are compared with the suite's list."""
    real_deal = parallel_cases.deal
    monkeypatch.setattr(parallel_cases, "deal", lambda ids, workers: [s[:-1] or s for s in real_deal(ids, workers)])
    code, output = _run(tmp_path, "good")
    assert code == 1, output
    assert "the cases ran differ from the suite: missing C.test_c" in output
