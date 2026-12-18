"""Run the cases of one harness suite in several copies of the harness.

A harness suite ends in `run_suite`. With cases named, or one worker, it runs
in this process. Otherwise the parent deals the class-qualified case ids over
child runs of the harness, each started as `bash HARNESS --shard SUITE RESULT
CASE...` with PMAX_TEST_WORKERS=1. A child runs only the cases it was given and
writes each id it ran and its outcome to RESULT. The parent passes only when
every child exited 0, wrote a complete result, ran exactly the ids it was given
(as sorted lists, so a missing, repeated or foreign case fails even when the
count is right) and every outcome is ok. Each suite that passes writes one line
to the harness's ledger, and the harness checks the ledger before its PASS line.

A skip fails a case unless the suite lists it in `known_skips`: the case's
class-qualified id with the exact reasons it may skip for, such as a commit of
an earlier release that a clone without this repository's history lacks. A
listed skip is recorded as a known skip and passes; any other skip fails.
A child also writes every skip it saw, case and reason, and the parent checks
each one against its own list, whatever outcome the case ends with.
"""
from __future__ import annotations

import ast
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import unittest
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Callable, Mapping, Sequence

RESULT_VARIABLE = "PMAX_TEST_SHARD_RESULT"
LEDGER_VARIABLE = "PMAX_TEST_LEDGER"
HARNESS_VARIABLE = "PMAX_TEST_HARNESS"
WORKERS_VARIABLE = "PMAX_TEST_WORKERS"
KNOWN_SKIP = "known skip"


def case_id(test: unittest.TestCase) -> str:
    return f"{type(test).__name__}.{test._testMethodName}"


def _cases(suite) -> list[unittest.TestCase]:
    found = []
    for item in suite:
        found.extend(_cases(item) if isinstance(item, unittest.TestSuite) else [item])
    return found


def suite_ids(module) -> list[str]:
    """The class-qualified ids of every case unittest.main would load from the module."""
    return sorted(case_id(case) for case in _cases(unittest.TestLoader().loadTestsFromModule(module)))


def deal(ids: Sequence[str], workers: int) -> list[list[str]]:
    """The ids in turn over min(workers, len(ids)) shards."""
    count = min(max(1, workers), len(ids))
    return [list(ids[start::count]) for start in range(count)]


class RecordingResult(unittest.TextTestResult):
    """unittest's verbose result that also keeps every case it started, in
    order and as often as it started, and each case's outcome and line.

    Only a case that passed with nothing else reported is ok, or a skip for a
    reason `known_skips` lists for that case, which is a known skip. The first
    other outcome of a case, or of a subtest of it, stays the case's outcome;
    a known skip gives way to any later outcome but ok."""

    known_skips: Mapping[str, Sequence[str]] = {}

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.started: list[str] = []
        self.records: dict[str, dict[str, str]] = {}
        self.skips: list[dict[str, str]] = []

    def startTest(self, test):
        super().startTest(test)
        self.started.append(case_id(test) if isinstance(test, unittest.TestCase) else str(test))

    def _record(self, test, outcome: str) -> None:
        if isinstance(test, unittest.case._SubTest):
            test = test.test_case
        name = case_id(test) if isinstance(test, unittest.TestCase) else str(test)
        current = self.records.get(name)
        # A known skip holds only until something else is reported: a later
        # unlisted skip, failure or error of the case replaces it.
        if current is not None and (outcome == "ok" or (
                current["outcome"] != "ok" and not current["outcome"].startswith(KNOWN_SKIP + " "))):
            return
        self.records[name] = {"outcome": outcome, "line": f"{self.getDescription(test)} ... {outcome}"}

    def addSuccess(self, test):
        super().addSuccess(test)
        self._record(test, "ok")

    def addFailure(self, test, err):
        super().addFailure(test, err)
        self._record(test, "FAIL")

    def addError(self, test, err):
        super().addError(test, err)
        self._record(test, "ERROR")

    def addSkip(self, test, reason):
        super().addSkip(test, reason)
        case = test.test_case if isinstance(test, unittest.case._SubTest) else test
        name = case_id(case) if isinstance(case, unittest.TestCase) else str(case)
        known = reason in self.known_skips.get(name, ())
        self.skips.append({"id": name, "reason": reason})
        self._record(test, f"{KNOWN_SKIP if known else 'skipped'} {reason!r}")

    def addExpectedFailure(self, test, err):
        super().addExpectedFailure(test, err)
        self._record(test, "expected failure")

    def addUnexpectedSuccess(self, test):
        super().addUnexpectedSuccess(test)
        self._record(test, "unexpected success")

    def addSubTest(self, test, subtest, err):
        super().addSubTest(test, subtest, err)
        if err is not None:
            self._record(test, "FAIL" if issubclass(err[0], test.failureException) else "ERROR")

    def cases(self) -> list[dict[str, str]]:
        """What ran: every start with its case's outcome, then anything else
        that reported one, such as a class fixture that failed."""
        unknown = {"outcome": "no outcome", "line": "no outcome"}
        others = [name for name in self.records if name not in self.started]
        return [{"id": name, **self.records.get(name, unknown)} for name in (*self.started, *others)]

    def not_ok(self) -> list[str]:
        return sorted(f"{name} ({record['outcome']})" for name, record in self.records.items()
                      if not proves(name, record["outcome"], self.known_skips))


def proves(name: str, outcome: str, known_skips: Mapping[str, Sequence[str]]) -> bool:
    """An outcome that proves its case: ok, or a skip for a reason its suite
    lists for that case."""
    return outcome == "ok" or outcome in {f"{KNOWN_SKIP} {reason!r}" for reason in known_skips.get(name, ())}


def recording(known_skips: Mapping[str, Sequence[str]]) -> type[RecordingResult]:
    """RecordingResult that accepts the given skips, each listed by case id."""
    for name, reasons in known_skips.items():
        if not isinstance(reasons, tuple) or not reasons or not all(isinstance(r, str) and r for r in reasons):
            raise ValueError(f"known_skips[{name!r}] must be a tuple of reasons")
    return type("KnownSkipRecordingResult", (RecordingResult,), {"known_skips": dict(known_skips)})


def _verdict(result: RecordingResult) -> bool:
    """True when the run had cases and every one is ok; says why otherwise.

    A skip its suite does not list fails the run in one process as it fails a
    shard."""
    if not result.testsRun:
        print("FAILED (no case ran)", file=sys.stderr)
        return False
    bad = result.not_ok()
    if result.wasSuccessful() and bad:
        print("FAILED (not ok: " + ", ".join(bad) + ")", file=sys.stderr)
    return result.wasSuccessful() and not bad


def _write_json(path: Path, payload: object) -> None:
    """Write by a rename, so a reader sees the whole file or none."""
    handle, temporary = tempfile.mkstemp(dir=path.parent, prefix=path.name + ".")
    with os.fdopen(handle, "w", encoding="utf-8") as stream:
        json.dump(payload, stream)
    os.replace(temporary, path)


def run_child(module, names: Sequence[str], result_path: Path,
              known_skips: Mapping[str, Sequence[str]] = {}) -> int:
    """Run exactly the named cases and write what ran to the result file."""
    suite = unittest.TestLoader().loadTestsFromNames(list(names), module)
    runner = unittest.TextTestRunner(verbosity=2, resultclass=recording(known_skips))
    result = runner.run(suite)
    _write_json(result_path, {
        "complete": True,
        "successful": result.wasSuccessful(),
        "cases": result.cases(),
        "skips": result.skips,
    })
    return 0 if _verdict(result) else 1


def check_child(given: Sequence[str], returncode: int, result_path: Path,
                known_skips: Mapping[str, Sequence[str]] = {},
                output: str | None = None) -> tuple[list[str], list[dict[str, str]]]:
    """Every reason the child's run does not prove its cases, empty when it
    does, and the cases its result file lists. With the child's `output`, its
    result is also held to the skips and summary it printed."""
    problems: list[str] = []
    if returncode != 0:
        problems.append(f"exited {returncode}")
    try:
        payload = json.loads(result_path.read_text(encoding="utf-8"))
        cases = payload["cases"]
        if payload.get("complete") is not True or not isinstance(cases, list):
            raise ValueError("incomplete")
        successful = payload.get("successful") is True
        cases = [{key: str(case[key]) for key in ("id", "outcome", "line")} for case in cases]
        skips = [(str(skip["id"]), str(skip["reason"])) for skip in payload["skips"]]
    except (OSError, ValueError, KeyError, TypeError):
        return problems + ["wrote no complete result, missing: " + ", ".join(given)], []
    # Compared with their counts, so a case that ran more or less often than it
    # was given shows up even when every name is there.
    wanted, ran = Counter(given), Counter(case["id"] for case in cases)
    extra = ran - wanted
    for label, names in (("missing", wanted - ran),
                         ("repeated", [name for name in extra if name in wanted]),
                         ("foreign", [name for name in extra if name not in wanted])):
        if names:
            problems.append(f"{label}: " + ", ".join(sorted(names)))
    bad = sorted({f"{case['id']} ({case['outcome']})" for case in cases
                  if not proves(case["id"], case["outcome"], known_skips)})
    if bad:
        problems.append("not ok: " + ", ".join(bad))
    # Every skip the child saw, not only the one its case ended with.
    unexpected = sorted({f"{name}: {reason}" for name, reason in skips if reason not in known_skips.get(name, ())})
    if unexpected:
        problems.append("unexpected skips: " + "; ".join(unexpected))
    unreported = sorted({f"{case['id']} ({case['outcome']})" for case in cases
                         if case["outcome"].startswith(KNOWN_SKIP + " ")
                         and not any(name == case["id"] and case["outcome"] == f"{KNOWN_SKIP} {reason!r}"
                                     for name, reason in skips)})
    if unreported:
        problems.append("known skips without their skip: " + ", ".join(unreported))
    if output is not None:
        problems.extend(printed_problems(output, [reason for _, reason in skips]))
    if not successful:
        problems.append("the child's run did not succeed")
    return problems, cases


# How unittest's verbose run prints a skip, of a case or a subtest, and its summary.
SKIP_LINE = re.compile(r"(?:^|\.\.\. )skipped ('(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\")$", re.M)
FAILED_LINE = re.compile(r"^FAILED\b.*$", re.M)
SUMMARY_LINE = re.compile(r"^(?:OK|FAILED)(?: \(([^)]*)\))?$", re.M)
RAN_LINE = re.compile(r"^Ran \d+ tests? in ", re.M)


def printed_skips(output: str) -> tuple[list[str], int | None]:
    """The skip reasons a verbose unittest run printed, and the skip count of
    its summary (OK or FAILED), None when it printed no summary."""
    reasons = [ast.literal_eval(found) for found in SKIP_LINE.findall(output)]
    ran = list(RAN_LINE.finditer(output))
    summary = SUMMARY_LINE.search(output, ran[-1].end()) if ran else None
    if summary is None:
        return reasons, None
    count = re.search(r"\bskipped=(\d+)", summary[1] or "")
    return reasons, int(count[1]) if count else 0


def printed_problems(output: str, reported: Sequence[str]) -> list[str]:
    """Why a child's reported skip reasons disagree with what it printed: the
    printed skips, reason for reason, its summary count, a missing summary, or
    any FAILED line, whatever its exit code and report say."""
    problems = []
    reasons, count = printed_skips(output)
    if sorted(reasons) != sorted(reported):
        problems.append(f"it printed skips {sorted(reasons)} and reported {sorted(reported)}")
    if count is None:
        problems.append("it printed no summary")
    elif count != len(reported):
        problems.append(f"its summary counts {count} skips and it reported {len(reported)}")
    failed = FAILED_LINE.findall(output)
    if failed:
        problems.append("it printed " + "; ".join(failed))
    return problems


def check_skip_report(output: str, report_path: Path, cases: Sequence[str],
                      known_skips: Mapping[str, Sequence[str]]) -> list[str]:
    """Every reason a child's skip report (`{"ran", "cases", "skips": [{"case",
    "reason"}]}`) does not prove that it ran exactly `cases` with only listed
    skips, checked against what the child printed: the reported skips must be
    the printed ones, reason for reason, and as many as its summary counts."""
    try:
        report = json.loads(report_path.read_text(encoding="utf-8"))
        skips = [(str(entry["case"]), str(entry["reason"])) for entry in report["skips"]]
        ran, reported_cases = report["ran"], [str(name) for name in report["cases"]]
    except (OSError, ValueError, KeyError, TypeError):
        return ["wrote no skip report"]
    problems = []
    if sorted(reported_cases) != sorted(cases) or ran != len(cases):
        problems.append(f"its skip report ran {ran}: {', '.join(reported_cases)}, not {', '.join(cases)}")
    foreign = sorted({name for name, _ in skips if name not in cases})
    if foreign:
        problems.append("its skip report names other cases: " + ", ".join(foreign))
    unexpected = [f"{name}: {reason}" for name, reason in skips if reason not in known_skips.get(name, ())]
    if unexpected:
        problems.append("unexpected skips: " + "; ".join(unexpected))
    problems.extend(printed_problems(output, [reason for _, reason in skips]))
    return problems


def run_parallel(
    ids: Sequence[str],
    workers: int,
    command: Callable[[list[str], Path], list[str]],
    *,
    stream=None,
    known_skips: Mapping[str, Sequence[str]] = {},
) -> int:
    """Run the ids in shards side by side and check every shard; 0 when all prove out."""
    stream = stream or sys.stderr
    if not ids:
        print("FAILED (no case ran)", file=stream)
        return 1
    started = time.perf_counter()
    shards = deal(sorted(ids), workers)
    # A child never writes the parent's ledger, and its shell starts without
    # the functions file the plan harness sets for its own later shells.
    environment = {name: value for name, value in os.environ.items() if name not in (LEDGER_VARIABLE, "BASH_ENV")}
    environment[WORKERS_VARIABLE] = "1"
    with tempfile.TemporaryDirectory(prefix="shards-") as folder:
        results = [Path(folder) / f"shard-{index}.json" for index in range(len(shards))]

        def run(shard: list[str], result: Path) -> subprocess.CompletedProcess[str]:
            return subprocess.run(
                command(shard, result), env=environment, stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace")

        with ThreadPoolExecutor(max_workers=len(shards)) as pool:
            children = list(pool.map(run, shards, results))
        lines: dict[str, str] = {}
        outcomes: dict[str, str] = {}
        ran: list[str] = []
        failed: list[str] = []
        for number, (shard, child, result) in enumerate(zip(shards, children, results), 1):
            problems, cases = check_child(shard, child.returncode, result, known_skips, output=child.stdout)
            if problems:
                print(child.stdout, end="", file=stream)
                failed.append(f"shard {number} of {len(shards)} {'; '.join(problems)}")
                continue
            lines.update({case["id"]: case["line"] for case in cases})
            outcomes.update({case["id"]: case["outcome"] for case in cases})
            ran.extend(case["id"] for case in cases)
    # The ids the children ran together, against the suite's own list and not
    # against the deal, so a fault in the deal cannot hide a case.
    if not failed and sorted(ran) != sorted(ids):
        failed.append("the cases ran differ from the suite: missing "
                      + ", ".join(sorted(set(ids) - set(ran)) or ["none"])
                      + "; unexpected " + ", ".join(sorted(set(ran) - set(ids)) or ["none"])
                      + f"; {len(ran)} ran for {len(ids)}")
    for name in sorted(lines):
        print(lines[name], file=stream)
    print("-" * 70, file=stream)
    print(f"Ran {len(lines)} tests in {time.perf_counter() - started:.3f}s", file=stream)
    print(file=stream)
    if failed:
        print("FAILED (" + " | ".join(failed) + ")", file=stream)
        return 1
    known = sum(outcome.startswith(KNOWN_SKIP + " ") for outcome in outcomes.values())
    print("OK" + (f" (known skips={known})" if known else ""), file=stream)
    return 0


def _record_in_ledger(suite: str, count: int) -> None:
    ledger = os.environ.get(LEDGER_VARIABLE)
    if ledger:
        with open(ledger, "a", encoding="utf-8") as stream:
            stream.write(f"{suite}\t{count}\n")


def run_suite(
    suite: str,
    named: Sequence[str] = (),
    *,
    shardable: bool = True,
    known_skips: Mapping[str, Sequence[str]] = {},
) -> None:
    """End a harness suite, whose cases are the TestCase classes of __main__:
    as a child, in this process, or over children. Exits. `known_skips` names
    each case that may skip, by class-qualified id, with its reasons."""
    module = sys.modules["__main__"]
    unknown = sorted(set(known_skips) - set(suite_ids(module)))
    if unknown:
        sys.exit("known_skips names no case of the suite: " + ", ".join(unknown))
    try:
        recording(known_skips)  # refuses a malformed list before any case runs
    except ValueError as error:
        sys.exit(str(error))
    result_path = os.environ.get(RESULT_VARIABLE)
    if result_path and shardable:
        sys.exit(run_child(module, named, Path(result_path), known_skips))
    workers = int(os.environ.get(WORKERS_VARIABLE) or "1")
    if named or workers <= 1 or not shardable:
        runner = unittest.TextTestRunner(verbosity=2, resultclass=recording(known_skips))
        program = unittest.main(argv=[suite, *named], testRunner=runner, exit=False)
        passed = _verdict(program.result)
        if passed and not named and sorted(program.result.started) != suite_ids(module):
            print("FAILED (the cases ran differ from the suite)", file=sys.stderr)
            passed = False
        if passed:
            _record_in_ledger(suite, program.result.testsRun)
        sys.exit(0 if passed else 1)
    ids = suite_ids(module)
    harness = os.environ[HARNESS_VARIABLE]

    def command(shard: list[str], result: Path) -> list[str]:
        return ["bash", harness, "--shard", suite, str(result), *shard]

    code = run_parallel(ids, workers, command, known_skips=known_skips)
    if code == 0:
        _record_in_ledger(suite, len(ids))
    sys.exit(code)


def check_ledger(path: Path, suites: Sequence[str]) -> list[str]:
    """Every reason the ledger does not hold each suite exactly once with a case."""
    try:
        rows = [line.split("\t") for line in path.read_text(encoding="utf-8").splitlines() if line]
    except OSError:
        rows = []
    seen = Counter(row[0] for row in rows)
    problems = []
    for suite in suites:
        if seen[suite] != 1:
            problems.append(f"suite {suite} finished {seen[suite]} times")
    for row in rows:
        if len(row) != 2 or not row[1].isdigit() or int(row[1]) < 1:
            problems.append(f"suite {row[0]} ran no case")
    foreign = sorted(set(seen) - set(suites))
    if foreign:
        problems.append("unexpected suites: " + ", ".join(foreign))
    return problems


def main(argv: Sequence[str]) -> int:
    if len(argv) >= 2 and argv[0] == "ledger":
        problems = check_ledger(Path(argv[1]), argv[2:])
        for problem in problems:
            print(problem, file=sys.stderr)
        return 1 if problems else 0
    print("usage: parallel_cases.py ledger LEDGER SUITE...", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
