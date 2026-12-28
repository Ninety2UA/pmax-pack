"""The stop of phase 85 (deploy/lib/operator_stop.py): what it shows, and what it takes as an approval."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "deploy/lib"))
import operator_stop  # noqa: E402
from release_proof import ProofStop  # noqa: E402

IMAGE = "europe-west1-docker.pkg.dev/test/repo/image@sha256:current"
REPORT = "gs://test-report-bucket/reports/test-pmax-project/run-1.md"
PARITY = "parity-1234567890-2026-08-27-p80-0123456789abcdef"
SHOWN_AT = "2026-08-27T11:00:00Z"
NOW = datetime(2026, 8, 27, 11, 30, tzinfo=timezone.utc)
EXPECTED = {
    "run_id": "run-1", "image_digest": IMAGE, "report_uri": REPORT, "mode": "run", "parity_run_id": PARITY,
    "reviewer": "operator@example.test", "decision": "GO", "recorded_run_started_at": "2026-08-27T10:00:00.500000Z",
    "recorded_run_finished_at": "2026-08-27T10:04:00Z", "parity_account": "1234567890",
    "parity_date": "2026-08-27", "matched_metrics": 42,
}
FIELDS = {
    "run_id": "run-1", "image_digest": IMAGE, "report_uri": REPORT, "parity_run_id": PARITY,
    "reviewer": "operator@example.test", "reviewed_at": "2026-08-27T11:05:00Z", "decision": "GO",
}
NEVER = "pmax-test.pmax_marts.mart_daily: None -> 730"


def yaml_text(**changes: str | None) -> str:
    return "".join(f'{key}: "{value}"\n' for key, value in {**FIELDS, **changes}.items() if value is not None)


def judge(text: str, *, shown_at: str = SHOWN_AT, now: datetime = NOW) -> dict:
    return operator_stop.judge_review(text.encode(), EXPECTED, shown_at=shown_at, now=now)


def test_a_review_with_the_seven_shown_values_is_accepted():
    review = judge(yaml_text())
    assert review["run_id"] == "run-1"
    assert review["reviewed_at"] == "2026-08-27T11:05:00+00:00"
    assert review["recorded_run_started_at"] == "2026-08-27T10:00:00.500000+00:00"
    assert judge(yaml_text(reviewed_at=None) + "reviewed_at: 2026-08-27T11:05:00Z\n") == review


@pytest.mark.parametrize("field", [field for field in FIELDS if field != "reviewed_at"])
def test_a_review_of_another_value_is_refused_and_names_both(field):
    with pytest.raises(ProofStop, match=f"signed review {field} mismatch: expected .*, got 'other'"):
        judge(yaml_text(**{field: "other"}))


@pytest.mark.parametrize("field", FIELDS)
def test_a_review_without_one_of_the_seven_fields_is_refused(field):
    with pytest.raises(ProofStop, match=f"missing fields: {field}$"):
        judge(yaml_text(**{field: None}))


@pytest.mark.parametrize(("text", "reason"), [
    (yaml_text() + 'notes: "unbound"\n', "unexpected fields: notes"),
    (yaml_text() + "decision: GO\n", "duplicate signed review field: decision"),
    ("Operator notes\ndecision: GO\n", "YAML is invalid"),
    ("GO\n", "must be a mapping"),
    (yaml_text(decision="NO-GO"), "decision mismatch: expected 'GO', got 'NO-GO'"),
    (yaml_text(reviewed_at="today"), "must be an ISO timestamp"),
    (yaml_text(reviewed_at=""), "must be a non-empty ISO timestamp"),
])
def test_a_file_that_is_no_review_of_seven_fields_is_refused(text, reason):
    with pytest.raises(ProofStop, match=reason):
        judge(text)


def test_a_review_older_than_the_stop_is_refused():
    """Signed after the run and before the stop was shown: nobody can have read the stop."""
    with pytest.raises(ProofStop, match="is before this launch showed its stop at 2026-08-27T11:00:00"):
        judge(yaml_text(reviewed_at="2026-08-27T10:59:59Z"))
    assert judge(yaml_text(reviewed_at="2026-08-27T11:00:00Z"))["decision"] == "GO"


def test_the_earliest_signature_is_the_later_of_the_run_start_and_the_stop_in_whole_seconds():
    early = "2026-08-27T09:00:00Z"
    assert judge(yaml_text(reviewed_at="2026-08-27T10:00:00Z"), shown_at=early)["decision"] == "GO"
    with pytest.raises(ProofStop, match="before this launch showed its stop"):
        judge(yaml_text(reviewed_at="2026-08-27T09:59:59Z"), shown_at=early)


def test_a_review_may_be_five_minutes_ahead_of_this_clock_and_no_more():
    ahead = (NOW + timedelta(minutes=4)).strftime("%Y-%m-%dT%H:%M:%SZ")
    assert judge(yaml_text(reviewed_at=ahead))["decision"] == "GO"
    ahead = (NOW + timedelta(minutes=6)).strftime("%Y-%m-%dT%H:%M:%SZ")
    with pytest.raises(ProofStop, match="reviewed_at is in the future"):
        judge(yaml_text(reviewed_at=ahead))


CONFIRMATION = "failed_execution_id=drill-1\nPMAX_ALERT_CONFIRMED=1\nPMAX_SKIPPED_ALERT_SILENT=1\n"


def test_the_confirmation_takes_the_three_lines_for_this_launchs_drill():
    operator_stop.judge_confirmation(CONFIRMATION.encode(), "drill-1")
    template = (ROOT / "deploy/alert-confirmation-template.txt").read_text()
    operator_stop.judge_confirmation(
        template.replace("<failed-execution-the-stop-names>", "drill-1").encode(), "drill-1")


@pytest.mark.parametrize(("text", "reason"), [
    (CONFIRMATION.replace("drill-1", "drill-0"), "says failed_execution_id=drill-0, and this launch needs "
                                                 "failed_execution_id=drill-1"),
    (CONFIRMATION.replace("CONFIRMED=1", "CONFIRMED=0"), "says PMAX_ALERT_CONFIRMED=0"),
    (CONFIRMATION.replace("SILENT=1", "SILENT=yes"), "says PMAX_SKIPPED_ALERT_SILENT=yes"),
    (CONFIRMATION.replace("PMAX_SKIPPED_ALERT_SILENT=1\n", ""), "exactly the three lines"),
    (CONFIRMATION.replace("failed_execution_id=drill-1\n", ""), "exactly the three lines"),
    (CONFIRMATION + "PMAX_RETENTION_CONFIRMED=730\n", "exactly the three lines"),
    (CONFIRMATION + "PMAX_ALERT_CONFIRMED=1\n", "exactly the three lines"),
])
def test_a_confirmation_that_says_anything_else_is_refused(text, reason):
    with pytest.raises(ProofStop, match=reason):
        operator_stop.judge_confirmation(text.encode(), "drill-1")


LEDGER = {"report_uri": REPORT, "status": "SUCCESS", "mode": "run", "image_digest": IMAGE}


@pytest.mark.parametrize(("change", "reason"), [
    ({"report_uri": "gs://other"}, "report_uri mismatch"), ({"status": "FAILED"}, "status mismatch"),
    ({"mode": "rebuild"}, "mode mismatch: expected 'run', got 'rebuild'"),
    ({"image_digest": "foreign"}, "image_digest mismatch"),
])
def test_a_ledger_row_that_differs_from_the_signed_run_is_refused(change, reason):
    operator_stop.judge_ledger(json.dumps([LEDGER]), EXPECTED)
    with pytest.raises(ProofStop, match=f"recorded ledger {reason}"):
        operator_stop.judge_ledger(json.dumps([{**LEDGER, **change}]), EXPECTED)


@pytest.mark.parametrize("text", ["[]", json.dumps([LEDGER, LEDGER]), "not json"])
def test_the_ledger_must_answer_with_one_row(text):
    with pytest.raises(ProofStop, match="ledger"):
        operator_stop.judge_ledger(text, EXPECTED)


def records(tmp_path: Path, *, run: dict | None = None, parity: dict | None = None) -> dict:
    """The records of phases 75 and 80 as ``expected_review`` takes them."""
    values = {
        "run": {"run_id": "run-1", "report_uri": REPORT, "status": "SUCCESS", "credential_fingerprint": "abc",
                "image_digest": IMAGE, "mode": "run", "started_at": "2026-08-27T10:00:00.500000Z",
                "finished_at": "2026-08-27T10:04:00Z", **(run or {})},
        "parity": {"parity_run_id": PARITY, "account": "1234567890", "date": "2026-08-27", "image_digest": IMAGE,
                   "matched_metrics": 42, **(parity or {})},
    }
    arguments = {}
    for name, value in values.items():
        path = tmp_path / f"{name}.json"
        path.write_text(json.dumps(value))
        arguments[name] = [path, hashlib.sha256(path.read_bytes()).hexdigest()]
    return arguments


def expect(arguments: dict) -> dict:
    return operator_stop.expected_review(*arguments["run"], *arguments["parity"], image=IMAGE,
                                         reviewer="operator@example.test")


def test_the_expected_review_is_the_published_run_and_this_launchs_parity(tmp_path):
    assert expect(records(tmp_path)) == EXPECTED


@pytest.mark.parametrize(("change", "reason"), [
    ({"run": {"status": "FAILED"}}, "published run is not SUCCESS"),
    ({"run": {"image_digest": "previous"}}, "another image"),
    ({"parity": {"image_digest": "previous"}}, "another image"),
])
def test_a_record_of_a_failed_run_or_another_image_is_refused(tmp_path, change, reason):
    with pytest.raises(ProofStop, match=reason):
        expect(records(tmp_path, **change))


@pytest.mark.parametrize("name", ["run", "parity"])
def test_a_record_replaced_after_its_phase_is_refused(tmp_path, name):
    arguments = records(tmp_path)
    path = arguments[name][0]
    path.write_text(path.read_text() + "\n")
    with pytest.raises(ProofStop, match="holds other bytes than this launch read before"):
        expect(arguments)


@pytest.mark.parametrize("name", ["run", "parity"])
def test_a_record_that_is_a_link_is_refused(tmp_path, name):
    arguments = records(tmp_path)
    path = arguments[name][0]
    path.rename(tmp_path / "moved")
    path.symlink_to(tmp_path / "moved")
    with pytest.raises(ProofStop, match="is a link"):
        expect(arguments)


@pytest.mark.parametrize(("line", "said"), [
    ("p.d.t: None -> 730", "gets an expiry of 730 days (kept forever until now). Deletes its daily partitions "
                           "before 2024-12-19, and from then on one more day each day."),
    ("p.d.t: 1000.0 -> 730", "gets an expiry of 730 days (kept 1000 days until now). Deletes its daily partitions "
                             "before 2024-12-19"),
    ("p.d.t: 400.0 -> 730", "gets an expiry of 730 days (kept 400 days until now). Deletes nothing."),
    ("p.d.t: 60.0 -> None", "loses its expiry (kept 60 days until now, then forever). Deletes nothing."),
])
def test_each_change_says_what_it_deletes(line, said):
    [change] = operator_stop.preview_changes(f"{line}\nALTER TABLE `p.d.t` SET OPTIONS (x);")
    text = operator_stop.change_line(*change, date(2026, 12, 19))
    assert text.startswith("p.d.t: ") and said in text


def test_a_preview_whose_changes_and_statements_differ_is_not_shown():
    with pytest.raises(ProofStop, match="1 changes and 0 statements"):
        operator_stop.preview_changes(NEVER)


def preview(*changes: str, confirmed: str = "730") -> str:
    """What the retention command prints for CHANGES, each "table: before -> after"."""
    return "\n".join([f"retention confirmation: {confirmed}", *changes,
                      "retention rollback deadline: ALTER timestamp + 168h; marts=168h",
                      *(f"ALTER TABLE `{change.partition(':')[0]}` SET OPTIONS (x);" for change in changes),
                      f"retention changes sha256: {'a' * 64}"])


def stop(mode: str = "wait", *changes: str, confirmed: str = "730", storage: str = "window",
         record: dict | None = None) -> str:
    return operator_stop.stop_text(
        EXPECTED, preview=preview(*changes, confirmed=confirmed), record=record, facts={
            "mode": mode, "shown_at": SHOWN_AT, "ends_at": "2026-08-27T15:00:00Z", "launch_day": "2026-08-27",
            "first_run": "rebuild-70", "first_report": "gs://first", "storage": storage, "failed_execution": "drill-1",
            "skipped_execution": "skipped-1", "operator_folder": "/records/operator"})


def test_the_stop_holds_everything_a_yes_rests_on():
    text = stop("wait", NEVER)
    for fact in ("run-1", REPORT, "rebuild-70", "gs://first", "42 metrics", PARITY, "Rehearsal",
                 "drill-1 was made to fail", "skipped-1 was skipped",
                 "Deletes its daily partitions before 2024-08-27", "for 168 hours",
                 "/records/operator/signed-review.yaml", "/records/operator/alert-confirmation.txt",
                 "waits until 2026-08-27T15:00:00Z", "the Scheduler stays paused"):
        assert fact in text, fact


SHORTER, LONGER, REMOVED = "p.d.shorter: 1000.0 -> 730", "p.d.longer: 400.0 -> 730", "p.d.removed: 60.0 -> None"
COUNT, UNDO = "Q1 and Q4 of docs/migrations/v2.1.0.md, cutoff 2024-08-27", "Deleted rows can be read back for 168 hours"
PARTWAY = ("If that fails partway, the changed ones stay changed. The stop of a later launch of this same image lists "
           "them; the stop of another image does not.")


@pytest.mark.parametrize(("changes", "said", "unsaid"), [
    ((), ["It changes the expiry of no table and deletes nothing."], [COUNT, UNDO, PARTWAY, "earlier launch"]),
    ((NEVER,), ["of 1 table:", COUNT, UNDO], [PARTWAY, "earlier launch", "phase 68"]),
    ((SHORTER,), ["of 1 table:", COUNT, UNDO], [PARTWAY]),
    ((LONGER,), ["of 1 table:", "Deletes nothing."], [COUNT, UNDO, PARTWAY]),
    ((REMOVED,), ["of 1 table:", "Deletes nothing."], [COUNT, UNDO, PARTWAY]),
    ((SHORTER, LONGER, REMOVED), ["of 3 tables:", COUNT, UNDO, PARTWAY], ["earlier launch"]),
], ids=["no change", "new", "shorter", "longer", "removed", "mix"])
@pytest.mark.parametrize("mode", ["wait", "terminal", "proof"])
def test_the_stop_names_the_loss_and_the_way_back_only_when_rows_go(mode, changes, said, unsaid):
    text = stop(mode, *changes)
    assert all(line in text for line in said), text
    assert not any(line in text for line in unsaid), text


def entry(table: str, before: float | None, after: int | None) -> dict:
    return {"table": table, "original_option": before, "after_option": after,
            "rollback_deadline": "2026-08-28T09:00:00.123456+00:00"}


def test_the_stop_names_what_an_interrupted_apply_already_changed():
    """The tables of its record that have their value now; the rest is in the list a yes changes."""
    past = {**entry("p.d.past", None, 730), "rollback_deadline": SHOWN_AT}
    record = {"original_inventory": [past, entry("p.d.done", None, 730), entry("p.d.grown", 400.0, 730),
                                     entry("p.d.cleared", 60.0, None), entry("p.d.longer", 400.0, 730)]}
    text = stop("wait", LONGER, record=record)
    assert "already changed the expiry of 4 tables. That stays and goes on, with or without a yes:" in text
    assert ("p.d.done: from forever to 730 days. The rows that deleted at once can be read back until "
            "2026-08-28T09:00:00Z.") in text
    assert f"p.d.past: from forever to 730 days. The rows that deleted at once could be read back until {SHOWN_AT}." in text
    assert "p.d.grown: from 400 days to 730 days. That deleted nothing at once." in text
    assert "p.d.cleared: from 60 days to forever. That deleted nothing at once." in text
    assert "p.d.longer: from" not in text


def test_the_stop_says_what_a_no_leaves_behind():
    line = ("The new release stays deployed. After an upgrade, the way back to the release before it is the Rollback "
            "section of this release's page in docs/migrations. A first install has no release to go back to.")
    for mode, heading in (("wait", "WITHOUT AN ANSWER"), ("terminal", "WITHOUT A YES")):
        assert line in stop(mode).split(heading)[1]


def test_the_stop_of_an_incremental_launch_says_what_phase_68_cleared():
    record = {"original_inventory": [entry("p.d.done", None, 730)]}
    text = stop("wait", confirmed="never", storage="incremental", record=record)
    assert "phase 68 of this launch already cleared any expiry the live click-day tables still had" in text
    assert "It changes the expiry of no table" in text and "p.d.done" not in text


def test_the_templates_of_the_stop_are_accepted_once_the_time_is_filled_in():
    lines = [line.strip() for line in stop("wait").splitlines()]
    first = lines.index('run_id: "run-1"')
    review = "\n".join(lines[first:first + 7]).replace("<time of the approval, UTC, as YYYY-MM-DDTHH:MM:SSZ>",
                                                       "2026-08-27T11:05:00Z")
    assert judge(review)["decision"] == "GO"
    first = lines.index("failed_execution_id=drill-1")
    operator_stop.judge_confirmation("\n".join(lines[first:first + 3]).encode(), "drill-1")


def test_a_proof_only_launch_asks_for_nothing():
    text = stop("proof")
    assert "THIS LAUNCH ENDS HERE" in text and "asks for no approval and does neither step" in text
    assert "signed-review.yaml" not in text and "reviewed_at" not in text


def test_on_a_terminal_the_stop_asks_for_the_review_and_names_no_operator_folder():
    text = stop("terminal")
    assert 'run_id: "run-1"' in text and "Phase 95 then asks" in text
    assert "or one after 2026-08-27T15:00:00Z, ends this launch" in text
    assert "/records/operator" not in text


def test_the_review_command_judges_the_bytes_the_wait_read(tmp_path, capsys):
    """A file replaced between the wait and its check is refused; the bytes judged are the bytes kept."""
    expected, review, accepted = tmp_path / "expected.json", tmp_path / "review.yaml", tmp_path / "accepted.yaml"
    expected.write_text(json.dumps(EXPECTED))
    review.write_text(yaml_text())
    command = ["review", "--file", str(review), "--expected", str(expected), "--shown-at", SHOWN_AT,
               "--accepted", str(accepted), "--out", str(tmp_path / "judged.json"),
               "--sha256", hashlib.sha256(review.read_bytes()).hexdigest()]
    assert operator_stop.main(command) == 0
    assert accepted.read_bytes() == review.read_bytes()
    accepted.unlink()
    review.write_text(yaml_text() + "\n")
    assert operator_stop.main(command) == 1
    assert "holds other bytes than this launch read before" in capsys.readouterr().err
    assert not accepted.exists()
