"""The stop of phase 85: what a launch shows before it waits for the operator,
and how it judges what comes back.

Nothing here creates or changes an operator file. ``expected`` reads the
records the signed review is compared with, ``show`` writes the text of the
stop, ``review`` and ``confirmation`` judge one operator file each, ``ledger``
judges the ledger row of the run to sign before the stop, and ``validation``
judges it again after the review and writes the record the retention apply and
the resume ask for.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, time, timedelta, timezone
import json
from pathlib import Path
import re
import sys
from typing import Any

import yaml

from release_proof import PUBLISHED_FIELDS, ProofStop, _bound_bytes, _plain_file_bytes

OTHER_BYTES = "holds other bytes than this launch read before"
REVIEW_FIELDS = ("run_id", "image_digest", "report_uri", "parity_run_id", "reviewer", "reviewed_at", "decision")
# A review cannot be signed after the moment it is checked. Five minutes allow
# for drift between the clock the reviewer signed by and this machine's clock.
REVIEW_CLOCK_ALLOWANCE = timedelta(minutes=5)
CHANGE_LINE = re.compile(r"(\S+): (None|[0-9.]+) -> (None|[0-9.]+)")


class UniqueKeyLoader(yaml.SafeLoader):
    """Safe YAML that refuses a key given twice."""


def _unique_mapping(loader: UniqueKeyLoader, node: yaml.MappingNode, deep: bool = False) -> dict[Any, Any]:
    mapping: dict[Any, Any] = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if key in mapping:
            raise ValueError(f"duplicate signed review field: {key}")
        mapping[key] = loader.construct_object(value_node, deep=deep)
    return mapping


UniqueKeyLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _unique_mapping)


def parse_utc(value: Any, field: str) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, date):
        parsed = datetime.combine(value, time.min)
    elif isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            raise ProofStop(f"{field}: must be an ISO timestamp") from None
    else:
        raise ProofStop(f"{field}: must be a non-empty ISO timestamp")
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _record(path: Path, label: str, sha256: str, fields: tuple[str, ...]) -> dict[str, Any]:
    """A record of an earlier phase, by the sha256 this launch kept for it."""
    try:
        value = json.loads(_bound_bytes(path, label, sha256, OTHER_BYTES))
    except ValueError:
        raise ProofStop(f"{label} {path} is not JSON") from None
    if not isinstance(value, dict):
        raise ProofStop(f"{label} must be a JSON object")
    missing = sorted(set(fields) - set(value))
    if missing:
        raise ProofStop(f"{label} is missing fields: {', '.join(missing)}")
    return value


def expected_review(run_path: Path, run_sha256: str, parity_path: Path, parity_sha256: str, *, image: str,
                    reviewer: str) -> dict[str, Any]:
    """What the signed review has to say: the run that published the live
    tables, as phase 75 recorded it, and the parity run phase 80 recorded."""
    run = _record(run_path, "phase 75's record of the published run", run_sha256, PUBLISHED_FIELDS)
    parity = _record(parity_path, "phase 80's parity record", parity_sha256,
                     ("parity_run_id", "account", "date", "image_digest", "matched_metrics"))
    if run["status"] != "SUCCESS":
        raise ProofStop("the recorded published run is not SUCCESS")
    if run["image_digest"] != image or parity["image_digest"] != image:
        raise ProofStop(f"a recorded run or parity is of another image than {image}")
    if not reviewer:
        raise ProofStop("phase 85 lacks the operator identity phase 00 reads")
    return {"run_id": run["run_id"], "image_digest": image, "report_uri": run["report_uri"], "mode": run["mode"],
            "parity_run_id": parity["parity_run_id"], "reviewer": reviewer, "decision": "GO",
            "recorded_run_started_at": run["started_at"], "recorded_run_finished_at": run["finished_at"],
            "parity_account": parity["account"], "parity_date": parity["date"],
            "matched_metrics": parity["matched_metrics"]}


def planned_review(reviewer: str) -> dict[str, Any]:
    return {"run_id": "<published-run-id>", "image_digest": "<recorded-image-digest>",
            "report_uri": "<published-run-report-uri>", "mode": "<published-run-mode>",
            "parity_run_id": "<recorded-parity-run-id>", "reviewer": reviewer or "<preflight-operator-identity>",
            "decision": "GO", "recorded_run_started_at": "<published-run-start>"}


def expected_lines(expected: dict[str, Any], shown_at: str) -> list[str]:
    values = {**expected, "reviewed_at": f">= {shown_at} (UTC, ISO-8601)"}
    return [f"review expected {field}: {values[field]}" for field in REVIEW_FIELDS]


def preview_changes(preview: str) -> list[tuple[str, float | None, float | None]]:
    """(table, days before, days after) for each change the retention preview lists."""
    changes = [match.groups() for line in preview.splitlines() if (match := CHANGE_LINE.fullmatch(line))]
    statements = sum(line.startswith("ALTER TABLE ") for line in preview.splitlines())
    if len(changes) != statements:
        raise ProofStop(f"the retention preview lists {len(changes)} changes and {statements} statements")
    return [(table, *(None if value == "None" else float(value) for value in values)) for table, *values in changes]


def _deletes(before: float | None, after: float | None) -> bool:
    return after is not None and (before is None or before > after)


def _days(value: float | None) -> str:
    return "forever" if value is None else f"{value:g} days"


def _tables(count: int) -> str:
    return f"{count} table{'' if count == 1 else 's'}"


def change_line(table: str, before: float | None, after: float | None, day: date) -> str:
    """One change in plain words, with the daily partitions it deletes."""
    if after is None:
        return f"{table}: loses its expiry (kept {_days(before)} until now, then forever). Deletes nothing."
    step = f"{table}: gets an expiry of {_days(after)} (kept {_days(before)} until now)."
    if not _deletes(before, after):
        return f"{step} Deletes nothing."
    # On day T an expiry of N days removes the partitions before T minus N; the
    # partition of T minus N itself goes at the next midnight UTC.
    return (f"{step} Deletes its daily partitions before {day - timedelta(days=after)}, "
            "and from then on one more day each day.")


def earlier_changes(record: dict[str, Any], changes: list[tuple[str, float | None, float | None]],
                    preview: str, shown_at: str) -> list[str]:
    """The tables an earlier launch of this image already changed, from the
    record of its retention apply: those it lists that have their value now.
    SHOWN_AT tells whether their deleted rows can still be read back."""
    confirmed = re.search(r"^retention confirmation: (\d+)$", preview, re.M)
    if confirmed is None:
        return []
    pending = {table for table, *_values in changes}
    lines = []
    for entry in record.get("original_inventory", []):
        if entry["table"] in pending:
            continue
        before, after = entry["original_option"], entry["after_option"]
        undo = "That deleted nothing at once."
        if _deletes(before, after):
            deadline = parse_utc(entry["rollback_deadline"], "rollback deadline")
            can = "can" if parse_utc(shown_at, "time of the stop") < deadline else "could"
            undo = f"The rows that deleted at once {can} be read back until {deadline:%Y-%m-%dT%H:%M:%SZ}."
        lines.append(f"{entry['table']}: from {_days(before)} to "
                     f"{_days(None if after is None else float(confirmed[1]))}. {undo}")
    return lines


def yes_lines(preview: str, day: date, *, storage: str, record: dict[str, Any], shown_at: str) -> list[str]:
    """What a yes does, and what is done already and stays whatever the answer is."""
    changes = preview_changes(preview)
    if changes:
        lines = [f"  1. It changes the expiry of {_tables(len(changes))}:",
                 *(f"       {change_line(*change, day)}" for change in changes)]
    else:
        lines = ["  1. It changes the expiry of no table and deletes nothing."]
    cutoffs = sorted({day - timedelta(days=after) for _table, before, after in changes if _deletes(before, after)})
    if cutoffs:
        hours = re.search(r"^retention rollback deadline: ALTER timestamp \+ (\d+)h", preview, re.M)
        if hours is None:
            raise ProofStop("the retention preview does not say how long deleted rows can be read back")
        lines += [
            "     How many rows go is not counted here. Count them before a yes: Q1 and Q4 of "
            f"docs/migrations/v2.1.0.md, cutoff {', '.join(map(str, cutoffs))}.",
            f"     Deleted rows can be read back for {hours[1]} hours after they go; for seven days after that only Google support "
            "can still recover them. The expiry itself can be changed back at any time."]
    if len(changes) > 1:
        lines.append("     The tables are changed one after the other. If that fails partway, the changed ones stay "
                     "changed. The stop of a later launch of this same image lists them; the stop of another image "
                     "does not.")
    earlier = earlier_changes(record, changes, preview, shown_at)
    if earlier:
        lines += [f"     An earlier launch of this image already changed the expiry of {_tables(len(earlier))}. That "
                  "stays and goes on, with or without a yes:", *(f"       {line}" for line in earlier)]
    if storage == "incremental":
        lines.append("     Storage is incremental: phase 68 of this launch already cleared any expiry the live "
                     "click-day tables still had. They keep every day from now on, with or without a yes.")
    return [*lines, "  2. It resumes the Scheduler, so the daily run starts by itself again."]


# What a no leaves behind, on an upgrade and on a first install.
WITHOUT_A_YES = ("  The new release stays deployed. After an upgrade, the way back to the release before it is the Rollback "
                 "section of this release's page in docs/migrations. A first install has no release to go back to.")


def stop_text(expected: dict[str, Any], *, facts: dict[str, str], preview: str,
              record: dict[str, Any] | None = None) -> str:
    """The stop as printed. It is read by whoever runs the launch and passed on
    to the operator, so it says in plain words what is live, what was proved,
    what a yes does, what to write and what happens without an answer. RECORD
    is the image's retention record when an earlier launch wrote one."""
    failed, skipped, mode = facts["failed_execution"], facts["skipped_execution"], facts["mode"]
    lines = [
        f"STOP  shown at {facts['shown_at']}",
        "Every proof of this launch has passed. Nothing a yes does has been done yet, and the Scheduler is paused.",
        "",
        "WHAT IS LIVE",
        f"  Run {expected['run_id']} published the tables the reports read now. It ended as SUCCESS at "
        f"{expected['recorded_run_finished_at']}, and its report passed with 0 hard failures. The signature names "
        "this run.",
        f"    Report to read: {expected['report_uri']}",
        f"  Before it, run {facts['first_run']} built the tables in phase 70 and was replaced by the run above.",
        f"    Second report to read: {facts['first_report']}",
        f"  Image: {expected['image_digest']}",
        "",
        "WHAT WAS PROVED",
        f"  Parity with Google Ads: passed for account {expected['parity_account']} on {expected['parity_date']}, "
        f"{expected['matched_metrics']} metrics compared (run {expected['parity_run_id']}).",
        "  Rehearsal on the copy of the tables: passed, with the same retention value.",
        "  Alert drill, two executions:",
        f"    {failed} was made to fail. Google sends one failed-job email for it.",
        f"    {skipped} was skipped because another run held the lock. No email may come for it.",
        "",
        "WHAT A YES DOES" + (" (this launch asks for none)" if mode == "proof" else ""),
        *yes_lines(preview, date.fromisoformat(facts["launch_day"]), storage=facts["storage"], record=record or {},
                   shown_at=facts["shown_at"]),
        "",
    ]
    if mode == "proof":
        lines += [
            "THIS LAUNCH ENDS HERE",
            "  It was started for its proofs only: 89-retention and 95-resume are not both in PMAX_CONFIRMED_PHASES. "
            "It asks for no approval and does neither step. The Scheduler stays paused. To go on, launch again with "
            "both listed; that launch makes its own proofs and shows its own stop.",
        ]
        return "\n".join(lines) + "\n"
    review = [f'{field}: "{expected[field]}"' for field in REVIEW_FIELDS[:5]]
    review += ['reviewed_at: "<time of the approval, UTC, as YYYY-MM-DDTHH:MM:SSZ>"', "decision: GO"]
    if mode == "terminal":
        lines += [
            "WHAT TO WRITE, only after the operator has read this stop and said yes",
            "  A file with these seven lines. This launch asks for its path next:",
            *(f"    {line}" for line in review),
            "  Phase 95 then asks whether the failed-job email arrived.",
            "",
            "WITHOUT A YES",
            f"  An empty answer, or one after {facts['ends_at']}, ends this launch without either step. The Scheduler "
            "stays paused then.",
            WITHOUT_A_YES,
        ]
        return "\n".join(lines) + "\n"
    lines += [
        "WHAT TO WRITE, only after the operator has read this stop and said yes. This launch never writes them.",
        f"  File 1: {facts['operator_folder']}/signed-review.yaml",
        *(f"    {line}" for line in review),
        f"  File 2: {facts['operator_folder']}/alert-confirmation.txt",
        f"    failed_execution_id={failed}",
        "    PMAX_ALERT_CONFIRMED=1",
        "    PMAX_SKIPPED_ALERT_SILENT=1",
        f"  The second line of file 2 says: the failed-job email for {failed} arrived.",
        f"  The third line says: no failed-job email came for {skipped}.",
        "",
        "WITHOUT AN ANSWER",
        f"  This launch waits until {facts['ends_at']}. If both files are not there by then, it ends without either "
        "step. The reports keep the run above, and the Scheduler stays paused, so no daily run starts until a later "
        "launch is approved. That launch makes every proof again and shows a new stop.",
        WITHOUT_A_YES,
    ]
    return "\n".join(lines) + "\n"


def judge_review(data: bytes, expected: dict[str, Any], *, shown_at: str, now: datetime) -> dict[str, Any]:
    """The signed review, or a refusal that names the field."""
    try:
        review = yaml.load(data.decode("utf-8"), Loader=UniqueKeyLoader)
    except (yaml.YAMLError, ValueError, TypeError) as exc:
        raise ProofStop(f"signed review YAML is invalid: {exc}") from None
    if not isinstance(review, dict):
        raise ProofStop("signed review YAML must be a mapping")
    missing = sorted(set(REVIEW_FIELDS) - set(review))
    extra = sorted(str(field) for field in set(review) - set(REVIEW_FIELDS))
    if missing:
        raise ProofStop("signed review YAML missing fields: " + ", ".join(missing))
    if extra:
        raise ProofStop("signed review YAML has unexpected fields: " + ", ".join(extra))
    for field in REVIEW_FIELDS:
        if field != "reviewed_at" and review[field] != expected[field]:
            raise ProofStop(f"signed review {field} mismatch: expected {expected[field]!r}, got {review[field]!r}")
    reviewed_at = parse_utc(review["reviewed_at"], "signed review reviewed_at")
    started_at = parse_utc(expected["recorded_run_started_at"], "recorded run start")
    earliest = max(started_at, parse_utc(shown_at, "time of the stop")).replace(microsecond=0)
    if reviewed_at.replace(microsecond=0) < earliest:
        raise ProofStop(f"signed review reviewed_at {reviewed_at.isoformat()} is before this launch showed its stop "
                        f"at {earliest.isoformat()}")
    if reviewed_at > now + REVIEW_CLOCK_ALLOWANCE:
        raise ProofStop(f"signed review reviewed_at is in the future: {reviewed_at.isoformat()} is more than "
                        f"5 minutes after {now.isoformat()}")
    return {**review, "reviewed_at": reviewed_at.isoformat(), "recorded_run_started_at": started_at.isoformat()}


def judge_confirmation(data: bytes, failed_execution: str) -> None:
    """The alert confirmation: three lines, each once, for this launch's drill."""
    wanted = {"failed_execution_id": failed_execution, "PMAX_ALERT_CONFIRMED": "1", "PMAX_SKIPPED_ALERT_SILENT": "1"}
    try:
        lines = [line.strip() for line in data.decode("utf-8").splitlines() if line.strip()]
    except UnicodeDecodeError:
        raise ProofStop("the alert confirmation is not text") from None
    pairs = [line.partition("=")[::2] for line in lines]
    if sorted(key for key, _value in pairs) != sorted(wanted):
        raise ProofStop("the alert confirmation must hold exactly the three lines " + ", ".join(wanted))
    for key, value in pairs:
        if value != wanted[key]:
            raise ProofStop(f"the alert confirmation says {key}={value}, and this launch needs {key}={wanted[key]}")


def judge_ledger(text: str, expected: dict[str, Any]) -> None:
    """The EXITED row of the run to sign, read before the stop and again after the review was accepted."""
    try:
        rows = json.loads(text)
    except ValueError:
        raise ProofStop("the ledger row of the recorded run is not valid JSON") from None
    if not isinstance(rows, list) or len(rows) != 1:
        raise ProofStop("the ledger must hold exactly one row for the recorded run")
    for field, wanted in (("report_uri", expected["report_uri"]), ("status", "SUCCESS"), ("mode", expected["mode"]),
                          ("image_digest", expected["image_digest"])):
        if rows[0].get(field) != wanted:
            raise ProofStop(f"recorded ledger {field} mismatch: expected {wanted!r}, got {rows[0].get(field)!r}")


def _write(path: Path, value: Any) -> None:
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _load(path: str) -> dict[str, Any]:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _operator_file(path: str, sha256: str, label: str) -> bytes:
    """An operator file, read once; ``sha256`` is what the wait read."""
    if not sha256:
        return _plain_file_bytes(Path(path), label)
    return _bound_bytes(Path(path), label, sha256, OTHER_BYTES)


def _expected_main(args: argparse.Namespace) -> None:
    if args.run:
        expected = expected_review(Path(args.run), args.run_sha256, Path(args.parity), args.parity_sha256,
                                   image=args.image, reviewer=args.reviewer)
    else:
        expected = planned_review(args.reviewer)
    _write(Path(args.out), expected)
    print(expected["run_id"], expected["recorded_run_started_at"], sep="\t")


def _show_main(args: argparse.Namespace) -> None:
    expected = _load(args.expected)
    if args.mode == "plan":
        print("\n".join(expected_lines(expected, "<time-the-stop-is-shown>")))
        return
    print("\n".join([*expected_lines(expected, args.shown_at), "", args.preview, ""]))
    facts = {name: value for name, value in vars(args).items() if isinstance(value, str)}
    record = _load(args.retention_record) if Path(args.retention_record).is_file() else None
    Path(args.out).write_text(stop_text(expected, facts=facts, preview=args.preview, record=record), encoding="utf-8")


def _review_main(args: argparse.Namespace) -> None:
    data = _operator_file(args.file, args.sha256, "the signed review")
    review = judge_review(data, _load(args.expected), shown_at=args.shown_at, now=datetime.now(timezone.utc))
    Path(args.accepted).write_bytes(data)
    _write(Path(args.out), review)


def _confirmation_main(args: argparse.Namespace) -> None:
    judge_confirmation(_operator_file(args.file, args.sha256, "the alert confirmation"), args.failed_execution)


def _ledger_main(args: argparse.Namespace) -> None:
    judge_ledger(args.ledger, _load(args.expected))


def _validation_main(args: argparse.Namespace) -> None:
    judge_ledger(args.ledger, _load(args.expected))
    _write(Path(args.out), {"validated": True, "validated_at": datetime.now(timezone.utc).isoformat(),
                            **_load(args.review)})


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)

    def command(name: str, run: Any, required: tuple[str, ...], optional: tuple[str, ...] = ()) -> None:
        options = commands.add_parser(name)
        options.set_defaults(handler=run)
        for option in required:
            options.add_argument(option, required=True)
        for option in optional:
            options.add_argument(option, default="")

    command("expected", _expected_main, ("--out", "--reviewer"),
            ("--image", "--run", "--run-sha256", "--parity", "--parity-sha256"))
    command("show", _show_main, ("--expected", "--mode"),
            ("--out", "--shown-at", "--launch-day", "--ends-at", "--preview", "--first-run", "--first-report",
             "--storage", "--retention-record", "--failed-execution", "--skipped-execution", "--operator-folder"))
    command("review", _review_main, ("--file", "--expected", "--shown-at", "--accepted", "--out"), ("--sha256",))
    command("confirmation", _confirmation_main, ("--file", "--failed-execution"), ("--sha256",))
    command("ledger", _ledger_main, ("--expected", "--ledger"))
    command("validation", _validation_main, ("--expected", "--review", "--ledger", "--out"))
    args = parser.parse_args(argv)
    try:
        args.handler(args)
    except ProofStop as exc:
        print(f"phase 85: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
