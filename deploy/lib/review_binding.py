"""The review target of a ladder generation, kept in the ladder continuation.

An upgrade resumes on the second signature of its generation: the first one
names the rebuild phase 70 recorded first, and phase 85 then asks for a review
of a later rebuild. The continuation (``ladder-continuation.json``) keeps what
that rule needs under ``review_binding``, so no single record file can carry
it:

- ``targets``, on an upgrade: each rebuild phase 70 kept for a review, in
  order, with the parity identity phase 80 bound to it and the review phase 85
  validated for it. The last one is the pending target. Phase 70 restores a
  missing record of it from here and keeps it across later days; once its
  review is recorded, phase 70's next rebuild becomes the next target.
- ``reviews``, on every launch: the validations phase 85 wrote, as the driver
  read them from phase 85's private file after a live phase 85, on an upgrade
  with the target and the parity they were recorded for. A copy of a
  validation that was cut before it ended is restored from the last of them.

A target's review mark counts, for phase 70 and for phase 95, only with the
validation ``reviews`` keeps for it: its bytes hash to the mark's sha256 and
hold a validated GO of the binding's image for the target's rebuild, its
start and its bound parity. A mark copied from another target, or any other
object, counts for nothing.

The binding names its generation and image. Phase 25 starts a new generation
with a new continuation state, which holds no binding, so a replacement or a
fresh generation starts with fresh run and parity bindings. A binding of
another generation or image refuses.

Usage:
    review_binding.py record-review --records DIR --image IMAGE --generation G --validation FILE
    review_binding.py recover-validation --records DIR --image IMAGE --path FILE
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from typing import Any
import uuid

CONTINUATION = "ladder-continuation.json"
KEY = "review_binding"
# The fields of the run record phase 70 writes for a review.
RUN_FIELDS = ("run_id", "report_uri", "status", "credential_fingerprint", "image_digest", "mode", "started_at",
              "finished_at")


class BindingStop(Exception):
    """A review binding that cannot be read, kept or trusted."""


def say(message: str) -> None:
    """A message for the operator; on stderr, since phase 70 reads its writer's stdout."""
    print(message, file=sys.stderr, flush=True)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


# The ladder's driver, whose continuation code reads the continuation for
# this module, so the binding rests on the checks every launch makes and on
# no second reader.
DRIVER = Path(__file__).resolve().parents[1] / "deploy.sh"


def driver_continuation_code() -> str:
    """The continuation code of deploy/deploy.sh, the program between
    <<'PY_LADDER' and PY_LADDER, as every launch runs it."""
    text = DRIVER.read_text(encoding="utf-8")
    opening = "<<'PY_LADDER'\n"
    start = text.index(opening) + len(opening)
    return text[start:text.index("\nPY_LADDER\n", start) + 1]


def load_state(records: Path) -> dict[str, Any] | None:
    """The continuation state, or None when the records hold none. It is read
    as the driver reads it (its read-only `records` action), for the project
    and region the state names, and refused when the driver refuses it."""
    path = Path(records) / CONTINUATION
    if path.is_symlink():
        raise BindingStop("continuation state must not be a symlink")
    if not path.exists():
        return None
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise BindingStop("ladder continuation state is malformed") from None
    if (not isinstance(state, dict) or not isinstance(state.get("generation"), str)
            or not all(isinstance(state.get(name), str) and state[name] for name in ("project", "region"))):
        raise BindingStop("ladder continuation state is malformed")
    argv = [sys.executable, "-", "records", str(records), state["project"], state["region"],
            "", "", "0", "0", "", ""]
    result = subprocess.run(argv, input=driver_continuation_code(), capture_output=True, text=True, check=False)
    if result.returncode != 0:
        reason = result.stderr.strip().splitlines()
        raise BindingStop(reason[-1] if reason else "the driver's continuation code refused the continuation")
    return state


def save_state(records: Path, state: dict[str, Any]) -> None:
    """Write STATE whole under a private temporary name, then replace."""
    directory = Path(records)
    temporary = directory / (".continuation-" + uuid.uuid4().hex)
    with os.fdopen(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as stream:
        json.dump(state, stream, indent=2, sort_keys=True)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(directory / CONTINUATION)


def binding_of(state: dict[str, Any], *, image: str, generation: str = "") -> dict[str, Any] | None:
    """The review binding of STATE for IMAGE, or None before the first. The
    state must be the generation GENERATION (when given) bound to IMAGE."""
    if generation and state.get("generation") != generation:
        raise BindingStop(f"the ladder continuation holds the generation {state.get('generation')}, not this "
                          f"launch's {generation}")
    if state.get("image_ref") != image:
        raise BindingStop(f"the ladder continuation binds the image {state.get('image_ref')}, not {image}")
    binding = state.get(KEY)
    if binding is None:
        return None
    if (not isinstance(binding, dict) or binding.get("generation") != state["generation"]
            or binding.get("image") != image or not isinstance(binding.get("targets"), list)
            or not isinstance(binding.get("reviews"), list)
            or not all(_target_shape(target) for target in binding["targets"])
            or not all(isinstance(review, dict) for review in binding["reviews"])):
        raise BindingStop("the review binding in the ladder continuation is not this generation's and image's")
    return binding


def _target_shape(target: Any) -> bool:
    return (isinstance(target, dict) and isinstance(target.get("run"), dict)
            and isinstance(target["run"].get("run_id"), str) and target["run"]["run_id"]
            and (target.get("parity") is None or isinstance(target["parity"], dict))
            and (target.get("review") is None or isinstance(target["review"], dict)))


def _review_problem(binding: dict[str, Any], target: dict[str, Any]) -> str | None:
    """None when TARGET's review mark is backed by a validation BINDING keeps
    for it (``_retained_problem``), else why it counts for nothing."""
    marker = target.get("review")
    run_id = target["run"]["run_id"]
    if not isinstance(marker, dict) or marker.get("run_id") != run_id:
        named = marker.get("run_id") if isinstance(marker, dict) else None
        return f"its review mark names {named!r}, not the target's rebuild {run_id}"
    parity = target.get("parity")
    if not isinstance(parity, dict) or not all(isinstance(parity.get(field), str) and parity[field]
                                               for field in ("parity_run_id", "date")):
        return "phase 80 bound no parity identity to it"
    kept = [entry for entry in binding["reviews"] if isinstance(entry, dict)
            and isinstance(marker.get("sha256"), str) and entry.get("sha256") == marker["sha256"]]
    if not kept:
        return "the ladder continuation keeps no validation with the sha256 of its review mark"
    problems = [_retained_problem(entry, target["run"], parity, binding["image"]) for entry in kept]
    return None if None in problems else problems[-1]


def _retained_problem(entry: dict[str, Any], run: dict[str, Any], parity: dict[str, Any], image: str
                      ) -> str | None:
    """None when the kept validation ENTRY hashes, again, to its sha256 and
    holds a validated GO of IMAGE for RUN, its start and PARITY, recorded for
    that target and parity; else why not."""
    text = entry.get("validation")
    if not isinstance(text, str) or hashlib.sha256(text.encode("utf-8")).hexdigest() != entry.get("sha256"):
        return "the validation kept for its review mark does not hash to the mark's sha256"
    try:
        value = json.loads(text)
    except ValueError:
        value = None
    if not isinstance(value, dict) or value.get("validated") is not True or value.get("decision") != "GO":
        return "the validation kept for its review mark is not a validated GO"
    if value.get("image_digest") != image:
        return f"the validation kept for its review mark is of the image {value.get('image_digest')!r}, not {image}"
    run_id = run["run_id"]
    if not value.get("run_id") == entry.get("run_id") == entry.get("target_run_id") == run_id:
        return f"the validation kept for its review mark names the rebuild {value.get('run_id')!r}, not {run_id}"
    started, reviewed = _moment(run.get("started_at")), _moment(value.get("recorded_run_started_at"))
    if started is None or reviewed != started:
        return (f"the validation kept for its review mark names the start {value.get('recorded_run_started_at')!r}, "
                f"and the target started {run.get('started_at')!r}")
    if (not value.get("parity_run_id") == entry.get("parity_run_id") == parity["parity_run_id"]
            or entry.get("parity") != parity):
        return (f"the validation kept for its review mark names the parity {value.get('parity_run_id')!r}, and "
                f"the target is bound to {parity['parity_run_id']}")
    return None


def _new_binding(state: dict[str, Any], image: str) -> dict[str, Any]:
    binding = {"generation": state["generation"], "image": image, "targets": [], "reviews": []}
    state[KEY] = binding
    return binding


def _write_json(path: Path, value: Any) -> None:
    """VALUE as phase 70 and 80 write their records, replaced whole."""
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temporary.replace(path)


def _read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


# Phase 70.

def pending_target(records: Path, *, image: str, generation: str = "", upgrade_only: bool = True
                   ) -> tuple[dict[str, Any] | None, str | None] | None:
    """For phase 70's writer: None without a continuation of an upgrade (the
    writer keeps its own rule), else the pending target's run record (None
    before the first) and its run id when its review is recorded with the
    validation the binding keeps for it (else None: the target stays pending)."""
    state = load_state(records)
    if state is None or (upgrade_only and state.get("upgrade") is not True):
        return None
    binding = binding_of(state, image=image, generation=generation)
    if not binding or not binding["targets"]:
        return None, None
    target = binding["targets"][-1]
    reviewed = None
    if target.get("review"):
        problem = _review_problem(binding, target)
        if problem is None:
            reviewed = target["run"]["run_id"]
        else:
            say(f"the review mark of the review target {target['run']['run_id']} does not count: {problem}; the "
                "target stays pending, and phase 85 asks for its review")
    return dict(target["run"]), reviewed


def settle_target(records: Path, *, image: str, generation: str, record_path: Path, new_run: dict[str, Any],
                  preserve: bool) -> str:
    """Phase 70's record of the review target, from the binding. PRESERVE
    keeps the pending target: a missing record is restored from the binding,
    a record of an earlier target (a stop between the binding and the record)
    too; any other record stops. Otherwise NEW_RUN becomes the pending target,
    in the binding first and then in the record. Returns what it did."""
    state = load_state(records)
    if state is None:
        raise BindingStop("phase 70 needs the ladder continuation phase 25 prepared")
    binding = binding_of(state, image=image, generation=generation) or _new_binding(state, image)
    record_path = Path(record_path)
    if preserve:
        if not binding["targets"]:
            raise BindingStop("phase 70 keeps no review target: the ladder continuation binds none")
        kept = binding["targets"][-1]["run"]
        if record_path.is_symlink():
            raise BindingStop(f"{record_path} must not be a symlink")
        if record_path.exists():
            found = _read_json(record_path)
            if found == kept:
                return "kept"
            if not any(found == target["run"] for target in binding["targets"][:-1]):
                named = found.get("run_id") if isinstance(found, dict) else None
                raise BindingStop(
                    f"{record_path} names {named!r}, and the ladder continuation binds {kept['run_id']} as this "
                    "generation's review target: the record was not written by phase 70. Move it aside and launch "
                    "again; phase 70 restores the target from the ladder continuation")
        _write_json(record_path, kept)
        say(f"restored the review target {kept['run_id']} of this generation from the ladder continuation: "
              f"{record_path}")
        return "restored"
    run = {field: new_run[field] for field in RUN_FIELDS}
    binding["targets"].append({"run": run, "parity": None, "review": None})
    save_state(records, state)
    _write_json(record_path, run)
    return "written"


# Phase 80.

def bind_parity(records: Path, *, image: str, generation: str, parity_run_id: str, date: str
                ) -> dict[str, str] | None:
    """The parity identity of the pending target on an upgrade: the one bound
    to it, or this launch's, bound now. None without a continuation of an
    upgrade (phase 80 keeps its own rule)."""
    state = load_state(records)
    if state is None or state.get("upgrade") is not True:
        return None
    binding = binding_of(state, image=image, generation=generation)
    if not binding or not binding["targets"]:
        raise BindingStop("phase 70 bound no review target in this generation; phase 80 has no run to bind "
                          "parity to")
    target = binding["targets"][-1]
    if target.get("parity"):
        parity = target["parity"]
        if not all(isinstance(parity.get(field), str) and parity[field] for field in ("parity_run_id", "date")):
            raise BindingStop("the parity identity bound to the review target is malformed")
        say(f"preserving the parity identity {parity['parity_run_id']} bound to the review target "
              f"{target['run']['run_id']}")
        return {"parity_run_id": parity["parity_run_id"], "date": parity["date"]}
    target["parity"] = {"parity_run_id": parity_run_id, "date": date}
    save_state(records, state)
    say(f"binding the parity identity {parity_run_id} to the review target {target['run']['run_id']}")
    return {"parity_run_id": parity_run_id, "date": date}


# The driver, after a live phase 85.

def record_review(records: Path, *, image: str, generation: str, validation: Path) -> dict[str, Any]:
    """Record the validation phase 85 wrote to its private file VALIDATION.
    On an upgrade it is recorded only for the pending target and the parity
    phase 80 bound to it: it must be a validated GO of the image for that
    rebuild, its start and that parity. The kept entry names the target and
    the parity, and the target is marked reviewed."""
    path = Path(validation)
    if path.is_symlink():
        raise BindingStop(f"phase 85's private validation {path} is a link")
    try:
        data = path.read_bytes()
        value = json.loads(data.decode("utf-8"))
    except (OSError, ValueError):
        raise BindingStop(f"phase 85's private validation {path} is missing or not JSON") from None
    if not isinstance(value, dict):
        raise BindingStop(f"phase 85's private validation {path} is not a JSON object")
    state = load_state(records)
    if state is None:
        raise BindingStop("phase 85's review has no ladder continuation to be recorded in")
    binding = binding_of(state, image=image, generation=generation) or _new_binding(state, image)
    sha256 = hashlib.sha256(data).hexdigest()
    run_id = value.get("run_id")
    entry = {"run_id": run_id, "parity_run_id": value.get("parity_run_id"), "sha256": sha256,
             "validation": data.decode("utf-8"), "recorded_at": _now()}
    if state.get("upgrade") is True:
        if not binding["targets"]:
            raise BindingStop(f"phase 85 validated a review of {run_id!r}, and the ladder continuation binds no "
                              "review target in this generation: phase 70 of an upgrade binds one")
        target = binding["targets"][-1]
        if run_id != target["run"]["run_id"]:
            raise BindingStop(f"phase 85 validated a review of {run_id!r}, and the ladder continuation binds "
                              f"{target['run']['run_id']} as this generation's review target")
        bound = target.get("parity")
        parity = bound.get("parity_run_id") if isinstance(bound, dict) else None
        if not parity:
            raise BindingStop(f"phase 80 bound no parity identity to the review target {run_id}: phase 85's "
                              "review of it is recorded only with that parity")
        if value.get("parity_run_id") != parity:
            raise BindingStop(f"phase 85 validated the parity {value.get('parity_run_id')!r}, and the ladder "
                              f"continuation binds {parity} to the review target")
        entry.update(target_run_id=run_id, parity=dict(bound))
        target["review"] = {"run_id": run_id, "sha256": sha256}
        binding["reviews"].append(entry)
        problem = _review_problem(binding, target)
        if problem is not None:
            raise BindingStop(f"phase 85's validation is not recorded for the review target {run_id}: {problem}")
    else:
        binding["reviews"].append(entry)
    save_state(records, state)
    return {"run_id": run_id, "sha256": sha256}


# A cut copy of phase 85's validation.

def recover_validation(records: Path, *, image: str, path: Path) -> str:
    """A validation at PATH that does not parse is a copy phase 85 did not
    finish. It is written back from the last review the driver recorded in
    this generation for IMAGE, or else moved aside (nothing is deleted) and
    the launch goes on without one. Without a continuation nothing is
    recovered and the reader refuses as before."""
    path = Path(path)
    if path.is_symlink() or not path.exists() or _read_json(path) is not None:
        return "intact"
    state = load_state(records)
    if state is None or state.get("image_ref") != image:
        return "intact"
    binding = binding_of(state, image=image)
    if binding and binding["reviews"]:
        text = binding["reviews"][-1]["validation"]
        temporary = path.with_name(f".{path.name}-{uuid.uuid4().hex}")
        with os.fdopen(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(path)
        say(f"restored {path}, a copy cut before it ended, from the last review phase 85 validated in this "
              "generation (ladder continuation)")
        return "restored"
    aside = path.with_name(f"{path.name}.unreadable-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')}")
    path.rename(aside)
    say(f"moved {path}, a copy cut before it ended, aside to {aside}: this generation recorded no review to "
          "restore it from, so no review counts as validated")
    return "moved"


# Phase 95.

def check_resume(continuation: Path, *, image: str, generation: str, run_id: str, review: Path) -> str:
    """Before the resume: the signed review names the pending target of this
    generation, its review is recorded with the validation's bytes, and an
    earlier target of the generation was reviewed: a distinct run that
    started before it. Each review counts only with the validation the
    binding keeps for it (``_review_problem``). Returns the earlier reviewed
    run id."""
    continuation = Path(continuation)
    state = load_state(continuation.parent) if continuation.name == CONTINUATION else None
    if state is None:
        raise BindingStop(f"{continuation} holds no ladder continuation; phase 95 resumes only on the second "
                          "signature of a generation, which it records")
    binding = binding_of(state, image=image, generation=generation)
    targets = binding["targets"] if binding else []
    if not targets or targets[-1]["run"]["run_id"] != run_id:
        pending = targets[-1]["run"]["run_id"] if targets else None
        raise BindingStop(f"the signed review names the rebuild {run_id}, and the ladder continuation binds "
                          f"{pending!r} as this generation's review target")
    target = targets[-1]
    try:
        data = Path(review).read_bytes()
    except OSError:
        raise BindingStop(f"the signed review validation {review} cannot be read") from None
    recorded = target.get("review") or {}
    if recorded.get("run_id") != run_id or recorded.get("sha256") != hashlib.sha256(data).hexdigest():
        raise BindingStop(f"the ladder continuation records no review of {run_id} with the bytes of {review}: "
                          "phase 85 of this generation did not validate it")
    problem = _review_problem(binding, target)
    if problem is not None:
        raise BindingStop(f"the review of the review target {run_id} does not count: {problem}")
    earlier = [item for item in targets[:-1] if item.get("review") and _review_problem(binding, item) is None]
    if not earlier:
        raise BindingStop(
            f"the signed review names the rebuild {run_id}, the first review target of this generation: phase 95 "
            "resumes only on the second signature of a generation, a review of a later rebuild. Start the launch "
            "again: its phase 70 records a new rebuild, and phase 85 stops for a review of it")
    first = earlier[-1]["run"]
    started, before = (_moment(item.get("started_at")) for item in (target["run"], first))
    if first["run_id"] == run_id or started is None or before is None or not started > before:
        raise BindingStop(f"the signed review names the rebuild {run_id}, which is not a run after the earlier "
                          f"reviewed rebuild {first['run_id']} of this generation")
    return first["run_id"]


def _moment(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    record = commands.add_parser("record-review")
    for name in ("--records", "--image", "--generation", "--validation"):
        record.add_argument(name, required=True)
    recover = commands.add_parser("recover-validation")
    for name in ("--records", "--image", "--path"):
        recover.add_argument(name, required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "record-review":
            recorded = record_review(Path(args.records), image=args.image, generation=args.generation,
                                     validation=Path(args.validation))
            print(f"phase 85's review of {recorded['run_id']} is recorded in the ladder continuation "
                  f"(sha256 {recorded['sha256']})")
        else:
            recover_validation(Path(args.records), image=args.image, path=Path(args.path))
    except BindingStop as exc:
        print(f"review binding: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
