"""The review target of a ladder generation in the continuation (deploy/lib/review_binding.py)."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import sys

import pytest

PRODUCT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PRODUCT / "deploy/lib"))
import review_binding  # noqa: E402
from review_binding import BindingStop  # noqa: E402

IMAGE = "europe-west1-docker.pkg.dev/p/pmax-pack/pmax-pack@sha256:" + "c" * 64
GENERATION = "a" * 32


def run(number, started):
    return {"run_id": f"rebuild-2026-09-18-20260918-{number:012d}-p70-{number:016x}",
            "report_uri": f"gs://b/reports/{number}.md", "status": "SUCCESS", "credential_fingerprint": "f",
            "image_digest": IMAGE, "mode": "rebuild", "started_at": started, "finished_at": started}


def continuation(records, *, upgrade=True, generation=GENERATION, image=IMAGE, binding=None):
    records.mkdir(parents=True, exist_ok=True)
    # A continuation as phase 25 prepares one, which the driver's own checks accept.
    state = {"version": 1, "project": "p", "region": "europe-west1", "pass_number": 1,
             "generation": generation, "image_ref": image, "upgrade": upgrade, "baselines": {}}
    if binding is not None:
        state["review_binding"] = binding
    (records / "ladder-continuation.json").write_text(json.dumps(state))
    return records


def state(records):
    return json.loads((records / "ladder-continuation.json").read_text())


def validation(path, run_id, parity="parity-1-2026-09-17", started=None):
    """Phase 85's validation of a GO review; with STARTED, the start of the rebuild it names."""
    value = {"validated": True, "decision": "GO", "run_id": run_id, "parity_run_id": parity, "image_digest": IMAGE}
    if started is not None:
        value["recorded_run_started_at"] = started.replace("Z", "+00:00")
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")
    return path


def settle(records, new_run, *, preserve):
    return review_binding.settle_target(records, image=IMAGE, generation=GENERATION,
                                        record_path=records / "upgrade-rebuild-evidence.json", new_run=new_run,
                                        preserve=preserve)


def test_without_an_upgrade_continuation_phase_70_keeps_its_own_rule(tmp_path):
    assert review_binding.pending_target(tmp_path, image=IMAGE) is None
    continuation(tmp_path, upgrade=False)
    assert review_binding.pending_target(tmp_path, image=IMAGE) is None
    continuation(tmp_path)
    assert review_binding.pending_target(tmp_path, image=IMAGE) == (None, None)


def test_the_first_target_is_bound_before_its_record_and_kept_across_launches(tmp_path):
    records = continuation(tmp_path)
    first = run(1, "2026-09-18T01:00:00Z")
    assert settle(records, first, preserve=False) == "written"
    assert state(records)["review_binding"]["targets"] == [{"run": first, "parity": None, "review": None}]
    assert json.loads((records / "upgrade-rebuild-evidence.json").read_text()) == first
    assert review_binding.pending_target(records, image=IMAGE, generation=GENERATION) == (first, None)
    # A later launch, on a later day, keeps it.
    assert settle(records, run(2, "2026-09-19T01:00:00Z"), preserve=True) == "kept"
    assert json.loads((records / "upgrade-rebuild-evidence.json").read_text()) == first


def test_a_lost_record_of_the_pending_target_is_restored_from_the_binding(tmp_path, capsys):
    records = continuation(tmp_path)
    first = run(1, "2026-09-18T01:00:00Z")
    settle(records, first, preserve=False)
    (records / "upgrade-rebuild-evidence.json").unlink()
    assert settle(records, run(2, "2026-09-18T03:00:00Z"), preserve=True) == "restored"
    assert json.loads((records / "upgrade-rebuild-evidence.json").read_text()) == first
    assert f"restored the review target {first['run_id']}" in capsys.readouterr().err


def test_a_record_the_binding_does_not_know_stops(tmp_path):
    records = continuation(tmp_path)
    settle(records, run(1, "2026-09-18T01:00:00Z"), preserve=False)
    stranger = run(9, "2026-09-18T02:00:00Z")
    (records / "upgrade-rebuild-evidence.json").write_text(json.dumps(stranger))
    with pytest.raises(BindingStop, match="was not written by phase 70. Move it aside"):
        settle(records, run(2, "2026-09-18T03:00:00Z"), preserve=True)
    assert json.loads((records / "upgrade-rebuild-evidence.json").read_text()) == stranger


def test_a_stop_between_the_binding_and_the_record_is_repaired(tmp_path):
    # The binding holds the new target, the record still the reviewed one.
    records = continuation(tmp_path)
    first, second = run(1, "2026-09-18T01:00:00Z"), run(2, "2026-09-18T05:00:00Z")
    settle(records, first, preserve=False)
    settle(records, second, preserve=False)
    (records / "upgrade-rebuild-evidence.json").write_text(json.dumps(first))
    assert settle(records, run(3, "2026-09-18T07:00:00Z"), preserve=True) == "restored"
    assert json.loads((records / "upgrade-rebuild-evidence.json").read_text()) == second


def test_a_binding_of_another_generation_or_image_refuses(tmp_path):
    for binding in ({"generation": "b" * 32, "image": IMAGE, "targets": [], "reviews": []},
                    {"generation": GENERATION, "image": IMAGE + "x", "targets": [], "reviews": []},
                    {"generation": GENERATION, "image": IMAGE, "targets": [{"run": {}}], "reviews": []}):
        continuation(tmp_path, binding=binding)
        with pytest.raises(BindingStop, match="not this generation's and image's"):
            review_binding.pending_target(tmp_path, image=IMAGE)
    continuation(tmp_path)
    with pytest.raises(BindingStop, match="not this launch's"):
        review_binding.pending_target(tmp_path, image=IMAGE, generation="b" * 32)
    with pytest.raises(BindingStop, match="binds the image"):
        review_binding.pending_target(tmp_path, image=IMAGE + "x")


def test_a_fresh_generation_starts_without_the_earlier_target(tmp_path):
    # Phase 25 writes a new state for a new generation: it holds no binding.
    records = continuation(tmp_path)
    settle(records, run(1, "2026-09-18T01:00:00Z"), preserve=False)
    continuation(tmp_path, generation="b" * 32)
    assert review_binding.pending_target(records, image=IMAGE, generation="b" * 32) == (None, None)


def test_the_driver_marks_the_pending_target_reviewed_and_keeps_the_bytes(tmp_path):
    records = continuation(tmp_path)
    first = run(1, "2026-09-18T01:00:00Z")
    settle(records, first, preserve=False)
    review_binding.bind_parity(records, image=IMAGE, generation=GENERATION, parity_run_id="parity-1-2026-09-17",
                               date="2026-09-17")
    private = validation(tmp_path / "private.json", first["run_id"], started=first["started_at"])
    review_binding.record_review(records, image=IMAGE, generation=GENERATION, validation=private)
    binding = state(records)["review_binding"]
    sha = hashlib.sha256(private.read_bytes()).hexdigest()
    assert binding["targets"][-1]["review"] == {"run_id": first["run_id"], "sha256": sha}
    assert binding["reviews"][-1]["validation"] == private.read_text()
    assert review_binding.pending_target(records, image=IMAGE) == (first, first["run_id"])


@pytest.mark.parametrize("run_id, parity, needle", [
    ("rebuild-other", "parity-1-2026-09-17", "binds .* as this generation's review target"),
    (None, "parity-1-2026-09-17", "binds .* as this generation's review target"),
    ("SAME", "parity-1-2026-09-20", "binds parity-1-2026-09-17 to the review target"),
])
def test_the_driver_refuses_a_review_that_is_not_of_the_pending_target(tmp_path, run_id, parity, needle):
    records = continuation(tmp_path)
    first = run(1, "2026-09-18T01:00:00Z")
    settle(records, first, preserve=False)
    review_binding.bind_parity(records, image=IMAGE, generation=GENERATION, parity_run_id="parity-1-2026-09-17",
                               date="2026-09-17")
    private = validation(tmp_path / "private.json", first["run_id"] if run_id == "SAME" else run_id, parity)
    with pytest.raises(BindingStop, match=needle):
        review_binding.record_review(records, image=IMAGE, generation=GENERATION, validation=private)
    assert state(records)["review_binding"]["targets"][-1]["review"] is None


def test_parity_is_bound_to_the_pending_target_and_fresh_for_the_next(tmp_path):
    records = continuation(tmp_path)
    first = run(1, "2026-09-18T01:00:00Z")
    settle(records, first, preserve=False)
    bound = review_binding.bind_parity(records, image=IMAGE, generation=GENERATION,
                                       parity_run_id="parity-1-2026-09-17", date="2026-09-17")
    assert bound == {"parity_run_id": "parity-1-2026-09-17", "date": "2026-09-17"}
    # A later launch keeps it, whatever day it reads.
    assert review_binding.bind_parity(records, image=IMAGE, generation=GENERATION,
                                      parity_run_id="parity-1-2026-09-19", date="2026-09-19") == bound
    review_binding.record_review(records, image=IMAGE, generation=GENERATION,
                                 validation=validation(tmp_path / "v.json", first["run_id"],
                                                       started=first["started_at"]))
    settle(records, run(2, "2026-09-18T05:00:00Z"), preserve=False)
    assert review_binding.bind_parity(records, image=IMAGE, generation=GENERATION,
                                      parity_run_id="parity-1-2026-09-19", date="2026-09-19") == {
        "parity_run_id": "parity-1-2026-09-19", "date": "2026-09-19"}
    # Without an upgrade continuation phase 80 keeps its own rule; with no target it stops.
    assert review_binding.bind_parity(tmp_path / "none", image=IMAGE, generation="", parity_run_id="p",
                                      date="d") is None
    continuation(tmp_path / "empty")
    with pytest.raises(BindingStop, match="phase 70 bound no review target"):
        review_binding.bind_parity(tmp_path / "empty", image=IMAGE, generation="", parity_run_id="p", date="d")


def test_a_cut_validation_copy_is_restored_from_the_last_recorded_review(tmp_path):
    records = continuation(tmp_path, upgrade=False)
    private = validation(tmp_path / "private.json", "run-1")
    review_binding.record_review(records, image=IMAGE, generation=GENERATION, validation=private)
    copy = records / "signed-review-validation.json"
    copy.write_text(private.read_text()[:20])
    assert review_binding.recover_validation(records, image=IMAGE, path=copy) == "restored"
    assert copy.read_bytes() == private.read_bytes()
    assert review_binding.recover_validation(records, image=IMAGE, path=copy) == "intact"


def test_a_cut_validation_copy_without_a_recorded_review_is_moved_aside(tmp_path):
    records = continuation(tmp_path)
    copy = records / "signed-review-validation.json"
    copy.write_text('{"validated": tr')
    assert review_binding.recover_validation(records, image=IMAGE, path=copy) == "moved"
    assert not copy.exists()
    [aside] = records.glob("signed-review-validation.json.unreadable-*")
    assert aside.read_text() == '{"validated": tr'
    # Without a continuation there is nothing verified to recover from.
    other = tmp_path / "bare"
    other.mkdir()
    (other / "v.json").write_text("{")
    assert review_binding.recover_validation(other, image=IMAGE, path=other / "v.json") == "intact"
    assert (other / "v.json").read_text() == "{"


def reviewed(records, tmp_path, *runs):
    """Each run as phases 70, 80 and 85 and the driver leave it: the target,
    its parity and its review recorded with the validation's bytes."""
    for number, item in enumerate(runs):
        settle(records, item, preserve=False)
        review_binding.bind_parity(records, image=IMAGE, generation=GENERATION, parity_run_id=f"parity-{number}",
                                   date="2026-09-17")
        review_binding.record_review(records, image=IMAGE, generation=GENERATION,
                                     validation=validation(tmp_path / f"v{number}.json", item["run_id"],
                                                           parity=f"parity-{number}", started=item["started_at"]))
    return tmp_path / f"v{len(runs) - 1}.json"


def check(records, review, run_id):
    return review_binding.check_resume(records / "ladder-continuation.json", image=IMAGE, generation=GENERATION,
                                       run_id=run_id, review=review)


def test_the_resume_needs_an_earlier_review_and_a_distinct_later_reviewed_run(tmp_path):
    first, second = run(1, "2026-09-18T01:00:00Z"), run(2, "2026-09-18T05:00:00Z")
    records = continuation(tmp_path / "one")
    review = reviewed(records, tmp_path, first)
    with pytest.raises(BindingStop, match="resumes only on the second signature of a generation"):
        check(records, review, first["run_id"])
    records = continuation(tmp_path / "two")
    review = reviewed(records, tmp_path, first, second)
    assert check(records, review, second["run_id"]) == first["run_id"]
    # Another run than the pending target, or bytes the driver did not record.
    with pytest.raises(BindingStop, match="binds .* as this generation's review target"):
        check(records, review, first["run_id"])
    review.write_text(review.read_text() + " ")
    with pytest.raises(BindingStop, match="records no review of"):
        check(records, review, second["run_id"])


def test_the_resume_refuses_a_later_review_that_did_not_start_later(tmp_path):
    first, second = run(1, "2026-09-18T05:00:00Z"), run(2, "2026-09-18T05:00:00Z")
    records = continuation(tmp_path)
    review = reviewed(records, tmp_path, first, second)
    with pytest.raises(BindingStop, match="not a run after the earlier reviewed rebuild"):
        check(records, review, second["run_id"])


def test_the_resume_refuses_an_unreviewed_earlier_target(tmp_path):
    # A target replaced before its review counts for nothing.
    first, second = run(1, "2026-09-18T01:00:00Z"), run(2, "2026-09-18T05:00:00Z")
    records = continuation(tmp_path)
    settle(records, first, preserve=False)
    review = reviewed(records, tmp_path, second)
    with pytest.raises(BindingStop, match="resumes only on the second signature"):
        check(records, review, second["run_id"])
    with pytest.raises(BindingStop, match="holds no ladder continuation"):
        check(tmp_path / "none", review, second["run_id"])


@pytest.mark.parametrize("change", [
    {"pass_number": 3},
    {"version": 2},
    {"deploy_mark": {"state": "pending"}},
    {"chain_candidates": "not-a-list"},
    {"baselines": {"1": "observation-before-missing.json"}},
    {"resume_mark": {"image": IMAGE}},
    {"archived_alert_records": [1]},
])
def test_the_continuation_is_read_with_the_drivers_checks(tmp_path, change):
    # What the driver refuses at every launch, the binding refuses too: it
    # reads the continuation through the driver's own continuation code.
    records = continuation(tmp_path)
    path = records / "ladder-continuation.json"
    path.write_text(json.dumps({**state(records), **change}))
    with pytest.raises(BindingStop):
        review_binding.pending_target(records, image=IMAGE)


def test_a_continuation_link_is_refused(tmp_path):
    elsewhere = continuation(tmp_path / "elsewhere")
    records = tmp_path / "records"
    records.mkdir()
    (records / "ladder-continuation.json").symlink_to(elsewhere / "ladder-continuation.json")
    with pytest.raises(BindingStop, match="symlink"):
        review_binding.pending_target(records, image=IMAGE)


def save(records, value):
    (records / "ladder-continuation.json").write_text(json.dumps(value))


@pytest.mark.parametrize("log", ["empty", "later only"])
@pytest.mark.parametrize("mark", ["copied", "any object", "opaque bytes"])
def test_a_copied_or_arbitrary_mark_never_counts_as_the_earlier_review(tmp_path, log, mark):
    # Two ordered runs: the later one's review is the signed file. A mark on
    # the earlier target counts only with the validation kept for it.
    first, second = run(1, "2026-09-18T01:00:00Z"), run(2, "2026-09-18T05:00:00Z")
    records = continuation(tmp_path)
    review = reviewed(records, tmp_path, first, second)
    value = state(records)
    earlier, later = value["review_binding"]["targets"]
    earlier["review"] = {"copied": dict(later["review"]), "any object": {"x": 1},
                         "opaque bytes": {"run_id": first["run_id"], "sha256": "0" * 64}}[mark]
    kept = value["review_binding"]["reviews"]
    value["review_binding"]["reviews"] = [] if log == "empty" else [kept[-1]]
    save(records, value)
    with pytest.raises(BindingStop):
        check(records, review, second["run_id"])


def altered(records, index, change):
    """The kept validation of target INDEX changed as CHANGE says: its bytes
    alone ("bytes"), or a field with the sha256 recomputed in the kept entry
    and the mark alike. Returns the bytes the mark now names."""
    value = state(records)
    binding = value["review_binding"]
    target = binding["targets"][index]
    [entry] = [item for item in binding["reviews"] if item["sha256"] == target["review"]["sha256"]]
    if change == "bytes":
        entry["validation"] += " "
        text = entry["validation"]
    else:
        text = json.dumps({**json.loads(entry["validation"]), **change}, indent=2, sort_keys=True) + "\n"
        entry["validation"] = text
        entry["sha256"] = target["review"]["sha256"] = hashlib.sha256(text.encode()).hexdigest()
    save(records, value)
    return text


ALTERATIONS = [
    pytest.param("bytes", "does not hash to the mark's sha256", id="bytes"),
    pytest.param({"decision": "NO-GO"}, "not a validated GO", id="go"),
    pytest.param({"validated": False}, "not a validated GO", id="validated"),
    pytest.param({"image_digest": IMAGE[:-1] + "d"}, "is of the image", id="image"),
    pytest.param({"run_id": "rebuild-other"}, "names the rebuild 'rebuild-other'", id="run"),
    pytest.param({"recorded_run_started_at": "2026-09-18T00:59:00+00:00"}, "names the start", id="start"),
    pytest.param({"parity_run_id": "parity-9"}, "names the parity 'parity-9'", id="parity"),
]


@pytest.mark.parametrize("change, needle", ALTERATIONS)
def test_phase_70_counts_a_review_only_with_the_validation_kept_for_it(tmp_path, capsys, change, needle):
    first = run(1, "2026-09-18T01:00:00Z")
    records = continuation(tmp_path)
    reviewed(records, tmp_path, first)
    assert review_binding.pending_target(records, image=IMAGE, generation=GENERATION) == (first, first["run_id"])
    altered(records, 0, change)
    assert review_binding.pending_target(records, image=IMAGE, generation=GENERATION) == (first, None)
    err = capsys.readouterr().err
    assert f"the review mark of the review target {first['run_id']} does not count" in err
    assert needle in err and "the target stays pending" in err


@pytest.mark.parametrize("mark", [{"x": 1}, {"run_id": "MARK", "sha256": "0" * 64}, "copied"])
def test_phase_70_never_takes_a_copied_or_arbitrary_mark_as_consumption(tmp_path, capsys, mark):
    first, second = run(1, "2026-09-18T01:00:00Z"), run(2, "2026-09-18T05:00:00Z")
    records = continuation(tmp_path)
    reviewed(records, tmp_path, first)
    settle(records, second, preserve=False)
    value = state(records)
    targets = value["review_binding"]["targets"]
    targets[-1]["review"] = (dict(targets[0]["review"]) if mark == "copied"
                             else {**mark, "run_id": second["run_id"]} if "run_id" in mark else mark)
    save(records, value)
    assert review_binding.pending_target(records, image=IMAGE, generation=GENERATION) == (second, None)
    assert "the target stays pending" in capsys.readouterr().err
    # Phase 70 keeps the pending target, and its record.
    assert settle(records, run(3, "2026-09-18T07:00:00Z"), preserve=True) == "kept"


@pytest.mark.parametrize("change, needle", ALTERATIONS[1:])
def test_the_resume_refuses_a_review_whose_kept_validation_does_not_hold(tmp_path, change, needle):
    first, second = run(1, "2026-09-18T01:00:00Z"), run(2, "2026-09-18T05:00:00Z")
    records = continuation(tmp_path)
    review = reviewed(records, tmp_path, first, second)
    assert check(records, review, second["run_id"]) == first["run_id"]
    # The pending review: the signed file holds the bytes the mark names.
    review.write_text(altered(records, 1, change))
    with pytest.raises(BindingStop, match=f"the review of the review target .* does not count: .*{needle}"):
        check(records, review, second["run_id"])
    # The earlier review counts for nothing either.
    records = continuation(tmp_path / "earlier")
    review = reviewed(records, records, first, second)
    altered(records, 0, change)
    with pytest.raises(BindingStop, match="resumes only on the second signature"):
        check(records, review, second["run_id"])


def test_the_driver_records_a_review_on_an_upgrade_only_with_its_target_and_parity(tmp_path):
    first = run(1, "2026-09-18T01:00:00Z")
    records = continuation(tmp_path / "none")
    private = validation(tmp_path / "private.json", first["run_id"], started=first["started_at"])
    with pytest.raises(BindingStop, match="binds no review target in this generation"):
        review_binding.record_review(records, image=IMAGE, generation=GENERATION, validation=private)
    assert "review_binding" not in state(records)
    records = continuation(tmp_path / "unbound")
    settle(records, first, preserve=False)
    with pytest.raises(BindingStop, match="phase 80 bound no parity identity to the review target"):
        review_binding.record_review(records, image=IMAGE, generation=GENERATION, validation=private)
    assert state(records)["review_binding"]["reviews"] == []
    review_binding.bind_parity(records, image=IMAGE, generation=GENERATION, parity_run_id="parity-1-2026-09-17",
                               date="2026-09-17")
    for changes, needle in (({"decision": "NO-GO"}, "not a validated GO"), ({"image_digest": IMAGE + "x"}, "image"),
                            ({"recorded_run_started_at": "2026-09-18T00:00:00+00:00"}, "names the start")):
        other = tmp_path / "other.json"
        other.write_text(json.dumps({**json.loads(private.read_text()), **changes}))
        with pytest.raises(BindingStop, match=f"is not recorded for the review target .*{needle}"):
            review_binding.record_review(records, image=IMAGE, generation=GENERATION, validation=other)
        assert state(records)["review_binding"]["reviews"] == []
        assert state(records)["review_binding"]["targets"][-1]["review"] is None
    review_binding.record_review(records, image=IMAGE, generation=GENERATION, validation=private)
    [entry] = state(records)["review_binding"]["reviews"]
    assert entry["target_run_id"] == first["run_id"]
    assert entry["parity"] == {"parity_run_id": "parity-1-2026-09-17", "date": "2026-09-17"}
