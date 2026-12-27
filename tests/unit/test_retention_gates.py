"""A live retention apply checks the ladder's evidence itself.

``apply_retention`` is the mutation boundary: a hand-run
``pmax-pack retention --apply`` against the live datasets must not reach an
ALTER without a pinned image digest, a passed phase-88 rehearsal of that
digest, phase 85's validated review, the operator's verified user credential,
a PAUSED Scheduler with every execution complete, and a free lease. Phase 68's
clearing is its own mode, bound to the reviewed migration record. Every case
runs the real function on fakes with one pending change, so a missing check
shows as an ALTER that ran. Nothing reaches the network: ``OperatorFakes``
stands in for the credential file, ``google.auth.default``, tokeninfo and the
REST session.
"""

from __future__ import annotations

import hashlib
import inspect
import json
from contextlib import nullcontext
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest
from fakes import (
    OFFLINE_ACCESS_VALUE, FakeResponse, FakeStorageClient, OperatorFakes,
    executions_page, scheduler_answer,
)

import yaml

from pmax_pack import cli
from pmax_pack.config import Buckets, Config, Datasets, Deployment, Tolerances
from pmax_pack.retention import release_tables
from pmax_pack.runner import load_manifest

# Invented image references.
IMAGE = "registry.example.test/pmax/pmax-pack@sha256:" + "ab" * 32
OTHER_IMAGE = "registry.example.test/pmax/pmax-pack@sha256:" + "cd" * 32
MART = "fixture-project.pmax_marts.mart_performance_campaign"


@pytest.fixture
def retention():
    from pmax_pack import retention as module

    return module


@pytest.fixture
def config():
    return Config(
        accounts=["1234567890"],
        bulk_expansion=False,
        start_date=date(2026, 6, 1),
        restatement_margin_days=7,
        cohort_days=[1, 7, 30],
        tolerances=Tolerances(),
        deployment=Deployment("fixture-project"),
        datasets=Datasets(),
        buckets=Buckets("report-bucket", "config-bucket"),
        env="ci",
    )


@pytest.fixture
def manifest():
    return load_manifest(cli._MANIFEST_PATH)


@pytest.fixture(autouse=True)
def operator(monkeypatch, tmp_path):
    """A verified user, a PAUSED Scheduler and a settled Job, all offline."""
    return OperatorFakes(monkeypatch, tmp_path)


def _write(path, value):
    path.write_text(json.dumps(value))
    return str(path)


def _sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def _rehearsal(tmp_path, config, **updates):
    from pmax_pack.retention import confirmation_value

    return _write(tmp_path / "rehearsal-evidence.json", {
        "image_digest": IMAGE, "target_dataset": config.datasets.marts_verify,
        "confirmed_value": confirmation_value(config), "rehearsal_passed": True,
        "option_map_asserted": True, "never_expire_asserted": True,
        "looker_probes_passed": True, "anchor_rehearsal_applicable": False,
        "anchor_rehearsal_status": "not applicable: no previous image", **updates,
    })


# The launch's own values, as phase 75 exported them into the ladder's shell.
RUN_DAY = "2026-09-18"
POPULATION_RUN_ID = "run-2026-09-18-20260918-000000000000-l75-owner"
POPULATION_T = "2026-09-18T06:00:00.000000Z"
# The candidate's fourteen published tables and the eight the anchor writes,
# as the release declares them.
CANDIDATE_TABLES, ANCHOR_TABLES = release_tables()
# The anchor's (v2.2.0) step names, and the candidate's steps it lacks: the
# steps whose caps the twin proof judges.
_PRODUCT = Path(cli.__file__).resolve().parents[2]
ANCHOR_STEPS = json.loads((_PRODUCT / "deploy/tests/fixtures/anchor-manifest-steps.json").read_text())["steps"]
NEW_STEPS = [step.name for step in load_manifest(cli._MANIFEST_PATH).steps if step.name not in ANCHOR_STEPS]
CANDIDATE_RUN = "rebuild-2026-09-18-20260918-070000000000-c88-0123456789abcdef"
ANCHOR_RUN = "rebuild-2026-09-18-20260918-080000000000-a88-0123456789abcdef"


def _proof(**updates):
    """Phase 88's passed twin proof of this launch."""
    return {
        "status": "PASSED", "image_digest": IMAGE, "run_day": RUN_DAY,
        "population_run_id": POPULATION_RUN_ID, "population_t": POPULATION_T,
        "candidate_rebuild_run_id": CANDIDATE_RUN, "anchor_rebuild_run_id": ANCHOR_RUN,
        "candidate_snapshot": {"path": "/work/candidate/snapshot.duckdb", "sha256": "1" * 64,
                               "tables": CANDIDATE_TABLES},
        "anchor_snapshot": {"path": "/work/anchor/snapshot.duckdb", "sha256": "2" * 64, "tables": ANCHOR_TABLES},
        "checker": {"passed": True, "tables": CANDIDATE_TABLES, "exit": 0},
        "diff": {"passed": True, "tables": ANCHOR_TABLES, "exit": 0},
        "caps": {"passed": True, "run_id": CANDIDATE_RUN,
                 "steps": {name: {"class": "billed", "measured": 10485760, "passed": True}
                           for name in NEW_STEPS}},
        **updates,
    }


def _anchor_checkout(tmp_path):
    """An anchor checkout whose manifest holds the anchor's step names."""
    checkout = tmp_path / "anchor"
    manifest = checkout / "src/pmax_pack/manifest.yaml"
    manifest.parent.mkdir(parents=True, exist_ok=True)
    manifest.write_text(yaml.safe_dump({"steps": [{"name": name} for name in ANCHOR_STEPS]}))
    return str(checkout)


def _anchor_rehearsal(tmp_path, config, **updates):
    return _rehearsal(tmp_path, config, **{
        "anchor_rehearsal_applicable": True, "anchor_rehearsal_status": "PASSED",
        "anchor_rebuild_passed": True, "twin_restored": True, "twin_diff_passed": True,
        "anchor_source_commit": "a" * 40, "anchor_digest": OTHER_IMAGE,
        "anchor_checkout": _anchor_checkout(tmp_path), "anchor_hard_failures": 0, "anchor_as_of": RUN_DAY,
        "anchor_report_uri": f"gs://report-bucket/reports/fixture-project/{ANCHOR_RUN}.md",
        "release_proof_passed": True, "proof": _proof(),
        **updates,
    })


def _review(tmp_path, **updates):
    return _write(tmp_path / "signed-review-validation.json", {
        "validated": True, "decision": "GO", "image_digest": IMAGE,
        "run_id": "first-run-fixture",
        "report_uri": "gs://report-bucket/reports/fixture-project/first-run-fixture.md",
        "parity_run_id": "parity-1234567890-2026-09-17", "reviewer": "operator@example.test",
        "reviewed_at": "2026-09-18T12:00:00+00:00", "recorded_run_started_at": "2026-09-18T10:00:00+00:00",
        "validated_at": "2026-09-18T12:01:00+00:00", **updates,
    })


def _lease(expires_at):
    body = {"run_id": "nightly-fixture", "expires_at": expires_at.isoformat()}
    return FakeStorageClient({"lease.json": {"data": json.dumps(body), "generation": 3}})


def _phase89(tmp_path, config, **updates):
    """Every input phase 89 passes, all valid unless ``updates`` replaces one:
    among them the launch's run day, population run id and T."""
    gates = {
        "digest": IMAGE, "storage_client": FakeStorageClient(), "anchor_required": False,
        "run_day": RUN_DAY, "population_run_id": POPULATION_RUN_ID, "population_t": POPULATION_T,
        **updates,
    }
    # Written only when not given, so a given file is never overwritten.
    if "phase_88_record" not in gates:
        gates["phase_88_record"] = _rehearsal(tmp_path, config)
    if "review_record" not in gates:
        gates["review_record"] = _review(tmp_path)
    # The sha256 phase 88 printed for the record it finalized: the given file's.
    if "phase_88_record_sha256" not in gates:
        try:
            gates["phase_88_record_sha256"] = _sha256(gates["phase_88_record"])
        except OSError:
            gates["phase_88_record_sha256"] = "0" * 64
    return gates


def _run(retention, bq_client, config, manifest, tmp_path, monkeypatch, **kwargs):
    """Call ``apply_retention`` with one pending change on fakes.

    Keyword arguments the function does not take are left out, so a gate the
    function lacks shows as the ALTER that ran, never as a TypeError.
    Returns the refusal (or None), the ALTERs submitted and the record path.
    """
    live = retention.expected_retention(config, manifest)
    live[MART] = 30
    monkeypatch.setattr(retention, "read_table_options", lambda *a, **k: live)
    monkeypatch.setattr(retention, "read_dataset_options", lambda *a, **k: {})
    record = tmp_path / "retention-record.json"
    call = {
        "confirmed": retention.confirmation_value(config),
        "record_path": record, "run_id": "gates-test", **kwargs,
    }
    accepted = inspect.signature(retention.apply_retention).parameters
    call = {key: value for key, value in call.items() if key in accepted}
    try:
        retention.apply_retention(bq_client, config, manifest, **call)
    except ValueError as exc:
        error = exc
    else:
        error = None
    alters = [sql for sql in bq_client.queries if sql.startswith("ALTER TABLE")]
    return error, alters, record


def _refused(result, match):
    error, alters, record = result
    assert alters == [], "a refused apply submitted an ALTER"
    assert error is not None and match in str(error), error
    assert not record.exists()


def test_valid_phase89_evidence_applies_and_records_its_provenance(
    retention, config, manifest, bq_client, tmp_path, monkeypatch,
):
    gates = _phase89(tmp_path, config)
    error, alters, record = _run(
        retention, bq_client, config, manifest, tmp_path, monkeypatch, **gates,
    )
    assert error is None
    assert alters == [f"ALTER TABLE `{MART}` SET OPTIONS (partition_expiration_days = 91);"]
    saved = json.loads(record.read_text())
    assert saved["phase_88_record"] == gates["phase_88_record"]
    assert saved["clearing_migration_record"] is None


@pytest.mark.parametrize("digest", [
    "fixture",
    "registry.example.test/pmax/pmax-pack:latest",
    "registry.example.test/pmax/pmax-pack@sha256:" + "ab" * 31,
    "registry.example.test/pmax/pmax-pack@sha256:" + "AB" * 32,
    "sha256:" + "ab" * 32,
])
def test_a_live_apply_refuses_an_image_without_a_full_digest(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, digest,
):
    result = _run(
        retention, bq_client, config, manifest, tmp_path, monkeypatch,
        **_phase89(tmp_path, config, digest=digest),
    )
    _refused(result, "@sha256: and 64 hex characters")


@pytest.mark.parametrize("case,updates,match", [
    ("free text, no file", {"phase_88_record": "rehearsal.json"}, "not a readable JSON file"),
    ("another digest", {"image_digest": OTHER_IMAGE}, "mismatch"),
    ("another value", {"confirmed_value": "31"}, "mismatch"),
    ("live dataset as target", {"target_dataset": "pmax_marts"}, "mismatch"),
    ("rehearsal failed", {"rehearsal_passed": False}, "incomplete rehearsal"),
    ("option map not asserted", {"option_map_asserted": None}, "incomplete rehearsal"),
    ("guard not asserted", {"never_expire_asserted": "true"}, "incomplete rehearsal"),
    ("probes not passed", {"looker_probes_passed": 1}, "incomplete rehearsal"),
    ("no applicability", {"anchor_rehearsal_applicable": None}, "applicability is missing"),
    ("no first-deploy status", {"anchor_rehearsal_status": "PASSED"}, "first-deploy"),
])
def test_a_live_apply_refuses_phase88_evidence_that_does_not_pass(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, case, updates, match,
):
    if "phase_88_record" in updates:
        gates = _phase89(tmp_path, config, **updates)
    else:
        gates = _phase89(
            tmp_path, config, phase_88_record=_rehearsal(tmp_path, config, **updates),
        )
    result = _run(retention, bq_client, config, manifest, tmp_path, monkeypatch, **gates)
    _refused(result, match)


@pytest.mark.parametrize("updates,match", [
    ({"anchor_hard_failures": "0"}, "anchor rebuild evidence"),
    ({"anchor_hard_failures": False}, "anchor rebuild evidence"),
    ({"anchor_hard_failures": 1}, "anchor rebuild evidence"),
    ({"anchor_report_uri": ""}, "anchor rebuild evidence"),
    ({"anchor_digest": ""}, "anchor identity"),
    ({"twin_restored": None}, "incomplete rehearsal"),
    ({"anchor_rebuild_passed": False}, "incomplete rehearsal"),
])
def test_an_upgrade_needs_a_complete_anchor_rehearsal(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, updates, match,
):
    gates = _phase89(
        tmp_path, config, anchor_required=True,
        phase_88_record=_anchor_rehearsal(tmp_path, config, **updates),
    )
    result = _run(retention, bq_client, config, manifest, tmp_path, monkeypatch, **gates)
    _refused(result, match)


def _launch(retention, path, **values):
    """check_rehearsal_record as phase 89 calls it: this launch's values and
    the sha256 phase 88 printed for the record."""
    return retention.check_rehearsal_record(
        path, digest=IMAGE, verify_dataset="pmax_marts_verify",
        confirmed=retention.confirmation_value(values.pop("config")),
        anchor_required=values.pop("anchor_required", True),
        **{"run_day": RUN_DAY, "population_run_id": POPULATION_RUN_ID, "population_t": POPULATION_T,
           "record_sha256": _sha256(path), **values},
    )


def test_an_upgrade_record_with_this_launchs_proof_passes(retention, config, tmp_path):
    record = _launch(retention, _anchor_rehearsal(tmp_path, config), config=config)
    assert record["proof"]["population_run_id"] == POPULATION_RUN_ID


@pytest.mark.parametrize("updates,match", [
    ({"proof": None}, "holds no release proof"),
    ({"release_proof_passed": True, "proof": None}, "holds no release proof"),
    ({"release_proof_passed": False}, "incomplete rehearsal"),
    ({"release_proof_passed": None}, "incomplete rehearsal"),
    ({"twin_diff_passed": None}, "incomplete rehearsal"),
    ({"proof": _proof(population_run_id="run-2026-09-17-20260917-000000000000-l75-owner")},
     "another population run"),
    ({"proof": _proof(population_t="2026-09-18T05:00:00.000000Z")}, "another T"),
    ({"proof": _proof(run_day="2026-09-17")}, "another run day"),
    ({"proof": _proof(image_digest=OTHER_IMAGE)}, "names another image"),
    ({"proof": _proof(status="not applicable: no previous image")}, "not PASSED"),
    ({"proof": {"status": "not applicable: no previous image"}}, "not PASSED"),
    ({"proof": _proof(status="STARTED")}, "not PASSED"),
    ({"proof": _proof(checker={"passed": False, "tables": CANDIDATE_TABLES})}, "checker did not pass"),
    ({"proof": _proof(diff={"passed": False, "tables": ANCHOR_TABLES})}, "diff did not pass"),
    ({"proof": _proof(caps={"passed": False})}, "caps did not pass"),
    ({"proof": _proof(caps=None)}, "caps did not pass"),
    ({"proof": _proof(anchor_rebuild_run_id=None)}, "own run id"),
    ({"proof": _proof(anchor_rebuild_run_id=POPULATION_RUN_ID)}, "own run id"),
    ({"proof": _proof(candidate_snapshot={"path": "/s", "sha256": "x", "tables": CANDIDATE_TABLES})}, "has no hash"),
    ({"proof": _proof(diff={"passed": True, "tables": CANDIDATE_TABLES, "exit": 0})}, "diff did not cover"),
    ({"proof": _proof(anchor_snapshot={"path": "/s", "sha256": "2" * 64, "tables": CANDIDATE_TABLES},
                      diff={"passed": True, "tables": CANDIDATE_TABLES, "exit": 0})},
     "anchor snapshot does not hold exactly the 8 tables"),
    ({"proof": _proof(checker={"passed": True, "tables": ANCHOR_TABLES, "exit": 0})}, "checker did not cover"),
    ({"proof": _proof(run_day="18.09.2026")}, "another run day"),
])
def test_an_upgrade_record_without_this_launchs_whole_proof_is_refused(
    retention, config, tmp_path, updates, match,
):
    record = _anchor_rehearsal(tmp_path, config, **updates)
    with pytest.raises(ValueError, match=match):
        _launch(retention, record, config=config)


def _steps(**changes):
    """The caps' verdicts of the release's new steps, with ``changes``."""
    steps = {name: {"class": "billed", "measured": 10485760, "passed": True} for name in NEW_STEPS}
    for name, verdict in changes.items():
        if verdict is None:
            steps.pop(name)
        else:
            steps[name] = verdict
    return steps


def _caps(**updates):
    return {"passed": True, "run_id": CANDIDATE_RUN, "steps": _steps(), **updates}


@pytest.mark.parametrize("proof,match", [
    # Tables other than the ones the release declares, though the four
    # lists still agree with each other.
    (_proof(candidate_snapshot={"path": "/s", "sha256": "1" * 64, "tables": ["a", "b"]},
            anchor_snapshot={"path": "/s", "sha256": "2" * 64, "tables": ["a"]},
            checker={"passed": True, "tables": ["a", "b"], "exit": 0},
            diff={"passed": True, "tables": ["a"], "exit": 0}), "candidate snapshot does not hold exactly"),
    (_proof(candidate_snapshot={"path": "/s", "sha256": "1" * 64, "tables": CANDIDATE_TABLES[:-1]},
            checker={"passed": True, "tables": CANDIDATE_TABLES[:-1], "exit": 0}),
     "candidate snapshot does not hold exactly the 14 tables"),
    (_proof(anchor_snapshot={"path": "/s", "sha256": "2" * 64, "tables": ANCHOR_TABLES[:1]},
            diff={"passed": True, "tables": ANCHOR_TABLES[:1], "exit": 0}),
     "anchor snapshot does not hold exactly the 8 tables"),
    (_proof(candidate_snapshot={"sha256": "1" * 64, "tables": CANDIDATE_TABLES}), "candidate snapshot names no file"),
    # Verdicts that say passed beside another exit.
    (_proof(checker={"passed": True, "tables": CANDIDATE_TABLES, "exit": 1}), "checker did not pass"),
    (_proof(checker={"passed": True, "tables": CANDIDATE_TABLES}), "checker did not pass"),
    (_proof(checker={"passed": True, "tables": CANDIDATE_TABLES, "exit": False}), "checker did not pass"),
    (_proof(diff={"passed": True, "tables": ANCHOR_TABLES, "exit": 1}), "diff did not pass"),
    (_proof(diff={"passed": True, "tables": ANCHOR_TABLES, "exit": "0"}), "diff did not pass"),
    (_proof(diff={"passed": True, "tables": ANCHOR_TABLES, "exit": 0, "reason": "the diff found differences"}),
     "diff did not cover"),
    # Caps of another run, of no step, of other steps, or short of a pass.
    (_proof(caps=_caps(run_id="rebuild-2026-09-18-20260918-090000000000-c88-ffffffffffffffff")),
     "caps are not of the candidate's twin rebuild"),
    (_proof(caps=_caps(run_id=None)), "caps are not of the candidate's twin rebuild"),
    (_proof(caps={"passed": True, "run_id": CANDIDATE_RUN}), "caps judged no step"),
    (_proof(caps=_caps(steps={})), "caps judged no step"),
    (_proof(caps=_caps(steps=_steps(**{NEW_STEPS[0]: None}))), "not the release's new steps"),
    (_proof(caps=_caps(steps=_steps(build_mart_performance_campaign={"class": "billed", "passed": True}))),
     "not the release's new steps"),
    (_proof(caps=_caps(steps=_steps(**{NEW_STEPS[0]: {"class": "billed", "passed": False}}))),
     "did not pass the step " + NEW_STEPS[0]),
    (_proof(caps=_caps(steps=_steps(**{NEW_STEPS[0]: {"class": None, "passed": True}}))),
     "did not pass the step " + NEW_STEPS[0]),
    # A class the cap judge has no rule for, and a measurement of the wrong shape for its class.
    (_proof(caps=_caps(steps=_steps(**{NEW_STEPS[0]: {"class": "guessed", "measured": -5, "passed": True}}))),
     "class 'guessed' for the step " + NEW_STEPS[0]),
    (_proof(caps=_caps(steps=_steps(**{NEW_STEPS[0]: {"class": "billed", "passed": True}}))),
     f"judged the step {NEW_STEPS[0]} billed without a measurement"),
    *((_proof(caps=_caps(steps=_steps(**{NEW_STEPS[0]: {"class": "billed", "measured": measured, "passed": True}}))),
       f"judged the step {NEW_STEPS[0]} billed without a measurement")
      for measured in (None, 0, -5, True, 10485760.0, "10485760")),
    *((_proof(caps=_caps(steps=_steps(**{NEW_STEPS[0]: verdict}))), "a class judged unmeasured")
      for verdict in ({"class": "ran no job", "measured": 10485760, "passed": True},
                      {"class": "source without rows", "measured": -5, "passed": True},
                      {"class": "ran and billed nothing", "passed": True})),
    # Rebuild run ids of another day, untagged, or with each other's tag.
    (_proof(candidate_rebuild_run_id="rebuild-2026-09-17-20260917-070000000000-c88-0123456789abcdef"),
     "candidate's twin rebuild's own run id"),
    (_proof(candidate_rebuild_run_id="rebuild-2026-09-18-20260918-070000000000"),
     "candidate's twin rebuild's own run id"),
    (_proof(anchor_rebuild_run_id=CANDIDATE_RUN), "anchor's twin rebuild's own run id"),
])
def test_an_upgrade_record_with_a_partial_or_contradictory_proof_is_refused(
    retention, config, tmp_path, proof, match,
):
    record = _anchor_rehearsal(tmp_path, config, proof=proof)
    with pytest.raises(ValueError, match=match):
        _launch(retention, record, config=config)


def test_each_class_of_the_cap_judge_passes_with_the_measurement_its_rule_records(retention, config, tmp_path):
    unmeasured = [name for name in retention.CAP_CLASSES if name != retention.CAP_BILLED]
    steps = _steps(**{name: {"class": unmeasured[number % len(unmeasured)], "measured": None, "passed": True}
                      for number, name in enumerate(NEW_STEPS[1:])})
    record = _anchor_rehearsal(tmp_path, config, proof=_proof(caps=_caps(steps=steps)))
    _launch(retention, record, config=config)


@pytest.mark.parametrize("updates,match", [
    ({"anchor_source_commit": "a" * 39}, "anchor identity"),
    ({"anchor_source_commit": "not a commit"}, "anchor identity"),
    ({"anchor_digest": IMAGE}, "anchor identity"),
    ({"anchor_checkout": ""}, "anchor identity"),
    ({"anchor_report_uri": "gs://report-bucket/reports/fixture-project/rebuild.md"},
     "the report is not the anchor rebuild's"),
    ({"anchor_report_uri": f"https://example.test/{ANCHOR_RUN}.md"}, "the report is not the anchor rebuild's"),
    ({"anchor_as_of": "2026-09-17"}, "the anchor rebuilt another day"),
    ({"anchor_as_of": None}, "the anchor rebuilt another day"),
])
def test_an_upgrade_record_needs_the_anchors_identity_report_and_day(retention, config, tmp_path, updates, match):
    record = _anchor_rehearsal(tmp_path, config, **updates)
    with pytest.raises(ValueError, match=match):
        _launch(retention, record, config=config)


def test_the_new_steps_come_from_the_anchor_checkouts_manifest(retention, config, tmp_path):
    record = _anchor_rehearsal(tmp_path, config)
    manifest = Path(json.loads(Path(record).read_text())["anchor_checkout"]) / "src/pmax_pack/manifest.yaml"
    # An anchor that already had the first new step: the proof judged one step too many.
    manifest.write_text(yaml.safe_dump({"steps": [{"name": name} for name in [*ANCHOR_STEPS, NEW_STEPS[0]]]}))
    with pytest.raises(ValueError, match="not the release's new steps"):
        _launch(retention, record, config=config)
    manifest.unlink()
    with pytest.raises(ValueError, match="the anchor's manifest .* cannot be read"):
        _launch(retention, record, config=config)


def _launch_values(record_path):
    record = json.loads(Path(record_path).read_text())
    return {"anchor_checkout": record["anchor_checkout"], "anchor_digest": record["anchor_digest"],
            "anchor_source_commit": record["anchor_source_commit"],
            "anchor_report_uri": record["anchor_report_uri"],
            "candidate_rebuild_run_id": CANDIDATE_RUN, "anchor_rebuild_run_id": ANCHOR_RUN}


def test_phase_88_checks_its_record_against_what_it_read_itself(retention, config, tmp_path):
    record = _anchor_rehearsal(tmp_path, config)
    launch = _launch_values(record)
    _launch(retention, record, config=config, record_sha256=None, launch=launch)
    for field, other in (("anchor_checkout", "/another/checkout"), ("anchor_digest", "r/p@sha256:" + "e" * 64),
                         ("anchor_source_commit", "b" * 40), ("anchor_report_uri", "gs://other/report.md"),
                         ("candidate_rebuild_run_id", "rebuild-2026-09-18-20260918-090000000000-c88-ffffffffffffffff"),
                         ("anchor_rebuild_run_id", "rebuild-2026-09-18-20260918-090000000000-a88-ffffffffffffffff")):
        with pytest.raises(ValueError, match="not this launch's"):
            _launch(retention, record, config=config, record_sha256=None, launch={**launch, field: other})
        with pytest.raises(ValueError, match="launch's .* is missing"):
            _launch(retention, record, config=config, record_sha256=None, launch={**launch, field: ""})


def test_an_upgrade_record_is_checked_against_the_launch_or_its_sha256(retention, config, tmp_path):
    record = _anchor_rehearsal(tmp_path, config)
    with pytest.raises(ValueError, match="checked against this launch"):
        _launch(retention, record, config=config, record_sha256=None)


@pytest.mark.parametrize("applicable", [True, False])
def test_a_record_of_other_bytes_than_phase_88_finalized_is_refused(retention, config, tmp_path, applicable):
    record = (_anchor_rehearsal if applicable else _rehearsal)(tmp_path, config)
    finalized = _sha256(record)
    # The same content written again with other spacing: other bytes.
    Path(record).write_text(json.dumps(json.loads(Path(record).read_text()), indent=1))
    with pytest.raises(ValueError, match="sha256 differs"):
        _launch(retention, record, config=config, anchor_required=applicable, record_sha256=finalized)


def test_phase_88_reads_each_snapshot_file_against_its_hash(retention, config, tmp_path):
    files = {name: tmp_path / f"{name}.duckdb" for name in ("candidate", "anchor")}
    for name, path in files.items():
        path.write_bytes(name.encode())
    snapshots = {f"{name}_snapshot": {"path": str(path), "sha256": _sha256(path),
                                      "tables": CANDIDATE_TABLES if name == "candidate" else ANCHOR_TABLES}
                 for name, path in files.items()}
    record = _anchor_rehearsal(tmp_path, config, proof=_proof(**snapshots))
    _launch(retention, record, config=config, snapshot_files=True)
    files["anchor"].write_bytes(b"changed")
    with pytest.raises(ValueError, match="anchor snapshot file .* is not the one it hashed"):
        _launch(retention, record, config=config, snapshot_files=True)
    files["anchor"].unlink()
    files["anchor"].symlink_to(files["candidate"])
    with pytest.raises(ValueError, match="anchor snapshot file .* is missing"):
        _launch(retention, record, config=config, snapshot_files=True)
    files["candidate"].unlink()
    with pytest.raises(ValueError, match="candidate snapshot file .* is missing"):
        _launch(retention, record, config=config, snapshot_files=True)


def test_a_live_apply_refuses_without_the_records_sha256_or_with_another_before_any_alter(
    retention, config, manifest, bq_client, tmp_path, monkeypatch,
):
    for sha256, match in ((None, "names --phase-88-record-sha256"), ("", "names --phase-88-record-sha256"),
                          ("0" * 64, "sha256 differs")):
        bq_client.queries.clear()
        gates = _phase89(tmp_path, config, anchor_required=True,
                         phase_88_record=_anchor_rehearsal(tmp_path, config), phase_88_record_sha256=sha256)
        result = _run(retention, bq_client, config, manifest, tmp_path, monkeypatch, **gates)
        _refused(result, match)


@pytest.mark.parametrize("missing,named", [
    ("run_day", "run day"), ("population_run_id", "population run id"), ("population_t", "T"),
])
def test_an_upgrade_record_is_never_checked_without_one_of_the_launchs_values(
    retention, config, tmp_path, missing, named,
):
    # No caller may leave a value out: every one of them holds all three on an upgrade.
    record = _anchor_rehearsal(tmp_path, config)
    for absent in (None, ""):
        with pytest.raises(ValueError, match="missing: " + named):
            _launch(retention, record, config=config, **{missing: absent})
    with pytest.raises(ValueError, match="missing: "):
        retention.check_release_proof(_proof(), digest=IMAGE, run_day=RUN_DAY, population_run_id=None,
                                      population_t=POPULATION_T, new_steps=NEW_STEPS)


def test_a_record_put_back_from_an_earlier_launch_of_the_image_is_refused(retention, config, tmp_path):
    # The same image's record, from the launch before: every flag true, its
    # own population run and T, and the day before.
    earlier = _anchor_rehearsal(tmp_path, config, proof=_proof(
        run_day="2026-09-17", population_run_id="run-2026-09-17-20260917-000000000000-l75-owner",
        population_t="2026-09-17T06:00:00.000000Z"))
    with pytest.raises(ValueError, match="another"):
        _launch(retention, earlier, config=config)


def test_a_first_install_record_with_the_not_applicable_status_passes_only_without_a_previous_image(
    retention, config, tmp_path,
):
    written = _rehearsal(tmp_path, config, proof={"status": "not applicable: no previous image"},
                         release_proof_passed=None, twin_diff_passed=None)
    for answer in (False, None):
        _launch(retention, written, config=config, anchor_required=answer, population_run_id=None,
                population_t=None)
    with pytest.raises(ValueError, match="applicability mismatch"):
        _launch(retention, written, config=config)


@pytest.mark.parametrize("updates,match", [
    ({"release_proof_passed": True}, "passed without a proof"),
    ({"release_proof_passed": True, "proof": {"status": "not applicable: no previous image"}},
     "passed without a proof"),
    ({"proof": _proof()}, "not-applicable status only"),
    ({"proof": {"status": "PASSED"}}, "not-applicable status only"),
    ({"proof": None}, "not-applicable status only"),
])
def test_a_first_install_record_claims_no_proof(retention, config, tmp_path, updates, match):
    record = _rehearsal(tmp_path, config, **updates)
    with pytest.raises(ValueError, match=match):
        _launch(retention, record, config=config, anchor_required=False)


@pytest.mark.parametrize("updates,match", [
    ({"proof": None}, "holds no release proof"),
    ({"release_proof_passed": True, "proof": None}, "holds no release proof"),
    ({"proof": _proof(image_digest=OTHER_IMAGE)}, "names another image"),
    ({"release_proof_passed": False}, "incomplete rehearsal"),
])
def test_a_live_apply_refuses_an_upgrade_record_without_its_proof_before_any_alter(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, updates, match,
):
    gates = _phase89(
        tmp_path, config, anchor_required=True,
        phase_88_record=_anchor_rehearsal(tmp_path, config, **updates),
    )
    result = _run(retention, bq_client, config, manifest, tmp_path, monkeypatch, **gates)
    _refused(result, match)


@pytest.mark.parametrize("missing", ["run_day", "population_run_id", "population_t"])
def test_a_live_apply_on_an_upgrade_refuses_without_the_launchs_values_before_any_alter(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, missing,
):
    for absent in (None, ""):
        bq_client.queries.clear()
        gates = _phase89(
            tmp_path, config, anchor_required=True,
            phase_88_record=_anchor_rehearsal(tmp_path, config), **{missing: absent},
        )
        result = _run(retention, bq_client, config, manifest, tmp_path, monkeypatch, **gates)
        _refused(result, "missing: " + {"run_day": "run day", "population_run_id": "population run id",
                                        "population_t": "T"}[missing])


@pytest.mark.parametrize("values,match", [
    ({"population_run_id": "run-2026-09-18-20260918-090000000000-l75-other"}, "another population run"),
    ({"population_t": "2026-09-18T07:00:00.000000Z"}, "another T"),
    ({"run_day": "2026-09-19"}, "another run day"),
])
def test_a_live_apply_refuses_a_proof_of_other_values_than_the_launchs_before_any_alter(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, values, match,
):
    gates = _phase89(
        tmp_path, config, anchor_required=True, phase_88_record=_anchor_rehearsal(tmp_path, config), **values,
    )
    result = _run(retention, bq_client, config, manifest, tmp_path, monkeypatch, **gates)
    _refused(result, match)


def test_a_live_apply_refuses_a_record_put_back_from_an_earlier_launch_before_any_alter(
    retention, config, manifest, bq_client, tmp_path, monkeypatch,
):
    earlier = _anchor_rehearsal(tmp_path, config, proof=_proof(
        run_day="2026-09-17", population_run_id="run-2026-09-17-20260917-000000000000-l75-owner",
        population_t="2026-09-17T06:00:00.000000Z"))
    gates = _phase89(tmp_path, config, anchor_required=True, phase_88_record=earlier)
    result = _run(retention, bq_client, config, manifest, tmp_path, monkeypatch, **gates)
    _refused(result, "another")


def test_a_first_install_apply_needs_none_of_the_launchs_population_values(
    retention, config, manifest, bq_client, tmp_path, monkeypatch,
):
    record = _rehearsal(tmp_path, config, proof={"status": "not applicable: no previous image"},
                        release_proof_passed=None, twin_diff_passed=None)
    gates = _phase89(tmp_path, config, phase_88_record=record, population_run_id=None, population_t=None)
    error, alters, _ = _run(retention, bq_client, config, manifest, tmp_path, monkeypatch, **gates)
    assert error is None and len(alters) == 1


def test_anchor_applicability_follows_the_ladder_when_it_answers(
    retention, config, manifest, bq_client, tmp_path, monkeypatch,
):
    # A first-deploy record on an upgrade, as the ladder knows it.
    gates = _phase89(tmp_path, config, anchor_required=True)
    result = _run(retention, bq_client, config, manifest, tmp_path, monkeypatch, **gates)
    _refused(result, "applicability mismatch")


def test_a_complete_anchor_rehearsal_passes_with_or_without_the_ladders_answer(
    retention, config, manifest, bq_client, tmp_path, monkeypatch,
):
    for answer in (True, None):
        bq_client.queries.clear()
        (tmp_path / "retention-record.json").unlink(missing_ok=True)
        gates = _phase89(
            tmp_path, config, anchor_required=answer,
            phase_88_record=_anchor_rehearsal(tmp_path, config),
        )
        error, alters, _ = _run(
            retention, bq_client, config, manifest, tmp_path, monkeypatch, **gates,
        )
        assert error is None and len(alters) == 1


@pytest.mark.parametrize("case,review", [
    ("missing", None),
    ("not a file", "signed-review.yaml"),
    ("another digest", {"image_digest": OTHER_IMAGE}),
    ("not a GO", {"decision": "NO-GO"}),
    ("not validated", {"validated": "true"}),
])
def test_a_live_apply_requires_phase85s_validated_go_for_this_digest(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, case, review,
):
    if review is None or isinstance(review, str):
        path = review
    else:
        path = _review(tmp_path, **review)
    gates = _phase89(tmp_path, config, review_record=path)
    result = _run(retention, bq_client, config, manifest, tmp_path, monkeypatch, **gates)
    _refused(result, "review")


# Every field of the validation record phase 85 writes besides ``validated``.
PHASE85_TEXT_FIELDS = ("run_id", "image_digest", "report_uri", "parity_run_id", "reviewer", "reviewed_at",
                       "decision", "recorded_run_started_at", "validated_at")


# Without the image or the decision the record is no validated GO of this image
# (the test above); without any other field it is not phase 85's.
@pytest.mark.parametrize("case", ["only the three", *[f"no {field}" for field in PHASE85_TEXT_FIELDS
                                                      if field not in ("image_digest", "decision")],
                                  "a blank reviewer", "a reviewer that is no text"])
def test_a_live_apply_requires_every_field_phase85_writes(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, case,
):
    full = json.loads(Path(_review(tmp_path)).read_text())
    # Phase 85's validation as it writes it: every text field filled in.
    assert set(full) == {"validated", *PHASE85_TEXT_FIELDS}
    if case == "only the three":
        record = {"validated": True, "decision": "GO", "image_digest": IMAGE}
    elif case.startswith("no "):
        record = {key: value for key, value in full.items() if key != case[3:]}
    else:
        record = {**full, "reviewer": "  " if case == "a blank reviewer" else 7}
    path = _write(tmp_path / "partial-validation.json", record)
    gates = _phase89(tmp_path, config, review_record=path)
    result = _run(retention, bq_client, config, manifest, tmp_path, monkeypatch, **gates)
    _refused(result, "not phase 85's validation")


def _review_rewritten(tmp_path):
    """Phase 85's validation, its sha256, and then the same values written
    again in other bytes: a complete GO of the same image that passes every
    field check, as a writer with access to phase 89's private copy leaves it."""
    path = _review(tmp_path)
    kept = _sha256(path)
    Path(path).write_text(json.dumps(json.loads(Path(path).read_text()), indent=1))
    assert _sha256(path) != kept
    return path, kept


def test_a_live_apply_refuses_review_bytes_of_another_sha256_than_the_one_phase_89_passes(
    retention, config, manifest, bq_client, tmp_path, monkeypatch,
):
    path, kept = _review_rewritten(tmp_path)
    for sha256 in (kept, ""):
        bq_client.queries.clear()
        gates = _phase89(tmp_path, config, review_record=path, review_record_sha256=sha256)
        result = _run(retention, bq_client, config, manifest, tmp_path, monkeypatch, **gates)
        _refused(result, "sha256 differs")


def test_a_live_apply_refuses_a_review_record_that_is_a_link(
    retention, config, manifest, bq_client, tmp_path, monkeypatch,
):
    # The link names a copy of phase 85's own bytes, so only the link differs;
    # it refuses with the sha256 and without it.
    original = Path(_review(tmp_path))
    copy = tmp_path / "replaced-validation.json"
    copy.write_bytes(original.read_bytes())
    link = tmp_path / "linked-validation.json"
    link.symlink_to(copy)
    for sha256 in (_sha256(copy), None):
        bq_client.queries.clear()
        gates = _phase89(tmp_path, config, review_record=str(link), review_record_sha256=sha256)
        result = _run(retention, bq_client, config, manifest, tmp_path, monkeypatch, **gates)
        _refused(result, "is a link")


def test_a_live_apply_with_the_review_sha256_applies_and_one_without_keeps_the_field_checks(
    retention, config, manifest, bq_client, tmp_path, monkeypatch,
):
    # The sha256 of the bytes it reads applies; a caller that passes none is
    # checked on the record's fields alone, as before.
    path = _review(tmp_path)
    gates = _phase89(tmp_path, config, review_record=path, review_record_sha256=_sha256(path))
    error, alters, record = _run(retention, bq_client, config, manifest, tmp_path, monkeypatch, **gates)
    assert error is None and len(alters) == 1
    record.unlink()
    bq_client.queries.clear()
    path, _ = _review_rewritten(tmp_path)
    gates = _phase89(tmp_path, config, review_record=path)
    error, alters, record = _run(retention, bq_client, config, manifest, tmp_path, monkeypatch, **gates)
    assert error is None and len(alters) == 1


def test_a_live_apply_refuses_while_a_live_lease_is_held(
    retention, config, manifest, bq_client, tmp_path, monkeypatch,
):
    held = _lease(datetime.now(timezone.utc) + timedelta(hours=1))
    gates = _phase89(tmp_path, config, storage_client=held)
    result = _run(retention, bq_client, config, manifest, tmp_path, monkeypatch, **gates)
    _refused(result, "live lease held by run nightly-fixture")


@pytest.mark.parametrize("case", ["unreadable body", "no lease reader"])
def test_a_live_apply_refuses_when_the_lease_cannot_be_read(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, case,
):
    if case == "no lease reader":
        storage = None
    else:
        storage = FakeStorageClient({"lease.json": {"data": "{}", "generation": 1}})
    gates = _phase89(tmp_path, config, storage_client=storage)
    result = _run(retention, bq_client, config, manifest, tmp_path, monkeypatch, **gates)
    _refused(result, "lease")


def test_an_expired_lease_does_not_block(
    retention, config, manifest, bq_client, tmp_path, monkeypatch,
):
    expired = _lease(datetime.now(timezone.utc) - timedelta(minutes=1))
    gates = _phase89(tmp_path, config, storage_client=expired)
    error, alters, _ = _run(
        retention, bq_client, config, manifest, tmp_path, monkeypatch, **gates,
    )
    assert error is None and len(alters) == 1


@pytest.mark.parametrize("body", [
    {},
    {"run_id": ""},
    {"run_id": None},
], ids=["no run id", "empty run id", "null run id"])
def test_a_live_apply_refuses_an_unexpired_lease_that_names_no_run(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, body,
):
    """The ladder refuses any unexpired lease; so does the apply, whether or
    not the lease names the run that holds it."""
    lease = {**body, "expires_at": (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()}
    storage = FakeStorageClient({"lease.json": {"data": json.dumps(lease), "generation": 3}})
    gates = _phase89(tmp_path, config, storage_client=storage)
    result = _run(retention, bq_client, config, manifest, tmp_path, monkeypatch, **gates)
    _refused(result, "cannot prove the pipeline lease is free")


# --- The operator and the idle ladder, at the moment of mutation -----------

ROUTES = ("phase 89", "phase 68 clearing")


def _live_apply(route, retention, config, manifest, bq_client, tmp_path, monkeypatch):
    """A live apply on ``route`` with every evidence file valid."""
    if route == "phase 89":
        return _run(
            retention, bq_client, config, manifest, tmp_path, monkeypatch,
            **_phase89(tmp_path, config),
        )
    incremental = replace(config, storage="incremental")
    return _run(
        retention, bq_client, incremental, manifest, tmp_path, monkeypatch,
        digest=IMAGE, clearing_migration_record=_migration(tmp_path, retention),
        storage_client=FakeStorageClient(),
    )


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("state", ["ENABLED", "UPDATE_FAILED"])
def test_a_live_apply_refuses_unless_the_scheduler_is_paused(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, operator, route, state,
):
    """A free lease does not stop the nightly trigger; only a PAUSED job does."""
    operator.session.scheduler = scheduler_answer(state)
    result = _live_apply(route, retention, config, manifest, bq_client, tmp_path, monkeypatch)
    _refused(result, f"requires a PAUSED Scheduler; pmax-pack-daily is {state}")
    url = operator.session.gets[0][0]
    assert url == ("https://cloudscheduler.googleapis.com/v1/projects/fixture-project"
                   "/locations/europe-west1/jobs/pmax-pack-daily")


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("answer", [
    ConnectionError("fixture network down"),
    FakeResponse(403, {"error": {"status": "PERMISSION_DENIED"}}),
    FakeResponse(200, ValueError("not JSON")),
    FakeResponse(200, ["PAUSED"]),
    FakeResponse(200, {"name": "pmax-pack-daily"}),
], ids=["read raises", "HTTP 403", "not JSON", "not an object", "no state"])
def test_a_live_apply_refuses_when_the_scheduler_read_fails(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, operator, route, answer,
):
    operator.session.scheduler = answer
    result = _live_apply(route, retention, config, manifest, bq_client, tmp_path, monkeypatch)
    _refused(result, "cannot prove the Scheduler job pmax-pack-daily is PAUSED")


@pytest.mark.parametrize("route", ROUTES)
def test_a_live_apply_refuses_one_execution_without_a_completion_time(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, operator, route,
):
    operator.session.pages = [executions_page("2026-12-06T02:10:00Z", None)]
    result = _live_apply(route, retention, config, manifest, bq_client, tmp_path, monkeypatch)
    _refused(result, "refuses a running execution without a completion time")


@pytest.mark.parametrize("route", ROUTES)
def test_a_live_apply_follows_the_executions_to_a_running_one_on_page_two(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, operator, route,
):
    operator.session.pages = [
        executions_page("2026-12-06T02:10:00Z", "2026-12-05T02:10:00Z", next_page=1),
        executions_page(None),
    ]
    result = _live_apply(route, retention, config, manifest, bq_client, tmp_path, monkeypatch)
    _refused(result, "refuses a running execution without a completion time")
    listed = [params for url, params in operator.session.gets if url.endswith("/executions")]
    assert listed == [{"pageSize": 100}, {"pageSize": 100, "pageToken": "page-1"}]


@pytest.mark.parametrize("pages", [
    [FakeResponse(500, {})],
    [FakeResponse(200, {"executions": {"name": "one"}})],
    [FakeResponse(200, {"executions": ["one"]})],
    [executions_page("yesterday")],
    [FakeResponse(200, {"executions": [{"completionTime": 20261206}]})],
    [executions_page("2026-12-06T02:10:00Z", next_page=1),
     executions_page("2026-12-05T02:10:00Z", next_page=1)],
    [executions_page("2026-12-06T02:10:00Z", next_page=1), ConnectionError("page two lost")],
], ids=["HTTP 500", "not a list", "not an object", "bad time", "time not a string",
        "page token repeats", "page two fails"])
def test_a_live_apply_refuses_an_executions_answer_it_cannot_read(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, operator, pages,
):
    operator.session.pages = pages
    result = _live_apply("phase 89", retention, config, manifest, bq_client, tmp_path, monkeypatch)
    _refused(result, "cannot prove every execution of pmax-pack-daily is complete")


def _refused_before_reads(result, operator, match):
    """Refused at the credential check, before any idle read."""
    _refused(result, match)
    assert "session" not in operator.calls
    assert OFFLINE_ACCESS_VALUE not in str(result[0])
    assert "operator@example.test" not in str(result[0])


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("case", ["service account file", "service account loaded",
                                  "service account principal"])
def test_a_live_apply_refuses_a_service_account_credential(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, operator, route, case,
):
    if case == "service account file":
        operator.adc = {"type": "service_account"}
        operator.write_adc()
        match = "ADC must be a user credential"
    elif case == "service account loaded":
        from google.auth import compute_engine

        operator.credentials = compute_engine.Credentials()
        match = "ADC must be a user credential"
    else:
        operator.tokeninfo = {
            "email": "runtime@fixture-project.iam.gserviceaccount.com", "email_verified": True,
        }
        match = "did not return a verified user principal"
    result = _live_apply(route, retention, config, manifest, bq_client, tmp_path, monkeypatch)
    _refused_before_reads(result, operator, match)


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("adc", [
    {"type": "impersonated_service_account",
     "service_account_impersonation_url": "https://iam.example.test/impersonate"},
    {"type": "authorized_user",
     "service_account_impersonation_url": "https://iam.example.test/impersonate"},
], ids=["impersonated file", "user file with impersonation"])
def test_a_live_apply_refuses_an_impersonated_credential(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, operator, route, adc,
):
    operator.adc = adc
    operator.write_adc()
    result = _live_apply(route, retention, config, manifest, bq_client, tmp_path, monkeypatch)
    _refused_before_reads(result, operator, "ADC must be a user credential")
    assert "tokeninfo" not in operator.calls


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("tokeninfo, match", [
    ({"email": "operator@example.test", "email_verified": "false"},
     "did not return a verified user principal"),
    ({"email_verified": "true"}, "did not return a verified user principal"),
    ({"email": "", "email_verified": True}, "did not return a verified user principal"),
    (ConnectionError("tokeninfo unreachable for " + OFFLINE_ACCESS_VALUE),
     "ADC principal verification failed"),
], ids=["unverified", "no e-mail", "empty e-mail", "tokeninfo unreachable"])
def test_a_live_apply_refuses_without_a_verified_e_mail(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, operator, route,
    tokeninfo, match,
):
    operator.tokeninfo = tokeninfo
    result = _live_apply(route, retention, config, manifest, bq_client, tmp_path, monkeypatch)
    _refused_before_reads(result, operator, match)


def test_a_live_apply_refuses_without_a_credential_file(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, operator,
):
    operator.adc_path.unlink()
    result = _live_apply("phase 89", retention, config, manifest, bq_client, tmp_path, monkeypatch)
    _refused_before_reads(result, operator, "ADC user credential file is missing or invalid")


@pytest.mark.parametrize("route", ROUTES)
def test_a_live_apply_with_every_gate_holding_applies_and_records_them(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, operator, route,
):
    """Two pages of settled executions, a PAUSED job and a verified user."""
    operator.session.pages = [
        executions_page("2026-12-06T02:10:00Z", "2026-12-05T02:10:00.5Z", next_page=1),
        executions_page("2026-12-04T02:10:00+00:00"),
    ]
    error, alters, record = _live_apply(
        route, retention, config, manifest, bq_client, tmp_path, monkeypatch,
    )
    assert error is None
    assert len(alters) == 1
    attempt = json.loads(record.read_text())["attempts"][-1]
    assert (
        attempt.get("operator_principal"), attempt.get("scheduler_state"),
        attempt.get("executions_complete"),
    ) == ("operator@example.test", "PAUSED", 3)
    assert OFFLINE_ACCESS_VALUE not in record.read_text()
    # The reads used the verified credential, billed to the deployment project.
    [used] = operator.session_credentials
    assert used.quota_project_id == "fixture-project"
    assert type(used) is type(operator.credentials) and used is not operator.credentials
    assert operator.session.closed
    assert operator.calls[:3] == ["google.auth.default", "tokeninfo", "session"]


def test_the_operator_check_sends_the_access_value_in_a_form_body_only(
    retention, operator,
):
    """The access value never travels in a URL or a query string, where a
    proxy or a server log would keep it; the request follows no redirect."""
    principal = retention.verify_operator_credentials()
    assert principal.principal == "operator@example.test"
    for request in operator.requests:
        assert OFFLINE_ACCESS_VALUE not in request["url"], "the access value is in the URL"
        assert OFFLINE_ACCESS_VALUE not in json.dumps(request["params"]), (
            "the access value is in the query string")
    assert [(r["method"], r["url"], r["data"], r["allow_redirects"]) for r in operator.requests] == [
        ("POST", "https://oauth2.googleapis.com/tokeninfo", [("access_token", OFFLINE_ACCESS_VALUE)],
         False)]
    assert OFFLINE_ACCESS_VALUE not in repr(principal)


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("status", [301, 302, 307, 308])
def test_a_live_apply_refuses_a_redirect_from_tokeninfo(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, operator, route, status,
):
    """A redirect is never followed and never read as an answer, even one
    whose body looks like a verified user."""
    operator.tokeninfo = FakeResponse(status, {
        "email": "operator@example.test", "email_verified": "true",
        "location": "https://elsewhere.example.test/" + OFFLINE_ACCESS_VALUE,
    })
    result = _live_apply(route, retention, config, manifest, bq_client, tmp_path, monkeypatch)
    _refused_before_reads(result, operator, "ADC principal verification failed")
    text = str(result[0])
    for secret in (OFFLINE_ACCESS_VALUE, "oauth2.googleapis.com", "elsewhere.example.test"):
        assert secret not in text


@pytest.mark.parametrize("route", ROUTES)
def test_the_idle_reads_follow_no_redirect(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, operator, route,
):
    """Every Scheduler and executions read asks requests not to follow a
    redirect, so the operator's credential never goes to another address."""
    operator.session.pages = [
        executions_page("2026-12-06T02:10:00Z", next_page=1),
        executions_page("2026-12-05T02:10:00Z"),
    ]
    error, alters, _ = _live_apply(
        route, retention, config, manifest, bq_client, tmp_path, monkeypatch,
    )
    assert error is None and len(alters) == 1
    assert len(operator.session.gets) == 3
    assert operator.session.redirects == [False, False, False]


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("read", ["scheduler", "executions"])
def test_a_live_apply_refuses_a_redirect_from_an_idle_read(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, operator, route, read,
):
    answer = FakeResponse(302, {"state": "PAUSED", "executions": []})
    if read == "scheduler":
        operator.session.scheduler = answer
        match = "cannot prove the Scheduler job pmax-pack-daily is PAUSED: the read answered HTTP 302"
    else:
        operator.session.pages = [answer]
        match = "the read answered HTTP 302"
    result = _live_apply(route, retention, config, manifest, bq_client, tmp_path, monkeypatch)
    _refused(result, match)


# --- Phase 68: the clearing mode -------------------------------------------


@pytest.fixture
def incremental(config):
    return replace(config, storage="incremental")


def _migration(tmp_path, retention, digest=IMAGE):
    path = tmp_path / "migration-record.json"
    retention.seed_clearing_record(path, digest)
    return str(path)


def test_the_old_free_text_clearing_provenance_is_refused(
    retention, incremental, manifest, bq_client, tmp_path, monkeypatch,
):
    migration = tmp_path / "migration-record.json"
    result = _run(
        retention, bq_client, incremental, manifest, tmp_path, monkeypatch,
        digest=IMAGE, phase_88_record=f"{migration} (pre-88 clearing)", phase_88_record_sha256="0" * 64,
        storage_client=FakeStorageClient(),
    )
    _refused(result, "phase-88 rehearsal record")


def test_the_reviewed_clearing_clears_and_names_its_migration_record(
    retention, incremental, manifest, bq_client, tmp_path, monkeypatch,
):
    migration = _migration(tmp_path, retention)
    error, alters, record = _run(
        retention, bq_client, incremental, manifest, tmp_path, monkeypatch,
        digest=IMAGE, clearing_migration_record=migration,
        storage_client=FakeStorageClient(),
    )
    assert error is None
    assert alters == [f"ALTER TABLE `{MART}` SET OPTIONS (partition_expiration_days = NULL);"]
    saved = json.loads(record.read_text())
    assert saved["clearing_migration_record"] == migration
    assert saved["phase_88_record"] is None
    assert saved["attempts"][-1]["clearing_migration_record"] == migration


def test_the_clearing_can_use_the_migration_record_as_its_retention_record(
    retention, incremental, manifest, bq_client, tmp_path, monkeypatch,
):
    """Phase 68 keeps the clearing's inventory in its migration record."""
    migration = _migration(tmp_path, retention)
    error, alters, _ = _run(
        retention, bq_client, incremental, manifest, tmp_path, monkeypatch,
        digest=IMAGE, clearing_migration_record=migration, record_path=migration,
        storage_client=FakeStorageClient(),
    )
    assert error is None and len(alters) == 1
    saved = json.loads((tmp_path / "migration-record.json").read_text())
    assert saved["migration_reviewed"] is True
    assert saved["clearing_migration_record"] == migration
    assert [row["table"] for row in saved["original_inventory"]] == [MART]


@pytest.mark.parametrize("case", ["another digest", "not reviewed", "no file"])
def test_the_clearing_refuses_a_migration_record_that_is_not_this_reviewed_one(
    retention, incremental, manifest, bq_client, tmp_path, monkeypatch, case,
):
    if case == "another digest":
        migration = _migration(tmp_path, retention, OTHER_IMAGE)
    elif case == "not reviewed":
        migration = _write(tmp_path / "migration-record.json", {
            "digest": IMAGE, "target_dataset": None,
            "original_inventory": [], "attempts": [],
        })
    else:
        migration = str(tmp_path / "migration-record.json")
    result = _run(
        retention, bq_client, incremental, manifest, tmp_path, monkeypatch,
        digest=IMAGE, clearing_migration_record=migration,
        storage_client=FakeStorageClient(),
    )
    _refused(result, "migration record")


def test_the_clearing_never_sets_an_expiration(
    retention, config, incremental, manifest, bq_client, tmp_path, monkeypatch,
):
    migration = _migration(tmp_path, retention)
    # A window configuration would set 91 days: its confirmation is not never.
    result = _run(
        retention, bq_client, config, manifest, tmp_path, monkeypatch,
        digest=IMAGE, clearing_migration_record=migration,
        storage_client=FakeStorageClient(),
    )
    _refused(result, "requires --confirmed never")
    # And should a change ever carry a value, the clearing refuses it.
    setting = retention.RetentionChange(MART, "marts", "date", 30, 91)
    monkeypatch.setattr(retention, "retention_changes", lambda *a, **k: [setting])
    result = _run(
        retention, bq_client, incremental, manifest, tmp_path, monkeypatch,
        digest=IMAGE, clearing_migration_record=migration,
        storage_client=FakeStorageClient(),
    )
    _refused(result, "only clears expirations")


def test_the_clearing_and_the_phase88_path_exclude_each_other(
    retention, incremental, manifest, bq_client, tmp_path, monkeypatch,
):
    migration = _migration(tmp_path, retention)
    result = _run(
        retention, bq_client, incremental, manifest, tmp_path, monkeypatch,
        **_phase89(tmp_path, incremental), clearing_migration_record=migration,
    )
    _refused(result, "either")
    result = _run(
        retention, bq_client, incremental, manifest, tmp_path, monkeypatch,
        digest=IMAGE, clearing_migration_record=migration,
        target_dataset=incremental.datasets.marts_verify,
        phase_88_record=_rehearsal(tmp_path, incremental),
    )
    _refused(result, "live datasets only")


def test_the_clearing_also_refuses_a_live_lease(
    retention, incremental, manifest, bq_client, tmp_path, monkeypatch,
):
    migration = _migration(tmp_path, retention)
    result = _run(
        retention, bq_client, incremental, manifest, tmp_path, monkeypatch,
        digest=IMAGE, clearing_migration_record=migration,
        storage_client=_lease(datetime.now(timezone.utc) + timedelta(hours=1)),
    )
    _refused(result, "live lease")


def test_seeding_the_migration_record_keeps_it_and_refuses_another_digest(
    retention, tmp_path,
):
    path = tmp_path / "migration-record.json"
    path.write_text(json.dumps({
        "digest": IMAGE, "target_dataset": None, "original_inventory": [],
        "attempts": [], "schema_attempts": [{"schema_migrated": True}],
    }))
    retention.seed_clearing_record(path, IMAGE)
    saved = json.loads(path.read_text())
    assert saved["migration_reviewed"] is True
    assert saved["schema_attempts"] == [{"schema_migrated": True}]
    with pytest.raises(ValueError, match="digest mismatch"):
        retention.seed_clearing_record(path, OTHER_IMAGE)
    with pytest.raises(ValueError, match="64 hex"):
        retention.seed_clearing_record(tmp_path / "new.json", "fixture")


# --- The twin under phase 88 keeps its own checks ---------------------------


def test_the_twin_apply_under_phase88_keeps_working_as_before(
    retention, config, manifest, bq_client, tmp_path, monkeypatch, operator,
):
    """An agent's twin apply needs no operator credential and no idle read."""
    operator.session = None
    twin = config.datasets.marts_verify
    table = f"fixture-project.{twin}.mart_performance_campaign"
    live = retention.expected_retention(config, manifest, target_dataset=twin)
    live[table] = 30
    monkeypatch.setattr(retention, "read_table_options", lambda *a, **k: live)
    monkeypatch.setattr(retention, "read_dataset_options", lambda *a, **k: {})
    record = retention.apply_retention(
        bq_client, config, manifest, confirmed="91",
        record_path=tmp_path / "twin-record.json", digest="fixture",
        phase_88_record="rehearsal-evidence.json", run_id="gates-test",
        target_dataset=twin,
    )
    assert record["phase_88_record"] == "rehearsal-evidence.json"
    # Dataset and table options exist only in BigQuery, so the fake client
    # keeps the text of each statement sent and its kind is read from it.
    assert [sql for sql in bq_client.queries if sql.startswith("ALTER")] == [
        f"ALTER TABLE `{table}` SET OPTIONS (partition_expiration_days = 91);"
    ]
    assert operator.calls == []
    assert "operator_principal" not in record["attempts"][-1]


def test_a_twin_record_takes_a_later_longer_list_and_a_live_record_does_not(
    retention, config, manifest, bq_client, tmp_path, monkeypatch,
):
    """The inventory is the scope of a rollback of live tables. The twin is
    rebuilt, and its tables expire after seven days and come back without an
    expiry, so a later rehearsal of the same image can have more to set."""
    monkeypatch.setattr(retention, "read_dataset_options", lambda *a, **k: {})
    twin = config.datasets.marts_verify
    expected = retention.expected_retention(config, manifest, target_dataset=twin)
    first, second = (f"fixture-project.{twin}.{name}" for name in ("mart_cohort_campaign", "mart_performance_campaign"))

    def rehearse(changed):
        live = {**expected, **dict.fromkeys(changed)}
        monkeypatch.setattr(retention, "read_table_options", lambda *a, **k: live)
        return retention.apply_retention(
            bq_client, config, manifest, confirmed="91", record_path=tmp_path / "twin-record.json",
            digest="fixture", phase_88_record="rehearsal-evidence.json", run_id="gates-test", target_dataset=twin)

    rehearse([first])
    record = rehearse([first, second])
    assert sorted(record["attempts"][-1]["tables_altered"]) == [first, second]
    assert [entry["table"] for entry in record["original_inventory"]] == [first]

    live = retention.expected_retention(config, manifest)
    other = "fixture-project.pmax_marts.mart_cohort_campaign"
    record_path = tmp_path / "live-record.json"
    for changed, outcome in (
            ([other], nullcontext()),
            ([other, MART], pytest.raises(ValueError, match=f"changes outside original inventory: {MART}"))):
        options = {**live, **dict.fromkeys(changed)}
        monkeypatch.setattr(retention, "read_table_options", lambda *a, **k: options)
        with outcome:
            retention.apply_retention(
                bq_client, config, manifest, confirmed="91", record_path=record_path, run_id="gates-test",
                **_phase89(tmp_path, config))


def test_the_cli_passes_every_gate_input_to_the_function(
    retention, config, manifest, bq_client, tmp_path, monkeypatch,
):
    """The ladder's flags reach the mutation boundary, the lease reader too."""
    from types import SimpleNamespace

    storage = FakeStorageClient()
    seen = {}

    def apply(*args, **kwargs):
        seen.update(kwargs)
        return {"original_inventory": []}

    monkeypatch.setattr(retention, "apply_retention", apply)
    monkeypatch.setattr(cli, "_load_runtime_dependencies", lambda *a: SimpleNamespace(
        config=config, bq_client=bq_client, storage_client=storage,
    ))
    command = [
        "retention", "--apply", "--confirmed", "91", "--record",
        str(tmp_path / "record.json"), "--digest", IMAGE,
        "--phase-88-record", "rehearsal.json", "--review-record", "review.json",
        "--anchor-rehearsal-required", "1",
    ]
    launch = ["--run-day", RUN_DAY, "--population-run-id", POPULATION_RUN_ID, "--population-t", POPULATION_T]
    assert cli.main(command + launch) == 0
    assert seen["review_record"] == "review.json"
    assert seen["anchor_required"] is True
    assert seen["storage_client"] is storage
    assert seen["clearing_migration_record"] is None
    assert (seen["run_day"], seen["population_run_id"], seen["population_t"]) == (
        RUN_DAY, POPULATION_RUN_ID, POPULATION_T)
    # On an upgrade each of the three is required before the function is called.
    for index in (0, 2, 4):
        seen.clear()
        partial = launch[:index] + launch[index + 2:]
        assert cli.main(command + partial) == 1
        assert seen == {}
        assert cli.main(command + launch[:index] + [launch[index], ""] + launch[index + 2:]) == 1
        assert seen == {}
    # A first install passes none of the population values.
    first = command[:-1] + ["0", "--run-day", RUN_DAY]
    assert cli.main(first) == 0
    assert (seen["anchor_required"], seen["population_run_id"], seen["population_t"]) == (False, None, None)
