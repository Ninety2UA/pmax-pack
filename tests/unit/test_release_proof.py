"""deploy/lib/release_proof.py: the job-history read and the cap test of phase 68,
and the ledger reads that bind a run to the execution the ladder started.

The phase runs them through deploy/phases/release-proof.sh; the order of the
steps on the ladder and their stops run on the fakes of the plan harness
(deploy/tests/test_deploy_plan.sh). Here each reading is told apart on a
client that bills as on-demand BigQuery does: 10 MiB for every table a
statement reads, refused before it runs above the cap.

Phase 70 and phase 88 give each execution they start a tag that ends its run
id. The reads that take a run by its tag run here in DuckDB on a ledger that
also holds a run started by hand, which ends later.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
from types import SimpleNamespace

from google.api_core.exceptions import BadRequest, Forbidden, InternalServerError
import pytest

PRODUCT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "deploy" / "tests"))
from history_commits import V210_COMMIT, V220_COMMIT, archive, commit_present, show  # noqa: E402
sys.path.insert(0, str(PRODUCT / "deploy/lib"))
import release_proof  # noqa: E402

MIB10 = 10 * 1024 * 1024
LABELS = {"app": "pmax", "env": "prod", "run_id": "ladder-68-2026-09-18", "stage": "ladder-68"}


class Client:
    """Bills each SELECT 10 MiB per table; a script's cap holds per statement
    unless ``per_script``. ``fail`` maps a step to an error it raises."""

    def __init__(self, per_script=False, single_runs=False, fail=None):
        self.per_script, self.single_runs, self.fail = per_script, single_runs, fail or {}
        self.sent = []

    def query(self, sql, job_config=None):
        self.sent.append((sql, job_config.maximum_bytes_billed, job_config.use_query_cache, job_config.labels))
        for marker, error in self.fail.items():
            if marker in sql:
                raise error
        selects = [part for part in sql.split(";") if part.strip().startswith("SELECT SUM")]
        bills = [MIB10 * len(re.findall(r"FROM `", part)) for part in selects]
        cap = job_config.maximum_bytes_billed
        if len(bills) == 1 and bills[0] > cap and not self.single_runs:
            raise BadRequest(f"Query exceeded limit for bytes billed: {cap}. {bills[0]} or higher required.",
                             errors=[{"reason": "bytesBilledLimitExceeded"}])
        if len(bills) > 1 and (sum(bills) if self.per_script else max(bills)) > cap:
            raise BadRequest("Query exceeded limit for bytes billed", errors=[{"reason": "bytesBilledLimitExceeded"}])
        return SimpleNamespace(result=lambda: [{"job_id": "x"}])


def test_the_job_history_view_has_the_project_and_the_region_in_front():
    assert release_proof.job_history_sql("p", "EU") == (
        "SELECT job_id FROM `p`.`region-eu`.INFORMATION_SCHEMA.JOBS "
        "WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY) LIMIT 1")
    assert "`p`.`region-us-east4`.INFORMATION_SCHEMA.JOBS" in release_proof.job_history_sql("p", "us-east4")


def test_a_refused_job_history_read_stops_and_names_the_permission():
    client = Client(fail={"INFORMATION_SCHEMA.JOBS": Forbidden("Access Denied")})
    with pytest.raises(release_proof.ProofStop, match="bigquery.jobs.listAll"):
        release_proof.read_job_history(client, "p", "EU", LABELS)
    client = Client(fail={"INFORMATION_SCHEMA.JOBS": InternalServerError("backend")})
    with pytest.raises(release_proof.ProofStop, match="the job history read failed"):
        release_proof.read_job_history(client, "p", "EU", LABELS)
    assert release_proof.read_job_history(Client(), "p", "EU", LABELS) == 1


# BigQuery's estimate for a one-row read of the job history on 2026-12-16,
# refused under 1 GiB though the read bills about 20 MiB.
ESTIMATE_REFUSED = "Query exceeded limit for bytes billed: 1073741824. 1265631232 or higher required."


def test_the_job_history_is_read_under_its_own_cap_of_10_gib():
    # BigQuery refuses a read of INFORMATION_SCHEMA.JOBS on its estimate, which
    # grows with the project's jobs over the day: a launch saw 20 MiB billed,
    # then a refusal under 1 GiB for an estimate of 1.18 GiB. Every read of the
    # view takes 10 GiB; the reads of real tables keep 1 GiB.
    client = Client()
    release_proof.read_job_history(client, "p", "EU", LABELS)
    [(sql, cap, _cache, _labels)] = client.sent
    assert "INFORMATION_SCHEMA.JOBS" in sql
    assert cap == release_proof.JOBS_READ_CAP == 10737418240
    assert release_proof.POPULATION_READ_CAP == 1073741824 < release_proof.JOBS_READ_CAP


def test_a_job_history_read_refused_for_its_bytes_names_the_estimate_and_the_cap():
    client = Client(fail={"INFORMATION_SCHEMA.JOBS": BadRequest(
        ESTIMATE_REFUSED, errors=[{"reason": "bytesBilledLimitExceeded"}])})
    with pytest.raises(release_proof.ProofStop) as stopped:
        release_proof.read_job_history(client, "p", "EU", LABELS)
    assert str(stopped.value).startswith("the job history read was refused for its bytes: BigQuery estimated "
                                         "1265631232 bytes for INFORMATION_SCHEMA.JOBS, above the cap of 1073741824")
    assert "bigquery.jobs.listAll" not in str(stopped.value)
    assert release_proof.job_history_refusal("backend error") is None


def test_every_read_of_the_job_history_takes_its_cap_and_every_other_read_keeps_1_gib(monkeypatch):
    # Phase 75 reads through _bq_query, phase 88 through _twin_read, the
    # re-checks through _bq_read: the cap goes with what the statement reads.
    def cap(command):
        [flag] = [arg for arg in command if arg.startswith("--maximum_bytes_billed=")]
        return int(flag.split("=", 1)[1])
    day = date(2026, 9, 18)
    twin = release_proof.Twin("p", "EU", "prod", "ladder-88")
    jobs = release_proof.population_jobs_sql("p", "EU")
    for command in (release_proof._bq_query(config(), day, jobs), release_proof._twin_read(twin, jobs),
                    release_proof._bq_read("p", "EU", "prod", "r", "ladder-89", jobs),
                    release_proof.job_history_command("p", "EU", "prod", "r")):
        assert cap(command) == release_proof.JOBS_READ_CAP
    for sql in (release_proof.stages_sql("p", "ops"), release_proof.clock_sql(),
                release_proof.winner_sql("p", "ops"), release_proof.table_rows_sql("p", "rep", ("a",))):
        assert cap(release_proof._bq_query(config(), day, sql)) == release_proof.POPULATION_READ_CAP
        assert cap(release_proof._twin_read(twin, sql)) == release_proof.POPULATION_READ_CAP
    # A failed read of the view names BigQuery's estimate and the cap.
    monkeypatch.setattr(release_proof.subprocess, "run", lambda command, **kwargs: subprocess.CompletedProcess(
        command, 1, "", "BigQuery error in query operation: Error processing job 'p:bqjob_1': " + ESTIMATE_REFUSED))
    with pytest.raises(release_proof.ProofStop, match="BigQuery estimated 1265631232 bytes for "
                                                      "INFORMATION_SCHEMA.JOBS, above the cap of 1073741824"):
        release_proof.run_command(release_proof._twin_read(twin, jobs))
    with pytest.raises(release_proof.ProofStop, match="failed \\(exit 1\\)"):
        release_proof.run_command(release_proof._twin_read(twin, release_proof.stages_sql("p", "ops")))


def test_the_caps_lie_where_the_test_can_tell_the_readings_apart():
    assert release_proof.SINGLE_CAP < MIB10 < release_proof.SCRIPT_CAP < 2 * MIB10


@pytest.mark.parametrize("per_script, reading", [(False, "per statement"), (True, "per script")])
def test_the_cap_test_reads_how_a_cap_applies_and_drops_its_tables(per_script, reading):
    client = Client(per_script=per_script)
    assert release_proof.cap_test(client, "p", "pmax_parity_scratch", LABELS) == reading
    sent = [(sql.split()[0], cap, cache) for sql, cap, cache, _ in client.sent]
    assert sent == [("CREATE", release_proof.READ_CAP, True), ("SELECT", release_proof.SINGLE_CAP, False),
                    ("SELECT", release_proof.SCRIPT_CAP, False), ("DROP", release_proof.READ_CAP, True)]
    assert all(labels == LABELS for *_, labels in client.sent)
    # Every table it makes or reads is in the scratch dataset.
    for sql, *_ in client.sent:
        assert set(re.findall(r"`([^`.]+\.[^`.]+)\.", sql)) == {"p.pmax_parity_scratch"}


@pytest.mark.parametrize("client, needle", [
    (Client(single_runs=True), "ran under a cap of"),
    (Client(fail={"SELECT SUM(x) AS total FROM `p.s.pmax_cap_test_a`": InternalServerError("x")}),
     "failed for another reason"),
])
def test_a_cap_test_that_cannot_tell_stops_and_still_drops(client, needle):
    with pytest.raises(release_proof.ProofStop, match="the cap test cannot tell"):
        try:
            release_proof.cap_test(client, "p", "s", LABELS)
        except release_proof.ProofStop as exc:
            assert needle in str(exc)
            raise
    assert client.sent[-1][0].startswith("DROP TABLE IF EXISTS")


def test_a_script_that_fails_for_another_reason_cannot_tell():
    class ScriptFails(Client):
        def query(self, sql, job_config=None):
            if sql.count("SELECT SUM") == 2:
                self.sent.append((sql, job_config.maximum_bytes_billed, job_config.use_query_cache, job_config.labels))
                raise InternalServerError("backend")
            return super().query(sql, job_config)
    client = ScriptFails()
    with pytest.raises(release_proof.ProofStop, match="the script of two statements failed"):
        release_proof.cap_test(client, "p", "s", LABELS)
    assert client.sent[-1][0].startswith("DROP TABLE IF EXISTS")


def test_a_refusal_for_bytes_is_told_by_its_reason_or_its_words():
    assert release_proof.bytes_refused(BadRequest("x", errors=[{"reason": "bytesBilledLimitExceeded"}]))
    assert release_proof.bytes_refused(BadRequest("Query exceeded limit for bytes billed: 1. 2 or higher required."))
    assert not release_proof.bytes_refused(BadRequest("Syntax error"))


def config():
    return SimpleNamespace(env="prod", deployment=SimpleNamespace(project="p", bigquery_location="EU"),
                           datasets=SimpleNamespace(parity_scratch="pmax_parity_scratch"))


def test_plan_mode_prints_every_step_and_reads_nothing(tmp_path, capsys):
    image = "r/p@sha256:" + "c" * 64
    assert release_proof.before_migration(config(), day=date(2026, 9, 18), image=image, records=tmp_path,
                                          plan=True, client=object()) is None
    out = capsys.readouterr().out
    for text in ("PLAN  JOB HISTORY  ", "PLAN  CAP TEST  two small tables", "under a cap of 5242880",
                 "under a cap of 15728640", f"cap-test-sha256-{'c' * 64}.json"):
        assert text in out
    assert list(tmp_path.iterdir()) == []


def test_phase00_reads_the_job_history_as_phase_68_does_and_tells_a_refusal_from_a_failure(tmp_path, capsys):
    # Phase 00 of an upgrade: the characterization list, then phase 68's read
    # of one row of the job history, sent with bq as the operator.
    (tmp_path / release_proof.CHARACTERIZATION_LIST).write_text("{}")
    sent = []

    def answer(code, stdout="", stderr=""):
        def run(command, **kwargs):
            sent.append(command)
            return subprocess.CompletedProcess(command, code, stdout, stderr)
        return run

    day = date(2026, 9, 18)
    release_proof.before_any_write(config(), day=day, records=tmp_path, plan=False,
                                   run=answer(0, '[{"job_id": "fixture-job"}]'))
    [command] = sent
    assert command[:3] == ["env", "CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT=", "bq"]
    assert command[-1] == release_proof.job_history_sql("p", "EU")
    for flag in ("--max_rows=1", f"--maximum_bytes_billed={release_proof.JOBS_READ_CAP}", "--label=stage:ladder-00",
                 "--label=run_id:ladder-00-2026-09-18", "--project_id=p", "--location=EU"):
        assert flag in command
    assert "JOB HISTORY  readable as the operator (1 row)" in capsys.readouterr().out
    refused = "BigQuery error in query operation: Access Denied: Project p: User does not have bigquery.jobs.listAll"
    with pytest.raises(release_proof.ProofStop, match="was refused; the operator needs bigquery.jobs.listAll"):
        release_proof.before_any_write(config(), day=day, records=tmp_path, plan=False, run=answer(1, refused))
    with pytest.raises(release_proof.ProofStop, match="BigQuery estimated 1265631232 bytes for INFORMATION_SCHEMA.JOBS, "
                                                      "above the cap of 1073741824"):
        release_proof.before_any_write(config(), day=day, records=tmp_path, plan=False,
                                       run=answer(1, "Error in query string: " + ESTIMATE_REFUSED))
    with pytest.raises(release_proof.ProofStop, match=r"read failed \(exit 2\): connection reset"):
        release_proof.before_any_write(config(), day=day, records=tmp_path, plan=False,
                                       run=answer(2, stderr="connection reset"))
    with pytest.raises(release_proof.ProofStop, match="the job history read is not JSON"):
        release_proof.before_any_write(config(), day=day, records=tmp_path, plan=False, run=answer(0, "rows"))
    # A plan prints the read and sends nothing; the list is read all the same.
    sent.clear()
    release_proof.before_any_write(config(), day=day, records=tmp_path, plan=True, run=answer(0))
    assert sent == []
    assert "PLAN  env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= bq " in capsys.readouterr().out
    (tmp_path / release_proof.CHARACTERIZATION_LIST).unlink()
    with pytest.raises(release_proof.ProofStop, match="source characterization list .* is missing"):
        release_proof.before_any_write(config(), day=day, records=tmp_path, plan=True, run=answer(0))
    assert sent == []


def test_a_launch_records_and_prints_either_reading_and_goes_on(tmp_path, capsys):
    # This release judges every script on its total, which a cap holds
    # whether BigQuery applies it to the whole script or to each statement:
    # both readings pass, and the launch records and prints which it read.
    image = "r/p@sha256:" + "c" * 64
    for per_script, reading in ((True, "per script"), (False, "per statement")):
        client = Client(per_script=per_script)
        assert release_proof.before_migration(config(), day=date(2026, 9, 18), image=image,
                                              records=tmp_path, plan=False, client=client) == reading
        record = json.loads((tmp_path / f"cap-test-sha256-{'c' * 64}.json").read_text())
        assert (record["image_digest"], record["run_day"], record["reading"]) == (image, "2026-09-18", reading)
        out = capsys.readouterr().out
        assert f"CAP TEST  reading: a byte cap applies {reading}" in out
        assert "judged on its total" in out
        assert "replacement candidate" not in out
        assert "INFORMATION_SCHEMA.JOBS" in client.sent[0][0]


# --- runs bound to their executions by a tag -----------------------------------

TAG = "c88-0123456789abcdef"
IMAGE = "r/p@sha256:" + "c" * 64
RUN = "rebuild-2026-09-18-20260918-080000123456-" + TAG
# Started by hand, later than the ladder's run, with no tag of this attempt.
HAND = "rebuild-2026-09-18-20260918-090000123456"


def ledger(runs_rows, stages_rows):
    """A local ledger: the runs and stages tables with the columns the reads use."""
    import duckdb
    from sql.harness import create_table

    connection = duckdb.connect(":memory:")
    create_table(connection, "runs", [("run_id", "VARCHAR"), ("event", "VARCHAR"), ("status", "VARCHAR"),
                                      ("credential_fingerprint", "VARCHAR"), ("report_uri", "VARCHAR"),
                                      ("image_digest", "VARCHAR"), ("mode", "VARCHAR"), ("event_ts", "TIMESTAMP"),
                                      ("as_of_date", "DATE")],
                 [row if len(row) == 9 else (*row, "2026-09-18") for row in runs_rows])
    create_table(connection, "stages", [("run_id", "VARCHAR"), ("stage", "VARCHAR"), ("status", "VARCHAR"),
                                        ("detail", "VARCHAR"), ("event_ts", "TIMESTAMP")], stages_rows)
    return connection


def run_rows(run_id, status="SUCCESS", start="2026-09-18 08:00:00", end="2026-09-18 08:10:00",
             image=IMAGE, mode="rebuild"):
    """A run's STARTED row, its pipeline exit row and its linked exit row."""
    return [(run_id, "STARTED", None, "fp", None, image, mode, start),
            (run_id, "EXITED", status, "fp", None, image, mode, end),
            (run_id, "EXITED", status, "fp", f"gs://b/{run_id}.md", image, mode, end[:-2] + "01")]


def publish_rows(run_id, status="SUCCESS", at="2026-09-18 08:05:00"):
    return [(run_id, "publish", "STARTED", None, at), (run_id, "publish", status, None, at[:-2] + "30")]


def candidate_read(connection, tag=TAG):
    from sql.harness import run

    return run(connection, release_proof.candidate_rebuild_sql("p", "pmax_ops"),
               {"run_tag": tag, "started_at": "2026-09-18T08:00:00Z"})


def test_the_candidate_rebuild_read_takes_its_tagged_run_and_not_a_later_one_by_hand():
    connection = ledger(run_rows(RUN) + run_rows(HAND, start="2026-09-18 09:00:00", end="2026-09-18 09:10:00"),
                        publish_rows(RUN) + publish_rows(HAND, at="2026-09-18 09:05:00"))
    rows = candidate_read(connection)
    assert rows == [{"run_id": RUN, "status": "SUCCESS", "image_digest": IMAGE, "mode": "rebuild",
                     "as_of": "2026-09-18", "publish_status": "SUCCESS"}]
    assert release_proof.check_candidate_rebuild(rows, image=IMAGE, tag=TAG, day=DAY) == RUN
    # A tag the ledger does not hold finds nothing, so no other run stands in.
    assert candidate_read(connection, "c88-ffffffffffffffff") == []


def test_the_candidate_rebuild_read_gives_a_skipped_run_without_a_publish():
    connection = ledger(run_rows(RUN, status="SKIPPED"), [])
    [row] = candidate_read(connection)
    assert (row["status"], row["publish_status"]) == ("SKIPPED", None)
    with pytest.raises(release_proof.ProofStop, match="ended 'SKIPPED', not SUCCESS"):
        release_proof.check_candidate_rebuild([row], image=IMAGE, tag=TAG, day=DAY)


def test_two_runs_with_the_tag_give_two_rows_and_are_refused():
    other = "rebuild-2026-09-18-20260918-083000123456-" + TAG
    connection = ledger(run_rows(RUN) + run_rows(other), publish_rows(RUN) + publish_rows(other))
    rows = candidate_read(connection)
    assert len(rows) == 2
    with pytest.raises(release_proof.ProofStop, match="the ledger holds 2 runs tagged"):
        release_proof.check_candidate_rebuild(rows, image=IMAGE, tag=TAG, day=DAY)


@pytest.mark.parametrize("change, needle", [
    ({"status": "FAILED"}, "ended 'FAILED', not SUCCESS"),
    ({"image_digest": "r/p@sha256:" + "a" * 64}, "ran the image"),
    ({"publish_status": "FAILED"}, "has the publish result 'FAILED'"),
    ({"publish_status": None}, "has the publish result None"),
    ({"mode": "run"}, "is a 'run' run, not a rebuild"),
    ({"run_id": HAND}, "does not carry the tag"),
])
def test_a_candidate_rebuild_row_that_is_not_a_published_success_of_the_candidate_is_refused(change, needle):
    row = {"run_id": RUN, "status": "SUCCESS", "image_digest": IMAGE, "mode": "rebuild", "publish_status": "SUCCESS"}
    with pytest.raises(release_proof.ProofStop, match=re.escape(needle)):
        release_proof.check_candidate_rebuild([{**row, **change}], image=IMAGE, tag=TAG, day=DAY)


def test_no_row_or_a_tag_that_does_not_survive_the_run_id_is_refused():
    with pytest.raises(release_proof.ProofStop, match="the ledger holds 0 runs tagged"):
        release_proof.check_candidate_rebuild([], image=IMAGE, tag=TAG, day=DAY)
    with pytest.raises(release_proof.ProofStop, match="does not survive the run id"):
        release_proof.check_candidate_rebuild([], image=IMAGE, tag="c88-" + "a" * 19, day=DAY)
    with pytest.raises(release_proof.ProofStop, match="not a list of rows"):
        release_proof.check_candidate_rebuild({"run_id": RUN}, image=IMAGE, tag=TAG, day=DAY)


@pytest.mark.parametrize("run_id", [
    # The same tag on a rebuild of another day, as one started by hand with it.
    "rebuild-2026-09-17-20260918-080000123456-" + TAG,
    # The same tag on a run, or on an id of another shape.
    "run-2026-09-18-20260918-080000123456-" + TAG,
    "rebuild-2026-09-18-" + TAG,
    "x-rebuild-2026-09-18-20260918-080000123456-" + TAG,
])
def test_a_tagged_run_id_that_is_not_a_rebuild_of_the_run_day_is_refused(run_id):
    row = {"run_id": run_id, "status": "SUCCESS", "image_digest": IMAGE, "mode": "rebuild",
           "as_of": "2026-09-18", "publish_status": "SUCCESS"}
    with pytest.raises(release_proof.ProofStop, match="is not the rebuild of 2026-09-18 that the twin rebuild"):
        release_proof.check_candidate_rebuild([row], image=IMAGE, tag=TAG, day=DAY)
    dry = {**row, "run_id": run_id.replace(TAG, DRY_TAG)}
    with pytest.raises(release_proof.ProofStop, match="is not the rebuild of 2026-09-18 that the dry run"):
        release_proof.check_dry_run([dry], image=IMAGE, tag=DRY_TAG, day=DAY)
    # The run of the day itself passes.
    assert release_proof.check_candidate_rebuild([{**row, "run_id": RUN}], image=IMAGE, tag=TAG, day=DAY) == RUN


def test_the_command_line_refuses_a_candidate_rebuild_of_another_day(capsys):
    row = {"run_id": RUN, "status": "SUCCESS", "image_digest": IMAGE, "mode": "rebuild", "publish_status": "SUCCESS"}
    command = ["candidate-rebuild-check", "--rows", json.dumps([row]), "--image", IMAGE, "--tag", TAG, "--run-day"]
    assert release_proof.main([*command, "2026-09-19"]) == 1
    assert "is not the rebuild of 2026-09-19" in capsys.readouterr().err
    assert release_proof.main([*command, "2026-09-18"]) == 0


DRY = "rebuild-2026-09-18-20260918-065000123456-d88-0123456789abcdef"
DRY_TAG = "d88-0123456789abcdef"


def test_the_dry_run_read_takes_its_tagged_run_and_needs_a_success_of_the_run_day():
    connection = ledger(run_rows(DRY) + run_rows(HAND, start="2026-09-18 09:00:00", end="2026-09-18 09:10:00"), [])
    rows = candidate_read(connection, DRY_TAG)
    assert [(row["run_id"], row["status"], row["mode"], row["as_of"]) for row in rows] == [
        (DRY, "SUCCESS", "rebuild", "2026-09-18")]
    assert release_proof.check_dry_run(rows, image=IMAGE, tag=DRY_TAG, day=DAY) == DRY
    # A dry run that found the lease held: its execution exited 0.
    skipped = candidate_read(ledger(run_rows(DRY, status="SKIPPED"), []), DRY_TAG)
    with pytest.raises(release_proof.ProofStop, match="ended 'SKIPPED', not SUCCESS"):
        release_proof.check_dry_run(skipped, image=IMAGE, tag=DRY_TAG, day=DAY)


@pytest.mark.parametrize("change, needle", [
    ({"status": "FAILED"}, "ended 'FAILED', not SUCCESS"),
    ({"mode": "run"}, "is a 'run' run, not a rebuild"),
    ({"as_of": "2026-09-17"}, "has the as_of '2026-09-17', not the run day 2026-09-18"),
    ({"as_of": None}, "has the as_of None"),
    ({"image_digest": "r/p@sha256:" + "a" * 64}, "ran the image"),
    ({"run_id": HAND}, "does not carry the tag"),
])
def test_a_dry_run_row_that_is_not_a_success_of_the_run_day_is_refused(change, needle):
    row = {"run_id": DRY, "status": "SUCCESS", "image_digest": IMAGE, "mode": "rebuild", "as_of": "2026-09-18",
           "publish_status": None}
    with pytest.raises(release_proof.ProofStop, match=re.escape(needle)):
        release_proof.check_dry_run([{**row, **change}], image=IMAGE, tag=DRY_TAG, day=DAY)
    with pytest.raises(release_proof.ProofStop, match="the ledger holds 2 runs tagged"):
        release_proof.check_dry_run([row, row], image=IMAGE, tag=DRY_TAG, day=DAY)


def test_the_dry_run_command_line_prints_the_run_or_why_it_stops(capsys):
    row = {"run_id": DRY, "status": "SUCCESS", "image_digest": IMAGE, "mode": "rebuild", "as_of": "2026-09-18"}
    command = ["dry-run-check", "--image", IMAGE, "--tag", DRY_TAG, "--run-day", "2026-09-18", "--rows"]
    assert release_proof.main([*command, json.dumps([row])]) == 0
    assert capsys.readouterr().out == DRY + "\n"
    assert release_proof.main([*command, json.dumps([{**row, "status": "SKIPPED"}])]) == 1
    assert "phase 88: the dry run " + DRY + " ended 'SKIPPED'" in capsys.readouterr().err
    for blank in ("", " "):
        assert release_proof.main([*command, blank]) == 1
        assert "phase 88: the dry run's ledger read is not JSON" in capsys.readouterr().err


def test_the_command_line_prints_the_run_or_why_it_stops(capsys):
    row = {"run_id": RUN, "status": "SUCCESS", "image_digest": IMAGE, "mode": "rebuild", "publish_status": "SUCCESS"}
    assert release_proof.main(["candidate-rebuild-check", "--rows", json.dumps([row]), "--image", IMAGE,
                               "--tag", TAG, "--run-day", "2026-09-18"]) == 0
    assert capsys.readouterr().out == RUN + "\n"
    assert release_proof.main(["candidate-rebuild-check", "--rows", json.dumps([{**row, "status": "SKIPPED"}]),
                               "--image", IMAGE, "--tag", TAG, "--run-day", "2026-09-18"]) == 1
    assert "phase 88: the candidate's twin rebuild" in capsys.readouterr().err
    assert release_proof.main(["candidate-rebuild-sql", "--project", "p", "--ops", "pmax_ops"]) == 0
    assert "`p.pmax_ops.runs`" in capsys.readouterr().out


@pytest.mark.parametrize("command", ["run", "rebuild"])
def test_a_ladder_tag_ends_the_run_id_whole_and_is_a_valid_label(command, monkeypatch):
    # The job names its run <command>-<as_of>-<UTC stamp>-<tag> (cli.py _run_id)
    # and its BigQuery jobs carry the run id as a label value.
    from pmax_pack.cli import _run_id
    from pmax_pack.labels import label_value

    for tag in ("p70-0123456789abcdef", "d88-0123456789abcdef", "c88-0123456789abcdef", "a88-0123456789abcdef",
                "p70-plan-attempt"):
        monkeypatch.setenv("PMAX_RUN_ID", tag)
        run_id = _run_id(argparse.Namespace(command=command), date(2026, 9, 18))
        assert run_id.endswith("-" + tag) and len(run_id) <= 63
        assert label_value(run_id) == run_id
        assert release_proof.RUN_TAG.fullmatch(tag)


def phase70_sql(mode):
    """Phase 70's ledger read for one mode, rendered by the phase's own function."""
    phase = PRODUCT / "deploy/phases/70-first-run.sh"
    script = ('BT=$\'\\x60\'; eval "$(sed -n \'/^build_run_evidence_sql() {/,/^}/p\' "$1")"; '
              'EXECUTION_MODE="$2" PROJECT=p DATASET_OPS=pmax_ops; build_run_evidence_sql; '
              'printf %s "$RUN_EVIDENCE_SQL"')
    return subprocess.run(["bash", "-c", script, "bash", str(phase), mode], check=True, capture_output=True,
                          text=True).stdout


@pytest.mark.parametrize("mode", ["rebuild", "run"])
def test_phase70_reads_the_run_of_its_own_tag_not_a_later_one_started_by_hand(mode):
    from sql.harness import run

    tag = "p70-0123456789abcdef"
    own = f"{mode}-2026-09-18-20260918-080000123456-{tag}"
    hand = f"{mode}-2026-09-18-20260918-090000123456"
    connection = ledger(run_rows(own, mode=mode) + run_rows(hand, mode=mode, start="2026-09-18 09:00:00",
                                                             end="2026-09-18 09:10:00"),
                        publish_rows(own) + publish_rows(hand, at="2026-09-18 09:05:00")
                        + [(name, "backfill", "SUCCESS", '{"pending_after": 0}', "2026-09-18 08:06:00")
                           for name in (own, hand)])
    sql = phase70_sql(mode)
    rows = run(connection, sql, {"run_tag": tag, "started_at": "2026-09-18T07:59:00Z"})
    assert [row["run_id"] for row in rows] == [own]
    assert rows[0]["report_uri"] == f"gs://b/{own}.md"
    assert rows[0]["started_at"] == "2026-09-18T08:00:00Z"
    # Without its tag the read would have taken the newest run, the one by hand.
    untagged = sql.replace(" AND ENDS_WITH(run_id, CONCAT('-', @run_tag))", "").replace(
        "ROW_NUMBER() OVER (PARTITION BY run_id ORDER BY event_ts DESC) = 1), stage_evidence",
        "ROW_NUMBER() OVER (ORDER BY event_ts DESC) = 1), stage_evidence")
    assert untagged != sql
    assert [row["run_id"] for row in run(connection, untagged, {"started_at": "2026-09-18T07:59:00Z"})] == [hand]


@pytest.mark.parametrize("mode", ["rebuild", "run"])
def test_phase70_finds_its_run_when_the_operators_clock_runs_ahead_of_the_jobs(mode):
    from sql.harness import run

    # The operator's clock recorded 08:00:30; the job's clock wrote all its
    # rows before that, from 07:59:40 to 08:00:01.
    tag = "p70-0123456789abcdef"
    own = f"{mode}-2026-09-18-20260918-075940123456-{tag}"
    connection = ledger(run_rows(own, mode=mode, start="2026-09-18 07:59:40", end="2026-09-18 08:00:00"),
                        publish_rows(own, at="2026-09-18 07:59:50")
                        + [(own, "backfill", "SUCCESS", '{"pending_after": 0}', "2026-09-18 07:59:50")])
    [row] = run(connection, phase70_sql(mode), {"run_tag": tag, "started_at": "2026-09-18T08:00:30Z"})
    assert (row["run_id"], row["started_at"], row["finished_at"]) == (own, "2026-09-18T07:59:40Z",
                                                                       "2026-09-18T08:00:01Z")
    assert row["publish_status" if mode == "rebuild" else "pending_after"] in ("SUCCESS", "0")


def phase75_lease_sql():
    """Phase 75's count of the drill's runs, rendered by the phase's own printf."""
    phase = PRODUCT / "deploy/phases/75-lease-drill.sh"
    script = ('BT=$\'\\x60\'; eval "$(sed -n \'/^printf -v LEASE_SQL/,/^  \"\\$PROJECT\" /p\' "$1")"; '
              'printf %s "$LEASE_SQL"')
    return subprocess.run(["bash", "-c", script, "bash", str(phase)], check=True, capture_output=True,
                          text=True, env={"PROJECT": "p", "DATASET_OPS": "pmax_ops", "PATH": "/usr/bin:/bin"}).stdout


def test_phase75_finds_the_drill_when_the_operators_clock_runs_ahead_of_the_jobs():
    from sql.harness import create_table, run

    # The drill started at 00:00:30 by the operator's clock; the job wrote the
    # owner's exit at 00:00:20 and the contender's at 00:00:25 by its own.
    owner, contender = "run-2026-09-18-20260918-000000000000-ldo-1", "run-2026-09-18-20260918-000001000000-ldc-1"
    connection = ledger([(owner, "EXITED", "SUCCESS", "fp", None, IMAGE, "run", "2026-09-18 00:00:20"),
                         (contender, "EXITED", "SKIPPED", "fp", None, IMAGE, "run", "2026-09-18 00:00:25")], [])
    create_table(connection, "lease_events", [("run_id", "VARCHAR"), ("event", "VARCHAR"),
                                              ("event_ts", "TIMESTAMP")],
                 [(contender, "SKIPPED", "2026-09-18 00:00:25")])
    params = {"phase_started_at": "2026-09-18T00:00:30Z", "owner_run_id": "ldo-1", "contender_run_id": "ldc-1"}
    sql = phase75_lease_sql()
    assert "`p.pmax_ops.runs`" in sql
    [counts] = run(connection, sql, params)
    assert {key: int(value) for key, value in counts.items()} == {
        "success_runs": 1, "skipped_runs": 1, "failed_runs": 0, "matched_runs": 2}


def test_phase75_winner_read_finds_a_start_before_the_drill_by_the_operators_clock():
    import duckdb
    from sql.harness import create_table, run

    connection = duckdb.connect(":memory:")
    columns = [("run_id", "VARCHAR"), ("event", "VARCHAR"), ("status", "VARCHAR"), ("mode", "VARCHAR"),
               ("image_digest", "VARCHAR"), ("credential_fingerprint", "VARCHAR"), ("report_uri", "VARCHAR"),
               ("as_of_date", "DATE"), ("window_start", "DATE"), ("window_end", "DATE"),
               ("accounts_resolved", "BIGINT[]"), ("event_ts", "TIMESTAMP")]
    owner = "run-2026-09-18-20260918-000000000000-ldo-20260918000000-1"
    run_row = ("run", IMAGE, "fp")
    create_table(connection, "runs", columns, [
        (owner, "STARTED", "RUNNING", *run_row, None, "2026-09-18", "2026-06-20", "2026-09-18", [1], "2026-09-18 00:00:05"),
        (owner, "EXITED", "SUCCESS", *run_row, "gs://b/r.md", "2026-09-18", "2026-06-20", "2026-09-18", [1],
         "2026-09-18 00:20:00")])
    create_table(connection, "stages", [("run_id", "VARCHAR"), ("stage", "VARCHAR"), ("status", "VARCHAR"),
                                        ("event_ts", "TIMESTAMP")], [(owner, "publish", "SUCCESS", "2026-09-18 00:19:00")])
    # The operator's clock read 00:00:30 when the job's read 00:00:00.
    drill = DRILL._replace(phase_started_at="2026-09-18T00:00:30Z")
    [row] = run(connection, release_proof.winner_sql("p", "ops"),
                {"phase_started_at": drill.phase_started_at, "owner_run_id": drill.owner_run_id,
                 "contender_run_id": drill.contender_run_id})
    assert row["started_at"] == "2026-09-18T00:00:05.000000Z"
    assert release_proof.find_winner([row], drill)["execution"] == "owner-x"


def test_no_ledger_read_of_phases_70_and_75_starts_at_the_operators_clock():
    # Every read that filters the ledger by a start the operator's clock took
    # starts an hour before it; the run tags and the drill's suffix leave out
    # the earlier runs.
    sources = {path: (PRODUCT / path).read_text() for path in (
        "deploy/phases/70-first-run.sh", "deploy/phases/75-lease-drill.sh", "deploy/deploy.sh")}
    sources["winner_sql"] = release_proof.winner_sql("p", "ops")
    for name, text in sources.items():
        assert not re.search(r"event_ts >= TIMESTAMP\(@(started_at|phase_started_at)\)", text), name
    assert sources["winner_sql"].count("TIMESTAMP_SUB(TIMESTAMP(@phase_started_at), INTERVAL 1 HOUR)") == 3


# Phase 75: the proof of the drill's winner, the launch's population run. The
# order of the steps and their stops run in the plan harness against
# deploy/tests/fakes/population_fake.py; each rule is told apart here.

DRILL = release_proof.Drill("2026-09-18T00:00:00Z", "ldo-20260918000000-1", "owner-x",
                            "ldc-20260918000000-1", "contender-x")
DAY = date(2026, 9, 18)


def ledger_row(tag, status, **changes):
    return {"run_id": f"run-2026-09-18-20260918-000000000000-{tag}", "status": status, "mode": "run",
            "image_digest": IMAGE, "credential_fingerprint": "abc123def456", "publish_status": "SUCCESS",
            "report_uri": "gs://b/reports/p/x.md", "as_of": "2026-09-18", **changes}


@pytest.mark.parametrize("winner", ["owner", "contender"])
def test_the_winner_is_the_one_run_of_the_drill_with_a_success_exit(winner):
    rows = [ledger_row(DRILL.owner_run_id, "SUCCESS" if winner == "owner" else "SKIPPED"),
            ledger_row(DRILL.contender_run_id, "SUCCESS" if winner == "contender" else "SKIPPED")]
    found = release_proof.find_winner(rows, DRILL)
    assert found["execution"] == f"{winner}-x"
    assert found["run_id"].endswith({"owner": DRILL.owner_run_id, "contender": DRILL.contender_run_id}[winner])


@pytest.mark.parametrize("rows, needle", [
    ([], "0 have a SUCCESS exit row"),
    ([ledger_row(DRILL.owner_run_id, "SUCCESS"), ledger_row(DRILL.contender_run_id, "SUCCESS")], "2 have"),
    ([ledger_row(DRILL.owner_run_id, "SKIPPED"), ledger_row(DRILL.contender_run_id, "FAILED")], "0 have"),
    # A run of an earlier drill, whose suffix differs, is not this drill's.
    ([ledger_row("ldo-20260917000000-9", "SUCCESS")], "carries neither run id of this drill"),
])
def test_no_single_winner_of_this_drill_is_refused(rows, needle):
    with pytest.raises(release_proof.ProofStop, match=needle):
        release_proof.find_winner(rows, DRILL)


@pytest.mark.parametrize("change, needle", [
    ({"image_digest": "r/p@sha256:other"}, "not the candidate"),
    ({"credential_fingerprint": "ffffffffffff"}, "not the pinned"),
    ({"publish_status": "FAILED"}, "not SUCCESS"),
    ({"publish_status": None}, "not SUCCESS"),
    ({"mode": "rebuild"}, "not a run"),
    ({"report_uri": None}, "names no report"),
    ({"as_of": "2026-09-17"}, "not the launch's run day 2026-09-18"),
])
def test_a_winner_that_is_not_this_candidates_published_run_of_the_day_is_refused(change, needle):
    winner = ledger_row(DRILL.owner_run_id, "SUCCESS", **change)
    with pytest.raises(release_proof.ProofStop, match=needle):
        release_proof.check_winner(winner, image=IMAGE, fingerprint="abc123def456", day=DAY)
    release_proof.check_winner(ledger_row(DRILL.owner_run_id, "SUCCESS"), image=IMAGE,
                               fingerprint="abc123def456", day=DAY)


def test_a_winner_of_the_next_day_names_midnight_as_the_cause():
    winner = ledger_row(DRILL.owner_run_id, "SUCCESS", as_of="2026-09-19")
    with pytest.raises(release_proof.ProofStop, match="UTC midnight passed .* start the launch again"):
        release_proof.check_winner(winner, image=IMAGE, fingerprint="abc123def456", day=DAY)


REPORT = """# PASS: Validation report

Summary: 0 hard failure(s), 2 warning(s); exit code 0.

## Run

- Run ID: `run-x`
- Mode: `run`
- Dry run: no
- As of: `2026-09-18`
"""


@pytest.mark.parametrize("old, new, needle", [
    ("# PASS", "# FAIL", "not a PASS report"),
    ("0 hard", "1 hard", "0 hard failures"),
    ("run-x", "run-y", "it is not run run-x"),
    ("`run`", "`rebuild`", "it is not a run"),
    ("2026-09-18", "2026-09-17", "its as_of is not"),
    ("Dry run: no", "Dry run: yes", "it is a dry run"),
])
def test_only_a_passing_report_of_the_winner_passes(old, new, needle):
    release_proof.check_report(REPORT, run_id="run-x", day=DAY)
    with pytest.raises(release_proof.ProofStop, match=needle):
        release_proof.check_report(REPORT.replace(old, new), run_id="run-x", day=DAY)


def coverage_rows(tables=("breakdown_placement",), accounts=("1", "2"), days=("2026-09-16", "2026-09-17"), rows=3):
    return [{"table_name": t, "account_id": a, "day": d, "row_count": str(rows)}
            for t in tables for a in accounts for d in days]


def test_every_table_account_and_day_of_the_window_needs_coverage():
    window = dict(tables=("breakdown_placement",), accounts=["1", "2"], start=date(2026, 9, 16),
                  end=date(2026, 9, 17))
    counts = release_proof.coverage_counts(coverage_rows(), **window)
    assert counts == {"breakdown_placement": {"1": {"2026-09-16": 3, "2026-09-17": 3},
                                              "2": {"2026-09-16": 3, "2026-09-17": 3}}}
    with pytest.raises(release_proof.ProofStop, match="1 table, account and day .* breakdown_placement, 2, 2026-09-17"):
        release_proof.coverage_counts(coverage_rows()[:-1], **window)
    with pytest.raises(release_proof.ProofStop, match="two rows"):
        release_proof.coverage_counts(coverage_rows() + coverage_rows()[:1], **window)
    with pytest.raises(release_proof.ProofStop, match="outside the fetch window"):
        release_proof.coverage_counts(coverage_rows(days=("2026-09-15",)), **window)


def test_the_source_check_keeps_every_source_that_counted_rows_once():
    now = {"breakdown_product": {"1": {"2026-09-16": 0, "2026-09-17": 5}}}
    window = dict(start=date(2026, 9, 16), end=date(2026, 9, 17))
    lapse = ("breakdown_product", "1", "2026-09-16")
    # The characterization counted rows: a lapse.
    assert release_proof.source_lapses(now, characterization={lapse: 2}, earlier=[], findings={}, **window) == [
        "breakdown_product, account 1, 2026-09-16: 2 rows in the source characterization, none now"]
    # An earlier entry counted rows: a lapse.
    earlier = [{"run_day": "2026-09-17", "run_id": "run-a", "rows": {"breakdown_product": {"1": {"2026-09-16": 4}}}}]
    [found] = release_proof.source_lapses(now, characterization={}, earlier=earlier, findings={}, **window)
    assert "4 rows in the launch of 2026-09-17 (run-a)" in found
    # Never had rows, or a day outside the window: no lapse.
    assert release_proof.source_lapses(now, characterization={lapse: 0}, earlier=[], findings={}, **window) == []
    outside = ("breakdown_product", "1", "2026-09-15")
    assert release_proof.source_lapses(now, characterization={outside: 9}, earlier=[], findings={}, **window) == []
    # The operator's finding on the observation it resolves, a launch that
    # counted none there, replaces the characterization and the observations
    # up to it.
    finding = release_proof.Finding
    resolved = earlier + [{"run_day": "2026-09-18", "run_id": "run-b",
                           "rows": {"breakdown_product": {"1": {"2026-09-16": 0}}}}]
    assert release_proof.source_lapses(now, characterization={lapse: 2}, earlier=resolved,
                                       findings={lapse: finding(0, "run-b")}, **window) == []
    [found] = release_proof.source_lapses(now, characterization={}, earlier=resolved,
                                          findings={lapse: finding(1, "run-b")}, **window)
    assert "1 rows in the operator's finding on the launch of 2026-09-18 (run-b)" in found
    # The same findings on run-a, which counted 4 rows there, are refused.
    for rows in (0, 1):
        with pytest.raises(release_proof.ProofStop, match=re.escape("(run-a), which counted 4 rows there")):
            release_proof.source_lapses(now, characterization={lapse: 2}, earlier=resolved,
                                        findings={lapse: finding(rows, "run-a")}, **window)


def observation(run_id, rows, day="2026-09-17"):
    return {"run_day": day, "run_id": run_id, "rows": {"breakdown_product": {"1": rows}}}


def test_a_finding_resolves_its_observation_and_a_later_positive_counts_again():
    window = dict(start=date(2026, 9, 16), end=date(2026, 9, 17))
    lapse = ("breakdown_product", "1", "2026-09-16")
    now = {"breakdown_product": {"1": {"2026-09-16": 0, "2026-09-17": 5}}}
    # Launch a counted rows, launch b none: the operator found the feed paused
    # and resolved b. Launch c counts rows again, so a later none is a lapse.
    history = [observation("run-a", {"2026-09-16": 4}), observation("run-b", {"2026-09-16": 0}),
               observation("run-c", {"2026-09-16": 6}, day="2026-09-18")]
    findings = {lapse: release_proof.Finding(0, "run-b")}
    assert release_proof.source_lapses(now, characterization={lapse: 2}, earlier=history[:2], findings=findings,
                                       **window) == []
    [found] = release_proof.source_lapses(now, characterization={lapse: 2}, earlier=history, findings=findings,
                                          **window)
    assert found == ("breakdown_product, account 1, 2026-09-16: 6 rows in the launch of 2026-09-18 (run-c), "
                     "none now")
    # A finding that names no observation of this upgrade resolves nothing.
    [found] = release_proof.source_lapses(now, characterization={}, earlier=history[:2],
                                          findings={lapse: release_proof.Finding(0, "run-of-another-upgrade")},
                                          **window)
    assert "4 rows in the launch of 2026-09-17 (run-a)" in found


def test_a_finding_naming_a_launch_that_counted_rows_there_is_refused():
    # The finding's run counted 4 rows for that source, account and day: it
    # observed no none there, so the finding cannot stand for it.
    window = dict(start=date(2026, 9, 16), end=date(2026, 9, 17))
    lapse = ("breakdown_product", "1", "2026-09-16")
    now = {"breakdown_product": {"1": {"2026-09-16": 0, "2026-09-17": 5}}}
    history = [observation("run-a", {"2026-09-16": 4, "2026-09-17": 5})]
    with pytest.raises(release_proof.ProofStop,
                       match=re.escape("names the launch of 2026-09-17 (run-a), which counted 4 rows there")):
        release_proof.source_lapses(now, characterization={}, earlier=history,
                                    findings={lapse: release_proof.Finding(0, "run-a")}, **window)
    # Refused also for a day of that run outside the current window.
    early = ("breakdown_product", "1", "2026-09-15")
    history = [observation("run-a", {"2026-09-15": 2, "2026-09-16": 4})]
    with pytest.raises(release_proof.ProofStop, match="which counted 2 rows there"):
        release_proof.source_lapses(now, characterization={}, earlier=history,
                                    findings={early: release_proof.Finding(0, "run-a")}, **window)


def test_a_finding_naming_a_day_outside_its_launchs_window_is_refused():
    window = dict(start=date(2026, 9, 16), end=date(2026, 9, 17))
    lapse = ("breakdown_product", "1", "2026-09-16")
    now = {"breakdown_product": {"1": {"2026-09-16": 0, "2026-09-17": 5}}}
    # Run a counted rows on 16 September; run b's window holds only the 17th,
    # so it has no cell for the 16th and cannot have counted none there.
    history = [observation("run-a", {"2026-09-16": 4}), observation("run-b", {"2026-09-17": 0}, day="2026-09-18")]
    with pytest.raises(release_proof.ProofStop,
                       match=re.escape("names the launch of 2026-09-18 (run-b), whose fetch window does not hold "
                                       "2026-09-16")):
        release_proof.source_lapses(now, characterization={}, earlier=history,
                                    findings={lapse: release_proof.Finding(0, "run-b")}, **window)
    # An account run b did not resolve, on a day of its window: run b holds no
    # count for it, so it observed no none there and the finding is refused.
    # The lapse stays on run a's rows.
    history = [observation("run-a", {"2026-09-16": 4}),
               {"run_day": "2026-09-18", "run_id": "run-b", "rows": {"breakdown_product": {"2": {"2026-09-16": 0}}}}]
    with pytest.raises(release_proof.ProofStop,
                       match=re.escape("names the launch of 2026-09-18 (run-b), which holds no count for that "
                                       "account and day")):
        release_proof.source_lapses(now, characterization={}, earlier=history,
                                    findings={lapse: release_proof.Finding(0, "run-b")}, **window)
    [found] = release_proof.source_lapses(now, characterization={}, earlier=history, findings={}, **window)
    assert found == "breakdown_product, account 1, 2026-09-16: 4 rows in the launch of 2026-09-17 (run-a), none now"
    # A history that names one run twice is refused.
    with pytest.raises(release_proof.ProofStop, match="names the run 'run-a' twice"):
        release_proof.source_lapses(now, characterization={}, earlier=history[:1] * 2, findings={}, **window)


@pytest.mark.parametrize("rows, needle", [
    ({"breakdown_product": {"1": {"20260916": 4}}}, "not a day in the form YYYY-MM-DD"),
    ({"breakdown_product": {"01": {"2026-09-16": 4}}}, "not an account id in its decimal form"),
    ({"breakdown_product": {"1": {"2026-09-16": -1}}}, "is not a count"),
    (None, "is not an object of sources"),
])
def test_an_earlier_observation_in_another_form_is_refused_not_passed_over(rows, needle):
    window = dict(start=date(2026, 9, 16), end=date(2026, 9, 17))
    with pytest.raises(release_proof.ProofStop, match=needle):
        release_proof.source_lapses({}, characterization={}, earlier=[{"run_id": "run-a", "rows": rows}],
                                    findings={}, **window)


@pytest.mark.parametrize("start, end, needle", [
    ("2026-09-18", "2026-08-19", "is reversed"),
    ("2026-08-20", "2026-09-18", "is not the window a run of 2026-09-18 fetches, 2026-06-20 to 2026-09-18"),
    ("2026-06-20", "2026-09-17", "is not the window a run of 2026-09-18 fetches"),
    ("2026-06-19", "2026-09-18", "is not the window a run of 2026-09-18 fetches"),
])
def test_the_winners_fetch_window_is_the_run_days_configured_window(start, end, needle):
    release_proof.check_window(date(2026, 6, 20), DAY, day=DAY, reporting_window_days=90)
    with pytest.raises(release_proof.ProofStop, match=re.escape(needle)):
        release_proof.check_window(date.fromisoformat(start), date.fromisoformat(end), day=DAY,
                                   reporting_window_days=90)


def test_the_source_history_keeps_every_candidate_of_the_upgrade(tmp_path):
    path = release_proof.source_history_path(tmp_path, "r/p@sha256:anchor")
    assert path.name == "source-history-sha256-anchor.json"
    first = {"run_id": "run-a", "image_digest": "r/p@sha256:one", "started_at": "2026-09-17T05:00:00.000000Z"}
    replacement = {"run_id": "run-b", "image_digest": "r/p@sha256:two", "started_at": "2026-09-18T05:00:00.000000Z"}
    assert release_proof.append_source_history(path, anchor="r/p@sha256:anchor", entry=first) == []
    assert release_proof.append_source_history(path, anchor="r/p@sha256:anchor", entry=replacement) == [first]
    with pytest.raises(release_proof.ProofStop, match="not the list of observations of the upgrade"):
        release_proof.append_source_history(path, anchor="r/p@sha256:other", entry={})


def population_entry(run_id, start, rows, anchor="r/p@sha256:anchor"):
    entry = {"run_day": start[:10], "run_id": run_id, "generation": "f" * 32, "started_at": start,
             "rows": {"breakdown_product": {"1": {"2026-09-16": rows}}}, "recorded_at": start}
    if anchor:
        entry["anchor_digest"] = anchor
    return entry


def test_the_source_history_takes_in_the_upgrades_saved_population_entries(tmp_path):
    anchor = "r/p@sha256:anchor"
    # A launch of candidate one cut after its evidence entry, a launch of the
    # replacement likewise, and an entry of another upgrade: no history.
    release_proof.append_evidence(tmp_path / "population-evidence-sha256-one.json", image="r/p@sha256:one",
                                  entry=population_entry("run-a", "2026-09-16T05:00:00.000000Z", 4))
    release_proof.append_evidence(tmp_path / "population-evidence-sha256-two.json", image="r/p@sha256:two",
                                  entry=population_entry("run-b", "2026-09-17T05:00:00.000000Z", 6))
    release_proof.append_evidence(tmp_path / "population-evidence-sha256-two.json", image="r/p@sha256:two",
                                  entry=population_entry("run-x", "2026-09-15T05:00:00.000000Z", 9,
                                                         anchor="r/p@sha256:other"))
    saved = release_proof.population_observations(tmp_path, anchor)
    assert [(o["run_id"], o["image_digest"]) for o in saved] == [("run-a", "r/p@sha256:one"),
                                                                  ("run-b", "r/p@sha256:two")]
    path = release_proof.source_history_path(tmp_path, anchor)
    now = {"run_day": "2026-09-18", "run_id": "run-c", "image_digest": "r/p@sha256:two", "generation": "f" * 32,
           "started_at": "2026-09-18T05:00:00.000000Z", "rows": {"breakdown_product": {"1": {"2026-09-16": 0}}}}
    earlier = release_proof.append_source_history(path, anchor=anchor, entry=now, saved=saved)
    assert [o["run_id"] for o in earlier] == ["run-a", "run-b"]
    written = json.loads(path.read_text())["entries"]
    assert [o["run_id"] for o in written] == ["run-a", "run-b", "run-c"]
    # Once per run id: the same launch written again adds nothing.
    assert release_proof.append_source_history(path, anchor=anchor, entry=now, saved=saved) == earlier
    assert json.loads(path.read_text())["entries"] == written
    # The same run with other rows, an entry naming no anchor, and a history
    # naming a run twice are refused.
    changed = {**now, "rows": {"breakdown_product": {"1": {"2026-09-16": 5}}}}
    with pytest.raises(release_proof.ProofStop, match="disagree on the run run-c \\(rows\\)"):
        release_proof.append_source_history(path, anchor=anchor, entry=changed, saved=saved)
    assert json.loads(path.read_text())["entries"] == written
    path.write_text(json.dumps({"anchor_digest": anchor, "entries": written + written[-1:]}))
    with pytest.raises(release_proof.ProofStop, match="names the run run-c twice"):
        release_proof.append_source_history(path, anchor=anchor, entry=now, saved=saved)
    release_proof.append_evidence(tmp_path / "population-evidence-sha256-one.json", image="r/p@sha256:one",
                                  entry=population_entry("run-d", "2026-09-19T05:00:00.000000Z", 4, anchor=""))
    with pytest.raises(release_proof.ProofStop, match="entry 2 of the population evidence .* names no anchor_digest"):
        release_proof.population_observations(tmp_path, anchor)


def test_the_private_lists_are_read_by_their_form(tmp_path):
    path = tmp_path / release_proof.CHARACTERIZATION_LIST
    with pytest.raises(release_proof.ProofStop, match="is missing; the operator writes it once"):
        release_proof.read_characterization(path)
    path.write_text(json.dumps({"breakdown_country": {"1": {"2026-09-16": 3}}}))
    assert release_proof.read_characterization(path) == {("breakdown_country", "1", "2026-09-16"): 3}
    for bad in ({"campaigns": {}}, {"breakdown_country": {"x": {}}}, {"breakdown_country": {"1": {"day": 1}}},
                {"breakdown_country": {"1": {"2026-09-16": -1}}}, []):
        path.write_text(json.dumps(bad))
        with pytest.raises(release_proof.ProofStop):
            release_proof.read_characterization(path)
    findings = tmp_path / release_proof.SOURCE_FINDINGS
    assert release_proof.read_findings(findings) == {}
    findings.write_text(json.dumps({"breakdown_country": {"1": {"2026-09-16": {"rows": 0, "finding": "paused",
                                                                              "run_id": "run-b"}}}}))
    assert release_proof.read_findings(findings) == {
        ("breakdown_country", "1", "2026-09-16"): release_proof.Finding(0, "run-b")}
    findings.write_text(json.dumps({"breakdown_country": {"1": {"2026-09-16": {"rows": 0, "finding": " ",
                                                                              "run_id": "run-b"}}}}))
    with pytest.raises(release_proof.ProofStop, match="written \"finding\""):
        release_proof.read_findings(findings)
    findings.write_text(json.dumps({"breakdown_country": {"1": {"2026-09-16": {"rows": 0, "finding": "paused"}}}}))
    with pytest.raises(release_proof.ProofStop, match="names no \"run_id\""):
        release_proof.read_findings(findings)


@pytest.mark.parametrize("text, needle", [
    # A compact day parses as a date, and would match no coverage day.
    ('{"breakdown_country": {"1": {"20260916": 3}}}', "not a day in the form YYYY-MM-DD"),
    ('{"breakdown_country": {"1": {"2026-W38-3": 3}}}', "not a day in the form YYYY-MM-DD"),
    ('{"breakdown_country": {"1": {"2026-9-16": 3}}}', "not a day in the form YYYY-MM-DD"),
    # An account with a leading zero is no account id the coverage read gives.
    ('{"breakdown_country": {"01": {"2026-09-16": 3}}}', "not an account id in its decimal form"),
    # JSON keeps the last of two equal keys; the list refuses both.
    ('{"breakdown_country": {"1": {"2026-09-16": 3, "2026-09-16": 0}}}', "names the key '2026-09-16' twice"),
    ('{"breakdown_country": {"1": {"2026-09-16": 3}, "1": {}}}', "names the key '1' twice"),
])
def test_a_private_list_in_another_form_is_refused_not_passed_over(tmp_path, text, needle):
    path = tmp_path / release_proof.CHARACTERIZATION_LIST
    path.write_text(text)
    with pytest.raises(release_proof.ProofStop, match=re.escape(needle)):
        release_proof.read_characterization(path)
    findings = tmp_path / release_proof.SOURCE_FINDINGS
    findings.write_text(re.sub(r'(?<=: )(\d+)(?=[,}])', '{"rows": \\1, "finding": "read", "run_id": "run-b"}', text))
    with pytest.raises(release_proof.ProofStop, match=re.escape(needle)):
        release_proof.read_findings(findings)


def test_the_evidence_file_holds_one_entry_per_launch_of_its_image(tmp_path):
    path = tmp_path / "population-evidence-x.json"
    assert release_proof.append_evidence(path, image=IMAGE, entry={"run_id": "a"}) == []
    assert release_proof.append_evidence(path, image=IMAGE, entry={"run_id": "b"}) == [{"run_id": "a"}]
    assert [e["run_id"] for e in json.loads(path.read_text())["entries"]] == ["a", "b"]
    with pytest.raises(release_proof.ProofStop, match="not this image's list"):
        release_proof.append_evidence(path, image="r/p@sha256:other", entry={})


class Clock:
    def __init__(self, start):
        self.moment, self.slept = start, []

    def now(self):
        return self.moment

    def sleep(self, seconds):
        self.slept.append(seconds)
        self.moment += timedelta(seconds=seconds)


@pytest.mark.parametrize("ahead, waited", [(-1, 0), (2, 2), (30, 30)])
def test_the_step_waits_until_the_local_clock_has_passed_t(ahead, waited):
    clock = Clock(datetime(2026, 9, 18, 12, tzinfo=timezone.utc))
    t = clock.moment + timedelta(seconds=ahead)
    assert waited <= release_proof.wait_for_clock(t, now=clock.now, sleep=clock.sleep) <= waited + 1.1
    assert clock.moment > t


def test_a_clock_further_behind_than_the_wait_is_refused_without_a_wait():
    clock = Clock(datetime(2026, 9, 18, 12, tzinfo=timezone.utc))
    with pytest.raises(release_proof.ProofStop, match="the local UTC clock is 120 seconds behind"):
        release_proof.wait_for_clock(clock.moment + timedelta(seconds=120), now=clock.now, sleep=clock.sleep)
    assert clock.slept == []


WINNER = "run-2026-09-18-20260918-000000000000-ldo-1"
BASE = f"pmax_{WINNER}_"


def job(step, billed, *, number=1, cache=False, error=None, statement="SELECT", parent=None, job_id=None):
    return {"job_id": job_id or f"{BASE}{step}_aaaa-{number}", "parent_job_id": parent, "job_type": "QUERY",
            "statement_type": statement, "state": "DONE", "error_reason": error,
            "cache_hit": None if statement == "SCRIPT" else str(cache).lower(), "total_bytes_billed": str(billed)}


def step(name, cap, kind="table", sources=()):
    return SimpleNamespace(name=name, kind=kind, cap=cap, sources=tuple(sources))


def judge(steps, jobs, empty=(), inventory=lambda name: None):
    return {item.step: item for item in release_proof.judge_steps(
        steps, jobs, run_id=WINNER, empty_sources=set(empty), inventory=inventory)}


def test_each_step_falls_into_its_class_and_is_judged_by_its_rule():
    five = ("breakdown_country", "breakdown_placement", "breakdown_product", "breakdown_product_group",
            "breakdown_search_term")
    steps = [step("mart_x", 0, kind="ddl"), step("v_x", 100, kind="view"),
             step("build_mart_country", 1000, sources=("breakdown_country",)),
             step("assert_breakdown_reconciliation", 1000, kind="assertion", sources=five),
             step("build_mart_cached", 1000)]
    jobs = [job("v_x", 0), job("build_mart_country", 30), job("assert_breakdown_reconciliation", 100),
            job("build_mart_cached", 0, cache=True)]
    judged = judge(steps, jobs, empty=("breakdown_country",))
    assert {name: (item.category, item.passed) for name, item in judged.items()} == {
        "mart_x": ("ran no job", True), "v_x": ("ran and billed nothing", True),
        "build_mart_country": ("source without rows", True),
        # A script that reads five sources of which one is empty is billed.
        "assert_breakdown_reconciliation": ("billed", True),
        "build_mart_cached": ("ran and billed nothing", True)}
    assert judged["assert_breakdown_reconciliation"].measured == 100
    assert judged["build_mart_country"].measured is None
    # A DDL step whose table lacks the manifest's layout fails; a step that
    # is no DDL step and ran no job fails.
    judged = judge([step("mart_x", 0, kind="ddl"), step("build_y", 100)], [],
                   inventory=lambda name: "differs")
    assert [(item.passed, item.reason) for item in judged.values()] == [
        (False, "differs"), (False, "ran no job, and only a DDL step may")]


# In units of 2 MiB, so the bills lie above the upper band's reference bill.
UNIT = 2 * 1024 * 1024


@pytest.mark.parametrize("cap, passed", [(199, False), (200, True), (2000, True), (2001, False), (3000, False)])
def test_a_billed_step_has_its_cap_between_2_and_20_times_its_bill(cap, passed):
    judged = judge([step("build_z", cap * UNIT)], [job("build_z", 50 * UNIT), job("build_z", 100 * UNIT, number=2)])
    assert (judged["build_z"].category, judged["build_z"].passed, judged["build_z"].measured) == (
        "billed", passed, 100 * UNIT)


def test_a_script_is_judged_on_its_total_found_by_the_parent_of_its_statements():
    parent = f"{BASE}swap_family_e_bbbb-1"
    # A cap bounds the whole script: the step is judged on the sum of its
    # statements' bills, 800, which the parent's own figure confirms.
    jobs = [job(None, 800, statement="SCRIPT", job_id=parent),
            job(None, 300, job_id="script_job_1_1", parent=parent),
            job(None, 500, job_id="script_job_1_2", parent=parent),
            # A cached statement bills nothing and says nothing about the cap.
            job(None, 10 ** 9, cache=True, job_id="script_job_1_3", parent=parent)]
    judged = judge([step("swap_family_e", 1600, kind="script")], jobs)["swap_family_e"]
    assert (judged.category, judged.measured, judged.passed) == ("billed", 800, True)
    assert "the script's total 800" in judged.reason
    # A parent that billed more than its statements in the read: the read
    # misses statements, and the step is not judged on the ones it has.
    short = judge([step("swap_family_e", 1200, kind="script")],
                  [dict(jobs[0], total_bytes_billed=str(10 ** 12)), *jobs[1:3]])["swap_family_e"]
    assert not short.passed and "the read misses statements" in short.reason
    # A parent without a billed figure cannot be told complete: it stops.
    unknown = judge([step("swap_family_e", 1200, kind="script")],
                    [dict(jobs[0], total_bytes_billed=None), *jobs[1:]])["swap_family_e"]
    assert not unknown.passed and "whether the read holds every statement is unknown" in unknown.reason
    # A script whose parent failed fails its step, so does a failed statement.
    failed = [dict(jobs[0], error_reason="stopped"), *jobs[1:]]
    assert not judge([step("swap_family_e", 5000, kind="script")], failed)["swap_family_e"].passed
    failed = [jobs[0], dict(jobs[1], error_reason="invalidQuery"), *jobs[2:]]
    assert not judge([step("swap_family_e", 5000, kind="script")], failed)["swap_family_e"].passed
    # A script without its statements in the history says nothing.
    lone = judge([step("swap_family_e", 5000, kind="script")], jobs[:1])["swap_family_e"]
    assert not lone.passed and "no statements" in lone.reason


def test_a_script_whose_largest_statement_fits_its_cap_but_whose_total_does_not_fails():
    parent = f"{BASE}build_mart_x_bbbb-1"
    jobs = [job(None, 1000, statement="SCRIPT", job_id=parent),
            job(None, 400, job_id="script_job_1_1", parent=parent),
            job(None, 600, job_id="script_job_1_2", parent=parent)]
    # Twice the largest statement (1200) fits a cap of 1500; twice the total
    # (2000) does not, and the total is what the cap bounds.
    script = SimpleNamespace(name="build_mart_x", kind="table", cap=1500, sources=(), script=True)
    judged = judge([script], jobs)["build_mart_x"]
    assert (judged.category, judged.measured, judged.passed) == ("billed", 1000, False)
    assert "1.5 times the script's total 1000" in judged.reason and "outside 2 to 20 times" in judged.reason
    assert judge([SimpleNamespace(**{**vars(script), "cap": 2000})], jobs)["build_mart_x"].passed


def test_each_script_of_a_step_is_judged_on_its_own_total():
    # Two scripts of one step (a retried submission) are two totals: the
    # larger is judged, never their sum; a lone statement is its own bill.
    first, second = f"{BASE}build_mart_x_bbbb-1", f"{BASE}build_mart_x_cccc-2"
    jobs = [job(None, 300, statement="SCRIPT", job_id=first),
            job(None, 100, job_id="script_job_1_1", parent=first),
            job(None, 200, job_id="script_job_1_2", parent=first),
            job(None, 700, statement="SCRIPT", job_id=second),
            job(None, 300, job_id="script_job_2_1", parent=second),
            job(None, 400, job_id="script_job_2_2", parent=second)]
    assert judge([step("build_mart_x", 10 ** 4)], jobs)["build_mart_x"].measured == 700
    lone = judge([step("build_z", 10 ** 4)], [job("build_z", 50), job("build_z", 80, number=2)])["build_z"]
    assert lone.measured == 80 and "its bill 80" in lone.reason


MIB = 1024 * 1024
SWAP_PARENT = f"{BASE}swap_family_e_bbbb-1"


def swap_judge(jobs):
    """The real family E swap step, its cap and its floor, judged on ``jobs``."""
    return judge([release_proof.swap_step()], jobs)["swap_family_e"]


def test_a_swap_statement_without_its_script_in_the_read_is_no_reading():
    child = job(None, 60 * MIB, job_id="script_job_1_1", parent=SWAP_PARENT)
    # Its 60 MiB alone, below the swap's floor, would pass the swap's cap.
    assert swap_judge([job(None, 60 * MIB, statement="SCRIPT", job_id=SWAP_PARENT), child]).passed
    alone = swap_judge([child])
    assert (alone.passed, alone.category) == (False, None)
    assert f"names the script {SWAP_PARENT}, which the job history does not hold as a script" in alone.reason
    # A parent in the read that is no script identifies no script either.
    plain = swap_judge([job(None, 60 * MIB, job_id=SWAP_PARENT), child])
    assert not plain.passed and "does not hold as a script" in plain.reason
    # The swap is a script: a lone job under its name tells nothing of its statements.
    lone = swap_judge([job(None, 60 * MIB, job_id=SWAP_PARENT)])
    assert not lone.passed and "ran no script job" in lone.reason


def test_a_script_whose_statements_bill_more_than_it_did_is_refused():
    jobs = [job(None, 30 * MIB, statement="SCRIPT", job_id=SWAP_PARENT),
            job(None, 60 * MIB, job_id="script_job_1_1", parent=SWAP_PARENT)]
    judged = swap_judge(jobs)
    assert (judged.passed, judged.category) == (False, None)
    assert "more than the 31457280 the script billed: the read holds statements that are not the script's" \
        in judged.reason


def test_a_job_the_read_names_twice_is_refused():
    child = job(None, 60 * MIB, job_id="script_job_1_1", parent=SWAP_PARENT)
    for parent_bill in (60 * MIB, 120 * MIB):
        judged = swap_judge([job(None, parent_bill, statement="SCRIPT", job_id=SWAP_PARENT), child, dict(child)])
        assert (judged.passed, judged.category) == (False, None)
        assert "names the job script_job_1_1 twice" in judged.reason
    # A plain step's job twice is refused the same way.
    twice = judge([step("build_z", 1000)], [job("build_z", 100), job("build_z", 100)])["build_z"]
    assert not twice.passed and "twice" in twice.reason


def test_the_classes_of_the_cap_judge_are_the_ones_the_shared_validator_admits():
    from pmax_pack.retention import CAP_BILLED, CAP_CLASSES

    assert release_proof.BILLED == CAP_BILLED
    assert (release_proof.BILLED, release_proof.SOURCE_WITHOUT_ROWS, release_proof.BILLED_NOTHING,
            release_proof.NO_JOB) == CAP_CLASSES


def test_a_job_of_a_step_whose_name_another_step_starts_with_stays_with_its_own_step():
    jobs = [job("build_mart_product", 100), job("build_mart_product_group", 400)]
    judged = judge([step("build_mart_product", 1000), step("build_mart_product_group", 1000)], jobs)
    assert (judged["build_mart_product"].measured, judged["build_mart_product_group"].measured) == (100, 400)
    # A bare run prefix names no step.
    assert release_proof._step_of(f"{BASE}aaaa-0000", BASE) is None


def test_the_breakdown_sources_of_a_step_come_through_the_marts_it_reads():
    from pmax_pack.runner import load_manifest

    sources = release_proof.step_sources(load_manifest(PRODUCT / "src/pmax_pack/manifest.yaml"))
    assert sources["build_mart_placement"] == ("breakdown_placement",)
    assert sources["assert_product_group_not_published"] == ("breakdown_product_group",)
    assert len(sources["assert_breakdown_reconciliation"]) == 5
    assert sources["build_mart_asset_approvals"] == ()
    assert sources["mart_performance_campaign"] == ()


FIVE = ("breakdown_country", "breakdown_placement", "breakdown_product", "breakdown_product_group",
        "breakdown_search_term")


def test_a_step_that_reads_the_sources_through_a_macro_has_them_as_its_sources():
    # The coverage assertion names no breakdown table in its template: its
    # macro and its loop expand to all five.
    from pmax_pack.runner import load_manifest

    sources = release_proof.step_sources(load_manifest(PRODUCT / "src/pmax_pack/manifest.yaml"))
    assert sources["assert_breakdown_coverage"] == FIVE
    # With all five sources empty it is a source without rows, not a billed step.
    judged = judge([step("assert_breakdown_coverage", 1000, kind="assertion",
                         sources=sources["assert_breakdown_coverage"])],
                   [job("assert_breakdown_coverage", 30)], empty=FIVE)
    assert judged["assert_breakdown_coverage"].category == "source without rows"


def test_a_steps_floor_sums_10_mib_for_each_table_each_statement_reads():
    reads = release_proof.statement_tables(
        "BEGIN TRANSACTION;\nDELETE FROM `p.m.a` WHERE TRUE;\n"
        "INSERT INTO `p.m.a` SELECT * FROM `p.r.b` JOIN `p.r.c` USING (k) JOIN `p.r.b` USING (k);\n"
        "COMMIT TRANSACTION;\n")
    assert reads == [frozenset({"a"}), frozenset({"a", "b", "c"})]
    # A cap bounds the whole script: its floor is the sum of its statements'
    # floors, 10 MiB for the DELETE and 30 MiB for the INSERT, not the 30 MiB
    # of its widest statement.
    assert release_proof.bill_floor(reads) == 4 * MIB10
    # A statement that names no table still bills 10 MiB.
    assert release_proof.bill_floor([frozenset(), frozenset({"a"})]) == 2 * MIB10
    # One statement: its own floor, as before.
    assert release_proof.bill_floor([frozenset({"a", "b"})]) == 2 * MIB10
    # A view stands for the tables it reads.
    assert release_proof.statement_tables("SELECT 1 FROM `p.m.v`", {"v": frozenset({"x", "y"})}) == [
        frozenset({"x", "y"})]
    assert release_proof.bill_floor([frozenset()]) == MIB10


def floored(name, cap, floor, **extra):
    return SimpleNamespace(name=name, kind="table", cap=cap, sources=(), floor=floor, **extra)


@pytest.mark.parametrize("measured, cap, passed", [
    # A bill at the floor counts tables: a cap 41 times it is not too loose.
    (5 * MIB10, 2048 * 1024 * 1024, True),
    # The lower bound stays strict at the floor.
    (5 * MIB10, 2 * 5 * MIB10 - 1, False),
    (5 * MIB10, 2 * 5 * MIB10, True),
    # Just above the floor a kept 2 GiB cap passes: a small account's bill
    # is judged against the reference bill of 103 MiB.
    (5 * MIB10 + 1, 2048 * 1024 * 1024, True),
    # A 10 GiB cap is far above 20 times a 100 MiB bill.
    (10 * MIB10, 10 * 1024 * 1024 * 1024, False),
    # Above the reference the bill itself is the basis.
    (60 * MIB10, 1200 * MIB10, True),
    (60 * MIB10, 1200 * MIB10 + 1, False),
])
def test_the_upper_bound_is_judged_only_on_a_bill_above_its_floor(measured, cap, passed):
    judged = judge([floored("build_z", cap, 5 * MIB10)], [job("build_z", measured)])["build_z"]
    assert (judged.category, judged.passed) == ("billed", passed), judged.reason
    assert ("only the lower bound" in judged.reason) == (measured <= 5 * MIB10)


def test_the_twin_keeps_the_floor_when_it_judges_the_larger_reading():
    population = twin_judge([floored("build_a", 2048 * 1024 * 1024, 5 * MIB10)],
                            [run_job(WINNER, "build_a", 5 * MIB10)], WINNER)
    rebuild = twin_judge([floored("build_a", 2048 * 1024 * 1024, 5 * MIB10)],
                         [run_job(CANDIDATE, "build_a", 4 * MIB10)], CANDIDATE)
    [judged] = release_proof.judge_twin_caps(rebuild, population)
    assert (judged.measured, judged.passed, judged.floor) == (5 * MIB10, True, 5 * MIB10)


def test_a_missing_billed_figure_on_uncached_billable_work_is_no_zero():
    unbilled = dict(job("build_z", 0), total_bytes_billed=None)
    judged = judge([step("build_z", 1000)], [unbilled])["build_z"]
    assert not judged.passed and "names no billed bytes" in judged.reason
    # Beside a billed statement it still fails: the missing one may be the largest.
    judged = judge([step("build_z", 1000)], [job("build_z", 100, number=2), unbilled])["build_z"]
    assert not judged.passed
    # A cached answer, a DDL or view step and the transaction keywords bill nothing.
    assert judge([step("build_z", 1000)], [dict(unbilled, cache_hit="true")])["build_z"].category == \
        "ran and billed nothing"
    for kind in ("ddl", "view"):
        assert judge([step("v_z", 0, kind=kind)], [dict(job("v_z", 0), total_bytes_billed=None)])["v_z"].passed
    parent = f"{BASE}swap_family_e_bbbb-1"
    script = [job(None, 300, statement="SCRIPT", job_id=parent),
              job(None, None, statement="BEGIN_TRANSACTION", job_id="script_job_1_1", parent=parent),
              job(None, 300, statement="INSERT", job_id="script_job_1_2", parent=parent),
              job(None, None, statement="COMMIT_TRANSACTION", job_id="script_job_1_3", parent=parent)]
    for item in script[1:]:
        if item["statement_type"] != "INSERT":
            item["total_bytes_billed"] = None
    judged = judge([step("swap_family_e", 1000, kind="script")], script)["swap_family_e"]
    assert (judged.category, judged.measured, judged.passed) == ("billed", 300, True)
    # A step on sources without rows keeps its class's rule.
    judged = judge([step("build_z", 1000, sources=("breakdown_country",))], [unbilled],
                   empty=("breakdown_country",))["build_z"]
    assert (judged.category, judged.passed) == ("source without rows", True)


@pytest.mark.parametrize("change, needle", [
    ({"elapsed_ms": None}, "no end time"),
    ({"state": "RUNNING", "elapsed_ms": None}, "state 'RUNNING'"),
    ({"error_reason": "invalid"}, "error 'invalid'"),
])
def test_an_unfinished_or_failed_load_never_passes_as_a_load_of_zero_seconds(change, needle):
    start = datetime(2026, 9, 18, 1, tzinfo=timezone.utc)
    failures = release_proof.judge_durations(started_at=start, finished_at=start,
                                             jobs=[load(), load(**change)])[1]
    assert len(failures) == 1 and needle in failures[0] and "did not finish with success" in failures[0]


def test_the_execution_times_are_its_start_and_its_completion():
    started, completed = release_proof.execution_times("2026-09-18T01:00:00.123Z\t2026-09-18T01:31:00Z\n", "e-1")
    assert (completed - started).total_seconds() == pytest.approx(1859.877)
    for output in ("2026-09-18T01:00:00Z\t\n", "", "2026-09-18T01:31:00Z\t2026-09-18T01:00:00Z"):
        with pytest.raises(release_proof.ProofStop, match="e-1"):
            release_proof.execution_times(output, "e-1")
    command = release_proof.execution_times_command("p", "europe-west1", "e-1")
    assert command[:2] == list(release_proof.AS_OPERATOR)
    assert command[2:] == ["gcloud", "run", "jobs", "executions", "describe", "e-1", "--project=p",
                           "--region=europe-west1", "--format=value(status.startTime,status.completionTime)",
                           "--quiet"]


def test_the_new_steps_are_the_candidates_steps_the_anchor_lacks(tmp_path):
    import yaml
    from pmax_pack.runner import load_manifest

    names = json.loads((PRODUCT / "deploy/tests/fixtures/anchor-manifest-steps.json").read_text())["steps"]
    anchor = tmp_path / "manifest.yaml"
    anchor.write_text(yaml.safe_dump({"steps": [{"name": name} for name in names]}))
    new = [s.name for s in release_proof.new_steps(load_manifest(PRODUCT / "src/pmax_pack/manifest.yaml"), anchor)]
    assert len(new) == 28
    assert {"build_mart_placement", "v_int_entities_listing_group_filter", "placements",
            "assert_breakdown_reconciliation"} <= set(new)
    assert "performance_campaign" not in new


FIVE_BUILDS = ("build_mart_placement", "build_mart_search_term", "build_mart_country", "build_mart_product",
               "build_mart_product_group")


def test_a_step_whose_rendered_sql_holds_more_than_one_statement_runs_as_a_script(tmp_path):
    import yaml
    from pmax_pack.runner import load_manifest

    names = json.loads((PRODUCT / "deploy/tests/fixtures/anchor-manifest-steps.json").read_text())["steps"]
    anchor = tmp_path / "manifest.yaml"
    anchor.write_text(yaml.safe_dump({"steps": [{"name": name} for name in names]}))
    steps = {s.name: s for s in release_proof._new_step_caps(
        load_manifest(PRODUCT / "src/pmax_pack/manifest.yaml"), anchor)}
    # The manifest calls each of the five a table; the runner submits its four
    # statements as one job, which runs as a script.
    assert {name for name, s in steps.items() if s.script} == set(FIVE_BUILDS)
    assert {steps[name].kind for name in FIVE_BUILDS} == {"table"}
    for name in FIVE_BUILDS:
        # One ordinary job of 60 MiB under the step's name holds no script:
        # its statements cannot be told complete.
        [lone] = release_proof.judge_steps([steps[name]], [job(name, 60 * MIB)], run_id=WINNER,
                                           empty_sources=set(), inventory=lambda _: None)
        assert (lone.passed, lone.category) == (False, None), name
        assert "ran no script job" in lone.reason
        # Its script, with the four statements summing to the script's bill, is judged on that total.
        parent = f"{BASE}{name}_bbbb-1"
        script = [job(None, 90 * MIB, statement="SCRIPT", job_id=parent),
                  job(None, 0, statement="BEGIN_TRANSACTION", job_id=f"script_job_{name}_1", parent=parent),
                  job(None, 30 * MIB, statement="DELETE", job_id=f"script_job_{name}_2", parent=parent),
                  job(None, 60 * MIB, statement="INSERT", job_id=f"script_job_{name}_3", parent=parent),
                  job(None, 0, statement="COMMIT_TRANSACTION", job_id=f"script_job_{name}_4", parent=parent)]
        [whole] = release_proof.judge_steps([steps[name]], script, run_id=WINNER, empty_sources=set(),
                                            inventory=lambda _: None)
        assert (whole.passed, whole.category, whole.measured) == (True, "billed", 90 * MIB), name
        assert "the script's total 94371840" in whole.reason
    # A table step of one statement runs as one job and is judged on it, as before.
    single = steps["build_mart_asset_approvals"]
    assert not single.script
    [judged] = release_proof.judge_steps([single], [job("build_mart_asset_approvals", 60 * MIB)], run_id=WINNER,
                                         empty_sources=set(), inventory=lambda _: None)
    assert (judged.passed, judged.category, judged.measured) == (True, "billed", 60 * MIB)
    assert release_proof.swap_step().script


@pytest.mark.parametrize("sql, script", [
    ("SELECT 1", False), ("SELECT 1;", False), ("SELECT ';' AS x", False), ("SELECT 1; -- end;\n", False),
    ("BEGIN TRANSACTION; SELECT 1; COMMIT TRANSACTION", True), ("DELETE FROM t WHERE TRUE; SELECT 1", True)])
def test_a_rendered_step_is_a_script_when_the_runners_split_finds_more_than_one_statement(sql, script):
    assert release_proof.submits_script(sql) is script


def test_the_anchor_step_fixture_is_the_anchors_manifest():
    import yaml

    if not commit_present(PRODUCT, V220_COMMIT):
        pytest.skip("the anchor's commit is not in this clone")
    shown = show(PRODUCT, V220_COMMIT + ":products/pmax-performance-pack/src/pmax_pack/manifest.yaml")
    names = [step["name"] for step in yaml.safe_load(shown)["steps"]]
    fixture = json.loads((PRODUCT / "deploy/tests/fixtures/anchor-manifest-steps.json").read_text())["steps"]
    assert fixture == names


GROUP = "memory group (/sys/fs/cgroup/memory.peak)"


def stage_rows(extract=(900, GROUP), load=(700, GROUP)):
    def detail(memory):
        return json.dumps({"memory": {"peak_bytes": memory[0] * 1024 * 1024, "source": memory[1]}} if memory else {})
    return [{"stage": "extract", "status": "SUCCESS", "detail": detail(extract)},
            {"stage": "load", "status": "SUCCESS", "detail": detail(load)}]


def test_memory_passes_only_on_the_memory_group_inside_the_budget():
    lines, failures = release_proof.judge_memory(stage_rows())
    assert failures == [] and "inside the budget" in lines[-1]
    lines, failures = release_proof.judge_memory(stage_rows(load=(1537, GROUP)))
    assert failures and "load stage's memory group peak is above the budget" in failures[0]
    # A figure that is not the memory group sees less than the group: inside
    # the budget it is a lower bound, no measure; above it, it fails.
    lines, failures = release_proof.judge_memory(stage_rows(extract=(100, "peak resident size plus peak spool bytes")))
    assert failures == [] and "a lower bound of the run's memory, not its measure" in lines[-1]
    assert "scripts/stress_breakdown_extract.py" in lines[-1]
    assert not any("never a pass" in line for line in lines)
    lines, failures = release_proof.judge_memory(stage_rows(extract=(1900, "peak resident size plus peak spool bytes")))
    assert failures == [f"the extract stage's peak of {1900 * 1024 * 1024} bytes from peak resident size plus peak "
                        "spool bytes, which sees less than the memory group, is above the budget of 1610612736 bytes"]
    lines, failures = release_proof.judge_memory(stage_rows(extract=None))
    assert failures == ["the run's extract stage recorded no memory peak"]
    lines, failures = release_proof.judge_memory(stage_rows()[:1])
    assert failures == ["the run's load stage has no SUCCESS record"]


def load(elapsed_ms="300000", **extra):
    return {"job_id": "load-1", "job_type": "LOAD", "state": "DONE", "error_reason": None, "elapsed_ms": elapsed_ms,
            **extra}


def test_the_run_and_each_load_end_inside_their_timeouts():
    start = datetime(2026, 9, 18, 1, tzinfo=timezone.utc)
    loads = [load()]
    assert release_proof.judge_durations(started_at=start, finished_at=start + timedelta(seconds=1800),
                                         jobs=loads)[1] == []
    assert release_proof.judge_durations(started_at=start, finished_at=start + timedelta(seconds=1801),
                                         jobs=loads)[1]
    assert release_proof.judge_durations(started_at=start, finished_at=start,
                                         jobs=[load("300001")])[1]
    assert release_proof.judge_durations(started_at=start, finished_at=start, jobs=[])[1] == [
        "the job history shows no load job of the run; every run loads its coverage"]


def test_half_the_task_timeout_is_half_of_phase_50s():
    assert "JOB_TASK_TIMEOUT=1h\n" in (PRODUCT / "deploy/phases/50-build-deploy.sh").read_text()
    assert release_proof.TASK_TIMEOUT_SECONDS == 3600


def test_the_population_reads_parse_and_the_job_history_names_project_and_region():
    sys.path.insert(0, str(PRODUCT / "scripts"))
    import lint_plan_commands

    for sql in (release_proof.winner_sql("p", "ops"), release_proof.clock_sql(),
                release_proof.coverage_sql("p", "raw"), release_proof.asset_links_sql("p", "raw"),
                release_proof.table_rows_sql("p", "rep", ("a", "b")),
                release_proof.population_jobs_sql("p", "EU"), release_proof.stages_sql("p", "ops")):
        assert lint_plan_commands.check_sql(sql) == []
        assert lint_plan_commands.split_bash_quoted(release_proof.bash_words(["bq", sql]))[1] == sql
    assert "`p`.`region-eu`.INFORMATION_SCHEMA.JOBS" in release_proof.population_jobs_sql("p", "EU")
    assert release_proof.published_tables() == tuple(__import__("rollback_release").reporting_ddl_steps())
    assert len(release_proof.published_tables()) == 14


# Phase 88: the twin proof after the candidate's and the anchor's rebuilds.

CANDIDATE = "rebuild-2026-09-18-20260918-070000000000-c88-0123456789abcdef"
ANCHOR = "rebuild-2026-09-18-20260918-080000000000-a88-0123456789abcdef"


def twin_judge(steps, jobs, run_id, empty=(), inventory=lambda name: None):
    return release_proof.judge_steps(steps, jobs, run_id=run_id, empty_sources=set(empty), inventory=inventory)


def run_job(run_id, step_name, billed, **extra):
    return job(step_name, billed, job_id=f"pmax_{run_id}_{step_name}_aaaa-1", **extra)


def test_the_twin_rebuild_judges_a_billed_step_on_the_larger_of_its_two_readings():
    # In units of 4 MiB, so the bills lie above the upper band's reference bill.
    U = 4 * 1024 * 1024
    steps = [step("build_a", 1000 * U), step("build_b", 1000 * U), step("build_c", 1000 * U), step("mart_d", 0, kind="ddl"),
             step("build_e", 1000 * U, sources=("breakdown_country",))]
    # Phase 88 reads the population run with the same sources without rows as the rebuild.
    population = twin_judge(steps, [run_job(WINNER, "build_a", 40 * U), run_job(WINNER, "build_b", 100 * U),
                                    run_job(WINNER, "build_c", 30 * U), run_job(WINNER, "build_e", 900 * U)],
                            WINNER, empty=("breakdown_country",))
    # The twin rebuild bills build_a more, answers build_b from the cache and
    # bills build_c as little as the population run did.
    rebuild = twin_judge(steps, [run_job(CANDIDATE, "build_a", 300 * U), run_job(CANDIDATE, "build_b", 0, cache=True),
                                 run_job(CANDIDATE, "build_c", 30 * U), run_job(CANDIDATE, "build_e", 900 * U)],
                         CANDIDATE, empty=("breakdown_country",), inventory=lambda name: None)
    judged = {item.step: item for item in release_proof.judge_twin_caps(rebuild, population)}
    assert (judged["build_a"].category, judged["build_a"].measured, judged["build_a"].passed) == ("billed", 300 * U, True)
    # On the population run alone build_a's cap is 25 times its bill: the
    # larger reading decides.
    assert {item.step: item.passed for item in population}["build_a"] is False
    # A cached statement says nothing; the step is judged on its other reading.
    assert (judged["build_b"].category, judged["build_b"].measured, judged["build_b"].passed) == ("billed", 100 * U, True)
    # Out of band in both readings: the cap is 33 times the larger.
    assert (judged["build_c"].measured, judged["build_c"].passed) == (30 * U, False)
    assert "outside 2 to 20 times" in judged["build_c"].reason
    # A DDL step that ran no job and a step on a source without rows keep the
    # twin's own verdict.
    assert (judged["mart_d"].category, judged["mart_d"].passed) == ("ran no job", True)
    assert (judged["build_e"].category, judged["build_e"].passed) == ("source without rows", True)


def test_a_failed_twin_job_fails_its_step_whatever_the_population_run_billed():
    steps = [step("build_a", 1000)]
    population = twin_judge(steps, [run_job(WINNER, "build_a", 100)], WINNER)
    rebuild = twin_judge(steps, [run_job(CANDIDATE, "build_a", 100, error="invalidQuery")], CANDIDATE)
    [judged] = release_proof.judge_twin_caps(rebuild, population)
    assert (judged.passed, judged.category) == (False, None)
    assert "invalidQuery" in judged.reason


def test_a_population_reread_short_of_a_class_fails_the_twin_step():
    steps = [step("build_a", 1000 * MIB)]
    rebuild = twin_judge(steps, [run_job(CANDIDATE, "build_a", 100 * MIB)], CANDIDATE)
    # On its own reading the twin's step passes.
    assert rebuild[0].passed
    for reread, needle in (
            ([], "ran no job, and only a DDL step may"),
            ([run_job(WINNER, "build_a", 100 * MIB, error="invalidQuery")], "invalidQuery"),
            ([dict(run_job(WINNER, "build_a", 0), total_bytes_billed=None)], "names no billed bytes")):
        population = twin_judge(steps, reread, WINNER)
        [judged] = release_proof.judge_twin_caps(rebuild, population)
        assert (judged.passed, judged.category, judged.measured) == (False, None, None)
        assert "the population run's reread in the job history is incomplete" in judged.reason
        assert needle in judged.reason
    # A reread that names no verdict for the step fails it too.
    [judged] = release_proof.judge_twin_caps(rebuild, [])
    assert not judged.passed and "names no verdict for the step" in judged.reason


def evidence(tmp_path, *entries, image="img@sha256:1"):
    path = tmp_path / "population-evidence-sha256-1.json"
    path.write_text(json.dumps({"image_digest": image, "entries": list(entries)}))
    return path


ENTRY = {"run_day": "2026-09-18", "run_id": WINNER, "t": "2026-09-18T06:00:00.000000Z",
         "table_rows": {"campaign_truth": 10}}
EXPORTS = {"run_id": WINNER, "t": "2026-09-18T06:00:00.000000Z", "table_rows": '{"campaign_truth":10}'}


def test_phase88_requires_the_last_population_entry_to_be_this_launchs_exports(tmp_path):
    path = evidence(tmp_path, dict(ENTRY, run_id="an-earlier-run"), ENTRY)
    assert release_proof.check_population_exports(path, image="img@sha256:1", day=date(2026, 9, 18),
                                                  **EXPORTS) == ENTRY


@pytest.mark.parametrize("change, needle", [
    ({"run_id": ""}, "are not all set"),
    ({"t": ""}, "are not all set"),
    ({"table_rows": ""}, "are not all set"),
    ({"table_rows": "not json"}, "not a JSON object"),
    ({"run_id": "another-run"}, "names the run_id"),
    ({"t": "2026-09-18T07:00:00.000000Z"}, "names the t"),
    ({"table_rows": '{"campaign_truth":11}'}, "names the table_rows"),
])
def test_phase88_refuses_exports_the_last_population_entry_does_not_hold(tmp_path, change, needle):
    path = evidence(tmp_path, ENTRY)
    with pytest.raises(release_proof.ProofStop, match=needle):
        release_proof.check_population_exports(path, image="img@sha256:1", day=date(2026, 9, 18),
                                               **{**EXPORTS, **change})


def test_phase88_refuses_an_entry_of_another_day_or_another_image_or_none(tmp_path):
    kwargs = dict(image="img@sha256:1", **EXPORTS)
    with pytest.raises(release_proof.ProofStop, match="names the run_day"):
        release_proof.check_population_exports(evidence(tmp_path, ENTRY), day=date(2026, 9, 19), **kwargs)
    with pytest.raises(release_proof.ProofStop, match="not this image's list"):
        release_proof.check_population_exports(evidence(tmp_path, ENTRY, image="other@sha256:2"),
                                               day=date(2026, 9, 18), **kwargs)
    with pytest.raises(release_proof.ProofStop, match="not this image's list"):
        release_proof.check_population_exports(evidence(tmp_path), day=date(2026, 9, 18), **kwargs)
    with pytest.raises(release_proof.ProofStop, match="is missing"):
        release_proof.check_population_exports(tmp_path / "none.json", day=date(2026, 9, 18), **kwargs)


class Reader:
    """twin_diff's BigQueryReader on a dict: table -> rows."""

    def __init__(self, tables):
        self.tables = tables

    def schema(self, dataset, table):
        return [("account_id", "STRING", "NULLABLE"), ("campaign_id", "STRING", "NULLABLE"),
                ("clicks", "INT64", "NULLABLE"), ("cost", "FLOAT64", "NULLABLE"), ("run_id", "STRING", "NULLABLE")]

    def rows(self, dataset, table):
        return iter(self.tables[table])

    def describe(self, dataset):
        return dataset


def snapshot(folder, tables, run_id, *, changed=None, other=None):
    sys.path.insert(0, str(PRODUCT / "scripts"))
    import twin_diff

    def rows(table):
        run = other[1] if other and table == other[0] else run_id
        clicks = 6 if table == changed else 5
        return [{"account_id": "1", "campaign_id": "1", "clicks": clicks, "cost": 1.5, "run_id": run},
                {"account_id": "1", "campaign_id": "2", "clicks": 7, "cost": 2.25, "run_id": run}]

    return twin_diff.write_snapshot(Reader({table: rows(table) for table in tables}),
                                    [("reporting", table) for table in tables], folder)


def test_on_snapshots_of_fourteen_and_eight_tables_the_diff_passes_only_with_the_eight_names(tmp_path):
    fourteen, eight = release_proof.published_tables(), release_proof.anchor_tables()
    assert len(eight) == 8 and set(eight) < set(fourteen)
    a = snapshot(tmp_path / "candidate", fourteen, CANDIDATE).parent
    b = snapshot(tmp_path / "anchor", eight, ANCHOR).parent
    twin_diff = PRODUCT / "scripts/twin_diff.py"
    command = release_proof.diff_command(twin_diff, a, b, eight)
    assert command[command.index("--tables") + 1:] == list(eight) and "--expect" not in command
    # The diff ignores run ids: two snapshots of different runs compare equal.
    assert subprocess.run(command, capture_output=True, text=True).returncode == 0
    unnamed = command[:command.index("--tables")]
    result = subprocess.run(unnamed, capture_output=True, text=True)
    assert result.returncode == 1
    assert all(re.search(rf"{table}\s+missing in b", result.stdout) for table in set(fourteen) - set(eight))
    # One changed cell in one of the eight fails the named diff.
    c = snapshot(tmp_path / "changed", eight, ANCHOR, changed=eight[2]).parent
    assert subprocess.run(release_proof.diff_command(twin_diff, a, c, eight),
                          capture_output=True, text=True).returncode == 1


def test_each_snapshot_is_checked_for_its_own_run_first(tmp_path):
    eight = release_proof.anchor_tables()
    good = snapshot(tmp_path / "good", eight, ANCHOR)
    assert release_proof.check_run_ids(release_proof.snapshot_run_ids(good, eight), ANCHOR, "the anchor's") == []
    stale = snapshot(tmp_path / "stale", eight, ANCHOR, other=(eight[-1], CANDIDATE))
    with pytest.raises(release_proof.ProofStop, match=rf"another run than {ANCHOR}: {eight[-1]} \({CANDIDATE}\)"):
        release_proof.check_run_ids(release_proof.snapshot_run_ids(stale, eight), ANCHOR, "the anchor's")
    # An empty table holds no run id and is named as empty.
    sys.path.insert(0, str(PRODUCT / "scripts"))
    import twin_diff

    empty = twin_diff.write_snapshot(Reader({table: [] for table in eight}),
                                     [("reporting", table) for table in eight], tmp_path / "empty")
    assert release_proof.check_run_ids(release_proof.snapshot_run_ids(empty, eight), ANCHOR, "x") == sorted(eight)
    with pytest.raises(release_proof.ProofStop, match="holds no table"):
        release_proof.snapshot_run_ids(good, (*eight, "placements"))


def test_the_twin_commands_name_the_twin_and_each_table():
    command = release_proof.snapshot_command(PRODUCT / "scripts/twin_diff.py", "config.yaml", Path("out"),
                                             ("a", "b"))
    assert command[:3] == ["env", "CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT=", "uv"]
    assert command[6:] == ["snapshot", "--config", "config.yaml", "--twin", "--out", "out", "--tables", "a", "b"]
    checker = release_proof._checker_command(Path("check.py"), "config.yaml", "EU", date(2026, 9, 18), "T", "R",
                                             twin=True)
    assert checker[6:] == ["--config", "config.yaml", "--twin", "--location", "EU", "--as-of", "2026-09-18",
                           "--raw-as-of", "T", "--expect-run-id", "R"]
    assert "--twin" not in release_proof._checker_command(Path("check.py"), "c", "EU", date(2026, 9, 18), "T", "R")


def test_the_proof_is_merged_into_the_rehearsal_record(tmp_path):
    record = tmp_path / "rehearsal.json"
    record.write_text(json.dumps({"rehearsal_passed": False, "release_proof_passed": False}))
    release_proof.update_proof(record, {"run_day": "2026-09-18"})
    release_proof.update_proof(record, {"checker": {"passed": False}})
    assert json.loads(record.read_text()) == {
        "rehearsal_passed": False, "release_proof_passed": False,
        "proof": {"run_day": "2026-09-18", "checker": {"passed": False}}}


# Phases 89 and 95: the re-check before the two live actions, and in phase 95
# the proof record and the signed review's rebuild once more. Their places on
# the ladder and their stops run in the plan harness; each rule is told apart
# here.

POPULATION = "run-2026-09-18-20260918-000000000000-ldo-20260918000000-1"
POPULATION_T = "2026-09-18T06:00:00.000000Z"
TAGS = ["d88-0123456789abcdef", "c88-0123456789abcdef", "a88-0123456789abcdef"]
CANDIDATE_IMAGE = "europe-west1-docker.pkg.dev/p/pmax-pack/pmax-pack@sha256:" + "c" * 64


def published_counts(empty=("product_groups",)):
    return {table: 0 if table in empty else 10 for table in release_proof.published_tables()}


def publication(counts=None, *, run_id=POPULATION, as_of="2026-09-18", changes=None):
    """The publication read as bq prints it: one row per table, all strings."""
    rows = []
    for table, count in (counts or published_counts()).items():
        row = {"table_name": table, "row_count": str(count), "run_rows": str(count),
               "run_ids": "1" if count else "0", "run_id": run_id if count else None,
               "as_of_rows": str(count), "as_of_days": "1" if count else "0", "as_of": as_of if count else None}
        row.update((changes or {}).get(table, {}))
        rows.append(row)
    return rows


# The full run ids phase 88 proved for its three tags, in the ladder's shell.
PROVED = [f"rebuild-2026-09-18-20260918-07000000000{n}-{tag}" for n, tag in enumerate(TAGS)]


def ledger_run(run_id, *, status="SUCCESS", mode="rebuild", as_of="2026-09-18", first="2026-09-18T07:00:00Z"):
    """A run of the ledger read since T, as bq prints it."""
    return {"run_id": run_id, "first_event": first, "status": status, "mode": mode, "as_of": as_of}


def tagged_ledger(*extra):
    # The anchor's rebuild republished the twin's own reporting date.
    return [ledger_run(run_id, as_of="2026-09-17" if run_id.endswith(TAGS[2]) else "2026-09-18")
            for run_id in PROVED] + list(extra)


def judge_recheck(**changes):
    values = dict(job_image=CANDIDATE_IMAGE, publication=publication(), image=CANDIDATE_IMAGE, day=DAY,
                  run_id=POPULATION, table_rows=published_counts())
    values.update(changes)
    return release_proof.judge_recheck(**values)


def judge_ledger(ledger):
    return release_proof.judge_ledger(ledger, runs=release_proof.recheck_runs(TAGS, PROVED), day=DAY)


def test_an_untouched_publication_passes_the_recheck():
    assert judge_recheck() == []
    assert judge_ledger(tagged_ledger()) == ([], [])


@pytest.mark.parametrize("ledger, needle", [
    # Two ids with the candidate's tag, neither of the anchor or the dry run.
    ([ledger_run(PROVED[1]), ledger_run(PROVED[1].replace("070000000001", "070000000009"))],
     "carries a tag of this launch but is not the run phase 88 proved"),
    (tagged_ledger(ledger_run("rebuild-2026-09-18-20260918-090000000000-d88-ffffffffffffffff")),
     "is no run this launch started"),
    (tagged_ledger(ledger_run("run-2026-09-18-20260918-090000000000", mode="run")), "is no run this launch started"),
    # The dry run found the lease held: its execution exited 0.
    ([ledger_run(PROVED[0], status="SKIPPED"), *tagged_ledger()[1:]],
     "the dry run " + PROVED[0] + " ended 'SKIPPED' as a 'rebuild' run, not a SUCCESS of a rebuild"),
    ([ledger_run(PROVED[0], as_of="2026-09-17"), *tagged_ledger()[1:]],
     "the dry run " + PROVED[0] + " has the as_of '2026-09-17', not the run day 2026-09-18"),
    ([*tagged_ledger()[:1], ledger_run(PROVED[1], mode="run"), *tagged_ledger()[2:]],
     "the candidate's twin rebuild " + PROVED[1] + " ended 'SUCCESS' as a 'run' run"),
    ([*tagged_ledger()[:2], ledger_run(PROVED[2], status="FAILED")], "the anchor's twin rebuild"),
])
def test_the_ledger_since_t_holds_exactly_the_three_runs_phase_88_proved(ledger, needle):
    failures, _ = judge_ledger(ledger)
    assert any(needle in failure for failure in failures), failures


def test_a_proved_run_the_ledger_read_lacks_is_an_incomplete_read():
    assert judge_ledger([]) == ([], [f"{role} {run_id} has no row in the ledger since T" for role, run_id in zip(
        ("the dry run", "the candidate's twin rebuild", "the anchor's twin rebuild"), PROVED)])
    running = [*tagged_ledger()[:2], ledger_run(PROVED[2], status=None, mode=None, as_of=None)]
    assert judge_ledger(running) == ([], [f"the anchor's twin rebuild {PROVED[2]} has no exit row in the ledger "
                                          "since T"])


@pytest.mark.parametrize("run_ids, needle", [
    ([], "the full run id phase 88 of this launch proved for the dry run"),
    (PROVED[:2], "for the anchor's twin rebuild (a88-0123456789abcdef), not none"),
    ([PROVED[0], PROVED[1], PROVED[1]], "not ['" + PROVED[1] + "', '" + PROVED[1] + "']"),
    (PROVED + ["run-x"], "takes the three run ids phase 88 of this launch proved"),
])
def test_the_recheck_needs_the_run_id_phase_88_proved_for_each_tag(run_ids, needle):
    with pytest.raises(release_proof.ProofStop, match=re.escape(needle)):
        release_proof.recheck_runs(TAGS, run_ids)


@pytest.mark.parametrize("changes, needle", [
    ({"job_image": "r/p@sha256:" + "d" * 64}, "the job runs the image"),
    ({"job_image": ""}, "the job runs the image 'none'"),
    ({"publication": publication(run_id="run-2026-09-18-20260918-090000000000")},
     "carries the run 'run-2026-09-18-20260918-090000000000'"),
    ({"publication": publication(changes={"search_terms": {"row_count": "11", "run_rows": "11",
                                                            "as_of_rows": "11"}})},
     "search_terms holds 11 rows, not the 10 phase 75 counted"),
    ({"publication": publication(changes={"product_groups": {"row_count": "3", "run_rows": "3", "run_ids": "1",
                                                              "run_id": POPULATION, "as_of_rows": "3",
                                                              "as_of_days": "1", "as_of": "2026-09-18"}})},
     "product_groups was empty when phase 75 counted it and holds 3 rows now"),
    ({"publication": publication(changes={"countries": {"run_ids": "2"}})}, "(2 run ids)"),
    ({"publication": publication(changes={"countries": {"run_rows": "9"}})}, "countries carries the run"),
    ({"publication": publication(as_of="2026-09-19")}, "carries the as_of '2026-09-19', not the run day"),
    ({"publication": publication(changes={"placements": {"as_of_days": "2"}})}, "placements carries the as_of"),
    ({"publication": publication()[:-1]}, "not the fourteen tables phase 75 counted"),
])
def test_the_recheck_refuses_a_publication_phase_75_did_not_check(changes, needle):
    failures = judge_recheck(**changes)
    assert any(needle in failure for failure in failures), failures


def test_the_recheck_reads_parse_and_only_read():
    sys.path.insert(0, str(PRODUCT / "scripts"))
    import lint_plan_commands

    for sql in (release_proof.publication_sql("p", "rep", release_proof.published_tables()),
                release_proof.ledger_since_sql("p", "ops")):
        assert lint_plan_commands.check_sql(sql) == []
        assert lint_plan_commands.split_bash_quoted(release_proof.bash_words(["bq", sql]))[1] == sql
        assert re.match(r"^(SELECT|WITH) ", sql)
        assert not re.search(r"\b(INSERT|MERGE|UPDATE|DELETE|CREATE|DROP|ALTER)\b", sql)
    assert release_proof.job_image_command("p", "europe-west1")[2:7] == ["gcloud", "run", "jobs", "describe",
                                                                         "pmax-pack-daily"]


def test_the_ledger_read_names_every_run_with_a_row_since_t():
    from sql.harness import run

    t = "2026-09-18 06:00:00"
    drill = "run-2026-09-18-20260918-000000000000-ldo-20260918000000-1"
    tagged = [f"rebuild-2026-09-18-20260918-07000000000{n}-{tag}" for n, tag in enumerate(TAGS)]
    hand = "run-2026-09-18-20260918-090000000000"
    # A run by hand that started before T and exited after it.
    straddling = "rebuild-2026-09-18-20260918-055900000000"
    rows = run_rows(drill, start="2026-09-18 05:00:00", end="2026-09-18 05:50:00", mode="run")
    for run_id in tagged:
        rows += run_rows(run_id, start="2026-09-18 07:00:00", end="2026-09-18 07:10:00")
    rows += run_rows(hand, start="2026-09-18 09:00:00", end="2026-09-18 09:10:00", mode="run")
    rows += run_rows(straddling, start="2026-09-18 05:59:00", end="2026-09-18 06:10:00")
    # A run that found the lease held writes its exit row only.
    skipped = "run-2026-09-18-20260918-093000000000"
    rows.append((skipped, "EXITED", "SKIPPED", "fp", None, IMAGE, "run", "2026-09-18 09:30:00"))
    # A run that has not exited yet.
    running = "rebuild-2026-09-18-20260918-095000000000"
    rows.append((running, "STARTED", None, "fp", None, IMAGE, "rebuild", "2026-09-18 09:50:00"))
    found = run(ledger(rows, []), release_proof.ledger_since_sql("p", "pmax_ops"), {"t": t})
    assert sorted(row["run_id"] for row in found) == sorted(tagged + [hand, straddling, skipped, running])
    by_run = {row["run_id"]: row for row in found}
    assert {key: by_run[tagged[0]][key] for key in ("status", "mode", "as_of", "first_event")} == {
        "status": "SUCCESS", "mode": "rebuild", "as_of": "2026-09-18", "first_event": "2026-09-18T07:00:00.000000Z"}
    assert (by_run[skipped]["status"], by_run[running]["status"]) == ("SKIPPED", None)
    failures, _ = release_proof.judge_ledger(found, runs=dict(zip(tagged, TAGS)), day=DAY)
    assert [failure.split("'")[1] for failure in failures] == [row["run_id"] for row in found
                                                               if row["run_id"] not in tagged]


def test_the_publication_read_counts_each_table_its_runs_and_its_days():
    import duckdb
    from sql.harness import create_table, run

    connection = duckdb.connect(":memory:")
    columns = [("run_id", "VARCHAR"), ("as_of", "DATE")]
    create_table(connection, "search_terms", columns, [(POPULATION, "2026-09-18")] * 3)
    create_table(connection, "countries", columns, [(POPULATION, "2026-09-18"), ("other", "2026-09-17")])
    create_table(connection, "product_groups", columns, [])
    found = {row["table_name"]: row for row in run(connection, release_proof.publication_sql(
        "p", "rep", ("search_terms", "countries", "product_groups")), {})}
    assert (found["search_terms"]["row_count"], found["search_terms"]["run_ids"], found["search_terms"]["run_id"],
            found["search_terms"]["as_of"]) == (3, 1, POPULATION, "2026-09-18")
    assert (found["countries"]["run_ids"], found["countries"]["as_of_days"]) == (2, 2)
    assert (found["product_groups"]["row_count"], found["product_groups"]["run_id"]) == (0, None)


class LiveCloud:
    """The three reads of the re-check, answered from canned outputs. With
    ``ledger_reads`` each ledger read gives the next answer of the list (the
    last one again once it is used up), each a list of rows or bq's printed
    text."""

    def __init__(self, job_image=CANDIDATE_IMAGE, publication_rows=None, ledger_rows=None, ledger_reads=None):
        self.answers = {"describe": job_image + "\n", "publication": json.dumps(publication_rows or publication())}
        reads = ledger_reads or [tagged_ledger() if ledger_rows is None else ledger_rows]
        self.ledger = [read if isinstance(read, str) else json.dumps(read) for read in reads]
        self.commands = []

    def __call__(self, command):
        self.commands.append(command)
        if "describe" in command:
            return self.answers["describe"]
        if "UNION ALL" in command[-1]:
            return self.answers["publication"]
        return self.ledger.pop(0) if len(self.ledger) > 1 else self.ledger[0]

    def ledger_reads(self):
        return [command for command in self.commands if "event_ts >= TIMESTAMP(@t)" in command[-1]]


def live_config():
    return SimpleNamespace(deployment=SimpleNamespace(project="p", bigquery_location="EU"), env="prod",
                           datasets=SimpleNamespace(reporting="pmax_reporting", ops="pmax_ops"))


def recheck(cloud, sleeps=None, **changes):
    values = dict(place="89", day=DAY, image=CANDIDATE_IMAGE, region="europe-west1",
                  population_run_id=POPULATION, population_t=POPULATION_T,
                  population_rows=json.dumps(published_counts()), tags=TAGS, run_ids=PROVED, plan=False, run=cloud,
                  sleep=(sleeps if sleeps is not None else []).append)
    values.update(changes)
    release_proof.recheck(live_config(), **values)


def test_the_recheck_reads_as_the_operator_starts_nothing_and_writes_nothing(capsys):
    cloud = LiveCloud()
    recheck(cloud)
    assert "PROOF  RE-CHECK  the job runs" in capsys.readouterr().out
    assert len(cloud.commands) == 3
    for command in cloud.commands:
        assert command[:2] == ["env", "CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT="]
        assert command[2] in ("gcloud", "bq")
        assert "execute" not in command and "update" not in command
    image, publication_read, ledger_read = cloud.commands
    assert image[2:7] == ["gcloud", "run", "jobs", "describe", "pmax-pack-daily"]
    for read in (publication_read, ledger_read):
        assert "--label=stage:ladder-89" in read and "query" in read
        assert not re.search(r"\b(INSERT|MERGE|UPDATE|DELETE|CREATE|DROP|ALTER)\b", read[-1])
    assert f"--parameter=t:TIMESTAMP:{POPULATION_T}" in ledger_read
    assert "`p.pmax_ops.runs`" in ledger_read[-1]


@pytest.mark.parametrize("cloud, needle", [
    (LiveCloud(job_image="r/p@sha256:" + "d" * 64), "the job runs the image"),
    (LiveCloud(publication_rows=publication(run_id="run-by-hand")), "carries the run 'run-by-hand'"),
    (LiveCloud(ledger_rows=tagged_ledger({"run_id": "run-by-hand", "first_event": "x"})),
     "the run 'run-by-hand' has a ledger row since T"),
    (LiveCloud(ledger_rows=[ledger_run(PROVED[0], status="SKIPPED"), *tagged_ledger()[1:]]),
     "the dry run " + PROVED[0] + " ended 'SKIPPED'"),
])
def test_the_recheck_stops_the_launch_on_any_difference(cloud, needle):
    sleeps = []
    with pytest.raises(release_proof.ProofStop, match=re.escape(needle)) as stop:
        recheck(cloud, sleeps)
    assert "start it again" in str(stop.value)
    # A difference is no incomplete read: it is not read again.
    assert (len(cloud.ledger_reads()), sleeps) == (1, [])


@pytest.mark.parametrize("output, needle", [("", "the ledger read printed nothing, which is no answer"),
                                            ("  \n", "printed nothing"), ("Waiting on job", "is not JSON"),
                                            ('{"run_id": "x"}', "is not a list of rows")])
def test_a_ledger_read_that_does_not_answer_is_refused(output, needle):
    cloud = LiveCloud(ledger_rows=output)
    with pytest.raises(release_proof.ProofStop, match=re.escape(needle)):
        recheck(cloud)


def test_an_incomplete_ledger_read_is_read_again_and_then_passes_or_refuses(capsys):
    # The anchor's rebuild has no exit row in the first read and has it in the second.
    early = [*tagged_ledger()[:2], ledger_run(PROVED[2], status=None, mode=None, as_of=None)]
    cloud, sleeps = LiveCloud(ledger_reads=[early, tagged_ledger()]), []
    recheck(cloud, sleeps)
    assert (len(cloud.ledger_reads()), sleeps) == (2, [release_proof.RECHECK_WAIT_SECONDS])
    assert "the ledger read 1 is incomplete" in capsys.readouterr().out
    # A read that never holds all three refuses after the bound.
    cloud, sleeps = LiveCloud(ledger_rows=[]), []
    with pytest.raises(release_proof.ProofStop, match="has no row in the ledger since T after 3 reads"):
        recheck(cloud, sleeps)
    assert len(cloud.ledger_reads()) == release_proof.RECHECK_READS == 3
    assert sleeps == [release_proof.RECHECK_WAIT_SECONDS] * 2


@pytest.mark.parametrize("changes, needle", [
    ({"population_run_id": ""}, "are not all set"),
    ({"population_t": ""}, "are not all set"),
    ({"population_rows": ""}, "are not all set"),
    ({"population_t": "yesterday"}, "is not a time"),
    ({"population_rows": '{"campaign_truth": 10}'}, "does not count the fourteen"),
    ({"tags": TAGS[:2]}, "needs the tags phase 88 of this launch gave"),
    ({"tags": TAGS + ["d88-ffffffffffffffff"]}, "needs the tags"),
    ({"tags": ["p70-0123456789abcdef", *TAGS[1:]]}, "needs the tags"),
    ({"run_ids": PROVED[1:]}, "the full run id phase 88 of this launch proved for the dry run"),
    ({"run_ids": [PROVED[0], PROVED[1], PROVED[2].replace("a88-", "c88-")]}, "for the candidate's twin rebuild"),
])
def test_the_recheck_refuses_without_this_launchs_values_before_any_read(changes, needle):
    cloud = LiveCloud()
    with pytest.raises(release_proof.ProofStop, match=needle):
        recheck(cloud, **changes)
    assert cloud.commands == []


def test_the_recheck_plan_prints_its_three_reads_and_reads_nothing(capsys):
    cloud = LiveCloud()
    recheck(cloud, plan=True, place="95", population_run_id="", population_t="", population_rows="", tags=[])
    lines = capsys.readouterr().out.splitlines()
    assert cloud.commands == []
    assert [line.split()[3:6] for line in lines[:3]] == [["gcloud", "run", "jobs"], ["bq", "--headless=true",
                                                         "--project_id=p"], ["bq", "--headless=true", "--project_id=p"]]
    assert "--label=stage:ladder-95" in lines[1]
    assert lines[3].startswith("PLAN  RE-CHECK  require the job on")


REVIEWED = "rebuild-2026-09-18-20260918-010000000000-p70-0123456789abcdef"
GENERATION = "a" * 32


def validation(tmp_path, started, **changes):
    """Phase 85's validation record of a GO review, with every field it writes."""
    path = tmp_path / "signed-review-validation.json"
    path.write_text(json.dumps({"validated": True, "decision": "GO", "image_digest": CANDIDATE_IMAGE,
                                "run_id": REVIEWED, "recorded_run_started_at": started,
                                "report_uri": f"gs://b/reports/p/{REVIEWED}.md",
                                "parity_run_id": "parity-1234567890-2026-09-17", "reviewer": "operator@example.test",
                                "reviewed_at": "2026-09-18T12:00:00+00:00",
                                "validated_at": "2026-09-18T12:01:00+00:00", **changes}, indent=2, sort_keys=True)
                    + "\n")
    return path


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def check_review_rebuild(review, population, record, **values):
    """The review check with the sha256 the launch kept for ``review``."""
    values.setdefault("review_sha256", sha256(review))
    return release_proof.check_review_rebuild(review, population, record, **values)


def kept_rebuild(tmp_path, started, run_id=REVIEWED, **changes):
    """The rebuild record phase 70 kept for the review, as it writes it."""
    path = tmp_path / "upgrade-rebuild-evidence.json"
    path.write_text(json.dumps({"run_id": run_id, "image_digest": CANDIDATE_IMAGE, "mode": "rebuild",
                                "status": "SUCCESS", "started_at": started, **changes}))
    return path


def first_population(tmp_path, *starts, generation=GENERATION):
    return evidence(tmp_path, *({"run_id": f"population-{n}", "started_at": start, "generation": generation}
                                for n, start in enumerate(starts)), image=CANDIDATE_IMAGE)


def review_check(tmp_path, started, population, *, generation=GENERATION, **changes):
    return check_review_rebuild(
        validation(tmp_path, started, **changes), population,
        kept_rebuild(tmp_path, started.replace("+00:00", "Z"), run_id=changes.get("run_id", REVIEWED)),
        image=CANDIDATE_IMAGE, generation=generation)


def test_a_review_of_a_rebuild_before_the_first_population_run_is_refused(tmp_path):
    # Launch 1's rebuild ran before launch 1's population run; launch 4's after three of them.
    population = first_population(tmp_path, "2026-09-18T05:00:00.000000Z", "2026-09-18T09:00:00.000000Z")
    with pytest.raises(release_proof.ProofStop, match="not after the first population run of this generation, "
                                                       "population-0") as stop:
        review_check(tmp_path, "2026-09-18T04:00:00+00:00", population)
    assert "shows nothing of what the population runs loaded" in str(stop.value)
    assert review_check(tmp_path, "2026-09-18T10:00:00+00:00", population, run_id="rebuild-four") == "rebuild-four"
    # The first entry decides, not a later one.
    assert review_check(tmp_path, "2026-09-18T06:00:00+00:00", population,
                        run_id="rebuild-between") == "rebuild-between"


def test_a_review_of_a_rebuild_that_started_with_the_first_population_run_is_refused(tmp_path):
    population = first_population(tmp_path, "2026-09-18T05:00:00Z")
    with pytest.raises(release_proof.ProofStop, match="not after the first population run"):
        review_check(tmp_path, "2026-09-18T05:00:00+00:00", population)
    assert review_check(tmp_path, "2026-09-18T05:00:01+00:00", population) == REVIEWED


def test_the_review_check_reads_only_the_population_runs_of_the_active_generation(tmp_path):
    # An earlier generation of the same image ran its population before this
    # generation's rebuild; this generation's first population run came after.
    earlier = {"run_id": "population-old", "started_at": "2026-09-01T05:00:00Z", "generation": "b" * 32}
    current = {"run_id": "population-new", "started_at": "2026-09-18T05:00:00Z", "generation": GENERATION}
    population = evidence(tmp_path, earlier, current, image=CANDIDATE_IMAGE)
    with pytest.raises(release_proof.ProofStop, match="population-new"):
        review_check(tmp_path, "2026-09-18T04:00:00+00:00", population)
    # Entries of another generation, or with none, are no population run of this one.
    for entries in ([earlier], [{key: value for key, value in current.items() if key != "generation"}]):
        with pytest.raises(release_proof.ProofStop, match="holds no population run of the generation"):
            review_check(tmp_path, "2026-09-18T10:00:00+00:00",
                         evidence(tmp_path, *entries, image=CANDIDATE_IMAGE))
    with pytest.raises(release_proof.ProofStop, match="is not the one phase 25 prepared"):
        review_check(tmp_path, "2026-09-18T10:00:00+00:00", population, generation="PLAN_GENERATION")


def test_the_review_check_compares_the_review_with_the_rebuild_phase_70_kept(tmp_path):
    population = first_population(tmp_path, "2026-09-18T05:00:00Z")
    review = validation(tmp_path, "2026-09-18T10:00:00+00:00")
    for changes, needle in (({"run_id": "rebuild-other"}, "keeps 'rebuild-other'"),
                            ({"image_digest": "r/p@sha256:" + "d" * 64}, "keeps"),
                            ({"started_at": "2026-09-18T11:00:00Z"}, "phase 70 recorded 2026-09-18T11:00:00Z")):
        record = kept_rebuild(tmp_path, "2026-09-18T10:00:00Z", **changes)
        with pytest.raises(release_proof.ProofStop, match=needle):
            check_review_rebuild(review, population, record, image=CANDIDATE_IMAGE, generation=GENERATION)
    with pytest.raises(release_proof.ProofStop, match="cannot be read"):
        check_review_rebuild(review, population, tmp_path / "none.json", image=CANDIDATE_IMAGE,
                             generation=GENERATION)


@pytest.mark.parametrize("run_id", ["", "  ", None, 7])
def test_a_review_without_a_rebuild_run_id_is_refused(tmp_path, run_id):
    # Phase 85's validation always names the run, so one without it is not phase 85's.
    population = first_population(tmp_path, "2026-09-18T05:00:00Z")
    with pytest.raises(release_proof.ProofStop, match="not phase 85's validation: it lacks run_id"):
        check_review_rebuild(validation(tmp_path, "2026-09-18T10:00:00+00:00", run_id=run_id),
                             population, kept_rebuild(tmp_path, "2026-09-18T10:00:00Z"),
                             image=CANDIDATE_IMAGE, generation=GENERATION)


@pytest.mark.parametrize("review, entries, needle", [
    ({"decision": "NO-GO"}, None, "not a validated GO"),
    ({"image_digest": "r/p@sha256:" + "d" * 64}, None, "not a validated GO"),
    ({"recorded_run_started_at": None}, None, "it lacks recorded_run_started_at"),
    ({"recorded_run_started_at": "yesterday"}, None, "rebuild start"),
    ({}, [], "not this image's list"),
    ({}, [{"run_id": "population-0", "generation": GENERATION}], "the first population run's start"),
])
def test_the_review_check_refuses_what_it_cannot_compare(tmp_path, review, entries, needle):
    path = validation(tmp_path, "2026-09-18T10:00:00+00:00", **review)
    record = kept_rebuild(tmp_path, "2026-09-18T10:00:00Z")
    population = (first_population(tmp_path, "2026-09-18T05:00:00.000000Z") if entries is None
                  else evidence(tmp_path, *entries, image=CANDIDATE_IMAGE))
    with pytest.raises(release_proof.ProofStop, match=needle):
        check_review_rebuild(path, population, record, image=CANDIDATE_IMAGE, generation=GENERATION)
    with pytest.raises(release_proof.ProofStop, match="is missing"):
        check_review_rebuild(validation(tmp_path, "2026-09-18T10:00:00+00:00"),
                             tmp_path / "none.json", record, image=CANDIDATE_IMAGE, generation=GENERATION)


def replaced(path, mode):
    """Phase 85's validation at PATH replaced after phase 85: by the same values
    in other bytes, or by a link to a copy of its own bytes."""
    data = path.read_bytes()
    if mode == "bytes":
        path.write_text(json.dumps(json.loads(data)))
    else:
        copy = path.with_name("copy.json")
        copy.write_bytes(data)
        path.unlink()
        path.symlink_to(copy)
    return path


def test_the_driver_binds_the_validation_phase_85_wrote(tmp_path):
    private = validation(tmp_path, "2026-09-18T10:00:00+00:00")
    record = tmp_path / "record.json"
    record.write_bytes(private.read_bytes())
    assert release_proof.bind_review_validation(private, record) == sha256(private)


@pytest.mark.parametrize("change, needle", [
    ("bytes", "is not the validation phase 85 wrote"),
    ("link", "is a link"),
    ("missing", "is missing or unreadable"),
    ("empty", "is empty"),
])
def test_the_driver_refuses_a_persistent_validation_that_is_not_the_one_phase_85_wrote(tmp_path, change, needle):
    private = validation(tmp_path, "2026-09-18T10:00:00+00:00")
    record = tmp_path / "record.json"
    record.write_bytes(private.read_bytes())
    if change in ("bytes", "link"):
        replaced(record, change)
    elif change == "missing":
        record.unlink()
    else:
        record.write_bytes(b"")
    with pytest.raises(release_proof.ProofStop, match=needle):
        release_proof.bind_review_validation(private, record)


@pytest.mark.parametrize("mode, needle", [("bytes", "its sha256 differs"), ("link", "is a link")])
def test_a_validation_replaced_after_phase_85_is_refused(tmp_path, mode, needle):
    review = validation(tmp_path, "2026-09-18T10:00:00+00:00")
    kept = sha256(review)
    with pytest.raises(release_proof.ProofStop, match=needle):
        release_proof.read_review_validation(replaced(review, mode), image=CANDIDATE_IMAGE, review_sha256=kept)


def test_a_validation_without_the_launchs_sha256_is_refused(tmp_path):
    review = validation(tmp_path, "2026-09-18T10:00:00+00:00")
    with pytest.raises(release_proof.ProofStop, match="REVIEW_VALIDATION_SHA256 is not set"):
        release_proof.read_review_validation(review, image=CANDIDATE_IMAGE, review_sha256="")


def test_the_validation_is_parsed_from_the_bytes_it_was_hashed_from(tmp_path, monkeypatch):
    # Read once: a file that changes after its first read is not read again.
    review = validation(tmp_path, "2026-09-18T10:00:00+00:00")
    kept = sha256(review)
    reads = []
    real = Path.read_bytes

    def read_bytes(path):
        reads.append(path)
        data = real(path)
        if path == review:
            # Other bytes of the same values, written after the read.
            path.write_text(json.dumps(json.loads(data)))
        return data

    monkeypatch.setattr(Path, "read_bytes", read_bytes)
    monkeypatch.setattr(Path, "read_text", lambda path, *args, **kwargs: pytest.fail("read_text reopens the file"))
    validation_record = release_proof.read_review_validation(review, image=CANDIDATE_IMAGE, review_sha256=kept)
    assert validation_record["run_id"] == REVIEWED
    assert reads == [review]


@pytest.mark.parametrize("mode", ["bytes", "link"])
def test_phase95_refuses_a_validation_replaced_after_phase_85_before_any_read(tmp_path, mode):
    cloud = LiveCloud()
    review = validation(tmp_path, "2026-09-18T10:00:00+00:00")
    kept = sha256(review)
    with pytest.raises(release_proof.ProofStop, match="sha256 differs" if mode == "bytes" else "is a link"):
        before_resume(tmp_path, cloud, review=replaced(review, mode), review_sha256=kept)
    with pytest.raises(release_proof.ProofStop, match="REVIEW_VALIDATION_SHA256 is not set"):
        before_resume(tmp_path, cloud, review_sha256="")
    assert cloud.commands == []


def test_phase95_plan_needs_no_validation_sha256(tmp_path, capsys):
    release_proof.before_resume(
        live_config(), record=tmp_path / "rec.json", review=tmp_path / "rev.json", evidence=tmp_path / "e.json",
        run_record=tmp_path / "run.json", generation="", verify_dataset="v", confirmed="91", record_sha256="",
        review_sha256="", day=DAY, image=CANDIDATE_IMAGE, region="europe-west1", population_run_id="",
        population_t="", population_rows="", tags=[], plan=True, run=LiveCloud(), sleep=[].append)
    assert "the validation phase 85 of this launch wrote, by its sha256" in capsys.readouterr().out


def test_the_review_commands_bind_and_check_the_validation(tmp_path, capsys):
    private = validation(tmp_path, "2026-09-18T10:00:00+00:00")
    record = tmp_path / "record.json"
    record.write_bytes(private.read_bytes())
    assert release_proof.main(["review-bind", "--private", str(private), "--record", str(record)]) == 0
    printed = capsys.readouterr().out.strip()
    assert printed == sha256(private)
    check = ["review-check", "--place", "89", "--review", str(record), "--image", CANDIDATE_IMAGE]
    assert release_proof.main([*check, "--review-sha256", printed]) == 0
    assert release_proof.main(check) == 1
    assert "phase 89: REVIEW_VALIDATION_SHA256 is not set" in capsys.readouterr().err
    replaced(record, "bytes")
    assert release_proof.main([*check, "--review-sha256", printed]) == 1
    assert "phase 89: the signed review validation" in capsys.readouterr().err
    assert release_proof.main(["review-bind", "--private", str(private), "--record", str(record)]) == 1
    assert "phase 85: the signed review validation" in capsys.readouterr().err


def test_phase_89_gives_the_apply_a_private_copy_of_the_bytes_it_verified(tmp_path, capsys):
    review = validation(tmp_path, "2026-09-18T10:00:00+00:00")
    data, kept = review.read_bytes(), sha256(review)
    copy = tmp_path / "work" / "signed-review-validation.json"
    copy.parent.mkdir()
    check = ["review-check", "--place", "89", "--review", str(review), "--image", CANDIDATE_IMAGE,
             "--review-sha256", kept, "--copy", str(copy)]
    assert release_proof.main(check) == 0
    assert copy.read_bytes() == data
    assert not copy.is_symlink() and copy.stat().st_mode & 0o777 == 0o600
    # The persistent file changes afterwards; the copy keeps the verified bytes.
    replaced(review, "bytes")
    assert copy.read_bytes() == data
    # Written once: a file or a link already in its place refuses, and nothing is written through it.
    review.write_bytes(data)
    capsys.readouterr()
    assert release_proof.main([*check[:-1], str(copy)]) == 1
    target = tmp_path / "elsewhere.json"
    link = copy.with_name("link.json")
    link.symlink_to(target)
    assert release_proof.main([*check[:-1], str(link)]) == 1
    assert not target.exists()
    assert capsys.readouterr().err.count("exists already") == 2
    # A refused check writes no copy.
    fresh = copy.with_name("fresh.json")
    replaced(review, "bytes")
    assert release_proof.main([*check[:-1], str(fresh)]) == 1
    assert not fresh.exists()


def test_the_resume_check_command_hands_over_the_validations_sha256(monkeypatch):
    seen = {}
    monkeypatch.setattr(release_proof, "before_resume", lambda config, **values: seen.update(values))
    monkeypatch.setattr("pmax_pack.config.load_config", lambda path: SimpleNamespace())
    assert release_proof.main([
        "resume-check", "--config", "c.yaml", "--place", "95", "--run-day", "2026-09-18", "--image", CANDIDATE_IMAGE,
        "--region", "r", "--record", "rec.json", "--review", "rev.json", "--evidence", "e.json",
        "--run-record", "run.json", "--verify-dataset", "v", "--confirmed", "91", "--record-sha256", "f" * 64,
        "--review-sha256", "e" * 64]) == 0
    assert seen["review_sha256"] == "e" * 64


CANDIDATE_RUN = "rebuild-2026-09-18-20260918-070000000000-c88-0123456789abcdef"
ANCHOR_RUN = "rebuild-2026-09-18-20260918-080000000000-a88-0123456789abcdef"


def anchor_checkout(tmp_path):
    """An anchor checkout whose manifest holds the anchor's (v2.2.0) step names."""
    import yaml

    names = json.loads((PRODUCT / "deploy/tests/fixtures/anchor-manifest-steps.json").read_text())["steps"]
    manifest = tmp_path / "anchor/src/pmax_pack/manifest.yaml"
    manifest.parent.mkdir(parents=True, exist_ok=True)
    manifest.write_text(yaml.safe_dump({"steps": [{"name": name} for name in names]}))
    return manifest.parents[2]


def rehearsal_record(tmp_path, **proof_changes):
    from pmax_pack.retention import new_step_names

    eight = list(release_proof.anchor_tables())
    fourteen = list(release_proof.published_tables())
    checkout = anchor_checkout(tmp_path)
    steps = new_step_names(checkout / "src/pmax_pack/manifest.yaml")
    proof = {"status": "PASSED", "image_digest": CANDIDATE_IMAGE, "run_day": "2026-09-18",
             "population_run_id": POPULATION, "population_t": POPULATION_T,
             "candidate_rebuild_run_id": CANDIDATE_RUN, "anchor_rebuild_run_id": ANCHOR_RUN,
             "candidate_snapshot": {"path": "/w/candidate/snapshot.duckdb", "sha256": "1" * 64, "tables": fourteen},
             "anchor_snapshot": {"path": "/w/anchor/snapshot.duckdb", "sha256": "2" * 64, "tables": eight},
             "checker": {"passed": True, "tables": fourteen, "exit": 0},
             "diff": {"passed": True, "tables": eight, "exit": 0},
             "caps": {"passed": True, "run_id": CANDIDATE_RUN,
                      "steps": {name: {"class": "billed", "measured": MIB10, "passed": True} for name in steps}},
             **proof_changes}
    path = tmp_path / "rehearsal-evidence.json"
    path.write_text(json.dumps({
        "image_digest": CANDIDATE_IMAGE, "target_dataset": "pmax_marts_verify", "confirmed_value": "91",
        "rehearsal_passed": True, "option_map_asserted": True, "never_expire_asserted": True,
        "looker_probes_passed": True, "anchor_rehearsal_applicable": True, "anchor_rebuild_passed": True,
        "twin_restored": True, "twin_diff_passed": True, "anchor_source_commit": "a" * 40,
        "anchor_digest": "r/p@sha256:" + "e" * 64, "anchor_checkout": str(checkout), "anchor_hard_failures": 0,
        "anchor_as_of": "2026-09-18", "anchor_report_uri": f"gs://b/reports/p/{ANCHOR_RUN}.md",
        "release_proof_passed": True, "proof": proof}))
    return path


def kept_review(run, text, parity):
    """The review mark of target RUN and the validation TEXT the driver keeps
    for it, recorded with the target and its PARITY, as after phase 85."""
    digest = hashlib.sha256(text.encode()).hexdigest()
    return ({"run_id": run["run_id"], "sha256": digest},
            {"run_id": run["run_id"], "parity_run_id": parity["parity_run_id"], "sha256": digest,
             "validation": text, "recorded_at": "2026-09-18T12:02:00+00:00", "target_run_id": run["run_id"],
             "parity": parity})


def second_signature(run_record, review, *, earlier=True):
    """The ladder continuation beside RUN_RECORD as phases 70, 80 and 85 and
    the driver leave it before the resume: the kept rebuild is the pending
    review target, bound to its parity and reviewed with REVIEW's bytes, which
    the continuation keeps, after an earlier target reviewed the same way
    (none with EARLIER false)."""
    run = json.loads(run_record.read_text())
    parity = {"parity_run_id": "parity-1234567890-2026-09-17", "date": "2026-09-17"}
    earlier_run = {**run, "run_id": "rebuild-2026-09-18-20260918-000500000000-p70-fedcba9876543210",
                   "started_at": "2026-09-18T00:05:00Z"}
    earlier_text = json.dumps({**json.loads(review.read_text()), "run_id": earlier_run["run_id"],
                               "recorded_run_started_at": "2026-09-18T00:05:00+00:00",
                               "report_uri": f"gs://b/reports/p/{earlier_run['run_id']}.md"},
                              indent=2, sort_keys=True) + "\n"
    first_mark, first_kept = kept_review(earlier_run, earlier_text, parity)
    mark, kept = kept_review(run, review.read_text(), parity)
    first = {"run": earlier_run, "parity": parity, "review": first_mark}
    pending = {"run": run, "parity": parity, "review": mark}
    # A continuation as phase 25 prepares one, which the driver's own checks accept.
    (run_record.parent / "ladder-continuation.json").write_text(json.dumps({
        "version": 1, "project": "p", "region": "europe-west1", "pass_number": 2, "baselines": {},
        "generation": GENERATION, "image_ref": CANDIDATE_IMAGE, "upgrade": True,
        "review_binding": {"generation": GENERATION, "image": CANDIDATE_IMAGE,
                           "reviews": [first_kept, kept] if earlier else [kept],
                           "targets": [first, pending] if earlier else [pending]}}))


def before_resume(tmp_path, cloud, record=None, review=None, run_record=None, **changes):
    record = record or rehearsal_record(tmp_path)
    changes.setdefault("record_sha256", hashlib.sha256(record.read_bytes()).hexdigest())
    review = review or validation(tmp_path, "2026-09-18T10:00:00+00:00")
    changes.setdefault("review_sha256", sha256(review))
    if run_record is None:
        run_record = kept_rebuild(tmp_path, "2026-09-18T10:00:00Z")
        second_signature(run_record, review)
    values = dict(record=record, review=review,
                  run_record=run_record, generation=GENERATION,
                  evidence=first_population(tmp_path, "2026-09-18T05:00:00.000000Z"),
                  verify_dataset="pmax_marts_verify", confirmed="91", day=DAY, image=CANDIDATE_IMAGE,
                  region="europe-west1", population_run_id=POPULATION, population_t=POPULATION_T,
                  population_rows=json.dumps(published_counts()), tags=TAGS, run_ids=PROVED, plan=False,
                  run=cloud, sleep=[].append)
    values.update(changes)
    release_proof.before_resume(live_config(), **values)


def test_phase95_checks_the_proof_and_the_review_then_reads_the_publication(tmp_path, capsys):
    cloud = LiveCloud()
    before_resume(tmp_path, cloud)
    out = capsys.readouterr().out
    assert out.index("PROOF  RESUME") < out.index("PROOF  RE-CHECK")
    assert len(cloud.commands) == 3 and "--label=stage:ladder-95" in cloud.commands[1]


def test_phase95_resumes_only_on_the_second_signature_of_the_generation(tmp_path, capsys):
    # One signature, on the first review target of the generation, is refused
    # before any read, whatever the record files say; so is a review the
    # ladder continuation does not record with the validation's bytes.
    review = validation(tmp_path, "2026-09-18T10:00:00+00:00")
    run_record = kept_rebuild(tmp_path, "2026-09-18T10:00:00Z")
    second_signature(run_record, review, earlier=False)
    cloud = LiveCloud()
    with pytest.raises(release_proof.ProofStop, match="resumes only on the second signature of a generation"):
        before_resume(tmp_path, cloud, review=review, run_record=run_record)
    assert cloud.commands == []
    second_signature(run_record, review)
    continuation = tmp_path / "ladder-continuation.json"
    state = json.loads(continuation.read_text())
    state["review_binding"]["targets"][-1]["review"]["sha256"] = "1" * 64
    continuation.write_text(json.dumps(state))
    with pytest.raises(release_proof.ProofStop, match="records no review of"):
        before_resume(tmp_path, cloud, review=review, run_record=run_record)
    continuation.unlink()
    with pytest.raises(release_proof.ProofStop, match="holds no ladder continuation"):
        before_resume(tmp_path, cloud, review=review, run_record=run_record)
    assert cloud.commands == []
    second_signature(run_record, review)
    before_resume(tmp_path, cloud, review=review, run_record=run_record)
    out = capsys.readouterr().out
    assert "is its second signature" in out
    assert out.index("second signature") < out.index("PROOF  RE-CHECK")


@pytest.mark.parametrize("log", ["empty", "later only"])
@pytest.mark.parametrize("mark", ["copied", "any object", "opaque bytes"])
def test_phase95_never_counts_a_review_mark_without_the_validation_kept_for_it(tmp_path, log, mark):
    # Two ordered runs, the later one's review signed: the earlier target's
    # mark, copied from the later one, any object, or opaque bytes, counts
    # only with the validation the ladder continuation keeps for it.
    review = validation(tmp_path, "2026-09-18T10:00:00+00:00")
    run_record = kept_rebuild(tmp_path, "2026-09-18T10:00:00Z")
    second_signature(run_record, review)
    continuation = tmp_path / "ladder-continuation.json"
    state = json.loads(continuation.read_text())
    binding = state["review_binding"]
    earlier, later = binding["targets"]
    earlier["review"] = {"copied": dict(later["review"]), "any object": {"x": 1},
                         "opaque bytes": {"run_id": earlier["run"]["run_id"], "sha256": "0" * 64}}[mark]
    binding["reviews"] = [] if log == "empty" else binding["reviews"][-1:]
    continuation.write_text(json.dumps(state))
    cloud = LiveCloud()
    with pytest.raises(release_proof.ProofStop):
        before_resume(tmp_path, cloud, review=review, run_record=run_record)
    assert cloud.commands == []


@pytest.mark.parametrize("record_changes, values, needle", [
    ({"population_run_id": "run-2026-09-17-20260917-000000000000-ldo-1", "population_t": "2026-09-17T06:00:00Z",
      "run_day": "2026-09-17"}, {}, "another"),
    ({}, {"population_run_id": "run-2026-09-18-20260918-090000000000-ldo-2"}, "another population run"),
    ({}, {"population_t": ""}, "missing: T"),
    ({"image_digest": "r/p@sha256:" + "d" * 64}, {}, "names another image"),
])
def test_phase95_refuses_a_proof_of_another_launch_before_any_read(tmp_path, record_changes, values, needle):
    cloud = LiveCloud()
    with pytest.raises(release_proof.ProofStop, match=needle):
        before_resume(tmp_path, cloud, record=rehearsal_record(tmp_path, **record_changes), **values)
    assert cloud.commands == []


@pytest.mark.parametrize("record_sha256, needle", [
    ("", "REHEARSAL_RECORD_SHA256 is not set"),
    ("0" * 64, "sha256 differs"),
])
def test_phase95_refuses_a_record_phase_88_did_not_finalize_before_any_read(tmp_path, record_sha256, needle):
    cloud = LiveCloud()
    with pytest.raises(release_proof.ProofStop, match=needle):
        before_resume(tmp_path, cloud, record_sha256=record_sha256)
    assert cloud.commands == []


def test_phase95_refuses_a_partial_proof_before_any_read(tmp_path):
    cloud = LiveCloud()
    record = rehearsal_record(tmp_path, caps={"passed": True, "run_id": CANDIDATE_RUN, "steps": {}})
    with pytest.raises(release_proof.ProofStop, match="caps judged no step"):
        before_resume(tmp_path, cloud, record=record)
    assert cloud.commands == []


def test_the_resume_check_command_hands_over_the_records_sha256(tmp_path, monkeypatch):
    seen = {}
    monkeypatch.setattr(release_proof, "before_resume", lambda config, **values: seen.update(values))
    monkeypatch.setattr("pmax_pack.config.load_config", lambda path: SimpleNamespace())
    assert release_proof.main([
        "resume-check", "--config", "c.yaml", "--place", "95", "--run-day", "2026-09-18", "--image", CANDIDATE_IMAGE,
        "--region", "r", "--record", "rec.json", "--review", "rev.json", "--evidence", "e.json",
        "--run-record", "run.json", "--verify-dataset", "v", "--confirmed", "91", "--record-sha256", "f" * 64]) == 0
    assert seen["record_sha256"] == "f" * 64


@pytest.mark.parametrize("reader", ["characterization", "findings", "evidence", "append", "proof"])
def test_a_local_record_is_never_read_through_a_link(tmp_path, reader):
    real = tmp_path / "real.json"
    link = tmp_path / "link.json"
    content = {"characterization": {}, "findings": {}, "proof": {"proof": {}},
               "evidence": {"image_digest": CANDIDATE_IMAGE, "entries": [{"run_id": "x"}]},
               "append": {"image_digest": CANDIDATE_IMAGE, "entries": []}}[reader]
    real.write_text(json.dumps(content))
    link.symlink_to(real)
    calls = {
        "characterization": lambda: release_proof.read_characterization(link),
        "findings": lambda: release_proof.read_findings(link),
        "evidence": lambda: release_proof._evidence_entries(link, CANDIDATE_IMAGE, "missing"),
        "append": lambda: release_proof.append_evidence(link, image=CANDIDATE_IMAGE, entry={"run_id": "y"}),
        "proof": lambda: release_proof.update_proof(link, {"status": "STARTED"}),
    }
    with pytest.raises(release_proof.ProofStop, match="is a link"):
        calls[reader]()
    assert json.loads(real.read_text()) == content


def test_a_dangling_link_in_place_of_the_findings_is_no_missing_file(tmp_path):
    link = tmp_path / "findings.json"
    link.symlink_to(tmp_path / "absent.json")
    with pytest.raises(release_proof.ProofStop, match="is a link"):
        release_proof.read_findings(link)


def test_phase95_refuses_a_review_of_launch_ones_rebuild_before_any_read(tmp_path):
    cloud = LiveCloud()
    with pytest.raises(release_proof.ProofStop, match="not after the first population run"):
        before_resume(tmp_path, cloud, review=validation(tmp_path, "2026-09-18T04:00:00+00:00"),
                      run_record=kept_rebuild(tmp_path, "2026-09-18T04:00:00Z"))
    assert cloud.commands == []
