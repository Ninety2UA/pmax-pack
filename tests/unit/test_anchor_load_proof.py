"""deploy/lib/anchor_load_proof.py: the anchor's load proved on a scratch copy.

The client is the plan harness's BigQuery fake (deploy/tests/fakes/
proof_bigquery.py), which refuses a load whose schema lacks a column of the
table or names one it lacks, as BigQuery does. The anchor's load runs the
module's own driver in this process, with this release's raw spec less its
four columns standing in for the anchor's. The order on the ladder, the
isolated environment and the real v2.2.0 source as the anchor run in
deploy/tests/test_deploy_plan.sh.
"""
from __future__ import annotations

from datetime import date
import json
from pathlib import Path
import re
import shlex
import sys
from types import SimpleNamespace

import pytest

PRODUCT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PRODUCT / "deploy/lib"))
sys.path.insert(0, str(PRODUCT / "deploy/tests/fakes"))
import anchor_load_proof  # noqa: E402
import proof_bigquery  # noqa: E402
from rollback_release import ADDED_COLUMNS  # noqa: E402

IMAGE = "r/p@sha256:" + "c" * 64
DAY = date(2026, 9, 18)
ADDED = [column for role, table, column, _ in ADDED_COLUMNS if role == "raw"]
COPY = "test-pmax-project.pmax_parity_scratch.pmax_anchor_load_proof"


def config(project="test-pmax-project"):
    return SimpleNamespace(env="prod", deployment=SimpleNamespace(project=project, bigquery_location="EU"),
                           datasets=SimpleNamespace(raw="pmax_raw", parity_scratch="pmax_parity_scratch"))


@pytest.fixture
def cloud(tmp_path, monkeypatch):
    """The fake's call log and scratch state, and the anchor's spec of the table."""
    from google.cloud import bigquery
    from pmax_pack import schema

    monkeypatch.setattr(bigquery, "Client", proof_bigquery.FakeProofClient)
    log = tmp_path / "calls.jsonl"
    log.write_text("")
    monkeypatch.setenv("U11_LOG", str(log))
    monkeypatch.delenv("PROOF_FAULT", raising=False)
    spec = schema.RAW_TABLES["entities_asset_group_asset"]
    anchor = [field for field in spec.fields if field.name not in ADDED]
    real = spec.fields

    def calls():
        return [json.loads(line) for line in log.read_text().splitlines()]

    def load(command):
        """The anchor's driver in this process, with the anchor's spec."""
        argv = command[command.index("anchor-load") + 1:]
        monkeypatch.setattr(spec, "fields", anchor)
        try:
            from io import StringIO
            from contextlib import redirect_stdout
            out = StringIO()
            with redirect_stdout(out):
                anchor_load_proof.anchor_load(argv)
        finally:
            monkeypatch.setattr(spec, "fields", real)
        return json.loads(out.getvalue().splitlines()[-1])
    return SimpleNamespace(log=log, calls=calls, load=load, records=tmp_path / "records", work=tmp_path,
                           anchor=[field.name for field in anchor])


class StillClock:
    """Time that moves only when the proof waits, and a wait that is logged
    in the fake's call log, so it sits between the steps it paces."""

    def __init__(self, cloud):
        self.cloud, self.now = cloud, 1000.0

    def clock(self):
        return self.now

    def wait(self, seconds):
        with self.cloud.log.open("a") as stream:
            stream.write(json.dumps({"command": "proof_wait", "args": [seconds]}) + "\n")
        self.now += seconds


def prove(cloud, project="test-pmax-project", **values):
    arguments = dict(day=DAY, image=IMAGE, anchor_image="a@sha256:anchor", anchor_commit="a" * 40,
                     checkout="/anchor", work_dir=str(cloud.work), deploy_lib="/lib", records=cloud.records,
                     plan=False, load=cloud.load, operator="operator@example.test")
    if "wait" not in values:
        still = StillClock(cloud)
        arguments.update(wait=still.wait, clock=still.clock)
    arguments.update(values)
    if "client" not in arguments:
        arguments["client"] = proof_bigquery.FakeProofClient(project, "EU")
    return anchor_load_proof.prove(config(project), **arguments)


def test_every_statement_writes_in_the_scratch_dataset_only():
    for step, sql in anchor_load_proof.statements("p", "pmax_raw", "pmax_parity_scratch").items():
        for statement in [part for part in sql.split(";") if part.strip()]:
            refs = re.findall(r"`([^`]+)`", statement)
            assert refs[0] == "p.pmax_parity_scratch.pmax_anchor_load_proof", (step, statement)
            assert all(ref.startswith("p.pmax_parity_scratch.") or f"LIKE `{ref}`" in statement for ref in refs)
    sql = anchor_load_proof.statements("p", "pmax_raw", "pmax_parity_scratch")
    assert "LIKE `p.pmax_raw.entities_asset_group_asset`" in sql["create"]
    assert "INTERVAL 24 HOUR" in sql["create"]
    assert re.findall(r"ADD COLUMN IF NOT EXISTS (\w+)", sql["add"]) == ADDED
    assert re.findall(r"DROP COLUMN IF EXISTS (\w+)", sql["drop_columns"]) == ADDED
    # The rollback's drop is one statement for the four columns, as the live drop is.
    assert sql["drop_columns"].count("ALTER TABLE") == 1 and sql["drop_columns"].count(";") == 1
    # Phase 68 adds the four columns in one statement, and the proof adds them as it does:
    # BigQuery refuses a sixth metadata update of a table within ten seconds.
    assert sql["add"].count("ALTER TABLE") == 1 and sql["add"].count(";") == 1


def test_the_anchor_runs_from_its_checkout_in_an_environment_of_its_own():
    command = anchor_load_proof.anchor_command(checkout="/anchor", work_dir="/work", deploy_lib="/lib", project="p",
                                               location="EU", dataset="s", day=DAY, run_id="r", env="prod")
    text = shlex.join(command)
    for word in ("-u PYTHONPATH", "-u VIRTUAL_ENV", "-u UV_ENV_FILE", "UV_PROJECT_ENVIRONMENT=/work/proof-anchor-venv",
                 "CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT=", "GOOGLE_ADS_CONFIGURATION_FILE_PATH=/work/proof-no-ads-credential",
                 "uv run --project /anchor --frozen --no-dev --exact --no-env-file python -I",
                 "/lib/anchor_load_proof.py anchor-load"):
        assert word in text


@pytest.mark.parametrize("fault, first", [("", "refused for the schema"), ("first_load_taken", "taken")])
def test_a_first_load_taken_or_refused_for_the_schema_passes(cloud, monkeypatch, fault, first):
    monkeypatch.setenv("PROOF_FAULT", fault)
    path = prove(cloud)
    record = json.loads(path.read_text())
    assert (record["passed"], record["first_load"], record["second_load"]) == (True, first, "taken")
    assert record["columns"] == cloud.anchor and record["rows_read_back"] == 3
    assert record["anchor_load_columns"] == cloud.anchor
    loads = [c for c in cloud.calls() if c["command"] == "proof_load"]
    assert [c["args"][0] for c in loads] == [f"{COPY}$20260918"] * 2
    # The copy is gone and nothing else was written.
    assert COPY not in json.loads(cloud.log.with_name("proof-state.json").read_text())["tables"]
    statements = [c["args"][0] for c in cloud.calls() if c["command"] == "proof_sql"]
    assert [s.split()[0] for s in statements] == ["DROP", "ALTER", "ALTER", "ALTER", "DROP"]
    assert path.name.startswith(f"anchor-load-proof-sha256-{'c' * 64}-")
    assert (record["project"], record["raw_dataset"], record["source_table"]) == (
        "test-pmax-project", "pmax_raw", "entities_asset_group_asset")
    assert re.fullmatch(r"[0-9a-f]{64}", record["layout_sha256"])
    assert (record["operator"], record["run_day"], record["readded"]) == ("operator@example.test", "2026-09-18", True)


@pytest.mark.parametrize("fault, needle", [
    ("anchor_load_other", "failed for another reason than the schema"),
    ("anchor_second_load", "did not land"),
    ("readd_refused", "adding this release's columns again was refused"),
])
def test_a_failed_step_stops_writes_no_record_and_drops_the_copy(cloud, monkeypatch, fault, needle):
    monkeypatch.setenv("PROOF_FAULT", fault)
    with pytest.raises(anchor_load_proof.ProofStop, match=re.escape(needle)):
        prove(cloud)
    assert not cloud.records.exists() or list(cloud.records.iterdir()) == []
    assert [c for c in cloud.calls() if c["command"] == "proof_sql"][-1]["args"][0] == f"DROP TABLE IF EXISTS `{COPY}`;\n"


def steps(cloud):
    """The proof's changes of the copy and the waits between them, in order."""
    named = []
    for call in cloud.calls():
        if call["command"] == "proof_wait":
            named.append(("wait", call["args"][0]))
        elif call["command"] == "proof_load":
            named.append(("load", None))
        elif call["command"] == "proof_sql":
            sql = call["args"][0]
            named.append(("create" if " LIKE " in sql else "add" if " ADD COLUMN " in sql
                          else "drop_columns" if " DROP COLUMN " in sql else "drop", None))
    return named


PACED = [("create", None), ("wait", 10.0), ("add", None), ("wait", 10.0), ("load", None), ("wait", 10.0),
         ("drop_columns", None), ("wait", 10.0), ("load", None), ("wait", 10.0), ("add", None), ("wait", 10.0),
         ("drop", None)]


@pytest.mark.parametrize("fault", ["", "first_load_taken"])
def test_each_change_of_the_copy_starts_ten_seconds_after_the_previous_one_finished(cloud, monkeypatch, fault):
    # BigQuery takes five metadata updates of a table in ten seconds; the
    # copy's creation is two, and each later step one.
    monkeypatch.setenv("PROOF_FAULT", fault)
    prove(cloud)
    assert steps(cloud) == PACED


def test_the_wait_is_what_is_left_of_ten_seconds_and_none_once_they_passed(cloud):
    # Each reading of the clock takes 3 s, and each read-back of the copy 15 s:
    # the re-add after the first read-back and the copy's drop after the
    # second wait for nothing.
    now, waits = [0.0], []

    def clock():
        now[0] += 3
        return now[0]

    def wait(seconds):
        waits.append(seconds)
        now[0] += seconds

    real = proof_bigquery.FakeProofClient.get_table

    def get_table(self, ref):
        if str(ref) == COPY:
            now[0] += 15
        return real(self, ref)
    client = proof_bigquery.FakeProofClient("test-pmax-project", "EU")
    client.get_table = get_table.__get__(client)
    prove(cloud, wait=wait, clock=clock, client=client)
    # The add, the first load, the drop of the columns and the second load.
    assert waits == [7.0, 7.0, 7.0, 7.0]
    assert [name for name, _ in steps(cloud)] == [name for name, _ in PACED if name != "wait"]


def test_the_proof_waits_with_time_sleep_unless_told_otherwise(cloud, monkeypatch):
    slept = []
    monkeypatch.setattr(anchor_load_proof.time, "sleep", slept.append)
    prove(cloud, wait=None, clock=lambda: 0.0)
    assert slept == [10.0] * 6


def test_a_rate_limited_readd_names_the_error_and_claims_nothing_about_a_second_upgrade(cloud, monkeypatch):
    monkeypatch.setenv("PROOF_FAULT", "readd_rate_limited")
    with pytest.raises(anchor_load_proof.ProofStop) as stopped:
        prove(cloud)
    message = str(stopped.value)
    assert "adding this release's columns again was refused with TooManyRequests" in message
    assert "Exceeded rate limits: too many table update operations for this table" in message
    assert "does not show whether a second upgrade could add them" in message
    assert "second upgrade would fail" not in message and "returns to review" not in message
    assert not cloud.records.exists() or list(cloud.records.iterdir()) == []
    # The copy's drop on the way out waits too.
    assert steps(cloud) == PACED


@pytest.mark.parametrize("error, invalid", [
    ("BadRequest('ALTER TABLE ADD COLUMN refused')", True),
    ("BadRequest('x', errors=[{'reason': 'invalidQuery'}])", True),
    ("BadRequest('Exceeded rate limits: too many table update operations for this table')", False),
    ("BadRequest('x', errors=[{'reason': 'resourcesExceeded'}])", False),
    ("Forbidden('Exceeded rate limits: too many table update operations for this table', "
     "errors=[{'reason': 'rateLimitExceeded'}])", False),
    ("TooManyRequests('x', errors=[{'reason': 'rateLimitExceeded'}])", False),
    ("InternalServerError('backend error')", False),
])
def test_only_a_refusal_of_the_statement_itself_counts_against_the_readd(error, invalid):
    from google.api_core.exceptions import BadRequest, Forbidden, InternalServerError, TooManyRequests  # noqa: F401

    assert anchor_load_proof.refused_as_invalid(eval(error)) is invalid


def test_a_second_launch_with_the_same_bindings_sends_no_load(cloud):
    path = prove(cloud)
    kept = path.read_bytes()
    cloud.log.write_text("")
    assert prove(cloud) == path
    assert not any(c["command"] in ("proof_load", "proof_sql") for c in cloud.calls())
    assert path.read_bytes() == kept


@pytest.mark.parametrize("change", [{"anchor_commit": "b" * 40}, {"anchor_image": "a@sha256:other"},
                                    {"image": "r/p@sha256:" + "d" * 64}])
def test_other_bindings_prove_again_under_a_name_of_their_own(cloud, change):
    first = prove(cloud)
    cloud.log.write_text("")
    second = prove(cloud, **change)
    assert second != first and first.exists()
    assert len([c for c in cloud.calls() if c["command"] == "proof_load"]) == 2


def test_a_later_day_with_the_same_bindings_keeps_the_proof(cloud):
    path = prove(cloud)
    cloud.log.write_text("")
    assert prove(cloud, day=date(2026, 9, 20)) == path
    assert not any(c["command"] in ("proof_load", "proof_sql") for c in cloud.calls())


def test_another_project_proves_again_under_a_name_of_its_own(cloud):
    first = prove(cloud)
    cloud.log.write_text("")
    second = prove(cloud, project="other-pmax-project")
    assert second != first and json.loads(second.read_text())["project"] == "other-pmax-project"
    assert len([c for c in cloud.calls() if c["command"] == "proof_load"]) == 2


def test_the_bindings_name_the_raw_dataset():
    values = dict(image=IMAGE, anchor_image="a", anchor_commit="a" * 40, project="p", scratch="s",
                  columns=["account_id"], layout="0" * 64)
    one = anchor_load_proof.bindings(raw="pmax_raw", **values)
    other = anchor_load_proof.bindings(raw="pmax_raw_other", **values)
    assert anchor_load_proof.record_path(Path("r"), one) != anchor_load_proof.record_path(Path("r"), other)


def _live_table(monkeypatch, change):
    """The live table as the fake answers it, changed by ``change``."""
    real = proof_bigquery.FakeProofClient.get_table

    def get_table(self, ref):
        table = real(self, ref)
        if str(ref).endswith(".pmax_raw.entities_asset_group_asset"):
            change(table)
        return table
    monkeypatch.setattr(proof_bigquery.FakeProofClient, "get_table", get_table)


def _retyped(table, **field):
    from google.cloud import bigquery

    first = table.schema[0]
    table.schema = [bigquery.SchemaField(first.name, field.get("type", first.field_type),
                                         mode=field.get("mode", first.mode)), *table.schema[1:]]


@pytest.mark.parametrize("what, change", [
    ("type", lambda table: _retyped(table, type="INT64")),
    ("mode", lambda table: _retyped(table, mode="REQUIRED")),
    ("partitioning", lambda table: setattr(table, "time_partitioning",
                                           __import__("google.cloud.bigquery").cloud.bigquery.TimePartitioning(
                                               field="snapshot_date"))),
    ("clustering", lambda table: setattr(table, "clustering_fields", ["account_id"])),
])
def test_another_layout_of_the_same_columns_proves_again(cloud, monkeypatch, what, change):
    first = prove(cloud)
    _live_table(monkeypatch, change)
    cloud.log.write_text("")
    second = prove(cloud)
    assert second != first, what
    assert json.loads(second.read_text())["columns"] == json.loads(first.read_text())["columns"]
    assert len([c for c in cloud.calls() if c["command"] == "proof_load"]) == 2


def test_a_link_in_the_records_place_is_not_trusted(cloud):
    path = prove(cloud)
    kept = path.with_name("elsewhere.json")
    path.rename(kept)
    path.symlink_to(kept)
    cloud.log.write_text("")
    with pytest.raises(anchor_load_proof.ProofStop, match="is a link; it is not trusted"):
        prove(cloud)
    assert not any(c["command"] == "proof_load" for c in cloud.calls())


def test_a_proof_needs_the_operators_account(cloud):
    with pytest.raises(anchor_load_proof.ProofStop, match="operator's account is not known"):
        prove(cloud, operator=" ")
    assert not any(c["command"] in ("proof_load", "proof_sql") for c in cloud.calls())


def test_the_anchors_columns_must_be_the_copys(cloud):
    def load(command):
        outcome = cloud.load(command)
        if len([c for c in cloud.calls() if c["command"] == "proof_load"]) == 2:
            outcome["columns"] = outcome["columns"][:-1]
        return outcome
    with pytest.raises(anchor_load_proof.ProofStop, match="on both sides"):
        prove(cloud, load=load)
    assert not cloud.records.exists() or list(cloud.records.iterdir()) == []


@pytest.mark.parametrize("name, value", [
    ("first_load", "failed"), ("first_load", None), ("first_load_message", None),
    ("second_load", "refused for the schema"), ("rows_read_back", 0), ("rows_read_back", True),
    ("rows_read_back", "3"), ("anchor_load_columns", ["account_id"]), ("anchor_load_columns", None),
    ("readded", None), ("operator", ""), ("operator", None), ("run_day", None), ("run_day", "18.09.2026"),
    ("proved_at", None), ("proved_at", "2026-09-18T06:00:00"),
])
def test_a_record_without_the_whole_evidence_of_a_pass_is_not_trusted(cloud, name, value):
    path = prove(cloud)
    record = json.loads(path.read_text())
    if value is None:
        del record[name]
    else:
        record[name] = value
    path.write_text(json.dumps(record))
    cloud.log.write_text("")
    with pytest.raises(anchor_load_proof.ProofStop, match=f"this launch's .*{name}.*it is not trusted"):
        prove(cloud)
    assert not any(c["command"] == "proof_load" for c in cloud.calls())


def test_a_record_under_this_name_with_other_bindings_is_not_trusted(cloud):
    path = prove(cloud)
    for name, value in (("columns", ["account_id"]), ("scratch_table", "other"), ("passed", False),
                        ("project", "other"), ("raw_dataset", "other"), ("layout_sha256", "0" * 64)):
        record = json.loads(path.read_text())
        path.write_text(json.dumps({**json.loads(path.read_text()), name: value}))
        cloud.log.write_text("")
        with pytest.raises(anchor_load_proof.ProofStop, match="it is not trusted"):
            prove(cloud)
        assert not any(c["command"] == "proof_load" for c in cloud.calls())
        path.write_text(json.dumps(record))
    path.write_text("not json")
    with pytest.raises(anchor_load_proof.ProofStop, match="unreadable"):
        prove(cloud)


def test_the_record_is_created_once(tmp_path):
    path = tmp_path / "record.json"
    anchor_load_proof.write_once(path, {"a": 1})
    with pytest.raises(anchor_load_proof.ProofStop, match="is not replaced"):
        anchor_load_proof.write_once(path, {"a": 2})
    assert json.loads(path.read_text()) == {"a": 1}
    assert path.stat().st_mode & 0o777 == 0o600
    assert [p.name for p in tmp_path.iterdir()] == ["record.json"]


def test_plan_mode_prints_the_statements_and_the_anchor_command_and_reads_nothing(cloud, capsys):
    assert prove(cloud, plan=True, client=object()) is None
    out = capsys.readouterr().out
    assert out.count("anchor_load_proof.py anchor-load") == 2
    for text in ("PLAN  ANCHOR LOAD PROOF  1 copy", "LIKE `test-pmax-project.pmax_raw.entities_asset_group_asset`",
                 "waits until 10 s have passed since the previous one finished",
                 "DROP COLUMN IF EXISTS policy_summary_collected", "anchor-load-proof-sha256-"):
        assert text in out
    assert cloud.calls() == [] and not cloud.records.exists()


def test_the_driver_sends_the_anchors_partition_load_and_classifies_its_outcome(monkeypatch, capsys):
    from google.api_core.exceptions import BadRequest, InternalServerError
    from google.cloud import bigquery

    sent = []

    def client_raising(error):
        class Client:
            def __init__(self, project=None, location=None):
                pass

            def load_table_from_file(self, file, destination, job_config=None, rewind=False):
                file.seek(0)
                sent.append((destination, job_config.write_disposition, [f.name for f in job_config.schema],
                             [json.loads(line) for line in file.read().splitlines()]))

                def result(timeout=None):
                    if error is not None:
                        raise error
                return SimpleNamespace(result=result, output_rows=3)
        return Client
    argv = ["--project", "p", "--location", "EU", "--dataset", "s", "--table", "t", "--day", "2026-09-18",
            "--run-id", "ladder-68-2026-09-18", "--env", "prod"]
    for error, outcome in ((None, "taken"),
                           (BadRequest("Provided Schema does not match Table p:s.t. Field x is missing in new schema"),
                            "refused for the schema"),
                           (InternalServerError("backend error"), "failed")):
        monkeypatch.setattr(bigquery, "Client", client_raising(error))
        assert anchor_load_proof.anchor_load(argv) == 0
        printed = json.loads(capsys.readouterr().out.splitlines()[-1])
        assert (printed["outcome"], printed["rows"]) == (outcome, 3)
    destination, disposition, columns, rows = sent[-1]
    assert (destination, disposition) == ("p.s.t$20260918", "WRITE_TRUNCATE")
    assert [row["snapshot_date"] for row in rows] == ["2026-09-18"] * 3
    assert all(set(row) == set(columns) for row in rows)
    assert rows[0]["primary_status_reasons"] == []
