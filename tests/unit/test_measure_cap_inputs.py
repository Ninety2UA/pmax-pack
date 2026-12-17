"""scripts/measure_cap_inputs.py: the read-only measurement behind the nine carried caps.

Every BigQuery call goes to a fake client; nothing reaches Google Cloud.
"""
from __future__ import annotations

from datetime import date, datetime, timezone
import importlib.util
import json
from pathlib import Path
import re
import sys
from types import SimpleNamespace

import pytest

PRODUCT = Path(__file__).resolve().parents[2]
EXAMPLE = PRODUCT / "config" / "example.yaml"
PROJECT = "cap-secret-project"
ACCOUNT = "9876543210"
DAY = "2026-12-01"
NOW = datetime(2026, 12, 2, 6, 0, tzinfo=timezone.utc)


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


measure = _load("measure_cap_inputs", PRODUCT / "scripts" / "measure_cap_inputs.py")
caps = _load("test_manifest_caps_for_measure", PRODUCT / "tests" / "unit" / "test_manifest_caps.py")
import release_proof  # noqa: E402  (deploy/lib, on the path through the script)

from google.api_core.exceptions import NotFound  # noqa: E402
from pmax_pack.config import Datasets, Tolerances  # noqa: E402
from pmax_pack.labels import job_labels  # noqa: E402
from pmax_pack.runner import load_manifest, render  # noqa: E402
from pmax_pack.schema import RAW_TABLES  # noqa: E402
from pmax_pack.statements import dry_run_statements  # noqa: E402

sys.path.insert(0, str(PRODUCT / "deploy" / "lib"))
from rollback_release import ADDED_TABLES  # noqa: E402

MANIFEST = load_manifest(PRODUCT / "src/pmax_pack/manifest.yaml")
# The tables the upgrade adds do not exist before its migration.
ABSENT = {table for _, table in ADDED_TABLES}


class FakeClient:
    """Answers dry runs, the partition reads and table metadata; a table the
    upgrade adds is not found, with the project and an account in the message."""

    def __init__(self) -> None:
        self.jobs: list[tuple[str, object, str | None]] = []
        self.tables: list[str] = []

    def query(self, sql, job_config=None, job_id_prefix=None):
        self.jobs.append((sql, job_config, job_id_prefix))
        if job_config.dry_run:
            missing = [t for t in ABSENT if re.search(rf"\.{t}`", sql)]
            if missing:
                raise NotFound(f"Not found: Table {PROJECT}:pmax_raw.{missing[0]} was not found "
                               f"in location EU (account {ACCOUNT}, user someone@example.com)")
            return SimpleNamespace(errors=None, total_bytes_processed=1000 + len(sql))
        dataset = re.search(r"\.(\w+)\.INFORMATION_SCHEMA", sql)[1]
        names = re.findall(r"'(\w+)'", sql)
        rows = [{"table_name": name, "partition_id": pid, "total_rows": 10, "total_logical_bytes": 100}
                for name in names if name not in ABSENT
                for pid in ("20260901", "20261130", "20261201", "__NULL__")]
        assert dataset in ("pmax_raw", "pmax_marts")
        return SimpleNamespace(result=lambda: rows, total_bytes_billed=10485760)

    def get_table(self, ref):
        self.tables.append(ref)
        table = ref.rsplit(".", 1)[1]
        if table in ABSENT:
            raise NotFound(f"Not found: Table {ref}")
        if table in RAW_TABLES:
            spec = RAW_TABLES[table]
            field, names = spec.partition_field, [f.name for f in spec.fields]
        else:
            field = "date" if table.startswith("mart_") else "snapshot_date"
            names = [field, "account_id", "campaign_id"]
        return SimpleNamespace(num_rows=40, num_bytes=4000, clustering_fields=["account_id"],
                               time_partitioning=SimpleNamespace(field=field, type_="DAY"),
                               schema=[SimpleNamespace(name=n, field_type="STRING") for n in names])


@pytest.fixture
def config_file(tmp_path):
    text = EXAMPLE.read_text(encoding="utf-8")
    text = text.replace("your-project-id", PROJECT).replace('"1234567890"', f'"{ACCOUNT}"')
    path = tmp_path / "config.yaml"
    path.write_text(text, encoding="utf-8")
    return path


def _run(config_file, tmp_path, *extra, client=None):
    out = tmp_path / "record" / "cap-inputs.json"
    code = measure.main(["--config", str(config_file), "--as-of", DAY, "--out", str(out), *extra],
                        client=client, now=lambda: NOW)
    return code, out


def test_the_steps_are_the_nine_whose_caps_were_never_derived():
    carried = {step.name for step in caps.billed(caps.NEW)} - set(caps.DERIVED)
    assert set(measure.STEPS) == carried and len(measure.STEPS) == 9
    by_name = {step.name: step for step in MANIFEST.steps}
    for name in measure.STEPS:
        assert by_name[name].kind in ("table", "assertion")
        assert by_name[name].maximum_bytes_billed is not None


def test_the_statements_are_the_runners_and_read_the_tables_the_proof_counts():
    config = SimpleNamespace(deployment=SimpleNamespace(project="fixture-project"),
                             datasets=Datasets(),
                             cohort_days=[0, 1, 3], reporting_window_days=90, storage="window",
                             tolerances=Tolerances())
    ctx = measure.run_context(config, date(2026, 1, 31))
    steps = measure.measured_steps(MANIFEST, config, ctx)
    reads = release_proof.manifest_reads(MANIFEST)
    by_name = {step.name: step for step in MANIFEST.steps}
    assert [step["name"] for step in steps] == list(measure.STEPS)
    for step in steps:
        expected = dry_run_statements(render(by_name[step["name"]], config, ctx))
        assert [(s["number"], s["sql"]) for s in step["statements"]] == expected
        assert [{t for _, t in s["tables"]} for s in step["statements"]] == [set(t) for t in reads[step["name"]]]
        assert step["cap"] == by_name[step["name"]].maximum_bytes_billed
        assert step["floor"] == release_proof.bill_floor(reads[step["name"]])


def test_every_billed_query_has_its_cap_and_label_and_every_other_is_dry(config_file, tmp_path):
    client = FakeClient()
    assert _run(config_file, tmp_path, client=client)[0] == 0
    labels = job_labels(f"cap-inputs-{DAY}", "prod", "cap-inputs")
    billed = [(sql, cfg) for sql, cfg, _ in client.jobs if not cfg.dry_run]
    assert len(billed) == 2
    for sql, cfg in billed:
        assert cfg.maximum_bytes_billed == measure.READ_CAP
        assert cfg.use_query_cache is False
        assert sql.startswith("SELECT ") and ";" not in sql and "INFORMATION_SCHEMA.PARTITIONS" in sql
    for sql, cfg, prefix in client.jobs:
        assert cfg.labels == labels
        assert isinstance(cfg.maximum_bytes_billed, int) and cfg.maximum_bytes_billed > 0
        assert prefix == f"pmax_cap-inputs-{DAY}_"
        if "INFORMATION_SCHEMA" not in sql:
            assert cfg.dry_run is True
    # The statements of the nine steps are among the dry runs, with the run's parameters.
    dry = [cfg for sql, cfg, _ in client.jobs if cfg.dry_run and "@as_of" in sql]
    assert dry and all({p.name for p in cfg.query_parameters} <= {"as_of", "run_id"} for cfg in dry)


def test_the_upper_cost_printed_is_the_sum_of_the_caps_sent(config_file, tmp_path, capsys):
    client = FakeClient()
    _run(config_file, tmp_path, client=client)
    out = capsys.readouterr().out
    printed = int(re.search(r"upper cost: (\d+) bytes billed", out)[1])
    sent = sum(cfg.maximum_bytes_billed for _, cfg, _ in client.jobs if not cfg.dry_run)
    assert printed == sent == 2 * measure.READ_CAP == 209715200
    assert out.index("upper cost") < out.index("DONE  statements dry-run")


def test_the_output_names_no_project_account_or_address(config_file, tmp_path, capsys):
    code, out = _run(config_file, tmp_path, client=FakeClient())
    printed = capsys.readouterr().out
    record = out.read_text(encoding="utf-8")
    for text in (printed, record):
        assert PROJECT not in text and ACCOUNT not in text and "someone@example.com" not in text
    assert "<project>" in record and "<account>" in record and "<address>" in record


def test_the_record_holds_the_inputs_of_the_derivation(config_file, tmp_path):
    _, out = _run(config_file, tmp_path, client=FakeClient())
    record = json.loads(out.read_text(encoding="utf-8"))
    assert record["upper_cost_bytes"] == 209715200 and record["as_of"] == DAY
    assert [step["name"] for step in record["steps"]] == list(measure.STEPS)
    placement = record["steps"][0]
    insert = placement["statements"][1]
    assert insert["dry_run"]["bytes_processed"] is None and insert["dry_run"]["error"]
    approvals = next(s for s in record["steps"] if s["name"] == "assert_asset_approvals_verified")
    assert approvals["statements"][0]["dry_run"]["bytes_processed"] > 0
    assert "pmax_raw.entities_asset_group_asset" in approvals["statements"][0]["columns_named"]
    assert record["tables"]["pmax_raw.breakdown_placement"] == {"exists": False}
    links = record["tables"]["pmax_raw.entities_asset_group_asset"]
    assert links["rows"] == 40 and links["partition_field"] == "snapshot_date"
    history = links["partitions"]
    assert (history["earliest"], history["latest"], history["day_partitions"]) == ("2026-09-01", "2026-12-01", 3)
    assert history["scopes"]["as_of"]["partitions"] == 1
    assert history["scopes"]["history"]["partitions"] == 3
    # The window starts 90 days before as_of, after the earliest partition.
    assert history["scopes"]["window"]["partitions"] == 2
    assert history["scopes"]["published"]["partitions"] == 1
    assert history["not_a_day"]["partitions"] == 1
    column = links["columns"][0]
    assert set(column["bytes"]) == {"table", "as_of", "history"}
    facts = record["tables"]["pmax_marts.mart_performance_campaign"]["columns"][0]
    assert set(facts["bytes"]) == {"table", "window"}
    assert out.stat().st_mode & 0o777 == 0o600


def test_plan_sends_nothing_and_writes_nothing(config_file, tmp_path, capsys):
    client = FakeClient()
    code, out = _run(config_file, tmp_path, "--plan", client=client)
    assert code == 0 and client.jobs == [] and client.tables == [] and not out.exists()
    printed = capsys.readouterr().out
    assert "PLAN  upper cost: 209715200 bytes billed" in printed and PROJECT not in printed


def test_a_refused_operator_stops_before_any_query(config_file, tmp_path, monkeypatch):
    from google.cloud import bigquery

    made = []
    monkeypatch.setattr(bigquery, "Client", lambda *a, **k: made.append(k) or FakeClient())

    def refused():
        raise ValueError("retention: ADC must be a user credential, never impersonated or service-account "
                         "credentials")

    with pytest.raises(SystemExit, match="ADC must be a user credential"):
        measure.main(["--config", str(config_file), "--as-of", DAY, "--out", str(tmp_path / "r.json")],
                     operator=refused, now=lambda: NOW)
    assert made == [] and not (tmp_path / "r.json").exists()


def test_an_existing_record_is_never_overwritten(config_file, tmp_path):
    out = tmp_path / "record" / "cap-inputs.json"
    out.parent.mkdir()
    out.write_text("kept", encoding="utf-8")
    client = FakeClient()
    with pytest.raises(SystemExit, match="never overwritten"):
        _run(config_file, tmp_path, client=client)
    assert out.read_text(encoding="utf-8") == "kept" and client.jobs == []


def test_the_record_goes_to_a_dated_folder_under_deployments():
    assert measure.default_out(NOW) == PRODUCT / "deployments" / "cap-inputs-2026-12-02" / "cap-inputs.json"
