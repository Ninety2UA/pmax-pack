"""scripts/lint_plan_commands.py against the installed Cloud SDK.

The deploy harness runs the lint on both routes' plan output; these cases show
that it refuses what the real CLI would refuse. They need a Cloud SDK on PATH.
"""
from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path

import pytest

PRODUCT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("lint_plan_commands", PRODUCT / "scripts/lint_plan_commands.py")
lint = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lint)

try:
    lint.sdk_root()
except SystemExit:
    pytestmark = pytest.mark.skip(reason="no Cloud SDK install on PATH")


def test_bash_quoted_words_round_trip():
    line = r"bq --headless=true query --label=app:pmax $'SELECT 1\nFROM `p.d.t`' \<\ note"
    assert lint.split_bash_quoted(line) == [
        "bq", "--headless=true", "query", "--label=app:pmax", "SELECT 1\nFROM `p.d.t`", "< note"]
    with pytest.raises(ValueError):
        lint.split_bash_quoted("bq query 'SELECT 1")


@pytest.mark.parametrize("line,finding", [
    ("PLAN  gcloud run jobs execute pmax-pack-daily --region=europe-west1 --wait", None),
    ("PLAN  gcloud run jobs execute pmax-pack-daily --regoin=europe-west1", "unknown flag --regoin"),
    ("PLAN  gcloud run jobz list --region=europe-west1", "gcloud run"),
    ("PLAN  gcloud config get-value account", "not a command"),
    ("PLAN  gcloud scheduler jobs pause pmax-pack-daily --location=europe-west1 --quiet", None),
    # Phase 50 resets the command with an empty value, as the SDK's help says.
    ("PLAN  gcloud run jobs deploy pmax-pack-daily --region=europe-west1 --command= --args=run --quiet", None),
    ("PLAN  gcloud run jobs deploy pmax-pack-daily --region=europe-west1 --comand= --args=run", "unknown flag --comand"),
    ("PLAN  bq --headless=true --project_id=p --location=EU --format=json query --use_legacy_sql=false 'SELECT 1'", None),
    ("PLAN  bq query --headless=true --use_legacy_sql=false 'SELECT 1'", "global flag --headless after the subcommand"),
    ("PLAN  bq --headless=true query --use_legacy_sqll=false 'SELECT 1'", "unknown flag --use_legacy_sqll"),
    ("PLAN  bq --headless=true query --use_legacy_sql=false 'SELEC 1 FRM t'", "does not parse"),
    ("PLAN  env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= bq --headless=true --quiet ls --max_results=1 p:d", None),
])
def test_printed_commands_are_checked_against_the_installed_cli(line, finding):
    findings = lint.lint_line(line)
    if finding is None:
        assert findings == []
    else:
        assert any(finding in item for item in findings), findings


@pytest.mark.parametrize("sql,finding", [
    # Phase 88's guarded twin migration: the ALTER inside the IF is parsed.
    ("IF EXISTS (SELECT 1 FROM `p.d.INFORMATION_SCHEMA.TABLES` WHERE table_name = 't') THEN\n"
     "  ALTER TABLE `p.d.t` ADD COLUMN IF NOT EXISTS c BOOL;\nEND IF;", None),
    ("IF EXISTS (SELECT 1 FROM `p.d.INFORMATION_SCHEMA.TABLES` WHERE table_name = 't') THEN\n"
     "  ALTER TABLE `p.d.t` ADD COLUMN IF NOT EXISTS c BOOL FROM;\nEND IF;", "unparsed statement"),
    # Phase 25's snapshot loop: the loop query and the body are checked.
    ("FOR r IN (SELECT table_name FROM `p.d.INFORMATION_SCHEMA.TABLES`) DO "
     "EXECUTE IMMEDIATE FORMAT('SELECT %s', r.table_name); END FOR;", None),
    ("FOR r IN (SELECT table_name FROM `p.d.T` WHERE) DO SELECT 1; END FOR;", "does not parse"),
    ("IF TRUE THEN SELECT 1; ELSE SELECT (1 +; END IF;", "does not parse"),
    # CASE ... THEN ... ELSE ... END inside a statement is not a block.
    ("SELECT CASE WHEN x THEN 1 ELSE 2 END AS y FROM t; BEGIN TRANSACTION; DELETE FROM t WHERE TRUE; "
     "COMMIT TRANSACTION;", None),
    ("IF CASE WHEN a THEN b ELSE c END THEN SELECT 1; END IF;", None),
    # A comment before the block keyword must not hide its condition.
    ("-- guard\nIF 1 + THEN SELECT 1; END IF;", "does not parse"),
    ("-- guard\nIF 1 = 1 THEN SELECT 1; END IF;", None),
])
def test_procedural_bodies_are_parsed(sql, finding):
    findings = lint.check_sql(sql)
    if finding is None:
        assert findings == []
    else:
        assert any(finding in item for item in findings), findings


def test_space_separated_flag_values_are_not_positionals():
    assert lint.gcloud_words(["run", "jobs", "describe", "--project", "p", "job-a", "--region", "r", "--quiet"]) \
        == ["run", "jobs", "describe", "job-a"]
    args = ["--location", "EU", "query", "--parameter", "as_of:DATE:2026-01-01", "--nouse_legacy_sql", "SELECT 1"]
    assert lint.bq_words(args) == ("query", ["SELECT 1"])
    assert lint.check_bq(args) == ([], "SELECT 1")


def test_a_plan_file_with_a_multi_line_statement(tmp_path: Path):
    plan = tmp_path / "plan.out"
    plan.write_text("PHASE 68\nPLAN  bq --headless=true query --use_legacy_sql=false 'SELECT\n  1 AS x'\n"
                    "PLAN  free text with an 'apostrophe\n")
    assert lint.main([str(plan)]) == 0
    plan.write_text("PLAN  bq --headless=true query --use_legacy_sql=false 'SELECT\n  (1 +'\n")
    assert lint.main([str(plan)]) == 1


FAKE = PRODUCT / "deploy/tests/fakes/cloud_fake.py"


def _fake(tmp_path: Path, state: dict, *call: str, **env: str):
    import subprocess
    import sys

    state_path = tmp_path / "state.json"
    if not state_path.exists():
        state_path.write_text(json.dumps({"project": "p", **state}))
    # A cache folder of the caller's could hold another SDK's flag lists.
    inherited = {key: value for key, value in os.environ.items() if key != "FAKE_BQ_HELP_CACHE"}
    return subprocess.run([sys.executable, str(FAKE), *call], capture_output=True, text=True, check=False,
                          env={**inherited, "FAKE_CLOUD_STATE": str(state_path),
                               "FAKE_CLOUD_LOG": str(tmp_path / "calls.jsonl"), **env})


def test_an_inherited_help_cache_does_not_reach_the_fake(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("FAKE_BQ_HELP_CACHE", str(tmp_path))
    result = _fake(tmp_path, {"query_rows": [{"n": "1"}]}, "bq", "--headless=true", "--project_id=p",
                   "--format=json", "query", "--use_legacy_sql=false", "SELECT 1 AS n")
    assert result.returncode == 0, result.stderr
    assert [path.name for path in tmp_path.glob("*.json")] == ["state.json"]


def test_fake_answers_an_absent_resource_as_each_real_cli_does(tmp_path: Path):
    # bq: "BigQuery error in show operation: Not found: ..." on stdout, exit 2.
    shown = _fake(tmp_path, {}, "bq", "--headless=true", "--project_id=p", "--format=none", "show",
                  "p:a_dataset_name_long_enough_to_wrap_the_eighty_column_error_line")
    assert shown.returncode == 2 and shown.stderr == ""
    assert shown.stdout.startswith("BigQuery error in show operation: Not found: Dataset")
    assert "\n" in shown.stdout.strip()
    # gcloud iam service-accounts describe: PERMISSION_DENIED for an absent account.
    described = _fake(tmp_path, {}, "gcloud", "iam", "service-accounts", "describe",
                      "a@p.iam.gserviceaccount.com", "--project=p", "--quiet")
    assert described.returncode == 1 and "PERMISSION_DENIED" in described.stderr
    listed = _fake(tmp_path, {}, "gcloud", "iam", "service-accounts", "list", "--project=p",
                   "--filter=email=a@p.iam.gserviceaccount.com", "--format=value(email)", "--quiet")
    assert listed.returncode == 0 and listed.stdout == ""
    # Other gcloud describes: NOT_FOUND on stderr, and a space-separated flag
    # value is never taken for the resource name.
    absent = _fake(tmp_path, {}, "gcloud", "secrets", "describe", "--project", "p", "s", "--quiet")
    assert absent.returncode == 1 and "NOT_FOUND: secret s not found" in absent.stderr


def test_fake_refuses_what_the_real_cloud_refuses(tmp_path: Path):
    query = _fake(tmp_path, {}, "bq", "--headless=true", "--project_id=p", "query",
                  "--use_legacy_sql=false", "IF TRUE THEN SELECT (1 +; END IF;")
    assert query.returncode == 1 and "Error in query string" in query.stdout
    mounted = {"jobs": {"j": {"metadata": {"name": "j"}, "spec": {"template": {"spec": {"template": {"spec": {
        "containers": [{"volumeMounts": [{"name": "vol-1", "mountPath": "/secrets"}]}]}}}}}}}}
    deploy = ["gcloud", "run", "jobs", "deploy", "j", "--project=p", "--region=r", "--image=i@sha256:x",
              "--clear-volumes", "--set-secrets=/secrets/google-ads.yaml=s:1", "--quiet"]
    cloud = tmp_path / "mounted"
    cloud.mkdir()
    refused = _fake(cloud, mounted, *deploy)
    assert refused.returncode == 1 and "Cannot update mount [/secrets]" in refused.stderr
    accepted = _fake(cloud, mounted, *deploy[:-1], "--clear-volume-mounts", "--quiet")
    assert accepted.returncode == 0, accepted.stderr


@pytest.mark.parametrize("sql,tables", [
    ("SELECT 1", 0),
    ("SELECT MAX(as_of) FROM `p.r.campaign_truth`", 1),
    # Two INFORMATION_SCHEMA views: 20 MiB, refused live under a 10 MiB cap.
    ("SELECT (SELECT COUNT(*) FROM `p.d.INFORMATION_SCHEMA.COLUMNS`) AS a, "
     "(SELECT COUNT(*) FROM `p.d.INFORMATION_SCHEMA.TABLES`) AS b", 2),
    # A join of two tables: also 20 MiB.
    ("SELECT COUNT(*) FROM `p.d.a` AS c LEFT JOIN (SELECT DISTINCT k FROM `p.d.b`) AS s USING (k)", 2),
    # A CTE is not a table; a table read twice counts once.
    ("WITH c AS (SELECT k FROM `p.d.a`) SELECT * FROM c JOIN `p.d.a` USING (k)", 1),
    # Written tables are not read; a DELETE or MERGE target is.
    ("CREATE TABLE IF NOT EXISTS `p.d.x` AS SELECT * FROM `p.r.y`", 1),
    ("INSERT INTO `p.d.x` (a) SELECT a FROM `p.r.y`", 1),
    ("DELETE FROM `p.d.x` WHERE d = @as_of", 1),
    ("DROP TABLE IF EXISTS `p.d.x`", 0),
    ("ALTER TABLE `p.d.x` ADD COLUMN IF NOT EXISTS c BOOL", 0),
])
def test_tables_a_statement_reads(sql, tables):
    assert len(lint.read_tables(sql)) == tables


def test_a_script_is_held_to_the_sum_of_its_statements_floors():
    # A cap bounds the whole script: two reads of one view bill 10 MiB each.
    script = ("IF EXISTS (SELECT 1 FROM `p.d.INFORMATION_SCHEMA.TABLES` WHERE table_name = 't') THEN\n"
              "  ALTER TABLE `p.d.t` DROP COLUMN IF EXISTS c;\nEND IF;\n"
              "IF EXISTS (SELECT 1 FROM `p.d.INFORMATION_SCHEMA.TABLES` WHERE table_name = 'u') THEN\n"
              "  ALTER TABLE `p.d.u` DROP COLUMN IF EXISTS c;\nEND IF;\n")
    assert lint.bytes_floor(script) == 2 * lint.BYTES_PER_TABLE
    assert lint.bytes_cap_findings(script, 20971520) == []
    assert lint.bytes_cap_findings(script, 10485760) != []


@pytest.mark.parametrize("cap,finding", [
    ("--maximum_bytes_billed=10485760",
     "Query exceeded limit for bytes billed: 10485760. 20971520 or higher required."),
    ("--maximum_bytes_billed=20971520", None),
    ("--use_legacy_sql=false", None),
])
def test_a_printed_cap_below_the_per_table_floor_is_flagged(cap, finding):
    line = ("PLAN  bq --headless=true --project_id=p --location=EU --format=json query --use_legacy_sql=false "
            f"{cap} 'SELECT COUNT(*) FROM `p.d.a` JOIN `p.d.b` USING (k)'")
    findings = lint.lint_line(line)
    assert findings == ([] if finding is None else ["bq query: " + finding])


def test_fake_refuses_a_cap_below_the_per_table_floor_in_bigquerys_words(tmp_path: Path):
    call = ["bq", "--headless=true", "--project_id=p", "--format=json", "query", "--use_legacy_sql=false"]
    sql = "SELECT COUNT(*) FROM `p.d.a` JOIN `p.d.b` USING (k)"
    refused = _fake(tmp_path, {}, *call, "--maximum_bytes_billed=10485760", sql)
    assert refused.returncode == 1
    # bq wraps its error at 80 columns.
    assert " ".join(refused.stdout.split()) == ("BigQuery error in query operation: Query exceeded limit for "
                                                "bytes billed: 10485760. 20971520 or higher required.")
    accepted = _fake(tmp_path, {}, *call, "--maximum_bytes_billed=104857600", sql)
    assert accepted.returncode == 0, accepted.stdout
