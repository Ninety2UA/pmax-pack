#!/usr/bin/env bash
# Retained contracts: plan output, refusals, phase-25 pointer, phase-80 parity, and CI.
set -euo pipefail

# No argument runs every suite, the bash checks and the rehearsal harness.
# --skip-rehearsal leaves the rehearsal to its own make target. --shard is how
# deploy/tests/parallel_cases.py starts a child: it runs only the named cases
# of one suite and writes what ran to RESULT.
usage() {
  echo "usage: test_deploy_plan.sh [--skip-rehearsal | --shard u11|u18 RESULT CASE...]" >&2
  exit 2
}
shard_suite=""
skip_rehearsal=0
case "${1-}" in
  "") [[ $# -eq 0 ]] || usage ;;
  --skip-rehearsal) [[ $# -eq 1 ]] || usage; skip_rehearsal=1 ;;
  --shard)
    [[ $# -ge 4 && ( "$2" == u11 || "$2" == u18 ) && -n "$3" ]] || usage
    shard_suite="$2"
    export PMAX_TEST_SHARD_RESULT="$3" PMAX_TEST_WORKERS=1
    shift 3
    if [[ "$shard_suite" == u11 ]]; then
      export U11_TESTS_ONLY=1 U18_TESTS_ONLY=0 U11_CASE="$*"
    else
      export U18_TESTS_ONLY=1 U11_TESTS_ONLY=0 U18_CASE="$*"
    fi
    ;;
  *) usage ;;
esac
[[ -n "$shard_suite" ]] || unset PMAX_TEST_SHARD_RESULT

# shellcheck source=lib.sh
# shellcheck disable=SC1091
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
# Document pins: tests/unit/test_deploy_documents.py.

start_suite_ledger test_deploy_plan.sh

if [[ -z "$shard_suite" ]]; then

uv run python - "$ROOT" <<'PY_ALERT_IMAGE'
from pathlib import Path
import os
import re
import subprocess
import sys
import unittest

root = Path(sys.argv[1])
source = (root / 'deploy/deploy.sh').read_text()
functions = '\n'.join(re.findall(r'^\w+\(\) \{\n.*?^\}', source, re.M | re.S))


class ImmutableAlertImageTests(unittest.TestCase):
    def test_alert_proof_refuses_tag_only_images(self):
        for image in ('test-image:latest', 'registry.example.test/test/image:latest'):
            with self.subTest(image=image):
                result = subprocess.run(
                    ['bash', '-c', 'set -euo pipefail\n' + functions + '\nalert_proof_path'],
                    env={**os.environ, 'PMAX_IMAGE_REF': image, 'ROOT': str(root),
                         'PROJECT': 'test-pmax-project'},
                    text=True, capture_output=True, stdin=subprocess.DEVNULL)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('alert-proof requires an immutable image digest',
                              result.stdout + result.stderr)
                self.assertNotIn('alert-proof-', result.stdout)


if __name__ == '__main__':
    sys.path.insert(0, str(root / 'deploy/tests'))
    from parallel_cases import run_suite
    run_suite('alert-image', shardable=False)
PY_ALERT_IMAGE
fi

# Upgrade fixtures select storage; the missing-storage case removes it explicitly.
printf '\nstorage: window\n' >>"$TMP/config.yaml"
uv run python - "$TMP/bin/gcloud" <<'PY_U11_LEGACY_CAT'
from pathlib import Path
import sys
path = Path(sys.argv[1])
source = path.read_text()
source = source.replace('case "$*" in', 'case "$*" in\n  "storage cat "*) cat "$FAKE_CONFIG" ;;', 1)
path.write_text(source)
PY_U11_LEGACY_CAT

# Actual phase contracts with isolated cloud metadata and CLI leaves.
if [[ "${U18_TESTS_ONLY:-0}" != 1 ]]; then
uv run python - "$ROOT" "$TMP" <<'PY_U11'
from __future__ import annotations
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
import yaml
from pmax_pack.config import load_config

root, base = map(Path, sys.argv[1:])
sys.path.insert(0, str(root / 'deploy/lib'))
sys.path.insert(0, str(root / 'deploy/tests/fakes'))
import rollback_release  # noqa: E402
# The build inputs a build record of an upgrade names, as the driver defines them.
import ast  # noqa: E402
BUILD_INPUTS = [*ast.literal_eval(re.search(r'^BUILD_INPUTS = (\(.*?\))$',
                                            (root / 'deploy/deploy.sh').read_text(), re.M | re.S)[1])]


class MigrationRetentionDeployTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.directory.cleanup)
        self.work = Path(self.directory.name)
        self.bin = self.work / 'bin'
        self.bin.mkdir()
        self.log = self.work / 'calls.jsonl'
        self.config = self.work / 'config.yaml'
        self.config.write_text((base / 'config.yaml').read_text() + '\nreporting_window_days: 90\nstart_date: 2026-06-01\n')
        self.env = {
            **os.environ, 'PATH': f'{self.bin}:{os.environ["PATH"]}',
            'U11_REAL_UV': shutil.which('uv'), 'U11_LOG': str(self.log),
            'U11_CONFIG': str(self.config), 'U11_SOURCE_ROOT': str(root),
            'U11_REMOTE_CONFIG': str(self.work / 'remote-config.yaml'),
            'ROOT': str(self.work), 'PHASE_ROOT': str(root / 'deploy/phases'),
            'PLAN': '0', 'ASSUME_YES': '0',
            'PROJECT': 'test-pmax-project', 'REGION': 'europe-west1',
            'WORK_DIR': str(self.work / 'evidence'), 'CONFIG_LOCAL': str(self.config),
            'CONFIG_FILE': str(self.config), 'CONFIG_URI': 'gs://test-config-bucket/test.yaml',
            'PHASE_STATE': str(self.work / 'phase.env'), 'UPGRADE': '1',
            'CREDENTIAL_FILE': str(base / 'credential.yaml'),
            'OPERATOR_IDENTITY': 'operator@example.test', 'SECRET_NAME': 'pmax-google-ads',
            'SECRET_VERSION': '7', 'OAUTH_STATUS': 'production',
            'REPORT_BUCKET': 'test-report-bucket', 'CONFIG_BUCKET': 'test-config-bucket',
            'IMAGE_REF': 'europe-west1-docker.pkg.dev/test-pmax-project/pmax-pack/pmax-pack@sha256:current', 'RUN_DAY': '2026-09-18',
            'PMAX_MIGRATION_REVIEWED': '1', 'PMAX_RETENTION_CONFIRMED': '91',
            'PMAX_CONFIRMED_PHASES': '68-migration,89-retention',
            'PMAX_IMAGE_REF': '',
            'PMAX_EXECUTION_MAX_POLLS': '1', 'PMAX_EXECUTION_POLL_SECONDS': '0',
            'RUNTIME_SA': 'pmax-runtime@test-pmax-project.iam.gserviceaccount.com',
            'DATASET_RAW': 'pmax_raw', 'DATASET_MARTS': 'pmax_marts',
            'DATASET_OPS': 'pmax_ops', 'DATASET_VERIFY': 'pmax_marts_verify',
            'DATASET_REPORTING': 'pmax_reporting', 'DATASET_REPORTING_VERIFY': 'pmax_reporting_verify',
            'DATASET_SNAPSHOTS': 'pmax_snapshots',
            'STORAGE': 'window', 'REPORTING_WINDOW_DAYS': '90', 'REVIEW_RECORDED': '1',
            'PMAX_ANCHOR_CHECKOUT': str(root), 'PMAX_ANCHOR_CONFIG': str(self.config),
            # What phases 50 to 65 of a launch export, for its state check.
            'PMAX_ENV': 'prod', 'CONFIG_GENERATION': '7', 'JOB_SCHEDULE': '0 4 * * *',
            'JOB_URI': 'https://run.example.test/jobs/pmax-pack-daily:run', 'ACCOUNT_TIMEZONE': 'Europe/Berlin',
            'INVOKER_SA': 'pmax-invoker@test-pmax-project.iam.gserviceaccount.com',
            'LAUNCH_PRODUCT_TREE': 'd' * 40, 'PMAX_NOTIFICATION_CHANNEL': 'test-channel',
            # The launch's own UTC day and folder, as the driver sets them.
            'LAUNCH_DAY': time.strftime('%Y-%m-%d', time.gmtime()),
            'LAUNCH_FOLDER': str(self.work / 'deployments/test-pmax-project/launches/fixture'),
        }
        self.env.pop('LADDER_GENERATION', None)
        Path(self.env['WORK_DIR']).mkdir()
        (self.work / 'deploy').symlink_to(root / 'deploy', target_is_directory=True)
        (self.work / 'src').symlink_to(root / 'src', target_is_directory=True)
        self.adc = self.work / 'adc.json'
        self.adc.write_text(json.dumps({'type': 'authorized_user'}))
        self.env['GOOGLE_APPLICATION_CREDENTIALS'] = str(self.adc)
        self.state = self.work / 'options.json'
        self.env['U11_STATE'] = str(self.state)
        self.seed_options(differing=False)
        self.functions = self.work / 'functions.sh'
        source = (root / 'deploy/deploy.sh').read_text()
        self.functions.write_text('\n'.join(re.findall(r'^\w+\(\) \{\n.*?^\}', source, re.M | re.S)))
        shim = r'''
import json, os, shutil, sys
from pathlib import Path
args = sys.argv[1:]
command = Path(sys.argv[0]).name
with open(os.environ['U11_LOG'], 'a') as f:
    f.write(json.dumps({'command': command, 'args': args, 'impersonation': os.environ.get('CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT', '')}) + '\n')
text = ' '.join(args)
fault = os.environ.get('U11_FAULT', '')
# U11_CUT_AT 'gcloud:<leaf>' cuts the launch at that gcloud call: SIGKILL to
# the process group, which only a session cut_phase started may receive.
cut_at = os.environ.get('U11_CUT_AT', '')
if (os.environ.get('U11_CUT_SESSION') == '1' and command == 'gcloud' and cut_at.startswith('gcloud:')
        and text.startswith(cut_at[len('gcloud:'):])):
    import signal
    os.killpg(os.getpgrp(), signal.SIGKILL)
if os.environ.get('U11_POPULATION') and command in ('gcloud', 'bq', 'uv'):
    # Phase 75's drill and the proof of its population run
    # (deploy/tests/fakes/population_fake.py).
    sys.path.insert(0, os.environ['U11_SOURCE_ROOT'] + '/deploy/tests/fakes')
    import population_fake
    answered = population_fake.answer(command, args)
    if answered is not None: sys.exit(answered)
if command == 'uv':
    if 'pmax-pack' in args:
        command_args = args[args.index('pmax-pack') + 1:]
        if command_args[0] != 'retention': sys.exit(0)
        sys.path.insert(0, os.environ['U11_SOURCE_ROOT'] + '/src')
        import re
        from types import SimpleNamespace
        from unittest.mock import patch
        from pmax_pack import cli, retention
        from pmax_pack.config import load_config
        config = load_config(os.environ.get('PMAX_CONFIG', os.environ['U11_CONFIG']))
        state_path = Path(os.environ['U11_STATE'])
        def query(client, cfg, run_id, sql, params=None):
            # U11_CUT_AFTER_ALTERS: the launch is killed, with its whole
            # session, when it would make the change after that many.
            made = Path(os.environ['U11_LOG']).read_text().count('"retention_sql", "args": ["ALTER TABLE')
            if sql.startswith('ALTER TABLE') and str(made) == os.environ.get('U11_CUT_AFTER_ALTERS'):
                import signal
                os.killpg(os.getpgrp(), signal.SIGKILL)
            with open(os.environ['U11_LOG'], 'a') as f:
                f.write(json.dumps({'command': 'retention_sql', 'args': [sql]}) + '\n')
            options = json.loads(state_path.read_text())
            if 'TABLE_OPTIONS' in sql:
                dataset = re.search(r'FROM `([^`]+)\.INFORMATION_SCHEMA', sql).group(1)
                return [{'table_name': table.rsplit('.', 1)[-1], 'option_name': 'partition_expiration_days',
                         'option_value': value} for table, value in options.items()
                        if table.rsplit('.', 1)[0] == dataset]
            if sql.startswith('ALTER TABLE'):
                table, value = re.search(r'ALTER TABLE `([^`]+)` SET OPTIONS \(partition_expiration_days = (NULL|\d+)\)', sql).groups()
                options[table] = None if value == 'NULL' else int(value)
                state_path.write_text(json.dumps(options))
                return []
            raise AssertionError('unexpected retention SQL: ' + sql)
        class DatasetClient:
            # get_dataset metadata: time travel set on raw and marts only.
            def get_dataset(self, dataset):
                from google.cloud.bigquery import Dataset
                project, name = dataset.split('.')
                hours = {'pmax_raw': '48', 'pmax_marts': '72'}.get(name)
                resource = {'datasetReference': {'projectId': project, 'datasetId': name}}
                if hours: resource['maxTimeTravelHours'] = hours
                return Dataset.from_api_repr(resource)
        class LeaseBucket:
            # No lease object: the ladder's idle check already refused a live one.
            def blob(self, name):
                from google.api_core.exceptions import NotFound
                def missing(*a, **k): raise NotFound(name)
                return SimpleNamespace(download_as_text=missing)
        storage = SimpleNamespace(bucket=lambda name: LeaseBucket())
        # A live apply verifies the operator's user ADC and reads the Scheduler
        # and the executions itself, at the moment of mutation. The ladder's
        # gcloud fake already answered PAUSED and settled; python_scheduler and
        # python_execution model a change between the two looks.
        from google.oauth2.credentials import Credentials
        def log_read(name, args):
            with open(os.environ['U11_LOG'], 'a') as f:
                f.write(json.dumps({'command': name, 'args': args}) + '\n')
        def tokeninfo(url, data=None, timeout=None, allow_redirects=None):
            assert url == 'https://oauth2.googleapis.com/tokeninfo' and data == [('access_token', 'TEST_ADC_TOKEN_NEVER_PRINT')]
            assert allow_redirects is False
            log_read('apply_tokeninfo', [])
            return SimpleNamespace(status_code=200, raise_for_status=lambda: None,
                                   json=lambda: {'email': 'operator@example.test', 'email_verified': 'true'})
        class Answer:
            def __init__(self, body): self.status_code, self.body = 200, body
            def json(self): return self.body
        class IdleSession:
            def get(self, url, params=None, timeout=None, allow_redirects=None):
                assert allow_redirects is False
                log_read('idle_read', [url, json.dumps(params or {}, sort_keys=True)])
                if 'cloudscheduler.googleapis.com' in url:
                    return Answer({'state': 'ENABLED' if fault == 'python_scheduler' else 'PAUSED'})
                if (params or {}).get('pageToken') == 'page-1':
                    return Answer({'executions': [{'name': 'late'} if fault == 'python_execution'
                                                  else {'name': 'old', 'completionTime': '2026-09-17T01:00:00Z'}]})
                return Answer({'executions': [{'name': 'done', 'completionTime': '2026-09-18T01:00:00Z'}],
                               'nextPageToken': 'page-1'})
            def close(self): pass
        def session(credentials):
            assert credentials.quota_project_id == config.deployment.project
            return IdleSession()
        with patch.object(cli, '_load_runtime_dependencies', return_value=SimpleNamespace(config=config, bq_client=DatasetClient(), storage_client=storage)), patch.object(retention, '_query', side_effect=query), \
                patch('google.auth.default', return_value=(Credentials('TEST_ADC_TOKEN_NEVER_PRINT'), None)), \
                patch.object(Credentials, 'refresh', lambda self, request: None), \
                patch('requests.post', side_effect=tokeninfo), \
                patch.object(retention, '_authorized_session', side_effect=session, create=True):
            sys.exit(cli.main(command_args))
    if args[:3] == ['run', 'python', '-']:
        import subprocess
        code = sys.stdin.read()
        if '# RETENTION_ADC_PRINCIPAL' in code:
            prelude = """
import google.auth
from google.oauth2.credentials import Credentials
import requests
import os, json
from pathlib import Path
from unittest.mock import Mock
fault = os.environ.get("U11_FAULT", "")
google.auth.default = lambda **kw: (Credentials("TEST_ADC_TOKEN_NEVER_PRINT"), None)
Credentials.refresh = lambda self, request: None
def tokeninfo(url, **kwargs):
    assert url == "https://oauth2.googleapis.com/tokeninfo"
    assert kwargs["data"] == [("access_token", "TEST_ADC_TOKEN_NEVER_PRINT")]
    assert kwargs["allow_redirects"] is False
    assert 0 < kwargs["timeout"] <= 30
    with open(os.environ["U11_LOG"], "a") as stream:
        stream.write(json.dumps({"command":"adc_tokeninfo", "args":[]}) + "\\n")
    if fault == "adc_network":
        raise requests.RequestException("TEST_ADC_TOKEN_NEVER_PRINT")
    data = {"email": "different@example.test" if fault == "adc_mismatch" else "operator@example.test", "email_verified": "true"}
    if fault == "adc_missing_email": data.pop("email")
    if fault == "adc_unverified_email": data["email_verified"] = "false"
    if fault == "adc_service_email": data["email"] = "runtime@fixture.iam.gserviceaccount.com"
    return Mock(status_code=200, json=lambda: data, raise_for_status=lambda: None)
requests.post = tokeninfo
"""
            code = prelude + '\nexec(compile(' + repr(code) + ', "<adc-check>", "exec"))'
        if '# MIGRATION_DRY_CLIENT' in code:
            prelude = """
import json, os, re, threading
from types import SimpleNamespace
from pathlib import Path
from google.api_core.exceptions import NotFound
from google.cloud import bigquery
# The live tables are the anchor's schema inventory plus what this launch
# created: a table made through this client, or a CREATE TABLE sent by bq.
ROLES = {"pmax_raw": "raw", "pmax_marts": "marts", "pmax_reporting": "reporting",
         "pmax_parity_scratch": "parity_scratch"}
# The dry run calls this client from up to 24 threads, and each query reads
# the log back. On Linux a reader can see a line another thread is still
# writing, so the append and every read of the log take this one lock, and a
# line goes out in one write call.
LOG_LOCK = threading.Lock()
def log(entry):
    line = (json.dumps(entry) + "\\n").encode()
    with LOG_LOCK:
        fd = os.open(os.environ["U11_LOG"], os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
        try:
            while line:
                line = line[os.write(fd, line):]
        finally:
            os.close(fd)
def log_entries():
    with LOG_LOCK:
        text = Path(os.environ["U11_LOG"]).read_text()
    return [json.loads(line) for line in text.splitlines()]
# (role, table) of each live object, with what get_table returns for it: the
# table this client created, a table or view as BigQuery makes it from a CREATE
# statement sent by bq, or a bare object for the anchor inventory.
def live_objects():
    inventory = json.loads((Path(os.environ["U11_SOURCE_ROOT"]) / "deploy/tests/fixtures/anchor-schema-inventory.json").read_text())
    tables = {(role, table): object() for role, names in inventory.items() for table in names}
    for entry in log_entries():
        if entry["command"] == "bq_create":
            dataset, table = entry["args"][0].split(".")[1:]
            tables[(ROLES.get(dataset, dataset), table)] = (
                bigquery.Table.from_api_repr({"type": "TABLE", **entry["api"]}) if "api" in entry else object())
        elif entry["command"] == "bq_delete":
            dataset, table = entry["args"][0].split(".")[1:]
            tables.pop((ROLES.get(dataset, dataset), table), None)
        elif entry["command"] == "bq" and entry["args"]:
            from pmax_pack.statements import statements
            for sql in statements(entry["args"][-1]):
                for project, dataset, table in re.findall(r"^CREATE (?:TABLE|OR REPLACE VIEW|VIEW) (?:IF NOT EXISTS )?`([^`.]+)\\.([^`.]+)\\.([^`]+)`", sql):
                    tables[(ROLES.get(dataset, dataset), table)] = made_by(f"{project}.{dataset}.{table}", sql)
    return tables
def made_by(ref, sql):
    import sys
    sys.path.insert(0, str(Path(os.environ["U11_SOURCE_ROOT"]) / "deploy/lib"))
    import create_added_tables
    made = bigquery.Table(ref)
    view = re.match(r"CREATE OR REPLACE VIEW `[^`]+` AS\\s+(.+)", sql, re.S)
    # BigQuery describes every object with its type.
    made._properties["type"] = "VIEW" if view else "TABLE"
    if view:
        made.view_query = view[1]
        return made
    layout = create_added_tables.expected_layout(
        SimpleNamespace(name=ref.split(".")[-1], kind="ddl", partition_field=re.search(r"PARTITION BY (\\w+)", sql)[1],
                        clustering_fields=tuple(re.search(r"CLUSTER BY ([\\w, ]+?)\\s+AS", sql)[1].split(", "))),
        sql, ref)
    def field(name, kind, mode, fields):
        return bigquery.SchemaField(name, "RECORD" if kind == "STRUCT" else kind, mode,
                                    fields=[field(*sub) for sub in fields])
    made.schema = [field(*column) for column in layout.columns]
    made.time_partitioning = bigquery.TimePartitioning(field=layout.partition)
    made.clustering_fields = list(layout.clustering)
    return made
def live_tables():
    return set(live_objects())
class FakeDryJob:
    errors = None
class FakeDryClient:
    def __init__(self, project=None, location=None):
        log({"command": "bq_client", "args": [project, location]})
    def get_table(self, ref, **kwargs):
        dataset, table = str(ref).split(".")[1:]
        live = live_objects()
        if (ROLES.get(dataset, dataset), table) not in live:
            raise NotFound(str(ref))
        return live[(ROLES.get(dataset, dataset), table)]
    def create_table(self, table, exists_ok=False):
        ref = f"{table.project}.{table.dataset_id}.{table.table_id}"
        log({"command": "bq_create", "args": [ref],
             "schema": [[f.name, f.field_type, f.mode] for f in table.schema],
             "partition": table.time_partitioning.field if table.time_partitioning else None,
             "clustering": table.clustering_fields, "expires": bool(table.expires),
             "api": table.to_api_repr()})
        return table
    def delete_table(self, ref, not_found_ok=False):
        log({"command": "bq_delete", "args": [str(ref)]})
    def query(self, sql, job_config=None):
        log({"command": "bq_dry", "args": [sql], "dry_run": job_config.dry_run,
             "cap": job_config.maximum_bytes_billed, "labels": job_config.labels,
             "params": sorted(p.name for p in job_config.query_parameters)})
        if os.environ.get("U11_FAULT") == "dry_invalid":
            raise RuntimeError("400 injected dry-run validation error")
        live = live_tables()
        for dataset, table in re.findall(r"`[^`.]+\\.([^`.]+)\\.([^`]+)`", sql):
            if dataset in ROLES and table != "INFORMATION_SCHEMA" and not table.startswith("INFORMATION_SCHEMA") \\
                    and (ROLES[dataset], table) not in live:
                raise RuntimeError(f"404 Not found: Table test-pmax-project:{dataset}.{table}")
        return FakeDryJob()
bigquery.Client = FakeDryClient
"""
            code = prelude + '\nexec(compile(' + repr(code) + ', "<migration-dry>", "exec"))'
        if '# RELEASE_PROOF_CLIENT' in code:
            # The proof steps of phase 68 (deploy/tests/fakes/proof_bigquery.py).
            prelude = ('import sys\nsys.path.insert(0, ' + repr(os.environ['U11_SOURCE_ROOT'] + '/deploy/tests/fakes')
                       + ')\nimport proof_bigquery\nproof_bigquery.install()\n')
            code = prelude + '\nexec(compile(' + repr(code) + ', "<release-proof>", "exec"))'
        if fault == 'submission_write' and '".submission-"' in code:
            prelude = """
from pathlib import Path
original_open = Path.open
def fail_submission_write(path, *args, **kwargs):
    if path.name.startswith(".submission-"):
        raise OSError("injected submission staging failure")
    return original_open(path, *args, **kwargs)
Path.open = fail_submission_write
"""
            code = prelude + '\nexec(compile(' + repr(code) + ', "<submission-write>", "exec"))'
        if (os.environ.get('U11_CUT_SESSION') == '1' and os.environ.get('U11_CUT_AT') == 'record'
                and '.deployment-record-' in code):
            # The cut of phase 65's record write: once its staged bytes are
            # flushed, before they take the record's name.
            prelude = """
import os, signal
_fsync = os.fsync
def _cut(fd):
    _fsync(fd)
    os.killpg(os.getpgrp(), signal.SIGKILL)
os.fsync = _cut
"""
            code = prelude + '\nexec(compile(' + repr(code) + ', "<record-cut>", "exec"))'
        if os.environ.get('U11_SYNC_CHECK') == '1':
            # Logs every rename into place and whether the file renamed was
            # flushed to disk first.
            prelude = """
import json, os
_synced, _fsync, _replace = set(), os.fsync, os.replace
def _fsync_logged(fd):
    _fsync(fd)
    status = os.fstat(fd)
    _synced.add((status.st_dev, status.st_ino))
def _replace_logged(source, target, *rest, **named):
    status = os.stat(source)
    with open(os.environ["U11_LOG"], "a") as stream:
        stream.write(json.dumps({"command": "rename", "args": [os.fspath(target)],
                                 "synced": (status.st_dev, status.st_ino) in _synced}) + "\\n")
    return _replace(source, target, *rest, **named)
os.fsync, os.replace = _fsync_logged, _replace_logged
"""
            code = prelude + '\nexec(compile(' + repr(code) + ', "<sync-check>", "exec"))'
        sys.exit(subprocess.run([os.environ['U11_REAL_UV'], *args], input=code, text=True).returncode)
    if '--project' in args and any(arg.endswith('anchor_load_proof.py') for arg in args):
        # The anchor's load of phase 68's proof: its driver runs with the
        # anchor checkout's own pmax_pack and the proof's fake client, in this
        # harness's environment instead of a fresh one synced from the lock.
        import subprocess
        checkout = args[args.index('--project') + 1]
        driver = next(arg for arg in args if arg.endswith('anchor_load_proof.py'))
        with open(os.environ['U11_LOG'], 'a') as f:
            f.write(json.dumps({'command': 'anchor_load', 'args': args, 'environment': {
                name: os.environ.get(name) for name in ('UV_PROJECT_ENVIRONMENT', 'VIRTUAL_ENV', 'PYTHONPATH',
                    'UV_ENV_FILE', 'GOOGLE_ADS_CONFIGURATION_FILE_PATH', 'CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT')}}) + '\n')
        prelude = ('import sys\nsys.path.insert(0, ' + repr(checkout + '/src') + ')\nsys.path.insert(0, '
                   + repr(os.environ['U11_SOURCE_ROOT'] + '/deploy/tests/fakes') + ')\nimport proof_bigquery\n'
                   + 'proof_bigquery.install_anchor(' + repr(checkout) + ')\nsys.argv = '
                   + repr([driver, *args[args.index(driver) + 1:]]) + '\nexec(compile(open(' + repr(driver)
                   + ').read(), ' + repr(driver) + ', "exec"), {"__name__": "__main__", "__file__": ' + repr(driver) + '})\n')
        environment = {name: value for name, value in os.environ.items() if name != 'UV_PROJECT_ENVIRONMENT'}
        sys.exit(subprocess.run([os.environ['U11_REAL_UV'], 'run', 'python', '-'], input=prelude,
                                text=True, env=environment).returncode)
    os.execv(os.environ['U11_REAL_UV'], ['uv', *args])
if command == 'git':
    if len(args) == 4 and args[0] == '-C' and args[2:] == ['rev-parse', 'HEAD']:
        print(('c' if fault == 'wrong_anchor' else 'b' if fault == 'public_anchor' else 'a') * 40); sys.exit(0)
    # What another session did to the checkout: "commit" or "files".
    change = Path(os.environ.get('U11_GIT_CHANGE', '/nonexistent'))
    change = change.read_text() if change.exists() else ''
    if len(args) == 4 and args[0] == '-C' and args[2:] == ['rev-parse', 'HEAD:./']:
        print(('e' if change == 'commit' else 'd') * 40); sys.exit(0)
    if args[2:] == ['status', '--porcelain', '--untracked-files=all']:
        paths = {'anchor_tracked': ' M README.md',
                 'anchor_untracked_src': '?? src/pmax_pack/injected.py',
                 'anchor_untracked_deploy': '?? deploy/injected.sh',
                 'anchor_untracked_root': '?? unexpected.txt'}
        if fault in paths: print(paths[fault])
        elif fault == 'anchor_status_error': sys.exit(3)
        sys.exit(0)
    # The driver's read of its own build inputs: committed, unless a case says otherwise.
    if args[2:9] == ['status', '--porcelain=v1', '-z', '--untracked-files=all', '--ignored=matching',
                     '--no-renames', '--']:
        if change == 'files': print(' M deploy/phases/89-retention.sh', end='\0')
        sys.exit(0)
    sys.exit(2)
if command == 'gcloud':
    sys.path.insert(0, os.environ['U11_SOURCE_ROOT'] + '/deploy/tests/fakes')
    import launch_state
    state_answer = launch_state.answer(args)
    if state_answer is not None:
        print(state_answer); sys.exit(0)
    if args[:2] == ['auth', 'print-access-token']:
        # The operator's command-line login, beside good default credentials.
        if fault == 'login_expired': sys.exit(1)
        if fault == 'login_hangs':
            import time
            time.sleep(60)
        print('TEST_CLI_TOKEN_NEVER_PRINT'); sys.exit(0)
    if args[:3] == ['config', 'get', 'account']:
        print('runtime@fixture.iam.gserviceaccount.com' if fault == 'adc_service_email' else os.environ['RUNTIME_SA'] if fault == 'runtime_operator' else ('' if fault == 'empty_operator' else 'operator@example.test'))
    elif args[:3] == ['monitoring', 'policies', 'list']:
        # A first deploy has no missed-run policy yet: the phase must create it.
        # value(name,enabled) answers as gcloud prints it: the name, a tab, then
        # True or False, or nothing when the API left the field unset.
        name = '' if fault == 'success_metric_missing' and 'missed daily run' in text else 'test-policy'
        if name and 'value(name,enabled)' in text:
            name += '\t' + {'missed_policy_disabled': 'False', 'missed_policy_unset': ''}.get(fault, 'True')
        print(name)
    elif args[:3] in (['monitoring', 'policies', 'update'], ['monitoring', 'policies', 'create']): pass
    elif args[:3] == ['logging', 'metrics', 'describe']:
        if fault == 'success_metric_missing':
            print('ERROR: (gcloud.logging.metrics.describe) NOT_FOUND: metric does not exist', file=sys.stderr); sys.exit(1)
    elif args[:3] in (['logging', 'metrics', 'create'], ['logging', 'metrics', 'update']): pass
    elif args[:3] == ['run', 'jobs', 'execute']:
        if fault == 'alert_submit_error': sys.exit(1)
        print('failed-probe-execution')
    elif args[:4] == ['run', 'jobs', 'executions', 'describe']:
        if fault == 'alert_describe_error': sys.exit(1)
        if fault == 'alert_running': print('\t0\t0')
        elif fault == 'alert_no_failed_tasks': print('2026-09-18T01:00:00Z\t0\t0')
        elif fault == 'alert_succeeded': print('2026-09-18T01:00:00Z\t1\t0')
        else: print('2026-09-18T01:00:00Z\t\t1')
    elif args[:3] in (['scheduler', 'jobs', 'resume'], ['scheduler', 'jobs', 'pause'], ['scheduler', 'jobs', 'update']): pass
    elif args[:4] == ['artifacts', 'docker', 'images', 'describe']: print('sha256:current')
    elif args[:2] == ['projects', 'describe']:
        print('1' if 'projectNumber' in text else 'pmax')
    elif args[:2] == ['projects', 'get-ancestors']: print('project\norganization')
    elif args[:3] == ['billing', 'projects', 'describe']: print('True')
    elif args[:2] == ['auth', 'list']: print('operator@example.test')
    elif args[:3] == ['resource-manager', 'org-policies', 'describe']:
        print('{"spec":{"rules":[{"allowAll":true,"enforce":true}]}}')
    elif args[:3] == ['run', 'jobs', 'describe']:
        # The Job exists as the job list shows it.
        if os.environ.get('UPGRADE') == '0' and not fault.startswith('resume_'): sys.exit(1)
        # U11_JOB_IMAGE: the image the Job runs when it differs from the
        # launch's IMAGE_REF, which a launch has only from phase 50 on.
        print((os.environ.get('U11_JOB_IMAGE') or os.environ['IMAGE_REF']) if 'containers[0].image' in text
              else 'pmax-pack-daily')
    elif args[:2] == ['services', 'list']:
        # Phase 00 reads the enabled services before it lists jobs.
        if fault == 'services_list_fail':
            print('ERROR: (gcloud.services.list) PERMISSION_DENIED', file=sys.stderr); sys.exit(1)
        if fault != 'run_api_disabled': print('run.googleapis.com')
    elif args[:3] == ['run', 'jobs', 'list']:
        if fault == 'run_api_disabled':
            print('ERROR: (gcloud.run.jobs.list) Cloud Run Admin API has not been used', file=sys.stderr); sys.exit(1)
        if os.environ.get('UPGRADE') != '0' or fault.startswith('resume_'): print('pmax-pack-daily')
    elif args[:2] == ['storage', 'cp']:
        remote = Path(os.environ['U11_REMOTE_CONFIG'])
        if args[2].startswith('gs://'):
            shutil.copyfile(remote if remote.exists() else os.environ['U11_CONFIG'], args[3])
        else:
            shutil.copyfile(args[2], remote)
    elif args[:3] == ['scheduler', 'jobs', 'describe']: print('ENABLED' if fault == 'scheduler' else 'PAUSED')
    elif args[:3] == ['storage', 'objects', 'describe']:
        lease_answer = json.loads(os.environ.get('U11_LEASE_ANSWER', '{}'))
        kind = 'live' if args[3].endswith('/lease.json') else 'verify' if args[3].rsplit('/', 1)[1].startswith('lease-') else ''
        # The detailed console format puts a timestamp before every log line.
        def logged(text):
            if os.environ.get('CLOUDSDK_CORE_CONSOLE_LOG_FORMAT') != 'detailed': return text
            return '\n'.join('2026-12-13 10:00:00,000 ' + line for line in text.split('\n'))
        if kind in lease_answer:
            print(logged(lease_answer[kind].replace('{url}', args[3])), file=sys.stderr); sys.exit(1)
        if args[3].endswith('/lease.json'):
            if fault in ('lease', 'expired_lease', 'lease_malformed', 'lease_execution'): print('{"generation":"7"}')
            elif fault == 'lease_unreadable': print('permission denied', file=sys.stderr); sys.exit(1)
            else: print(logged('ERROR: (gcloud.storage.objects.describe) ' + args[3] + ' not found: 404.'), file=sys.stderr); sys.exit(1)
        elif args[3].rsplit('/', 1)[1].startswith('lease-'):
            # The verify lease, apart from the config object and the live lease.
            if fault in ('verify_lease_held', 'verify_lease_expired', 'verify_lease_malformed',
                         'verify_lease_unreadable'): print('{"generation":"3"}')
            elif fault == 'verify_lease_denied':
                print('ERROR: (gcloud.storage.objects.describe) HTTPError 403: caller does not have '
                      'storage.objects.get access to ' + args[3], file=sys.stderr); sys.exit(1)
            elif fault == 'verify_lease_other_error':
                print('ERROR: (gcloud.storage.objects.describe) connection reset while reading ' + args[3],
                      file=sys.stderr); sys.exit(1)
            else: print(logged('ERROR: (gcloud.storage.objects.describe) ' + args[3] + ' not found: 404.'), file=sys.stderr); sys.exit(1)
        elif fault == 'resume_config_absent':
            print('ERROR: 404 NotFoundException: config object not found', file=sys.stderr); sys.exit(1)
        elif fault == 'resume_config_unreadable':
            print('ERROR: 403 permission denied', file=sys.stderr); sys.exit(1)
        else:
            if fault == 'config_generation_drift':
                calls = [json.loads(line) for line in Path(os.environ['U11_LOG']).read_text().splitlines()]
                reads = sum(call['command'] == 'gcloud' and call['args'][:3] == ['storage', 'objects', 'describe']
                            and not call['args'][3].rsplit('/', 1)[1].startswith('lease') for call in calls)
                print(json.dumps({'name': 'test.yaml', 'generation': '7' if reads == 1 else '8'}))
            else: print(os.environ.get('U11_GENERATION_JSON', '{"name":"test.yaml","generation":"7"}'))
    elif args[:2] == ['storage', 'cat']:
        if args[2] == os.environ['CONFIG_URI']:
            remote = Path(os.environ['U11_REMOTE_CONFIG'])
            content = (remote if remote.exists() else Path(os.environ['U11_CONFIG'])).read_bytes()
            if fault == 'config_drift':
                content = content.replace(b'reporting_window_days: 90', b'reporting_window_days: 120')
            sys.stdout.buffer.write(content)
            sys.exit(0)
        if args[2].rsplit('/', 1)[1].startswith('lease-'):
            if fault == 'verify_lease_malformed': print('{}'); sys.exit(0)
            if fault == 'verify_lease_unreadable': print('permission denied', file=sys.stderr); sys.exit(1)
            print(json.dumps({'expires_at': '2099-01-01T00:00:00+00:00' if fault == 'verify_lease_held'
                              else '2000-01-01T00:00:00+00:00'})); sys.exit(0)
        if fault == 'lease_malformed': print('{}'); sys.exit(0)
        print(json.dumps({'expires_at': '2099-01-01T00:00:00+00:00' if fault in ('lease', 'lease_execution') else '2000-01-01T00:00:00+00:00'}))
    elif args[:4] == ['run', 'jobs', 'executions', 'list']:
        if os.environ.get('U11_EXECUTIONS_JSON'):
            print(os.environ['U11_EXECUTIONS_JSON']); sys.exit(0)
        if fault == 'large_execution_list':
            print(json.dumps([{'metadata': {'name': f'execution-{i}', 'annotations': {'padding': 'x' * 1024}},
                              'status': {'completionTime': '2026-09-18T00:00:00Z', 'succeededCount': 1}}
                             for i in range(1200)])); sys.exit(0)
        if fault == 'execution_malformed': print('{}'); sys.exit(0)
        if fault == 'execution_null': print('[null]'); sys.exit(0)
        if fault == 'execution_failed': print('[{"status":{"completionTime":"2026-09-18T00:00:00Z","failedCount":1}}]'); sys.exit(0)
        if fault == 'execution_later':
            fault = 'execution' if Path(os.environ['U11_LOG']).read_text().count('"executions", "list"') > 1 else ''
        if fault in ('execution', 'lease_execution'): print('[{"metadata":{"name":"running"},"status":{"succeededCount":1}}]')
        else: print('[{"metadata":{"name":"done"},"status":{"completionTime":"2026-09-18T00:00:00Z","succeededCount":1}}]')
    else:
        print('unsupported gcloud leaf: ' + text, file=sys.stderr); sys.exit(2)
    sys.exit(0)
if command == 'bq':
    if 'query' not in args: sys.exit(2)
    if fault == 'jobs_refused' and 'INFORMATION_SCHEMA.JOBS' in text:
        # bq prints a refused query on standard output.
        print('BigQuery error in query operation: Access Denied: Project test-pmax-project: User does not '
              'have bigquery.jobs.listAll permission in project test-pmax-project.'); sys.exit(1)
    import re
    if 'INFORMATION_SCHEMA.JOBS' in text:
        # BigQuery refuses a read of the job history on its estimate of the
        # view, which a live project's history put at 1265631232 bytes on
        # 2026-12-16; jobs_estimate_over puts it above 10 GiB.
        estimate = 12884901888 if fault == 'jobs_estimate_over' else 1265631232
        caps = [int(arg.split('=', 1)[1]) for arg in args if arg.startswith('--maximum_bytes_billed=')]
        if caps and caps[0] < estimate:
            print(f'BigQuery error in query operation: Error processing job: Query exceeded limit for bytes '
                  f'billed: {caps[0]}. {estimate} or higher required.'); sys.exit(1)
    cleared = re.findall(r'ALTER TABLE IF EXISTS `([^`]+)` SET OPTIONS \(partition_expiration_days = NULL\)', text)
    if cleared:
        state_path = Path(os.environ['U11_STATE'])
        options = json.loads(state_path.read_text())
        options.update({table: None for table in cleared if table in options})
        state_path.write_text(json.dumps(options))
    # The re-check before the retention apply and the resume
    # (deploy/lib/release_proof.py): the live publication is the one phase 75
    # exported (POPULATION_RUN_ID, RUN_DAY, POPULATION_TABLE_ROWS), and the
    # ledger since T holds the three runs phase 88 proved, by the full run ids
    # it left in the ladder's shell (DRY_RUN_RUN_ID, CANDIDATE_REBUILD_RUN_ID,
    # ANCHOR_REBUILD_RUN_ID), each a SUCCESS of a rebuild. A fault changes one
    # thing: a publish by hand under another run id (also in the ledger), a row
    # count that moved, an empty table that gained rows, a run by hand in the
    # ledger, a dry run that found the lease held, a second run with the
    # candidate's tag, a read that prints nothing.
    hand = 'run-2026-09-18-20260918-090000000000'
    if 'AS run_rows' in text:
        counts = json.loads(os.environ['POPULATION_TABLE_ROWS'])
        moved = next(t for t, n in counts.items() if n) if fault == 'recheck_rows_moved' else None
        gained = next(t for t, n in counts.items() if not n) if fault == 'recheck_empty_gained' else None
        rows = []
        for table, count in counts.items():
            count += (table == moved) + 3 * (table == gained)
            run = hand if fault == 'recheck_publish_by_hand' else os.environ['POPULATION_RUN_ID']
            rows.append({'table_name': table, 'row_count': str(count), 'run_rows': str(count),
                         'run_ids': '1' if count else '0', 'run_id': run if count else None,
                         'as_of_rows': str(count), 'as_of_days': '1' if count else '0',
                         'as_of': os.environ['RUN_DAY'] if count else None})
        print(json.dumps(rows)); sys.exit(0)
    if 'event_ts >= TIMESTAMP(@t)' in text:
        if fault == 'recheck_ledger_blank':
            sys.exit(0)
        proved = [os.environ.get(name, '') for name in ('DRY_RUN_RUN_ID', 'CANDIDATE_REBUILD_RUN_ID',
                                                         'ANCHOR_REBUILD_RUN_ID')]
        rows = [{'run_id': run_id, 'first_event': '2026-09-18T07:00:00Z', 'mode': 'rebuild', 'as_of': os.environ['RUN_DAY'],
                 'status': 'SKIPPED' if n == 0 and fault == 'recheck_dry_run_skipped' else 'SUCCESS'}
                for n, run_id in enumerate(proved) if run_id]
        if fault in ('recheck_publish_by_hand', 'recheck_untagged_run'):
            rows.append({'run_id': hand, 'first_event': '2026-09-18T09:00:00Z', 'status': 'SUCCESS', 'mode': 'run',
                         'as_of': os.environ['RUN_DAY']})
        if fault == 'recheck_second_candidate':
            rows.append({**rows[1], 'run_id': 'rebuild-2026-09-18-20260918-075900000000-'
                                              + os.environ['CANDIDATE_RUN_TAG']})
        print(json.dumps(rows)); sys.exit(0)
    if 'SELECT run_id, status' in text:
        print(json.dumps([{'run_id': 'ldo-fixture', 'status': 'SUCCESS'}, {'run_id': 'ldc-fixture', 'status': 'SUCCESS' if fault == 'skipped_status' else 'SKIPPED'}]))
    elif 'raw_observations' in text:
        print(json.dumps([{'row_count': '12', 'observed_days': '3', 'latest_observed_day': '2026-09-18'}]))
    else: print('[]')
    sys.exit(0)
print('unexpected command: ' + command, file=sys.stderr)
sys.exit(2)
'''
        for command in ('gcloud', 'bq', 'uv', 'docker', 'git'):
            path = self.bin / command
            path.write_text(f'#!{sys.executable}\n' + shim)
            path.chmod(0o755)

    RETENTION_IMAGE = 'europe-west1-docker.pkg.dev/test-pmax-project/pmax-pack/pmax-pack@sha256:' + 'c' * 64
    RETENTION_KEY = 'sha256-' + 'c' * 64

    def run_phase(self, phase, extra='', **values):
        # Only standalone post-phase-25 alert/resume cases supply a generation.
        defaults = {'LADDER_GENERATION': 'f'*32} if phase in ('90-alert.sh', '95-resume.sh') else {}
        # A live retention apply refuses an image without a full sha256 digest.
        if phase in ('68-migration.sh', '89-retention.sh'):
            defaults['IMAGE_REF'] = self.RETENTION_IMAGE
        # The sha256 of the change list phase 85 of the launch showed.
        if phase == '89-retention.sh':
            defaults['RETENTION_SHOWN_SHA256'] = self.shown_changes(values.get('CONFIG_LOCAL', self.env['CONFIG_LOCAL']))
        # A live phase 68 verifies the anchor checkout before its anchor load
        # proof; a plan reads no record.
        if (phase == '68-migration.sh' and values.get('PLAN', self.env['PLAN']) != '1'
                and not (self.work / 'deployments' / self.env['PROJECT'] / 'rollback-anchor.txt').exists()):
            self.anchor_record()
        # A standalone phase 95 has the alert proof phase 90 of its launch exported.
        if phase == '95-resume.sh':
            image = values.get('IMAGE_REF', self.env['IMAGE_REF'])
            defaults['ALERT_PROOF_RECORD'] = str(self.work / 'deployments' / self.env['PROJECT'] / (
                'alert-proof-' + image.rsplit('@', 1)[-1].replace(':', '-') + '.json'))
            defaults['PMAX_NOTIFICATION_CHANNEL'] = 'projects/test-pmax-project/notificationChannels/1'
        env = {**self.env, **defaults, **values}
        # Each isolated invocation models a driver run with its own scratch directory.
        Path(env['WORK_DIR']).mkdir(exist_ok=True)
        return subprocess.run(['bash', '-c', 'set -euo pipefail; source "$1"; source "$2"\n' + extra,
                               'bash', str(self.functions), str(root / 'deploy/phases' / phase)],
                              env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                              stdin=subprocess.DEVNULL)

    def shown_changes(self, config_local):
        """What the retention preview prints for the options the fake holds now."""
        from pmax_pack import cli, retention
        from pmax_pack.runner import load_manifest
        if not self.state.exists() or not Path(config_local).exists():
            return '0' * 64
        config = load_config(str(config_local))
        live = {table: None if days is None else float(days)
                for table, days in json.loads(self.state.read_text()).items()}
        changes = retention.retention_changes(config, load_manifest(cli._MANIFEST_PATH), live)
        # The hours are the fake's smaller maxTimeTravelHours.
        return retention.changes_sha256(changes, confirmed=retention.confirmation_value(config), target_dataset=None,
                                        undo_hours=48)

    def calls(self):
        return [json.loads(line) for line in self.log.read_text().splitlines()] if self.log.exists() else []

    def cut_phase(self, phase, **values):
        """PHASE as run_phase runs it, in a session of its own, so the cut that
        U11_CUT_AT names (a SIGKILL to that session's process group) ends the
        phase and never the test. A `date` shim cuts there too, where a phase
        asks the clock while it writes a record in place."""
        folder = self.work / 'cut-bin'
        folder.mkdir(exist_ok=True)
        (folder / 'date').write_text('#!/usr/bin/env bash\n'
                                     'if [[ "${U11_CUT_SESSION:-}" == 1 && "${U11_CUT_AT:-}" == record ]]; then\n'
                                     '  kill -KILL 0\n'
                                     'fi\n'
                                     'exec /bin/date "$@"\n')
        (folder / 'date').chmod(0o755)
        env = {**self.env, **values, 'U11_CUT_SESSION': '1'}
        env['PATH'] = f"{folder}:{env['PATH']}"
        Path(env['WORK_DIR']).mkdir(exist_ok=True)
        return subprocess.run(['bash', '-c', 'set -euo pipefail; source "$1"; source "$2"',
                               'bash', str(self.functions), str(root / 'deploy/phases' / phase)],
                              env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                              stdin=subprocess.DEVNULL, start_new_session=True)

    def test_human_phase_markers_and_typed_values_are_not_authorization(self):
        source = (root / 'deploy/deploy.sh').read_text()
        for phase in ('68-migration', '89-retention'):
            with self.subTest(phase=phase):
                self.assertIn(f'"{phase}|human-run"', source)
                result = subprocess.run(['bash', '-c', 'source "$1"; confirm_human_phase "$2"',
                                         'bash', str(self.functions), phase],
                                        env={**self.env, 'PMAX_CONFIRMED_PHASES': ''},
                                        stdin=subprocess.DEVNULL, capture_output=True, text=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('needs the operator', result.stderr)

    def test_a_launch_takes_no_signature_and_no_confirmation_from_its_environment(self):
        for name in ('PMAX_SIGNED_REVIEW', 'PMAX_ALERT_CONFIRMED', 'PMAX_SKIPPED_ALERT_SILENT'):
            for mode in ([], ['--plan']):
                with self.subTest(name=name, mode=mode):
                    result = subprocess.run(['bash', str(root / 'deploy/deploy.sh'), '--project', self.env['PROJECT'],
                                             '--region', self.env['REGION'], '--config-uri', self.env['CONFIG_URI'],
                                             '--credential-file', self.env['CREDENTIAL_FILE'], *mode],
                                            env={**self.env, name: 'given-value'},
                                            stdin=subprocess.DEVNULL, capture_output=True, text=True)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn(f'deploy: {name} is no input of a launch', result.stderr)
                    self.assertNotIn('given-value', result.stdout + result.stderr)
                    self.assertNotIn('PHASE ', result.stdout)
                    self.assertEqual(self.calls(), [])

    def test_upgrade_without_storage_refuses_by_key(self):
        data = yaml.safe_load(self.config.read_text())
        data.pop('storage')
        self.config.write_text(yaml.safe_dump(data))
        result = self.run_phase('00-preflight.sh', PLAN='1', CONFIG_FILE='',
                                CONFIG_LOCAL=str(self.work / 'validated.yaml'))
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('storage', result.stdout)

    def test_fresh_without_storage_defaults_window(self):
        data = yaml.safe_load(self.config.read_text())
        data.pop('storage')
        self.config.write_text(yaml.safe_dump(data))
        result = self.run_phase('00-preflight.sh', PLAN='1', UPGRADE='0',
                                CONFIG_LOCAL=str(self.work / 'validated.yaml'))
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('window', Path(self.env['PHASE_STATE']).read_text())

    def test_an_incremental_start_the_history_rebuild_cannot_take_stops_phase_00(self):
        # Phase 70's history rebuild starts at the earlier of the configured
        # start and the nightly floor (pmax_pack.cli.history_window_start).
        # A start after the run day has no such rebuild, so phase 00 refuses
        # it before anything changes. A start six days before the run day,
        # later than the floor, this release takes, but the anchor's history
        # rebuild, which a rollback runs, starts there and is refused, so
        # phase 00 refuses that upgrade too; a start before the floor is
        # accepted.
        data = yaml.safe_load(self.config.read_text())
        data.update({'storage': 'incremental', 'start_date': '2026-09-01'})
        self.config.write_text(yaml.safe_dump(data))
        # The plan of an upgrade checks the anchor checkout against its record.
        self.anchor_record()
        refused = self.run_phase('00-preflight.sh', PLAN='1', CONFIG_FILE='', PMAX_RUN_DAY='2026-08-20',
                                 CONFIG_LOCAL=str(self.work / 'validated.yaml'))
        self.assertNotEqual(refused.returncode, 0, refused.stdout)
        self.assertIn('incremental history rebuild: incremental start_date 2026-09-01 is after the run day '
                      '2026-08-20', refused.stdout)
        refused = self.run_phase('00-preflight.sh', PLAN='1', CONFIG_FILE='', PMAX_RUN_DAY='2026-09-07',
                                 CONFIG_LOCAL=str(self.work / 'validated.yaml'))
        self.assertNotEqual(refused.returncode, 0, refused.stdout)
        self.assertIn("the anchor's history rebuild of 2026-09-07 starts at 2026-09-01", refused.stdout)
        data.update({'start_date': '2026-06-01'})
        self.config.write_text(yaml.safe_dump(data))
        accepted = self.run_phase('00-preflight.sh', PLAN='1', CONFIG_FILE='', PMAX_RUN_DAY='2026-09-07',
                                  CONFIG_LOCAL=str(self.work / 'validated.yaml'))
        self.assertEqual(accepted.returncode, 0, accepted.stdout)
        self.assertIn("the nightly floor is 2026-06-09 (2026-09-07 less reporting_window_days 90): the anchor's "
                      "rebuild accepts it", accepted.stdout)

    def test_an_incremental_upgrade_whose_rollback_the_anchor_cannot_rebuild_stops_in_phase_00(self):
        # A run on 7 December with a 90-day window and a start of 1 December:
        # this release's history rebuild starts at the floor, 8 September,
        # and passes; the anchor's starts at 1 December and its rebuild
        # refuses it. A rollback runs the anchor's, so phase 00 stops the
        # upgrade before anything changes, plan or not. A window deployment
        # has no history rebuild and passes on the same days.
        self.anchor_record()
        data = yaml.safe_load(self.config.read_text())
        for storage in ('incremental', 'window'):
            with self.subTest(storage=storage):
                data.update({'storage': storage, 'start_date': '2026-12-01', 'reporting_window_days': 90})
                self.config.write_text(yaml.safe_dump(data))
                result = self.run_phase('00-preflight.sh', PLAN='1', CONFIG_FILE='', PMAX_RUN_DAY='2026-12-07',
                                        CONFIG_LOCAL=str(self.work / 'validated.yaml'))
                output = result.stdout
                if storage == 'window':
                    self.assertEqual(result.returncode, 0, output)
                    self.assertNotIn('rollback route', output)
                    continue
                self.assertNotEqual(result.returncode, 0, output)
                self.assertIn("rollback route: the anchor's history rebuild of 2026-12-07 starts at 2026-12-01 "
                              "(start_date 2026-12-01, wall 2023-11-07); the nightly floor is 2026-09-08 "
                              "(2026-12-07 less reporting_window_days 90): the anchor's rebuild refuses a start "
                              "later than the floor; the first run day it accepts is 2027-03-01", output)
                self.assertIn("the rollback to the anchor could not run on this upgrade's run day; this launch "
                              "has changed nothing", output)
                self.assertNotIn('Credential scope', output)

    def test_phase68_adds_exactly_the_columns_the_rollback_declares(self):
        # deploy/lib/rollback_release.py declares what this release adds, and
        # the rehearsal and the rollback drop exactly that, so phase 68 adds
        # exactly those columns, in that order. cohort_counting came with
        # v2.1.0, which writes it, so a rollback to v2.1.0 keeps it.
        result = self.run_phase('68-migration.sh', PLAN='1', PMAX_MIGRATION_REVIEWED='0')
        self.assertEqual(result.returncode, 0, result.stdout)
        roles = {'pmax_marts': 'marts', 'pmax_raw': 'raw'}
        # The plan prints the script with printf %q: newlines as \n, quotes escaped.
        text = result.stdout.replace('\\n', '\n').replace('\\', '')
        added = [(roles[dataset], table, column, kind) for dataset, table, column, kind
                 in rollback_release.release_add_columns(text)]
        self.assertEqual(tuple(added), rollback_release.ADDED_COLUMNS)
        earlier = rollback_release.release_add_columns(text, 'v2.1.0')
        self.assertEqual([row[2] for row in earlier], ['cohort_counting'] * 6)
        # The pair in force is v2.3.0 over v2.2.0, and its four columns are
        # raw ones. The v2.2.0 pair, kept as history, still reads exactly the
        # columns phase 68 adds after the v2.2.0 mark.
        self.assertEqual((rollback_release.RELEASE, len(added)), ('v2.3.0', 4))
        kept = rollback_release.V2_2_0_OVER_V2_1_0
        self.assertEqual(tuple((roles[dataset], table, column, kind) for dataset, table, column, kind
                               in rollback_release.release_add_columns(text, kept.release)), kept.added_columns)

    def test_phase68_adds_the_policy_columns_at_the_end_of_the_raw_link_table(self):
        # The columns this release adds come after its own mark, so the
        # v2.2.0 declaration kept as history reads none of them. They are the
        # last four fields of the raw spec, typed as GoogleSQL writes them.
        from pmax_pack.schema import RAW_TABLES
        result = self.run_phase('68-migration.sh', PLAN='1', PMAX_MIGRATION_REVIEWED='0')
        self.assertEqual(result.returncode, 0, result.stdout)
        text = result.stdout.replace('\\n', '\n').replace('\\', '')
        added = rollback_release.release_add_columns(text, 'v2.3.0')
        fields = RAW_TABLES['entities_asset_group_asset'].fields[-4:]

        def google_sql(field):
            if field.field_type == 'RECORD':
                inner = ', '.join(f'{sub.name} {sub.field_type}' for sub in field.fields)
                kind = f'STRUCT<{inner}>'
            else:
                kind = field.field_type
            return f'ARRAY<{kind}>' if field.mode == 'REPEATED' else kind
        self.assertEqual(added, [('pmax_raw', 'entities_asset_group_asset', field.name, google_sql(field))
                                 for field in fields])
        self.assertEqual([column for *_, column, _ in added],
                         ['policy_approval_status', 'policy_review_status', 'policy_topic_entries',
                          'policy_summary_collected'])
        first = text.index('ADD COLUMN IF NOT EXISTS policy_approval_status')
        self.assertLess(first, text.index('PLAN  VALIDATE'))

    def test_phase68_plan_prints_migration_before_live_marts_dry_run(self):
        result = self.run_phase('68-migration.sh', PLAN='1', PMAX_MIGRATION_REVIEWED='0')
        self.assertEqual(result.returncode, 0, result.stdout)
        text = result.stdout.replace('\\', '')
        self.assertEqual(text.count('DROP VIEW IF EXISTS'), 8)
        self.assertEqual(text.count('ADD COLUMN IF NOT EXISTS cohort_counting'), 6)
        for statement in ('`test-pmax-project.pmax_marts.int_entities_conversion_action` ADD COLUMN IF NOT EXISTS primary_for_goal BOOL',
                          '`test-pmax-project.pmax_marts.int_lookback_windows` ADD COLUMN IF NOT EXISTS window_source STRING',
                          '`test-pmax-project.pmax_raw.entities_conversion_action` ADD COLUMN IF NOT EXISTS primary_for_goal BOOL'):
            self.assertEqual(text.count(statement), 1, statement)
            self.assertLess(text.index(statement), text.index('--target-dataset pmax_marts --dry-run'))
            self.assertLess(text.index(statement), text.index('PLAN  VALIDATE'))
        self.assertEqual(len(re.findall(r'ALTER TABLE IF EXISTS `test-pmax-project\.pmax_marts\.stg_(?:volume|conv|lag)_\w+` '
                                        r'SET OPTIONS \(partition_expiration_days = NULL\)', text)), 8)
        for retired_mart in ('mart_asset_performance', 'mart_campaign_truth'):
            self.assertEqual(text.count(f'ALTER TABLE IF EXISTS `test-pmax-project.pmax_marts.{retired_mart}` '
                                        'SET OPTIONS (partition_expiration_days = NULL)'), 1)
        self.assertNotIn('stg_entities', text)
        self.assertIn('--target-dataset pmax_marts --dry-run', text)
        self.assertGreater(text.index('--dry-run'), text.rindex('CREATE TABLE'))
        self.assertFalse(any(c['command'] in ('gcloud', 'bq') or
                             (c['command'] == 'uv' and 'pmax-pack' in c['args']) for c in self.calls()))


    def set_storage(self, mode):
        data = yaml.safe_load(self.config.read_text())
        data['storage'] = mode
        self.config.write_text(yaml.safe_dump(data))
        self.env['STORAGE'] = mode
        self.env['PMAX_RETENTION_CONFIRMED'] = 'never' if mode == 'incremental' else '91'

    # What phase 75 of the launch exported into the ladder's shell.
    POPULATION_RUN_ID = 'run-2026-09-18-20260918-000000000000-l75-owner'
    POPULATION_T = '2026-09-18T06:00:00.000000Z'

    CANDIDATE_RUN = 'rebuild-2026-09-18-20260918-070000000000-c88-0123456789abcdef'
    ANCHOR_RUN = 'rebuild-2026-09-18-20260918-080000000000-a88-0123456789abcdef'

    def proof_anchor(self):
        """An anchor checkout whose manifest holds the anchor's (v2.2.0) step names."""
        checkout = self.work / 'proof-anchor'
        manifest = checkout / 'src/pmax_pack/manifest.yaml'
        manifest.parent.mkdir(parents=True, exist_ok=True)
        names = json.loads((root / 'deploy/tests/fixtures/anchor-manifest-steps.json').read_text())['steps']
        manifest.write_text(yaml.safe_dump({'steps': [{'name': name} for name in names]}))
        return checkout

    def release_proof(self, image=None, **updates):
        """Phase 88's passed twin proof of this launch: the eight tables the
        anchor writes inside the candidate's fourteen, as the release declares
        them, and the caps of each step the anchor's manifest lacks."""
        from pmax_pack.retention import new_step_names
        eight, fourteen = list(rollback_release.ANCHOR_REPORTING_DDL), list(rollback_release.reporting_ddl_steps())
        steps = new_step_names(self.proof_anchor() / 'src/pmax_pack/manifest.yaml')
        return {'status': 'PASSED', 'image_digest': image or self.RETENTION_IMAGE, 'run_day': self.env['RUN_DAY'],
                'population_run_id': self.POPULATION_RUN_ID, 'population_t': self.POPULATION_T,
                'candidate_rebuild_run_id': self.CANDIDATE_RUN, 'anchor_rebuild_run_id': self.ANCHOR_RUN,
                'candidate_snapshot': {'path': '/w/candidate/snapshot.duckdb', 'sha256': '1' * 64,
                                       'tables': fourteen},
                'anchor_snapshot': {'path': '/w/anchor/snapshot.duckdb', 'sha256': '2' * 64, 'tables': eight},
                'checker': {'passed': True, 'tables': fourteen, 'exit': 0},
                'diff': {'passed': True, 'tables': eight, 'exit': 0},
                'caps': {'passed': True, 'run_id': self.CANDIDATE_RUN,
                         'steps': {name: {'class': 'billed', 'measured': 10485760, 'passed': True}
                                   for name in steps}}, **updates}

    # The published tables phase 75 counted, one of them empty, and the tags
    # phase 88 of the launch gave the runs it started after T.
    POPULATION_TABLE_ROWS = json.dumps({table: 0 if table == 'product_groups' else 10
                                        for table in rollback_release.reporting_ddl_steps()})
    RUN_TAGS = {'DRY_RUN_TAG': 'd88-0123456789abcdef', 'CANDIDATE_RUN_TAG': 'c88-0123456789abcdef',
                'ANCHOR_RUN_TAG': 'a88-0123456789abcdef'}
    DRY_RUN = 'rebuild-2026-09-18-20260918-065000000000-d88-0123456789abcdef'
    # The full run ids phase 88 proved for its three tags, in the ladder's shell.
    PROVED_RUNS = {'DRY_RUN_RUN_ID': DRY_RUN, 'CANDIDATE_REBUILD_RUN_ID': CANDIDATE_RUN,
                   'ANCHOR_REBUILD_RUN_ID': ANCHOR_RUN}

    def rehearsal(self, *, image=None, **updates):
        """Phase 88's passed rehearsal and phase 85's validated review of IMAGE
        (the retention image unless named), and the population run id, T and
        table counts phase 75 of the launch exported and the tags phase 88
        gave its runs."""
        image = image or self.RETENTION_IMAGE
        key = image.rsplit('@', 1)[-1].replace(':', '-')
        self.env.update(POPULATION_RUN_ID=self.POPULATION_RUN_ID, POPULATION_T=self.POPULATION_T,
                        POPULATION_TABLE_ROWS=self.POPULATION_TABLE_ROWS, **self.RUN_TAGS, **self.PROVED_RUNS)
        directory = self.work / 'deployments' / self.env['PROJECT']
        path = directory / f'rehearsal-evidence-{key}.json'
        path.parent.mkdir(parents=True, exist_ok=True)
        self.review_validation(image=image)
        path.write_text(json.dumps({
            'image_digest': image, 'rehearsal_passed': True,
            'option_map_asserted': True, 'never_expire_asserted': True,
            'anchor_rebuild_passed': True, 'twin_restored': True, 'anchor_hard_failures': 0,
            'anchor_report_uri': f'gs://test-report-bucket/reports/test-pmax-project/{self.ANCHOR_RUN}.md',
            'anchor_rehearsal_applicable': True, 'anchor_source_commit': 'a' * 40,
            'anchor_digest': 'test-image@sha256:anchor', 'anchor_source_kind': 'private',
            'anchor_checkout': str(self.proof_anchor()), 'anchor_as_of': self.env['RUN_DAY'],
            'looker_probes_passed': True, 'confirmed_value': self.env['PMAX_RETENTION_CONFIRMED'],
            'target_dataset': 'pmax_marts_verify',
            # An upgrade's record holds the twin proof; a first install's none.
            **({'twin_diff_passed': True, 'release_proof_passed': True, 'proof': self.release_proof(image)}
               if updates.get('anchor_rehearsal_applicable', True) else {}),
            **updates,
        }))
        # The sha256 phase 88 of the launch printed for the record it finalized.
        self.env['REHEARSAL_RECORD_SHA256'] = hashlib.sha256(path.read_bytes()).hexdigest()
        return path

    def review_validation(self, *, image=None, run_id=None, started='2026-09-18T08:00:00+00:00'):
        """Phase 85's validation record of the signed review: the run it names
        (the population run unless a case names another) and that run's start,
        and phase 75's record of that run."""
        run_id = run_id or self.POPULATION_RUN_ID
        image = image or self.RETENTION_IMAGE
        key = image.rsplit('@', 1)[-1].replace(':', '-')
        path = self.work / 'deployments' / self.env['PROJECT'] / f'signed-review-validation-{key}.json'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({'validated': True, 'decision': 'GO', 'image_digest': image, 'run_id': run_id,
                                    'recorded_run_started_at': started,
                                    'report_uri': f'gs://test-report-bucket/reports/test-pmax-project/{run_id}.md',
                                    'parity_run_id': 'parity-fixture', 'reviewer': 'operator@example.test',
                                    'reviewed_at': '2026-09-18T12:00:00+00:00',
                                    'validated_at': '2026-09-18T12:01:00+00:00'}, indent=2, sort_keys=True) + '\n')
        published = path.parent / f'published-run-evidence-{key}.json'
        published.write_text(json.dumps({
            'run_id': run_id, 'image_digest': image, 'mode': 'run', 'status': 'SUCCESS',
            'started_at': started.replace('+00:00', 'Z')}))
        # The sha256 values the launch kept for both records.
        self.env['REVIEW_VALIDATION_SHA256'] = hashlib.sha256(path.read_bytes()).hexdigest()
        self.env['PUBLISHED_RUN_RECORD_SHA256'] = hashlib.sha256(published.read_bytes()).hexdigest()
        return path

    def resume_proof(self, **updates):
        """What phase 95 of an upgrade reads besides its alert and observation
        records: phase 88's record with this launch's twin proof, phase 85's
        validation of a review whose rebuild started after the first
        population run, and phase 75's evidence, all of the launch's image."""
        record = self.rehearsal(image=self.env['IMAGE_REF'], **updates)
        evidence = record.parent / 'population-evidence-sha256-current.json'
        evidence.write_text(json.dumps({'image_digest': self.env['IMAGE_REF'], 'entries': [
            {'run_day': self.env['RUN_DAY'], 'run_id': self.POPULATION_RUN_ID, 'generation': 'f' * 32,
             'started_at': '2026-09-18T05:00:00.000000Z', 't': self.POPULATION_T}]}))
        return record

    def seed_options(self, differing=True, protected=False):
        from pmax_pack import cli, retention
        from pmax_pack.runner import load_manifest
        config = load_config(str(self.config))
        options = retention.expected_retention(config, load_manifest(cli._MANIFEST_PATH))
        click = [table for table, value in retention.expected_retention(
            __import__('dataclasses').replace(config, storage='window'),
            load_manifest(cli._MANIFEST_PATH)).items() if value is not None]
        targets = [next(table for table in click if '.pmax_marts.' in table),
                   next(table for table in click if '.pmax_raw.' in table)]
        if differing:
            for table in targets:
                options[table] = 30
        if protected:
            options['test-pmax-project.pmax_raw.raw_observations'] = 7
        self.state.write_text(json.dumps(options))
        return targets

    def test_phase_00_refuses_each_missing_input_of_the_whole_launch(self):
        valid = self.launch_inputs()
        retention = 'a launch requires PMAX_RETENTION_CONFIRMED=91'
        channel = 'a launch requires PMAX_NOTIFICATION_CHANNEL'
        wait = 'PMAX_OPERATOR_WAIT_MINUTES must be a whole number from 1 to 1440'
        for key, value, needle in (
                ('PMAX_RETENTION_CONFIRMED', '90', retention), ('PMAX_RETENTION_CONFIRMED', '', retention),
                ('PMAX_RETENTION_CONFIRMED', 'never', retention), ('PMAX_NOTIFICATION_CHANNEL', '', channel),
                *(('PMAX_OPERATOR_WAIT_MINUTES', bad, wait) for bad in ('0', '1441', '-5', '4h', '1.5', '060'))):
            with self.subTest(key=key, value=value):
                self.log.write_text('')
                result = self.run_phase('00-preflight.sh', **{**valid, key: value})
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle, result.stdout)
                self.assertEqual(self.cloud_writes(), [])
                self.assertFalse(any(c['command'] == 'uv' and 'probe' in c['args'] for c in self.calls()))
        result = self.run_phase('00-preflight.sh', **valid)
        self.assertEqual(result.returncode, 0, result.stdout)
        # A plan names the inputs and needs none of them.
        result = self.run_phase('00-preflight.sh', **valid, PLAN='1', PMAX_RETENTION_CONFIRMED='',
                                PMAX_NOTIFICATION_CHANNEL='')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('PLAN  a launch requires PMAX_RETENTION_CONFIRMED=91 and PMAX_NOTIFICATION_CHANNEL', result.stdout)
        self.set_storage('incremental')
        result = self.run_phase('00-preflight.sh', **valid, PMAX_RETENTION_CONFIRMED='91')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('a launch requires PMAX_RETENTION_CONFIRMED=never', result.stdout)
        result = self.run_phase('00-preflight.sh', **valid, PMAX_RETENTION_CONFIRMED='never')
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_phase_00_says_whether_the_launch_waits_and_what_is_left_of_its_day(self):
        valid = self.launch_inputs()
        both = '68-migration,89-retention,95-resume'
        for listed, needle in (
                (both, 'waits at its stop in phase 85 for the signed review and the alert confirmation, 240 minutes'),
                ('68-migration,95-resume', 'Proof-only launch: 89-retention and 95-resume are not both listed'),
                ('68-migration,89-retention', 'Proof-only launch: 89-retention and 95-resume are not both listed')):
            with self.subTest(listed=listed):
                result = self.run_phase('00-preflight.sh', **valid, PMAX_CONFIRMED_PHASES=listed)
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle, result.stdout)
                self.assertRegex(result.stdout, r'One launch stays inside one UTC day: \d+ minutes are left until 23:55 UTC')
        # The day of the launch is over: no minute is left to sign.
        result = self.run_phase('00-preflight.sh', **valid, PMAX_CONFIRMED_PHASES=both, LAUNCH_DAY='2026-09-18')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('0 minutes are left until 23:55 UTC of 2026-09-18', result.stdout)
        self.assertIn('will reach its stop with little or no time left to sign', result.stdout)

    def test_the_launch_that_records_a_rollback_needs_no_retention_value_and_no_channel(self):
        anchor = 'test-image@sha256:anchor'
        result = self.run_phase('00-preflight.sh', **self.launch_inputs(), PMAX_RETENTION_CONFIRMED='',
                                PMAX_NOTIFICATION_CHANNEL='', PMAX_CONFIRMED_PHASES='', U11_JOB_IMAGE=anchor,
                                PMAX_ROLLED_BACK_TO=anchor, U11_FAULT='scheduler')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('is recorded as abandoned', result.stdout)
        self.assertNotIn('This launch waits', result.stdout)

    def test_phase_00_refuses_an_operator_folder_an_earlier_launch_left(self):
        valid = self.launch_inputs()
        folder = self.work / 'deployments' / self.env['PROJECT'] / 'operator'
        for make in (folder.mkdir, lambda: folder.symlink_to(self.work / 'nowhere')):
            make()
            self.log.write_text('')
            result = self.run_phase('00-preflight.sh', **valid)
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn(f"deployments/{self.env['PROJECT']}/operator is left from an earlier launch", result.stdout)
            self.assertFalse(any(c['command'] == 'uv' and 'probe' in c['args'] for c in self.calls()))
            self.assertEqual(self.cloud_writes(), [])
            folder.unlink() if folder.is_symlink() else folder.rmdir()

    def test_config_record_preserves_object_generation(self):
        result = self.run_phase('65-config.sh')
        self.assertEqual(result.returncode, 0, result.stdout)
        path = self.work / 'deployments' / self.env['PROJECT'] / 'deployment.yaml'
        self.assertEqual(str(yaml.safe_load(path.read_text())['config_generation']), '7')

    def test_phase68_refusals_precede_ddl(self):
        cases = [('scheduler', {}, 'PAUSED'), ('', {'PMAX_MIGRATION_REVIEWED': '0'}, 'PMAX_MIGRATION_REVIEWED'),
                 ('lease', {}, 'lease'), ('execution', {}, 'execution'), ('lease_unreadable', {}, 'lease')]
        for fault, values, needle in cases:
            with self.subTest(fault=fault, values=values):
                self.log.write_text('')
                result = self.run_phase('68-migration.sh', U11_FAULT=fault, **values)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle, result.stdout)
                self.assertFalse(any(c['command'] == 'bq' for c in self.calls()), self.calls())
                self.assertFalse(any(c['command'] == 'retention_sql' for c in self.calls()))
        # Scheduler and review are checked before the lease or execution list.
        self.log.write_text('')
        self.run_phase('68-migration.sh', U11_FAULT='scheduler', PMAX_MIGRATION_REVIEWED='0')
        self.assertFalse(any(c['args'][:3] == ['storage', 'objects', 'describe'] for c in self.calls()))

    def test_phase68_follows_a_non_eu_bigquery_location(self):
        # Finding 4: the script job, the reporting DDL and the dry-run client
        # all use deployment.bigquery_location, never a fixed EU.
        import yaml
        config = self.work / 'us-config.yaml'
        document = yaml.safe_load(self.config.read_text())
        document['deployment']['bigquery_location'] = 'us-east4'
        config.write_text(yaml.safe_dump(document, sort_keys=False))
        result = self.run_phase('68-migration.sh', U11_FAULT='expired_lease', U11_CONFIG=str(config),
                                CONFIG_LOCAL=str(config), BIGQUERY_LOCATION='us-east4')
        self.assertEqual(result.returncode, 0, result.stdout)
        queries = [c['args'] for c in self.calls() if c['command'] == 'bq']
        self.assertEqual(len(queries), 2)
        for args in queries:
            self.assertIn('--location=us-east4', args)
            self.assertIn('--headless=true', args)
            self.assertNotIn('--location=EU', args)
        # One client creates the added tables, one reads the added objects
        # before the reporting DDL, one runs every dry run.
        self.assertEqual([c['args'] for c in self.calls() if c['command'] == 'bq_client'],
                         [['test-pmax-project', 'us-east4']] * 3)

    def test_post68_dry_run_covers_every_cohort_and_publish_insert(self):
        result = self.run_phase('68-migration.sh', U11_FAULT='expired_lease')
        self.assertEqual(result.returncode, 0, result.stdout)
        queries = [c['args'] for c in self.calls() if c['command'] == 'bq']
        live = [args[-1] for args in queries]
        self.assertFalse(any(a.startswith('--dry_run') for args in queries for a in args))
        # The fixed inventory is one script job, then the DDL of the added marts
        # tables and the reporting tables as another.
        self.assertEqual(len(live), 2)
        script = live[0]
        self.assertEqual(script.count('DROP VIEW IF EXISTS'), 8)
        self.assertEqual(script.count('ADD COLUMN IF NOT EXISTS cohort_counting'), 6)
        self.assertEqual(script.count('ADD COLUMN IF NOT EXISTS primary_for_goal BOOL'), 2)
        self.assertEqual(script.count('ADD COLUMN IF NOT EXISTS window_source STRING'), 1)
        self.assertEqual(script.count('SET OPTIONS (partition_expiration_days = NULL)'), 10)
        self.assertEqual(script.count('ADD COLUMN IF NOT EXISTS policy_'), 4)
        self.assertEqual(len([s for s in script.split(';') if s.strip()]), 28)
        # BigQuery refuses a sixth metadata update of a table within ten
        # seconds, so the script changes each table in one statement.
        import collections
        changed = collections.Counter(re.findall(r'ALTER TABLE (?:IF EXISTS )?`([^`]+)`', script))
        self.assertEqual(len(changed), 20)
        self.assertEqual(max(changed.values()), 1)
        self.assertEqual(live[1].count('CREATE TABLE'), 21)
        self.assertTrue(all(any(a.startswith('--maximum_bytes_billed=') for a in args) for args in queries))
        # Every per-statement dry run goes through one client in one process,
        # after the live DDL and with its cap, labels and parameters. The
        # first client is the one that created the added raw tables, the
        # second read the added objects before the reporting DDL.
        calls = self.calls()
        self.assertEqual([c['args'] for c in calls if c['command'] == 'bq_client'],
                         [['test-pmax-project', 'EU']] * 3)
        dry_calls = [c for c in calls if c['command'] == 'bq_dry']
        dry = [c['args'][0] for c in dry_calls]
        self.assertGreater(len(dry), 14)
        last_live = max(i for i, c in enumerate(calls) if c['command'] == 'bq')
        self.assertTrue(all(i > last_live for i, c in enumerate(calls) if c['command'] == 'bq_dry'))
        for call in dry_calls:
            self.assertIs(call['dry_run'], True)
            self.assertIsInstance(call['cap'], int)
            self.assertEqual({k: call['labels'][k] for k in ('app', 'env', 'stage')},
                             {'app': 'pmax', 'env': 'prod', 'stage': 'ladder-68'})
            self.assertRegex(call['labels']['run_id'], r'^[a-z0-9_-]+$')
            self.assertEqual(call['params'], sorted(
                p for p in ('as_of', 'run_id', 'window_end', 'window_start')
                if re.search('@' + p + r'\b', call['args'][0])))
        self.assertFalse(any('CREATE TEMP TABLE' in sql for sql in dry))
        cohorts = set()
        reporting = set()
        for sql in dry:
            for dataset, table in re.findall(r'INSERT\s+INTO\s+`[^`.]+\.([^`.]+)\.([^`]+)`', sql, re.I):
                if table in {'int_lag_prefix_campaign', 'int_lag_prefix_asset_group', 'int_observation_cells',
                             'mart_cohort_campaign', 'mart_cohort_asset_group', 'mart_cohort_asset'} and dataset == 'pmax_marts':
                    cohorts.add(table)
                if dataset == 'pmax_reporting': reporting.add(table)
        self.assertEqual(len(cohorts), 6, cohorts)
        self.assertEqual(len(reporting), 14, reporting)
        from pmax_pack import cli
        from pmax_pack.runner import load_manifest
        for step in load_manifest(cli._MANIFEST_PATH).steps:
            self.assertIn(f'VALIDATE  {step.name} statement ', result.stdout)
        # One dry run per announced statement: none is announced and skipped.
        validated = re.findall(r'^VALIDATE  (\S+) statement (\d+)$', result.stdout, re.M)
        self.assertEqual(len(validated), len(dry))
        self.assertEqual(len(set(validated)), len(validated))
        cli_calls = [c for c in self.calls() if c['command'] == 'uv' and 'pmax-pack' in c['args']]
        self.assertTrue(any('rebuild' in c['args'] and '--dry-run' in c['args'] for c in cli_calls))

    def test_phase68_plan_prints_every_added_table_before_the_first_validation(self):
        result = self.run_phase('68-migration.sh', PLAN='1')
        self.assertEqual(result.returncode, 0, result.stdout)
        first_validate = result.stdout.index('PLAN  VALIDATE  ')
        for role, table in rollback_release.ADDED_TABLES:
            line = (f'PLAN  CREATE raw table test-pmax-project.pmax_raw.{table} (ensure_table)'
                    if role == 'raw' else f'PLAN  {table}')
            self.assertIn(line, result.stdout)
            self.assertLess(result.stdout.index(line), first_validate)
        self.assertFalse(any(c['command'] in ('bq', 'bq_client', 'bq_dry', 'bq_create') for c in self.calls()))
        # A second launch prints the same statements.
        again = self.run_phase('68-migration.sh', PLAN='1')
        self.assertEqual(again.stdout, result.stdout)

    # The release proof steps before phase 68's first live statement
    # (deploy/phases/release-proof.sh, deploy/tests/fakes/proof_bigquery.py).

    def proof_records(self):
        return sorted((self.work / 'deployments' / self.env['PROJECT']).glob('anchor-load-proof-*.json'))

    def proof_sql(self):
        return [c for c in self.calls() if c['command'] == 'proof_sql']

    def anchor_columns(self):
        from pmax_pack.schema import RAW_TABLES
        added = [column for role, table, column, _ in rollback_release.ADDED_COLUMNS if role == 'raw']
        return [f.name for f in RAW_TABLES['entities_asset_group_asset'].fields if f.name not in added]

    def assert_no_live_statement(self):
        self.assertFalse(any(c['command'] in ('bq', 'bq_create', 'bq_dry', 'retention_sql') for c in self.calls()),
                         [c['command'] for c in self.calls()])

    def test_phase68_plan_prints_the_proof_before_the_migration_in_ladder_order(self):
        # On the anchor's schema: the job-history read, the cap test, the
        # checkout verification, the anchor load proof, the four ALTER lines,
        # the eight raw tables, the marts tables with the int table before its
        # view, the fourteen reporting DDL steps, then the first validation.
        result = self.run_phase('68-migration.sh', PLAN='1')
        self.assertEqual(result.returncode, 0, result.stdout)
        out = result.stdout
        lines = out.splitlines()

        def at(text):
            self.assertIn(text, out)
            return out.index(text)
        command = next(line for line in lines if 'anchor_load_proof.py anchor-load' in line)
        script = next(line for line in lines if '-- columns added by release v2.3.0' in line)
        order = [at('PLAN  JOB HISTORY  '), at('PLAN  CAP TEST  one statement under a cap of 5242880'),
                 at('PLAN  CAP TEST  one script of two statements under a cap of 15728640'),
                 at('PLAN  git -C '), at('PLAN  require anchor HEAD to match'),
                 at('PLAN  ANCHOR LOAD PROOF  1 copy'), out.index(command),
                 at('PLAN  ANCHOR LOAD PROOF  4 the rollback'), at('PLAN  ANCHOR LOAD PROOF  6 the columns added once more'),
                 at('PLAN  create '), out.index(script)]
        self.assertEqual(order, sorted(order))
        self.assertIn('`test-pmax-project`.`region-eu`.INFORMATION_SCHEMA.JOBS', out)
        self.assertIn('PLAN  JOB HISTORY  one row, in EU, as the operator, cap 10737418240: ', out)
        self.assertEqual(sum('anchor_load_proof.py anchor-load' in line for line in lines), 2)
        self.assertEqual(script.replace('\\n', '\n').count('ADD COLUMN IF NOT EXISTS policy_'), 4)
        raw = [line for line in lines if line.startswith('PLAN  CREATE raw table ')]
        self.assertEqual(len(raw), 8)
        self.assertLess(out.index(script), out.index(raw[0]))
        import create_added_tables
        marts = create_added_tables.added('marts') + create_added_tables.added('view')
        reporting = list(rollback_release.reporting_ddl_steps())
        self.assertEqual(len(reporting), 14)
        named = [line[len('PLAN  '):] for line in lines
                 if line.startswith('PLAN  ') and line[len('PLAN  '):] in set(marts) | set(reporting)]
        self.assertEqual(named[:len(marts)], marts)
        self.assertEqual(sorted(named[len(marts):]), sorted(reporting))
        self.assertLess(named.index('int_entities_listing_group_filter'), named.index('v_int_entities_listing_group_filter'))
        self.assertLess(out.index(raw[-1]), out.index('PLAN  ' + named[0] + '\n'))
        self.assertLess(out.index('PLAN  ' + named[-1] + '\n'), out.index('PLAN  VALIDATE  '))
        # The anchor runs in its own environment, as phase 88 runs its rebuild.
        for word in ('-u VIRTUAL_ENV', '-u PYTHONPATH', 'CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT=',
                     '--no-env-file', '--frozen', '--exact', 'proof-anchor-venv', 'proof-no-ads-credential'):
            self.assertIn(word, command)
        # Every gcloud and bq command the plan prints passes the command lint.
        plan = self.work / 'phase68-plan.out'
        plan.write_text(out)
        lint = subprocess.run([sys.executable, str(root / 'scripts/lint_plan_commands.py'), str(plan)],
                              capture_output=True, text=True, stdin=subprocess.DEVNULL)
        self.assertEqual(lint.returncode, 0, lint.stdout + lint.stderr)
        self.assertFalse(any(c['command'] in ('proof_sql', 'proof_client', 'anchor_load', 'bq', 'git')
                             for c in self.calls()))

    def test_phase68_proves_the_anchor_load_before_its_first_live_statement(self):
        result = self.run_phase('68-migration.sh')
        self.assertEqual(result.returncode, 0, result.stdout)
        calls = self.calls()
        index = {id(c): i for i, c in enumerate(calls)}
        sql = [c for c in calls if c['command'] == 'proof_sql']
        self.assertIn('INFORMATION_SCHEMA.JOBS', sql[0]['args'][0])
        self.assertEqual(sql[0]['cap'], 10737418240)
        # Phase 68's two proof steps and the anchor's two loads.
        self.assertEqual([c['args'] for c in calls if c['command'] == 'proof_client'],
                         [['test-pmax-project', 'EU']] * 4)
        # The cap test reads with the query cache off.
        caps = [(c['cap'], c['cache']) for c in sql if c['args'][0].startswith('SELECT SUM(x)')]
        self.assertEqual(caps, [(5242880, False), (15728640, False)])
        # The checkout is verified again between the cap test and the copy.
        like = next(c for c in sql if ' LIKE ' in c['args'][0])
        cap_drop = next(c for c in sql if 'DROP TABLE IF EXISTS `test-pmax-project.pmax_parity_scratch.pmax_cap_test_a`' in c['args'][0])
        git = [i for i, c in enumerate(calls) if c['command'] == 'git']
        self.assertTrue(any(index[id(cap_drop)] < i < index[id(like)] for i in git))
        loads = [c for c in calls if c['command'] == 'anchor_load']
        self.assertEqual(len(loads), 2)
        # Each change of the copy after its creation waits for the one before
        # (BigQuery takes five metadata updates of a table in ten seconds):
        # the add, both loads, the drop of the columns, the re-add, the drop.
        paced = [c['command'] if c['command'] in ('proof_wait', 'anchor_load') else c['args'][0].split()[0]
                 for c in calls[index[id(like)]:index[id(sql[-1])] + 1]
                 if c['command'] in ('proof_wait', 'anchor_load', 'proof_sql')]
        self.assertEqual(paced, ['DROP'] + ['proof_wait', 'ALTER', 'proof_wait', 'anchor_load', 'proof_wait', 'ALTER',
                                            'proof_wait', 'anchor_load', 'proof_wait', 'ALTER', 'proof_wait', 'DROP'])
        self.assertTrue(all(0 < c['args'][0] <= 10 for c in calls if c['command'] == 'proof_wait'))
        for load in loads:
            environment = load['environment']
            self.assertEqual(environment['CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT'], '')
            self.assertIsNone(environment['VIRTUAL_ENV'])
            self.assertIsNone(environment['PYTHONPATH'])
            self.assertTrue(environment['UV_PROJECT_ENVIRONMENT'].endswith('/proof-anchor-venv'))
            self.assertFalse(Path(environment['GOOGLE_ADS_CONFIGURATION_FILE_PATH']).exists())
            self.assertEqual(load['args'][load['args'].index('--project') + 1], str(root.resolve()))
        # Every write is in the scratch dataset; the live table is only the
        # source of the copy's metadata.
        for call in sql[1:]:
            for statement in [s for s in call['args'][0].split(';') if s.strip()]:
                for ref in re.findall(r'`([^`]+)`', statement):
                    if '.pmax_parity_scratch.' not in ref:
                        self.assertIn(f'LIKE `{ref}`', statement)
        for call in [c for c in calls if c['command'] == 'proof_load']:
            self.assertTrue(call['args'][0].startswith('test-pmax-project.pmax_parity_scratch.pmax_anchor_load_proof$'))
            self.assertEqual(call['schema'], self.anchor_columns())
        # The copy is gone before the first live statement.
        first_live = min(i for i, c in enumerate(calls) if c['command'] in ('bq', 'bq_create'))
        self.assertLess(index[id(sql[-1])], first_live)
        self.assertEqual(sql[-1]['args'][0].strip(),
                         'DROP TABLE IF EXISTS `test-pmax-project.pmax_parity_scratch.pmax_anchor_load_proof`;')
        [path] = self.proof_records()
        record = json.loads(path.read_text())
        self.assertEqual({k: record[k] for k in ('candidate_image', 'anchor_image', 'anchor_source_commit',
                                                 'scratch_dataset', 'scratch_table', 'columns')},
                         {'candidate_image': self.RETENTION_IMAGE, 'anchor_image': 'test-image@sha256:anchor',
                          'anchor_source_commit': 'a' * 40, 'scratch_dataset': 'pmax_parity_scratch',
                          'scratch_table': 'pmax_anchor_load_proof', 'columns': self.anchor_columns()})
        self.assertEqual((record['passed'], record['first_load'], record['rows_read_back']),
                         (True, 'refused for the schema', 3))
        self.assertTrue(path.name.startswith(f'anchor-load-proof-{self.RETENTION_KEY}-'))
        cap = json.loads((path.parent / f'cap-test-{self.RETENTION_KEY}.json').read_text())
        self.assertEqual((cap['reading'], cap['run_day']), ('per script', '2026-09-18'))
        self.assertIn('CAP TEST  reading: a byte cap applies per script', result.stdout)
        # A second launch of the same image finds the record, compares its
        # bindings and sends no load.
        kept = path.read_bytes()
        self.log.write_text('')
        again = self.run_phase('68-migration.sh')
        self.assertEqual(again.returncode, 0, again.stdout)
        self.assertIn('kept: ' + str(path), again.stdout)
        self.assertFalse(any(c['command'] in ('anchor_load', 'proof_load') for c in self.calls()))
        self.assertFalse(any(' LIKE ' in c['args'][0] for c in self.proof_sql()))
        self.assertEqual(self.proof_records(), [path])
        self.assertEqual(path.read_bytes(), kept)

    def test_phase68_first_load_taken_or_refused_for_the_schema_passes_and_records_which(self):
        for fault, outcome in (('', 'refused for the schema'), ('first_load_taken', 'taken')):
            with self.subTest(fault=fault):
                for path in self.proof_records():
                    path.unlink()
                result = self.run_phase('68-migration.sh', PROOF_FAULT=fault)
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertIn(f'ANCHOR LOAD PROOF  first load: {outcome}', result.stdout)
                [path] = self.proof_records()
                self.assertEqual(json.loads(path.read_text())['first_load'], outcome)

    def test_phase68_proof_failure_stops_before_the_first_live_statement_and_writes_no_record(self):
        for fault, needle in (('anchor_load_other', 'failed for another reason than the schema'),
                              ('anchor_second_load', 'on the rolled-back copy did not land'),
                              ('readd_refused', "adding this release's columns again was refused")):
            with self.subTest(fault=fault):
                self.log.write_text('')
                result = self.run_phase('68-migration.sh', PROOF_FAULT=fault)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle, result.stdout)
                self.assertIn('the anchor load proof did not pass, so no live schema changes', result.stdout)
                self.assert_no_live_statement()
                self.assertEqual(self.proof_records(), [])
                # The copy is dropped on the way out.
                self.assertEqual(self.proof_sql()[-1]['args'][0].strip(),
                                 'DROP TABLE IF EXISTS `test-pmax-project.pmax_parity_scratch.pmax_anchor_load_proof`;')

    def test_phase68_refused_job_history_read_stops_before_the_proof_and_any_statement(self):
        result = self.run_phase('68-migration.sh', PROOF_FAULT='jobs_refused')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('bigquery.jobs.listAll', result.stdout)
        self.assertIn('phase 68 stopped before the anchor load proof', result.stdout)
        [read] = self.proof_sql()
        self.assertIn('INFORMATION_SCHEMA.JOBS', read['args'][0])
        self.assertFalse(any(c['command'] in ('git', 'anchor_load', 'proof_load') for c in self.calls()))
        self.assert_no_live_statement()

    def test_phase68_cap_test_tells_how_a_cap_applies_or_stops(self):
        # Every cap is derived and judged on a script's total, which holds on
        # either reading: both go on, with the reading recorded and printed.
        for fault, reading in (('', 'per script'), ('cap_per_statement', 'per statement')):
            with self.subTest(fault=fault):
                self.log.write_text('')
                result = self.run_phase('68-migration.sh', PROOF_FAULT=fault)
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertIn(f'CAP TEST  reading: a byte cap applies {reading}', result.stdout)
                self.assertIn('judged on its total', result.stdout)
                self.assertNotIn('replacement candidate', result.stdout)
                record = self.work / 'deployments' / self.env['PROJECT'] / f'cap-test-{self.RETENTION_KEY}.json'
                self.assertEqual(json.loads(record.read_text())['reading'], reading)
        for fault, needle in (('cap_single_runs', 'ran under a cap of 5242880'),
                              ('cap_single_error', 'failed for another reason'),
                              ('cap_script_error', 'the script of two statements failed')):
            with self.subTest(fault=fault):
                self.log.write_text('')
                result = self.run_phase('68-migration.sh', PROOF_FAULT=fault)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('the cap test cannot tell', result.stdout)
                self.assertIn(needle, result.stdout)
                self.assertFalse(any(c['command'] in ('git', 'anchor_load') for c in self.calls()))
                self.assert_no_live_statement()
                # The two small tables are dropped on the way out.
                self.assertIn('DROP TABLE IF EXISTS', self.proof_sql()[-1]['args'][0])

    def test_phase68_proof_record_with_other_bindings_is_not_trusted(self):
        result = self.run_phase('68-migration.sh')
        self.assertEqual(result.returncode, 0, result.stdout)
        [first] = self.proof_records()
        scratch = self.work / 'scratch-config.yaml'
        document = yaml.safe_load(self.config.read_text())
        document['datasets']['parity_scratch'] = 'pmax_other_scratch'
        scratch.write_text(yaml.safe_dump(document, sort_keys=False))
        other_image = self.RETENTION_IMAGE[:-64] + 'd' * 64
        for name, values, binding, value in (
                ('anchor commit', {'U11_FAULT': 'public_anchor'}, 'anchor_source_commit', 'b' * 40),
                ('scratch table', {'CONFIG_LOCAL': str(scratch), 'U11_CONFIG': str(scratch)},
                 'scratch_dataset', 'pmax_other_scratch'),
                ('another image', {'IMAGE_REF': other_image}, 'candidate_image', other_image)):
            with self.subTest(binding=name):
                before = set(self.proof_records())
                self.log.write_text('')
                result = self.run_phase('68-migration.sh', **values)
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertEqual(len([c for c in self.calls() if c['command'] == 'anchor_load']), 2)
                [made] = set(self.proof_records()) - before
                self.assertEqual(json.loads(made.read_text())[binding], value)
        # A live table with another column list is proved again, and the
        # anchor's load, which lacks that column, does not land.
        self.log.write_text('')
        result = self.run_phase('68-migration.sh', PROOF_FAULT='live_extra_column')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertEqual(len([c for c in self.calls() if c['command'] == 'anchor_load']), 2)
        self.assertIn('did not land', result.stdout)
        self.assert_no_live_statement()
        # A record under this launch's name that holds other bindings is not
        # trusted and is not replaced.
        record = json.loads(first.read_text())
        first.write_text(json.dumps({**record, 'anchor_source_commit': 'c' * 40}))
        self.log.write_text('')
        result = self.run_phase('68-migration.sh')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('does not hold this launch\'s anchor_source_commit; it is not trusted', result.stdout)
        self.assertFalse(any(c['command'] in ('anchor_load', 'proof_load') for c in self.calls()))
        self.assert_no_live_statement()

    def test_phase68_refuses_a_run_day_later_than_the_utc_date_before_anything(self):
        from datetime import datetime, timedelta, timezone
        tomorrow = (datetime.now(timezone.utc) + timedelta(days=1)).date().isoformat()
        result = self.run_phase('68-migration.sh', RUN_DAY=tomorrow)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn(f'the run day {tomorrow} is later than the UTC date', result.stdout)
        self.assertFalse(any(c['command'] in ('proof_sql', 'proof_client', 'git', 'anchor_load') for c in self.calls()))
        self.assert_no_live_statement()

    def test_phase68_first_install_and_its_continuation_skip_the_proof(self):
        for values in ({'PLAN': '1', 'UPGRADE': '0'}, {'ANCHOR_REHEARSAL_REQUIRED': '0'}):
            with self.subTest(values=values):
                self.log.write_text('')
                result = self.run_phase('68-migration.sh', **values)
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertIn('release proof not applicable: no previous image', result.stdout)
                self.assertNotIn('JOB HISTORY', result.stdout)
                self.assertFalse(any(c['command'] in ('proof_sql', 'anchor_load', 'git') for c in self.calls()))
        self.assertEqual(self.proof_records(), [])

    def test_phase68_proof_drives_the_v220_source_as_the_anchor(self):
        # The anchor checkout is the real v2.2.0 source (git archive of the
        # commit it was built from): its own load_rows and raw spec send the
        # load, against the proof's fake client.
        # Only a repository without the source repository's history (the
        # public export) may lack the commit; anywhere else the case runs, and
        # an absent commit, a git error or a failed archive fails it.
        sys.path.insert(0, str(root / 'deploy/tests'))
        from history_commits import V220_COMMIT, archive, commit_present
        if not commit_present(root, V220_COMMIT):
            self.skipTest('the v2.2.0 commit is not in this clone')
        source = archive(root, V220_COMMIT, ['src', 'pyproject.toml', 'uv.lock'])
        import io
        import tarfile
        anchor = self.work / 'v2.2.0'
        with tarfile.open(fileobj=io.BytesIO(source)) as handle:
            handle.extractall(anchor, filter='data')
        result = self.run_phase('68-migration.sh', PMAX_ANCHOR_CHECKOUT=str(anchor))
        self.assertEqual(result.returncode, 0, result.stdout)
        loads = [c for c in self.calls() if c['command'] == 'proof_load']
        self.assertEqual(len(loads), 2)
        for load in loads:
            self.assertEqual(load['schema'], self.anchor_columns())
        [path] = self.proof_records()
        record = json.loads(path.read_text())
        self.assertEqual(record['anchor_load_columns'], self.anchor_columns())
        self.assertEqual(record['first_load'], 'refused for the schema')

    # The proof of phase 75's population run (deploy/phases/release-proof.sh,
    # deploy/tests/fakes/population_fake.py): the real phase 75 with its real
    # step, the Looker precheck after it replaced by a line that says it ran.

    FINGERPRINT = 'abc123def456'

    def population_anchor(self):
        """An anchor checkout whose manifest has the anchor's step names."""
        anchor = self.work / 'population-anchor'
        manifest = anchor / 'src/pmax_pack/manifest.yaml'
        if not manifest.exists():
            names = json.loads((root / 'deploy/tests/fixtures/anchor-manifest-steps.json').read_text())['steps']
            manifest.parent.mkdir(parents=True)
            manifest.write_text(yaml.safe_dump({'version': 1, 'steps': [{'name': name} for name in names]}))
        return anchor

    def population_records(self):
        return self.work / 'deployments' / self.env['PROJECT']

    def characterize(self, rows=None):
        path = self.population_records() / 'source-characterization-rows.json'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(rows or {}))

    def run_phase75(self, scenario=None, extra='', **values):
        """Phase 75 against the population fake with SCENARIO."""
        folder = Path(tempfile.mkdtemp(dir=self.work)) / 'phases'
        shutil.copytree(root / 'deploy/phases', folder)
        (folder.parent / 'lib').symlink_to(root / 'deploy/lib', target_is_directory=True)
        (folder / 'looker-probes.sh').write_text('looker_probes() { echo "LOOKER PRECHECK $1"; }\n')
        path = self.work / 'population-scenario.json'
        path.write_text(json.dumps(scenario or {}))
        if not (self.population_records() / 'source-characterization-rows.json').exists():
            self.characterize()
        env = {**self.env, 'PHASE_ROOT': str(folder), 'U11_POPULATION': str(path), 'LADDER_GENERATION': 'f' * 32,
               'ANCHOR_DIGEST': 'test-image@sha256:anchor',
               'PINNED_CREDENTIAL_FINGERPRINT': self.FINGERPRINT, 'PMAX_ANCHOR_CHECKOUT': str(self.population_anchor()),
               'PMAX_LEASE_DRILL_PAUSE_SECONDS': '0', 'BIGQUERY_LOCATION': 'EU',
               'CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT': self.env['RUNTIME_SA'], **values}
        Path(env['WORK_DIR']).mkdir(exist_ok=True)
        extra += ('\necho "EXPORTED ${POPULATION_RUN_ID:-}|${POPULATION_T:-}|${POPULATION_TABLE_ROWS:-}"'
                  '\necho "PUBLISHED ${PUBLISHED_RUN_RECORD:-} ${PUBLISHED_RUN_RECORD_SHA256:-}"')
        return subprocess.run(['bash', '-c', 'set -euo pipefail; source "$1"; source "$2"\n' + extra,
                               'bash', str(self.functions), str(folder / '75-lease-drill.sh')],
                              env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                              stdin=subprocess.DEVNULL)

    def population_evidence(self):
        path = self.population_records() / 'population-evidence-sha256-current.json'
        return json.loads(path.read_text())['entries'] if path.exists() else []

    def source_history(self):
        path = self.population_records() / 'source-history-sha256-anchor.json'
        if not path.exists():
            return []
        document = json.loads(path.read_text())
        self.assertEqual(document['anchor_digest'], 'test-image@sha256:anchor')
        return document['entries']

    def window_days(self):
        from datetime import date, timedelta
        day = date.fromisoformat(self.env['RUN_DAY'])
        return [(day - timedelta(days=90 - n)).isoformat() for n in range(91)]

    def checker_calls(self):
        return [c for c in self.calls() if c['command'] == 'uv' and c['args'][:2] == ['run', 'python']
                and c['args'][2].endswith('scripts/number_check.py')]

    def population_sql(self):
        return [c['args'][-1] for c in self.calls() if c['command'] == 'bq' and 'query' in c['args']]

    def assert_population_refused(self, result, needle):
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn(needle, result.stdout)
        self.assertIn('phase 75 stopped: the population run of this launch did not pass its proof', result.stdout)
        self.assertNotIn('LOOKER PRECHECK', result.stdout)

    def test_phase75_finds_the_winner_by_the_drill_suffix_in_every_launch(self):
        for launch, winner in enumerate(('owner', 'contender', 'owner'), 1):
            with self.subTest(launch=launch, winner=winner):
                self.log.write_text('')
                result = self.run_phase75({'winner': winner})
                self.assertEqual(result.returncode, 0, result.stdout)
                entries = self.population_evidence()
                self.assertEqual(len(entries), launch)
                entry = entries[-1]
                tag = {'owner': 'ldo-', 'contender': 'ldc-'}[winner]
                execute = [c['args'] for c in self.calls() if c['args'][:3] == ['run', 'jobs', 'execute']]
                self.assertEqual(len(execute), 2)
                ran = [next(a for a in args if a.startswith('--update-env-vars=PMAX_RUN_ID=')).rsplit('=', 1)[1]
                       for args in execute]
                won = next(run for run in ran if run.startswith(tag))
                self.assertTrue(entry['run_id'].endswith('-' + won), entry)
                self.assertEqual(entry['execution'], 'execution-' + won)
                self.assertEqual(entry['generation'], 'f' * 32)
                self.assertEqual((entry['run_day'], entry['as_of']), ('2026-09-18', '2026-09-18'))
                self.assertLess(entry['started_at'], entry['t'])
                self.assertRegex(entry['started_at'], r'^2\d{3}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z$')
                self.assertEqual(entry['asset_links_with_policy_summary'], 7)
                # The published counts it exports, which phase 88 compares with this entry.
                self.assertEqual(entry['table_rows'], {table: 10 for table in rollback_release.reporting_ddl_steps()})
                # Every day of the run's window: the run day and the 90 days before it.
                self.assertEqual(entry['rows']['breakdown_placement']['1234567890'],
                                 {day: 4 for day in self.window_days()})
                self.assertEqual((min(entry['rows']['breakdown_placement']['1234567890']),
                                  max(entry['rows']['breakdown_placement']['1234567890'])),
                                 ('2026-06-20', '2026-09-18'))
                # The observation of the upgrade, apart from the image's evidence.
                history = self.source_history()
                self.assertEqual(len(history), launch)
                self.assertEqual({k: history[-1][k] for k in ('run_id', 'image_digest', 'generation', 'rows')},
                                 {'run_id': entry['run_id'], 'image_digest': self.env['IMAGE_REF'],
                                  'generation': 'f' * 32, 'rows': entry['rows']})
                self.assertTrue(entry['report_uri'].endswith(entry['run_id'] + '.md'))
                # The proof block, then the precheck the step comes before.
                self.assertIn(f'PROOF  POPULATION  WINNER  {entry["run_id"]} (execution execution-{won})', result.stdout)
                self.assertLess(result.stdout.index('PROOF  POPULATION  EXPORT'), result.stdout.index('LOOKER PRECHECK precheck'))
                # The checker on the live tables, as the operator, at T and with the winner's run id.
                [check] = self.checker_calls()
                args = check['args']
                self.assertEqual(check['impersonation'], '')
                for flag, value in (('--location', 'EU'), ('--as-of', '2026-09-18'), ('--raw-as-of', entry['t']),
                                    ('--expect-run-id', entry['run_id'])):
                    self.assertEqual(args[args.index(flag) + 1], value)
                self.assertNotIn('--twin', args)
                # Every read runs as the operator; the job history names project and region.
                reads = [c for c in self.calls() if c['command'] == 'bq' and '--label=stage:ladder-75' in c['args']]
                self.assertTrue(reads)
                self.assertEqual({c['impersonation'] for c in reads}, {''})
                jobs = next(c for c in reads if 'INFORMATION_SCHEMA.JOBS' in c['args'][-1])
                self.assertIn('`test-pmax-project`.`region-eu`.INFORMATION_SCHEMA.JOBS', jobs['args'][-1])
                self.assertIn('--location=EU', jobs['args'])
                # The job history read takes its own cap; the reads of tables and the clock keep 1 GiB.
                for read in reads:
                    history = 'INFORMATION_SCHEMA.JOBS' in read['args'][-1]
                    if any(arg.startswith('--maximum_bytes_billed=') for arg in read['args']):
                        self.assertIn('--maximum_bytes_billed=' + ('10737418240' if history else '1073741824'),
                                      read['args'])
                # The later phases of this launch read the run id, T and the table counts.
                exported = next(line for line in result.stdout.splitlines() if line.startswith('EXPORTED '))
                run_id, t, rows = exported[len('EXPORTED '):].split('|')
                self.assertEqual((run_id, t), (entry['run_id'], entry['t']))
                self.assertEqual(json.loads(rows), {table: 10 for table in rollback_release.reporting_ddl_steps()})
                # The reads start no execution and write nothing: every query is a read.
                for sql in self.population_sql():
                    self.assertRegex(sql, r'^(SELECT|WITH) ')
                    self.assertNotRegex(sql, r'\b(INSERT|MERGE|UPDATE|DELETE|CREATE|DROP|ALTER)\b')

    def test_phase75_records_the_run_that_published_on_every_route(self):
        # An upgrade and a first install: the winner, its ledger row and its
        # report are checked, and its record is handed on by its sha256.
        path = self.population_records() / 'published-run-evidence-sha256-current.json'
        for upgrade, winner in (('1', 'owner'), ('1', 'contender'), ('0', 'owner')):
            with self.subTest(upgrade=upgrade, winner=winner):
                path.unlink(missing_ok=True)
                result = self.run_phase75({'winner': winner}, UPGRADE=upgrade)
                self.assertEqual(result.returncode, 0, result.stdout)
                record = json.loads(path.read_text())
                self.assertEqual(sorted(record), sorted([
                    'run_id', 'report_uri', 'status', 'credential_fingerprint', 'image_digest', 'mode', 'started_at',
                    'finished_at']))
                self.assertRegex(record['run_id'], {'owner': '-ldo-', 'contender': '-ldc-'}[winner])
                self.assertEqual((record['status'], record['mode'], record['image_digest']),
                                 ('SUCCESS', 'run', self.env['IMAGE_REF']))
                self.assertIn(f'PUBLISHED {path} {hashlib.sha256(path.read_bytes()).hexdigest()}\n', result.stdout)
        # A first install has no more of the population proof than that.
        self.assertIn('release proof not applicable: no previous image', result.stdout)
        self.assertIn('PROOF  PUBLISHED RUN  WINNER  ' + record['run_id'], result.stdout)
        self.assertIn('EXPORTED ||\n', result.stdout)

    def test_phase75_of_a_first_install_refuses_a_winner_that_did_not_publish(self):
        path = self.population_records() / 'published-run-evidence-sha256-current.json'
        for scenario, needle in (({'publish_status': 'FAILED'}, "has the publish result 'FAILED', not SUCCESS"),
                                 ({'report': 'fail'}, 'it is not a PASS report')):
            with self.subTest(scenario=scenario):
                result = self.run_phase75(scenario, UPGRADE='0')
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle, result.stdout)
                self.assertIn('phase 75 stopped: the run that published the live tables did not pass its checks',
                              result.stdout)
                self.assertFalse(path.exists())

    def test_phase75_refuses_a_winner_that_is_not_this_candidates_published_run(self):
        other = self.env['IMAGE_REF'][:-len('current')] + 'other'
        for scenario, needle in (
                ({'image': other}, f"ran the image '{other}', not the candidate"),
                ({'publish_status': 'FAILED'}, "has the publish result 'FAILED', not SUCCESS"),
                ({'fingerprint': 'ffffffffffff'}, "not the pinned 'abc123def456'"),
                ({'report': 'fail'}, "the winner's report is not its passing report: it is not a PASS report")):
            with self.subTest(scenario=scenario):
                self.log.write_text('')
                result = self.run_phase75(scenario)
                self.assert_population_refused(result, needle)
                self.assertEqual(self.checker_calls(), [])
                self.assertEqual(self.population_evidence(), [])

    def test_phase75_refuses_a_day_without_coverage_and_a_winner_of_the_next_day(self):
        result = self.run_phase75({'uncovered': [['breakdown_country', '1234567891', '2026-09-16']]})
        self.assert_population_refused(result, '1 table, account and day of the fetch window 2026-06-20 to '
                                               '2026-09-18 have no coverage from the winner: breakdown_country, '
                                               '1234567891, 2026-09-16')
        self.assertEqual(self.population_evidence(), [])
        self.log.write_text('')
        result = self.run_phase75({'as_of_shift': 1})
        self.assert_population_refused(result, "has the as_of '2026-09-19', not the launch's run day 2026-09-18")
        self.assertIn('UTC midnight passed', result.stdout)
        self.assertIn('start the launch again', result.stdout)
        self.assertEqual(self.population_evidence(), [])
        self.assertEqual(self.checker_calls(), [])

    def test_phase75_refuses_a_winner_whose_window_is_not_the_run_days(self):
        # A window narrower than the configured one, or one that ends before
        # the run day, would leave days of the source check unread.
        for scenario, needle in (
                ({'window_days': 3}, "the winner's fetch window 2026-09-15 to 2026-09-18 is not the window a run "
                                     "of 2026-09-18 fetches, 2026-06-20 to 2026-09-18"),
                ({'window_end_shift': 1}, "the winner's fetch window 2026-06-20 to 2026-09-17 is not the window")):
            with self.subTest(scenario=scenario):
                self.log.write_text('')
                result = self.run_phase75(scenario)
                self.assert_population_refused(result, needle)
                self.assertEqual(self.population_evidence(), [])
                self.assertEqual(self.source_history(), [])
                self.assertEqual(self.checker_calls(), [])

    def test_phase75_without_the_anchor_digest_appends_nothing(self):
        result = self.run_phase75({}, ANCHOR_DIGEST='')
        self.assert_population_refused(result, 'the anchor digest is not set')
        self.assertEqual(self.population_evidence(), [])

    def test_phase75_source_history_spans_the_candidates_of_one_upgrade(self):
        # The first candidate counted rows; a replacement candidate of the same
        # upgrade (another image, its own evidence) counts none: a lapse.
        day = '2026-09-16'
        first = self.run_phase75({})
        self.assertEqual(first.returncode, 0, first.stdout)
        [counted] = self.source_history()
        replacement = self.env['IMAGE_REF'][:-len('current')] + 'replacement'
        result = self.run_phase75({'zero': [['breakdown_product', '1234567890', day]]}, IMAGE_REF=replacement)
        self.assert_population_refused(result, f"breakdown_product, account 1234567890, {day}: 4 rows in the "
                                               f"launch of 2026-09-18 ({counted['run_id']}), none now")
        history = self.source_history()
        self.assertEqual([entry['image_digest'] for entry in history], [self.env['IMAGE_REF'], replacement])
        # Each image keeps its own evidence.
        replaced = self.population_records() / 'population-evidence-sha256-replacement.json'
        self.assertEqual(len(json.loads(replaced.read_text())['entries']), 1)
        self.assertEqual(len(self.population_evidence()), 1)

    def test_phase75_a_cut_between_the_evidence_and_the_history_loses_no_observation(self):
        # A launch counted rows and was cut after its evidence entry and
        # before its observation: the history lacks it, or is gone. The next
        # zero there, of the same candidate or a replacement, is still a lapse.
        day = '2026-09-16'
        history_path = self.population_records() / 'source-history-sha256-anchor.json'
        zero = {'zero': [['breakdown_product', '1234567890', day]]}
        replacement = self.env['IMAGE_REF'][:-len('current')] + 'replacement'
        for image in (self.env['IMAGE_REF'], replacement):
            with self.subTest(image=image):
                for pattern in ('population-evidence-*.json', 'source-history-*.json'):
                    for path in self.population_records().glob(pattern):
                        path.unlink()
                first = self.run_phase75({})
                self.assertEqual(first.returncode, 0, first.stdout)
                [counted] = self.population_evidence()
                self.assertEqual(counted['anchor_digest'], 'test-image@sha256:anchor')
                history_path.unlink()
                result = self.run_phase75(zero, IMAGE_REF=image)
                self.assert_population_refused(result, f"breakdown_product, account 1234567890, {day}: 4 rows in "
                                                       f"the launch of 2026-09-18 ({counted['run_id']}), none now")
                # The history holds both runs again, in the order they started.
                history = self.source_history()
                self.assertEqual([entry['image_digest'] for entry in history], [self.env['IMAGE_REF'], image])
                self.assertEqual(history[0]['run_id'], counted['run_id'])
                self.assertEqual(history[0]['rows'], counted['rows'])

    def test_phase75_writes_the_observation_before_the_evidence(self):
        # The evidence write stops (its file holds another image's list): the
        # observation of the run is in the history already.
        evidence = self.population_records() / 'population-evidence-sha256-current.json'
        evidence.parent.mkdir(parents=True, exist_ok=True)
        evidence.write_text(json.dumps({'image_digest': 'test-image@sha256:other', 'entries': []}))
        result = self.run_phase75({})
        self.assert_population_refused(result, "is not this image's list of entries")
        [observed] = self.source_history()
        self.assertEqual(observed['image_digest'], self.env['IMAGE_REF'])
        self.assertEqual(json.loads(evidence.read_text())['entries'], [])

    def test_phase75_source_check_ends_the_launch_until_the_operators_finding(self):
        day = '2026-09-16'
        # A source the characterization counted rows for, none now.
        self.characterize({'breakdown_product': {'1234567890': {day: 3}}})
        lapse = {'zero': [['breakdown_product', '1234567890', day]]}
        result = self.run_phase75(lapse)
        self.assert_population_refused(result, f'breakdown_product, account 1234567890, {day}: 3 rows in the '
                                               'source characterization, none now')
        self.assertIn("ends the launch for the operator's review", result.stdout)
        self.assertIn('source-review-findings.json', result.stdout)
        self.assertEqual(self.checker_calls(), [])
        # The entry of this launch is kept; the next launch finds the same lapse.
        self.assertEqual(len(self.population_evidence()), 1)
        result = self.run_phase75(lapse)
        self.assert_population_refused(result, 'none now')
        lapsed = self.source_history()[-1]['run_id']
        # The stop names the run id the finding resolves.
        self.assertIn(f'"run_id": "{lapsed}"', result.stdout)
        # A finding without the observation it resolves is refused.
        findings = self.population_records() / 'source-review-findings.json'
        findings.write_text(json.dumps(
            {'breakdown_product': {'1234567890': {day: {'rows': 0, 'finding': 'the feed was paused that day'}}}}))
        result = self.run_phase75(lapse)
        self.assert_population_refused(result, 'names no "run_id"')
        # With the operator's finding on the launch that counted none, the next launch passes.
        findings.write_text(json.dumps({'breakdown_product': {'1234567890': {day: {
            'rows': 0, 'finding': 'the feed was paused that day', 'run_id': lapsed}}}}))
        self.log.write_text('')
        result = self.run_phase75(lapse)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(len(self.checker_calls()), 1)
        # A later launch counts rows there again: the finding no longer covers a launch that counts none.
        result = self.run_phase75({})
        self.assertEqual(result.returncode, 0, result.stdout)
        positive = self.source_history()[-1]['run_id']
        result = self.run_phase75(lapse)
        self.assert_population_refused(result, f'breakdown_product, account 1234567890, {day}: 4 rows in the '
                                               f'launch of 2026-09-18 ({positive}), none now')
        # An earlier entry is a reference too: rows in an earlier launch, none now.
        other = {'zero': [['breakdown_country', '1234567891', '2026-09-17']]}
        result = self.run_phase75(other)
        self.assert_population_refused(result, 'breakdown_country, account 1234567891, 2026-09-17: 4 rows in '
                                               'the launch of 2026-09-18')

    def test_phase75_a_source_that_never_had_rows_passes(self):
        self.characterize({'breakdown_product': {}})
        result = self.run_phase75({'empty_tables': ['breakdown_product']})
        self.assertEqual(result.returncode, 0, result.stdout)
        [entry] = self.population_evidence()
        self.assertEqual(entry['rows']['breakdown_product']['1234567890'], {day: 0 for day in self.window_days()})
        # A step that reads only that source is judged on its class.
        self.assertIn('CAP  build_mart_product: source without rows, passes', result.stdout)
        self.assertIn('CAP  assert_product_group_not_published: billed, passes', result.stdout)

    def test_phase75_waits_for_the_local_clock_or_refuses_a_clock_too_far_behind(self):
        result = self.run_phase75({'t_offset': 2})
        self.assertEqual(result.returncode, 0, result.stdout)
        waited = re.search(r'CLOCK  the local clock passed T after (\d+) s of waiting', result.stdout)
        self.assertGreaterEqual(int(waited[1]), 1, result.stdout)
        self.assertEqual(len(self.checker_calls()), 1)
        self.log.write_text('')
        result = self.run_phase75({'t_offset': 120})
        # The fake's T is its own clock plus 120 s, and the gap is measured
        # after more reads, so under load it can print a second or more less.
        self.assert_population_refused(result, 'seconds behind')
        behind = re.search(r'the local UTC clock is (\d+) seconds behind', result.stdout)
        self.assertIsNotNone(behind, result.stdout)
        self.assertTrue(110 <= int(behind[1]) <= 120, result.stdout)
        self.assertIn('Set this machine\'s clock', result.stdout)
        self.assertEqual(self.checker_calls(), [])

    def test_phase75_a_failing_live_check_ends_the_launch_before_phase_80(self):
        result = self.run_phase75({'checker_exit': 1})
        self.assert_population_refused(result, 'the live number check of the fourteen tables failed (exit 1)')
        self.assertEqual(len(self.checker_calls()), 1)
        # The winner's entry was written before the check and stays, named as
        # a successful run that a failed check can follow.
        [entry] = self.population_evidence()
        self.assertEqual(entry['run_id'], self.source_history()[-1]['run_id'])
        self.assertIn("EVIDENCE  entry 1 appended to", result.stdout)
        self.assertIn(": the winner's successful run, recorded before this launch's source check, number check "
                      "and caps, and kept when one of them ends the launch;", result.stdout)
        # In a launch: phase 75 fails and phases 80 and 85 do not run.
        command, env, records = self.population_driver({'checker_exit': 1})
        result = subprocess.run(command, env=env, text=True, capture_output=True, stdin=subprocess.DEVNULL)
        out = result.stdout + result.stderr
        self.assertNotEqual(result.returncode, 0, out)
        self.assertIn('the live number check of the fourteen tables failed (exit 1)', out)
        self.assertEqual(self.timing(result.stdout)[-2:], [('75-lease-drill', 'failed'), ('launch', 'failed')], out)
        self.assertNotIn('RAN 80-parity', out)
        self.assertNotIn('RAN 85-review', out)

    def population_driver(self, scenario):
        """The ladder driver of an upgrade with the real phase 75 (its Looker
        precheck replaced), its proof's private list and the anchor records."""
        command, env, records = self.make_followup_driver(upgrade=True)
        folder = Path(tempfile.mkdtemp(dir=self.work)) / 'phases'
        shutil.copytree(root / 'deploy/phases', folder)
        (folder.parent / 'lib').symlink_to(root / 'deploy/lib', target_is_directory=True)
        (folder / 'looker-probes.sh').write_text('looker_probes() { echo "LOOKER PRECHECK $1"; }\n')
        phases = records.parents[1] / 'deploy/phases'
        (phases / '75-lease-drill.sh').write_text(f'source {shlex.quote(str(folder / "75-lease-drill.sh"))}\n')
        for name in ('80-parity', '85-review'):
            (phases / f'{name}.sh').write_text(f'echo "RAN {name}"\n')
        (records / 'source-characterization-rows.json').write_text('{}')
        # The pass-1 observation floor an upgrade continuation holds.
        floor = [{'row_count': '12', 'observed_days': '3', 'latest_observed_day': '2026-09-18'}]
        for name in (f"observation-before-sha256-current-{'f' * 32}-pass1.json", 'observation-before.json'):
            (records / name).write_text(json.dumps(floor))
        # The anchor an upgrade names, as phase 25 records it.
        self.anchor_record()
        for name in ('rollback-anchor.txt', 'previous-image.txt'):
            shutil.copy2(self.population_records() / name, records / name)
        path = self.work / 'population-scenario.json'
        path.write_text(json.dumps(scenario))
        env.update({'U11_POPULATION': str(path), 'PINNED_CREDENTIAL_FINGERPRINT': self.FINGERPRINT,
                    'PMAX_LEASE_DRILL_PAUSE_SECONDS': '0'})
        return command, env, records

    def test_phase75_without_the_active_generation_appends_nothing(self):
        for generation in ('', 'PLAN_GENERATION'):
            with self.subTest(generation=generation):
                result = self.run_phase75({'winner': 'owner'}, LADDER_GENERATION=generation)
                self.assert_population_refused(result, 'is not the one phase 25 prepared')
                self.assertEqual(self.population_evidence(), [])

    def test_phase75_runs_in_each_launch_and_leaves_one_evidence_entry_each(self):
        # Two launches of an upgrade over one records folder, with the real
        # phase 75: each finds its own winner by its own drill's suffix.
        command, env, records = self.population_driver({'winner': 'contender'})
        runs = []
        for launch in (1, 2):
            result = subprocess.run(command, env=env, text=True, capture_output=True, stdin=subprocess.DEVNULL)
            out = result.stdout + result.stderr
            self.assertIn(('75-lease-drill', 'ok'), self.timing(result.stdout), out)
            self.assertIn('RAN 80-parity', out)
            entries = json.loads((records / 'population-evidence-sha256-current.json').read_text())['entries']
            self.assertEqual(len(entries), launch)
            runs.append(entries[-1]['run_id'])
            self.assertRegex(runs[-1], r'-ldc-[0-9]{14}-[0-9]+$')
        self.assertNotEqual(runs[0], runs[1])

    def judged(self, out):
        """Each CAP line of the proof block, by step: (class, verdict, reason)."""
        found = {}
        for match in re.finditer(r'CAP  (\w+): ([^,]+), (passes|FAILS): (.*)', out):
            found[match[1]] = (match[2], match[3], match[4])
        return found

    def test_phase75_judges_each_new_step_and_the_swap_by_its_class(self):
        cap = 1073741824  # build_mart_country
        coverage = 251658240  # assert_breakdown_coverage
        result = self.run_phase75({'empty_tables': ['breakdown_placement'], 'steps': {
            # A script's parent bills the sum of its statements: it is not counted.
            'assert_breakdown_coverage': [{'billed': coverage // 4 + coverage // 8,
                                           'children': [{'billed': coverage // 4}, {'billed': coverage // 8}]}],
            # A statement the cache answered is left out; the rest of the script judges the step.
            'build_mart_search_term': [{'children': [{'billed': 2147483648, 'cache_hit': True},
                                                     {'billed': 2147483648 // 4}]}],
            # Every reading from the cache: billed nothing.
            'build_mart_product': [{'children': [{'billed': 0, 'cache_hit': True}]}],
        }})
        self.assertEqual(result.returncode, 0, result.stdout)
        judged = self.judged(result.stdout)
        self.assertEqual(judged['mart_placement'][:2], ('ran no job', 'passes'))
        self.assertEqual(judged['placements'][:2], ('ran no job', 'passes'))
        self.assertEqual(judged['v_int_entities_listing_group_filter'][:2], ('ran and billed nothing', 'passes'))
        self.assertEqual(judged['build_mart_product'][:2], ('ran and billed nothing', 'passes'))
        self.assertEqual(judged['build_mart_placement'][:2], ('source without rows', 'passes'))
        # One of the five sources is empty: the step is judged as billed.
        self.assertEqual(judged['assert_breakdown_reconciliation'][:2], ('billed', 'passes'))
        self.assertEqual(judged['swap_family_e'][:2], ('billed', 'passes'))
        # A script is judged on its total, once per script.
        self.assertIn("the script's total 94371840", judged['assert_breakdown_coverage'][2])
        self.assertIn("the script's total 536870912", judged['build_mart_search_term'][2])
        self.assertEqual(len(judged), 29)
        # A bill at its step's floor is judged on the lower bound alone: on a
        # small account a 1 GiB cap over five tables at 10 MiB each passes.
        # Just above its floor of 50 MiB, a kept 2 GiB cap is judged against
        # the reference bill of 103 MiB and passes too.
        self.log.write_text('')
        result = self.run_phase75({'steps': {'assert_breakdown_cost_bound': [{'billed': 5 * 10485760}],
                                             'build_mart_placement': [{'children': [{'billed': 2147483648 // 30}]}]}})
        self.assertEqual(result.returncode, 0, result.stdout)
        judged = self.judged(result.stdout)
        self.assertEqual(judged['assert_breakdown_cost_bound'][:2], ('billed', 'passes'))
        self.assertIn('only the lower bound of 2 times is judged', judged['assert_breakdown_cost_bound'][2])
        self.assertEqual(judged['build_mart_placement'][:2], ('billed', 'passes'))
        self.assertIn('judged against the reference bill 108003328', judged['build_mart_placement'][2])
        for scenario, step, needle in (
                # The lower bound holds on any bill: a 40 MiB cap under twice it fails.
                ({'steps': {'assert_product_group_not_published': [{'billed': 41943040 // 2 + 1}]}},
                 'assert_product_group_not_published', 'outside 2 to 20 times'),
                # The parent billed more than its statements in the read.
                ({'steps': {'swap_family_e': [{'billed': 10 ** 15, 'children': [{'billed': cap // 5}]}]}},
                 'swap_family_e', 'the read misses statements'),
                # An uncached statement with no billed figure.
                ({'steps': {'build_mart_country': [{'children': [{'billed': None}]}]}}, 'build_mart_country',
                 'names no billed bytes'),
                ({'steps': {'swap_family_e': [{'error': 'stopped', 'children': [{'billed': cap // 5}]}]}},
                 'swap_family_e', "ended 'DONE' with the error 'stopped'"),
                ({'steps': {'build_mart_country': [{'error': 'invalidQuery',
                                                    'children': [{'error': 'invalidQuery', 'billed': cap // 5}]}]}},
                 'build_mart_country', "with the error 'invalidQuery'"),
                # A step whose rendered SQL holds four statements runs as a script: one
                # ordinary job under its name, however it billed, holds no script.
                ({'steps': {'build_mart_placement': [{'billed': 62914560}]}}, 'build_mart_placement',
                 'ran no script job'),
                ({'steps': {'assert_breakdown_load_run': []}}, 'assert_breakdown_load_run',
                 'ran no job, and only a DDL step may'),
                ({'layout_differs': ['mart_country']}, 'mart_country', 'exists with another layout')):
            with self.subTest(step=step, needle=needle):
                self.log.write_text('')
                result = self.run_phase75(scenario)
                self.assert_population_refused(result, 'the caps, timings or memory of the population run do not pass')
                self.assertEqual(self.judged(result.stdout)[step][1], 'FAILS', result.stdout)
                self.assertIn(needle, self.judged(result.stdout)[step][2])
                self.assertIn('replacement candidate', result.stdout)

    def test_phase75_judges_the_durations_and_the_memory_of_the_run(self):
        group = 'memory group (/sys/fs/cgroup/memory.peak)'
        resident = 'peak resident size plus peak spool bytes (sees less than the memory group)'
        for scenario, needle in (
                ({'run_seconds': 1900}, 'more than half the task timeout (1800 s)'),
                # Inside the limit in the ledger, over it with the execution's preparation.
                ({'run_seconds': 1780, 'preparation_seconds': 40}, 'the winning execution took 1825 s'),
                ({'load_ms': 301000}, "more than the loader's 300 s"),
                ({'load_unfinished': True}, "state 'RUNNING', error None, no end time"),
                ({'memory': {'load': [1700 * 1024 * 1024, group]}}, 'memory group peak is above the budget'),
                ({'memory': {'extract': [2000 * 1024 * 1024, resident]}},
                 'which sees less than the memory group, is above the budget'),
                ({'memory': {'extract': None}}, 'the run\'s extract stage recorded no memory peak')):
            with self.subTest(scenario=scenario):
                self.log.write_text('')
                result = self.run_phase75(scenario)
                self.assert_population_refused(result, needle)
        # The execution is read as the operator, by the winner's name.
        [describe] = [c for c in self.calls() if c['command'] == 'gcloud' and c['args'][:4] ==
                      ['run', 'jobs', 'executions', 'describe']
                      and '--format=value(status.startTime,status.completionTime)' in c['args']]
        self.assertEqual(describe['impersonation'], '')
        self.assertTrue(describe['args'][4].startswith('execution-ldo-'), describe)
        # A figure that is not the memory group, inside the budget, is a lower bound and no measure.
        self.log.write_text('')
        result = self.run_phase75({'memory': {'extract': [1000 * 1024 * 1024, resident]}})
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("a lower bound of the run's memory, not its measure", result.stdout)
        self.assertIn('scripts/stress_breakdown_extract.py', result.stdout)
        self.assertNotIn('never a pass', result.stdout)

    def test_phase75_first_install_and_its_continuation_skip_the_population_proof(self):
        for values in ({'UPGRADE': '0'}, {'ANCHOR_REHEARSAL_REQUIRED': '0'}):
            with self.subTest(values=values):
                self.log.write_text('')
                result = self.run_phase75(**values)
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertIn('release proof not applicable: no previous image', result.stdout)
                self.assertIn('LOOKER PRECHECK precheck', result.stdout)
                self.assertEqual(self.checker_calls(), [])
                # The one read of the proof is the winner's ledger row.
                [read] = [c['args'][-1] for c in self.calls() if '--label=stage:ladder-75' in c['args']]
                self.assertIn('publish_status', read)
                self.assertNotIn('INFORMATION_SCHEMA', read)
        self.assertEqual(self.population_evidence(), [])

    def test_phase75_plan_prints_the_population_proof_and_the_lint_passes(self):
        result = self.run_phase75(PLAN='1')
        self.assertEqual(result.returncode, 0, result.stdout)
        out = result.stdout
        order = [out.index(text) for text in (
            'PLAN  POPULATION  require exactly one SUCCESS', "gs://<the winner", 'CURRENT_TIMESTAMP()',
            'breakdown_coverage', 'PLAN  POPULATION  wait until the local UTC clock',
            'scripts/number_check.py --config', '`test-pmax-project`.`region-eu`.INFORMATION_SCHEMA.JOBS',
            'stage IN (', 'PLAN  POPULATION  export', 'LOOKER PRECHECK precheck')]
        self.assertEqual(order, sorted(order))
        self.assertFalse(any(c['command'] in ('bq',) for c in self.calls()), self.calls())
        self.assertEqual(self.checker_calls(), [])
        plan = self.work / 'phase75-plan.out'
        plan.write_text(out)
        lint = subprocess.run([sys.executable, str(root / 'scripts/lint_plan_commands.py'), str(plan)],
                              capture_output=True, text=True, stdin=subprocess.DEVNULL)
        self.assertEqual(lint.returncode, 0, lint.stdout + lint.stderr)

    def test_phase68_creates_the_added_raw_tables_as_a_first_deploy_does(self):
        from pmax_pack.schema import RAW_TABLES
        result = self.run_phase('68-migration.sh', U11_FAULT='expired_lease')
        self.assertEqual(result.returncode, 0, result.stdout)
        from pmax_pack.schema import BREAKDOWN_COVERAGE, BREAKDOWN_TABLES
        creates = [c for c in self.calls() if c['command'] == 'bq_create']
        created = [c for c in creates if c['args'][0].startswith('test-pmax-project.pmax_raw.')]
        raw = [t for role, t in rollback_release.ADDED_TABLES if role == 'raw']
        self.assertEqual([c['args'][0] for c in created], [f'test-pmax-project.pmax_raw.{t}' for t in raw])
        # Then the swap's stand-ins: one expiring landing table per breakdown
        # table and the coverage, in the scratch dataset.
        stand_ins = creates[len(created):]
        self.assertEqual([c['args'][0].split('.')[1] for c in stand_ins],
                         ['pmax_parity_scratch'] * (len(BREAKDOWN_TABLES) + 1))
        for call, table in zip(stand_ins, (*BREAKDOWN_TABLES, BREAKDOWN_COVERAGE)):
            self.assertIn(f'_pmax_landing_{table}_', call['args'][0])
            self.assertIs(call['expires'], True)
        for call, table in zip(created, raw):
            spec = RAW_TABLES[table]
            self.assertEqual(call['schema'], [[f.name, f.field_type, f.mode] for f in spec.fields])
            self.assertEqual(call['partition'], spec.partition_field)
            self.assertEqual(call['clustering'], list(spec.clustering_fields) or None)
            self.assertIs(call['expires'], False)
        calls = self.calls()
        last_create = max(i for i, c in enumerate(calls) if c['command'] == 'bq_create')
        self.assertTrue(all(i > last_create for i, c in enumerate(calls) if c['command'] == 'bq_dry'))
        # A second launch finds the tables and creates nothing.
        self.log.write_text(''.join(json.dumps(c) + '\n' for c in created))
        again = self.run_phase('68-migration.sh', U11_FAULT='expired_lease')
        self.assertEqual(again.returncode, 0, again.stdout)
        self.assertEqual(len([c for c in self.calls() if c['command'] == 'bq_create'
                              and c['args'][0].startswith('test-pmax-project.pmax_raw.')]),
                         len(created))

    def test_phase68_relaunch_keeps_the_added_objects_it_made_and_recreates_the_stand_ins(self):
        first = self.run_phase('68-migration.sh', U11_FAULT='expired_lease')
        self.assertEqual(first.returncode, 0, first.stdout)
        sent = len(self.calls())
        again = self.run_phase('68-migration.sh', U11_FAULT='expired_lease')
        self.assertEqual(again.returncode, 0, again.stdout)
        added = [t for role, t in rollback_release.ADDED_TABLES if role != 'raw']
        self.assertEqual(sorted(re.findall(r'^KEEP  [^ .]+\.[^ .]+\.(\w+) \(exists with this layout\)$',
                                           again.stdout, re.M)), sorted(added))
        later = self.calls()[sent:]
        (ddl,) = [c['args'][-1] for c in later if c['command'] == 'bq' and 'CREATE ' in c['args'][-1]]
        self.assertEqual(sorted(re.findall(r'`[^`.]+\.[^`.]+\.(\w+)`', ddl)),
                         sorted(rollback_release.ANCHOR_REPORTING_DDL))
        # Each stand-in is dropped, then made again from the candidate's layout.
        moves = [(c['command'], c['args'][0]) for c in later if c['command'] in ('bq_delete', 'bq_create')]
        stand_ins = [ref for command, ref in moves if command == 'bq_delete']
        self.assertTrue(stand_ins)
        self.assertEqual(moves, [(command, ref) for ref in stand_ins for command in ('bq_delete', 'bq_create')])

    def test_phase68_stops_before_creating_anything_when_an_added_table_has_another_layout(self):
        from google.cloud import bigquery
        table = bigquery.Table('test-pmax-project.pmax_marts.mart_placement',
                               schema=[bigquery.SchemaField('date', 'DATE')])
        self.log.write_text(json.dumps({'command': 'bq_create', 'args': [table.reference.__str__()],
                                        'api': table.to_api_repr()}) + '\n')
        result = self.run_phase('68-migration.sh', U11_FAULT='expired_lease')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('phase 68: an added object exists with another layout: '
                      'test-pmax-project.pmax_marts.mart_placement (columns, partition, clustering differ)',
                      result.stdout)
        calls = self.calls()[1:]
        self.assertFalse([c for c in calls if c['command'] in ('bq_create', 'bq_delete', 'bq_dry')])
        self.assertFalse([c for c in calls if c['command'] == 'bq' and 'CREATE ' in c['args'][-1]])

    def test_phase68_without_an_added_table_fails_on_the_statement_that_reads_it(self):
        site = self.work / 'site'
        site.mkdir()
        (site / 'sitecustomize.py').write_text(
            'import os, sys\n'
            'if os.environ.get("U11_DROP_ADDED"):\n'
            f'    sys.path.insert(0, {str(root / "deploy/lib")!r})\n'
            '    import rollback_release\n'
            '    rollback_release.ADDED_TABLES = tuple(t for t in rollback_release.ADDED_TABLES\n'
            '                                          if t[1] != os.environ["U11_DROP_ADDED"])\n')
        result = self.run_phase('68-migration.sh', U11_FAULT='expired_lease', PYTHONPATH=str(site),
                                U11_DROP_ADDED='breakdown_coverage')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('Not found: Table test-pmax-project:pmax_raw.breakdown_coverage', result.stdout)
        self.assertFalse([c for c in self.calls() if c['command'] == 'bq_create'
                          and c['args'][0] == 'test-pmax-project.pmax_raw.breakdown_coverage'])

    def test_phase68_fixed_retired_view_inventory(self):
        result = self.run_phase('68-migration.sh', PLAN='1')
        self.assertEqual(result.returncode, 0, result.stdout)
        rendered = result.stdout.replace('\\', '')
        expected = {'v_asset_performance', 'v_campaign_truth', 'v_cohort_asset', 'v_cohort_asset_group',
                    'v_cohort_campaign', 'v_performance_asset', 'v_performance_asset_group', 'v_performance_campaign'}
        self.assertEqual(set(re.findall(r'DROP VIEW IF EXISTS `[^`.]+\.[^`.]+\.([^`]+)`', rendered)), expected)

    def test_phase68_incremental_clears_differing_options_before_relanding(self):
        self.set_storage('incremental')
        targets = self.seed_options()
        before_options = json.loads(self.state.read_text())
        result = self.run_phase('68-migration.sh')
        self.assertEqual(result.returncode, 0, result.stdout)
        options = json.loads(self.state.read_text())
        self.assertTrue(all(value is None for value in options.values()))
        alters = [c['args'][0] for c in self.calls() if c['command'] == 'retention_sql'
                  and c['args'][0].startswith('ALTER TABLE')]
        self.assertEqual(len(alters), 2)
        for table in targets:
            self.assertTrue(any(table in sql and '= NULL' in sql for sql in alters))
            self.assertIn(f'`{table}` SET OPTIONS (partition_expiration_days = NULL)', result.stdout)
        path = self.work / 'deployments' / self.env['PROJECT'] / f'migration-{self.RETENTION_KEY}.json'
        record = json.loads(path.read_text())
        self.assertEqual({r['table'] for r in record['original_inventory']}, set(targets))
        # The exact metadata snapshots drive the same expiration query in
        # both cases; no test branch skips expiration after clearing.
        import duckdb
        conn = duckdb.connect()
        conn.execute('CREATE TABLE chunk (click_day DATE, volume INTEGER)')
        conn.execute('CREATE TABLE options (expiration_days DOUBLE)')
        def reland_and_expire(days):
            conn.execute('DELETE FROM chunk')
            conn.execute('DELETE FROM options')
            conn.execute('INSERT INTO options VALUES (?)', [days])
            conn.execute("INSERT INTO chunk VALUES (DATE '2026-06-01', 7)")
            conn.execute("""DELETE FROM chunk USING options
                WHERE expiration_days IS NOT NULL
                  AND click_day < DATE '2026-09-18' - expiration_days * INTERVAL 1 DAY""")
            return conn.execute('SELECT COALESCE(SUM(volume), 0) FROM chunk').fetchone()[0]
        self.assertEqual(reland_and_expire(before_options[targets[0]]), 0)
        self.assertEqual(reland_and_expire(options[targets[0]]), 7)
        conn.close()
        self.log.write_text('')
        result = self.run_phase('68-migration.sh')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertFalse(any(c['command'] == 'retention_sql' and c['args'][0].startswith('ALTER TABLE')
                             for c in self.calls()))
        for table in targets:
            self.assertNotIn(f'`{table}` SET OPTIONS', result.stdout)

    def test_phase68_dry_run_error_stops_before_record(self):
        # A statement that does not validate stops the phase: no rebuild dry
        # run and no migration record follow it.
        result = self.run_phase('68-migration.sh', U11_FAULT='dry_invalid', PMAX_MIGRATION_DRY_WORKERS='1')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('injected dry-run validation error', result.stdout)
        self.assertEqual(sum(c['command'] == 'bq_dry' for c in self.calls()), 1)
        self.assertFalse(any(c['command'] == 'uv' and 'rebuild' in c['args'] for c in self.calls()))
        path = self.work / 'deployments' / self.env['PROJECT'] / f'migration-{self.RETENTION_KEY}.json'
        self.assertFalse(path.exists())

    def reporting_ddl(self):
        """The DDL steps phase 68 sends as one script (the added marts tables,
        then the named reporting list), rendered as phase 68 renders them."""
        from datetime import date, timedelta
        from types import SimpleNamespace
        from pmax_pack import cli
        from pmax_pack.runner import load_manifest, render
        config = load_config(self.env['CONFIG_LOCAL'])
        day = date.fromisoformat(self.env['RUN_DAY'])
        ctx = SimpleNamespace(as_of=day, run_id='migration-dry-run',
                              window_start=day - timedelta(days=config.reporting_window_days))
        import create_added_tables
        steps = create_added_tables.ddl_steps(load_manifest(cli._MANIFEST_PATH))
        self.assertEqual([s.name for s in steps if s.target_dataset == 'reporting'],
                         list(rollback_release.reporting_ddl_steps()))
        return steps, [render(s, config, ctx).strip() for s in steps]

    def test_phase68_dry_run_workers_are_checked_before_any_bq_call(self):
        for value in ('0', '33', 'two', '-1', '4 ', '1.5', '100'):
            with self.subTest(value=value):
                self.log.write_text('')
                result = self.run_phase('68-migration.sh', U11_FAULT='expired_lease',
                                        PMAX_MIGRATION_DRY_WORKERS=value)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('PMAX_MIGRATION_DRY_WORKERS must be a whole number from 1 to 32', result.stdout)
                self.assertFalse(any(c['command'] in ('bq', 'bq_client', 'bq_dry') for c in self.calls()))
        for value in ('1', '32', '08'):
            with self.subTest(value=value):
                self.log.write_text('')
                result = self.run_phase('68-migration.sh', U11_FAULT='expired_lease',
                                        PMAX_MIGRATION_DRY_WORKERS=value)
                self.assertEqual(result.returncode, 0, result.stdout)
                dry = [c['args'][0] for c in self.calls() if c['command'] == 'bq_dry']
                validated = re.findall(r'^VALIDATE  (.+)$', result.stdout, re.M)
                self.assertEqual(len(validated), len(dry))
                self.assertEqual(len(set(validated)), len(validated))

    def test_phase68_reporting_ddl_goes_as_one_script_job(self):
        from pmax_pack.statements import statements
        result = self.run_phase('68-migration.sh', U11_FAULT='expired_lease')
        self.assertEqual(result.returncode, 0, result.stdout)
        steps, rendered = self.reporting_ddl()
        self.assertEqual(len(steps), 22)
        queries = [c['args'] for c in self.calls() if c['command'] == 'bq']
        self.assertEqual(len(queries), 2)
        args, script = queries[1], queries[1][-1]
        self.assertEqual(statements(script), [part for sql in rendered for part in statements(sql)])
        for sql in rendered:
            self.assertIn(sql + ';\n', script)
        # Today's flags and labels, with the largest of the steps' caps.
        self.assertEqual(args[:-1], [
            '--headless=true', '--project_id=test-pmax-project', '--location=EU', 'query',
            '--use_legacy_sql=false',
            f'--maximum_bytes_billed={max(s.maximum_bytes_billed or 10737418240 for s in steps)}',
            '--label=app:pmax', '--label=env:prod', f"--label=run_id:ladder-68-{self.env['RUN_DAY']}",
            '--label=stage:ladder-68'])
        self.assertEqual(re.findall(r'^EXECUTE  (\S+)$', result.stdout, re.M), [s.name for s in steps])

    def test_phase68_reporting_ddl_failure_stops_before_the_sweep(self):
        wrap = self.work / 'wrap'
        wrap.mkdir()
        (wrap / 'bq').write_text(f'#!{sys.executable}\n' + r"""
import os, sys
if 'CREATE TABLE' in sys.argv[-1]:
    print('BigQuery error in query operation: injected DDL failure', file=sys.stderr); sys.exit(1)
os.execv(os.environ['U12_SHIM'], [os.environ['U12_SHIM'], *sys.argv[1:]])
""")
        (wrap / 'bq').chmod(0o755)
        values = {'PATH': f"{wrap}:{self.env['PATH']}", 'U12_SHIM': str(self.bin / 'bq'),
                  'U11_FAULT': 'expired_lease'}
        path = self.work / 'deployments' / self.env['PROJECT'] / f'migration-{self.RETENTION_KEY}.json'
        for storage in ('window', 'incremental'):
            with self.subTest(storage=storage):
                self.log.write_text('')
                if storage == 'incremental':
                    self.set_storage('incremental')
                    before = self.seed_options()
                    options = self.state.read_text()
                result = self.run_phase('68-migration.sh', **values)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertNotIn('VALIDATE  ', result.stdout)
                calls = self.calls()
                # Only the client that created the added tables and the one
                # that read the added objects before the DDL.
                self.assertEqual(sum(c['command'] == 'bq_client' for c in calls), 2)
                self.assertFalse(any(c['command'] in ('bq_dry', 'retention_sql') for c in calls))
                self.assertFalse(any(c['command'] == 'uv' and 'pmax-pack' in c['args'] for c in calls))
                self.assertFalse(path.exists())
                if storage == 'incremental':
                    self.assertTrue(before)
                    self.assertEqual(self.state.read_text(), options)

    def test_phase68_refuses_a_reporting_ddl_list_other_than_the_named_one(self):
        site = self.work / 'site'
        site.mkdir()
        (site / 'sitecustomize.py').write_text(
            'import os\n'
            'if os.environ.get("U12_REPORTING_DDL"):\n'
            '    import dataclasses\n'
            '    import pmax_pack.runner as runner\n'
            '    original = runner.load_manifest\n'
            '    def load_manifest(*args, **kwargs):\n'
            '        manifest = original(*args, **kwargs)\n'
            '        ddl = [s for s in manifest.steps if s.target_dataset == "reporting" and s.kind == "ddl"]\n'
            '        steps = [s for s in manifest.steps if s is not ddl[0]]\n'
            '        if os.environ["U12_REPORTING_DDL"] == "9":\n'
            '            steps = list(manifest.steps) + [dataclasses.replace(ddl[0], name="extra_reporting_ddl")]\n'
            '        return dataclasses.replace(manifest, steps=tuple(steps))\n'
            '    runner.load_manifest = load_manifest\n')
        for count in ('7', '9'):
            with self.subTest(count=count):
                self.log.write_text('')
                result = self.run_phase('68-migration.sh', U11_FAULT='expired_lease',
                                        PYTHONPATH=str(site), U12_REPORTING_DDL=count)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('migration requires the named reporting DDL steps', result.stdout)
                self.assertIn('missing: performance_campaign' if count == '7'
                              else 'not named: extra_reporting_ddl', result.stdout)
                queries = [c['args'][-1] for c in self.calls() if c['command'] == 'bq']
                self.assertEqual(len(queries), 1)
                self.assertNotIn('CREATE TABLE', queries[0])
                self.assertFalse(any(c['command'] in ('bq_client', 'bq_dry') for c in self.calls()))

    def test_phase68_plan_prints_eight_names_and_one_ddl_job(self):
        result = self.run_phase('68-migration.sh', PLAN='1')
        self.assertEqual(result.returncode, 0, result.stdout)
        steps, _ = self.reporting_ddl()
        lines = result.stdout.splitlines()
        names = [line[len('PLAN  '):] for line in lines if line[len('PLAN  '):] in {s.name for s in steps}]
        self.assertEqual(names, [s.name for s in steps])
        jobs = [i for i, line in enumerate(lines) if line.startswith('PLAN  bq ') and 'CREATE TABLE' in line]
        self.assertEqual(len(jobs), 1)
        first_validate = next(i for i, line in enumerate(lines) if line.startswith('PLAN  VALIDATE  '))
        self.assertLess(jobs[0], first_validate)
        self.assertFalse(any(c['command'] in ('bq', 'bq_client', 'bq_dry') for c in self.calls()))

    def test_phase68_incremental_sweep_failure_keeps_the_clearing_and_appends_nothing(self):
        self.set_storage('incremental')
        targets = self.seed_options()
        result = self.run_phase('68-migration.sh', U11_FAULT='dry_invalid')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('injected dry-run validation error', result.stdout)
        self.assertFalse(any(c['command'] == 'uv' and 'rebuild' in c['args'] for c in self.calls()))
        options = json.loads(self.state.read_text())
        self.assertTrue(all(options[table] is None for table in targets))
        path = self.work / 'deployments' / self.env['PROJECT'] / f'migration-{self.RETENTION_KEY}.json'
        record = json.loads(path.read_text())
        self.assertEqual({r['table'] for r in record['original_inventory']}, set(targets))
        self.assertNotIn('schema_attempts', record)

    def label_capture(self, rules):
        """Phase 80's label reads alone, on a case-local fake: each rule delays or
        spoils the describe of one resource. Returns the result and the timed reads."""
        folder = self.work / 'labels'
        bin_dir = folder / 'bin'
        bin_dir.mkdir(parents=True, exist_ok=True)
        # A read starts when the phase asks for it: the phase's own process
        # stamps the moment before it spawns the read, since a busy machine
        # may take longer to fork and start Python than a read lasts.
        fake = f'#!{sys.executable}\n' + r"""
import json, os, sys, time
args = sys.argv[1:]
start = float(os.environ['U11_LABEL_SPAWNED'])
target = next(a for a in reversed(args) if not a.startswith('-'))
rule = json.loads(os.environ['U11_LABEL_RULES']).get(target, {})
time.sleep(max(0.0, start + rule.get('delay', 0.2) - time.time()))
# `after` holds this answer until the read of another target has ended, however
# long a busy machine takes to start it; half a minute bounds the wait.
times, limit = os.environ['U11_LABEL_TIMES'], time.time() + 30
while 'after' in rule and time.time() < limit:
    if os.path.exists(times) and any(json.loads(x)['target'] == rule['after'] for x in open(times) if x.endswith('\n')):
        break
    time.sleep(0.02)
env = os.environ['U11_LABEL_ENV']
labels = {'app': 'pmax', 'env': 'other' if rule.get('answer') == 'mismatch' else env, 'keep': 'yes'}
code = 1 if rule.get('answer') == 'fail' else 0
if rule.get('answer') == 'locked':
    # The first `times` reads of this target find the credential store locked.
    count = os.path.join(os.path.dirname(os.environ['U11_LABEL_TIMES']), 'locked-' + target.replace('/', '_'))
    seen = int(open(count).read()) if os.path.exists(count) else 0
    open(count, 'w').write(str(seen + 1))
    if seen < rule['times']:
        code = 1
        print(rule.get('text', 'ERROR: (gcloud) database is locked'), file=sys.stderr)
if code == 1:
    pass
elif rule.get('answer') == 'undecodable':
    sys.stdout.buffer.write(b'\xff\xfe')
elif code == 0:
    print(json.dumps({'metadata': {'labels': labels}} if 'jobs' in args else {'labels': labels}))
with open(os.environ['U11_LABEL_TIMES'], 'a') as f:
    f.write(json.dumps({'target': target, 'start': start, 'end': time.time()}) + '\n')
sys.exit(code)
"""
        for tool in ('bq', 'gcloud'):
            (bin_dir / tool).write_text(fake)
            (bin_dir / tool).chmod(0o755)
        site = folder / 'site'
        site.mkdir(exist_ok=True)
        (site / 'sitecustomize.py').write_text(
            "import os, subprocess, time\n"
            "_run = subprocess.run\n"
            "def run(*args, **kwargs):\n"
            "    kwargs['env'] = {**(kwargs.get('env') or os.environ), 'U11_LABEL_SPAWNED': repr(time.time())}\n"
            "    return _run(*args, **kwargs)\n"
            "subprocess.run = run\n")
        phase = (root / 'deploy/phases/80-parity.sh').read_text()
        start = phase.index('RESOURCE_LABELS="$(')
        end = phase.index(')" || die "parity resource label capture failed"') + len(')" || die "parity resource label capture failed"')
        config = load_config(str(self.config))
        datasets = ','.join(dict.fromkeys(name for field, name in vars(config.datasets).items()
                                          if field not in {'ci_scratch', 'ci_scratch_bq'}))
        times = folder / 'times.jsonl'
        times.unlink(missing_ok=True)
        # The capture is cut out of the phase by its own text and run with the
        # lifted functions; the rest of phase 80 has its own cases.
        result = subprocess.run(
            ['bash', '-c', 'set -euo pipefail; source "$1"\n' + phase[start:end] + '\nprintf "%s\\n" "$RESOURCE_LABELS"\n',
             'bash', str(self.functions)],
            env={**self.env, 'PATH': f"{bin_dir}:{self.env['PATH']}", 'U11_LABEL_RULES': json.dumps(rules),
                 'PYTHONPATH': os.pathsep.join(filter(None, (str(site), self.env.get('PYTHONPATH')))),
                 'U11_LABEL_ENV': config.env, 'U11_LABEL_TIMES': str(times), 'DATASETS_CSV': datasets},
            text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
        reads = [json.loads(x) for x in times.read_text().splitlines()] if times.exists() else []
        return result, reads, datasets.split(','), config

    def test_phase80_reads_the_labels_at_once_and_records_them_as_before(self):
        result, reads, datasets, config = self.label_capture({})
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(len(reads), len(datasets) + 3)
        # The first read runs alone; every later one overlaps all the others.
        spans = sorted((r['start'], r['end']) for r in reads)[1:]
        self.assertLess(max(s for s, _ in spans), min(e for _, e in spans), spans)
        captured = json.loads(result.stdout.splitlines()[-1])
        expected = {'app': 'pmax', 'env': config.env, 'other_label_count': 1}
        self.assertEqual(captured['datasets'], {d: expected for d in datasets})
        self.assertEqual(captured['buckets'], {b: expected for b in (config.buckets.report_bucket, config.buckets.config_bucket)})
        self.assertEqual(captured['jobs'], {'pmax-pack-daily': expected})
        self.assertEqual(list(captured['datasets']), datasets)

    def test_phase80_a_failed_read_refuses_with_todays_message(self):
        config = load_config(str(self.config))
        for target, message in ((f'gs://{config.buckets.config_bucket}', 'resource label describe failed'),
                                ('pmax-pack-daily', 'resource label describe failed')):
            with self.subTest(target=target):
                result, _reads, _datasets, _config = self.label_capture({target: {'answer': 'fail'}})
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(message, result.stdout)
                self.assertIn('parity resource label capture failed', result.stdout)

    def test_phase80_the_earlier_resource_decides_the_message(self):
        config = load_config(str(self.config))
        # The first read runs alone; the second dataset is the earliest of the ones read at once.
        first = f"{config.deployment.project}:{list(dict.fromkeys(vars(config.datasets).values()))[1]}"
        bucket = f'gs://{config.buckets.report_bucket}'
        rules = {first: {'answer': 'mismatch', 'after': bucket}, bucket: {'answer': 'fail', 'delay': 0}}
        result, reads, _datasets, _config = self.label_capture(rules)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('resource labels do not match app=pmax and configured env', result.stdout)
        self.assertNotIn('resource label describe failed', result.stdout)
        ends = {r['target']: r['end'] for r in reads}
        self.assertLess(ends[bucket], ends[first])

    def test_phase80_a_locked_credential_store_is_read_again_at_most_twice(self):
        config = load_config(str(self.config))
        bucket = f'gs://{config.buckets.report_bucket}'
        for times, passes in ((2, True), (3, False)):
            with self.subTest(times=times):
                for old in (self.work / 'labels').glob('locked-*'):
                    old.unlink()
                result, reads, _datasets, _config = self.label_capture({bucket: {'answer': 'locked', 'times': times,
                                                                                 'delay': 0}})
                self.assertEqual(result.returncode == 0, passes, result.stdout)
                self.assertEqual(sum(r['target'] == bucket for r in reads), 3)
                if not passes:
                    self.assertIn('resource label describe failed: the local credential store of gcloud and bq '
                                  'stayed locked (database is locked) through three attempts', result.stdout)

    def test_phase80_a_lock_beside_another_error_is_that_error_and_never_read_again(self):
        config = load_config(str(self.config))
        bucket = f'gs://{config.buckets.report_bucket}'
        for text in ('WARNING: Could not load access token from cache: database is locked\n'
                     'ERROR: PERMISSION_DENIED: Permission denied for ' + bucket,
                     'ERROR: database is locked\nERROR: connection reset'):
            with self.subTest(text=text):
                for old in (self.work / 'labels').glob('locked-*'):
                    old.unlink()
                result, reads, _datasets, _config = self.label_capture(
                    {bucket: {'answer': 'locked', 'times': 1, 'delay': 0, 'text': text}})
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('resource label describe failed', result.stdout)
                self.assertNotIn('stayed locked', result.stdout)
                self.assertEqual(sum(r['target'] == bucket for r in reads), 1)

    def test_phase80_the_first_read_runs_alone(self):
        result, reads, datasets, config = self.label_capture({})
        self.assertEqual(result.returncode, 0, result.stdout)
        first = next(r for r in reads if r['target'].endswith(':' + datasets[0]))
        self.assertTrue(all(first['end'] <= r['start'] for r in reads if r is not first), reads)

    def test_phase80_a_later_read_that_raises_leaves_the_earlier_message(self):
        config = load_config(str(self.config))
        first = f"{config.deployment.project}:{next(iter(dict.fromkeys(vars(config.datasets).values())))}"
        # The job's answer cannot be decoded, so its read raises in the capture.
        result, _reads, _datasets, _config = self.label_capture(
            {first: {'answer': 'mismatch'}, 'pmax-pack-daily': {'answer': 'undecodable', 'delay': 0}})
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('resource labels do not match app=pmax and configured env', result.stdout)
        self.assertNotIn('UnicodeDecodeError', result.stdout)

    JOB_IMAGE = 'europe-west1-docker.pkg.dev/test-pmax-project/pmax-pack/pmax-pack@sha256:' + 'e' * 64
    # The volume-source key comes through a name, so the scrub gate sees no key/value pair.
    VOLUME_SOURCE = 'secret'

    def job_state(self):
        """The whole state phase 50's deploy leaves, as a describe returns it."""
        return {
            'metadata': {'name': 'pmax-pack-daily', 'generation': 4, 'labels': {
                'app': 'pmax', 'env': 'prod', 'cloud.googleapis.com/location': 'europe-west1'}},
            'status': {'observedGeneration': 4, 'conditions': [
                {'type': 'Ready', 'status': 'True'}, {'type': 'Completed', 'status': 'False'}]},
            'spec': {'template': {'spec': {'taskCount': 1, 'template': {'spec': {
                'maxRetries': 0, 'timeoutSeconds': '3600',
                'serviceAccountName': 'pmax-runtime@test-pmax-project.iam.gserviceaccount.com',
                'containers': [{
                    'image': self.JOB_IMAGE, 'args': ['run'],
                    'env': [{'name': name, 'value': value} for name, value in (
                        ('PMAX_CONFIG', 'gs://test-config-bucket/test.yaml'),
                        ('PMAX_REPORT_BUCKET', 'test-report-bucket'), ('PMAX_IMAGE_DIGEST', self.JOB_IMAGE),
                        ('GOOGLE_ADS_CONFIGURATION_FILE_PATH', '/secrets/google-ads.yaml'),
                        ('OTEL_SDK_DISABLED', 'true'))],
                    'resources': {'limits': {'cpu': '1000m', 'memory': '2Gi'}},
                    'volumeMounts': [{'name': 'vol-1', 'mountPath': '/secrets'}]}],
                'volumes': [{'name': 'vol-1', self.VOLUME_SOURCE: {'secretName': 'pmax-google-ads',
                                                         'items': [{'key': '7', 'path': 'google-ads.yaml'}]}}],
            }}}}},
        }

    KEEP = object()

    def phase50_case(self, before, after=None, verbatim=False, **values):
        """Phase 50 on a reused image against a case-local Cloud Run fake. A deploy
        leaves `after` (by default the full state) as the job's description, with
        what gcloud keeps from the job before: the labels --labels does not name
        and a command unless --command= resets it. `verbatim` leaves `after` as
        given; `before=KEEP` runs on the job the last case left."""
        folder = self.work / 'job'
        bin_dir = folder / 'bin'
        bin_dir.mkdir(parents=True, exist_ok=True)
        state = folder / 'job.json'
        if before is None:
            state.unlink(missing_ok=True)
        elif before is not self.KEEP:
            state.write_text(json.dumps(before))
        (folder / 'after.json').write_text(json.dumps(self.job_state() if after is None else after))
        (folder / 'calls.jsonl').write_text('')
        (bin_dir / 'gcloud').write_text(f'#!{sys.executable}\n' + r"""
import json, os, shutil, sys
args = sys.argv[1:]
folder = os.environ['U11_JOB_FOLDER']
with open(os.path.join(folder, 'calls.jsonl'), 'a') as f:
    f.write(json.dumps(args) + '\n')
state = os.path.join(folder, 'job.json')
if args[:3] == ['artifacts', 'repositories', 'describe']:
    print('pmax-pack')
elif args[:4] == ['artifacts', 'docker', 'images', 'describe']:
    print(args[4].split('@', 1)[1])
elif args[:3] == ['run', 'jobs', 'describe'] and '--format=json' in args:
    if not os.path.exists(state):
        print('ERROR: (gcloud.run.jobs.describe) Job [pmax-pack-daily] could not be found.', file=sys.stderr); sys.exit(1)
    print(open(state).read())
elif args[:3] == ['run', 'jobs', 'describe'] and any(a.startswith('--format=value(') for a in args):
    # The image read of a launch that settles the continuation's marks: the
    # image the job runs as it stands.
    job = json.load(open(state))
    print(job['spec']['template']['spec']['template']['spec']['containers'][0]['image'])
elif args[:3] == ['run', 'jobs', 'deploy'] and os.environ.get('U11_JOB_VERBATIM') == '1':
    shutil.copyfile(os.path.join(folder, 'after.json'), state)
elif args[:3] == ['run', 'jobs', 'deploy']:
    after = json.load(open(os.path.join(folder, 'after.json')))
    before = json.load(open(state)) if os.path.exists(state) else None
    before = before if isinstance(before, dict) else {}
    def first_container(job):
        try:
            return job['spec']['template']['spec']['template']['spec']['containers'][0]
        except (KeyError, IndexError, TypeError):
            return {}
    old_labels = (before.get('metadata') or {}).get('labels')
    flag_labels = dict(item.split('=', 1) for a in args if a.startswith('--labels=')
                       for item in a.split('=', 1)[1].split(',') if '=' in item)
    after['metadata']['labels'] = {**(old_labels if isinstance(old_labels, dict) else {}),
                                   **after['metadata']['labels'], **flag_labels}
    commands = [a.split('=', 1)[1] for a in args if a.startswith('--command=')]
    container = first_container(after)
    if commands and commands[-1]:
        container['command'] = commands[-1].split(',')
    elif commands:
        container.pop('command', None)
    elif first_container(before).get('command'):
        container['command'] = first_container(before)['command']
    with open(state, 'w') as f:
        json.dump(after, f)
else:
    print('unexpected gcloud call: ' + ' '.join(args), file=sys.stderr); sys.exit(2)
""")
        (bin_dir / 'gcloud').chmod(0o755)
        result = self.run_phase('50-build-deploy.sh', PATH=f"{bin_dir}:{self.env['PATH']}",
                                U11_JOB_FOLDER=str(folder), U11_JOB_VERBATIM='1' if verbatim else '0',
                                PMAX_IMAGE_REF=self.JOB_IMAGE, UPGRADE='0',
                                PMAX_ENV='prod', SECRET_VERSION='7', LADDER_PREPARED='0',
                                REPORT_BUCKET='test-report-bucket',
                                RUNTIME_SA='pmax-runtime@test-pmax-project.iam.gserviceaccount.com', **values)
        calls = [json.loads(x) for x in (folder / 'calls.jsonl').read_text().splitlines()]
        deploys = [c for c in calls if c[:3] == ['run', 'jobs', 'deploy']]
        return result, deploys, calls

    def changed_jobs(self):
        """One copy of the full state per compared value, each changed alone."""
        def task(job): return job['spec']['template']['spec']['template']['spec']
        def container(job): return task(job)['containers'][0]
        changes = {
            'image': lambda job: container(job).update(image=self.JOB_IMAGE[:-1] + 'f'),
            'service account': lambda job: task(job).update(serviceAccountName='other@test-pmax-project.iam.gserviceaccount.com'),
            'task count': lambda job: job['spec']['template']['spec'].update(taskCount=2),
            'retries': lambda job: task(job).update(maxRetries=3),
            'timeout': lambda job: task(job).update(timeoutSeconds='21600'),
            'memory': lambda job: container(job)['resources']['limits'].update(memory='4Gi'),
            'arguments': lambda job: container(job).update(args=['run', '--dry-run']),
            'command': lambda job: container(job).update(command=['/bin/sh']),
            'environment value': lambda job: container(job)['env'][1].update(value='other-bucket'),
            'environment reference': lambda job: container(job)['env'][4].update(valueFrom={'secretKeyRef': {}}),
            'secret version': lambda job: task(job)['volumes'][0]['secret']['items'][0].update(key='6'),
            'mount path': lambda job: container(job)['volumeMounts'][0].update(mountPath='/other'),
            'label env': lambda job: job['metadata']['labels'].update(env='verify'),
            'missing retries': lambda job: task(job).pop('maxRetries'),
            'missing memory': lambda job: container(job)['resources'].pop('limits'),
            'extra variable': lambda job: container(job)['env'].append({'name': 'EXTRA', 'value': '1'}),
            'extra volume': lambda job: task(job)['volumes'].append({'name': 'scratch', 'emptyDir': {}}),
            'extra mount': lambda job: container(job)['volumeMounts'].append({'name': 'vol-1', 'mountPath': '/more'}),
            'label app': lambda job: job['metadata']['labels'].update(app='other'),
            'not ready': lambda job: job['status']['conditions'][0].update(status='False'),
            'no ready condition': lambda job: job['status'].pop('conditions'),
            'ready and not ready': lambda job: job['status']['conditions'].append({'type': 'Ready', 'status': 'False'}),
            'older generation': lambda job: job['status'].update(observedGeneration=3),
            'no generations': lambda job: (job['metadata'].pop('generation'), job['status'].pop('observedGeneration')),
            'null generations': lambda job: (job['metadata'].update(generation=None),
                                             job['status'].update(observedGeneration=None)),
            'zero generations': lambda job: (job['metadata'].update(generation=0),
                                             job['status'].update(observedGeneration=0)),
            'default mode': lambda job: task(job)['volumes'][0]['secret'].update(defaultMode=256),
            'item mode': lambda job: task(job)['volumes'][0]['secret']['items'][0].update(mode=256),
            'null mode': lambda job: task(job)['volumes'][0]['secret'].update(defaultMode=None),
            'sub path': lambda job: container(job)['volumeMounts'][0].update(subPath='google-ads.yaml'),
            'breakglass': lambda job: job['metadata'].setdefault('annotations', {}).update(
                {'run.googleapis.com/binary-authorization-breakglass': 'debug'}),
            'null limits': lambda job: container(job)['resources'].update(limits=None),
            'secret alias': lambda job: job['spec']['template'].setdefault('metadata', {}).setdefault(
                'annotations', {}).update({'run.googleapis.com/secrets': 'pmax-google-ads:projects/999/secrets/other'}),
        }
        for name, change in changes.items():
            job = self.job_state()
            change(job)
            yield name, job

    def malformed_jobs(self):
        """Values of the wrong shape, each alone, that a lookup could read as absent."""
        def container(job): return job['spec']['template']['spec']['template']['spec']['containers'][0]
        changes = {
            'command false': lambda job: container(job).update(command=False),
            'command object': lambda job: container(job).update(command={}),
            'command null': lambda job: container(job).update(command=None),
            'annotations list': lambda job: job['metadata'].update(annotations=[]),
            'annotation null': lambda job: job['metadata'].update(annotations={'team': None}),
            'label null': lambda job: job['metadata']['labels'].update(team=None),
            'empty sub path': lambda job: container(job)['volumeMounts'][0].update(subPath=''),
        }
        for name, change in changes.items():
            job = self.job_state()
            change(job)
            yield name, job

    def test_phase50_a_malformed_value_is_a_difference_and_the_read_back_refuses_it(self):
        clean = self.job_state()
        for name, job in self.malformed_jobs():
            with self.subTest(change=name, check='comparison'):
                result, deploys, _calls = self.phase50_case(job, after=clean, verbatim=True)
                self.assertEqual((result.returncode, len(deploys)), (0, 1), result.stdout)
                self.assertIn('job state differs (', result.stdout)
                self.assertNotIn('Traceback', result.stdout)
            with self.subTest(change=name, check='read-back'):
                result, deploys, _calls = self.phase50_case(dict(self.changed_jobs())['image'], after=job,
                                                            verbatim=True)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertEqual(len(deploys), 1)
                self.assertIn('job read-back', result.stdout)
                self.assertNotIn('Traceback', result.stdout)
        # A cleared override reads back as an empty list, and that matches.
        job = self.job_state()
        job['spec']['template']['spec']['template']['spec']['containers'][0]['command'] = []
        result, deploys, _calls = self.phase50_case(job)
        self.assertEqual((result.returncode, deploys), (0, []), result.stdout)

    def test_phase50_a_matching_job_is_not_deployed_but_bound_and_checked(self):
        result, deploys, calls = self.phase50_case(self.job_state())
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(deploys, [])
        self.assertIn('job state matches, not written: run jobs deploy', result.stdout)
        self.assertEqual(len([c for c in calls if c[:3] == ['run', 'jobs', 'describe']]), 1)
        continuation = json.loads((self.work / 'deployments' / self.env['PROJECT'] / 'ladder-continuation.json').read_text())
        self.assertIn(self.JOB_IMAGE, json.dumps(continuation))
        # Another label beside app and env is no difference: --labels could not
        # remove it. Nor are the file modes written out at their defaults.
        job = self.job_state()
        job['metadata']['labels']['run.googleapis.com/lastUpdatedTime'] = 'x'
        job['metadata']['labels']['team'] = 'ads'
        source = job['spec']['template']['spec']['template']['spec']['volumes'][0]['secret']
        source['defaultMode'] = 0o444
        source['items'][0]['mode'] = 0
        result, deploys, _calls = self.phase50_case(job)
        self.assertEqual((result.returncode, deploys), (0, []), result.stdout)

    def test_phase50_marks_the_deploy_of_an_upgrade_once_the_job_runs_the_candidate(self):
        from datetime import datetime, timezone
        # An upgrade generation bound to the candidate, as phase 25 leaves it.
        records = self.work / 'deployments' / self.env['PROJECT']
        records.mkdir(parents=True, exist_ok=True)
        key = 'sha256-' + 'e' * 64
        baseline = f"observation-before-{key}-{'f' * 32}-pass1.json"
        (records / baseline).write_text('[]')
        # Phase 50 built the candidate from this product tree in an earlier launch.
        (records / f'image-build-{key}.json').write_text(json.dumps({
            'image': self.JOB_IMAGE, 'product_tree': 'd' * 40, 'repository_head_commit': 'a' * 40,
            'built_at': '2026-09-18T00:00:00+00:00', 'clean_inputs': BUILD_INPUTS}))
        state_path = records / 'ladder-continuation.json'
        # Started now: an upgrade holds the image PMAX_IMAGE_REF names to the
        # generation's seven days.
        state_path.write_text(json.dumps({
            'version': 1, 'project': self.env['PROJECT'], 'region': self.env['REGION'], 'generation': 'f' * 32,
            'pass_number': 1, 'image_ref': self.JOB_IMAGE, 'upgrade': True, 'baselines': {'1': baseline},
            'repository_head_commit': 'a' * 40, 'product_tree': 'd' * 40,
            'started_at': datetime.now(timezone.utc).isoformat()}))
        def mark():
            return json.loads(state_path.read_text()).get('deploy_mark')
        # Phase 00 of an upgrade found the Job.
        upgrade = dict(LADDER_LAUNCH_ORIGIN='1', LADDER_LAUNCH_JOB_EXISTS='1', LADDER_LAUNCH_JOB_IMAGE='')
        # The branch that finds the job equal and skips the deploy sets the mark.
        result, deploys, _calls = self.phase50_case(self.job_state(), **upgrade)
        self.assertEqual((result.returncode, deploys), (0, []), result.stdout)
        self.assertEqual(mark(), {'state': 'deployed', 'image': self.JOB_IMAGE, 'previous': None})
        # A deploy over another image marks it pending with that image, then deployed.
        older = dict(self.changed_jobs())['image']
        older_image = older['spec']['template']['spec']['template']['spec']['containers'][0]['image']
        state_path.write_text(json.dumps({k: v for k, v in json.loads(state_path.read_text()).items()
                                          if k != 'deploy_mark'}))
        result, deploys, _calls = self.phase50_case(older, **upgrade)
        self.assertEqual((result.returncode, len(deploys)), (0, 1), result.stdout)
        self.assertEqual(mark(), {'state': 'deployed', 'image': self.JOB_IMAGE, 'previous': older_image})
        # A read-back that finds the job on another image leaves it pending.
        result, deploys, _calls = self.phase50_case(older, after=older, verbatim=True, **upgrade)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("job read-back: the job does not run the candidate's image", result.stdout)
        self.assertEqual(mark(), {'state': 'pending', 'image': self.JOB_IMAGE, 'previous': older_image})

    def test_phase50_a_null_value_is_a_shape_difference_and_no_traceback(self):
        result, deploys, _calls = self.phase50_case(dict(self.changed_jobs())['null limits'])
        self.assertEqual((result.returncode, len(deploys)), (0, 1), result.stdout)
        self.assertIn('job state differs (shape); deploying', result.stdout)
        self.assertNotIn('Traceback', result.stdout)

    def test_phase50_the_job_a_deploy_leaves_matches_on_the_next_pass(self):
        for name, job in self.changed_jobs():
            with self.subTest(change=name):
                result, deploys, _calls = self.phase50_case(job)
                self.assertEqual((result.returncode, len(deploys)), (0, 1), result.stdout)
                self.assertIn('--command=', deploys[0])
                result, deploys, _calls = self.phase50_case(self.KEEP)
                self.assertEqual((result.returncode, deploys), (0, []), result.stdout)
                self.assertIn('job state matches, not written', result.stdout)

    def test_phase50_the_read_back_refuses_what_the_deploy_must_have_removed(self):
        changed = dict(self.changed_jobs())
        for name in ('command', 'default mode', 'item mode', 'sub path', 'breakglass'):
            with self.subTest(left=name):
                result, deploys, _calls = self.phase50_case(changed['image'], after=changed[name], verbatim=True)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertEqual(len(deploys), 1)
                self.assertIn('job read-back', result.stdout)

    def test_phase50_each_compared_value_changed_alone_deploys(self):
        for name, job in self.changed_jobs():
            with self.subTest(change=name):
                result, deploys, calls = self.phase50_case(job)
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertEqual(len(deploys), 1, result.stdout)
                self.assertIn('job state differs (', result.stdout)
                self.assertNotIn('other-bucket', result.stdout)
                describes = [i for i, c in enumerate(calls) if c[:3] == ['run', 'jobs', 'describe']]
                deploy = calls.index(deploys[0])
                self.assertEqual(len(describes), 2)
                self.assertTrue(describes[0] < deploy < describes[1])
        for name, before in (('absent', None), ('unreadable', 'not a job')):
            with self.subTest(change=name):
                result, deploys, _calls = self.phase50_case(before)
                self.assertEqual((result.returncode, len(deploys)), (0, 1), result.stdout)

    def test_phase50_repairs_an_extra_volume_and_still_refuses_a_bad_read_back(self):
        changed = dict(self.changed_jobs())
        job = changed['extra volume']
        result, deploys, _calls = self.phase50_case(job)
        self.assertEqual((result.returncode, len(deploys)), (0, 1), result.stdout)
        # A job still wrong after its deploy is refused by today's read-back.
        result, deploys, _calls = self.phase50_case(job, after=changed['secret version'])
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertEqual(len(deploys), 1)
        self.assertIn('job read-back', result.stdout)

    P20_DATASETS = ['pmax_raw', 'pmax_marts', 'pmax_ops', 'pmax_marts_verify', 'pmax_reporting', 'pmax_reporting_verify']
    P20_BUCKETS = ['gs://test-report-bucket', 'gs://test-config-bucket', 'gs://test-pmax-project_cloudbuild']

    def phase20_state(self):
        """Datasets and buckets that already hold every value phase 20 writes."""
        labels = {'app': 'pmax', 'env': 'prod', 'team': 'ads'}
        datasets = {f'test-pmax-project:{d}': {'labels': dict(labels)} for d in self.P20_DATASETS}
        for name in ('pmax_marts_verify', 'pmax_reporting_verify'):
            datasets[f'test-pmax-project:{name}']['defaultTableExpirationMs'] = '604800000'
        buckets = {b: {'labels': dict(labels), 'public_access_prevention': 'enforced'} for b in self.P20_BUCKETS}
        buckets['gs://test-report-bucket']['lifecycle_config'] = json.loads((root / 'deploy/lifecycle.json').read_text())
        return {'datasets': datasets, 'buckets': buckets}

    def phase20_case(self, state, rules=None, phase='20-datasets-buckets.sh', **values):
        """Phase 20 on a case-local fake of bq and gcloud storage buckets. A rule
        delays one read or answers it refused, failed, unreadable or not found."""
        folder = self.work / 'p20'
        bin_dir = folder / 'bin'
        bin_dir.mkdir(parents=True, exist_ok=True)
        (folder / 'state.json').write_text(json.dumps(state))
        (folder / 'calls.jsonl').write_text('')
        fake = f'#!{sys.executable}\n' + r"""
import fcntl, json, os, sys, time
from pathlib import Path
tool, args = Path(sys.argv[0]).name, sys.argv[1:]
folder = Path(os.environ['U11_P20'])
words = [a for a in args if not a.startswith('-')]
target = words[-1]
start = time.monotonic()
rule = json.loads(os.environ.get('U11_P20_RULES', '{}')).get(target, {}) if ('show' in words or 'describe' in words) else {}
time.sleep(rule.get('delay', 0))
out, err, code = '', '', 0
with open(folder / 'state.lock', 'w') as lock:
    fcntl.flock(lock, fcntl.LOCK_EX)
    state = json.loads((folder / 'state.json').read_text())
    kind = 'datasets' if tool == 'bq' else 'buckets'
    found = state[kind].get(target)
    answer = rule.get('answer')
    if answer == 'refused':
        err, code = 'ERROR: PERMISSION_DENIED: Permission denied for ' + target, 1
    elif answer == 'error':
        err, code = 'ERROR: connection reset', 1
    elif answer == 'locked' and rule['times'] > int((folder / ('locked-' + target.replace('/', '_'))).read_text()
                                                    if (folder / ('locked-' + target.replace('/', '_'))).exists() else 0):
        seen = folder / ('locked-' + target.replace('/', '_'))
        seen.write_text(str(int(seen.read_text()) + 1 if seen.exists() else 1))
        err, code = rule.get('text', 'ERROR: (gcloud.storage.buckets.describe) database is locked'), 1
    elif answer in ('leak failed', 'leak refused'):
        # A failed read whose standard output still carries access entries.
        out = json.dumps({'access': [{'role': 'OWNER', 'userByEmail': rule['member']}]})
        err = 'ERROR: connection reset' if answer == 'leak failed' else 'ERROR: PERMISSION_DENIED: denied'
        code = 1
    elif answer == 'unreadable':
        out = 'not json'
    elif 'show' in words or 'describe' in words:
        if found is None:
            if tool == 'bq':
                out, code = 'BigQuery error in show operation: Not found: Dataset ' + target, 2
            else:
                err, code = 'ERROR: (gcloud.storage.buckets.describe) ' + target + ' not found: 404.', 1
        else:
            out = json.dumps(found)
    elif 'mk' in words or 'create' in words:
        state[kind][target] = {'labels': {}}
        if '--public-access-prevention' in args:
            state[kind][target]['public_access_prevention'] = 'enforced'
    else:
        entry = state[kind].setdefault(target, {'labels': {}})
        for arg in args:
            if arg.startswith('--set_label='):
                key, value = arg.split('=', 1)[1].split(':', 1)
                entry['labels'][key] = value
            elif arg.startswith('--default_table_expiration='):
                entry['defaultTableExpirationMs'] = str(int(arg.split('=', 1)[1]) * 1000)
            elif arg.startswith('--update-labels='):
                entry['labels'].update(item.split('=', 1) for item in arg.split('=', 1)[1].split(','))
            elif arg.startswith('--lifecycle-file='):
                entry['lifecycle_config'] = json.loads(Path(arg.split('=', 1)[1]).read_text())
            elif arg == '--public-access-prevention':
                entry['public_access_prevention'] = 'enforced'
    (folder / 'state.json').write_text(json.dumps(state))
    with open(folder / 'calls.jsonl', 'a') as f:
        f.write(json.dumps({'tool': tool, 'args': args, 'start': start, 'end': time.monotonic()}) + '\n')
sys.stdout.write(out + ('\n' if out else '')); sys.stderr.write(err + ('\n' if err else '')); sys.exit(code)
"""
        for tool in ('bq', 'gcloud'):
            (bin_dir / tool).write_text(fake)
            (bin_dir / tool).chmod(0o755)
        env = {'PATH': f"{bin_dir}:{self.env['PATH']}", 'U11_P20': str(folder),
               'U11_P20_RULES': json.dumps(rules or {}), 'ROOT': str(root), 'BIGQUERY_LOCATION': 'EU',
               'DATASETS_CSV': ','.join(self.P20_DATASETS), 'DATASET_VERIFY': 'pmax_marts_verify',
               'DATASET_REPORTING_VERIFY': 'pmax_reporting_verify', 'REPORT_BUCKET': 'test-report-bucket',
               'CONFIG_BUCKET': 'test-config-bucket', 'PMAX_ENV': 'prod', 'PMAX_CONFIRMED_PHASES': ''}
        env.update(values)
        result = self.run_phase(phase, **env)
        calls = [json.loads(x) for x in (folder / 'calls.jsonl').read_text().splitlines()]
        return result, calls

    @staticmethod
    def p20_writes(calls):
        return [(c['tool'], next(w for w in ('mk', 'update', 'create') if w in c['args']),
                 [a for a in c['args'] if not a.startswith('-')][-1],
                 [a for a in c['args'] if a.startswith(('--set_label', '--default_table', '--update-labels',
                                                        '--lifecycle-file', '--public-access'))])
                for c in calls if any(w in c['args'] for w in ('mk', 'update', 'create'))]

    def test_phase20_unchanged_resources_are_read_at_once_and_not_written(self):
        result, calls = self.phase20_case(self.phase20_state())
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(self.p20_writes(calls), [])
        skipped = [x for x in result.stdout.splitlines() if 'present, not written: ' in x]
        self.assertEqual(len(skipped), len(self.P20_DATASETS) + 2 + 3 + 2, result.stdout)
        reads = [c for c in calls if '--format=json' in c['args']]
        self.assertEqual(len(reads), len(calls))
        self.assertEqual(len(reads), len(self.P20_DATASETS) + 3)

    def test_phase20_each_value_changed_alone_makes_exactly_todays_write(self):
        lifecycle = str(root / 'deploy/lifecycle.json')
        cases = {
            'dataset label': (('datasets', 'test-pmax-project:pmax_ops', lambda e: e['labels'].update(env='verify')),
                              [('bq', 'update', 'test-pmax-project:pmax_ops', ['--set_label=app:pmax', '--set_label=env:prod'])]),
            'verify expiration': (('datasets', 'test-pmax-project:pmax_reporting_verify', lambda e: e.pop('defaultTableExpirationMs')),
                                  [('bq', 'update', 'test-pmax-project:pmax_reporting_verify', ['--default_table_expiration=604800'])]),
            'bucket label': (('buckets', 'gs://test-config-bucket', lambda e: e['labels'].pop('app')),
                             [('gcloud', 'update', 'gs://test-config-bucket', ['--update-labels=app=pmax,env=prod'])]),
            'build guard': (('buckets', 'gs://test-pmax-project_cloudbuild', lambda e: e.update(public_access_prevention='inherited')),
                            [('gcloud', 'update', 'gs://test-pmax-project_cloudbuild', ['--public-access-prevention'])]),
            'report rule': (('buckets', 'gs://test-report-bucket', lambda e: e['lifecycle_config']['rule'].pop()),
                            [('gcloud', 'update', 'gs://test-report-bucket', [f'--lifecycle-file={lifecycle}', '--public-access-prevention'])]),
            'report guard': (('buckets', 'gs://test-report-bucket', lambda e: e.pop('public_access_prevention')),
                             [('gcloud', 'update', 'gs://test-report-bucket', [f'--lifecycle-file={lifecycle}', '--public-access-prevention'])]),
        }
        for name, ((kind, key, change), expected) in cases.items():
            with self.subTest(change=name):
                state = self.phase20_state()
                change(state[kind][key])
                result, calls = self.phase20_case(state)
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertEqual(self.p20_writes(calls), expected)

    def test_phase20_a_locked_credential_store_is_read_again_at_most_twice(self):
        for times, passes in ((2, True), (3, False)):
            with self.subTest(times=times):
                for old in (self.work / 'p20').glob('locked-*'):
                    old.unlink()
                result, calls = self.phase20_case(self.phase20_state(), {
                    'gs://test-config-bucket': {'answer': 'locked', 'times': times}})
                self.assertEqual(result.returncode == 0, passes, result.stdout)
                reads = [c for c in calls if c['args'][-1:] == ['--quiet'] and 'gs://test-config-bucket' in c['args']
                         and 'describe' in c['args']]
                self.assertEqual(len(reads), 3)
                if not passes:
                    self.assertIn('could not read bucket test-config-bucket: the local credential store of gcloud '
                                  'and bq stayed locked (database is locked) through three attempts', result.stdout)

    def p20_bucket_reads(self, calls):
        return [c for c in calls if 'gs://test-config-bucket' in c['args'] and 'describe' in c['args']]

    def test_phase20_a_lock_beside_another_error_is_that_error_and_never_read_again(self):
        for text, message in (
                ('WARNING: Could not load access token from cache: database is locked\n'
                 'ERROR: PERMISSION_DENIED: Permission denied for gs://test-config-bucket', 'the read was refused'),
                ('ERROR: database is locked\nERROR: connection reset', 'the read failed')):
            with self.subTest(text=text):
                for old in (self.work / 'p20').glob('locked-*'):
                    old.unlink()
                result, calls = self.phase20_case(self.phase20_state(), {
                    'gs://test-config-bucket': {'answer': 'locked', 'times': 1, 'text': text}})
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('could not read bucket test-config-bucket: ' + message, result.stdout)
                self.assertEqual(len(self.p20_bucket_reads(calls)), 1)

    def test_phase20_three_locked_reads_naming_404_stop_before_any_absent_judgment(self):
        state = self.phase20_state()
        del state['buckets']['gs://test-config-bucket']
        result, calls = self.phase20_case(state, {
            'gs://test-config-bucket': {'answer': 'locked', 'times': 3,
                                        'text': 'ERROR: database is locked (token cache test-404)'}})
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('stayed locked (database is locked) through three attempts', result.stdout)
        self.assertEqual(len(self.p20_bucket_reads(calls)), 3)
        self.assertEqual(self.p20_writes(calls), [])

    def test_phase20_the_first_read_runs_alone(self):
        result, calls = self.phase20_case(self.phase20_state(), {
            'test-pmax-project:pmax_raw': {'delay': 0.5}})
        self.assertEqual(result.returncode, 0, result.stdout)
        reads = [c for c in calls if 'show' in c['args'] or 'describe' in c['args']]
        first = next(c for c in reads if c['args'][-1] == 'test-pmax-project:pmax_raw')
        self.assertTrue(all(first['end'] <= c['start'] for c in reads if c is not first))

    def test_phase20_one_expiration_value_drives_the_comparison_and_the_write(self):
        # Another value in the one place that holds it: a dataset at the old
        # value is now a difference, and the write sets the new value.
        source = (root / 'deploy/phases/20-datasets-buckets.sh').read_text()
        self.assertEqual(source.count('VERIFY_TABLE_EXPIRATION_SECONDS=604800\n'), 1)
        self.assertNotIn('604800000', source)
        variant = self.work / 'phase20-two-weeks.sh'
        variant.write_text(source.replace('VERIFY_TABLE_EXPIRATION_SECONDS=604800\n',
                                          'VERIFY_TABLE_EXPIRATION_SECONDS=1209600\n'))
        result, calls = self.phase20_case(self.phase20_state(), phase=str(variant))
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(self.p20_writes(calls), [
            ('bq', 'update', f'test-pmax-project:{name}', ['--default_table_expiration=1209600'])
            for name in ('pmax_marts_verify', 'pmax_reporting_verify')])
        state = self.phase20_state()
        for name in ('pmax_marts_verify', 'pmax_reporting_verify'):
            state['datasets'][f'test-pmax-project:{name}']['defaultTableExpirationMs'] = '1209600000'
        result, calls = self.phase20_case(state, phase=str(variant))
        self.assertEqual((result.returncode, self.p20_writes(calls)), (0, []), result.stdout)

    def test_phase20_an_unreadable_answer_is_written(self):
        result, calls = self.phase20_case(self.phase20_state(), {
            'test-pmax-project:pmax_marts_verify': {'answer': 'unreadable'},
            'gs://test-pmax-project_cloudbuild': {'answer': 'unreadable'}})
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(self.p20_writes(calls), [
            ('bq', 'update', 'test-pmax-project:pmax_marts_verify', ['--set_label=app:pmax', '--set_label=env:prod']),
            ('bq', 'update', 'test-pmax-project:pmax_marts_verify', ['--default_table_expiration=604800']),
            ('gcloud', 'update', 'gs://test-pmax-project_cloudbuild', ['--update-labels=app=pmax,env=prod']),
            ('gcloud', 'update', 'gs://test-pmax-project_cloudbuild', ['--public-access-prevention'])])

    def test_phase20_an_early_repair_is_made_before_a_later_read_stops_the_phase(self):
        state = self.phase20_state()
        state['datasets']['test-pmax-project:pmax_marts']['labels']['env'] = 'verify'
        result, calls = self.phase20_case(state, {
            'test-pmax-project:pmax_marts': {'delay': 0.8},
            'test-pmax-project:pmax_reporting': {'answer': 'error'}})
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('could not read dataset pmax_reporting: the read failed without proving it absent', result.stdout)
        self.assertEqual(self.p20_writes(calls), [
            ('bq', 'update', 'test-pmax-project:pmax_marts', ['--set_label=app:pmax', '--set_label=env:prod'])])
        ends = {[a for a in c['args'] if not a.startswith('-')][-1]: c['end'] for c in calls if 'show' in c['args']}
        self.assertLess(ends['test-pmax-project:pmax_reporting'], ends['test-pmax-project:pmax_marts'])

    def test_phase20_a_refused_read_stops_before_any_create(self):
        for target, message in (('test-pmax-project:pmax_ops', 'could not read dataset pmax_ops: the read was refused'),
                                ('gs://test-config-bucket', 'could not read bucket test-config-bucket: the read was refused')):
            with self.subTest(target=target):
                state = self.phase20_state()
                state['datasets'].pop('test-pmax-project:pmax_reporting_verify')
                state['buckets'].pop('gs://test-pmax-project_cloudbuild')
                result, calls = self.phase20_case(state, {target: {'answer': 'refused'}})
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(message, result.stdout)
                # Nothing of the refused part, or after it, is created: the missing
                # dataset comes after pmax_ops and the missing build bucket after
                # the config bucket. Datasets are judged before buckets, as today.
                tool = 'bq' if target.startswith('test-pmax-project:') else 'gcloud'
                writes = self.p20_writes(calls)
                self.assertFalse([w for w in writes if w[0] == tool and w[1] in ('mk', 'create')], writes)

    def test_phase20_keeps_no_access_entry_of_a_read_in_the_work_directory(self):
        state = self.phase20_state()
        member = 'reader' + '@' + 'example.invalid'
        for entry in state['datasets'].values():
            entry['access'] = [{'role': 'OWNER', 'userByEmail': member}]
        # A later read fails, so the phase stops with the earlier answers on disk.
        result, calls = self.phase20_case(state, {'test-pmax-project:pmax_reporting_verify': {'answer': 'error'}})
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertNotIn(member, result.stdout)
        kept = [path for path in Path(self.env['WORK_DIR']).rglob('*')
                if path.is_file() and member in path.read_text(errors='replace')]
        self.assertEqual(kept, [])
        answers = list(Path(self.env['WORK_DIR']).rglob('dataset-0.out'))
        self.assertEqual(len(answers), 1)
        self.assertEqual(json.loads(answers[0].read_text()), {'labels': {'app': 'pmax', 'env': 'prod', 'team': 'ads'}})

    def test_phase20_a_failed_read_keeps_and_prints_nothing_of_its_standard_output(self):
        member = 'leaked' + '@' + 'example.invalid'
        for answer, message in (('leak failed', 'the read failed without proving it absent'),
                                ('leak refused', 'the read was refused')):
            with self.subTest(answer=answer):
                result, _calls = self.phase20_case(self.phase20_state(), {
                    'test-pmax-project:pmax_ops': {'answer': answer, 'member': member}})
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('could not read dataset pmax_ops: ' + message, result.stdout)
                self.assertNotIn(member, result.stdout)
                kept = [path for path in Path(self.env['WORK_DIR']).rglob('*')
                        if path.is_file() and member in path.read_text(errors='replace')]
                self.assertEqual(kept, [])

    def test_resource_exists_prints_nothing_of_a_failed_reads_standard_output(self):
        member = 'leaked' + '@' + 'example.invalid'
        for error, message in (('ERROR: connection reset', 'the read failed without proving it absent'),
                               ('ERROR: PERMISSION_DENIED: denied', 'the read was refused')):
            for shell in self.SHELLS:
                with self.subTest(error=error, shell=shell):
                    script = ('set -euo pipefail; source "$1"\n'
                              'describe() { printf \'{"access": [{"userByEmail": "%s"}]}\\n\' "$1"; echo "$2" >&2; return 1; }\n'
                              'resource_exists "dataset pmax_ops" describe "$2" "$3"')
                    result = subprocess.run([shell, '-c', script, shell, str(self.functions), member, error],
                                            env=self.env, text=True, capture_output=True, stdin=subprocess.DEVNULL)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn('could not read dataset pmax_ops: ' + message, result.stderr)
                    self.assertIn(error, result.stderr)
                    self.assertNotIn(member, result.stdout + result.stderr)
                    kept = [path for path in Path(self.env['WORK_DIR']).rglob('*')
                            if path.is_file() and member in path.read_text(errors='replace')]
                    self.assertEqual(kept, [])

    def test_phase20_names_that_differ_in_case_keep_their_own_reads(self):
        datasets = ['pmax_ops', 'PMAX_OPS']
        state = self.phase20_state()
        state['datasets'] = {'test-pmax-project:pmax_ops': {'labels': {'app': 'pmax', 'env': 'prod'}},
                             'test-pmax-project:PMAX_OPS': {'labels': {}},
                             'test-pmax-project:pmax_marts_verify': {'labels': {}, 'defaultTableExpirationMs': '604800000'},
                             'test-pmax-project:pmax_reporting_verify': {'labels': {}, 'defaultTableExpirationMs': '604800000'}}
        result, calls = self.phase20_case(state, DATASETS_CSV=','.join(datasets))
        self.assertEqual(result.returncode, 0, result.stdout)
        writes = [w for w in self.p20_writes(calls) if w[0] == 'bq' and w[2].endswith(('pmax_ops', 'PMAX_OPS'))]
        self.assertEqual(writes, [('bq', 'update', 'test-pmax-project:PMAX_OPS',
                                   ['--set_label=app:pmax', '--set_label=env:prod'])])

    def test_phase20_a_read_that_left_no_status_stops_the_phase(self):
        phase = (root / 'deploy/phases/20-datasets-buckets.sh').read_text()
        helper = re.search(r'^phase20_exists\(\) \{\n.*?^\}', phase, re.S | re.M).group(0)
        reads = Path(self.env['WORK_DIR']) / 'p20-no-status'
        reads.mkdir(parents=True, exist_ok=True)
        (reads / 'dataset-0.out').write_text('{"labels": {}}')
        result = subprocess.run(['bash', '-c', 'set -euo pipefail; source "$1"\n' + helper +
                                 '\nPHASE20_READS="$2"\nif phase20_exists dataset-0 "dataset pmax_ops"; then echo present; fi',
                                 'bash', str(self.functions), str(reads)],
                                env=self.env, text=True, capture_output=True, stdin=subprocess.DEVNULL)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertNotIn('present', result.stdout)
        self.assertIn('could not read dataset pmax_ops: the read did not finish', result.stdout + result.stderr)

    def test_phase20_a_missing_bucket_gets_create_guard_and_rule_without_comparison(self):
        state = self.phase20_state()
        state['buckets'].pop('gs://test-report-bucket')
        result, calls = self.phase20_case(state)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual([w for w in self.p20_writes(calls) if w[2] == 'gs://test-report-bucket'], [
            ('gcloud', 'create', 'gs://test-report-bucket', ['--public-access-prevention']),
            ('gcloud', 'update', 'gs://test-report-bucket', ['--update-labels=app=pmax,env=prod']),
            ('gcloud', 'update', 'gs://test-report-bucket',
             [f"--lifecycle-file={root / 'deploy/lifecycle.json'}", '--public-access-prevention'])])

    def test_phase20_bucket_names_that_repeat_take_todays_serial_calls(self):
        state = self.phase20_state()
        for bucket in self.P20_BUCKETS:
            state['buckets'].pop(bucket)
        result, calls = self.phase20_case(state, CONFIG_BUCKET='test-report-bucket')
        self.assertEqual(result.returncode, 0, result.stdout)
        buckets = [c for c in calls if c['tool'] == 'gcloud']
        self.assertFalse([c for c in buckets if '--format=json' in c['args']])
        self.assertEqual(sum('create' in c['args'] and 'gs://test-report-bucket' in c['args'] for c in buckets), 1)
        state = self.phase20_state()
        result, calls = self.phase20_case(state, REPORT_BUCKET='test-pmax-project_cloudbuild',
                                          PMAX_CONFIRMED_PHASES='20-build-lifecycle')
        self.assertEqual(result.returncode, 0, result.stdout)
        updates = [c['args'] for c in calls if c['tool'] == 'gcloud' and 'update' in c['args']]
        rules = [i for i, a in enumerate(updates) if any(x.startswith('--lifecycle-file=') for x in a)]
        self.assertEqual(len(rules), 2)
        self.assertIn('lifecycle-cloudbuild.json', ' '.join(updates[rules[0]]))
        self.assertIn('/deploy/lifecycle.json', ' '.join(updates[rules[1]]))
        self.assertFalse([c for c in calls if c['tool'] == 'gcloud' and '--format=json' in c['args']])

    def test_phase20_plan_mode_makes_no_call(self):
        result, calls = self.phase20_case(self.phase20_state(), PLAN='1')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(calls, [])
        self.assertIn('PLAN  bq', result.stdout)

    P10_APIS = ['run.googleapis.com', 'cloudscheduler.googleapis.com', 'bigquery.googleapis.com',
                'bigquerystorage.googleapis.com', 'storage.googleapis.com', 'secretmanager.googleapis.com',
                'artifactregistry.googleapis.com', 'iam.googleapis.com', 'iamcredentials.googleapis.com',
                'sts.googleapis.com', 'cloudresourcemanager.googleapis.com', 'serviceusage.googleapis.com',
                'logging.googleapis.com', 'monitoring.googleapis.com', 'cloudbuild.googleapis.com',
                'googleads.googleapis.com']

    def phase10_case(self, enabled, **values):
        """Phase 10 on a case-local fake of the service list; None makes the list fail."""
        folder = self.work / 'p10'
        bin_dir = folder / 'bin'
        bin_dir.mkdir(parents=True, exist_ok=True)
        (folder / 'calls.jsonl').write_text('')
        (bin_dir / 'gcloud').write_text(f'#!{sys.executable}\n' + r"""
import json, os, sys
args = sys.argv[1:]
with open(os.path.join(os.environ['U11_P10'], 'calls.jsonl'), 'a') as f:
    f.write(json.dumps(args) + '\n')
enabled = os.environ['U11_P10_ENABLED']
if args[:2] == ['services', 'list']:
    if enabled == 'FAIL':
        print('ERROR: (gcloud.services.list) PERMISSION_DENIED', file=sys.stderr); sys.exit(1)
    print('\n'.join(enabled.split()))
elif args[:2] != ['services', 'enable']:
    sys.exit(2)
""")
        (bin_dir / 'gcloud').chmod(0o755)
        result = self.run_phase('10-apis.sh', PATH=f"{bin_dir}:{self.env['PATH']}", U11_P10=str(folder),
                                U11_P10_ENABLED='FAIL' if enabled is None else ' '.join(enabled), **values)
        calls = [json.loads(x) for x in (folder / 'calls.jsonl').read_text().splitlines()]
        enables = [[a for a in c[2:] if not a.startswith('-')] for c in calls if c[:2] == ['services', 'enable']]
        return result, enables

    def test_phase10_enables_only_the_apis_the_list_lacks(self):
        result, enables = self.phase10_case(self.P10_APIS + ['compute.googleapis.com'])
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(enables, [])
        self.assertIn('APIs enabled, not written: services enable', result.stdout)
        missing = ['sts.googleapis.com', 'googleads.googleapis.com']
        result, enables = self.phase10_case([a for a in self.P10_APIS if a not in missing])
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(enables, [missing])

    def test_phase10_a_failed_list_enables_every_api_and_plan_prints_them_all(self):
        result, enables = self.phase10_case(None)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(enables, [self.P10_APIS])
        result, enables = self.phase10_case(self.P10_APIS, PLAN='1')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(enables, [])
        plan = [x for x in result.stdout.splitlines() if x.startswith('PLAN  gcloud services enable')]
        self.assertEqual(len(plan), 1)
        self.assertTrue(all(api in plan[0] for api in self.P10_APIS))

    # Two contents whose sha256 share their first 12 hex digits and differ in full.
    # Built from parts so the scrub gate sees no credential key with a value.
    COLLIDING = tuple(b'client_%s: pmax-%d\n' % (b'secret', n) for n in (23419599, 29419376))

    def secret_case(self, candidate, *, pinned=None, latest=None, probed=None, probe_ok=True, record=True,
                    expect_copies=True, **values):
        """Phase 30 alone on a case-local Secret Manager: version 6 pinned, 9 latest, 10 added.
        RECORD writes the deployment record that pins version 6 first; VALUES
        go to the phase's environment."""
        folder = self.work / 'secret'
        bin_dir = folder / 'bin'
        bin_dir.mkdir(parents=True, exist_ok=True)
        files = {}
        for name, content in (('candidate', candidate), ('6', pinned), ('9', latest), ('10', probed or candidate)):
            if content is not None:
                files[name] = folder / f'{name}.yaml'
                files[name].write_bytes(content)
        (bin_dir / 'gcloud').write_text(f'#!{sys.executable}\n' + r"""
import json, os, shutil, sys
args = sys.argv[1:]
folder = os.environ['U11_SECRET_FOLDER']
with open(os.path.join(folder, 'gcloud.jsonl'), 'a') as f:
    f.write(json.dumps(args) + '\n')
if args[:2] == ['secrets', 'describe']:
    print('projects/test-pmax-project/secrets/pmax-google-ads')
elif args[:3] == ['secrets', 'versions', 'list']:
    print('\n'.join(f'projects/test-pmax-project/secrets/pmax-google-ads/versions/{v}'
                    for v in os.environ['U11_SECRET_VERSIONS'].split()))
elif args[:3] == ['secrets', 'versions', 'add']:
    print('projects/test-pmax-project/secrets/pmax-google-ads/versions/10')
elif args[:3] == ['secrets', 'versions', 'access']:
    copy = next(a.split('=', 1)[1] for a in args if a.startswith('--out-file='))
    with open(os.path.join(folder, 'copies.txt'), 'a') as f:
        f.write(copy + '\n')
    shutil.copyfile(os.path.join(folder, args[3] + '.yaml'), copy)
else:
    sys.exit(2)
""")
        (bin_dir / 'uv').write_text('#!/usr/bin/env bash\n'
                                    'if [[ "$1 $2 $3" == "run pmax-pack probe" ]]; then\n'
                                    '  echo probe >>"$U11_SECRET_FOLDER/probes.txt"; exit "$U11_PROBE_STATUS"\n'
                                    'fi\n'
                                    'exec "$U11_REAL_UV" "$@"\n')
        for tool in ('gcloud', 'uv'):
            (bin_dir / tool).chmod(0o755)
        pin = self.work / 'deployments' / self.env['PROJECT'] / 'deployment.yaml'
        pin.parent.mkdir(parents=True, exist_ok=True)
        if record:
            pin.write_text('sm_resource: pmax-google-ads\nsm_version: 6\n')
        versions = ' '.join(v for v in ('6', '9') if v in files)
        result = self.run_phase(
            '30-secret.sh', '\necho "RESULT $SECRET_VERSION $CANDIDATE_FINGERPRINT $PINNED_CREDENTIAL_FINGERPRINT"\n',
            PATH=f"{bin_dir}:{self.env['PATH']}", U11_SECRET_FOLDER=str(folder), U11_SECRET_VERSIONS=versions,
            U11_PROBE_STATUS='0' if probe_ok else '1', CREDENTIAL_FILE=str(files['candidate']),
            PREFLIGHT_PROBE_OK='1', PMAX_OAUTH_PUBLISHING_STATUS='production', ACCOUNTS_CSV='1234567890',
            UPGRADE='1', FIRST_DEPLOY_CONFIG_PENDING='0', **values)
        calls = [json.loads(x) for x in (folder / 'gcloud.jsonl').read_text().splitlines()]
        copies = (folder / 'copies.txt').read_text().split() if (folder / 'copies.txt').exists() else []
        probes = len((folder / 'probes.txt').read_text().split()) if (folder / 'probes.txt').exists() else 0
        # Every decrypted copy is deleted, whatever the branch.
        self.assertTrue(copies or not expect_copies)
        self.assertFalse([c for c in copies if Path(c).exists()])
        return result, calls, probes

    def accesses(self, calls):
        return [c[3] for c in calls if c[:3] == ['secrets', 'versions', 'access']]

    def test_phase30_colliding_contents_share_twelve_digits(self):
        first, second = (hashlib.sha256(c).hexdigest() for c in self.COLLIDING)
        self.assertEqual(first[:12], second[:12])
        self.assertNotEqual(first, second)

    def test_phase30_takes_the_latest_version_equal_in_full_over_a_colliding_pin(self):
        candidate, colliding = self.COLLIDING
        result, calls, probes = self.secret_case(candidate, pinned=colliding, latest=candidate)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('candidate credential matches the latest enabled secret version', result.stdout)
        self.assertFalse([c for c in calls if c[:3] == ['secrets', 'versions', 'add']])
        self.assertEqual(self.accesses(calls), ['6', '9', '9'])
        self.assertEqual(probes, 1)
        digest = hashlib.sha256(candidate).hexdigest()[:12]
        self.assertIn(f'RESULT 9 {digest} {digest}', result.stdout)

    def test_phase30_adds_a_version_when_none_equals_the_candidate_in_full(self):
        candidate, colliding = self.COLLIDING
        result, calls, probes = self.secret_case(candidate, pinned=colliding, latest=colliding)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(len([c for c in calls if c[:3] == ['secrets', 'versions', 'add']]), 1)
        self.assertEqual(self.accesses(calls), ['6', '9', '10'])
        self.assertEqual(probes, 1)
        self.assertIn('RESULT 10 ', result.stdout)

    def test_phase30_refuses_a_probed_copy_that_differs_in_full(self):
        candidate, colliding = self.COLLIDING
        result, calls, probes = self.secret_case(candidate, pinned=b'other: value\n', probed=colliding)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('pinned secret fingerprint differs from the probed candidate', result.stdout)
        self.assertEqual(probes, 1)

    def test_phase30_unchanged_secret_downloads_twice_and_probes_once(self):
        candidate = b'candidate: unchanged\n'
        result, calls, probes = self.secret_case(candidate, pinned=candidate)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('candidate credential matches the pinned secret version; no version added', result.stdout)
        self.assertFalse([c for c in calls if c[:3] in (['secrets', 'versions', 'add'], ['secrets', 'versions', 'list'])])
        self.assertEqual(self.accesses(calls), ['6', '6'])
        self.assertEqual(probes, 1)
        digest = hashlib.sha256(candidate).hexdigest()[:12]
        self.assertEqual(len(digest), 12)
        self.assertIn(f'RESULT 6 {digest} {digest}', result.stdout)
        failed, _calls, failed_probes = self.secret_case(candidate, pinned=candidate, probe_ok=False)
        self.assertNotEqual(failed.returncode, 0, failed.stdout)
        self.assertIn('secret version 6 failed the credential probe', failed.stdout)
        self.assertEqual(failed_probes, 2)

    def test_phase89_refuses_missing_record_mismatch_lease_execution_and_protected(self):
        result = self.run_phase('89-retention.sh')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('88', result.stdout)
        self.rehearsal()
        for fault, values, needle in [('', {'PMAX_RETENTION_CONFIRMED': '90'}, 'PMAX_RETENTION_CONFIRMED'),
                                      ('lease', {}, 'lease'), ('execution', {}, 'execution')]:
            with self.subTest(fault=fault, values=values):
                self.log.write_text('')
                result = self.run_phase('89-retention.sh', U11_FAULT=fault, **values)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('phase 89 requires PMAX_RETENTION_CONFIRMED=91' if needle == 'PMAX_RETENTION_CONFIRMED' else needle, result.stdout)
                self.assertFalse(any(c['command'] == 'retention_sql' for c in self.calls()))
        self.seed_options(protected=True)
        result = self.run_phase('89-retention.sh')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('retention never-expire guard: refused test-pmax-project.pmax_raw.raw_observations', result.stdout)
        self.assertFalse(any(c['command'] == 'retention_sql' and c['args'][0].startswith('ALTER TABLE')
                             for c in self.calls()))

    def test_live_apply_takes_its_own_look_at_the_scheduler_and_executions(self):
        # The ladder's idle check passed a moment earlier; the apply reads
        # again with the operator's credential and refuses what changed since.
        self.rehearsal()
        self.seed_options()
        result = self.run_phase('89-retention.sh')
        self.assertEqual(result.returncode, 0, result.stdout)
        reads = [c['args'] for c in self.calls() if c['command'] == 'idle_read']
        self.assertEqual(len(reads), 3, 'the apply made no idle reads of its own')
        self.assertEqual(reads[0][0], 'https://cloudscheduler.googleapis.com/v1/projects/test-pmax-project'
                         '/locations/europe-west1/jobs/pmax-pack-daily')
        self.assertEqual([json.loads(r[1]).get('pageToken') for r in reads[1:]], [None, 'page-1'])
        record = json.loads((self.work / 'deployments' / self.env['PROJECT'] /
                             f'retention-{self.RETENTION_KEY}.json').read_text())
        attempt = record['attempts'][-1]
        self.assertEqual((attempt.get('operator_principal'), attempt.get('scheduler_state'),
                          attempt.get('executions_complete')), ('operator@example.test', 'PAUSED', 2))
        self.assertEqual(attempt['retention_operator_account'], 'operator@example.test')
        self.assertNotIn('TEST_ADC_TOKEN_NEVER_PRINT', result.stdout)
        # Phase 89 in window mode, then phase 68's incremental clearing.
        for storage, phase, fault, needle in (
                ('window', '89-retention.sh', 'python_scheduler', 'requires a PAUSED Scheduler'),
                ('window', '89-retention.sh', 'python_execution', 'running execution'),
                ('incremental', '68-migration.sh', 'python_scheduler', 'requires a PAUSED Scheduler'),
                ('incremental', '68-migration.sh', 'python_execution', 'running execution')):
            with self.subTest(phase=phase, fault=fault):
                self.set_storage(storage)
                self.rehearsal()
                self.seed_options()
                self.log.write_text('')
                result = self.run_phase(phase, U11_FAULT=fault)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle, result.stdout)
                self.assertTrue(any(c['command'] == 'idle_read' for c in self.calls()))
                self.assertFalse(any(c['command'] == 'retention_sql' and c['args'][0].startswith('ALTER TABLE')
                                     for c in self.calls()))

    def test_phase68_clears_retired_staging_expiry_so_phase89_passes(self):
        # A v2.1.0 click-day staging table keeps its 91-day option after it
        # leaves the manifest; retention refuses to touch it until phase 68
        # clears it. The nine stg_entities history tables are never altered.
        options = json.loads(self.state.read_text())
        retired = 'test-pmax-project.pmax_marts.stg_conv_asset'
        retired_mart = 'test-pmax-project.pmax_marts.mart_campaign_truth'
        history = 'test-pmax-project.pmax_marts.stg_entities_asset'
        options.update({retired: 91, retired_mart: 91, history: None})
        self.state.write_text(json.dumps(options))
        self.rehearsal()
        result = self.run_phase('89-retention.sh')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('never-expire guard', result.stdout)
        self.assertIn(retired, result.stdout)
        result = self.run_phase('68-migration.sh')
        self.assertEqual(result.returncode, 0, result.stdout)
        options = json.loads(self.state.read_text())
        self.assertIsNone(options[retired])
        self.assertIsNone(options[retired_mart])
        self.assertIn(history, options)
        self.assertFalse(any('stg_entities' in arg for c in self.calls() if c['command'] == 'bq' for arg in c['args']))
        result = self.run_phase('89-retention.sh')
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_phase89_retry_appends_without_replacing_original_inventory_and_rollback(self):
        targets = self.seed_options()
        rehearsal = self.rehearsal()
        result = self.run_phase('89-retention.sh')
        self.assertEqual(result.returncode, 0, result.stdout)
        path = self.work / 'deployments' / self.env['PROJECT'] / f'retention-{self.RETENTION_KEY}.json'
        first = json.loads(path.read_text())
        self.assertEqual([r['table'] for r in first['original_inventory']], targets)
        self.assertEqual(first['confirmed_value'], '91')
        self.assertEqual(first['phase_88_record'], str(rehearsal))
        from datetime import datetime, timedelta
        for row in first['original_inventory']:
            self.assertEqual(row['original_option'], 30)
            self.assertEqual(row['after_option'], 91)
            self.assertEqual(datetime.fromisoformat(row['rollback_deadline']) -
                             datetime.fromisoformat(row['alter_timestamp']), timedelta(hours=48))
        self.log.write_text('')
        result = self.run_phase('89-retention.sh')
        self.assertEqual(result.returncode, 0, result.stdout)
        second = json.loads(path.read_text())
        self.assertEqual(second['original_inventory'], first['original_inventory'])
        self.assertEqual(len(second['attempts']), 2)
        self.assertEqual(second['attempts'][-1]['tables_altered'], [])
        self.assertFalse(any(c['command'] == 'retention_sql' and c['args'][0].startswith('ALTER TABLE')
                             for c in self.calls()))
        result = subprocess.run([str(self.bin / 'uv'), 'run', 'pmax-pack', 'retention', '--rollback', str(path)],
                                env=self.env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(result.stdout.count('ALTER TABLE'), 2)
        for table in targets:
            self.assertIn(f'`{table}` SET OPTIONS (partition_expiration_days = NULL)', result.stdout)

    def test_phase89_hands_the_apply_the_sha256_the_launch_kept_after_phase_85(self):
        self.seed_options()
        self.rehearsal()
        result = self.run_phase('89-retention.sh')
        self.assertEqual(result.returncode, 0, result.stdout)
        [apply] = [c['args'] for c in self.calls() if c['command'] == 'uv' and '--apply' in c['args']]
        named = apply[apply.index('--review-record') + 1]
        self.assertRegex(named, r'/review-validation\.[^/]+/signed-review-validation\.json$')
        self.assertEqual(apply[apply.index('--review-record-sha256') + 1], self.env['REVIEW_VALIDATION_SHA256'])
        self.assertEqual(hashlib.sha256(Path(named).read_bytes()).hexdigest(), self.env['REVIEW_VALIDATION_SHA256'])
        self.log.write_text('')
        result = self.run_phase('89-retention.sh', PLAN='1')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('--review-record-sha256 <sha256 the launch kept after phase 85>',
                      result.stdout.replace('\\', ''))

    def test_phase89_and_its_apply_take_only_the_record_phase_88_finalized(self):
        self.seed_options()
        rehearsal = self.rehearsal()
        printed = self.env['REHEARSAL_RECORD_SHA256']
        result = self.run_phase('89-retention.sh')
        self.assertEqual(result.returncode, 0, result.stdout)
        [apply] = [c['args'] for c in self.calls() if c['command'] == 'uv' and '--apply' in c['args']]
        self.assertEqual(apply[apply.index('--phase-88-record-sha256') + 1], printed)
        # The same content in other bytes, as a hand edit or another writer leaves it.
        rehearsal.write_text(json.dumps(json.loads(rehearsal.read_text()), indent=1))
        for env, needle in (({}, 'its sha256 differs'),
                            ({'REHEARSAL_RECORD_SHA256': ''}, 'phase 89 requires REHEARSAL_RECORD_SHA256')):
            with self.subTest(env=env):
                self.log.write_text('')
                result = self.run_phase('89-retention.sh', **env)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle, result.stdout)
                self.assertFalse(any(c['command'] == 'retention_sql' and c['args'][0].startswith('ALTER TABLE')
                                     for c in self.calls()))

    def test_phase89_incremental_verifies_empty_inventory_on_first_deploy(self):
        self.set_storage('incremental')
        self.seed_options(differing=False)
        self.rehearsal(anchor_rehearsal_applicable=False,
                       anchor_rehearsal_status='not applicable: no previous image',
                       anchor_rebuild_passed=None, twin_restored=None)
        result = self.run_phase('89-retention.sh', UPGRADE='0')
        self.assertEqual(result.returncode, 0, result.stdout)
        path = self.work / 'deployments' / self.env['PROJECT'] / f'retention-{self.RETENTION_KEY}.json'
        self.assertEqual(json.loads(path.read_text())['original_inventory'], [])
        self.assertFalse(any(c['command'] == 'retention_sql' and c['args'][0].startswith('ALTER TABLE')
                             for c in self.calls()))


    def test_phase68_plan_prints_idle_and_incremental_leaves_without_mutation(self):
        self.set_storage('incremental')
        result = self.run_phase('68-migration.sh', PLAN='1')
        self.assertEqual(result.returncode, 0, result.stdout)
        text = result.stdout.replace('\\', '')
        for leaf in ('gcloud scheduler jobs describe pmax-pack-daily',
                     'gcloud storage objects describe gs://test-report-bucket/lease.json',
                     'gcloud storage cat gs://test-report-bucket/lease.json',
                     'gcloud run jobs executions list --job=pmax-pack-daily',
                     '--format=json', '--format=value(state)', '--location=europe-west1',
                     '--region=europe-west1', 'pmax-pack retention', '--confirmed never',
                     '--record', '--digest', '--clearing-migration-record'):
            self.assertIn(leaf, text)
        self.assertFalse(any(c['command'] in ('gcloud', 'bq', 'retention_sql') or
                             (c['command'] == 'uv' and 'pmax-pack' in c['args']) for c in self.calls()))
        self.assertFalse((self.work / 'deployments').exists())

    def test_phase89_plan_and_invalid_rehearsal_records_never_apply(self):
        result = self.run_phase('89-retention.sh', PLAN='1')
        self.assertEqual(result.returncode, 0, result.stdout)
        for flag in ('--apply', '--confirmed 91', '--record', '--digest', '--phase-88-record',
                     '--review-record', '--anchor-rehearsal-required', '--rollback'):
            self.assertIn(flag, result.stdout)
        self.assertIn('--phase-88-record-sha256 <sha256 phase 88 printed for its record>',
                      result.stdout.replace('\\', ''))
        self.assertFalse(any(c['command'] in ('gcloud', 'bq', 'retention_sql') for c in self.calls()))
        for field, value in [('image_digest', 'test-image@sha256:other'), ('target_dataset', 'pmax_marts'),
                             ('confirmed_value', '90'), ('rehearsal_passed', False),
                             ('option_map_asserted', False), ('never_expire_asserted', False),
                             ('anchor_rebuild_passed', False), ('twin_restored', False),
                             ('anchor_hard_failures', 1), ('anchor_hard_failures', False),
                             ('anchor_hard_failures', 0.0), ('anchor_hard_failures', '0'),
                             ('anchor_report_uri', ''),
                             ('looker_probes_passed', False), ('twin_diff_passed', False),
                             ('release_proof_passed', False), ('proof', None),
                             ('proof', self.release_proof(population_run_id='run-2026-09-17-earlier')),
                             ('proof', self.release_proof(population_t='2026-09-17T06:00:00.000000Z')),
                             ('proof', self.release_proof(run_day='2026-09-17')),
                             ('proof', self.release_proof(image_digest='test-image@sha256:other'))]:
            with self.subTest(field=field):
                self.rehearsal(**{field: value})
                self.log.write_text('')
                result = self.run_phase('89-retention.sh')
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('phase-88', result.stdout)
                self.assertFalse(any(c['command'] in ('gcloud', 'bq', 'retention_sql') for c in self.calls()))
        # An incremental stop shows no change, so one that appears after it is refused.
        self.set_storage('incremental')
        self.rehearsal()
        self.seed_options()
        self.state.write_text(json.dumps(dict.fromkeys(json.loads(self.state.read_text()))))
        shown = self.shown_changes(self.env['CONFIG_LOCAL'])
        self.seed_options()
        result = self.run_phase('89-retention.sh', RETENTION_SHOWN_SHA256=shown)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('the change list is not the one that was shown', result.stdout)
        self.assertFalse(any(c['command'] == 'retention_sql' and c['args'][0].startswith('ALTER TABLE')
                             for c in self.calls()))

    def test_phase25_upgrade_defers_dry_run_to_migration(self):
        result = self.run_phase('25-dry-run.sh', PLAN='1')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertNotIn('--dry-run', result.stdout)
        self.assertIn('phase 68', result.stdout)

    def test_phase25_observation_baseline_reads_the_raw_dataset(self):
        # raw_observations lives in the configured raw dataset, never in ops;
        # the baseline is read from there in the plan and in the run.
        plan = self.run_phase('25-dry-run.sh', PLAN='1')
        self.assertEqual(plan.returncode, 0, plan.stdout)
        text = plan.stdout.replace('\\', '')
        self.assertIn('FROM `test-pmax-project.pmax_raw.raw_observations`', text)
        self.assertNotIn('pmax_ops.raw_observations', text)
        result = self.run_phase('25-dry-run.sh')
        self.assertEqual(result.returncode, 0, result.stdout)
        reads = [c['args'][-1] for c in self.calls()
                 if c['command'] == 'bq' and 'raw_observations' in c['args'][-1]]
        self.assertEqual(reads, ['SELECT COUNT(*) AS row_count, COUNT(DISTINCT observed_date) AS observed_days, '
                                 'MAX(observed_date) AS latest_observed_day '
                                 'FROM `test-pmax-project.pmax_raw.raw_observations`'])


    def test_config_generation_missing_or_invalid_refuses_record(self):
        for response in ('{}', 'not-json', '{"generation":0}', '{"generation":-1}', '{"generation":"bad"}'):
            with self.subTest(response=response):
                result = self.run_phase('65-config.sh', U11_GENERATION_JSON=response)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('generation', result.stdout)
                self.assertFalse((self.work / 'deployments').exists())

    def test_idle_gate_fails_closed_on_malformed_metadata(self):
        for fault in ('lease_malformed', 'execution_malformed', 'execution_null'):
            with self.subTest(fault=fault):
                result = subprocess.run(['bash', '-c',
                    'set -euo pipefail; source "$1"; assert_ladder_idle 68-migration 1',
                    'bash', str(self.functions)], env={**self.env, 'U11_FAULT': fault},
                    stdin=subprocess.DEVNULL, capture_output=True, text=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('lease' if fault.startswith('lease') else 'execution', result.stdout + result.stderr)
        # A terminal failed execution is complete and may not block migration.
        result = subprocess.run(['bash', '-c',
            'set -euo pipefail; source "$1"; assert_ladder_idle 68-migration 1',
            'bash', str(self.functions)], env={**self.env, 'U11_FAULT': 'execution_failed'},
            stdin=subprocess.DEVNULL, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


    def test_preflight_validates_anchor_before_credential_probe(self):
        self.active_generation()
        self.anchor_record()
        checkout = self.work / 'anchor'
        source = checkout / 'src' / 'pmax_pack'
        source.mkdir(parents=True)
        (source / 'manifest.yaml').write_text('steps: []\n')
        # The anchor's own parser reads the anchor config.
        shutil.copyfile(root / 'src/pmax_pack/config.py', source / 'config.py')
        saved = self.work / 'anchor.yaml'
        saved.write_text(self.config.read_text())
        valid = {'CONFIG_FILE': '', 'CONFIG_LOCAL': str(self.work / 'validated.yaml'),
                 'PMAX_ANCHOR_CHECKOUT': str(checkout), 'PMAX_ANCHOR_CONFIG': str(saved)}
        for missing in (source / 'cli.py', checkout / 'pyproject.toml'):
            with self.subTest(missing=missing.name):
                (source / 'cli.py').write_text('# anchor fixture\n')
                (checkout / 'pyproject.toml').write_text('[project]\nname="anchor"\n')
                missing.unlink()
                self.log.write_text('')
                result = self.run_phase('00-preflight.sh', **valid)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('PMAX_ANCHOR_CHECKOUT', result.stdout)
                self.assertFalse(any(c['command'] == 'uv' and 'probe' in c['args'] for c in self.calls()))
        (checkout / 'pyproject.toml').write_text('[project]\nname="anchor"\n')
        data = yaml.safe_load(saved.read_text())
        data['accounts'] = ['2345678901']
        saved.write_text(yaml.safe_dump(data))
        self.log.write_text('')
        result = self.run_phase('00-preflight.sh', **valid)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('accounts', result.stdout)
        self.assertFalse(any(c['command'] == 'uv' and 'probe' in c['args'] for c in self.calls()))


    def test_config_content_drift_since_preflight_refuses_both_deploy_modes(self):
        for upgrade in ('0', '1'):
            with self.subTest(upgrade=upgrade):
                self.log.write_text('')
                result = self.run_phase('65-config.sh', UPGRADE=upgrade, U11_FAULT='config_drift')
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('config', result.stdout.lower())
                if upgrade == '1':
                    self.assertFalse((self.work / 'deployments').exists())
                else:
                    # A first deploy saves its pending pin before the upload,
                    # and nothing else: no deployment record.
                    records = self.work / 'deployments' / self.env['PROJECT']
                    self.assertEqual(sorted(p.name for p in records.iterdir()), ['deployment-pending.json'])
                    shutil.rmtree(self.work / 'deployments')

    def test_config_generation_changes_during_verification_refuse_both_deploy_modes(self):
        for upgrade in ('0', '1'):
            with self.subTest(upgrade=upgrade):
                self.log.write_text('')
                result = self.run_phase('65-config.sh', UPGRADE=upgrade, U11_FAULT='config_generation_drift')
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('generation', result.stdout.lower())
                if upgrade == '1':
                    self.assertFalse((self.work / 'deployments').exists())
                else:
                    # A first deploy saves its pending pin before the upload,
                    # and nothing else: no deployment record.
                    records = self.work / 'deployments' / self.env['PROJECT']
                    self.assertEqual(sorted(p.name for p in records.iterdir()), ['deployment-pending.json'])
                    shutil.rmtree(self.work / 'deployments')


    def anchor_record(self):
        path = self.work / 'deployments' / self.env['PROJECT'] / 'rollback-anchor.txt'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('anchor_source_commit=' + 'a' * 40 + '\nanchor_public_commit=' + 'b' * 40 +
                        '\nanchor_digest=test-image@sha256:anchor\n')
        # Phase 25 recorded the image the Job ran before the candidate.
        (path.parent / 'previous-image.txt').write_text('test-image@sha256:anchor\n')
        # The operator writes the characterization list before launch 1;
        # phase 00 of every launch of an upgrade reads it.
        listing = path.parent / 'source-characterization-rows.json'
        if not listing.exists() and not listing.is_symlink():
            listing.write_text('{}')
        return path

    def launch_inputs(self):
        """A launch of the seeded generation: the records phase 00 reads and
        the configuration it takes from the live object."""
        self.anchor_record()
        self.active_generation()
        return {'CONFIG_FILE': '', 'CONFIG_LOCAL': str(self.work / 'validated.yaml')}

    def run_idle(self, shell='bash', **values):
        return subprocess.run([shell, '-c',
            'set -euo pipefail; source "$1"; assert_ladder_idle 68-migration 1',
            'bash', str(self.functions)], env={**self.env, **values},
            stdin=subprocess.DEVNULL, capture_output=True, text=True)

    # The cleanups a pass registers run at its exit. Each case runs on the
    # bash on PATH and on /bin/bash, which is 3.2 on macOS.
    SHELLS = [shell for shell in ('bash', '/bin/bash') if shell == 'bash' or Path(shell).exists()]

    def run_exit_script(self, shell, script, folder):
        out = Path(folder) / 'out'
        out.touch()
        result = subprocess.run([shell, '-c', 'set -euo pipefail\n' + self.functions.read_text() + '\nout="$1"\n' + script,
                                 shell, str(out)], text=True, capture_output=True, stdin=subprocess.DEVNULL)
        return result, out.read_text().splitlines()

    def test_exit_cleanups_run_last_first_and_one_that_dies_ends_only_itself(self):
        import tempfile
        for shell in self.SHELLS:
            with self.subTest(shell=shell), tempfile.TemporaryDirectory() as folder:
                work = Path(folder) / 'work'
                work.mkdir()
                result, lines = self.run_exit_script(shell, f'''
register_exit_cleanup 'rm -rf "{work}"'
register_exit_cleanup 'echo first >>"$out"'
register_exit_cleanup 'die "cleanup dies"; echo never >>"$out"'
register_exit_cleanup 'echo third >>"$out"'
exit 3
''', folder)
                self.assertEqual(result.returncode, 3, result.stderr)
                self.assertEqual(lines, ['third', 'first'])
                self.assertFalse(work.exists())
                self.assertEqual(result.stderr.count('exit cleanup failed (exit 1)'), 1, result.stderr)
                self.assertIn('cleanup dies', result.stderr)

    def test_exit_cleanups_keep_an_earlier_trap_and_leave_subshell_traps_alone(self):
        import tempfile
        for shell in self.SHELLS:
            with self.subTest(shell=shell), tempfile.TemporaryDirectory() as folder:
                result, lines = self.run_exit_script(shell, '''
trap 'echo earlier-trap >>"$out"' EXIT
register_exit_cleanup 'echo registered >>"$out"'
scratch="$(mktemp -d)"
( trap 'rm -rf "$scratch"' EXIT; echo inside >>"$out" )
[[ -e "$scratch" ]] || echo subshell-cleaned >>"$out"
exit 0
''', folder)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(lines, ['inside', 'subshell-cleaned', 'registered', 'earlier-trap'])

    def test_exit_cleanups_run_and_keep_the_status_when_stdout_is_closed(self):
        import tempfile
        for shell in self.SHELLS:
            with self.subTest(shell=shell), tempfile.TemporaryDirectory() as folder:
                result, lines = self.run_exit_script(shell, '''
timing_begin launch
timing_begin 70-first-run
register_exit_cleanup 'echo cleaned >>"$out"'
exec >&-
exit 9
''', folder)
                self.assertEqual(result.returncode, 9, result.stderr)
                self.assertEqual(lines, ['cleaned'])

    def test_exit_cleanups_finish_when_the_reader_of_both_streams_is_gone(self):
        # stdout and stderr share one pipe whose reader closed before the pass
        # wrote anything; a cleanup that writes (as the twin restore does) and
        # the failure note must not end the handler before the work directory goes.
        # A pass that writes to the closed output first ends there, through the
        # handler, with or without a restore registered.
        import tempfile
        for shell in self.SHELLS:
            for restore in ('true', 'exit 1', None):
                for writes_first in (False, True):
                    with self.subTest(shell=shell, restore=restore, writes_first=writes_first), \
                            tempfile.TemporaryDirectory() as folder:
                        work, marker = Path(folder) / 'work', Path(folder) / 'restored'
                        work.mkdir()
                        restore_line = ('' if restore is None else
                                        'register_exit_cleanup \'for i in 1 2 3 4 5 6 7 8; do echo "restore output $i"; '
                                        f'echo "restore note $i" >&2; done; command touch "{marker}"; {restore}\'\n')
                        script = 'set -euo pipefail\n' + self.functions.read_text() + f'''
register_exit_cleanup 'rm -rf "{work}"'
{restore_line}timing_begin launch
timing_begin 88-rehearsal
{'echo "TIMING 88-rehearsal/anchor-rebuild result=ok"' if writes_first else ''}
exit 9
'''
                        reader, writer = os.pipe()
                        os.close(reader)
                        try:
                            result = subprocess.run([shell, '-c', script], stdout=writer, stderr=writer,
                                                    stdin=subprocess.DEVNULL)
                        finally:
                            os.close(writer)
                        self.assertEqual(result.returncode, 141 if writes_first else 9)
                        self.assertFalse(work.exists())
                        self.assertEqual(marker.exists(), restore is not None)

    def test_exit_handler_with_nothing_registered_keeps_the_status(self):
        import tempfile
        for shell in self.SHELLS:
            with self.subTest(shell=shell), tempfile.TemporaryDirectory() as folder:
                result, lines = self.run_exit_script(shell, 'EXIT_CLEANUPS=()\n(exit 5) || run_exit_cleanups\n',
                                                     folder)
                self.assertEqual(result.returncode, 5, result.stderr)
                self.assertEqual((lines, result.stderr), ([], ''))

    def check_operator_wait(self, setup, *, end, paths=('first file',), deadline=30,
                            ready=(), accepted=(), errors=(), progress=(), plan=False):
        from datetime import UTC, datetime
        utc = datetime.fromtimestamp(deadline, UTC).strftime('%Y-%m-%dT%H:%M:%SZ')
        for shell in self.SHELLS:
            with self.subTest(shell=shell), tempfile.TemporaryDirectory() as folder:
                script = r'''
unset PMAX_TEST_OPERATOR_WAIT_SECONDS
a="${out%/*}/first file"
b="${out%/*}/second"
t=0
operator_wait_now() { echo "$t"; }
after_sleep() { :; }
operator_wait_sleep() {
  t=$((t + $1))
  (( t <= 10000 && $1 > 0 )) || exit 99
  after_sleep "$1"
}
check_ready() { :; }
ready() { echo "ready $t" >>"$out"; check_ready; }
OPERATOR_WAIT_SHA256=(stale)
''' + setup + f'''
PLAN={int(plan)}
set -- {' '.join(shlex.quote(str(Path(folder) / p)) for p in paths)}
status=0
wait_for_operator_files {deadline} ready "$@" || status=$?
echo "end $t" >>"$out"
if [[ -n "${{OPERATOR_WAIT_SHA256[0]-}}" ]]; then
  printf '%s\\n' "${{OPERATOR_WAIT_SHA256[@]}}" >>"$out"
fi
exit "$status"
'''
                result, lines = self.run_exit_script(shell, script, folder)
                self.assertEqual(result.returncode, 0 if accepted or plan else 1, result.stderr)
                hashes = [hashlib.sha256(data).hexdigest() for data in accepted]
                self.assertEqual(lines, [f'ready {t}' for t in ready] + [f'end {end}'] + hashes)
                messages = [f'PLAN  wait for {p}' if plan else f'WAIT  {p} until {utc}' for p in paths]
                self.assertEqual(result.stdout.replace(folder + '/', '').splitlines(),
                                 messages + [f'{minutes} minutes left until {utc}' for minutes in progress])
                self.assertEqual(result.stderr.replace(folder + '/', '').splitlines(),
                                 [line.replace('DEADLINE', utc) for line in errors])

    def test_phase90_waits_until_an_hour_after_the_last_failed_execution(self):
        """On a clock of its own: the newest counts, a drill or not, wherever it stands in the list."""
        from datetime import UTC, datetime
        base = int(datetime(2026, 12, 19, 12, tzinfo=UTC).timestamp())
        failed, cancelled = {'failedCount': 1}, {}
        for shell in self.SHELLS:
            for name, rows, hour, slept, message in (
                    ('no execution', (), 12, 0, ''),
                    ('a success', ((20, {'succeededCount': 1}),), 12, 0, ''),
                    ('an hour ago', ((61, failed),), 12, 0, ''),
                    ('twenty minutes ago', ((300, failed), (20, failed), (5, {'succeededCount': 1}), (90, failed)), 12,
                     40 * 60 + 1, 'waiting until 2026-12-19T12:40:01Z'),
                    ('cancelled', ((20, cancelled),), 12, 40 * 60 + 1, 'waiting until 2026-12-19T12:40:01Z'),
                    ('too late', ((20, failed),), 23.4, None, 'past the end of this launch'),
                    ('no time', (('x', failed),), 12, None, 'phase 90 cannot tell when the last execution failed')):
                with self.subTest(shell=shell, name=name), tempfile.TemporaryDirectory() as folder:
                    now = base + int((hour - 12) * 3600)
                    (Path(folder) / 'idle-executions.json').write_text(json.dumps([{'status': {
                        'completionTime': minutes if minutes == 'x' else
                        f'{datetime.fromtimestamp(now - minutes * 60, UTC):%Y-%m-%dT%H:%M:%S.%fZ}', **counts}}
                        for minutes, counts in rows]))
                    result, lines = self.run_exit_script(shell, f'''
EXIT_CLEANUPS=()
WORK_DIR={shlex.quote(folder)}
PLAN=0
LAUNCH_DAY=2026-12-19
t={now}
operator_wait_now() {{ echo "$t"; }}
operator_wait_sleep() {{ t=$((t + $1)); }}
wait_for_closed_alert
echo "slept $((t - {now}))" >>"$out"
''', folder)
                    self.assertEqual(lines, [] if slept is None else [f'slept {slept}'], result.stderr)
                    self.assertEqual(result.returncode, int(slept is None), result.stderr)
                    self.assertIn(message, result.stdout + result.stderr)

    def test_operator_wait_file_appears_at_third_poll(self):
        self.check_operator_wait(r'''
after_sleep() { if (( t == 10 )); then printf 'private bytes\n' >"$a"; fi; }
''', end=15, ready=(15,), accepted=(b'private bytes\n',))

    def test_operator_wait_changed_bytes_need_two_equal_polls(self):
        self.check_operator_wait(r'''
printf old >"$a"
printf stable >"$b"
after_sleep() { if (( t == 5 )); then printf new >"$a"; fi; }
''', paths=('second', 'first file'), end=10, ready=(10,), accepted=(b'stable', b'new'))

    def test_operator_wait_file_link_refused_before_any_read(self):
        for target in ('"$a"', '"$a.absent"'):
            with self.subTest(target=target):
                self.check_operator_wait(r'''
printf private >"$a"
operator_wait_sha256() { echo read >>"$out"; return 1; }
ln -s ''' + target + ''' "$b"
''', paths=('first file', 'second'), end=0, errors=('deploy: refusing link in operator path second',))

    def test_operator_wait_folder_link_refused_before_any_read(self):
        self.check_operator_wait(r'''
printf private >"$a"
ln -s "${out%/*}" "$b"
operator_wait_sha256() { echo read >>"$out"; return 1; }
''', paths=('first file', 'second/first file'), end=0,
            errors=('deploy: refusing link in operator path second/first file',))

    def test_operator_wait_empty_file_does_not_count(self):
        self.check_operator_wait(r'''
: >"$a"
''', deadline=15, end=15, errors=('deploy: deadline DEADLINE reached waiting for stable file first file',))

    def test_operator_wait_directory_does_not_count(self):
        self.check_operator_wait(r'''
mkdir "$a"
operator_wait_sha256() { echo read >>"$out"; return 1; }
''', deadline=15, end=15, errors=('deploy: deadline DEADLINE reached waiting for stable file first file',))

    def test_operator_wait_read_failure_returns_even_in_a_condition(self):
        self.check_operator_wait(r'''
printf complete >"$a"
operator_wait_sha256() { return 7; }
''', end=0)

    def test_operator_wait_only_names_the_missing_file_at_deadline(self):
        self.check_operator_wait(r'''
printf complete >"$a"
''', paths=('first file', 'second'), deadline=15, end=15,
            errors=('deploy: deadline DEADLINE reached waiting for stable file second',))

    def test_operator_wait_both_files_arrive_one_poll_too_late(self):
        self.check_operator_wait(r'''
after_sleep() { printf late >"$a"; printf late >"$b"; }
operator_wait_sha256() { echo read >>"$out"; return 1; }
''', paths=('first file', 'second'), deadline=4, end=5,
            errors=('deploy: deadline DEADLINE reached waiting for stable file first file',
                    'deploy: deadline DEADLINE reached waiting for stable file second'))

    def test_operator_wait_clock_jumps_past_deadline(self):
        self.check_operator_wait(r'''
printf complete >"$a"
after_sleep() { t=9000; }
''', end=9000, errors=('deploy: deadline DEADLINE reached waiting for stable file first file',))

    def test_operator_wait_ready_retries_after_two_fresh_reads(self):
        self.check_operator_wait(r'''
printf original >"$a"
printf stable >"$b"
check_ready() {
  echo hidden
  if (( t < 25 )); then
    printf 'sign in again\nhidden detail\n' >&2
    exit 7
  fi
}
after_sleep() { if (( t == 20 )); then printf edited >"$a"; fi; }
''', paths=('first file', 'second'), end=25, ready=(5, 15, 25),
            accepted=(b'edited', b'stable'), errors=('sign in again',))

    def test_operator_wait_ready_fails_until_deadline(self):
        for deadline in (40, 45):
            with self.subTest(deadline=deadline):
                pending = ('deploy: deadline DEADLINE reached waiting for stable file first file',) if deadline == 45 else ()
                self.check_operator_wait(r'''
printf complete >"$a"
check_ready() {
  if (( t == 15 )); then echo 'other error' >&2; else echo 'login [*]' >&2; fi
  return 3
}
''', deadline=deadline, end=deadline, ready=(5, 15, 25, 35),
                    errors=('login [*]', 'other error', *pending,
                            'deploy: deadline DEADLINE reached; the check of the files that came: login [*]'))

    def test_operator_wait_ready_returns_too_late(self):
        for finish in (30, 31):
            with self.subTest(finish=finish):
                self.check_operator_wait(r'''
printf complete >"$a"
operator_wait_now() { if [[ -s "$out.late" ]]; then cat "$out.late"; else echo "$t"; fi; }
check_ready() { echo ''' + str(finish) + ''' >"$out.late"; }
''', end=5, ready=(5,),
                    errors=('deploy: deadline DEADLINE reached; the check of the files that came: it ended too late',))

    def test_operator_wait_reports_minutes_by_elapsed_time(self):
        self.check_operator_wait(r'''
PMAX_TEST_OPERATOR_WAIT_SECONDS=100
after_sleep() { [[ "$1" == 100 ]] || exit 99; }
''', deadline=900, end=900, progress=(10, 5),
            errors=('deploy: deadline DEADLINE reached waiting for stable file first file',))

    def test_operator_wait_plan_never_polls(self):
        self.check_operator_wait(r'''
ln -s "$b" "$a"
operator_wait_now() { echo clock >>"$out"; return 1; }
uv() { echo read >>"$out"; return 1; }
''', paths=('first file', 'second'), plan=True, end=0)

    def test_operator_wait_sigterm_runs_cleanup_and_fails_launch(self):
        for shell in self.SHELLS:
            with self.subTest(shell=shell), tempfile.TemporaryDirectory() as folder:
                result, lines = self.run_exit_script(shell, r'''
timing_begin launch
register_exit_cleanup 'echo cleaned >>"$out"'
t=0
operator_wait_now() { echo "$t"; }
operator_wait_sleep() {
  t=$((t + 5))
  echo "pause $t" >>"$out"
  trap -p TERM >>"$out"
  if (( t == 10 )); then kill -TERM $$; fi
}
wait_for_operator_files 30 true "$out.missing"
''', folder)
                self.assertEqual(lines, ['pause 5', 'pause 10', 'cleaned'], result.stderr)
                self.assertEqual([x.split()[-1] for x in result.stdout.splitlines() if x.startswith('TIMING launch ')],
                                 ['result=failed'], result.stdout)

    POLL_SCRIPT = r"""
source "$POLL_FILE"
echo "${START_CLOCK:-0}" >"$CLOCK"; : >"$DESCRIBES"
execution_poll_clock() { cat "$CLOCK"; }
execution_poll_sleep() { echo "sleep $1 at $(cat "$CLOCK")" >>"$EVENTS"; echo $(( $(cat "$CLOCK") + $1 )) >"$CLOCK"; }
gcloud() {
  local n now
  echo x >>"$DESCRIBES"; n=$(wc -l <"$DESCRIBES" | tr -d ' ')
  echo $(( $(cat "$CLOCK") + ${DESCRIBE_COST:-0} )) >"$CLOCK"
  now=$(cat "$CLOCK")
  echo "describe $n at $now" >>"$EVENTS"
  case ",${FAIL_DESCRIBES:-}," in *",$n,"*) return 1 ;; esac
  if [[ -n "${FINISH_AT:-}" && "$now" -ge "$FINISH_AT" ]]; then printf '2026-09-18T00:00:00Z\t1\t0\n'; else printf '\t0\t0\n'; fi
}
on_failure() { echo "failure $2" >>"$EVENTS"; }
poll_execution test-execution "${MAX_POLLS:-1440}" "${POLL_SECONDS:-60}" on_failure "${DEADLINE:-}"
echo "result $EXECUTION_RESULT at $(cat "$CLOCK")" >>"$EVENTS"
"""

    def run_poll(self, **values):
        """poll_execution against a scripted execution and a clock that moves
        only when the wait sleeps or a describe takes time. Returns its events
        as (kind, value, time)."""
        folder = Path(tempfile.mkdtemp(dir=self.work))
        files = {name: str(folder / name) for name in ('CLOCK', 'DESCRIBES', 'EVENTS')}
        Path(files['EVENTS']).touch()
        result = subprocess.run(['bash', '-c', 'set -euo pipefail; source "$1"\n' + self.POLL_SCRIPT,
                                 'bash', str(self.functions)],
                                env={**self.env, **files, 'POLL_FILE': str(root / 'deploy/phases/execution-poll.sh'),
                                     **{k: str(v) for k, v in values.items()}},
                                text=True, capture_output=True, stdin=subprocess.DEVNULL)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        events = []
        for line in Path(files['EVENTS']).read_text().splitlines():
            words = line.split()
            events.append((words[0], words[1], int(words[3])) if len(words) == 4 else (words[0], words[1], None))
        return events

    def test_adaptive_wait_sees_a_finish_within_ten_seconds(self):
        events = self.run_poll(FINISH_AT=40, DEADLINE=86400)
        kind, value, at = events[-1]
        self.assertEqual((kind, value), ('result', 'SUCCESS'))
        self.assertLessEqual(at - 40, 10)

    def test_adaptive_wait_polls_every_5_then_10_then_30_seconds(self):
        for cost in (0, 3):
            with self.subTest(describe_seconds=cost):
                events = self.run_poll(DEADLINE=1200, DESCRIBE_COST=cost)
                sleeps = [(int(value), at) for kind, value, at in events if kind == 'sleep']
                self.assertTrue(sleeps)
                for seconds, at in sleeps[:-1]:
                    self.assertEqual(seconds, 5 if at < 30 else 10 if at < 600 else 30, (seconds, at))
                self.assertEqual({5, 10, 30}, {seconds for seconds, _ in sleeps[:-1]})
                seconds, at = sleeps[-1]
                rule = 5 if at < 30 else 10 if at < 600 else 30
                self.assertEqual(seconds, min(rule, 1200 - at))

    def test_adaptive_wait_ends_at_its_deadline_with_one_poll_after_the_cut_sleep(self):
        polls = {}
        for cost in (0, 100):
            with self.subTest(describe_seconds=cost):
                events = self.run_poll(DEADLINE=21600, DESCRIBE_COST=cost)
                self.assertEqual(events[-2][:2], ('failure', 'POLL_TIMEOUT'))
                self.assertEqual(events[-1][:2], ('result', 'POLL_TIMEOUT'))
                last_sleep = [event for event in events if event[0] == 'sleep'][-1]
                last_describe = [event for event in events if event[0] == 'describe'][-1]
                self.assertEqual(last_sleep[2] + int(last_sleep[1]) + cost, last_describe[2])
                self.assertGreaterEqual(last_describe[2], 21600)
                if cost == 0:
                    self.assertEqual(last_sleep[2] + int(last_sleep[1]), 21600)
                polls[cost] = sum(event[0] == 'describe' for event in events)
        # Slow describes reach the deadline with fewer polls.
        self.assertLess(polls[100], polls[0])

    def test_adaptive_wait_sleeps_a_minute_after_a_failed_describe(self):
        events = self.run_poll(DEADLINE=21600, FAIL_DESCRIBES='1,2,3,4')
        self.assertEqual([event[:2] for event in events],
                         [('describe', '1'), ('sleep', '60'), ('describe', '2'), ('sleep', '60'),
                          ('describe', '3'), ('sleep', '60'), ('describe', '4'),
                          ('failure', 'DESCRIBE_ERROR'), ('result', 'DESCRIBE_ERROR')])
        # A good describe between failures starts the count again.
        events = self.run_poll(DEADLINE=21600, FAIL_DESCRIBES='1,2,3,5,6,7,8')
        self.assertEqual(sum(event[0] == 'describe' for event in events), 8)
        self.assertEqual(events[-1][:2], ('result', 'DESCRIBE_ERROR'))
        # Three minutes in, the good describe is followed by the 10-second interval.
        self.assertIn(('sleep', '10'), [event[:2] for event in events])

    def test_a_poll_variable_keeps_the_fixed_loop(self):
        events = self.run_poll(MAX_POLLS=3, POLL_SECONDS=0)
        self.assertEqual([event[0] for event in events], ['describe'] * 3 + ['failure', 'result'])
        self.assertEqual(events[-1][1], 'POLL_TIMEOUT')
        for values, expected in (({}, '86400'), ({'PMAX_EXECUTION_POLL_SECONDS': '60'}, ''),
                                 ({'PMAX_EXECUTION_MAX_POLLS': '2'}, ''),
                                 ({'PMAX_EXECUTION_POLL_SECONDS': '', 'PMAX_EXECUTION_MAX_POLLS': ''}, '86400')):
            with self.subTest(values=values):
                env = {key: value for key, value in self.env.items() if not key.startswith('PMAX_EXECUTION_')}
                result = subprocess.run(['bash', '-c', 'source "$1"; execution_poll_deadline 86400', 'bash',
                                         str(root / 'deploy/phases/execution-poll.sh')],
                                        env={**env, **values}, text=True, capture_output=True)
                self.assertEqual(result.stdout.strip(), expected)

    def run_phase_on_a_test_clock(self, phase, **values):
        """Run a phase from a copy of the phases folder whose execution-poll.sh
        has a test clock: each read of it, which a wait makes once after every
        describe, costs 1000 seconds, and a sleep moves it by its length.
        Every execution stays running and no poll variable is set. Returns
        the result and the clock the phase ended at."""
        folder = Path(tempfile.mkdtemp(dir=self.work)) / 'phases'
        shutil.copytree(root / 'deploy/phases', folder)
        # The idle check reads lease answers with PHASE_ROOT/../lib.
        (folder.parent / 'lib').symlink_to(root / 'deploy/lib', target_is_directory=True)
        clock = folder / 'clock'
        clock.write_text('0')
        poll = (root / 'deploy/phases/execution-poll.sh').read_text()
        (folder / 'execution-poll.sh').write_text(poll + f"""
execution_poll_clock() {{ echo $(( $(cat {shlex.quote(str(clock))}) + 1000 )) >{shlex.quote(str(clock))}; cat {shlex.quote(str(clock))}; }}
execution_poll_sleep() {{ echo $(( $(cat {shlex.quote(str(clock))}) + $1 )) >{shlex.quote(str(clock))}; }}
""")
        env = {**self.env, 'PHASE_ROOT': str(folder), 'U11_FAULT': 'alert_running',
               'PMAX_EXECUTION_MAX_POLLS': '', 'PMAX_EXECUTION_POLL_SECONDS': '', **values}
        Path(env['WORK_DIR']).mkdir(exist_ok=True)
        result = subprocess.run(['bash', '-c', 'set -euo pipefail; source "$1"; source "$2"',
                                 'bash', str(self.functions), str(folder / phase)],
                                env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                stdin=subprocess.DEVNULL)
        return result, int(clock.read_text())

    def test_each_phase_waits_until_its_own_deadline(self):
        # A wait reads the clock once when it starts (1000) and stops at its
        # first read at or past the deadline, at most one describe and one
        # read (1000 seconds) after it: one wait of D seconds ends within
        # [D, D + 1000] of its start on this clock.
        self.lease_proof()
        result, clock = self.run_phase_on_a_test_clock('90-alert.sh', LADDER_GENERATION='f' * 32,
                                                       PMAX_NOTIFICATION_CHANNEL='test-channel')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('not confirmed failed (POLL_TIMEOUT)', result.stdout)
        self.assertLessEqual(6 * 3600, clock - 1000); self.assertLessEqual(clock - 1000, 6 * 3600 + 1000)
        result, clock = self.run_phase_on_a_test_clock('75-lease-drill.sh', PMAX_LEASE_DRILL_PAUSE_SECONDS='0')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('POLL_TIMEOUT', result.stdout)
        self.assertLessEqual(6 * 3600, clock - 1000); self.assertLessEqual(clock - 1000, 6 * 3600 + 1000)
        result, clock = self.run_phase_on_a_test_clock('70-first-run.sh')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('POLL_TIMEOUT', result.stdout)
        # Phase 70: the 24 hour task timeout and 15 minutes, inside the 25 hour lease.
        self.assertLessEqual(87300, clock - 1000); self.assertLessEqual(clock - 1000, 87300 + 1000)
        self.assertLess(87300 + 1000, 25 * 3600)

    def test_the_classifier_gives_todays_answers_without_python(self):
        guards = self.work / 'no-python'
        guards.mkdir()
        marker = self.work / 'python-started'
        for name in ('uv', 'python', 'python3'):
            (guards / name).write_text(f'#!/bin/sh\ntouch {shlex.quote(str(marker))}\nexit 97\n')
            (guards / name).chmod(0o755)
        cases = {'': 'RUNNING', '\t1\t0': 'RUNNING', 'T\t1': 'SUCCESS', 'T\t1\t': 'SUCCESS',
                 'T\t1\t0': 'SUCCESS', 'T\t1\t0\textra': 'SUCCESS', 'T': 'FAILED', 'T\t\t1': 'FAILED',
                 'T\t0\t0': 'FAILED'}
        for shell in ('bash', '/bin/bash'):
            if shell != 'bash' and not Path(shell).exists():
                continue
            for state, expected in cases.items():
                with self.subTest(shell=shell, state=state):
                    state = state.replace('T', '2026-09-18T00:00:00Z')
                    result = subprocess.run([shell, '-c', 'set -euo pipefail; source "$1"; classify_execution_state "$2"',
                                             'bash', str(root / 'deploy/phases/execution-poll.sh'), state],
                                            env={**self.env, 'PATH': f'{guards}:{self.env["PATH"]}'},
                                            text=True, capture_output=True)
                    self.assertEqual(result.stdout.strip(), expected, result.stderr)
        self.assertFalse(marker.exists())

    def test_idle_gate_classifies_a_long_history_without_python_per_state(self):
        rows = [{'metadata': {'name': f'execution-{i}'},
                 'status': {'completionTime': f'2026-09-{1 + i % 28:02d}T{i % 24:02d}:{i % 60:02d}:00Z',
                            'succeededCount': 1}} for i in range(300)]
        result = self.run_idle(U11_EXECUTIONS_JSON=json.dumps(rows))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        # One Python for the rows; the two lease answers each take their own.
        self.assertEqual(sum(c['command'] == 'uv' and not any(a.endswith('storage_absent.py') for a in c['args'])
                             for c in self.calls()), 1)
        self.log.unlink()
        rows.append({'metadata': {'name': 'running'}, 'status': {'succeededCount': 0}})
        result = self.run_idle(U11_EXECUTIONS_JSON=json.dumps(rows))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('refuses a running execution', result.stderr)

    def idle_reads(self):
        """The leaves the idle check read, by kind."""
        kinds = []
        for call in self.calls():
            args = call['args']
            if call['command'] != 'gcloud':
                continue
            if args[:3] == ['storage', 'objects', 'describe'] or args[:2] == ['storage', 'cat']:
                name = args[3] if args[1] == 'objects' else args[2]
                kinds.append(('verify ' if name.endswith('/lease-pmax_marts_verify.json') else 'live ')
                             + args[1])
            elif args[:4] == ['run', 'jobs', 'executions', 'list']:
                kinds.append('executions')
        return kinds

    def test_idle_gate_refuses_a_held_or_unprovable_verify_lease(self):
        for fault, bucket, needle in (
                ('verify_lease_held', 'test-report-bucket', 'verify lease held'),
                ('verify_lease_malformed', 'test-report-bucket', 'cannot prove the verify lease expired'),
                ('verify_lease_unreadable', 'test-report-bucket', 'phase capture failed'),
                # A refusal whose text holds a bucket name that ends in -404.
                ('verify_lease_denied', 'test-report-404', 'cannot read the verify lease: the read was refused'),
                # Neither a refusal nor a not-found; its only 404 is inside the names.
                ('verify_lease_other_error', 'test-report-404', 'cannot prove the verify lease absent')):
            with self.subTest(fault=fault):
                self.log.unlink(missing_ok=True)
                result = self.run_idle(U11_FAULT=fault, REPORT_BUCKET=bucket)
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn(needle, result.stdout + result.stderr)
                self.assertNotIn('executions', self.idle_reads())

    def test_idle_gate_takes_out_a_bucket_name_held_inside_the_verify_dataset_whole(self):
        # The bucket name is part of the dataset name, whose rest is "_404".
        result = self.run_idle(U11_FAULT='verify_lease_other_error', REPORT_BUCKET='reports',
                               DATASET_VERIFY='reports_404')
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn('cannot prove the verify lease absent', result.stdout + result.stderr)
        self.assertNotIn('executions', self.idle_reads())

    LEASE_ANSWERS = {
        # gcloud's own not-found line for the object asked for.
        'not found': ('ERROR: (gcloud.storage.objects.describe) {url} not found: 404.', 'absent'),
        'not found beside a locked cache warning': (
            'WARNING: Could not load access token from cache: database is locked\n'
            'ERROR: (gcloud.storage.objects.describe) {url} not found: 404.', 'absent'),
        # The fallback form carries an undocumented server text: never proof.
        'not found, HTTPError form': ('ERROR: (gcloud.storage.objects.describe) HTTPError 404: '
                                      'No such object: {url}', 'not proven'),
        'HTTPError form for another object': ('ERROR: (gcloud.storage.objects.describe) HTTPError 404: '
                                              'No such object: other/lease-other.json', 'not proven'),
        'not found beside an unknown warning': ('WARNING: Python 3.9 is no longer supported.\n'
                                                'ERROR: (gcloud.storage.objects.describe) {url} not found: 404.',
                                                'not proven'),
        # A retry status whose message mentions 404.
        'server error naming 404': ('ERROR: (gcloud.storage.objects.describe) HTTPError 503: issue 404, please retry',
                                    'not proven'),
        # A refusal that mentions an unrelated 404.
        'refusal naming 404': ('ERROR: (gcloud.storage.objects.describe) HTTPError 403: caller does not have '
                               'storage.objects.get access (see issue 404)', 'refused'),
        'not found for another object': ('ERROR: (gcloud.storage.objects.describe) gs://other/lease.json '
                                         'not found: 404.', 'not proven'),
        'not found and a server error': ('ERROR: (gcloud.storage.objects.describe) {url} not found: 404.\n'
                                         'ERROR: (gcloud.storage.objects.describe) HTTPError 500: backend', 'not proven'),
        'not found and a reset': ('ERROR: (gcloud.storage.objects.describe) {url} not found: 404.\n'
                                  'ERROR: connection reset', 'not proven'),
        'unknown text': ('ERROR: 404 NotFoundException', 'not proven'),
        'empty answer': ('', 'not proven'),
    }

    def test_idle_gate_judges_each_lease_answer_by_its_status_alone(self):
        for shell in self.SHELLS:
            for lease, what in (('live', 'the lease'), ('verify', 'the verify lease')):
                for label, (answer, verdict) in self.LEASE_ANSWERS.items():
                    # A dataset named 404 puts the number into the verify lease's own name.
                    for dataset in ('pmax_marts_verify', '404'):
                        with self.subTest(shell=shell, lease=lease, answer=label, dataset=dataset):
                            self.log.unlink(missing_ok=True)
                            result = self.run_idle(shell, U11_LEASE_ANSWER=json.dumps({lease: answer}),
                                                   DATASET_VERIFY=dataset)
                            output = result.stdout + result.stderr
                            if verdict == 'absent':
                                self.assertEqual(result.returncode, 0, output)
                                self.assertIn('executions', self.idle_reads())
                            else:
                                self.assertNotEqual(result.returncode, 0, output)
                                self.assertNotIn('executions', self.idle_reads())
                                self.assertIn(f'cannot read {what}: the read was refused' if verdict == 'refused'
                                              else f'cannot prove {what} absent', output)

    def test_idle_gate_pins_the_console_format_of_both_lease_reads(self):
        # An operator whose gcloud logs in the detailed format, with a timestamp on every line.
        for shell in self.SHELLS:
            for name in ('lease-credentials', 'lease'):
                with self.subTest(shell=shell, name=name):
                    self.log.unlink(missing_ok=True)
                    result = self.run_idle(shell, CLOUDSDK_CORE_CONSOLE_LOG_FORMAT='detailed',
                                           DATASET_VERIFY='credentials' if name == 'lease-credentials'
                                           else 'pmax_marts_verify')
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                    describes = [call['args'][3] for call in self.calls()
                                 if call['args'][:3] == ['storage', 'objects', 'describe']]
                    self.assertEqual([url.rsplit('/', 1)[1] for url in describes],
                                     ['lease.json', f"{name}.json" if name != 'lease' else 'lease-pmax_marts_verify.json'])
                    self.assertEqual(self.idle_reads()[-1], 'executions')

    def test_idle_gate_passes_an_expired_or_absent_verify_lease(self):
        for fault in ('verify_lease_expired', ''):
            with self.subTest(fault=fault or 'absent'):
                self.log.unlink(missing_ok=True)
                result = self.run_idle(U11_FAULT=fault)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                reads = self.idle_reads()
                expected = ['live objects', 'verify objects'] + (['verify cat'] if fault else []) + ['executions']
                self.assertEqual(reads, expected)

    def test_idle_gate_reads_the_verify_lease_only_after_the_live_lease_is_free(self):
        result = self.run_idle(U11_FAULT='lease')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('live lease', result.stdout + result.stderr)
        self.assertEqual(self.idle_reads(), ['live objects', 'live cat'])

    def test_idle_gate_needs_the_verify_dataset(self):
        for plan in ('0', '1'):
            for value in (None, ''):
                with self.subTest(plan=plan, value=value):
                    self.log.unlink(missing_ok=True)
                    env = {**self.env, 'PLAN': plan}
                    if value is None:
                        env.pop('DATASET_VERIFY')
                    else:
                        env['DATASET_VERIFY'] = value
                    result = subprocess.run(['bash', '-c',
                        'set -euo pipefail; source "$1"; assert_ladder_idle 68-migration 1',
                        'bash', str(self.functions)], env=env,
                        stdin=subprocess.DEVNULL, capture_output=True, text=True)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn('DATASET_VERIFY is not set', result.stderr)
                    self.assertEqual(self.calls(), [])
                    self.assertNotIn('PLAN  ', result.stdout)

    def test_idle_gate_plan_prints_the_verify_lease_reads_after_the_live_lease(self):
        result = self.run_idle(PLAN='1')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.calls(), [])
        lines = result.stdout.splitlines()
        reads = [line.split(' --')[0] for line in lines if line.startswith('PLAN  gcloud ')]
        self.assertEqual(reads, [
            'PLAN  gcloud scheduler jobs describe pmax-pack-daily',
            'PLAN  gcloud storage objects describe gs://test-report-bucket/lease.json',
            'PLAN  gcloud storage cat gs://test-report-bucket/lease.json',
            'PLAN  gcloud storage objects describe gs://test-report-bucket/lease-pmax_marts_verify.json',
            'PLAN  gcloud storage cat gs://test-report-bucket/lease-pmax_marts_verify.json',
            'PLAN  gcloud run jobs executions list'])
        self.assertEqual(lines[-1], 'PLAN  68-migration refuses unless PAUSED, no live lease, '
                                    'and every execution has a completion time')

    def test_assume_yes_never_authorizes_migration_or_retention(self):
        for phase in ('68-migration', '89-retention'):
            with self.subTest(phase=phase):
                result = subprocess.run(['bash', '-c', 'source "$1"; confirm_human_phase "$2"',
                    'bash', str(self.functions), phase], env={**self.env, 'ASSUME_YES': '1',
                    'PMAX_CONFIRMED_PHASES': ''}, stdin=subprocess.DEVNULL, capture_output=True, text=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(f'human-owned phase {phase} needs the operator', result.stderr)

    def test_a_first_install_whose_job_does_not_exist_yet_requires_no_anchor(self):
        self.seed_continuation(upgrade=False)
        valid = self.launch_inputs()
        result = self.run_phase('00-preflight.sh', **{**valid, 'UPGRADE': '0',
            'CONFIG_FILE': str(self.config), 'PMAX_ANCHOR_CHECKOUT': '', 'PMAX_ANCHOR_CONFIG': ''})
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertFalse(any(c['command'] == 'git' for c in self.calls()))

    def test_an_upgrade_requires_a_verified_anchor_commit(self):
        result = self.run_phase('00-preflight.sh', **self.launch_inputs(), U11_FAULT='wrong_anchor')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('anchor source commit', result.stdout)
        self.assertFalse(any(c['command'] == 'uv' and 'probe' in c['args'] for c in self.calls()))

    def test_the_anchor_digest_of_an_upgrade_is_the_pre_upgrade_image(self):
        # The Job runs the candidate: the pre-upgrade image is previous-image.txt.
        inputs = self.launch_inputs()
        pointer = self.work / 'deployments' / self.env['PROJECT'] / 'previous-image.txt'
        pointer.write_text('test-image@sha256:older\n')
        result = self.run_phase('00-preflight.sh', **inputs)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('rollback-anchor.txt anchor_digest is not the image the Job ran before the upgrade', result.stdout)
        self.assertFalse(any(c['command'] == 'uv' and 'probe' in c['args'] for c in self.calls()))
        pointer.unlink()
        result = self.run_phase('00-preflight.sh', **inputs)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('previous-image.txt is missing', result.stdout)
        # Before phase 50 the Job itself still runs the anchor.
        anchor = self.anchor_record()
        anchor.write_text(anchor.read_text().replace('test-image@sha256:anchor', self.env['IMAGE_REF']))
        pointer.unlink()
        result = self.run_phase('00-preflight.sh', **inputs,
                                PMAX_IMAGE_REF=self.env['IMAGE_REF'].replace(':current', ':new'))
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_idle_gate_accepts_large_complete_execution_history(self):
        result = self.run_idle(U11_FAULT='large_execution_list')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_idle_gate_rejects_empty_or_failed_classifier(self):
        directory = self.work / 'classifier' / 'phases'
        directory.mkdir(parents=True)
        (directory.parent / 'lib').symlink_to(root / 'deploy/lib', target_is_directory=True)
        for body in ('return 0', 'return 1'):
            with self.subTest(body=body):
                (directory / 'execution-poll.sh').write_text('classify_execution_state() { ' + body + '; }\n')
                result = self.run_idle(PHASE_ROOT=str(directory))
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('execution classifier', result.stdout + result.stderr)

    def test_migration_review_refusal_names_only_phase68(self):
        result = self.run_idle(PMAX_MIGRATION_REVIEWED='0')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('68-migration requires PMAX_MIGRATION_REVIEWED=1', result.stderr)
        self.assertNotIn('phases 68 and 89', result.stderr)

    def test_omitted_storage_first_deploy_survives_second_invocation(self):
        data = yaml.safe_load(self.config.read_text())
        data.pop('storage')
        self.config.write_text(yaml.safe_dump(data))
        first_local = self.work / 'first-validated.yaml'
        result = self.run_phase('00-preflight.sh', UPGRADE='0', CONFIG_LOCAL=str(first_local))
        self.assertEqual(result.returncode, 0, result.stdout)
        result = self.run_phase('65-config.sh', UPGRADE='0', CONFIG_LOCAL=str(first_local))
        self.assertEqual(result.returncode, 0, result.stdout)
        record_dir = self.work / 'deployments' / self.env['PROJECT']
        record_dir.mkdir(parents=True, exist_ok=True)
        (record_dir / 'first-run-evidence-sha256-current.json').write_text(json.dumps({
            'mode': 'run', 'status': 'SUCCESS', 'image_digest': self.env['IMAGE_REF'], 'run_id': 'first-run-fixture'}))
        result = self.run_phase('00-preflight.sh', **self.launch_inputs(),
                                PMAX_ANCHOR_CHECKOUT='', PMAX_ANCHOR_CONFIG='')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(yaml.safe_load(Path(self.env['U11_REMOTE_CONFIG']).read_text()).get('storage'), 'window')
        (record_dir / 'resume-evidence-sha256-current.json').write_text(json.dumps(self.whole_completion()))
        result = self.run_phase('00-preflight.sh', **self.launch_inputs(),
                                PMAX_ANCHOR_CHECKOUT='', PMAX_ANCHOR_CONFIG='')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('PMAX_ANCHOR_CHECKOUT', result.stdout)
        remote_config = Path(self.env['U11_REMOTE_CONFIG'])
        data = yaml.safe_load(remote_config.read_text())
        data.pop('storage')
        remote_config.write_text(yaml.safe_dump(data))
        result = self.run_phase('00-preflight.sh', **self.launch_inputs())
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('upgrade requires an explicit storage key', result.stdout)


    def test_phase89_checks_the_twin_proof_against_this_launchs_exports(self):
        # The record holds the proof of the population run this launch's
        # phase 75 exported; phase 89 takes the run id and T from the shell.
        for values, needle in (({'POPULATION_RUN_ID': ''}, 'requires the population run id and T phase 75'),
                               ({'POPULATION_T': ''}, 'requires the population run id and T phase 75'),
                               ({'POPULATION_RUN_ID': 'run-2026-09-18-20260918-090000000000-l75-other'},
                                'another population run'),
                               ({'POPULATION_T': '2026-09-18T07:00:00.000000Z'}, 'another T'),
                               ({'RUN_DAY': '2026-09-19'}, 'another run day')):
            with self.subTest(values=values):
                self.rehearsal()
                self.log.write_text('')
                result = self.run_phase('89-retention.sh', **values)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle, result.stdout)
                self.assertFalse(any(c['command'] in ('gcloud', 'bq', 'retention_sql') or
                                     (c['command'] == 'uv' and 'retention' in c['args']) for c in self.calls()))
        # A first install's record carries the not-applicable status and needs
        # no export.
        self.rehearsal(anchor_rehearsal_applicable=False, anchor_rehearsal_status='not applicable: no previous image',
                       anchor_rebuild_passed=None, twin_restored=None, twin_diff_passed=None,
                       release_proof_passed=None, proof={'status': 'not applicable: no previous image'})
        self.seed_options()
        result = self.run_phase('89-retention.sh', UPGRADE='0', POPULATION_RUN_ID='', POPULATION_T='')
        self.assertEqual(result.returncode, 0, result.stdout)
        result = self.run_phase('89-retention.sh', POPULATION_RUN_ID='', POPULATION_T='')
        self.assertNotEqual(result.returncode, 0, result.stdout)

    # The re-check before the retention apply and the resume
    # (deploy/phases/release-proof.sh, deploy/lib/release_proof.py), on the
    # shim's answers for the live publication and the ledger since T.
    def recheck_calls(self):
        """The three reads of the re-check, in the order they were made."""
        return [c for c in self.calls() if (c['command'] == 'gcloud' and c['args'][:3] == ['run', 'jobs', 'describe']
                                            and any('containers[0].image' in a for a in c['args']))
                or (c['command'] == 'bq' and ('AS run_rows' in c['args'][-1]
                                              or 'event_ts >= TIMESTAMP(@t)' in c['args'][-1]))]

    def assert_read_only(self):
        """No execution started and no statement that writes sent."""
        self.assertFalse(any(c['args'][:3] == ['run', 'jobs', 'execute'] for c in self.calls()))
        for call in self.recheck_calls():
            self.assertEqual(call['impersonation'], '')
            if call['command'] == 'bq':
                self.assertRegex(call['args'][-1], r'^(SELECT|WITH) ')
                self.assertNotRegex(call['args'][-1], r'\b(INSERT|MERGE|UPDATE|DELETE|CREATE|DROP|ALTER)\b')

    def test_phase89_rechecks_the_publication_directly_before_the_apply(self):
        self.rehearsal()
        self.seed_options()
        result = self.run_phase('89-retention.sh')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('PROOF  RE-CHECK  the job runs', result.stdout)
        calls = self.calls()
        reads = [calls.index(c) for c in self.recheck_calls()]
        self.assertEqual(len(reads), 3)
        [apply] = [i for i, c in enumerate(calls) if c['command'] == 'uv' and 'retention' in c['args']]
        self.assertIn('--apply', calls[apply]['args'])
        self.assertLess(reads[-1], apply)
        self.assertTrue(any(c['command'] == 'retention_sql' and c['args'][0].startswith('ALTER TABLE')
                            for c in calls))
        # The apply takes the launch's values as arguments.
        args = calls[apply]['args']
        for flag, value in (('--run-day', self.env['RUN_DAY']), ('--population-run-id', self.POPULATION_RUN_ID),
                            ('--population-t', self.POPULATION_T)):
            self.assertEqual(args[args.index(flag) + 1], value)
        self.assert_read_only()
        # A publish by hand under another run id between phase 75 and phase 89, a
        # table whose row count moved, an empty table that gained rows, a run by
        # hand in the ledger since T and a job on another image: no ALTER.
        other_image = self.RETENTION_IMAGE[:-64] + 'd' * 64
        for values, needle in (
                ({'U11_FAULT': 'recheck_publish_by_hand'}, "carries the run 'run-2026-09-18-20260918-090000000000'"),
                ({'U11_FAULT': 'recheck_rows_moved'}, 'rows, not the 10 phase 75 counted'),
                ({'U11_FAULT': 'recheck_empty_gained'}, 'product_groups was empty when phase 75 counted it'),
                ({'U11_FAULT': 'recheck_untagged_run'}, 'has a ledger row since T'),
                ({'U11_FAULT': 'recheck_dry_run_skipped'}, f"the dry run {self.DRY_RUN} ended 'SKIPPED'"),
                ({'U11_FAULT': 'recheck_second_candidate'},
                 'carries a tag of this launch but is not the run phase 88 proved'),
                ({'U11_FAULT': 'recheck_ledger_blank'}, 'the ledger read printed nothing, which is no answer'),
                ({'U11_JOB_IMAGE': other_image}, f"the job runs the image '{other_image}'"),
                ({'ANCHOR_RUN_TAG': ''}, 'needs the tags phase 88 of this launch gave'),
                ({'ANCHOR_REBUILD_RUN_ID': ''}, "proved for the anchor's twin rebuild"),
                ({'DRY_RUN_RUN_ID': self.ANCHOR_RUN}, 'proved for the dry run'),
                ({'POPULATION_TABLE_ROWS': ''}, 'POPULATION_TABLE_ROWS are not all set')):
            with self.subTest(values=values):
                self.seed_options()
                self.log.write_text('')
                result = self.run_phase('89-retention.sh', **values)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle, result.stdout)
                self.assertIn('phase 89 stopped before the retention apply', result.stdout)
                self.assertFalse(any(c['command'] == 'retention_sql' and c['args'][0].startswith('ALTER TABLE')
                                     for c in self.calls()))
                self.assertFalse(any(c['command'] == 'uv' and '--apply' in c['args'] for c in self.calls()))
                self.assert_read_only()

    def test_phase89_and_95_first_install_runs_no_recheck(self):
        self.rehearsal(anchor_rehearsal_applicable=False, anchor_rehearsal_status='not applicable: no previous image',
                       anchor_rebuild_passed=None, twin_restored=None, twin_diff_passed=None,
                       release_proof_passed=None, proof={'status': 'not applicable: no previous image'})
        self.seed_options()
        result = self.run_phase('89-retention.sh', UPGRADE='0', POPULATION_RUN_ID='', POPULATION_T='',
                                POPULATION_TABLE_ROWS='')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('release proof not applicable: no previous image', result.stdout)
        self.assertEqual(self.recheck_calls(), [])
        [apply] = [c['args'] for c in self.calls() if c['command'] == 'uv' and '--apply' in c['args']]
        self.assertNotIn('--population-run-id', apply)

    def test_phase89_and_95_first_install_and_its_continuation_run_no_recheck(self):
        # A first install, and the continuation of one, which is an upgrade
        # launch with no previous image to prove against. Phase 75 exported
        # nothing, so the population values are empty.
        empty = {'POPULATION_RUN_ID': '', 'POPULATION_T': '', 'POPULATION_TABLE_ROWS': ''}
        for values in ({'UPGRADE': '0'}, {'ANCHOR_REHEARSAL_REQUIRED': '0'}):
            with self.subTest(phase='89-retention.sh', values=values):
                self.rehearsal(anchor_rehearsal_applicable=False,
                               anchor_rehearsal_status='not applicable: no previous image',
                               anchor_rebuild_passed=None, twin_restored=None, twin_diff_passed=None,
                               release_proof_passed=None, proof={'status': 'not applicable: no previous image'})
                self.seed_options()
                self.log.write_text('')
                result = self.run_phase('89-retention.sh', **values, **empty)
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertIn('release proof not applicable: no previous image', result.stdout)
                self.assertNotIn('RE-CHECK', result.stdout)
                self.assertEqual(self.recheck_calls(), [])
                [apply] = [c['args'] for c in self.calls() if c['command'] == 'uv' and '--apply' in c['args']]
                self.assertEqual(apply[apply.index('--anchor-rehearsal-required') + 1], '0')
                self.assertNotIn('--population-run-id', apply)
            with self.subTest(phase='95-resume.sh', values=values):
                launch = self.resume_launch()
                self.seed_options(differing=False)
                if values.get('UPGRADE') == '0':
                    self.first_install_continuation()
                self.log.write_text('')
                result = self.run_phase('95-resume.sh', **launch, **values, **empty)
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertIn('release proof not applicable: no previous image', result.stdout)
                self.assertNotIn("holds this launch's twin proof", result.stdout)
                self.assertIn(f'PROOF  RESUME  the signed review names {self.POPULATION_RUN_ID}, the run that '
                              'published the live tables', result.stdout)
                self.assertNotIn('RE-CHECK', result.stdout)
                self.assertEqual(self.recheck_calls(), [])
                self.assertEqual(len(self.scheduler_calls('resume')), 1)

    def resume_launch(self):
        """Phase 95 of an upgrade launch whose phases 75 to 90 passed: its
        alert proof, observation floor and proof records; the run_phase values."""
        self.alert_proof()
        directory = self.work / 'deployments' / self.env['PROJECT']
        before = [{'row_count': '10', 'observed_days': '2', 'latest_observed_day': '2026-09-17'}]
        pass1 = directory / f"observation-before-sha256-current-{'f' * 32}-pass1.json"
        pass1.write_text(json.dumps(before))
        (directory / 'observation-before.json').write_text(json.dumps(before))
        self.seed_continuation()
        self.resume_proof()
        return dict(ALERT_PROVEN='1', PMAX_ALERT_CONFIRMED='1', PMAX_SKIPPED_ALERT_SILENT='1',
                    OBSERVATION_SQL='SELECT row_count FROM raw_observations', OBSERVATION_PASS1_RECORD=str(pass1))

    def scheduler_calls(self, leaf):
        return [c for c in self.calls() if c['args'][:3] == ['scheduler', 'jobs', leaf]]

    def test_phase95_rechecks_the_publication_and_leaves_the_scheduler_paused(self):
        values = self.resume_launch()
        # A publish under another run id between phase 89 and phase 95, and each
        # other difference: refused before any Scheduler write, so the job keeps
        # the zero retries of phase 60 and stays paused.
        other_image = self.env['IMAGE_REF'] + '-other'
        for fault, needle in (
                ({'U11_FAULT': 'recheck_publish_by_hand'}, "carries the run 'run-2026-09-18-20260918-090000000000'"),
                ({'U11_FAULT': 'recheck_rows_moved'}, 'rows, not the 10 phase 75 counted'),
                ({'U11_FAULT': 'recheck_empty_gained'}, 'product_groups was empty when phase 75 counted it'),
                ({'U11_FAULT': 'recheck_untagged_run'}, 'has a ledger row since T'),
                ({'U11_FAULT': 'recheck_dry_run_skipped'}, f"the dry run {self.DRY_RUN} ended 'SKIPPED'"),
                ({'U11_FAULT': 'recheck_ledger_blank'}, 'the ledger read printed nothing'),
                ({'CANDIDATE_REBUILD_RUN_ID': ''}, "proved for the candidate's twin rebuild"),
                ({'U11_JOB_IMAGE': other_image}, f"the job runs the image '{other_image}'")):
            with self.subTest(fault=fault):
                self.log.write_text('')
                result = self.run_phase('95-resume.sh', **values, **fault)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle, result.stdout)
                self.assertIn('phase 95 stopped before the resume, the Scheduler stays paused', result.stdout)
                self.assertEqual(self.scheduler_calls('resume'), [])
                self.assertEqual(self.scheduler_calls('update'), [])
                if '' in fault.values():
                    # A run id phase 88 proved is missing: refused before any read.
                    self.assertEqual(self.recheck_calls(), [])
                self.assert_read_only()
        # An untouched publication passes; the Scheduler gets its retries only
        # after the idle check and the re-check, then resumes.
        self.log.write_text('')
        result = self.run_phase('95-resume.sh', **values)
        self.assertEqual(result.returncode, 0, result.stdout)
        calls = self.calls()
        [update], [resume] = self.scheduler_calls('update'), self.scheduler_calls('resume')
        reads = [calls.index(c) for c in self.recheck_calls()]
        self.assertEqual(len(reads), 3)
        idle = [calls.index(c) for c in calls if c['args'][:3] == ['run', 'jobs', 'executions']
                and c['args'][3] == 'list']
        self.assertEqual(len(idle), 1)
        self.assertLess(idle[0], reads[0])
        self.assertLess(reads[-1], calls.index(update))
        self.assertLess(calls.index(update), calls.index(resume))
        self.assertLess(result.stdout.index('PROOF  RESUME'), result.stdout.index('PROOF  RE-CHECK'))
        self.assert_read_only()

    # The state check before the retention apply and before the resume
    # (assert_launch_state): what each difference says. The answers and their
    # changes are in deploy/tests/fakes/launch_state.py.
    JOB_CHANGED = 'the Job is not as phase 50 left it'
    SCHEDULER_CHANGED = 'the Scheduler job is not as phase 60 left it'
    POLICY_CHANGED = 'the failed-job alert policy is not as phase 90 left it'
    STATE_CHANGES = {
        'job arguments': ('job state differs (command and arguments)', JOB_CHANGED),
        'job environment': ('job state differs (environment)', JOB_CHANGED),
        'job secret version': ('job state differs (secret volume)', JOB_CHANGED),
        'scheduler state': ('Scheduler job differs (state)', SCHEDULER_CHANGED),
        'scheduler schedule': ('Scheduler job differs (schedule)', SCHEDULER_CHANGED),
        'scheduler time zone': ('Scheduler job differs (time zone)', SCHEDULER_CHANGED),
        'scheduler target': ('Scheduler job differs (target)', SCHEDULER_CHANGED),
        'scheduler method': ('Scheduler job differs (method)', SCHEDULER_CHANGED),
        'scheduler caller': ('Scheduler job differs (caller)', SCHEDULER_CHANGED),
        'policy disabled': ('failed-job alert policy differs (enabled)', POLICY_CHANGED),
        'policy state unset': ('failed-job alert policy differs (enabled)', POLICY_CHANGED),
        'policy channel': ('failed-job alert policy differs (notification channel)', POLICY_CHANGED),
        'policy missing': ('failed-job alert policy differs (missing)', POLICY_CHANGED),
    }
    # The rest of the check: (what changes in the launch, what it says).
    OTHER_CHANGES = (
        ({'CONFIG_GENERATION': '6'}, 'the config object has another generation than phase 65 recorded'),
        ({'U11_FAULT': 'config_drift'}, 'config object content changed since preflight'),
        ({'LAUNCH_PRODUCT_TREE': 'e' * 40}, 'the product folder at HEAD is not the one this launch started from'),
        ({'LAUNCH_PRODUCT_TREE': ''}, 'the product folder at HEAD is not the one this launch started from'),
        ({'OPERATOR_IDENTITY': 'other@example.test'}, 'is not the operator this launch started with'),
        ({'U11_FAULT': 'login_expired'}, 'the gcloud login of the operator gives no token'),
        ({'U11_FAULT': 'adc_mismatch'}, 'retention: ADC principal differs from the CLI account'),
    )

    def assert_state_refused(self, result, *needles):
        """The launch ended on a difference: named, without a value, before
        any retention statement, apply, re-check or Scheduler write."""
        self.assertNotEqual(result.returncode, 0, result.stdout)
        for needle in needles:
            self.assertIn(needle, result.stdout)
        for value in ('CHANGED-VALUE', 'TEST_CLI_TOKEN_NEVER_PRINT', 'TEST_ADC_TOKEN_NEVER_PRINT', '; deploying'):
            self.assertNotIn(value, result.stdout)
        self.assertFalse([c for c in self.calls() if c['command'] == 'retention_sql'])
        self.assertFalse([c for c in self.calls() if c['command'] == 'uv' and 'retention' in c['args']])
        self.assertEqual(self.recheck_calls(), [])
        self.assertEqual(self.scheduler_calls('update') + self.scheduler_calls('resume'), [])

    def test_the_resume_stops_on_each_change_of_the_job_the_scheduler_and_the_alert_policy(self):
        import launch_state
        self.assertEqual(set(self.STATE_CHANGES), set(launch_state.CHANGES) - {'policy channel by project number'})
        values = self.resume_launch()
        for change, (names, where) in self.STATE_CHANGES.items():
            with self.subTest(change=change):
                self.log.write_text('')
                result = self.run_phase('95-resume.sh', **values, U11_STATE_CHANGE=change)
                self.assert_state_refused(result, names, '95-resume stopped: ' + where)

    def test_the_resume_stops_on_a_change_of_the_config_the_operator_or_the_product_folder(self):
        values = self.resume_launch()
        for change, needle in self.OTHER_CHANGES:
            with self.subTest(change=change):
                self.log.write_text('')
                self.assert_state_refused(self.run_phase('95-resume.sh', **values, **change), needle)

    def test_the_retention_apply_stops_on_the_same_changes(self):
        self.rehearsal()
        self.seed_options()
        for change in ('job arguments', 'scheduler target', 'policy disabled'):
            with self.subTest(change=change):
                self.log.write_text('')
                names, where = self.STATE_CHANGES[change]
                self.assert_state_refused(self.run_phase('89-retention.sh', U11_STATE_CHANGE=change),
                                          names, '89-retention stopped: ' + where)
        for change, needle in self.OTHER_CHANGES:
            with self.subTest(change=change):
                self.log.write_text('')
                self.assert_state_refused(self.run_phase('89-retention.sh', **change), needle)

    def test_the_wait_takes_the_files_only_with_both_logins_of_the_operator(self):
        """The ready command itself, on the answers of both logins."""
        def ready(**values):
            return subprocess.run(['bash', '-c', 'set -euo pipefail; source "$1"; operator_login_works', 'bash',
                                   str(self.functions)], env={**self.env, **values}, text=True, capture_output=True)
        result = ready()
        self.assertEqual((result.returncode, result.stdout, result.stderr), (0, '', ''))
        for change, reason in (({'U11_FAULT': 'login_expired'}, 'the gcloud login of the operator gives no token'),
                               ({'U11_FAULT': 'adc_mismatch'}, 'ADC'),
                               ({'OPERATOR_IDENTITY': 'other@example.test'}, 'is not the operator')):
            with self.subTest(change=change):
                result = ready(**change)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertIn('the launch waits for a working login of', result.stderr)
                self.assertIn(reason, result.stderr)

    def test_a_login_that_hangs_ends_the_launch_after_fifteen_seconds(self):
        self.rehearsal()
        started = time.monotonic()
        result = self.run_phase('89-retention.sh', U11_FAULT='login_hangs')
        # The fake's login answers after a minute; the rest is the phase itself.
        self.assertLess(time.monotonic() - started, 55)
        self.assert_state_refused(result, 'gcloud gave no token within 15 seconds',
                                  'the gcloud login of the operator gives no token')

    def test_the_alert_policy_may_name_the_channel_by_the_project_number(self):
        values = self.resume_launch()
        result = self.run_phase('95-resume.sh', **values, PROJECT_NUMBER='1',
                                U11_STATE_CHANGE='policy channel by project number')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(len(self.scheduler_calls('resume')), 1)

    def test_an_expiry_put_back_after_the_retention_apply_stops_the_resume(self):
        values = self.resume_launch()
        [table, _] = self.seed_options()
        result = self.run_phase('95-resume.sh', **values)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('95-resume stopped: the retention is not as phase 89 left it; the Scheduler stays paused',
                      result.stdout)
        self.assertIn(f'ALTER TABLE `{table}`', result.stdout)
        self.assertFalse(any(c['command'] == 'retention_sql' and c['args'][0].startswith('ALTER TABLE')
                             for c in self.calls()))
        self.assertEqual(self.scheduler_calls('update') + self.scheduler_calls('resume'), [])

    def test_phase89_applies_the_change_list_the_stop_showed_and_no_other(self):
        self.rehearsal()
        [table, other] = self.seed_options()
        shown = self.shown_changes(self.env['CONFIG_LOCAL'])
        def apply(**values):
            self.log.write_text('')
            return self.run_phase('89-retention.sh', **values)
        def altered():
            return [c['args'][0] for c in self.calls() if c['command'] == 'retention_sql'
                    and c['args'][0].startswith('ALTER TABLE')]
        # Without the hash the apply is never started.
        for value in ('', 'not-a-hash'):
            result = apply(RETENTION_SHOWN_SHA256=value)
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn('phase 89 requires the sha256 of the change list phase 85 of this launch showed', result.stdout)
            self.assertFalse(any(c['command'] == 'uv' and 'retention' in c['args'] for c in self.calls()))
        # A table changed since the stop: no statement and no record.
        options = json.loads(self.state.read_text())
        self.state.write_text(json.dumps({**options, table: 31}))
        result = apply(RETENTION_SHOWN_SHA256=shown)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('the change list is not the one that was shown', result.stdout)
        self.assertEqual(altered(), [])
        self.assertFalse((self.work / 'deployments' / self.env['PROJECT'] / f'retention-{self.RETENTION_KEY}.json').exists())
        self.state.write_text(json.dumps(options))
        result = apply(RETENTION_SHOWN_SHA256=shown)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(len(altered()), 2)
        [call] = [c['args'] for c in self.calls() if c['command'] == 'uv' and 'retention' in c['args']]
        self.assertEqual(call[call.index('--shown-changes-sha256') + 1], shown)
        self.assertEqual(call[call.index('--launch-day') + 1], self.env['LAUNCH_DAY'])

    def lock_driver(self):
        """The ladder driver with empty phases, the 10-apis one of a live
        launch without end, and the folder of its records."""
        command, env, records = self.make_followup_driver()
        for phase in (records.parents[1] / 'deploy/phases').glob('[0-9]*.sh'):
            phase.unlink()
            phase.write_text(':\n')
        (records.parents[1] / 'deploy/phases/10-apis.sh').write_text('while [[ "$PLAN" -eq 0 ]]; do sleep 0.1; done\n')
        return command, env, records

    def start_launch(self, command, env):
        """A launch that has taken the lock and waits in phase 10."""
        out = self.work / 'running.out'
        with out.open('w') as stream:
            launch = subprocess.Popen(command, env=env, stdin=subprocess.DEVNULL, stdout=stream,
                                      stderr=subprocess.STDOUT)
        self.addCleanup(launch.wait)
        self.addCleanup(launch.kill)
        deadline = time.monotonic() + 120
        while 'PHASE 10-apis' not in out.read_text():
            self.assertIsNone(launch.poll(), out.read_text())
            self.assertLess(time.monotonic(), deadline, out.read_text())
            time.sleep(0.1)
        return launch

    def test_a_second_launch_is_refused_while_one_runs_and_reads_and_changes_nothing(self):
        command, env, records = self.lock_driver()
        running = self.start_launch(command, env)
        def records_now():
            return {path.name: (path.read_bytes(), path.stat().st_mtime_ns) for path in records.iterdir()}
        before = records_now()
        self.log.write_text('')
        second = subprocess.run(command, env=env, text=True, capture_output=True, stdin=subprocess.DEVNULL, timeout=120)
        self.assertNotEqual(second.returncode, 0, second.stdout)
        self.assertIn('another launch is working on deployments/test-pmax-project; this one read and changed nothing',
                      second.stderr)
        self.assertNotIn('PHASE ', second.stdout)
        self.assertEqual([c['args'][:3] for c in self.calls() if c['command'] != 'uv'], [])
        self.assertEqual(records_now(), before)
        # A plan beside it takes no lock.
        plan = subprocess.run([*command, '--plan'], env=env, text=True, capture_output=True, stdin=subprocess.DEVNULL,
                              timeout=120)
        self.assertIn('PHASE 20-datasets-buckets', plan.stdout, plan.stderr)
        self.assertIsNone(running.poll())

    def test_a_launch_starts_after_one_that_was_killed(self):
        command, env, records = self.lock_driver()
        running = self.start_launch(command, env)
        running.kill()
        running.wait()
        # The sleep of the killed launch's phase may hold the lock a moment longer.
        time.sleep(1)
        self.assertTrue((records / 'launch.lock').exists())
        self.start_launch(command, env)

    def test_a_launch_refuses_a_lock_that_is_a_link(self):
        command, env, records = self.lock_driver()
        (records / 'launch.lock').symlink_to(self.work / 'elsewhere')
        result = subprocess.run(command, env=env, text=True, capture_output=True, stdin=subprocess.DEVNULL, timeout=120)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('launch.lock is a link', result.stderr)
        self.assertFalse((self.work / 'elsewhere').exists())

    def test_phase95_validates_the_proof_again_before_the_resume(self):
        values = self.resume_launch()
        # A record put back from an earlier launch of the same image, and a
        # record without the proof, are refused before any read.
        earlier = self.release_proof(self.env['IMAGE_REF'], run_day='2026-09-17',
                                     population_run_id='run-2026-09-17-20260917-000000000000-l75-owner',
                                     population_t='2026-09-17T06:00:00.000000Z')
        for updates, needle in (({'proof': earlier}, 'another'), ({'proof': None}, 'holds no release proof'),
                                ({'release_proof_passed': False}, 'incomplete rehearsal')):
            with self.subTest(updates=list(updates)):
                self.resume_proof(**updates)
                self.log.write_text('')
                result = self.run_phase('95-resume.sh', **values)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("the phase-88 rehearsal record is not this launch's", result.stdout)
                self.assertIn(needle, result.stdout)
                self.assertEqual(self.recheck_calls(), [])
                self.assertEqual(self.scheduler_calls('resume'), [])
        # The launch's own values come from its shell, never from a record.
        self.resume_proof()
        for missing in ('POPULATION_RUN_ID', 'POPULATION_T'):
            with self.subTest(missing=missing):
                self.log.write_text('')
                result = self.run_phase('95-resume.sh', **values, **{missing: ''})
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('missing: ', result.stdout)
                self.assertEqual(self.scheduler_calls('resume'), [])

    def test_phase95_takes_only_a_review_of_the_run_that_published(self):
        self.check_phase95_review({})

    def test_phase95_of_a_first_install_takes_only_a_review_of_the_run_that_published(self):
        self.check_phase95_review({'UPGRADE': '0', 'POPULATION_RUN_ID': '', 'POPULATION_T': '',
                                   'POPULATION_TABLE_ROWS': ''})

    def check_phase95_review(self, shape):
        values = {**self.resume_launch(), **shape}
        if shape:
            self.first_install_continuation()
        self.seed_options(differing=False)
        image, records = self.env['IMAGE_REF'], self.work / 'deployments' / self.env['PROJECT']
        published = records / 'published-run-evidence-sha256-current.json'
        rebuild = 'rebuild-2026-09-18-20260918-040000000000'
        def refused(needle):
            self.log.write_text('')
            result = self.run_phase('95-resume.sh', **values)
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn(needle, result.stdout)
            self.assertIn('phase 95 stopped before the resume, the Scheduler stays paused', result.stdout)
            self.assertEqual(self.scheduler_calls('resume') + self.scheduler_calls('update'), [])
            self.assertEqual(self.recheck_calls(), [])
        # The review names phase 70's rebuild, and phase 75 recorded the run that published.
        self.review_validation(image=image)
        record = published.read_bytes()
        self.review_validation(image=image, run_id=rebuild)
        published.write_bytes(record)
        self.env['PUBLISHED_RUN_RECORD_SHA256'] = hashlib.sha256(record).hexdigest()
        refused(f'the signed review names the run {rebuild}, and the run that published is {self.POPULATION_RUN_ID}')
        # Review and record agree on a run that is not the population run of the launch.
        if not shape:
            self.review_validation(image=image, run_id='run-2026-09-18-20260918-090000000000')
            refused(f'and the population run phase 75 proved is {self.POPULATION_RUN_ID}')
        # Other bytes than phase 75 of this launch wrote.
        self.review_validation(image=image)
        published.write_bytes(record + b'\n')
        refused("is not the one this launch wrote: its sha256 differs")
        # Another start of the same run.
        self.review_validation(image=image)
        value = {**json.loads(record), 'started_at': '2026-09-18T07:59:59Z'}
        published.write_text(json.dumps(value))
        self.env['PUBLISHED_RUN_RECORD_SHA256'] = hashlib.sha256(published.read_bytes()).hexdigest()
        refused('the signed review names the start')
        self.review_validation(image=image)
        self.log.write_text('')
        result = self.run_phase('95-resume.sh', **values)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(len(self.scheduler_calls('resume')), 1)

    def test_phase89_and_95_plan_print_the_validation_requirement_without_its_sha256(self):
        # A plan validates no review, so the sha256 a live launch keeps after
        # phase 85 is neither set nor asked for.
        self.assertNotIn('REVIEW_VALIDATION_SHA256', self.env)
        for phase, needle in (('89-retention.sh', 'PLAN  phase 89 requires '),
                              ('95-resume.sh', 'to be the validation phase 85 of this launch wrote, by its sha256')):
            with self.subTest(phase=phase):
                self.log.write_text('')
                result = self.run_phase(phase, PLAN='1', ALERT_PROVEN='1', REVIEW_RECORDED='1',
                                        OBSERVATION_SQL='SELECT row_count FROM raw_observations')
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle, result.stdout)
                self.assertIn('signed-review-validation-', result.stdout)

    def test_phase89_and_95_plan_print_the_recheck_and_the_lint_passes(self):
        for phase, needles in (('89-retention.sh', ('PLAN  RE-CHECK  require the job on', '--population-run-id')),
                               ('95-resume.sh', ('PLAN  RESUME  require', 'PLAN  RE-CHECK  require the job on'))):
            with self.subTest(phase=phase):
                self.log.write_text('')
                result = self.run_phase(phase, PLAN='1', ALERT_PROVEN='1', REVIEW_RECORDED='1',
                                        OBSERVATION_SQL='SELECT row_count FROM raw_observations')
                self.assertEqual(result.returncode, 0, result.stdout)
                out = result.stdout
                for needle in needles:
                    self.assertIn(needle, out)
                self.assertIn('--label=stage:ladder-' + phase[:2], out)
                self.assertIn('event_ts >= TIMESTAMP(@t)', out)
                self.assertEqual(self.recheck_calls(), [])
                if phase.startswith('95'):
                    # The idle check, the proof and the re-check, then the
                    # first Scheduler write, then the resume.
                    idle = out.index('PLAN  gcloud scheduler jobs describe pmax-pack-daily')
                    self.assertLess(idle, out.index('PLAN  95-resume refuses unless PAUSED'))
                    self.assertLess(out.index('PLAN  95-resume refuses unless PAUSED'), out.index('PLAN  RESUME'))
                    self.assertLess(out.index('PLAN  RESUME'), out.index('PLAN  RE-CHECK'))
                    self.assertLess(out.index('PLAN  RE-CHECK'), out.index('gcloud scheduler jobs update'))
                    self.assertLess(out.index('gcloud scheduler jobs update'), out.index('gcloud scheduler jobs resume'))
                    self.assertIn(' --max-doublings=5 ', out)
                else:
                    self.assertLess(out.index('PLAN  RE-CHECK'), out.index('--apply'))
                plan = self.work / f'phase{phase[:2]}-plan.out'
                # Phase 95's own observation read before the step is linted with
                # the whole ladder's plan; here the idle check, the step and the
                # Scheduler writes are.
                plan.write_text(out if phase.startswith('89') else
                                out[idle:out.index('\n', out.index('gcloud scheduler jobs resume')) + 1])
                lint = subprocess.run([sys.executable, str(root / 'scripts/lint_plan_commands.py'), str(plan)],
                                      capture_output=True, text=True, stdin=subprocess.DEVNULL)
                self.assertEqual(lint.returncode, 0, lint.stdout + lint.stderr)

    def test_phase89_signed_review_refuses_before_retention_calls(self):
        self.rehearsal()
        result = self.run_phase('89-retention.sh', REVIEW_RECORDED='0')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('phase 89 requires the signed review from phase 85', result.stdout)
        self.assertFalse(any(c['command'] in ('bq', 'retention_sql') or
                             (c['command'] == 'uv' and 'retention' in c['args']) for c in self.calls()))

    def test_phase68_incremental_numeric_confirmation_refuses_before_mutation(self):
        self.set_storage('incremental')
        result = self.run_phase('68-migration.sh', PMAX_RETENTION_CONFIRMED='91')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('phase 68 incremental clearing requires PMAX_RETENTION_CONFIRMED=never', result.stdout)
        self.assertFalse(any(c['command'] in ('bq', 'retention_sql') or
                             (c['command'] == 'uv' and 'pmax-pack' in c['args']) for c in self.calls()))

    def test_phase68_fixed_drop_names_are_literal_and_not_folder_derived(self):
        source = (root / 'deploy/phases/68-migration.sh').read_text()
        match = re.search(r'for view in (.*?);\s*do', source, re.S)
        self.assertIsNotNone(match, 'fixed literal DROP loop is missing')
        words = shlex.split(match.group(1).replace('\\\n', ' '))
        self.assertEqual(words, ['v_asset_performance', 'v_campaign_truth', 'v_cohort_asset',
            'v_cohort_asset_group', 'v_cohort_campaign', 'v_performance_asset',
            'v_performance_asset_group', 'v_performance_campaign'])
        self.assertNotRegex(match.group(1), r'\$|\*|\?|\bls\b|\bfind\b')

    def test_phase68_combined_faults_pin_refusal_order(self):
        for fault, reviewed, expected, forbidden in [
            ('scheduler', '0', 'requires a PAUSED Scheduler', 'PMAX_MIGRATION_REVIEWED'),
            ('lease_execution', '0', 'requires PMAX_MIGRATION_REVIEWED=1', 'live lease:'),
            ('lease_execution', '1', 'live lease:', 'running execution'),
        ]:
            with self.subTest(fault=fault, reviewed=reviewed):
                self.log.write_text('')
                result = self.run_phase('68-migration.sh', U11_FAULT=fault, PMAX_MIGRATION_REVIEWED=reviewed)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(expected, result.stdout)
                self.assertNotIn(forbidden, result.stdout)
                self.assertFalse(any(c['args'][:4] == ['run', 'jobs', 'executions', 'list'] for c in self.calls()))
                self.assertFalse(any(c['command'] in ('bq', 'retention_sql') for c in self.calls()))

    def test_retention_operator_identity_is_captured_and_impersonation_cleared(self):
        self.set_storage('incremental')
        self.seed_options()
        result = self.run_phase('68-migration.sh', CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT=self.env['RUNTIME_SA'])
        self.assertEqual(result.returncode, 0, result.stdout)
        migration = self.work / 'deployments' / self.env['PROJECT'] / f'migration-{self.RETENTION_KEY}.json'
        record = json.loads(migration.read_text())
        self.assertEqual(record.get('retention_operator_account'), 'operator@example.test')
        self.assertEqual(record.get('retention_operator_impersonation'), '')
        self.assertIs(record.get('retention_operator_adc_verified'), True)
        self.assertEqual(record.get('clearing_migration_record'), str(migration))
        self.assertIs(record.get('migration_reviewed'), True)
        self.rehearsal()
        result = self.run_phase('89-retention.sh', CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT=self.env['RUNTIME_SA'])
        self.assertEqual(result.returncode, 0, result.stdout)
        record = json.loads((migration.parent / f'retention-{self.RETENTION_KEY}.json').read_text())
        self.assertEqual(record.get('retention_operator_account'), 'operator@example.test')
        self.assertEqual(record.get('retention_operator_impersonation'), '')
        self.assertIs(record.get('retention_operator_adc_verified'), True)
        self.assertIs(record['attempts'][-1].get('retention_operator_adc_verified'), True)
        retention_calls = [c for c in self.calls() if c['command'] == 'uv' and 'retention' in c['args']]
        self.assertTrue(retention_calls)
        self.assertTrue(all(c['impersonation'] == '' for c in retention_calls), retention_calls)

    def test_runtime_or_empty_account_cannot_apply_retention(self):
        self.rehearsal()
        for phase in ('68-migration.sh', '89-retention.sh'):
            for fault in ('runtime_operator', 'empty_operator'):
                with self.subTest(phase=phase, fault=fault):
                    self.log.write_text('')
                    result = self.run_phase(phase, U11_FAULT=fault)
                    self.assertNotEqual(result.returncode, 0, result.stdout)
                    self.assertIn('retention operator account must be set and differ from the runtime service account', result.stdout)
                    self.assertFalse(any(c['command'] in ('bq', 'retention_sql') for c in self.calls()))

    def test_phase68_live_ddl_labels_and_execution_heading(self):
        result = self.run_phase('68-migration.sh')
        self.assertEqual(result.returncode, 0, result.stdout)
        queries = [c['args'] for c in self.calls() if c['command'] == 'bq']
        for args in queries:
            for label in ('--label=app:pmax', '--label=env:prod', '--label=stage:ladder-68'):
                self.assertIn(label, args)
            self.assertTrue(any(re.fullmatch(r'--label=run_id:[a-z0-9_-]+', arg) for arg in args))
            self.assertTrue(any(arg.startswith('--maximum_bytes_billed=') for arg in args))
        import create_added_tables
        from pmax_pack import cli
        from pmax_pack.runner import load_manifest
        created = sum(role == 'raw' for role, _ in rollback_release.ADDED_TABLES)
        ddl = create_added_tables.ddl_steps(load_manifest(cli._MANIFEST_PATH))
        stand_ins = len(create_added_tables.stand_ins(load_config(self.env['CONFIG_LOCAL'])))
        self.assertEqual(sum(line.startswith('EXECUTE  ') for line in result.stdout.splitlines()),
                         len(ddl) + created + stand_ins)

    def test_anchor_cohort_preflight_requires_matching_ops_dataset(self):
        saved = self.work / 'anchor-other-ops.yaml'
        data = yaml.safe_load(self.config.read_text())
        data['datasets']['ops'] = 'pmax_rehearsal_ops'
        saved.write_text(yaml.safe_dump(data))
        result = self.run_phase('00-preflight.sh', **self.launch_inputs(), PMAX_ANCHOR_CONFIG=str(saved))
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('anchor config datasets.ops must match the current deployment', result.stdout)
        self.assertFalse(any(c['command'] == 'uv' and 'probe' in c['args'] for c in self.calls()))


    def test_an_upgrade_accepts_the_recorded_public_anchor_commit(self):
        result = self.run_phase('00-preflight.sh', **self.launch_inputs(), U11_FAULT='public_anchor',
                                extra='printf "ANCHOR_KIND=%s\\n" "$ANCHOR_SOURCE_KIND"')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('ANCHOR_KIND=public', result.stdout)
        self.assertTrue(any(c['command'] == 'git' for c in self.calls()))



    def first_deploy_progress(self, stage, image=None):
        """A first deploy of IMAGE that reached STAGE and stopped: its
        continuation names it unfinished, its Job runs it, and its records
        stand to that stage."""
        image = image or self.env['IMAGE_REF']
        key = image.rsplit('@', 1)[-1].replace(':', '-')
        directory = self.work / 'deployments' / self.env['PROJECT']
        self.seed_continuation(upgrade=False)
        (directory / f'first-run-evidence-{key}.json').write_text(json.dumps({
            'image_digest': image, 'status': 'SUCCESS', 'run_id': 'first-run-fixture', 'mode': 'run'}))
        if stage >= 85:
            (directory / f'signed-review-validation-{key}.json').write_text(json.dumps({
                'validated': True, 'image_digest': image, 'run_id': 'first-run-fixture'}))
        if stage >= 89:
            (directory / f'rehearsal-evidence-{key}.json').write_text(json.dumps({
                'rehearsal_passed': True, 'image_digest': image, 'anchor_rehearsal_applicable': False}))
            (directory / f'retention-{key}.json').write_text(json.dumps({'digest': image, 'attempts': []}))
        return directory

    def test_first_deploy_retry_after_88_and_90_keeps_continuation(self):
        for failed_phase in (88, 90):
            with self.subTest(failed_phase=failed_phase):
                self.first_deploy_progress(failed_phase - 1)
                result = self.run_phase('00-preflight.sh', **self.launch_inputs(),
                    PMAX_ANCHOR_CHECKOUT='', PMAX_ANCHOR_CONFIG='',
                    extra='printf "CONTINUATION=%s ANCHOR_REQUIRED=%s\\n" "$FIRST_DEPLOY_CONTINUATION" "$ANCHOR_REHEARSAL_REQUIRED"')
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertIn('CONTINUATION=1 ANCHOR_REQUIRED=0', result.stdout)

    def test_continuation_missing_remote_storage_uses_window_default(self):
        self.first_deploy_progress(85)
        data = yaml.safe_load(self.config.read_text())
        data.pop('storage')
        Path(self.env['U11_REMOTE_CONFIG']).write_text(yaml.safe_dump(data))
        result = self.run_phase('00-preflight.sh', **self.launch_inputs(),
            PMAX_ANCHOR_CHECKOUT='', PMAX_ANCHOR_CONFIG='',
            extra='printf "CONTINUATION=%s STORAGE=%s\\n" "$FIRST_DEPLOY_CONTINUATION" "$STORAGE"')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('CONTINUATION=1 STORAGE=window', result.stdout)
        self.assertNotIn('storage', yaml.safe_load(Path(self.env['U11_REMOTE_CONFIG']).read_text()))

    def test_resume_completion_is_digest_bound_and_new_digest_needs_anchor(self):
        directory = self.first_deploy_progress(90)
        unrelated = directory / 'resume-evidence-sha256-older.json'
        unrelated.write_text(json.dumps({'image_digest': 'test-image@sha256:older', 'resumed': True}))
        result = self.run_phase('00-preflight.sh', **self.launch_inputs(),
                                PMAX_ANCHOR_CHECKOUT='', PMAX_ANCHOR_CONFIG='')
        self.assertEqual(result.returncode, 0, result.stdout)
        (directory / 'resume-evidence-sha256-current.json').write_text(json.dumps(self.whole_completion()))
        for image in (self.env['IMAGE_REF'], self.env['IMAGE_REF'].replace(':current', ':new')):
            with self.subTest(image=image):
                inputs = self.launch_inputs()
                result = self.run_phase('00-preflight.sh', **inputs,
                    IMAGE_REF=image, PMAX_IMAGE_REF=image, PMAX_ANCHOR_CHECKOUT='', PMAX_ANCHOR_CONFIG='')
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('an upgrade requires PMAX_ANCHOR_CHECKOUT', result.stdout)

    def test_forged_or_malformed_resume_marker_refuses(self):
        directory = self.first_deploy_progress(90)
        marker = directory / 'resume-evidence-sha256-current.json'
        shapes = {
            'wrong_digest': json.dumps({'image_digest': 'test-image@sha256:older', 'resumed': True}),
            'resumed_false': json.dumps({'image_digest': self.env['IMAGE_REF'], 'resumed': False}),
            'resumed_string': json.dumps({'image_digest': self.env['IMAGE_REF'], 'resumed': 'true'}),
            'list': json.dumps([{'image_digest': self.env['IMAGE_REF'], 'resumed': True}]),
            'malformed': '{"image_digest": ',
        }
        for shape, text in shapes.items():
            with self.subTest(shape=shape):
                marker.write_text(text)
                result = self.run_phase('00-preflight.sh', **self.launch_inputs(),
                                        PMAX_ANCHOR_CHECKOUT='', PMAX_ANCHOR_CONFIG='')
                combined = result.stdout
                self.assertNotEqual(result.returncode, 0, combined)
                self.assertIn('ladder continuation state is malformed' if shape in ('list', 'malformed')
                              else 'invalid continuation completion evidence', combined)
                self.assertNotIn('Traceback', combined)
                self.assertNotIn('an upgrade requires PMAX_ANCHOR_CHECKOUT', combined)

    def test_every_launch_of_an_upgrade_verifies_the_anchor_checkout_in_phase_00(self):
        # Any launch can reach phases that run the anchor's code, so phase 00
        # verifies the checkout in the first one, whose Job still runs the
        # anchor, and in a later one, whose Job runs the candidate.
        first = {'CONFIG_FILE': '', 'IMAGE_REF': '', 'U11_JOB_IMAGE': 'test-image@sha256:anchor'}
        for later in (False, True):
            for case, values, needle in [
                ('no checkout', {'PMAX_ANCHOR_CHECKOUT': ''}, 'an upgrade requires PMAX_ANCHOR_CHECKOUT'),
                ('untracked file', {'U11_FAULT': 'anchor_untracked_src'}, 'anchor checkout must be clean'),
                ('changed file', {'U11_FAULT': 'anchor_tracked'}, 'anchor checkout must be clean'),
                ('another commit', {'U11_FAULT': 'wrong_anchor'},
                 'anchor source commit does not match rollback-anchor.txt'),
            ]:
                with self.subTest(later=later, case=case):
                    self.log.write_text('')
                    if later:
                        result = self.run_phase('00-preflight.sh', **self.launch_inputs(), **values)
                    else:
                        self.anchor_record()
                        result = self.preflight(**first, **values)
                    self.assertNotEqual(result.returncode, 0, result.stdout)
                    self.assertIn(needle, result.stdout)
                    self.assertFalse(any(c['command'] == 'uv' and 'probe' in c['args'] for c in self.calls()))
        self.log.write_text('')
        self.anchor_record()
        result = self.preflight(**first)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertTrue(any(c['command'] == 'git' and 'status' in c['args'] for c in self.calls()))

    UNSIGNED_UPGRADE = {'CONFIG_FILE': '', 'IMAGE_REF': '', 'U11_JOB_IMAGE': 'test-image@sha256:anchor'}

    def cloud_writes(self):
        """Every call of the log that is not a read: phase 00 reads only."""
        reads = ('describe', 'list', 'get-ancestors')
        writes = []
        for call in self.calls():
            args = call['args']
            if call['command'] == 'gcloud':
                if any(verb in args[:4] for verb in reads) or (args[:2] == ['storage', 'cp']
                                                                and args[2].startswith('gs://')):
                    continue
                if args[:3] == ['config', 'get', 'account']:
                    continue
                writes.append(call)
            elif call['command'] == 'bq' and 'INFORMATION_SCHEMA.JOBS' not in ' '.join(args):
                writes.append(call)
        return writes

    def job_history_reads(self):
        return [c for c in self.calls() if c['command'] == 'bq' and 'INFORMATION_SCHEMA.JOBS' in ' '.join(c['args'])]

    def test_phase00_reads_the_characterization_list_strictly_on_every_upgrade_launch(self):
        # Phase 75 needs the list; phase 00 reads it as strictly, so a launch
        # without it stops before phases 10 to 65 change the project. A plan
        # reads it too: the file is local.
        listing = self.work / 'deployments' / self.env['PROJECT'] / 'source-characterization-rows.json'
        elsewhere = self.work / 'elsewhere.json'
        elsewhere.write_text('{}')
        shapes = {
            'missing': None,
            'link': 'link',
            'not JSON': '{"breakdown_product": ',
            'not an object of sources': '[]',
            'account with a leading zero': '{"breakdown_product": {"0123": {"2026-09-16": 3}}}',
            'day in another form': '{"breakdown_product": {"123": {"2026-9-16": 3}}}',
            'key named twice': '{"breakdown_product": {"123": {"2026-09-16": 3, "2026-09-16": 4}}}',
            'negative rows': '{"breakdown_product": {"123": {"2026-09-16": -1}}}',
        }
        for plan in ('0', '1'):
            for shape, content in shapes.items():
                with self.subTest(plan=plan, shape=shape):
                    self.anchor_record()
                    listing.unlink()
                    if content == 'link':
                        listing.symlink_to(elsewhere)
                    elif content is not None:
                        listing.write_text(content)
                    self.log.write_text('')
                    result = self.preflight(**self.UNSIGNED_UPGRADE, PLAN=plan)
                    self.assertNotEqual(result.returncode, 0, result.stdout)
                    [stop] = [line for line in result.stdout.splitlines() if line.startswith('phase 00: ')]
                    self.assertIn('source-characterization-rows.json', stop)
                    self.assertIn('phase 00 stopped before any change to the project', result.stdout)
                    self.assertNotIn('Traceback', result.stdout)
                    self.assertEqual(self.job_history_reads(), [])
                    self.assertEqual(self.cloud_writes(), [])
                    self.assertFalse(any(c['command'] == 'uv' and 'probe' in c['args'] for c in self.calls()))
                    self.assertNotIn('PLAN  credential probe', result.stdout)
                    listing.unlink(missing_ok=True)
        # An empty object says the characterization counted no rows.
        for content in ('{}', '{"breakdown_product": {"123": {"2026-09-16": 3}}}'):
            with self.subTest(content=content):
                listing.write_text(content)
                self.log.write_text('')
                result = self.preflight(**self.UNSIGNED_UPGRADE)
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertIn('CHECK  source characterization list', result.stdout)
                self.assertEqual(len(self.job_history_reads()), 1)
        # A first install has no anchor to prove against and reads neither.
        listing.unlink()
        self.log.write_text('')
        result = self.preflight(UPGRADE='0', CONFIG_FILE=str(self.config), PMAX_ANCHOR_CHECKOUT='',
                                PMAX_ANCHOR_CONFIG='')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('release proof not applicable', result.stdout)
        self.assertEqual(self.job_history_reads(), [])

    def test_phase00_reads_the_job_history_as_the_operator_and_stops_on_a_refusal(self):
        self.anchor_record()
        # The ladder's shell may impersonate the runtime account; the read never does.
        values = {**self.UNSIGNED_UPGRADE, 'CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT': self.env['RUNTIME_SA']}
        result = self.preflight(**values)
        self.assertEqual(result.returncode, 0, result.stdout)
        [read] = self.job_history_reads()
        self.assertEqual(read['impersonation'], '')
        for flag in ('--max_rows=1', '--maximum_bytes_billed=10737418240', '--project_id=test-pmax-project',
                     '--label=stage:ladder-00', '--use_legacy_sql=false'):
            self.assertIn(flag, read['args'])
        self.assertIn('INFORMATION_SCHEMA.JOBS', read['args'][-1])
        self.assertIn('LIMIT 1', read['args'][-1])
        self.assertIn('PROOF  JOB HISTORY  readable as the operator', result.stdout)
        calls = self.calls()
        probe = next(n for n, c in enumerate(calls) if c['command'] == 'uv' and 'probe' in c['args'])
        self.assertLess(calls.index(read), probe)
        self.log.write_text('')
        result = self.preflight(**values, U11_FAULT='jobs_refused')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('phase 00: the job history read was refused; the operator needs bigquery.jobs.listAll',
                      result.stdout)
        self.assertIn('phase 00 stopped before any change to the project', result.stdout)
        self.assertEqual(len(self.job_history_reads()), 1)
        self.assertEqual(self.cloud_writes(), [])
        self.assertFalse(any(c['command'] == 'uv' and 'probe' in c['args'] for c in self.calls()))
        # A read BigQuery refuses for its estimate names the estimate and the cap.
        self.log.write_text('')
        result = self.preflight(**values, U11_FAULT='jobs_estimate_over')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('phase 00: the job history read was refused for its bytes: BigQuery estimated 12884901888 '
                      'bytes for INFORMATION_SCHEMA.JOBS, above the cap of 10737418240', result.stdout)
        self.assertNotIn('bigquery.jobs.listAll', result.stdout)
        self.assertEqual(self.cloud_writes(), [])

    def test_phase00_plan_checks_the_list_and_prints_the_job_history_read(self):
        self.anchor_record()
        result = self.preflight(**self.UNSIGNED_UPGRADE, PLAN='1')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('CHECK  source characterization list', result.stdout)
        self.assertEqual(self.job_history_reads(), [])
        self.assertEqual(self.cloud_writes(), [])
        [printed] = [line for line in result.stdout.splitlines()
                     if line.startswith('PLAN  ') and 'INFORMATION_SCHEMA.JOBS' in line]
        self.assertTrue(printed.startswith('PLAN  env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= bq --headless=true '),
                        printed)
        self.assertIn('--maximum_bytes_billed=10737418240', printed)
        self.assertIn('PLAN  printed only, run on the launch: the job history read above', result.stdout)
        # The printed read is one the installed bq accepts and BigQuery parses.
        plan = self.work / 'phase00-plan.out'
        plan.write_text(result.stdout)
        lint = subprocess.run([sys.executable, str(root / 'scripts/lint_plan_commands.py'), str(plan)],
                              cwd=root, env=os.environ, text=True, capture_output=True, stdin=subprocess.DEVNULL)
        self.assertEqual(lint.returncode, 0, lint.stdout + lint.stderr)

    def fake_anchor_checkout(self):
        """An anchor checkout whose config parser leaves a sentinel when it
        runs, so a case can tell whether phase 00 loaded the checkout's code."""
        checkout = self.work / 'sentinel-anchor'
        source = checkout / 'src' / 'pmax_pack'
        source.mkdir(parents=True, exist_ok=True)
        (source / 'manifest.yaml').write_text('steps: []\n')
        (source / 'cli.py').write_text('# anchor fixture\n')
        (checkout / 'pyproject.toml').write_text('[project]\nname="anchor"\n')
        parser = (root / 'src/pmax_pack/config.py').read_text()
        marker = 'from __future__ import annotations\n'
        self.assertEqual(parser.count(marker), 1)
        sentinel = self.work / 'anchor-parser-ran'
        (source / 'config.py').write_text(parser.replace(marker, marker + (
            'import os as _sentinel_os\n'
            'open(_sentinel_os.environ["U11_ANCHOR_PARSER_SENTINEL"], "a").write("ran\\n")\n'), 1))
        return checkout, sentinel

    def test_phase00_checks_the_anchor_checkout_before_its_parser_runs_in_a_plan_too(self):
        # The local checks (the recorded commit, a clean tree, the record
        # itself) come before phase 00 runs the checkout's config parser, in
        # a plan as on a launch. Only the digest against the Job's image, a
        # live read, is printed in a plan.
        checkout, sentinel = self.fake_anchor_checkout()
        values = {**self.UNSIGNED_UPGRADE, 'PMAX_ANCHOR_CHECKOUT': str(checkout),
                  'U11_ANCHOR_PARSER_SENTINEL': str(sentinel)}
        record = self.work / 'deployments' / self.env['PROJECT'] / 'rollback-anchor.txt'
        for plan in ('0', '1'):
            for case, fault, needle in [
                ('changed file', 'anchor_tracked', 'anchor checkout must be clean'),
                ('untracked file', 'anchor_untracked_src', 'anchor checkout must be clean'),
                ('another commit', 'wrong_anchor', 'anchor source commit does not match rollback-anchor.txt'),
                ('no record', '', 'rollback-anchor.txt must record the anchor digest and source commit'),
                ('status error', 'anchor_status_error', 'phase capture failed'),
            ]:
                with self.subTest(plan=plan, case=case):
                    self.anchor_record()
                    if case == 'no record':
                        record.unlink()
                    sentinel.unlink(missing_ok=True)
                    self.log.write_text('')
                    result = self.preflight(**values, PLAN=plan, U11_FAULT=fault)
                    self.assertNotEqual(result.returncode, 0, result.stdout)
                    self.assertIn(needle, result.stdout)
                    self.assertFalse(sentinel.exists(), 'the anchor checkout\'s parser ran before its checks')
                    self.assertFalse(any(c['command'] == 'uv' and 'probe' in c['args'] for c in self.calls()))
            with self.subTest(plan=plan, case='clean checkout'):
                # The sentinel shows the parser does run once the checks pass.
                self.anchor_record()
                sentinel.unlink(missing_ok=True)
                self.log.write_text('')
                result = self.preflight(**values, PLAN=plan)
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertTrue(sentinel.exists())
                git = [c['args'][2:] for c in self.calls() if c['command'] == 'git']
                self.assertIn(['rev-parse', 'HEAD'], git)
                self.assertIn(['status', '--porcelain', '--untracked-files=all'], git)
                if plan == '1':
                    self.assertIn('CHECK  anchor checkout: HEAD is the private source commit', result.stdout)
                    self.assertIn('PLAN  printed only, compared on the launch: the anchor digest against the '
                                  "Job's image", result.stdout)
                    self.assertNotIn('PLAN  require anchor HEAD to match', result.stdout)

    def test_first_install_starts_without_an_anchor_checkout(self):
        result = self.preflight(UPGRADE='0', CONFIG_FILE=str(self.config),
                                PMAX_ANCHOR_CHECKOUT='', PMAX_ANCHOR_CONFIG='')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertFalse(any(c['command'] == 'git' for c in self.calls()))

    def test_a_launch_reusing_the_continuation_image_reads_its_candidate_from_the_ladder(self):
        # A later launch names no PMAX_IMAGE_REF: phase 50 reuses the
        # continuation's image, which the Job already runs. Before phase 50
        # the launch has no IMAGE_REF, so the candidate is the continuation's
        # image and the pre-upgrade image is previous-image.txt.
        self.anchor_record()
        self.seed_continuation(upgrade=True)
        records = self.work / 'deployments' / self.env['PROJECT']
        (records / f"observation-before-sha256-current-{'f' * 32}-pass1.json").write_text('[]')
        candidate = self.env['IMAGE_REF']
        result = self.preflight(CONFIG_FILE='', IMAGE_REF='', U11_JOB_IMAGE=candidate,
                                extra='printf "CANDIDATE=%s\\n" "$(ladder_image_ref)"')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('CANDIDATE=' + candidate + '\n', result.stdout)
        self.assertNotIn('anchor_digest is not the image', result.stdout)
        # The pointer is what the anchor is checked against: another image there refuses.
        (records / 'previous-image.txt').write_text('test-image@sha256:older\n')
        result = self.preflight(CONFIG_FILE='', IMAGE_REF='', U11_JOB_IMAGE=candidate)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('anchor_digest is not the image the Job ran before the upgrade (test-image@sha256:older)',
                      result.stdout)

    def seed_deployed_candidate(self, **changes):
        """Launch 1 of an upgrade left its candidate (IMAGE_REF) deployed and
        never resumed: the Job runs it, previous-image.txt names the anchor."""
        self.anchor_record()
        self.seed_continuation(upgrade=True)
        records = self.work / 'deployments' / self.env['PROJECT']
        (records / f"observation-before-sha256-current-{'f' * 32}-pass1.json").write_text('[]')
        path = records / 'ladder-continuation.json'
        state = json.loads(path.read_text())
        state.update({'deploy_mark': {'state': 'deployed', 'image': self.env['IMAGE_REF'],
                                      'previous': 'test-image@sha256:anchor'}, **changes})
        path.write_text(json.dumps(state))
        return records

    def test_replacement_candidate_keeps_the_pointer_and_passes_the_anchor_check(self):
        records = self.seed_deployed_candidate()
        pointer = records / 'previous-image.txt'
        first = self.env['IMAGE_REF']
        second = first.replace(':current', ':second')
        # Phase 00 of the replacement's launch runs before phase 25
        # prepares: the earlier candidate is read from the continuation file.
        for name, values in (('forced build', {'PMAX_FORCE_BUILD': '1'}), ('named image', {'PMAX_IMAGE_REF': second})):
            with self.subTest(launch=name):
                result = self.preflight(CONFIG_FILE='', IMAGE_REF='', U11_JOB_IMAGE=first, **values,
                                        extra='printf "CANDIDATE=%s\\n" "$(ladder_image_ref)"')
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertIn('CANDIDATE=' + values.get('PMAX_IMAGE_REF', '') + '\n', result.stdout)
                self.assertNotIn('anchor_digest is not the image', result.stdout)
        result = self.run_phase('25-dry-run.sh', PMAX_FORCE_BUILD='1', IMAGE_REF='', U11_JOB_IMAGE=first)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('replacement candidate: the Job runs the earlier candidate ' + first, result.stdout)
        self.assertEqual(pointer.read_text(), 'test-image@sha256:anchor\n')
        state = json.loads((records / 'ladder-continuation.json').read_text())
        self.assertNotEqual(state['generation'], 'f' * 32)
        self.assertEqual(state['chain_candidates'], [first])
        # The new generation's phase 00, and the anchor check again.
        result = self.preflight(CONFIG_FILE='', IMAGE_REF='', U11_JOB_IMAGE=first, PMAX_FORCE_BUILD='1')
        self.assertEqual(result.returncode, 0, result.stdout)
        # An anchor that names another image is still refused.
        anchor = records / 'rollback-anchor.txt'
        anchor.write_text(anchor.read_text().replace('test-image@sha256:anchor', 'test-image@sha256:other'))
        self.log.write_text('')
        result = self.preflight(CONFIG_FILE='', IMAGE_REF='', U11_JOB_IMAGE=first, PMAX_FORCE_BUILD='1')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('anchor_digest is not the image the Job ran before the upgrade (test-image@sha256:anchor)',
                      result.stdout)
        self.assertFalse(any(c['command'] == 'uv' and 'probe' in c['args'] for c in self.calls()))

    def test_a_job_image_set_by_hand_is_still_the_previous_image(self):
        records = self.seed_deployed_candidate()
        hand = self.env['IMAGE_REF'].replace(':current', ':hand')
        result = self.preflight(CONFIG_FILE='', IMAGE_REF='', U11_JOB_IMAGE=hand, PMAX_FORCE_BUILD='1')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn(f'anchor_digest is not the image the Job ran before the upgrade ({hand})', result.stdout)
        result = self.run_phase('25-dry-run.sh', PMAX_FORCE_BUILD='1', IMAGE_REF='', U11_JOB_IMAGE=hand)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('recorded previous immutable image ' + hand, result.stdout)
        self.assertEqual((records / 'previous-image.txt').read_text(), hand + '\n')

    def test_a_missing_empty_or_linked_pointer_for_an_earlier_candidate_ends_the_launch(self):
        records = self.seed_deployed_candidate()
        pointer = records / 'previous-image.txt'
        target = self.work / 'elsewhere.txt'
        target.write_text('test-image@sha256:anchor\n')
        for shape in ('missing', 'empty', 'link'):
            for phase in ('00-preflight.sh', '25-dry-run.sh'):
                with self.subTest(shape=shape, phase=phase):
                    pointer.unlink(missing_ok=True)
                    if shape == 'empty':
                        pointer.write_text('')
                    elif shape == 'link':
                        pointer.symlink_to(target)
                    values = dict(IMAGE_REF='', U11_JOB_IMAGE=self.env['IMAGE_REF'], PMAX_FORCE_BUILD='1')
                    result = (self.preflight(CONFIG_FILE='', **values) if phase == '00-preflight.sh'
                              else self.run_phase(phase, **values))
                    self.assertNotEqual(result.returncode, 0, result.stdout)
                    self.assertIn('an earlier candidate of this upgrade that never resumed, and previous-image.txt '
                                  'is missing, empty or a link', result.stdout)
                    self.assertEqual(pointer.is_symlink(), shape == 'link')
                    self.assertEqual(target.read_text(), 'test-image@sha256:anchor\n')

    def test_phase00_refuses_a_list_that_is_not_image_references(self):
        for value in ('not a list', ['test-image@sha256:anchor'], [None]):
            with self.subTest(value=value):
                self.seed_deployed_candidate(chain_candidates=value)
                result = self.preflight(CONFIG_FILE='', IMAGE_REF='', U11_JOB_IMAGE=self.env['IMAGE_REF'],
                                        PMAX_FORCE_BUILD='1')
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('chain_candidates is not a list of image references', result.stdout)
                self.assertNotIn('Traceback', result.stdout)
                self.assertNotIn('Config source', result.stdout)

    def test_anchor_checkout_rejects_tracked_and_untracked_code(self):
        for fault in ('anchor_tracked', 'anchor_untracked_src', 'anchor_untracked_deploy', 'anchor_untracked_root'):
            with self.subTest(fault=fault):
                self.log.write_text('')
                result = self.run_phase('00-preflight.sh', **self.launch_inputs(), U11_FAULT=fault)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('anchor checkout must be clean', result.stdout)
                self.assertFalse(any(c['command'] == 'uv' and 'probe' in c['args'] for c in self.calls()))

    def test_anchor_checkout_status_errors_fail_closed(self):
        for fault in ('anchor_status_error',):
            with self.subTest(fault=fault):
                result = self.run_phase('00-preflight.sh', **self.launch_inputs(), U11_FAULT=fault)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('phase capture failed', result.stdout)

    def test_resume_marker_only_after_successful_live_phase95(self):
        ladder = self.work / 'ladder'
        phases = ladder / 'deploy' / 'phases'
        phases.mkdir(parents=True)
        source = (root / 'deploy/deploy.sh').read_text()
        driver = ladder / 'deploy' / 'deploy.sh'
        driver.write_text(source)
        specs = re.findall(r'^  "([0-9]+-[^|]+)\|[^\"]+"$', source, re.M)
        self.assertIn('95-resume', specs)
        for phase in specs:
            (phases / (phase + '.sh')).write_text(':\n')
        self.seed_continuation(ladder, upgrade=False)
        (phases / '25-dry-run.sh').write_text('LADDER_GENERATION='+('f'*32)+'; export LADDER_GENERATION\n')
        marker = ladder / 'deployments' / self.env['PROJECT'] / 'resume-evidence-sha256-current.json'
        command = ['bash', str(driver), '--project', self.env['PROJECT'], '--region', self.env['REGION'],
                   '--config-uri', self.env['CONFIG_URI'], '--credential-file', self.env['CREDENTIAL_FILE']]
        env = {**self.env, 'PMAX_CONFIRMED_PHASES': ','.join(p for p in specs if p != '85-review')}
        (phases / '75-lease-drill.sh').write_text('record_skipped_execution() { :; }\n')
        # Phase 85 leaves its validation in WORK_DIR and the persistent copy,
        # which the driver binds with the release's library.
        (ladder / 'deploy/lib').symlink_to(root / 'deploy/lib', target_is_directory=True)
        (phases / '85-review.sh').write_text('VALIDATION_TMP="$WORK_DIR/validation.json"\n'
                                             'VALIDATION_RECORD="$WORK_DIR/validation-record.json"\n'
                                             'printf "{}\\n" >"$VALIDATION_TMP"\n'
                                             'cp "$VALIDATION_TMP" "$VALIDATION_RECORD"\n')
        (phases / '95-resume.sh').write_text('return 1\n')
        result = subprocess.run(command, env=env, text=True, capture_output=True, stdin=subprocess.DEVNULL)
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(marker.exists())
        # A live phase 95 that passed leaves the alert proof phase 90 named, the
        # sha256 of the bytes it checked and the operator's confirmation time in
        # the driver's shell.
        (phases / '95-resume.sh').write_text(
            'if [[ "$PLAN" -eq 0 ]]; then\n'
            '  ALERT_PROOF_RECORD="$ROOT/deployments/$PROJECT/alert-proof-$(image_record_key "$IMAGE_REF").json"\n'
            '  printf \'{"image_digest": "%s", "generation": "%s"}\\n\' "$IMAGE_REF" "$LADDER_GENERATION" '
            '>"$ALERT_PROOF_RECORD"\n'
            '  ALERT_CONFIRMED_AT=2026-09-18T01:59:00Z\n'
            '  ALERT_PROOF_SHA256="$(python3 -c \'import hashlib, sys; '
            'print(hashlib.sha256(open(sys.argv[1], "rb").read()).hexdigest())\' "$ALERT_PROOF_RECORD")"\n'
            'fi\n')
        result = subprocess.run(command + ['--plan'], env=env, text=True, capture_output=True, stdin=subprocess.DEVNULL)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(marker.exists())
        result = subprocess.run(command, env=env, text=True, capture_output=True, stdin=subprocess.DEVNULL)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertTrue(marker.exists(), 'successful live phase95 must persist a completion marker')
        record = json.loads(marker.read_text())
        self.assertEqual(record['image_digest'], self.env['IMAGE_REF'])
        self.assertIs(record['resumed'], True)



    def test_idle_gate_accepts_native_and_string_count_cells(self):
        for succeeded, failed in ((1, 0), ('1', '0'), (None, '1')):
            with self.subTest(succeeded=succeeded, failed=failed):
                rows = [{'status': {'completionTime': '2026-09-18T00:00:00Z',
                                   'succeededCount': succeeded, 'failedCount': failed}}]
                result = self.run_idle(U11_EXECUTIONS_JSON=json.dumps(rows))
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_idle_gate_rejects_malformed_status_cells(self):
        for field, value in [('completionTime', True), ('completionTime', 1),
                             ('completionTime', {}), ('succeededCount', True),
                             ('succeededCount', 1.5), ('succeededCount', -1),
                             ('succeededCount', 'invalid'), ('succeededCount', {}),
                             ('failedCount', False), ('failedCount', ''), ('failedCount', '-1')]:
            with self.subTest(field=field, value=value):
                status = {'completionTime': '2026-09-18T00:00:00Z', 'succeededCount': 1, 'failedCount': 0}
                status[field] = value
                result = self.run_idle(U11_EXECUTIONS_JSON=json.dumps([{'status': status}]))
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('invalid execution list', result.stdout + result.stderr)



    def active_generation(self):
        """A continuation, unless the case has written one."""
        state_path = self.work / 'deployments' / self.env['PROJECT'] / 'ladder-continuation.json'
        if not state_path.exists():
            first_deploy = (state_path.parent/'first-run-evidence-sha256-current.json').exists()
            self.seed_continuation(upgrade=not first_deploy)
            state = json.loads(state_path.read_text()); state['baselines'] = {}
            state_path.write_text(json.dumps(state))

    def keep_hashes(self):
        """The sha256 of each alert record, as the launch that wrote it keeps them."""
        records = self.work / 'deployments' / self.env['PROJECT']
        for name, record in (('ALERT_PROOF_SHA256', 'alert-proof'), ('SKIPPED_PROOF_SHA256', 'lease-drill-evidence')):
            path = records / (f"{record}-{self.env['IMAGE_REF'].rsplit('@', 1)[-1].replace(':', '-')}"
                              + ('-pass1.json' if record != 'alert-proof' else '.json'))
            if path.exists():
                self.env[name] = hashlib.sha256(path.read_bytes()).hexdigest()

    def alert_proof(self, **changes):
        """The alert proof and its two sources, as phases 75 and 90 of this launch leave them."""
        key=self.env['IMAGE_REF'].rsplit('@',1)[-1].replace(':','-')
        path = self.work / 'deployments' / self.env['PROJECT'] / f'alert-proof-{key}.json'
        path.parent.mkdir(parents=True, exist_ok=True)
        self.active_generation()
        path.write_text(json.dumps({'image_digest': self.env['IMAGE_REF'],
            'generation': 'f'*32,
            'failed_execution_id': 'failed-probe-execution',
            'submitted_at': '2026-09-18T01:00:00+00:00',
            'recorded_at': '2026-09-18T01:01:00+00:00',
            'skipped_execution_id': 'skipped-pass1-execution',
            'skipped_observed_at': '2026-09-18T00:00:00+00:00',
            'skipped_run_id': 'ldc-fixture', **changes}))
        (path.parent / f'alert-submission-{key}.json').write_text(json.dumps({
            'image_digest': self.env['IMAGE_REF'], 'generation': 'f'*32,
            'failed_execution_id': 'failed-probe-execution',
            'submitted_at': '2026-09-18T01:00:00+00:00'}))
        self.lease_proof()
        return path

    def lease_proof(self):
        key=self.env['IMAGE_REF'].rsplit('@',1)[-1].replace(':','-')
        path = self.work / 'deployments' / self.env['PROJECT'] / f'lease-drill-evidence-{key}-pass1.json'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({'image_digest': self.env['IMAGE_REF'],
            'generation': 'f'*32,
            'skipped_execution_id': 'skipped-pass1-execution', 'skipped_run_id': 'ldc-fixture',
            'skipped_observed_at': '2026-09-18T00:00:00+00:00'}))
        self.keep_hashes()
        return path

    def test_the_drill_alone_never_resumes_without_the_operators_word(self):
        proof = self.alert_proof()
        proof.unlink()
        proof.with_name('alert-submission-sha256-current.json').unlink()
        result = self.run_phase('90-alert.sh')
        self.assertEqual(result.returncode, 0, result.stdout)
        record = json.loads(proof.read_text())
        self.assertEqual(record['failed_execution_id'], 'failed-probe-execution')
        self.assertEqual(record['skipped_execution_id'], 'skipped-pass1-execution')
        self.assertEqual(sum(c['args'][:3] == ['run','jobs','execute'] for c in self.calls()), 1)
        self.keep_hashes()
        for flags, needle in (({}, "95-resume requires the operator's word that the failed-job email arrived"),
                              ({'PMAX_ALERT_CONFIRMED': '1'},
                               "95-resume requires the operator's word that no email came for the skipped execution")):
            with self.subTest(flags=flags):
                result = self.run_phase('95-resume.sh', UPGRADE='0', ALERT_PROVEN='1', **flags)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle, result.stdout)
                self.assertEqual(self.scheduler_calls('resume') + self.scheduler_calls('update'), [])

    def test_phase90_fresh_drill_requires_an_idle_ladder(self):
        # A new drill execution starts only on an idle ladder.
        proof = self.alert_proof()
        proof.unlink()
        proof.with_name('alert-submission-sha256-current.json').unlink()
        self.lease_proof()
        # The last one starts after the first check, as in the wait: the phase checks once before it and once after.
        for fault, needle, checks in (('execution', '90-alert refuses a running execution', 1), ('lease', 'live lease', 1),
                                      ('execution_later', '90-alert refuses a running execution', 2)):
            with self.subTest(fault=fault):
                self.log.write_text('')
                result = self.run_phase('90-alert.sh', PMAX_NOTIFICATION_CHANNEL='test-channel', U11_FAULT=fault)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle, result.stdout)
                self.assertFalse(any(c['args'][:3] == ['run', 'jobs', 'execute'] for c in self.calls()))
                self.assertEqual(len(self.scheduler_calls('describe')), checks)
        # The plan shows an idle check between the wait and the drill execution.
        self.log.write_text('')
        plan = self.run_phase('90-alert.sh', PLAN='1', PMAX_NOTIFICATION_CHANNEL='test-channel')
        self.assertEqual(plan.returncode, 0, plan.stdout)
        execute = plan.stdout.index('PLAN  gcloud run jobs execute pmax-pack-daily')
        idle = plan.stdout.rindex('PLAN  90-alert refuses unless PAUSED, no live lease', 0, execute)
        self.assertLess(plan.stdout.index('PLAN  wait until 60 minutes after'), idle)
        self.assertFalse(any(c['args'][:3] == ['run', 'jobs', 'execute'] for c in self.calls()))

    def test_the_resume_takes_only_the_alert_proof_of_this_launch(self):
        proof = self.alert_proof()
        kept = self.env['ALERT_PROOF_SHA256']
        earlier = json.dumps({**json.loads(proof.read_text()), 'recorded_at': '2026-09-18T01:02:00+00:00'})
        for change, digest, needle in (
                (proof.unlink, kept, 'alert-proof is missing or a link'),
                (lambda: proof.write_text(earlier), kept,
                 'alert-proof holds other bytes than the proof phase 90 of this launch recorded'),
                (lambda: None, '', 'phase 90 of this launch recorded no alert-proof')):
            with self.subTest(needle=needle):
                change()
                result = self.run_phase('95-resume.sh', UPGRADE='0', ALERT_PROVEN='1', ALERT_PROOF_SHA256=digest,
                                        PMAX_ALERT_CONFIRMED='1', PMAX_SKIPPED_ALERT_SILENT='1')
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle, result.stdout)
                self.assertEqual(self.scheduler_calls('resume') + self.scheduler_calls('update'), [])

    def test_a_second_launch_drills_again_and_resumes_on_its_own_proof(self):
        proof = self.alert_proof()
        self.first_install_continuation()
        self.review_validation(image=self.env['IMAGE_REF'])
        before = proof.read_bytes()
        result = self.run_phase('90-alert.sh',
            extra='PMAX_ALERT_CONFIRMED=1 PMAX_SKIPPED_ALERT_SILENT=1; source "$PHASE_ROOT/95-resume.sh"', UPGRADE='0')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertNotEqual(proof.read_bytes(), before)
        self.assertEqual(sum(c['args'][:3] == ['run', 'jobs', 'execute'] for c in self.calls()), 1)
        self.assertEqual(len(self.scheduler_calls('resume')), 1)

    def test_resume_sets_scheduler_retries_after_the_missed_night_policy_and_before_resume(self):
        self.alert_proof()
        self.first_install_continuation()
        self.review_validation(image=self.env['IMAGE_REF'])
        flags = {'UPGRADE': '0', 'ALERT_PROVEN': '1', 'PMAX_ALERT_CONFIRMED': '1', 'PMAX_SKIPPED_ALERT_SILENT': '1'}
        # Without phase 90's missed-night policy the job keeps no retries and stays paused.
        result = self.run_phase('95-resume.sh', U11_STATE_CHANGE='missed-night policy missing', **flags)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('95-resume stopped: the missed-night alert policy is not as phase 90 left it', result.stdout)
        self.assertFalse(any(c['args'][:3] in (['scheduler', 'jobs', 'update'], ['scheduler', 'jobs', 'resume'])
                             for c in self.calls()))
        self.log.write_text('')
        result = self.run_phase('95-resume.sh', **flags)
        self.assertEqual(result.returncode, 0, result.stdout)
        # On a first install too, the idle check's reads (the Scheduler's
        # state, both leases, the executions) and the state check's (the
        # config object twice, the whole Scheduler job, both alert policies)
        # come before the first Scheduler write.
        steps = [c['args'] for c in self.calls()
                 if c['args'][:3] in (['monitoring', 'policies', 'list'], ['scheduler', 'jobs', 'describe'],
                                      ['storage', 'objects', 'describe'], ['run', 'jobs', 'executions'],
                                      ['scheduler', 'jobs', 'update'], ['scheduler', 'jobs', 'resume'])]
        self.assertEqual([s[:3] for s in steps], [['scheduler', 'jobs', 'describe'],
                                                  ['storage', 'objects', 'describe'], ['storage', 'objects', 'describe'],
                                                  ['run', 'jobs', 'executions'],
                                                  ['storage', 'objects', 'describe'], ['storage', 'objects', 'describe'],
                                                  ['scheduler', 'jobs', 'describe'], ['monitoring', 'policies', 'list'],
                                                  ['monitoring', 'policies', 'list'],
                                                  ['scheduler', 'jobs', 'update'], ['scheduler', 'jobs', 'resume']])
        self.assertIn('--format=value(state)', steps[0])
        self.assertEqual(steps[-2][3:5], ['http', 'pmax-pack-daily'])
        # Every retry value is stated, the doublings among them: 15, 30, then 60 seconds.
        self.assertEqual([a for a in steps[-2][5:] if not a.startswith(('--project=', '--location=', '--quiet'))],
                         ['--attempt-deadline=60s', '--max-retry-attempts=3', '--min-backoff=15s',
                          '--max-backoff=60s', '--max-doublings=5', '--max-retry-duration=0s'])
        # A held live lease leaves the job as phase 60 left it: no retries, paused.
        self.log.write_text('')
        result = self.run_phase('95-resume.sh', U11_FAULT='lease', **flags)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('live lease: wait for its holder to finish', result.stdout)
        self.assertFalse(any(c['args'][:3] in (['scheduler', 'jobs', 'update'], ['scheduler', 'jobs', 'resume'])
                             for c in self.calls()))

    def test_resume_refuses_a_disabled_or_unset_missed_night_policy_without_retries_or_resume(self):
        self.alert_proof()
        flags = {'UPGRADE': '0', 'ALERT_PROVEN': '1', 'PMAX_ALERT_CONFIRMED': '1', 'PMAX_SKIPPED_ALERT_SILENT': '1'}
        for change in ('policy disabled', 'policy state unset'):
            with self.subTest(change=change):
                self.log.write_text('')
                result = self.run_phase('95-resume.sh', U11_STATE_CHANGE='missed-night ' + change, **flags)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('missed-night alert policy differs (enabled)', result.stdout)
                self.assertIn('95-resume stopped: the missed-night alert policy is not as phase 90 left it', result.stdout)
                self.assertEqual(self.scheduler_calls('resume') + self.scheduler_calls('update'), [])

    def test_followup_alert_proof_refuses_wrong_digest_or_bad_time(self):
        for changes in ({'image_digest':'test-image@sha256:other'}, {'submitted_at':'invalid'},
                        {'recorded_at':'2099-01-01T00:00:00+00:00'}, {'skipped_execution_id':''}):
            with self.subTest(changes=changes):
                self.alert_proof(**changes)
                result = self.run_phase('95-resume.sh', UPGRADE='0', ALERT_PROVEN='1',
                    PMAX_ALERT_CONFIRMED='1', PMAX_SKIPPED_ALERT_SILENT='1')
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('alert-proof', result.stdout)

    def test_followup_alert_submission_error_or_success_cannot_create_proof(self):
        self.lease_proof()
        for fault in ('alert_submit_error', 'alert_describe_error', 'alert_succeeded', 'alert_running'):
            with self.subTest(fault=fault):
                result = self.run_phase('90-alert.sh', PMAX_NOTIFICATION_CHANNEL='test-channel', U11_FAULT=fault)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertFalse((self.work / 'deployments' / self.env['PROJECT'] / 'alert-proof-sha256-current.json').exists())

    def test_followup_adc_mismatch_or_unreadable_identity_refuses_before_mutation(self):
        for fault in ('adc_mismatch', 'adc_network', 'adc_missing_email', 'adc_unverified_email', 'adc_service_email'):
            with self.subTest(fault=fault):
                self.log.write_text('')
                # The service account is active on the command line as well,
                # so only its default credentials can refuse it.
                operator = ({'OPERATOR_IDENTITY': 'runtime@fixture.iam.gserviceaccount.com'}
                            if fault == 'adc_service_email' else {})
                result = self.run_phase('68-migration.sh', U11_FAULT=fault, **operator)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('ADC', result.stdout)
                self.assertNotIn('operator@example.test', result.stdout)
                self.assertNotIn('TEST_ADC_TOKEN_NEVER_PRINT', result.stdout)
                self.assertFalse(any(c['command'] in ('bq','retention_sql') for c in self.calls()))

    def test_followup_non_user_adc_refuses_before_token_or_mutation(self):
        for credential_type in ('impersonated_service_account', 'service_account', 'external_account'):
            with self.subTest(credential_type=credential_type):
                self.log.write_text('')
                self.adc.write_text(json.dumps({'type': credential_type}))
                result = self.run_phase('68-migration.sh')
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('ADC must be a user credential', result.stdout)
                self.assertFalse(any(c['command'] in ('bq','retention_sql','adc_tokeninfo') for c in self.calls()))

    def test_followup_matching_adc_is_recorded_on_migration(self):
        result = self.run_phase('68-migration.sh')
        self.assertEqual(result.returncode, 0, result.stdout)
        record = json.loads((self.work / 'deployments' / self.env['PROJECT'] / f'migration-{self.RETENTION_KEY}.json').read_text())
        self.assertIs(record.get('retention_operator_adc_verified'), True)
        self.assertTrue(any(c['command'] == 'adc_tokeninfo' for c in self.calls()))
        self.assertNotIn('operator@example.test', result.stdout)
        self.assertNotIn('TEST_ADC_TOKEN_NEVER_PRINT', result.stdout)



    def test_followup_resume_uses_pass1_even_if_active_pointer_was_replaced(self):
        self.alert_proof()
        directory = self.work / 'deployments' / self.env['PROJECT']
        before = [{'row_count':'20', 'observed_days':'3', 'latest_observed_day':'2026-09-18'}]
        (directory / f"observation-before-sha256-current-{'f' * 32}-pass1.json").write_text(json.dumps(before))
        (directory / 'observation-before.json').write_text(json.dumps([
            {'row_count':'1', 'observed_days':'1', 'latest_observed_day':'2026-09-01'}]))
        result = self.run_phase('95-resume.sh', ALERT_PROVEN='1', PMAX_ALERT_CONFIRMED='1',
            PMAX_SKIPPED_ALERT_SILENT='1', OBSERVATION_SQL='SELECT row_count FROM raw_observations',
            OBSERVATION_PASS1_RECORD=str(directory / f"observation-before-sha256-current-{'f' * 32}-pass1.json"))
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('observation log regressed: row_count', result.stdout)
        self.assertFalse(any(c['args'][:3] == ['scheduler','jobs','resume'] for c in self.calls()))

    def test_followup_resume_records_both_observation_triples(self):
        self.alert_proof()
        directory = self.work / 'deployments' / self.env['PROJECT']
        before = [{'row_count':'10', 'observed_days':'2', 'latest_observed_day':'2026-09-17'}]
        (directory / f"observation-before-sha256-current-{'f' * 32}-pass1.json").write_text(json.dumps(before))
        active = [{'row_count':'11', 'observed_days':'3', 'latest_observed_day':'2026-09-18'}]
        (directory / 'observation-before.json').write_text(json.dumps(active))
        self.seed_continuation()
        self.resume_proof()
        result = self.run_phase('95-resume.sh', extra='record_resume_completion',
            ALERT_PROVEN='1', PMAX_ALERT_CONFIRMED='1', PMAX_SKIPPED_ALERT_SILENT='1',
            OBSERVATION_SQL='SELECT row_count FROM raw_observations',
            OBSERVATION_PASS1_RECORD=str(directory / f"observation-before-sha256-current-{'f' * 32}-pass1.json"))
        self.assertEqual(result.returncode, 0, result.stdout)
        record = json.loads((directory / 'resume-evidence-sha256-current.json').read_text())
        self.assertEqual(record['observation_gate']['before'], before[0])
        self.assertEqual(record['observation_gate']['active'], active[0])
        self.assertEqual(record['observation_gate']['after'],
            {'row_count':'12', 'observed_days':'3', 'latest_observed_day':'2026-09-18'})
        self.assertTrue(record['alert_confirmed_at'])

    def test_resume_records_the_next_anchor_candidate_and_never_writes_the_anchor(self):
        directory = self.work / 'deployments' / self.env['PROJECT']
        for existing in (True, False):
            with self.subTest(existing=existing):
                self.alert_proof()
                directory.mkdir(parents=True, exist_ok=True)
                anchor = directory / 'rollback-anchor.txt'
                anchor.unlink(missing_ok=True)
                if existing:
                    anchor.write_text('anchor_digest=test-image@sha256:anchor\nanchor_source_commit=' + 'b' * 40 + '\n')
                    before = (anchor.read_bytes(), anchor.stat().st_mtime_ns)
                for name in ('resume-evidence-sha256-current.json',
                             f"resume-evidence-sha256-current-{'f' * 32}.json"):
                    (directory / name).unlink(missing_ok=True)
                before_triple = [{'row_count':'10', 'observed_days':'2', 'latest_observed_day':'2026-09-17'}]
                (directory / f"observation-before-sha256-current-{'f' * 32}-pass1.json").write_text(
                    json.dumps(before_triple))
                (directory / 'observation-before.json').write_text(json.dumps(before_triple))
                self.seed_continuation()
                self.resume_proof()
                result = self.run_phase('95-resume.sh', extra='record_resume_completion',
                    ALERT_PROVEN='1', PMAX_ALERT_CONFIRMED='1', PMAX_SKIPPED_ALERT_SILENT='1',
                    OBSERVATION_SQL='SELECT row_count FROM raw_observations',
                    OBSERVATION_PASS1_RECORD=str(directory / f"observation-before-sha256-current-{'f' * 32}-pass1.json"))
                self.assertEqual(result.returncode, 0, result.stdout)
                record = json.loads((directory / 'resume-evidence-sha256-current.json').read_text())
                self.assertEqual(record['next_anchor_candidate'],
                                 {'anchor_digest': self.env['IMAGE_REF'], 'anchor_source_commit': 'a' * 40})
                self.assertIn('anchor_digest=' + self.env['IMAGE_REF'] + '\n', result.stdout)
                self.assertIn('anchor_source_commit=' + 'a' * 40 + '\n', result.stdout)
                if existing:
                    self.assertEqual((anchor.read_bytes(), anchor.stat().st_mtime_ns), before)
                else:
                    self.assertFalse(anchor.exists())

    def test_the_skip_record_binds_the_execution_of_the_launch_that_wrote_it(self):
        command = ['bash', '-c', 'set -euo pipefail; source "$1"; record_skipped_execution\n'
                   'printf "KEPT %s\\n" "$SKIPPED_PROOF_SHA256"', 'bash', str(self.functions)]
        env = {**self.env, 'LADDER_GENERATION':'f'*32, 'PMAX_ENV':'prod', 'LEASE_PHASE_STARTED_AT':'2026-09-18T00:00:00Z',
               'OWNER_RUN_ID':'ldo-fixture', 'OWNER_EXECUTION':'owner-fixture',
               'CONTENDER_RUN_ID':'ldc-fixture', 'CONTENDER_EXECUTION':'contender-fixture'}
        result = subprocess.run(command, env=env, text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stdout+result.stderr)
        path = self.work / 'deployments' / self.env['PROJECT'] / 'lease-drill-evidence-sha256-current-pass1.json'
        record = json.loads(path.read_text())
        self.assertEqual(record['skipped_execution_id'], 'contender-fixture')
        self.assertIn('KEPT ' + hashlib.sha256(path.read_bytes()).hexdigest(), result.stdout)
        # A later launch of the generation records its own drill.
        result = subprocess.run(command, env={**env, 'CONTENDER_EXECUTION': 'later-contender'}, text=True,
                                capture_output=True)
        self.assertEqual(result.returncode, 0, result.stdout+result.stderr)
        self.assertEqual(json.loads(path.read_text())['skipped_execution_id'], 'later-contender')
        self.assertIn('KEPT ' + hashlib.sha256(path.read_bytes()).hexdigest(), result.stdout)


    def preflight(self, **values):
        return self.run_phase('00-preflight.sh', **{'CONFIG_LOCAL': str(self.work / 'validated.yaml'), **values})

    def gcloud_leaves(self):
        return [' '.join(c['args'][:3]) for c in self.calls() if c['command'] == 'gcloud']

    def test_disabled_run_api_is_no_job_and_first_deploy_proceeds(self):
        result = self.preflight(UPGRADE='0', U11_FAULT='run_api_disabled')
        self.assertIn('Cloud Run API is not enabled: no job can exist yet.', result.stdout)
        self.assertIn('Config source: local first-deploy file', result.stdout)
        self.assertNotIn('run jobs list', self.gcloud_leaves())
        self.assertIn('services list --enabled', self.gcloud_leaves())

    def test_disabled_run_api_refuses_upgrade(self):
        result = self.preflight(UPGRADE='1', CONFIG_FILE='', U11_FAULT='run_api_disabled')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('--upgrade was supplied but pmax-pack-daily does not exist', result.stdout)
        self.assertNotIn('run jobs list', self.gcloud_leaves())

    def test_failed_services_read_stops_before_branch(self):
        result = self.preflight(UPGRADE='0', U11_FAULT='services_list_fail')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('could not list the enabled services', result.stdout)
        self.assertNotIn('Config source', result.stdout)
        self.assertNotIn('run jobs list', self.gcloud_leaves())

    def test_first_deploy_stopped_before_phase65_resumes_with_config_file(self):
        self.seed_continuation(upgrade=False)
        document = yaml.safe_load(self.config.read_text())
        document.pop('storage', None)
        self.config.write_text(yaml.safe_dump(document, sort_keys=False))
        result = self.preflight(UPGRADE='0', U11_FAULT='resume_config_absent')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('Existing job detected. Selecting the upgrade branch.', result.stdout)
        self.assertIn('(resume before phase 65)', result.stdout)
        # The default storage key is written into the copy phase 65 uploads.
        validated = yaml.safe_load((self.work / 'validated.yaml').read_text())
        self.assertEqual(validated.get('storage'), 'window')
        self.assertNotIn('storage cp gs://', ' '.join(' '.join(c['args']) for c in self.calls()))
        self.assertNotIn('upgrade requires an explicit storage key', result.stdout)
        upload = self.run_phase('65-config.sh', UPGRADE='1', FIRST_DEPLOY_CONFIG_PENDING='1')
        self.assertEqual(upload.returncode, 0, upload.stdout)
        uploads = [c['args'] for c in self.calls() if c['args'][:2] == ['storage', 'cp']
                   and c['args'][3] == self.env['CONFIG_URI']]
        self.assertEqual(len(uploads), 1, uploads)
        self.assertIn('--if-generation-match=0', uploads[0])

    def test_pending_resume_without_a_bound_image_keeps_the_default_storage(self):
        # A first deploy whose new generation stopped before it bound an image,
        # while its Job runs the image an earlier generation of it bound: the
        # pending marker tells phase 00 this is still a first deploy, and an
        # omitted storage key takes the default.
        self.seed_continuation(upgrade=False)
        record = self.work / 'deployments' / self.env['PROJECT'] / 'ladder-continuation.json'
        record.write_text(json.dumps(dict(json.loads(record.read_text()), image_ref=None,
                                          chain_candidates=[self.env['IMAGE_REF']])))
        document = yaml.safe_load(self.config.read_text())
        document.pop('storage', None)
        self.config.write_text(yaml.safe_dump(document, sort_keys=False))
        result = self.preflight(UPGRADE='0', U11_FAULT='resume_config_absent')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('(resume before phase 65)', result.stdout)
        self.assertNotIn('upgrade requires an explicit storage key', result.stdout)
        validated = yaml.safe_load((self.work / 'validated.yaml').read_text())
        self.assertEqual(validated.get('storage'), 'window')

    def test_a_forced_build_of_a_first_deploy_stopped_before_phase65_resumes_with_config_file(self):
        # A new image replaces the first deploy on its own Job: still a first
        # deploy, so the config it never uploaded comes from --config-file.
        self.seed_continuation(upgrade=False)
        for values in ({'PMAX_FORCE_BUILD': '1'}, {'PMAX_IMAGE_REF': self.env['IMAGE_REF'].replace(':current', ':new')}):
            with self.subTest(**values):
                result = self.preflight(UPGRADE='0', U11_FAULT='resume_config_absent', **values,
                                        extra='printf "CONTINUATION=%s ANCHOR_REQUIRED=%s\\n" '
                                              '"$FIRST_DEPLOY_CONTINUATION" "$ANCHOR_REHEARSAL_REQUIRED"')
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertIn('(resume before phase 65)', result.stdout)
                self.assertIn('CONTINUATION=1 ANCHOR_REQUIRED=0', result.stdout)

    def test_resume_refusals_keep_the_upgrade_guard(self):
        cases = [
            ('object present', True, False, '', 'exists; resume this first deploy without --config-file'),
            ('object unreadable', True, False, 'resume_config_unreadable', 'cannot prove the config object'),
            ('no ladder record', False, False, 'resume_config_absent', '--config-file is only valid for a first deploy'),
            ('upgrade ladder record', True, True, 'resume_config_absent', '--config-file is only valid for a first deploy'),
        ]
        cases.append(('explicit --upgrade', True, False, 'resume_config_absent',
                      '--config-file is only valid for a first deploy'))
        for name, seed, upgrade, fault, message in cases:
            with self.subTest(name):
                records = self.work / 'deployments' / self.env['PROJECT']
                shutil.rmtree(records, ignore_errors=True)
                if seed:
                    self.seed_continuation(upgrade=upgrade)
                if upgrade:
                    (records / f"observation-before-sha256-current-{'f' * 32}-pass1.json").write_text('[]')
                result = self.preflight(UPGRADE='1' if name == 'explicit --upgrade' else '0',
                                        U11_FAULT=fault or 'resume_present')
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(message, result.stdout)
                self.assertNotIn('Config source', result.stdout)

    CONFIG_DESCRIBE = 'gcloud:storage objects describe gs://test-config-bucket/test.yaml'

    def cut_first_install_after_its_upload(self):
        """A first install whose phase 65 is cut right after its config upload,
        before its deployment record: the object is there and no record is."""
        self.seed_continuation(upgrade=False)
        records = self.work / 'deployments' / self.env['PROJECT']
        cut = self.cut_phase('65-config.sh', UPGRADE='0', SECRET_VERSION='6', U11_CUT_AT=self.CONFIG_DESCRIBE)
        self.assertEqual(cut.returncode, -9, cut.stdout)
        remote = Path(self.env['U11_REMOTE_CONFIG'])
        self.assertEqual(remote.read_bytes(), self.config.read_bytes(), 'the cut came before the upload')
        self.assertFalse((records / 'deployment.yaml').exists())
        return records, remote

    def resume_first_install_without_config_file(self):
        """Phase 00 of the next launch, without --config-file: the config object is the config."""
        self.log.write_text('')
        result = self.preflight(UPGRADE='0', CONFIG_FILE='', U11_FAULT='resume_present')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('Config source: GCS upgrade object', result.stdout)
        return self.work / 'validated.yaml'

    def test_a_first_install_cut_after_its_config_upload_takes_its_pending_pin_by_hash(self):
        candidate = b'candidate: pinned at the cut\n'
        for with_config_file in (True, False):
            with self.subTest(with_config_file=with_config_file):
                for folder in ('deployments', 'secret'):
                    shutil.rmtree(self.work / folder, ignore_errors=True)
                Path(self.env['U11_REMOTE_CONFIG']).unlink(missing_ok=True)
                records, remote = self.cut_first_install_after_its_upload()
                if with_config_file:
                    # The local file still at hand: preflight names the route
                    # and changes nothing.
                    refused = self.preflight(UPGRADE='0', U11_FAULT='resume_present')
                    self.assertNotEqual(refused.returncode, 0, refused.stdout)
                    self.assertIn('exists; resume this first deploy without --config-file', refused.stdout)
                    self.assertFalse((records / 'deployment.yaml').exists())
                validated = self.resume_first_install_without_config_file()
                self.assertEqual(validated.read_bytes(), remote.read_bytes())
                result, calls, probes = self.secret_case(
                    candidate, pinned=candidate, record=False, expect_copies=False, FIRST_DEPLOY_CONTINUATION='1',
                    CONFIG_LOCAL=str(validated))
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertEqual(self.accesses(calls), ['6', '6'])
                self.assertIn('taking the pending secret pin 6 of the stopped first install', result.stdout)
                self.assertIn('candidate credential matches the pinned secret version; no version added',
                              result.stdout)
                self.assertFalse([c for c in calls if c[:3] == ['secrets', 'versions', 'add']])
                digest = hashlib.sha256(candidate).hexdigest()[:12]
                self.assertIn(f'RESULT 6 {digest} {digest}', result.stdout)
                self.log.write_text('')
                recorded = self.run_phase('65-config.sh', UPGRADE='1', SECRET_VERSION='6',
                                          CONFIG_LOCAL=str(validated))
                self.assertEqual(recorded.returncode, 0, recorded.stdout)
                record = yaml.safe_load((records / 'deployment.yaml').read_text())
                self.assertEqual((record['sm_resource'], str(record['sm_version']), record['config_generation']),
                                 ('pmax-google-ads', '6', '7'))
                self.assertFalse((records / 'deployment-pending.json').exists(), 'the spent pending pin stayed')
                self.assertFalse([c for c in self.calls() if c['args'][:2] == ['storage', 'cp']],
                                 'the resumed record phase uploaded the config again')

    def test_a_pending_pin_whose_config_object_changed_stops_phase_30(self):
        records, remote = self.cut_first_install_after_its_upload()
        remote.write_bytes(remote.read_bytes() + b'\n# changed after the cut\n')
        validated = self.resume_first_install_without_config_file()
        result, calls, probes = self.secret_case(
            b'candidate: pinned at the cut\n', pinned=b'candidate: pinned at the cut\n', record=False,
            expect_copies=False, FIRST_DEPLOY_CONTINUATION='1', CONFIG_LOCAL=str(validated))
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('is not the config the stopped first install uploaded', result.stdout)
        self.assertFalse([c for c in calls if c[:2] == ['secrets', 'versions']], 'a secret version was read or added')
        self.assertEqual(probes, 0)
        self.assertFalse((records / 'deployment.yaml').exists())
        self.assertTrue((records / 'deployment-pending.json').exists())

    def test_a_cut_while_phase_65_rewrites_the_record_keeps_the_previous_pin(self):
        records = self.work / 'deployments' / self.env['PROJECT']
        records.mkdir(parents=True, exist_ok=True)
        record = records / 'deployment.yaml'
        previous = ("deployed_at_utc: 2026-09-01T00:00:00Z\nproject: test-pmax-project\nregion: europe-west1\n"
                    "config_uri: gs://test-config-bucket/test.yaml\nconfig_generation: '6'\n"
                    f"image: {self.env['IMAGE_REF']}\nsm_resource: pmax-google-ads\nsm_version: 6\n"
                    "oauth_publishing_status: production\noperator: operator@example.test\n")
        record.write_text(previous)
        cut = self.cut_phase('65-config.sh', UPGRADE='1', SECRET_VERSION='7', U11_CUT_AT='record')
        self.assertEqual(cut.returncode, -9, cut.stdout)
        self.assertEqual(record.read_text(), previous, 'the cut left a damaged deployment record')
        candidate = b'candidate: unchanged\n'
        result, calls, probes = self.secret_case(candidate, pinned=candidate, record=False)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('RESULT 6 ', result.stdout)
        self.log.write_text('')
        again = self.run_phase('65-config.sh', UPGRADE='1', SECRET_VERSION='7', U11_SYNC_CHECK='1')
        self.assertEqual(again.returncode, 0, again.stdout)
        written = yaml.safe_load(record.read_text())
        self.assertEqual((str(written['sm_version']), written['config_generation']), ('7', '7'))
        renames = [c for c in self.calls() if c['command'] == 'rename']
        self.assertEqual([(Path(c['args'][0]).name, c['synced']) for c in renames], [('deployment.yaml', True)])

    def test_followup_completed_without_failed_tasks_cannot_prove_alert(self):
        self.lease_proof()
        result = self.run_phase('90-alert.sh', U11_FAULT='alert_no_failed_tasks',
            PMAX_NOTIFICATION_CHANNEL='test-channel')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('positive failed-task count', result.stdout)
        self.assertFalse((self.work/'deployments'/self.env['PROJECT']/'alert-proof-sha256-current.json').exists())



    def first_install_continuation(self):
        """The seeded continuation as a first install leaves it: no upgrade, no baselines."""
        path = self.work / 'deployments' / self.env['PROJECT'] / 'ladder-continuation.json'
        path.write_text(json.dumps({**json.loads(path.read_text()), 'upgrade': False, 'baselines': {}}))

    def whole_completion(self, image=None, generation='f' * 32):
        """The completion record phase 95 of a first install writes for IMAGE in GENERATION."""
        image = image or self.env['IMAGE_REF']
        key = image.rsplit('@', 1)[-1].replace(':', '-')
        return {'image_digest': image, 'generation': generation, 'resumed': True,
                'resumed_at': '2026-09-18T02:00:00+00:00',
                'alert_proof_record': str(self.work / 'deployments' / self.env['PROJECT'] / f'alert-proof-{key}.json'),
                'alert_confirmed_at': '2026-09-18T01:59:00Z',
                'next_anchor_candidate': {'anchor_digest': image, 'anchor_source_commit': 'a' * 40}}

    def seed_continuation(self, directory=None, upgrade=True):
        from datetime import datetime, timezone
        directory = directory or self.work
        records = directory / 'deployments' / self.env['PROJECT']
        records.mkdir(parents=True, exist_ok=True)
        key = self.env['IMAGE_REF'].rsplit('@', 1)[-1].replace(':', '-')
        (records / 'ladder-continuation.json').write_text(json.dumps({
            'version':1, 'project':self.env['PROJECT'], 'region':self.env['REGION'],
            'generation':'f'*32, 'repository_head_commit':'a'*40, 'pass_number':1,
            'image_ref':self.env['IMAGE_REF'], 'upgrade':upgrade,
            'baselines':{'1':f"observation-before-{key}-{'f' * 32}-pass1.json"} if upgrade else {},
            'product_tree':'d'*40, 'started_at':datetime.now(timezone.utc).isoformat()}))
        # Phase 50 built the generation's image from this product tree, from
        # committed build inputs, in the generation's first launch.
        (records / f'image-build-{key}.json').write_text(json.dumps({
            'image':self.env['IMAGE_REF'], 'product_tree':'d'*40, 'repository_head_commit':'a'*40,
            'built_at':datetime.now(timezone.utc).isoformat(), 'clean_inputs':BUILD_INPUTS}))

    def test_r2_missing_pass1_is_named_refusal_without_active_fallback(self):
        self.alert_proof()
        directory = self.work / 'deployments' / self.env['PROJECT']
        active = [{'row_count':'1', 'observed_days':'1', 'latest_observed_day':'2026-09-01'}]
        (directory / 'observation-before.json').write_text(json.dumps(active))
        result = self.run_phase('95-resume.sh', ALERT_PROVEN='1', PMAX_ALERT_CONFIRMED='1',
            PMAX_SKIPPED_ALERT_SILENT='1', OBSERVATION_SQL='SELECT row_count FROM raw_observations')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('first-pass observation baseline is missing', result.stdout)
        self.assertNotIn('Traceback', result.stdout)
        self.assertFalse(any(c['args'][:3] == ['scheduler','jobs','resume'] for c in self.calls()))

    def test_phase90_drills_only_on_the_skipped_record_of_this_launch(self):
        path = self.lease_proof()
        kept = self.env['SKIPPED_PROOF_SHA256']
        original = path.read_bytes()
        elsewhere = self.work / 'elsewhere.json'
        elsewhere.write_bytes(original)
        for name, change, digest in (
                ('missing', path.unlink, kept), ('other bytes', lambda: path.write_bytes(original + b'\n'), kept),
                ('a link', lambda: (path.unlink(), path.symlink_to(elsewhere)), kept),
                ('phase 75 kept nothing', lambda: None, '')):
            with self.subTest(name):
                change()
                self.log.write_text('')
                result = self.run_phase('90-alert.sh', SKIPPED_PROOF_SHA256=digest)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('phase 90', result.stdout)
                self.assertNotIn('Traceback', result.stdout)
                self.assertEqual([c for c in self.calls() if c['command'] == 'gcloud'], [])
                if path.is_symlink(): path.unlink()
                path.write_bytes(original)

    def test_r2_authorized_user_with_impersonation_url_refuses(self):
        self.adc.write_text(json.dumps({'type':'authorized_user',
            'service_account_impersonation_url':'https://example.test/impersonate'}))
        result = self.run_phase('68-migration.sh')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertFalse(any(c['command'] in ('bq','retention_sql','adc_tokeninfo') for c in self.calls()))

    def test_r2_alert_proof_requires_matching_source_records(self):
        directory = self.work / 'deployments' / self.env['PROJECT']
        for filename, field, value in (
            ('alert-submission-sha256-current.json','failed_execution_id','other-execution'),
            ('alert-submission-sha256-current.json','submitted_at','2026-09-18T00:50:00+00:00'),
            ('lease-drill-evidence-sha256-current-pass1.json','skipped_execution_id','other-skip'),
            ('lease-drill-evidence-sha256-current-pass1.json','skipped_run_id','other-run'),
            ('lease-drill-evidence-sha256-current-pass1.json','skipped_observed_at','2026-09-17T00:00:00+00:00'),
            ('alert-submission-sha256-current.json','image_digest','other-image'),
            ('lease-drill-evidence-sha256-current-pass1.json',None,None)):
            with self.subTest(filename=filename, field=field):
                self.alert_proof()
                target=directory/filename
                if field:
                    document=json.loads(target.read_text()); document[field]=value
                    target.write_text(json.dumps(document))
                else: target.unlink()
                self.keep_hashes()
                self.log.write_text('')
                result = self.run_phase('95-resume.sh', UPGRADE='0', ALERT_PROVEN='1',
                    PMAX_ALERT_CONFIRMED='1', PMAX_SKIPPED_ALERT_SILENT='1')
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('alert-proof', result.stdout)
                self.assertFalse(any(c['args'][:3]==['scheduler','jobs','resume'] for c in self.calls()))

    def test_r2_phase68_does_not_invent_adc_verification(self):
        source=self.functions.read_text()
        source=re.sub(r'^capture_retention_operator\(\) \{\n.*?^\}',
            'capture_retention_operator() {\n  RETENTION_OPERATOR_ACCOUNT=operator@example.test\n  RETENTION_OPERATOR_IMPERSONATION=\n  RETENTION_OPERATOR_ADC_VERIFIED=false\n}',
            source, flags=re.M|re.S)
        self.functions.write_text(source)
        result=self.run_phase('68-migration.sh')
        path=self.work/'deployments'/self.env['PROJECT']/f'migration-{self.RETENTION_KEY}.json'
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertFalse(path.exists(), 'phase68 must not claim unverified ADC as true')

    def run_pty(self, command, env, answer=None, *, answers=(), timeout=120):
        """COMMAND on a terminal. ANSWER answers the first "Type yes:"; ANSWERS
        is a list of (prompt, reply) taken in order, a reply a string or a
        function that returns one when its prompt appears."""
        import errno
        import pty
        import select
        import time
        master, slave = pty.openpty()
        process = subprocess.Popen(command, env=env, stdin=slave, stdout=slave, stderr=slave)
        os.close(slave)
        output = bytearray()
        sent = False
        pending = list(answers)
        searched = 0
        deadline = time.monotonic() + timeout
        try:
            while time.monotonic() < deadline:
                ready, _, _ = select.select([master], [], [], 0.1)
                if ready:
                    try: part=os.read(master, 65536)
                    except OSError as exc:
                        if exc.errno == errno.EIO: break
                        raise
                    if not part: break
                    output.extend(part)
                    if answer is not None and not sent and b'Type yes:' in output:
                        os.write(master, (answer+'\n').encode()); sent=True
                    while pending and pending[0][0].encode() in output[searched:]:
                        prompt, reply = pending.pop(0)
                        searched = output.index(prompt.encode(), searched) + len(prompt)
                        os.write(master, ((reply() if callable(reply) else reply) + '\n').encode())
                if process.poll() is not None and not ready: break
            if process.poll() is None:
                try: process.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    process.kill()
                    self.fail('pty command timed out: '+output.decode(errors='replace'))
            return subprocess.CompletedProcess(command, process.wait(), output.decode(errors='replace'))
        finally:
            os.close(master)
            if process.poll() is None: process.kill(); process.wait()

    def test_r2_tty_resume_prompt_requires_yes_and_preserves_flags_on_no(self):
        self.alert_proof()
        for answer in ('no', 'yes'):
            with self.subTest(answer=answer):
                script = '''set -euo pipefail; source "$1"
trap 'printf "FLAGS=%s/%s\\n" "${PMAX_ALERT_CONFIRMED:-unset}" "${PMAX_SKIPPED_ALERT_SILENT:-unset}"' EXIT
confirm_human_phase 95-resume
'''
                result=self.run_pty(['bash','-c',script,'bash',str(self.functions)],
                    {**self.env,'LADDER_GENERATION':'f'*32,'PMAX_CONFIRMED_PHASES':''},
                    answers=[('Type yes to resume:', answer)])
                if answer=='no':
                    self.assertNotEqual(result.returncode,0,result.stdout)
                    self.assertIn('FLAGS=unset/unset',result.stdout)
                else:
                    self.assertEqual(result.returncode,0,result.stdout)
                    self.assertIn('FLAGS=1/1',result.stdout)

    def test_phase_00_refuses_a_listed_resume_on_a_terminal(self):
        command = ['bash','-c','set -euo pipefail; source "$1"; source "$2"',
                   'bash',str(self.functions),str(root/'deploy/phases/00-preflight.sh')]
        inputs = self.launch_inputs()
        result=self.run_pty(command,{**self.env,**inputs,'PMAX_CONFIRMED_PHASES':'68-migration,89-retention,95-resume'})
        self.assertNotEqual(result.returncode,0,result.stdout)
        self.assertIn('on a terminal 95-resume is confirmed at its own prompt',result.stdout)
        self.assertFalse(any(c['command'] == 'uv' and 'probe' in c['args'] for c in self.calls()))
        result=self.run_pty(command,{**self.env,**inputs,'PMAX_CONFIRMED_PHASES':'68-migration,89-retention'})
        self.assertEqual(result.returncode,0,result.stdout)
        self.assertIn('asks on this terminal for the signed review in phase 85',result.stdout)

    def make_followup_driver(self, *, real25=False, sourced=(), upgrade=False):
        """The ladder driver with stub phases. `sourced` names further phases
        to source from the repository and `upgrade` seeds an upgrade
        continuation; with neither, the driver is the one every case had."""
        ladder=self.work/'driver'
        phases=ladder/'deploy/phases'
        phases.mkdir(parents=True)
        source=(root/'deploy/deploy.sh').read_text()
        driver=ladder/'deploy/deploy.sh'; driver.write_text(source)
        (ladder/'deploy/alert-policy.json').symlink_to(root/'deploy/alert-policy.json')
        (ladder/'deploy/lib').symlink_to(root/'deploy/lib', target_is_directory=True)
        specs=re.findall(r'^  "([0-9]+-[^|]+)\|[^\"]+"$',source,re.M)
        for phase in specs: (phases/(phase+'.sh')).write_text(':\n')
        (phases/'00-preflight.sh').write_text('UPGRADE=1; export UPGRADE\nsource "$U11_SOURCE_ROOT/deploy/phases/00-preflight.sh"\n')
        if real25:
            (phases/'25-dry-run.sh').write_text('source "$U11_SOURCE_ROOT/deploy/phases/25-dry-run.sh"\n')
        (phases/'50-build-deploy.sh').write_text('IMAGE_REF="$PMAX_IMAGE_REF"; export IMAGE_REF\n')
        # The stand-ins of phases 75, 85 and 88 leave what the real ones leave
        # for the phases after them (DRIVER_PROOF): phase 75's exports, evidence
        # entry and published-run record, phase 88's rehearsal record with this
        # launch's twin proof and the tags of its runs, and phase 85's
        # validation, shown change list and, unless a case says
        # U11_CONFIRMED=0, the operator's word about the alert email.
        driver_proof = self.work / 'driver_proof.py'
        driver_proof.write_text(self.DRIVER_PROOF)
        (phases/'75-lease-drill.sh').write_text('''LEASE_PHASE_STARTED_AT=2026-09-18T00:00:00Z
OWNER_RUN_ID=ldo-fixture
OWNER_EXECUTION=owner-fixture
CONTENDER_RUN_ID=ldc-fixture
CONTENDER_EXECUTION=contender-fixture
if [[ "$PLAN" -eq 0 ]]; then
  "$U11_DRIVER_PYTHON" "$U11_DRIVER_PROOF" population >"$WORK_DIR/population-exports"
  { IFS= read -r POPULATION_RUN_ID && IFS= read -r POPULATION_T && IFS= read -r POPULATION_TABLE_ROWS &&
    IFS= read -r PUBLISHED_RUN_RECORD_SHA256; } <"$WORK_DIR/population-exports"
  export POPULATION_RUN_ID POPULATION_T POPULATION_TABLE_ROWS PUBLISHED_RUN_RECORD_SHA256
fi
''')
        # Phase 85 leaves its validation in WORK_DIR and the persistent copy, as
        # the driver binds them after it.
        (phases/'85-review.sh').write_text('''if [[ "$PLAN" -eq 0 ]]; then
  "$U11_DRIVER_PYTHON" "$U11_DRIVER_PROOF" review
  VALIDATION_RECORD="$ROOT/deployments/$PROJECT/signed-review-validation-$(image_record_key "$IMAGE_REF").json"
  VALIDATION_TMP="$WORK_DIR/signed-review-validation.json"
  cp "$VALIDATION_RECORD" "$VALIDATION_TMP"
  RETENTION_SHOWN_SHA256="$(printf '0%.0s' {1..64})"
  if [[ "${U11_CONFIRMED:-1}" == 1 ]]; then PMAX_ALERT_CONFIRMED=1; PMAX_SKIPPED_ALERT_SILENT=1; fi
  [[ "${U11_DAY_OVER:-0}" == 0 ]] || launch_day_end() { echo 0; }
  OPERATOR_STOP=passed
fi
''')
        (phases/'88-rehearsal.sh').write_text('''if [[ "$PLAN" -eq 0 ]]; then
  "$U11_DRIVER_PYTHON" "$U11_DRIVER_PROOF" rehearsal >"$WORK_DIR/rehearsal-tags"
  { read -r DRY_RUN_TAG CANDIDATE_RUN_TAG ANCHOR_RUN_TAG && read -r REHEARSAL_RECORD_SHA256 &&
    read -r DRY_RUN_RUN_ID CANDIDATE_REBUILD_RUN_ID ANCHOR_REBUILD_RUN_ID; } <"$WORK_DIR/rehearsal-tags"
  export DRY_RUN_TAG CANDIDATE_RUN_TAG ANCHOR_RUN_TAG REHEARSAL_RECORD_SHA256
  export DRY_RUN_RUN_ID CANDIDATE_REBUILD_RUN_ID ANCHOR_REBUILD_RUN_ID
  echo "RAN 88-rehearsal stand-in for $POPULATION_RUN_ID"
fi
''')
        (phases/'90-alert.sh').write_text('source "$U11_SOURCE_ROOT/deploy/phases/90-alert.sh"\n')
        (phases/'execution-poll.sh').symlink_to(root/'deploy/phases/execution-poll.sh')
        # A phase copied whole here sources this release's proof steps beside it.
        (phases/'release-proof.sh').symlink_to(root/'deploy/phases/release-proof.sh')
        (phases/'95-resume.sh').write_text('source "$U11_SOURCE_ROOT/deploy/phases/95-resume.sh"\n')
        for name in sourced:
            (phases/(name+'.sh')).write_text(f'source "$U11_SOURCE_ROOT/deploy/phases/{name}.sh"\n')
        records=ladder/'deployments'/self.env['PROJECT']; records.mkdir(parents=True)
        self.seed_continuation(ladder, upgrade=upgrade)
        env={**self.env,'PMAX_IMAGE_REF':self.env['IMAGE_REF'],
            'PMAX_NOTIFICATION_CHANNEL':'test-channel',
            'PMAX_CONFIRMED_PHASES':','.join(p for p in specs if p != '85-review'),
            'REVIEW_RECORDED':'1', 'U11_DRIVER_PYTHON': sys.executable, 'U11_DRIVER_PROOF': str(driver_proof)}
        command=['bash',str(driver),'--project',self.env['PROJECT'],'--region',self.env['REGION'],
                 '--config-uri',self.env['CONFIG_URI'],'--credential-file',self.env['CREDENTIAL_FILE']]
        return command,env,records

    # The proof state the stand-ins of phases 75, 85 and 88 leave, read from
    # the launch's shell: ROOT, PROJECT, IMAGE_REF, RUN_DAY and the exports.
    DRIVER_PROOF = r"""
import json, os, secrets, sys
from datetime import datetime, timezone
from pathlib import Path
image, day = os.environ['IMAGE_REF'], os.environ['RUN_DAY']
key = image.rsplit('@', 1)[-1].replace(':', '-')
records = Path(os.environ['ROOT']) / 'deployments' / os.environ['PROJECT']
now = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%fZ')
sys.path.insert(0, os.environ['U11_SOURCE_ROOT'] + '/deploy/lib')
from rollback_release import ANCHOR_REPORTING_DDL, reporting_ddl_steps
step = sys.argv[1]
if step == 'population':
    run_id = f'run-{day}-{now[:10].replace("-", "")}-{secrets.token_hex(6)}-ldo-fixture'
    rows = {table: 10 for table in reporting_ddl_steps()}
    path = records / f'population-evidence-{key}.json'
    document = json.loads(path.read_text()) if path.exists() else {'image_digest': image, 'entries': []}
    document['entries'].append({'run_day': day, 'run_id': run_id, 'started_at': now, 't': now, 'table_rows': rows,
                                'generation': os.environ.get('LADDER_GENERATION', '')})
    path.write_text(json.dumps(document))
    print(run_id); print(now); print(json.dumps(rows, sort_keys=True, separators=(',', ':')))
    import hashlib
    published = records / f'published-run-evidence-{key}.json'
    published.write_text(json.dumps({'run_id': run_id, 'image_digest': image, 'mode': 'run', 'status': 'SUCCESS',
                                     'report_uri': f'gs://test-report-bucket/reports/{run_id}.md', 'started_at': now,
                                     'finished_at': now, 'credential_fingerprint': 'abc123def456'}))
    print(hashlib.sha256(published.read_bytes()).hexdigest())
elif step == 'review':
    # The validation of a review that names the published run of this launch.
    run = json.loads((records / f'published-run-evidence-{key}.json').read_text())
    (records / f'signed-review-validation-{key}.json').write_text(json.dumps({
        'validated': True, 'decision': 'GO', 'image_digest': image, 'run_id': run['run_id'],
        'recorded_run_started_at': run['started_at'], 'report_uri': run['report_uri'],
        'parity_run_id': 'parity-fixture', 'reviewer': 'operator@example.test', 'reviewed_at': now,
        'validated_at': now}))
else:
    import hashlib
    import yaml
    from pmax_pack.retention import new_step_names
    tags = ['d88-' + secrets.token_hex(8), 'c88-' + secrets.token_hex(8), 'a88-' + secrets.token_hex(8)]
    eight, fourteen = list(ANCHOR_REPORTING_DDL), list(reporting_ddl_steps())
    stamp = now[:10].replace('-', '') + '-' + now[11:19].replace(':', '') + now[20:26]
    dry, candidate, anchor = (f'rebuild-{day}-{stamp}-{tag}' for tag in tags)
    # The anchor checkout: its manifest holds the anchor's (v2.2.0) step names.
    checkout = records / 'proof-anchor'
    manifest = checkout / 'src/pmax_pack/manifest.yaml'
    manifest.parent.mkdir(parents=True, exist_ok=True)
    names = json.loads(Path(os.environ['U11_SOURCE_ROOT'], 'deploy/tests/fixtures/anchor-manifest-steps.json')
                       .read_text())['steps']
    manifest.write_text(yaml.safe_dump({'steps': [{'name': name} for name in names]}))
    proof = {'status': 'PASSED', 'image_digest': image, 'run_day': day,
             'population_run_id': os.environ.get('POPULATION_RUN_ID', ''), 'population_t': os.environ.get('POPULATION_T', ''),
             'candidate_rebuild_run_id': candidate, 'anchor_rebuild_run_id': anchor,
             'candidate_snapshot': {'path': '/w/candidate/snapshot.duckdb', 'sha256': '1' * 64, 'tables': fourteen},
             'anchor_snapshot': {'path': '/w/anchor/snapshot.duckdb', 'sha256': '2' * 64, 'tables': eight},
             'checker': {'passed': True, 'tables': fourteen, 'exit': 0},
             'diff': {'passed': True, 'tables': eight, 'exit': 0},
             'caps': {'passed': True, 'run_id': candidate,
                      'steps': {name: {'class': 'billed', 'measured': 10485760, 'passed': True}
                                for name in new_step_names(manifest)}}}
    retention = 'never' if os.environ.get('STORAGE') == 'incremental' else str(int(os.environ['REPORTING_WINDOW_DAYS']) + 1)
    record = records / f'rehearsal-evidence-{key}.json'
    record.write_text(json.dumps({
        'image_digest': image, 'target_dataset': os.environ['DATASET_VERIFY'], 'confirmed_value': retention,
        'rehearsal_passed': True, 'option_map_asserted': True, 'never_expire_asserted': True,
        'looker_probes_passed': True, 'anchor_rehearsal_applicable': True, 'anchor_rebuild_passed': True,
        'twin_restored': True, 'twin_diff_passed': True, 'anchor_source_commit': 'a' * 40,
        'anchor_digest': 'test-image@sha256:anchor', 'anchor_checkout': str(checkout), 'anchor_hard_failures': 0,
        'anchor_as_of': day, 'anchor_report_uri': f'gs://test-report-bucket/reports/test-pmax-project/{anchor}.md',
        'release_proof_passed': True, 'proof': proof}))
    print(' '.join(tags))
    print(hashlib.sha256(record.read_bytes()).hexdigest())
    print(dry, candidate, anchor)
"""

    # The cloud of the upgrade route, in front of the shim of this suite.
    # It keeps the run ledger and the live publication as the job's executions
    # leave them, so every phase reads what an earlier one did: phase 70's
    # rebuild of the live marts (a ledger row of the run its tagged execution
    # made, and the publication), phase 75's drill (the owner's run is the
    # publication the drill leaves; the drill's other reads are
    # deploy/tests/fakes/population_fake.py's), phase 85's read of the signed
    # run, and the re-check of phases 85, 89 and 95 (the publication, and the
    # ledger since T). Phase 88's calls go to deploy/tests/fakes/rehearsal_fake.py,
    # which writes its dry run, its twin rebuild and the anchor's rebuild into
    # the same ledger. Every call is appended to U11_ROUTE_CALLS first, a job
    # execution with the role execution() gave it. An execution the route does
    # not start, whole command against U11_ROUTE_EXPECT, is refused before it
    # runs.
    ROUTE_CLOUD = r"""
import json, os, re, runpy, sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
tool, args = sys.argv[1], sys.argv[2:]
text = ' '.join(args)
EXPECT = json.loads(os.environ['U11_ROUTE_EXPECT'])
ASYNC = ['--async', '--format=value(metadata.name)', '--quiet']
WAIT = ['--task-timeout=6h', '--wait', '--quiet']
REBUILD = f"--args=rebuild,--as-of,{EXPECT['day']},--target-dataset,"
# Each job execution the route starts: its role, the form of its run tag
# (None: it sets none), and its arguments after the job, project and region.
EXECUTIONS = (
    ('70 rebuild', r'p70-[0-9a-f]{16}', ['--task-timeout=24h', REBUILD + EXPECT['marts'], 'ENV', *ASYNC]),
    ('70 run', r'p70-[0-9a-f]{16}', ['--task-timeout=24h', '--args=run', 'FIRST RUN ENV', *ASYNC]),
    ('70 history', r'p70-[0-9a-f]{16}', ['--task-timeout=24h', REBUILD + EXPECT['marts'] + ',--window-start,'
                                         + EXPECT['history_start'], 'ENV', *ASYNC]),
    ('75 drill owner', r'ldo-[0-9]{14}-[0-9]{1,5}', ['--args=run', 'ENV', *ASYNC]),
    ('75 drill contender', r'ldc-[0-9]{14}-[0-9]{1,5}', ['--args=run', 'ENV', *ASYNC]),
    ('88 dry run', r'd88-[0-9a-f]{16}', [REBUILD + EXPECT['marts'] + ',--dry-run', 'ENV', *WAIT]),
    ('88 twin rebuild', r'c88-[0-9a-f]{16}', [REBUILD + EXPECT['verify'], 'ENV', *WAIT]),
    ('90 probe', None, ['--args=probe', *ASYNC]),
)

# The role and run tag of the job execution this call starts, checked
# against its whole command: the job, project, region, command, day, target,
# flags and the form of its tag. A tag an earlier execution of the route
# used, or a drill contender with no owner of its suffix before it, is
# refused too. A refused execution has the role None and the reason.
def execution():
    head = ['run', 'jobs', 'execute', 'pmax-pack-daily', f"--project={EXPECT['project']}",
            f"--region={EXPECT['region']}"]
    tags = [a.rpartition('PMAX_RUN_ID=')[2] for a in args if a.startswith('--update-env-vars=')]
    tag = tags[0] if len(tags) == 1 else None
    role = next((role for role, form, rest in EXECUTIONS
                 if (tag is None if form is None else tag is not None and re.fullmatch(form, tag))
                 and args == head + [{'ENV': f'--update-env-vars=PMAX_RUN_ID={tag}', 'FIRST RUN ENV':
                                      f'--update-env-vars=PMAX_LEASE_MODE=first_run,PMAX_RUN_ID={tag}'}.get(part, part)
                                     for part in rest]), None)
    if role is None:
        return None, tag, 'no execution of the route has this command'
    earlier = [json.loads(line).get('execution') for line in Path(os.environ['U11_ROUTE_CALLS']).read_text()
               .splitlines()] if Path(os.environ['U11_ROUTE_CALLS']).exists() else []
    used = [item['tag'] for item in earlier if item and item['role']]
    if tag is not None and tag in used:
        return None, tag, f'an earlier execution of the route used the tag {tag}'
    if role == '75 drill contender' and 'ldo-' + tag.removeprefix('ldc-') not in used:
        return None, tag, f'no drill owner of the tag ldo-{tag.removeprefix("ldc-")} started before it'
    return role, tag, None

refusal = None
call = {'tool': tool, 'args': args}
if tool == 'gcloud' and args[:3] == ['run', 'jobs', 'execute']:
    role, tag, refusal = execution()
    call['execution'] = {'role': role, 'tag': tag}
with open(os.environ['U11_ROUTE_CALLS'], 'a') as stream:
    stream.write(json.dumps(call) + '\n')
if refusal:
    print(f"ROUTE FAKE  refused the execution ({refusal}): gcloud {text}", file=sys.stderr)
    sys.exit(97)
FORMAT = '%Y-%m-%dT%H:%M:%S.%fZ'
now = datetime.now(timezone.utc)
day = os.environ['RUN_DAY']
ledger_path = Path(os.environ['REHEARSAL_LEDGER'])
publication_path = Path(os.environ['U11_ROUTE_PUBLICATION'])
parity_path = Path(os.environ['U11_ROUTE_PARITY'])
sys.path.insert(0, os.environ['U11_SOURCE_ROOT'] + '/deploy/lib')
sys.path.insert(0, os.environ['U11_SOURCE_ROOT'] + '/deploy/tests/fakes')

def rehearsal():
    fake = os.environ['U11_SOURCE_ROOT'] + '/deploy/tests/fakes/rehearsal_fake.py'
    sys.argv = [fake, tool, *args]
    runpy.run_path(fake, run_name='__main__')
    sys.exit(0)

def shim():
    os.execv(os.path.join(os.environ['U11_ROUTE_SHIM'], tool), [tool, *args])

def emit(rows):
    print(json.dumps(rows)); sys.exit(0)

def param(name):
    prefix = f'--parameter={name}:'
    return next((a[len(prefix):].partition(':')[2] for a in args if a.startswith(prefix)), None)

def label(name):
    return next((a.split(':', 1)[1] for a in args if a.startswith(f'--label={name}:')), '')

def run_tag():
    found = [a.split('PMAX_RUN_ID=', 1)[1].split(',')[0] for a in args
             if a.startswith('--update-env-vars=') and 'PMAX_RUN_ID=' in a]
    return found[0] if found else ''

def ledger():
    return json.loads(ledger_path.read_text())

def publish(run_id):
    from rollback_release import reporting_ddl_steps
    publication_path.write_text(json.dumps({table: {'rows': 10, 'run_id': run_id, 'as_of': day}
                                            for table in reporting_ddl_steps()}))

def drill_run(tag):
    import population_fake
    return population_fake.run_id(tag, json.loads(Path(os.environ['U11_POPULATION']).read_text()))

labels = {'app': 'pmax', 'env': os.environ['U11_ROUTE_ENV']}
if tool == 'uv':
    if 'pmax-pack' in args and 'parity' in args:
        # The parity run of phase 80: its run id as parity_run_id gives it, and
        # its SUCCESS row, which only that id finds.
        option = lambda name: args[args.index(name) + 1]
        runs = json.loads(parity_path.read_text()) if parity_path.exists() else {}
        run_id = f"parity-{option('--account')}-{option('--date')}-{os.environ['PMAX_RUN_ID']}"
        runs[run_id] = os.environ['PMAX_IMAGE_DIGEST']
        parity_path.write_text(json.dumps(runs)); sys.exit(0)
    if any(a.endswith('/scripts/twin_diff.py') for a in args) or 'pmax-pack' in args and (
            'rebuild' in args or ('retention' in args and '--target-dataset' in args)):
        rehearsal()
    shim()
if tool == 'gcloud':
    tag = run_tag()
    if args[:3] == ['run', 'jobs', 'execute'] and tag.startswith('p70-'):
        # The rebuild of the live marts phase 70 started: the run the job
        # makes of it (cli.py names it by the command, the day, the start and
        # the supplied tag), its exit row, and its publication. The route's
        # clock runs forward: the rebuild ends a second before the drill's
        # winning execution would start were it read now (the drill is read
        # later, so the rebuild comes before its own launch's population run)
        # and starts after every moment the route dated before it, waiting
        # when it must.
        import population_fake, time
        scenario = json.loads(Path(os.environ['U11_POPULATION']).read_text())

        def moments():
            found = [row.get(field) for row in ledger() for field in ('first_event', 'started_at', 'finished_at')]
            for path in Path(os.environ['U11_ROUTE_RECORDS']).glob('population-evidence-*.json'):
                found += [entry.get(field) for entry in json.loads(path.read_text()).get('entries', [])
                          for field in ('started_at', 't')]
            return [datetime.fromisoformat(moment.replace('Z', '+00:00')) for moment in found if moment]

        while True:
            now = datetime.now(timezone.utc)
            finished = population_fake.run_times(scenario)[0] - timedelta(seconds=1)
            started = (finished - timedelta(seconds=1)).replace(microsecond=0)
            last = max(moments(), default=None)
            if last is None or started > last:
                break
            if (last - started).total_seconds() > 30:
                raise SystemExit(f'the route clock cannot date the rebuild after {last.isoformat()}')
            time.sleep((last - started).total_seconds() + 1)
        mode = 'run' if '--args=run' in args else 'rebuild'
        run_id = f"{mode}-{day}-{started.strftime('%Y%m%d-%H%M%S%f')}-{tag}"
        rows = ledger()
        rows.append({'run_id': run_id, 'status': 'SUCCESS', 'mode': mode, 'as_of': day,
                     'image_digest': os.environ['IMAGE_REF'], 'publish_status': 'SUCCESS',
                     'credential_fingerprint': os.environ['PINNED_CREDENTIAL_FINGERPRINT'],
                     'report_uri': f"gs://{os.environ['REPORT_BUCKET']}/reports/{os.environ['PROJECT']}/{run_id}.md",
                     'started_at': started.strftime('%Y-%m-%dT%H:%M:%SZ'),
                     'finished_at': finished.strftime('%Y-%m-%dT%H:%M:%SZ'), 'pending_after': '0',
                     'first_event': started.strftime(FORMAT)})
        ledger_path.write_text(json.dumps(rows))
        publish(run_id)
        print(f'execution-{tag}'); sys.exit(0)
    if args[:4] == ['run', 'jobs', 'executions', 'describe'] and args[4].startswith('execution-p70-') \
            and '--format=json' in args:
        # The execution as the job ran it: the job's image, and the arguments
        # and env overrides of the execute that started it.
        tag = args[4].removeprefix('execution-')
        calls = [json.loads(line) for line in Path(os.environ['U11_ROUTE_CALLS']).read_text().splitlines()]
        [started] = [c['args'] for c in calls if c['args'][:3] == ['run', 'jobs', 'execute']
                     and any(a.startswith('--update-env-vars=') and a.endswith('PMAX_RUN_ID=' + tag)
                             for a in c['args'])]
        arguments = next(a.split('=', 1)[1].split(',') for a in started if a.startswith('--args='))
        env = [dict(zip(('name', 'value'), pair.split('=', 1))) for a in started
               if a.startswith('--update-env-vars=') for pair in a.split('=', 1)[1].split(',') if pair]
        emit({'spec': {'template': {'spec': {'containers': [
            {'image': os.environ['IMAGE_REF'], 'args': arguments, 'env': env}]}}}})
    if args[:4] == ['run', 'jobs', 'executions', 'describe'] and args[4].startswith('execution-p70-'):
        print(now.strftime('%Y-%m-%dT%H:%M:%SZ') + '\t1\t0'); sys.exit(0)
    if args[:3] == ['run', 'jobs', 'execute'] and tag.startswith('ldo-'):
        # The drill's owner wins and publishes; the rest of the drill is the shim's.
        publish(drill_run(tag))
        shim()
    if args[:3] == ['run', 'jobs', 'execute'] and tag.startswith(('d88-', 'c88-')) \
            or args[:2] == ['auth', 'print-access-token'] or args[:2] == ['storage', 'cat'] and '-a88-' in args[2]:
        rehearsal()
    if args[:3] == ['storage', 'buckets', 'describe'] and '--format=json(labels)' in args:
        emit({'labels': labels})
    if args[:3] == ['run', 'jobs', 'describe'] and '--format=json(metadata.labels)' in args:
        emit({'metadata': {'labels': labels}})
    shim()
if tool == 'bq':
    if 'show' in args and '--dataset' in args:
        emit({'labels': labels})
    if 'query' not in args:
        shim()
    stage = label('stage')
    if stage == 'ladder-88':
        rehearsal()
    if stage == 'ladder-70' and 'WITH latest AS' in text:
        # The read's window starts an hour before the execution's recorded
        # start: a run whose first row lies before it has no start.
        tag = param('run_tag')
        window = datetime.strptime(param('started_at'), '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=timezone.utc)
        fields = ('run_id', 'status', 'credential_fingerprint', 'report_uri', 'image_digest', 'mode', 'started_at',
                  'finished_at', 'pending_after', 'publish_status')
        found = []
        for row in ledger():
            if row['run_id'].endswith('-' + tag) and f"mode = '{row['mode']}'" in text:
                found.append({field: row.get(field) for field in fields})
                begun = datetime.strptime(row['started_at'], '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=timezone.utc)
                if begun < window - timedelta(hours=1):
                    found[-1]['started_at'] = None
        emit(found)
    if stage == 'ladder-75' and 'SELECT run_id, status FROM' in text:
        # The drill's two exit rows, which phase 75's pass-1 record binds.
        emit([{'run_id': drill_run(param('owner_run_id')), 'status': 'SUCCESS'},
              {'run_id': drill_run(param('contender_run_id')), 'status': 'SKIPPED'}])
    if stage in ('ladder-85', 'ladder-89', 'ladder-95') and 'AS run_rows' in text:
        published = json.loads(publication_path.read_text()) if publication_path.exists() else {}
        emit([{'table_name': table, 'row_count': str(entry['rows']), 'run_rows': str(entry['rows']),
               'run_ids': '1', 'run_id': entry['run_id'], 'as_of_rows': str(entry['rows']), 'as_of_days': '1',
               'as_of': entry['as_of']} for table, entry in published.items()])
    if stage in ('ladder-85', 'ladder-89', 'ladder-95') and 'event_ts >= TIMESTAMP(@t)' in text:
        t = datetime.strptime(param('t'), FORMAT).replace(tzinfo=timezone.utc)
        emit([{'run_id': row['run_id'], 'first_event': row['first_event'], 'status': row['status'],
               'mode': row['mode'], 'as_of': row['as_of']} for row in ledger()
              if datetime.strptime(row['first_event'], FORMAT).replace(tzinfo=timezone.utc) >= t])
    if "stage = 'parity'" in text:
        run_id = re.search(r"run_id = '(parity-[^']+)'", text)[1]
        runs = json.loads(parity_path.read_text()) if parity_path.exists() else {}
        if run_id not in runs:
            emit([])
        detail = {**json.loads(os.environ['U11_ROUTE_PINS']), 'image_digest': runs[run_id],
                  'result': {'matched_metrics': 3}}
        emit([{'run_id': run_id, 'status': 'SUCCESS', 'detail': json.dumps(detail)}])
    if "event = 'EXITED'" in text and param('run_id') is not None:
        # Phase 85's read of the signed run: the drill's winner, which phase 75
        # read with the rest of the drill, or a rebuild of phase 70. A case may
        # change the row (signed-row.json).
        import population_fake
        tag = param('run_id').partition('-000000000000-')[2]
        winners = population_fake.winner_rows({'owner_run_id': tag, 'contender_run_id': 'none'},
                                              json.loads(Path(os.environ['U11_POPULATION']).read_text()))
        found = [row for row in (*ledger(), *winners) if row['run_id'] == param('run_id')][-1:]
        changed = ledger_path.with_name('signed-row.json')
        change = json.loads(changed.read_text()) if changed.exists() else {}
        emit([{**{field: row[field] for field in ('report_uri', 'status', 'mode', 'image_digest')}, **change}
              for row in found])
shim()
"""

    LOOKER_STUB = '''looker_probes() {
  echo "LOOKER PRECHECK $1"
  printf '{"status":"PASSED"}\\n' >"$WORK_DIR/looker-probes.json"
  echo "Looker probe evidence: $WORK_DIR/looker-probes.json"
}
'''

    # Every phase of the route that is the real one; the phases before 70 that
    # change the project, 68 among them, stay the driver's stand-ins.
    ROUTE_PHASES = ('70-first-run', '75-lease-drill', '80-parity', '85-review', '88-rehearsal', '89-retention',
                    '90-alert', '95-resume')
    # A `date` a case can move: it adds the seconds the file U11_ROUTE_CLOCK
    # holds to the time.
    ROUTE_DATE = r"""#!/usr/bin/env bash
if [[ -s "$U11_ROUTE_CLOCK" && "$1" == -u && "$2" == +* ]]; then
  exec "$U11_DRIVER_PYTHON" -c '
import sys, time
now = time.time() + float(open(sys.argv[1]).read())
print(int(now) if sys.argv[2] == "+%s" else time.strftime(sys.argv[2][1:], time.gmtime(now)))' "$U11_ROUTE_CLOCK" "$2"
fi
exec /bin/date "$@"
"""

    def upgrade_route(self, shape='upgrade', storage='window'):
        """The documented upgrade route over one records folder: one launch of
        the driver with standard input closed, which waits at its stop for the
        two operator files. SHAPE is "upgrade", "first install" (no Job and no
        records) or "continued" (a first install whose Job exists).

        Phases 00, 25 and ROUTE_PHASES are the real ones, the latter from a
        copy of the phases folder a case may break one handoff in. Only their
        external effects are faked: ROUTE_CLOUD and the shims behind it, an
        anchor checkout without the anchor's code
        (deploy/tests/fakes/anchor_checkout.py) and the Looker probes."""
        from types import SimpleNamespace
        from pmax_pack.parity import REFERENCE_COMMIT, reference_query_hash
        import anchor_checkout
        # A live retention apply refuses an image without a full sha256 digest.
        self.env['IMAGE_REF'] = self.RETENTION_IMAGE
        anchor = anchor_checkout.make(self.work / 'anchor-checkout', root, [])
        self.env['PMAX_ANCHOR_CHECKOUT'] = str(anchor)
        upgrade = shape == 'upgrade'
        if storage == 'incremental':
            self.set_storage(storage)
            # Phase 00 reads where the anchor's history rebuild would start.
            shutil.copyfile(root / 'src/pmax_pack/extract.py', anchor / 'src/pmax_pack/extract.py')
        command, env, records = self.make_followup_driver(real25=True, upgrade=upgrade)
        if shape == 'first install':
            preflight = records.parents[1] / 'deploy/phases/00-preflight.sh'
            preflight.write_text(preflight.read_text().replace('UPGRADE=1', 'UPGRADE=0'))
            command += ['--config-file', str(self.config)]
            for path in records.iterdir():
                path.unlink()
        folder = self.work / 'route' / 'phases'
        shutil.copytree(root / 'deploy/phases', folder)
        (folder.parent / 'lib').symlink_to(root / 'deploy/lib', target_is_directory=True)
        (folder / 'looker-probes.sh').write_text(self.LOOKER_STUB)
        driver_phases = records.parents[1] / 'deploy/phases'
        for name in self.ROUTE_PHASES:
            (driver_phases / f'{name}.sh').write_text(f'source {shlex.quote(str(folder / name))}.sh\n')
        (records / 'source-characterization-rows.json').write_text('{}')
        # The drill's winning run a second long, ending a second before T and
        # completing half a second later: the route's clock can then date each
        # phase-70 rebuild between the launch before and its own population run.
        scenario = self.work / 'population-scenario.json'
        scenario.write_text(json.dumps({'run_seconds': 1, 'preparation_seconds': 0, 'exit_seconds': 1,
                                        'completion_seconds': 0.5}))
        state = self.work / 'route-state'
        state.mkdir()
        for name, value in (('ledger.json', []), ('twin-schema.json', {}), ('twin-refill.json', {}),
                            ('candidate-schema.json', {})):
            (state / name).write_text(json.dumps(value))
        (state / 'cap-findings').mkdir()
        self.route_calls = self.work / 'route-calls.jsonl'
        env.update({'U11_POPULATION': str(scenario), 'PINNED_CREDENTIAL_FINGERPRINT': self.FINGERPRINT,
                    'PMAX_LEASE_DRILL_PAUSE_SECONDS': '0', 'PMAX_ANCHOR_CHECKOUT': str(anchor) if upgrade else '',
                    'PMAX_TEST_OPERATOR_WAIT_SECONDS': '0.1',
                    # Phase 88's fake (deploy/tests/fakes/rehearsal_fake.py) with the pair in force.
                    'REHEARSAL_REAL_UV': self.env['U11_REAL_UV'], 'REHEARSAL_LOG': str(self.work / 'rehearsal.jsonl'),
                    'REHEARSAL_SCHEMA': str(state / 'twin-schema.json'),
                    'REHEARSAL_REFILL': str(state / 'twin-refill.json'),
                    'REHEARSAL_LEDGER': str(state / 'ledger.json'),
                    'REHEARSAL_CANDIDATE_SCHEMA': str(state / 'candidate-schema.json'),
                    'REHEARSAL_CAP_FINDINGS': str(state / 'cap-findings'), 'REHEARSAL_ANCHOR': str(anchor),
                    'REHEARSAL_LIB': str(root / 'deploy/lib'), 'REHEARSAL_SCRIPTS': str(root / 'scripts'),
                    'REHEARSAL_FAKES': str(root / 'deploy/tests/fakes'), 'REHEARSAL_COMPLETE_DAYS': '',
                    'REHEARSAL_PUBLISHED': ','.join(rollback_release.reporting_ddl_steps()),
                    'REHEARSAL_ANCHOR_WRITES': ','.join(rollback_release.ANCHOR_REPORTING_DDL),
                    'REHEARSAL_ANCHOR_LEDGER': '1', 'U11_ROUTE_PUBLICATION': str(state / 'publication.json'),
                    'U11_ROUTE_PARITY': str(state / 'parity-runs.json'), 'U11_ROUTE_CLOCK': str(state / 'clock'),
                    'U11_STATE_CHANGE_FILE': str(state / 'state-change'), 'U11_GIT_CHANGE': str(state / 'git-change'),
                    'U11_ROUTE_CALLS': str(self.route_calls), 'U11_ROUTE_RECORDS': str(records)})
        # The anchor an upgrade names, as phase 25 records it.
        if upgrade:
            self.anchor_record()
            for name in ('rollback-anchor.txt', 'previous-image.txt'):
                shutil.copy2(self.work / 'deployments' / self.env['PROJECT'] / name, records / name)
        wrap = self.work / 'route-bin'
        wrap.mkdir()
        fake = self.work / 'route_fake.py'
        fake.write_text(self.ROUTE_CLOUD)
        for tool in ('bq', 'gcloud'):
            (wrap / tool).write_text(f'#!/usr/bin/env bash\nexec "$U11_DRIVER_PYTHON" "$U11_ROUTE_FAKE" {tool} "$@"\n')
        (wrap / 'date').write_text(self.ROUTE_DATE)
        # Only the uv calls of phase 88's fake and the pmax-pack CLI pass through
        # the fake; the rest go to the shim directly.
        (wrap / 'uv').write_text('#!/usr/bin/env bash\ncase " $* " in\n'
                                 '  *" pmax-pack "*|*"/scripts/twin_diff.py "*) '
                                 'exec "$U11_DRIVER_PYTHON" "$U11_ROUTE_FAKE" uv "$@" ;;\nesac\n'
                                 'exec "$U11_ROUTE_SHIM/uv" "$@"\n')
        for tool in wrap.iterdir():
            tool.chmod(0o755)
        config = load_config(str(self.config))
        # The observation floor an upgrade continuation holds.
        floor = [{'row_count': '12', 'observed_days': '3', 'latest_observed_day': '2026-09-18'}]
        if upgrade:
            for name in (f"observation-before-{self.RETENTION_KEY}-{'f' * 32}-pass1.json", 'observation-before.json'):
                (records / name).write_text(json.dumps(floor))
        env.update({'PATH': f"{wrap}:{env['PATH']}", 'U11_ROUTE_SHIM': str(self.bin), 'U11_ROUTE_FAKE': str(fake),
                    'U11_ROUTE_ENV': config.env,
                    'U11_ROUTE_PINS': json.dumps({'query_hash': reference_query_hash(),
                                                 'reference_commit': REFERENCE_COMMIT,
                                                 'api_version': config.api_version})})
        env.pop('REVIEW_RECORDED')
        # Two live tables whose options differ from the map: an apply that goes
        # ahead changes them. On incremental storage phase 68 has cleared all.
        self.seed_options(differing=storage == 'window')
        kept = self.work / 'kept-route'
        shutil.copytree(records, kept / 'records')
        shutil.copytree(state, kept / 'state')
        shutil.copyfile(self.state, kept / 'options.json')
        self.route_calls.write_text('')
        return SimpleNamespace(command=command, env=env, records=records, state=state, kept=kept, phases=folder,
                               driver_phases=driver_phases, operator=records / 'operator')

    def reset_route(self, route):
        """The records, the cloud and the tables as they were before the first launch."""
        for target, name in ((route.records, 'records'), (route.state, 'state')):
            shutil.rmtree(target)
            shutil.copytree(route.kept / name, target)
        shutil.copyfile(route.kept / 'options.json', self.state)
        self.log.write_text('')
        self.route_calls.write_text('')

    def clear_of_midnight(self, minutes):
        """Waits for the next UTC day when fewer than MINUTES are left of this one."""
        from datetime import datetime, timedelta, timezone
        now = datetime.now(timezone.utc)
        midnight = (now + timedelta(days=1)).replace(hour=0, minute=0, second=5)
        if midnight - now < timedelta(minutes=minutes):
            time.sleep((midnight - now).total_seconds())

    def set_route_day(self, route):
        """The day the next launch runs: today, or the next UTC day when its
        stop could come after 23:55."""
        from datetime import datetime, timezone
        from pmax_pack.cli import history_window_start
        self.clear_of_midnight(10)
        day = datetime.now(timezone.utc).date().isoformat()
        route.env['PMAX_RUN_DAY'] = day
        config = load_config(str(self.config))
        history = history_window_start(datetime.now(timezone.utc).date(), config.start_date,
                                       config.reporting_window_days)
        route.env['U11_ROUTE_EXPECT'] = json.dumps({'project': self.env['PROJECT'], 'region': self.env['REGION'],
                                                   'day': day, 'history_start': history.isoformat(), 'marts': self.env['DATASET_MARTS'],
                                                   'verify': self.env['DATASET_VERIFY']})

    # Seconds after which a launch counts as hung and is stopped. A whole launch
    # takes about a minute on a workstation and has taken more than four on a CI machine.
    LAUNCH_LIMIT = 900

    def start_route(self, route, **values):
        """A launch as a process, read up to its stop; (process, output)."""
        import threading
        self.set_route_day(route)
        process = subprocess.Popen(route.command, env={**route.env, **values}, text=True, stdin=subprocess.DEVNULL,
                                   stdout=subprocess.PIPE, stderr=subprocess.STDOUT, start_new_session=True)
        route.hung = hung = threading.Event()
        watchdog = threading.Timer(self.LAUNCH_LIMIT, lambda: (hung.set(), process.kill()))
        watchdog.start()
        self.addCleanup(watchdog.cancel)
        self.addCleanup(process.stdout.close)
        self.addCleanup(lambda: process.poll() is None and process.kill())
        out = ''
        for line in process.stdout:
            out += line
            if line.startswith('WAIT  ') and '/alert-confirmation.txt until ' in line:
                break
        return process, out

    def stop_files(self, out):
        """The two files as the stop words them, with the time filled in."""
        from datetime import datetime, timezone
        lines = [line.strip() for line in out.splitlines()]
        review = lines.index(next(line for line in lines if line.startswith('run_id: ')))
        confirmation = lines.index(next(line for line in lines if line.startswith('failed_execution_id=')))
        now = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
        return {'signed-review.yaml': re.sub(r'<time of the approval[^>]*>', now, '\n'.join(lines[review:review + 7])),
                'alert-confirmation.txt': '\n'.join(lines[confirmation:confirmation + 3]) + '\n'}

    def answer_stop(self, route, out, change=None):
        files = self.stop_files(out)
        for name, text in {**files, **(change(files) if change else {})}.items():
            if text is not None:
                (route.operator / name).write_text(text)

    def route_launch(self, route, *, during=None, change=None, **values):
        """One whole launch: up to its stop, then DURING (the world changes while
        it waits), then both files (CHANGE alters them), then its end."""
        process, out = self.start_route(route, **values)
        if process.poll() is None and '\nWAIT  ' in out:
            if during:
                during(out)
            self.answer_stop(route, out, change)
        out += process.stdout.read()
        code = process.wait(timeout=60)
        self.assertFalse(route.hung.is_set(), f'stopped a launch that ran for {self.LAUNCH_LIMIT} s: {out[-3000:]}')
        return code, out

    @staticmethod
    def failed_phase(out):
        failed = [line.split()[1] for line in out.splitlines()
                  if line.startswith('TIMING ') and line.endswith('result=failed') and ' launch ' not in line]
        return failed[-1] if failed else None

    def route_effects(self, start=0):
        """The external effects of the route's launches from call START on, in
        order: each execution the job ran, by the phase that started it (or
        "refused execution" for one the fake refused), each parity run, the
        anchor's rebuild, each retention apply, the re-checks of phases 85, 89
        and 95 and the two Scheduler writes of phase 95."""
        calls = [json.loads(line) for line in self.route_calls.read_text().splitlines()][start:]
        effects = []
        for call in calls:
            tool, args = call['tool'], call['args']
            text = ' '.join(args)
            if tool == 'gcloud' and args[:3] == ['run', 'jobs', 'execute']:
                # The role the fake checked the whole command against; one it
                # refused never ran, and is named so that no comparison passes it.
                effects.append(call['execution']['role'] or 'refused execution')
            elif tool == 'uv' and 'parity' in args:
                effects.append('80 parity')
            elif tool == 'uv' and 'rebuild' in args:
                effects.append('88 anchor rebuild')
            elif tool == 'uv' and '--apply' in args:
                effects.append('88 twin retention apply' if '--target-dataset' in args else '89 retention apply')
            elif tool == 'bq' and 'event_ts >= TIMESTAMP(@t)' in text:
                effects.append(f"{next(a for a in args if a.startswith('--label=stage:'))[-2:]} re-check")
            elif tool == 'gcloud' and args[:3] == ['scheduler', 'jobs', 'update']:
                effects.append('95 retries')
            elif tool == 'gcloud' and args[:3] == ['scheduler', 'jobs', 'resume']:
                effects.append('95 resume')
        return effects

    # The external effects of a launch, in order: the rebuild of the live
    # marts, the drill, parity, the alert drill, the rehearsal on the twin and
    # the re-check before the stop; after it the two live actions, each behind
    # its own re-check.
    ROUTE_EFFECTS = ['70 rebuild', '75 drill owner', '75 drill contender', '80 parity', '90 probe', '88 dry run',
                     '88 twin rebuild', '88 twin retention apply', '88 anchor rebuild', '85 re-check',
                     '89 re-check', '89 retention apply', '95 re-check', '95 retries', '95 resume']

    def altered(self):
        """The live tables an apply changed, in order."""
        return [c['args'][0].split('`')[1] for c in self.calls()
                if c['command'] == 'retention_sql' and c['args'][0].startswith('ALTER TABLE')]

    def assert_stopped(self, code, out, phase, needle, reached):
        """The launch ended in PHASE for the reason NEEDLE, did what a clean
        launch does up to the effect REACHED and nothing after it, changed no
        live table unless it stopped after the apply, and never touched the
        Scheduler."""
        self.assertNotEqual(code, 0, out)
        self.assertEqual(self.failed_phase(out), phase, out[-3000:])
        self.assertIn(needle, out)
        self.assertEqual(self.route_effects(), self.ROUTE_EFFECTS[:self.ROUTE_EFFECTS.index(reached) + 1])
        self.assertEqual(bool(self.altered()), phase == '95-resume', out[-3000:])
        self.assertFalse(any(c['args'][:3] == ['scheduler', 'jobs', 'resume'] for c in self.calls()))
        if phase == '85-review':
            self.assertIn('neither the retention apply nor the resume ran', out)

    def test_one_launch_of_an_upgrade_waits_for_two_files_and_resumes(self):
        from datetime import datetime
        route, key = self.upgrade_route(), self.RETENTION_KEY
        records = route.records
        seen = {}

        def look(out):
            # What is true while the launch waits: nothing applied, nothing resumed, and no file made.
            seen.update(altered=self.altered(), effects=self.route_effects(), files=list(route.operator.iterdir()))

        code, out = self.route_launch(route, during=look)
        self.assertEqual(code, 0, out)
        self.assertIsNone(self.failed_phase(out), out)
        self.assertEqual(seen, {'altered': [], 'effects': self.ROUTE_EFFECTS[:10], 'files': []})
        # Every external effect in order, and nothing else; one launch line.
        self.assertEqual(self.route_effects(), self.ROUTE_EFFECTS)
        self.assertEqual([line.rsplit('result=', 1)[1] for line in out.splitlines()
                          if line.startswith('TIMING launch ')], ['ok'])
        self.assertEqual(len(self.altered()), 2)
        # The run that published the live tables is the run that was signed, and the population run of this launch.
        published = json.loads((records / f'published-run-evidence-{key}.json').read_text())
        self.assertEqual(sorted(published), sorted(['run_id', 'report_uri', 'status', 'credential_fingerprint',
                                                    'image_digest', 'mode', 'started_at', 'finished_at']))
        [entry] = json.loads((records / f'population-evidence-{key}.json').read_text())['entries']
        live = {row['run_id'] for row in json.loads((route.state / 'publication.json').read_text()).values()}
        self.assertEqual(live, {published['run_id']})
        self.assertEqual(entry['run_id'], published['run_id'])
        validation = json.loads((records / f'signed-review-validation-{key}.json').read_text())
        self.assertEqual(validation['run_id'], published['run_id'])
        self.assertIn(f"the signed review names {published['run_id']}, the run that published the live tables", out)
        # Phase 70's own run was checked and is the second report to read.
        rebuild = json.loads((records / f'upgrade-rebuild-evidence-{key}.json').read_text())
        self.assertNotEqual(rebuild['run_id'], published['run_id'])
        [parity] = json.loads((route.state / 'parity-runs.json').read_text())
        self.assertEqual(validation['parity_run_id'], parity)
        # The launch's own folder holds the stop as printed, both files and the validation.
        [launch] = (records / 'launches').iterdir()
        stop = (launch / 'stop.txt').read_text()
        self.assertIn(stop, out)
        self.assertEqual(sorted(str(path.relative_to(launch)) for path in launch.rglob('*') if path.is_file()),
                         ['operator/alert-confirmation.txt', 'operator/signed-review.yaml',
                          'signed-review-validation.json', 'stop.txt'])
        self.assertFalse(route.operator.exists())
        self.assertEqual((records / 'signed-review.yaml').read_bytes(),
                         (launch / 'operator/signed-review.yaml').read_bytes())
        proof = json.loads((records / f'alert-proof-{key}.json').read_text())
        rehearsed = re.findall(r'^phase 88 record: .* \(sha256 ([0-9a-f]{64})\)$', out, re.M)
        shown = re.findall(r'^retention changes sha256: ([0-9a-f]{64})$', out, re.M)
        for fact in (published['run_id'], published['report_uri'], rebuild['run_id'], rebuild['report_uri'], parity,
                     proof['failed_execution_id'], proof['skipped_execution_id'], *self.altered(),
                     'It changes the expiry of 2 tables', f'{route.operator}/signed-review.yaml',
                     f'{route.operator}/alert-confirmation.txt'):
            self.assertIn(fact, stop)
        # The hashes shown are the ones the apply took.
        apply = next(' '.join(c['args']) for c in self.calls() if c['command'] == 'uv' and '--apply' in c['args']
                     and '--target-dataset' not in c['args'])
        self.assertIn(f'--phase-88-record-sha256 {rehearsed[0]}', apply)
        self.assertIn(f'--shown-changes-sha256 {shown[0]}', apply)
        fields = [line.split()[2].rstrip(':') for line in out.splitlines() if line.startswith('review expected ')]
        self.assertEqual(fields, ['run_id', 'image_digest', 'report_uri', 'parity_run_id', 'reviewer', 'reviewed_at',
                                  'decision'])
        # Phase 88 proved its twin against this launch's population run, and
        # the re-check found exactly its three runs before the stop, the apply and the resume.
        record = json.loads((records / f'rehearsal-evidence-{key}.json').read_text())
        self.assertEqual(record['proof']['population_run_id'], entry['run_id'])
        self.assertTrue(record['release_proof_passed'])
        self.assertEqual(out.count('holds exactly the 3 runs phase 88 proved'), 3)
        self.assertLess(out.index('PROOF  RE-CHECK'), out.index('STOP  shown at'))
        self.assertLess(out.index('retention record: '), out.index('PROOF  RESUME'))
        self.assertEqual(len(json.loads((records / f'retention-{key}.json').read_text())['attempts']), 1)
        # The route's clock ran forward: the rebuild, its population run, T, then phase 88's three runs.
        moment = lambda text: datetime.fromisoformat(text.replace('Z', '+00:00'))
        ledger = json.loads((route.state / 'ledger.json').read_text())
        self.assertEqual([row['run_id'].rsplit('-', 2)[-2] for row in ledger], ['p70', 'd88', 'c88', 'a88'])
        dated = [moment(value) for value in (ledger[0]['started_at'], ledger[0]['finished_at'], entry['started_at'],
                                             entry['t'], *(row['first_event'] for row in ledger[1:]))]
        self.assertEqual(dated, sorted(set(dated)))

    def check_route_shape(self, effects, *said, **shape):
        """One whole launch of another shape of the route, up to its resume."""
        route = self.upgrade_route(**shape)
        code, out = self.route_launch(route)
        self.assertEqual(code, 0, out[-6000:])
        self.assertEqual(self.route_effects(), effects)
        for text in said:
            self.assertIn(text, out)
        published = json.loads((route.records / f'published-run-evidence-{self.RETENTION_KEY}.json').read_text())
        self.assertIn(f"the signed review names {published['run_id']}, the run that published the live tables", out)
        return route, out

    # A first install has no previous image: no anchor rebuild and no re-check.
    FIRST_INSTALL_EFFECTS = ['70 run', '75 drill owner', '75 drill contender', '80 parity', '90 probe', '88 dry run',
                             '88 twin rebuild', '88 twin retention apply', '89 retention apply', '95 retries',
                             '95 resume']

    def test_one_launch_of_a_first_install_waits_for_two_files_and_resumes(self):
        route, _out = self.check_route_shape(self.FIRST_INSTALL_EFFECTS, 'It changes the expiry of 2 tables',
                                             shape='first install')
        self.assertFalse(list(route.records.glob('observation-*')))
        self.assertEqual(len(self.altered()), 2)

    def test_one_launch_of_a_continued_first_install_waits_for_two_files_and_resumes(self):
        route, _out = self.check_route_shape(self.FIRST_INSTALL_EFFECTS, 'It changes the expiry of 2 tables',
                                             'Config source: GCS upgrade object', shape='continued')
        self.assertFalse(list(route.records.glob('observation-*')))
        self.assertEqual(len(self.altered()), 2)

    def test_one_launch_on_incremental_storage_waits_for_two_files_and_resumes(self):
        effects = [self.ROUTE_EFFECTS[0], '70 run', '70 history', *self.ROUTE_EFFECTS[1:]]
        self.check_route_shape(effects, 'It changes the expiry of no table and deletes nothing.',
                               'phase 68 of this launch already cleared any expiry', storage='incremental')
        self.assertEqual(self.altered(), [])

    def check_route_cases(self, cases):
        """Each case on a fresh route: (name, what route_launch takes, the phase
        that stops, its reason, the last effect the launch reaches)."""
        route = self.upgrade_route()
        for name, options, phase, needle, reached in cases(route):
            with self.subTest(name):
                self.reset_route(route)
                edits = options.pop('edits', [])
                sources = {path: path.read_text() for path, _old, _new in edits}
                for path, old, new in edits:
                    self.assertEqual(sources[path].count(old), 1, old)
                    path.write_text(sources[path].replace(old, new))
                try:
                    code, out = self.route_launch(route, **options)
                finally:
                    for path, source in sources.items():
                        path.write_text(source)
                self.assert_stopped(code, out, phase, needle, reached)
                self.assertFalse(route.operator.exists())
        return route

    def test_a_file_that_approves_something_else_ends_the_launch_at_its_stop(self):
        def cases(route):
            def rebuild(files):
                run = json.loads((route.records / f'upgrade-rebuild-evidence-{self.RETENTION_KEY}.json').read_text())
                return {'signed-review.yaml': re.sub(r'run_id: "run-[^"]*"', f'run_id: "{run["run_id"]}"',
                                                     files['signed-review.yaml'], count=1)}
            return [
                ("phase 70's rebuild signed", {'change': rebuild}, '85-review', 'signed review run_id mismatch: expected',
                 '85 re-check'),
                ('an earlier time', {'change': lambda files: {'signed-review.yaml': re.sub(
                    r'reviewed_at: .*', 'reviewed_at: "2026-09-18T12:00:00Z"', files['signed-review.yaml'])}},
                 '85-review', 'is before this launch showed its stop', '85 re-check'),
                ('another drill', {'change': lambda files: {'alert-confirmation.txt': files[
                    'alert-confirmation.txt'].replace('failed_execution_id=', 'failed_execution_id=earlier-')}},
                 '85-review', 'the alert confirmation says failed_execution_id=earlier-', '85 re-check'),
            ]
        self.check_route_cases(cases)

    def test_a_live_state_changed_during_the_wait_ends_the_launch_before_the_apply(self):
        def write(path, text):
            return lambda _out: path.write_text(text)

        def cases(route):
            def foreign(_out):
                path = route.state / 'publication.json'
                path.write_text(json.dumps({table: {**row, 'run_id': 'run-foreign'}
                                            for table, row in json.loads(path.read_text()).items()}))
            remote = Path(route.env['U11_REMOTE_CONFIG'])
            self.addCleanup(lambda: remote.unlink(missing_ok=True))
            changed = route.state / 'state-change'
            return [
                ('a job argument', {'during': write(changed, 'job arguments')}, '89-retention',
                 '89-retention stopped: the Job is not as phase 50 left it', '85 re-check'),
                ('the missed-night alert', {'during': write(changed, 'missed-night policy disabled')}, '89-retention',
                 '89-retention stopped: the missed-night alert policy is not as phase 90 left it', '85 re-check'),
                ('a foreign publish', {'during': foreign}, '89-retention',
                 'phase 89 stopped before the retention apply', '89 re-check'),
                ('a config object', {'during': write(remote, self.config.read_text() + '\n# other\n')}, '89-retention',
                 'config object', '85 re-check'),
            ]
        self.check_route_cases(cases)

    def test_code_changed_after_the_stop_was_shown_is_never_run(self):
        """Another commit, or files changed without one, as a conflicted merge
        leaves them: the launch ends before it judges a file or loads a phase."""
        def cases(route):
            change = route.state / 'git-change'
            said = 'the product folder at HEAD is not the one this launch started from'
            end = 'OPERATOR_STOP=passed\nREVIEW_RECORDED=1\nexport REVIEW_RECORDED\n'
            first = '#!/usr/bin/env bash\n'
            # The phase of the other commit: it would run unchecked.
            other = [(route.phases / '85-review.sh', end, end + 'printf commit >"$U11_GIT_CHANGE"\n'),
                     (route.phases / '89-retention.sh', first, first + 'die "the phase of the other commit ran"\n')]
            return [
                ('a commit during the wait', {'during': lambda _out: change.write_text('commit'),
                                              'change': lambda _files: {'signed-review.yaml': 'decision: NO\n'}},
                 '85-review', f'85-review stopped: {said}', '85 re-check'),
                ('files during the wait', {'during': lambda _out: change.write_text('files')}, '85-review',
                 '85-review stopped: files of the product folder changed since this launch started', '85 re-check'),
                ('a commit after the stop', {'edits': other}, '89-retention', f'89-retention stopped: {said}',
                 '85 re-check'),
            ]
        self.check_route_cases(cases)

    def test_a_table_or_the_signed_run_changed_during_the_wait_ends_the_launch(self):
        def cases(route):
            def option(_out):
                options = json.loads(self.state.read_text())
                options[next(table for table, days in options.items() if days == 30)] = 31
                self.state.write_text(json.dumps(options))
            return [
                ('a table option', {'during': option}, '89-retention',
                 'the change list is not the one that was shown', '89 retention apply'),
                ('the ledger row', {'during': lambda _out: (route.state / 'signed-row.json').write_text(
                    '{"status": "FAILED"}')}, '85-review',
                 "recorded ledger status mismatch: expected 'SUCCESS', got 'FAILED'", '85 re-check'),
            ]
        self.check_route_cases(cases)

    def test_a_launch_stays_inside_its_utc_day(self):
        from datetime import datetime, timedelta, timezone
        self.clear_of_midnight(30)
        now = datetime.now(timezone.utc)
        late = (now.replace(hour=23, minute=56, second=0) - now).total_seconds()

        def cases(route):
            def at_start(name, seconds, then=''):
                path = route.phases / f'{name}.sh'
                first = '#!/usr/bin/env bash\n'
                return [(path, first, f'{first}printf %s {seconds} >"$U11_ROUTE_CLOCK"\n{then}')]
            return [
                # The day turns before the drill: no drill, whose email could hide the next launch's.
                ('midnight before the drill', {'edits': at_start('90-alert', 86400)}, '90-alert',
                 f'90-alert stopped: this launch belongs to the UTC day {now:%Y-%m-%d} and today is '
                 f'{now + timedelta(days=1):%Y-%m-%d}', '80 parity'),
                # At 23:30 UTC a failed execution of 23:10 has its hour until after the day: no drill.
                ('no time to wait for the last alert to close', {'edits': at_start(
                    '90-alert', late - 26 * 60,
                    f'export U11_EXECUTIONS_JSON=\'[{{"status": {{"completionTime": "{now:%Y-%m-%d}T23:10:00Z", '
                    '"failedCount": 1}}]\'\n')}, '90-alert',
                 '90-alert stopped before its drill: the alert of the last failed execution can be open until '
                 f'{now + timedelta(days=1):%Y-%m-%d}T00:10:01Z', '80 parity'),
                # The stop is reached at 23:56 UTC: no stop is shown and nobody is asked.
                ('a late stop', {'edits': at_start('85-review', late)}, '85-review',
                 f'this launch reached its stop after 23:55 UTC of {now:%Y-%m-%d}', '85 re-check'),
                # The day turns between the files and the apply.
                ('midnight before the apply', {'edits': at_start('89-retention', 86400)}, '89-retention',
                 f'89-retention stopped: this launch belongs to the UTC day {now:%Y-%m-%d} and today is '
                 f'{now + timedelta(days=1):%Y-%m-%d}', '85 re-check'),
                # The time of the wait runs out with one file there.
                ('no second file', {'during': lambda _out: (route.state / 'clock').write_text('90000'),
                                    'change': lambda _files: {'alert-confirmation.txt': None}}, '85-review',
                 'phase 85 ended without both operator files', '85 re-check'),
            ]
        self.check_route_cases(cases)

    def test_what_a_later_phase_would_refuse_ends_the_launch_before_its_stop(self):
        def cases(route):
            # Three observed days where the floor, changed before phase 85 reads it, holds four.
            less = [{'row_count': '12', 'observed_days': '4', 'latest_observed_day': '2026-09-18'}]
            path = route.phases / '85-review.sh'
            first = 'OPERATOR_STOP=checks\n'
            floor = f"observation-before-{self.RETENTION_KEY}-{'f' * 32}-pass1.json"
            foreign = json.dumps({'digest': self.RETENTION_IMAGE, 'attempts': [], 'original_inventory': [
                {'table': 'test-pmax-project.pmax_marts.another_table', 'original_option': None, 'after_option': 91,
                 'rollback_deadline': '2026-09-20T00:00:00+00:00'}]})
            return [
                ("the apply's own read of the Scheduler", {'edits': [
                    (path, first, first + 'export U11_FAULT=python_scheduler\n')]}, '85-review',
                 'retention: requires a PAUSED Scheduler', '88 anchor rebuild'),
                ('a table the record of the apply does not hold', {'edits': [
                    (path, first, first + f"printf '%s' {shlex.quote(foreign)} "
                                          f'>"$ROOT/deployments/$PROJECT/retention-{self.RETENTION_KEY}.json"\n')]},
                 '85-review', 'changes outside original inventory', '88 anchor rebuild'),
                ('the observation log', {'edits': [(path, first, first + f"printf '%s' {shlex.quote(json.dumps(less))} "
                                                    f'>"$ROOT/deployments/$PROJECT/{floor}"\n')]}, '85-review',
                 '85-review stopped: the observation log holds less than before the upgrade', '88 anchor rebuild'),
                ('a foreign publish', {'edits': [(path, first, first + 'sed -i.bak "s/run-/foreign-/g" '
                                                  '"$U11_ROUTE_PUBLICATION"\n')]}, '85-review',
                 'phase 85 stopped: the live publication is not the one phase 75 of this launch checked',
                 '85 re-check'),
            ]
        self.check_route_cases(cases)

    def test_a_launch_without_the_resume_listed_shows_its_stop_and_ends(self):
        route = self.upgrade_route()
        phases = route.env['PMAX_CONFIRMED_PHASES'].replace(',95-resume', '')
        code, out = self.route_launch(route, PMAX_CONFIRMED_PHASES=phases)
        self.assertIn('Proof-only launch: 89-retention and 95-resume are not both listed', out)
        self.assertIn('THIS LAUNCH ENDS HERE', out)
        self.assertNotIn('WAIT  ', out)
        self.assert_stopped(code, out, '85-review', 'a proof-only launch ends at its stop', '85 re-check')

    def test_a_second_launch_is_refused_while_the_first_waits(self):
        route = self.upgrade_route()
        second = {}

        def start_another(_out):
            before = self.route_calls.read_text()
            result = subprocess.run(route.command, env=route.env, text=True, capture_output=True,
                                    stdin=subprocess.DEVNULL, timeout=120)
            second.update(code=result.returncode, out=result.stdout + result.stderr,
                          calls=self.route_calls.read_text() == before)

        code, out = self.route_launch(route, during=start_another)
        self.assertNotEqual(second['code'], 0)
        self.assertIn('another launch is working on', second['out'])
        self.assertTrue(second['calls'], 'the refused launch made a call')
        self.assertEqual(code, 0, out)
        self.assertEqual(self.route_effects(), self.ROUTE_EFFECTS)

    def test_a_launch_after_one_killed_in_its_wait_names_the_folder_it_left(self):
        import signal
        route = self.upgrade_route()
        process, out = self.start_route(route)
        self.answer_stop(route, out)
        os.killpg(process.pid, signal.SIGKILL)
        process.wait(timeout=60)
        self.assertTrue((route.operator / 'signed-review.yaml').is_file())
        start = len(self.route_calls.read_text().splitlines())
        code, out = self.route_launch(route)
        self.assertNotEqual(code, 0, out)
        self.assertEqual(self.failed_phase(out), '00-preflight', out)
        self.assertIn('/operator is left from an earlier launch; no launch reads it', out)
        self.assertEqual(self.route_effects(start), [])
        self.assertEqual(self.altered(), [])

    def test_a_launch_after_one_killed_between_the_apply_and_the_resume_applies_nothing(self):
        route = self.upgrade_route()
        path = route.phases / '95-resume.sh'
        source = path.read_text()
        path.write_text(source.replace('#!/usr/bin/env bash\n', '#!/usr/bin/env bash\nkill -9 $$\n', 1))
        code, out = self.route_launch(route)
        path.write_text(source)
        self.assertEqual(code, -9, out)
        self.assertEqual(len(self.altered()), 2)
        start = len(self.route_calls.read_text().splitlines())
        code, out = self.route_launch(route)
        self.assertEqual(code, 0, out)
        # A new stop and a new signature, for a list without a change.
        self.assertIn('It changes the expiry of no table and deletes nothing.', out)
        self.assertIn('An earlier launch of this image already changed the expiry of 2 tables.', out)
        self.assertEqual(self.route_effects(start), self.ROUTE_EFFECTS)
        self.assertEqual(len(self.altered()), 2)
        self.assertEqual(len(list((route.records / 'launches').iterdir())), 2)

    def test_a_launch_after_one_killed_after_the_first_of_two_changes_shows_the_other(self):
        route = self.upgrade_route()
        code, out = self.route_launch(route, U11_CUT_AFTER_ALTERS='1')
        self.assertNotEqual(code, 0, out)
        [first] = self.altered()
        code, out = self.route_launch(route)
        self.assertEqual(code, 0, out)
        self.assertIn('It changes the expiry of 1 table:', out)
        self.assertIn(f'already changed the expiry of 1 table. That stays and goes on, with or without a yes:\n       {first}: from', out)
        _first, second = self.altered()
        self.assertNotEqual(first, second)
        self.assertIn(f'{second}: gets an expiry of', out)

    def test_a_continuation_of_the_route_of_two_signatures_is_carried_on_or_followed(self):
        """What the ladder before this one left at its second pass: a
        generation still open is carried on with its first floor, a completed
        one gets a new generation, and its old keys are ignored."""
        route = self.upgrade_route()
        path = route.records / 'ladder-continuation.json'
        key, old = self.RETENTION_KEY, 'f' * 32
        ladder = json.loads(path.read_text())
        second = f'observation-before-{key}-{old}-pass2.json'
        ladder.update(pass_number=2, baselines={**ladder['baselines'], '2': second},
                      review_binding={'generation': old, 'image': ladder['image_ref'], 'reviews': [], 'targets': []})
        (route.records / second).write_text(json.dumps(
            [{'row_count': '99', 'observed_days': '9', 'latest_observed_day': '2026-09-19'}]))
        path.write_text(json.dumps(ladder))
        code, out = self.route_launch(route)
        self.assertEqual(code, 0, out)
        gate = json.loads((route.records / f'observation-gate-{key}.json').read_text())
        self.assertEqual(gate['before']['row_count'], '12')
        self.assertTrue(gate['baseline_path'].endswith(f'{old}-pass1.json'))
        carried = json.loads(path.read_text())
        self.assertEqual((carried['generation'], carried['pass_number']), (old, 1))
        # That launch completed its generation. The next one starts its own.
        start = len(self.route_calls.read_text().splitlines())
        code, out = self.route_launch(route)
        self.assertEqual(code, 0, out)
        self.assertNotEqual(json.loads(path.read_text())['generation'], old)
        self.assertEqual(self.route_effects(start), self.ROUTE_EFFECTS)

    # One broken handoff at a time: (phases file, text, replacement, the phase
    # the launch must stop at, what it must say, the last effect it reaches).
    BROKEN_HANDOFFS = (
        # Phases 75, 80 and 90 hand no sha256 of their record on.
        ('release-proof.sh', '  export PUBLISHED_RUN_RECORD PUBLISHED_RUN_RECORD_SHA256\n',
         '  PUBLISHED_RUN_RECORD_SHA256=""\n', '85-review', 'phase 85 requires the records phases 75 and 80',
         '88 anchor rebuild'),
        ('80-parity.sh', '  export PARITY_RECORD PARITY_RECORD_SHA256\n', '  PARITY_RECORD_SHA256=""\n', '85-review',
         'phase 85 requires the records phases 75 and 80', '88 anchor rebuild'),
        ('90-alert.sh', 'replace_alert_record "$ALERT_PROOF_RECORD" "$ALERT_PROOF_PREPARED"\n',
         'replace_alert_record "$ALERT_PROOF_RECORD" "$ALERT_PROOF_PREPARED"\nALERT_PROOF_SHA256=""\n', '85-review',
         'phase 90 of this launch recorded no alert-proof', '88 anchor rebuild'),
        # Phase 88 sets no run id for its dry run, or for the anchor's rebuild:
        # the re-check refuses before it reads anything.
        ('release-proof.sh', '  DRY_RUN_RUN_ID="$run_id"\n', '  DRY_RUN_RUN_ID=""\n', '85-review',
         'the re-check needs the full run id phase 88 of this launch proved for the dry run', '88 anchor rebuild'),
        ('release-proof.sh', '    ANCHOR_REBUILD_RUN_ID="$anchor_run_id"\n', '    ANCHOR_REBUILD_RUN_ID=""\n',
         '85-review', "the re-check needs the full run id phase 88 of this launch proved for the anchor's "
         'twin rebuild', '88 anchor rebuild'),
        # Phase 88 hands no sha256 of its record on.
        ('88-rehearsal.sh', 'export REHEARSAL_RECORD_SHA256\n', 'REHEARSAL_RECORD_SHA256=""\n', '85-review',
         'phase 85 requires the runs phases 70 and 88 of this launch recorded', '88 anchor rebuild'),
        # Phase 85 hands phase 89 no sha256 of the list it showed.
        ('85-review.sh', 'OPERATOR_STOP=passed\nREVIEW_RECORDED=1\nexport REVIEW_RECORDED\n',
         'RETENTION_SHOWN_SHA256=""\nOPERATOR_STOP=passed\nREVIEW_RECORDED=1\nexport REVIEW_RECORDED\n',
         '89-retention', 'phase 89 requires the sha256 of the change list phase 85 of this launch showed',
         '85 re-check'),
        # Phase 89 gives the apply no record sha256, or no population run and T.
        ('89-retention.sh', '  RETENTION_LAUNCH_FLAGS+=(--phase-88-record-sha256 "$REHEARSAL_RECORD_SHA256")\n',
         '  :\n', '89-retention', 'a live apply names --phase-88-record-sha256', '89 retention apply'),
        ('89-retention.sh',
         'RETENTION_LAUNCH_FLAGS+=(--population-run-id "${POPULATION_RUN_ID:-}" --population-t "${POPULATION_T:-}")',
         'RETENTION_LAUNCH_FLAGS+=(--population-run-id "" --population-t "")', '89-retention',
         'retention --apply on an upgrade requires --run-day, --population-run-id and --population-t',
         '89 retention apply'),
        # Phase 89 gives the apply no sha256 of the list the stop showed.
        ('89-retention.sh', '--shown-changes-sha256 "$RETENTION_SHOWN_SHA256"', '--shown-changes-sha256 ""',
         '89-retention', 'the change list is not the one that was shown', '89 retention apply'),
        # Phase 95 gives its check before the resume no sha256 of either record.
        ('release-proof.sh', '--confirmed "$(retention_expected)" --record-sha256 "${REHEARSAL_RECORD_SHA256:-}"',
         '--confirmed "$(retention_expected)" --record-sha256 ""', '95-resume',
         'REHEARSAL_RECORD_SHA256 is not set', '89 retention apply'),
        ('release-proof.sh', '--run-record-sha256 "${PUBLISHED_RUN_RECORD_SHA256:-}" --verify-dataset',
         '--run-record-sha256 "" --verify-dataset',
         '95-resume', 'PUBLISHED_RUN_RECORD_SHA256 is not set', '89 retention apply'),
    )

    # The broken handoffs in cases by their place in the list, so that shards run them side by side.
    def check_broken_handoffs(self, start, end):
        def cases(route):
            return [(f'{name}: {new.strip()}', {'edits': [(route.phases / name, old, new)]}, phase, needle, reached)
                    for name, old, new, phase, needle, reached in self.BROKEN_HANDOFFS[start:end]]
        self.check_route_cases(cases)

    def test_a_broken_handoff_to_the_stop_ends_the_launch_there_first_half(self):
        self.check_broken_handoffs(0, 3)

    def test_a_broken_handoff_to_the_stop_ends_the_launch_there_second_half(self):
        self.check_broken_handoffs(3, 6)

    def test_a_broken_handoff_to_the_retention_apply_ends_the_launch_there(self):
        self.check_broken_handoffs(6, 10)

    def test_a_broken_handoff_to_the_resume_ends_the_launch_there(self):
        self.check_broken_handoffs(10, len(self.BROKEN_HANDOFFS))
        self.assertEqual(len(self.BROKEN_HANDOFFS), 12, 'the cases above cover every listed handoff')

    def test_a_record_replaced_between_its_phase_and_its_reader_ends_the_launch(self):
        """The readers take a record by the sha256 its phase kept: other bytes
        with the same values are refused."""
        key = self.RETENTION_KEY

        def cases(route):
            def before(name, record):
                first = '#!/usr/bin/env bash\n'
                return {'edits': [(route.phases / f'{name}.sh', first, f'{first}echo >>"$ROOT/deployments/$PROJECT/{record}"\n')]}
            return [
                ('the drill evidence', before('90-alert', f'lease-drill-evidence-{key}-pass1.json'), '90-alert',
                 'phase 90 requires the SKIPPED execution evidence phase 75 of this launch wrote', '80 parity'),
                ('the published run', before('85-review', f'published-run-evidence-{key}.json'), '85-review',
                 'holds other bytes than this launch read before', '88 anchor rebuild'),
                ('the alert proof', before('85-review', f'alert-proof-{key}.json'), '85-review',
                 'alert-proof holds other bytes than the proof phase 90 of this launch recorded', '88 anchor rebuild'),
                ('the published run before the resume', before('95-resume', f'published-run-evidence-{key}.json'),
                 '95-resume', 'is not the one this launch wrote', '89 retention apply'),
            ]
        self.check_route_cases(cases)

    # One changed execution command at a time: (phases file, text, replacement,
    # the phase the launch must stop at, the effects it has). The fake refuses
    # the changed execution before it runs.
    CHANGED_EXECUTIONS = (
        # Phase 88's dry run without its flag: a rebuild that publishes on the live marts.
        ('88-rehearsal.sh', '--target-dataset,$DATASET_MARTS,--dry-run"', '--target-dataset,$DATASET_MARTS"',
         '88-rehearsal', 5),
        # Phase 88's candidate rebuild aimed at the live marts.
        ('88-rehearsal.sh', '--target-dataset,$DATASET_VERIFY" \\', '--target-dataset,$DATASET_MARTS" \\',
         '88-rehearsal', 6),
        # Phase 70's rebuild of another day.
        ('70-first-run.sh', 'EXECUTION_ARGS="rebuild,--as-of,$RUN_DAY,', 'EXECUTION_ARGS="rebuild,--as-of,2026-09-17,',
         '70-first-run', 0),
        # The drill's contender started with the owner's tag.
        ('75-lease-drill.sh', '"PMAX_RUN_ID=$CONTENDER_RUN_ID"', '"PMAX_RUN_ID=$OWNER_RUN_ID"', '75-lease-drill', 2),
    )

    def test_a_changed_execution_is_refused_before_it_runs_and_stops_the_route(self):
        route = self.upgrade_route()
        publication = route.state / 'publication.json'
        for name, old, new, phase, effects in self.CHANGED_EXECUTIONS:
            with self.subTest(file=name, changed=new.strip()):
                self.reset_route(route)
                path = route.phases / name
                source = path.read_text()
                self.assertEqual(source.count(old), 1, old)
                path.write_text(source.replace(old, new))
                try:
                    code, out = self.route_launch(route)
                finally:
                    path.write_text(source)
                self.assertNotEqual(code, 0, out)
                self.assertEqual(self.failed_phase(out), phase, out[-3000:])
                self.assertIn('ROUTE FAKE  refused the execution (', out)
                self.assertEqual(self.route_effects(), self.ROUTE_EFFECTS[:effects] + ['refused execution'])
                started = [json.loads(line)['execution'] for line in self.route_calls.read_text().splitlines()
                           if 'execution' in json.loads(line)]
                [refused] = [item['tag'] for item in started if item['role'] is None]
                # The refused execution left no run in the ledger and no
                # publication: the live tables are the drill owner's when it ran.
                ledger = json.loads((route.state / 'ledger.json').read_text())
                self.assertFalse([row for row in ledger if refused and row['run_id'].endswith('-' + refused)])
                owners = [item['tag'] for item in started if item['role'] == '75 drill owner']
                if owners:
                    self.assertTrue(all(entry['run_id'].endswith('-' + owners[0])
                                        for entry in json.loads(publication.read_text()).values()))
                else:
                    self.assertFalse(publication.exists())
                self.assertEqual(self.altered(), [])
                self.assertFalse(any(c['args'][:3] in (['scheduler', 'jobs', 'update'], ['scheduler', 'jobs', 'resume'])
                                     for c in self.calls()))

    # Replaces phase 85's validation on disk: with the same values in other
    # bytes (an object that names the same image and passes every field check),
    # with its first forty bytes, with a NO-GO of the same run, or with a link
    # to a copy of its own bytes.
    REPLACE_VALIDATION = r"""
import json, sys
from pathlib import Path
path, mode = Path(sys.argv[1]), sys.argv[2]
data = path.read_bytes()
if mode == 'bytes':
    path.write_text(json.dumps(json.loads(data)))
elif mode == 'cut':
    path.write_bytes(data[:40])
elif mode == 'nogo':
    path.write_text(json.dumps({**json.loads(data), 'decision': 'NO-GO'}))
else:
    copy = path.with_name('replaced-validation.json')
    copy.write_bytes(data)
    path.unlink()
    path.symlink_to(copy)
"""
    # Where a launch replaces it: (file, the line the replacement goes before
    # or None for the end, the validation's path there, the phase that must
    # stop, the last external effect the launch reaches). After phase 85 the
    # driver's stand-in sources the real phase, so the replacement comes
    # between phase 85's copy and the driver's binding. Phase 89's private
    # copy is replaced after phase 89 checked and wrote it, directly before the
    # apply reads it: the apply itself refuses, before any ALTER.
    REPLACED_VALIDATION_PLACES = (
        ('85-review.sh', None, '"$VALIDATION_RECORD"', '85-review', '85 re-check'),
        ('89-retention.sh',
         'release_proof_review_before_retention_apply "$REVIEW_VALIDATION_RECORD" "$RETENTION_REVIEW_RECORD"\n',
         '"$REVIEW_VALIDATION_RECORD"', '89-retention', '89 re-check'),
        ('89-retention.sh',
         'run_cmd env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= PMAX_CONFIG="$CONFIG_LOCAL" uv run pmax-pack '
         'retention \\\n  --apply',
         '"$RETENTION_REVIEW_RECORD"', '89-retention', '89 retention apply'),
        ('95-resume.sh', 'release_proof_before_resume\n',
         '"$ROOT/deployments/$PROJECT/signed-review-validation-$(image_record_key "$IMAGE_REF").json"',
         '95-resume', '89 retention apply'),
    )

    def test_a_validation_replaced_by_other_bytes_after_phase_85_stops_the_route_before_each_live_action(self):
        self.check_replaced_validation('bytes', {'85-review': 'is not the validation phase 85 wrote',
                                                 '89-retention': 'sha256 differs',
                                                 '95-resume': 'sha256 differs'})

    def test_a_validation_replaced_by_a_link_after_phase_85_stops_the_route_before_each_live_action(self):
        self.check_replaced_validation('link', dict.fromkeys(('85-review', '89-retention', '95-resume'), 'is a link'))

    def test_a_cut_validation_ends_the_launch_before_the_apply(self):
        self.check_replaced_validation('cut', {'85-review': 'is not the validation phase 85 wrote',
                                               '89-retention': 'sha256 differs'}, self.REPLACED_VALIDATION_PLACES[:2])

    def check_replaced_validation(self, mode, needles, places=REPLACED_VALIDATION_PLACES):
        """A launch for each place in PLACES, with phase 85's validation
        replaced there: it stops at that place's phase before its live action."""
        route = self.upgrade_route()
        replace = self.work / 'replace_validation.py'
        replace.write_text(self.REPLACE_VALIDATION)
        for name, before, target, phase, reached in places:
            with self.subTest(place=name, mode=mode):
                self.reset_route(route)
                line = f'"$U11_DRIVER_PYTHON" {shlex.quote(str(replace))} {target} {mode}\n'
                path = (route.driver_phases if before is None else route.phases) / name
                source = path.read_text()
                if before is None:
                    path.write_text(source + line)
                else:
                    self.assertEqual(source.count(before), 1, before)
                    path.write_text(source.replace(before, line + before))
                try:
                    code, out = self.route_launch(route)
                finally:
                    path.write_text(source)
                self.assertNotEqual(code, 0, out)
                self.assertEqual(self.failed_phase(out), phase, out[-3000:])
                self.assertIn(needles[phase], out)
                self.assertEqual(self.route_effects(),
                                 self.ROUTE_EFFECTS[:self.ROUTE_EFFECTS.index(reached) + 1])
                self.assertEqual(bool(self.altered()), phase == '95-resume')
                self.assertFalse(any(c['args'][:3] == ['scheduler', 'jobs', 'resume'] for c in self.calls()))

    def test_the_retention_apply_parses_the_validation_bytes_phase_89_verified(self):
        # The persistent validation turns into a NO-GO after phase 89's check
        # and before the apply reads it: the apply reads the private copy of
        # the bytes phase 89 verified and goes ahead; phase 95 then refuses the
        # changed persistent file before the Scheduler is touched.
        route = self.upgrade_route()
        replace = self.work / 'replace_validation.py'
        replace.write_text(self.REPLACE_VALIDATION)
        path = route.phases / '89-retention.sh'
        source = path.read_text()
        apply = 'run_cmd env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= PMAX_CONFIG="$CONFIG_LOCAL" uv run pmax-pack retention \\\n  --apply'
        self.assertEqual(source.count(apply), 1)
        path.write_text(source.replace(
            apply, f'"$U11_DRIVER_PYTHON" {shlex.quote(str(replace))} "$REVIEW_VALIDATION_RECORD" nogo\n' + apply))
        code, out = self.route_launch(route)
        self.assert_stopped(code, out, '95-resume', 'sha256 differs', '89 retention apply')
        [applied] = [json.loads(line)['args'] for line in self.route_calls.read_text().splitlines()
                     if json.loads(line)['tool'] == 'uv' and '--apply' in json.loads(line)['args']
                     and '--target-dataset' not in json.loads(line)['args']]
        named = applied[applied.index('--review-record') + 1]
        self.assertNotEqual(Path(named).parent, route.records)
        self.assertRegex(named, r'/review-validation\.[^/]+/signed-review-validation\.json$')
        self.assertEqual(json.loads((route.records / f'signed-review-validation-{self.RETENTION_KEY}.json')
                                    .read_text())['decision'], 'NO-GO')

    def test_on_a_terminal_one_signature_resumes(self):
        # 95 is not listed on a terminal: phase 85 asks for the path of the
        # review at its stop, and phase 95 for the word about the email.
        route = self.upgrade_route()
        self.set_route_day(route)
        env = {**route.env, 'PMAX_CONFIRMED_PHASES': route.env['PMAX_CONFIRMED_PHASES'].replace(',95-resume', '')}

        def sign():
            [launch] = (route.records / 'launches').iterdir()
            path = self.work / 'signed.yaml'
            lines = [line.strip() for line in (launch / 'stop.txt').read_text().splitlines()]
            first = lines.index(next(line for line in lines if line.startswith('run_id: ')))
            path.write_text(re.sub(r'<time of the approval[^>]*>', time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
                                   '\n'.join(lines[first:first + 7])))
            return str(path)

        result = self.run_pty(route.command, env, answers=[('enter the path to the signed YAML', sign),
                                                          ('Type yes to resume:', 'yes')], timeout=self.LAUNCH_LIMIT)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(self.route_effects(), self.ROUTE_EFFECTS)
        self.assertFalse(route.operator.exists())
        self.assertEqual(len([c for c in self.calls() if c['args'][:3] == ['scheduler', 'jobs', 'resume']]), 1)

    def check_alert_driver_work_directory_cleanup(self, *, refused):
        command, env, records = self.make_followup_driver(real25=True)
        temporary_root = self.work / 'deploy-tmp'
        temporary_root.mkdir()
        env['TMPDIR'] = str(temporary_root)
        work_record = self.work / 'driver-work-dir.txt'
        env['ALERT_TEST_WORK_RECORD'] = str(work_record)
        phase90 = records.parents[1] / 'deploy/phases/90-alert.sh'
        # A skipped run observed after the drill: refused once the proof is staged.
        late = '''skipped="$ROOT/deployments/$PROJECT/lease-drill-evidence-sha256-current-pass1.json"
SKIPPED_PROOF_SHA256="$("$U11_DRIVER_PYTHON" -c \'
import hashlib, json, sys
from pathlib import Path
path = Path(sys.argv[1])
path.write_text(json.dumps({**json.loads(path.read_text()), "skipped_observed_at": "2099-01-01T00:00:00+00:00"}))
print(hashlib.sha256(path.read_bytes()).hexdigest())\' "$skipped")"
''' if refused else ''
        phase90.write_text('''printf '%s\\n' "$WORK_DIR" >"$ALERT_TEST_WORK_RECORD"
''' + late + 'source "$U11_SOURCE_ROOT/deploy/phases/90-alert.sh"\n')
        result = subprocess.run(command, env=env, text=True, capture_output=True,
                                stdin=subprocess.DEVNULL)
        output = result.stdout + result.stderr
        self.assertIn('PHASE 90-alert', output)
        proof = records / 'alert-proof-sha256-current.json'
        if refused:
            self.assertNotEqual(result.returncode, 0, output)
            self.assertIn('alert-proof is invalid', output)
            self.assertFalse(proof.exists())
        else:
            self.assertEqual(result.returncode, 0, output)
            self.assertIn('phase 90: alert-proof recorded', output)
            self.assertEqual(proof.stat().st_mode & 0o777, 0o600)
        self.assertFalse([p.name for p in records.iterdir() if p.name.startswith('.')],
                         'temporary record left behind')
        work_dir = Path(work_record.read_text().strip())
        self.assertEqual(work_dir.parent, temporary_root)
        self.assertFalse(work_dir.exists(), 'phase 90 left WORK_DIR behind at driver exit')

    @staticmethod
    def timing(output):
        """The TIMING lines as (name, result), checking each line's form."""
        lines = []
        for line in output.splitlines():
            if not line.startswith('TIMING '):
                continue
            match = re.fullmatch(r'TIMING (\S+) start=(\S+Z) end=(\S+Z) seconds=(\d+) result=(ok|failed)', line)
            assert match, line
            assert match[2] <= match[3], line
            lines.append((match[1], match[5]))
        return lines

    def driver_phases(self):
        source = (root / 'deploy/deploy.sh').read_text()
        return re.findall(r'^  "([0-9]+-[^|]+)\|[^\"]+"$', source, re.M)

    def test_timing_lines_of_a_whole_pass(self):
        command, env, records = self.make_followup_driver(real25=True)
        result = subprocess.run(command, env=env, text=True, capture_output=True, stdin=subprocess.DEVNULL)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.timing(result.stdout),
                         [(phase, 'ok') for phase in self.driver_phases()] + [('launch', 'ok')])

    def test_timing_lines_of_a_phase_that_dies(self):
        command, env, records = self.make_followup_driver()
        work_record = self.work / 'driver-work-dir.txt'
        (records.parents[1] / 'deploy/phases/60-scheduler.sh').write_text(
            f'printf "%s\\n" "$WORK_DIR" >{shlex.quote(str(work_record))}\ndie "injected phase failure"\n')
        result = subprocess.run(command, env=env, text=True, capture_output=True, stdin=subprocess.DEVNULL)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn('injected phase failure', result.stderr)
        phases = self.driver_phases()
        before = phases[:phases.index('60-scheduler')]
        self.assertEqual(self.timing(result.stdout),
                         [(phase, 'ok') for phase in before] + [('60-scheduler', 'failed'), ('launch', 'failed')])
        self.assertFalse(Path(work_record.read_text().strip()).exists())

    def test_a_phase_that_reads_an_unset_variable_fails_the_launch(self):
        # Bash 3.2 enters the exit handler with status 0 after set -u ends the
        # pass at an unset variable; the launch is failed and exits non-zero
        # on every shell, its work directory removed.
        for shell in self.SHELLS:
            with self.subTest(shell=shell):
                if (self.work / 'driver').exists():
                    shutil.rmtree(self.work / 'driver')
                command, env, records = self.make_followup_driver()
                work_record = self.work / 'driver-work-dir.txt'
                (records.parents[1] / 'deploy/phases/60-scheduler.sh').write_text(
                    f'printf "%s\\n" "$WORK_DIR" >{shlex.quote(str(work_record))}\n'
                    'echo "never ${U11_UNSET_IN_PHASE}"\n')
                env.pop('U11_UNSET_IN_PHASE', None)
                result = subprocess.run([shell, *command[1:]], env=env, text=True, capture_output=True,
                                        stdin=subprocess.DEVNULL)
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn('U11_UNSET_IN_PHASE', result.stderr)
                self.assertNotIn('never', result.stdout)
                phases = self.driver_phases()
                before = phases[:phases.index('60-scheduler')]
                self.assertEqual(self.timing(result.stdout),
                                 [(phase, 'ok') for phase in before] + [('60-scheduler', 'failed'),
                                                                        ('launch', 'failed')])
                self.assertFalse(Path(work_record.read_text().strip()).exists())

    def test_timing_lines_of_a_stop_at_a_confirmation(self):
        # Phase 95 stops at its confirmation, before its file is sourced; the
        # time of a human-run phase holds its confirmation.
        command, env, records = self.make_followup_driver()
        env['PMAX_CONFIRMED_PHASES'] = env['PMAX_CONFIRMED_PHASES'].replace(',95-resume', '')
        result = subprocess.run(command, env=env, text=True, capture_output=True, stdin=subprocess.DEVNULL)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('human-owned phase 95-resume needs the operator', result.stderr)
        self.assertEqual(self.timing(result.stdout)[-2:], [('95-resume', 'failed'), ('launch', 'failed')])

    def test_timing_line_of_phase_75_holds_its_hook(self):
        # The hook after phase 75 is inside that phase's time: when it fails,
        # the phase's line says so.
        command, env, records = self.make_followup_driver()
        result = subprocess.run(command, env={**env, 'U11_FAULT': 'skipped_status'}, text=True,
                                capture_output=True, stdin=subprocess.DEVNULL)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.timing(result.stdout)[-2:], [('75-lease-drill', 'failed'), ('launch', 'failed')])

    def test_a_pass_a_signal_ended_is_timed_as_failed(self):
        import tempfile
        for shell in self.SHELLS:
            for signal_name in ('TERM', 'HUP'):
                with self.subTest(shell=shell, signal=signal_name), tempfile.TemporaryDirectory() as folder:
                    result, lines = self.run_exit_script(shell, f'''
timing_begin launch
register_exit_cleanup 'echo cleaned >>"$out"'
true
kill -{signal_name} $$
sleep 5
''', folder)
                    self.assertEqual(lines, ['cleaned'])
                    self.assertEqual([x.split()[-1] for x in result.stdout.splitlines() if x.startswith('TIMING launch ')],
                                     ['result=failed'], result.stdout)

    def test_a_pass_refused_for_its_arguments_still_ends_its_launch_line(self):
        ads_file = self.work / 'ads-file.json'
        ads_file.write_text('{}')
        for name, args, expected in (
                ('missing arguments', ['--project', 'test-pmax-project'], ['failed']),
                ('another region', ['--project', 'test-pmax-project', '--region', 'us-central1',
                                    '--config-uri', 'gs://test-config-bucket/test.yaml',
                                    '--credential-file', str(ads_file)], ['failed']),
                ('plan mode', ['--plan', '--project', 'test-pmax-project'], [])):
            with self.subTest(name):
                result = subprocess.run(['bash', str(root / 'deploy/deploy.sh'), *args], env=self.env, text=True,
                                        capture_output=True, stdin=subprocess.DEVNULL)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual([line.split('result=')[1] for line in result.stdout.splitlines()
                                  if line.startswith('TIMING launch ')], expected, result.stdout + result.stderr)

    def test_plan_mode_prints_no_timing_line(self):
        command, env, records = self.make_followup_driver()
        result = subprocess.run(command + ['--plan'], env=env, text=True, capture_output=True,
                                stdin=subprocess.DEVNULL)
        self.assertIn('PHASE 95-resume', result.stdout)
        self.assertNotIn('TIMING', result.stdout + result.stderr)

    def test_alert_driver_cleans_work_directory_after_success(self):
        self.check_alert_driver_work_directory_cleanup(refused=False)

    def test_alert_driver_cleans_work_directory_after_refused_proof(self):
        self.check_alert_driver_work_directory_cleanup(refused=True)

    def plan_driver_result(self, state_kind):
        command, env, records = self.make_followup_driver(real25=True)
        self.assertNotIn('LADDER_GENERATION', env)
        if state_kind == 'absent':
            for path in records.iterdir():
                path.unlink()
            self.anchor_record()
            shutil.copy2(self.work/'deployments'/self.env['PROJECT']/'rollback-anchor.txt',
                         records/'rollback-anchor.txt')
            shutil.copy2(self.work/'deployments'/self.env['PROJECT']/'previous-image.txt',
                         records/'previous-image.txt')
            shutil.copy2(self.work/'deployments'/self.env['PROJECT']/'source-characterization-rows.json',
                         records/'source-characterization-rows.json')
        elif state_kind == 'foreign':
            (records/'alert-proof-sha256-current.json').write_text(json.dumps({'generation': 'a'*32}))
        phase00 = records.parents[1]/'deploy/phases/00-preflight.sh'
        phase00.write_text('printf "ENTRY_GENERATION=%s\\n" "${LADDER_GENERATION:-unset}"\n'
                           + phase00.read_text())
        before = {path.name: (path.read_bytes(), path.stat().st_mtime_ns, path.stat().st_mode)
                  for path in records.iterdir()}
        result = subprocess.run(command + ['--plan'], env=env, text=True,
                                capture_output=True, stdin=subprocess.DEVNULL)
        after = {path.name: (path.read_bytes(), path.stat().st_mtime_ns, path.stat().st_mode)
                 for path in records.iterdir()}
        self.assertEqual(after, before, 'plan must not prepare or write ladder evidence')
        self.assertFalse(any(c['args'][:3] in (['run','jobs','execute'], ['scheduler','jobs','resume'])
                             for c in self.calls()))
        return result.returncode, result.stdout + result.stderr

    def test_r4_plan_driver_reads_an_active_generation_and_writes_nothing(self):
        code, output = self.plan_driver_result('active')
        self.assertEqual(code, 0, output)
        self.assertIn('ENTRY_GENERATION=' + 'f'*32, output)
        self.assertIn('PHASE 95-resume', output)

    def test_r4_plan_driver_without_a_generation_prints_the_whole_ladder(self):
        code, output = self.plan_driver_result('absent')
        self.assertEqual(code, 0, output)
        self.assertIn('ENTRY_GENERATION=NONE', output)
        self.assertIn('PHASE 95-resume', output)

    def test_r4_plan_driver_reads_no_alert_proof_of_an_earlier_launch(self):
        # Every launch drills, so a proof left in the records decides nothing.
        code, output = self.plan_driver_result('foreign')
        self.assertEqual(code, 0, output)
        self.assertNotIn('alert-proof is', output)
        self.assertIn('PHASE 95-resume', output)

    def test_a_refused_input_ends_the_launch_also_where_the_check_is_a_condition(self):
        command, env, records = self.make_followup_driver()
        (records / 'operator').mkdir()
        preflight = (root / 'deploy/phases/00-preflight.sh').read_text()
        self.assertEqual(preflight.count('\ncheck_launch_inputs\n'), 1)
        (records.parents[1] / 'deploy/phases/00-preflight.sh').write_text(
            'UPGRADE=1; export UPGRADE\n' + preflight.replace(
                '\ncheck_launch_inputs\n', '\nif check_launch_inputs; then echo unexpected; fi\n'))
        result = subprocess.run(command, env=env, text=True, capture_output=True, stdin=subprocess.DEVNULL)
        output = result.stdout + result.stderr
        self.assertNotEqual(result.returncode, 0, output)
        self.assertIn('is left from an earlier launch', output)
        self.assertNotIn('unexpected', output)
        self.assertNotIn('PHASE 10-apis', output)

    def test_r5_alert_archive_accepts_identical_retry_and_refuses_different_bytes(self):
        names = ('alert-proof-sha256-current.json', 'alert-submission-sha256-current.json',
                 'lease-drill-evidence-sha256-current-pass1.json')
        for name in names:
            with self.subTest(name=name):
                self.alert_proof()
                records = self.work/'deployments'/self.env['PROJECT']
                state_path = records/'ladder-continuation.json'
                state = json.loads(state_path.read_text())
                state['generation'] = 'a'*32
                state['archived_alert_records'] = []
                state_path.write_text(json.dumps(state))
                record = records/name
                original = record.read_bytes()
                archive = record.with_name(record.stem + '-' + 'f'*32 + '.json')
                # Simulate an interruption after archive creation, before state save.
                archive.write_bytes(original)
                archive.chmod(0o600)
                command = ['bash', '-c', 'set -euo pipefail; source "$1"; archive_alert_record "$2"',
                           'bash', str(self.functions), str(record)]
                env = {**self.env, 'LADDER_GENERATION': 'a'*32}
                result = subprocess.run(command, env=env, text=True, capture_output=True)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual(archive.read_bytes(), original)
                self.assertEqual(archive.stat().st_mode & 0o777, 0o600)
                self.assertEqual(json.loads(state_path.read_text())['archived_alert_records'], [str(archive)])
                state_before = state_path.read_bytes()
                result = subprocess.run(command, env=env, text=True, capture_output=True)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual(state_path.read_bytes(), state_before)
                archive.write_bytes(original + b'\n')
                result = subprocess.run(command, env=env, text=True, capture_output=True)
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn('refusing to overwrite alert evidence archive: ' + archive.name,
                              result.stdout + result.stderr)
                self.assertEqual(archive.read_bytes(), original + b'\n')
                self.assertEqual(record.read_bytes(), original)
                self.assertEqual(state_path.read_bytes(), state_before)

    def test_r5_a_cut_alert_archive_is_written_again_and_a_different_one_is_kept(self):
        names = ('alert-proof-sha256-current.json', 'alert-submission-sha256-current.json',
                 'lease-drill-evidence-sha256-current-pass1.json')
        for name in names:
            records = self.work/'deployments'/self.env['PROJECT']
            shutil.rmtree(records, ignore_errors=True)
            self.alert_proof()
            state_path = records/'ladder-continuation.json'
            state = json.loads(state_path.read_text())
            state['generation'] = 'a'*32
            state['archived_alert_records'] = []
            state_path.write_text(json.dumps(state))
            record = records/name
            original = record.read_bytes()
            archive = record.with_name(record.stem + '-' + 'f'*32 + '.json')
            command = ['bash', '-c', 'set -euo pipefail; source "$1"; archive_alert_record "$2"',
                       'bash', str(self.functions), str(record)]
            env = {**self.env, 'LADDER_GENERATION': 'a'*32}
            # A cut between creating the archive and writing all of it leaves a
            # leading part of the record's bytes, or none.
            for short in (original[:len(original) // 2], b''):
                with self.subTest(name=name, short=len(short)):
                    archive.write_bytes(short)
                    archive.chmod(0o600)
                    result = subprocess.run(command, env=env, text=True, capture_output=True)
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                    self.assertEqual(archive.read_bytes(), original)
                    self.assertEqual(archive.stat().st_mode & 0o777, 0o600)
                    self.assertEqual(record.read_bytes(), original)
                    self.assertEqual(json.loads(state_path.read_text())['archived_alert_records'], [str(archive)])
                    self.assertFalse([p.name for p in records.iterdir() if p.name.startswith('.')],
                                     'temporary archive left behind')
            # Other bytes are no cut of this record: kept for diagnosis, and the launch stops.
            with self.subTest(name=name, other=True):
                other = json.loads(original)
                other['image_digest'] = other['image_digest'].replace(':current', ':other')
                other = json.dumps(other).encode()
                archive.write_bytes(other)
                state_before = state_path.read_bytes()
                result = subprocess.run(command, env=env, text=True, capture_output=True)
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn('refusing to overwrite alert evidence archive: ' + archive.name, result.stderr)
                self.assertIn('kept for diagnosis', result.stderr)
                self.assertEqual(archive.read_bytes(), other)
                self.assertEqual(record.read_bytes(), original)
                self.assertEqual(state_path.read_bytes(), state_before)

    def test_the_ladder_continuation_is_flushed_to_disk_before_it_takes_its_name(self):
        self.seed_continuation(upgrade=False)
        state_path = self.work/'deployments'/self.env['PROJECT']/'ladder-continuation.json'
        self.log.write_text('')
        result = subprocess.run(['bash', '-c', 'set -euo pipefail; source "$1"; _ladder_continuation clear_resume',
                                 'bash', str(self.functions)],
                                env={**self.env, 'U11_SYNC_CHECK': '1'}, text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        renames = [(Path(c['args'][0]).name, c['synced']) for c in self.calls() if c['command'] == 'rename']
        self.assertEqual(renames, [('ladder-continuation.json', True)])
        self.assertEqual(json.loads(state_path.read_text())['generation'], 'f'*32)
        self.assertFalse([p.name for p in state_path.parent.iterdir() if p.name.startswith('.')])

    def test_a_named_image_needs_a_whole_completion_record_to_count_as_resumed(self):
        records = self.work/'deployments'/self.env['PROJECT']
        records.mkdir(parents=True, exist_ok=True)
        image = self.env['IMAGE_REF']
        evidence = records/'resume-evidence-sha256-current.json'
        whole = {'image_digest': image, 'generation': 'e'*32, 'resumed': True,
                 'resumed_at': '2026-09-18T02:00:00+00:00',
                 'alert_proof_record': str(records/'alert-proof-sha256-current.json'),
                 'alert_confirmed_at': '2026-09-18T01:30:00+00:00',
                 'next_anchor_candidate': {'anchor_digest': image, 'anchor_source_commit': 'a'*40}}
        command = ['bash', '-c', 'set -euo pipefail; source "$1"; _ladder_continuation origin 1 "$2"',
                   'bash', str(self.functions), image]
        env = {**self.env, 'PMAX_IMAGE_REF': image}
        evidence.write_text(json.dumps(whole))
        result = subprocess.run(command, env=env, text=True, capture_output=True)
        self.assertEqual((result.returncode, result.stdout.strip()), (0, '1'), result.stderr)
        outer_only = {'image_digest': image, 'resumed': True}
        cases = {'outer fields only': json.dumps(outer_only),
                 'no next anchor candidate': json.dumps({k: v for k, v in whole.items()
                                                         if k != 'next_anchor_candidate'}),
                 'another next anchor': json.dumps({**whole, 'next_anchor_candidate': {
                     'anchor_digest': image.replace(':current', ':other'), 'anchor_source_commit': 'a'*40}})}
        for name, text in cases.items():
            with self.subTest(name):
                evidence.unlink(missing_ok=True)
                evidence.write_text(text)
                result = subprocess.run(command, env=env, text=True, capture_output=True)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('resume completion evidence is invalid for this digest: ' + evidence.name,
                              result.stderr)
        with self.subTest('a link to a whole record'):
            evidence.unlink()
            target = self.work/'elsewhere.json'
            target.write_text(json.dumps(whole))
            evidence.symlink_to(target)
            result = subprocess.run(command, env=env, text=True, capture_output=True)
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn('a link', result.stderr)

    def check_refused_alert_writer_retry(self, kind, fault):
        proof = self.alert_proof()
        records = proof.parent
        state_path = records/'ladder-continuation.json'
        state = json.loads(state_path.read_text())
        state.update(generation='a'*32, pass_number=1, upgrade=False, baselines={})
        state_path.write_text(json.dumps(state))
        skipped = records/'lease-drill-evidence-sha256-current-pass1.json'
        submission = records/'alert-submission-sha256-current.json'
        paths = {'skipped': skipped, 'submission': submission, 'proof': proof}
        for source in (() if kind == 'skipped' else (skipped,) if kind == 'submission' else (skipped, submission)):
            value = json.loads(source.read_text())
            value['generation'] = 'a'*32
            source.write_text(json.dumps(value))
        self.keep_hashes()
        current = paths[kind]
        current.chmod(0o644)  # a replaced record must come back at 0600 through the rename, never an in-place write
        original = current.read_bytes()
        archive = current.with_name(current.stem + '-' + 'f'*32 + '.json')
        state_before = state_path.read_bytes()
        inputs = {'LADDER_GENERATION': 'a'*32, 'PMAX_ENV': 'prod',
                  'LEASE_PHASE_STARTED_AT': '2026-09-18T00:00:00Z',
                  'OWNER_RUN_ID': 'ldo-fixture', 'OWNER_EXECUTION': 'owner-fixture',
                  'CONTENDER_RUN_ID': 'ldc-fixture', 'CONTENDER_EXECUTION': 'contender-fixture'}
        def run(**changes):
            if kind != 'skipped':
                return self.run_phase('90-alert.sh', **{**inputs, **changes})
            return subprocess.run(['bash', '-c',
                'set -euo pipefail; source "$1"; record_skipped_execution',
                'bash', str(self.functions)], env={**self.env, **inputs, **changes},
                stdin=subprocess.DEVNULL, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        source_before = None
        if fault in ('skipped_identity', 'proof_timestamp'):
            source, source_before = skipped, skipped.read_bytes()
            value = json.loads(source_before)
            value.update({'skipped_execution_id': ''} if fault == 'skipped_identity'
                         else {'skipped_observed_at': '2099-01-01T00:00:00+00:00'})
            source.write_text(json.dumps(value))
            self.keep_hashes()
        changes = ({'OWNER_RUN_ID': 'fixture', 'CONTENDER_RUN_ID': 'fixture'}
                   if fault == 'ambiguous_execution' else {'U11_FAULT': fault})
        result = run(**changes)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        needles = {'skipped_status': 'requires one SUCCESS and one SKIPPED',
                   'ambiguous_execution': 'does not bind exactly one drill execution',
                   'submission_write': 'injected submission staging failure',
                   'skipped_identity': 'the SKIPPED execution evidence is invalid',
                   'proof_timestamp': 'alert-proof is invalid'}
        self.assertIn(needles[fault], result.stdout)
        self.assertEqual(current.read_bytes(), original, 'refused writer changed current record')
        self.assertFalse(archive.exists(), 'refused writer archived the prior generation')
        self.assertEqual(state_path.read_bytes(), state_before)
        if source_before is not None:
            source.write_bytes(source_before)
            self.keep_hashes()
        result = run()
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(json.loads(current.read_text())['generation'], 'a'*32)
        self.assertEqual(archive.read_bytes(), original)
        self.assertEqual(archive.stat().st_mode & 0o777, 0o600)
        self.assertEqual(current.stat().st_mode & 0o777, 0o600, 'replaced record was written in place, not renamed')
        self.assertFalse([p.name for p in records.iterdir() if p.name.startswith('.')], 'temporary record left behind')
        self.assertEqual(json.loads(state_path.read_text())['archived_alert_records'].count(str(archive)), 1)
        # The next launch of the generation writes its own record and archives nothing more.
        completed = {p: (p.read_bytes(), p.stat().st_mtime_ns) for p in (archive, state_path)}
        written = current.read_bytes()
        result = run()
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertNotEqual(current.read_bytes(), written)
        self.assertEqual({p: (p.read_bytes(), p.stat().st_mtime_ns) for p in completed}, completed)

    def test_r5_malformed_archived_alert_records_refuses_by_name(self):
        proof = self.alert_proof()
        records = proof.parent
        state_path = records/'ladder-continuation.json'
        for bad in ('not-a-list', {'a': 1}, [1], ['']):
            with self.subTest(bad=bad):
                state = json.loads(state_path.read_text())
                state['generation'] = 'a'*32
                state['archived_alert_records'] = bad
                state_path.write_text(json.dumps(state))
                archive = proof.with_name(proof.stem + '-' + 'f'*32 + '.json')
                archive.unlink(missing_ok=True)
                result = subprocess.run(['bash', '-c', 'set -euo pipefail; source "$1"; archive_alert_record "$2"',
                                         'bash', str(self.functions), str(proof)],
                                        env={**self.env, 'LADDER_GENERATION': 'a'*32}, text=True, capture_output=True)
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn('ladder continuation state is malformed', result.stdout + result.stderr)
                self.assertFalse(archive.exists(), 'malformed state still produced an archive')

    def test_r5_skipped_status_refusal_preserves_current_and_retry_succeeds(self):
        self.check_refused_alert_writer_retry('skipped', 'skipped_status')

    def test_r5_skipped_execution_refusal_preserves_current_and_retry_succeeds(self):
        self.check_refused_alert_writer_retry('skipped', 'ambiguous_execution')

    def test_r5_submission_write_refusal_preserves_current_and_retry_succeeds(self):
        self.check_refused_alert_writer_retry('submission', 'submission_write')

    def test_r5_proof_source_refusal_preserves_current_and_retry_succeeds(self):
        self.check_refused_alert_writer_retry('proof', 'skipped_identity')

    def test_r5_proof_timestamp_refusal_preserves_current_and_retry_succeeds(self):
        self.check_refused_alert_writer_retry('proof', 'proof_timestamp')

    def test_r3_alert_proof_refuses_each_foreign_generation(self):
        directory = self.work/'deployments'/self.env['PROJECT']
        for filename in ('alert-proof-sha256-current.json', 'alert-submission-sha256-current.json',
                         'lease-drill-evidence-sha256-current-pass1.json'):
            for generation in ('a'*32, None):
                with self.subTest(filename=filename, generation=generation):
                    self.alert_proof()
                    target = directory/filename
                    value = json.loads(target.read_text()); value['generation'] = generation
                    target.write_text(json.dumps(value))
                    self.keep_hashes()
                    self.log.write_text('')
                    result = self.run_phase('95-resume.sh', UPGRADE='0', ALERT_PROVEN='1',
                        PMAX_ALERT_CONFIRMED='1', PMAX_SKIPPED_ALERT_SILENT='1')
                    self.assertNotEqual(result.returncode, 0, result.stdout)
                    self.assertIn('alert-proof', result.stdout)
                    self.assertFalse(any(c['args'][:3]==['scheduler','jobs','resume'] for c in self.calls()))

    def test_r3_phase90_refuses_foreign_generation_skipped_record(self):
        path = self.lease_proof()
        value = json.loads(path.read_text()); value['generation'] = 'a'*32
        path.write_text(json.dumps(value))
        self.keep_hashes()
        result = self.run_phase('90-alert.sh', PMAX_NOTIFICATION_CHANNEL='test-channel')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('the SKIPPED execution evidence is invalid for this digest', result.stdout)
        self.assertFalse((path.parent/'alert-proof-sha256-current.json').exists())

    def test_r3_completed_first_deploy_same_image_upgrade_refreshes_alert_drill(self):
        command,env,records = self.make_followup_driver(real25=True)
        result = subprocess.run(command, env=env, text=True, capture_output=True, stdin=subprocess.DEVNULL)
        self.assertEqual(result.returncode, 0, result.stdout+result.stderr)
        names = ('alert-proof-sha256-current.json', 'alert-submission-sha256-current.json',
                 'lease-drill-evidence-sha256-current-pass1.json')
        old_bytes = {name: (records/name).read_bytes() for name in names}
        old = {name: json.loads(old_bytes[name]) for name in names}
        old_generation = json.loads((records/'ladder-continuation.json').read_text())['generation']
        self.assertEqual(json.loads((records/'resume-evidence-sha256-current.json').read_text())['generation'], old_generation)
        self.anchor_record()
        shutil.copy2(self.work/'deployments'/self.env['PROJECT']/'rollback-anchor.txt', records/'rollback-anchor.txt')
        shutil.copy2(self.work/'deployments'/self.env['PROJECT']/'previous-image.txt', records/'previous-image.txt')
        shutil.copy2(self.work/'deployments'/self.env['PROJECT']/'source-characterization-rows.json',
                     records/'source-characterization-rows.json')
        env['PMAX_CONFIRMED_PHASES'] = env['PMAX_CONFIRMED_PHASES'].replace(',95-resume','')
        self.log.write_text('')
        result = subprocess.run(command, env=env, text=True, capture_output=True, stdin=subprocess.DEVNULL)
        output = result.stdout+result.stderr
        self.assertNotEqual(result.returncode, 0, output)
        self.assertIn('human-owned phase 95-resume needs the operator', output)
        generation = json.loads((records/'ladder-continuation.json').read_text())['generation']
        self.assertNotEqual(generation, old_generation)
        for name in names:
            value = json.loads((records/name).read_text())
            self.assertEqual(value.get('generation'), generation, name)
            self.assertNotEqual(value, old[name], name)
            archive = records/(Path(name).stem + '-' + old_generation + '.json')
            self.assertTrue(archive.is_file(), 'prior alert evidence must be archived: ' + name)
            self.assertEqual(archive.read_bytes(), old_bytes[name])
            self.assertEqual(archive.stat().st_mode & 0o777, 0o600)
            self.assertIn(str(archive), json.loads((records/'ladder-continuation.json').read_text())
                          ['archived_alert_records'])
        self.assertEqual(sum(c['args'][:3]==['run','jobs','execute'] for c in self.calls()), 1)
        # One update each for the failed-job and the missed-run policy.
        self.assertEqual(sum(c['args'][:3]==['monitoring','policies','update'] for c in self.calls()), 2)
        self.assertTrue(any('SELECT run_id, status' in ' '.join(c['args']) for c in self.calls()))
        self.assertFalse(any(c['args'][:3]==['scheduler','jobs','resume'] for c in self.calls()))
        # The next launch of the same generation drills once more and resumes on its own proof.
        fresh = {name: (records/name).read_bytes() for name in names}
        env['PMAX_CONFIRMED_PHASES'] += ',95-resume'
        result = subprocess.run(command, env=env, text=True, capture_output=True, stdin=subprocess.DEVNULL)
        self.assertEqual(result.returncode, 0, result.stdout+result.stderr)
        self.assertEqual(json.loads((records/'resume-evidence-sha256-current.json').read_text())['generation'], generation)
        self.assertTrue(any(c['args'][:3]==['scheduler','jobs','resume'] for c in self.calls()))
        self.assertEqual(sum(c['args'][:3]==['run','jobs','execute'] for c in self.calls()), 2)
        for name in names: self.assertNotEqual((records/name).read_bytes(), fresh[name], name)

    def test_r2_driver_keeps_real_pass75_evidence_hook(self):
        command,env,records=self.make_followup_driver()
        env['PMAX_CONFIRMED_PHASES']=env['PMAX_CONFIRMED_PHASES'].replace(',95-resume','')
        result=subprocess.run(command,env=env,text=True,capture_output=True,stdin=subprocess.DEVNULL)
        combined=result.stdout+result.stderr
        self.assertNotEqual(result.returncode,0,combined)
        self.assertIn('PHASE 90-alert',combined)
        self.assertIn('human-owned phase 95-resume needs the operator',combined)
        path=records/'lease-drill-evidence-sha256-current-pass1.json'
        self.assertTrue(path.exists(),'driver must call real pass75 evidence helper')
        self.assertEqual(json.loads(path.read_text())['skipped_execution_id'],'contender-fixture')
        self.assertTrue((records/'alert-proof-sha256-current.json').exists())
        self.assertFalse(any(c['args'][:3]==['scheduler','jobs','resume'] for c in self.calls()))

    def test_r2_driver_listed95_without_the_operators_word_never_resumes(self):
        command,env,records=self.make_followup_driver()
        result=subprocess.run(command,env={**env,'U11_CONFIRMED':'0'},text=True,capture_output=True,stdin=subprocess.DEVNULL)
        combined=result.stdout+result.stderr
        self.assertNotEqual(result.returncode,0,combined)
        self.assertIn("95-resume requires the operator's word that the failed-job email arrived",combined)
        self.assertFalse(any(c['args'][:3]==['scheduler','jobs','resume'] for c in self.calls()))

    def test_an_answer_at_the_prompt_of_phase_89_after_the_day_applies_nothing(self):
        """The stop on a terminal names 23:55 UTC as its end, and phase 89 can ask after it."""
        asked = 'Run human-owned phase 89-retention? Type yes:'
        command, env, records = self.make_followup_driver()
        (records.parents[1] / 'deploy/phases/89-retention.sh').write_text('echo "RAN 89-retention"\n')
        listed = ','.join(phase for phase in env['PMAX_CONFIRMED_PHASES'].split(',')
                          if phase not in ('89-retention', '95-resume'))
        for over, end in (('1', '89-retention stopped: it is past 23:55 UTC of'), ('0', 'PHASE 95-resume')):
            with self.subTest(over=over):
                result = self.run_pty(command, {**env, 'PMAX_CONFIRMED_PHASES': listed, 'U11_DAY_OVER': over},
                                      answers=[(asked, 'yes'), ('Type yes to resume:', 'no')], timeout=self.LAUNCH_LIMIT)
                self.assertIn(asked, result.stdout)
                self.assertIn(end, result.stdout)
                self.assertEqual('RAN 89-retention' in result.stdout, over == '0', result.stdout)
                self.assertNotEqual(result.returncode, 0, result.stdout)

    def test_r2_first_deployment_resumes_without_upgrade_floor(self):
        command,env,records=self.make_followup_driver(real25=True)
        result=subprocess.run(command,env=env,text=True,capture_output=True,stdin=subprocess.DEVNULL)
        combined=result.stdout+result.stderr
        self.assertEqual(result.returncode,0,combined)
        self.assertIn('PHASE 95-resume',combined)
        self.assertTrue(any(c['args'][:3]==['scheduler','jobs','resume'] for c in self.calls()))
        self.assertFalse(any('raw_observations' in ' '.join(c['args']) for c in self.calls()))
        self.assertFalse(list(records.glob('observation-before*')))
        self.assertTrue(json.loads((records/'resume-evidence-sha256-current.json').read_text())['resumed'])


    def test_the_first_preflight_of_a_first_install_needs_no_record(self):
        for plan in ('0','1'):
            with self.subTest(plan=plan):
                result=self.preflight(PLAN=plan, UPGRADE='0', IMAGE_REF='', CONFIG_FILE=str(self.config))
                self.assertEqual(result.returncode,0,result.stdout)

    def run_alert_phase_keeping_policies(self, **values):
        # Phase 90 removes its scratch directory on exit; keep the rendered policies.
        kept = self.work / 'kept-policies'
        shutil.rmtree(kept, ignore_errors=True)
        kept.mkdir()
        records = self.work / 'deployments' / self.env['PROJECT']
        for name in ('alert-proof-sha256-current.json', 'alert-submission-sha256-current.json'):
            (records / name).unlink(missing_ok=True)
        self.lease_proof()
        self.log.write_text('')
        result = self.run_phase('90-alert.sh', PMAX_NOTIFICATION_CHANNEL='test-channel',
            extra=f'cp "$RENDERED_ALERT" "$MISSED_RUN_ALERT" {shlex.quote(str(kept))}/', **values)
        return result, kept

    def test_missed_run_metric_and_absence_policy(self):
        # A counter on the success line and one 25-hour PromQL absence alert.
        expected_filter = ('resource.type="cloud_run_job" AND resource.labels.job_name="pmax-pack-daily" AND '
                           'resource.labels.location="europe-west1" AND '
                           'jsonPayload.event="pmax_daily_run_success" AND jsonPayload.mode="run"')
        for fault, leaf in (('', 'update'), ('success_metric_missing', 'create')):
            with self.subTest(leaf=leaf):
                result, kept = self.run_alert_phase_keeping_policies(U11_FAULT=fault)
                self.assertEqual(result.returncode, 0, result.stdout)
                metric = [c['args'] for c in self.calls() if c['args'][:2] == ['logging', 'metrics']
                          and c['args'][2] in ('create', 'update')]
                self.assertEqual([m[2:4] for m in metric], [[leaf, 'pmax_daily_run_success']])
                self.assertIn('--log-filter=' + expected_filter, metric[0])
                policy = json.loads((kept / 'missed-run-alert.json').read_text())
                self.assertEqual(policy['displayName'], 'pMax pack missed daily run')
                self.assertEqual(policy['notificationChannels'], ['test-channel'])
                # PromQL alerts ignore autoClose, so the policy carries none.
                self.assertNotIn('alertStrategy', policy)
                self.assertEqual(len(policy['conditions']), 1)
                condition = policy['conditions'][0]['conditionPrometheusQueryLanguage']
                self.assertEqual(condition['query'],
                    'absent_over_time({"__name__"="logging.googleapis.com/user/pmax_daily_run_success",'
                    '"monitored_resource"="cloud_run_job","job_name"="pmax-pack-daily",'
                    '"location"="europe-west1"}[25h])')
                self.assertTrue(condition['disableMetricValidation'])
                self.assertEqual(condition['duration'], '0s')
                self.assertEqual(condition['evaluationInterval'], '300s')
                failed_job = json.loads((kept / 'alert-policy.json').read_text())
                self.assertEqual(failed_job['alertStrategy'], {'autoClose': '1800s'})
                self.assertEqual(failed_job['conditions'][0]['conditionThreshold']['duration'], '0s')
                self.assertNotIn('evaluationMissingData', failed_job['conditions'][0]['conditionThreshold'])
                writes = [c['args'] for c in self.calls() if c['args'][:2] == ['monitoring', 'policies']
                          and c['args'][2] in ('create', 'update')]
                # The failed-job policy exists in both cases; the missed-run policy
                # is updated when listed and created on a first deploy.
                self.assertEqual([w[2] for w in writes], ['update', leaf])
                self.assertTrue(any(a.endswith('/missed-run-alert.json') for a in writes[1]), writes)
                if leaf == 'update':
                    self.assertEqual(writes[1][3], 'test-policy')
                self.assertFalse(any(c['args'][:1] == ['alpha'] for c in self.calls()))

sys.path.insert(0, str(Path(sys.argv[1]) / 'deploy/tests'))
from parallel_cases import run_suite
# The skips a run may have: what a clone without this repository's history
# (the public export and its CI) cannot check. Any other skip fails.
U11_KNOWN_SKIPS = {
    'MigrationRetentionDeployTests.test_phase68_proof_drives_the_v220_source_as_the_anchor':
        ('the v2.2.0 commit is not in this clone',),
}
run_suite('u11', shlex.split(os.environ.get('U11_CASE', '')), known_skips=U11_KNOWN_SKIPS)
PY_U11
fi
[[ "${U11_TESTS_ONLY:-0}" != 1 ]] || exit 0

# Shared production helpers for legacy phase-only harness calls.
uv run python - "$DEPLOY" "$TMP/ladder-functions.sh" <<'PY_SHARED_FUNCTIONS'
from pathlib import Path
import re
import sys
source = Path(sys.argv[1]).read_text()
Path(sys.argv[2]).write_text("\n".join(re.findall(r'^\w+\(\) \{\n.*?^\}', source, re.M | re.S)))
PY_SHARED_FUNCTIONS
export BASH_ENV="$TMP/ladder-functions.sh"

# Legacy isolated product roots have no checkout; model the read-only HEAD boundary.
cat >"$TMP/bin/git" <<'SH_LADDER_GIT'
#!/usr/bin/env bash
if [[ "$#" == 4 && "$1" == -C && "$3" == rev-parse && "$4" == HEAD ]]; then
  printf '%s\n' aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
elif [[ "$#" == 4 && "$1" == -C && "$3" == rev-parse && "$4" == HEAD:./ ]]; then
  printf '%s\n' dddddddddddddddddddddddddddddddddddddddd
elif [[ "$1" == -C && "${*:3:7}" == "status --porcelain=v1 -z --untracked-files=all --ignored=matching --no-renames --" ]]; then
  # The driver's read of its own build inputs: committed.
  :
else
  echo "unsupported git fixture leaf" >&2
  exit 2
fi
SH_LADDER_GIT
chmod +x "$TMP/bin/git"

# Behavioural tests run with isolated CLI shims, never cloud credentials.
uv run python - "$ROOT" "$TMP" <<'PY_U18'
from __future__ import annotations

import contextlib
import importlib.util
import io
import hashlib
import re
import shlex
import json
import os
import shutil
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
import yaml
from pmax_pack.config import load_config

root = Path(os.environ.get('U18_SOURCE_ROOT', sys.argv[1]))
base = Path(sys.argv[2])


class LookerDeployTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.directory.cleanup)
        self.work = Path(self.directory.name)
        self.bin = self.work / 'bin'
        self.bin.mkdir()
        self.log = self.work / 'calls.jsonl'
        self.config = self.work / 'config.yaml'
        self.config.write_text((base / 'config.yaml').read_text() + '''
env: verify
editors: ["user:editor@example.test", "user:second@example.test"]
looker_service_agents: ["serviceAccount:agent-a@example.test", "serviceAccount:agent-b@example.test"]
''')
        self.env = {
            **os.environ, 'PATH': f'{self.bin}:{os.environ["PATH"]}',
            'U18_REAL_UV': shutil.which('uv'), 'U18_LOG': str(self.log), 'ROOT': str(root), 'PLAN': '0',
            'PROJECT': 'test-pmax-project', 'REGION': 'europe-west1',
            'WORK_DIR': str(self.work / 'evidence'), 'CONFIG_LOCAL': str(self.config),
            'CONFIG_FILE': str(self.config), 'CONFIG_URI': 'gs://test-config-bucket/test.yaml',
            'PHASE_STATE': str(self.work / 'phase.env'), 'UPGRADE': '0',
            'CREDENTIAL_FILE': str(base / 'credential.yaml'),
            'OPERATOR_IDENTITY': 'operator@example.test', 'SECRET_NAME': 'pmax-google-ads',
            'PMAX_NOTIFICATION_CHANNEL': 'test-channel', 'PMAX_ENV': 'verify',
            'PMAX_LOOKER_PROBE_EXPIRES_AT': '2099-01-01T00:00:00Z',
            'DATASET_REPORTING': 'pmax_reporting', 'DATASET_REPORTING_VERIFY': 'pmax_reporting_verify',
            'DATASETS_CSV': ','.join(dict.fromkeys(
                name for field, name in vars(load_config(str(self.config)).datasets).items()
                if field not in {'ci_scratch', 'ci_scratch_bq'})),
            'REPORT_BUCKET': 'test-report-bucket', 'CONFIG_BUCKET': 'test-config-bucket',
            'IMAGE_REF': 'test-image@sha256:test', 'RUN_DAY': '2026-09-18',
            'RUNTIME_SA': 'pmax-runtime@test-pmax-project.iam.gserviceaccount.com',
            'PMAX_LOOKER_RETRY_SECONDS': '0', 'PROJECT_NUMBER': '123456789012',
        }
        for suffix, value in [('RAW', 'pmax_raw'), ('MARTS', 'pmax_marts'), ('OPS', 'pmax_ops'),
                              ('SNAPSHOTS', 'pmax_snapshots'), ('PARITY', 'pmax_parity_scratch'),
                              ('PARITY_BQ', 'pmax_parity_scratch_bq'), ('VERIFY', 'pmax_marts_verify')]:
            self.env[f'DATASET_{suffix}'] = value
        Path(self.env['WORK_DIR']).mkdir()
        shim = r'''
import json, os, sys
from pathlib import Path
args = sys.argv[1:]
command = Path(sys.argv[0]).name
impersonated = os.environ.get('CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT', '')
with open(os.environ['U18_LOG'], 'a') as f:
    f.write(json.dumps({'command': command, 'args': args, 'impersonated': impersonated}) + '\n')
text = ' '.join(args)
fault = os.environ.get('U18_FAULT', '')

# Help-validated leaf flags only. Unknown leaves and malformed flags fail closed.
import re

def validate_flags(patterns):
    for arg in args:
        if arg.startswith('-') and not any(re.fullmatch(pattern, arg) for pattern in patterns):
            print('unsupported flag: ' + arg, file=sys.stderr)
            sys.exit(2)

if command == 'bq':
    leaf = next((a for a in args if not a.startswith('-')), '')
    flags = {
        'head': [r'--max_rows=\d+'],
        'ls': [r'--datasets', r'--all', r'--max_results=\d+'],
        'show': [r'--dataset'],
        'query': [r'--use_legacy_sql=false', r'--maximum_bytes_billed=\d+'],
        'update': [r'--dataset', r'--set_label=[a-z_]+:[a-z0-9_]+', r'--default_table_expiration=\d+'],
        'mk': [r'--dataset'],
    }
    if leaf not in flags:
        print('unsupported bq leaf: ' + leaf, file=sys.stderr); sys.exit(2)
    validate_flags(flags[leaf] + [r'--project_id=[a-z0-9-]+', r'--location=(EU|us-east4)', r'--headless=true',
                   r'--format=(json|none)', r'--quiet', r'--request_reason=pmax-looker-(precheck|full)-[a-f0-9]+',
                   r'--use_gcloud_config=true', r'--use_gcloud_config_cache=false'])
if command == 'gcloud':
    common = [r'--project=[a-z0-9-]+', r'--format=(none|json(?:\([\w.]+\))?|value\([\w.]+\))', r'--quiet']
    binding = [r'--member=.+', r'--role=.+', r'--condition=(None|expression=request.time < timestamp\("[0-9TZ:-]+"\),title=pmax-looker-probe-window)']
    role = [r'--title=.+', r'--description=.+', r'--permissions=.+', r'--stage=GA']
    leaves = {
        'projects get-ancestors': [], 'projects describe': [],
        'billing projects describe': [], 'auth list': [r'--filter=status:ACTIVE'],
        'auth print-access-token':
            [r'--impersonate-service-account=.+', r'--lifetime=300'],
        'resource-manager org-policies describe': [r'--effective'],
        'run jobs describe': [r'--region=[a-z0-9-]+'],
        'run jobs list': [r'--region=[a-z0-9-]+', r'--filter=metadata\.name=pmax-pack-daily'],
        'services list': [r'--enabled', r'--filter=config\.name=run\.googleapis\.com'],
        'run jobs execute': [r'--region=[a-z0-9-]+', r'--args=.+', r'--task-timeout=6h', r'--wait'],
        'storage buckets describe': [], 'storage objects describe': [],
        'storage buckets update': [r'--update-labels=app=pmax,env=(prod|verify|parity|ci)', r'--lifecycle-file=.+', r'--public-access-prevention'],
        'iam service-accounts list': [r'--filter=email=[a-z0-9-]+@[a-z0-9-]+\.iam\.gserviceaccount\.com'],
        'iam service-accounts create': [r'--display-name=.+'],
        'iam service-accounts get-iam-policy': [],
        'secrets get-iam-policy': [], 'storage buckets get-iam-policy': [],
        'iam service-accounts add-iam-policy-binding': binding,
        'projects add-iam-policy-binding': binding, 'secrets add-iam-policy-binding': binding,
        'storage buckets add-iam-policy-binding': binding,
        'projects get-iam-policy': [], 'projects set-iam-policy': [],
        'iam roles describe': [], 'iam roles create': role, 'iam roles update': role,
        'logging metrics describe': [],
        'logging metrics create': [r'--description=.+', r'--log-filter=.+'],
        'logging metrics update': [r'--description=.+', r'--log-filter=.+'],
        'monitoring policies list': [r'--filter=.+', r'--limit=1'],
        'alpha services quota list': [r'--consumer=projects/\d+', r'--service=bigquery\.googleapis\.com'],
        'alpha services quota update': [r'--consumer=projects/\d+', r'--service=bigquery\.googleapis\.com',
                                        r'--metric=bigquery\.googleapis\.com/quota/query/usage',
                                        r'--unit=1/d/\{project\}/\{user\}', r'--value=\d+', r'--force'],
        'monitoring policies create': [r'--policy-from-file=.+'],
        'monitoring policies update': [r'--policy-from-file=.+'],
    }
    leaf = next((key for key in leaves if args[:len(key.split())] == key.split()), None)
    if leaf is None:
        print('unsupported gcloud leaf', file=sys.stderr); sys.exit(2)
    validate_flags(common + leaves[leaf])
    if leaf == 'projects get-ancestors' and '--format=value(type)' not in args:
        print('required flag: --format=value(type)', file=sys.stderr); sys.exit(2)
if command == 'uv':
    if any('grant_dataset_access.py' in a for a in args):
        print('user:editor@example.test serviceAccount:agent-a@example.test'); sys.exit(0)
    if fault == 'member_list_fail' and any('["agents"]' in a for a in args):
        print('Traceback: injected member list failure', file=sys.stderr); sys.exit(1)
    os.execv(os.environ['U18_REAL_UV'], ['uv', *args])
if command == 'docker':
    print('docker presence shim must never execute', file=sys.stderr); sys.exit(97)
if command == 'sleep':
    sys.exit(0)
if command == 'gcloud':
    if fault == 'iam_failure' and 'add-iam-policy-binding' in args:
        print('private editor@example.test failure', file=sys.stderr); sys.exit(1)
    # Resource policy reads. U18_POLICY_READ_FAIL lists reads that fail: a
    # secret, bucket URL or service account by name, '#1' for its first read only.
    # U18_RESOURCE_POLICIES answers per resource; by default a service account
    # holds only bindings with a condition and a secret or bucket none at all.
    if (args[:3] == ['iam', 'service-accounts', 'get-iam-policy'] or args[:2] == ['secrets', 'get-iam-policy']
            or args[:3] == ['storage', 'buckets', 'get-iam-policy']):
        name = args[2] if args[0] == 'secrets' else args[3]
        reads = sum(1 for line in Path(os.environ['U18_LOG']).read_text().splitlines()
                    if json.loads(line)['args'][:4] == args[:4])
        failures = os.environ.get('U18_POLICY_READ_FAIL', '').split(',')
        if name in failures or f'{name}#{reads}' in failures:
            print('ERROR: injected policy read failure', file=sys.stderr); sys.exit(1)
        answer = json.loads(os.environ.get('U18_RESOURCE_POLICIES', '{}')).get(name)
        if answer is None and args[0] == 'iam':
            answer = json.dumps({'bindings':[{'role':'roles/iam.serviceAccountTokenCreator','members':['user:operator@example.test'],'condition':{'title':'old-window','expression':'false'}},{'role':'roles/iam.serviceAccountTokenCreator','members':['user:operator@example.test'],'condition':{'title':'another-window','expression':'false'}},{'role':'roles/iam.serviceAccountUser','members':['user:operator@example.test'],'condition':{'expression':'false'}}]})
        print(answer if answer is not None else json.dumps({'etag': 'ACAB'})); sys.exit(0)
    if args[:2] == ['auth', 'print-access-token']:
        if fault == 'token_empty': sys.exit(0)
        sys.stdout.write('TEST_TOKEN_NEVER_PERSIST'); sys.exit(0)
    if args[:2] == ['projects', 'get-ancestors']:
        print('project\nfolder' if fault == 'no_org' else 'project\nfolder\norganization')
    elif args[:2] == ['projects', 'describe']:
        print('1' if 'projectNumber' in text else 'pmax')
    elif args[:3] == ['billing', 'projects', 'describe']:
        print('True')
    elif args[:2] == ['auth', 'list']:
        print('operator@example.test')
    elif args[:3] == ['resource-manager', 'org-policies', 'describe']:
        print('{"spec":{"rules":[{"enforce":true,"allowAll":true}]}}')
    elif args[:3] == ['run', 'jobs', 'describe']:
        if 'metadata.labels' in text: print('{"metadata":{"labels":{"app":"pmax","env":"verify","keep":"yes"}}}')
        else: sys.exit(1)
    elif args[:3] == ['run', 'jobs', 'list']:
        pass
    elif args[:2] == ['services', 'list']:
        print('run.googleapis.com')
    elif args[:3] == ['storage', 'buckets', 'describe']:
        print('{"labels":{"app":"pmax","env":"verify","keep":"yes"}}')
    elif args[:2] == ['projects', 'get-iam-policy']:
        reads = sum(1 for line in Path(os.environ['U18_LOG']).read_text().splitlines()
                    if json.loads(line)['args'][:2] == ['projects', 'get-iam-policy'])
        if fault == 'policy_read_fail_once' and reads == 1: sys.exit(1)
        if fault == 'audit_read_fail' and reads == 2: sys.exit(1)
        print(os.environ.get('U18_PROJECT_POLICY') or '{"version":3,"etag":"test","bindings":[{"role":"roles/viewer","members":["user:editor@example.test"]}]}')
    elif args[:3] == ['storage', 'objects', 'describe']:
        print('test-generation')
    elif 'policies list' in text:
        # The quota policy may still carry its old CI display name.
        print('projects/test-pmax-project/alertPolicies/old-quota'
              if fault == 'quota_policy_old_name' and 'CI BigQuery quota exhausted' in text else '')
    elif args[:4] == ['alpha', 'services', 'quota', 'list']: print('[]')
    elif args[:3] == ['iam', 'service-accounts', 'list']:
        # The four pack accounts exist: the filtered list names the one asked for.
        print(next(a for a in args if a.startswith('--filter=email=')).split('=', 2)[2])
    elif '--format=none' not in args:
        print('user:editor@example.test serviceAccount:agent-a@example.test')
    sys.exit(0)
if command == 'bq':
    leaf = next((x for x in args if x in ('head', 'ls', 'show', 'query', 'update', 'mk')), '')
    if not impersonated:
        if leaf == 'ls':
            # Real bq prints an empty body, not '[]', for a dataset with no tables.
            if fault == 'positive_no_table' or (fault == 'no_table' and args[-1] != os.environ['PROJECT'] + ':' + os.environ['DATASET_REPORTING']): pass
            elif fault == 'one_empty' and args[-1].endswith(':pmax_parity_scratch'): pass
            elif fault == 'malformed_resolution': print('[null]')
            elif fault == 'view_first' and args[-1].endswith(':' + os.environ['DATASET_REPORTING']):
                page = [{'type': kind, 'tableReference': {'tableId': name}} for kind, name in [('VIEW', 'a_view'), ('SNAPSHOT', 'b_snapshot'), ('TABLE', 'probe_table')]]
                limit = int(next(a.split('=')[1] for a in args if a.startswith('--max_results=')))
                print(json.dumps(page[:limit]))
            else: print(json.dumps([{'type': 'VIEW' if fault == 'positive_view' else 'TABLE', 'tableReference': {'tableId': os.environ.get('U18_TABLE', 'probe_table')}}]))
        elif leaf == 'show': print('{"labels":{"app":"pmax","env":"verify","keep":"yes"}}')
        sys.exit(0)
    if 'pmax-looker@' not in impersonated: sys.exit(93)
    reporting = ':' + os.environ['DATASET_REPORTING'] + '.' in text or '.' + os.environ['DATASET_REPORTING'] + '.' in text
    if leaf == 'head' and reporting:
        if fault in ('positive', 'missing_job'):
            print('Access Denied: Permission bigquery.tables.getData denied', file=sys.stderr); sys.exit(1)
        if fault == 'positive_empty': print('[]')
        else: print('[{"value":"ROW_DATA_MUST_NOT_BE_RECORDED"}]')
    elif leaf == 'ls':
        values = [os.environ['DATASET_REPORTING']] + (['pmax_raw'] if fault == 'list' else [])
        if fault in ('hidden', 'hidden_leak', 'hidden_foreign'):
            # BigQuery's hidden anonymous datasets (cached query results) sort first.
            values = ['_72a1a07edf2a45fa992a3a1ceadfa6ae5b7b9a30', '_b0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f6a7b8c9'] + values
        if fault == 'hidden_full':
            values = ['_%040x' % i for i in range(25)] + values
        if fault == 'hidden_leak':
            values.append('pmax_raw')
        limit = next((int(a.split('=')[1]) for a in args if a.startswith('--max_results=')), len(values))
        print(json.dumps([{'datasetReference': {'datasetId': x}} for x in values[:limit]]))
    elif leaf == 'show' and args[-1].split(':')[-1].startswith('_'):
        owner = 'intruder@example.test' if fault == 'hidden_foreign' else impersonated
        print(json.dumps({'access': [{'role': 'OWNER', 'userByEmail': owner}], 'type': 'DEFAULT'}))
    elif leaf == 'query' and os.environ.get('U18_NO_JOB'):
        print('Access Denied: Permission bigquery.jobs.create denied', file=sys.stderr); sys.exit(1)
    elif (leaf == 'head' and fault == 'read') or (leaf == 'show' and fault == 'describe') or (leaf == 'query' and fault == ('create' if 'CREATE TABLE' in text else 'select')):
        print('[]')
    elif fault == 'not_found':
        print('Not found: table', file=sys.stderr); sys.exit(1)
    elif fault == 'mint_failure':
        print('ERROR: (gcloud.auth.print-access-token) PERMISSION_DENIED: Permission iam.serviceAccounts.getAccessToken denied', file=sys.stderr); sys.exit(1)
    elif fault == 'quota':
        print('BigQuery error in query operation: Quota exceeded: Your project exceeded quota.', file=sys.stderr); sys.exit(1)
    elif fault == 'network':
        print('connection reset', file=sys.stderr); sys.exit(1)
    else:
        permission = 'bigquery.datasets.get' if leaf == 'show' else ('bigquery.tables.create' if 'CREATE TABLE' in text else 'bigquery.tables.getData')
        detail = 'Access Denied: Dataset test-pmax-project:pmax_raw: Permission ' + permission + ' denied on dataset test-pmax-project:pmax_raw (or it may not exist).'
        if fault == 'resource_403': detail = 'BigQuery error in head operation: 403 GET https://bigquery.googleapis.com/bigquery/v2/projects/test-pmax-404/datasets/pmax_raw/tables/probe_table/data: ' + detail
        elif fault == 'job_403': detail = "BigQuery error in query operation: Error processing job 'test-pmax-project:bqjob_r404': " + detail
        elif fault == 'structured': detail = json.dumps({'error': {'code': 403, 'errors': [{'reason':'accessDenied','message': detail}]}})
        print(detail, file=sys.stderr); sys.exit(1)
'''
        for command in ('gcloud', 'bq', 'sleep', 'uv', 'docker'):
            file = self.bin / command
            file.write_text(f'#!{sys.executable}\n' + shim)
            file.chmod(0o755)

    def run_phase(self, phase, extra='', shell='bash', **values):
        env = {**self.env, **values}
        functions = '\n'.join(re.findall(r'^\w+\(\) \{\n.*?^\}',
            (root / 'deploy/deploy.sh').read_text(), re.M | re.S))
        script = 'set -euo pipefail\n' + functions + '\nsource "$1"\n' + extra
        return subprocess.run([shell, '-c', script, shell, str(root / 'deploy/phases' / phase)],
                              env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)

    def calls(self):
        return [json.loads(x) for x in self.log.read_text().splitlines()] if self.log.exists() else []

    def test_organization_required(self):
        result = self.run_phase('00-preflight.sh', PLAN='1', U18_FAULT='no_org', CONFIG_LOCAL=str(self.work / 'validated.yaml'))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('parent organization', result.stdout)

    def test_preflight_exports_configured_reporting_and_all_datasets(self):
        result = self.run_phase('00-preflight.sh', PLAN='1', CONFIG_LOCAL=str(self.work / 'validated.yaml'))
        self.assertEqual(result.returncode, 0, result.stdout)
        state = Path(self.env['PHASE_STATE']).read_text()
        self.assertIn('DATASET_REPORTING=pmax_reporting', state)
        self.assertIn('DATASET_REPORTING_VERIFY=pmax_reporting_verify', state)
        self.assertIn('DATASETS_CSV=', state)
        self.assertIn('PMAX_ENV=verify', state)
        self.assertNotIn('editor@example.test', state)
        # The config still names the ci_scratch pair of a retired CI workflow;
        # phase 00 hands neither dataset to the phases that create and label.
        self.assertIn('pmax_ci_scratch', self.config.read_text())
        exported = dict(line.split('=', 1) for line in state.splitlines())
        self.assertEqual(exported['DATASETS_CSV'].split(','), [
            'pmax_raw', 'pmax_marts', 'pmax_ops', 'pmax_snapshots', 'pmax_parity_scratch',
            'pmax_parity_scratch_bq', 'pmax_marts_verify', 'pmax_reporting', 'pmax_reporting_verify'])
        self.assertNotIn('ci_scratch', state)

    def test_all_resource_label_flags(self):
        config = yaml.safe_load(self.config.read_text())
        original_datasets = dict(config['datasets'])
        config['datasets']['reporting'] = '9reporting'
        self.config.write_text(yaml.safe_dump(config, sort_keys=False))
        self.assertEqual(yaml.safe_load(self.config.read_text())['datasets'],
                         {**original_datasets, 'reporting': '9reporting'})
        # Reject duplicate root mappings even if the YAML loader accepts them.
        keys = [key.value for key, _ in yaml.compose(self.config.read_text()).value]
        self.assertEqual(keys.count('datasets'), 1, 'fixture has duplicate datasets mappings')
        preflight = self.run_phase('00-preflight.sh', PLAN='1', CONFIG_LOCAL=str(self.work / 'validated.yaml'))
        self.assertEqual(preflight.returncode, 0, preflight.stdout)
        state = dict(line.split('=', 1) for line in Path(self.env['PHASE_STATE']).read_text().splitlines())
        # Mimic a future config export; phase 20 must not maintain its own list.
        state['DATASETS_CSV'] += ',future_dataset'
        result = self.run_phase('20-datasets-buckets.sh', PLAN='1', **state)
        self.assertEqual(result.returncode, 0, result.stdout)
        for dataset in state['DATASETS_CSV'].split(','):
            lines = [x for x in result.stdout.splitlines() if '--set_label=app:pmax' in x and f':{dataset} ' in x]
            self.assertEqual(len(lines), 1, f'missing dataset label update: {dataset}')
            self.assertIn('--set_label=env:verify', lines[0])
        # Report, config and the Cloud Build staging bucket carry the pack labels.
        self.assertEqual(result.stdout.count('--update-labels=app=pmax\\,env=verify'), 3)
        self.assertIn('gs://' + self.env['PROJECT'] + '_cloudbuild', result.stdout)

    def test_dataset_location_follows_config_bigquery_location(self):
        # Phase 00 exports deployment.bigquery_location and phase 20 uses
        # it for every dataset call; the buckets stay in the EU multi-region.
        example = yaml.safe_load((root / 'config/example.yaml').read_text())
        self.assertEqual(example['deployment']['bigquery_location'], 'EU')
        config = yaml.safe_load(self.config.read_text())
        config['deployment']['bigquery_location'] = 'europe-west4'
        self.config.write_text(yaml.safe_dump(config, sort_keys=False))
        preflight = self.run_phase('00-preflight.sh', PLAN='1', CONFIG_LOCAL=str(self.work / 'validated.yaml'))
        self.assertEqual(preflight.returncode, 0, preflight.stdout)
        state = dict(line.split('=', 1) for line in Path(self.env['PHASE_STATE']).read_text().splitlines())
        self.assertEqual(state['BIGQUERY_LOCATION'], 'europe-west4')
        result = self.run_phase('20-datasets-buckets.sh', PLAN='1', **state)
        self.assertEqual(result.returncode, 0, result.stdout)
        bq_lines = [line for line in result.stdout.splitlines() if line.startswith('PLAN  bq ')]
        self.assertTrue(bq_lines)
        for line in bq_lines:
            if ' show ' not in line:
                self.assertIn('--location=europe-west4', line)
            self.assertNotIn('--location=EU', line)
            self.assertIn('--headless=true', line)
        self.assertTrue(all('--location=EU' in line for line in result.stdout.splitlines()
                            if 'storage buckets create' in line))
        saved = self.env.pop('BIGQUERY_LOCATION', None)
        try:
            refused = self.run_phase('20-datasets-buckets.sh', PLAN='1', **{
                key: value for key, value in state.items() if key != 'BIGQUERY_LOCATION'})
        finally:
            if saved is not None:
                self.env['BIGQUERY_LOCATION'] = saved
        self.assertNotEqual(refused.returncode, 0, refused.stdout)
        self.assertIn('phase 00 exports BIGQUERY_LOCATION', refused.stdout)
        self.assertNotIn('PLAN  bq ', refused.stdout)

    def test_cloud_build_smokes_built_image_between_build_and_push(self):
        steps = yaml.safe_load((root / 'deploy/cloudbuild.yaml').read_text())['steps']
        self.assertEqual([step['args'][0] for step in steps], ['build', 'run', 'push'])
        build, smoke, push = (step['args'] for step in steps)
        image = build[build.index('--tag') + 1]
        self.assertEqual(image, '${_IMAGE}')
        # The smoke run starts the image just built and prints the CLI help before push.
        self.assertEqual(smoke[-2:], [image, '--help'])
        self.assertEqual(push, ['push', image])

    def test_looker_iam_bindings(self):
        result = self.run_phase('40-iam.sh', PLAN='1')
        self.assertEqual(result.returncode, 0, result.stdout)
        lines = result.stdout.splitlines()
        self.assertTrue(any('pmax-looker@' in x and 'roles/bigquery.jobUser' in x for x in lines))
        self.assertTrue(any('--dataset=pmax_reporting ' in x and 'roles/bigquery.dataViewer' in x and '--member=serviceAccount:pmax-looker@' in x for x in lines))
        for principal in ('agent-a', 'agent-b'):
            matches = [x for x in lines if f'{principal}@example.test' in x]
            self.assertEqual(len(matches), 1)
            self.assertIn('pmax-looker@', matches[0])
            self.assertIn('roles/iam.serviceAccountTokenCreator', matches[0])
            self.assertIn('--format=none', matches[0])
        for principal in ('editor', 'second'):
            matches = [x for x in lines if f'user:{principal}@example.test' in x]
            self.assertEqual(len(matches), 1)
            self.assertIn('pmax-looker@', matches[0])
            self.assertIn('roles/iam.serviceAccountUser', matches[0])
        conditional = [x for x in lines if 'pmax-looker@' in x and 'operator@example.test' in x]
        self.assertEqual(len(conditional), 1)
        self.assertIn('request.time', conditional[0])
        self.assertIn('2099-01-01', conditional[0])

    def test_build_identity_reads_staging_bucket_only(self):
        result = self.run_phase('40-iam.sh', PLAN='1')
        self.assertEqual(result.returncode, 0, result.stdout)
        # Phase 40 derives BUILD_MEMBER from the project, not from the environment.
        member = '--member=serviceAccount:pmax-build@' + self.env['PROJECT'] + '.iam.gserviceaccount.com'
        role = '--role=roles/storage.objectViewer'
        bucket = 'gs://' + self.env['PROJECT'] + '_cloudbuild'
        lines = result.stdout.splitlines()
        binding = [x for x in lines if bucket in x and member in x and role in x]
        self.assertEqual(len(binding), 1, result.stdout)
        self.assertEqual(re.findall(r'--member=\S+', binding[0]), [member])
        self.assertEqual(re.findall(r'--role=\S+', binding[0]), [role])
        # deploy/iam.md: staging bucket only, storage.objectViewer, nothing broader.
        grants = [x for x in lines if '_cloudbuild' in x and ('--member=' in x or '--role=' in x)]
        self.assertEqual(grants, binding)

    def test_live_iam_does_not_record_editor_or_agent_addresses(self):
        result = self.run_phase('40-iam.sh', ROOT=str(self.work))
        self.assertEqual(result.returncode, 0, result.stdout)
        texts = [result.stdout] + [x.read_text() for x in Path(self.env['WORK_DIR']).rglob('*') if x.is_file()]
        for text in texts:
            self.assertNotIn('@example.test', text)
        digest = hashlib.sha256(self.config.read_bytes()).hexdigest()[:12]
        record = self.work / 'deployments' / self.env['PROJECT'] / f'looker-iam-{digest}.json'
        self.assertTrue(record.exists(), 'missing durable IAM record')
        self.assertNotIn('@', record.read_text())
        if os.environ.get('U18_PRIVACY_EVIDENCE'):
            destination = Path(os.environ['U18_PRIVACY_EVIDENCE'])
            destination.mkdir(parents=True, exist_ok=True)
            (destination / 'iam-stdout.txt').write_text(result.stdout)
            for path in Path(self.env['WORK_DIR']).rglob('*'):
                if path.is_file():
                    shutil.copy2(path, destination / path.name)
            shutil.copy2(record, destination / record.name)
        self.assertIn('Existing conditional operator bindings: 2', result.stdout)
        self.assertEqual(json.loads(record.read_text())['editors_count'], 2)

    def test_resumed_first_deploy_records_pending_config_generation(self):
        cases = (('pending first deploy', '1', 'pending-phase-65-first-upload', 0),
                 ('upgrade', '0', 'test-generation', 1))
        for name, pending, generation, reads in cases:
            with self.subTest(name):
                self.log.write_text('')
                result = self.run_phase('40-iam.sh', ROOT=str(self.work), UPGRADE='1',
                                        FIRST_DEPLOY_CONFIG_PENDING=pending)
                self.assertEqual(result.returncode, 0, result.stdout)
                describes = [c for c in self.calls() if c['args'][:3] == ['storage', 'objects', 'describe']]
                self.assertEqual(len(describes), reads)
                digest = hashlib.sha256(self.config.read_bytes()).hexdigest()[:12]
                record = self.work / 'deployments' / self.env['PROJECT'] / f'looker-iam-{digest}.json'
                self.assertEqual(json.loads(record.read_text())['config_generation'], generation)

    def test_live_dataset_grants_run_the_access_helper_with_dataset_member_and_role(self):
        result = self.run_phase('40-iam.sh', ROOT=str(self.work))
        self.assertEqual(result.returncode, 0, result.stdout)
        calls = self.calls()
        grants = [c['args'] for c in calls if c['command'] == 'uv'
                  and any(a.endswith('/deploy/lib/grant_dataset_access.py') for a in c['args'])]
        self.assertTrue(grants, calls)
        for args in grants:
            for prefix in ('--dataset=', '--member=', '--role='):
                self.assertTrue(any(a.startswith(prefix) and len(a) > len(prefix) for a in args), (prefix, args))
        self.assertFalse(any(c['command'] == 'bq' and 'add-iam-policy-binding' in c['args'] for c in calls))

    def test_live_iam_requires_future_expiry(self):
        for expiry in ('', '2020-01-01T00:00:00Z', 'not-a-timestamp'):
            with self.subTest(expiry=expiry):
                result = self.run_phase('40-iam.sh', PMAX_LOOKER_PROBE_EXPIRES_AT=expiry)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('PMAX_LOOKER_PROBE_EXPIRES_AT', result.stdout)
                self.assertFalse(any('add-iam-policy-binding' in x['args'] for x in self.calls()))

    def test_reader_mapping_and_redacted_helper_output(self):
        spec = importlib.util.spec_from_file_location('u18_grant', root / 'deploy/lib/grant_dataset_access.py')
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        member = 'serviceAccount:reader@example.test'
        entry = module.entry_for(member, 'roles/bigquery.dataViewer')
        self.assertEqual((entry.role, entry.entity_type, entry.entity_id), ('READER', 'userByEmail', member.split(':')[1]))
        output = io.StringIO()
        with patch('google.cloud.bigquery.Client'), patch.object(module, 'grant', return_value='granted'), contextlib.redirect_stdout(output):
            self.assertEqual(module.main(['--project=test', '--dataset=reporting', '--member='+member, '--role=roles/bigquery.dataViewer']), 0)
        self.assertNotIn('reader@example.test', output.getvalue())

    def test_probe_precheck_only_reads_and_keeps_no_evidence(self):
        result = self.run_phase('looker-probes.sh', '\nlooker_probes precheck\n', U18_NO_JOB='1')
        self.assertEqual(result.returncode, 0, result.stdout)
        calls = [x for x in self.calls() if x['impersonated']]
        self.assertEqual(len(calls), 1)
        self.assertIn('head', calls[0]['args'])
        operator_calls = [x for x in self.calls() if x['command'] == 'bq' and not x['impersonated']]
        self.assertEqual(len(operator_calls), 1)
        self.assertEqual(operator_calls[0]['args'][-3:], ['ls', '--max_results=20', 'test-pmax-project:pmax_reporting'])
        self.assertEqual(calls[0]['args'][-3:], ['head', '--max_rows=1', 'test-pmax-project:pmax_reporting.probe_table'])
        self.assertNotIn('ROW_DATA_MUST_NOT_BE_RECORDED', result.stdout)
        self.assertFalse((self.work / 'deployments').exists())

    def probe_record(self, directory=None):
        records = list((directory or self.work).glob('deployments/*/looker-probes-*.json'))
        self.assertEqual(len(records), 1)
        return json.loads(records[0].read_text())

    def assert_probe_targets(self, route, table, *, directory=None, reporting=None,
                             dataset_csv=None, positive_table='probe_table'):
        calls = [x for x in self.calls() if x['command'] == 'bq' and x['impersonated']]
        reporting = reporting or self.env['DATASET_REPORTING']
        denied = set((dataset_csv or self.env['DATASETS_CSV']).split(',')) - {reporting}
        project = self.env['PROJECT']
        positive = f'{project}:{reporting}.{positive_table}'
        self.assertIn(['head', '--max_rows=1', positive],
                      [call['args'][-3:] for call in calls if 'head' in call['args']])
        for leaf in ('head', 'show', 'query'):
            selected = [x['args'] for x in calls if leaf in x['args']]
            if route == 'synthetic' and leaf in ('head', 'query'):
                # An empty dataset has no provable table read: no head beyond the
                # positive control and no SELECT probe may be issued.
                selected = [a for a in selected if a[-1] != positive and not a[-1].startswith('CREATE')]
                self.assertEqual(selected, [])
                continue
            if leaf == 'head':
                selected = [a for a in selected if a[-1] != positive]
                self.assertEqual({a[-1] for a in selected}, {f"{project}:{d}.{table}" for d in denied})
                targets = {a[-1].split('.')[0] for a in selected}
                self.assertTrue(all(a[-1].endswith('.' + table) for a in selected))
            elif leaf == 'show':
                targets = {a[-1] for a in selected}
            else:
                selected = [a for a in selected if a[-1].startswith('SELECT')]
                self.assertEqual({a[-1] for a in selected},
                                 {f'SELECT 1 FROM `{project}.{d}.{table}` LIMIT 1' for d in denied})
                targets = {re.search(r'FROM `([^`]+)`', a[-1])[1].rsplit('.', 1)[0].replace('.', ':', 1) for a in selected}
                self.assertTrue(all(f'.{table}` LIMIT 1' in a[-1] for a in selected))
                self.assertTrue(all('--maximum_bytes_billed=10485760' in a for a in selected))
            self.assertEqual(targets, {f'{project}:{d}' for d in denied})
            self.assertEqual(len(selected), len(denied))
        record = self.probe_record(directory)
        self.assertEqual(record['status'], 'PASSED')
        empty = 'NOT_PROVABLE_EMPTY_DATASET'
        for permission in ('tables.getData', 'datasets.get', 'tables.getData.query'):
            probes = [x for x in record['probes'] if x['permission'] == permission and x['dataset'] in denied]
            self.assertEqual({x['dataset'] for x in probes}, denied)
            for probe in probes:
                self.assertEqual((probe['route'], probe['table'], probe['resolved_by']), (route, table, 'operator'))
                expected = empty if route == 'synthetic' and permission != 'datasets.get' else 'PERMISSION_DENIED'
                self.assertEqual(probe['outcome'], expected)
        for dataset in denied:
            slot = record['audit_log'][dataset]
            self.assertEqual(slot['datasets.get'], 'NOT_LOGGED_BY_BIGQUERY')
            self.assertEqual(slot['tables.getData'], empty if route == 'synthetic' else 'NOT_LOGGED_BY_BIGQUERY')
            self.assertEqual(slot['tables.getData.query'], empty if route == 'synthetic' else None)
        self.assertEqual(record['audit_log'][reporting], {'tables.create': None})
        self.assertNotIn('ROW_DATA_MUST_NOT_BE_RECORDED', json.dumps(record))
        return record

    def test_full_probe_permission_shapes(self):
        # A non-EU location proves the probes follow deployment.bigquery_location.
        result = self.run_phase('looker-probes.sh', '\nlooker_probes full\n', ROOT=str(self.work),
                                BIGQUERY_LOCATION='us-east4')
        self.assertEqual(result.returncode, 0, result.stdout)
        record = self.assert_probe_targets('existing', 'probe_table')
        self.assertEqual(record['probes'][0]['row_count'], 1)
        self.assertNotIn('@example.test', json.dumps(record))
        if os.environ.get('U18_PRIVACY_EVIDENCE'):
            destination = Path(os.environ['U18_PRIVACY_EVIDENCE'])
            destination.mkdir(parents=True, exist_ok=True)
            (destination / 'probe-record.json').write_text(json.dumps(record, indent=2))
            (destination / 'probe-stdout.txt').write_text(result.stdout)
        base_args = ['--headless=true', '--project_id=test-pmax-project', '--location=us-east4', '--format=json',
                     '--use_gcloud_config=true', '--use_gcloud_config_cache=false', '--quiet',
                     '--request_reason=' + record['request_reason']]
        calls = [x['args'] for x in self.calls() if x['command'] == 'bq' and x['impersonated']]
        for leaf in [
            ['head', '--max_rows=1', 'test-pmax-project:pmax_reporting.probe_table'],
            ['ls', '--datasets', '--all', '--max_results=20', 'test-pmax-project:'],
            ['head', '--max_rows=1', 'test-pmax-project:pmax_raw.probe_table'],
            ['show', '--dataset', 'test-pmax-project:pmax_raw'],
            ['query', '--use_legacy_sql=false', '--maximum_bytes_billed=10485760', 'SELECT 1 FROM `test-pmax-project.pmax_raw.probe_table` LIMIT 1'],
        ]:
            self.assertIn(base_args + leaf, calls)

    def test_hidden_anonymous_datasets_are_ignored_by_the_listing_probe(self):
        # Live 2026-10-12: the reader's cached query results created a hidden
        # anonymous dataset (name starting with an underscore) that datasets.list
        # --all returns beside the reporting dataset. It is not a grant.
        result = self.run_phase('looker-probes.sh', '\nlooker_probes full\n', U18_FAULT='hidden', ROOT=str(self.work))
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('datasets.list pmax_reporting ALLOWED_ONLY_REPORTING', result.stdout)
        self.assertIn('hidden_anonymous_datasets=2', result.stdout)

    def test_empty_denied_dataset_uses_synthetic_name(self):
        result = self.run_phase('looker-probes.sh', '\nlooker_probes full\n', U18_FAULT='no_table', ROOT=str(self.work))
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assert_probe_targets('synthetic', 'pmax_probe_missing')

    def test_one_empty_denied_dataset_stays_per_dataset(self):
        result = self.run_phase('looker-probes.sh', '\nlooker_probes full\n', U18_FAULT='one_empty', ROOT=str(self.work))
        self.assertEqual(result.returncode, 0, result.stdout)
        project, empty_dataset = self.env['PROJECT'], 'pmax_parity_scratch'
        denied = set(self.env['DATASETS_CSV'].split(',')) - {self.env['DATASET_REPORTING']}
        self.assertIn(empty_dataset, denied)
        populated = denied - {empty_dataset}
        self.assertTrue(populated)
        calls = [x['args'] for x in self.calls() if x['command'] == 'bq' and x['impersonated']]
        reads = [a[-1] for a in calls if 'head' in a or 'query' in a]
        self.assertEqual([x for x in reads if f':{empty_dataset}.' in x or f'.{empty_dataset}.' in x], [])
        for dataset in populated:
            self.assertIn(f'{project}:{dataset}.probe_table', reads)
            self.assertIn(f'SELECT 1 FROM `{project}.{dataset}.probe_table` LIMIT 1', reads)
        record = self.probe_record()
        self.assertEqual(record['status'], 'PASSED')
        empty = 'NOT_PROVABLE_EMPTY_DATASET'
        outcomes = {(x['dataset'], x['permission']): x['outcome'] for x in record['probes']}
        self.assertEqual(outcomes[(empty_dataset, 'tables.getData')], empty)
        self.assertEqual(outcomes[(empty_dataset, 'tables.getData.query')], empty)
        self.assertEqual(record['audit_log'][empty_dataset],
                         {'tables.getData.query': empty, 'tables.getData': empty,
                          'datasets.get': 'NOT_LOGGED_BY_BIGQUERY'})
        for dataset in populated:
            self.assertEqual(outcomes[(dataset, 'tables.getData')], 'PERMISSION_DENIED')
            self.assertEqual(outcomes[(dataset, 'tables.getData.query')], 'PERMISSION_DENIED')
            slot = record['audit_log'][dataset]
            self.assertEqual(slot['tables.getData'], 'NOT_LOGGED_BY_BIGQUERY')
            self.assertIsNone(slot['tables.getData.query'])
        self.assertEqual(record['audit_log'][self.env['DATASET_REPORTING']], {'tables.create': None})

    def test_every_probe_inversion_and_error_fails(self):
        faults = {
            'positive': 'positive control failed within the five-minute retry window',
            'positive_no_table': 'no table in reporting dataset pmax_reporting',
            'positive_view': 'no table in reporting dataset pmax_reporting',
            'malformed_resolution': 'operator table resolution returned invalid data',
            'list': 'must return exactly the reporting dataset',
            'hidden_leak': 'must return exactly the reporting dataset',
            'hidden_foreign': 'is not the reader\'s anonymous dataset',
            'hidden_full': 'datasets.list page is full',
            'read': 'tables.getData pmax_raw: expected denial, received success',
            'describe': 'datasets.get pmax_raw: expected denial, received success',
            'create': 'tables.create pmax_reporting: expected denial, received success',
            'select': 'tables.getData.query pmax_raw: expected denial, received success',
            'not_found': 'expected resource access denial, received another error',
            'network': 'expected resource access denial, received another error',
            'mint_failure': 'expected resource access denial, received another error',
            'quota': 'expected resource access denial, received another error',
        }
        for fault, reason in faults.items():
            with self.subTest(fault=fault):
                directory = self.work / fault
                result = self.run_phase('looker-probes.sh', '\nlooker_probes full\n', U18_FAULT=fault, ROOT=str(directory))
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(reason, result.stdout)
                record = self.probe_record(directory)
                self.assertEqual(record['status'], 'FAILED')
                self.assertIn(reason, record['failure'])

    def test_resource_denial_error_forms(self):
        for fault in ('real_transcript', 'resource_403', 'job_403', 'structured'):
            with self.subTest(fault=fault):
                result = self.run_phase('looker-probes.sh', '\nlooker_probes full\n', U18_FAULT=fault, ROOT=str(self.work / fault))
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertEqual(self.probe_record(self.work / fault)['status'], 'PASSED')

    def test_valid_dataset_and_table_names(self):
        for dataset, table in (('9reporting', 'probe_table'), ('pmax_reporting', '9table'),
                               ('pmax_reporting', 'table-with-dashes'), ('pmax_reporting', 'étudiant 01')):
            with self.subTest(table=table):
                self.log.unlink(missing_ok=True)
                directory = self.work / table
                result = self.run_phase('looker-probes.sh', '\nlooker_probes full\n', ROOT=str(directory),
                                        DATASET_REPORTING=dataset, DATASETS_CSV=dataset + ',pmax_raw', U18_TABLE=table)
                self.assertEqual(result.returncode, 0, result.stdout)
                record = self.assert_probe_targets('existing', table, directory=directory,
                                                   reporting=dataset, dataset_csv=dataset + ',pmax_raw',
                                                   positive_table=table)
                self.assertEqual(record['probes'][0]['table'], table)
                # Denials are matched by message, so names never enter the filter.
                self.assertNotIn('resourceName', record['audit_log_corroboration']['filter'])
                self.assertNotIn(table, record['audit_log_corroboration']['filter'])

    def test_positive_control_skips_non_table_objects(self):
        for mode in ('precheck', 'full'):
            with self.subTest(mode=mode):
                self.log.unlink(missing_ok=True)
                directory = self.work / mode
                result = self.run_phase('looker-probes.sh', '\nlooker_probes ' + mode + '\n',
                                        ROOT=str(directory), U18_FAULT='view_first')
                self.assertEqual(result.returncode, 0, result.stdout)
                resolutions = [x['args'][-3:] for x in self.calls() if x['command'] == 'bq'
                               and not x['impersonated'] and x['args'][-1] == 'test-pmax-project:pmax_reporting']
                self.assertEqual(resolutions, [['ls', '--max_results=20', 'test-pmax-project:pmax_reporting']])
                heads = [x['args'][-3:] for x in self.calls() if x['command'] == 'bq' and 'head' in x['args']]
                self.assertIn(['head', '--max_rows=1', 'test-pmax-project:pmax_reporting.probe_table'], heads)
                if mode == 'full':
                    self.assert_probe_targets('existing', 'probe_table', directory=directory)
                else:
                    self.assertFalse((directory / 'deployments').exists())

    def test_positive_empty_table_proves_permission(self):
        result = self.run_phase('looker-probes.sh', '\nlooker_probes full\n', ROOT=str(self.work), U18_FAULT='positive_empty')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(self.probe_record()['probes'][0]['row_count'], 0)

    def test_operator_resolution_clears_inherited_impersonation(self):
        result = self.run_phase('looker-probes.sh', '\nlooker_probes full\n', ROOT=str(self.work),
                                CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT='inherited@example.test')
        self.assertEqual(result.returncode, 0, result.stdout)
        calls = [x for x in self.calls() if x['command'] == 'bq' and 'ls' in x['args'] and '--datasets' not in x['args']]
        self.assertEqual(len(calls), len(self.env['DATASETS_CSV'].split(',')))
        self.assertTrue(all(x['impersonated'] == '' for x in calls))
        self.assertEqual(self.probe_record()['probes'][0]['resolved_by'], 'operator')

    def test_audit_corroboration_has_executable_filter_and_slots(self):
        result = self.run_phase('looker-probes.sh', '\nlooker_probes full\n', ROOT=str(self.work))
        self.assertEqual(result.returncode, 0, result.stdout)
        record = self.probe_record()
        audit = record['audit_log_corroboration']
        self.assertEqual(audit['argv'][:3], ['gcloud', 'logging', 'read'])
        self.assertEqual(audit['argv'][3], audit['filter'])
        self.assertEqual(audit['argv'], ['gcloud', 'logging', 'read', audit['filter'],
                                         '--project=test-pmax-project', '--freshness=30d',
                                         '--order=asc', '--format=json', '--quiet'])
        self.assertEqual(shlex.split(audit['command']), ['env', 'CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT=', *audit['argv']])
        for value in (record['principal'], record['started_at'], record['finished_at']):
            self.assertIn(value, audit['filter'])
        # BigQuery Data Access entries carry no request reason and no dataset
        # resource for a denied query (live 2026-10-03).
        self.assertNotIn('requestAttributes.reason', audit['filter'])
        self.assertNotIn('resourceName', audit['filter'])
        denied = set(self.env['DATASETS_CSV'].split(',')) - {'pmax_reporting'}
        self.assertEqual(set(record['audit_log']), denied | {'pmax_reporting'})
        self.assertEqual(record['audit_log']['pmax_reporting'], {'tables.create': None})
        for dataset in denied:
            self.assertEqual(record['audit_log'][dataset], {
                'tables.getData.query': None,
                'tables.getData': 'NOT_LOGGED_BY_BIGQUERY',
                'datasets.get': 'NOT_LOGGED_BY_BIGQUERY'})
        self.assertFalse(any(x['args'][:2] == ['logging', 'read'] for x in self.calls()))

    def test_no_job_right_still_reaches_query_probes(self):
        result = self.run_phase('looker-probes.sh', '\nlooker_probes full\n', U18_NO_JOB='1', ROOT=str(self.work))
        self.assertNotEqual(result.returncode, 0)
        calls = [x for x in self.calls() if x['impersonated']]
        self.assertTrue(any('head' in x['args'] for x in calls))
        self.assertTrue(any('ls' in x['args'] for x in calls))
        self.assertTrue(any('show' in x['args'] for x in calls))
        self.assertIn('bigquery.jobs.create', result.stdout)

    def probe_fixture(self, rules=()):
        """Put a case-local bq in front of the shim and count thread pools.

        A rule matches one leaf on one dataset, as the reader or as the
        operator; it waits, then answers success or failure, or hands the call
        to the shim. Every call logs its start and end.
        """
        wrap, site = self.work / 'wrap', self.work / 'site'
        wrap.mkdir(exist_ok=True)
        site.mkdir(exist_ok=True)
        (wrap / 'bq').write_text(f'#!{sys.executable}\n' + r"""
import json, os, re, subprocess, sys, time
args = sys.argv[1:]
reader = bool(os.environ.get('CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT'))
leaf = next((x for x in args if x in ('head', 'ls', 'show', 'query')), '')
start = time.monotonic()
answer = None
for rule in json.loads(os.environ.get('U4_RULES', '[]')):
    if (rule['leaf'], rule['reader']) == (leaf, reader) and re.search(
            '[:.]' + rule['dataset'] + '([.`]|$)', args[-1]):
        time.sleep(rule.get('delay', 0))
        # `after` holds this answer until the same leaf of another dataset has
        # ended, however long a busy machine takes to start it, for at most half a minute.
        times, limit = os.environ['U4_TIMES'], time.monotonic() + 30
        while 'after' in rule and time.monotonic() < limit:
            ended = [json.loads(x) for x in open(times) if x.endswith('\n')] if os.path.exists(times) else []
            if any(x['leaf'] == leaf and f":{rule['after']}." in x['target'] for x in ended):
                break
            time.sleep(0.02)
        answer = rule.get('answer')
if answer == 'success':
    code, out, err = 0, '[]', ''
elif answer == 'failure':
    code, out, err = 1, '', 'connection reset'
elif answer == 'locked':
    seen = os.path.join(os.path.dirname(os.environ['U4_TIMES']), 'locked-' + leaf + '-' + rule['dataset'])
    count = int(open(seen).read()) if os.path.exists(seen) else 0
    open(seen, 'w').write(str(count + 1))
    if count < rule['times']:
        code, out, err = 1, '', rule.get('text', 'ERROR: database is locked')
    else:
        shim = subprocess.run([os.environ['U4_SHIM']] + args, text=True, capture_output=True)
        code, out, err = shim.returncode, shim.stdout, shim.stderr
elif answer == 'undecodable':
    # Bytes no text decoding accepts, with resource text after them.
    code, out, err = 1, '', ''
    sys.stdout.buffer.write(b'\xff\xfe Access Denied: Table secret_rows')
    sys.stdout.flush()
else:
    shim = subprocess.run([os.environ['U4_SHIM']] + args, text=True, capture_output=True)
    code, out, err = shim.returncode, shim.stdout, shim.stderr
with open(os.environ['U4_TIMES'], 'a') as f:
    f.write(json.dumps({'leaf': leaf, 'reader': reader, 'target': args[-1],
                        'start': start, 'end': time.monotonic()}) + '\n')
sys.stdout.write(out); sys.stderr.write(err); sys.exit(code)
""")
        (wrap / 'bq').chmod(0o755)
        (site / 'sitecustomize.py').write_text(
            'import os\n'
            'if os.environ.get("U4_POOLS"):\n'
            '    import concurrent.futures.thread as thread\n'
            '    original = thread.ThreadPoolExecutor.__init__\n'
            '    def init(self, max_workers=None, *args, **kwargs):\n'
            '        with open(os.environ["U4_POOLS"], "a") as f:\n'
            '            f.write(f"{max_workers}\\n")\n'
            '        original(self, max_workers, *args, **kwargs)\n'
            '    thread.ThreadPoolExecutor.__init__ = init\n')
        return {'PATH': f'{wrap}:{self.env["PATH"]}', 'PYTHONPATH': str(site),
                'U4_SHIM': str(self.bin / 'bq'), 'U4_RULES': json.dumps(list(rules)),
                'U4_TIMES': str(self.work / 'times.jsonl'), 'U4_POOLS': str(self.work / 'pools.txt'),
                'ROOT': str(self.work)}

    def denied_datasets(self):
        reporting = self.env['DATASET_REPORTING']
        return [d for d in dict.fromkeys(self.env['DATASETS_CSV'].split(',')) if d != reporting]

    def serial_probe_order(self):
        """The evidence order of today's serial probes."""
        reporting, denied = self.env['DATASET_REPORTING'], self.denied_datasets()
        return ([('tables.getData', reporting), ('datasets.list', reporting)]
                + [(p, d) for d in denied for p in ('tables.getData', 'datasets.get')]
                + [('tables.getData.query', d) for d in denied] + [('tables.create', reporting)])

    def probe_times(self):
        path = self.work / 'times.jsonl'
        return [json.loads(x) for x in path.read_text().splitlines()] if path.exists() else []

    def failed_probe_run(self, rules, failure, probes_before):
        result = self.run_phase('looker-probes.sh', '\nlooker_probes full\n', **self.probe_fixture(rules))
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('Looker probe: ' + failure, result.stdout)
        self.assertEqual(result.stdout.count('expected denial') + result.stdout.count('resolution failed'), 1,
                         result.stdout)
        record = self.probe_record()
        self.assertEqual(record['status'], 'FAILED')
        self.assertEqual(record['failure'], failure)
        self.assertEqual([(x['permission'], x['dataset']) for x in record['probes']],
                         self.serial_probe_order()[:probes_before])
        # The CREATE TABLE probe is never sent after a failure.
        self.assertFalse([x for x in self.probe_times() if 'CREATE TABLE' in x['target']])
        return record

    def test_probes_per_dataset_run_on_eight_workers_in_todays_order(self):
        denied = self.denied_datasets()
        self.assertGreater(len(denied), 2)
        rules = [{'leaf': 'head', 'reader': True, 'dataset': d, 'delay': 0.4} for d in denied]
        result = self.run_phase('looker-probes.sh', '\nlooker_probes full\n', **self.probe_fixture(rules))
        self.assertEqual(result.returncode, 0, result.stdout)
        record = self.assert_probe_targets('existing', 'probe_table')
        self.assertEqual([(x['permission'], x['dataset']) for x in record['probes']], self.serial_probe_order())
        printed = re.findall(r'^Looker probe: (\S+) (\S+) \S+$', result.stdout, re.M)
        self.assertEqual(printed, self.serial_probe_order())
        self.assertEqual((self.work / 'pools.txt').read_text().split(), ['8', '8'])
        reads = sorted((x['start'], x['end']) for x in self.probe_times() if x['leaf'] == 'head' and x['reader']
                       and not x['target'].endswith(':pmax_reporting.probe_table'))
        self.assertEqual(len(reads), len(denied))
        self.assertTrue(any(later[0] < earlier[1] for earlier, later in zip(reads, reads[1:])), reads)
        # The CREATE TABLE probe comes after every other probe has ended.
        create = [x for x in self.probe_times() if 'CREATE TABLE' in x['target']]
        self.assertEqual(len(create), 1)
        others = [x for x in self.probe_times() if 'CREATE TABLE' not in x['target']]
        self.assertTrue(all(x['end'] <= create[0]['start'] for x in others))

    def test_the_earlier_dataset_failure_wins_when_a_later_one_returns_first(self):
        first, later = self.denied_datasets()[0], self.denied_datasets()[3]
        self.failed_probe_run(
            [{'leaf': 'head', 'reader': True, 'dataset': first, 'after': later, 'answer': 'success'},
             {'leaf': 'head', 'reader': True, 'dataset': later, 'answer': 'success'}],
            f'tables.getData {first}: expected denial, received success', 2)
        reads = {x['target'].split(':')[1].split('.')[0]: x for x in self.probe_times()
                 if x['leaf'] == 'head' and x['reader']}
        # The later dataset's failure came back while the earlier one was still waiting.
        self.assertLess(reads[later]['end'], reads[first]['end'])
        self.assertFalse([x for x in self.probe_times() if x['leaf'] == 'query'])

    def test_a_passed_read_and_a_failed_describe_leave_the_read(self):
        dataset = self.denied_datasets()[1]
        self.failed_probe_run([{'leaf': 'show', 'reader': True, 'dataset': dataset, 'answer': 'success'}],
                              f'datasets.get {dataset}: expected denial, received success', 2 + 2 + 1)
        self.assertFalse([x for x in self.probe_times() if x['leaf'] == 'query'])

    def test_an_unresolvable_table_fails_at_its_dataset(self):
        dataset = self.denied_datasets()[2]
        self.failed_probe_run([{'leaf': 'ls', 'reader': False, 'dataset': dataset, 'answer': 'failure'}],
                              f'operator table resolution failed for {dataset}', 2 + 2 * 2)
        self.assertFalse([x for x in self.probe_times() if x['leaf'] == 'query'])

    def test_a_worker_error_after_a_passed_read_ends_failed_and_keeps_the_read(self):
        for leaf, dataset_index, before in (('show', 1, 2 + 2 + 1), ('query', 2, 2 + 2 * len(self.denied_datasets()) + 2)):
            with self.subTest(leaf=leaf):
                dataset = self.denied_datasets()[dataset_index]
                for name in ('times.jsonl', 'pools.txt'):
                    (self.work / name).unlink(missing_ok=True)
                for old in (self.work / 'deployments').rglob('looker-probes-*.json'):
                    old.unlink()
                result = self.run_phase('looker-probes.sh', '\nlooker_probes full\n', **self.probe_fixture(
                    [{'leaf': leaf, 'reader': True, 'dataset': dataset, 'answer': 'undecodable'}]))
                self.assertNotEqual(result.returncode, 0, result.stdout)
                failure = f'{dataset}: a probe could not run (UnicodeDecodeError)'
                self.assertIn('Looker probe: ' + failure, result.stdout)
                self.assertNotIn('Traceback', result.stdout)
                self.assertNotIn('secret_rows', result.stdout)
                record = self.probe_record()
                self.assertEqual((record['status'], record['failure']), ('FAILED', failure))
                self.assertNotIn('secret_rows', json.dumps(record))
                self.assertEqual([(x['permission'], x['dataset']) for x in record['probes']],
                                 self.serial_probe_order()[:before])
                self.assertFalse([x for x in self.probe_times() if 'CREATE TABLE' in x['target']])

    def test_a_locked_credential_store_is_read_again_at_most_twice(self):
        dataset = self.denied_datasets()[1]
        for times, passes in ((2, True), (3, False)):
            with self.subTest(times=times):
                for name in ('times.jsonl', 'pools.txt', f'locked-show-{dataset}'):
                    (self.work / name).unlink(missing_ok=True)
                for old in (self.work / 'deployments').rglob('looker-probes-*.json'):
                    old.unlink()
                result = self.run_phase('looker-probes.sh', '\nlooker_probes full\n', **self.probe_fixture(
                    [{'leaf': 'show', 'reader': True, 'dataset': dataset, 'answer': 'locked', 'times': times}]))
                self.assertEqual(result.returncode == 0, passes, result.stdout)
                shows = [x for x in self.probe_times() if x['leaf'] == 'show' and x['target'].endswith(':' + dataset)]
                self.assertEqual(len(shows), 3)
                record = self.probe_record()
                self.assertEqual(record['status'], 'PASSED' if passes else 'FAILED')
                if not passes:
                    self.assertEqual(record['failure'], f'{dataset}: the local credential store of gcloud and bq '
                                     'stayed locked (database is locked) through three attempts; close other '
                                     'gcloud and bq processes and run the pass again')

    def reset_probe_run(self, *names):
        for name in ('times.jsonl', 'pools.txt', *names):
            (self.work / name).unlink(missing_ok=True)
        for old in (self.work / 'deployments').rglob('looker-probes-*.json'):
            old.unlink()

    def test_the_create_table_probe_is_sent_once_whatever_it_answers(self):
        reporting = self.env['DATASET_REPORTING']
        self.reset_probe_run(f'locked-query-{reporting}')
        result = self.run_phase('looker-probes.sh', '\nlooker_probes full\n', **self.probe_fixture(
            [{'leaf': 'query', 'reader': True, 'dataset': reporting, 'answer': 'locked', 'times': 1}]))
        self.assertNotEqual(result.returncode, 0, result.stdout)
        creates = [x for x in self.probe_times() if 'CREATE TABLE' in x['target']]
        self.assertEqual(len(creates), 1)
        record = self.probe_record()
        self.assertEqual(record['status'], 'FAILED')
        self.assertEqual(record['failure'],
                         f'tables.create {reporting}: expected resource access denial, received another error')

    def test_a_lock_beside_another_error_is_that_error_and_never_read_again(self):
        dataset = self.denied_datasets()[1]
        self.reset_probe_run(f'locked-show-{dataset}')
        result = self.run_phase('looker-probes.sh', '\nlooker_probes full\n', **self.probe_fixture(
            [{'leaf': 'show', 'reader': True, 'dataset': dataset, 'answer': 'locked', 'times': 1,
              'text': 'WARNING: Could not load access token from cache: database is locked\nERROR: connection reset'}]))
        self.assertNotEqual(result.returncode, 0, result.stdout)
        shows = [x for x in self.probe_times() if x['leaf'] == 'show' and x['target'].endswith(':' + dataset)]
        self.assertEqual(len(shows), 1)
        record = self.probe_record()
        self.assertEqual(record['status'], 'FAILED')
        self.assertEqual(record['failure'], f'datasets.get {dataset}: expected resource access denial, received another error')

    def test_the_positive_control_has_three_lock_attempts_in_its_whole_window(self):
        reporting = self.env['DATASET_REPORTING']
        self.reset_probe_run(f'locked-head-{reporting}')
        result = self.run_phase('looker-probes.sh', '\nlooker_probes full\n', PMAX_LOOKER_RETRY_SECONDS='30',
                                **self.probe_fixture([{'leaf': 'head', 'reader': True, 'dataset': reporting,
                                                       'answer': 'locked', 'times': 4}]))
        self.assertNotEqual(result.returncode, 0, result.stdout)
        heads = [x for x in self.probe_times() if x['leaf'] == 'head' and f':{reporting}.' in x['target']]
        self.assertEqual(len(heads), 3)
        self.assertIn('stayed locked (database is locked) through three attempts', self.probe_record()['failure'])

    def test_a_failed_query_probe_sends_no_create_table(self):
        dataset = self.denied_datasets()[1]
        self.failed_probe_run([{'leaf': 'query', 'reader': True, 'dataset': dataset, 'delay': 0.5,
                                'answer': 'success'}],
                              f'tables.getData.query {dataset}: expected denial, received success',
                              2 + 2 * len(self.denied_datasets()) + 1)

    def test_plan_mode_prints_the_probes_in_order_without_workers(self):
        result = self.run_phase('looker-probes.sh', '\nlooker_probes full\n', PLAN='1',
                                **self.probe_fixture())
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertFalse((self.work / 'pools.txt').exists())
        self.assertEqual(self.probe_times(), [])
        leaves = []
        for line in result.stdout.splitlines():
            if line.startswith('PLAN  '):
                words = shlex.split(line[len('PLAN  '):])
                leaves.append(words[next(i for i, w in enumerate(words) if w.startswith('--request_reason=')) + 1:])
        project, reporting, denied = self.env['PROJECT'], self.env['DATASET_REPORTING'], self.denied_datasets()
        query = ['query', '--use_legacy_sql=false', '--maximum_bytes_billed=10485760']
        self.assertEqual(leaves[:-1], [
            ['ls', '--max_results=20', f'{project}:{reporting}'],
            ['head', '--max_rows=1', f'{project}:{reporting}.RESOLVED_REPORTING_TABLE'],
            ['ls', '--datasets', '--all', '--max_results=20', f'{project}:'],
            *[leaf for d in denied for leaf in (
                ['ls', '--max_results=1', f'{project}:{d}'],
                ['head', '--max_rows=1', f'{project}:{d}.RESOLVED_TABLE_OR_pmax_probe_missing'],
                ['show', '--dataset', f'{project}:{d}'])],
            *[query + [f'SELECT 1 FROM `{project}.{d}.RESOLVED_TABLE_OR_pmax_probe_missing` LIMIT 1']
              for d in denied]])
        self.assertEqual(leaves[-1][:3], query)
        self.assertTrue(leaves[-1][3].startswith(f'CREATE TABLE `{project}.{reporting}.pmax_probe_forbidden_'))
        self.assertFalse((self.work / 'deployments').exists())

    LOOKER = 'pmax-looker@test-pmax-project.iam.gserviceaccount.com'
    RUNTIME = 'pmax-runtime@test-pmax-project.iam.gserviceaccount.com'
    BUILD = 'pmax-build@test-pmax-project.iam.gserviceaccount.com'
    OPERATOR = 'user:operator@example.test'

    def present_policies(self, **changes):
        """Policies that already hold every resource binding phase 40 makes."""
        def policy(*pairs):
            return json.dumps({'etag': 'ACAB', 'bindings': [{'role': role, 'members': list(members)}
                                                            for role, members in pairs]})
        runtime, build = f'serviceAccount:{self.RUNTIME}', f'serviceAccount:{self.BUILD}'
        policies = {
            self.LOOKER: policy(('roles/iam.serviceAccountTokenCreator', ['serviceAccount:agent-a@example.test',
                                                                          'serviceAccount:agent-b@example.test']),
                                ('roles/iam.serviceAccountUser', ['user:editor@example.test', 'user:second@example.test'])),
            'pmax-google-ads': policy(('roles/secretmanager.secretAccessor', [runtime, self.OPERATOR]),
                             ('roles/secretmanager.secretVersionAdder', [self.OPERATOR])),
            'gs://test-report-bucket': policy(('roles/storage.objectUser', [runtime])),
            'gs://test-config-bucket': policy(('roles/storage.objectViewer', [runtime])),
            'gs://test-pmax-project_cloudbuild': policy(('roles/storage.objectViewer', [build])),
            self.RUNTIME: policy(('roles/iam.serviceAccountUser', [self.OPERATOR]),
                                 ('roles/iam.serviceAccountTokenCreator', [self.OPERATOR])),
        }
        policies.update(changes)
        return json.dumps(policies)

    def resource_adds(self):
        """Unconditional resource binding writes, as (resource, role)."""
        adds = []
        for call in self.calls():
            args = call['args']
            if 'add-iam-policy-binding' not in args or '--condition=None' not in args or args[0] == 'projects':
                continue
            resource = 'secret' if args[0] == 'secrets' else args[args.index('add-iam-policy-binding') + 1]
            adds.append((resource, next(a for a in args if a.startswith('--role='))[len('--role='):]))
        return adds

    def test_phase40_grants_datasets_in_two_helper_calls_around_the_project_grant(self):
        datasets = ['pmax_raw', 'pmax_marts', 'pmax_ops', 'pmax_marts_verify', 'pmax_reporting', 'pmax_reporting_verify']
        runtime, looker = f'serviceAccount:{self.RUNTIME}', f'serviceAccount:{self.LOOKER}'
        six = [arg for d in datasets for arg in (f'--dataset={d}', f'--member={runtime}', '--role=roles/bigquery.dataEditor')]
        seventh = ['--dataset=pmax_reporting', f'--member={looker}', '--role=roles/bigquery.dataViewer']
        result = self.run_phase('40-iam.sh', ROOT=str(self.work))
        self.assertEqual(result.returncode, 0, result.stdout)
        order = []
        for call in self.calls():
            args = call['args']
            if call['command'] == 'uv' and any(a.endswith('/deploy/lib/grant_dataset_access.py') for a in args):
                order.append(args[args.index('--project=test-pmax-project') + 1:])
            elif args[:2] == ['projects', 'add-iam-policy-binding'] and f'--member={looker}' in args:
                order.append('looker project grant')
        self.assertEqual(order, [six, 'looker project grant', seventh])
        planned = self.run_phase('40-iam.sh', PLAN='1')
        self.assertEqual(planned.returncode, 0, planned.stdout)
        lines = [x for x in planned.stdout.splitlines()
                 if 'grant_dataset_access.py' in x or ('add-iam-policy-binding' in x and 'projects' in x and looker in x)]
        self.assertEqual(len(lines), 3)
        self.assertEqual(lines[0].count('--dataset='), 6)
        self.assertIn('roles/bigquery.jobUser', lines[1])
        self.assertIn('roles/bigquery.dataViewer', lines[2])

    def test_phase40_failed_looker_project_grant_leaves_the_six_and_tries_no_seventh(self):
        wrap = self.work / 'wrap'
        wrap.mkdir()
        (wrap / 'gcloud').write_text(f'#!{sys.executable}\n' + r"""
import os, sys
args = sys.argv[1:]
if args[:2] == ['projects', 'add-iam-policy-binding'] and any('pmax-looker@' in a for a in args):
    sys.exit(1)
os.execv(os.environ['U18_SHIM'], [os.environ['U18_SHIM'], *args])
""")
        (wrap / 'gcloud').chmod(0o755)
        result = self.run_phase('40-iam.sh', ROOT=str(self.work), PATH=f"{wrap}:{self.env['PATH']}",
                                U18_SHIM=str(self.bin / 'gcloud'))
        self.assertNotEqual(result.returncode, 0, result.stdout)
        helpers = [c['args'] for c in self.calls() if c['command'] == 'uv'
                   and any(a.endswith('/deploy/lib/grant_dataset_access.py') for a in c['args'])]
        self.assertEqual(len(helpers), 1)
        self.assertEqual(sum(a.startswith('--dataset=') for a in helpers[0]), 6)

    def test_phase40_present_bindings_are_not_written_and_name_no_member(self):
        result = self.run_phase('40-iam.sh', ROOT=str(self.work), U18_RESOURCE_POLICIES=self.present_policies())
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(self.resource_adds(), [])
        skipped = [x for x in result.stdout.splitlines()
                   if 'binding present, not written: ' in x and not x.startswith('project binding')]
        self.assertEqual(len(skipped), 12, result.stdout)
        for resource in ('Looker service account', 'secret', 'report bucket', 'config bucket', 'build bucket',
                         'runtime service account'):
            self.assertTrue(any(x.startswith(resource + ' binding present') for x in skipped), resource)
        for line in skipped:
            self.assertNotIn('test-', line)
        texts = [result.stdout] + [x.read_text() for x in Path(self.env['WORK_DIR']).rglob('*') if x.is_file()]
        for text in texts:
            self.assertNotIn('@example.test', text)
        for line in skipped:
            self.assertNotIn('@', line)
        # The probe window is written even when every other binding was present.
        self.assertTrue(any(any(a.startswith('--condition=expression') for a in c['args']) for c in self.calls()))

    def test_phase40_a_conditional_binding_does_not_count(self):
        runtime = f'serviceAccount:{self.RUNTIME}'
        held = json.dumps({'etag': 'ACAB', 'bindings': [
            {'role': 'roles/secretmanager.secretAccessor', 'members': [runtime],
             'condition': {'title': 'until', 'expression': 'request.time < timestamp("2099-01-01T00:00:00Z")'}},
            {'role': 'roles/secretmanager.secretAccessor', 'members': [self.OPERATOR]},
            {'role': 'roles/secretmanager.secretVersionAdder', 'members': [self.OPERATOR]}]})
        result = self.run_phase('40-iam.sh', ROOT=str(self.work),
                                U18_RESOURCE_POLICIES=self.present_policies(**{'pmax-google-ads': held}))
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(self.resource_adds(), [('secret', 'roles/secretmanager.secretAccessor')])

    def test_phase40_a_condition_key_of_any_value_is_no_proof(self):
        runtime = f'serviceAccount:{self.RUNTIME}'
        audit = [{'service': s, 'auditLogConfigs': [{'logType': t} for t in ('ADMIN_READ', 'DATA_READ', 'DATA_WRITE')]}
                 for s in ('bigquery.googleapis.com', 'secretmanager.googleapis.com')]
        for value in ({}, False, '', None, []):
            with self.subTest(condition=value):
                self.log.unlink(missing_ok=True)
                held = json.dumps({'etag': 'ACAB', 'bindings': [
                    {'role': 'roles/secretmanager.secretAccessor', 'members': [runtime, self.OPERATOR], 'condition': value},
                    {'role': 'roles/secretmanager.secretVersionAdder', 'members': [self.OPERATOR]}]})
                project = json.dumps({'etag': 'e', 'auditConfigs': audit, 'bindings': [
                    {'role': 'roles/bigquery.jobUser', 'members': [runtime], 'condition': value}]})
                result = self.run_phase('40-iam.sh', ROOT=str(self.work), U18_PROJECT_POLICY=project,
                                        U18_RESOURCE_POLICIES=self.present_policies(**{'pmax-google-ads': held}))
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertEqual(self.resource_adds(), [('secret', 'roles/secretmanager.secretAccessor')] * 2)
                adds, _reads, _sets = self.project_writes()
                self.assertTrue(any('--role=roles/bigquery.jobUser' in args and f'--member={runtime}' in args
                                    for _i, args in adds), result.stdout)

    def test_phase40_an_unconditional_binding_of_another_member_does_not_count(self):
        held = json.dumps({'etag': 'ACAB', 'bindings': [
            {'role': 'roles/secretmanager.secretAccessor', 'members': ['serviceAccount:other@example.test', self.OPERATOR]},
            {'role': 'roles/secretmanager.secretVersionAdder', 'members': [self.OPERATOR]}]})
        result = self.run_phase('40-iam.sh', ROOT=str(self.work),
                                U18_RESOURCE_POLICIES=self.present_policies(**{'pmax-google-ads': held}))
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(self.resource_adds(), [('secret', 'roles/secretmanager.secretAccessor')])

    def test_phase40_each_policy_reaches_python_through_a_pipe(self):
        # bash 3.2 writes a here-string to a temporary file; a pipe holds it in memory.
        wrap = self.work / 'pipe-wrap'
        wrap.mkdir()
        record = self.work / 'policy-stdin.txt'
        (wrap / 'uv').write_text(f'#!{sys.executable}\n' + r"""
import os, stat, sys
args = sys.argv[1:]
if '-c' in args and 'member, role' in args[args.index('-c') + 1]:
    mode = os.fstat(0).st_mode
    with open(os.environ['U18_STDIN_RECORD'], 'a') as f:
        f.write(('pipe' if stat.S_ISFIFO(mode) else 'file' if stat.S_ISREG(mode) else 'other') + '\n')
os.execv(os.environ['U18_SHIM'], [os.environ['U18_SHIM'], *args])
""")
        (wrap / 'uv').chmod(0o755)
        for shell in ('bash', '/bin/bash'):
            with self.subTest(shell=shell):
                record.write_text('')
                result = self.run_phase('40-iam.sh', shell=shell, ROOT=str(self.work),
                                        PATH=f"{wrap}:{self.env['PATH']}", U18_SHIM=str(self.bin / 'uv'),
                                        U18_STDIN_RECORD=str(record), U18_RESOURCE_POLICIES=self.present_policies())
                self.assertEqual(result.returncode, 0, result.stdout)
                kinds = record.read_text().split()
                self.assertGreater(len(kinds), 12)
                self.assertEqual(set(kinds), {'pipe'})

    def test_phase40_a_policy_read_that_fails_or_cannot_be_read_writes_every_binding(self):
        cases = {
            'secret policy': ({'U18_POLICY_READ_FAIL': 'pmax-google-ads'}, [('secret', 'roles/secretmanager.secretAccessor')] * 2
                       + [('secret', 'roles/secretmanager.secretVersionAdder')]),
            'bucket': ({'U18_POLICY_READ_FAIL': 'gs://test-config-bucket'},
                       [('gs://test-config-bucket', 'roles/storage.objectViewer')]),
            'runtime': ({'U18_POLICY_READ_FAIL': self.RUNTIME},
                        [(self.RUNTIME, 'roles/iam.serviceAccountUser'), (self.RUNTIME, 'roles/iam.serviceAccountTokenCreator')]),
            'looker': ({'U18_POLICY_READ_FAIL': self.LOOKER + '#1'},
                       [(self.LOOKER, 'roles/iam.serviceAccountTokenCreator')] * 2
                       + [(self.LOOKER, 'roles/iam.serviceAccountUser')] * 2),
            'unreadable': ({'U18_RESOURCE_POLICIES': self.present_policies(**{'gs://test-report-bucket': 'not json'})},
                           [('gs://test-report-bucket', 'roles/storage.objectUser')]),
            'malformed': ({'U18_RESOURCE_POLICIES': self.present_policies(**{'pmax-google-ads': json.dumps({'bindings': {'role': 'x'}})})},
                          [('secret', 'roles/secretmanager.secretAccessor')] * 2
                          + [('secret', 'roles/secretmanager.secretVersionAdder')]),
        }
        for name, (values, expected) in cases.items():
            with self.subTest(case=name):
                self.log.unlink(missing_ok=True)
                values.setdefault('U18_RESOURCE_POLICIES', self.present_policies())
                result = self.run_phase('40-iam.sh', ROOT=str(self.work / name), **values)
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertEqual(self.resource_adds(), expected)
                self.assertNotIn('@example.test', result.stdout)

    def test_phase40_reads_the_project_policy_twice_when_no_project_binding_is_written(self):
        runtime, looker, build = (f'serviceAccount:{x}' for x in (self.RUNTIME, self.LOOKER, self.BUILD))
        audit = [{'service': s, 'auditLogConfigs': [{'logType': t} for t in ('ADMIN_READ', 'DATA_READ', 'DATA_WRITE')]}
                 for s in ('bigquery.googleapis.com', 'secretmanager.googleapis.com')]
        bindings = [{'role': 'roles/bigquery.jobUser', 'members': [runtime, looker]},
                    {'role': 'roles/bigquery.readSessionUser', 'members': [runtime]},
                    {'role': 'projects/test-pmax-project/roles/snapshotExpiry', 'members': [self.OPERATOR]},
                    {'role': 'roles/artifactregistry.writer', 'members': [build]},
                    {'role': 'roles/logging.logWriter', 'members': [build]}]
        result = self.run_phase('40-iam.sh', ROOT=str(self.work), U18_RESOURCE_POLICIES=self.present_policies(),
                                U18_PROJECT_POLICY=json.dumps({'etag': 'e', 'bindings': bindings, 'auditConfigs': audit}))
        self.assertEqual(result.returncode, 0, result.stdout)
        adds, reads, sets = self.project_writes()
        self.assertEqual((len(adds), len(reads), len(sets)), (0, 2, 0))

    def test_handover_documents_conditional_revocation(self):
        doc = (root / 'deploy/iam.md').read_text()
        self.assertIn('gcloud iam service-accounts remove-iam-policy-binding', doc)
        self.assertIn('--condition="expression=request.time < timestamp(', doc)
        self.assertIn('looker-iam-<config-sha256-prefix>.json', doc)
        self.assertIn('audit_log', doc)

    def test_existing_conditional_bindings_counted(self):
        result = self.run_phase('40-iam.sh', ROOT=str(self.work))
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('Existing conditional operator bindings: 2', result.stdout)
        calls = self.calls()
        get = next(i for i, call in enumerate(calls) if call['args'][:3] == ['iam', 'service-accounts', 'get-iam-policy'])
        add = next(i for i, call in enumerate(calls) if any(arg.startswith('--condition=expression') for arg in call['args']))
        self.assertLess(get, add)

    def test_iam_failure_is_redacted(self):
        result = self.run_phase('40-iam.sh', U18_FAULT='iam_failure', ROOT=str(self.work))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('IAM action failed', result.stdout)
        self.assertNotIn('@', result.stdout)

    def test_host_independent_docker_presence(self):
        # This executable proves presence only; preflight must never run it.
        self.assertTrue((self.bin / 'docker').is_file())
        result = subprocess.run([str(self.bin / 'docker'), 'version'], env=self.env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 97)
        result = self.run_phase('00-preflight.sh', PLAN='1', CONFIG_LOCAL=str(self.work / 'validated.yaml'))
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_runtime_token_mint_never_opens_token_file(self):
        # A directory at the old path makes the previous redirection fail.
        (Path(self.env['WORK_DIR']) / 'runtime-token-probe').mkdir()
        # Exercise the real token block independently from the later twin
        # and anchor prerequisites, covered in test_deploy_rehearsal.sh.
        source = (root / 'deploy/phases/88-rehearsal.sh').read_text()
        start = source.index('if [[ "$PLAN" -eq 1 ]]; then\n  print_command gcloud auth')
        end = source.index('run_cmd gcloud run jobs execute', start)
        token_phase = self.work / 'runtime-token-phase.sh'
        token_phase.write_text(source[start:end])
        result = self.run_phase(str(token_phase), ROOT=str(self.work))
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertNotIn('TEST_TOKEN_NEVER_PERSIST', result.stdout)
        for path in self.work.glob('deployments/**/*.json'):
            self.assertNotIn('TEST_TOKEN_NEVER_PERSIST', path.read_text())
        result = self.run_phase(str(token_phase), ROOT=str(self.work), U18_FAULT='token_empty')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('runtime impersonation returned no token', result.stdout)

    def project_writes(self):
        calls = self.calls()
        adds = [(i, c['args']) for i, c in enumerate(calls) if c['args'][:2] == ['projects', 'add-iam-policy-binding']]
        reads = [i for i, c in enumerate(calls) if c['args'][:2] == ['projects', 'get-iam-policy']]
        sets = [i for i, c in enumerate(calls) if c['args'][:2] == ['projects', 'set-iam-policy']]
        return adds, reads, sets

    def test_project_iam_writes_only_what_the_live_policy_lacks(self):
        # An unconditional binding already present is not written again;
        # a conditional one with the same role and member does not count.
        runtime = 'serviceAccount:pmax-runtime@test-pmax-project.iam.gserviceaccount.com'
        audit = [{'service': s, 'auditLogConfigs': [{'logType': t} for t in ('ADMIN_READ', 'DATA_READ', 'DATA_WRITE')]}
                 for s in ('bigquery.googleapis.com', 'secretmanager.googleapis.com')]
        policy = {'version': 3, 'etag': 'test', 'bindings': [
            {'role': 'roles/bigquery.jobUser', 'members': [runtime]},
            {'role': 'roles/bigquery.readSessionUser', 'members': [runtime],
             'condition': {'title': 'window', 'expression': 'request.time < timestamp("2099-01-01T00:00:00Z")'}}],
            'auditConfigs': audit}
        result = self.run_phase('40-iam.sh', ROOT=str(self.work), U18_PROJECT_POLICY=json.dumps(policy))
        self.assertEqual(result.returncode, 0, result.stdout)
        adds, reads, sets = self.project_writes()
        written = [(next(a for a in args if a.startswith('--member=')), next(a for a in args if a.startswith('--role=')))
                   for _, args in adds]
        self.assertNotIn(('--member=' + runtime, '--role=roles/bigquery.jobUser'), written)
        self.assertIn(('--member=' + runtime, '--role=roles/bigquery.readSessionUser'), written)
        self.assertEqual(len(written), 5)
        self.assertIn('project binding present, not written: roles/bigquery.jobUser', result.stdout)
        # Audit logging already complete: the policy is re-read after the
        # binding writes and not written back.
        self.assertEqual(sets, [])
        self.assertIn('audit logging already configured; project policy not written', result.stdout)
        self.assertEqual(len(reads), 2)
        self.assertGreater(reads[1], max(i for i, _ in adds))

    def test_project_iam_missing_audit_setting_is_written_after_a_fresh_read(self):
        result = self.run_phase('40-iam.sh', ROOT=str(self.work))
        self.assertEqual(result.returncode, 0, result.stdout)
        adds, reads, sets = self.project_writes()
        self.assertEqual(len(adds), 6)
        self.assertEqual(len(sets), 1)
        self.assertTrue(any(max(i for i, _ in adds) < read < sets[0] for read in reads))

    def test_project_iam_failed_or_malformed_read_writes_every_binding(self):
        # A failed or malformed read never counts as "already present".
        malformed = {
            'bindings not a list': '{"etag":"test","bindings": {"role": "roles/bigquery.jobUser"}}',
            'empty object': '{}',
            'no etag': '{"version":3,"bindings":[{"role":"roles/viewer","members":["user:editor@example.test"]}]}',
            'empty etag': '{"etag":"","bindings":[]}',
            'auditConfigs not a list': '{"etag":"test","bindings":[],"auditConfigs":{"service":"bigquery.googleapis.com"}}',
            'members not a list': '{"etag":"test","bindings":[{"role":"roles/bigquery.jobUser","members":"user:x@example.test"}]}',
        }
        for case, values in (('failed', {'U18_FAULT': 'policy_read_fail_once'}),
                             *((name, {'U18_PROJECT_POLICY': body}) for name, body in malformed.items())):
            with self.subTest(case=case):
                self.log.write_text('')
                result = self.run_phase('40-iam.sh', ROOT=str(self.work), **values)
                adds, reads, sets = self.project_writes()
                self.assertEqual(len(adds), 6, result.stdout)
                if case == 'failed':
                    self.assertEqual(result.returncode, 0, result.stdout)
                    self.assertIn('project IAM policy read failed; every project binding is written', result.stdout)
                    self.assertEqual(len(sets), 1)
                else:
                    # The audit block's own read refuses the malformed policy.
                    self.assertNotEqual(result.returncode, 0, result.stdout)
                    self.assertIn('audit logging policy update failed', result.stdout)
                    self.assertEqual(sets, [])

    def test_project_iam_failed_audit_read_stops_before_the_write(self):
        # The audit block runs under "|| die", where set -e is off: a failed
        # read must still stop it before set-iam-policy.
        result = self.run_phase('40-iam.sh', ROOT=str(self.work), U18_FAULT='audit_read_fail')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('audit logging policy update failed', result.stdout)
        self.assertEqual(self.project_writes()[2], [])

    def test_failed_member_list_read_stops_before_skipping_grants(self):
        # A failed list read stops the phase instead of granting nothing.
        result = self.run_phase('40-iam.sh', ROOT=str(self.work), U18_FAULT='member_list_fail')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('could not read looker_service_agents from the validated config', result.stdout)
        self.assertFalse(any(c['args'][:3] == ['iam', 'service-accounts', 'add-iam-policy-binding']
                             for c in self.calls()), self.calls())

    def test_secret_alert_excludes_the_operator_member(self):
        # The excluded address is the member that holds the operator grant.
        result = self.run_phase('40-iam.sh', ROOT=str(self.work), PMAX_OPERATOR_MEMBER='user:other-operator@example.test')
        self.assertEqual(result.returncode, 0, result.stdout)
        metric = [c['args'] for c in self.calls()
                  if c['args'][:3] in (['logging', 'metrics', 'create'], ['logging', 'metrics', 'update'])]
        filters = [a for a in metric[0] if a.startswith('--log-filter=')]
        self.assertTrue(filters[0].endswith('NOT protoPayload.authenticationInfo.principalEmail="other-operator@example.test"'))
        self.log.write_text('')
        result = self.run_phase('40-iam.sh', ROOT=str(self.work), PMAX_OPERATOR_MEMBER='group:operators@example.test')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('PMAX_OPERATOR_MEMBER must be a user: or serviceAccount: principal', result.stdout)
        self.assertFalse(any(c['command'] == 'gcloud' for c in self.calls()), self.calls())

    def test_secret_alert_scoped_by_project_number_on_audited_resource(self):
        # The metric matches only the pack secret's versions,
        # named by project number; the policy watches the audited_resource series.
        result = self.run_phase('40-iam.sh', ROOT=str(self.work))
        self.assertEqual(result.returncode, 0, result.stdout)
        metric = [c['args'] for c in self.calls()
                  if c['args'][:3] in (['logging', 'metrics', 'create'], ['logging', 'metrics', 'update'])]
        self.assertEqual(len(metric), 1, metric)
        filters = [a[len('--log-filter='):] for a in metric[0] if a.startswith('--log-filter=')]
        self.assertEqual(filters, [
            'protoPayload.serviceName="secretmanager.googleapis.com" AND '
            'protoPayload.methodName="google.cloud.secretmanager.v1.SecretManagerService.AccessSecretVersion" AND '
            'protoPayload.resourceName=~"^projects/123456789012/secrets/pmax-google-ads/versions/[^/]+$" AND '
            'NOT protoPayload.authenticationInfo.principalEmail="pmax-runtime@test-pmax-project.iam.gserviceaccount.com" AND '
            'NOT protoPayload.authenticationInfo.principalEmail="operator@example.test"'])
        groups = [c['args'][:3] for c in self.calls() if 'policies' in c['args'][:3]]
        self.assertEqual(groups, [['monitoring', 'policies', 'list'], ['monitoring', 'policies', 'create']])
        self.assertFalse(any(c['args'][:1] == ['alpha'] for c in self.calls()))
        policy = json.loads((Path(self.env['WORK_DIR']) / 'secret-access-alert.json').read_text())
        # Two conditions under OR until the drill shows which resource type carries
        # the series: same metric and trigger, audited_resource first.
        self.assertEqual(policy['combiner'], 'OR')
        conditions = [c['conditionThreshold'] for c in policy['conditions']]
        metric_type = 'metric.type="logging.googleapis.com/user/pmax_unexpected_secret_access"'
        self.assertEqual([c['filter'] for c in conditions], [
            'resource.type="audited_resource" AND ' + metric_type,
            'resource.type="global" AND ' + metric_type])
        for condition in conditions:
            self.assertEqual(condition['comparison'], 'COMPARISON_GT')
            self.assertEqual(condition['thresholdValue'], 0)
            self.assertEqual(condition['duration'], '0s')
            self.assertEqual(condition['aggregations'], [{'alignmentPeriod': '300s', 'perSeriesAligner': 'ALIGN_DELTA'}])
            self.assertNotIn('evaluationMissingData', condition)
        self.assertEqual(policy['alertStrategy'], {'autoClose': '1800s'})

    def test_secret_alert_refuses_unusable_project_number_or_secret_name(self):
        for values in ({'PROJECT_NUMBER': ''}, {'PROJECT_NUMBER': '12a'},
                       {'SECRET_NAME': 'pmax.google'}, {'SECRET_NAME': 'a$b'},
                       {'SECRET_NAME': 'pmax-gé'},
                       {'OPERATOR_IDENTITY': 'operator@example.test" OR "x'},
                       {'OPERATOR_IDENTITY': "operator@example.test'"},
                       {'OPERATOR_IDENTITY': 'operator@example.test x'},
                       {'OPERATOR_IDENTITY': 'operator@example.test\\'},
                       {'OPERATOR_IDENTITY': 'operator@example.test\x01'},
                       {'PMAX_OPERATOR_MEMBER': 'user:operator@example.test" OR "x'},
                       {'PMAX_OPERATOR_MEMBER': 'serviceAccount:'}):
            with self.subTest(values=values):
                self.log.write_text('')
                result = self.run_phase('40-iam.sh', PLAN='1', **values)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertTrue(any(reason in result.stdout for reason in (
                    'numeric project id', 'secret name must contain',
                    'operator member is empty or contains')), result.stdout)
                self.assertNotIn('logging metrics create', result.stdout)

    def test_quota_alert_auto_closes_through_ga_group(self):
        result = self.run_phase('45-wif.sh', PLAN='1')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('PLAN  gcloud monitoring policies create', result.stdout)
        self.assertNotIn('alpha monitoring', result.stdout)
        policy = json.loads((Path(self.env['WORK_DIR']) / 'ci-quota-alert.json').read_text())
        condition = policy['conditions'][0]['conditionThreshold']
        self.assertEqual(policy['alertStrategy'], {'autoClose': '1800s'})
        self.assertEqual(condition['duration'], '0s')
        self.assertNotIn('evaluationMissingData', condition)

    def test_quota_policy_is_renamed_in_place_never_duplicated(self):
        # The policy watches the project-wide quota, so it carries the quota's
        # name; a policy still named for CI is updated in place, not recreated.
        values = {'PLAN': '0', 'PMAX_CI_DAILY_QUERY_QUOTA_MIB': '51200'}
        renamed = self.run_phase('45-wif.sh', U18_FAULT='quota_policy_old_name', **values)
        self.assertEqual(renamed.returncode, 0, renamed.stdout)
        calls = [c['args'] for c in self.calls()]
        self.assertFalse(any(c[:3] == ['monitoring', 'policies', 'create'] for c in calls), calls)
        updates = [c for c in calls if c[:3] == ['monitoring', 'policies', 'update']]
        self.assertEqual([c[3] for c in updates], ['projects/test-pmax-project/alertPolicies/old-quota'])
        policy = json.loads((Path(self.env['WORK_DIR']) / 'ci-quota-alert.json').read_text())
        self.assertEqual(policy['displayName'], 'pMax pack BigQuery daily query quota exhausted')
        self.assertFalse(any('workload-identity' in ' '.join(c) or 'add-iam-policy-binding' in c
                             for c in calls), calls)
        self.log.write_text('')
        fresh = self.run_phase('45-wif.sh', **values)
        self.assertEqual(fresh.returncode, 0, fresh.stdout)
        creates = [c['args'] for c in self.calls() if c['args'][:3] == ['monitoring', 'policies', 'create']]
        self.assertEqual(len(creates), 1)

    def test_cli_shims_reject_bad_flags(self):
        for command, args, flag in (
            ('bq', ['head', '--max_rowz=1', 'test-pmax-project:pmax_raw.probe_table'], '--max_rowz=1'),
            ('gcloud', ['projects', 'get-ancestors', 'test-pmax-project', '--formatt=value(type)'], '--formatt=value(type)'),
        ):
            with self.subTest(command=command):
                result = subprocess.run([str(self.bin / command), *args], env=self.env, capture_output=True, text=True)
                self.assertEqual(result.returncode, 2)
                self.assertIn(flag, result.stderr)


sys.path.insert(0, str(Path(sys.argv[1]) / 'deploy/tests'))
from parallel_cases import run_suite
# A shard names its cases in one value; by hand the value is one name as it is,
# so a name with a space in it, or an option, finds no case and fails.
chosen = os.environ.get('U18_CASE', '')
if os.environ.get('PMAX_TEST_SHARD_RESULT'):
    run_suite('u18', shlex.split(chosen))
run_suite('u18', [chosen] if chosen else [])
PY_U18
[[ "${U18_TESTS_ONLY:-0}" != 1 ]] || exit 0

: >"$TMP/prompt-env.log"
PATH="$TMP/bin:$PATH" \
FAKE_GCLOUD_LOG="$TMP/gcloud.log" \
FAKE_BQ_LOG="$TMP/bq.log" \
FAKE_DOCKER_LOG="$TMP/docker.log" \
FAKE_CONFIG="$TMP/config.yaml" \
FAKE_PROMPT_LOG="$TMP/prompt-env.log" \
  env -u CLOUDSDK_CORE_DISABLE_PROMPTS "$DEPLOY" \
    --project test-pmax-project \
    --region europe-west1 \
    --config-uri gs://test-config-bucket/test.yaml \
    --config-file "$TMP/config.yaml" \
    --credential-file "$TMP/credential.yaml" \
    --plan >"$TMP/plan.out"
# Every cloud call of the ladder runs with prompts disabled.
[[ -s "$TMP/prompt-env.log" ]] || fail "plan made no cloud call to check for prompts"
if grep -vxq 1 "$TMP/prompt-env.log"; then
  fail "a ladder cloud call ran without CLOUDSDK_CORE_DISABLE_PROMPTS=1"
fi

# These commands must be emitted by both phases, with their invocation reason.
assert_contains "$TMP/plan.out" 'PLAN  env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT=pmax-looker@'
for mode in precheck full; do
  grep -E "^PLAN  env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT=pmax-looker@.*--request_reason=pmax-looker-$mode-.*head --max_rows=1" \
    "$TMP/plan.out" >/dev/null || fail "missing impersonated $mode positive control in plan"
done
assert_contains "$TMP/plan.out" "Config source: local first-deploy file"
assert_contains "$TMP/plan.out" "gcloud storage cp"
assert_contains "$TMP/plan.out" "gs://test-config-bucket/test.yaml"
assert_contains "$TMP/plan.out" \
  "PLAN  require the signed review to hold the seven fields above"
for field in run_id image_digest report_uri parity_run_id reviewer reviewed_at decision; do
  assert_contains "$TMP/plan.out" "review expected $field: "
done
tr -d '\\' <"$TMP/plan.out" >"$TMP/plan-words.out"
assert_contains "$TMP/plan-words.out" "WHERE run_id = @run_id AND event = 'EXITED'"

expected_specs=(
  "00-preflight|agent-safe"
  "10-apis|human-run"
  "20-datasets-buckets|agent-safe"
  "25-dry-run|agent-safe"
  "30-secret|agent-safe"
  "40-iam|human-run"
  "45-wif|human-run"
  "50-build-deploy|agent-safe"
  "55-invoker|human-run"
  "60-scheduler|agent-safe"
  "65-config|agent-safe"
  "68-migration|human-run"
  "70-first-run|agent-safe"
  "75-lease-drill|agent-safe"
  "80-parity|agent-safe"
  "90-alert|agent-safe"
  "88-rehearsal|agent-safe"
  "85-review|human-run"
  "89-retention|human-run"
  "95-resume|human-run"
)
previous=0
for spec in "${expected_specs[@]}"; do
  phase="${spec%%|*}"
  owner="${spec##*|}"
  line="$(grep -nF "PHASE $phase [$owner]" "$TMP/plan.out" | cut -d: -f1)"
  [[ -n "$line" ]] || fail "plan omitted exact owner mapping $spec"
  (( line > previous )) || fail "phase order is wrong at $phase"
  previous="$line"
done
# The Google Ads API must be on in the project that owns the pack's OAuth client.
grep -Eq '^PLAN  gcloud services enable .*googleads\.googleapis\.com' "$TMP/plan.out" || \
  fail "phase 10 must enable the Google Ads API (googleads.googleapis.com)"
if grep -Fq 'plan-output-canary-must-never-appear' "$TMP/plan.out"; then
  fail "plan leaked credential contents"
fi

while IFS= read -r call; do
  case "$call" in
    projects\ describe\ *|projects\ get-ancestors\ *|billing\ projects\ describe\ *|auth\ list\ *|resource-manager\ org-policies\ describe\ *|run\ jobs\ describe\ *|run\ jobs\ list\ *|services\ list\ --enabled\ *)
      ;;
    *) fail "--plan executed a mutating or unexpected gcloud leaf: $call" ;;
  esac
done <"$TMP/gcloud.log"
[[ ! -s "$TMP/bq.log" ]] || fail "--plan executed bq instead of printing it"
[[ ! -s "$TMP/docker.log" ]] || fail "--plan executed docker instead of printing it"

# Scheduler retry flags, bucket rules and alert renotify as the plan prints them.
# Phase 60 creates the job with zero retry attempts; phase 95 sets the retries
# after phase 90's missed-night policy, its own idle check and its release
# proof step, and before the resume. Every retry value is stated.
retry_flags='--attempt-deadline=60s --max-retry-attempts=3 --min-backoff=15s --max-backoff=60s --max-doublings=5 --max-retry-duration=0s --quiet'
grep -F 'PLAN  gcloud scheduler jobs create http pmax-pack-daily ' "$TMP/plan.out" | \
  grep -Fq -- '--max-retry-attempts=0 --quiet' || fail "plan Scheduler create does not state zero retry attempts"
if grep -F 'PLAN  gcloud scheduler jobs create http pmax-pack-daily ' "$TMP/plan.out" | grep -Fq -- '--max-retry-attempts=3'; then
  fail "plan Scheduler create carries the retries before the missed-night policy exists"
fi
missed_policy_line="$(grep -n "^PLAN  gcloud monitoring policies create .*missed-run-alert\.json" "$TMP/plan.out" | cut -d: -f1)"
retry_line="$(grep -nF 'PLAN  gcloud scheduler jobs update http pmax-pack-daily --project=test-pmax-project --location=europe-west1 '"$retry_flags" \
  "$TMP/plan.out" | cut -d: -f1)"
resume_line="$(grep -n '^PLAN  gcloud scheduler jobs resume pmax-pack-daily ' "$TMP/plan.out" | cut -d: -f1)"
[[ -n "$missed_policy_line" && -n "$retry_line" && -n "$resume_line" && \
   "$missed_policy_line" -lt "$retry_line" && "$retry_line" -lt "$resume_line" ]] || \
  fail "plan must set the Scheduler retries after the missed-night policy and before the resume ($missed_policy_line, $retry_line, $resume_line)"
phase95_line="$(grep -nF 'PHASE 95-resume [human-run]' "$TMP/plan.out" | cut -d: -f1)"
idle95_line="$(grep -nF 'PLAN  95-resume refuses unless PAUSED, no live lease, and every execution has a completion time' \
  "$TMP/plan.out" | cut -d: -f1)"
proof95_line="$(grep -nF 'release proof not applicable: no previous image' "$TMP/plan.out" | tail -n 1 | cut -d: -f1)"
[[ -n "$phase95_line" && -n "$idle95_line" && -n "$proof95_line" && "$phase95_line" -lt "$idle95_line" && \
   "$idle95_line" -lt "$proof95_line" && "$proof95_line" -lt "$retry_line" ]] || \
  fail "phase 95 must run its idle check and its release proof step before the Scheduler retries ($phase95_line, $idle95_line, $proof95_line, $retry_line)"
[[ "$(grep -c -- '--max-retry-attempts=3' "$TMP/plan.out")" -eq 1 ]] || \
  fail "plan sets the Scheduler retries more than once"
if grep -Fq -- '--attempt-deadline=30m' "$TMP/plan.out"; then
  fail "plan still carries the 30-minute attempt deadline"
fi
grep -E '^PLAN  gcloud storage buckets update gs://test-pmax-project_cloudbuild --project=test-pmax-project --public-access-prevention --quiet' \
  "$TMP/plan.out" >/dev/null || fail "plan lacks public access prevention on the build bucket"
# The build-bucket delete rule: the plan prints its command and, on the next
# line, that it runs only under the operator's 20-build-lifecycle entry.
build_rule_line="$(grep -nE '^PLAN  gcloud storage buckets update gs://test-pmax-project_cloudbuild .*--lifecycle-file=.*/deploy/lifecycle-cloudbuild\.json --quiet' \
  "$TMP/plan.out" | cut -d: -f1)"
[[ -n "$build_rule_line" ]] || fail "plan lacks the build-bucket lifecycle command"
[[ "$(sed -n "$((build_rule_line + 1))p" "$TMP/plan.out")" == \
  'PLAN  the build-bucket delete rule above runs only when PMAX_CONFIRMED_PHASES lists 20-build-lifecycle' ]] || \
  fail "plan does not say that the build-bucket rule needs the 20-build-lifecycle entry"
grep -E '^PLAN  gcloud storage buckets update gs://test-report-bucket .*--lifecycle-file=.*/deploy/lifecycle\.json --public-access-prevention' \
  "$TMP/plan.out" >/dev/null || fail "plan changed the report bucket lifecycle"
grep -E '^PLAN  gcloud run jobs deploy pmax-pack-daily .* --clear-volume-mounts --clear-volumes --set-secrets=' "$TMP/plan.out" >/dev/null || \
  fail "plan deploy lacks --clear-volume-mounts --clear-volumes"
grep -E '^PLAN  gcloud run jobs describe pmax-pack-daily .*--format=json --quiet' "$TMP/plan.out" >/dev/null || \
  fail "plan lacks the post-deploy job read-back"
assert_contains "$TMP/plan.out" 'PLAN  gcloud logging metrics create pmax_daily_run_success'
assert_contains "$TMP/plan.out" \
  'PLAN  missed-run policy condition: absent_over_time({"__name__"="logging.googleapis.com/user/pmax_daily_run_success","monitored_resource"="cloud_run_job","job_name"="pmax-pack-daily","location"="europe-west1"}[25h])'
[[ "$(grep -c '^PLAN  gcloud monitoring policies create ' "$TMP/plan.out")" -eq 4 ]] || \
  fail "plan must create the secret, quota, failed-job and missed-run policies through the GA group"
if grep -Fq 'alpha monitoring' "$TMP/plan.out"; then
  fail "plan still uses gcloud alpha monitoring"
fi

# Zero retry attempts on the live update and create paths of phase 60.
for scheduler_case in update create; do
  : >"$TMP/scheduler-$scheduler_case.log"
  missing=0
  [[ "$scheduler_case" == update ]] || missing=1
  PATH="$TMP/bin:$PATH" FAKE_GCLOUD_LOG="$TMP/scheduler-$scheduler_case.log" \
  FAKE_SCHEDULER_MISSING="$missing" PLAN=0 PROJECT=test-pmax-project REGION=europe-west1 \
  ACCOUNT_TIMEZONE=Europe/Berlin INVOKER_SA=pmax-invoker@test-pmax-project.iam.gserviceaccount.com \
    run_phase "$PHASES/60-scheduler.sh" plain execute none none
  grep -F "scheduler jobs $scheduler_case http pmax-pack-daily " "$TMP/scheduler-$scheduler_case.log" | \
    grep -Fq -- '--max-retry-attempts=0 --quiet' || fail "Scheduler $scheduler_case does not state zero retry attempts"
  if grep -Fq -- '--max-retry-attempts=3' "$TMP/scheduler-$scheduler_case.log"; then
    fail "Scheduler $scheduler_case set the retries before the missed-night policy exists"
  fi
  other=create
  [[ "$scheduler_case" == update ]] || other=update
  if grep -Fq "scheduler jobs $other http" "$TMP/scheduler-$scheduler_case.log"; then
    fail "Scheduler $scheduler_case path also ran $other"
  fi
  assert_contains "$TMP/scheduler-$scheduler_case.log" "scheduler jobs pause pmax-pack-daily"
done

# The source/ expiry rule on a live first deploy: the build bucket does not exist yet, so phase 20
# creates it and applies public access prevention. The delete rule deletes archives, so it runs
# only when the operator's PMAX_CONFIRMED_PHASES lists 20-build-lifecycle; without that entry (the
# phase name 20-datasets-buckets is not it) the phase prints what it left out and goes on.
for lifecycle_case in unconfirmed phase-name confirmed; do
  case "$lifecycle_case" in
    unconfirmed) lifecycle_entries="10-apis,40-iam" ;;
    phase-name) lifecycle_entries="20-datasets-buckets" ;;
    confirmed) lifecycle_entries="10-apis,20-build-lifecycle" ;;
  esac
  : >"$TMP/first-buckets-$lifecycle_case.log"
  : >"$TMP/first-buckets-bq.log"
  PATH="$TMP/bin:$PATH" FAKE_GCLOUD_LOG="$TMP/first-buckets-$lifecycle_case.log" FAKE_BQ_LOG="$TMP/first-buckets-bq.log" \
  FAKE_MISSING_BUCKETS="gs://test-pmax-project_cloudbuild gs://test-report-bucket gs://test-config-bucket" \
  PLAN=0 PROJECT=test-pmax-project REPORT_BUCKET=test-report-bucket CONFIG_BUCKET=test-config-bucket \
  DATASET_VERIFY=pmax_marts_verify PMAX_CONFIRMED_PHASES="$lifecycle_entries" \
    run_phase "$PHASES/20-datasets-buckets.sh" plain execute none none >"$TMP/first-buckets-$lifecycle_case.out" || \
    fail "phase 20 stopped without the build-bucket confirmation ($lifecycle_case)"
  log="$TMP/first-buckets-$lifecycle_case.log"
  build_create="$(grep -n '^storage buckets create gs://test-pmax-project_cloudbuild ' "$log" | cut -d: -f1)"
  build_guard="$(grep -n '^storage buckets update gs://test-pmax-project_cloudbuild --project=test-pmax-project --public-access-prevention --quiet$' "$log" | cut -d: -f1)"
  [[ -n "$build_create" && -n "$build_guard" && "$build_guard" -gt "$build_create" ]] || \
    fail "first deploy must create the build bucket, then apply public access prevention ($lifecycle_case)"
  grep -Eq '^storage buckets update gs://test-report-bucket .*--lifecycle-file=.*/deploy/lifecycle\.json --public-access-prevention' \
    "$log" || fail "first deploy changed the report bucket lifecycle ($lifecycle_case)"
  build_rule="$(grep -n '^storage buckets update gs://test-pmax-project_cloudbuild .*--lifecycle-file=.*/deploy/lifecycle-cloudbuild\.json --quiet$' "$log" | cut -d: -f1 || true)"
  if [[ "$lifecycle_case" == confirmed ]]; then
    [[ -n "$build_rule" && "$build_rule" -gt "$build_create" ]] || \
      fail "the 20-build-lifecycle entry did not switch on the build-bucket rule after the create"
    [[ "$(grep -c 'lifecycle-cloudbuild\.json' "$log")" -eq 1 ]] || \
      fail "the build-bucket rule must reach the build bucket only"
    if grep -Fq 'left out the 30-day delete rule' "$TMP/first-buckets-$lifecycle_case.out"; then
      fail "a confirmed build-bucket rule was reported as left out"
    fi
  else
    if grep -Fq 'lifecycle-cloudbuild.json' "$log"; then
      fail "the build-bucket rule ran without the 20-build-lifecycle entry ($lifecycle_case)"
    fi
    assert_contains "$TMP/first-buckets-$lifecycle_case.out" \
      'phase 20: left out the 30-day delete rule for source/ in gs://test-pmax-project_cloudbuild: gcloud storage buckets update gs://test-pmax-project_cloudbuild --project=test-pmax-project --lifecycle-file='
    assert_contains "$TMP/first-buckets-$lifecycle_case.out" \
      'phase 20: to switch it on, the operator lists 20-build-lifecycle in PMAX_CONFIRMED_PHASES'
  fi
done

# Bucket rule and alert renotify file contracts: one 30-day delete rule on source/ only for the build
# bucket, the report bucket rules untouched, and autoClose on the failed-job policy.
uv run python - "$ROOT/deploy" <<'PY_AUDIT_FILES'
import json
import sys
from pathlib import Path

deploy = Path(sys.argv[1])
build = json.loads((deploy / "lifecycle-cloudbuild.json").read_text())
assert build == {"rule": [{"action": {"type": "Delete"},
                           "condition": {"age": 30, "matchesPrefix": ["source/"]}}]}, build
report = json.loads((deploy / "lifecycle.json").read_text())
assert [(r["action"]["type"], r["condition"]["age"], r["condition"]["matchesPrefix"]) for r in report["rule"]] == [
    ("Delete", 180, ["reports/"]), ("Delete", 180, ["run-logs/"]), ("Delete", 7, ["tmp/"])], report
assert "observations/" not in json.dumps(report)
policy = json.loads((deploy / "alert-policy.json").read_text())
assert policy["alertStrategy"] == {"autoClose": "1800s"}, policy
condition = policy["conditions"][0]["conditionThreshold"]
assert condition["duration"] == "0s" and "evaluationMissingData" not in condition, condition
PY_AUDIT_FILES

# Refusals of deploy.sh, one row each. Columns, separated by "|":
# name | fake settings (KEY=VALUE, space-separated; @CFG is the fixture config,
# @MISMATCH the project-mismatch copy) | deploy.sh options after the common
# ones (@CFG as above) | messages the output must hold (";" separated) |
# text the gcloud log must not hold ("*" means no gcloud call at all).
sed 's/project: test-pmax-project/project: another-project/' \
  "$TMP/config.yaml" >"$TMP/config-mismatch.yaml"
DEPLOY_REFUSALS=(
  "yes-flag||--config-file @CFG --yes|--yes is not supported|*"
  "job-read-fail|FAKE_CONFIG=@CFG FAKE_CONFIG_OBJECT_EXISTS=1 FAKE_JOB_LIST_FAIL=1|--config-file @CFG --plan|could not list Cloud Run jobs in europe-west1|run jobs describe"
  "fresh-missing|FAKE_CONFIG=@CFG FAKE_CONFIG_OBJECT_EXISTS=1|--plan|first deploy requires --config-file PATH|storage cp"
  "upgrade-missing|FAKE_CONFIG=@CFG FAKE_JOB_EXISTS=1 FAKE_CONFIG_OBJECT_EXISTS=0|--upgrade --plan|upgrade requires the existing GCS config object;404 config object not found|"
  "upgrade-local|FAKE_CONFIG=@CFG FAKE_JOB_EXISTS=1 FAKE_CONFIG_OBJECT_EXISTS=1|--config-file @CFG --upgrade --plan|--config-file is only valid for a first deploy|storage cp"
  "bad-label|FAKE_CONFIG=@CFG FAKE_PROJECT_LABEL=wrong|--config-file @CFG --plan|app=pmax|"
  "bad-config|FAKE_CONFIG=@MISMATCH|--config-file @MISMATCH --plan|deployment.project|"
  "bad-policy|FAKE_CONFIG=@CFG FAKE_KEY_CREATION_POLICY={\"spec\":{\"rules\":[{\"enforce\":false}]}}|--config-file @CFG --plan|disable service-account key creation|"
  "deny-all|FAKE_CONFIG=@CFG FAKE_ALLOWED_DOMAINS_POLICY={\"spec\":{\"rules\":[{\"denyAll\":true}]}}|--config-file @CFG --plan|denies every IAM member|"
)
for refusal in "${DEPLOY_REFUSALS[@]}"; do
  IFS='|' read -r case_name case_env case_args case_messages case_forbidden <<<"$refusal"
  case_env="${case_env//@CFG/$TMP/config.yaml}"
  case_env="${case_env//@MISMATCH/$TMP/config-mismatch.yaml}"
  case_args="${case_args//@CFG/$TMP/config.yaml}"
  case_args="${case_args//@MISMATCH/$TMP/config-mismatch.yaml}"
  read -r -a case_env_list <<<"$case_env"
  read -r -a case_arg_list <<<"$case_args"
  : >"$TMP/$case_name.log"
  if env PATH="$TMP/bin:$PATH" FAKE_GCLOUD_LOG="$TMP/$case_name.log" ${case_env_list[@]+"${case_env_list[@]}"} \
    "$DEPLOY" --project test-pmax-project --region europe-west1 \
      --config-uri gs://test-config-bucket/test.yaml \
      --credential-file "$TMP/credential.yaml" "${case_arg_list[@]}" \
      >"$TMP/$case_name.out" 2>&1; then
    fail "deploy.sh accepted refusal case $case_name"
  fi
  IFS=';' read -r -a case_message_list <<<"$case_messages"
  for message in "${case_message_list[@]}"; do
    assert_contains "$TMP/$case_name.out" "$message"
  done
  if [[ "$case_forbidden" == "*" ]]; then
    [[ ! -s "$TMP/$case_name.log" ]] || fail "refusal case $case_name made a cloud call"
  elif [[ -n "$case_forbidden" ]] && grep -Fq -- "$case_forbidden" "$TMP/$case_name.log"; then
    fail "refusal case $case_name ran '$case_forbidden' before refusing"
  fi
done
# A failed job read stops phase 00 before it chooses a config source.
if grep -Fq 'Config source' "$TMP/job-read-fail.out"; then
  fail "phase 00 chose a config source after a failed job read"
fi
grep -Eq '^run jobs list --project=test-pmax-project --region=europe-west1 --filter=metadata\.name=pmax-pack-daily ' \
  "$TMP/job-read-fail.log" || fail "phase 00 did not read the job through the list leaf"


: >"$TMP/upgrade.log"
# Every launch of an upgrade names the anchor checkout. Phase 00 of its plan checks the checkout against rollback-anchor.txt and
# reads the characterization list, both local, so the plan runs from a root
# of its own that holds those records (deploy.sh takes its root from its own
# path) and names a clean anchor checkout whose HEAD the record names.
upgrade_root="$TMP/upgrade-root"
upgrade_anchor="$TMP/upgrade-anchor"
mkdir -p "$upgrade_root/deployments/test-pmax-project" "$upgrade_anchor/src/pmax_pack"
for entry in "$ROOT"/* "$ROOT"/.[!.]*; do
  case "${entry##*/}" in
    deployments|.git) ;;
    *) ln -s "$entry" "$upgrade_root/${entry##*/}" ;;
  esac
done
cp "$ROOT/src/pmax_pack/config.py" "$upgrade_anchor/src/pmax_pack/config.py"
printf 'steps: []\n' >"$upgrade_anchor/src/pmax_pack/manifest.yaml"
printf '# anchor fixture\n' >"$upgrade_anchor/src/pmax_pack/cli.py"
printf '[project]\nname = "anchor"\n' >"$upgrade_anchor/pyproject.toml"
git -C "$upgrade_anchor" init -q
git -C "$upgrade_anchor" add -A
git -C "$upgrade_anchor" -c user.name=anchor -c user.email=anchor@example.test \
  -c commit.gpgsign=false -c core.hooksPath=/dev/null commit -q -m anchor
printf 'anchor_source_commit=%s\nanchor_digest=%s\n' "$(git -C "$upgrade_anchor" rev-parse HEAD)" \
  "europe-west1-docker.pkg.dev/test-pmax-project/pmax-pack/pmax-pack@sha256:$(printf 'a%.0s' {1..64})" \
  >"$upgrade_root/deployments/test-pmax-project/rollback-anchor.txt"
printf '{}\n' >"$upgrade_root/deployments/test-pmax-project/source-characterization-rows.json"
# The real git reads that checkout, ahead of the harness's git fixture.
mkdir -p "$TMP/upgrade-bin"
ln -s "$(command -v git)" "$TMP/upgrade-bin/git"
PATH="$TMP/upgrade-bin:$TMP/bin:$PATH" FAKE_GCLOUD_LOG="$TMP/upgrade.log" FAKE_BQ_LOG="$TMP/upgrade-bq.log" \
FAKE_CONFIG="$TMP/config.yaml" FAKE_JOB_EXISTS=1 FAKE_CONFIG_OBJECT_EXISTS=1 \
PMAX_ANCHOR_CHECKOUT="$upgrade_anchor" \
  "$upgrade_root/deploy/deploy.sh" --project test-pmax-project --region europe-west1 \
    --config-uri gs://test-config-bucket/test.yaml \
    --credential-file "$TMP/credential.yaml" --upgrade --plan \
    >"$TMP/upgrade-plan.out"
assert_contains "$TMP/upgrade-plan.out" "Config source: GCS upgrade object"
# Phase 00 of an upgrade checks the anchor checkout, and both things
# the release proof needs from the operator, before phase 10 can write. The
# job history read is printed, never run, in a plan.
apis_line="$(grep -n -m1 -F 'PHASE 10-apis' "$TMP/upgrade-plan.out" | cut -d: -f1)"
for needle in 'CHECK  anchor checkout: HEAD is the private source commit rollback-anchor.txt records' \
  'CHECK  source characterization list' \
  'PLAN  env CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= bq --headless=true --project_id=test-pmax-project' \
  'PLAN  printed only, run on the launch: the job history read above'; do
  needle_line="$(grep -n -m1 -F "$needle" "$TMP/upgrade-plan.out" | cut -d: -f1)"
  [[ -n "$needle_line" && -n "$apis_line" && "$needle_line" -lt "$apis_line" ]] || \
    fail "phase 00 of an upgrade plan did not print '$needle' before phase 10"
done
grep -F 'INFORMATION_SCHEMA.JOBS' "$TMP/upgrade-plan.out" | grep -Fq -- '--maximum_bytes_billed=10737418240' || \
  fail "the plan's job history read is not under the job history cap"
[[ ! -s "$TMP/upgrade-bq.log" ]] || fail "--plan executed bq instead of printing it: $(cat "$TMP/upgrade-bq.log")"
# Live-found 2026-08-28: the upgrade branch must read the existing image through the v1 job shape;
# a wrong path returns an empty string and the branch refuses a digest-pinned job.
assert_contains "$TMP/upgrade-plan.out" '--format=value\(spec.template.spec.template.spec.containers\[0\].image\)'
assert_contains "$TMP/upgrade.log" "storage cp gs://test-config-bucket/test.yaml"
# Every gcloud and bq command both routes print matches the installed CLI
# tree, and every printed query parses as BigQuery SQL.
[[ -z "${PMAX_TEST_PLAN_DUMP:-}" ]] || cp "$TMP/plan.out" "$TMP/upgrade-plan.out" "$PMAX_TEST_PLAN_DUMP/"
# Phase 80's label reads reach stdout with every other phase's plan lines, so
# the lint below checks them too.
for plan_file in "$TMP/plan.out" "$TMP/upgrade-plan.out"; do
  assert_contains "$plan_file" "PLAN  gcloud run jobs describe pmax-pack-daily --project=test-pmax-project --region=europe-west1 '--format=json(metadata.labels)' --quiet"
done
(cd "$ROOT" && uv run python scripts/lint_plan_commands.py "$TMP/plan.out" "$TMP/upgrade-plan.out") || \
  fail "the plan prints a command the installed gcloud or bq does not accept"

# bq query prints at most --max_rows rows (100 by default) and drops the rest
# without an error, so the lint refuses a JSON read that can return more rows
# and states no bound. Lines 1 and 2 are unbounded; 3 to 5 are bounded.
cat >"$TMP/row-bound-plan.out" <<'PLANROWS'
PLAN  bq --headless=true --project_id=test-pmax-project --location=EU --format=json query --use_legacy_sql=false --maximum_bytes_billed=10737418240 'SELECT run_id FROM `test-pmax-project.pmax_ops.runs` ORDER BY run_id'
PLAN  bq --headless=true --project_id=test-pmax-project --location=EU --format=json query --use_legacy_sql=false --maximum_bytes_billed=10737418240 'SELECT DISTINCT snapshot_date FROM `test-pmax-project.pmax_ops.runs`'
PLAN  bq --headless=true --project_id=test-pmax-project --location=EU --format=json query --use_legacy_sql=false --max_rows=5000 --maximum_bytes_billed=10737418240 'SELECT run_id FROM `test-pmax-project.pmax_ops.runs`'
PLAN  bq --headless=true --project_id=test-pmax-project --location=EU --format=json query --use_legacy_sql=false --maximum_bytes_billed=10737418240 'SELECT MAX(snapshot_date) AS latest FROM `test-pmax-project.pmax_ops.runs`'
PLAN  bq --headless=true --project_id=test-pmax-project --location=EU --format=json query --use_legacy_sql=false --maximum_bytes_billed=10737418240 'SELECT run_id FROM `test-pmax-project.pmax_ops.runs` LIMIT 100'
PLANROWS
if (cd "$ROOT" && uv run python scripts/lint_plan_commands.py "$TMP/row-bound-plan.out") \
  >"$TMP/row-bound-lint.out" 2>&1; then
  fail "the plan lint accepted a JSON read with no row bound"
fi
row_bound_lines="$(grep -o 'row-bound-plan.out:[0-9]*: bq query: a --format=json read without --max_rows' \
  "$TMP/row-bound-lint.out" | cut -d: -f2 | tr '\n' ' ')"
[[ "$row_bound_lines" == "1 2 " ]] || \
  fail "row-bound lint flagged lines '$row_bound_lines', expected 1 and 2: $(cat "$TMP/row-bound-lint.out")"

# The config still names the ci_scratch pair of a retired CI workflow; the
# ladder neither creates, labels nor checks those datasets.
for plan_file in "$TMP/plan.out" "$TMP/upgrade-plan.out"; do
  assert_contains "$plan_file" "mk --dataset test-pmax-project:pmax_parity_scratch_bq"
  if grep -Fq 'ci_scratch' "$plan_file"; then
    fail "the ladder still touches a ci_scratch dataset: $(grep -F 'ci_scratch' "$plan_file" | head -3)"
  fi
done
grep -Fq 'ci_scratch: pmax_ci_scratch' "$TMP/config.yaml" || \
  fail "the plan fixture config no longer names the ci_scratch pair, so the check above proves nothing"

# The build record phase 50 writes after a build of DIGEST from committed
# build inputs at the product tree the git fixture answers: an upgrade's
# phase 25 deploys no named image without one.
seed_build_record() {
  uv run python - "$1/deployments/test-pmax-project" "$2" "$DEPLOY" <<'PY_BUILD_RECORD'
import ast
import json
from pathlib import Path
import re
import sys

records, digest, driver = sys.argv[1:]
inputs = [*ast.literal_eval(re.search(r"^BUILD_INPUTS = (\(.*?\))$", Path(driver).read_text(), re.M | re.S)[1])]
Path(records).mkdir(parents=True, exist_ok=True)
(Path(records) / f"image-build-sha256-{digest}.json").write_text(json.dumps({
    "image": f"europe-west1-docker.pkg.dev/test-pmax-project/pmax-pack/pmax-pack@sha256:{digest}",
    "product_tree": "d" * 40, "repository_head_commit": "a" * 40, "built_at": "2026-09-18T00:00:00+00:00",
    "clean_inputs": inputs}))
PY_BUILD_RECORD
}

same_digest_root="$TMP/same-digest-root"
same_digest_record="$same_digest_root/deployments/test-pmax-project/previous-image.txt"
mkdir -p "$(dirname "$same_digest_record")"
seed_build_record "$same_digest_root" current
printf '%s\n' 'europe-west1-docker.pkg.dev/test/repo/image@sha256:rollback' \
  >"$same_digest_record"
: >"$TMP/same-digest-gcloud.log"
: >"$TMP/same-digest-bq.log"
PATH="$TMP/bin:$PATH" \
FAKE_GCLOUD_LOG="$TMP/same-digest-gcloud.log" \
FAKE_BQ_LOG="$TMP/same-digest-bq.log" \
FAKE_BQ_RESPONSE='[{"row_count":"12","observed_days":"3","latest_observed_day":"2026-09-18"}]' \
FAKE_JOB_EXISTS=1 \
FAKE_JOB_IMAGE=europe-west1-docker.pkg.dev/test-pmax-project/pmax-pack/pmax-pack@sha256:current \
PLAN=0 UPGRADE=1 ROOT="$same_digest_root" \
PROJECT=test-pmax-project REGION=europe-west1 \
DATASET_RAW=pmax_raw DATASET_MARTS=pmax_marts \
CONFIG_LOCAL="$TMP/config.yaml" \
PMAX_IMAGE_REF=europe-west1-docker.pkg.dev/test-pmax-project/pmax-pack/pmax-pack@sha256:current \
PMAX_MIGRATION_REVIEWED=1 \
run_phase "$PHASES/25-dry-run.sh" deploy noop capture none \
  >"$TMP/same-digest.out"
[[ "$(<"$same_digest_record")" == \
  'europe-west1-docker.pkg.dev/test/repo/image@sha256:rollback' ]] || \
  fail "same-digest upgrade rewrote the rollback pointer"
assert_contains "$TMP/same-digest.out" "same-digest redeploy: keeping recorded rollback image"

transition_root="$TMP/transition-root"
transition_record="$transition_root/deployments/test-pmax-project/previous-image.txt"
mkdir -p "$(dirname "$transition_record")"
seed_build_record "$transition_root" next
printf '%s\n' 'europe-west1-docker.pkg.dev/test/repo/image@sha256:rollback' \
  >"$transition_record"
: >"$TMP/transition-gcloud.log"
: >"$TMP/transition-bq.log"
PATH="$TMP/bin:$PATH" \
FAKE_GCLOUD_LOG="$TMP/transition-gcloud.log" \
FAKE_BQ_LOG="$TMP/transition-bq.log" \
FAKE_BQ_RESPONSE='[{"row_count":"12","observed_days":"3","latest_observed_day":"2026-09-18"}]' \
FAKE_JOB_EXISTS=1 \
FAKE_JOB_IMAGE=europe-west1-docker.pkg.dev/test-pmax-project/pmax-pack/pmax-pack@sha256:current \
PLAN=0 UPGRADE=1 ROOT="$transition_root" \
PROJECT=test-pmax-project REGION=europe-west1 \
DATASET_RAW=pmax_raw DATASET_MARTS=pmax_marts \
CONFIG_LOCAL="$TMP/config.yaml" \
PMAX_IMAGE_REF=europe-west1-docker.pkg.dev/test-pmax-project/pmax-pack/pmax-pack@sha256:next \
PMAX_MIGRATION_REVIEWED=1 \
run_phase "$PHASES/25-dry-run.sh" deploy noop capture none \
  >"$TMP/transition.out"
[[ "$(<"$transition_record")" == \
  'europe-west1-docker.pkg.dev/test-pmax-project/pmax-pack/pmax-pack@sha256:current' ]] || \
  fail "real-transition upgrade did not rewrite the rollback pointer"
assert_contains "$TMP/transition.out" \
  "recorded previous immutable image europe-west1-docker.pkg.dev/test-pmax-project/pmax-pack/pmax-pack@sha256:current"

malformed_root="$TMP/malformed-ref-root"
malformed_record="$malformed_root/deployments/test-pmax-project/previous-image.txt"
mkdir -p "$(dirname "$malformed_record")"
printf '%s\n' 'europe-west1-docker.pkg.dev/test/repo/image@sha256:rollback' \
  >"$malformed_record"
cp "$malformed_record" "$TMP/malformed-ref.before"
: >"$TMP/malformed-ref-gcloud.log"
: >"$TMP/malformed-ref-bq.log"
if PATH="$TMP/bin:$PATH" \
  FAKE_GCLOUD_LOG="$TMP/malformed-ref-gcloud.log" \
  FAKE_BQ_LOG="$TMP/malformed-ref-bq.log" \
  FAKE_JOB_EXISTS=1 \
  FAKE_JOB_IMAGE=europe-west1-docker.pkg.dev/test-pmax-project/pmax-pack/pmax-pack@sha256:current \
  PLAN=0 UPGRADE=1 ROOT="$malformed_root" \
  PROJECT=test-pmax-project REGION=europe-west1 \
  DATASET_RAW=pmax_raw DATASET_MARTS=pmax_marts \
  CONFIG_LOCAL="$TMP/config.yaml" \
  PMAX_IMAGE_REF=europe-west1-docker.pkg.dev/test-pmax-project/pmax-pack/pmax-pack:mutable \
  PMAX_MIGRATION_REVIEWED=1 \
  run_phase "$PHASES/25-dry-run.sh" deploy noop capture none \
  >"$TMP/malformed-ref.out" 2>&1; then
  fail "phase 25 accepted a malformed PMAX_IMAGE_REF"
fi
assert_contains "$TMP/malformed-ref.out" \
  "PMAX_IMAGE_REF must be a digest-pinned image in europe-west1-docker.pkg.dev/test-pmax-project/pmax-pack/pmax-pack"
cmp "$TMP/malformed-ref.before" "$malformed_record" || \
  fail "malformed PMAX_IMAGE_REF changed the rollback pointer"


mkdir -p "$TMP/config-record-root"
: >"$TMP/config-phase.log"
PATH="$TMP/bin:$PATH" FAKE_GCLOUD_LOG="$TMP/config-phase.log" FAKE_CONFIG="$TMP/config.yaml" \
FAKE_UPLOADED_CONFIG="$TMP/uploaded-config.yaml" \
PLAN=0 UPGRADE=0 ROOT="$TMP/config-record-root" WORK_DIR="$TMP" \
PROJECT=test-pmax-project REGION=europe-west1 \
CONFIG_LOCAL="$TMP/config.yaml" CONFIG_URI=gs://test-config-bucket/test.yaml \
IMAGE_REF=europe-west1-docker.pkg.dev/test/repo/image@sha256:abc \
SECRET_NAME=pmax-google-ads SECRET_VERSION=7 OAUTH_STATUS=production \
OPERATOR_IDENTITY=operator@example.test \
run_phase "$PHASES/65-config.sh" plain execute capture none
cmp "$TMP/config.yaml" "$TMP/uploaded-config.yaml" || \
  fail "phase 65 did not upload the validated first-deploy config"
# Phase 30 reuses the secret version this record names.
assert_contains "$TMP/config-record-root/deployments/test-pmax-project/deployment.yaml" "sm_resource: pmax-google-ads"
assert_contains "$TMP/config-record-root/deployments/test-pmax-project/deployment.yaml" "sm_version: 7"
assert_contains "$TMP/config-phase.log" "storage cp $TMP/config.yaml gs://test-config-bucket/test.yaml --if-generation-match=0"

# A first deploy that finds an existing config object refuses to replace it.
mkdir -p "$TMP/config-exists-root"
: >"$TMP/config-exists.log"
rm -f "$TMP/uploaded-config-exists.yaml"
if PATH="$TMP/bin:$PATH" FAKE_GCLOUD_LOG="$TMP/config-exists.log" FAKE_CONFIG="$TMP/config.yaml" \
  FAKE_CONFIG_OBJECT_EXISTS=1 FAKE_UPLOADED_CONFIG="$TMP/uploaded-config-exists.yaml" \
  PLAN=0 UPGRADE=0 ROOT="$TMP/config-exists-root" WORK_DIR="$TMP" \
  PROJECT=test-pmax-project REGION=europe-west1 \
  CONFIG_LOCAL="$TMP/config.yaml" CONFIG_URI=gs://test-config-bucket/test.yaml \
  IMAGE_REF=europe-west1-docker.pkg.dev/test/repo/image@sha256:abc \
  SECRET_NAME=pmax-google-ads SECRET_VERSION=7 OAUTH_STATUS=production \
  OPERATOR_IDENTITY=operator@example.test \
  run_phase "$PHASES/65-config.sh" plain execute capture none >"$TMP/config-exists.out" 2>&1; then
  fail "first-deploy phase 65 replaced an existing config object"
fi
assert_contains "$TMP/config-exists.out" "first deploy refused to replace gs://test-config-bucket/test.yaml"
[[ ! -e "$TMP/uploaded-config-exists.yaml" && ! -e "$TMP/config-exists-root/deployments/test-pmax-project/deployment.yaml" ]] || \
  fail "phase 65 wrote config or deployment state after a refused first-deploy upload"

: >"$TMP/config-upgrade-phase.log"
PATH="$TMP/bin:$PATH" FAKE_GCLOUD_LOG="$TMP/config-upgrade-phase.log" FAKE_CONFIG="$TMP/config.yaml" \
PLAN=0 UPGRADE=1 ROOT="$TMP/config-record-root" WORK_DIR="$TMP" \
PROJECT=test-pmax-project REGION=europe-west1 \
CONFIG_LOCAL="$TMP/config.yaml" CONFIG_URI=gs://test-config-bucket/test.yaml \
IMAGE_REF=europe-west1-docker.pkg.dev/test/repo/image@sha256:abc \
SECRET_NAME=pmax-google-ads SECRET_VERSION=7 OAUTH_STATUS=production \
OPERATOR_IDENTITY=operator@example.test \
run_phase "$PHASES/65-config.sh" plain execute capture none
if grep -Fq 'storage cp' "$TMP/config-upgrade-phase.log"; then
  fail "upgrade phase 65 overwrote its recorded config truth"
fi


sed 's/mcc: "2345678901"/mcc: "9999999999"/' \
  "$TMP/config.yaml" >"$TMP/top-mcc.yaml"
PATH="$TMP/bin:$PATH" FAKE_CONFIG="$TMP/top-mcc.yaml" \
  "$DEPLOY" --project test-pmax-project --region europe-west1 \
    --config-uri gs://test-config-bucket/test.yaml \
    --config-file "$TMP/top-mcc.yaml" \
    --credential-file "$TMP/credential.yaml" --plan >"$TMP/top-mcc.out"
assert_contains "$TMP/top-mcc.out" \
  "deployed config accounts list is the only extraction bound"

# Legacy credential cases execute the real continuation helper through Bash startup.
cp "$TMP/ladder-functions.sh" "$TMP/preflight-helpers.sh"
run_preflight_case() {
  local config="$1"
  local failed_account="$2"
  local label="$3"
  : >"$TMP/$label-gcloud.log"
  : >"$TMP/$label-uv.log"
  PATH="$TMP/bin:$PATH" \
  FAKE_GCLOUD_LOG="$TMP/$label-gcloud.log" \
  FAKE_UV_LOG="$TMP/$label-uv.log" \
  FAKE_CONFIG="$config" \
  FAKE_PROBE_FAIL_ACCOUNT="$failed_account" \
  BASH_ENV="$TMP/preflight-helpers.sh" \
  PLAN=0 UPGRADE=0 ROOT="$ROOT" \
  PROJECT=test-pmax-project REGION=europe-west1 \
  CONFIG_FILE="$config" CONFIG_LOCAL="$TMP/$label-config.yaml" \
  CONFIG_URI=gs://test-config-bucket/test.yaml \
  PHASE_STATE="$TMP/$label-state.env" \
  CREDENTIAL_FILE="$TMP/credential.yaml" \
  PMAX_RETENTION_CONFIRMED=91 PMAX_NOTIFICATION_CHANNEL=projects/test-pmax-project/notificationChannels/1 \
  LAUNCH_DAY="$(date -u +%Y-%m-%d)" \
  run_phase "$PHASES/00-preflight.sh" deploy none capture none
}

run_preflight_case "$TMP/top-mcc.yaml" "" top-mcc-probe \
  >"$TMP/top-mcc-probe.out"
assert_contains "$TMP/top-mcc-probe.out" \
  "deployed config accounts list is the only extraction bound"
assert_contains "$TMP/top-mcc-probe-uv.log" \
  "run pmax-pack probe --credential-file $TMP/credential.yaml --account 1234567890"

if run_preflight_case "$TMP/config.yaml" 1234567890 single-account \
  >"$TMP/single-account.out" 2>&1; then
  fail "preflight accepted a credential that could not resolve its allowlisted account"
fi
assert_contains "$TMP/single-account.out" "1234567890"

sed 's/accounts: \["1234567890"\]/accounts: ["1234567890", "3456789012"]/' \
  "$TMP/config.yaml" >"$TMP/config-extra-account.yaml"
if run_preflight_case "$TMP/config-extra-account.yaml" 3456789012 extra-account \
  >"$TMP/extra-account.out" 2>&1; then
  fail "preflight accepted an extra configured account that the credential could not resolve"
fi
assert_contains "$TMP/extra-account.out" "3456789012"
assert_contains "$TMP/extra-account-uv.log" \
  "run pmax-pack probe --credential-file $TMP/credential.yaml --account 3456789012"

# Exercise secret branching as a sourced phase with a fake gcloud.
run_secret_case() {
  local exists="$1"
  local probe_ok="$2"
  local upgrade="${3:-0}"
  local pinned_file="${4:-$TMP/config.yaml}"
  local candidate_file="${5:-$TMP/credential.yaml}"
  local publishing_status="${6-production}"
  : >"$TMP/secret.log"
  PATH="$TMP/bin:$PATH" \
  FAKE_GCLOUD_LOG="$TMP/secret.log" \
  FAKE_CONFIG="$TMP/config.yaml" \
  FAKE_SECRET_EXISTS="$exists" \
  FAKE_PINNED_SECRET_FILE="$pinned_file" \
  FAKE_ADDED_SECRET_FILE="$candidate_file" \
  PREFLIGHT_PROBE_OK="$probe_ok" \
  PROJECT=test-pmax-project \
  CREDENTIAL_FILE="$candidate_file" \
  SECRET_NAME=pmax-google-ads \
  PMAX_OAUTH_PUBLISHING_STATUS="$publishing_status" \
  ACCOUNTS_CSV=1234567890 \
  UPGRADE="$upgrade" \
  PLAN=0 \
  WORK_DIR="$TMP" \
  ROOT="$TMP/product" \
  PHASE_STATE="$TMP/phase-state" \
  run_phase "$PHASES/30-secret.sh" plain execute capture none
}

run_secret_case 1 1
assert_contains "$TMP/secret.log" "secrets describe pmax-google-ads"
assert_contains "$TMP/secret.log" "secrets versions add pmax-google-ads"
if grep -Fq 'secrets create' "$TMP/secret.log"; then
  fail "existing secret incorrectly used create"
fi

run_secret_case 0 1
assert_contains "$TMP/secret.log" "secrets create pmax-google-ads"
assert_contains "$TMP/secret.log" "secrets versions add pmax-google-ads"

if run_secret_case 1 0 >"$TMP/probe-fail.out" 2>&1; then
  fail "secret phase accepted failed candidate probe"
fi
if [[ -s "$TMP/secret.log" ]]; then
  fail "secret phase touched Secret Manager after failed probe"
fi

if run_secret_case 1 1 0 "$TMP/config.yaml" "$TMP/missing-credential.yaml" \
  >"$TMP/missing-credential.out" 2>&1; then
  fail "secret phase accepted a missing operator credential file"
fi
assert_contains "$TMP/missing-credential.out" "operator credential file is missing"
if [[ -s "$TMP/secret.log" ]]; then
  fail "secret phase touched Secret Manager without the operator credential file"
fi

# The documented publishing values: internal is accepted; Testing in any case and
# an empty value are refused before Secret Manager is touched.
run_secret_case 1 1 0 "$TMP/config.yaml" "$TMP/credential.yaml" internal
assert_contains "$TMP/secret.log" "secrets versions add pmax-google-ads"
for publishing_status in testing Testing TESTING ''; do
  if run_secret_case 1 1 0 "$TMP/config.yaml" "$TMP/credential.yaml" "$publishing_status" \
    >"$TMP/oauth-status.out" 2>&1; then
    fail "secret phase accepted OAuth publishing status '$publishing_status'"
  fi
  if [[ -n "$publishing_status" ]]; then
    assert_contains "$TMP/oauth-status.out" "OAuth client publishing status Testing is forbidden"
  else
    assert_contains "$TMP/oauth-status.out" "PMAX_OAUTH_PUBLISHING_STATUS is required"
  fi
  if [[ -s "$TMP/secret.log" ]]; then
    fail "secret phase touched Secret Manager under OAuth publishing status '$publishing_status'"
  fi
done

# A first deploy resumed before phase 65 runs with UPGRADE=1 (the job
# exists) but has no deployment record yet; it takes the first-deploy path.
# Without the pending marker the same state still refuses.
[[ ! -e "$TMP/product/deployments/test-pmax-project/deployment.yaml" ]] || \
  fail "fixture: deployment record exists before the failed-read case"
FIRST_DEPLOY_CONFIG_PENDING=1 run_secret_case 1 1 1 >"$TMP/secret-resume.out" 2>&1 || \
  fail "phase 30 refused a first deploy resumed before phase 65: $(cat "$TMP/secret-resume.out")"
assert_contains "$TMP/secret.log" "secrets versions add pmax-google-ads"
if run_secret_case 1 1 1 >"$TMP/secret-resume-upgrade.out" 2>&1; then
  fail "phase 30 ran an upgrade without the private deployment record"
fi
assert_contains "$TMP/secret-resume-upgrade.out" "upgrade requires the private deployment record"

mkdir -p "$TMP/product/deployments/test-pmax-project"
cat >"$TMP/product/deployments/test-pmax-project/deployment.yaml" <<'YAML'
sm_resource: pmax-google-ads
sm_version: 6
YAML
run_secret_case 1 1 1 "$TMP/credential.yaml"
if grep -Fq 'secrets versions add' "$TMP/secret.log"; then
  fail "unchanged candidate fingerprint added a redundant secret version"
fi
assert_contains "$TMP/secret.log" "secrets versions access 6"

run_secret_case 1 1 1 "$TMP/config.yaml"
assert_contains "$TMP/secret.log" "secrets versions add pmax-google-ads"

# Every decrypted copy is deleted right after its use, after a passing
# probe and after a failing one.
assert_no_secret_copies() {
  [[ -s "$TMP/secret-copies.log" ]] || fail "secret phase made no decrypted copy to check ($1)"
  while IFS= read -r copy; do
    [[ ! -e "$copy" ]] || fail "secret phase left a decrypted copy after $1: ${copy##*/}"
  done <"$TMP/secret-copies.log"
}
: >"$TMP/secret-copies.log"
FAKE_SECRET_COPIES_LOG="$TMP/secret-copies.log" run_secret_case 1 1 1 "$TMP/credential.yaml"
assert_no_secret_copies "a passing probe"
: >"$TMP/secret-copies.log"
if FAKE_SECRET_COPIES_LOG="$TMP/secret-copies.log" FAKE_PROBE_FAIL_ACCOUNT=1234567890 \
  run_secret_case 1 1 1 "$TMP/credential.yaml" >"$TMP/secret-probe-fail.out" 2>&1; then
  fail "secret phase accepted a secret version that failed its probe"
fi
assert_contains "$TMP/secret-probe-fail.out" "secret version 6 failed the credential probe"
assert_no_secret_copies "a failing probe"

# A candidate already stored as the latest enabled version (an aborted
# rotation or first deploy) is reused instead of added again.
printf 'rotated: candidate\n' >"$TMP/rotated-credential.yaml"
: >"$TMP/secret-copies.log"
FAKE_SECRET_COPIES_LOG="$TMP/secret-copies.log" FAKE_ENABLED_SECRET_VERSIONS="6 9 8" \
FAKE_LATEST_SECRET_VERSION=9 FAKE_LATEST_SECRET_FILE="$TMP/rotated-credential.yaml" \
  run_secret_case 1 1 1 "$TMP/credential.yaml" "$TMP/rotated-credential.yaml" >"$TMP/secret-latest.out"
if grep -Fq 'secrets versions add' "$TMP/secret.log"; then
  fail "a candidate equal to the latest enabled version added a redundant secret version"
fi
assert_contains "$TMP/secret-latest.out" "candidate credential matches the latest enabled secret version"
assert_contains "$TMP/secret.log" "secrets versions access 9"
assert_no_secret_copies "the latest-version comparison"
FAKE_ENABLED_SECRET_VERSIONS="1" FAKE_LATEST_SECRET_VERSION=1 FAKE_LATEST_SECRET_FILE="$TMP/credential.yaml" \
  run_secret_case 1 1 0 >"$TMP/secret-first-latest.out"
if grep -Fq 'secrets versions add' "$TMP/secret.log"; then
  fail "a repeated first deploy added a second copy of the same credential"
fi
FAKE_ENABLED_SECRET_VERSIONS="6 9" FAKE_LATEST_SECRET_VERSION=9 FAKE_LATEST_SECRET_FILE="$TMP/config.yaml" \
  run_secret_case 1 1 1 "$TMP/credential.yaml" "$TMP/rotated-credential.yaml" >/dev/null
assert_contains "$TMP/secret.log" "secrets versions add pmax-google-ads"
if FAKE_SECRET_LIST_FAIL=1 run_secret_case 1 1 1 "$TMP/config.yaml" >"$TMP/secret-list-fail.out" 2>&1; then
  fail "secret phase added a version after a failed version list"
fi
assert_contains "$TMP/secret-list-fail.out" "could not list the enabled secret versions"
if grep -Fq 'secrets versions add' "$TMP/secret.log"; then
  fail "secret phase added a version after a failed version list"
fi

# Document pins live in tests/unit/test_deploy_documents.py.

run_build_case() {
  local phase_path="$1"
  local inspection="$2"
  local requested_image_ref="${3:-}"
  : >"$TMP/build-gcloud.log"
  : >"$TMP/build-docker.log"
  PATH="$TMP/bin:$PATH" \
  FAKE_GCLOUD_LOG="$TMP/build-gcloud.log" \
  FAKE_DOCKER_LOG="$TMP/build-docker.log" \
  FAKE_IMAGE_INSPECTION="$inspection" \
  PLAN=0 UPGRADE=0 ROOT="$(mktemp -d "$TMP/build-root.XXXXXX")" PROJECT=test-pmax-project REGION=europe-west1 \
  CONFIG_URI=gs://test-config-bucket/test.yaml \
  REPORT_BUCKET=test-report-bucket \
  RUNTIME_SA=pmax-runtime@test-pmax-project.iam.gserviceaccount.com \
  BUILD_SA=pmax-build@test-pmax-project.iam.gserviceaccount.com \
  SECRET_NAME=pmax-google-ads SECRET_VERSION=7 \
  PMAX_IMAGE_REF="$requested_image_ref" \
  run_phase "$phase_path" plain execute capture none
}

amd64_manifest='{"manifest":{"platform":{"os":"linux","architecture":"amd64"}}}'
arm64_manifest='{"manifest":{"platform":{"os":"linux","architecture":"arm64"}}}'
run_build_case "$PHASES/50-build-deploy.sh" "$amd64_manifest"
assert_contains "$TMP/build-docker.log" "buildx imagetools inspect"
# The job's own timeout is 1h; only executions with their own override run longer.
assert_contains "$TMP/build-gcloud.log" "--task-timeout=1h"
if grep -Eq -- '--task-timeout=(6h|24h)' "$TMP/build-gcloud.log"; then
  fail "phase 50 deployed the job with a multi-hour task timeout"
fi
assert_contains "$TMP/build-gcloud.log" \
  "PMAX_REPORT_BUCKET=test-report-bucket"
if run_build_case "$PHASES/50-build-deploy.sh" "$arm64_manifest" \
  >"$TMP/arm64.out" 2>&1; then
  fail "build phase accepted a manifest lacking linux/amd64"
fi
assert_contains "$TMP/arm64.out" "lacks linux/amd64"

reused_image="europe-west1-docker.pkg.dev/test-pmax-project/pmax-pack/pmax-pack@sha256:0123456789abcdef"
run_build_case "$PHASES/50-build-deploy.sh" "$amd64_manifest" "$reused_image"
[[ ! -s "$TMP/build-docker.log" ]] || \
  fail "PMAX_IMAGE_REF path invoked docker instead of reusing the digest"
assert_contains "$TMP/build-gcloud.log" \
  "artifacts docker images describe $reused_image --project=test-pmax-project"
assert_contains "$TMP/build-gcloud.log" \
  "run jobs deploy pmax-pack-daily --project=test-pmax-project --region=europe-west1 --image=$reused_image --service-account=pmax-runtime@test-pmax-project.iam.gserviceaccount.com --labels=app=pmax,env=prod"

sed '/capture_cmd IMAGE_INSPECTION docker buildx imagetools inspect/,+1d' \
  "$PHASES/50-build-deploy.sh" >"$TMP/50-no-inspect.sh"
if run_build_case "$TMP/50-no-inspect.sh" "$amd64_manifest" \
  >"$TMP/no-inspect.out" 2>&1; then
  fail "deleted-inspect mutant survived"
fi

# The deploy clears old volumes before it sets the secret,
# then reads the job back and refuses anything but one pinned secret volume at /secrets.
run_build_case "$PHASES/50-build-deploy.sh" "$amd64_manifest" "$reused_image"
deploy_line="$(grep -n '^run jobs deploy ' "$TMP/build-gcloud.log" | cut -d: -f1)"
# The same describe is the read before the deploy and, last, the read-back.
describe_lines="$(grep -n '^run jobs describe pmax-pack-daily .*--format=json --quiet$' "$TMP/build-gcloud.log" | cut -d: -f1)"
readback_line="$(tail -n 1 <<<"$describe_lines")"
reads_before_deploy="$(awk -v deploy="$deploy_line" '$1 < deploy' <<<"$describe_lines" | wc -l | tr -d ' ')"
[[ -n "$deploy_line" && -n "$readback_line" && "$readback_line" -gt "$deploy_line" && "$reads_before_deploy" == 1 ]] || \
  fail "phase 50 must read the job once before the deploy and back after it"
grep -E '^run jobs deploy .* --clear-volume-mounts --clear-volumes --set-secrets=/secrets/google-ads\.yaml=pmax-google-ads:7 ' \
  "$TMP/build-gcloud.log" >/dev/null || fail "phase 50 deploy must pass --clear-volume-mounts --clear-volumes next to --set-secrets"
# On a job that already mounts /secrets, gcloud refuses --clear-volumes without
# --clear-volume-mounts (the fake models that refusal).
FAKE_JOB_EXISTS=1 run_build_case "$PHASES/50-build-deploy.sh" "$amd64_manifest" "$reused_image" || \
  fail "phase 50 cannot redeploy an existing job"
sed 's/--clear-volume-mounts //' "$PHASES/50-build-deploy.sh" >"$TMP/50-no-mount-clear.sh"
if FAKE_JOB_EXISTS=1 run_build_case "$TMP/50-no-mount-clear.sh" "$amd64_manifest" "$reused_image" \
  >"$TMP/no-mount-clear.out" 2>&1; then
  fail "dropping --clear-volume-mounts survived a redeploy of an existing job"
fi
assert_contains "$TMP/no-mount-clear.out" "Cannot update mount [/secrets]"
# The job runs the deployed image, so each case is judged on its volume.
volume_job() {
  printf '{"metadata":{"name":"pmax-pack-daily"},"spec":{"template":{"spec":{"template":{"spec":{"volumes":[%s],"containers":[{"image":"%s","volumeMounts":[%s]}]}}}}}}' "$1" "$reused_image" "$2"
}
# Volume NAME SECRET_NAME VERSION PATH; the source key is an argument so the scrub
# gate sees no key/value pair.
secret_volume() {
  printf '{"name":"%s","%s":{"secretName":"%s","items":[{"key":"%s","path":"%s"}]}}' "$1" "secret" "$2" "$3" "$4"
}
good_volume="$(secret_volume vol-a pmax-google-ads 7 google-ads.yaml)"
good_mount='{"name":"vol-a","mountPath":"/secrets"}'
FAKE_JOB_JSON="$(volume_job "$good_volume" "$good_mount")" \
  run_build_case "$PHASES/50-build-deploy.sh" "$amd64_manifest" "$reused_image" || \
  fail "phase 50 refused one pinned secret volume at /secrets"
second_volume="$(secret_volume vol-b pmax-google-ads 7 google-ads.yaml)"
empty_volume='{"name":"empty","emptyDir":{}}'
empty_mount='{"name":"empty","mountPath":"/secrets"}'
latest_volume="$(secret_volume vol-a pmax-google-ads latest google-ads.yaml)"
foreign_volume="$(secret_volume vol-a other-name 7 google-ads.yaml)"
renamed_volume="$(secret_volume vol-a pmax-google-ads 7 other.yaml)"
bad_job() {
  case "$1" in
    zero) volume_job '' '' ;;
    two) volume_job "$good_volume,$second_volume" "$good_mount" ;;
    unmounted) volume_job "$good_volume" '' ;;
    elsewhere) volume_job "$good_volume" '{"name":"vol-a","mountPath":"/other"}' ;;
    shadowed) volume_job "$good_volume,$empty_volume" "$good_mount,$empty_mount" ;;
    version) volume_job "$latest_volume" "$good_mount" ;;
    secret) volume_job "$foreign_volume" "$good_mount" ;;
    path) volume_job "$renamed_volume" "$good_mount" ;;
    shape) printf '{}' ;;
    unnamed) volume_job "$(secret_volume '' pmax-google-ads 7 google-ads.yaml)" '{"mountPath":"/secrets"}' ;;
    cross-project) volume_job "$(secret_volume vol-a projects/999/secrets/pmax-google-ads 7 google-ads.yaml)" "$good_mount" ;;
    suffix) volume_job "$(secret_volume vol-a other-pmax-google-ads 7 google-ads.yaml)" "$good_mount" ;;
    malformed-items) printf '{"metadata":{"name":"pmax-pack-daily"},"spec":{"template":{"spec":{"template":{"spec":{"volumes":[{"name":"vol-a","%s":{"secretName":"pmax-google-ads","items":["7"]}}],"containers":[{"volumeMounts":[%s]}]}}}}}}' "secret" "$good_mount" ;;
    malformed-mounts) volume_job "$good_volume" '"/secrets"' ;;
  esac
}
# This project's full secret path, by id or by number, is the same secret.
for full_name in projects/test-pmax-project/secrets/pmax-google-ads projects/123456789012/secrets/pmax-google-ads; do
  PROJECT_NUMBER=123456789012 FAKE_JOB_JSON="$(volume_job "$(secret_volume vol-a "$full_name" 7 google-ads.yaml)" "$good_mount")" \
    run_build_case "$PHASES/50-build-deploy.sh" "$amd64_manifest" "$reused_image" || \
    fail "phase 50 refused this project's secret by full name ($full_name)"
done
for label in zero two unmounted elsewhere shadowed version secret path shape unnamed cross-project suffix \
  malformed-items malformed-mounts; do
  [[ -n "$(bad_job "$label")" ]] || fail "secret-volume read-back case $label is empty"
  if FAKE_JOB_JSON="$(bad_job "$label")" run_build_case "$PHASES/50-build-deploy.sh" "$amd64_manifest" "$reused_image" \
    >"$TMP/volume-$label.out" 2>&1; then
    fail "phase 50 accepted a deployed job with a bad secret volume ($label)"
  fi
  assert_contains "$TMP/volume-$label.out" "job read-back"
done

run_parity_case() {
  local response="$1"
  local label="$2"
  local record_root="${3:-$TMP/$label-root}"
  mkdir -p "$record_root"
  : >"$TMP/$label-bq.log"
  : >"$TMP/$label-gcloud.log"
  rm -f "$TMP/$label-bq.log.parity-run" "$TMP/$label-bq.log.parity-calls"
  PATH="$TMP/bin:$PATH" \
  FAKE_BQ_LOG="$TMP/$label-bq.log" FAKE_GCLOUD_LOG="$TMP/$label-gcloud.log" \
  FAKE_BQ_RESPONSE="$response" \
  PLAN=0 ROOT="$record_root" PROJECT=test-pmax-project DATASET_OPS=pmax_ops \
  ACCOUNTS_CSV=1234567890 RUN_DAY=2026-08-27 \
  CONFIG_LOCAL="${PARITY_CONFIG_LOCAL:-$TMP/config.yaml}" \
  CONFIG_URI=gs://test-config-bucket/deployment.yaml \
  CREDENTIAL_FILE="$TMP/credential.yaml" \
  IMAGE_REF=europe-west1-docker.pkg.dev/test/repo/image@sha256:current \
  run_phase "$PHASES/80-parity.sh" deploy none none none
}

test_parity_image_digest_gate() {
  local matching_response failed_response mismatch_response
  local missing_detail_response missing_digest_response
  local malformed_detail_response invalid_detail_response
  local wrong_query_hash_response wrong_reference_commit_response
  local wrong_api_version_response other
  matching_response='[{"run_id":"{parity}","status":"SUCCESS","detail":"{\"image_digest\":\"europe-west1-docker.pkg.dev/test/repo/image@sha256:current\",\"query_hash\":\"239226e4370d2e3f1f9d59473bca03ebdc3b52e0313200a3c0eeb719d9040528\",\"reference_commit\":\"9790e8a585b6e6f76851efed3e9b42ad87d8d97c\",\"api_version\":\"v25\",\"result\":{\"matched_metrics\":3}}"}]'
  failed_response='[{"run_id":"{parity}","status":"FAILED","detail":"{\"image_digest\":\"europe-west1-docker.pkg.dev/test/repo/image@sha256:current\",\"query_hash\":\"239226e4370d2e3f1f9d59473bca03ebdc3b52e0313200a3c0eeb719d9040528\",\"reference_commit\":\"9790e8a585b6e6f76851efed3e9b42ad87d8d97c\",\"api_version\":\"v25\",\"result\":{\"matched_metrics\":3}}"}]'
  mismatch_response='[{"run_id":"{parity}","status":"SUCCESS","detail":"{\"image_digest\":\"europe-west1-docker.pkg.dev/test/repo/image@sha256:previous\"}"}]'
  missing_detail_response='[{"run_id":"{parity}","status":"SUCCESS"}]'
  missing_digest_response='[{"run_id":"{parity}","status":"SUCCESS","detail":"{\"passed\":true}"}]'
  malformed_detail_response='[{"run_id":"{parity}","status":"SUCCESS","detail":"{not json"}]'
  invalid_detail_response='[{"run_id":"{parity}","status":"SUCCESS","detail":"null"}]'
  wrong_query_hash_response='[{"run_id":"{parity}","status":"SUCCESS","detail":"{\"image_digest\":\"europe-west1-docker.pkg.dev/test/repo/image@sha256:current\",\"query_hash\":\"wrong-query-hash\",\"reference_commit\":\"9790e8a585b6e6f76851efed3e9b42ad87d8d97c\",\"api_version\":\"v25\",\"result\":{\"matched_metrics\":3}}"}]'
  wrong_reference_commit_response='[{"run_id":"{parity}","status":"SUCCESS","detail":"{\"image_digest\":\"europe-west1-docker.pkg.dev/test/repo/image@sha256:current\",\"query_hash\":\"239226e4370d2e3f1f9d59473bca03ebdc3b52e0313200a3c0eeb719d9040528\",\"reference_commit\":\"wrong-reference-commit\",\"api_version\":\"v25\",\"result\":{\"matched_metrics\":3}}"}]'
  wrong_api_version_response='[{"run_id":"{parity}","status":"SUCCESS","detail":"{\"image_digest\":\"europe-west1-docker.pkg.dev/test/repo/image@sha256:current\",\"query_hash\":\"239226e4370d2e3f1f9d59473bca03ebdc3b52e0313200a3c0eeb719d9040528\",\"reference_commit\":\"9790e8a585b6e6f76851efed3e9b42ad87d8d97c\",\"api_version\":\"v24\",\"result\":{\"matched_metrics\":3}}"}]'

  run_parity_case "$matching_response" parity-match >"$TMP/parity-match.out"
  # Parity runs locally as the operator, never as the Cloud Run runtime.
  if grep -Fq 'run jobs execute' "$TMP/parity-match-gcloud.log"; then
    fail "phase 80 executed parity as the Cloud Run runtime identity"
  fi
  # It reads the config object and the deployed image, with no impersonation.
  [[ "$(<"$TMP/parity-match-bq.log.parity-calls")" == \
    "parity command: config=gs://test-config-bucket/deployment.yaml image=europe-west1-docker.pkg.dev/test/repo/image@sha256:current impersonation=" ]] || \
    fail "phase 80 did not run parity once on the config object and the deployed image without impersonation"
  # The flag of the parity run made by hand changes nothing but one line.
  CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT=runtime@example.test PMAX_PARITY_LOCAL_CONFIRMED=1 \
    run_parity_case "$matching_response" parity-flag >"$TMP/parity-flag.out"
  assert_contains "$TMP/parity-flag.out" \
    "phase 80: PMAX_PARITY_LOCAL_CONFIRMED is not read; this phase runs parity itself"
  cmp "$TMP/parity-match-bq.log.parity-calls" "$TMP/parity-flag-bq.log.parity-calls" || \
    fail "PMAX_PARITY_LOCAL_CONFIRMED changed the parity run of phase 80"
  if grep -Fq 'PMAX_PARITY_LOCAL_CONFIRMED' "$TMP/parity-match.out"; then
    fail "phase 80 names PMAX_PARITY_LOCAL_CONFIRMED on a launch that does not set it"
  fi
  # A parity run that fails ends phase 80 before its ledger row is read.
  if FAKE_PARITY_EXIT=1 run_parity_case "$matching_response" parity-exit \
    >"$TMP/parity-exit.out" 2>&1; then
    fail "phase 80 went on after its parity run failed"
  fi
  assert_contains "$TMP/parity-exit.out" "did not pass (exit 1); its output is above"
  if grep -Fq ' query ' "$TMP/parity-exit-bq.log"; then
    fail "phase 80 read parity evidence after its parity run failed"
  fi
  # A run that ends 0 and wrote no row proves nothing.
  if FAKE_PARITY_NO_ROW=1 run_parity_case "$matching_response" parity-no-row \
    >"$TMP/parity-no-row.out" 2>&1; then
    fail "phase 80 accepted a parity run that wrote no ledger row"
  fi
  assert_contains "$TMP/parity-no-row.out" "lacks a SUCCESS ledger row"
  other_row() { printf '%s' "${matching_response:1:${#matching_response}-2}" | sed "s/{parity}/$1/"; }
  # A SUCCESS of the same account and day, from another launch or from a run by
  # hand, does not stand in for this launch's FAILED row.
  for other in parity-1234567890-2026-08-27 parity-1234567890-2026-08-27-p80-0000000000000000; do
    if run_parity_case "${failed_response%]},$(other_row "$other")]" \
      parity-other-launch >"$TMP/parity-other-launch.out" 2>&1; then
      fail "phase 80 took the parity row of another run ($other)"
    fi
    assert_contains "$TMP/parity-other-launch.out" "lacks a SUCCESS ledger row"
  done
  local parity_record="$TMP/parity-match-root/deployments/test-pmax-project/parity-evidence-sha256-current.json"
  [[ -f "$parity_record" ]] || \
    fail "phase 80 omitted digest-keyed parity evidence"
  grep -Eq '"parity_run_id": "parity-1234567890-2026-08-27-p80-[0-9a-f]{16}"' "$parity_record" || \
    fail "phase 80 did not record the parity run of this launch"
  assert_contains "$parity_record" '"date": "2026-08-27"'
  assert_contains "$parity_record" \
    '"image_digest": "europe-west1-docker.pkg.dev/test/repo/image@sha256:current"'
  assert_contains "$parity_record" \
    '"query_hash": "239226e4370d2e3f1f9d59473bca03ebdc3b52e0313200a3c0eeb719d9040528"'
  assert_contains "$parity_record" \
    '"reference_commit": "9790e8a585b6e6f76851efed3e9b42ad87d8d97c"'
  assert_contains "$parity_record" '"api_version": "v25"'
  assert_contains "$parity_record" '"resource_labels":'
  assert_contains "$parity_record" '"pmax_reporting":'
  assert_contains "$parity_record" '"test-config-bucket":'
  assert_contains "$parity_record" '"pmax-pack-daily":'
  assert_contains "$parity_record" '"other_label_count": 1'
  if grep -Eq '"keep"|"yes"' "$parity_record"; then
    fail "parity evidence retained a foreign label"
  fi

  # The next launch's parity run replaces the record.
  local first_parity
  first_parity="$(grep -E '"parity_run_id"' "$parity_record")"
  run_parity_case "$matching_response" parity-rerun "$TMP/parity-match-root" >"$TMP/parity-rerun.out"
  grep -Eq '"parity_run_id": "parity-1234567890-2026-08-27-p80-[0-9a-f]{16}"' "$parity_record" || \
    fail "phase 80 did not record the parity run of the second launch"
  if grep -Fq "$first_parity" "$parity_record"; then
    fail "phase 80 kept the parity run of an earlier launch"
  fi
  assert_contains "$parity_record" \
    '"query_hash": "239226e4370d2e3f1f9d59473bca03ebdc3b52e0313200a3c0eeb719d9040528"'
  assert_contains "$parity_record" \
    '"reference_commit": "9790e8a585b6e6f76851efed3e9b42ad87d8d97c"'
  assert_contains "$parity_record" '"api_version": "v25"'
  assert_contains "$parity_record" '"resource_labels":'
  assert_contains "$parity_record" '"pmax_reporting":'
  assert_contains "$parity_record" '"test-config-bucket":'
  assert_contains "$parity_record" '"pmax-pack-daily":'
  assert_contains "$parity_record" '"other_label_count": 1'
  if grep -Eq '"keep"|"yes"' "$parity_record"; then
    fail "parity evidence retained a foreign label"
  fi

  if FAKE_LABEL_ENV=verify run_parity_case "$matching_response" parity-wrong-env \
    >"$TMP/parity-wrong-env.out" 2>&1; then
    fail "phase 80 accepted mismatched resource env"
  fi
  assert_contains "$TMP/parity-wrong-env.out" "resource labels do not match"

  if run_parity_case "$failed_response" parity-failed \
    >"$TMP/parity-failed.out" 2>&1; then
    fail "phase 80 accepted a FAILED parity ledger row"
  fi
  assert_contains "$TMP/parity-failed.out" "lacks a SUCCESS ledger row"

  if run_parity_case "$mismatch_response" parity-mismatch \
    >"$TMP/parity-mismatch.out" 2>&1; then
    fail "phase 80 accepted parity evidence from a different image digest"
  fi
  assert_contains "$TMP/parity-mismatch.out" "image_digest mismatch"

  if run_parity_case "$missing_detail_response" parity-missing-detail \
    >"$TMP/parity-missing-detail.out" 2>&1; then
    fail "phase 80 accepted parity evidence without detail"
  fi
  assert_contains "$TMP/parity-missing-detail.out" "missing or invalid detail"

  if run_parity_case "$missing_digest_response" parity-missing-digest \
    >"$TMP/parity-missing-digest.out" 2>&1; then
    fail "phase 80 accepted parity detail without image_digest"
  fi
  assert_contains "$TMP/parity-missing-digest.out" "image_digest mismatch"

  if run_parity_case "$malformed_detail_response" parity-malformed-detail \
    >"$TMP/parity-malformed-detail.out" 2>&1; then
    fail "phase 80 accepted malformed parity detail"
  fi
  assert_contains "$TMP/parity-malformed-detail.out" "missing or invalid detail"

  if run_parity_case "$invalid_detail_response" parity-invalid-detail \
    >"$TMP/parity-invalid-detail.out" 2>&1; then
    fail "phase 80 accepted parity evidence with invalid detail"
  fi
  assert_contains "$TMP/parity-invalid-detail.out" "missing or invalid detail"

  if run_parity_case "$wrong_query_hash_response" parity-wrong-query-hash \
    >"$TMP/parity-wrong-query-hash.out" 2>&1; then
    fail "phase 80 accepted parity detail with the wrong query_hash"
  fi
  assert_contains "$TMP/parity-wrong-query-hash.out" \
    "operator-run local parity query_hash mismatch: expected 239226e4370d2e3f1f9d59473bca03ebdc3b52e0313200a3c0eeb719d9040528, got wrong-query-hash"

  if run_parity_case "$wrong_reference_commit_response" parity-wrong-reference-commit \
    >"$TMP/parity-wrong-reference-commit.out" 2>&1; then
    fail "phase 80 accepted parity detail with the wrong reference_commit"
  fi
  assert_contains "$TMP/parity-wrong-reference-commit.out" \
    "operator-run local parity reference_commit mismatch: expected 9790e8a585b6e6f76851efed3e9b42ad87d8d97c, got wrong-reference-commit"

  if run_parity_case "$wrong_api_version_response" parity-wrong-api-version \
    >"$TMP/parity-wrong-api-version.out" 2>&1; then
    fail "phase 80 accepted parity detail with the wrong api_version"
  fi
  assert_contains "$TMP/parity-wrong-api-version.out" \
    "operator-run local parity api_version mismatch: expected v25, got v24"
  assert_contains "$TMP/parity-match-bq.log" "SELECT run_id, status, detail FROM"

  # A SUCCESS row that compared no metric, or that lacks the count, is refused.
  local zero_metrics_response no_result_response response label
  zero_metrics_response='[{"run_id":"{parity}","status":"SUCCESS","detail":"{\"image_digest\":\"europe-west1-docker.pkg.dev/test/repo/image@sha256:current\",\"query_hash\":\"239226e4370d2e3f1f9d59473bca03ebdc3b52e0313200a3c0eeb719d9040528\",\"reference_commit\":\"9790e8a585b6e6f76851efed3e9b42ad87d8d97c\",\"api_version\":\"v25\",\"result\":{\"matched_metrics\":0}}"}]'
  no_result_response='[{"run_id":"{parity}","status":"SUCCESS","detail":"{\"image_digest\":\"europe-west1-docker.pkg.dev/test/repo/image@sha256:current\",\"query_hash\":\"239226e4370d2e3f1f9d59473bca03ebdc3b52e0313200a3c0eeb719d9040528\",\"reference_commit\":\"9790e8a585b6e6f76851efed3e9b42ad87d8d97c\",\"api_version\":\"v25\"}"}]'
  [[ "$zero_metrics_response" != "$matching_response" && "$no_result_response" != "$matching_response" ]] || \
    fail "parity metric fixtures did not change the matching response"
  for label in parity-zero-metrics parity-no-result; do
    response="$zero_metrics_response"
    [[ "$label" != parity-no-result ]] || response="$no_result_response"
    if run_parity_case "$response" "$label" >"$TMP/$label.out" 2>&1; then
      fail "phase 80 accepted parity evidence that compared no metric ($label)"
    fi
    assert_contains "$TMP/$label.out" "compared no metrics"
    [[ ! -f "$TMP/$label-root/deployments/test-pmax-project/parity-evidence-sha256-current.json" ]] || \
      fail "phase 80 wrote parity evidence for a comparison of nothing ($label)"
  done
  # The parity account must be one of the configured accounts.
  if PMAX_PARITY_ACCOUNT=9999999999 run_parity_case "$matching_response" parity-foreign-account \
    >"$TMP/parity-foreign-account.out" 2>&1; then
    fail "phase 80 accepted a parity account outside the configured accounts"
  fi
  assert_contains "$TMP/parity-foreign-account.out" \
    "parity account 9999999999 is not in the configured accounts"
  [[ ! -s "$TMP/parity-foreign-account-bq.log" ]] || \
    fail "phase 80 read the ledger for a parity account outside the configuration"

  # The parity run records config.api_version, so a config that pins
  # another version is accepted with it and refused with the package default.
  { cat "$TMP/config.yaml"; printf '\napi_version: v24\n'; } >"$TMP/config-v24.yaml"
  PARITY_CONFIG_LOCAL="$TMP/config-v24.yaml" run_parity_case "$wrong_api_version_response" \
    parity-config-api-version >"$TMP/parity-config-api-version.out" 2>&1 \
    || fail "phase 80 refused parity detail matching the config api_version"
  assert_contains "$TMP/parity-config-api-version-root/deployments/test-pmax-project/parity-evidence-sha256-current.json" \
    '"api_version": "v24"'
  if PARITY_CONFIG_LOCAL="$TMP/config-v24.yaml" run_parity_case "$matching_response" \
    parity-config-api-default >"$TMP/parity-config-api-default.out" 2>&1; then
    fail "phase 80 accepted the package default api_version against a config pin"
  fi
  assert_contains "$TMP/parity-config-api-default.out" \
    "operator-run local parity api_version mismatch: expected v24, got v25"
}

test_parity_image_digest_gate

test_phase_80_records_the_parity_of_its_own_launch() {
  # The parity record of an earlier launch carries the same image: phase 80
  # replaces it, whether or not a review ever named that parity run.
  local response records label
  response='[{"run_id":"{parity}","status":"SUCCESS","detail":"{\"image_digest\":\"europe-west1-docker.pkg.dev/test/repo/image@sha256:current\",\"query_hash\":\"239226e4370d2e3f1f9d59473bca03ebdc3b52e0313200a3c0eeb719d9040528\",\"reference_commit\":\"9790e8a585b6e6f76851efed3e9b42ad87d8d97c\",\"api_version\":\"v25\",\"result\":{\"matched_metrics\":3}}"}]'
  seed_parity_root() {
    local root="$1" validated_parity="$2"
    records="$root/deployments/test-pmax-project"
    mkdir -p "$records"
    cat >"$records/parity-evidence-sha256-current.json" <<'JSON'
{"parity_run_id": "parity-1234567890-2026-08-01", "date": "2026-08-01",
 "image_digest": "europe-west1-docker.pkg.dev/test/repo/image@sha256:current",
 "query_hash": "old", "reference_commit": "old", "api_version": "v24", "resource_labels": {}}
JSON
    printf '{"validated": true, "run_id": "old-generation-run", "parity_run_id": "%s"}\n' \
      "$validated_parity" >"$records/signed-review-validation-sha256-current.json"
  }

  label=parity-rebind-validated
  seed_parity_root "$TMP/$label-root" parity-1234567890-2026-08-01
  run_parity_case "$response" "$label" "$TMP/$label-root" >"$TMP/$label.out" 2>&1 \
    || fail "phase 80 refused a same-digest upgrade whose old parity identity was already validated"
  grep -Eq '"parity_run_id": "parity-1234567890-2026-08-27-p80-[0-9a-f]{16}"' \
    "$records/parity-evidence-sha256-current.json" || fail "phase 80 did not bind the parity run of this launch"
  assert_contains "$records/parity-evidence-sha256-current.json" '"date": "2026-08-27"'

  for label in parity-after-unreviewed parity-after-first-install; do
    seed_parity_root "$TMP/$label-root" parity-1234567890-2026-07-01
    FIRST_DEPLOY_CONTINUATION="$([[ "$label" == *install ]] && echo 1 || echo 0)" \
      run_parity_case "$response" "$label" "$TMP/$label-root" >"$TMP/$label.out" 2>&1 \
      || fail "phase 80 refused a launch after one that recorded its parity ($label)"
    grep -Eq '"parity_run_id": "parity-1234567890-2026-08-27-p80-[0-9a-f]{16}"' \
      "$records/parity-evidence-sha256-current.json" || fail "phase 80 kept the parity of an earlier launch ($label)"
  done
}

test_phase_80_records_the_parity_of_its_own_launch

uv run python - "$PR_WORKFLOW" <<'PY'
from __future__ import annotations

import re
import sys
from pathlib import Path

import yaml

pr_path = Path(sys.argv[1])
workflows = pr_path.parent
# v2.0.1: no trusted parity workflow ships; public CI is fixture-only and never
# federates to GCP. Real-data parity runs from the operator's deploy ladder.
assert not (workflows / "trusted.yml").exists(), "trusted.yml must not ship"
assert not (workflows / "trusted.yaml").exists(), "trusted.yaml must not ship"
workflow_paths = sorted(
    p for ext in ("*.yml", "*.yaml") for p in workflows.glob(ext)
)
assert workflow_paths, "no workflow files found"
for path in workflow_paths:
    try:
        text = path.read_text(encoding="utf-8")
    except UnicodeDecodeError:
        # A non-UTF-8 sidecar (macOS AppleDouble) is not a workflow.
        continue
    assert "google-github-actions/auth" not in text, path
    assert "workload_identity_provider" not in text, path
    assert "id-token" not in text, path
    assert "pull_request_target" not in text, path
    assert "google-ads" not in text.lower(), path
    uses = [line for line in text.splitlines() if "uses:" in line]
    assert uses, path
    for line in uses:
        assert re.search(r"@[0-9a-f]{40}\s+#\s+v", line), line

pr = yaml.safe_load(pr_path.read_text(encoding="utf-8"))
assert pr["permissions"] == {"contents": "read"}
triggers = pr.get("on", pr.get(True))
assert "main" in triggers["push"]["branches"]
assert "pull_request" in triggers
PY

(cd "$ROOT" && uv run pytest -q -p no:cacheprovider tests/unit/test_scrub_check.py \
  -k 'retired_trusted_workflow')


# Operator gate and loud failures: exercise the real function bodies in isolation.
DEPLOY_FUNCS="$TMP/deploy-funcs.sh"
sed -n '/^die() {/,/^}/p; /^print_command() {/,/^}/p; /^run_cmd() {/,/^}/p; /^confirm_human_phase() {/,/^}/p' \
  "$ROOT/deploy/deploy.sh" >"$DEPLOY_FUNCS"
if PLAN=0 ASSUME_YES=0 PMAX_CONFIRMED_PHASES='' bash -c "source '$DEPLOY_FUNCS'; confirm_human_phase 10-apis" \
  </dev/null >"$TMP/gate.out" 2>&1; then
  fail "a human-owned phase ran without operator confirmation in a non-interactive run"
fi
assert_contains "$TMP/gate.out" "needs the operator: list it in PMAX_CONFIRMED_PHASES"
PLAN=0 ASSUME_YES=0 PMAX_CONFIRMED_PHASES="40-iam,10-apis" bash -c "source '$DEPLOY_FUNCS'; confirm_human_phase 10-apis" \
  </dev/null >/dev/null 2>&1 || fail "an explicitly confirmed human-owned phase was refused"
if PLAN=0 ASSUME_YES=0 PMAX_CONFIRMED_PHASES="10-apis" bash -c "source '$DEPLOY_FUNCS'; confirm_human_phase 40-iam" \
  </dev/null >/dev/null 2>&1; then
  fail "a phase outside PMAX_CONFIRMED_PHASES was allowed"
fi
if PLAN=0 ASSUME_YES=0 PMAX_CONFIRMED_PHASES="10-apis,85-review" \
  bash -c "source '$DEPLOY_FUNCS'; confirm_human_phase 85-review" \
  </dev/null >"$TMP/review-confirmed.out" 2>&1; then
  fail "PMAX_CONFIRMED_PHASES was allowed to pre-confirm phase 85"
fi
assert_contains "$TMP/review-confirmed.out" \
  "PMAX_CONFIRMED_PHASES must not list 85-review"

# A pre-confirmed 85-review must be refused before ANY phase runs, not at 85's turn.
: >"$TMP/early-review.log"
if PATH="$TMP/bin:$PATH" FAKE_GCLOUD_LOG="$TMP/early-review.log" \
  FAKE_CONFIG="$TMP/config.yaml" FAKE_JOB_EXISTS=1 FAKE_CONFIG_OBJECT_EXISTS=1 \
  PMAX_CONFIRMED_PHASES="10-apis,85-review" \
  "$DEPLOY" --project test-pmax-project --region europe-west1 \
    --config-uri gs://test-config-bucket/test.yaml \
    --credential-file "$TMP/credential.yaml" --upgrade --plan \
    >"$TMP/early-review.out" 2>&1; then
  fail "a ladder with 85-review pre-confirmed was allowed to start"
fi
assert_contains "$TMP/early-review.out" "PMAX_CONFIRMED_PHASES must not list 85-review"
[[ ! -s "$TMP/early-review.log" ]] || fail "85-review pre-confirmation was refused only after phases ran"
if PLAN=0 bash -c "source '$DEPLOY_FUNCS'; run_cmd false" >"$TMP/loud.out" 2>&1; then
  fail "a failing phase command did not stop the ladder"
fi
assert_contains "$TMP/loud.out" "phase command failed"

# The lines a phase printed in a ladder plan, from its PHASE header to the next one.
plan_section() {
  awk -v header="PHASE $2 " 'index($0, "PHASE ") == 1 { inside = (index($0, header) == 1); next } inside' "$1"
}
# One phase alone, sourced after every function of deploy.sh, as the ladder runs it.
DEPLOY_ALL_FUNCS="$TMP/deploy-all-funcs.sh"
uv run python - "$DEPLOY" "$DEPLOY_ALL_FUNCS" <<'PY_DEPLOY_FUNCS'
import re
import sys
from pathlib import Path

source = Path(sys.argv[1]).read_text()
Path(sys.argv[2]).write_text('\n'.join(re.findall(r'^\w+\(\) \{\n.*?^\}', source, re.M | re.S)) + '\n')
PY_DEPLOY_FUNCS
run_ladder_phase() {
  bash -c 'set -euo pipefail; source "$1"; source "$2"' run-ladder-phase "$DEPLOY_ALL_FUNCS" "$1"
}

# Phase 25 has no marts to estimate against on a first deploy and says so; on
# an upgrade its cost dry run waits for phase 68, so it never dry-runs into the
# empty verification dataset.
plan_section "$TMP/plan.out" 25-dry-run >"$TMP/plan-25.out"
assert_contains "$TMP/plan-25.out" "first deploy: cost dry-run skipped"
plan_section "$TMP/upgrade-plan.out" 25-dry-run >"$TMP/upgrade-plan-25.out"
assert_contains "$TMP/upgrade-plan-25.out" "upgrade: cost dry-run runs after phase 68 schema migration"
for phase25_plan in "$TMP/plan-25.out" "$TMP/upgrade-plan-25.out"; do
  if grep -F 'dry-run' "$phase25_plan" | grep -Fq 'pmax_marts_verify'; then
    fail "phase 25 dry-runs into the empty verification dataset: $(cat "$phase25_plan")"
  fi
done

# Phase 68 dry-runs the rebuild against the live marts it just migrated, on both
# routes. Its order after the migration statements is asserted by
# test_phase68_plan_prints_migration_before_live_marts_dry_run.
for plan_file in "$TMP/plan.out" "$TMP/upgrade-plan.out"; do
  plan_section "$plan_file" 68-migration >"$TMP/plan-68.out"
  grep -Eq '^PLAN  env PMAX_CONFIG=[^ ]+ uv run pmax-pack rebuild --as-of [0-9-]+ --target-dataset pmax_marts --dry-run $' \
    "$TMP/plan-68.out" || \
    fail "phase 68 plan in $plan_file lacks the dry-run rebuild against pmax_marts"
done

# Phase 88 first dry-runs the rebuild on live marts through the deployed job,
# then rebuilds the twin. The twin rebuild as executed is also asserted by
# test_v210_anchor_rollback_runs_in_runbook_order_on_the_twin (rehearsal harness).
plan_section "$TMP/plan.out" 88-rehearsal >"$TMP/plan-88.out"
marts_dry_run="$(grep -nE '^PLAN  gcloud run jobs execute pmax-pack-daily .*--args=rebuild\\,--as-of\\,[0-9-]+\\,--target-dataset\\,pmax_marts\\,--dry-run ' \
  "$TMP/plan-88.out" | cut -d: -f1 || true)"
twin_rebuild="$(grep -nE '^PLAN  gcloud run jobs execute pmax-pack-daily .*--args=rebuild\\,--as-of\\,[0-9-]+\\,--target-dataset\\,pmax_marts_verify ' \
  "$TMP/plan-88.out" | cut -d: -f1 || true)"
[[ "$marts_dry_run" =~ ^[0-9]+$ ]] || fail "phase 88 plan lacks one dry-run rebuild against pmax_marts: $(cat "$TMP/plan-88.out")"
[[ "$twin_rebuild" =~ ^[0-9]+$ ]] || fail "phase 88 plan lacks one rebuild of the twin pmax_marts_verify"
(( marts_dry_run < twin_rebuild )) || fail "phase 88 rebuilds the twin before the live-marts dry run"

# Phase 45 on its own, planned with a measured quota value: the override is
# project-wide (no per-principal dimension, which Google refuses on this metric)
# on the per-user daily unit, and carries the operator's MiB value.
mkdir -p "$TMP/phase45-plan"
: >"$TMP/phase45-plan.log"
PATH="$TMP/bin:$PATH" FAKE_GCLOUD_LOG="$TMP/phase45-plan.log" PLAN=1 PROJECT=test-pmax-project \
PROJECT_NUMBER=123456789012 WORK_DIR="$TMP/phase45-plan" PMAX_CI_DAILY_QUERY_QUOTA_MIB=51200 \
  run_ladder_phase "$PHASES/45-wif.sh" >"$TMP/phase45-plan.out" 2>&1 || \
  fail "phase 45 plan failed: $(cat "$TMP/phase45-plan.out")"
[[ ! -s "$TMP/phase45-plan.log" ]] || fail "phase 45 plan ran gcloud: $(cat "$TMP/phase45-plan.log")"
# The retired trusted workflow's federation is no longer provisioned, and
# phase 45 grants nothing.
if grep -E '^PLAN  ' "$TMP/phase45-plan.out" | \
  grep -Eq "workload-identity|principalSet|PMAX_GITHUB_|add-iam-policy-binding|grant_dataset_access"; then
  fail "phase 45 still provisions the retired workflow federation or grants a role"
fi
grep '^PLAN  gcloud alpha services quota update ' "$TMP/phase45-plan.out" >"$TMP/phase45-quota-update.out" || \
  fail "phase 45 plan prints no quota override"
[[ "$(wc -l <"$TMP/phase45-quota-update.out")" -eq 1 ]] || fail "phase 45 plan prints more than one quota override"
assert_contains "$TMP/phase45-quota-update.out" \
  '--metric=bigquery.googleapis.com/quota/query/usage --unit=1/d/\{project\}/\{user\} --value=51200 '
if grep -Fq -- '--dimensions' "$TMP/phase45-quota-update.out"; then
  fail "phase 45 still requests a per-principal quota dimension (unsupported live)"
fi
# Without the measured value the plan names the input to set, and a real run refuses.
plan_section "$TMP/plan.out" 45-wif >"$TMP/plan-45.out"
grep '^PLAN  gcloud alpha services quota update ' "$TMP/plan-45.out" | \
  grep -Fq -- '--value=\<set-PMAX_CI_DAILY_QUERY_QUOTA_MIB\> ' || \
  fail "phase 45 plan does not name PMAX_CI_DAILY_QUERY_QUOTA_MIB for the quota value"
: >"$TMP/phase45-unset.log"
if PATH="$TMP/bin:$PATH" FAKE_GCLOUD_LOG="$TMP/phase45-unset.log" PLAN=0 PROJECT=test-pmax-project \
  PROJECT_NUMBER=123456789012 WORK_DIR="$TMP/phase45-plan" \
  run_ladder_phase "$PHASES/45-wif.sh" >"$TMP/phase45-unset.out" 2>&1; then
  fail "phase 45 ran without PMAX_CI_DAILY_QUERY_QUOTA_MIB"
fi
assert_contains "$TMP/phase45-unset.out" \
  "PMAX_CI_DAILY_QUERY_QUOTA_MIB must be the measured MiB-per-day value"
[[ ! -s "$TMP/phase45-unset.log" ]] || fail "phase 45 called gcloud before it refused a missing quota value"

# Phase 45 writes the query quota override only when the live value
# differs; a failed, empty or unreadable read writes it.
awk '/^# Per-user daily cap applied project-wide/,/^NOTIFICATION_CHANNEL=/' "$ROOT/deploy/phases/45-wif.sh" \
  | grep -v '^NOTIFICATION_CHANNEL=' >"$TMP/45-quota.sh"
grep -q 'alpha services quota update' "$TMP/45-quota.sh" || fail "phase 45 quota block not found"
quota_metric_json() {
  printf '[{"metric":"bigquery.googleapis.com/quota/query/usage","consumerQuotaLimits":[{"unit":"1/d/{project}/{user}","quotaBuckets":[{"effectiveLimit":"%s","consumerOverride":{"overrideValue":"%s"}}]}]}]' "$1" "$1"
}
run_quota_case() {
  : >"$TMP/quota.log"
  PATH="$TMP/bin:$PATH" FAKE_GCLOUD_LOG="$TMP/quota.log" PLAN=0 PROJECT=test-pmax-project \
  PROJECT_NUMBER=123456789012 CI_DAILY_QUOTA=51200 \
    run_phase "$TMP/45-quota.sh" plain execute none none >"$TMP/quota.out" 2>&1 \
    || fail "phase 45 quota block failed: $(cat "$TMP/quota.out")"
}
FAKE_QUOTA_LIST="$(quota_metric_json 51200)" run_quota_case
if grep -q 'alpha services quota update' "$TMP/quota.log"; then
  fail "phase 45 rewrote an unchanged query quota override"
fi
assert_contains "$TMP/quota.out" "already 51200 MiB; not written"
for quota_case in different failed empty malformed; do
  case "$quota_case" in
    different) FAKE_QUOTA_LIST="$(quota_metric_json 40960)" run_quota_case ;;
    failed) FAKE_QUOTA_LIST_FAIL=1 run_quota_case ;;
    empty) FAKE_QUOTA_LIST='[]' run_quota_case ;;
    malformed) FAKE_QUOTA_LIST='{not json' run_quota_case ;;
  esac
  grep -q 'alpha services quota update --consumer=projects/123456789012 .*--value=51200' "$TMP/quota.log" || \
    fail "phase 45 skipped the quota write after a $quota_case read"
  grep -F 'alpha services quota update ' "$TMP/quota.log" | \
    grep -Fq -- '--metric=bigquery.googleapis.com/quota/query/usage --unit=1/d/{project}/{user} --value=51200 ' || \
    fail "phase 45 wrote the quota override without the per-user daily unit after a $quota_case read"
  if grep -F 'alpha services quota update ' "$TMP/quota.log" | grep -Fq -- '--dimensions'; then
    fail "phase 45 still requests a per-principal quota dimension (unsupported live)"
  fi
done
# The quota alert the plan creates: the policy file it sends watches the
# consumer_quota series of BigQuery (the service is a resource label there, not
# a metric label) and counts the true samples of the BOOL quota/exceeded gauge.
quota_policy="$TMP/phase45-plan/ci-quota-alert.json"
grep -Eq "^PLAN  gcloud monitoring policies create --project=test-pmax-project --policy-from-file=$quota_policy --quiet" \
  "$TMP/phase45-plan.out" || fail "phase 45 plan does not create the quota alert from $quota_policy"
uv run python - "$quota_policy" <<'PY_QUOTA_ALERT' || fail "phase 45 quota alert policy is wrong"
import json
import sys

policy = json.load(open(sys.argv[1], encoding="utf-8"))
exceeded = [c["conditionThreshold"] for c in policy["conditions"]
            if 'metric.type="serviceruntime.googleapis.com/quota/exceeded"' in c["conditionThreshold"]["filter"]]
assert len(exceeded) == 1, policy
condition = exceeded[0]
terms = condition["filter"].split(" AND ")
assert 'resource.type="consumer_quota"' in terms, condition["filter"]
assert 'resource.label."service"="bigquery.googleapis.com"' in terms, condition["filter"]
assert 'metric.label."quota_metric"="bigquery.googleapis.com/quota/query/usage"' in terms, condition["filter"]
assert 'metric.label."service"' not in condition["filter"], condition["filter"]
aligners = [a["perSeriesAligner"] for a in condition["aggregations"]]
assert aligners == ["ALIGN_COUNT_TRUE"], aligners
PY_QUOTA_ALERT

# Phase 50 on its own, planned for a local build in a region other than the
# ladder's: the credential helper is set up for that region's registry before
# the build pushes to it.
: >"$TMP/phase50-plan.log"
: >"$TMP/phase50-plan-docker.log"
mkdir -p "$TMP/phase50-plan"
PATH="$TMP/bin:$PATH" FAKE_GCLOUD_LOG="$TMP/phase50-plan.log" FAKE_DOCKER_LOG="$TMP/phase50-plan-docker.log" \
PLAN=1 UPGRADE=0 PROJECT=test-pmax-project REGION=us-central1 WORK_DIR="$TMP/phase50-plan" \
PHASE_STATE="$TMP/phase50-plan/phase-state.env" PMAX_BUILD_MODE=local PMAX_IMAGE_TAG=test-tag \
BUILD_SA=pmax-build@test-pmax-project.iam.gserviceaccount.com \
RUNTIME_SA=pmax-runtime@test-pmax-project.iam.gserviceaccount.com CONFIG_URI=gs://test-config-bucket/test.yaml \
REPORT_BUCKET=test-report-bucket SECRET_NAME=pmax-google-ads SECRET_VERSION=7 \
  run_ladder_phase "$PHASES/50-build-deploy.sh" >"$TMP/phase50-plan.out" 2>&1 || \
  fail "phase 50 plan failed: $(cat "$TMP/phase50-plan.out")"
[[ ! -s "$TMP/phase50-plan.log" && ! -s "$TMP/phase50-plan-docker.log" ]] || fail "phase 50 plan ran gcloud or docker"
helper_line="$(grep -nxF 'PLAN  gcloud auth configure-docker us-central1-docker.pkg.dev --quiet ' "$TMP/phase50-plan.out" | cut -d: -f1 || true)"
build_line="$(grep -nE '^PLAN  docker buildx build .*--push --tag us-central1-docker\.pkg\.dev/test-pmax-project/pmax-pack/pmax-pack:test-tag ' \
  "$TMP/phase50-plan.out" | cut -d: -f1 || true)"
[[ "$helper_line" =~ ^[0-9]+$ ]] || \
  fail "phase 50 must configure the credential helper for the region's registry: $(cat "$TMP/phase50-plan.out")"
[[ "$build_line" =~ ^[0-9]+$ ]] || fail "phase 50 local plan prints no build of the region's image"
(( helper_line < build_line )) || fail "phase 50 must configure the Artifact Registry credential helper before the push"

# Cloud Build uploads the source tree filtered by .gcloudignore, so every path
# the Docker context keeps off the build (credentials included) stays off it too.
while IFS= read -r ignore_pattern; do
  [[ -z "$ignore_pattern" || "$ignore_pattern" == \#* ]] && continue
  grep -qxF -- "$ignore_pattern" "$ROOT/.gcloudignore" || \
    fail ".gcloudignore must exclude $ignore_pattern (Cloud Build uploads the source with it)"
done < "$ROOT/.dockerignore"

for split_suite in lib.sh test_deploy_review.sh test_deploy_first_run.sh; do
  [[ -f "$ROOT/deploy/tests/$split_suite" ]] || \
    fail "deploy harness split is missing $split_suite"
done
# make deploy-test runs every deploy harness.
# In an environment of its own: make refuses the selectors that a run of this
# file by hand may have set.
env -i PATH="$PATH" HOME="$HOME" make -n --no-print-directory -C "$ROOT" deploy-test \
  >"$TMP/make-deploy-test.out" 2>&1 || fail "make -n deploy-test failed: $(cat "$TMP/make-deploy-test.out")"
for harness in test_deploy_plan.sh test_deploy_rehearsal.sh test_deploy_review.sh test_deploy_first_run.sh test_deploy_live_ladder.sh; do
  grep -Eq "^bash deploy/tests/$harness( |$)" "$TMP/make-deploy-test.out" || \
    fail "make deploy-test does not run $harness: $(cat "$TMP/make-deploy-test.out")"
done

# lib.sh drops inherited ladder inputs and gcloud properties and keeps the
# harness's own PMAX_TEST_* knobs.
env PMAX_CONFIG=leaked-config CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT=leaked-identity \
  PMAX_TEST_KEEP=kept bash -c 'source "$0"
    [[ -z "${PMAX_CONFIG+x}" ]] || { echo "PMAX_CONFIG leaked"; exit 1; }
    [[ -z "${CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT+x}" ]] || { echo "CLOUDSDK_* leaked"; exit 1; }
    [[ "${PMAX_TEST_KEEP:-}" == kept ]] || { echo "PMAX_TEST_* was dropped"; exit 1; }' \
  "$ROOT/deploy/tests/lib.sh" >"$TMP/env-scrub.out" 2>&1 || \
  fail "lib.sh environment scrub: $(cat "$TMP/env-scrub.out")"

[[ "$skip_rehearsal" == 1 ]] || bash "$ROOT/deploy/tests/test_deploy_rehearsal.sh"

check_suite_ledger alert-image u11 u18
echo "PASS: deploy plan output, refusals, migration, retention, phase-25 pointer, phase-80 parity, and CI contracts"
