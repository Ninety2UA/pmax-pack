#!/usr/bin/env bash
# Retained contracts: plan output, refusals, phase-25 pointer, phase-80 parity, and CI.
set -euo pipefail

# shellcheck source=lib.sh
# shellcheck disable=SC1091
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
# Document pins: tests/unit/test_deploy_documents.py.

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
    unittest.main(argv=['immutable-alert-image'], verbosity=2)
PY_ALERT_IMAGE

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
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import unittest
import yaml
from pmax_pack.config import load_config

root, base = map(Path, sys.argv[1:])
sys.path.insert(0, str(root / 'deploy/lib'))
import rollback_release  # noqa: E402


class MigrationRetentionDeployTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.directory.cleanup)
        self.work = Path(self.directory.name)
        self.bin = self.work / 'bin'
        self.bin.mkdir()
        self.log = self.work / 'calls.jsonl'
        self.signed = self.work / 'signed.yaml'
        self.signed.write_text('decision: approved\n')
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
            'PMAX_SIGNED_REVIEW': '', 'PMAX_IMAGE_REF': '',
            'PMAX_EXECUTION_MAX_POLLS': '1', 'PMAX_EXECUTION_POLL_SECONDS': '0',
            'RUNTIME_SA': 'pmax-runtime@test-pmax-project.iam.gserviceaccount.com',
            'DATASET_RAW': 'pmax_raw', 'DATASET_MARTS': 'pmax_marts',
            'DATASET_OPS': 'pmax_ops', 'DATASET_VERIFY': 'pmax_marts_verify',
            'DATASET_REPORTING': 'pmax_reporting', 'DATASET_REPORTING_VERIFY': 'pmax_reporting_verify',
            'DATASET_SNAPSHOTS': 'pmax_snapshots',
            'STORAGE': 'window', 'REPORTING_WINDOW_DAYS': '90', 'REVIEW_RECORDED': '1',
            'PMAX_ANCHOR_CHECKOUT': str(root), 'PMAX_ANCHOR_CONFIG': str(self.config),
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
import json, os
from google.cloud import bigquery
class FakeDryJob:
    errors = None
class FakeDryClient:
    def __init__(self, project=None, location=None):
        with open(os.environ["U11_LOG"], "a") as stream:
            stream.write(json.dumps({"command": "bq_client", "args": [project, location]}) + "\\n")
    def query(self, sql, job_config=None):
        with open(os.environ["U11_LOG"], "a") as stream:
            stream.write(json.dumps({"command": "bq_dry", "args": [sql], "dry_run": job_config.dry_run,
                "cap": job_config.maximum_bytes_billed, "labels": job_config.labels,
                "params": sorted(p.name for p in job_config.query_parameters)}) + "\\n")
        if os.environ.get("U11_FAULT") == "dry_invalid":
            raise RuntimeError("400 injected dry-run validation error")
        return FakeDryJob()
bigquery.Client = FakeDryClient
"""
            code = prelude + '\nexec(compile(' + repr(code) + ', "<migration-dry>", "exec"))'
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
        sys.exit(subprocess.run([os.environ['U11_REAL_UV'], *args], input=code, text=True).returncode)
    os.execv(os.environ['U11_REAL_UV'], ['uv', *args])
if command == 'git':
    if len(args) == 4 and args[0] == '-C' and args[2:] == ['rev-parse', 'HEAD']:
        print(('c' if fault == 'wrong_anchor' else 'b' if fault == 'public_anchor' else 'a') * 40); sys.exit(0)
    if len(args) == 4 and args[0] == '-C' and args[2:] == ['rev-parse', 'HEAD:./']:
        print('d' * 40); sys.exit(0)
    if args[2:] == ['status', '--porcelain', '--untracked-files=all']:
        paths = {'anchor_tracked': ' M README.md',
                 'anchor_untracked_src': '?? src/pmax_pack/injected.py',
                 'anchor_untracked_deploy': '?? deploy/injected.sh',
                 'anchor_untracked_root': '?? unexpected.txt'}
        if fault in paths: print(paths[fault])
        elif fault == 'anchor_status_error': sys.exit(3)
        sys.exit(0)
    sys.exit(2)
if command == 'gcloud':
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
        if os.environ.get('UPGRADE') == '0': sys.exit(1)
        print(os.environ['IMAGE_REF'] if 'containers[0].image' in text else 'pmax-pack-daily')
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
        if args[3].endswith('/lease.json'):
            if fault in ('lease', 'expired_lease', 'lease_malformed', 'lease_execution'): print('{"generation":"7"}')
            elif fault == 'lease_unreadable': print('permission denied', file=sys.stderr); sys.exit(1)
            else: print('ERROR: 404 NotFoundException', file=sys.stderr); sys.exit(1)
        elif fault == 'resume_config_absent':
            print('ERROR: 404 NotFoundException: config object not found', file=sys.stderr); sys.exit(1)
        elif fault == 'resume_config_unreadable':
            print('ERROR: 403 permission denied', file=sys.stderr); sys.exit(1)
        else:
            if fault == 'config_generation_drift':
                calls = [json.loads(line) for line in Path(os.environ['U11_LOG']).read_text().splitlines()]
                reads = sum(call['command'] == 'gcloud' and call['args'][:3] == ['storage', 'objects', 'describe']
                            and not call['args'][3].endswith('/lease.json') for call in calls)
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
        if fault in ('execution', 'lease_execution'): print('[{"metadata":{"name":"running"},"status":{"succeededCount":1}}]')
        else: print('[{"metadata":{"name":"done"},"status":{"completionTime":"2026-09-18T00:00:00Z","succeededCount":1}}]')
    else:
        print('unsupported gcloud leaf: ' + text, file=sys.stderr); sys.exit(2)
    sys.exit(0)
if command == 'bq':
    if 'query' not in args: sys.exit(2)
    import re
    cleared = re.findall(r'ALTER TABLE IF EXISTS `([^`]+)` SET OPTIONS \(partition_expiration_days = NULL\)', text)
    if cleared:
        state_path = Path(os.environ['U11_STATE'])
        options = json.loads(state_path.read_text())
        options.update({table: None for table in cleared if table in options})
        state_path.write_text(json.dumps(options))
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
        env = {**self.env, **defaults, **values}
        # Each isolated invocation models a driver run with its own scratch directory.
        Path(env['WORK_DIR']).mkdir(exist_ok=True)
        return subprocess.run(['bash', '-c', 'set -euo pipefail; source "$1"; source "$2"\n' + extra,
                               'bash', str(self.functions), str(root / 'deploy/phases' / phase)],
                              env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                              stdin=subprocess.DEVNULL)

    def calls(self):
        return [json.loads(line) for line in self.log.read_text().splitlines()] if self.log.exists() else []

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

    def test_signed_pass_requires_image_before_any_cloud_call(self):
        result = subprocess.run(['bash', str(root / 'deploy/deploy.sh'), '--project', self.env['PROJECT'],
                                 '--region', self.env['REGION'], '--config-uri', self.env['CONFIG_URI'],
                                 '--credential-file', self.env['CREDENTIAL_FILE'], '--plan'],
                                env={**self.env, 'PMAX_SIGNED_REVIEW': 'signed.json'},
                                stdin=subprocess.DEVNULL, capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('PMAX_IMAGE_REF', result.stdout + result.stderr)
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

    def test_phase68_adds_exactly_the_columns_the_rollback_declares(self):
        # deploy/lib/rollback_release.py declares what this release adds, and
        # the rehearsal and the rollback drop exactly that, so phase 68 adds
        # exactly those columns, in that order. cohort_counting came with
        # v2.1.0, which writes it, so a rollback to v2.1.0 keeps it.
        result = self.run_phase('68-migration.sh', PLAN='1', PMAX_MIGRATION_REVIEWED='0')
        self.assertEqual(result.returncode, 0, result.stdout)
        roles = {'pmax_marts': 'marts', 'pmax_raw': 'raw'}
        added = [(roles[dataset], table, column, kind) for dataset, table, column, kind in re.findall(
            r'ALTER TABLE `test-pmax-project\.(\w+)\.(\w+)` ADD COLUMN IF NOT EXISTS (\w+) (\w+);',
            result.stdout.replace('\\', ''))]
        self.assertEqual(tuple(row for row in added if row[2] != 'cohort_counting'),
                         rollback_release.ADDED_COLUMNS)
        self.assertEqual(sum(row[2] == 'cohort_counting' for row in added), 6)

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

    def rehearsal(self, **updates):
        """Phase 88's passed rehearsal and phase 85's validated review."""
        directory = self.work / 'deployments' / self.env['PROJECT']
        path = directory / f'rehearsal-evidence-{self.RETENTION_KEY}.json'
        path.parent.mkdir(parents=True, exist_ok=True)
        (directory / f'signed-review-validation-{self.RETENTION_KEY}.json').write_text(json.dumps({
            'validated': True, 'decision': 'GO', 'image_digest': self.RETENTION_IMAGE,
            'run_id': 'first-run-fixture'}))
        path.write_text(json.dumps({
            'image_digest': self.RETENTION_IMAGE, 'rehearsal_passed': True,
            'option_map_asserted': True, 'never_expire_asserted': True,
            'anchor_rebuild_passed': True, 'twin_restored': True, 'anchor_hard_failures': 0,
            'anchor_report_uri': 'gs://test-report-bucket/reports/test-pmax-project/rebuild.md',
            'anchor_rehearsal_applicable': True, 'anchor_source_commit': 'a' * 40,
            'anchor_digest': 'test-image@sha256:anchor', 'anchor_source_kind': 'private',
            'looker_probes_passed': True, 'confirmed_value': self.env['PMAX_RETENTION_CONFIRMED'],
            'target_dataset': 'pmax_marts_verify', **updates,
        }))
        return path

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

    def test_pass2_preflight_refuses_each_input_before_later_phases(self):
        self.anchor_record()
        self.alert_proof()
        self.assertNotIn('LADDER_GENERATION', self.env)
        valid = {'PLAN': '1', 'CONFIG_FILE': '', 'CONFIG_LOCAL': str(self.work / 'validated.yaml'),
                 'PMAX_CONFIRMED_PHASES':'68-migration,89-retention,95-resume',
                 'PMAX_SIGNED_REVIEW': str(self.signed), 'PMAX_ALERT_CONFIRMED': '1',
                 'PMAX_SKIPPED_ALERT_SILENT': '1', 'PMAX_NOTIFICATION_CHANNEL': 'test-channel'}
        for key, value in [('PMAX_RETENTION_CONFIRMED', '90'), ('PMAX_ALERT_CONFIRMED', ''),
                           ('PMAX_SKIPPED_ALERT_SILENT', '')]:
            with self.subTest(key=key):
                result = self.run_phase('00-preflight.sh', **{**valid, key: value})
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('signed pass requires ' + ('95-resume' if key == 'PMAX_CONFIRMED_PHASES' else key), result.stdout)
        result = self.run_phase('00-preflight.sh', **valid)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.set_storage('incremental')
        result = self.run_phase('00-preflight.sh', **valid)
        self.assertEqual(result.returncode, 0, result.stdout)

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
        self.assertEqual(len(queries), 9)
        for args in queries:
            self.assertIn('--location=us-east4', args)
            self.assertIn('--headless=true', args)
            self.assertNotIn('--location=EU', args)
        self.assertEqual([c['args'] for c in self.calls() if c['command'] == 'bq_client'],
                         [['test-pmax-project', 'us-east4']])

    def test_post68_dry_run_covers_every_cohort_and_publish_insert(self):
        result = self.run_phase('68-migration.sh', U11_FAULT='expired_lease')
        self.assertEqual(result.returncode, 0, result.stdout)
        queries = [c['args'] for c in self.calls() if c['command'] == 'bq']
        live = [args[-1] for args in queries]
        self.assertFalse(any(a.startswith('--dry_run') for args in queries for a in args))
        # The fixed inventory is one script job, then the eight reporting DDL.
        self.assertEqual(len(live), 9)
        script = live[0]
        self.assertEqual(script.count('DROP VIEW IF EXISTS'), 8)
        self.assertEqual(script.count('ADD COLUMN IF NOT EXISTS cohort_counting'), 6)
        self.assertEqual(script.count('ADD COLUMN IF NOT EXISTS primary_for_goal BOOL'), 2)
        self.assertEqual(script.count('ADD COLUMN IF NOT EXISTS window_source STRING'), 1)
        self.assertEqual(script.count('SET OPTIONS (partition_expiration_days = NULL)'), 10)
        self.assertEqual(len([s for s in script.split(';') if s.strip()]), 27)
        self.assertEqual(sum('CREATE TABLE' in sql for sql in live[1:]), 8)
        self.assertTrue(all(any(a.startswith('--maximum_bytes_billed=') for a in args) for args in queries))
        # Every per-statement dry run goes through one client in one process,
        # after the live DDL and with its cap, labels and parameters.
        calls = self.calls()
        self.assertEqual([c['args'] for c in calls if c['command'] == 'bq_client'], [['test-pmax-project', 'EU']])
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
            self.assertEqual(call['params'], sorted(p for p in ('as_of', 'run_id') if '@' + p in call['args'][0]))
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
        self.assertEqual(len(reporting), 8, reporting)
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
        result = self.run_phase('68-migration.sh', U11_FAULT='dry_invalid')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('injected dry-run validation error', result.stdout)
        self.assertEqual(sum(c['command'] == 'bq_dry' for c in self.calls()), 1)
        self.assertFalse(any(c['command'] == 'uv' and 'rebuild' in c['args'] for c in self.calls()))
        path = self.work / 'deployments' / self.env['PROJECT'] / f'migration-{self.RETENTION_KEY}.json'
        self.assertFalse(path.exists())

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
        self.assertIn('phase 89 retention preview or never-expire guard failed', result.stdout)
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
        self.assertFalse(any(c['command'] in ('gcloud', 'bq', 'retention_sql') for c in self.calls()))
        for field, value in [('image_digest', 'test-image@sha256:other'), ('target_dataset', 'pmax_marts'),
                             ('confirmed_value', '90'), ('rehearsal_passed', False),
                             ('option_map_asserted', False), ('never_expire_asserted', False),
                             ('anchor_rebuild_passed', False), ('twin_restored', False),
                             ('anchor_hard_failures', 1), ('anchor_hard_failures', False),
                             ('anchor_hard_failures', 0.0), ('anchor_hard_failures', '0'),
                             ('anchor_report_uri', ''),
                             ('looker_probes_passed', False)]:
            with self.subTest(field=field):
                self.rehearsal(**{field: value})
                self.log.write_text('')
                result = self.run_phase('89-retention.sh')
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('phase-88', result.stdout)
                self.assertFalse(any(c['command'] in ('gcloud', 'bq', 'retention_sql') for c in self.calls()))
        self.rehearsal()
        self.set_storage('incremental')
        self.rehearsal()
        self.seed_options()
        result = self.run_phase('89-retention.sh')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('all NULL', result.stdout)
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


    def test_pass2_preflight_validates_anchor_before_credential_probe(self):
        self.alert_proof()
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
                 'PMAX_SIGNED_REVIEW': str(self.signed), 'PMAX_ALERT_CONFIRMED': '1',
                 'PMAX_SKIPPED_ALERT_SILENT': '1', 'PMAX_NOTIFICATION_CHANNEL': 'test-channel',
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
                self.assertFalse((self.work / 'deployments').exists())

    def test_config_generation_changes_during_verification_refuse_both_deploy_modes(self):
        for upgrade in ('0', '1'):
            with self.subTest(upgrade=upgrade):
                self.log.write_text('')
                result = self.run_phase('65-config.sh', UPGRADE=upgrade, U11_FAULT='config_generation_drift')
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('generation', result.stdout.lower())
                self.assertFalse((self.work / 'deployments').exists())


    def anchor_record(self):
        path = self.work / 'deployments' / self.env['PROJECT'] / 'rollback-anchor.txt'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('anchor_source_commit=' + 'a' * 40 + '\nanchor_public_commit=' + 'b' * 40 +
                        '\nanchor_digest=test-image@sha256:anchor\n')
        # Phase 25 recorded the image the Job ran before the candidate.
        (path.parent / 'previous-image.txt').write_text('test-image@sha256:anchor\n')
        return path

    def signed_inputs(self):
        self.anchor_record()
        self.alert_proof()
        marker = self.work/'deployments'/self.env['PROJECT']/'resume-evidence-sha256-current.json'
        completed = False
        if marker.exists():
            try:
                value = json.loads(marker.read_text())
                completed = isinstance(value, dict) and value.get('resumed') is True and value.get('generation') == 'f'*32
            except ValueError: pass
        return {'CONFIG_FILE': '', 'CONFIG_LOCAL': str(self.work / 'validated.yaml'),
                'PMAX_SIGNED_REVIEW': str(self.signed), 'PMAX_ALERT_CONFIRMED': '' if completed else '1',
                'PMAX_SKIPPED_ALERT_SILENT': '' if completed else '1', 'PMAX_NOTIFICATION_CHANNEL': 'test-channel'}

    def run_idle(self, **values):
        return subprocess.run(['bash', '-c',
            'set -euo pipefail; source "$1"; assert_ladder_idle 68-migration 1',
            'bash', str(self.functions)], env={**self.env, **values},
            stdin=subprocess.DEVNULL, capture_output=True, text=True)

    def test_assume_yes_never_authorizes_migration_or_retention(self):
        for phase in ('68-migration', '89-retention'):
            with self.subTest(phase=phase):
                result = subprocess.run(['bash', '-c', 'source "$1"; confirm_human_phase "$2"',
                    'bash', str(self.functions), phase], env={**self.env, 'ASSUME_YES': '1',
                    'PMAX_CONFIRMED_PHASES': ''}, stdin=subprocess.DEVNULL, capture_output=True, text=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(f'human-owned phase {phase} needs the operator', result.stderr)

    def test_signed_pass_requires_89_before_consuming_signature(self):
        result = self.run_phase('00-preflight.sh', **self.signed_inputs(),
                                PMAX_CONFIRMED_PHASES='68-migration,95-resume')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('signed pass requires 89-retention', result.stdout)
        self.assertFalse(any(c['command'] == 'uv' and 'probe' in c['args'] for c in self.calls()))

    def test_signed_pass_additional_inputs_have_specific_refusals(self):
        valid = self.signed_inputs()
        for key, value, needle in [
            ('PMAX_NOTIFICATION_CHANNEL', '', 'signed pass requires PMAX_NOTIFICATION_CHANNEL'),
            ('PMAX_SIGNED_REVIEW', str(self.work / 'missing.yaml'), 'PMAX_SIGNED_REVIEW must name'),
            ('PMAX_RETENTION_CONFIRMED', '90', 'signed pass requires PMAX_RETENTION_CONFIRMED=91'),
        ]:
            with self.subTest(key=key):
                result = self.run_phase('00-preflight.sh', **{**valid, key: value})
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle, result.stdout)
        self.set_storage('incremental')
        result = self.run_phase('00-preflight.sh', **valid, PMAX_RETENTION_CONFIRMED='91')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('signed pass requires PMAX_RETENTION_CONFIRMED=never', result.stdout)

    def test_first_deploy_signed_pass_does_not_require_anchor(self):
        valid = self.signed_inputs()
        result = self.run_phase('00-preflight.sh', **{**valid, 'UPGRADE': '0',
            'CONFIG_FILE': str(self.config), 'PMAX_ANCHOR_CHECKOUT': '', 'PMAX_ANCHOR_CONFIG': ''})
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertFalse(any(c['command'] == 'git' for c in self.calls()))

    def test_signed_upgrade_requires_verified_anchor_commit(self):
        result = self.run_phase('00-preflight.sh', **self.signed_inputs(), U11_FAULT='wrong_anchor')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('anchor source commit', result.stdout)
        self.assertFalse(any(c['command'] == 'uv' and 'probe' in c['args'] for c in self.calls()))

    def test_signed_upgrade_anchor_digest_is_the_pre_upgrade_image(self):
        # The Job runs the candidate: the pre-upgrade image is previous-image.txt.
        inputs = self.signed_inputs()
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
        result = self.run_phase('00-preflight.sh', **inputs, PMAX_IMAGE_REF=self.env['IMAGE_REF'] + '-candidate')
        self.assertNotIn('anchor_digest is not the image', result.stdout)
        self.assertNotIn('previous-image.txt is missing', result.stdout)

    def test_idle_gate_accepts_large_complete_execution_history(self):
        result = self.run_idle(U11_FAULT='large_execution_list')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_idle_gate_rejects_empty_or_failed_classifier(self):
        directory = self.work / 'classifier'
        directory.mkdir()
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
        result = self.run_phase('00-preflight.sh', **self.signed_inputs(),
                                PMAX_ANCHOR_CHECKOUT='', PMAX_ANCHOR_CONFIG='')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(yaml.safe_load(Path(self.env['U11_REMOTE_CONFIG']).read_text()).get('storage'), 'window')
        (record_dir / 'resume-evidence-sha256-current.json').write_text(json.dumps({
            'image_digest': self.env['IMAGE_REF'], 'generation': 'f'*32, 'resumed': True}))
        result = self.run_phase('00-preflight.sh', **self.signed_inputs(),
                                PMAX_ANCHOR_CHECKOUT='', PMAX_ANCHOR_CONFIG='')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('PMAX_ANCHOR_CHECKOUT', result.stdout)
        remote_config = Path(self.env['U11_REMOTE_CONFIG'])
        data = yaml.safe_load(remote_config.read_text())
        data.pop('storage')
        remote_config.write_text(yaml.safe_dump(data))
        result = self.run_phase('00-preflight.sh', **self.signed_inputs())
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('upgrade requires an explicit storage key', result.stdout)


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
        self.assertEqual(sum(line.startswith('EXECUTE  ') for line in result.stdout.splitlines()), 8)

    def test_anchor_cohort_preflight_requires_matching_ops_dataset(self):
        saved = self.work / 'anchor-other-ops.yaml'
        data = yaml.safe_load(self.config.read_text())
        data['datasets']['ops'] = 'pmax_rehearsal_ops'
        saved.write_text(yaml.safe_dump(data))
        result = self.run_phase('00-preflight.sh', **self.signed_inputs(), PMAX_ANCHOR_CONFIG=str(saved))
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('anchor config datasets.ops must match the current deployment', result.stdout)
        self.assertFalse(any(c['command'] == 'uv' and 'probe' in c['args'] for c in self.calls()))


    def test_signed_upgrade_accepts_recorded_public_anchor_commit(self):
        result = self.run_phase('00-preflight.sh', **self.signed_inputs(), U11_FAULT='public_anchor',
                                extra='printf "ANCHOR_KIND=%s\\n" "$ANCHOR_SOURCE_KIND"')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('ANCHOR_KIND=public', result.stdout)
        self.assertTrue(any(c['command'] == 'git' for c in self.calls()))



    def first_deploy_progress(self, stage, image=None):
        image = image or self.env['IMAGE_REF']
        key = image.rsplit('@', 1)[-1].replace(':', '-')
        directory = self.work / 'deployments' / self.env['PROJECT']
        directory.mkdir(parents=True, exist_ok=True)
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
                result = self.run_phase('00-preflight.sh', **self.signed_inputs(),
                    PMAX_ANCHOR_CHECKOUT='', PMAX_ANCHOR_CONFIG='',
                    extra='printf "CONTINUATION=%s ANCHOR_REQUIRED=%s\\n" "$FIRST_DEPLOY_CONTINUATION" "$ANCHOR_REHEARSAL_REQUIRED"')
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertIn('CONTINUATION=1 ANCHOR_REQUIRED=0', result.stdout)

    def test_continuation_missing_remote_storage_uses_window_default(self):
        self.first_deploy_progress(85)
        data = yaml.safe_load(self.config.read_text())
        data.pop('storage')
        Path(self.env['U11_REMOTE_CONFIG']).write_text(yaml.safe_dump(data))
        result = self.run_phase('00-preflight.sh', **self.signed_inputs(),
            PMAX_ANCHOR_CHECKOUT='', PMAX_ANCHOR_CONFIG='',
            extra='printf "CONTINUATION=%s STORAGE=%s\\n" "$FIRST_DEPLOY_CONTINUATION" "$STORAGE"')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('CONTINUATION=1 STORAGE=window', result.stdout)
        self.assertNotIn('storage', yaml.safe_load(Path(self.env['U11_REMOTE_CONFIG']).read_text()))

    def test_resume_completion_is_digest_bound_and_new_digest_needs_anchor(self):
        directory = self.first_deploy_progress(90)
        unrelated = directory / 'resume-evidence-sha256-older.json'
        unrelated.write_text(json.dumps({'image_digest': 'test-image@sha256:older', 'resumed': True}))
        result = self.run_phase('00-preflight.sh', **self.signed_inputs(),
                                PMAX_ANCHOR_CHECKOUT='', PMAX_ANCHOR_CONFIG='')
        self.assertEqual(result.returncode, 0, result.stdout)
        (directory / 'resume-evidence-sha256-current.json').write_text(json.dumps({
            'image_digest': self.env['IMAGE_REF'], 'generation': 'f'*32, 'resumed': True}))
        for image in (self.env['IMAGE_REF'], self.env['IMAGE_REF'].replace(':current', ':new')):
            with self.subTest(image=image):
                inputs = self.signed_inputs()
                if image != self.env['IMAGE_REF']:
                    old = self.env['IMAGE_REF']
                    self.env['IMAGE_REF'] = image
                    proof = self.alert_proof()
                    proof.rename(proof.with_name('alert-proof-sha256-new.json'))
                    self.env['IMAGE_REF'] = old
                result = self.run_phase('00-preflight.sh', **inputs,
                    IMAGE_REF=image, PMAX_IMAGE_REF=image, PMAX_ANCHOR_CHECKOUT='', PMAX_ANCHOR_CONFIG='')
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('signed pass requires PMAX_ANCHOR_CHECKOUT', result.stdout)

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
                result = self.run_phase('00-preflight.sh', **self.signed_inputs(),
                                        PMAX_ANCHOR_CHECKOUT='', PMAX_ANCHOR_CONFIG='')
                combined = result.stdout
                self.assertNotEqual(result.returncode, 0, combined)
                self.assertIn('ladder continuation state is malformed' if shape in ('list', 'malformed')
                              else 'invalid continuation completion evidence', combined)
                self.assertNotIn('Traceback', combined)
                self.assertNotIn('signed pass requires PMAX_ANCHOR_CHECKOUT', combined)

    def test_anchor_checkout_rejects_tracked_and_untracked_code(self):
        for fault in ('anchor_tracked', 'anchor_untracked_src', 'anchor_untracked_deploy', 'anchor_untracked_root'):
            with self.subTest(fault=fault):
                self.log.write_text('')
                result = self.run_phase('00-preflight.sh', **self.signed_inputs(), U11_FAULT=fault)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('anchor checkout must be clean', result.stdout)
                self.assertFalse(any(c['command'] == 'uv' and 'probe' in c['args'] for c in self.calls()))

    def test_anchor_checkout_status_errors_fail_closed(self):
        for fault in ('anchor_status_error',):
            with self.subTest(fault=fault):
                result = self.run_phase('00-preflight.sh', **self.signed_inputs(), U11_FAULT=fault)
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
                   '--config-uri', self.env['CONFIG_URI'], '--credential-file', str(self.signed)]
        env = {**self.env, 'PMAX_CONFIRMED_PHASES': ','.join(p for p in specs if p != '85-review')}
        (phases / '75-lease-drill.sh').write_text('record_pass1_skipped_execution() { :; }\n')
        (phases / '95-resume.sh').write_text('return 1\n')
        result = subprocess.run(command, env=env, text=True, capture_output=True, stdin=subprocess.DEVNULL)
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(marker.exists())
        (phases / '95-resume.sh').write_text(':\n')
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



    def alert_proof(self, **changes):
        key=self.env['IMAGE_REF'].rsplit('@',1)[-1].replace(':','-')
        path = self.work / 'deployments' / self.env['PROJECT'] / f'alert-proof-{key}.json'
        path.parent.mkdir(parents=True, exist_ok=True)
        state_path = path.parent/'ladder-continuation.json'
        if not state_path.exists():
            # Preflight validates the active generation before accepting flags.
            first_deploy = (path.parent/'first-run-evidence-sha256-current.json').exists()
            self.seed_continuation(upgrade=not first_deploy)
            state = json.loads(state_path.read_text()); state['baselines'] = {}
            state_path.write_text(json.dumps(state))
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
        return path

    def test_followup_signed_pass_without_flags_reaches_alert_and_stops_at_resume(self):
        inputs = {**self.signed_inputs(), 'PLAN': '0', 'PMAX_ALERT_CONFIRMED': '',
                  'PMAX_SKIPPED_ALERT_SILENT': '', 'PMAX_CONFIRMED_PHASES': '68-migration,89-retention'}
        proof=self.alert_proof()
        proof.unlink()
        proof.with_name('alert-submission-sha256-current.json').unlink()
        result = self.run_phase('00-preflight.sh', **inputs)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.lease_proof()
        result = self.run_phase('90-alert.sh', PMAX_NOTIFICATION_CHANNEL='test-channel',
                                PMAX_ALERT_CONFIRMED='', PMAX_SKIPPED_ALERT_SILENT='')
        self.assertEqual(result.returncode, 0, result.stdout)
        proof = json.loads((self.work / 'deployments' / self.env['PROJECT'] / 'alert-proof-sha256-current.json').read_text())
        self.assertEqual(proof['failed_execution_id'], 'failed-probe-execution')
        self.assertEqual(sum(c['args'][:3] == ['run','jobs','execute'] for c in self.calls()), 1)
        self.assertEqual(proof['skipped_execution_id'], 'skipped-pass1-execution')
        result = self.run_phase('95-resume.sh', UPGRADE='0', ALERT_PROVEN='1')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('95-resume requires PMAX_ALERT_CONFIRMED=1 after alert-proof', result.stdout)
        self.assertFalse(any(c['args'][:3] == ['scheduler', 'jobs', 'resume'] for c in self.calls()))

    def test_phase90_fresh_drill_requires_an_idle_ladder(self):
        # A new drill execution starts only on an idle ladder.
        proof = self.alert_proof()
        proof.unlink()
        proof.with_name('alert-submission-sha256-current.json').unlink()
        self.lease_proof()
        for fault, needle in (('execution', '90-alert refuses a running execution'), ('lease', 'live lease')):
            with self.subTest(fault=fault):
                self.log.write_text('')
                result = self.run_phase('90-alert.sh', PMAX_NOTIFICATION_CHANNEL='test-channel', U11_FAULT=fault)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(needle, result.stdout)
                self.assertFalse(any(c['args'][:3] == ['run', 'jobs', 'execute'] for c in self.calls()))
        # The plan shows the idle check before the drill execution.
        self.log.write_text('')
        plan = self.run_phase('90-alert.sh', PLAN='1', PMAX_NOTIFICATION_CHANNEL='test-channel')
        self.assertEqual(plan.returncode, 0, plan.stdout)
        idle = plan.stdout.index('PLAN  90-alert refuses unless PAUSED, no live lease')
        self.assertLess(idle, plan.stdout.index('PLAN  gcloud run jobs execute pmax-pack-daily'))
        self.assertFalse(any(c['args'][:3] == ['run', 'jobs', 'execute'] for c in self.calls()))

    def test_followup_flags_without_prior_alert_proof_refuse(self):
        inputs = self.signed_inputs()
        self.alert_proof().unlink()
        result = self.run_phase('00-preflight.sh', **inputs)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('alert confirmation flags require an existing alert-proof', result.stdout)
        result = self.run_phase('95-resume.sh', UPGRADE='0', ALERT_PROVEN='1',
                                PMAX_ALERT_CONFIRMED='1', PMAX_SKIPPED_ALERT_SILENT='1')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('alert-proof', result.stdout)
        self.assertFalse(any(c['args'][:3] == ['scheduler', 'jobs', 'resume'] for c in self.calls()))

    def test_followup_existing_proof_and_later_flags_resume_without_new_drill(self):
        proof = self.alert_proof()
        before = proof.read_bytes()
        result = self.run_phase('90-alert.sh',
            extra='source "$PHASE_ROOT/95-resume.sh"', UPGRADE='0',
            PMAX_NOTIFICATION_CHANNEL='test-channel', PMAX_ALERT_CONFIRMED='1', PMAX_SKIPPED_ALERT_SILENT='1')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(proof.read_bytes(), before)
        self.assertFalse(any(c['args'][:3] == ['run', 'jobs', 'execute'] for c in self.calls()))
        self.assertTrue(any(c['args'][:3] == ['scheduler', 'jobs', 'resume'] for c in self.calls()))

    def test_resume_sets_scheduler_retries_after_the_missed_night_policy_and_before_resume(self):
        self.alert_proof()
        flags = {'UPGRADE': '0', 'ALERT_PROVEN': '1', 'PMAX_ALERT_CONFIRMED': '1', 'PMAX_SKIPPED_ALERT_SILENT': '1'}
        # Without phase 90's missed-night policy the job keeps no retries and stays paused.
        result = self.run_phase('95-resume.sh', U11_FAULT='success_metric_missing', **flags)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('requires the missed-night alert policy of phase 90', result.stdout)
        self.assertFalse(any(c['args'][:3] in (['scheduler', 'jobs', 'update'], ['scheduler', 'jobs', 'resume'])
                             for c in self.calls()))
        self.log.write_text('')
        result = self.run_phase('95-resume.sh', **flags)
        self.assertEqual(result.returncode, 0, result.stdout)
        steps = [c['args'] for c in self.calls()
                 if c['args'][:3] in (['monitoring', 'policies', 'list'], ['scheduler', 'jobs', 'update'],
                                      ['scheduler', 'jobs', 'resume'])]
        self.assertEqual([s[:3] for s in steps], [['monitoring', 'policies', 'list'], ['scheduler', 'jobs', 'update'],
                                                  ['scheduler', 'jobs', 'resume']])
        self.assertIn("--filter=displayName='pMax pack missed daily run'", steps[0])
        self.assertEqual(steps[1][3:5], ['http', 'pmax-pack-daily'])
        for retry_flag in ('--attempt-deadline=60s', '--max-retry-attempts=3', '--min-backoff=15s',
                           '--max-backoff=60s', '--max-retry-duration=0s'):
            self.assertIn(retry_flag, steps[1])

    def test_resume_refuses_a_disabled_or_unset_missed_night_policy_without_retries_or_resume(self):
        self.alert_proof()
        flags = {'UPGRADE': '0', 'ALERT_PROVEN': '1', 'PMAX_ALERT_CONFIRMED': '1', 'PMAX_SKIPPED_ALERT_SILENT': '1'}
        for fault, reading in (('missed_policy_disabled', 'enabled=False'), ('missed_policy_unset', 'enabled=unset')):
            with self.subTest(fault=fault):
                self.log.write_text('')
                result = self.run_phase('95-resume.sh', U11_FAULT=fault, **flags)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("missed-night alert policy 'pMax pack missed daily run' (test-policy) of phase 90"
                              " to be enabled", result.stdout)
                self.assertIn(reading, result.stdout)
                self.assertIn('gcloud monitoring policies update test-policy --project=', result.stdout)
                self.assertFalse(any(c['args'][:3] in (['scheduler', 'jobs', 'update'], ['scheduler', 'jobs', 'resume'])
                                     for c in self.calls()))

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
                result = self.run_phase('68-migration.sh', U11_FAULT=fault)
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
        (directory / f"observation-before-sha256-current-{'f' * 32}-pass2.json").write_text(json.dumps(active))
        self.seed_continuation()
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
                (directory / f"observation-before-sha256-current-{'f' * 32}-pass1.json").write_text(json.dumps(before_triple))
                (directory / 'observation-before.json').write_text(json.dumps(before_triple))
                self.seed_continuation()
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

    def test_followup_pass1_skip_record_binds_execution_and_is_preserved(self):
        command = ['bash', '-c', 'set -euo pipefail; source "$1"; record_pass1_skipped_execution',
                   'bash', str(self.functions)]
        env = {**self.env, 'LADDER_GENERATION':'f'*32, 'PMAX_ENV':'prod', 'LEASE_PHASE_STARTED_AT':'2026-09-18T00:00:00Z',
               'OWNER_RUN_ID':'ldo-fixture', 'OWNER_EXECUTION':'owner-fixture',
               'CONTENDER_RUN_ID':'ldc-fixture', 'CONTENDER_EXECUTION':'contender-fixture'}
        result = subprocess.run(command, env=env, text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stdout+result.stderr)
        path = self.work / 'deployments' / self.env['PROJECT'] / 'lease-drill-evidence-sha256-current-pass1.json'
        record = json.loads(path.read_text())
        self.assertEqual(record['skipped_execution_id'], 'contender-fixture')
        original = path.read_bytes()
        retry_env = {**env, 'LADDER_PASS_NUMBER': '2', 'CONTENDER_EXECUTION': 'later-contender'}
        for field in ('LEASE_PHASE_STARTED_AT', 'OWNER_RUN_ID', 'CONTENDER_RUN_ID'):
            retry_env.pop(field)
        result = subprocess.run(command, env=retry_env, text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stdout+result.stderr)
        self.assertEqual(path.read_bytes(), original)



    def test_followup_unsigned_preset_flags_refuse_before_proof(self):
        result = self.run_phase('00-preflight.sh', PMAX_SIGNED_REVIEW='', CONFIG_FILE='',
            CONFIG_LOCAL=str(self.work/'validated.yaml'), PMAX_ALERT_CONFIRMED='1',
            PMAX_SKIPPED_ALERT_SILENT='1')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('alert confirmation flags require an existing alert-proof', result.stdout)

    def preflight(self, **values):
        env = {'PMAX_SIGNED_REVIEW': '', 'CONFIG_LOCAL': str(self.work / 'validated.yaml'),
               'PMAX_ALERT_CONFIRMED': '', 'PMAX_SKIPPED_ALERT_SILENT': '', **values}
        return self.run_phase('00-preflight.sh', **env)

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
        self.seed_continuation(upgrade=False, pass_number=1)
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
        # A first deploy that stopped after phase 50 created
        # the job but before it bound the image has no first-deploy
        # continuation, so only the pending marker tells phase 00 this is
        # still a first deploy, and an omitted storage key takes the default.
        self.seed_continuation(upgrade=False, pass_number=1)
        record = self.work / 'deployments' / self.env['PROJECT'] / 'ladder-continuation.json'
        record.write_text(json.dumps(dict(json.loads(record.read_text()), image_ref=None)))
        document = yaml.safe_load(self.config.read_text())
        document.pop('storage', None)
        self.config.write_text(yaml.safe_dump(document, sort_keys=False))
        result = self.preflight(UPGRADE='0', U11_FAULT='resume_config_absent')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn('(resume before phase 65)', result.stdout)
        self.assertNotIn('upgrade requires an explicit storage key', result.stdout)
        validated = yaml.safe_load((self.work / 'validated.yaml').read_text())
        self.assertEqual(validated.get('storage'), 'window')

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
                    self.seed_continuation(upgrade=upgrade, pass_number=1)
                for number in (1, 2) if upgrade else ():
                    (records / f"observation-before-sha256-current-{'f' * 32}-pass{number}.json").write_text('[]')
                result = self.preflight(UPGRADE='1' if name == 'explicit --upgrade' else '0',
                                        U11_FAULT=fault or 'resume_present')
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(message, result.stdout)
                self.assertNotIn('Config source', result.stdout)

    def test_followup_completed_without_failed_tasks_cannot_prove_alert(self):
        self.lease_proof()
        result = self.run_phase('90-alert.sh', U11_FAULT='alert_no_failed_tasks',
            PMAX_NOTIFICATION_CHANNEL='test-channel')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('positive failed-task count', result.stdout)
        self.assertFalse((self.work/'deployments'/self.env['PROJECT']/'alert-proof-sha256-current.json').exists())



    def seed_continuation(self, directory=None, upgrade=True, pass_number=2):
        from datetime import datetime, timezone
        directory = directory or self.work
        records = directory / 'deployments' / self.env['PROJECT']
        records.mkdir(parents=True, exist_ok=True)
        (records / 'ladder-continuation.json').write_text(json.dumps({
            'version':1, 'project':self.env['PROJECT'], 'region':self.env['REGION'],
            'generation':'f'*32, 'repository_head_commit':'a'*40, 'pass_number':pass_number,
            'image_ref':self.env['IMAGE_REF'], 'upgrade':upgrade,
            'baselines':({'1':f"observation-before-sha256-current-{'f' * 32}-pass1.json",
                          '2':f"observation-before-sha256-current-{'f' * 32}-pass2.json"} if upgrade else {}),
            'started_at':datetime.now(timezone.utc).isoformat()}))

    def test_r2_missing_pass1_is_named_refusal_without_active_fallback(self):
        self.alert_proof()
        directory = self.work / 'deployments' / self.env['PROJECT']
        active = [{'row_count':'1', 'observed_days':'1', 'latest_observed_day':'2026-09-01'}]
        (directory / 'observation-before.json').write_text(json.dumps(active))
        (directory / f"observation-before-sha256-current-{'f' * 32}-pass2.json").write_text(json.dumps(active))
        result = self.run_phase('95-resume.sh', ALERT_PROVEN='1', PMAX_ALERT_CONFIRMED='1',
            PMAX_SKIPPED_ALERT_SILENT='1', OBSERVATION_SQL='SELECT row_count FROM raw_observations')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('first-pass observation baseline is missing', result.stdout)
        self.assertNotIn('Traceback', result.stdout)
        self.assertFalse(any(c['args'][:3] == ['scheduler','jobs','resume'] for c in self.calls()))

    def test_r2_pass2_missing_skipped_record_refuses_before_query(self):
        command = ['bash', '-c', 'set -euo pipefail; source "$1"; record_pass1_skipped_execution',
                   'bash', str(self.functions)]
        env = {**self.env, 'LADDER_GENERATION':'f'*32, 'LADDER_PASS_NUMBER':'2', 'PMAX_ENV':'prod',
               'LEASE_PHASE_STARTED_AT':'2026-09-18T00:00:00Z',
               'OWNER_RUN_ID':'ldo-fixture', 'OWNER_EXECUTION':'owner-fixture',
               'CONTENDER_RUN_ID':'ldc-fixture', 'CONTENDER_EXECUTION':'contender-fixture'}
        result = subprocess.run(command, env=env, text=True, capture_output=True)
        self.assertNotEqual(result.returncode, 0, result.stdout+result.stderr)
        self.assertIn('pass-1 SKIPPED execution evidence is missing', result.stderr)
        self.assertFalse(any(c['command']=='bq' for c in self.calls()))
        self.assertFalse((self.work/'deployments'/self.env['PROJECT']/'lease-drill-evidence-sha256-current-pass1.json').exists())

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

    def run_pty(self, command, env, answer=None):
        import errno
        import pty
        import select
        import time
        master, slave = pty.openpty()
        process = subprocess.Popen(command, env=env, stdin=slave, stdout=slave, stderr=slave)
        os.close(slave)
        output = bytearray()
        sent = False
        deadline = time.monotonic() + 20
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
                if process.poll() is not None and not ready: break
            if process.poll() is None:
                try: process.wait(timeout=2)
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
                    {**self.env,'LADDER_GENERATION':'f'*32,'PMAX_CONFIRMED_PHASES':'','PMAX_ALERT_CONFIRMED':'',
                     'PMAX_SKIPPED_ALERT_SILENT':''}, answer)
                if answer=='no':
                    self.assertNotEqual(result.returncode,0,result.stdout)
                    self.assertIn('FLAGS=unset/unset',result.stdout)
                else:
                    self.assertEqual(result.returncode,0,result.stdout)
                    self.assertIn('FLAGS=1/1',result.stdout)

    def test_r2_listed_resume_tty_preflight_requires_flags(self):
        inputs={**self.signed_inputs(), 'PMAX_ALERT_CONFIRMED':'', 'PMAX_SKIPPED_ALERT_SILENT':'',
                'PMAX_CONFIRMED_PHASES':'68-migration,89-retention,95-resume'}
        result=self.run_pty(['bash','-c','set -euo pipefail; source "$1"; source "$2"',
            'bash',str(self.functions),str(root/'deploy/phases/00-preflight.sh')],{**self.env,**inputs})
        self.assertNotEqual(result.returncode,0,result.stdout)
        self.assertIn('PMAX_ALERT_CONFIRMED=1',result.stdout)
        inputs.update(PMAX_ALERT_CONFIRMED='1', PMAX_SKIPPED_ALERT_SILENT='1')
        result=self.run_pty(['bash','-c','set -euo pipefail; source "$1"; source "$2"',
            'bash',str(self.functions),str(root/'deploy/phases/00-preflight.sh')],{**self.env,**inputs})
        self.assertEqual(result.returncode,0,result.stdout)

    def test_r2_flags_without_listed_resume_or_proof_refuse_before_mutation(self):
        result=self.run_phase('00-preflight.sh', PMAX_SIGNED_REVIEW='', CONFIG_FILE='',
            CONFIG_LOCAL=str(self.work/'validated.yaml'), PMAX_ALERT_CONFIRMED='1',
            PMAX_SKIPPED_ALERT_SILENT='1', PMAX_CONFIRMED_PHASES='68-migration,89-retention')
        self.assertNotEqual(result.returncode,0,result.stdout)
        self.assertFalse(any(c['command']=='bq' or c['args'][:3]==['run','jobs','execute']
                             for c in self.calls()))

    def make_followup_driver(self, *, real25=False, proof=False, signed=False):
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
        (phases/'75-lease-drill.sh').write_text('''LEASE_PHASE_STARTED_AT=2026-09-18T00:00:00Z
OWNER_RUN_ID=ldo-fixture
OWNER_EXECUTION=owner-fixture
CONTENDER_RUN_ID=ldc-fixture
CONTENDER_EXECUTION=contender-fixture
''')
        (phases/'90-alert.sh').write_text('source "$U11_SOURCE_ROOT/deploy/phases/90-alert.sh"\n')
        (phases/'execution-poll.sh').symlink_to(root/'deploy/phases/execution-poll.sh')
        (phases/'95-resume.sh').write_text('source "$U11_SOURCE_ROOT/deploy/phases/95-resume.sh"\n')
        records=ladder/'deployments'/self.env['PROJECT']; records.mkdir(parents=True)
        self.seed_continuation(ladder, upgrade=False, pass_number=1 if not signed else 2)
        if proof:
            self.alert_proof()
            for name in ('alert-proof-sha256-current.json','alert-submission-sha256-current.json',
                         'lease-drill-evidence-sha256-current-pass1.json'):
                shutil.copy2(self.work/'deployments'/self.env['PROJECT']/name,records/name)
        elif signed:
            shutil.copy2(self.lease_proof(),records/'lease-drill-evidence-sha256-current-pass1.json')
        env={**self.env,'PMAX_IMAGE_REF':self.env['IMAGE_REF'],
            'PMAX_SIGNED_REVIEW':str(self.signed) if signed else '',
            'PMAX_NOTIFICATION_CHANNEL':'test-channel', 'PMAX_ALERT_CONFIRMED':'1' if proof else '',
            'PMAX_SKIPPED_ALERT_SILENT':'1' if proof else '',
            'PMAX_CONFIRMED_PHASES':','.join(p for p in specs if p not in ('85-review','95-resume')),
            'REVIEW_RECORDED':'1'}
        command=['bash',str(driver),'--project',self.env['PROJECT'],'--region',self.env['REGION'],
                 '--config-uri',self.env['CONFIG_URI'],'--credential-file',self.env['CREDENTIAL_FILE']]
        return command,env,records

    def check_alert_driver_work_directory_cleanup(self, *, refused):
        command, env, records = self.make_followup_driver(real25=True, signed=True)
        temporary_root = self.work / 'deploy-tmp'
        temporary_root.mkdir()
        env['TMPDIR'] = str(temporary_root)
        work_record = self.work / 'driver-work-dir.txt'
        env['ALERT_TEST_WORK_RECORD'] = str(work_record)
        phase90 = records.parents[1] / 'deploy/phases/90-alert.sh'
        phase90.write_text('''printf '%s\\n' "$WORK_DIR" >"$ALERT_TEST_WORK_RECORD"
source "$U11_SOURCE_ROOT/deploy/phases/90-alert.sh"
PMAX_ALERT_CONFIRMED=1
PMAX_SKIPPED_ALERT_SILENT=1
PMAX_CONFIRMED_PHASES+=,95-resume
export PMAX_ALERT_CONFIRMED PMAX_SKIPPED_ALERT_SILENT PMAX_CONFIRMED_PHASES
''')
        if refused:
            skipped = records / 'lease-drill-evidence-sha256-current-pass1.json'
            value = json.loads(skipped.read_text())
            value['skipped_observed_at'] = '2099-01-01T00:00:00+00:00'
            skipped.write_text(json.dumps(value))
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

    def test_alert_driver_cleans_work_directory_after_success(self):
        self.check_alert_driver_work_directory_cleanup(refused=False)

    def test_alert_driver_cleans_work_directory_after_refused_proof(self):
        self.check_alert_driver_work_directory_cleanup(refused=True)

    def plan_driver_result(self, state_kind):
        command, env, records = self.make_followup_driver(real25=True, proof=True, signed=True)
        self.assertNotIn('LADDER_GENERATION', env)
        env['PMAX_CONFIRMED_PHASES'] += ',95-resume'
        if state_kind == 'absent':
            for path in records.iterdir():
                path.unlink()
            self.anchor_record()
            shutil.copy2(self.work/'deployments'/self.env['PROJECT']/'rollback-anchor.txt',
                         records/'rollback-anchor.txt')
            shutil.copy2(self.work/'deployments'/self.env['PROJECT']/'previous-image.txt',
                         records/'previous-image.txt')
        elif state_kind == 'foreign':
            proof = records/'alert-proof-sha256-current.json'
            value = json.loads(proof.read_text())
            value['generation'] = 'a'*32
            proof.write_text(json.dumps(value))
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

    def test_r4_plan_driver_accepts_active_generation_proof_readonly(self):
        code, output = self.plan_driver_result('active')
        self.assertEqual(code, 0, output)
        self.assertIn('ENTRY_GENERATION=' + 'f'*32, output)
        self.assertIn('PHASE 95-resume', output)
        self.assertNotIn('plan: no active ladder generation', output)

    def test_r4_plan_driver_without_generation_defers_alert_validation(self):
        code, output = self.plan_driver_result('absent')
        self.assertEqual(code, 0, output)
        self.assertIn('ENTRY_GENERATION=NONE', output)
        self.assertIn('plan: no active ladder generation; alert-proof validation runs on the live pass', output)
        self.assertIn('PHASE 95-resume', output)

    def test_r4_plan_driver_refuses_foreign_generation_proof(self):
        code, output = self.plan_driver_result('foreign')
        self.assertNotEqual(code, 0, output)
        self.assertIn('alert-proof is invalid for this digest, generation or its timestamps', output)
        self.assertNotIn('PHASE 10-apis', output)

    def test_alert_preflight_conditional_caller_stops_driver_on_bad_proof(self):
        command, env, records = self.make_followup_driver(real25=True, proof=True, signed=True)
        env['PMAX_CONFIRMED_PHASES'] += ',95-resume'
        proof = records / 'alert-proof-sha256-current.json'
        value = json.loads(proof.read_text())
        value['generation'] = 'a' * 32
        proof.write_text(json.dumps(value))
        preflight = (root / 'deploy/phases/00-preflight.sh').read_text()
        self.assertEqual(preflight.count('\nvalidate_alert_preflight\n'), 1)
        preflight = preflight.replace('\nvalidate_alert_preflight\n',
                                      '\nif validate_alert_preflight; then echo unexpected; fi\n')
        (records.parents[1] / 'deploy/phases/00-preflight.sh').write_text(
            'UPGRADE=1; export UPGRADE\n' + preflight)
        result = subprocess.run(command + ['--plan'], env=env, text=True,
                                capture_output=True, stdin=subprocess.DEVNULL)
        output = result.stdout + result.stderr
        self.assertIn('alert-proof is invalid for this digest, generation or its timestamps', output)
        self.assertNotEqual(result.returncode, 0, output)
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
        current = paths[kind]
        current.chmod(0o644)  # a replaced record must come back at 0600 through the rename, never an in-place write
        original = current.read_bytes()
        archive = current.with_name(current.stem + '-' + 'f'*32 + '.json')
        state_before = state_path.read_bytes()
        inputs = {'LADDER_GENERATION': 'a'*32, 'LADDER_PASS_NUMBER': '1',
                  'PMAX_ENV': 'prod', 'PMAX_NOTIFICATION_CHANNEL': 'test-channel',
                  'PMAX_ALERT_CONFIRMED': '', 'PMAX_SKIPPED_ALERT_SILENT': '',
                  'LEASE_PHASE_STARTED_AT': '2026-09-18T00:00:00Z',
                  'OWNER_RUN_ID': 'ldo-fixture', 'OWNER_EXECUTION': 'owner-fixture',
                  'CONTENDER_RUN_ID': 'ldc-fixture', 'CONTENDER_EXECUTION': 'contender-fixture'}
        def run(**changes):
            if kind != 'skipped':
                return self.run_phase('90-alert.sh', **{**inputs, **changes})
            return subprocess.run(['bash', '-c',
                'set -euo pipefail; source "$1"; record_pass1_skipped_execution',
                'bash', str(self.functions)], env={**self.env, **inputs, **changes},
                stdin=subprocess.DEVNULL, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        source_before = None
        if fault in ('skipped_identity', 'proof_timestamp'):
            source = skipped if fault == 'skipped_identity' else submission
            source_before = source.read_bytes()
            value = json.loads(source.read_text())
            value['skipped_execution_id' if fault == 'skipped_identity' else 'submitted_at'] = ''
            source.write_text(json.dumps(value))
        changes = ({'OWNER_RUN_ID': 'fixture', 'CONTENDER_RUN_ID': 'fixture'}
                   if fault == 'ambiguous_execution' else {'U11_FAULT': fault})
        result = run(**changes)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        needles = {'skipped_status': 'requires one SUCCESS and one SKIPPED',
                   'ambiguous_execution': 'does not bind exactly one drill execution',
                   'submission_write': 'injected submission staging failure',
                   'skipped_identity': 'pass-1 SKIPPED execution evidence is invalid',
                   'proof_timestamp': 'alert-proof is invalid'}
        self.assertIn(needles[fault], result.stdout)
        self.assertEqual(current.read_bytes(), original, 'refused writer changed current record')
        self.assertFalse(archive.exists(), 'refused writer archived the prior generation')
        self.assertEqual(state_path.read_bytes(), state_before)
        if source_before is not None:
            source.write_bytes(source_before)
        result = run()
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(json.loads(current.read_text())['generation'], 'a'*32)
        self.assertEqual(archive.read_bytes(), original)
        self.assertEqual(archive.stat().st_mode & 0o777, 0o600)
        self.assertEqual(current.stat().st_mode & 0o777, 0o600, 'replaced record was written in place, not renamed')
        self.assertFalse([p.name for p in records.iterdir() if p.name.startswith('.')], 'temporary record left behind')
        self.assertEqual(json.loads(state_path.read_text())['archived_alert_records'].count(str(archive)), 1)
        completed = {p: (p.read_bytes(), p.stat().st_mtime_ns) for p in (current, archive, state_path)}
        self.log.write_text('')
        result = run()
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual({p: (p.read_bytes(), p.stat().st_mtime_ns) for p in completed}, completed)
        self.assertFalse(any(c['command'] in ('gcloud', 'bq') for c in self.calls()))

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
        result = self.run_phase('90-alert.sh', PMAX_NOTIFICATION_CHANNEL='test-channel')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn('pass-1 SKIPPED', result.stdout)
        self.assertFalse(any(c['args'][:3]==['run','jobs','execute'] for c in self.calls()))
        self.assertFalse(any(c['args'][:2]==['monitoring','policies'] for c in self.calls()))

    def test_r3_completed_first_deploy_same_image_upgrade_refreshes_alert_drill(self):
        command,env,records = self.make_followup_driver(real25=True,proof=True,signed=True)
        env['PMAX_CONFIRMED_PHASES'] += ',95-resume'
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
        env.update(PMAX_SIGNED_REVIEW='', PMAX_ALERT_CONFIRMED='', PMAX_SKIPPED_ALERT_SILENT='')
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
        fresh = {name: (records/name).read_bytes() for name in names}
        env.update(PMAX_SIGNED_REVIEW=str(self.signed), PMAX_ALERT_CONFIRMED='1', PMAX_SKIPPED_ALERT_SILENT='1')
        env['PMAX_CONFIRMED_PHASES'] += ',95-resume'
        result = subprocess.run(command, env=env, text=True, capture_output=True, stdin=subprocess.DEVNULL)
        self.assertEqual(result.returncode, 0, result.stdout+result.stderr)
        self.assertEqual(json.loads((records/'resume-evidence-sha256-current.json').read_text())['generation'], generation)
        self.assertTrue(any(c['args'][:3]==['scheduler','jobs','resume'] for c in self.calls()))
        self.assertEqual(sum(c['args'][:3]==['run','jobs','execute'] for c in self.calls()), 1)
        for name in names: self.assertEqual((records/name).read_bytes(), fresh[name])

    def test_r2_driver_keeps_real_pass75_evidence_hook(self):
        command,env,records=self.make_followup_driver()
        result=subprocess.run(command,env=env,text=True,capture_output=True,stdin=subprocess.DEVNULL)
        combined=result.stdout+result.stderr
        self.assertNotEqual(result.returncode,0,combined)
        self.assertIn('human-owned phase 95-resume needs the operator',combined)
        path=records/'lease-drill-evidence-sha256-current-pass1.json'
        self.assertTrue(path.exists(),'driver must call real pass75 evidence helper')
        self.assertEqual(json.loads(path.read_text())['skipped_execution_id'],'contender-fixture')
        self.assertTrue((records/'alert-proof-sha256-current.json').exists())
        self.assertFalse(any(c['args'][:3]==['scheduler','jobs','resume'] for c in self.calls()))

    def test_r2_driver_signed_no_flags_stops_at_human95(self):
        command,env,records=self.make_followup_driver(signed=True)
        result=subprocess.run(command,env=env,text=True,capture_output=True,stdin=subprocess.DEVNULL)
        combined=result.stdout+result.stderr
        self.assertNotEqual(result.returncode,0,combined)
        self.assertIn('PHASE 90-alert',combined)
        self.assertIn('human-owned phase 95-resume needs the operator',combined)
        self.assertTrue((records/'alert-proof-sha256-current.json').exists())
        self.assertFalse(any(c['args'][:3]==['scheduler','jobs','resume'] for c in self.calls()))

    def test_r2_driver_listed95_without_flags_refuses_in00(self):
        command,env,records=self.make_followup_driver(signed=True)
        env['PMAX_CONFIRMED_PHASES']+=',95-resume'
        result=subprocess.run(command,env=env,text=True,capture_output=True,stdin=subprocess.DEVNULL)
        combined=result.stdout+result.stderr
        self.assertNotEqual(result.returncode,0,combined)
        self.assertIn('requires PMAX_ALERT_CONFIRMED=1',combined)
        self.assertNotIn('PHASE 90-alert',combined)
        self.assertFalse((records/'alert-proof-sha256-current.json').exists())

    def test_r2_first_deployment_signed_pass2_resumes_without_upgrade_floor(self):
        command,env,records=self.make_followup_driver(real25=True,proof=True,signed=True)
        env['PMAX_CONFIRMED_PHASES']+=',95-resume'
        result=subprocess.run(command,env=env,text=True,capture_output=True,stdin=subprocess.DEVNULL)
        combined=result.stdout+result.stderr
        self.assertEqual(result.returncode,0,combined)
        self.assertIn('PHASE 95-resume',combined)
        self.assertTrue(any(c['args'][:3]==['scheduler','jobs','resume'] for c in self.calls()))
        self.assertFalse(any('raw_observations' in ' '.join(c['args']) for c in self.calls()))
        self.assertFalse(list(records.glob('observation-before*')))
        self.assertTrue(json.loads((records/'resume-evidence-sha256-current.json').read_text())['resumed'])


    def test_r2_unsigned_listed95_requires_flags_in00(self):
        result=self.run_phase('00-preflight.sh', PMAX_SIGNED_REVIEW='', CONFIG_FILE='',
            CONFIG_LOCAL=str(self.work/'validated.yaml'), PMAX_ALERT_CONFIRMED='',
            PMAX_SKIPPED_ALERT_SILENT='', PMAX_CONFIRMED_PHASES='68-migration,89-retention,95-resume')
        self.assertNotEqual(result.returncode,0,result.stdout)
        self.assertIn('PMAX_ALERT_CONFIRMED=1',result.stdout)


    def test_r2_unlisted_unsigned_unpinned_preflight_needs_no_alert_proof(self):
        for plan in ('0','1'):
            with self.subTest(plan=plan):
                result=self.run_phase('00-preflight.sh', PLAN=plan, UPGRADE='0',
                    IMAGE_REF='', PMAX_IMAGE_REF='', PMAX_SIGNED_REVIEW='',
                    PMAX_ALERT_CONFIRMED='', PMAX_SKIPPED_ALERT_SILENT='',
                    PMAX_CONFIRMED_PHASES='68-migration,89-retention', CONFIG_FILE=str(self.config),
                    CONFIG_LOCAL=str(self.work/'validated.yaml'))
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

unittest.main(argv=['u11', *(shlex.split(os.environ['U11_CASE']) if os.environ.get('U11_CASE') else [])], verbosity=2)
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
    if args[:3] == ['iam', 'service-accounts', 'get-iam-policy']:
        print(json.dumps({'bindings':[{'role':'roles/iam.serviceAccountTokenCreator','members':['user:operator@example.test'],'condition':{'title':'old-window','expression':'false'}},{'role':'roles/iam.serviceAccountTokenCreator','members':['user:operator@example.test'],'condition':{'title':'another-window','expression':'false'}},{'role':'roles/iam.serviceAccountUser','members':['user:operator@example.test'],'condition':{'expression':'false'}}]}));sys.exit(0)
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

    def run_phase(self, phase, extra='', **values):
        env = {**self.env, **values}
        functions = '\n'.join(re.findall(r'^\w+\(\) \{\n.*?^\}',
            (root / 'deploy/deploy.sh').read_text(), re.M | re.S))
        script = 'set -euo pipefail\n' + functions + '\nsource "$1"\n' + extra
        return subprocess.run(['bash', '-c', script, 'bash', str(root / 'deploy/phases' / phase)],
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


unittest.main(argv=['u18', *([os.environ['U18_CASE']] if os.environ.get('U18_CASE') else [])], verbosity=2)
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
  "signed review fields: run_id,image_digest,report_uri,parity_run_id,reviewer,reviewed_at,decision"
assert_contains "$TMP/plan.out" \
  "WHERE run_id = @run_id AND event = 'EXITED'"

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
  "85-review|human-run"
  "88-rehearsal|agent-safe"
  "89-retention|human-run"
  "90-alert|agent-safe"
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
# after phase 90's missed-night policy and before the resume.
retry_flags='--attempt-deadline=60s --max-retry-attempts=3 --min-backoff=15s --max-backoff=60s --max-retry-duration=0s --quiet'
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
PATH="$TMP/bin:$PATH" FAKE_GCLOUD_LOG="$TMP/upgrade.log" \
FAKE_CONFIG="$TMP/config.yaml" FAKE_JOB_EXISTS=1 FAKE_CONFIG_OBJECT_EXISTS=1 \
  "$DEPLOY" --project test-pmax-project --region europe-west1 \
    --config-uri gs://test-config-bucket/test.yaml \
    --credential-file "$TMP/credential.yaml" --upgrade --plan \
    >"$TMP/upgrade-plan.out"
assert_contains "$TMP/upgrade-plan.out" "Config source: GCS upgrade object"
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

same_digest_root="$TMP/same-digest-root"
same_digest_record="$same_digest_root/deployments/test-pmax-project/previous-image.txt"
mkdir -p "$(dirname "$same_digest_record")"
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
readback_line="$(grep -n '^run jobs describe pmax-pack-daily .*--format=json --quiet$' "$TMP/build-gcloud.log" | cut -d: -f1)"
[[ -n "$deploy_line" && -n "$readback_line" && "$readback_line" -gt "$deploy_line" ]] || \
  fail "phase 50 must read the job back after the deploy"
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
volume_job() {
  printf '{"spec":{"template":{"spec":{"template":{"spec":{"volumes":[%s],"containers":[{"volumeMounts":[%s]}]}}}}}}' "$1" "$2"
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
    malformed-items) printf '{"spec":{"template":{"spec":{"template":{"spec":{"volumes":[{"name":"vol-a","%s":{"secretName":"pmax-google-ads","items":["7"]}}],"containers":[{"volumeMounts":[%s]}]}}}}}}' "secret" "$good_mount" ;;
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
  local run_record_preserved="${4:-0}"
  mkdir -p "$record_root"
  : >"$TMP/$label-bq.log"
  : >"$TMP/$label-gcloud.log"
  PATH="$TMP/bin:$PATH" \
  FAKE_BQ_LOG="$TMP/$label-bq.log" FAKE_GCLOUD_LOG="$TMP/$label-gcloud.log" \
  FAKE_BQ_RESPONSE="$response" \
  PLAN=0 ROOT="$record_root" PROJECT=test-pmax-project DATASET_OPS=pmax_ops \
  ACCOUNTS_CSV=1234567890 RUN_DAY=2026-08-27 \
  CONFIG_LOCAL="${PARITY_CONFIG_LOCAL:-$TMP/config.yaml}" \
  CONFIG_URI=gs://test-config-bucket/deployment.yaml \
  CREDENTIAL_FILE="$TMP/credential.yaml" \
  IMAGE_REF=europe-west1-docker.pkg.dev/test/repo/image@sha256:current \
  RUN_RECORD_PRESERVED="$run_record_preserved" \
  OPERATOR_IDENTITY=operator@example.test PMAX_PARITY_LOCAL_CONFIRMED="${PARITY_LOCAL_CONFIRMED-1}" \
  run_phase "$PHASES/80-parity.sh" deploy none none none
}

test_parity_image_digest_gate() {
  local matching_response failed_response mismatch_response
  local missing_detail_response missing_digest_response
  local malformed_detail_response invalid_detail_response
  local wrong_query_hash_response wrong_reference_commit_response
  local wrong_api_version_response
  matching_response='[{"run_id":"parity-1234567890-2026-08-27","status":"SUCCESS","detail":"{\"image_digest\":\"europe-west1-docker.pkg.dev/test/repo/image@sha256:current\",\"query_hash\":\"239226e4370d2e3f1f9d59473bca03ebdc3b52e0313200a3c0eeb719d9040528\",\"reference_commit\":\"9790e8a585b6e6f76851efed3e9b42ad87d8d97c\",\"api_version\":\"v25\",\"result\":{\"matched_metrics\":3}}"}]'
  failed_response='[{"run_id":"parity-1234567890-2026-08-27","status":"FAILED","detail":"{\"image_digest\":\"europe-west1-docker.pkg.dev/test/repo/image@sha256:current\",\"query_hash\":\"239226e4370d2e3f1f9d59473bca03ebdc3b52e0313200a3c0eeb719d9040528\",\"reference_commit\":\"9790e8a585b6e6f76851efed3e9b42ad87d8d97c\",\"api_version\":\"v25\",\"result\":{\"matched_metrics\":3}}"}]'
  mismatch_response='[{"run_id":"parity-1234567890-2026-08-27","status":"SUCCESS","detail":"{\"image_digest\":\"europe-west1-docker.pkg.dev/test/repo/image@sha256:previous\"}"}]'
  missing_detail_response='[{"run_id":"parity-1234567890-2026-08-27","status":"SUCCESS"}]'
  missing_digest_response='[{"run_id":"parity-1234567890-2026-08-27","status":"SUCCESS","detail":"{\"passed\":true}"}]'
  malformed_detail_response='[{"run_id":"parity-1234567890-2026-08-27","status":"SUCCESS","detail":"{not json"}]'
  invalid_detail_response='[{"run_id":"parity-1234567890-2026-08-27","status":"SUCCESS","detail":"null"}]'
  wrong_query_hash_response='[{"run_id":"parity-1234567890-2026-08-27","status":"SUCCESS","detail":"{\"image_digest\":\"europe-west1-docker.pkg.dev/test/repo/image@sha256:current\",\"query_hash\":\"wrong-query-hash\",\"reference_commit\":\"9790e8a585b6e6f76851efed3e9b42ad87d8d97c\",\"api_version\":\"v25\",\"result\":{\"matched_metrics\":3}}"}]'
  wrong_reference_commit_response='[{"run_id":"parity-1234567890-2026-08-27","status":"SUCCESS","detail":"{\"image_digest\":\"europe-west1-docker.pkg.dev/test/repo/image@sha256:current\",\"query_hash\":\"239226e4370d2e3f1f9d59473bca03ebdc3b52e0313200a3c0eeb719d9040528\",\"reference_commit\":\"wrong-reference-commit\",\"api_version\":\"v25\",\"result\":{\"matched_metrics\":3}}"}]'
  wrong_api_version_response='[{"run_id":"parity-1234567890-2026-08-27","status":"SUCCESS","detail":"{\"image_digest\":\"europe-west1-docker.pkg.dev/test/repo/image@sha256:current\",\"query_hash\":\"239226e4370d2e3f1f9d59473bca03ebdc3b52e0313200a3c0eeb719d9040528\",\"reference_commit\":\"9790e8a585b6e6f76851efed3e9b42ad87d8d97c\",\"api_version\":\"v24\",\"result\":{\"matched_metrics\":3}}"}]'

  run_parity_case "$matching_response" parity-match >"$TMP/parity-match.out"
  # Parity runs locally as the operator, never as the Cloud Run runtime.
  if grep -Fq 'run jobs execute' "$TMP/parity-match-gcloud.log"; then
    fail "phase 80 executed parity as the Cloud Run runtime identity"
  fi
  if PARITY_LOCAL_CONFIRMED= run_parity_case "$matching_response" parity-unconfirmed \
    >"$TMP/parity-unconfirmed.out" 2>&1; then
    fail "phase 80 accepted parity evidence before the operator confirmed the local run"
  fi
  assert_contains "$TMP/parity-unconfirmed.out" "then set PMAX_PARITY_LOCAL_CONFIRMED=1"
  # Label reads come first; the parity evidence is the one query.
  if grep -Fq ' query ' "$TMP/parity-unconfirmed-bq.log"; then
    fail "phase 80 read parity evidence before the operator confirmed the local run"
  fi
  assert_contains "$TMP/parity-match.out" \
    "PMAX_CONFIG=gs://test-config-bucket/deployment.yaml"
  if grep -Fq -- "$TMP/config.yaml" "$TMP/parity-match.out"; then
    fail "phase 80 LOCAL line references the temporary WORK_DIR config"
  fi
  local parity_record="$TMP/parity-match-root/deployments/test-pmax-project/parity-evidence-sha256-current.json"
  [[ -f "$parity_record" ]] || \
    fail "phase 80 omitted digest-keyed parity evidence"
  assert_contains "$parity_record" '"parity_run_id": "parity-1234567890-2026-08-27"'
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

  uv run python - "$parity_record" <<'PY'
import json
from pathlib import Path
import sys

path = Path(sys.argv[1])
record = json.loads(path.read_text())
record["parity_run_id"] = "parity-preserved"
for key in ("api_version", "query_hash", "reference_commit"):
    record.pop(key)
path.write_text(json.dumps(record, indent=2) + "\n")
PY
  run_parity_case "$matching_response" parity-rerun \
    "$TMP/parity-match-root" 1 >"$TMP/parity-rerun.out"
  assert_contains "$parity_record" '"parity_run_id": "parity-preserved"'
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
  zero_metrics_response='[{"run_id":"parity-1234567890-2026-08-27","status":"SUCCESS","detail":"{\"image_digest\":\"europe-west1-docker.pkg.dev/test/repo/image@sha256:current\",\"query_hash\":\"239226e4370d2e3f1f9d59473bca03ebdc3b52e0313200a3c0eeb719d9040528\",\"reference_commit\":\"9790e8a585b6e6f76851efed3e9b42ad87d8d97c\",\"api_version\":\"v25\",\"result\":{\"matched_metrics\":0}}"}]'
  no_result_response='[{"run_id":"parity-1234567890-2026-08-27","status":"SUCCESS","detail":"{\"image_digest\":\"europe-west1-docker.pkg.dev/test/repo/image@sha256:current\",\"query_hash\":\"239226e4370d2e3f1f9d59473bca03ebdc3b52e0313200a3c0eeb719d9040528\",\"reference_commit\":\"9790e8a585b6e6f76851efed3e9b42ad87d8d97c\",\"api_version\":\"v25\"}"}]'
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

test_parity_rebinds_identity_validated_by_an_earlier_review() {
  # Same-digest upgrade: the digest-keyed parity record still carries the
  # identity a previous generation's signed review validated. Phase 80 must
  # bind the fresh parity instead of carrying that consumed identity forward
  # (2026-10-12 live defect: phase 85 then expected the two-week-old parity).
  local response records label
  response='[{"run_id":"parity-1234567890-2026-08-27","status":"SUCCESS","detail":"{\"image_digest\":\"europe-west1-docker.pkg.dev/test/repo/image@sha256:current\",\"query_hash\":\"239226e4370d2e3f1f9d59473bca03ebdc3b52e0313200a3c0eeb719d9040528\",\"reference_commit\":\"9790e8a585b6e6f76851efed3e9b42ad87d8d97c\",\"api_version\":\"v25\",\"result\":{\"matched_metrics\":3}}"}]'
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
  run_parity_case "$response" "$label" "$TMP/$label-root" 1 >"$TMP/$label.out" 2>&1 \
    || fail "phase 80 refused a same-digest upgrade whose old parity identity was already validated"
  assert_contains "$TMP/$label.out" "already validated by an earlier signed review; binding fresh parity"
  assert_contains "$records/parity-evidence-sha256-current.json" '"parity_run_id": "parity-1234567890-2026-08-27"'
  assert_contains "$records/parity-evidence-sha256-current.json" '"date": "2026-08-27"'

  label=parity-keep-unvalidated
  seed_parity_root "$TMP/$label-root" parity-1234567890-2026-07-01
  run_parity_case "$response" "$label" "$TMP/$label-root" 1 >"$TMP/$label.out" 2>&1 \
    || fail "phase 80 refused an in-generation retry with an unvalidated parity identity"
  assert_contains "$TMP/$label.out" "preserving unvalidated parity evidence identity"
  assert_contains "$records/parity-evidence-sha256-current.json" '"parity_run_id": "parity-1234567890-2026-08-01"'

  label=parity-keep-first-deploy
  seed_parity_root "$TMP/$label-root" parity-1234567890-2026-08-01
  FIRST_DEPLOY_CONTINUATION=1 run_parity_case "$response" "$label" "$TMP/$label-root" 1 \
    >"$TMP/$label.out" 2>&1 \
    || fail "phase 80 refused a first-deployment continuation retry"
  assert_contains "$TMP/$label.out" "preserving unvalidated parity evidence identity"
  assert_contains "$records/parity-evidence-sha256-current.json" '"parity_run_id": "parity-1234567890-2026-08-01"'
}

test_parity_rebinds_identity_validated_by_an_earlier_review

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
env -u MAKEFLAGS -u MFLAGS -u MAKELEVEL make -n --no-print-directory -C "$ROOT" deploy-test \
  >"$TMP/make-deploy-test.out" 2>&1 || fail "make -n deploy-test failed: $(cat "$TMP/make-deploy-test.out")"
for harness in test_deploy_plan.sh test_deploy_review.sh test_deploy_first_run.sh test_deploy_live_ladder.sh; do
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

bash "$ROOT/deploy/tests/test_deploy_rehearsal.sh"

echo "PASS: deploy plan output, refusals, migration, retention, phase-25 pointer, phase-80 parity, and CI contracts"
