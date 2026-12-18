"""Document pins moved from deploy/tests/test_deploy_plan.sh.

Each pin guards a fact an operator relies on in a migration or operating
document: a command, a flag, a file or identifier name, SQL, or the order of
steps. Pins that only repeated prose were deleted when they moved. Private
documents (RUNBOOK.md, AGENTS.md) are skipped in the public export.
"""
import os
from pathlib import Path
import re
import textwrap
import unittest

root = Path(os.environ.get('PMAX_DOCS_ROOT') or Path(__file__).resolve().parents[2])
PIN_EVENTS = []
# Public hex-placeholder allow-list is empty. <digest>, <commit>, PROJECT,
# and RECOVERY are textual placeholders and never need a hex exemption.
PUBLIC_HEX_PLACEHOLDERS = frozenset()

REVIEWED_GO_NO_GO_SOURCES = {'Step 0 operator role / UTC time / rollback pair': 'Current Job digest equal to `anchor_digest` '
                                                    'in `rollback-anchor.txt`, written at step 0 '
                                                    'with `anchor_source_commit`; image-only '
                                                    'readback below, no principal addresses',
 'CLI and ADC same-operator check before each pass': 'Identity recipe below: match/mismatch only, '
                                                     'user ADC, impersonation unset',
 'Paused state and settled executions': '`gcloud scheduler jobs describe pmax-pack-daily '
                                        '--project="$PROJECT" --location="$REGION" '
                                        "--format='value(state)'`; `gcloud run jobs executions "
                                        'list --job=pmax-pack-daily --project="$PROJECT" '
                                        '--region="$REGION" '
                                        "--format='json(metadata.name,status.completionTime)'` "
                                        'with every completionTime present; phase-68 lease guard',
 'Accepted storage / reporting window / ALTER_DAY / published AS_OF': 'Validated config and '
                                                                      'explicit storage ruling; '
                                                                      'ALTER_DAY for accepted '
                                                                      'loss, AS_OF from the '
                                                                      'published report',
 'Config saved / original generation / checksum': 'Config save commands below; '
                                                  '`config-pre-v2.1.0.generation.txt`',
 'Uploaded config generation / phase-65 match': '`gcloud storage objects describe "$CONFIG_URI" '
                                                '--project="$PROJECT" '
                                                "--format='value(generation)'`; `deployment.yaml`",
 'editor count and config generation / listed organization count': 'Count-only config recipe '
                                                                   "below; verify every editor's "
                                                                   'organization privately, never '
                                                                   'paste addresses',
 'Raw loss planning value / pass-2 accepted value: click days / rows / bytes / boundary-day rows': 'Repeat '
                                                                                                   'migration '
                                                                                                   'Q1 '
                                                                                                   'on '
                                                                                                   'pass-2 '
                                                                                                   'ALTER_DAY '
                                                                                                   'before '
                                                                                                   'phase '
                                                                                                   '89, '
                                                                                                   'joined '
                                                                                                   'to '
                                                                                                   'the '
                                                                                                   'derived '
                                                                                                   'ALTER '
                                                                                                   'list; '
                                                                                                   're-accept '
                                                                                                   'after '
                                                                                                   'any '
                                                                                                   'day '
                                                                                                   'change',
 'Mart loss planning value / pass-2 accepted value: click days / rows / bytes / boundary-day rows': 'Repeat '
                                                                                                    'migration '
                                                                                                    'Q1 '
                                                                                                    'on '
                                                                                                    'pass-2 '
                                                                                                    'ALTER_DAY '
                                                                                                    'before '
                                                                                                    'phase '
                                                                                                    '89; '
                                                                                                    'keep '
                                                                                                    'both '
                                                                                                    'planning '
                                                                                                    'and '
                                                                                                    'accepted '
                                                                                                    'values',
 'Raw and marts max_time_travel_hours / planned deadline': 'Migration Q2 and metadata recipe '
                                                           'below: recorded hours and '
                                                           'metadata/default provenance for both '
                                                           'datasets; planned ALTER time plus '
                                                           'smaller recorded hours',
 'Every ALTER table: minimum day / row count / additive sums, planning and pass-2 affected range': 'Repeat '
                                                                                                   'migration '
                                                                                                   'Q4 '
                                                                                                   'on '
                                                                                                   'pass-2 '
                                                                                                   'ALTER_DAY '
                                                                                                   'immediately '
                                                                                                   'before '
                                                                                                   'launch; '
                                                                                                   'enumerate '
                                                                                                   'actual '
                                                                                                   'additive '
                                                                                                   'columns '
                                                                                                   'and '
                                                                                                   'bind '
                                                                                                   'accepted '
                                                                                                   'cutoff',
 'Live option map all NULL / live dataset defaults unset': 'Migration Q3 plus Q2 on '
                                                           'raw/marts/ops/reporting; missing row '
                                                           'means NULL only after confirming table '
                                                           'presence',
 'Eight views present / cutover readers = zero / covered log interval': 'VIEWS query below plus Q5 '
                                                                        'over 60 days; exclude '
                                                                        'CREATE_VIEW, DROP_VIEW '
                                                                        'and runtime jobs; record '
                                                                        'actual Data Access '
                                                                        'log-bucket coverage, 30 '
                                                                        'days by default',
 'Observation triples: pass 1 preserved / pass 2 active': 'Separate regular files: immutable `observation-before-<digest>-<generation>-pass1.json`, preserved `observation-before-<digest>-<generation>-pass2.json`, and mutable `observation-before.json`; record preserved pass 1 and active pass 2 in `observation-gate-<digest>.json` beside the after reading',
 'Phase 40 Looker account / agents / editor actAs / iamcredentials enabled': 'IAM readback '
                                                                             'summaries below, '
                                                                             'compared with '
                                                                             'phase-10/40 plan; '
                                                                             'editor and agent '
                                                                             'counts, roles and '
                                                                             'config generation '
                                                                             'only',
 'Conditional operator Token Creator binding count / expiry reuse / stale binding removal': 'Count-only '
                                                                                            'IAM '
                                                                                            'summary '
                                                                                            'and '
                                                                                            'phase-40 '
                                                                                            'evidence; '
                                                                                            'same '
                                                                                            'PMAX_LOOKER_PROBE_EXPIRES_AT '
                                                                                            'on '
                                                                                            'both '
                                                                                            'passes',
 'Phase 75 Looker positive pre-check green': 'Inside phase 75 after its two executions; operator '
                                             'identity through the time-bound grant; a refusal '
                                             'stops phase 75',
 'Optional twin column drop-and-re-add probe': 'Advisory one-column probe on one disposable twin '
                                               'table before pass 2, recorded if run',
 'Labels on datasets / both buckets / Job': 'Phase-80 `resource_labels` in parity evidence: app, '
                                            'env and other_label_count',
 'Phase-70 run / parity run / one signature': 'Bound digest-keyed evidence and operator-authored '
                                              'review; report and parity verified at 85',
 'Phase-88 twin/anchor rehearsal / probes corroborated': '`rehearsal-evidence-<digest>.json` with '
                                                         '`anchor_rebuild_passed`, '
                                                         '`anchor_hard_failures` 0, '
                                                         '`anchor_refill_days` and `twin_restored`; '
                                                         'latest matching '
                                                         '`looker-probes-<attempt-id>.json` with '
                                                         '`image_ref`, route per dataset, all '
                                                         'audit slots filled; execute its recorded '
                                                         'command with `--freshness`',
 'Phase-89 original_inventory / pass-2 confirmed value / actual deadline': 'First ALTER timestamp '
                                                                           'plus smaller recorded '
                                                                           'raw/marts hours and '
                                                                           'metadata/default '
                                                                           'provenance; compare '
                                                                           'retention-<digest>.json '
                                                                           'and retain the earlier '
                                                                           'verified deadline',
 'Phase-90 failure notification / SKIPPED silence': '`alert-proof-<digest>.json`, `alert-submission-<digest>.json` and `lease-drill-evidence-<digest>-pass1.json` all validated against the active ladder generation, with execution and timestamp provenance matched; operator verified this generation\'s pass-2 email and pass-1 SKIPPED silence before TTY yes or before setting both flags and listing 95 on re-entry',
 'Phase-95 observation triple after / resume': '`observation-after.json`, `observation-gate-<digest>.json` with preserved pass 1, active pass 2 and after readings, signed review, valid alert proof, and `resume-evidence-<digest>.json` bound to the active ladder generation',
 'Immediate reporting reconciliation / eight views absent / six columns present': 'Migration '
                                                                                  'labelled and '
                                                                                  'capped '
                                                                                  'reconciliation '
                                                                                  'SQL on '
                                                                                  'identical full '
                                                                                  'click days and '
                                                                                  'counting/key '
                                                                                  'grain; '
                                                                                  'VIEWS/COLUMNS; '
                                                                                  'phase-70 '
                                                                                  'publish SUCCESS',
 'Immediate options exactly on list / labels present / probes denied': 'Q3 against expected map, '
                                                                       'phase-80 labels, phase-88 '
                                                                       'direct/API/query denial '
                                                                       'evidence and audit '
                                                                       'corroboration',
 'First Looker-side read / principal match / log timestamp and insert ID': 'Data Access summary '
                                                                           'below after a real '
                                                                           'chart refresh: match '
                                                                           'to configured Looker '
                                                                           'account, never the '
                                                                           'address',
 'Immediate flip detector: zero unexplained readers': 'Weekly credential-flip detector procedure '
                                                      'below, covering cutover to now',
 'Scheduled run 1 and 2: run_id / Cloud Run start and end / four-span budget / report lines': 'Saved '
                                                                                              'real '
                                                                                              'reports '
                                                                                              'and '
                                                                                              'execution '
                                                                                              'describes; '
                                                                                              'each '
                                                                                              'under '
                                                                                              '2,000 '
                                                                                              'lines, '
                                                                                              'budget '
                                                                                              'block '
                                                                                              'present, '
                                                                                              'no '
                                                                                              'orphan '
                                                                                              'landing '
                                                                                              'tables',
 'Parent-job reconciliation': 'Run recipe below once per selected nightly baseline; parent_job_id '
                              'IS NULL and exact run_id label; scripts count once, matching '
                              '`(submissions)`',
 '+24 h minimum partition per raw/mart click-day table / drift line': 'Q1 minimum_day compared to '
                                                                      '`AS_OF - '
                                                                      'reporting_window_days - 1` '
                                                                      'using the published report '
                                                                      'date; actual report drift '
                                                                      'silent',
 '+72 h minimum partition per raw/mart click-day table / drift line': 'Same Q1 and actual report; '
                                                                      'record never-expire '
                                                                      'exceptions separately, not '
                                                                      'as failures',
 'Second scheduled run drift / outstanding boundary lag': 'SOFT drift line absent; record any '
                                                          'asynchronously pending row removal '
                                                          'without repeating unchanged ALTERs',
 'Final operator decision / UTC / evidence path': 'All relevant stages completed; no live value '
                                                  'inferred from this template'}

def normalized(text):
    return ' '.join(text.replace('**', '').split())


class MigrationDocumentTests(unittest.TestCase):
    """Pin operator rules where they apply; never print private documents."""

    def document(self, name, private=False):
        self.active_path = name
        path = root / name
        if private and not path.exists() and not (root / 'deployments').is_dir():
            self.skipTest('private document absent from public export')
        self.assertTrue(path.is_file(), f'missing migration document: {name}')
        return path.read_text()

    def scope(self, doc, start, end=None):
        doc, start = doc.replace('**', ''), start.replace('**', '')
        end = end.replace('**', '') if end is not None else None
        self.assertTrue(start in doc, f'missing section: {start}')
        tail = doc[doc.index(start) + len(start):]
        if end is not None:
            self.assertTrue(end in tail, f'missing section end: {end}')
            return tail[:tail.index(end)]
        if start.startswith('#'):
            level = len(start) - len(start.lstrip('#'))
            following = re.search(r'^#{1,' + str(level) + r'} ', tail, re.M)
            if following:
                return tail[:following.start()]
        return tail

    def pin(self, name, text, needle):
        PIN_EVENTS.append((name, self.active_path, 'literal', needle, text))
        with self.subTest(pin=name):
            self.assertTrue(normalized(needle) in normalized(text),
                            f'Document pin {name}: required rule missing or inverted')

    def pattern(self, name, text, expression):
        PIN_EVENTS.append((name, self.active_path, 'regex', expression, text))
        with self.subTest(pin=name):
            self.assertTrue(re.search(expression, text, re.S | re.I) is not None,
                            f'Document pin {name}: required structure missing or inverted')

    def absent(self, name, text, needle):
        PIN_EVENTS.append((name, self.active_path, 'absent', needle, text))
        with self.subTest(pin=name):
            self.assertTrue(needle not in text,
                            f'Document pin {name}: prohibited content present')

    def forbidden_sql(self, name, text, expression):
        PIN_EVENTS.append((name, self.active_path, 'forbidden_sql', expression, text))
        with self.subTest(pin=name):
            self.assertTrue(re.search(expression, text, re.S | re.I) is None,
                            f'Document pin {name}: target reads its own historical version')

    def ordered(self, name, text, items):
        positions = []
        for index, item in enumerate(items):
            self.pin(f'{name}.{index + 1}', text, item)
            positions.append(normalized(text).find(normalized(item)))
        with self.subTest(pin=name):
            self.assertTrue(-1 not in positions and positions == sorted(positions),
                            f'Document pin {name}: required order changed')
        PIN_EVENTS.append((name, self.active_path, 'order', items, text))

    def sql(self, section, name):
        blocks = re.findall(r'```sql\n(.*?)\n[ \t]*```', section, re.S)
        self.assertTrue(bool(blocks), f'Document pin {name}: SQL block missing')
        return '\n'.join(blocks)

    def row(self, table, key):
        matches = [line for line in table.splitlines()
                   if line.startswith('|') and key in line.split('|')[1]]
        self.assertTrue(len(matches) == 1, f'Document input row {key}: missing or duplicate')
        return matches[0]

    def test_two_pass_inputs_and_signature_recovery(self):
        doc = self.document('docs/migrations/v2.1.0.md')
        first = self.scope(doc, '### Pass 1 inputs', '### Execute: pass 1')
        second = self.scope(doc, '### Pass 2 inputs', '### Execute: pass 2')
        first_values = {
            'Ordinary deployment inputs': 'Project, region, config URI, existing credential file, operator/deployer members, organization and notification channel; see [Bootstrap inputs](../../deploy/iam.md#bootstrap-inputs)',
            'PMAX_PARITY_LOCAL_CONFIRMED': None,
            'PMAX_PARITY_DATE': None,
            'PMAX_MIGRATION_REVIEWED': None,
            'PMAX_CONFIRMED_PHASES': 'Off a TTY: `10-apis,40-iam,45-wif,55-invoker,68-migration`; operator confirms each printed human-run change',
            'PMAX_SIGNED_REVIEW': 'Unset. Run pass 1 with stdin closed (`</dev/null`), or leave the phase-85 YAML prompt empty on a TTY, so it stops without validating a signature',
            'PMAX_RETENTION_CONFIRMED': '`never` on pass 1 whenever storage is incremental, even when the option map is already NULL; window mode leaves confirmation to pass 2',
            'PMAX_IMAGE_REF': None,
            'PMAX_FORCE_BUILD': 'With `PMAX_IMAGE_REF` unset and no signature, deliberately start a fresh generation and build; this is the escape after automatic reuse refuses for a mismatched `repository_head_commit` or a generation older than seven days, and has no effect on explicit image selection',
            'PMAX_LOOKER_PROBE_EXPIRES_AT': 'Reviewed future UTC `YYYY-MM-DDTHH:MM:SSZ`, covering both passes, the signature delay and pass-2 phase-88 probes; missing, malformed or past values refuse',
            'PMAX_TAKE_SNAPSHOTS': None,
        }
        for key, value in first_values.items():
            row = self.row(first, key)
            if value is not None:
                self.pin('pass1.' + key, row, value)
        second_values = {
            'Pass-1 inputs': None,
            'PMAX_ANCHOR_CONFIG': 'Saved `config-pre-v2.1.0.yaml`, matching project/raw/ops/verify/accounts and excluding cohort day 0',
            'PMAX_NOTIFICATION_CHANNEL': None,
            'PMAX_IMAGE_REF': None,
            'PMAX_SIGNED_REVIEW': None,
            'PMAX_RETENTION_CONFIRMED': 'Exact echoed `reporting_window_days + 1`, or `never` for incremental',
            'PMAX_PARITY_LOCAL_CONFIRMED': None,
            'PMAX_PARITY_DATE': 'Keep the pass-1 date explicitly, or run LOCAL parity for a fresh complete day with `PMAX_IMAGE_DIGEST` set to the pinned reference before launch; never leave this unset on pass 2',
            'PMAX_ALERT_CONFIRMED': None,
            'PMAX_SKIPPED_ALERT_SILENT': None,
            'PMAX_CONFIRMED_PHASES': 'Off a TTY, add `89-retention` to the pass-1 list; leave 95 unlisted for the run that produces proof, then verify both observations and add `95-resume` with both flags on re-entry; on a TTY omit 89 for the day/count check and omit 95 for its email/silence prompt; a listed 95 always requires existing proof and both flags at phase 00; never list `85-review`',
            'PMAX_LOOKER_PROBE_EXPIRES_AT': None,
            'PMAX_ANCHOR_CHECKOUT': None,
            'PMAX_TAKE_SNAPSHOTS': None,
        }
        for key, value in second_values.items():
            row = self.row(second, key)
            if value is not None:
                self.pin('pass2.' + key, row, value)
        retry = self.scope(doc, '### Refusal and signature recovery')
        self.pin('retry.never_yes', retry, 'Never use `--yes`.')
        self.absent('retry.no_yes_command', '\n'.join(re.findall(r'```(?:bash|sh)\n(.*?)\n```', retry, re.S)), '--yes')
        self.pin('retry.generation_bound_completion', retry,
                 'The completion record `resume-evidence-<digest>.json` contains both digest and generation; '
                 "a previous generation's same-digest marker cannot complete a new generation.")
        execute = self.scope(doc, '### Execute: pass 1')
        self.pin('pass1.stdin', execute, '--upgrade </dev/null')
        self.pin('pass1.pin_digest', execute, 'Check that `previous-image.txt` still names the pre-upgrade image, not the candidate.')
        self.pin('pass1.reuse_rule', execute, 'automatic reuse of an unfinished generation requires its `repository_head_commit` to equal `git rev-parse HEAD` in the repository containing the product root and its `started_at` to be between zero and seven days old.')
        self.pin('pass1.force_build', execute, 'A failed age or repository-HEAD check refuses automatic reuse with `PMAX_FORCE_BUILD=1` guidance; that escape applies only while the explicit reference is unset.')
        self.pin('pass1.explicit_wins', execute, 'An explicit `PMAX_IMAGE_REF` always wins, unsigned or signed, and bypasses both the age and repository-HEAD checks without rebuilding; the signature and recorded continuation identity still bind the pass.')
        execute2 = self.scope(doc, '### Execute: pass 2')
        self.pin('pass2.tty_stdin', execute2, 'For the TTY route, remove `</dev/null` and leave 95 unlisted so phase 95 can prompt after proof exists; verify the pass-2 email and recorded pass-1 silence before answering yes.')
        for value in ('rollback-anchor.txt', 'anchor_source_commit', 'anchor_public_tag', 'anchor_public_commit'):
            self.pin('anchor.record.' + value, execute2, value)
        # Lookarounds instead of word boundaries: a bare 64-character digest or a
        # 41-plus character run has no word boundary inside it and must be caught.
        hex_pattern = r'(?<![0-9a-zA-Z])[0-9a-f]{7,}(?![0-9a-zA-Z])'
        hex_tokens = set(re.findall(hex_pattern, doc))
        self.assertTrue(hex_tokens <= PUBLIC_HEX_PLACEHOLDERS,
                        'Document pin anchor.no_hex_identifier: undocumented hex literal')
        PIN_EVENTS.append(('anchor.no_hex_identifier', self.active_path,
                           'hex_tokens', hex_pattern, doc))

    def test_guards_precede_externally_visible_steps(self):
        doc = self.document('docs/migrations/v2.1.0.md')
        for name, end in (('resource scope', '### Execute: pass 1'),
                          ('schema and readers', '### Execute: pass 1'),
                          ('retention', '### Execute: pass 2'),
                          ('resume', '### Execute: pass 2')):
            self.ordered('guard.order.' + name, doc, ('### Guard: ' + name, end))
        resource = self.scope(doc, '### Guard: resource scope')
        self.pin('guard.authorize_creation', resource,
                 'The operator verifies the project, billing, `app=pmax` label, parent '
                 'organization, region, exact account allowlist, timezone, private buckets '
                 'and all configured dataset names before permitting dataset creation in phase 20.')
        schema = self.scope(doc, '### Guard: schema and readers')
        self.pin('guard.eight_views', schema,
                 'Verify the eight old views are present in `INFORMATION_SCHEMA.VIEWS`:')
        retention = self.scope(doc, '### Guard: retention')
        self.pin('retention.preview_after20', retention, 'At the first phase-80 stop, run the full live preview with the validated `CONFIG_LOCAL`; reporting now exists and no phase-89 expiration has occurred.')
        self.pin('retention.loss_refresh', retention, 'Recompute Q1 and Q4 with the pass-2 `ALTER_DAY` immediately before launch and accept the live loss count again before phase 89.')
        self.pin('retention.metadata_or_default', retention,
                 'If a successful response omits `maxTimeTravelHours`, record the documented default '
                 'of 168 hours with `time_travel_hours_source: default`; when present, record '
                 'its value with `time_travel_hours_source: metadata`.')
        self.pin('retention.tty_day_check', retention,
                 'On a TTY, leave `89-retention` out of `PMAX_CONFIRMED_PHASES`; the phase-89 '
                 'prompt is the pause for a new-day recomputation before any ALTER.')
        self.pin('retention.non_tty_no_stop', retention,
                 'Off a TTY there is no stop between phases 88 and 89: phase 00 requires '
                 '`89-retention` in the list and phase 89 runs right after 88')
        self.pin('retention.non_tty_post_alter_count', retention,
                 'record the post-ALTER count read from `INFORMATION_SCHEMA.PARTITIONS` as the '
                 'accepted loss (each crossed boundary adds one expired click day per table); '
                 'no re-invocation is needed.')
        self.pin('retention.static_inventory_config', retention,
                 'config = load_config(sys.argv[1])')
        self.pin('retention.static_inventory_manifest', retention,
                 "manifest = load_manifest(Path(pmax_pack.__file__).parent / 'manifest.yaml')")
        self.pin('retention.static_inventory_print', retention,
                 'print(json.dumps(expected_retention(config, manifest), indent=2, sort_keys=True))')
        resume = self.scope(doc, '### Guard: resume')
        self.pin('resume.non_tty_email', resume, 'Off a TTY, the unlisted human-run phase stops before resume; verify both observations, then set both flags to `1`, list `95-resume`, and re-enter with the same reviewed digest and applicable signed evidence.')
        self.pin('resume.listed_95_requires_proof', resume, 'Whenever `95-resume` is listed, phase 00 requires valid existing proof and both flags, on and off a TTY. Either flag set without proof refuses.')
        self.pin('resume.plan_readonly_generation', resume, '`--plan` resolves the active ladder generation read-only before phase 00 and validates alert-proof against it as the live pass does')
        self.pin('resume.alert_archive', resume, 'builds and validates the new record in a temporary file, preserves the current record\'s exact bytes beside it as `<record name without .json>-<prior generation>.json`, records that archived path once')
        self.pin('resume.generation_bound_alert_records', resume, 'The current `alert-proof-<digest>.json`, `alert-submission-<digest>.json` and `lease-drill-evidence-<digest>-pass1.json` each carry the active ladder generation.')

    def test_rollback_order_and_recovery_table(self):
        doc = self.document('docs/migrations/v2.1.0.md')
        rollback = self.scope(doc, '## Rollback appendix')
        self.ordered('rollback.steps', rollback,
                     ('1. Pause Scheduler', '2. Stop expiration',
                      '3. Drop the added column', '4. Restore the saved config',
                      '5. Run the anchor checkout'))
        self.pin('rollback.twin_drop', rollback, 'Also run `DROP TABLE IF EXISTS` on the same six cohort table names in the marts verify twin only, before the anchor ladder.')
        self.pin('rollback.copy_deployment', rollback, 'deployment.yaml')
        self.pin('rollback.copy_pointer', rollback, 'previous-image.txt')
        self.pin('rollback.copy_baseline', rollback, 'observation-before.json')
        self.pin('rollback.frozen', rollback, 'Dashboards remain at the last published as_of')
        recover = self.scope(doc, '### Recover expired rows before rollback_deadline')
        self.pin('rollback.labelled_capped_runner', rollback, 'Run every printed NULL ALTER, six live DROP COLUMN statements, disposable twin DROP TABLE, recovery CTAS and recovery transaction through the labelled runner in Evidence query recipes, with a bytes cap sized to the recovered range.')
        self.pin('recovery.dataset_eu', rollback, "Set `RECOVERY` to the incident's named EU dataset (for example `pmax_recovery`), labeled `app=pmax` and the config `env`, with no grant to pmax-looker.")
        self.pin('recovery.utc_binding', recover, 'before_alter:TIMESTAMP:')
        self.pin('recovery.cutoff_binding', recover, 'cutoff:DATE:')
        self.pin('recovery.offset_reason', recover, 'An unqualified `FOR SYSTEM_TIME AS OF` timestamp defaults to America/Los_Angeles, so the explicit UTC binding prevents a shifted recovery.')
        self.pin('recovery.dataset_scope', rollback, 'with no grant to pmax-looker.')
        self.pin('recovery.labels', recover, '--label=stage:audit')
        self.pin('recovery.cap', recover, '--maximum_bytes_billed=')
        sql = self.sql(recover, 'recovery.sql')
        self.pattern('recovery.materialize_before_transaction', sql,
                     r'CREATE TABLE\s+`PROJECT\.RECOVERY\.recovered_table`\s+AS\s+SELECT\s+\*\s+'
                     r'FROM\s+`PROJECT\.DATASET\.TABLE`\s+FOR SYSTEM_TIME AS OF\s+@before_alter\s+'
                     r'WHERE\s+click_date\s*<\s*@cutoff\s*;\s*BEGIN TRANSACTION;')
        self.pattern('recovery.insert_from_copy', sql,
                     r'INSERT INTO\s+`PROJECT\.DATASET\.TABLE`\s*\([^;]+?\)\s+SELECT\s+[^;]+?'
                     r'FROM\s+`PROJECT\.RECOVERY\.recovered_table`\s*;\s*COMMIT TRANSACTION;')
        self.forbidden_sql('recovery.no_own_history_anywhere', sql,
                           r'INSERT\s+INTO\s+`(?P<target>[^`]+)`[^;]*?'
                           r'(?:FROM|JOIN)\s+`(?P=target)`\s+FOR SYSTEM_TIME AS OF')
        self.absent('recovery.no_history_inside_transaction',
                    sql.split('BEGIN TRANSACTION;')[-1], 'FOR SYSTEM_TIME AS OF')

    def test_rollback_preserves_cohort_reading_before_column_drop(self):
        doc = self.document('docs/migrations/v2.1.0.md')
        rollback = self.scope(doc, '## Rollback appendix')
        self.ordered('rollback.cohort_order', rollback,
                     ('2. Stop expiration', '2a. Preserve the pre-migration cohort reading',
                      '3. Drop the added column', '4. Restore the saved config',
                      '5. Run the anchor checkout'))
        for name, needle in (
            ('capture_before_drop', 'Materialize every recovery CTAS immediately after step 2, while cohort_counting still exists; run its DELETE and INSERT only after step 3, with explicit columns omitting cohort_counting.'),
            ('window', "Compute anchor_window_start as max(anchor.start_date, rollback as_of minus requested_days), where requested_days is the longest complete live click-through lookback plus anchor.restatement_margin_days or max(anchor.cohort_days) plus that margin when Family-D evidence is absent or incomplete."),
            ('before_migration', 'For cohort recovery, choose before_alter strictly before the first ladder-68 ALTER, even when the retention record names a later expiration ALTER.'),
            ('snapshot', 'A snapshot is eligible only if it was taken before that first migration ALTER; a refreshed pass-2 snapshot may already contain the new reading.'),
        ):
            self.pin('rollback.cohorts.' + name, doc.replace('`', ''), needle)
        self.pin('rollback.cohorts.recorded_scope', doc,
                 'The phase-88 record names anchor_window_uncovered_days as a config-derived reference band, with anchor_window_uncovered_days_source set to config.')
        sql = self.sql(rollback, 'rollback.cohort_evidence')
        for table in ('int_lag_prefix_campaign', 'int_lag_prefix_asset_group',
                      'int_observation_cells', 'mart_cohort_campaign',
                      'mart_cohort_asset_group', 'mart_cohort_asset'):
            self.pin('rollback.cohorts.table.' + table, sql, 'PROJECT.MARTS.' + table)
        for expression in ('GROUP BY cohort_counting', 'MIN(click_date)', 'MAX(click_date)',
                           'COUNT(*)', "label.key = 'stage' AND label.value = 'ladder-68'",
                           "statement_type = 'ALTER_TABLE'", 'INFORMATION_SCHEMA.JOBS_BY_PROJECT',
                           'cohort_counting IS NOT NULL AND click_date < @anchor_window_start'):
            self.pin('rollback.cohorts.sql.' + expression, sql, expression)
        book = self.document('RUNBOOK.md', private=True)
        mirror = self.scope(book, '### Upgrade rollback')
        self.ordered('rollback.mirror_order', mirror,
                     ('Materialize recovery CTAS', 'Then drop `cohort_counting`',
                      'Run the recovery DELETE and INSERT', 'Restore the saved'))
        for needle in (                       'anchor_window_uncovered_days', ):
            self.pin('rollback.mirror.' + needle, mirror, needle)

    def test_recovery_source_and_quarantine_verification_order(self):
        doc = self.document('docs/migrations/v2.1.0.md')
        quarantine = self.scope(doc, 'Outside time travel and without an eligible snapshot,', '3. Drop the added column')
        self.ordered('rollback.quarantine_check_before_delete', quarantine,
                     ('CREATE TABLE `PROJECT.RECOVERY.quarantined_cohort_table`',
                      "In one script, assert that the recovery copy's row count equals the live predicate's row count immediately before BEGIN TRANSACTION, with DELETE following only after the assertion succeeds.",
                      'ASSERT (SELECT COUNT(*)', "AS 'quarantine copy incomplete';", 'BEGIN TRANSACTION;', 'DELETE FROM `PROJECT.MARTS.COHORT_TABLE`', 'COMMIT TRANSACTION;'))
        self.pattern('rollback.quarantine_same_scope', self.sql(quarantine, 'quarantine.sql'),
                     r'CREATE TABLE[^;]+WHERE cohort_counting IS NOT NULL AND click_date < @anchor_window_start;'
                     r'.*DELETE FROM[^;]+WHERE cohort_counting IS NOT NULL AND click_date < @anchor_window_start;')
        for name, needle in (
            ('jobs_binding', 'Find that first migration timestamp in the labelled JOBS view, binding migration_start_time to the recorded start of this upgrade; a missing timestamp stops time-travel recovery until resolved.'),
            ('jobs_deadline', 'Bind migration_start_time as an explicit UTC TIMESTAMP in the evidence runner and verify the returned value is still inside the time-travel window before using it as before_alter in the recovery CTAS.'),
            ('quarantine_per_table', 'Bind anchor_window_start as a DATE and run this separately for each named cohort table, with a distinct recovery table per source:'),
            ('cohort_recovery_projection', 'For cohort reading recovery, bind cutoff to the anchor window start in both files and omit cohort_counting from both INSERT and SELECT columns.'),
            ('timestamp_source', 'For cohort recovery, use the pre-migration timestamp from step 2a even when no retention record exists; for other expired rows, use a timestamp before the first expiration ALTER recorded for that table.'),
        ):
            self.pin('rollback.detail.' + name, doc.replace('`', ''), needle)
        recovery = self.scope(doc, '### Recover expired rows before rollback_deadline')
        self.pin('rollback.runner_source', recovery,
                 'before_alter:TIMESTAMP:<UTC ISO with Z, before first ladder-68 ALTER for cohorts or first retention ALTER otherwise>')
        self.absent('rollback.no_late_cohort_timestamp', recovery,
                    "strictly before the table's first ALTER in retention-<digest>.json>")
        q7 = self.scope(doc, '**Q7, closed-month stability.**', '**Legacy-view inventory.**')
        for needle in ('--parameter="closed_month_end:DATE:<ISO first day of month>"',
                       'Repeat for raw `volume_campaign`, `volume_asset_group`, and `volume_asset`:',
                       'Also record row counts for raw `conv_campaign`, `conv_asset_group`, `conv_asset`, `lag_campaign`, and `lag_asset_group`; these fact schemas have no cost column, so replace `SUM(cost_micros)` with `CAST(NULL AS INT64)` and record cost as not applicable, never as an inferred zero.',
                       'Replace `FACT_TABLE` with each literal table name; all eight raw fact tables use `date` as their partition column.',
):
            self.pin('closed_month.detail.' + needle, q7, needle)
        book = self.document('RUNBOOK.md', private=True)
        for needle in (                       'While `cohort_counting` exists, save per-table marker counts and minimum and maximum click dates for all six cohort tables, using the migration appendix.',
                       'Compute `requested_days` as the chosen lookback plus `anchor.restatement_margin_days`, then `anchor_window_start` as `max(anchor.start_date, rollback as_of minus requested_days)`; restore pre-migration rows before that start from a time-travel copy made before the first ladder-68 ALTER or an eligible phase-25 snapshot.',
                       'Run the recovery DELETE and INSERT after the column drop, with explicit remaining columns that omit `cohort_counting`.',
                       "The phase-88 `anchor_window_uncovered_days` counts the candidate reporting days the anchor's own rebuild leaves unrewritten, where `W` is the candidate reporting width, and `anchor_window_uncovered_days_source` names the rule that gave it.",
                       "When the anchor's own config parser gives `reporting_window_days` (v2.1.0 and later), the anchor's rebuild rewrites as_of minus that many days through as_of, so the figure is `max(0, W - anchor.reporting_window_days)` with source `anchor_reporting_window`: 0 for a v2.1.0 anchor with the same 90-day window.",
                       'An anchor without that setting, such as v2.0.3, gets a config-derived reference band with source `anchor_cohort_window` (the v2.1.0 ladder recorded it as `config`); the live band can be smaller or larger, so recompute the boundary at rollback.',
):
            self.pin('rollback.mirror.detail.' + needle, book, needle)

    def test_closed_month_stability_is_required_in_both_storage_modes(self):
        doc = self.document('docs/migrations/v2.1.0.md')
        q7 = self.scope(doc, '**Q7, closed-month stability.**', '**Legacy-view inventory.**')
        for needle in ('For each fact table, save row counts and SUM of cost by closed month before step 0 and after phase 70.',
                       'Bind the same closed_month_end DATE in both reads to the first day of the month containing the pre-upgrade as_of.',
):
            self.pin('closed_month.rule.' + needle, q7.replace('`', ''), needle)
        for needle in ('DATE_TRUNC(date, MONTH) AS closed_month', 'COUNT(*) AS row_count',
                       'SUM(cost_micros) AS cost_micros', 'WHERE date < @closed_month_end',
                       'GROUP BY closed_month', 'ORDER BY closed_month'):
            self.pin('closed_month.sql.' + needle, self.sql(q7, 'closed_month'), needle)
        book = self.document('RUNBOOK.md', private=True)
        self.pin('closed_month.private', book,
                 'Before resume, Q7 compares every fact table before step 0 and after phase 70 in both incremental and window modes: exact equality applies only to closed months whose end-exclusive date is on or before the phase-70 re-extraction start (phase-70 as_of minus reporting_window_days).')

    def test_asset_reason_column_rename_and_agent_boundaries(self):
        for path in ('docs/migrations/v2.1.0.md', 'docs/releases/v2.1.0.md'):
            doc = self.document(path)
            self.pin('asset_reasons.rename', doc,
                     "`v_asset_performance.asset_primary_status_reasons` (ARRAY<STRING>) becomes `pmax_reporting.asset_performance.asset_primary_status_reasons_text` (STRING joined with ', '), so UNNEST filters become string matches.")
        for path in ('AGENTS.md', 'RUNBOOK.md'):
            doc = self.document(path, private=True)
            for needle in ('Never run `--apply` by hand', 'never author `PMAX_RETENTION_CONFIRMED`',
                           '`--phase-88-record`', '`PMAX_IMAGE_DIGEST`',
                           # No executed test can stop an agent from passing
                           # this flag; the written boundary is the control.
                           '`rebuild --allow-older-as-of` is operator-only: an intentional '
                           'reporting-date rollback; on an older-as-of refusal, stop and report.'):
                self.pin('agent_boundary.' + needle, doc, needle)

    def test_signed_review_is_operator_authored(self):
        # A script cannot tell a review file typed by the operator from one an
        # agent wrote, so these sentences are the only control.
        book = self.document('RUNBOOK.md', private=True)
        self.pin('signed_review.runbook', book,
                 'authors it personally; agents and automation may never create or supply it.')
        agents = self.document('AGENTS.md', private=True)
        self.pin('signed_review.agents', agents,
                 '`PMAX_SIGNED_REVIEW` is operator-authored; agents and automation may never create or supply it.')

    def test_v220_rollback_stands_on_its_own_and_matches_the_runbook(self):
        # The migration page is public and the RUNBOOK is not exported, so
        # the page carries the rollback itself; both copies run the same SQL.
        page = self.document('docs/migrations/v2.2.0.md')
        self.absent('v220.no_runbook', page, 'RUNBOOK')
        rollback = self.scope(page, '## Rollback', '## Confirm in the live project')
        for name, needle in (
            ('drop', 'ALTER TABLE `PROJECT.RAW.entities_conversion_action` DROP COLUMN IF EXISTS primary_for_goal;'),
            ('helper_plan', 'deploy/rollback-refill-entity-staging.sh --project "$PROJECT"'),
            ('helper_apply', 'deploy/rollback-refill-entity-staging.sh ... --apply'),
            ('run_day', 'PMAX_RUN_DAY="$REPORTING_DATE"'),
            ('anchor_checkout', 'PMAX_ANCHOR_CHECKOUT=<v2.0.3-verification-product-root>'),
            ('saved_config', 'deployments/<project>/config-pre-v2.1.0.yaml'),
            ('not_exercised', '### Not exercised'),
        ):
            self.pin('v220.rollback.' + name, rollback, needle)
        book = self.document('RUNBOOK.md', private=True)
        upgrade = self.scope(book, '### Upgrade rollback', '## Credential rotation')
        blocks = lambda text: [textwrap.dedent(block).strip()
                               for block in re.findall(r'```sql\n(.*?)```', text, re.S)]
        page_sql = blocks(rollback)
        self.assertEqual(len(page_sql), 3)
        for block in page_sql:
            self.assertIn(block, blocks(upgrade))

    def test_v230_page_scopes_each_route_to_what_the_code_does(self):
        # Each pin below holds only with the code it is checked against.
        page = self.document('docs/migrations/v2.3.0.md')
        loader = (root / 'src/pmax_pack/loader.py').read_text()
        phase70 = (root / 'deploy/phases/70-first-run.sh').read_text()
        phase75 = (root / 'deploy/phases/75-lease-drill.sh').read_text()
        phase88 = (root / 'deploy/phases/88-rehearsal.sh').read_text()
        proof = (root / 'deploy/lib/release_proof.py').read_text()
        # A window run refuses a swap after its as_of day, so a winner that
        # crosses midnight before its swaps fails before it publishes.
        self.assertIn("UTC-date rule: refusing the family E swap after as_of", loader)
        self.assertIn('FAILED) die "lease drill execution $execution_name failed"', phase75)
        self.pin('v230.midnight.swap', page,
                 'the loader refuses the next swap by its UTC-date rule (`src/pmax_pack/loader.py`)')
        self.pin('v230.midnight.stop', page, '| Phase 75: a lease drill execution failed |')
        # An incremental phase 70 repeats its run while the backfill has
        # chunks left and records its last step, the history rebuild.
        self.assertIn('PHASE70_STEPS=(rebuild run history)', phase70)
        self.assertIn('repeat supervised run while backfill pending_after > 0', phase70)
        self.pin('v230.incremental.fetch', page,
                 'It starts `run` again while the backfill reports chunks left (`pending_after` above zero)')
        self.pin('v230.incremental.signed', page, 'is the `history` rebuild, the last of the three')
        # Phase 88 arms the twin restore only after the candidate's part, and
        # for this release the restore sends no statement.
        self.assertLess(phase88.index('release_proof_after_candidate_rebuild "$CANDIDATE_RUN_TAG"'),
                        phase88.index('TWIN_RESTORE_ARMED=1'))
        import sys
        sys.path.insert(0, str(root / 'deploy/lib'))
        import rollback_release
        self.assertEqual(rollback_release.twin_sql('p', 'twin', 'restore'), '')
        self.pin('v230.restore.armed', page, 'ends the launch before the anchor\'s part begins, with nothing to restore')
        self.pin('v230.restore.shape', page, 'For this release the restore sends no statement')
        # Phase 75 appends its evidence before the source check, the number
        # check and the caps, so a failed launch keeps its entry.
        self.assertLess(proof.index('earlier = append_evidence('), proof.index('lapses = source_lapses('))
        self.pin('v230.evidence.before_checks', page, 'Both are written before the checks of steps 4, 6 and 7')

    def test_rollback_refill_apply_is_operator_only(self):
        agents = self.document('AGENTS.md', private=True)
        self.pin('rollback_refill.agents', agents,
                 'An agent never runs `deploy/rollback-refill-entity-staging.sh` with `--apply`.')

    def test_anchor_boundary_uses_complete_live_evidence_and_saved_config(self):
        doc = self.document('docs/migrations/v2.1.0.md')
        rollback = self.scope(doc, '2a. Preserve the pre-migration cohort reading', '3. Drop the added column')
        for name, needle in (
            ('inputs', 'In the saved anchor checkout, load the saved anchor config with its own config parser at rollback as_of and record start_date, restatement_margin_days, max(cohort_days), and the complete configured accounts list.'),
            ('account_selection', "The evidence query binds the configured account list, which equals the anchor's resolved set in allowlist mode; when the saved anchor config sets bulk_expansion: true, bind the resolved account set recorded by the last successful anchor run instead (the resolved_accounts field of that run's report), since the anchor expands the MCC at run time, or use the config fallback when that record is unavailable."),
            ('runner', 'Run the following single evidence query through the labelled, bytes-capped runner, binding as_of as the rollback DATE and anchor_accounts as ARRAY<STRING> containing every account in the selected set.'),
            ('complete', 'Use longest_live_lookback_days only when account_count equals the nonzero selected account count bound in anchor_accounts and the value is positive; otherwise the Family-D evidence is incomplete, so use max(anchor.cohort_days) as the lookback fallback.'),
            ('reference_formula', 'anchor_window_uncovered_days = max(0, W - (max(anchor.cohort_days) + anchor.restatement_margin_days))'),
            ('inputs_evidence', 'Save the query job ID, result, resolved anchor inputs, chosen lookback source, rollback as_of, and recomputed anchor_window_start with the incident evidence.'),
        ):
            self.pin('rollback.anchor.' + name, rollback.replace('`', ''), needle)
        self.pin('rollback.anchor.effective_boundary', rollback.replace('`', ''),
                 'Add the saved margin to the chosen lookback to obtain requested_days, then subtract that depth from rollback as_of and use the later of that date and the saved start_date.')
        self.absent('rollback.anchor.no_reporting_field', rollback, 'reporting_window_days')
        evidence = self.sql(rollback, 'rollback.anchor.sql')
        for name, needle in (
            ('load_stage', "WHERE stage = 'load' AND account_id IS NULL"),
            ('snapshot_as_of', 'WHERE c.snapshot_date <= @as_of'),
            ('latest_stage', 'PARTITION BY run_id ORDER BY event_ts DESC'),
            ('success', "WHERE status = 'SUCCESS'"),
            ('account_filter', 'CAST(c.account_id AS STRING) IN UNNEST(@anchor_accounts)'),
            ('latest_snapshot', 'PARTITION BY c.account_id ORDER BY c.snapshot_date DESC, c.run_id DESC'),
            ('action_identity', 'ON a.account_id = s.account_id AND a.snapshot_date = s.snapshot_date AND a.run_id = s.run_id'),
            ('positive_evidence', 'WHERE a.click_through_lookback_window_days IS NOT NULL'),
            ('per_account_max', 'MAX(a.click_through_lookback_window_days) AS max_window_days'),
            ('longest', 'MAX(max_window_days) AS longest_live_lookback_days'),
            ('account_count', 'COUNT(DISTINCT account_id) AS account_count'),
        ):
            self.pin('rollback.anchor.sql.' + name, evidence, needle)
        book = self.document('RUNBOOK.md', private=True)
        for name, needle in (
            ('inputs', 'Read start_date, restatement_margin_days, max(cohort_days), and all configured accounts with the saved anchor checkout and config parser at rollback as_of.'),
            ('account_selection', "The evidence query binds the configured account list, which equals the anchor's resolved set in allowlist mode; when the saved anchor config sets bulk_expansion: true, bind the resolved account set recorded by the last successful anchor run instead (the resolved_accounts field of that run's report), since the anchor expands the MCC at run time, or use the config fallback when that record is unavailable."),
            ('query', 'Use the migration appendix labelled, bytes-capped Family-D query for the longest live click-through lookback; require every account in the selected set bound in anchor_accounts and a positive result, falling back to max(anchor.cohort_days) only for incomplete evidence.'),
            ('reference', 'anchor_window_uncovered_days = max(0, W - (max(anchor.cohort_days) + anchor.restatement_margin_days))'),
        ):
            self.pin('rollback.anchor.mirror.' + name, book.replace('`', ''), needle)

    def test_quarantine_assertion_and_committed_delete_count_are_required(self):
        doc = self.document('docs/migrations/v2.1.0.md')
        quarantine = self.scope(doc, 'Outside time travel and without an eligible snapshot,', '3. Drop the added column')
        sql = self.sql(quarantine, 'quarantine.guarded_sql')
        self.pattern('rollback.quarantine.transaction_guard', sql,
                     r"ASSERT \(SELECT COUNT\(\*\) FROM `PROJECT\.MARTS\.COHORT_TABLE`"
                     r"\s+WHERE cohort_counting IS NOT NULL AND click_date < @anchor_window_start\)"
                     r"\s*= \(SELECT COUNT\(\*\) FROM `PROJECT\.RECOVERY\.quarantined_cohort_table`\)"
                     r"\s+AS 'quarantine copy incomplete';\s*BEGIN TRANSACTION;\s*DELETE FROM")
        self.pattern('rollback.quarantine.single_script', quarantine,
                     r"```sql\s+ASSERT [^;]+AS 'quarantine copy incomplete';"
                     r"\s*BEGIN TRANSACTION;\s*DELETE FROM `PROJECT\.MARTS\.COHORT_TABLE`"
                     r"\s+WHERE cohort_counting IS NOT NULL AND click_date < @anchor_window_start;"
                     r"\s*COMMIT TRANSACTION;\s*```")
        self.pin('rollback.quarantine.assertion_failure', quarantine,
                 'Run ASSERT and the following transaction in the same script without session mode and without an exception handler; a failed assertion aborts that script before BEGIN TRANSACTION, so the DELETE never runs.')
        self.pin('rollback.quarantine.automatic_rollback', quarantine,
                 "A failed DELETE or COMMIT is rolled back automatically instead of leaving an open session holding the table's mutation lock.")
        for name, needle in (
            ('count_rule', "Record the DELETE child job's dml_statistics.deleted_row_count from INFORMATION_SCHEMA.JOBS_BY_PROJECT and require it to equal the recovery copy count."),
            ('commit_rule', 'Require exactly one successful script row, one successful COMMIT_TRANSACTION child, and one successful DELETE child for that recorded script job ID; missing, failed, duplicate, or unequal evidence stops rollback before the column drop.'),
            ('parent_caveat', "Use the DELETE child's DML statistics, never the SCRIPT parent's statistics or a sum across unrelated jobs."),
        ):
            self.pin('rollback.quarantine.' + name, quarantine.replace('`', ''), needle)
        for name, needle in (
            ('bounded_jobs', 'WHERE creation_time BETWEEN @quarantine_started_at AND @quarantine_finished_at'),
            ('script_binding', 'job_id = @quarantine_script_job_id OR parent_job_id = @quarantine_script_job_id'),
            ('script_success', "COUNTIF(job_id = @quarantine_script_job_id AND statement_type = 'SCRIPT' AND state = 'DONE' AND error_result IS NULL) AS successful_scripts"),
            ('delete_success', "COUNTIF(parent_job_id = @quarantine_script_job_id AND statement_type = 'DELETE' AND state = 'DONE' AND error_result IS NULL) AS successful_deletes"),
            ('commit_success', "COUNTIF(parent_job_id = @quarantine_script_job_id AND statement_type = 'COMMIT_TRANSACTION' AND state = 'DONE' AND error_result IS NULL) AS successful_commits"),
            ('delete_count', "MAX(IF(statement_type = 'DELETE' AND parent_job_id = @quarantine_script_job_id, dml_statistics.deleted_row_count, NULL)) AS deleted_row_count"),
            ('copy_count', '(SELECT COUNT(*) FROM `PROJECT.RECOVERY.quarantined_cohort_table`) AS recovery_copy_count'),
            ('count_equality', 'deleted_row_count = recovery_copy_count AS copy_count_matches'),
        ):
            self.pin('rollback.quarantine.sql.' + name, sql, needle)
        book = self.document('RUNBOOK.md', private=True)
        self.pin('rollback.quarantine.mirror.automatic_rollback', book,
                 "A failed DELETE or COMMIT is rolled back automatically instead of leaving an open session holding the table's mutation lock.")
        for needle in ('In the same quarantine script, without session mode and without an exception handler, place ASSERT immediately before BEGIN TRANSACTION to compare the live predicate count with the recovery copy count, with quarantine copy incomplete as the refusal; a failed assertion stops the script before the transaction opens or the DELETE runs.',
                       "Record the successful DELETE child job's dml_statistics.deleted_row_count from INFORMATION_SCHEMA.JOBS_BY_PROJECT and require equality with the copy count; verify the recorded parent script and its COMMIT_TRANSACTION child succeeded, using the bounded evidence query in the appendix before dropping the marker."):
            self.pin('rollback.quarantine.mirror.' + needle, book.replace('`', '').replace("'", ''), needle.replace("'", ''))

    def test_closed_month_boundary_and_differences_are_reviewable(self):
        doc = self.document('docs/migrations/v2.1.0.md')
        q7 = self.scope(doc, '**Q7, closed-month stability.**', '**Legacy-view inventory.**')
        for name, needle in (
            ('start', 'Compute the phase-70 re-extraction start as its recorded as_of minus reporting_window_days from the config used for that run.'),
        ):
            self.pin('closed_month.boundary.' + name, q7.replace('`', ''), needle)
        self.pin('closed_month.end_exclusive', q7,
                 'DATE_ADD(closed_month, INTERVAL 1 MONTH) <= DATE_SUB(@phase70_as_of, INTERVAL @reporting_window_days DAY)')

    def test_rollback_before_phase89_has_no_required_retention_record(self):
        doc = self.document('docs/migrations/v2.1.0.md')
        rollback = self.scope(doc, '## Rollback appendix')
        self.pin('rollback.pre89_no_record', rollback,
                 'Before phase 89 reaches its first ALTER, a failure at rebuild, validation or '
                 'anchor rehearsal can leave no retention record.')
        self.pin('rollback.null_without_record', rollback,
                 'verify the live option map is all NULL and record that no expiration ALTER occurred')
        self.pin('rollback.write_ahead', rollback,
                 'If any phase-89 ALTER was attempted, its write-ahead record must exist even on '
                 'partial failure: use that original inventory.')
        self.pin('rollback.original_inventory_only', rollback,
                 'Stop expiration, when the phase-89 record exists, on exactly the '
                 '`original_inventory` in `retention-<digest>.json`.')

    def test_observation_baseline_matches_phase25_raw_dataset(self):
        doc = self.document('RUNBOOK.md', private=True)
        recipe = self.scope(doc, '### Config save and observation recipes')
        self.pin('observation.raw_baseline', self.sql(recipe, 'observation.baseline'),
                 'FROM `PROJECT.RAW.raw_observations`;')
        self.absent('observation.no_ops_baseline', doc, 'PROJECT.OPS.raw_observations')
        recovery = self.scope(doc, '### Upgrade rollback')
        self.pin('observation.raw_window', recovery, "If the incident is within the raw dataset's actual time-travel window, recover `raw_observations` from the configured raw dataset.")
        self.pin('observation.raw_metadata', recovery, 'Record its actual time-travel hours and `time_travel_hours_source` from the metadata recipe above, plus the pre-incident UTC timestamp, in observation-recovery evidence before the read.')
        self.pin('observation.ops_only_ops', recovery, 'The ops time-travel window applies only to tables stored in ops, never to `raw_observations`.')
        record = self.scope(doc, '### v2.1.0 reference Go/No-Go (pending)')
        self.pin('observation.preserve_pass1', record, 'record preserved pass 1 and active pass 2 in `observation-gate-<digest>.json` beside the after reading')

    def test_incremental_cost_and_config_edges(self):
        doc = self.document('docs/migrations/v2.1.0.md')
        config = self.scope(doc, '## Step 0: operator preparation', '### Pass 1 inputs')
        self.pin('config.variables', doc, '`CONFIG_LOCAL` is the validated local config copy prepared in step 0, with explicit storage; it is not the saved pre-upgrade config.')
        self.pin('config.env_variable', doc, '`PMAX_ENV` is its `env` value.')
        self.pin('config.starts_after_morning', config, "Start after that morning's scheduled run in the deployment timezone (`timezone_override`) has completed.")
        self.pin('config.month_start', config,
                 'In incremental mode `start_date` must be the first day of a month;')
        self.pin('config.editor_prefix', config, '40 accepts only `user:` editors and `serviceAccount:` service agents.')
        self.pin('config.agent_prefix', config, 'The config parser accepts either principal prefix in either list, but phase 40 accepts only `user:` editors and `serviceAccount:` service agents.')
        incremental = self.scope(doc, '### Incremental variant and wall-time budget')
        self.pin('incremental.month_count', incremental,
                 '`month_count = 12 * (E.year - S.year) + E.month - S.month + 1`')
        self.pin('incremental.zero_counts', incremental,
                 'Its `pending_after` is authoritative: zero ends the loop after that one execution, '
                 'which counts against `PMAX_FIRST_RUN_MAX_EXECUTIONS`')
        self.pin('incremental.history', incremental,
                 'then perform the initial-history rebuild with `--window-start=<clamped-start-date>`.')

    def test_private_go_no_go_has_sources_and_no_fabricated_results(self):
        doc = self.document('RUNBOOK.md', private=True)
        record = self.scope(doc, '### v2.1.0 reference Go/No-Go (pending)')
        self.pin('record.fixed_ruling', record, 'operator ruling is `storage: window`')
        self.pin('record.probe_expiry', record, 'PMAX_LOOKER_PROBE_EXPIRES_AT')
        self.pin('record.sources', record, 'Repeat migration Q1 on pass-2 ALTER_DAY before phase 89, joined to the derived ALTER list; re-accept after any day change')
        self.pin('record.metadata', record, "Migration Q2 and metadata recipe below: recorded hours and metadata/default provenance for both datasets; planned ALTER time plus smaller recorded hours")
        self.pin('record.additive', record, 'Repeat migration Q4 on pass-2 ALTER_DAY immediately before launch; enumerate actual additive columns and bind accepted cutoff')
        self.pin('record.saved_config', record, 'config-pre-v2.1.0.generation.txt')
        lines = record.splitlines()
        start = next((i for i, line in enumerate(lines) if line.startswith('| Stage / record field | Value |')), None)
        self.assertTrue(start is not None, 'Document pin record.table: missing value table')
        fields = 0
        for line in lines[start + 2:]:
            if not line.startswith('|'):
                break
            cells = [cell.strip() for cell in line.strip().strip('|').split('|')]
            self.assertTrue(len(cells) == 3, 'Document pin record.table: expected three cells')
            field, value, source = cells
            allowed = value == '' or (value == '`storage: window`' and 'storage' in field.lower())
            self.assertTrue(allowed, 'Document pin record.blank_values: fabricated value in template')
            self.assertTrue(field in REVIEWED_GO_NO_GO_SOURCES,
                            'Document pin record.sources: unreviewed source row')
            name = f'record.source.{fields + 1:02d}'
            expected = REVIEWED_GO_NO_GO_SOURCES[field]
            with self.subTest(pin=name):
                self.assertTrue(normalized(source) == normalized(expected),
                                f'Document pin {name}: source cell changed or contains a result')
                self.assertTrue(re.search(r'\b(?:GO|NO-GO)\b', source) is None,
                                f'Document pin {name}: source cell contains a decision')
            PIN_EVENTS.append((name, self.active_path, 'source_cell', (field, expected), line))
            fields += 1
        self.assertTrue(fields == len(REVIEWED_GO_NO_GO_SOURCES),
                        'Document pin record.table: missing reviewed Go/No-Go source row')
        PIN_EVENTS.append(('record.blank_values', self.active_path, 'blank_table', '| Stage / record field | Value |', record))
        privacy = self.scope(doc, '### Operator identity and private evidence')
        self.pin('evidence.ladder_records_private', privacy,
                 'Ladder-written records such as `deployment.yaml` and '
                 '`retention_operator_account` can carry principal addresses and are private '
                 'by contract; do not copy those addresses into operator-written evidence.')
        self.pin('private.listed_95_requires_proof', doc,
                 'Whenever `95-resume` is listed, phase 00 requires valid existing proof and both flags, '
                 'on a TTY as well as off one. Setting either flag before proof exists refuses.')
        self.pin('private.flags_after_proof', doc,
                 'For the pass-2 run that first produces proof for the active ladder generation, leave both alert flags unset and leave `95-resume` out of that list, even if the same image digest has proof from an older generation.')
        self.pin('private.generation_bound_alert_records', doc,
                 'The current `alert-proof-<digest>.json`, `alert-submission-<digest>.json` and `lease-drill-evidence-<digest>-pass1.json` each carry a `generation` field.')
        self.pin('private.explicit_ref_wins', doc,
                 'An explicit `PMAX_IMAGE_REF` always wins over a build on unsigned and signed invocations: '
                 'phase 50 uses that reference without a build, and on a first install without an '
                 'age/source-commit check')
        self.pin('private.upgrade_image_built_here', doc,
                 'On an upgrade, phase 50 deploys an image it does not build (a named one, a signed '
                 "continuation's or an unfinished generation's) only when `image-build-<digest>.json`, which "
                 "phase 50 writes after each of its own builds, names that image and this checkout's product "
                 'tree; otherwise it stops before the deploy.')
        self.pin('pass1.private_digest_source', record,
                 "from `deployment.yaml`'s `image:` field written by phase 65 or the "
                 "`PMAX_IMAGE_DIGEST=` value in phase 80's printed LOCAL line, for the signed pass.")
        metadata = self.scope(doc, '### Config save and observation recipes')
        self.pin('metadata.private_default', metadata,
                 'If a successful dataset metadata response omits `maxTimeTravelHours`, '
                 'record 168 hours with `time_travel_hours_source: default`; otherwise '
                 'record the value with `time_travel_hours_source: metadata`.')
        self.pin('metadata.recipe_effective_hours', metadata,
                 'maxTimeTravelHours: ((.maxTimeTravelHours // "168") | tonumber)')
        self.pin('metadata.recipe_provenance', metadata,
                 'time_travel_hours_source: (if .maxTimeTravelHours == null then "default" else "metadata" end)')

    def test_after_invariants_and_real_run_reconciliation(self):
        doc = self.document('RUNBOOK.md', private=True)
        recon = self.scope(doc, '### Scheduled-run budget reconciliation')
        self.pin('budget.parent_sql.fragment', self.sql(recon, 'budget.sql'), 'AND parent_job_id IS NULL')
        self.pin('budget.run_id_sql', self.sql(recon, 'budget.sql'), "WHERE label.key = 'run_id' AND label.value = @run_id")
        self.pin('budget.scripts_once', recon,
                 "Scripts count once, matching the report's `(submissions)` line; do not add child jobs a second time.")
        weekly = self.scope(doc, '### Weekly credential-flip detector')
        self.pin('detector.allowed_auditor', weekly, 'An audit-labelled job is exempt only when its principal is the recorded operator account or runtime service account and it has both `app=pmax` and `stage=audit`.')
    def test_public_after_invariants_and_evidence_recipes(self):
        doc = self.document('docs/migrations/v2.1.0.md')
        intro = self.scope(doc, '# Upgrade to v2.1.0', '## Prepare the guards before step 0')
        self.pin('evidence.never_commit_plan', intro,
                 '`--plan` prints configured principals, including editor addresses; never commit it.')
        self.pin('evidence.private_scratch_permissions', intro, 'umask 077')
        self.pin('evidence.unique_scratch', intro,
                 'EVIDENCE_SCRATCH=$(mktemp -d "${TMPDIR:-/tmp}/pmax-migration-evidence.XXXXXX")')
        self.pin('evidence.scratch_fail_closed', intro, ': "${EVIDENCE_SCRATCH:?')
        self.pin('evidence.scratch_strict_shell', intro, 'set -euo pipefail\numask 077')
        self.pin('evidence.scratch_cleanup', intro,
                 "trap 'rm -rf \"$EVIDENCE_SCRATCH\"' EXIT")
        self.pin('dates.alter_day', intro,
                 '`ALTER_DAY` is the UTC day of the proposed live retention ALTER;')
        self.pin('dates.published_as_of', intro,
                 "`AS_OF` is the published run's reporting date, read from its report; "
                 'use it for Q6 and the +24 h/+72 h reporting-window checks, not for loss acceptance.')
        recipes = self.scope(doc, '## Evidence query recipes', '**Q1, live partition loss and minimums.**')
        commands = [line for block in re.findall(r'```bash\n(.*?)\n```', recipes, re.S)
                    for line in block.replace('\\\n', ' ').splitlines()
                    if line.startswith('bq query ')]
        self.assertTrue(len(commands) == 1, 'Document pin evidence.runner: missing unique query runner')
        runner = commands[0]
        for label, option in (
            ('cap', '--maximum_bytes_billed="$EVIDENCE_BYTES_CAP"'),
            ('app', '--label=app:pmax'),
            ('env', '--label="env:$PMAX_ENV"'),
            ('audit', '--label=stage:audit'),
        ):
            self.pin('evidence.runner.' + label, runner, option)
        self.pin('dates.cutoff_alter_day', recipes,
                 'set `CUTOFF` to the ISO date computed from the pass-2 `ALTER_DAY` and window.')
        q1 = self.scope(doc, '**Q1, live partition loss and minimums.**', '**Q2')
        self.pin('dates.q1_cutoff_alter_day', q1, 'Bind `@cutoff` to\n`ALTER_DAY - reporting_window_days - 1`')
        after_dates = self.scope(doc, '## Go/No-Go and after-invariants')
        self.pin('dates.after_bound_published_as_of', after_dates, 'is at or after `AS_OF - reporting_window_days - 1` in window mode')
        self.pin('dates.q6_published_as_of', after_dates, "`AS_OF - R` through `AS_OF - 1`, using the published report's `AS_OF` in Q6")
        after = self.scope(doc, '## Go/No-Go and after-invariants')
        for name, needle in (
            ('iamcredentials', 'Looker account created with listed organization agents, all editors are users of those organizations, `iamcredentials` enabled, pre-check green.'),
            ('preserve_pass1', 'Preserve the separate regular `observation-before-<digest>-<generation>-pass1.json` and `observation-before-<digest>-<generation>-pass2.json` in the Go/No-Go evidence directory; `observation-before.json` remains the regular active reading.'),
            ('both_triples', 'Record preserved pass 1, active pass 2 and the after reading from `observation-gate-<digest>.json`. The migration itself must leave the observation triple unchanged; explain manual/drill additions and require no component regression from the preserved pass-1 baseline.'),
        ):
            self.pin('after.' + name, after, needle)
        query = self.scope(doc, '**Q5, pre-drop cutover readers.**', '**Q6, reporting versus marts.**')
        self.pin('cutover.exclude_ddl', self.sql(query, 'cutover.sql'), "statement_type NOT IN ('CREATE_VIEW', 'DROP_VIEW')")
        self.pin('cutover.exclude_runtime', self.sql(query, 'cutover.sql'), 'user_email != @runtime_account')
        self.pin('cutover.audit_principal', self.sql(query, 'cutover.sql'), 'user_email IN (@operator_account, @runtime_account)')
        q6 = self.scope(doc, '**Q6, reporting versus marts.**', '## Rollback appendix')
        self.pin('reporting.all_eight', q6,
                 'Repeat the pattern for all eight reporting tables, taking the exact source, grouping, additive columns and cohort inclusion predicates from `src/pmax_pack/sql/reporting/publish_reporting.sql`;')
        self.pin('reporting.source_sql', self.sql(q6, 'reporting.sql'), 'FROM `PROJECT.MARTS.mart_campaign_truth`')
        self.pin('reporting.target_sql', self.sql(q6, 'reporting.sql'), 'FROM `PROJECT.REPORTING.campaign_truth`')
        self.pin('reporting.full_join', self.sql(q6, 'reporting.sql'), 'FROM expected AS e FULL OUTER JOIN actual AS a USING (date)')
        self.pin('reporting.absolute_tolerance', q6,
                 '--parameter="absolute_tolerance:FLOAT64:$ABSOLUTE_TOLERANCE"')
        self.pin('reporting.relative_tolerance', q6,
                 '--parameter="relative_tolerance:FLOAT64:$RELATIVE_TOLERANCE"')
        q6_sql = self.sql(q6, 'reporting.sql')
        for field in ('conversions', 'conversions_value', 'all_conversions',
                      'all_conversions_value'):
            self.pin('reporting.null_mismatch.' + field, q6_sql,
                     f'(e.{field} IS NULL) != (a.{field} IS NULL)')
            self.pin('reporting.tolerance.' + field, q6_sql,
                     f'ABS(e.{field} - a.{field}) > @absolute_tolerance + '
                     f'@relative_tolerance * GREATEST(ABS(e.{field}), ABS(a.{field}))')
            self.absent('reporting.no_exact_float.' + field, q6_sql,
                        f'e.{field} IS DISTINCT FROM a.{field}')

    def test_paused_morning_duty_and_offboarding_order(self):
        doc = self.document('RUNBOOK.md', private=True)
        offboard =self.scope(doc, '### Reader-account offboarding')
        self.ordered('offboarding.steps', offboard,
                     ('last seven days', 'Notify or repoint', 'Disable',
                      'token mint and a chart refresh fail',
                      'Remove the reporting dataset access entry and bindings', '30-day hold'))
        self.pin('offboarding.disabled_readback', offboard, "--format='value(disabled)'")
        incident = self.scope(doc, '### Incident checkpoint reset and deletion boundary')
        self.pin('checkpoint.wait_buffer', incident,
                 'Wait until `tables.get` shows no `streamingBuffer` on `load_checkpoints`, then re-run the same reset:')

    def test_public_operations_recovery_contract(self):
        doc = self.document('docs/operations.md')
        scopes = {
            'checkpoint': '## History checkpoints',
            'observe': '## Daily execution and failure handling',
            'publish': '## Rebuild and publish controls',
            'detector': '## Credential-flip detector',
            'incident': '## Incident deletion and recovery',
            'budget': '## Runtime budget and query cost',
        }
        for name, needle in (
            ('checkpoint.hash', 'The checkpoint hash contains only the family A, B and C query texts plus the Google Ads API version.'),
            ('checkpoint.start_independent', 'Neither an explicit start_date nor the omitted-start default enters the hash.'),
            ('observe.deployment_timezone', 'Deployments require timezone_override; the observe stage uses that timezone.'),
            ('checkpoint.backfill_lease', 'Backfill acquires the shared run lease mode, so it cannot overlap another holder of the pipeline lease.'),
            ('observe.deadline', 'Complete the observe stage before midnight in the deployment timezone.'),
            ('observe.selection', 'Its rows stay in the append-only log, and the pack selects the lexically greatest run ID among successful observe stages for that account and observed date.'),
            ('publish.guard', 'A real rebuild refuses to replace a newer reporting generation unless --allow-older-as-of is supplied.'),
            ('publish.dry_guard', 'In a dry run the older-as-of publish guard is recorded as not evaluated (dry run), so an older-date refusal appears only on a real run.'),
            ('detector.cadence', 'Run the credential-flip detector in the Go/No-Go after-invariants, every Monday after the scheduled run, and after editor or data-source changes.'),
            ('detector.identity', 'Audit labels exempt only the recorded operator or runtime principal with both app=pmax and stage=audit; labels on another principal never authorize it.'),
            ('incident.observations', 'Delete the approved observed_date partitions together with their Avro copies.'),
            ('incident.outside_window', 'Reset the approved account/month checkpoint, supervise backfill to re-land the chunk, then rebuild with --window-start covering those dates.'),
            ('incident.in_window', '| Click days inside the re-pull window | They cannot be durably removed while the account remains configured.'),
            ('incident.no_mid_ladder', 'Incident deletion is operator-owned and never runs mid-ladder.'),
            ('incident.case2_observation_rows', 'Delete the reviewed range from every click-day table and copy, including observation rows for those click dates.'),
            ('incident.case_pair', 'Always perform the observation/Avro case for the affected history.'),
            ('incident.re_record', 'After deletion, re-record the active observation-before.json using the phase-25 query against the raw dataset and record the deletion and new triple in the incident record.'),
            ('incident.no_erasure', 'Do not claim immediate physical erasure.'),
            ('incident.retention', 'After a deletion, BigQuery keeps the data recoverable for the effective time-travel window, from two to seven days, followed by seven more days of fail-safe retention.'),
            ('checkpoint.buffer', 'If load_checkpoints has a streaming buffer, reset refuses before deleting anything.'),
            ('budget.parents', 'Excluding child jobs makes the submission count comparable and avoids counting a script and its statements twice.'),
        ):
            heading = '## Incident deletion and recovery' if name == 'checkpoint.buffer' else scopes[name.split('.')[0]]
            self.pin('operations.' + name, self.scope(doc, heading).replace('`', ''), needle)
        self.pin('operations.budget.parents.sql', self.sql(self.scope(doc, scopes['budget']), 'operations.budget.sql'), 'AND parent_job_id IS NULL')
        protection = self.scope(doc, '## Identities, credentials and data protection')
        for name, needle in (
            ('expiry', 'Automatic partition expiry produces no `TableDataChange` entry in this per-principal trail; inspect partition metadata to prove retention.'),
            ('avro', "Observation Avro copies under `observations/<account>/<observed_date>/` are outside the report bucket's lifecycle."),
        ):
            self.pin('operations.protection.' + name, protection, needle)
        self.absent('operations.retired_dry_source', doc, 'dry_run_config_fallback')

    def retention_provenance(self, name, private=False):
        doc = self.document(name, private=private)
        self.pin('retention.recorded_provenance.' + name, doc,
                 'The retention record carries `time_travel_hours` and '
                 '`time_travel_hours_source` for raw and marts, including each attempt.')

    def test_public_retention_record_and_operator_check_provenance(self):
        self.retention_provenance('docs/migrations/v2.1.0.md')

    def test_private_retention_record_and_operator_check_provenance(self):
        self.retention_provenance('RUNBOOK.md', private=True)

    def incident_baseline(self, name, heading, private=False):
        doc = self.scope(self.document(name, private=private), heading)
        for rule, needle in (
            ('build', '`PMAX_FORCE_BUILD=1` with `PMAX_IMAGE_REF` unset starts a build and a generation; it does not guarantee a new digest.'),
        ):
            self.pin('incident.baseline.' + rule + '.' + name, doc, needle)

    def test_public_incident_deletion_starts_a_fresh_baseline(self):
        self.incident_baseline('docs/operations.md', '## Incident deletion and recovery')
        self.incident_baseline('docs/migrations/v2.1.0.md', '### Guard: resume')

    def test_private_incident_deletion_starts_a_fresh_baseline(self):
        self.incident_baseline('RUNBOOK.md', '### Incident checkpoint reset and deletion boundary', private=True)

    def detector_positive_controls(self, name, heading, private=False):
        doc = self.scope(self.document(name, private=private), heading)
        for rule, needle in (
            ('logging', 'Verify BigQuery DATA_READ audit logging is enabled for the project with no exemptedMembers.'),
        ):
            self.pin('detector.control.' + rule + '.' + name, doc.replace('`', ''), needle)

    def test_public_detector_positive_controls(self):
        self.detector_positive_controls('docs/operations.md', '## Credential-flip detector')
        self.detector_positive_controls('docs/migrations/v2.1.0.md', '## Go/No-Go and after-invariants')

    def test_private_detector_positive_controls(self):
        self.detector_positive_controls('RUNBOOK.md', '### Weekly credential-flip detector', private=True)

    def test_public_operations_editor_credential_fallback(self):
        doc = self.document('docs/operations.md')
        self.pin('operations.editor.credential_fallback',
                 self.scope(doc, '## Identities, credentials and data protection'),
                 "Editing a service-account data source without `actAs` switches it to the editor's personal credentials.")

    def test_public_looker_editor_credential_fallback(self):
        doc = self.document('docs/looker.md')
        self.pin('looker.editor.credential_fallback',
                 self.scope(doc, '## Share, hand over, and revoke'),
                 "Editing a service-account data source without `actAs` switches it to the editor's personal credentials.")

    def test_public_bootstrap_inputs(self):
        doc = self.document('deploy/iam.md')
        section = self.scope(doc, '## Bootstrap inputs')
        block = re.search(r'```bash\n(.*?)\n```', section, re.S)
        self.assertIsNotNone(block, 'bootstrap shell block')
        for variable in ('PMAX_DEPLOYER_MEMBER', 'PMAX_OPERATOR_MEMBER',
                         'PMAX_OAUTH_PUBLISHING_STATUS'):
            self.pin('bootstrap.' + variable, block.group(1), 'export ' + variable + '=')
        self.pin('bootstrap.oauth_publishing_values', section,
                 '`production` for user type External with publishing status In production, '
                 'or `internal` for user type Internal, which has no publishing status')

    def test_public_quota_billed_byte_basis(self):
        doc = self.document('deploy/iam.md')
        quota = self.scope(doc, '### Measure and prove the query quota')
        self.pin('quota.billed_basis', quota,
                 'Size `PMAX_CI_DAILY_QUERY_QUOTA_MIB` from billed bytes; processed bytes are diagnostic only.')
        self.pin('quota.billed_sql', self.sql(quota, 'quota.sql'),
                 'CAST(CEIL(SUM(total_bytes_billed) / 1048576.0) AS INT64) AS measured_mib')

    def test_public_looker_sharing_and_asset_counting(self):
        doc = self.document('docs/looker.md')
        self.pin('looker.cohort_asset.counting', self.scope(doc, '### `pmax_reporting.cohort_asset`'),
                 "Counting filter: `cohort_counting = 'arp_calendar'`; apply the cohort filters")


# Moved from the bash portion of deploy/tests/test_deploy_plan.sh: each needle
# names a file, flag, input or command the operator uses.
OPERATOR_FACT_PINS = (
    ('RUNBOOK.md', 'previous-image.txt'),
    ('RUNBOOK.md', 'No `docker build`, `gcloud builds submit`'),
    ('RUNBOOK.md', 'For phase 80, run the `LOCAL` command printed by the live phase'),
    ('RUNBOOK.md', '`sha256:PLAN_DIGEST` placeholder'),
    ('RUNBOOK.md', '`image_digest mismatch` refusal'),
    ('RUNBOOK.md', 'signed-review-validation-<digest>.json'),
    ('RUNBOOK.md', 'reviewed_at predates phase 70'),
    ('RUNBOOK.md', 'PMAX_IMAGE_REF=<printed-recorded-image-digest>'),
    ('RUNBOOK.md', 'First invocation: leave PMAX_PARITY_LOCAL_CONFIRMED and PMAX_SIGNED_REVIEW unset'),
    ('RUNBOOK.md', 'Re-run with both PMAX_PARITY_LOCAL_CONFIRMED and PMAX_SIGNED_REVIEW set'),
    ('RUNBOOK.md', 'PMAX_MIGRATION_REVIEWED=1 \\'),
    ('RUNBOOK.md', 'PMAX_PARITY_LOCAL_CONFIRMED=1 \\'),
    ('RUNBOOK.md', 'PMAX_SIGNED_REVIEW="$SIGNED_REVIEW" \\'),
    ('RUNBOOK.md', 'PMAX_ALERT_CONFIRMED=1 \\'),
    ('RUNBOOK.md', 'PMAX_SKIPPED_ALERT_SILENT=1 \\'),
    ('docs/operations.md', 'sets `PMAX_IMAGE_REF` to the prior digest'),
)
PRIVATE_DOCUMENTS = {'RUNBOOK.md', 'AGENTS.md'}


class OperatorFactPinTests(unittest.TestCase):
    def test_operator_fact_pins(self):
        for path, needle in OPERATOR_FACT_PINS:
            with self.subTest(path=path, needle=needle):
                target = root / path
                if path in PRIVATE_DOCUMENTS and not target.exists() and not (root / 'deployments').is_dir():
                    self.skipTest('private document absent from public export')
                self.assertIn(needle, target.read_text(), f'{path} lost an operator fact')

    def test_recorded_rollback_anchor_is_read_from_its_file(self):
        """The anchor record names a digest and a source commit; the RUNBOOK reads
        the digest from that file instead of repeating it, and names the
        fingerprint-fix commit the record carries."""
        anchors = sorted((root / 'deployments').glob('*/rollback-anchor.txt'))
        if not (root / 'deployments').is_dir():
            self.skipTest('private deployment records absent from public export')
        self.assertEqual(len(anchors), 1, 'expected exactly one deployments/*/rollback-anchor.txt')
        record = dict(line.split('=', 1) for line in anchors[0].read_text().splitlines() if '=' in line)
        self.assertTrue(record.get('anchor_digest') and re.fullmatch(r'[0-9a-f]{40}', record.get('anchor_source_commit', '')),
                        'rollback-anchor.txt lacks anchor_digest or anchor_source_commit')
        runbook = (root / 'RUNBOOK.md').read_text()
        self.assertIn('''ROLLBACK_IMAGE_REF="$(sed -n 's/^anchor_digest=//p' "$RECORDS/rollback-anchor.txt")"''', runbook)
        if record.get('fingerprint_fix_commit'):
            self.assertIn(record['fingerprint_fix_commit'], runbook)
