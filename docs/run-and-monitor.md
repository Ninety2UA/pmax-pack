# Run and monitor the pack

<img src="diagrams/section-runbook.png" width="72" height="72" alt="">

The pack runs every night by itself. Your part is one look each morning: did
the published date move forward, and does the report say PASS? This page also
covers a run by hand, the alerts, and what a night costs. Failures, rebuilds
and incidents are in [Operations](operations.md).

## Each night and each morning

Each night Cloud Scheduler starts the Job at 04:00 in the deployment timezone.
The run extracts, loads, observes, builds, validates and publishes (see
[the nightly data path](architecture.md#the-nightly-data-path)), writes its report, and, when
it ends SUCCESS with a PASS report, writes the success line that the missed-run
alert counts. Each morning, confirm that the published reporting date moved
forward and read the report ([Read the run report](#read-the-run-report)).

To start a run by hand, first check that no execution is running and no run
holds the lease, with the execution and lease reads of the
[idle checks](operations.md#paused-morning-execution). The Scheduler's
state needs to read `PAUSED` only while an upgrade has it paused. Then:

```bash
gcloud run jobs execute pmax-pack-daily --project="$PROJECT" --region="$REGION" \
  --args=run --async --format='value(metadata.name)' --quiet
```

The command prints the execution name. Read its outcome with:

```bash
gcloud run jobs executions describe EXECUTION_NAME --project="$PROJECT" --region="$REGION" \
  --format='value(status.completionTime,status.succeededCount,status.failedCount)' --quiet
```

A run that finds the lease held ends SKIPPED: it writes its ledger rows and a
SKIPPED report, and loads and publishes nothing. A second
complete run on the same day extracts and publishes the same dates again, and
its observation reading takes the place of the earlier one. A rebuild or
backfill you start through the Job needs `--task-timeout=6h` (or `24h`);
otherwise Cloud Run stops it after the Job's one-hour default.
[Operations](operations.md) covers failures, rebuilds and history repairs.

## Read the run report

Each run writes its report to `reports/<deployment>/<run_id>.md`. An executed
daily `run`, whether PASS or FAIL, advances `latest.md`. SKIPPED runs, rebuilds,
and backfills leave that pointer unchanged.

| Signal | Operator interpretation |
|---|---|
| HARD assertion failure | The candidate was not published. Start with the named assertion and keep the previous reporting generation available. |
| SOFT finding | Read the affected grain, date range, and reason; publication can proceed. |
| `FAILED` with `terminated by SIGTERM` | The execution was cancelled or reached the task timeout. The report names the stage it reached; the lease it kept expires by itself. |
| `load_rejected_rows` above zero | Google returned fact rows without a date or outside the requested window. They were counted and not loaded. |
| `unavailable` cohort cells | Read `unavailable_reason`: first-snapshot coverage, seed-only readings, carry gaps, the reporting-window cap, a reported conversion with no lag row, a lag row or a stored reading without a number, a window rung with no total row, a reporting window that is not a lag bucket boundary, or a reading due after the last successful observation. |
| An empty breakdown table | The run report notes why: `the source returned no rows`, `not loaded: no coverage in the window`, or for `product_groups` `the loaded rows hold no Shopping leaf`. |
| Pending incremental chunks | History extraction is incomplete; compare `pending_before` and `pending_after`. |
| Retention drift | Reconcile table options through [the operator procedure](data-model.md#operator-command-used-by-the-ladder); the runtime reports drift and does not apply ALTERs. |
| Mixed chart generations | Refresh every source and compare both `as_of` and `run_id` before diagnosing a data reconciliation defect. |
| Alert: no successful run in 25 hours | No daily run wrote its success line. Check the Scheduler job, the last execution, and the lease. A failed, skipped, paused, or never-started night looks the same to this alert. Right after the ladder first creates the alert's metric, it opens once and closes by itself ([Alerts](#alerts)). |

To check a set of published tables against the raw tables, and against a
Google Ads export when you have one, run `scripts/number_check.py`
([operations](operations.md)). It only reads. `--raw-as-of` repeats a
check against the raw tables as they stood at an earlier moment, for a proof
taken before a nightly load restated days.

Raw and observation data contains aggregate advertising performance and entity
configuration, not end-user identifiers. [Operations](operations.md) defines
access, sharing, revocation, and the three incident-deletion cases.
The observation Avro copies have a separate lifetime from report objects.

## Alerts

The ladder sets up four alert policies. Phase 40 creates the one for
unexpected access to the credential secret, phase 45 the one for the query
quota, and phase 90 the ones for a failed execution and for a night without a
successful run. The last one opens when 25 hours pass without the line a
successful daily run writes. [IAM](../deploy/iam.md) describes each policy; the
missed-run drill and its seed line are in
[the v2.2.0 migration page](migrations/v2.2.0.md#missed-night-alert).

Expect the missed-run alert to open once within minutes of the ladder's first
phase 90, and to close by itself. Phase 90 creates the log-based metric
`pmax_daily_run_success` and the policy that watches it with
`absent_over_time(...[25h])`. A new log-based metric counts only log entries
that arrive after it exists ([Cloud Logging](https://docs.cloud.google.com/logging/docs/logs-based-metrics)).
The success lines written earlier in the ladder, such as the one from
phase 75's lease drill, do not count. So the metric starts empty and the
condition holds at its first evaluation. This happens on a first install and
on an upgrade from a release that had no such metric, v2.1.x included. The
alert closes about ten minutes after the next success line reaches the
metric: the seed line of the alert drill, a successful `run` in a later
ladder invocation (phase 75 starts one each time), a manual morning `run`, or
the first night after resume. A later upgrade updates the existing metric,
which keeps counting.

## Cost and runtime budget

To keep submitted jobs and idle waits between independent steps low, fact
loads use one landing load and swap per table, ready transforms run
concurrently, a table that exists gets no DDL job, and report collection is
pooled. The deployment's first two scheduled reports establish the measured
baseline. Expect the first reading to exceed the 120-second stage-span
target. That target is informational and excludes startup and tail work.

The report separates startup, stage span, tail, and process total, with job
submissions, billed bytes and child jobs per stage, rows loaded, and load-path
jobs. Process timing begins at CLI entry and excludes the final report
upload; compare it with Cloud Run execution timestamps to understand time
outside that interval. `Total jobs` counts submissions, so to reconcile it against `JOBS_BY_PROJECT`, filter on
`parent_job_id IS NULL` and the run label. That recipe applies to real nightly
runs, not rebuild dry runs. See [operations](operations.md) for the query.

Report queries bill to the client project. Dataset grants bound the data they
can read; under on-demand pricing, the project's configured
[per-user daily query quota](https://docs.cloud.google.com/bigquery/docs/custom-quotas)
bounds usage. The operator sets that quota from a measured estimate in phase 45,
as described in [IAM](../deploy/iam.md). Review Cloud Billing by environment and
application labels alongside run budgets; a runtime target is not a spending
cap.

Before widening a window, run a cost dry run against the verification pair:

```bash
uv run pmax-pack rebuild \
  --as-of 2026-09-25 \
  --target-dataset pmax_marts_verify \
  --dry-run
```

The command uses the configured reporting window and does not publish data. It
validates every statement of every step and reports the sum of their
estimates, one submission per statement.
Its older-`as_of` publication guard is recorded as `not evaluated (dry run)`;
a real rebuild can still refuse to replace newer reporting data. Targeting the
live marts uses the production lease; the verification pair has a lease of its
own. See [operations](operations.md)
before using `--allow-older-as-of` or `--window-start`.
