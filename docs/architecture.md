# How the pack runs

<img src="diagrams/section-operations.png" width="72" height="72" alt="">

One Cloud Run Job does all the work, in your own Google Cloud project. It reads
Google Ads, builds and checks the tables in BigQuery, publishes them, and
writes a report. Nothing else has to stay switched on between two nights.

<p align="center">
<img src="diagrams/architecture.png" width="960" alt="Inside your Google Cloud project one Cloud Run Job, started every night by Cloud Scheduler, reads the Google Ads accounts you list. It uses one settings file and one pinned credential. It writes raw data, clean marts and, after the check, fourteen reporting tables in BigQuery. Your reports see these fourteen tables and nothing else. A run report, a ledger and alerts go to you.">
</p>

## Start and single writer

Cloud Scheduler starts the private Cloud Run Job at 04:00 in the deployment
timezone (`timezone_override`). The Job reads private YAML configuration and a numeric
Secret Manager version, then acquires the single-writer lease. A competing
execution records `SKIPPED` and performs no stages. Scheduler retries a failed
trigger call up to three times, waiting 15, 30 and 60 seconds between
attempts (105 seconds of waiting in total), and gives each attempt a
60-second deadline. The deployment ladder sets these retries only after the
missed-night alert exists, right before it resumes the job. A retry that
arrives while a run holds the lease is skipped the same way. A retry that
arrives after the run ended starts a second complete run of the same day: it
extracts and replaces the same dates again, its observation reading takes the
place of the earlier one, and it publishes again. The Job's task timeout is one hour.

## When a run is stopped

A cancelled or timed-out execution submits no further BigQuery job, sends one
cancel to each job it has running, records `FAILED` with the stage it reached,
and exits inside Cloud Run's ten-second grace period. It keeps its lease so
that no other run starts while one of its jobs can still finish: two minutes
when every job confirmed its cancel, longer when one may still be running. A
run killed without warning is closed by the run that takes over its expired
lease. An unexpired lease that names no run counts as held.
[Operations](operations.md) has the exact times.

## Datasets

The datasets have distinct readers and lifetimes:

| Dataset | Role |
|---|---|
| `pmax_raw` | Landed fact partitions, entity snapshots, and the append-only observation diary. |
| `pmax_marts` | Typed intermediates (latest row per key, read straight from raw), additive marts, entity history, and score marts. |
| `pmax_reporting` | The fourteen reporting tables. The read-only service account for your reports, `pmax-looker`, has its only data grant here. |
| `pmax_ops` | Run and stage evidence, assertions, and extraction checkpoints. |
| `pmax_marts_verify`, `pmax_reporting_verify` | The paired rebuild and migration rehearsal destinations. A rebuild into them holds a lease of its own, so two cannot write the same tables. |
| Snapshot and parity datasets | Upgrade evidence and isolated comparison work, with their own access boundaries. |

## Publication

A reporting publication first prepares table schemas, then replaces the
contents of all fourteen tables in one transaction. A HARD validation failure
prevents that publication. The marts may then hold the attempted generation,
while your reports still read the previous one. The SQL uses BigQuery's
[atomic multi-table transaction support](https://docs.cloud.google.com/bigquery/docs/transactions).
A report can still show cached results, or two charts of which one was queried
before the switch and the other after it. Compare both `as_of` and `run_id` after refreshing every
source, and configure freshness as described
in the [Looker guide](looker.md).

## The nightly data path

<p align="center">
<img src="diagrams/daily-run.png" width="960" alt="One night. Cloud Scheduler starts one Cloud Run Job, and only one run can write at a time. The job goes through eight steps: extract, load, observe, backfill with incremental storage only, build, validate, publish and report. All fourteen tables switch at once. When a hard check fails nothing is published, you keep the last good tables and an alert goes out.">
</p>

The shared stage order is:

```text
extract -> load -> observe -> backfill -> build
        -> validate -> publish -> report
```

Extraction runs 23 queries. The five breakdown queries come first, on two
workers: each table is fetched in date chunks, loaded in parts into a landing
table, and counted per account and day. Their spools are closed before the
other 18 queries start. Those run through a bounded pool and spool rows per
table; one query feeds both `entities_asset` and `entities_asset_group_asset`.
A failed query is retried, so one transient Google Ads error does not fail the
night. No load begins until extraction succeeds for every required account.
The five breakdown tables and `breakdown_coverage`, which holds their counts,
are replaced together in one transaction. Each other fact table gets one
landing load and its own transactional range replacement; entity snapshot
loads share the 25-worker load pool. The
replacement clears empty days inside the fetched interval and leaves trailing
days outside it untouched. Landing tables have a 24-hour expiration and a
guarded cleanup path.

Each load checks the lease again before it writes a raw table. Fact rows
without a date, or dated outside the requested window, are rejected and
counted; the report shows them as the SOFT check `load_rejected_rows`. The
marker that makes a snapshot day complete is written last, so a partial load
leaves no complete day behind.

The observe stage appends readings before the optional history backfill. In
`window` mode that backfill stage records zero pending chunks. In `incremental`
mode it resumes unfinished monthly chunks, recording a checkpoint only after a
successful swap. Scores, lag, and cohorts are one `build` stage, so a transform
starts as soon as its own inputs are ready; dependencies and stage boundaries
still determine execution order. A table that already exists gets no
`CREATE TABLE` job. For troubleshooting, `--serial` runs transforms,
assertions, and report collectors one at a time.

The nightly pull and click-keyed transforms include the partial run day:
`as_of - R` through `as_of`, where `R = reporting_window_days`. Reporting
publication excludes that partial day and exposes `as_of - R` through
`as_of - 1`. `asset_approvals` is the exception: it publishes the `as_of`
snapshot only. Enlarging a rebuild's `--window-start` can derive older marts,
but does not enlarge the reporting tables.

## What the pack is built on

The pack runs on its own code. For its parity check it also ships unchanged
copies of Google's open-source Performance Max reporting queries, taken from
one fixed commit that [PIN.md](../src/pmax_pack/reference/best_practices/PIN.md)
records. The tests compare the pack against those queries; the nightly run
never executes them. The [data model](data-model.md#mapping-to-the-reference-queries)
lists the exact mapping and what it leaves out on purpose. The App Reporting
Pack (ARP) informed the reporting window and the asset-day labels and is not
needed at run time.
