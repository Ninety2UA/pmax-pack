# pMax Performance Pack

<img src="docs/diagrams/section-overview.png" width="72" height="72" alt="An emerald window over layered data">

<picture>
  <source media="(prefers-reduced-motion: reduce) and (prefers-color-scheme: dark)" srcset="docs/diagrams/readme-hero-dark-static.png">
  <source media="(prefers-reduced-motion: reduce)" srcset="docs/diagrams/readme-hero-static.png">
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/readme-hero-dark.webp">
  <img src="docs/diagrams/readme-hero.webp" width="1600" alt="Looping animation of one night: a single Cloud Run Job starts every step in turn. Performance Max rows stream from Google Ads into a new typed-history layer in BigQuery, feed validated marts, pass a validation scan, and one transaction swaps all eight reporting tables to the new generation at once; Looker Studio redraws, the job checks off its run report, and the reporting window moves forward one day.">
</picture>

An operator-owned Google Ads pipeline for BigQuery, with campaign truth, asset
diagnostics, cohort CPA and ROAS, and a report explaining what each run could prove.

The pack publishes eight tables for Looker Studio. They hold the configured
reporting window, fully restated each night. The operator chooses whether
older click-day history expires or accumulates. One Cloud Run Job owns
extraction, validation, publication, and the run ledger.

## Start here

| You want to... | Read |
|---|---|
| Understand the layers, grains, money, and lineage | [Data model](docs/data-model.md) |
| Interpret a D0 or D7 cell and its missing-data state | [Cohorts](docs/cohorts.md) |
| Choose a storage mode and understand what can be lost | [Storage](docs/storage.md) |
| Connect a report and build its calculated fields | [Looker Studio](docs/looker.md) |
| Diagnose a run, rebuild history, or respond to an incident | [Operations](docs/operations.md) |
| Create the Google Ads credential and pick an access level | [Credentials](docs/credentials.md) |
| Install, upgrade, run, or roll back the pack | [Deploy and upgrade](#deploy-and-upgrade) |
| Read the detail of this release's upgrade and rollback | [v2.2.0 migration](docs/migrations/v2.2.0.md) |
| Review permissions or release changes | [IAM](deploy/iam.md) · [Release notes](docs/releases/v2.2.1.md) |

## What you get

Extraction covers an explicit account allowlist, and each output identifies
the source and build that produced it.

| Capability | Delivered behavior |
|---|---|
| Reporting | Eight materialized tables in `pmax_reporting`, restricted to the last `reporting_window_days` full click days. The default is 90. |
| Campaign truth | Campaign-level cost, clicks, impressions, and conversions, kept separate from asset attribution. |
| Asset diagnosis | Asset and asset-group facts, entity history, eligibility reasons, creative attributes, and best-practice score marts. |
| Cohorts | Campaign and asset-group lag ladders plus asset observation ladders for every click day that spent money, with explicit `cohort_counting`, provenance, maturity, and unavailable reasons. |
| History | `window` storage expires old click-day partitions; `incremental` storage retains them and resumes monthly extraction chunks. |
| Operations | Lease protection, transactional replacements, digest and secret-version pins, Scheduler retries, an alert for a night without a successful run, run reports, audit evidence, and a deployment ladder (the phased sequence that `deploy/deploy.sh` runs) with an operator review and a rehearsed rollback. |

The pack is an independent runtime. pMaximizer is Google's open-source set of
Performance Max reporting queries. The pack pins one fixed upstream commit,
recorded in [PIN.md](src/pmax_pack/reference/pmaximizer/PIN.md), and the parity
tests compare against it. The pinned pMaximizer queries and rules mapping stay
attributed and testable through parity; the daily marts do not execute Google's
upstream chain. The App Reporting Pack (ARP) informs the reporting window and
asset-day labels but is not a runtime dependency. The exact upstream
mapping and its deliberate omissions are in the [data model](docs/data-model.md#current-fork-transformation-mapping).

## Architecture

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

A cancelled or timed-out execution submits no further BigQuery job, sends one
cancel to each job it has running, records `FAILED` with the stage it reached,
and exits inside Cloud Run's ten-second grace period. It keeps its lease so
that no other run starts while one of its jobs can still finish: two minutes
when every job confirmed its cancel, longer when one may still be running. A
run killed without warning is closed by the run that takes over its expired
lease. An unexpired lease that names no run counts as held.
[Operations](docs/operations.md) has the exact times.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/architecture-dark.png">
  <img src="docs/diagrams/architecture.png" width="960" alt="One Cloud Run Job writes raw data, validates marts, and publishes a separate reporting dataset for Looker Studio">
</picture>

[Editable architecture diagram](docs/diagrams/src/architecture.html)

The datasets have distinct readers and lifetimes:

| Dataset | Role |
|---|---|
| `pmax_raw` | Landed fact partitions, entity snapshots, and the append-only observation diary. |
| `pmax_marts` | Typed intermediates (latest row per key, read straight from raw), additive marts, entity history, and score marts. |
| `pmax_reporting` | The eight dashboard tables. The dedicated read-only Looker service account, `pmax-looker`, has its only data grant here. |
| `pmax_ops` | Run and stage evidence, assertions, and extraction checkpoints. |
| `pmax_marts_verify`, `pmax_reporting_verify` | The paired rebuild and migration rehearsal destinations. A rebuild into them holds a lease of its own, so two cannot write the same tables. |
| Snapshot and parity datasets | Upgrade evidence and isolated comparison work, with their own access boundaries. |

A reporting publication first prepares table schemas, then replaces the
contents of all eight tables in one transaction. A HARD validation failure
prevents that publication. The marts may then contain the attempted generation,
while readers keep the previous reporting generation. The SQL uses BigQuery's
[atomic multi-table transaction support](https://docs.cloud.google.com/bigquery/docs/transactions).
A dashboard can still show cached results or separate charts queried on opposite
sides of the commit. Compare both `as_of` and `run_id` after refreshing every
source, and configure freshness as described
in the [Looker guide](docs/looker.md).

## The nightly data path

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/daily-run-dark.png">
  <img src="docs/diagrams/daily-run.png" width="960" alt="Daily stages proceed through observe, backfill, transforms, validation, publish, and report; failed validation preserves the previous reporting generation">
</picture>

[Editable daily-run diagram](docs/diagrams/src/daily-run.html)

The shared stage order is:

```text
extract -> load -> observe -> backfill -> build
        -> validate -> publish -> report
```

Extraction runs the 16 queries through a bounded pool and spools rows per table
(one query feeds both `entities_asset` and `entities_asset_group_asset`).
A failed query is retried, so one transient Google Ads error does not fail the
night. No load begins until extraction succeeds for every required account.
Each fact table then gets one landing load and its own transactional range
replacement; entity snapshot loads share the 17-worker load pool. The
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
`as_of - 1`. Enlarging a rebuild's `--window-start` can derive older marts,
but does not enlarge the reporting tables.

## Read the right grain

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/data-model-dark.png">
  <img src="docs/diagrams/data-model.png" width="960" alt="Source data passes through typed history and additive marts into bounded reporting tables, with ratios computed in Looker Studio">
</picture>

[Editable data-model diagram](docs/diagrams/src/data-model.html)

| Reporting table | Use it for |
|---|---|
| `performance_campaign` | Campaign metrics by network and metric basis. |
| `performance_asset_group` | Asset-group metrics at the same additive basis. |
| `performance_asset` | Asset-link metrics, including field type. |
| `asset_performance` | Asset detail with eligibility and creative attributes. |
| `campaign_truth` | Campaign totals from the campaign report. |
| `cohort_campaign` | Campaign conversion-lag cohorts. |
| `cohort_asset_group` | Asset-group conversion-lag cohorts. |
| `cohort_asset` | Asset cohorts from the observation diary. |

Looker Studio reads only these eight tables; no views sit in the reporting
path. Create CPA, ROAS, and CTR from the reporting tables using the
[tested calculated-field recipes](docs/data-model.md#looker-studio-calculated-fields).

For example, costs of 10 and 90 with conversion counts of 1 and 3 produce
CPA `(10 + 90) / (1 + 3) = 25`. A zero denominator returns NULL. Select one
currency, and do not combine NETWORK measures with CONVERSION_ACTION measures.
Performance tables do not allocate cost to individual conversion actions.
Asset attribution does not sum to campaign truth; use `campaign_truth` for the
campaign total.

The PRIMARY conversion basis is the campaign's conversion goals as Google
applies them, decomposed exactly by action. [What PRIMARY means](docs/data-model.md#what-primary-means)
defines its scope and the limits of goal evidence.

## Cohort CPA and ROAS

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/cohort-mechanism-dark.png">
  <img src="docs/diagrams/cohort-mechanism.png" width="960" alt="Campaign and asset-group lag readings and asset observations produce separately labelled cohort cells">
</picture>

[Editable cohort diagram](docs/diagrams/src/cohort-mechanism.html)

`cohort_counting` identifies the convention: `google_lag` for campaign and
asset-group rows, `arp_calendar` for asset rows. The default ladder is
`[0, 1, 3, 5, 7, 14, 30]`; D0 applies only to assets. The exact day mapping,
window edge, and worked example are defined once, in
[the cohort guide](docs/cohorts.md).

Every click day that spent money has its rows in all three cohort tables on
both metric bases, even when it brought no conversion: the cells carry the
day's cost and the zero Google reported, as `measured`. Such a day takes its
window from the conversion action settings stored for that date. Where no
settings snapshot covers the day, or an enabled action of the basis is stored
there without a window, the reported zero stays and only the window is unknown:
`window_days` is empty, `window_provenance` is `unavailable`, and there is no
final-window rung. Cohort cost for a key therefore equals its
performance cost, and a nightly check compares the two across the published
window.

A zero is published only when Google reported it. The following cases keep the row
and its cost and leave conversions and value `unavailable`, with the reason in
parentheses. The first is a day whose volume report holds a conversion, a
value, or no number, while the key either has cost and no lag row on the
basis, or has lag rows on the basis that sum to count 0 and value 0, with or
without cost (`no lag row for reported conversions`). The others are a cell
whose lag rows include one without a count or a value
(`lag row without a number`), a window rung that reads a click-day total
with no total row (`no total row for the conversion window`), an asset rung
whose reading falls after the account's last successful observation (`no
observation yet`), a stored reading without a count or a value (`observation
without a number`), and an asset in an account that has no successful
observation at all (`gap exceeded`, and `first snapshot unknown` at D0). A
key whose lag rows carry only part of the reported figure keeps their sums as
`measured`, and the reconciliation check reports the difference.

An action's click-through window caps its ladder and contributes a final window
rung, which holds every conversion Google reports for the click day, including one
in a lag bucket beyond that window (an engaged-view conversion, for example).
On the two aggregate bases, the lag bucket in which a shorter action's
window ends counts once the aggregate age has passed that window, so a 20-day
action's bucket of 14 to 21 days is part of every aggregate rung from age 20
on. An asset observation can carry the preceding non-seed reading for at most
five calendar days. Missing readings remain `unavailable` when that rule cannot
resolve them. Calendar age alone never establishes completeness: inspect
`observed_through`, `maturity`, `provenance`, and `unavailable_reason`.

Click-day cost repeats across counting conventions, rungs, and metric bases.
Filter a cohort chart to one of each, or keep them as chart dimensions; never
aggregate across them. Publication excludes NULL-cost
cells; the operator report retains the diagnostics explaining those omissions.
Older incremental rows that have not been restated can retain NULL
`cohort_counting` and their old labels.

## Choose storage before deployment

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/storage-tiers-dark.png">
  <img src="docs/diagrams/storage-tiers.png" width="960" alt="Storage mode changes click-day retention while both modes expose the same bounded reporting window">
</picture>

[Editable storage diagram](docs/diagrams/src/storage-tiers.html)

| Choice | `window` | `incremental` |
|---|---|---|
| Older click-day history | Expires at `R + 1` days by partition boundary. | Retained without partition expiration. |
| Monthly history backfill | No pending chunks. | Resumes pending chunks from the configured start. |
| `start_date` | Ignored, with a warning if supplied. | Must be month-aligned; an omitted start is the first day of the month containing the run date minus `reporting_window_days`. |
| Dashboard coverage | Last R full click days. | Last R full click days. |
| Entity snapshots and observations | Never automatically expired by this rule. | Never automatically expired by this rule. |

The extra day protects the oldest partition during the run. Retention
follows the partition column, not a table-name prefix, so `snapshot_date` and
`observed_date` partitions are preserved. The reporting and operations datasets never
receive the click-day expiration rule.

Switching from incremental to window can remove accumulated history, and
switching back does not restore deleted data. Parked, unmodified BigQuery
partitions can qualify for long-term storage pricing after 90 days; reads do
not reset that timer. Use the region selector on
[BigQuery pricing](https://cloud.google.com/bigquery/pricing) to see prices for the
deployment's storage model and location. The [storage guide](docs/storage.md) explains the
retention evidence and recovery limits.

The [observation bound](docs/cohorts.md#how-much-observation-history-is-collected)
is also a permanent-loss decision. A larger reporting window later cannot
reconstruct what Google reported on a day the pack did not observe.

## Deploy and upgrade

Run everything in this section from the product root of a checkout of this
release. `deploy/deploy.sh` is the deployment ladder: it runs its phases 00 to
95 in order on every invocation and stops at the first phase that needs you.
Phases 70 and 75 start new runs of the Job on every invocation, so plan for
each invocation to last at least as long as those runs.

### Before you start

You need:

- Python 3.12 through `uv`, the Google Cloud CLI with `bq`, and the Docker CLI
  with buildx. Phase 00 stops if `gcloud`, `bq`, `uv` or `docker` is missing.
  By default, phase 50 builds the image in Cloud Build, and the Docker CLI only
  inspects the published image. The opt-in `PMAX_BUILD_MODE=local` builds
  locally and needs a local Docker engine.
- An existing Google Cloud project with billing enabled, the label `app=pmax`,
  an organization above it (directly or through folders), and the
  organization policy `iam.disableServiceAccountKeyCreation` enforced. Phase
  00 also reads the policy `iam.allowedPolicyMemberDomains` and refuses when
  it cannot read it or when it denies every member. No phase creates a project
  or links billing.
- The Cloud Run region `europe-west1`. The ladder refuses any other region.
- A Google Ads credential file, kept outside the repository (next section).
  Phase 00 probes every account with it before phase 10 enables any API, so the
  Google Ads API and the project's access level must be in place first.
- A Cloud Monitoring notification channel that already exists. No phase
  creates one; every alert goes to it.
- The measured per-user daily query quota, in MiB, from
  [Measure and prove the query quota](deploy/iam.md#measure-and-prove-the-query-quota).
  Phase 45 sets it and refuses to guess one.

### Google Ads credential prerequisites

The pack calls the Google Ads API with a `google-ads.yaml` file built from three
pieces:

- **An access level**, held by the pack's own Cloud project. Since 2026-09-09
  Google grants it to the project that owns the OAuth client, not to a developer
  token. Enabling the Google Ads API starts the project at Test, which reaches
  test accounts only. Reporting on your own accounts needs Explorer, which
  allows 2,880 operations a day and is reviewed automatically; the pack sends 16
  queries per account per night.
- **An OAuth client** of type Desktop app, created in that same project. A client
  borrowed from another project brings that project's access level along, and
  it stops working when that project is shut down.
- **A refresh token**: the consent of the Google user who manages your manager
  account (MCC), minted through that client with `scripts/mint_refresh_token.py`.
  The script writes the finished `google-ads.yaml`.

The consent screen is either Internal, for users in your own organization with
no publishing or verification step, or External with publishing status In
production. Set `PMAX_OAUTH_PUBLISHING_STATUS` to `internal` or `production` to
match. Basic access, for more than 2,880 operations a day, needs an External app
with a verified brand.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/credential-pieces-dark.png">
  <img src="docs/diagrams/credential-pieces.png" width="960" alt="The manager account ID, the access level and OAuth client in the pack's Cloud project, and the refresh token meet in google-ads.yaml, which the ladder stores as a Secret Manager version that the Cloud Run Job reads">
</picture>

[Editable credential diagram](docs/diagrams/src/credential-pieces.html)

The [credential guide](docs/credentials.md) explains the access levels with
three worked cases and walks through every console and terminal step.

### Configure and preview

Start with [config/example.yaml](config/example.yaml). Configuration uses
string dataset identifiers and explicit principals:

```yaml
storage: window
reporting_window_days: 90
cohort_days: [0, 1, 3, 5, 7, 14, 30]
restatement_margin_days: 7
env: prod
datasets:
  reporting: "pmax_reporting"
  reporting_verify: "pmax_reporting_verify"
editors:
  - "user:editor@example.com"
looker_service_agents: [] # Populate with the service agent from each editor organization.
```

The excerpt is not a complete deployable config. The [Looker guide](docs/looker.md)
explains how to obtain the organization-specific agent principals and grant
editor access before editing a data source. The pack has no personal-credentials
mode. Phase 00 refuses the config unless:

- `deployment.project` is the project you deploy to, and `deployment.region`
  is `europe-west1`;
- `buckets.config_bucket` is the bucket named in the config URI below, and
  `buckets.report_bucket` is set;
- `accounts` lists every account explicitly, with `bulk_expansion: false`;
- `timezone_override` names the deployment timezone;
- `storage` is set, on an upgrade (a first install defaults to `window`).

Phase 40 also needs at least one entry in `editors`, each starting with
`user:`, and at least one in `looker_service_agents`, each starting with
`serviceAccount:`.

Set the inputs once per shell. The two members and the publishing status are
described under [Bootstrap inputs](deploy/iam.md#bootstrap-inputs); the
operator member must start with `user:` or `serviceAccount:`, never `group:`.
The notification channel is the full resource name of the channel the alerts
go to; `gcloud beta monitoring channels list` prints it. The query quota is
the measured value from the list above: `--plan` passes without it, and a live
phase 45 refuses without it. The probe expiry is a future UTC time that covers
both ladder passes. Keep the same expiry on every invocation:

```bash
export PROJECT="your-gcp-project-id"
export REGION="europe-west1"
export CONFIG_URI="gs://your-config-bucket/deployment.yaml"
export CONFIG_FILE="/secure/path/deployment.yaml"
export CREDENTIAL_FILE="/secure/path/google-ads.yaml"
export PMAX_DEPLOYER_MEMBER='user:deployer@example.invalid'
export PMAX_OPERATOR_MEMBER='user:operator@example.invalid'
export PMAX_OAUTH_PUBLISHING_STATUS='production'
export PMAX_NOTIFICATION_CHANNEL='projects/your-gcp-project-id/notificationChannels/CHANNEL_ID'
export PMAX_CI_DAILY_QUERY_QUOTA_MIB='MEASURED_MIB_PER_DAY'
export PMAX_LOOKER_PROBE_EXPIRES_AT='YYYY-MM-DDTHH:MM:SSZ'
```

Sign in fresh right before each invocation, with the same operator account
for the CLI and for Application Default Credentials. A pass must not wait on a
sign-in prompt halfway:

```bash
unset CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT GOOGLE_APPLICATION_CREDENTIALS
gcloud config unset auth/impersonate_service_account --quiet
gcloud auth login --force
gcloud auth application-default login \
  --scopes=https://www.googleapis.com/auth/cloud-platform,https://www.googleapis.com/auth/userinfo.email
```

Preview the ladder. A first install passes the local config file; an upgrade
reads the config object and passes `--upgrade` instead:

```bash
# First install
bash deploy/deploy.sh \
  --project "$PROJECT" \
  --region "$REGION" \
  --config-uri "$CONFIG_URI" \
  --config-file "$CONFIG_FILE" \
  --credential-file "$CREDENTIAL_FILE" \
  --plan

# Upgrade
bash deploy/deploy.sh \
  --project "$PROJECT" \
  --region "$REGION" \
  --config-uri "$CONFIG_URI" \
  --credential-file "$CREDENTIAL_FILE" \
  --upgrade --plan
```

`--plan` runs read-only target checks and resolves the ladder generation
without writing it. Its output lists configured principals, including editor
addresses, so keep it private and never commit it.
A live phase creates a resource only when a read proved it absent. A refused
or failed read stops the phase. A first deployment stopped halfway can be
resumed.

### Rules for every live invocation

- The human-run phases are 10, 40, 45, 55, 68, 85, 89 and 95. On a terminal
  the ladder asks you to type `yes` before each one except 85. Without a
  terminal, it runs one (again except 85) only when the operator's own
  `PMAX_CONFIRMED_PHASES` lists it by name, for example
  `10-apis,40-iam,45-wif,55-invoker,68-migration`; otherwise it stops there. The variable applies to one command, so write the whole list
  on every invocation.
- Phase 85 never takes `yes`. It validates the signed review that
  `PMAX_SIGNED_REVIEW` names, or, on a terminal, asks for the file's path. Never
  list `85-review`, and never use `--yes`; the ladder refuses both.
- Phase 20 switches on the build bucket's 30-day delete rule for `source/` only
  when the operator's `PMAX_CONFIRMED_PHASES` holds `20-build-lifecycle`, even on
  a terminal; otherwise it prints what it left out and goes on.
- Only the operator writes the signed review and passes it as
  `PMAX_SIGNED_REVIEW`. Only the operator sets `PMAX_RETENTION_CONFIRMED` to
  the exact value phase 00 prints in its line
  `Storage mode: <mode>; PMAX_RETENTION_CONFIRMED=<value>`: the reporting
  window plus one day in `window` mode, or `never` in `incremental` mode.
- Only the operator sets `PMAX_ALERT_CONFIRMED=1` and
  `PMAX_SKIPPED_ALERT_SILENT=1`, and only after phase 90 has recorded its
  alert proof, the failed-job email has arrived, and no failed-job email came
  for the first pass's SKIPPED execution. Either flag set before the proof
  exists makes the ladder refuse. On a terminal, phase 95 asks instead.
- Without `PMAX_IMAGE_REF`, a later invocation of an unfinished ladder reuses
  the image an earlier one built, as long as the product folder's committed
  tree at `HEAD` is unchanged and that build is at most seven days old.
  Otherwise it refuses and names `PMAX_FORCE_BUILD=1`. The check reads the
  committed tree and does not see uncommitted edits, so deploy from a clean
  checkout. A signed pass always names the image with `PMAX_IMAGE_REF` and
  never builds.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/upgrade-sequence-dark.png">
  <img src="docs/diagrams/upgrade-sequence.png" width="960" alt="The ladder and the operator take turns. The ladder stops at phase 80 for the operator's LOCAL parity run and at phase 85 for the review the operator signs. The signed pass runs phases 85 to 90, and phase 95 resumes the schedule once the operator has checked the alert emails. Without a terminal, the resume takes two more invocations and a second signed review.">
</picture>

[Editable upgrade diagram](docs/diagrams/src/upgrade-sequence.html)

### First install

1. Work through the [credential guide](docs/credentials.md) in its order:
   enable the Google Ads API in the pack's project and get Explorer access,
   create the OAuth client, then write the credential file with
   `scripts/mint_refresh_token.py`. Create the notification channel and
   measure the query quota.
2. Write the config, set the inputs, sign in fresh, and read the first-install
   preview above.
3. Run the first invocation, with stdin closed. Phase 68 has nothing to
   migrate on a first install, but it is a human-run phase and still needs its
   entry:

   ```bash
   PMAX_CONFIRMED_PHASES=10-apis,40-iam,45-wif,55-invoker,68-migration \
   bash deploy/deploy.sh \
     --project "$PROJECT" --region "$REGION" \
     --config-uri "$CONFIG_URI" --config-file "$CONFIG_FILE" \
     --credential-file "$CREDENTIAL_FILE" </dev/null
   ```

   It enables the APIs, creates the datasets, buckets, secret version and IAM,
   builds and deploys the image, creates the Scheduler job paused, uploads the
   config to `$CONFIG_URI` at phase 65, runs the first `run` at phase 70 and the
   lease drill at phase 75, and stops at phase 80. On an `incremental`
   deployment, phase 70 repeats the `run` until the backfill has nothing
   pending (at most `PMAX_FIRST_RUN_MAX_EXECUTIONS` executions, 3 by default)
   and then rebuilds the history. Phase 80 prints a line that starts with
   `LOCAL`.
4. As the operator, run the command on that `LOCAL` line from the product
   root, as printed but without the word `LOCAL`. It runs live parity for one
   account and one day. Use the line from the live run, never the one from `--plan`:
   the plan line carries a placeholder digest, and a live phase 80 refuses
   what the plan line records. The line's `--date` is `PMAX_PARITY_DATE`, or
   else the run day (`PMAX_RUN_DAY`, or today's UTC date). Set
   `PMAX_PARITY_DATE` to that day on every later invocation.
5. Run the second invocation. Leave out `--config-file` from now on, because
   phase 65 uploaded the config and phase 00 refuses the flag once the object
   exists.

   ```bash
   PMAX_PARITY_LOCAL_CONFIRMED=1 PMAX_PARITY_DATE=YYYY-MM-DD \
   PMAX_CONFIRMED_PHASES=10-apis,40-iam,45-wif,55-invoker,68-migration \
   bash deploy/deploy.sh \
     --project "$PROJECT" --region "$REGION" \
     --config-uri "$CONFIG_URI" --credential-file "$CREDENTIAL_FILE" </dev/null
   ```

   Phases 00 to 80 repeat and the pass stops at phase 85, after printing seven
   lines that start with `review expected`.
6. Write the signed review. Open the report at the printed `report_uri`, copy
   `deploy/review-template.yaml` to a file of your own outside the repository,
   and fill its seven fields with the printed values. Set `reviewed_at` to the
   current UTC time and `decision` to `GO` only when the report and the parity
   result are what you expect. Phase 85 refuses a field that differs from the
   printed value, a `reviewed_at` before the recorded run started or more than
   five minutes in the future, and any decision other than `GO`.
7. Run the signed pass on a terminal, so that phase 95 can ask you before it
   resumes the schedule. Set `PMAX_IMAGE_REF` to the printed `image_digest`:

   ```bash
   PMAX_PARITY_LOCAL_CONFIRMED=1 PMAX_PARITY_DATE=YYYY-MM-DD \
   PMAX_IMAGE_REF='<printed image_digest>' \
   PMAX_SIGNED_REVIEW=/secure/path/signed-review.yaml \
   PMAX_RETENTION_CONFIRMED='<value phase 00 prints>' \
   bash deploy/deploy.sh \
     --project "$PROJECT" --region "$REGION" \
     --config-uri "$CONFIG_URI" --credential-file "$CREDENTIAL_FILE"
   ```

   Type `yes` at each human-run phase. Phase 85 validates your review, phase 88
   rehearses the candidate and its retention on the verification datasets
   (a first install has no earlier release to roll back to), phase 89 applies
   the retention, and phase 90 creates the failed-job and missed-run alert
   policies and starts one execution that fails on purpose.
8. Check the alert emails, then resume. Phase 95 asks:
   `Observe the recorded failed-job email and pass-1 SKIPPED silence, then
   resume? Type yes`. Wait for the email of the `pMax pack failed job` policy
   about that deliberate failure, and check that no failed-job email came for
   the SKIPPED execution of the first pass's lease drill. Then type `yes`. The
   missed-run alert may email you around the same time; see
   [Alerts](#alerts). Phase 95 gives the Scheduler its retries, resumes it, and
   prints two lines for `rollback-anchor.txt`. Keep them for the next upgrade.

   Without a terminal, run the signed pass with stdin closed and
   `PMAX_CONFIRMED_PHASES=10-apis,40-iam,45-wif,55-invoker,68-migration,89-retention`.
   It stops before phase 95. After the email checks, run the same command
   again with `PMAX_ALERT_CONFIRMED=1` and `PMAX_SKIPPED_ALERT_SILENT=1` added
   and `,95-resume` appended to the list. A first install keeps its signed
   review across these invocations.
9. Run the missed-night alert drill in the
   [migration guide](docs/migrations/v2.2.0.md#missed-night-alert). It needs
   25 hours without a success line, which means one day without any run,
   scheduled or manual. That day's observation is lost for good. Pause
   the Scheduler for the drill day and resume it afterwards. Until the drill
   has passed, check every morning yourself that the night's run succeeded.

### Upgrade from v2.1.x to v2.2.0

The upgrade runs two ladder passes with one signed review between them. Read
[the v2.2.0 migration page](docs/migrations/v2.2.0.md), its Rollback section
included, before step 1. That page builds on
[the v2.1.0 procedure](docs/migrations/v2.1.0.md) for retries, continuations
and the evidence to keep. Image reuse follows the rule under
[Rules for every live invocation](#rules-for-every-live-invocation), which
replaces the v2.1.0 one.

Before step 1, set the inputs from [Configure and preview](#configure-and-preview)
in your shell; steps 1 and 3 use `$PROJECT` and `$REGION`. Put the live
deployment's `deployments/<project>/` records into this checkout's product
root. On an upgrade, phase 30 reads the pinned secret version from
`deployments/<project>/deployment.yaml` there and refuses without it.

1. After that morning's scheduled run has finished, pause the Scheduler:

   ```bash
   gcloud scheduler jobs pause pmax-pack-daily --project="$PROJECT" --location="$REGION" --quiet
   ```

   Then wait until every execution has a completion time and no run holds the
   lease, using the [idle checks](docs/operations.md#paused-morning-execution).
2. From now until phase 95 resumes the schedule, start one manual `run` at the
   scheduled time every morning ([Run the pack](#run-the-pack)). A missed
   morning loses that day's observation for good. Do not start it while a
   ladder invocation is running.
3. Write the rollback anchor. Read the image the Job runs now:

   ```bash
   gcloud run jobs describe pmax-pack-daily --project="$PROJECT" --region="$REGION" \
     --format='value(spec.template.spec.template.spec.containers[0].image)' --quiet
   ```

   Save a copy of the `deployments/<project>/rollback-anchor.txt` your v2.1.x
   deployment used: a rollback to v2.1.x needs it back. Then write
   `deployments/<project>/rollback-anchor.txt` under the product root, with
   that image and the 40-character commit that built it:

   ```text
   anchor_digest=<image printed above>
   anchor_source_commit=<commit that built it>
   ```

   A v2.1.x phase 95 does not print these lines: take the commit of the v2.1.x
   release tag you deployed (`git rev-list -n 1 <tag>`). From v2.2.0 on, phase
   95 prints both lines for the next upgrade. The ladder never writes this
   file. Clone a fresh checkout at that commit and keep it clean. For the signed
   pass, set `PMAX_ANCHOR_CHECKOUT` to its product root.
4. Sign in fresh and read the upgrade preview. An upgrade reads its config from
   `$CONFIG_URI` and refuses `--config-file`. The config must name `storage`.
5. Run pass 1, first invocation, with stdin closed. Set
   `PMAX_MIGRATION_REVIEWED=1` only after reading the migration page; the flag
   stands for your review of phase 68's schema change and phase 89's
   retention. On an `incremental` deployment, also set
   `PMAX_RETENTION_CONFIRMED=never`, which phase 68 needs.

   ```bash
   PMAX_MIGRATION_REVIEWED=1 \
   PMAX_CONFIRMED_PHASES=10-apis,40-iam,45-wif,55-invoker,68-migration \
   bash deploy/deploy.sh \
     --project "$PROJECT" --region "$REGION" \
     --config-uri "$CONFIG_URI" --credential-file "$CREDENTIAL_FILE" \
     --upgrade </dev/null
   ```

   It records the image the Job ran before, builds and deploys the candidate,
   migrates the schema at phase 68, rebuilds and publishes at phase 70,
   exercises the lease at phase 75, and stops at phase 80 with a `LOCAL` line.
   On an `incremental` deployment, phase 70 follows the rebuild with the same
   `run` loop and history rebuild as a first install.
6. Run the `LOCAL` command as in step 4 of the first install, and keep its day
   in `PMAX_PARITY_DATE`.
7. Run pass 1, second invocation: the same command with
   `PMAX_PARITY_LOCAL_CONFIRMED=1` and `PMAX_PARITY_DATE=YYYY-MM-DD` added.
   Phases 00 to 80 repeat, phase 70's rebuild included, and the pass stops at
   phase 85 with the seven `review expected` lines.
8. Write the signed review as in step 6 of the first install.
9. Run the signed pass on a terminal:

   ```bash
   PMAX_MIGRATION_REVIEWED=1 \
   PMAX_PARITY_LOCAL_CONFIRMED=1 PMAX_PARITY_DATE=YYYY-MM-DD \
   PMAX_IMAGE_REF='<printed image_digest>' \
   PMAX_SIGNED_REVIEW=/secure/path/signed-review.yaml \
   PMAX_RETENTION_CONFIRMED='<value phase 00 prints>' \
   PMAX_ANCHOR_CHECKOUT=/path/to/anchor-checkout/product-root \
   bash deploy/deploy.sh \
     --project "$PROJECT" --region "$REGION" \
     --config-uri "$CONFIG_URI" --credential-file "$CREDENTIAL_FILE" \
     --upgrade
   ```

   Type `yes` at each human-run phase. Phases 00 to 80 repeat, phase 85
   validates your review, and phase 88 rehearses the candidate and then the
   rollback to the anchor on the verification datasets, with the anchor's own
   code. The pass stops if that rehearsal fails. Phase 89 applies the
   retention, and phase 90 sets up the failed-job and missed-run alerts and
   starts one execution that fails on purpose.
10. Check the alert emails and resume, as in step 8 of the first install. On
    an upgrade, phase 95 also refuses when the observation log holds fewer rows
    or days, or an earlier latest observed day, than at the start of pass 1.

    Without a terminal, run the signed pass with stdin closed and
    `PMAX_CONFIRMED_PHASES=10-apis,40-iam,45-wif,55-invoker,68-migration,89-retention`.
    It stops before phase 95. After the email checks, run it again with both
    alert flags added and `,95-resume` appended to the list. On an upgrade,
    this invocation reruns phase 70's rebuild, so phase 85 prints seven new
    `review expected` lines and stops. Sign a new review of those values and
    run the same command a third time with `PMAX_SIGNED_REVIEW` naming the new
    review; that invocation runs through phase 95. On a terminal, this whole
    step is one invocation.
11. Work through "Confirm in the live project" on the migration page, the
    missed-night alert drill included (see step 9 of the first install).

### Run the pack

Each night Cloud Scheduler starts the Job at 04:00 in the deployment timezone.
The run extracts, loads, observes, builds, validates and publishes (see
[the nightly data path](#the-nightly-data-path)), writes its report, and, when
it ends SUCCESS with a PASS report, writes the success line that the missed-run
alert counts. Each morning, confirm that the published reporting date moved
forward and read the report ([Read the run report](#read-the-run-report)).

To start a run by hand, first check that no execution is running and no run
holds the lease, with the execution and lease reads of the
[idle checks](docs/operations.md#paused-morning-execution). The Scheduler's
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

A run that finds the lease held ends SKIPPED and changes nothing. A second
complete run on the same day extracts and publishes the same dates again, and
its observation reading takes the place of the earlier one. A rebuild or
backfill you start through the Job needs `--task-timeout=6h` (or `24h`);
otherwise Cloud Run stops it after the Job's one-hour default.
[Operations](docs/operations.md) covers failures, rebuilds and history repairs.

### Roll back to the anchor

A rollback returns to the anchor: the release that was live before the
upgrade, named in `rollback-anchor.txt` by its image and source commit. Phase
88 of every upgrade rehearses that rollback on the twins with the anchor's own
code and locked dependencies, and the pass stops if the rehearsal fails. Each
release's migration page lists what its rollback undoes before the anchor's
own ladder runs. A v2.1.0 anchor republishes `pmax_reporting` for the recorded
reporting date; a v2.0.3 anchor does not publish, so dashboards stay at the
last candidate `as_of`.

To roll back from v2.2.0 to v2.1.x, follow the
[Rollback](docs/migrations/v2.2.0.md#rollback) steps on the migration page in
this order. Run each SQL statement there as the operator through its labelled,
capped runner:

1. Pause the Scheduler and wait until every execution of the Job has a
   completion time.
2. Drop the three columns v2.2.0 added (step 0). The v2.1.0 writers fail while
   they exist.
3. Record the date reporting holds now as `REPORTING_DATE` (step 1).
4. List the snapshot days missing from the nine `stg_entities_*` tables
   (step 2).
5. Refill those days with `deploy/rollback-refill-entity-staging.sh` (step 3).
   Run it without `--apply` first and read the printed commands. Then run it
   with `--apply` yourself. It asks for a typed yes and checks that the
   Scheduler is paused. An agent never runs it with `--apply`.
6. Redeploy the anchor release through its own ladder (step 4). Set
   `ROLLBACK_IMAGE_REF` to the `anchor_digest` value in the v2.2.0
   deployment's `rollback-anchor.txt`. Make a fresh clone at that file's
   `anchor_source_commit` and copy your `deployments/<project>/` records into
   it. Then put back the `rollback-anchor.txt` you saved in upgrade step 3,
   because the v2.1.x ladder checks its own anchor. Move the clone's records
   named with the digest of `ROLLBACK_IMAGE_REF` into a folder of their own,
   as the migration page says. Left in place, they make phase 85 ask you to
   sign the original upgrade's parity run. Run the first invocation shown on
   the migration page with `PMAX_RUN_DAY="$REPORTING_DATE"`, and on an
   `incremental` deployment also with `PMAX_RETENTION_CONFIRMED=never`. It
   deploys the anchor image without a build, rebuilds the live marts once for
   `REPORTING_DATE` (on an `incremental` deployment followed by `run` and
   `history`), and stops at phase 80.
7. Verify before going on (step 5). Re-run the step 2 query: every row left
   must have zero raw rows and be one you recorded. Re-run the step 1 query:
   it must return `REPORTING_DATE` or later.
8. Finish the anchor's ladder as the migration page describes. Run its
   `LOCAL` parity command. Run the second invocation with
   `PMAX_PARITY_LOCAL_CONFIRMED=1` and stdin closed; it stops at phase 85
   and prints the values to sign. Sign a review of them. Then run the signed
   invocation with both alert flags unset. Check the alert emails before
   phase 95 resumes the Scheduler. Without a terminal, the resume takes two
   more invocations and a second signature, as in upgrade step 10.

The migration page also lists what a rollback loses for good, and what of
this route has never run against a live deployment.

### Alerts

The ladder sets up four alert policies. Phase 40 creates the one for
unexpected access to the credential secret, phase 45 the one for the query
quota, and phase 90 the ones for a failed execution and for a night without a
successful run. The last one opens when 25 hours pass without the line a
successful daily run writes. [IAM](deploy/iam.md) describes each policy and
its drill.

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
runs, not rebuild dry runs. See [operations](docs/operations.md) for the query.

Looker queries bill to the client project. Dataset grants bound the data they
can read; under on-demand pricing, the project's configured
[per-user daily query quota](https://docs.cloud.google.com/bigquery/docs/custom-quotas)
bounds usage. The operator sets that quota from a measured estimate in phase 45,
as described in [IAM](deploy/iam.md). Review Cloud Billing by environment and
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
own. See [operations](docs/operations.md)
before using `--allow-older-as-of` or `--window-start`.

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
| `unavailable` cohort cells | Read `unavailable_reason`: first-snapshot coverage, seed-only readings, carry gaps, the reporting-window cap, a reported conversion with no lag row, a lag row or a stored reading without a number, a window rung with no total row, or a reading due after the last successful observation. |
| Pending incremental chunks | History extraction is incomplete; compare `pending_before` and `pending_after`. |
| Retention drift | Reconcile table options through [the operator procedure](docs/data-model.md#operator-command-used-by-the-ladder); the runtime reports drift and does not apply ALTERs. |
| Mixed chart generations | Refresh every source and compare both `as_of` and `run_id` before diagnosing a data reconciliation defect. |
| Alert: no successful run in 25 hours | No daily run wrote its success line. Check the Scheduler job, the last execution, and the lease. A failed, skipped, paused, or never-started night looks the same to this alert. Right after the ladder first creates the alert's metric, it opens once and closes by itself ([Alerts](#alerts)). |

To check a set of published tables against the raw tables, and against a
Google Ads export when you have one, run `scripts/number_check.py`
([operations](docs/operations.md)). It only reads. `--raw-as-of` repeats a
check against the raw tables as they stood at an earlier moment, for a proof
taken before a nightly load restated days.

Raw and observation data contains aggregate advertising performance and entity
configuration, not end-user identifiers. [Operations](docs/operations.md) defines
access, sharing, revocation, and the three incident-deletion cases.
The observation Avro copies have a separate lifetime from report objects.

## Local verification

```bash
uv sync --locked
make -j4 gates
```

`make gates` is the one gate list; pull-request CI and the release export run
the same target. Its parts also run alone:

| Command | Checks |
|---|---|
| `uv run pytest -q` | Unit tests and the SQL fixture suite. |
| `make deploy-test` | The deploy plan, review, first-run, and live-ladder harnesses on fake `gcloud` and `bq` that answer as the installed CLIs do. The plan harness also runs the rollback rehearsal harness and checks every command the ladder prints against the installed Cloud SDK. |
| `make lint` | Dataset references, the GAQL of every query against the pinned API version, and a render and parse of every manifest step. |
| `make scrub` | No deployment identifier or secret pattern in a tracked file. |

Pull-request CI uses sanitized fixtures and read-only repository permissions,
without Google Ads or GCP credentials. It also audits the locked packages
against published advisories. SQL checks render and parse the manifest,
audit dependencies, and pin known partition-filter warnings. The partition
lint is advisory for documented warnings; an undocumented warning fails the
pin. The lint covers the rendered manifest SQL and the SQL the Python modules
build.

Each diagram is an HTML file in [docs/diagrams/src/](docs/diagrams/src/), in a
light and a dark version, exported as a PNG at twice its size.
`docs/diagrams/src/exports.sha256` records the source each PNG was exported
from. `tests/unit/test_doc_diagrams.py` fails when a source changes without a
new export and record, or when a doc links an image that does not exist.
Diagram exports and visual QA are part of the release review.

## License and attribution

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE). Pinned Google reference
queries retain their upstream attribution and remain separate from the pack's
runtime code.
