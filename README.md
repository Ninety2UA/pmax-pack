<div align="center">

<img src="docs/diagrams/section-overview.png" width="96" height="96" alt="">

# pMax Performance Pack

**Your Performance Max numbers in BigQuery, checked every night before you see them.**

[Install](docs/install.md) · [How it works](#how-it-works) · [Documentation](docs/README.md) · [Release notes](docs/releases/v2.3.1.md) · [License](LICENSE)

</div>

<p align="center">
<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="docs/diagrams/readme-hero-static.png">
  <img src="docs/diagrams/readme-hero.webp" width="1600" alt="Looping animation of one night. Your recent days run in from Google Ads as thin lines and fill one check. Only then do all fourteen tables in your BigQuery light up, in the same moment.">
</picture>
</p>

The pack copies your Performance Max data from Google Ads into BigQuery every
night, checks it, and publishes fourteen tables that are ready to report on. It
runs in your own Google Cloud project. Each run also writes a report on what it
proved and what it could not.

## What you get

<table>
<tr>
<td width="50%" valign="top">

<img src="docs/diagrams/section-data-model.png" width="72" height="72" alt="">

### Campaign totals that hold

Cost, clicks and conversions per campaign, as Google reports them. Asset
figures are kept apart, because they do not add up to the campaign.

[Data model](docs/data-model.md)

</td>
<td width="50%" valign="top">

<img src="docs/diagrams/section-cohorts.png" width="72" height="72" alt="">

### CPA and ROAS by click age

What the clicks of one day had brought after 1, 7 or 30 days, for campaigns,
asset groups and single assets.

[Cohorts](docs/cohorts.md)

</td>
</tr>
<tr>
<td width="50%" valign="top">

<img src="docs/diagrams/section-report.png" width="72" height="72" alt="">

### Every asset and its status

How each asset performed, the reasons Google gives for a limit, its approval
status, and since when the pack has seen that status.

[Assets and approvals](docs/data-model.md#reporting-tables)

</td>
<td width="50%" valign="top">

<img src="docs/diagrams/section-storage.png" width="72" height="72" alt="">

### The history you choose

Your reports show the last 90 days, or the number you set. You choose
whether older days are deleted or kept. If you keep them, the pack can also fetch
older campaign, asset group and asset days, up to the 37 months Google allows.

[Storage](docs/storage.md)

</td>
</tr>
<tr>
<td width="50%" valign="top">

<img src="docs/diagrams/section-runbook.png" width="72" height="72" alt="">

### A report every morning

It lists the checks that passed and failed, and the gaps in the data. A failed
run or a missed night raises an alert.

[Run and monitor](docs/run-and-monitor.md)

</td>
<td width="50%" valign="top">

<img src="docs/diagrams/section-migration.png" width="72" height="72" alt="">

### Upgrades you approve once

One launch pauses the nights, installs the new version, publishes with it, proves
the numbers and rehearses the way back. After your yes the nights go on.

[Upgrade and roll back](docs/upgrade.md)

</td>
</tr>
</table>

## How it works

You connect the pack once. After that the nights run by themselves. You come
back to read your numbers and to approve an upgrade.

<p align="center">
<img src="docs/diagrams/pack-process.png" width="960" alt="Five steps. You connect Google Ads and a settings file. You start one command that installs the pack, and you approve it. The pack then pulls, checks and publishes fourteen tables every night by itself. You read your numbers and the run report. An upgrade is one launch with one approval, and the nights go on with the new version.">
</p>

### One night

Every night the job pulls the last 90 days again, or the number of days you set,
so conversions that Google adds late still reach your tables. It checks
the new numbers before it publishes them, and all fourteen tables switch in one
step. When a hard check fails, nothing is published and you keep
the last good numbers.

<p align="center">
<img src="docs/diagrams/daily-run.png" width="960" alt="One night. Cloud Scheduler starts one Cloud Run Job, and only one run can write at a time. The job goes through eight steps: extract, load, observe, backfill with incremental storage only, build, validate, publish and report. All fourteen tables switch at once. When a hard check fails nothing is published, you keep the last good tables and an alert goes out.">
</p>

### What one click day brings

People often buy days after they click. A cohort leaves the cost on the day of
the click and adds up what those clicks had brought by each later age. For
campaigns and asset groups the numbers come from Google's own report on how long
conversions take. For single assets the pack saves a reading every morning.
Where there is no number, the cell gives the reason. The pack never fills a gap
with a forecast.

<p align="center">
<img src="docs/diagrams/cohort-ladder.png" width="960" alt="Example for a campaign, with invented figures. Clicks of 1 September cost 100 dollars. They had brought 40 dollars after one day, 70 after three, 120 after five and 150 after seven, so ROAS climbs from 40 to 150 percent against the same cost. The steps for 14 and 30 days show 165 percent so far, are still open and are marked immature. Every cell is measured, carried or unavailable with a reason.">
</p>

### What runs where

The job, the data and the run report all live in your project. The pack creates a
read-only account for your reports. It can read the published tables and nothing
behind them.

<p align="center">
<img src="docs/diagrams/architecture.png" width="960" alt="Inside your Google Cloud project one Cloud Run Job, started every night by Cloud Scheduler, reads the Google Ads accounts you list. It uses one settings file and one pinned credential. It writes raw data, clean marts and, after the check, fourteen reporting tables in BigQuery. Your reports see these fourteen tables and nothing else. A run report, a ledger and alerts go to you.">
</p>

[How the pack runs](docs/architecture.md) goes through every step in detail.

## The fourteen tables

| Your question | Table |
|---|---|
| What did each campaign cost and bring in total? | `campaign_truth` |
| How do campaigns, asset groups and assets perform by network and by conversion action? | `performance_campaign`, `performance_asset_group`, `performance_asset` |
| Which assets work, and what holds the others back? | `asset_performance`, `asset_approvals` |
| What did a click day bring after 1, 7 or 30 days? | `cohort_campaign`, `cohort_asset_group`, `cohort_asset` |
| Where did my ads show? Google reports impressions only. | `placements` |
| What did people search for? | `search_terms` |
| In which countries were they? | `countries` |
| Which products and listing groups brought conversions? | `products`, `product_groups` |

Thirteen tables hold the last 90 full days, or the number of days you set.
`asset_approvals` shows the state of the run day. The tables store sums, and
your report divides them, so CPA, ROAS and CTR stay right when you group by
month, campaign or network. For campaign totals use `campaign_truth`, because
asset rows do not add up to the campaign. The
[formulas and filters](docs/looker.md#calculated-fields-per-reporting-table)
for each table are ready to copy. In a cohort report the same cost
repeats for each click age, each conversion basis and each conversion action.
Show one click age and one basis at a time, and a single action when the basis is
split by action. Otherwise the cost counts more than once.

## Install

You need a Google Cloud project with billing that belongs to an organization,
and access to your Google Ads manager account. The
[install guide](docs/install.md) lists the rest and has every command.

1. [Create the Google Ads credential](docs/credentials.md). The guide walks
   through every screen.
2. Write your settings, starting from [config/example.yaml](config/example.yaml),
   and [choose a storage mode](docs/storage.md).
3. Preview the installation. With `--plan` it changes nothing:

   ```bash
   bash deploy/deploy.sh \
     --project "$PROJECT" --region "$REGION" \
     --config-uri "$CONFIG_URI" --config-file "$CONFIG_FILE" \
     --credential-file "$CREDENTIAL_FILE" --plan
   ```

4. Launch it. It stops once, shows you every proof, and goes on after you
   approve.
5. Build your own report on the tables. The docs show
   [how to set one up in Looker Studio](docs/looker.md).

An [upgrade](docs/upgrade.md) works the same way:

<p align="center">
<img src="docs/diagrams/upgrade-sequence.png" width="960" alt="You start one launch. It pauses the nights, migrates, rebuilds and publishes, then proves the numbers, the alert and the way back, and stops at phase 85. You approve with one signed review and one note that the alert email came. The same launch then applies the retention and switches the nights back on. Without an approval in time it ends by itself and the nights stay paused.">
</p>

## Documentation

| You want to | Read |
|---|---|
| Install the pack | [Install](docs/install.md) · [Credentials](docs/credentials.md) · [Permissions](deploy/iam.md) |
| Build and read reports | [Data model](docs/data-model.md) · [Cohorts](docs/cohorts.md) · [Report setup](docs/looker.md) |
| Run it day to day | [Run and monitor](docs/run-and-monitor.md) · [Operations](docs/operations.md) · [Storage](docs/storage.md) |
| Move to a new version | [Upgrade and roll back](docs/upgrade.md) · [v2.3.0 migration](docs/migrations/v2.3.0.md) |
| Understand or change the code | [How the pack runs](docs/architecture.md) · [Develop and verify](docs/development.md) |

The [documentation index](docs/README.md) lists every page.

## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE). The Google reference
queries that the pack ships for its parity check keep their own attribution and
stay separate from the code that runs.
