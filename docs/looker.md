# Connect Looker Studio

<img src="diagrams/section-looker.png" width="72" height="72" alt="A reporting window with a restricted reader boundary">

Connect the report to the materialized tables in `pmax_reporting` using
the dedicated `pmax-looker` service account. The pack publishes a complete
validated window before readers see it. Looker calculates ratios from
additive measures at the chart's selected grain.

This guide uses the default dataset names. Substitute the deployed
`datasets.reporting` value wherever it differs. The
[data model](data-model.md) lists the dimensions and metric families; the
[cohort guide](cohorts.md) explains reading dates and unavailable cells.

## Prepare the reader identity

Every data-source editor must use a Google Workspace or Cloud Identity
identity from an organization listed in the deployment's
`looker_service_agents`. Phase 00's parent-organization check is a deployment
proxy; the operator still verifies each editor's organization. A personal
consumer account is not a supported editor identity.

Before the human-run phase 40:

1. List the people who will create or edit sources in `editors`, as `user:`
   principals. Report viewers do not need source-editing rights.
2. As a managed user of each editing organization, open Google's
   [service-account setup guide](https://docs.cloud.google.com/data-studio/set-up-a-google-cloud-service-account)
   and follow its service-agent help-page link. Copy the displayed agent into
   `looker_service_agents` as a `serviceAccount:` principal. Do this for the
   operator's organization now and the client's organization before hand-over.
   Do not construct an address from an organization number.
3. Set the reviewed `PMAX_LOOKER_PROBE_EXPIRES_AT` UTC time to cover both
   deployment passes. Reuse it on retries. An expired window requires the
   human-run IAM phase again.
4. Review the phase-40 plan and its grants below, then use the
   [deployment IAM procedure](../deploy/iam.md). Keep principal-bearing plan
   output private; do not commit it as evidence.

| Recipient | Grant and scope | Purpose |
|---|---|---|
| `pmax-looker` | `roles/bigquery.dataViewer`, reporting dataset access entry only | Read published data and metadata. |
| `pmax-looker` | `roles/bigquery.jobUser`, client project | Create query jobs billed to that project; it grants no dataset read access. |
| Each configured organizational service agent | `roles/iam.serviceAccountTokenCreator`, Looker account only | Let that organization's Looker service obtain reader credentials. |
| Each configured source editor | `roles/iam.serviceAccountUser`, Looker account only | Supply `iam.serviceAccounts.actAs` for source editing. |
| Named operator | Expiring `roles/iam.serviceAccountTokenCreator`, Looker account only | Run the deployment probes during the reviewed window. |

The pack grants Job User for every reader connection, including direct table
sources. Its queries bill to the client project. The dataset grant bounds
access to pack data; the project-wide per-user daily query quota in
[deploy/iam.md](../deploy/iam.md) bounds the reader's query usage only under
on-demand pricing, as described in Google's
[custom query quota guidance](https://docs.cloud.google.com/bigquery/docs/custom-quotas).
The same per-user limit applies to every user in the project, including
this reader. Google's
[BigQuery connector guide](https://docs.cloud.google.com/data-studio/connect-to-google-bigquery)
separates read permission from job creation and billing.

## Create and configure each data source

Complete the first successful publish before connecting the sources. Then:

1. In Looker Studio, create a reusable BigQuery data source. Choose the client
   project for billing and data, the configured reporting dataset, and one
   table from the recipe mappings below.
2. In **Data Credentials**, choose **Service Account Credentials** and enter
   the deployed `pmax-looker` account email. Enter the service account, not an
   organizational service agent. You do not need to download a key file.
3. Name the source with the client, reporting dataset, and table so it can be
   reused across reports. Record its project, table, date dimension, and
   freshness in the Go/No-Go record, `deployments/<project>/go-no-go-v2.1.0.md`
   for this release. Record the credential as a match against the deployed
   Looker account and the editor owner by role, never by address.
4. Check field types. `date`, `click_date`, and `as_of` are dates;
   `observed_through` is a timestamp. IDs and descriptive labels are dimensions.
   Additive measures use Sum. Keep the account's currency attached to financial
   charts; cohort tables have no currency column, so scope those charts to one
   account or an explicitly verified common currency.
5. Add the calculated fields below to the data source. Their explicit
   aggregation gives them **Auto** aggregation. Format CTR as percent, CPA as
   account currency, and ROAS as a number. Turn off field editing in reports
   once the shared source definitions are reviewed.
6. Add the source to the report and bind each chart's date range dimension to
   `date` for performance sources or `click_date` for cohort sources. Add a
   report-level date range control and make charts inherit it. Do not bind it
   to `as_of`, which identifies the reporting generation.
7. Set an explicit default range ending yesterday and within the configured
   reporting window. Verify that changing the control changes both a
   performance chart and a cohort chart. A longer selected date range cannot
   retrieve history that the reporting tables do not expose.

Google documents [service-account source editing](https://docs.cloud.google.com/data-studio/set-up-a-google-cloud-service-account),
[aggregated calculated fields](https://docs.cloud.google.com/data-studio/about-calculated-fields),
and [date range controls](https://docs.cloud.google.com/data-studio/date-range-control).

## Set freshness and show the publication date

Set **Data freshness** explicitly to **15 minutes** on every source as the
pack's starting configuration. This is a chosen setting, not the BigQuery
connector's platform default. Review it against actual query usage. Looker can
answer repeated queries from its cache until the configured threshold; a
changed filter can issue a new query earlier. Manual refresh can also issue
billable queries. [Google's freshness guide](https://docs.cloud.google.com/data-studio/manage-data-freshness)
explains the available intervals and cache behavior.

The ladder schedules a run at 04:00 in the deployment timezone
(`timezone_override`). Publication
happens after extraction, transformation, and validation finish, not exactly
at 04:00. Display the source's `as_of` as **Published as of** and
make the last included click date clear: it is `as_of - 1`. Keep `run_id`
available in a diagnostic table. The operations ledger supplies the actual
publish completion time if the operator needs a wall-clock timestamp.

One BigQuery query cannot read a half-published set of these tables because
publication [commits atomically](https://docs.cloud.google.com/bigquery/docs/transactions). Separate
chart queries can straddle the commit, and cached charts can lag behind newly
queried charts. Refresh the report after a confirmed successful publish and
check that every compared source shows the same `(as_of, run_id)` before
comparing them. A same-day repair can publish a new `run_id` with the same
`as_of`. A failed validation leaves the last successful reporting generation
in place; a successful Looker refresh alone does not prove a new generation
exists.

## Calculated fields per reporting table

The [v2.1.0 migration guide](migrations/v2.1.0.md#guard-schema-and-readers)
holds the upgrade mapping from the eight retired views.

Each recipe divides the sum of its numerator by the sum of its denominator.
The `CASE` guard returns NULL for a zero or missing denominator because it
has no ELSE branch, following Google's
[searched CASE semantics](https://docs.cloud.google.com/data-studio/case-searched).
Never average daily ratios: cost 10 and 90 with conversions 1 and 3 gives CPA
25, whereas averaging the two daily CPAs gives 20.

For the four performance sources, the recipes below use `metric_basis =
'NETWORK'`. Action rows populate the `action_*` measures and carry no allocated
cost, clicks, or impressions. They cannot supply action-specific performance
CPA. Campaign truth is the campaign-total source; adding asset attributions
does not reproduce it.

For cohort sources, filter to one counting convention, rung, and metric basis,
or keep them as chart dimensions; never aggregate across them. When filtering,
use the stated `cohort_counting` filter, one `cohort_day` or one window-rung
selection, and one `metric_basis`. A named-action chart also selects one
`conversion_action_resource_name` or keeps it as a dimension.
Cost repeats across rungs and conversion bases, so aggregating those together
overcounts spend. Retain `maturity`, `provenance`, and `observed_through` as
dimensions, or explicitly filter maturity to `complete`. A chart filtered to
`measured` deliberately excludes carried values and gaps; label that choice.
Publication excludes missing-cost cells; unavailable cohort cells with cost
remain visible with NULL conversions and value. Spending days with no
conversion are included with zero conversions and value, so cohort cost at one
rung and basis matches performance cost for the same dates. A spending day
whose reported conversions have no Google lag row is included too, with NULL
conversions and value and `unavailable_reason = 'no lag row for reported
conversions'`; a cell whose lag rows include one without a count or a value
keeps its cost with `lag row without a number`; a window rung whose click-day total row is missing keeps its
cost with `no total row for the conversion window`; an asset rung whose reading
falls after the account's last successful observation keeps its cost with
`no observation yet`; an asset rung whose reading holds no count or no value
keeps its cost with `observation without a number`; an asset in an account with no successful observation
keeps its cost with `gap exceeded` cells (`first snapshot unknown` at D0). A row with
`window_provenance = 'unavailable'` has an unknown window (`window_days` NULL)
and no window rung; filter on `cohort_day`, not on the window label, to keep
it in a chart. Asset D0 (Google's figure on the morning after the click day)
and campaign or asset-group D1 (Google's first lag bucket, filed later) are
different quantities: never put them on one axis as the same age. A Google lag
rung turns `complete` from the morning after click date plus its age, so a
chart filtered to `complete` shows the newest click day of each rung one day
later than its date alone suggests.

### `pmax_reporting.performance_campaign`

Date control: `date`. Grain: Campaign, network, and metric basis; retain `account_id` and currency when rolling up.
Filter: `metric_basis = 'NETWORK'`. `cohort_counting` does not apply.

| Field | Numerator | Denominator | Formula after aggregation |
|---|---|---|---|
| `ctr` | `network_clicks` | `network_impressions` | `CASE WHEN SUM(network_impressions) != 0 THEN SUM(network_clicks) / SUM(network_impressions) END` |
| `cpa` | `network_cost` | `network_conversions` | `CASE WHEN SUM(network_conversions) != 0 THEN SUM(network_cost) / SUM(network_conversions) END` |
| `roas` | `network_conversions_value` | `network_cost` | `CASE WHEN SUM(network_cost) != 0 THEN SUM(network_conversions_value) / SUM(network_cost) END` |

### `pmax_reporting.performance_asset_group`

Date control: `date`. Grain: Campaign plus asset group; do not combine this source with campaign totals as additive rows.
Filter: `metric_basis = 'NETWORK'`. `cohort_counting` does not apply.

| Field | Numerator | Denominator | Formula after aggregation |
|---|---|---|---|
| `ctr` | `network_clicks` | `network_impressions` | `CASE WHEN SUM(network_impressions) != 0 THEN SUM(network_clicks) / SUM(network_impressions) END` |
| `cpa` | `network_cost` | `network_conversions` | `CASE WHEN SUM(network_conversions) != 0 THEN SUM(network_cost) / SUM(network_conversions) END` |
| `roas` | `network_conversions_value` | `network_cost` | `CASE WHEN SUM(network_cost) != 0 THEN SUM(network_conversions_value) / SUM(network_cost) END` |

### `pmax_reporting.performance_asset`

Date control: `date`. Grain: Campaign, asset group, `asset_id`, and `field_type`; an asset used in several links remains several attributions.
Filter: `metric_basis = 'NETWORK'`. `cohort_counting` does not apply.

| Field | Numerator | Denominator | Formula after aggregation |
|---|---|---|---|
| `ctr` | `network_clicks` | `network_impressions` | `CASE WHEN SUM(network_impressions) != 0 THEN SUM(network_clicks) / SUM(network_impressions) END` |
| `cpa` | `network_cost` | `network_conversions` | `CASE WHEN SUM(network_conversions) != 0 THEN SUM(network_cost) / SUM(network_conversions) END` |
| `roas` | `network_conversions_value` | `network_cost` | `CASE WHEN SUM(network_cost) != 0 THEN SUM(network_conversions_value) / SUM(network_cost) END` |

### `pmax_reporting.asset_performance`

Date control: `date`. Grain: Asset-link performance with descriptive asset dimensions, including `asset_primary_status_reasons_text`; do not add it to `performance_asset`.
Filter: `metric_basis = 'NETWORK'`. `cohort_counting` does not apply.

| Field | Numerator | Denominator | Formula after aggregation |
|---|---|---|---|
| `ctr` | `network_clicks` | `network_impressions` | `CASE WHEN SUM(network_impressions) != 0 THEN SUM(network_clicks) / SUM(network_impressions) END` |
| `cpa` | `network_cost` | `network_conversions` | `CASE WHEN SUM(network_conversions) != 0 THEN SUM(network_cost) / SUM(network_conversions) END` |
| `roas` | `network_conversions_value` | `network_cost` | `CASE WHEN SUM(network_cost) != 0 THEN SUM(network_conversions_value) / SUM(network_cost) END` |

### `pmax_reporting.campaign_truth`

Date control: `date`. Grain: Campaign and network; use this source for account or campaign totals rather than summing asset sources.
`cohort_counting` and `metric_basis` do not apply to this source.

| Field | Numerator | Denominator | Formula after aggregation |
|---|---|---|---|
| `ctr` | `clicks` | `impressions` | `CASE WHEN SUM(impressions) != 0 THEN SUM(clicks) / SUM(impressions) END` |
| `cpa` | `cost` | `conversions` | `CASE WHEN SUM(conversions) != 0 THEN SUM(cost) / SUM(conversions) END` |
| `roas` | `conversions_value` | `cost` | `CASE WHEN SUM(cost) != 0 THEN SUM(conversions_value) / SUM(cost) END` |

### `pmax_reporting.cohort_campaign`

Date control: `click_date`. Grain: Campaign, network, basis, action, rung, and evidence dimensions. Filter to one counting convention, rung, and metric basis, or keep them as chart dimensions; never aggregate across them.
Counting filter: `cohort_counting = 'google_lag'`; apply the cohort filters
above. Legacy NULL counting rows require a separate historical comparison.

| Field | Numerator | Denominator | Formula after aggregation |
|---|---|---|---|
| `cohort_cpa` | `click_day_cost` | `cohorted_conversions` | `CASE WHEN SUM(cohorted_conversions) != 0 THEN SUM(click_day_cost) / SUM(cohorted_conversions) END` |
| `cohort_roas` | `cohorted_value` | `click_day_cost` | `CASE WHEN SUM(click_day_cost) != 0 THEN SUM(cohorted_value) / SUM(click_day_cost) END` |

### `pmax_reporting.cohort_asset_group`

Date control: `click_date`. Grain: Campaign plus asset group, network, basis, action, rung, and evidence dimensions; the mart uses lag-bucket values.
Counting filter: `cohort_counting = 'google_lag'`; apply the cohort filters
above. Legacy NULL counting rows require a separate historical comparison.

| Field | Numerator | Denominator | Formula after aggregation |
|---|---|---|---|
| `cohort_cpa` | `click_day_cost` | `cohorted_conversions` | `CASE WHEN SUM(cohorted_conversions) != 0 THEN SUM(click_day_cost) / SUM(cohorted_conversions) END` |
| `cohort_roas` | `cohorted_value` | `click_day_cost` | `CASE WHEN SUM(click_day_cost) != 0 THEN SUM(cohorted_value) / SUM(click_day_cost) END` |

### `pmax_reporting.cohort_asset`

Date control: `click_date`. Grain: Campaign, asset group, `asset_id`, `field_type`, network, basis, action, rung, and evidence dimensions; keep link-level attribution distinct.
Counting filter: `cohort_counting = 'arp_calendar'`; apply the cohort filters
above. Legacy NULL counting rows require a separate historical comparison.

| Field | Numerator | Denominator | Formula after aggregation |
|---|---|---|---|
| `cohort_cpa` | `click_day_cost` | `cohorted_conversions` | `CASE WHEN SUM(cohorted_conversions) != 0 THEN SUM(click_day_cost) / SUM(cohorted_conversions) END` |
| `cohort_roas` | `cohorted_value` | `click_day_cost` | `CASE WHEN SUM(click_day_cost) != 0 THEN SUM(cohorted_value) / SUM(click_day_cost) END` |

### `pmax_reporting.placements`

Date control: `date`. Grain: Campaign, network, placement type, placement,
display name and target URL, for Performance Max campaigns.
`cohort_counting` and `metric_basis` do not apply to this source.

Google reports impressions only for placements, so this source has no CTR,
CPA or ROAS: build them from `campaign_truth`. `SUM(impressions)` is valid
over any of the dimensions. Google lists only part of a campaign's
impressions by placement, so do not compare the sum with `campaign_truth`
as a total. A row whose `placement` is NULL holds impressions Google
reported without naming the placement; keep it, or label a chart that
filters it out. `campaign_name` and `campaign_status` are the campaign's as
of the day, and `attribute_provenance` says where they come from:
`observed` from the day's own snapshot, `carried` from the latest earlier
snapshot (a day the pack took no snapshot of the campaign),
`inferred-removed` from the snapshot that records the campaign gone,
`assumed-current` for a day before the pack's first snapshot of the
campaign, which takes that first snapshot, and `unavailable`, with no name
or status, when no snapshot holds the campaign. The five breakdown reports
(placements, search terms, countries, products and product groups) use these
labels; the existing performance tables still label a carried snapshot
`observed`.
The table keeps campaigns of every status: filter `campaign_status =
'ENABLED'` for enabled campaigns only. An empty table with the run report
note "the source returned no rows" means Google listed no placement in the
window.

### `pmax_reporting.search_terms`

Date control: `date`. Grain: Campaign, network and search term, for
Performance Max campaigns; retain `account_id` and `currency_code` when
rolling up. `cohort_counting` and `metric_basis` do not apply to this source.

| Field | Numerator | Denominator | Formula after aggregation |
|---|---|---|---|
| `ctr` | `clicks` | `impressions` | `CASE WHEN SUM(impressions) != 0 THEN SUM(clicks) / SUM(impressions) END` |
| `cpa` | `cost` | `conversions` | `CASE WHEN SUM(conversions) != 0 THEN SUM(cost) / SUM(conversions) END` |
| `roas` | `conversions_value` | `cost` | `CASE WHEN SUM(cost) != 0 THEN SUM(conversions_value) / SUM(cost) END` |

Google lists only part of the searches behind a campaign, so the terms of a
campaign usually add up to less than its cost and conversions. To show the
covered share, put `search_terms` beside `campaign_truth` in a blend joined
on `date`, `account_id`, `campaign_id` and `ad_network_type`, and divide
`SUM(cost)` of the terms by `SUM(cost)` of `campaign_truth`; never add the two
sources. No row stands for the searches Google does not list. Terms keep the
case and spacing Google returned, so `Red Shoes` and `red shoes` are two
rows. A measure Google did not report is NULL, not 0. `campaign_name` and
`campaign_status` follow the rule of `placements`. A run whose terms cost more
than the campaign on a day and network warns in the run report and still
publishes: Google documents no bound between the two reports.

### `pmax_reporting.countries`

Date control: `date`. Grain: Campaign, network, user country and
`location_targeted`, for Performance Max campaigns; retain `account_id` and
`currency_code` when rolling up. `cohort_counting` and `metric_basis` do not
apply to this source.

| Field | Numerator | Denominator | Formula after aggregation |
|---|---|---|---|
| `ctr` | `clicks` | `impressions` | `CASE WHEN SUM(impressions) != 0 THEN SUM(clicks) / SUM(impressions) END` |
| `cpa` | `cost` | `conversions` | `CASE WHEN SUM(conversions) != 0 THEN SUM(cost) / SUM(conversions) END` |
| `roas` | `conversions_value` | `cost` | `CASE WHEN SUM(cost) != 0 THEN SUM(conversions_value) / SUM(cost) END` |

Set `country_code` to the Country geo type for a geo chart. A user country
can appear twice on a day: once with `location_targeted = true`, a country
the campaign targets, and once with `false`, so filter on
`location_targeted = false` to see the spend outside the targets. A row
whose `country_criterion_id` or `location_targeted` is NULL holds measures
Google reported without that value; it is neither country 0 nor untargeted.
A row with an id and no `country_code` or `country_name` is a country
Google's list did not name for that account on the run day. Google does not
document that countries add up to the campaign total, so compare them with
`campaign_truth` only as a share, never as a total. Campaign and currency
follow `search_terms`.

### `pmax_reporting.products`

Date control: `date`. Grain: Campaign, network and product, for Performance
Max campaigns; retain `account_id` and `currency_code` when rolling up.
`cohort_counting` and `metric_basis` do not apply to this source.

| Field | Numerator | Denominator | Formula after aggregation |
|---|---|---|---|
| `ctr` | `clicks` | `impressions` | `CASE WHEN SUM(impressions) != 0 THEN SUM(clicks) / SUM(impressions) END` |
| `cpa` | `cost` | `conversions` | `CASE WHEN SUM(conversions) != 0 THEN SUM(cost) / SUM(conversions) END` |
| `roas` | `conversions_value` | `cost` | `CASE WHEN SUM(cost) != 0 THEN SUM(conversions_value) / SUM(cost) END` |

Not yet checked against a real retail account: the pack's account has no
product feed, so this table was built and tested on invented rows only, and
it stays empty for an account without a feed.

A product is `product_merchant_id`, `product_channel`, `product_language`,
`product_feed_label` and `product_item_id`, so one item id in two feeds or
under two merchants is two rows. Title, brand and the five type levels are the
values Google had when the ad was shown, so a product whose title changed
during a day has a row per title; group by the item id and its four
companions to count a product once. `product_item_id` is text and keeps its
letters and leading zeros. `product_language` is Google's language constant
as returned, not a language name. A product field Google left unset is NULL,
and an empty brand stays empty.

Google spreads the cost and conversions of an interaction with the ad as a
whole evenly across the products in that ad, and gives a click on one product
to that product; the pack keeps the values as Google reported them. Every
product in an ad counts an impression and only product clicks count as
clicks, so product impressions and clicks do not add up to the campaign's:
never compare them with `campaign_truth`. Product cost and conversions do not
exceed the campaign's, so compare them as a share. A run whose products cost
more than the campaign on a day and network warns in the run report and still
publishes. Before 2026-06-15 Google's product report did not hold every
Performance Max network, so earlier days are lower. The view has no asset
group: Google splits products by campaign only. Campaign and currency follow
`search_terms`.

### `pmax_reporting.product_groups`

Date control: `date`. Grain: Campaign, asset group, network and leaf listing
group of the Shopping source, for Performance Max campaigns; retain
`account_id` and `currency_code` when rolling up. `cohort_counting` and
`metric_basis` do not apply to this source.

| Field | Numerator | Denominator | Formula after aggregation |
|---|---|---|---|
| `ctr` | `clicks` | `impressions` | `CASE WHEN SUM(impressions) != 0 THEN SUM(clicks) / SUM(impressions) END` |
| `cpa` | `cost` | `conversions` | `CASE WHEN SUM(conversions) != 0 THEN SUM(cost) / SUM(conversions) END` |
| `roas` | `conversions_value` | `cost` | `CASE WHEN SUM(cost) != 0 THEN SUM(conversions_value) / SUM(cost) END` |

Not yet checked against a real retail account: the pack's account has no
product feed, so this table was built and tested on invented rows only, and
it stays empty for an account without a feed.

Each row is a unit of a listing group tree, the node every product falls into
exactly once, so the rows of an asset group add up without double counting.
`listing_group_type` says whether the unit includes or excludes its products.
Subdivisions, nodes Google returned without a type, and the units of the
webpage and retail sources are not published: the run report counts them with
their cost. An empty table with the run report note "the loaded rows hold no
Shopping leaf" means rows were loaded for the published days but none of them
is a published unit. `listing_group_path` lists the node's conditions from the top of
the tree, such as `PRODUCT_BRAND: Acme > PRODUCT_TYPE LEVEL1: shoes`, with
`everything else` for the node that takes the products no sibling names. A
single-node tree publishes its root with an empty path and `is_root = true`.
`listing_group_provenance` is `observed` when the path is the one of the
day's snapshot, `carried` when it comes from the latest earlier snapshot
(a day without its own snapshot, or a node removed after serving, which keeps
the path of its last snapshot), `assumed-current` when the day comes before
the node's first snapshot, and `unavailable`, with no path, when no snapshot
holds the node. `asset_group_provenance` follows the same rule for the asset
group name, and keeps `inferred-removed` for a group gone on a complete day.
The campaign's `attribute_provenance` follows `search_terms`. A run whose product groups cost more than the
campaign on a day and network warns in the run report and still publishes.
Campaign and currency follow `search_terms`.

### `pmax_reporting.asset_approvals`

Date control: none; the table holds the asset links of the `as_of` snapshot
only, every link and not only the disapproved ones. Grain: Asset link
(campaign, asset group, `asset_id` and `field_type`). `cohort_counting` and
`metric_basis` do not apply, and the table has no measures to add.

Each of `primary_status`, `policy_approval_status` and `policy_review_status`
has a `*_since` date and a `*_basis`. The date is the first day the pack
stored the current value, not the day Google changed it. Read it with its
basis: `change-observed`, `first-reported` and `link-first-seen` are exact
to the daily snapshot; `coverage-start` and `after-gap` are lower bounds,
since the pack could not see the day before; `not-collected` and
`not-reported` have no date. Show the basis beside the date, or filter to
the exact three, before reading a date as the day of a change.

`policy_state` says what the policy columns rest on: `collected` (Google
sent a policy summary), `not-reported` (the pack asked and Google sent
none), `not-collected` (a snapshot from before the pack asked). Filter on
`policy_state = 'collected'` before counting approved or disapproved links.
A clean asset is `collected` with an empty `policy_topics_text` and a
`policy_topic_count` of 0. `policy_topics_text` lists each topic with its
type as `topic: type`; `primary_status_reasons_text` joins the reasons.
A topic Google sent as empty text stays empty; an entry Google sent without
a topic stops the nightly extraction instead of reading as an empty one.
Campaign, asset group and asset text or name come from the same snapshot.
`asset_text_or_name` is the asset's text, else its name. An asset without
text has no label (NULL, never empty text) when its name is empty or Google
did not send one: the extraction stores both cases as empty text, so the
table cannot tell them apart.
The table is built only when the links of the `as_of` snapshot come from the
load the complete-day marker names, and so do the asset rows and asset group
rows that give their text and names: a run whose links, assets or asset
groups were reloaded without their customer and campaign rows stops at a
HARD check instead of publishing a status or a label nobody verified.
Policy statuses exist only from the first night the pack asked for them,
so no link has a policy date before that night.

## Verify the connection before sharing

Use the permission-specific probe sequence in [deploy/iam.md](../deploy/iam.md).
The pass-1 pre-check runs as the last step of phase 75; a refusal stops that
phase. Phase 88 records the full set against the published reader account:

| Probe | Evidence required |
|---|---|
| One-row reporting-table read | `tables.getData` succeeds as the reader; zero rows is permitted if the resolved table is empty. |
| Dataset visibility | Dataset listing returns exactly the configured reporting dataset. |
| Other dataset metadata and direct reads | Every dataset exported by phase 00 other than reporting rejects describe with access denial, and a dataset with a table also rejects a one-row read of it. An empty dataset has no table to read, so its read slots are recorded as `NOT_PROVABLE_EMPTY_DATASET` and the describe denial is the proof. |
| Query-shaped denials | Table creation in reporting and a capped SELECT in each other dataset that has a table fail on the permission exercised, not on inability to create query jobs. An empty dataset's SELECT slot is recorded as `NOT_PROVABLE_EMPTY_DATASET`. |
| Audit corroboration | In the recorded probe window, the reader principal's `JobService.InsertJob` entry with status code 7 for each capped SELECT and for the reporting CREATE TABLE, matched by the table or dataset its message names. BigQuery writes no entry for a denied direct read or describe, so those slots are recorded as `NOT_LOGGED_BY_BIGQUERY`. |
| Looker-side read | Refresh a real chart and record the successful reporting table-read audit entry as a `pmax-looker` principal match with its role, timestamp, and insert ID, never the address. |

On an empty dataset the describe denial proves only that `bigquery.datasets.get`
is denied, so a custom role that carries `bigquery.tables.getData` without
`bigquery.datasets.get` goes undetected until the dataset gains a table. Rerun
the phase 88 probes after an empty dataset gains its first table.

The first five checks prove the configured IAM surface. The last one proves
the organizational service-agent path used by Looker itself. Record that
principal in the Go/No-Go as a match with its role, timestamp, and insert ID,
never its address. If a refresh is served from Looker or BigQuery
cache, it may not produce a new table-read event. Issue a fresh chart query
that reads the table and allow log propagation; missing audit evidence stays
pending. Google's [audit-log coverage](https://docs.cloud.google.com/bigquery/docs/reference/auditlogs)
explains the cached-query exception. Test the report with a named viewer who
lacks BigQuery grants. Compare one chart's additive totals and zero-denominator
behavior with the reporting table before handing it over.

## Share, hand over, and revoke

Share reports with named users or the client's domain, never link sharing.
Viewers consume data through the reader account; report sharing therefore
controls who can see those results. Share source
editing only after the new editor's organizational agent and `actAs` grant
are in place.

Editing a service-account data source without `actAs` switches it to the editor's personal credentials.
See [Google's source-editing behavior](https://docs.cloud.google.com/data-studio/set-up-a-google-cloud-service-account#edit_a_data_source_that_uses_service_account_credentials).
After any ownership or editor change,
recheck **Data Credentials**, refresh a chart, and verify the audit principal.
Personal credentials are not a fallback mode for this product. The
[credential-flip detector](operations.md#credential-flip-detector) checks successful reporting reads
in the Go/No-Go after-invariants, every Monday after the scheduled run, and after editor or data-source changes;
Looker-labelled query jobs are supplementary evidence, not a replacement for
the table-read principal.

At hand-over, add the client's organizational service agent to
`looker_service_agents` and the managed editors to `editors` in the deployment
config, then apply the grants through a ladder run's human-run phase 40 using
the [Looker IAM procedure](../deploy/iam.md#looker-service-account-credentials-and-probe-window).
Verify a client-edited source still reads as `pmax-looker` and remove obsolete
operator probe bindings. At revocation, follow
[Reader-account offboarding](operations.md#reader-account-offboarding):
inspect the last seven days of reader activity and notify or
repoint consumers, disable the reader, prove token minting and chart refresh
fail, remove the reporting access entry and every agent/editor binding, and
delete the reader after the 30-day hold. Remove revoked editors from report
sharing separately. A removed IAM binding does not remove report sharing, and
removing report sharing does not remove IAM.

## Diagnose a wrong or unavailable chart

| Symptom | First checks |
|---|---|
| An older generation after a successful pipeline run | Check the publish stage, each source's `(as_of, run_id)`, then freshness and manual refresh. |
| New editor cannot keep service-account credentials | Check managed organization, configured service agent, and `actAs` before editing again. |
| Permission error on a source | Confirm the source uses the reporting dataset and client billing project; inspect the reader grants and probe evidence. |
| CPA differs after a date or dimension change | Confirm sum-over-sum, one currency, one basis, and no duplicated blend keys. |
| Cohort spend grows when more rungs are shown | Remove the cross-rung total; cost repeats per rung and basis. |
| Cohort cost at one rung differs from performance cost | Check that the chart uses one basis, one rung, and the same click dates; cohort rows include spending days without conversions. |
| Empty or NULL asset final rung | Read `unavailable_reason` and reporting-window cap in the cohort guide. A cache refresh cannot supply an uncollected reading. |

The pack ships reporting tables and documented recipes. It does not include a
ready-made Looker template. Any report or blend built on them still needs its own grain and
sharing review.
