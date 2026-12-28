# Performance Pack data model

<img src="diagrams/section-data-model.png" width="72" height="72" alt="">

The v2.1.0 model separates landed Google Ads data, typed history, additive
marts, and the materialized reporting tables used by dashboards. Click-day
facts partition on `date` or `click_date`, entities on `snapshot_date`, and
the observation log on `observed_date`. Tables cluster first by `account_id`,
then `campaign_id` and the grain key where available. The physical DDL defines
the complete partition and clustering contract.

| Layer | Dataset | Reader and purpose |
|---|---|---|
| Landed facts and snapshots | `pmax_raw` | Runtime and operator; source records, extraction lineage, and append-only observations. |
| Intermediate tables | `pmax_marts` | Runtime and operator; latest-row reads of raw, as-of entity joins, windows, and cohort cells. |
| Additive marts | `pmax_marts` | Runtime and operator; performance, best-practice scores, and cohorts. |
| Published tables | `pmax_reporting` | Dedicated Looker reader; the published tables containing the last validated reporting window. |
| Run evidence | `pmax_ops` | Runtime and operator; runs, stages, checkpoints, and checks. |

These are the default dataset identifiers; a deployment can override them.
Marts do not require a partition filter. Runtime query jobs carry a bytes cap.
The partition lint is advisory for its documented warnings. It reads the
rendered manifest and the SQL that the Python modules build, and only a lower
bound on the partition column counts: `<= @as_of` alone still reads every
older partition. Each known unbounded read is listed with its reason, and a
new one fails the warning pin.

Use the [Looker guide](looker.md) to connect a report and the
[storage guide](storage.md) to choose retention. The schema and ratio contracts
below explain what those readers may safely aggregate.

<p align="center">
<img src="diagrams/data-model.png" width="960" alt="Rows from 23 Google Ads queries land in pmax_raw day by day, become typed tables with the latest row per key, and then marts. After the check, thirteen reporting tables hold the last R full days and one holds today's asset approvals. The observation diary, to which the pack only adds, feeds the asset cohorts. Your report computes CPA, ROAS and CTR as sum over sum.">
</p>

## Query families

The [extractor's query catalog](../src/pmax_pack/extract.py) groups the
Google Ads Query Language (GAQL) queries into five families. The filenames
below are in the shipped [queries directory](../src/pmax_pack/queries/).

| Family | Source measures or settings | Query files |
|---|---|---|
| A | Volume facts by click date and network at campaign, asset-group and asset-link grain: impressions, clicks, cost, and aggregate conversion counts and values. | `volume_campaign.sql`, `volume_asset_group.sql`, `volume_asset.sql` |
| B | Conversion counts and values split by conversion action, click date and network at campaign, asset-group and asset-link grain. These queries do not select cost, clicks or impressions. | `conv_campaign.sql`, `conv_asset_group.sql`, `conv_asset.sql` |
| C | Conversion counts and values split by conversion action and lag bucket, click date and network at campaign and asset-group grain. | `lag_campaign.sql`, `lag_asset_group.sql` |
| D | Entity and configuration snapshots: campaigns, asset groups and links, asset details, signals, campaign/customer asset links, conversion actions, customer settings, Google's country list, the policy summary of each asset link and the listing group tree of each asset group. | `entities_campaign.sql`, `entities_asset_group.sql`, `entities_asset_group_asset.sql` (feeds both `entities_asset_group_asset` and `entities_asset`), `entities_asset_group_signal.sql`, `entities_campaign_asset.sql`, `entities_customer_asset.sql`, `entities_conversion_action.sql`, `entities_customer.sql`, `entities_geo_target_country.sql` (selects no account field; the extractor writes the account of the request), `entities_listing_group_filter.sql` (the node's path is read from the proto by the path normalizer) |
| E | Breakdowns of Performance Max campaigns by day, each with only the measures Google reports for it: placements (impressions), search terms, user countries, products and listing groups (the seven volume measures). | `breakdown_placement.sql`, `breakdown_search_term.sql`, `breakdown_country.sql`, `breakdown_product.sql` (selects no account field beside the feed label; the extractor writes the account of the request), `breakdown_product_group.sql` |

Families A, B and C query a date range. Family D reads current entity settings
for the run's snapshot rather than backdating them into historical chunks.
Family E queries the window of every run, lands its rows apart and replaces
them in one transaction together with `breakdown_coverage`, which counts the
rows of each table, account and day (zero for a day Google returned none).
The monthly backfill never fetches family E.

## Contract rules

- A click-keyed step replaces the inclusive window from
  `@as_of - window_days` through `@as_of` in one transaction per manifest
  step (usually one table). Entity snapshot steps replace only the
  `snapshot_date = @as_of` partition, with one `MERGE ... ON FALSE` statement
  that deletes that partition's rows and inserts the new ones atomically, so
  a reader never sees the day half replaced. Views
  and DDL remain unparameterized.
- Raw and intermediate money remains `INT64` micros. Published `network_cost` and
  `budget_amount` are `NUMERIC` currency amounts derived by dividing micros by
  1,000,000. `currency_code` states the account currency.
- Performance marts use `metric_basis`. `NETWORK` rows populate only the
  `network_*` group. `CONVERSION_ACTION` rows populate only the `action_*`
  group. Never sum those column groups together.
- A conversion action row keeps `ad_network_type` as a dimension but does not
  repeat cost, clicks, or impressions. The pack does not allocate cost to an
  action.
- Marts and reporting tables carry additive measures; your report
  calculates the ratios after aggregation: `SUM(numerator)` divided by
  `SUM(denominator)`.
- Entity attributes join to a click day using the most recent complete
  snapshot on or before that day. Click days before the first complete
  snapshot use the first snapshot and set `attribute_provenance` to
  `assumed-current`. Conversion-action settings (window, inclusion flag,
  type) skip tombstones and snapshots taken after the run's `as_of`: a removed
  action keeps its last observed settings, and a rebuild never reads a later
  snapshot.
- Per-day `int_entities_*` tables store observed rows and inferred tombstones.
  Their seen-bound columns stay null. Eight internal helper views in
  `pmax_marts`, the derived current-value views named `v_int_entities_*`,
  calculate `first_seen_date` and
  `last_seen_date` across every complete snapshot day. Only the transforms
  that build the marts read them, so a transform joining an earlier click day
  sees a later observation immediately and no historical partition stores a
  stale bound. A report never reads these views.
- `observed` means the attribute came from the selected snapshot.
  `inferred-removed` means the entity was present on one complete day and
  absent on the next complete day. `unavailable` means no entity snapshot was
  available for the join.
- The five breakdown marts (`mart_placement`, `mart_search_term`,
  `mart_country`, `mart_product` and `mart_product_group`) label the campaign
  `carried` when its name and status come from an earlier snapshot than the
  day, and `observed` only for the day's own snapshot. The existing
  performance tables and the campaign entity view still label that case
  `observed`.
- `url_expansion_opt_out` remains nullable. The shipped
  [campaign extraction query](../src/pmax_pack/queries/entities_campaign.sql)
  omits it after the [recorded production extraction rejection on 2026-08-26](../src/pmax_pack/reference/best_practices/PIN.md#harness-api-version).
  The schema retains the field as a nullable boolean; the production model
  does not derive a replacement value.
- The pack never sums asset rows to campaign totals. For dashboard campaign
  totals use `pmax_reporting.campaign_truth`, which publishes the `NETWORK`
  rows of `mart_performance_campaign`. `pmax_reporting.asset_performance`
  publishes from `mart_performance_asset`. The two former copy marts,
  `mart_campaign_truth` and `mart_asset_performance`, held the same rows and
  are no longer built since v2.2.0; an existing table stays in `pmax_marts`
  until the operator removes it.

Changing a partition or clustering specification requires a migration that
drops and recreates the affected `pmax_marts` table, because the runtime's
`CREATE TABLE IF NOT EXISTS` DDL does not update an existing table and
BigQuery sets a table's partitioning strategy when the table is created
([partitioned table limitations](https://docs.cloud.google.com/bigquery/docs/partitioned-tables#limitations)).
Do not use `CREATE OR REPLACE` to change either specification.

The manifest records per-step clustering metadata as a scheduling and review
simplification. A step that creates several physical intermediate
tables declares the shared leading keys there, while each table's SQL DDL
states its complete clustering list.

## What PRIMARY means

The PRIMARY conversion basis is the campaign's conversion goals as Google
applies them, decomposed exactly by action. Campaign `conversions` equals the
sum of per-action `conversions` on the same reporting scope. The entity field
`include_in_conversions_metric`
([field reference](https://developers.google.com/google-ads/api/reference/rpc/v25/ConversionAction))
does not predict membership. The product's cohort review evidence of
2026-08-27 records a live run in which an action had nonzero Conversions while
that flag was false, so the pack does not derive membership from it.
The pack extracts no goal resources, so it cannot tell whether a
custom goal or a standard goal switched off caused an observed membership.

Keep this definition separate from the window resolver. To size the PRIMARY
ladder, `int_lookback_windows` accepts a true legacy flag or a nonzero family
B/C count or value (at campaign grain, or at asset-group grain where the
campaign tables hold no row of the action) as evidence that an action may
contribute, then selects the
longest contributing window. On a click date without a contributing action it
reads the settings snapshot instead: actions `ENABLED` on that snapshot with
the legacy flag, `primary_for_goal`
([goals overview](https://developers.google.com/google-ads/api/docs/conversions/goals/overview)),
or a primary count or value seen in the rebuilt window. The evidence part stays
because custom conversion goals ignore `primary_for_goal`. The resolver does
not use either flag to rewrite Google's conversion values. Performance `NETWORK` rows hold Google's aggregate
Conversions; `CONVERSION_ACTION` rows hold their action decomposition. Cohort
`PRIMARY` is a conversion basis, while performance `NETWORK` names the metric
family that also carries cost, clicks, and impressions.

For campaign and asset-group cohorts, PRIMARY conversions and value equal the
sum of contributing `CONVERSION_ACTION` rows at the same bucket-prefix rung,
click date, entity, and network, provided every contributing action has that
rung. The [cohort fixture test](../tests/sql/test_cohort_fixture.py) pins this
relation with different action values and windows.
It does not extend the relation to an uncapped non-boundary final rung, which
reads independently refreshed family A/B totals, or to an action's final rung
that holds a conversion Google reported in a lag bucket at or beyond the
action's window: the action's final rung holds it, and an aggregate rung of
that age holds it once the bucket has ended. Cohort cost repeats on every
action row; do not sum it across actions to compare with PRIMARY cost.

## Retention by partition column

`storage: window` retains click-day partitions for
`reporting_window_days + 1` days. The extra day protects the oldest re-pulled
day during the nightly replacement. Expiration is measured from the UTC
partition boundary, not from the row's last write; the [storage guide](storage.md)
explains the slack, switching loss, and long-term storage pricing.
`storage: incremental` keeps every partition. Snapshot history and observation
readings survive in both modes.

| Dataset and partition column | Window mode | Incremental mode |
|---|---|---|
| Raw and marts: `date`, `click_date` | `reporting_window_days + 1` days | Never |
| Raw and marts: `snapshot_date`, `observed_date` | Never | Never |
| Reporting and ops: any column | Never | Never |

The inventory comes from the raw and ops table specs and the manifest's
partition metadata. Every `ddl` step creates the table named after the step,
both `int_lag_prefix_*` tables included. A `table` step whose SQL creates a
permanent table must list it under the manifest key `creates`; no step of the
shipped manifest does. Retention
reads the manifest and parses no SQL; the test suite renders every step and
checks with SQLGlot that the CREATE targets equal the declared tables. Views
and temporary tables do not enter the inventory, and the manifest inventory
test rejects scripting control-flow blocks before comparison. Dataset names follow the configuration rule, including digit-leading
names. Table names follow BigQuery's
[Unicode character categories and 1,024-byte limit](https://docs.cloud.google.com/bigquery/docs/tables#table_naming);
emitted SQL identifiers remain backtick-quoted.

The ladder applies expiration per table. The raw, marts, reporting, and ops
datasets must have no default partition or table expiration. The verify twin
keeps its separate seven-day table default. Both the operator command and the
nightly check read each dataset's
[resource](https://docs.cloud.google.com/bigquery/docs/reference/rest/v2/datasets#Dataset)
with one metadata call (`get_dataset`): `defaultPartitionExpirationMs`,
`defaultTableExpirationMs` and `maxTimeTravelHours`. The call submits no query
job, bills nothing and needs only `bigquery.datasets.get` on that dataset. The
two defaults arrive in milliseconds and are compared in days as
`default_partition_expiration_days` and `default_table_expiration_days`; the
guard also recognizes the API-style `default_table_expiration_ms` name. Runtime
jobs require only dataset-scoped table metadata.

The nightly report compares the expected map with
[`TABLE_OPTIONS`](https://docs.cloud.google.com/bigquery/docs/information-schema-table-options)
in each configured raw, marts, ops, and reporting dataset after the load
stage drops marked, expiring `_pmax_landing_` tables left by other runs (the
orphan sweep). A missing or NULL partition-expiration option means
never. The audit excludes `_pmax_landing_` tables and splits what it finds
into two SOFT checks. `retention_history_loss` names drift that deletes
history: a partition expiration on a table the contract keeps forever, a
partition expiration shorter than the contract, any non-NULL
`expiration_timestamp` (including on click-day tables and on expiring tables
outside the inventory), and any default partition or table expiration on the
raw, marts, ops or reporting dataset. `retention_drift` names the rest, for
example a click-day table whose retention has not been applied yet. Both stay
SOFT, as the retention decision (KTD5) settles; the runtime never changes an
option. Clearing a dataset default does
not remove an existing table expiration. Equal settings produce no drift line.
The report names an unreadable table-option row as drift by table name while
the other rows from that dataset remain available. If a dataset reader fails,
completed comparisons remain in `retention_drift`; tables from the failed
dataset contribute no inferred mismatches. A separate SOFT
`retention_metadata` check names the failed reader and carries a redacted,
single-line error message with markdown pipes escaped. Its availability count
is separate from the mismatch count. The runtime reads the dataset defaults
through the same per-dataset metadata calls, which submit no query job; it
never changes retention. Changing the configured
window therefore requires another ladder run; until then the report warns.

### Operator command used by the ladder

`pmax-pack retention` reads live options, prints the differing tables, displays
the never-expire and dataset-default guard results, and prints the ALTER list
and, last, the sha256 of that list (`retention changes sha256: <hex>`).
This preview does not mutate BigQuery. It refuses a list containing any
snapshot, observation, ops, or reporting table, including attempts to clear a
mistaken expiration on those protected classes. It also refuses while a
never-expire table has an `expiration_timestamp`; in incremental mode this
includes click-day tables. The command refuses the whole apply when an
unknown raw or marts table carries any expiration, so no ALTER runs outside
the managed inventory; the runtime still reports that table as drift. An
unreadable option row also blocks the apply. Investigate that drift before
continuing the ladder.

The human-run ladder is the sole caller of `retention --apply`. It supplies
`--confirmed <days>` equal to `reporting_window_days + 1`, or `--confirmed never`
in incremental mode. `PMAX_RETENTION_CONFIRMED` supplies the same value when
the flag is absent. Apply also requires `--digest <image-reference>` (or
`PMAX_IMAGE_DIGEST`) and `--record <retention-record-path>`. A live apply
checks its own gates before any read or ALTER: the digest is an image
reference ending in `@sha256:` and 64 hex characters; phase 89 names
`--phase-88-record <rehearsal-record-path>`, a passed rehearsal of this digest,
value and verify twin, and `--review-record <validation-record-path>`, phase
85's validated GO for this digest (phase 89 names its private copy of the
bytes it verified), read once and refused as a link, plus
`--anchor-rehearsal-required 0|1`; an optional `--review-record-sha256 <sha256>`
makes bytes of another sha256 refuse, and phase 89 passes the one the launch
kept after phase 85; an optional `--shown-changes-sha256 <hex>` makes a change
list other than the one a preview printed, or other hours in which deleted rows
can be read back, refuse before any ALTER, and phase 89 passes the one of the
list phase 85 showed at the stop; an optional `--launch-day <YYYY-MM-DD>` makes
an apply on any other UTC day refuse before its first ALTER;
phase 68 instead names `--clearing-migration-record <migration-record-path>`,
the reviewed migration record of this digest, and may only clear expirations;
the Application Default Credentials are a verified user credential, never a
service account and never impersonated, checked through tokeninfo; with that
credential, the Cloud Scheduler job `pmax-pack-daily` is PAUSED and every
execution of the Cloud Run job `pmax-pack-daily` has a completion time (the
Cloud Scheduler v1 and Cloud Run Admin v2 REST reads, every page, with the
deployment project as the quota project); and no live pipeline lease, read
with the pack's own lease reader. A failed or malformed read refuses. The
attempt records the verified principal (`operator_principal`), the Scheduler
state and the number of completed executions. The ladder runs its own idle
check before the command and compares the principal with the gcloud CLI
account. Phase 85's review stays a record check: its comparison of the signed
YAML with the run records, the preflight operator identity and the ledger row
runs in the phase, so the command checks the validation record it writes.

For phase 88, add `--target-dataset <configured-marts-verify>` to preview or
apply. Only that configured twin is accepted. Reads and changes then cover
only the marts-side tables in the twin; live datasets are excluded. Its
seven-day table default and inherited whole-table expiration are allowed,
while a default partition expiration is refused. Use a separate twin record
path for rehearsal evidence; live and twin scopes cannot share a record.

Apply acquires a nonblocking record lock before it reads live metadata,
computes differences, checks guards, and submits ALTERs. A concurrent apply
for the same record fails with `already in progress`. The lock is one
`flock` on `<record>.lock` beside the resolved, operator-chosen record file,
created with mode 0600 and kept after completion so every apply locks the same
file. A lock path that is a symlink is refused before any metadata read.

Only differing options generate ALTERs, with marts first and raw last.
Incremental mode generates NULL-setting ALTERs for exactly the click-day
tables that still expire, allowing phase 68 to clear them before draining
history. Phase 89 then confirms `never` with an empty list when all settings
already match. BigQuery documents NULL as the value that
[removes partition expiration](https://docs.cloud.google.com/bigquery/docs/managing-partitioned-tables#update_the_partition_expiration).

The JSON record is durable per digest. Before the first ALTER it stores
`original_inventory` with each table's original option, desired option,
timestamp, and rollback deadline. The deadline uses the smaller raw/marts
`max_time_travel_hours` value from dataset metadata; an absent setting uses
BigQuery's [168-hour default](https://docs.cloud.google.com/bigquery/docs/datasets).
The same page allows settings from 48 through 168 hours in multiples of 24;
twin rehearsal uses the twin's setting. The record preserves the original
confirmed value and phase-88 evidence path. Every attempt appends its own
confirmation, storage mode, reporting window, rehearsal path, target scope,
timestamp, status, and successfully altered table list, including no-op
attempts. A later window or storage-mode change under the same digest validates
against the current configuration without replacing the original inventory
or its timestamps. An empty original inventory is the exception: the first
attempt that alters any table seeds it, so an initial incremental no-op can
be followed by a window-mode apply under the same digest. Once populated, a
later change outside that inventory is refused by name before evidence is
rewritten or an ALTER is submitted. A partial failure retains the successful
prefix and a conservative rollback scope.

`pmax-pack retention --rollback <record>` first prints the recorded digest,
original confirmation, project, dataset scope, and live or twin target, then
prints NULL-setting statements for exactly `original_inventory`. New records
store project and dataset scope even when the inventory is empty. For older
records, the header derives scope from the original inventory and marks any
unavailable scope as `unrecorded`. It does not load clients, query live tables,
apply statements, or include tables from appended attempts. Removing expiration
stops further expiry; recovering already expired history follows the migration
appendix's per-table recovery procedure within the recorded deadline.

## Shared column dictionary

| Column | Description |
|---|---|
| `date` | Google Ads click/report day and fact partition. |
| `snapshot_date` | Complete entity extraction day and entity partition. |
| `account_id` | Google Ads customer ID as `INT64`. |
| `campaign_id` | Google Ads campaign ID as `INT64`. |
| `asset_group_id` | Performance Max asset group ID as `INT64`. |
| `asset_id` | Google Ads asset ID as `INT64`. |
| `source_run_id` | Extraction run that supplied the selected landed row. |
| `built_by_run_id` / `run_id` | Model run that built the intermediate or published row. |
| `metric_basis` | `NETWORK` or `CONVERSION_ACTION`; identifies the populated additive group. |
| `ad_network_type` | Google Ads network segment. |
| `conversion_action_id` | Numeric ID parsed from the conversion action resource name. Null on network rows. |
| `conversion_action_resource_name` | Full conversion action resource name. It remains in the grain so two malformed or temporarily unparseable IDs cannot collapse. Null on network rows. |
| `conversion_action_name` | Google Ads conversion action display name. |
| `network_impressions` | Impressions from the network-segmented report. |
| `network_clicks` | Clicks from the network-segmented report. |
| `network_cost` | Account-currency cost derived from micros. |
| `network_conversions` / `network_conversions_value` | Primary conversion count and value from the network report. |
| `network_all_conversions` / `network_all_conversions_value` | All-conversion count and value from the network report. |
| `action_conversions` / `action_conversions_value` | Primary conversion count and value for one conversion action. |
| `action_all_conversions` / `action_all_conversions_value` | All-conversion count and value for one conversion action. |
| `currency_code` | ISO account currency from the customer snapshot. |
| `time_zone` | Google Ads account timezone. |
| `attribute_provenance` | `observed`, `assumed-current`, `inferred-removed`, or `unavailable`. |
| `first_seen_date` / `last_seen_date` | First and last complete snapshot days on which the entity was observed, derived by the current-value `v_int_entities_*` views. |
| `inferred_removed` | True only on the first complete day after the entity was last observed. |
| `primary_status` | Google Ads eligibility status. It is the asset eligibility source. |
| `primary_status_reasons` | Repeated Google Ads eligibility reasons. |

## Latest raw rows

The intermediate tables read `pmax_raw` directly. A raw table can hold an
earlier and a corrected row for one key, so every read goes through
`raw_latest(table, scope)` (`src/pmax_pack/runner.py`), which keeps the latest
`(loaded_at, run_id)` per key, selects every raw column and renames `run_id` to
`source_run_id`. The keys live in `RAW_LATEST_KEYS` beside the raw schema
(`src/pmax_pack/schema.py`). The scope names the partition range read:
`window` (click-keyed facts inside the effective re-pull window), `as_of` (the
night's entity snapshot) or `history` (every entity snapshot up to the night,
for seen bounds and tombstones). Raw metric types pass through unchanged;
`int_entities_campaign` turns the campaign start and end strings into nullable
`DATETIME` through safe parsing. Until v2.2.0 these reads
were 17 `stg_*` tables in `pmax_marts`; the latest-row rule, the read ranges
and every output are unchanged.

| Raw table | Latest-row key |
|---|---|
| `volume_campaign` | `date, account_id, campaign_id, ad_network_type` |
| `volume_asset_group` | Campaign volume key plus `asset_group_id` |
| `volume_asset` | Asset-group volume key plus `asset_id, field_type` |
| `conv_campaign` | Campaign volume key plus `conversion_action` |
| `conv_asset_group` | Campaign conversion key plus `asset_group_id` |
| `conv_asset` | Asset-group conversion key plus `asset_id, field_type` |
| `lag_campaign` | Campaign conversion key plus `conversion_lag_bucket` |
| `lag_asset_group` | Asset-group conversion key plus `conversion_lag_bucket` |
| `entities_campaign` | `snapshot_date, account_id, campaign_id` |
| `entities_asset_group` | Campaign entity key plus `asset_group_id` |
| `entities_asset_group_asset` | Asset-group entity key plus `asset_id, field_type` |
| `entities_asset` | Asset-group entity key plus `asset_id` |
| `entities_asset_group_signal` | Asset-group entity key plus `signal_resource_name` |
| `entities_listing_group_filter` | Asset-group entity key plus `listing_group_filter_id` |
| `entities_campaign_asset` | Campaign entity key plus `asset_resource_name, field_type` |
| `entities_customer_asset` | `snapshot_date, account_id, asset_resource_name, field_type` |
| `entities_conversion_action` | `snapshot_date, account_id, conversion_action_id` |
| `entities_customer` | `snapshot_date, account_id`; a row marks that account's entity family complete |
| `entities_geo_target_country` | `snapshot_date, account_id, country_criterion_id` |

The five breakdown tables have no latest-row key: two rows Google returned
with the same dimensions are both kept. Their marts read them through
`raw_latest_load(table, scope)` instead: the raw rows of a table, account and
day whose `run_id` is the one the `breakdown_coverage` row of that table,
account and day names. A raw row without such a coverage row is never read.
`raw_latest` refuses a breakdown table, and `raw_latest_load` refuses every
other table.

## Intermediate tables

| Table | Grain and columns |
|---|---|
| `int_complete_snapshot_days` | One row per complete account and snapshot day; carries source and build run IDs. A day is complete when the latest customer row and at least one latest campaign row come from the same load run, so a load that failed part way cannot mark it complete. It is the only completeness spine used for removal inference. |
| `int_entities_campaign` | Campaign observations and tombstones with null stored bounds, removal flag, provenance, and lineage. `v_int_entities_campaign` supplies current seen bounds. |
| `int_entities_asset_group` | Asset-group observations and tombstones; `v_int_entities_asset_group` derives current seen bounds. |
| `int_entities_asset` | One asset-link observation or tombstone per field type, with media/text and eligibility attributes; `v_int_entities_asset` derives current seen bounds. |
| `int_entities_asset_group_signal` | Signal observations and tombstones; its `v_int_` view derives current seen bounds. |
| `int_entities_listing_group_filter` | Listing group nodes of each asset group and tombstones, with `listing_group_path` (the node's path dimensions in Google's order, an everything-else node named as such; empty for a root, whose path Google leaves out) and `is_root` (no parent); its `v_int_` view derives current seen bounds. |
| `int_entities_campaign_asset` | Campaign-asset observations and tombstones; its `v_int_` view derives current seen bounds. |
| `int_entities_conversion_action` | Conversion-action observations and tombstones with both windows and `primary_for_goal` (NULL for snapshots loaded before the field was extracted); its `v_int_` view derives current seen bounds. |
| `int_entities_customer` | Account observations; `v_int_entities_customer` derives current seen bounds. Customer rows are not synthetically removed. |
| `int_performance_campaign` | Campaign fact grain by metric basis, network, and optional action. Carries additive groups, campaign status as of click day, customer attributes, action windows, provenance, lineage. |
| `int_performance_asset_group` | Campaign fact grain plus asset group. Carries asset-group status, primary status/reasons, ad strength, customer/action attributes, provenance, lineage. |
| `int_performance_asset` | Campaign fact grain plus asset group, asset, and field type. Carries the full action resource name, asset eligibility and reasons, source, text/image/video attributes, customer/action attributes, provenance, lineage. |
| `int_lookback_windows` | One window per click date, account, and basis (`PRIMARY`, `ALL_CONVERSIONS`) or named action. An action's window for a click day follows settings changed after the click ([cohorts](cohorts.md)); the click date's settings row decides the provenance, the source snapshot and run, and whether the window is known, and a click day's window can change on a later night when the setting changes. `window_source` is `converting actions` for windows taken from that day's actions and `settings snapshot` for a day without one. A day without converting actions whose snapshot has no `ENABLED` action (every action removed, for example) has no aggregate row: its window is unknown. One whose snapshot holds an `ENABLED` action of the basis without a window has a row with a NULL window, `unavailable`. Converting actions and spend days are read at campaign grain and, where the campaign tables lack them, at asset-group grain (spend days at asset grain too). |
| `int_lag_prefix_campaign`, `int_lag_prefix_asset_group` | Google lag cells: one row per bucket key and rung, plus the `PRIMARY` and `ALL_CONVERSIONS` rows of every family A key with cost and no bucket on that basis (a measured zero where the family A row reports count 0 and value 0, otherwise `unavailable` with `no lag row for reported conversions`; window unknown when no window exists). A key whose lag rows on that basis sum to count 0 and value 0 while its family A row reports a count or a value other than zero, or no number, gets the same `unavailable` reason at every age, whatever its cost; a key with lag rows and no family A row keeps its lag rows' prefixes. A cell whose lag rows include one without a count or a value is `unavailable` with `lag row without a number`. A window rung that reads the click-day total and finds no total row is `unavailable` with `no total row for the conversion window`. An action row is named by its `int_lookback_windows` row, so a renamed action keeps one row per rung. |
| `int_observation_cells` | Asset and asset-group calendar cells from the observation log; spending asset keys keep their aggregate cells on a day without a window from converting actions, keep every rung due by the run day, `unavailable` with `no observation yet` where the reading falls after the account's last successful observation, and keep their due rungs as `unavailable` (`gap exceeded`, or `first snapshot unknown` at D0) in an account without a successful observation. A reading without a count or a value is `unavailable` with `observation without a number`. The account time zone is read from the asset and asset-group performance tables. |

## Marts

| Mart | Grain and column contract |
|---|---|
| `mart_performance_campaign` | One row per date, account, campaign, metric basis, network, and optional conversion action resource name. Columns are all shared performance columns plus campaign name/status/primary status/reasons, currency, timezone, action windows/settings, provenance, run ID. |
| `mart_performance_asset_group` | Campaign performance grain plus asset group. Adds asset-group name/status/primary status/reasons and ad strength. |
| `mart_performance_asset` | One row per date, network/basis, account, campaign, asset group, asset, field type, and optional conversion action resource name. Adds status, primary status/reasons, source, and text/image/video attributes. |
| `mart_entities_campaign` | Campaign snapshot contract. `budget_amount` is account currency; automation settings and status reasons remain repeated; URL expansion opt-out remains nullable. |
| `mart_entities_asset_group` | Asset-group snapshot contract with status, eligibility, reasons, ad strength, action items, URLs, seen bounds, removal, provenance. |
| `mart_entities_asset` | Asset-link snapshot with type, field type, text, image URL/dimensions, alphanumeric video ID/title, eligibility, reasons, seen bounds, removal, provenance. |
| `mart_entities_asset_group_signal` | Asset-group signal history with audience/search-theme values, approval status, seen bounds, removal, provenance. |
| `mart_entities_campaign_asset` | Campaign-level asset history, including sitelinks, with field type and eligibility history. |
| `mart_entities_conversion_action` | Conversion action history with category, counting type, status, inclusion flag, action type, and both lookback windows. |
| `mart_entities_customer` | Account descriptive name, currency, timezone, account status, manager flag, seen bounds, provenance. |
| `mart_placement` | One row per date, account, campaign, network, placement type, placement, display name and target URL, with the impressions Google reported summed over the raw rows of that key. Campaign name and status come from the campaign snapshot at or before the day (else the earliest later one, with `attribute_provenance = 'assumed-current'`); no snapshot after `as_of` is read. `attribute_provenance` is `observed` for the day's own snapshot, `carried` for an earlier one, `inferred-removed` for a removal and `unavailable`, with no name or status, when no snapshot holds the campaign. A placement Google left unset stays NULL. |
| `mart_search_term` | One row per date, account, campaign, network and search term, with the seven volume measures Google reported summed over the raw rows of that key; cost is NUMERIC in the account currency, exact to the micro. A term keeps the case and spacing Google returned; an unset term or measure stays NULL. Campaign name, status and provenance come from the spine as in `mart_placement`, the currency from the customer snapshot at or before the day. Only the terms Google lists have rows: no row stands for the rest of the campaign. |
| `mart_country` | One row per date, account, campaign, network, user country (`country_criterion_id`) and `location_targeted`, with the seven volume measures as in `mart_search_term`. An unset country id or targeting flag stays NULL, never 0 or false. `country_code` and `country_name` come from the account's country list of `as_of`, joined on the account and the id: an id the list lacks, or a rebuild as of a day without a list, keeps the id with an empty code and name. Campaign and currency as in `mart_search_term`. |
| `mart_product` | One row per date, account, campaign, network and product, with the seven volume measures as in `mart_search_term`. A product is its merchant, channel, language, feed label and item id, with the title, brand and five type levels Google returned for the day, so a title that changed during a day gives a row per title. Every product field but the channel has presence: an unset one stays NULL, an empty text stays empty; the channel keeps the enum name Google returned. `product_item_id` is text. The measures are Google's, with cost and conversions of an ad spread across its products by Google; nothing is allocated further. Campaign and currency as in `mart_search_term`. |
| `mart_product_group` | One row per date, account, campaign, asset group, network, listing group, its type and its listing source, with the seven volume measures as in `mart_search_term`; every returned row is kept. `node_scope` comes from the row's own type: `leaf` for an included or excluded unit, `subdivision`, or `unknown` when Google returned no type. Path and root flag come from the listing group snapshot at or before the day that is not a tombstone, else the earliest later one (`assumed-current`), never one after `as_of`; a node no snapshot holds has no path (`unavailable`). Campaign, asset group and node each carry their own provenance. Currency as in `mart_search_term`. |
| `mart_asset_approvals` | One row per asset link and snapshot day (the key of `mart_entities_asset`), written with the snapshot MERGE. Holds the link status, primary status and reasons, the policy approval and review statuses Google sent, `policy_topics` (the distinct topic and type pairs in topic order), `policy_topic_count`, `policy_state` and, for each of the three statuses, the first day the pack stored the current value (`*_since`) with its basis (`*_basis`). `policy_state` is `collected` (Google sent a policy summary), `not-reported` (the fields were asked for and Google sent none) or `not-collected` (a row loaded before the fields were asked for); the topic count is empty unless `collected`. A basis is `change-observed`, `first-reported` or `link-first-seen` when the day before the date is known, so the date is exact to the snapshot; `coverage-start` or `after-gap` when it is not, so the date is a lower bound; `not-collected` or `not-reported` when there is no date. A day is known for an account when it is a complete snapshot day, the account has link rows that day, and all of them come from the run the complete-day marker names; for the policy statuses the rows must also carry the policy fields. Only the links of a known `as_of` are built, and a policy field counts as collected on `as_of` only when the day is known for the policy statuses; the HARD check `assert_asset_approvals_verified` stops the run when an account has links of `as_of` that are not known, or links whose asset row of `as_of` is missing or whose asset or asset group row of `as_of` comes from another run than the marker names (a marker without a run never verifies). |

## Reporting tables

Dashboards read only the materialized tables in `pmax_reporting` (or
the configured reporting dataset); no view sits in the reporting path. Publication follows successful validation and
replaces all of them together in one transaction. `asset_approvals` is the
snapshot of `as_of` itself, not a window of days. Each table is
truncated and refilled with its mart rows as they are, with no regrouping:
the HARD uniqueness checks have already proved one row per published key over
the whole published window. A HARD validation
failure or a failed publish retains the previous reporting generation; the
marts can already contain newer work. The visible click days run from
`as_of - reporting_window_days` through `as_of - 1`; the partial run day stays
in the marts. Each reporting row carries the publication `as_of` and `run_id`.
Together they identify the reporting generation, not the wall-clock commit time, so
separate chart requests or cached charts can still display different
generations.

The [v2.1.0 migration guide](migrations/v2.1.0.md#guard-schema-and-readers)
holds the upgrade mapping from the eight retired views and the preserved
view SQL.

| Reporting table | Grain | Calculated fields | Counting filter |
|---|---|---|---|
| `pmax_reporting.performance_campaign` | Campaign, network, and metric basis | Network CTR, CPA, ROAS | Not applicable |
| `pmax_reporting.performance_asset_group` | Campaign plus asset group | Network CTR, CPA, ROAS | Not applicable |
| `pmax_reporting.performance_asset` | Campaign, asset group, `asset_id`, and `field_type` | Network CTR, CPA, ROAS | Not applicable |
| `pmax_reporting.asset_performance` | Asset-link performance with descriptive asset dimensions | Network CTR, CPA, ROAS | Not applicable |
| `pmax_reporting.campaign_truth` | Campaign and network | Campaign-truth CTR, CPA, ROAS | Not applicable |
| `pmax_reporting.cohort_campaign` | Campaign, network, basis, action, rung, and evidence dimensions | Cohort CPA, ROAS | `cohort_counting = 'google_lag'` |
| `pmax_reporting.cohort_asset_group` | Campaign plus asset group, network, basis, action, rung, and evidence dimensions | Cohort CPA, ROAS | `cohort_counting = 'google_lag'` |
| `pmax_reporting.cohort_asset` | Campaign, asset group, `asset_id`, `field_type`, network, basis, action, rung, and evidence dimensions | Cohort CPA, ROAS | `cohort_counting = 'arp_calendar'` |
| `pmax_reporting.placements` | Campaign, network, placement type, placement, display name and target URL | None: impressions only | Not applicable |
| `pmax_reporting.search_terms` | Campaign, network and search term | Search-term CTR, CPA, ROAS | Not applicable |
| `pmax_reporting.countries` | Campaign, network, user country and targeting | Country CTR, CPA, ROAS | Not applicable |
| `pmax_reporting.products` | Campaign, network and product | Product CTR, CPA, ROAS | Not applicable |
| `pmax_reporting.product_groups` | Campaign, asset group, network and leaf listing group of the Shopping source | Product group CTR, CPA, ROAS | Not applicable |
| `pmax_reporting.asset_approvals` | Asset link of the `as_of` snapshot | None: statuses and dates | Not applicable |

`asset_performance` exposes the joined reason text as
`asset_primary_status_reasons_text`. Cohort tables carry `cohort_counting`:
`arp_calendar` for asset rows and `google_lag` for campaign and asset-group
rows written or restated by v2.1.0. Legacy rows may retain NULL. Publication
keeps the configured ladder and current window rung and excludes cells whose
`click_day_cost` is NULL. Every family A key with cost has its `PRIMARY` and
`ALL_CONVERSIONS` rows, also on a day with no conversion and on a day whose
reported conversions have no lag row (those cells are `unavailable` with
`unavailable_reason = 'no lag row for reported conversions'`; a cell whose
lag rows include one without a count or a value is `unavailable` with
`lag row without a number`), and every
spending asset key has its rows on both bases also when the observations
stopped before the run day (the rungs read after the last observation are
`unavailable` with `no observation yet`); a row whose window
is unknown has `window_days` NULL, `window_provenance = 'unavailable'`, and no
window rung.

The eight `v_int_entities_*` helper views stay in `pmax_marts`, where the
transforms that build the marts read them for current seen bounds. They are
not reporting objects, and the Looker reader has no grant on `pmax_marts`.

### Looker Studio calculated fields

The [connection and recipe guide](looker.md) gives each reporting table's
date dimension, filters, and grain restrictions. This table is the
canonical formula reference.

Create these fields on the corresponding reporting data source. Every formula
sums its inputs at the chart's selected dimensions before dividing. Explicit
aggregation gives the calculated field `Auto` aggregation, following Google's
[calculated-field guidance](https://docs.cloud.google.com/data-studio/about-calculated-fields).

| Source family | Field | Formula |
|---|---|---|
| Four performance tables | `ctr` | `CASE WHEN SUM(network_impressions) != 0 THEN SUM(network_clicks) / SUM(network_impressions) END` |
| Four performance tables | `cpa` | `CASE WHEN SUM(network_conversions) != 0 THEN SUM(network_cost) / SUM(network_conversions) END` |
| Four performance tables | `roas` | `CASE WHEN SUM(network_cost) != 0 THEN SUM(network_conversions_value) / SUM(network_cost) END` |
| `campaign_truth` and breakdown tables with cost | `ctr` | `CASE WHEN SUM(impressions) != 0 THEN SUM(clicks) / SUM(impressions) END` |
| `campaign_truth` and breakdown tables with cost | `cpa` | `CASE WHEN SUM(conversions) != 0 THEN SUM(cost) / SUM(conversions) END` |
| `campaign_truth` and breakdown tables with cost | `roas` | `CASE WHEN SUM(cost) != 0 THEN SUM(conversions_value) / SUM(cost) END` |
| Three cohort tables | `cohort_cpa` | `CASE WHEN SUM(cohorted_conversions) != 0 THEN SUM(click_day_cost) / SUM(cohorted_conversions) END` |
| Three cohort tables | `cohort_roas` | `CASE WHEN SUM(click_day_cost) != 0 THEN SUM(cohorted_value) / SUM(click_day_cost) END` |

The guards preserve NULL for zero or missing denominators; a
[`CASE` without `ELSE`](https://docs.cloud.google.com/data-studio/case-searched)
returns NULL when its condition is not true. Format CTR as a percentage, CPA
as account currency, and ROAS as a number. Do not average row-level ratios or
sum ratios calculated at a finer grain. For example, costs 10 and 90 with
conversions 1 and 3 give CPA `(10 + 90) / (1 + 3) = 25`, not the row-ratio
average of 20.

Keep `metric_basis` distinct. Performance `NETWORK` rows populate network
measures; `CONVERSION_ACTION` rows populate action measures and have NULL
network ratio inputs. Performance action-level CPA remains unavailable because
the source does not allocate cost to individual conversion actions. Keep the
account currency consistent when aggregating cost or value. On cohort charts,
filter to one counting convention, rung, and metric basis, or keep them as
chart dimensions; never aggregate across them. Keep the conversion-action
dimension distinct. Rungs and bases repeat click-day cost.

## Mapping to the reference queries

The current [pin](../src/pmax_pack/reference/best_practices/PIN.md) contains
BigQuery files 01 to 05, 07, 09, and 10 plus its
named GAQL inputs, and two files pinned for mapping only, outside parity. A row outside that pin gives migration context only and
does not claim a shipped reference file. An entry marked dropped was removed
on purpose.

| Upstream query | Scope or disposition | v2 mapping |
|---|---|---|
| `bq_queries/01-image_assets.sql` | Pinned; mapped | `mart_entities_asset` image type, URL, dimensions, and orientation. |
| `bq_queries/02-primary_conversion_action_pmax.sql` | Pinned parity intermediate; mapped without a separate output table | Named actions and lookback windows remain in `mart_entities_conversion_action`; primary-action membership is evidence-based rather than a frequency-selected display table. |
| `bq_queries/03-primary_conversion_action_search.sql` | Pinned parity intermediate; mapped without a separate output table | Named actions and lookback windows remain in `mart_entities_conversion_action`; no Search-only frequency table is published. |
| `bq_queries/04-text_assets.sql` | Pinned; mapped | `mart_entities_asset` text and field-type rows. |
| `bq_queries/05-video_assets.sql` | Pinned; mapped | `mart_entities_asset` video ID, title, and orientation rows. |
| Upstream 06 | Outside the current pin | No file-level mapping claim. |
| `bq_queries/07-campaign_data.sql` | Pinned; mapped | `mart_entities_campaign`, `mart_entities_asset_group_signal`, `mart_entities_campaign_asset`, and `mart_entities_customer`. |
| Upstream 08 | Outside the current pin | No summary replacement is claimed for the daily asset fact. |
| `bq_queries/09-bpscore.sql` | Pinned; mapped | `mart_bp_campaign`; it consumes the entity marts and keeps nullable URL expansion behavior explicit. |
| `bq_queries/10-assetgroupbestpractices.sql` | Pinned; mapped | `mart_bp_asset_group`. |
| Upstream 11 | Outside the current pin | No file-level mapping claim. |
| `google_ads_queries/campaign_settings.sql` | Pinned, unnumbered GAQL input; mapped | `mart_entities_campaign` for settings and `mart_bp_campaign` for scores. |
| Upstream 13 | Outside the current pin | No Looker-only output is classified without a pinned file. |
| Upstream 14 | Outside the current pin | No Looker-only output is classified without a pinned file. |
| `assetgroupperformance` | Outside the current pin; legacy mapping retained | Additive metrics map to `mart_performance_asset_group`. **Dropped subfield: constant performance label** and its low-asset count. |
| `google_ads_queries/pmax_placement_view.sql` and `bq_queries/20-placements_view.sql` | Pinned for mapping only, outside parity | `pmax_reporting.placements`: the same placement fields and impressions by day. The upstream query keeps enabled campaigns only; the published table keeps every status in `campaign_status`, so filter `campaign_status = 'ENABLED'` to compare. |
