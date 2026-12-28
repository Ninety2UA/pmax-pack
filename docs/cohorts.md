# Cohort CPA and ROAS

<img src="diagrams/section-cohorts.png" width="72" height="72" alt="">

The cohort model keeps one additive row per click date, entity, network,
conversion basis, and cohort rung. Campaign and asset-group history comes from
Google's conversion-lag buckets. Asset history starts with the first successful
snapshot and comes from the append-only observation log. The pack never
forecasts a cell. Rungs summed from lag buckets exclude unknown lag; an
uncapped final rung between bucket boundaries uses the complete click-day
total.

Every day with cost is reported. A click date, entity, and network with cost
above zero in family A has its `PRIMARY` and `ALL_CONVERSIONS` rows at every
grain and every configured rung, with its click-day cost, also when Google
reported no conversion for it. See
[Spending days without conversions](#spending-days-without-conversions).

<p align="center">
<img src="diagrams/cohort-mechanism.png" width="960" alt="Campaign and asset-group cohorts add up Google's conversion-lag buckets through day k, from D1. Asset cohorts read the observation diary from D0, on morning k plus one, or carry a reading up to five days. Each action's click window ends its ladder, and a missing number keeps its reason. Both land in cohort tables where the cost stays on the click day.">
</p>

## Counting and reading dates

One `cohort_days` ladder, default `[0, 1, 3, 5, 7, 14, 30]`, serves all
three grains. Asset rows use `cohort_counting = 'arp_calendar'`: D0 is the
click day read the following morning, and Dk reads morning k+1 after the click
day. Campaign and asset-group rows use `cohort_counting = 'google_lag'`: Dk
sums Google's lag buckets through day k, and these marts have no D0. The pack
pairs observation rung k with lag rung k+1 wherever both are configured, but
the two are different quantities. An asset D0 is what Google showed on the
morning after the click day; lag D1 holds every conversion within a day of
the click, filed later, including one made the next afternoon after a late
click and every conversion Google reported after the morning reading. The
asset D0 is therefore usually the lower of the two, and asset D0 and campaign
or asset-group D1 are not interchangeable. Asset-group observations exist
internally for that check; the asset-group mart itself uses Google lag
counting.

An exact observation is `measured`. If its target reading was missed, a prior
non-seed observation can be `carried` across at most five calendar days.
`observed_through` identifies the earlier observation date as a timestamp at
local midnight of the account's time zone (the customer snapshot's zone, read
from the asset performance table, else the asset-group one; UTC when neither
holds it); the source log has no sub-day precision. The observation date
itself is the calendar day in the deployment timezone (`timezone_override`),
or the account's own calendar day from the customer snapshot where no
override is set. The seed
observation is the reading taken on the account's first successful snapshot
date. A seed observation can supply an exact cell, but is never carried. The first eligible D0 click
day is the day before the account's first successful snapshot. The
first-snapshot marker stays valid however old it gets: the observe success
that proves it is looked up near the marker's own timestamp, not inside a
window that moves with the run day.

The [query-family definitions](data-model.md#query-families) identify the
extraction streams used below.

Google lag bucket-prefix cells carry the family C load timestamp as
`observed_through`. An uncapped non-boundary final rung instead uses family A
for aggregate bases or family B for named actions. That total stream supplies
the refresh date, `observed_through`, source run, and maturity evidence.
Lag classification and the cumulative value visible on a run date can differ,
so comparisons preserve `provenance`, `maturity`, and `observed_through`.
[Cohort checks](#cohort-checks) describes the three SOFT checks over these
cells.

Every cohort row written or restated by v2.1.0 carries `cohort_counting`.
In incremental storage, pre-v2.1.0 rows outside the re-pull window retain NULL
and their original labels until restated. Keep that dimension when comparing
history with newly written cells.

## Conversion bases and windows

Every grain can expose three conversion bases:

- `PRIMARY` is the campaign's conversion goals as Google applies them,
  decomposed exactly by action; see [What PRIMARY means](data-model.md#what-primary-means).
- `ALL_CONVERSIONS` uses the all-conversions basis and the longest contributing
  action window.
- `CONVERSION_ACTION` keeps each named action separate.

Configured rungs may include D0 and the exact Google bucket boundaries:
D1 through D14, D21, D30, D45, D60, or D90. Each action's click-through
lookback window caps its ladder. The final rung is the smaller of the action
window and `reporting_window_days`, labelled `D<window> window`; configured
days beyond it do not exist. An action window longer than the reporting
window carries `window_provenance = 'capped by reporting window'`.

At asset grain, an action window equal to the reporting window also carries
that provenance. A rung whose target reading falls beyond the reporting
interval resolves `unavailable`, with `unavailable_reason = 'capped by
reporting window'`. The final rung is retained once the last accessible
morning arrives, even though its own reading cannot be fetched. The last
measurable asset rung is one day below the reporting window. Set
`reporting_window_days` to at least the longest action window plus one to
make that action's final asset rung measurable.

### Worked example: a 30-day reporting window

Assume `reporting_window_days: 30` and the default ladder. A 90-day action
and a 30-day action both end at the visible D30 window rung.

| Action window | Final campaign and asset-group rung | Asset final rung | Last measurable asset rung |
|---|---|---|---|
| 90 days | Measured bucket prefix; window provenance is `capped by reporting window`. | D30 remains visible, metrics NULL, reason `capped by reporting window`. | D29 is the last measurable age; D14 is the last configured rung in the default ladder. |
| 30 days | Measured sum of every lag row with a known lag; window provenance is `observed` when the window came from an on-time snapshot. | Same D30 cap and NULL metrics as the 90-day action. | D29 by age; D14 in the default ladder. |
| 7 days | Measured D7 window rung holding every lag row with a known lag. | Measured D7 window rung at its target reading. | D7, since the action window ends the ladder. |

For a concrete asset click day of 2026-09-01, the 30-day reporting window
still includes that click day on the 2026-10-01 run. The capped D30 row is
shown then; the required 2026-10-02 reading lies outside the accessible
interval. Increasing the reporting window to 31 makes a 30-day action's
final asset rung measurable prospectively. A 90-day action needs at least 91.
A later increase cannot recreate a historical morning that was never saved.

For Google lag grains, the final-window rung of a key whose window the
reporting window does not cap holds every conversion Google reports for the
click day. On a window that is a bucket boundary it sums every lag row of the
key and basis with a known lag bucket, whatever the bucket; with the
unknown-lag sum that is Google's click-day total. On a window between bucket
boundaries it reads Google's click-day conversion total from family A for
aggregate bases and family B for a named action. When that total row is
missing, or holds no count or no value, the rung keeps its cost and has NULL
cohorted metrics, `provenance = 'unavailable'` and
`unavailable_reason = 'no total row for the conversion window'`.

`window_days` is the click-through window, and Google can report a
conversion in a lag bucket at or beyond it:

- an engaged-view conversion, which Performance Max counts under an
  engaged-view window of its own (3 days unless changed) that the conversion
  action settings the pack reads do not hold;
- a conversion uploaded for a click made under a longer window: for uploads
  a changed window only affects clicks recorded after the change;
- a conversion counted under a setting that was changed and changed back
  between two nightly loads, which no settings row shows.

Such a conversion is in Google's click-day total, so it is on the final
rung. The rungs before the final one keep the bucket prefix: they hold what
Google reported by that age. A final rung already marked `complete` rises
when Google reports such a conversion later, and the next nightly run takes
it up.

A bucket-prefix rung on `PRIMARY` or `ALL_CONVERSIONS` at age k counts a
member action's lag bucket when the bucket has ended by k, or when the
action's own window has ended by k and the bucket starts inside that window.
The bucket in which a shorter action's window ends therefore counts once the
aggregate age has passed that window: a 20-day action's bucket of 14 to 21
days is part of every aggregate rung from age 20 on, and those rungs hold all of
the action's lag buckets. A bucket that starts at or after its action's
window counts like any other, once it has ended: Google reported the
conversion and its click-day total holds it. The named action's own ladder
still ends at its own window rung, which holds that conversion too (the
final-window rule above). The reporting cap and a reporting window off a
bucket boundary are unchanged.

Config parsing refuses a config whose `cohort_days` holds no age from 1
through `reporting_window_days` (a ladder of `[0]` alone, or one whose every
rung is above the reporting window), and the error names both settings:
without such an age, a spending key whose window is unknown has no row.
Every other config whose `reporting_window_days` is smaller than the largest
configured rung plus one plus `restatement_margin_days` is accepted with a
warning. A 14-day reporting window with the default ladder therefore warns
and trims the ladder. If the reporting window is not a Google
bucket boundary, config parsing also warns, and the final campaign and
asset-group rung for an action at or beyond that cap stays visible with
`window_provenance = 'capped by reporting window'`, NULL cohorted metrics, and
`unavailable_reason = 'reporting window is not a lag bucket boundary'`.

An action's window for a click day follows the settings made after the
click. Google counts a conversion while its lag, the time from the click to
the conversion, is below the window of the setting in force when the
conversion happens, so a setting made after the click decides whether a later
conversion of that click is counted. The window of an action for a click day
is the smallest number of days, from 1 to 90, that no conversion Google may
have counted for that click day reaches. It is never shorter than that: the
window is the age at which the click day counts as complete and at which its
ladder ends, and a window that is too short would call a click day complete
while Google may still count a click-through conversion for it.

The pack reads the settings once a night, so it knows the day of a change
only roughly, and the rule takes the widest setting that can have applied:

- A conversion made on the account's calendar day j after the click day is
  between j - 1 and j + 1 days old.
- A settings row shows the setting at the moment of its load, some moment of
  the UTC day of its snapshot date. The account's calendar day at that moment
  is that day, the day before or the day after.
- So a row's setting may have been in force from the account's day before
  the snapshot date of the action's previous row to the account's day after
  the snapshot date of its next row. The first row also stands for every
  earlier day and the last row for every later day (the rows end at the
  run's `as_of`). A row without a window does not count: the row before it
  stays in force.

Counted in days after the click date, a row with a window of W days, a
previous row of day p and a next row of day n bounds the counted lags by the
smaller of W and n + 2, and it counts for the click day only when p - 1 is at
most W. The action's window is the greatest such bound, at most 90. Examples,
with a row every day:

| Settings | Window of the click day |
|---|---|
| 30 days, never changed | 30 |
| 17 days, 30 from day 8 after the click | 30: a conversion on day 24 is counted and the final-window rung is D30 |
| 30 days, 10 from day 6 | 10 |
| 30 days, 10 from day 20 | 22: the 30-day setting may still have applied on day 21 |
| 90 days, 30 from day 31 | 33: a conversion on day 30, 30 days and some hours after the click, is counted under the 90-day setting; the final-window rung reads the click-day total |
| 10 days, 30 from day 32 | 30: the 30-day setting may have applied from day 30 |
| 10 days, 30 from day 33 | 10 |

Near a change the window can be up to two days longer than the setting the
advertiser chose. That changes no number: a rung holds the conversions Google
reported, and a longer window only adds days in which Google reported none.
An action whose window never changed keeps that window. A click day's
window, and with it its final-window rung, can change on a later night when
the advertiser changes the setting. A setting changed and changed back
between two nightly loads shows in no settings row; a conversion counted
under it is on the final rung all the same, because the final rung holds
every conversion Google reports. A conversion made across a daylight saving
change can be an hour outside the day bounds above; the whole-day slack of
the rule covers it.

The click date's own row decides everything else about the window. For click
dates before the first entity snapshot, the first snapshot's row is used with
`window_provenance = 'assumed-current'`. Later click dates use the row in
force on the click date and carry `window_provenance = 'observed'`.
The reporting cap described above takes precedence over either source label.
Only snapshots taken on or before the run's `as_of` are read, so a rebuild for
an earlier day never uses a later snapshot. When two runs wrote one action on
one snapshot date, the row of the greatest source run id is read. An action
with no snapshot at all, or whose click date's row is `ENABLED` without a
window, has no known window: its rows carry `window_days` NULL and
`window_provenance = 'unavailable'`, as does a `PRIMARY` or `ALL_CONVERSIONS`
key it feeds. The account's longest window is never lent to it; its configured
rungs keep their reported values and there is no final-window rung.

### Spending days without conversions

A key with cost and no conversion on a basis has no lag bucket and, on a day
without any converting action in the account, no action window. Its cells
still exist:

- Conversions and value are what Google reported for the day: a reported zero
  is `measured` with zero, not a fill. When Google returned conversions for an
  asset that is still linked and later returns no row for them, the pack stores
  that reading as 0. At campaign and asset-group grain the
  zero comes from the family A row, so it is used only when that row reports
  count 0 and value 0 on the basis. When the family A row reports a count or
  a value (a value with a zero count included, or a missing figure) and the
  key has no lag row on the basis, or its lag rows on the basis sum to count
  0 and value 0, the key keeps its rows and its cost, and every age has
  NULL conversions and value, `provenance = 'unavailable'` and
  `unavailable_reason = 'no lag row for reported conversions'`. A key with
  lag rows has its rows whatever its cost, so its family A row is read for
  this test also when its cost is zero; a key with lag rows and no family A
  row has no figure reported against it and keeps its lag rows' prefixes. A key whose
  lag rows on the basis sum to more than zero keeps their prefixes, also when
  they sum to less than the family A total; the reconciliation check reports
  that difference, and the cells stay `measured`. A lag row whose
  count or value is NULL is never summed as zero: every age whose summed
  range holds it is `unavailable` with `lag row without a number`, keeps its
  cost and has no maturity, while a final-window rung that reads the raw
  total keeps the total's rule. At asset grain the
  next-morning observation already stores that zero; it is `measured`, or
  `carried` under the five-day rule below, and a missed reading stays
  `unavailable`.
- The window is the account day's `PRIMARY` or `ALL_CONVERSIONS` window from
  `int_lookback_windows`. A day counts as a spending day when any of the
  three grains has a family A row for it. A day with converting actions keeps
  the window of those actions; they are read from the campaign tables, and
  from the asset-group tables for an action no campaign row of the day holds.
  A day without one takes it from the click date's settings
  snapshot (the latest snapshot on or before the click date, else the first
  one, labelled `observed` or `assumed-current` as above). Every snapshot
  counts in that choice, also one in which every action is removed.
  Each action `ENABLED` on that snapshot takes its window by the rule above,
  so a setting changed after the click counts here too.
  `ALL_CONVERSIONS` is the longest window among actions `ENABLED` on that
  snapshot; `PRIMARY` is the longest window among `ENABLED` actions that have
  the legacy inclusion flag, `primary_for_goal`, or a primary count or value
  seen in the rebuilt window. `int_lookback_windows.window_source` records
  `converting actions` or `settings snapshot`.
- When no settings snapshot covers the account, or the click date's
  snapshot has no `ENABLED` action, or an `ENABLED` action of the basis has
  no window there, only the window is unknown:
  `window_days` is NULL, `window_provenance` is `unavailable`, there is no
  final-window rung, and the configured rungs up to the reporting window keep
  their reported values.
- For a campaign or asset-group key without a bucket, refresh date,
  `observed_through`, source run, and maturity come from the family A row.
- In an account whose actions have different windows, a spend-only asset
  group can therefore carry a longer final age than its campaign, as rows
  with conversions already can. The fixed ages agree across grains.

An action belongs to `PRIMARY` on a click date when its count or its value is
nonzero there: a late lag bucket can carry value with a zero count. The
campaign rows decide; where the campaign tables hold no row of the action for
that day, campaign and network, the asset-group rows do. An action row takes
its name from the click day's `int_lookback_windows` row, else the first name
in sort order among that day's lag rows, so an action renamed between two lag
rows keeps one row per rung. Its value
lands in the rung its bucket belongs to, never in an earlier one. Named-action
rows (`CONVERSION_ACTION`) are still created only from evidence. An asset key
with zero cost keeps rows only where converting actions set the window, as
before; a settings-snapshot window adds spending keys only.

## Provenance and maturity

Every cell has one provenance:

- `measured`: supplied by a bucket prefix, the uncapped final-window total,
  or an exact observation day.
- `carried`: supplied by the prior non-seed observation, with a gap of no more
  than five calendar days.
- `unavailable`: no value is supplied. `unavailable_reason` is `before first
  snapshot`, `first snapshot unknown`, `gap exceeded`, `seed only`,
  `capped by reporting window`, `reporting window is not a lag bucket boundary`,
  `no lag row for reported conversions`, `lag row without a number`,
  `no total row for the conversion window`, `no observation yet`, or
  `observation without a number`. Where more than one applies to a lag cell,
  the reporting cap's reason is shown first, then a missing lag row (it holds
  for every age of the key), then a lag row without a number (it holds for
  the ages whose summed range contains the row), then a missing total row.

A cell is `complete` when the selected source stream has refreshed on or
after the morning after click date + k. For an asset cell that is its target
reading. A Google lag rung k holds conversions up to k days after a click made
late on the click day, so a refresh dated click date + k still leaves it
`immature`; the newest click day of each rung turns `complete` one run later
than the rung's own date. A carried snapshot
cell becomes complete once a later selected observation reaches the target
day, even though `observed_through` continues to identify the earlier
observation that supplied the value. A frozen stream never advances that
evidence bound, so its existing bucket cells remain `immature`.
`stale_cell_count` makes immature cells
countable in reports. Unavailable cells have NULL maturity and contribute
zero to `stale_cell_count`; reports list them as gaps without also listing them
as stale.

Snapshot rows are materialized for every rung whose target morning is on or
before the run day (or the account's latest successful observation date, when
an account ahead of UTC filed it one day later). A later target is absent; the
capped final rung described above is the exception. Within the evidence
bound, the account's latest successful observation date, exact-day
observations are measured, a prior non-seed observation can be carried for
at most five calendar days, and every other gap is unavailable. A rung whose
target morning falls after that date (the observations stopped before the
run day) keeps its cost and is `unavailable` with `no observation yet`. A
reading that would supply a cell's number (the target day's reading, or a
non-seed reading one to five days old) and holds no count or no value leaves
the cell `unavailable` with `observation without a number`; no older reading
stands in. A seed reading read after its day keeps `seed only` and a reading
more than five days old keeps `gap exceeded`, whatever they hold. A
first-snapshot marker dated after the run day (or after the account's latest
observation date, for an account ahead of UTC) is not read, so a rebuild as
of an earlier day shows asset D0 as `first snapshot unknown`. An
account without a successful observation in the window has no such bound: its keys
keep the rungs whose target morning is on or before the run day, each
`unavailable` with `gap exceeded` (or `first snapshot unknown` at asset D0),
and their reported cost. No reading is invented and none is carried from
another account. The runtime
restates the reporting interval in one transaction per manifest step
(usually one table).

## How much observation history is collected

Let `R` be `reporting_window_days`, `K` the largest configured rung, `W` the
longest window of the actions described below, and `M`
`restatement_margin_days`. The runtime chooses the observation bound:

```text
bound = min(R, max(K + 1, W + 1) + M)
```

`W` is the longest window of the actions that qualify. An action qualifies
in one of two ways:

- It has an ENABLED row on a snapshot of the reporting window, with or
  without a window on that row. A snapshot of the window is any snapshot
  dated inside it, complete or not, and for each account the latest complete
  snapshot on or before its first day, the one in force when the window
  opens. The latest complete snapshot is one of these, so an action that is
  ENABLED now qualifies.
- It recorded a conversion or a conversion value inside the reporting window:
  any count, value, all-conversions count or all-conversions value other than
  zero on a row dated inside the window in `conv_campaign`,
  `conv_asset_group`, `lag_campaign` or `lag_asset_group`. The query takes
  every such row: the cohort tables read an asset-group row only where no
  campaign row holds the action for that day, campaign and network, but more
  evidence can only deepen the bound.

A qualifying action counts with each of these windows, and the longest one
sizes the bound:

- its window on the latest complete snapshot, when that snapshot lists it
  with a window;
- every window it had on a complete snapshot of the window, whatever its
  status on that snapshot (an action HIDDEN with 90 days on an earlier
  snapshot and ENABLED with 30 days now counts with 90; an action with 90
  days on the snapshot in force when the window opens, shortened to 30 days
  on a snapshot inside the window, counts with 90);
- the window of its own latest row on a complete snapshot dated on or before
  the first day of the window, even when the account's latest complete
  snapshot before the window does not list it, since a click day's window in
  the cohort tables can be the window of the latest snapshot on or before it
  that lists the action. As there, a row counts only when it has a window or is ENABLED (a
  HIDDEN row without a window is passed over, an ENABLED one without a window
  adds nothing); on that latest day the longest window of its complete
  snapshots counts; and an older, longer row of the action does not.

Windows are read from complete snapshots only. A snapshot is complete when
its customer row exists and the load that wrote it succeeded, whether or not
it lists any action, and an account counts as complete from that snapshot.
Completeness decides which window is trusted, never whether an ENABLED row
dated inside the window qualifies its action. An ENABLED row dated before the
window qualifies an action only on the snapshot in force when the window
opens: an action whose only evidence is an ENABLED row on an earlier snapshot
does not widen the bound. No snapshot older than 37 months before the run day
is read.

So retiring an action, whether the latest snapshot drops it or lists it with
a shorter window, does not cut the readings still due for earlier click days
while the action qualifies: it keeps the windows of its complete snapshots.
An action that is hidden or removed and qualifies in neither way no longer
widens the bound. If the family-D evidence is absent or incomplete across
accounts, or no action qualifies with a window, the fallback is
`min(R, K + 1 + M)`.
For each observation date (the calendar day in the deployment timezone, or
the account's own day where no override is set), collection covers click
dates from `observed_date - bound` through `observed_date - 1`, further clamped
to the interval actually fetched. It never records the partial observation day.

With a 30-day largest rung, a 90-day action, a seven-day margin, and `R = 120`,
the bound is 98 days. With `R = 30`, it is 30. Reports distinguish the fixed
`reporting_window` used for re-pulls from the `family_d` or `config_fallback`
source used for the observation bound.

The forfeited-action warning names ENABLED actions only. Actions with the
same window and the same two losses share one `forfeited_action` warning that
lists them; hidden and removed actions are counted in one INFO line,
`forfeited_action_inactive`, and are not listed. The warning describes two
losses. `unmeasurable rungs` identifies
asset ages whose reading cannot be collected; `full-margin coverage lost`
identifies ages for which the whole configured restatement margin is not
available. For a 90-day action with a seven-day margin:

| Reporting days | Unmeasurable asset ages | Ages losing full-margin coverage |
|---|---|---|
| 30 | D30-D90 | D23-D90 |
| 90 | D90-D90 | D83-D90 |
| 97 | None | D90-D90 |
| 98 | None | None; no forfeited-action warning. |

These are age ranges; not every integer in them is a configured rung.
Choosing a smaller observation bound is a permanent-loss decision: Google can supply
restated click-day totals later, but cannot replay the value visible on a
missed morning. [Storage and recovery](storage.md) explains the consequences.

## Publication and freshness

The older-as-of check runs once, after lease acquisition and before the build
stage or any mart rewrite. A production rebuild holds the pipeline lease. A
verification rebuild holds a lease of its own, keyed by its marts dataset
(`lease-<dataset>.json` in the report bucket) and never the pipeline lease, so
a second verification rebuild into the same datasets is SKIPPED.
The publish stage records that decision without repeating the check; the
production lease excludes a concurrent publish.

`rebuild --as-of` checks the entire reporting
`campaign_truth` table, which is already window-bounded, using a nominal
full-domain date predicate. It refuses to replace a newer generation unless
`--allow-older-as-of` is explicit, and it records the decision in the publish
stage detail.

Freshness uses the configured ladder at each grain: the asset mart expects
click dates through `as_of - (min(cohort_days) + 1)`; the campaign and
asset-group marts expect `as_of - (min(positive cohort_days) + 1)`, because a
Google lag rung is complete only from the day after its horizon opens. Under
the default ladder the asset mart expects yesterday and the campaign and
asset-group marts two days back. With `[3, 5]`, the asset expectation and the
Google lag expectation are both four days back. Config parsing refuses a
ladder without an age from 1 through `reporting_window_days` (see
[Conversion bases and windows](#conversion-bases-and-windows)), so the
campaign and asset-group marts always have a positive rung to set their
target.

## Cohort checks

Three SOFT checks read every published click day, from `as_of` minus
`reporting_window_days` through the day before `as_of`; publication proceeds
when they warn. Conversions and values are FLOAT64 sums, so a check never
compares them bit for bit: two numbers differ when the gap exceeds
`tol(ref) = GREATEST(cohort_abs_floor, cohort_rel_tol * ABS(ref))`. Both
constants are `1e-9`, in `Tolerances` in `src/pmax_pack/config.py`. Each check
looks at key presence first, click-day cost second, and the numbers last, and
its `detail` names every count.

- `assert_cross_grain_identity`: asset-group cells sum to the campaign cell
  of the same click date, network, basis, action, and rung, and asset-group
  click-day cost sums to the campaign's. `observed` counts cells on one side
  only, keys with a different cost, and cells with different numbers. Where
  one key's rows end on different final windows (actions with different
  windows, or a spend-only asset group with the account-day window), the key
  is compared on the configured rungs below its shortest window (the row
  that ends there is a final rung and holds every lag row with a known lag,
  the others hold what was reported by that age); the rows from that window
  on are left out and counted in `detail`, not in `observed`. A cell
  in which either grain holds a row that is unavailable for a missing lag
  row, a lag row without a number or a missing total row, or a row without
  an unknown-lag sum, is left out of the number comparison and counted in
  `detail` too; its cost is still compared.
- `assert_cohort_reconciliation`: every spending key has `PRIMARY` and
  `ALL_CONVERSIONS` rows, every cohort key has a performance row, click-day
  cost equals performance cost, and each final-window rung equals the
  performance total. A bucket-prefix rung adds its unknown lag (one whose
  unknown-lag sum is NULL is counted with the unavailable cells); a rung on a
  window between bucket boundaries already reads the full total and adds
  nothing. The lag and volume reports are separate Google reports whose
  fractional counts differ slightly, so these totals use
  `campaign_reconciliation` as their relative tolerance. Capped cells are
  checked against the source buckets by the same bucket rule as the cells; unavailable cells and keys without a
  known window are excluded from the final-window comparison and counted.
  A key without a known window has no final rung, so each of its measured
  rungs is compared with the source lag buckets it sums, by the same bucket
  rule; a rung that differs is counted in `observed` and named in `detail`.
- `assert_cohort_observation_reconciliation`: a day-0 reading may not exceed
  Google's first lag bucket for the same asset-group key plus that key's
  unknown-lag conversions, in count or in value, because the reading is the
  click day's total and holds what Google files under an unknown lag. Each
  configured pair of consecutive ages `k` and `k + 1` compares the reading at
  age `k` with its bound, the lag rung `k + 1` plus that lag cell's
  unknown-lag sum. A pair whose lag cell has no unknown-lag sum has no bound
  and is left out and counted in `detail`, and a pair with an unavailable cell
  on either side is left out. The check fails only on a day-0 cell above its
  bound, and `observed` counts those cells. A cell below its bound is the
  normal case, since Google keeps filing conversions after the morning
  reading: `detail` reports the day-0 cells compared (with readings that have
  no bucket and buckets that have no reading, each counted as zero on the
  missing side), below, and equal, which add up with `observed` to the
  compared total, and the deeper pairs above their bound, which do not fail
  the check. An unknown-lag row carries no lag, so a conversion Google files
  there after the click day's first bucket widens the bound by its amount, and
  a day-0 reading too high by up to that amount still passes. A ladder with no
  configured consecutive pair passes with NULL and the detail
  `no reconciliation pair in the configured ladder`.

## Additive marts and reporting ratios

`mart_cohort_campaign`, `mart_cohort_asset_group`, and `mart_cohort_asset`
contain only additive components and dimensions. Cost is fixed at the click
date and joined from family A at the matching entity and network grain.
`missing_cost_cell_count` is one when a cohort cell has no click-day cost.
Because every spending key has its aggregate rows, cohort cost at one rung and
basis equals performance cost for the same click dates and keys.

Publication into `pmax_reporting.cohort_campaign`, `cohort_asset_group`,
and `cohort_asset` excludes missing-cost cells, which the run report still
diagnoses, and keeps the configured rungs of a row whose window is unknown. The published `missing_cost_cell_count` is
therefore always zero; the column stays so the published schema does not
change, and the mart column is the one that counts missing-cost cells. Your report then calculates
ratios after aggregation:

- cohort CPA = `SUM(click_day_cost) / SUM(cohorted_conversions)`
- cohort ROAS = `SUM(cohorted_value) / SUM(click_day_cost)`

The reporting tables expose maturity; they do not filter it. Keep `maturity`
visible or filter it explicitly so an immature tail cannot slip unnoticed into
a complete ratio. Filter to one counting convention, rung, and metric basis,
or keep them as chart dimensions; never aggregate across them. Each grain has
one `cohort_counting` convention. Keep the action resource name when comparing
named actions. Cost repeats across rungs and bases. The [Looker guide](looker.md) includes
the zero guards and source-by-source recipes.

## Unknown lag

`unknown_lag_conversions` and `unknown_lag_value` retain Google's `UNKNOWN` and
any unrecognized lag bucket. Those values are repeated as diagnostics at each
rung for the same grain and basis. Bucket-prefix rungs exclude unknown lag
from `cohorted_conversions` and `cohorted_value`. An uncapped non-boundary final
rung uses the complete family A or B click-day total without a lag filter,
so that total can include unknown-lag conversions and value. Both columns are
NULL when any unknown-lag row of the key has a NULL count or value. Do not add the
diagnostic to a cohort value or sum it across different cohort days.
