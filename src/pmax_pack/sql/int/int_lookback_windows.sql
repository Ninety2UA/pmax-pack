-- Resolve the click-through window of each click day. Google counts a
-- conversion while its lag is below the window of the setting in force at the
-- moment of the conversion, so a setting made after the click decides whether
-- a later conversion of that click is counted. The window of an action for a
-- click day is the smallest number of days, at most 90, that no lag Google may
-- have counted for that click day reaches. Example: 90 days up to the row of
-- day 30 after the click and 30 days from day 31 give 33, since the 90-day
-- setting may be in force on day 32. A click day's window, and with it its
-- window rung, can change on a later night when the setting changes.
-- The click date's row decides everything else: provenance, inclusion in the
-- Conversions metric, the source snapshot and run, the names. Pre-snapshot
-- click days use the first entity snapshot and state that assumption. An
-- action with no snapshot up to the run day, or whose click date's row has no
-- window, has no known window: its row keeps a NULL window marked
-- unavailable, and so does an aggregate it feeds. A later row without a window
-- does not count: it neither lengthens nor shortens a window.
-- Aggregate windows on a day with converting actions come from those actions.
-- Converting actions are read from the campaign tables, and from the
-- asset-group tables for an action no campaign row of the day holds.
-- A day without one (no conversion, so no action key) takes the account-day
-- window from the ENABLED actions of the click date's settings snapshot
-- instead, each with its window by the rule above; an ENABLED action without
-- a window leaves the window of each basis it belongs to unknown. A day whose
-- snapshot has no ENABLED action, or of an account with no snapshot up to the
-- run day, has no window row: its window is unknown. A day counts when any of
-- the three grains has spend on it.
-- window_source names the origin of a row's window: 'converting actions'
-- (the actions of that click day) or 'settings snapshot' (a day without one).
-- It is the last column; the deploy migration adds it to older tables.

BEGIN TRANSACTION;
DELETE FROM `{{ project }}.{{ marts_dataset }}.int_lookback_windows`
WHERE click_date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of;

INSERT INTO `{{ project }}.{{ marts_dataset }}.int_lookback_windows`
WITH
campaign_action_keys AS (
  SELECT DISTINCT
    date AS click_date,
    account_id,
    conversion_action_id,
    conversion_action_resource_name,
    conversion_action_name
  FROM `{{ project }}.{{ marts_dataset }}.int_performance_campaign`
  WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND metric_basis = 'CONVERSION_ACTION'
  UNION DISTINCT
  SELECT DISTINCT
    date,
    account_id,
    SAFE_CAST(REGEXP_EXTRACT(conversion_action, r'/(\d+)$') AS INT64),
    conversion_action,
    conversion_action_name
  FROM {{ raw_latest('lag_campaign', 'window') }}
  WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
),
-- An action seen in the asset-group conversion or lag rows of a day, and in
-- no campaign row of that day, takes its key from those rows: one key per
-- action, named as its lag rows name it (the first name when they differ),
-- else by its settings snapshot below. An action the campaign tables hold
-- keeps the campaign key and its name.
action_keys AS (
  SELECT * FROM campaign_action_keys
  UNION ALL
  SELECT
    g.click_date,
    g.account_id,
    MIN(g.conversion_action_id),
    g.conversion_action_resource_name,
    MIN(g.conversion_action_name)
  FROM (
    SELECT
      date AS click_date,
      account_id,
      SAFE_CAST(REGEXP_EXTRACT(conversion_action, r'/(\d+)$') AS INT64)
        AS conversion_action_id,
      conversion_action AS conversion_action_resource_name,
      CAST(NULL AS STRING) AS conversion_action_name
    FROM {{ raw_latest('conv_asset_group', 'window') }}
    WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    UNION ALL
    SELECT
      date,
      account_id,
      SAFE_CAST(REGEXP_EXTRACT(conversion_action, r'/(\d+)$') AS INT64),
      conversion_action,
      conversion_action_name
    FROM {{ raw_latest('lag_asset_group', 'window') }}
    WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
  ) AS g
  LEFT JOIN campaign_action_keys AS c
    ON c.click_date = g.click_date
    AND c.account_id = g.account_id
    AND c.conversion_action_resource_name IS NOT DISTINCT FROM
      g.conversion_action_resource_name
  WHERE c.click_date IS NULL
  GROUP BY g.click_date, g.account_id, g.conversion_action_resource_name
),
-- During the Google Ads goals migration, campaign-goal-primary actions can
-- contribute to the Conversions metric while the legacy inclusion flag is
-- false. A nonzero family B/C count or value is therefore membership
-- evidence: a late bucket can carry value with a zero count.
primary_action_evidence AS (
  SELECT
    click_date,
    account_id,
    conversion_action_resource_name,
    COUNTIF(COALESCE(conversions, 0) != 0
      OR COALESCE(conversions_value, 0) != 0) > 0 AS has_primary_conversions
  FROM (
    SELECT *
    FROM (
      SELECT
        'campaign' AS grain,
        date AS click_date,
        account_id,
        campaign_id,
        ad_network_type,
        conversion_action_resource_name,
        action_conversions AS conversions,
        action_conversions_value AS conversions_value
      FROM `{{ project }}.{{ marts_dataset }}.int_performance_campaign`
      WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
        AND metric_basis = 'CONVERSION_ACTION'
      UNION ALL
      SELECT
        'campaign',
        date,
        account_id,
        campaign_id,
        ad_network_type,
        conversion_action,
        conversions,
        conversions_value
      FROM {{ raw_latest('lag_campaign', 'window') }}
      WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
      UNION ALL
      SELECT
        'asset_group',
        date,
        account_id,
        campaign_id,
        ad_network_type,
        conversion_action,
        conversions,
        conversions_value
      FROM {{ raw_latest('conv_asset_group', 'window') }}
      WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
      UNION ALL
      SELECT
        'asset_group',
        date,
        account_id,
        campaign_id,
        ad_network_type,
        conversion_action,
        conversions,
        conversions_value
      FROM {{ raw_latest('lag_asset_group', 'window') }}
      WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    )
    -- Asset-group rows are evidence only where the campaign tables hold no
    -- row of the action for that day, campaign and network; where they hold
    -- one, the campaign rows decide, as before.
    QUALIFY grain = 'campaign' OR COUNTIF(grain = 'campaign') OVER (
      PARTITION BY click_date, account_id, campaign_id, ad_network_type,
        conversion_action_resource_name
    ) = 0
  )
  GROUP BY click_date, account_id, conversion_action_resource_name
),
-- One row per action and snapshot date: when two runs wrote the same
-- snapshot date, the row of the latest source run, read by both paths below.
-- An ENABLED action without a window stays, so a day it belongs to has no
-- known window.
entity_actions AS (
  SELECT
    snapshot_date,
    account_id,
    conversion_action_id,
    conversion_action_name,
    status,
    click_through_lookback_window_days,
    include_in_conversions_metric,
    primary_for_goal,
    source_run_id
  FROM (
    SELECT e.*
    FROM `{{ project }}.{{ marts_dataset }}.int_entities_conversion_action` AS e
    WHERE e.snapshot_date <= @as_of
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY e.snapshot_date, e.account_id, e.conversion_action_id
      ORDER BY
        e.source_run_id DESC NULLS LAST,
        e.inferred_removed,
        e.status,
        e.click_through_lookback_window_days DESC NULLS LAST,
        e.conversion_action_name
    ) = 1
  )
  WHERE NOT inferred_removed
    AND (click_through_lookback_window_days IS NOT NULL OR status = 'ENABLED')
),
-- A settings row is loaded at some moment of its UTC snapshot day, the
-- account's day before, of or after it. A row with a window may therefore be
-- in force from the account's day before the previous such row's date (the
-- first row: any earlier day) to the day after the next such row's date (the
-- last row: any later day). A conversion on day click + j has a lag below
-- j + 1 days and is counted under a row only with j at most its window. Each
-- row whose earliest day is no later than click + window thus bounds the
-- counted lags by LEAST(window, next row's date - click + 2); the action's
-- window is the greatest bound.
window_spans AS (
  SELECT
    account_id,
    conversion_action_id,
    click_through_lookback_window_days,
    LAG(snapshot_date) OVER (
      PARTITION BY account_id, conversion_action_id ORDER BY snapshot_date
    ) AS previous_snapshot_date,
    LEAD(snapshot_date) OVER (
      PARTITION BY account_id, conversion_action_id ORDER BY snapshot_date
    ) AS next_snapshot_date
  FROM entity_actions
  WHERE click_through_lookback_window_days IS NOT NULL
),
later_windows AS (
  SELECT
    click_date,
    s.account_id,
    s.conversion_action_id,
    LEAST(90, MAX(LEAST(s.click_through_lookback_window_days,
      IFNULL(DATE_DIFF(s.next_snapshot_date, click_date, DAY) + 2, 90))))
      AS click_through_lookback_window_days
  FROM UNNEST(GENERATE_DATE_ARRAY(
    DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY), @as_of)) AS click_date
  CROSS JOIN window_spans AS s
  WHERE s.previous_snapshot_date IS NULL
    OR DATE_DIFF(s.previous_snapshot_date, click_date, DAY) - 1
      <= s.click_through_lookback_window_days
  GROUP BY click_date, s.account_id, s.conversion_action_id
),
chosen_action AS (
  SELECT
    k.click_date,
    k.account_id,
    COALESCE(k.conversion_action_id, e.conversion_action_id) AS conversion_action_id,
    k.conversion_action_resource_name,
    COALESCE(k.conversion_action_name, e.conversion_action_name) AS conversion_action_name,
    IF(e.click_through_lookback_window_days IS NULL, NULL,
      COALESCE(l.click_through_lookback_window_days,
        e.click_through_lookback_window_days)) AS click_through_lookback_window_days,
    CASE
      WHEN e.snapshot_date IS NULL THEN 'unavailable'
      WHEN e.click_through_lookback_window_days IS NULL THEN 'unavailable'
      WHEN e.snapshot_date <= k.click_date THEN 'observed'
      ELSE 'assumed-current'
    END AS window_provenance,
    e.include_in_conversions_metric,
    COALESCE(p.has_primary_conversions, FALSE) AS has_primary_conversions,
    e.snapshot_date AS source_snapshot_date,
    e.source_run_id
  FROM action_keys AS k
  LEFT JOIN entity_actions AS e
    ON e.account_id = k.account_id
    AND e.conversion_action_id = k.conversion_action_id
  LEFT JOIN later_windows AS l
    ON l.click_date = k.click_date
    AND l.account_id = e.account_id
    AND l.conversion_action_id = e.conversion_action_id
  LEFT JOIN primary_action_evidence AS p
    ON p.click_date = k.click_date
    AND p.account_id = k.account_id
    AND p.conversion_action_resource_name IS NOT DISTINCT FROM
      k.conversion_action_resource_name
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY k.click_date, k.account_id,
      k.conversion_action_resource_name
    ORDER BY
      IF(e.snapshot_date <= k.click_date, 0, 1),
      IF(e.snapshot_date <= k.click_date, e.snapshot_date, NULL) DESC,
      e.snapshot_date ASC,
      k.conversion_action_name
  ) = 1
),
action_windows AS (
  SELECT
    click_date,
    account_id,
    'CONVERSION_ACTION' AS metric_basis,
    conversion_action_id,
    conversion_action_resource_name,
    conversion_action_name,
    click_through_lookback_window_days,
    window_provenance,
    include_in_conversions_metric,
    include_in_conversions_metric OR has_primary_conversions
      AS contributes_to_primary,
    source_snapshot_date,
    source_run_id
  FROM chosen_action
),
aggregate_windows AS (
  SELECT
    click_date,
    account_id,
    'PRIMARY' AS metric_basis,
    CAST(NULL AS INT64) AS conversion_action_id,
    CAST(NULL AS STRING) AS conversion_action_resource_name,
    'Primary conversions' AS conversion_action_name,
    IF(COUNTIF(contributes_to_primary
        AND click_through_lookback_window_days IS NULL) > 0, NULL,
      MAX(IF(contributes_to_primary,
        click_through_lookback_window_days, NULL)))
      AS click_through_lookback_window_days,
    CASE
      WHEN COUNTIF(contributes_to_primary
        AND click_through_lookback_window_days IS NULL) > 0 THEN 'unavailable'
      WHEN COUNTIF(contributes_to_primary
        AND window_provenance = 'assumed-current') > 0 THEN 'assumed-current'
      ELSE 'observed'
    END AS window_provenance,
    CAST(NULL AS BOOL) AS include_in_conversions_metric,
    MIN(IF(contributes_to_primary, source_snapshot_date, NULL))
      AS source_snapshot_date,
    MIN(IF(contributes_to_primary, source_run_id, NULL)) AS source_run_id
  FROM action_windows
  GROUP BY click_date, account_id
  HAVING COUNTIF(contributes_to_primary) > 0
  UNION ALL
  SELECT
    click_date,
    account_id,
    'ALL_CONVERSIONS',
    CAST(NULL AS INT64),
    CAST(NULL AS STRING),
    'All conversions',
    IF(COUNTIF(click_through_lookback_window_days IS NULL) > 0, NULL,
      MAX(click_through_lookback_window_days)),
    CASE
      WHEN COUNTIF(click_through_lookback_window_days IS NULL) > 0
        THEN 'unavailable'
      WHEN COUNTIF(window_provenance = 'assumed-current') > 0
        THEN 'assumed-current'
      ELSE 'observed'
    END,
    CAST(NULL AS BOOL),
    MIN(source_snapshot_date),
    MIN(source_run_id)
  FROM action_windows
  GROUP BY click_date, account_id
),
-- Days without an aggregate window above: every account day of family A, at
-- campaign, asset-group or asset grain. The two finer grains are read from
-- their raw loads, which hold one row per performance NETWORK row.
volume_days AS (
  SELECT DISTINCT date AS click_date, account_id
  FROM `{{ project }}.{{ marts_dataset }}.int_performance_campaign`
  WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND metric_basis = 'NETWORK'
  UNION DISTINCT
  SELECT DISTINCT date, account_id
  FROM {{ raw_latest('volume_asset_group', 'window') }}
  WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
  UNION DISTINCT
  SELECT DISTINCT date, account_id
  FROM {{ raw_latest('volume_asset', 'window') }}
  WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
),
-- The click date's settings snapshot: the latest one on or before the click
-- date, else the first one, as for a single action above. Every snapshot row
-- counts here, removal rows included, so a snapshot that removes every action
-- is still the click date's snapshot: its ENABLED actions are none, and the
-- day gets no window from an older snapshot.
snapshot_dates AS (
  SELECT DISTINCT account_id, snapshot_date
  FROM `{{ project }}.{{ marts_dataset }}.int_entities_conversion_action`
  WHERE snapshot_date <= @as_of
),
day_snapshots AS (
  SELECT
    v.click_date,
    v.account_id,
    s.snapshot_date
  FROM volume_days AS v
  INNER JOIN snapshot_dates AS s
    ON s.account_id = v.account_id
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY v.click_date, v.account_id
    ORDER BY
      IF(s.snapshot_date <= v.click_date, 0, 1),
      IF(s.snapshot_date <= v.click_date, s.snapshot_date, NULL) DESC,
      s.snapshot_date ASC
  ) = 1
),
-- Primary count or value seen for an action anywhere in the rebuilt window.
-- It stays part of the set because custom conversion goals ignore
-- primary_for_goal.
seen_primary_actions AS (
  SELECT DISTINCT
    account_id,
    SAFE_CAST(REGEXP_EXTRACT(conversion_action_resource_name, r'/(\d+)$') AS INT64)
      AS conversion_action_id
  FROM primary_action_evidence
  WHERE has_primary_conversions
),
snapshot_actions AS (
  SELECT
    d.click_date,
    d.account_id,
    d.snapshot_date,
    IF(e.click_through_lookback_window_days IS NULL, NULL,
      COALESCE(l.click_through_lookback_window_days,
        e.click_through_lookback_window_days)) AS click_through_lookback_window_days,
    e.source_run_id,
    COALESCE(e.include_in_conversions_metric, FALSE)
      OR COALESCE(e.primary_for_goal, FALSE)
      OR p.conversion_action_id IS NOT NULL AS is_primary
  FROM day_snapshots AS d
  INNER JOIN entity_actions AS e
    ON e.account_id = d.account_id
    AND e.snapshot_date = d.snapshot_date
  LEFT JOIN later_windows AS l
    ON l.click_date = d.click_date
    AND l.account_id = e.account_id
    AND l.conversion_action_id = e.conversion_action_id
  LEFT JOIN seen_primary_actions AS p
    ON p.account_id = e.account_id
    AND p.conversion_action_id = e.conversion_action_id
  WHERE e.status = 'ENABLED'
),
-- As for converting actions above: an ENABLED action of the basis without a
-- window leaves the basis window of the day unknown.
snapshot_windows AS (
  SELECT
    click_date,
    account_id,
    'PRIMARY' AS metric_basis,
    CAST(NULL AS INT64) AS conversion_action_id,
    CAST(NULL AS STRING) AS conversion_action_resource_name,
    'Primary conversions' AS conversion_action_name,
    IF(COUNTIF(is_primary AND click_through_lookback_window_days IS NULL) > 0,
      NULL, MAX(IF(is_primary, click_through_lookback_window_days, NULL)))
      AS click_through_lookback_window_days,
    CASE
      WHEN COUNTIF(is_primary
        AND click_through_lookback_window_days IS NULL) > 0 THEN 'unavailable'
      WHEN ANY_VALUE(snapshot_date) <= click_date THEN 'observed'
      ELSE 'assumed-current'
    END AS window_provenance,
    CAST(NULL AS BOOL) AS include_in_conversions_metric,
    ANY_VALUE(snapshot_date) AS source_snapshot_date,
    MIN(IF(is_primary, source_run_id, NULL)) AS source_run_id
  FROM snapshot_actions
  GROUP BY click_date, account_id
  HAVING COUNTIF(is_primary) > 0
  UNION ALL
  SELECT
    click_date,
    account_id,
    'ALL_CONVERSIONS',
    CAST(NULL AS INT64),
    CAST(NULL AS STRING),
    'All conversions',
    IF(COUNTIF(click_through_lookback_window_days IS NULL) > 0, NULL,
      MAX(click_through_lookback_window_days)),
    CASE
      WHEN COUNTIF(click_through_lookback_window_days IS NULL) > 0
        THEN 'unavailable'
      WHEN ANY_VALUE(snapshot_date) <= click_date THEN 'observed'
      ELSE 'assumed-current'
    END,
    CAST(NULL AS BOOL),
    ANY_VALUE(snapshot_date),
    MIN(source_run_id)
  FROM snapshot_actions
  GROUP BY click_date, account_id
),
-- A day with an aggregate window from its actions keeps it unchanged.
fallback_windows AS (
  SELECT s.*
  FROM snapshot_windows AS s
  LEFT JOIN aggregate_windows AS a
    ON a.click_date = s.click_date
    AND a.account_id = s.account_id
    AND a.metric_basis = s.metric_basis
  WHERE a.click_date IS NULL
)
SELECT
  click_date,
  account_id,
  metric_basis,
  conversion_action_id,
  conversion_action_resource_name,
  conversion_action_name,
  click_through_lookback_window_days,
  window_provenance,
  include_in_conversions_metric,
  source_snapshot_date,
  source_run_id,
  @run_id AS built_by_run_id,
  'converting actions' AS window_source
FROM action_windows
UNION ALL
SELECT
  click_date,
  account_id,
  metric_basis,
  conversion_action_id,
  conversion_action_resource_name,
  conversion_action_name,
  click_through_lookback_window_days,
  window_provenance,
  include_in_conversions_metric,
  source_snapshot_date,
  source_run_id,
  @run_id,
  'converting actions'
FROM aggregate_windows
UNION ALL
SELECT
  click_date,
  account_id,
  metric_basis,
  conversion_action_id,
  conversion_action_resource_name,
  conversion_action_name,
  click_through_lookback_window_days,
  window_provenance,
  include_in_conversions_metric,
  source_snapshot_date,
  source_run_id,
  @run_id,
  'settings snapshot'
FROM fallback_windows;
COMMIT TRANSACTION;
