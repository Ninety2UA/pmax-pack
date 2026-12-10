-- Resolve snapshot-derived asset cells from the latest successful observation
-- run for every account and observed date. The winning-run CTEs intentionally
-- mirror observe.selected_observations_sql, the canonical selection contract.
-- A spending asset key keeps its aggregate cells on a day without a window
-- row: the stored readings resolve as usual and only the window is unknown.
-- A window taken from the settings snapshot (a day without converting
-- actions) likewise adds spending asset keys only. An account without a
-- successful observation in the window keeps its keys on the rungs whose
-- reading was due by the run day; those cells are unavailable, since no
-- reading exists to measure or carry. Every rung is due by the run day, also
-- when the observations stopped before it: a rung whose reading falls after
-- the latest successful observation is kept with its cost and resolves
-- unavailable, reason 'no observation yet'.
BEGIN TRANSACTION;
DELETE FROM `{{ project }}.{{ marts_dataset }}.int_observation_cells`
WHERE click_date BETWEEN
  DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of;

INSERT INTO `{{ project }}.{{ marts_dataset }}.int_observation_cells` (
  click_date,
  account_id,
  grain,
  campaign_id,
  asset_group_id,
  asset_id,
  field_type,
  ad_network_type,
  metric_basis,
  conversion_action_id,
  conversion_action_resource_name,
  conversion_action_name,
  cohort_day,
  is_window_rung,
  cohort_label,
  window_days,
  window_provenance,
  cohorted_conversions,
  cohorted_value,
  unknown_lag_conversions,
  unknown_lag_value,
  provenance,
  unavailable_reason,
  maturity,
  observed_through,
  source_refresh_date,
  source_run_id,
  built_by_run_id,
  cohort_counting
)
WITH
observe_success AS (
  SELECT DISTINCT
    run_id,
    account_id
  FROM `{{ project }}.{{ ops_dataset }}.stages`
  WHERE stage = 'observe'
    AND status = 'SUCCESS'
    AND event_ts >= TIMESTAMP(DATE_SUB(@as_of, INTERVAL 37 MONTH))
),
winning_runs AS (
  SELECT
    o.account_id,
    o.observed_date,
    MAX(o.run_id) AS run_id
  FROM `{{ project }}.{{ raw_dataset }}.raw_observations` AS o
  INNER JOIN observe_success AS s
    ON s.run_id = o.run_id
    AND (s.account_id IS NULL OR s.account_id = o.account_id)
  WHERE o.observed_date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY)
      AND DATE_ADD(@as_of, INTERVAL 1 DAY)
    AND o.click_date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
  GROUP BY o.account_id, o.observed_date
),
selected AS (
  SELECT
    o.run_id,
    o.observed_date,
    o.account_id,
    o.click_date,
    o.grain,
    o.campaign_id,
    o.asset_group_id,
    o.asset_id,
    o.field_type,
    o.ad_network_type,
    o.metric_basis,
    o.conversion_action,
    o.conversion_action_name,
    o.conversions,
    o.conversions_value
  FROM `{{ project }}.{{ raw_dataset }}.raw_observations` AS o
  INNER JOIN winning_runs AS w
    ON o.account_id = w.account_id
    AND o.observed_date = w.observed_date
    AND o.run_id = w.run_id
  WHERE o.observed_date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY)
      AND DATE_ADD(@as_of, INTERVAL 1 DAY)
    AND o.click_date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
),
account_observation_bounds AS (
  -- Account-global bound, deliberately independent of the clicks that were
  -- observed: a deep-backfill partition before the account's first
  -- observation must still classify its cells against the account's real
  -- observation reach. The observed date is account-local and the run day is
  -- UTC, so an account ahead of UTC files its reading one day after @as_of;
  -- later observations are excluded for deterministic rebuilds. The lower
  -- bound only prunes: every target date compared with this bound is at
  -- least one day after the window start. A rung is due by the run day, or
  -- by this bound when it is one day later. A cell whose reading falls after
  -- this bound is never measured or carried. An account without a reading in
  -- the window has no bound here.
  SELECT
    o.account_id,
    MAX(o.observed_date) AS latest_selected_observation_date
  FROM `{{ project }}.{{ raw_dataset }}.raw_observations` AS o
  INNER JOIN observe_success AS s
    ON s.run_id = o.run_id
    AND (s.account_id IS NULL OR s.account_id = o.account_id)
  WHERE o.observed_date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY)
      AND DATE_ADD(@as_of, INTERVAL 1 DAY)
  GROUP BY o.account_id
),
-- One zone per account and day. Both performance tables take it from the same
-- customer snapshot; a day one table lacks takes it from the other. The asset
-- table is read first, then the asset-group table, then the smallest name, so
-- a key never carries two zones.
account_timezones AS (
  SELECT click_date, account_id, time_zone
  FROM (
    SELECT date AS click_date, account_id, time_zone, 1 AS source_order
    FROM `{{ project }}.{{ marts_dataset }}.int_performance_asset`
    WHERE date BETWEEN
        DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
      AND time_zone IS NOT NULL
    UNION ALL
    SELECT date, account_id, time_zone, 2
    FROM `{{ project }}.{{ marts_dataset }}.int_performance_asset_group`
    WHERE date BETWEEN
        DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
      AND time_zone IS NOT NULL
  )
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY click_date, account_id
    ORDER BY source_order, time_zone
  ) = 1
),
performance_keys AS (
  SELECT DISTINCT
    date AS click_date, account_id, 'asset' AS grain, campaign_id,
    asset_group_id, asset_id, field_type, ad_network_type,
    'PRIMARY' AS metric_basis, CAST(NULL AS INT64) AS conversion_action_id,
    CAST(NULL AS STRING) AS conversion_action_resource_name,
    'Primary conversions' AS conversion_action_name
  FROM `{{ project }}.{{ marts_dataset }}.int_performance_asset`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND metric_basis = 'NETWORK'
  UNION DISTINCT
  SELECT DISTINCT
    date, account_id, 'asset', campaign_id, asset_group_id, asset_id,
    field_type, ad_network_type, 'ALL_CONVERSIONS', CAST(NULL AS INT64),
    CAST(NULL AS STRING), 'All conversions'
  FROM `{{ project }}.{{ marts_dataset }}.int_performance_asset`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND metric_basis = 'NETWORK'
  UNION DISTINCT
  SELECT DISTINCT
    date, account_id, 'asset', campaign_id, asset_group_id, asset_id,
    field_type, ad_network_type, 'CONVERSION_ACTION', conversion_action_id,
    conversion_action_resource_name, conversion_action_name
  FROM `{{ project }}.{{ marts_dataset }}.int_performance_asset`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND metric_basis = 'CONVERSION_ACTION'
  UNION DISTINCT
  SELECT DISTINCT
    date, account_id, 'asset_group', campaign_id, asset_group_id,
    CAST(NULL AS INT64), CAST(NULL AS STRING), ad_network_type,
    'PRIMARY', CAST(NULL AS INT64), CAST(NULL AS STRING),
    'Primary conversions'
  FROM `{{ project }}.{{ marts_dataset }}.int_performance_asset_group`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND metric_basis = 'NETWORK'
  UNION DISTINCT
  SELECT DISTINCT
    date, account_id, 'asset_group', campaign_id, asset_group_id,
    CAST(NULL AS INT64), CAST(NULL AS STRING), ad_network_type,
    'ALL_CONVERSIONS', CAST(NULL AS INT64), CAST(NULL AS STRING),
    'All conversions'
  FROM `{{ project }}.{{ marts_dataset }}.int_performance_asset_group`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND metric_basis = 'NETWORK'
  UNION DISTINCT
  SELECT DISTINCT
    date, account_id, 'asset_group', campaign_id, asset_group_id,
    CAST(NULL AS INT64), CAST(NULL AS STRING), ad_network_type,
    'CONVERSION_ACTION', conversion_action_id,
    conversion_action_resource_name, conversion_action_name
  FROM `{{ project }}.{{ marts_dataset }}.int_performance_asset_group`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND metric_basis = 'CONVERSION_ACTION'
),
observation_keys AS (
  SELECT DISTINCT
    click_date,
    account_id,
    grain,
    campaign_id,
    asset_group_id,
    asset_id,
    field_type,
    ad_network_type,
    metric_basis,
    SAFE_CAST(REGEXP_EXTRACT(conversion_action, r'/(\d+)$') AS INT64)
      AS conversion_action_id,
    conversion_action AS conversion_action_resource_name,
    CASE metric_basis
      WHEN 'PRIMARY' THEN 'Primary conversions'
      WHEN 'ALL_CONVERSIONS' THEN 'All conversions'
      ELSE conversion_action_name
    END AS conversion_action_name
  FROM selected AS o
  WHERE click_date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND grain IN ('asset', 'asset_group')
),
keys AS (
  SELECT k.*, t.time_zone
  FROM (
    SELECT * FROM performance_keys
    UNION DISTINCT
    SELECT * FROM observation_keys
  ) AS k
  LEFT JOIN account_timezones AS t
    ON t.click_date = k.click_date
    AND t.account_id = k.account_id
),
asset_spend AS (
  SELECT
    date AS click_date, account_id, campaign_id, asset_group_id, asset_id,
    field_type, ad_network_type
  FROM `{{ project }}.{{ marts_dataset }}.int_performance_asset`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND metric_basis = 'NETWORK'
  GROUP BY date, account_id, campaign_id, asset_group_id, asset_id,
    field_type, ad_network_type
  HAVING SUM(network_cost) > 0
),
asset_group_spend AS (
  SELECT
    date AS click_date, account_id, campaign_id, asset_group_id, ad_network_type
  FROM `{{ project }}.{{ marts_dataset }}.int_performance_asset_group`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND metric_basis = 'NETWORK'
  GROUP BY date, account_id, campaign_id, asset_group_id, ad_network_type
  HAVING SUM(network_cost) > 0
),
windows AS (
  SELECT
    click_date,
    account_id,
    metric_basis,
    conversion_action_resource_name,
    conversion_action_name,
    LEAST(click_through_lookback_window_days, {{ reporting_window_days }})
      AS click_through_lookback_window_days,
    IF(click_through_lookback_window_days >= {{ reporting_window_days }},
      'capped by reporting window', window_provenance) AS window_provenance,
    window_source = 'settings snapshot' AS from_settings
  FROM `{{ project }}.{{ marts_dataset }}.int_lookback_windows`
  WHERE click_date BETWEEN
    DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
),
-- Keys with a window from converting actions stay as they were. A spending
-- asset or asset-group key on PRIMARY or ALL_CONVERSIONS is kept with a
-- settings window or with none; other keys without such a window are not
-- materialized. The asset-group cells feed the observation reconciliation.
-- An action key takes its name from the lookback row of its click day, so a
-- renamed action keeps one name in every cell of that day.
kept_keys AS (
  SELECT DISTINCT
    k.* REPLACE (
      IF(k.metric_basis = 'CONVERSION_ACTION',
        COALESCE(w.conversion_action_name, k.conversion_action_name),
        k.conversion_action_name) AS conversion_action_name
    )
  FROM keys AS k
  LEFT JOIN windows AS w
    ON w.click_date = k.click_date
    AND w.account_id = k.account_id
    AND w.metric_basis = k.metric_basis
    AND w.conversion_action_resource_name IS NOT DISTINCT FROM
      k.conversion_action_resource_name
  LEFT JOIN asset_spend AS s
    ON k.grain = 'asset'
    AND s.click_date = k.click_date
    AND s.account_id = k.account_id
    AND s.campaign_id = k.campaign_id
    AND s.asset_group_id IS NOT DISTINCT FROM k.asset_group_id
    AND s.asset_id IS NOT DISTINCT FROM k.asset_id
    AND s.field_type IS NOT DISTINCT FROM k.field_type
    AND s.ad_network_type IS NOT DISTINCT FROM k.ad_network_type
  LEFT JOIN asset_group_spend AS g
    ON k.grain = 'asset_group'
    AND g.click_date = k.click_date
    AND g.account_id = k.account_id
    AND g.campaign_id = k.campaign_id
    AND g.asset_group_id IS NOT DISTINCT FROM k.asset_group_id
    AND g.ad_network_type IS NOT DISTINCT FROM k.ad_network_type
  WHERE k.click_date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND (
      (w.click_date IS NOT NULL AND NOT COALESCE(w.from_settings, FALSE))
      OR ((s.click_date IS NOT NULL OR g.click_date IS NOT NULL)
        AND k.metric_basis IN ('PRIMARY', 'ALL_CONVERSIONS')))
),
configured_days AS (
{% for day in cohort_days %}
  SELECT {{ day }} AS cohort_day{% if not loop.last %} UNION ALL{% endif %}
{% endfor %}
),
ladder AS (
  SELECT
    k.*,
    d.cohort_day,
    COALESCE(d.cohort_day = w.click_through_lookback_window_days, FALSE)
      AS is_window_rung,
    w.click_through_lookback_window_days AS window_days,
    COALESCE(w.window_provenance, 'unavailable') AS window_provenance,
    DATE_ADD(k.click_date, INTERVAL (d.cohort_day + 1) DAY) AS target_date,
    b.latest_selected_observation_date
  FROM kept_keys AS k
  LEFT JOIN windows AS w
    ON w.click_date = k.click_date
    AND w.account_id = k.account_id
    AND w.metric_basis = k.metric_basis
    AND w.conversion_action_resource_name IS NOT DISTINCT FROM
      k.conversion_action_resource_name
  LEFT JOIN account_observation_bounds AS b
    ON b.account_id = k.account_id
  CROSS JOIN configured_days AS d
  WHERE d.cohort_day <= COALESCE(w.click_through_lookback_window_days,
      {{ reporting_window_days }})
    -- A capped rung remains visible once the last accessible morning arrives.
    AND DATE_ADD(k.click_date,
      INTERVAL LEAST(d.cohort_day + 1, {{ reporting_window_days }}) DAY)
      <= GREATEST(COALESCE(b.latest_selected_observation_date, @as_of), @as_of)
  -- The final-window row exists only where the window is known.
  UNION DISTINCT
  SELECT
    k.*,
    w.click_through_lookback_window_days,
    TRUE,
    w.click_through_lookback_window_days,
    w.window_provenance,
    DATE_ADD(k.click_date,
      INTERVAL (w.click_through_lookback_window_days + 1) DAY),
    b.latest_selected_observation_date
  FROM kept_keys AS k
  INNER JOIN windows AS w
    ON w.click_date = k.click_date
    AND w.account_id = k.account_id
    AND w.metric_basis = k.metric_basis
    AND w.conversion_action_resource_name IS NOT DISTINCT FROM
      k.conversion_action_resource_name
  LEFT JOIN account_observation_bounds AS b
    ON b.account_id = k.account_id
  WHERE w.click_date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND w.click_through_lookback_window_days IS NOT NULL
    AND DATE_ADD(k.click_date,
      INTERVAL LEAST(w.click_through_lookback_window_days + 1,
        {{ reporting_window_days }}) DAY)
    <= GREATEST(COALESCE(b.latest_selected_observation_date, @as_of), @as_of)
),
first_snapshots AS (
  SELECT
    f.account_id,
    MIN(f.first_snapshot_date) AS first_snapshot_date
  FROM `{{ project }}.{{ ops_dataset }}.first_snapshot` AS f
  -- The proving success row is looked up near the marker's own set_at, as
  -- the ledger reader does, not inside the rolling window above, so a marker
  -- keeps its proof however old it gets. A success row without an account id
  -- is the run-level row, written once every account of the run succeeded;
  -- it proves the marker as it proves the run's observations above.
  INNER JOIN `{{ project }}.{{ ops_dataset }}.stages` AS s
    ON s.run_id = f.run_id
    AND (s.account_id IS NULL OR s.account_id = f.account_id)
    AND s.event_ts BETWEEN TIMESTAMP_SUB(f.set_at, INTERVAL 1 DAY)
      AND TIMESTAMP_ADD(f.set_at, INTERVAL 2 DAY)
  -- A marker dated after the reach of the ladder above was not there for this
  -- run day: a rebuild as of an earlier day treats it as unknown.
  LEFT JOIN account_observation_bounds AS b
    ON b.account_id = f.account_id
  WHERE s.stage = 'observe'
    AND s.status = 'SUCCESS'
    AND f.first_snapshot_date
      <= GREATEST(COALESCE(b.latest_selected_observation_date, @as_of), @as_of)
  GROUP BY f.account_id
),
ranked AS (
  SELECT
    l.*,
    f.first_snapshot_date,
    o.observed_date,
    o.conversions,
    o.conversions_value,
    o.run_id AS source_run_id
  FROM ladder AS l
  LEFT JOIN first_snapshots AS f
    ON f.account_id = l.account_id
  LEFT JOIN selected AS o
    ON o.click_date = l.click_date
    AND o.account_id = l.account_id
    AND o.grain = l.grain
    AND o.campaign_id = l.campaign_id
    AND o.asset_group_id IS NOT DISTINCT FROM l.asset_group_id
    AND o.asset_id IS NOT DISTINCT FROM l.asset_id
    AND o.field_type IS NOT DISTINCT FROM l.field_type
    AND o.ad_network_type IS NOT DISTINCT FROM l.ad_network_type
    AND o.metric_basis = l.metric_basis
    AND o.conversion_action IS NOT DISTINCT FROM
      l.conversion_action_resource_name
    AND o.observed_date <= l.target_date
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY l.click_date, l.account_id, l.grain, l.campaign_id,
      l.asset_group_id, l.asset_id, l.field_type, l.ad_network_type,
      l.metric_basis, l.conversion_action_resource_name, l.cohort_day
    ORDER BY o.observed_date DESC, o.run_id DESC
  ) = 1
),
resolved AS (
  SELECT
    r.*,
    CASE
      WHEN r.target_date > DATE_ADD(r.click_date,
        INTERVAL {{ reporting_window_days }} DAY) THEN 'unavailable'
      WHEN r.grain = 'asset' AND r.cohort_day = 0
        AND r.first_snapshot_date IS NULL THEN 'unavailable'
      WHEN r.target_date < r.first_snapshot_date THEN 'unavailable'
      WHEN r.target_date > r.latest_selected_observation_date THEN 'unavailable'
      -- The reading that would supply the number holds none: no older
      -- reading stands in. A seed read after its day, or a reading more than
      -- five days old, supplies no number in any case and keeps its reason.
      WHEN r.observed_date IS NOT NULL
        AND (r.conversions IS NULL OR r.conversions_value IS NULL)
        AND (r.observed_date = r.target_date
          OR (r.observed_date IS DISTINCT FROM r.first_snapshot_date
            AND DATE_DIFF(r.target_date, r.observed_date, DAY) BETWEEN 1 AND 5))
        THEN 'unavailable'
      WHEN r.observed_date = r.target_date THEN 'measured'
      WHEN r.observed_date = r.first_snapshot_date THEN 'unavailable'
      WHEN DATE_DIFF(r.target_date, r.observed_date, DAY) BETWEEN 1 AND 5
        THEN 'carried'
      ELSE 'unavailable'
    END AS resolved_provenance,
    CASE
      WHEN r.target_date > DATE_ADD(r.click_date,
        INTERVAL {{ reporting_window_days }} DAY) THEN 'capped by reporting window'
      WHEN r.grain = 'asset' AND r.cohort_day = 0
        AND r.first_snapshot_date IS NULL THEN 'first snapshot unknown'
      WHEN r.target_date < r.first_snapshot_date THEN 'before first snapshot'
      WHEN r.target_date > r.latest_selected_observation_date
        THEN 'no observation yet'
      WHEN r.observed_date IS NOT NULL
        AND (r.conversions IS NULL OR r.conversions_value IS NULL)
        AND (r.observed_date = r.target_date
          OR (r.observed_date IS DISTINCT FROM r.first_snapshot_date
            AND DATE_DIFF(r.target_date, r.observed_date, DAY) BETWEEN 1 AND 5))
        THEN 'observation without a number'
      WHEN r.observed_date = r.target_date THEN NULL
      WHEN r.observed_date = r.first_snapshot_date THEN 'seed only'
      WHEN DATE_DIFF(r.target_date, r.observed_date, DAY) BETWEEN 1 AND 5
        THEN NULL
      ELSE 'gap exceeded'
    END AS resolved_reason
  FROM ranked AS r
)
SELECT
  click_date,
  account_id,
  grain,
  campaign_id,
  asset_group_id,
  asset_id,
  field_type,
  ad_network_type,
  metric_basis,
  conversion_action_id,
  conversion_action_resource_name,
  conversion_action_name,
  cohort_day,
  is_window_rung,
  CONCAT('D', CAST(cohort_day AS STRING), IF(is_window_rung, ' window', ''))
    AS cohort_label,
  window_days,
  window_provenance,
  IF(resolved_provenance IN ('measured', 'carried'), conversions, NULL)
    AS cohorted_conversions,
  IF(resolved_provenance IN ('measured', 'carried'), conversions_value, NULL)
    AS cohorted_value,
  CAST(NULL AS FLOAT64) AS unknown_lag_conversions,
  CAST(NULL AS FLOAT64) AS unknown_lag_value,
  resolved_provenance AS provenance,
  resolved_reason AS unavailable_reason,
  IF(resolved_provenance = 'unavailable', NULL,
    IF(latest_selected_observation_date >= target_date,
      'complete', 'immature')) AS maturity,
  TIMESTAMP(observed_date, COALESCE(time_zone, 'UTC')) AS observed_through,
  observed_date AS source_refresh_date,
  source_run_id,
  @run_id AS built_by_run_id,
  'arp_calendar' AS cohort_counting
FROM resolved
-- Keep unavailable reconciliation cells for pre-snapshot Google history.
WHERE cohort_day != 0
  OR grain = 'asset_group'
  OR first_snapshot_date IS NULL
  OR target_date >= first_snapshot_date;
COMMIT TRANSACTION;
