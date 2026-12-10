{% macro tol(ref, rel=none) -%}
GREATEST({{ tolerances.cohort_abs_floor }}, {{ tolerances.cohort_rel_tol if rel is none else rel }} * ABS({{ ref }}))
{%- endmacro -%}
-- Cohort marts against performance marts over the published click days, in
-- this order: key presence (every spending key has PRIMARY and
-- ALL_CONVERSIONS rows, no cohort key lacks a performance row), click-day
-- cost, then the window-rung totals. The two sides of the totals are different
-- Google reports (lag against volume), whose fractional counts differ by a
-- fraction of a percent, so they take the campaign reconciliation fraction as
-- relative tolerance; capped cells and cost come from one source each. A key
-- without a known window has no final rung, so each of its rungs is checked
-- against the source buckets that rung sums.
WITH
performance AS (
  SELECT
    'campaign' AS grain,
    date AS click_date,
    account_id,
    campaign_id,
    CAST(NULL AS INT64) AS asset_group_id,
    ad_network_type,
    'PRIMARY' AS metric_basis,
    CAST(NULL AS STRING) AS conversion_action_resource_name,
    SUM(network_conversions) AS conversions,
    SUM(network_conversions_value) AS conversions_value
  FROM `{{ project }}.{{ marts_dataset }}.mart_performance_campaign`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
    AND metric_basis = 'NETWORK'
  GROUP BY date, account_id, campaign_id, ad_network_type
  UNION ALL
  SELECT 'campaign', date, account_id, campaign_id, CAST(NULL AS INT64),
    ad_network_type, 'ALL_CONVERSIONS', CAST(NULL AS STRING),
    SUM(network_all_conversions), SUM(network_all_conversions_value)
  FROM `{{ project }}.{{ marts_dataset }}.mart_performance_campaign`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
    AND metric_basis = 'NETWORK'
  GROUP BY date, account_id, campaign_id, ad_network_type
  UNION ALL
  SELECT 'campaign', date, account_id, campaign_id, CAST(NULL AS INT64),
    ad_network_type, 'CONVERSION_ACTION', conversion_action_resource_name,
    SUM(action_conversions), SUM(action_conversions_value)
  FROM `{{ project }}.{{ marts_dataset }}.mart_performance_campaign`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
    AND metric_basis = 'CONVERSION_ACTION'
  GROUP BY date, account_id, campaign_id, ad_network_type,
    conversion_action_resource_name
  UNION ALL
  SELECT 'asset_group', date, account_id, campaign_id, asset_group_id,
    ad_network_type, 'PRIMARY', CAST(NULL AS STRING),
    SUM(network_conversions), SUM(network_conversions_value)
  FROM `{{ project }}.{{ marts_dataset }}.mart_performance_asset_group`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
    AND metric_basis = 'NETWORK'
  GROUP BY date, account_id, campaign_id, asset_group_id, ad_network_type
  UNION ALL
  SELECT 'asset_group', date, account_id, campaign_id, asset_group_id,
    ad_network_type, 'ALL_CONVERSIONS', CAST(NULL AS STRING),
    SUM(network_all_conversions), SUM(network_all_conversions_value)
  FROM `{{ project }}.{{ marts_dataset }}.mart_performance_asset_group`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
    AND metric_basis = 'NETWORK'
  GROUP BY date, account_id, campaign_id, asset_group_id, ad_network_type
  UNION ALL
  SELECT 'asset_group', date, account_id, campaign_id, asset_group_id,
    ad_network_type, 'CONVERSION_ACTION', conversion_action_resource_name,
    SUM(action_conversions), SUM(action_conversions_value)
  FROM `{{ project }}.{{ marts_dataset }}.mart_performance_asset_group`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
    AND metric_basis = 'CONVERSION_ACTION'
  GROUP BY date, account_id, campaign_id, asset_group_id, ad_network_type,
    conversion_action_resource_name
),
performance_cost AS (
  SELECT
    'campaign' AS grain, date AS click_date, account_id, campaign_id,
    CAST(NULL AS INT64) AS asset_group_id, ad_network_type,
    SUM(network_cost) AS cost
  FROM `{{ project }}.{{ marts_dataset }}.mart_performance_campaign`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
    AND metric_basis = 'NETWORK'
  GROUP BY date, account_id, campaign_id, ad_network_type
  UNION ALL
  SELECT
    'asset_group', date, account_id, campaign_id, asset_group_id,
    ad_network_type, SUM(network_cost)
  FROM `{{ project }}.{{ marts_dataset }}.mart_performance_asset_group`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
    AND metric_basis = 'NETWORK'
  GROUP BY date, account_id, campaign_id, asset_group_id, ad_network_type
),
-- Derive capped expectations from source buckets, independently of cohort prefixes.
source_buckets AS (
  SELECT
    'campaign' AS grain,
    date AS click_date,
    account_id,
    campaign_id,
    CAST(NULL AS INT64) AS asset_group_id,
    ad_network_type,
    conversion_action AS conversion_action_resource_name,
    conversion_lag_bucket,
    conversions,
    conversions_value,
    all_conversions,
    all_conversions_value
  FROM {{ raw_latest('lag_campaign', 'window') }}
  WHERE date BETWEEN
    DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
    AND DATE_SUB(@as_of, INTERVAL 1 DAY)
  UNION ALL
  SELECT
    'asset_group' AS grain,
    date AS click_date,
    account_id,
    campaign_id,
    asset_group_id AS asset_group_id,
    ad_network_type,
    conversion_action AS conversion_action_resource_name,
    conversion_lag_bucket,
    conversions,
    conversions_value,
    all_conversions,
    all_conversions_value
  FROM {{ raw_latest('lag_asset_group', 'window') }}
  WHERE date BETWEEN
    DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
    AND DATE_SUB(@as_of, INTERVAL 1 DAY)
),
-- A nonzero action count or value is PRIMARY membership evidence, read as
-- int_lag_prefix reads it: asset-group rows count only where the campaign
-- tables hold no row of the action for that day, campaign and network; where
-- they hold one, the campaign rows decide.
primary_evidence AS (
  SELECT DISTINCT
    click_date,
    account_id,
    conversion_action_resource_name
  FROM (
    SELECT *
    FROM (
      SELECT
        grain,
        click_date,
        account_id,
        campaign_id,
        ad_network_type,
        conversion_action_resource_name,
        conversions,
        conversions_value
      FROM performance
      WHERE metric_basis = 'CONVERSION_ACTION'
      UNION ALL
      SELECT
        grain,
        click_date,
        account_id,
        campaign_id,
        ad_network_type,
        conversion_action_resource_name,
        conversions,
        conversions_value
      FROM source_buckets
    )
    QUALIFY grain = 'campaign' OR COUNTIF(grain = 'campaign') OVER (
      PARTITION BY click_date, account_id, campaign_id, ad_network_type,
        conversion_action_resource_name
    ) = 0
  )
  WHERE COALESCE(conversions, 0) != 0
    OR COALESCE(conversions_value, 0) != 0
),
action_windows AS (
  SELECT
    click_date,
    account_id,
    conversion_action_resource_name,
    click_through_lookback_window_days,
    include_in_conversions_metric
  FROM `{{ project }}.{{ marts_dataset }}.int_lookback_windows`
  WHERE click_date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
    AND metric_basis = 'CONVERSION_ACTION'
),
classified_buckets AS (
  SELECT
    b.grain,
    b.click_date,
    b.account_id,
    b.campaign_id,
    b.asset_group_id,
    b.ad_network_type,
    b.conversion_action_resource_name,
    b.conversions,
    b.conversions_value,
    b.all_conversions,
    b.all_conversions_value,
    w.click_through_lookback_window_days AS action_window_days,
    COALESCE(w.include_in_conversions_metric, FALSE)
      OR p.account_id IS NOT NULL AS contributes_to_primary,
    CASE b.conversion_lag_bucket
      WHEN 'LESS_THAN_ONE_DAY' THEN 1
      WHEN 'ONE_TO_TWO_DAYS' THEN 2
      WHEN 'TWO_TO_THREE_DAYS' THEN 3
      WHEN 'THREE_TO_FOUR_DAYS' THEN 4
      WHEN 'FOUR_TO_FIVE_DAYS' THEN 5
      WHEN 'FIVE_TO_SIX_DAYS' THEN 6
      WHEN 'SIX_TO_SEVEN_DAYS' THEN 7
      WHEN 'SEVEN_TO_EIGHT_DAYS' THEN 8
      WHEN 'EIGHT_TO_NINE_DAYS' THEN 9
      WHEN 'NINE_TO_TEN_DAYS' THEN 10
      WHEN 'TEN_TO_ELEVEN_DAYS' THEN 11
      WHEN 'ELEVEN_TO_TWELVE_DAYS' THEN 12
      WHEN 'TWELVE_TO_THIRTEEN_DAYS' THEN 13
      WHEN 'THIRTEEN_TO_FOURTEEN_DAYS' THEN 14
      WHEN 'FOURTEEN_TO_TWENTY_ONE_DAYS' THEN 21
      WHEN 'TWENTY_ONE_TO_THIRTY_DAYS' THEN 30
      WHEN 'THIRTY_TO_FORTY_FIVE_DAYS' THEN 45
      WHEN 'FORTY_FIVE_TO_SIXTY_DAYS' THEN 60
      WHEN 'SIXTY_TO_NINETY_DAYS' THEN 90
      ELSE NULL
    END AS bucket_upper_day,
    CASE b.conversion_lag_bucket
      WHEN 'LESS_THAN_ONE_DAY' THEN 0
      WHEN 'ONE_TO_TWO_DAYS' THEN 1
      WHEN 'TWO_TO_THREE_DAYS' THEN 2
      WHEN 'THREE_TO_FOUR_DAYS' THEN 3
      WHEN 'FOUR_TO_FIVE_DAYS' THEN 4
      WHEN 'FIVE_TO_SIX_DAYS' THEN 5
      WHEN 'SIX_TO_SEVEN_DAYS' THEN 6
      WHEN 'SEVEN_TO_EIGHT_DAYS' THEN 7
      WHEN 'EIGHT_TO_NINE_DAYS' THEN 8
      WHEN 'NINE_TO_TEN_DAYS' THEN 9
      WHEN 'TEN_TO_ELEVEN_DAYS' THEN 10
      WHEN 'ELEVEN_TO_TWELVE_DAYS' THEN 11
      WHEN 'TWELVE_TO_THIRTEEN_DAYS' THEN 12
      WHEN 'THIRTEEN_TO_FOURTEEN_DAYS' THEN 13
      WHEN 'FOURTEEN_TO_TWENTY_ONE_DAYS' THEN 14
      WHEN 'TWENTY_ONE_TO_THIRTY_DAYS' THEN 21
      WHEN 'THIRTY_TO_FORTY_FIVE_DAYS' THEN 30
      WHEN 'FORTY_FIVE_TO_SIXTY_DAYS' THEN 45
      WHEN 'SIXTY_TO_NINETY_DAYS' THEN 60
      ELSE NULL
    END AS bucket_lower_day
  FROM source_buckets AS b
  LEFT JOIN action_windows AS w
    ON w.click_date = b.click_date
    AND w.account_id = b.account_id
    AND w.conversion_action_resource_name = b.conversion_action_resource_name
  LEFT JOIN primary_evidence AS p
    ON p.click_date = b.click_date
    AND p.account_id = b.account_id
    AND p.conversion_action_resource_name = b.conversion_action_resource_name
),
-- Each source bucket on each basis, with the first age whose prefix sums it
-- (NULL for unknown lag, and on a named action for a bucket that ends after
-- the action's window). A bucket inside the action's window counts once it
-- has ended. On PRIMARY and ALL_CONVERSIONS a bucket that starts inside the
-- window and ends after it counts from the age at which the window closes,
-- and a bucket that starts at or after the window counts once it has ended.
basis_buckets AS (
  SELECT
    b.grain,
    b.click_date,
    b.account_id,
    b.campaign_id,
    b.asset_group_id,
    b.ad_network_type,
    basis AS metric_basis,
    IF(basis = 'CONVERSION_ACTION', b.conversion_action_resource_name, NULL)
      AS conversion_action_resource_name,
    b.bucket_upper_day,
    b.action_window_days,
    CASE
      WHEN b.action_window_days IS NULL
        OR b.bucket_upper_day <= b.action_window_days THEN b.bucket_upper_day
      WHEN basis != 'CONVERSION_ACTION'
        AND b.bucket_lower_day < b.action_window_days THEN b.action_window_days
      WHEN basis != 'CONVERSION_ACTION' THEN b.bucket_upper_day
    END AS counted_from_day,
    IF(basis = 'ALL_CONVERSIONS', b.all_conversions, b.conversions) AS conversions,
    IF(basis = 'ALL_CONVERSIONS', b.all_conversions_value, b.conversions_value)
      AS conversions_value
  FROM classified_buckets AS b
  CROSS JOIN UNNEST(['PRIMARY', 'ALL_CONVERSIONS', 'CONVERSION_ACTION']) AS basis
  WHERE basis != 'PRIMARY' OR b.contributes_to_primary
),
-- A capped cell is the prefix at the reporting window plus the unknown lag.
capped_bucket_totals AS (
  SELECT
    grain,
    click_date,
    account_id,
    campaign_id,
    asset_group_id,
    ad_network_type,
    metric_basis,
    conversion_action_resource_name,
    SUM(IF(bucket_upper_day IS NULL OR action_window_days IS NULL
      OR counted_from_day <= {{ reporting_window_days }}, conversions, 0))
      AS conversions,
    SUM(IF(bucket_upper_day IS NULL OR action_window_days IS NULL
      OR counted_from_day <= {{ reporting_window_days }}, conversions_value, 0))
      AS conversions_value
  FROM basis_buckets
  GROUP BY grain, click_date, account_id, campaign_id, asset_group_id,
    ad_network_type, metric_basis, conversion_action_resource_name
),
cohort_rows AS (
  SELECT
    'campaign' AS grain, click_date, account_id, campaign_id,
    CAST(NULL AS INT64) AS asset_group_id, ad_network_type, metric_basis,
    conversion_action_resource_name, cohort_day, is_window_rung, window_days,
    window_provenance, provenance, click_day_cost, cohorted_conversions,
    cohorted_value, unknown_lag_conversions, unknown_lag_value
  FROM `{{ project }}.{{ marts_dataset }}.mart_cohort_campaign`
  WHERE click_date BETWEEN
    DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
    AND DATE_SUB(@as_of, INTERVAL 1 DAY)
  UNION ALL
  SELECT
    'asset_group', click_date, account_id, campaign_id, asset_group_id,
    ad_network_type, metric_basis, conversion_action_resource_name,
    cohort_day, is_window_rung, window_days, window_provenance, provenance,
    click_day_cost, cohorted_conversions, cohorted_value,
    unknown_lag_conversions, unknown_lag_value
  FROM `{{ project }}.{{ marts_dataset }}.mart_cohort_asset_group`
  WHERE click_date BETWEEN
    DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
    AND DATE_SUB(@as_of, INTERVAL 1 DAY)
),
-- A final-window rung on a window that is no lag bucket boundary reads the
-- full performance total, which already holds the unknown-lag conversions; a
-- bucket-prefix rung (and a capped one) adds them, so one whose unknown-lag
-- sum has no number is counted with the unavailable cells. A key with no
-- known window has no final rung to compare and is counted apart.
cohort_cells AS (
  SELECT
    grain,
    click_date,
    account_id,
    campaign_id,
    asset_group_id,
    ad_network_type,
    metric_basis,
    conversion_action_resource_name,
    cohorted_conversions + IF(reads_total, 0, unknown_lag_conversions)
      AS conversions,
    cohorted_value + IF(reads_total, 0, unknown_lag_value) AS conversions_value,
    provenance IS DISTINCT FROM 'unavailable' AND NOT lacks_unknown_lag
      AND window_provenance IS DISTINCT FROM 'capped by reporting window' AS is_comparable,
    provenance IS DISTINCT FROM 'unavailable' AND NOT lacks_unknown_lag
      AND window_provenance = 'capped by reporting window' AS is_capped,
    provenance = 'unavailable' OR lacks_unknown_lag AS is_unavailable,
    window_days IS NULL AS is_unknown_window
  FROM (
    SELECT
      *,
      NOT COALESCE(reads_total, FALSE)
        AND (unknown_lag_conversions IS NULL OR unknown_lag_value IS NULL)
        AS lacks_unknown_lag
    FROM (
      SELECT
        *,
        window_provenance IS DISTINCT FROM 'capped by reporting window'
          AND window_days NOT IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13,
            14, 21, 30, 45, 60, 90) AS reads_total
      FROM cohort_rows
      WHERE is_window_rung OR window_days IS NULL
    )
  )
),
cohort AS (
  SELECT
    grain,
    click_date,
    account_id,
    campaign_id,
    asset_group_id,
    ad_network_type,
    metric_basis,
    conversion_action_resource_name,
    SUM(IF(is_comparable, conversions, NULL)) AS conversions,
    SUM(IF(is_comparable, conversions_value, NULL)) AS conversions_value,
    SUM(IF(is_capped, conversions, NULL)) AS capped_conversions,
    SUM(IF(is_capped, conversions_value, NULL)) AS capped_conversions_value,
    COUNTIF(is_comparable) AS available_cell_count,
    COUNTIF(is_capped) AS capped_cell_count,
    COUNTIF(is_unavailable) AS unavailable_cell_count,
    COUNTIF(is_unknown_window) > 0 AS unknown_window
  FROM cohort_cells
  GROUP BY grain, click_date, account_id, campaign_id, asset_group_id,
    ad_network_type, metric_basis, conversion_action_resource_name
),
compared AS (
  SELECT
    IF(COALESCE(c.unknown_window, FALSE), 0, c.unavailable_cell_count)
      AS unavailable_cell_count,
    COALESCE(c.unknown_window, FALSE) AS unknown_window,
    -- Missing keys still fail; unavailable and capped cells are separate populations.
    NOT COALESCE(c.unknown_window, FALSE)
    AND (((COALESCE(c.available_cell_count, 0) > 0
      OR COALESCE(c.unavailable_cell_count, 0) + COALESCE(c.capped_cell_count, 0) = 0)
    AND (ABS(COALESCE(c.conversions, 0) - COALESCE(p.conversions, 0))
      > {{ tol('COALESCE(p.conversions, 0)', tolerances.campaign_reconciliation) }}
    OR ABS(COALESCE(c.conversions_value, 0) - COALESCE(p.conversions_value, 0))
      > {{ tol('COALESCE(p.conversions_value, 0)', tolerances.campaign_reconciliation) }}))
    OR (COALESCE(c.capped_cell_count, 0) > 0
      AND (ABS(COALESCE(c.capped_conversions, 0) - COALESCE(b.conversions, 0))
        > {{ tol('COALESCE(b.conversions, 0)') }}
      OR ABS(COALESCE(c.capped_conversions_value, 0) - COALESCE(b.conversions_value, 0))
        > {{ tol('COALESCE(b.conversions_value, 0)') }}))) AS is_violation
  FROM performance AS p
  FULL OUTER JOIN cohort AS c
    ON c.grain = p.grain
    AND c.click_date = p.click_date
    AND c.account_id = p.account_id
    AND c.campaign_id = p.campaign_id
    AND c.asset_group_id IS NOT DISTINCT FROM p.asset_group_id
    AND c.ad_network_type IS NOT DISTINCT FROM p.ad_network_type
    AND c.metric_basis = p.metric_basis
    AND c.conversion_action_resource_name IS NOT DISTINCT FROM p.conversion_action_resource_name
  LEFT JOIN capped_bucket_totals AS b
    ON c.grain = b.grain
    AND c.click_date = b.click_date
    AND c.account_id = b.account_id
    AND c.campaign_id = b.campaign_id
    AND c.asset_group_id IS NOT DISTINCT FROM b.asset_group_id
    AND c.ad_network_type IS NOT DISTINCT FROM b.ad_network_type
    AND c.metric_basis = b.metric_basis
    AND c.conversion_action_resource_name IS NOT DISTINCT FROM b.conversion_action_resource_name
),
-- A measured rung of a key without a known window against the bucket
-- prefix it holds; both sides come from the lag report.
unknown_window_rungs AS (
  SELECT
    ABS(cohorted_conversions - expected_conversions)
      > {{ tol('expected_conversions') }}
    OR ABS(cohorted_value - expected_value)
      > {{ tol('expected_value') }} AS differs
  FROM (
    SELECT
      r.cohorted_conversions,
      r.cohorted_value,
      COALESCE(SUM(IF(b.counted_from_day <= r.cohort_day, b.conversions, 0)), 0)
        AS expected_conversions,
      COALESCE(SUM(IF(b.counted_from_day <= r.cohort_day, b.conversions_value, 0)), 0)
        AS expected_value
    FROM cohort_rows AS r
    LEFT JOIN basis_buckets AS b
      ON b.grain = r.grain
      AND b.click_date = r.click_date
      AND b.account_id = r.account_id
      AND b.campaign_id = r.campaign_id
      AND b.asset_group_id IS NOT DISTINCT FROM r.asset_group_id
      AND b.ad_network_type IS NOT DISTINCT FROM r.ad_network_type
      AND b.metric_basis = r.metric_basis
      AND b.conversion_action_resource_name IS NOT DISTINCT FROM
        r.conversion_action_resource_name
    WHERE r.window_days IS NULL AND r.provenance = 'measured'
    GROUP BY r.grain, r.click_date, r.account_id, r.campaign_id, r.asset_group_id,
      r.ad_network_type, r.metric_basis, r.conversion_action_resource_name,
      r.cohort_day, r.cohorted_conversions, r.cohorted_value
  )
),
cohort_keys AS (
  SELECT
    grain, click_date, account_id, campaign_id, asset_group_id,
    ad_network_type,
    COUNTIF(metric_basis = 'PRIMARY') > 0 AS has_primary,
    COUNTIF(metric_basis = 'ALL_CONVERSIONS') > 0 AS has_all_conversions,
    COUNTIF(click_day_cost IS NULL) AS null_cost_rows,
    MIN(click_day_cost) AS min_cost,
    MAX(click_day_cost) AS max_cost
  FROM cohort_rows
  GROUP BY grain, click_date, account_id, campaign_id, asset_group_id,
    ad_network_type
),
keys_compared AS (
  SELECT
    p.cost > 0 AND (k.grain IS NULL OR NOT k.has_primary) AS primary_missing,
    p.cost > 0 AND (k.grain IS NULL OR NOT k.has_all_conversions)
      AS all_conversions_missing,
    p.grain IS NULL AS performance_missing,
    p.grain IS NOT NULL AND k.grain IS NOT NULL
      AND (k.null_cost_rows > 0
        OR k.min_cost != k.max_cost
        OR ABS(k.max_cost - p.cost) > {{ tol('p.cost') }}) AS cost_differs
  FROM performance_cost AS p
  FULL OUTER JOIN cohort_keys AS k
    ON k.grain = p.grain
    AND k.click_date = p.click_date
    AND k.account_id = p.account_id
    AND k.campaign_id = p.campaign_id
    AND k.asset_group_id IS NOT DISTINCT FROM p.asset_group_id
    AND k.ad_network_type IS NOT DISTINCT FROM p.ad_network_type
),
counts AS (
  SELECT n.*, k.*, u.*
  FROM (
    SELECT
      COUNTIF(is_violation) AS numbers,
      COALESCE(SUM(unavailable_cell_count), 0) AS unavailable,
      COUNTIF(unknown_window) AS unknown_window_keys
    FROM compared
  ) AS n
  CROSS JOIN (
    SELECT
      COUNTIF(primary_missing) + COUNTIF(all_conversions_missing)
        AS spending_rows_missing,
      COUNTIF(performance_missing) AS performance_missing,
      COUNTIF(COALESCE(cost_differs, FALSE)) AS cost_keys
    FROM keys_compared
  ) AS k
  CROSS JOIN (
    SELECT COUNTIF(differs) AS unknown_window_rungs
    FROM unknown_window_rungs
  ) AS u
)
SELECT
  spending_rows_missing + performance_missing + cost_keys + numbers
    + unknown_window_rungs = 0 AS passed,
  spending_rows_missing + performance_missing + cost_keys + numbers
    + unknown_window_rungs AS observed,
  0 AS expected,
  CONCAT(
    'cohort marts must reconcile to the performance marts over the published ',
    'days; spending keys without PRIMARY or ALL_CONVERSIONS rows: ',
    CAST(spending_rows_missing AS STRING),
    '; cohort keys without a performance row: ',
    CAST(performance_missing AS STRING),
    '; keys with differing click-day cost: ', CAST(cost_keys AS STRING),
    '; window-rung totals that do not reconcile: ', CAST(numbers AS STRING),
    ' (unknown lag added to bucket-prefix rungs only; capped window cells ',
    'checked against source buckets); keys without a known window excluded: ',
    CAST(unknown_window_keys AS STRING),
    '; their rungs that differ from the source buckets: ',
    CAST(unknown_window_rungs AS STRING),
    '; unavailable window cells excluded: ', CAST(unavailable AS STRING)
  ) AS detail
FROM counts
