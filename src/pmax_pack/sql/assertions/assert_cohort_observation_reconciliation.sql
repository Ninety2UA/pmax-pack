{% macro tol(ref) -%}
GREATEST({{ tolerances.cohort_abs_floor }}, {{ tolerances.cohort_rel_tol }} * ABS({{ ref }}))
{%- endmacro -%}
-- Observation rung k (the reading on the morning after click day + k) against
-- Google lag rung k + 1 at asset-group grain, over the published click days.
-- The reading is an upper-bound check: Google keeps filing conversions after
-- the morning reading, so a reading below its bound is normal and counted,
-- and only a day-0 reading above its bound fails. The reading is the click
-- day's total, which also holds the conversions Google files under an
-- unknown lag, so the bound is the lag rung plus the key's unknown-lag sum;
-- a pair whose lag cell has no unknown-lag sum has no bound and is left out
-- and counted. A missing side counts as zero; an unavailable cell on either
-- side is no reading and leaves its pair out.
WITH
configured_days AS (
{% for day in cohort_days %}
  SELECT {{ day }} AS cohort_day{% if not loop.last %} UNION ALL{% endif %}
{% endfor %}
),
configured_pairs AS (
  SELECT s.cohort_day
  FROM configured_days AS s
  INNER JOIN configured_days AS b
    ON b.cohort_day = s.cohort_day + 1
),
snapshot_cells AS (
  SELECT
    click_date,
    account_id,
    campaign_id,
    asset_group_id,
    ad_network_type,
    metric_basis,
    conversion_action_resource_name,
    cohort_day,
    SUM(cohorted_conversions) AS conversions,
    SUM(cohorted_value) AS conversions_value
  FROM `{{ project }}.{{ marts_dataset }}.int_observation_cells`
  WHERE click_date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
    AND cohort_day IN (SELECT cohort_day FROM configured_pairs)
    AND grain = 'asset_group'
    AND provenance IN ('measured', 'carried')
  GROUP BY click_date, account_id, campaign_id, asset_group_id,
    ad_network_type, metric_basis, conversion_action_resource_name,
    cohort_day
),
unavailable_snapshot_keys AS (
  SELECT DISTINCT
    click_date,
    account_id,
    campaign_id,
    asset_group_id,
    ad_network_type,
    metric_basis,
    conversion_action_resource_name,
    cohort_day
  FROM `{{ project }}.{{ marts_dataset }}.int_observation_cells`
  WHERE click_date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
    AND cohort_day IN (SELECT cohort_day FROM configured_pairs)
    AND grain = 'asset_group'
    AND provenance = 'unavailable'
),
unavailable_bucket_keys AS (
  SELECT DISTINCT
    click_date,
    account_id,
    campaign_id,
    asset_group_id,
    ad_network_type,
    metric_basis,
    conversion_action_resource_name,
    cohort_day - 1 AS cohort_day
  FROM `{{ project }}.{{ marts_dataset }}.mart_cohort_asset_group`
  WHERE click_date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
    AND cohort_day IN (SELECT cohort_day + 1 FROM configured_pairs)
    AND provenance = 'unavailable'
),
bucket_cells AS (
  SELECT
    click_date,
    account_id,
    campaign_id,
    asset_group_id,
    ad_network_type,
    metric_basis,
    conversion_action_resource_name,
    cohort_day,
    SUM(cohorted_conversions) AS conversions,
    SUM(cohorted_value) AS conversions_value,
    SUM(unknown_lag_conversions) AS unknown_conversions,
    SUM(unknown_lag_value) AS unknown_value,
    COUNTIF(unknown_lag_conversions IS NULL OR unknown_lag_value IS NULL) > 0
      AS unknown_missing
  FROM `{{ project }}.{{ marts_dataset }}.mart_cohort_asset_group`
  WHERE click_date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
    AND cohort_day IN (SELECT cohort_day + 1 FROM configured_pairs)
    AND provenance IN ('measured', 'carried')
  GROUP BY click_date, account_id, campaign_id, asset_group_id,
    ad_network_type, metric_basis, conversion_action_resource_name,
    cohort_day
),
paired AS (
  SELECT
    COALESCE(s.cohort_day, b.cohort_day - 1) AS cohort_day,
    s.cohort_day IS NULL AS bucket_only,
    b.cohort_day IS NULL AS observation_only,
    COALESCE(s.conversions, 0) AS reading_conversions,
    COALESCE(s.conversions_value, 0) AS reading_value,
    COALESCE(b.conversions, 0) + COALESCE(b.unknown_conversions, 0)
      AS bucket_conversions,
    COALESCE(b.conversions_value, 0) + COALESCE(b.unknown_value, 0)
      AS bucket_value,
    COALESCE(b.unknown_missing, FALSE) AS unknown_missing
  FROM snapshot_cells AS s
  FULL OUTER JOIN bucket_cells AS b
    ON b.click_date = s.click_date
    AND b.account_id = s.account_id
    AND b.campaign_id = s.campaign_id
    AND b.asset_group_id = s.asset_group_id
    AND b.ad_network_type IS NOT DISTINCT FROM s.ad_network_type
    AND b.metric_basis = s.metric_basis
    AND b.conversion_action_resource_name IS NOT DISTINCT FROM
      s.conversion_action_resource_name
    AND b.cohort_day = s.cohort_day + 1
  LEFT JOIN unavailable_snapshot_keys AS u
    ON u.click_date = COALESCE(s.click_date, b.click_date)
    AND u.account_id = COALESCE(s.account_id, b.account_id)
    AND u.campaign_id = COALESCE(s.campaign_id, b.campaign_id)
    AND u.asset_group_id = COALESCE(s.asset_group_id, b.asset_group_id)
    AND u.ad_network_type IS NOT DISTINCT FROM
      COALESCE(s.ad_network_type, b.ad_network_type)
    AND u.metric_basis = COALESCE(s.metric_basis, b.metric_basis)
    AND u.conversion_action_resource_name IS NOT DISTINCT FROM
      COALESCE(
        s.conversion_action_resource_name,
        b.conversion_action_resource_name
      )
    AND u.cohort_day = COALESCE(s.cohort_day, b.cohort_day - 1)
  LEFT JOIN unavailable_bucket_keys AS ub
    ON ub.click_date = COALESCE(s.click_date, b.click_date)
    AND ub.account_id = COALESCE(s.account_id, b.account_id)
    AND ub.campaign_id = COALESCE(s.campaign_id, b.campaign_id)
    AND ub.asset_group_id = COALESCE(s.asset_group_id, b.asset_group_id)
    AND ub.ad_network_type IS NOT DISTINCT FROM
      COALESCE(s.ad_network_type, b.ad_network_type)
    AND ub.metric_basis = COALESCE(s.metric_basis, b.metric_basis)
    AND ub.conversion_action_resource_name IS NOT DISTINCT FROM
      COALESCE(
        s.conversion_action_resource_name,
        b.conversion_action_resource_name
      )
    AND ub.cohort_day = COALESCE(s.cohort_day, b.cohort_day - 1)
  WHERE u.click_date IS NULL
    AND ub.click_date IS NULL
),
-- above, below and equal exclude each other over the (count, value) pair.
compared AS (
  SELECT
    *,
    reading_conversions - bucket_conversions
        > {{ tol('bucket_conversions') }}
      OR reading_value - bucket_value > {{ tol('bucket_value') }} AS is_above,
    bucket_conversions - reading_conversions
        > {{ tol('bucket_conversions') }}
      OR bucket_value - reading_value > {{ tol('bucket_value') }} AS is_short
  FROM paired
  WHERE NOT unknown_missing
),
counts AS (
  SELECT
    COUNTIF(cohort_day = 0) AS compared_cells,
    COUNTIF(cohort_day = 0 AND observation_only) AS observation_only,
    COUNTIF(cohort_day = 0 AND bucket_only) AS bucket_only,
    COUNTIF(cohort_day = 0 AND is_above) AS above_cells,
    COUNTIF(cohort_day = 0 AND NOT is_above AND is_short) AS below_cells,
    COUNTIF(cohort_day = 0 AND NOT is_above AND NOT is_short) AS equal_cells,
    COUNTIF(cohort_day > 0 AND is_above) AS deeper_above,
    (SELECT COUNT(*) FROM paired WHERE unknown_missing) AS without_unknown
  FROM compared
)
SELECT
  IF(NOT EXISTS (SELECT 1 FROM configured_pairs), NULL, above_cells = 0) AS passed,
  above_cells AS observed,
  0 AS expected,
  IF(NOT EXISTS (SELECT 1 FROM configured_pairs),
    'no reconciliation pair in the configured ladder',
    CONCAT(
      'a day-0 reading may not exceed the first lag bucket plus the ',
      'unknown-lag conversions of its key over the published days; compared ',
      CAST(compared_cells AS STRING),
      ' (reading only ', CAST(observation_only AS STRING),
      ', bucket only ', CAST(bucket_only AS STRING),
      '), below ', CAST(below_cells AS STRING),
      ', equal ', CAST(equal_cells AS STRING),
      '; deeper pairs above: ', CAST(deeper_above AS STRING),
      '; pairs left out without an unknown-lag sum: ',
      CAST(without_unknown AS STRING)
    )) AS detail
FROM counts
