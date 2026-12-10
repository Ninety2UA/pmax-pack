{% macro tol(ref) -%}
GREATEST({{ tolerances.cohort_abs_floor }}, {{ tolerances.cohort_rel_tol }} * ABS({{ ref }}))
{%- endmacro -%}
-- Asset-group cohort cells sum to the campaign cell over the published click
-- days. Key presence and click-day cost come before the numbers. A family key
-- whose rows carry different final windows (actions with different windows,
-- or a spend-only asset group with the account-day window) is compared on the
-- configured ages below its shortest window. At that window the row that ends
-- there is a final rung, which holds every lag row with a known lag, while the
-- other rows hold what was reported by that age. The rows from the shortest
-- window on are left out and counted in detail. A cell in which either grain holds a row whose reported
-- conversions have no lag row, whose lag rows include one without a number,
-- or whose window rung has no total row, or a row whose unknown-lag sum has no
-- number, cannot be compared: its numbers are left out and counted apart,
-- its cost is still compared. Any other cell that is NULL on one grain only
-- still fails.
WITH
configured_days AS (
{% for day in cohort_days %}
  SELECT {{ day }} AS cohort_day{% if not loop.last %} UNION ALL{% endif %}
{% endfor %}
),
campaign_rows AS (
  SELECT
    click_date, account_id, campaign_id, ad_network_type, metric_basis,
    conversion_action_resource_name, cohort_day, window_days, click_day_cost,
    cohorted_conversions, cohorted_value, unknown_lag_conversions,
    unknown_lag_value, unavailable_reason
  FROM `{{ project }}.{{ marts_dataset }}.mart_cohort_campaign`
  WHERE click_date BETWEEN
    DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
    AND DATE_SUB(@as_of, INTERVAL 1 DAY)
),
asset_group_rows AS (
  SELECT
    click_date, account_id, campaign_id, asset_group_id, ad_network_type,
    metric_basis, conversion_action_resource_name, cohort_day, window_days,
    click_day_cost, cohorted_conversions, cohorted_value,
    unknown_lag_conversions, unknown_lag_value, unavailable_reason
  FROM `{{ project }}.{{ marts_dataset }}.mart_cohort_asset_group`
  WHERE click_date BETWEEN
    DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
    AND DATE_SUB(@as_of, INTERVAL 1 DAY)
),
family_windows AS (
  SELECT
    click_date, account_id, campaign_id, ad_network_type, metric_basis,
    conversion_action_resource_name,
    COUNT(DISTINCT COALESCE(window_days, -1)) AS window_count,
    MIN(COALESCE(window_days, {{ reporting_window_days }})) AS shared_window
  FROM (
    SELECT click_date, account_id, campaign_id, ad_network_type, metric_basis,
      conversion_action_resource_name, window_days
    FROM campaign_rows
    UNION ALL
    SELECT click_date, account_id, campaign_id, ad_network_type, metric_basis,
      conversion_action_resource_name, window_days
    FROM asset_group_rows
  )
  GROUP BY click_date, account_id, campaign_id, ad_network_type,
    metric_basis, conversion_action_resource_name
),
campaign_cells AS (
  SELECT
    click_date, account_id, campaign_id, ad_network_type, metric_basis,
    conversion_action_resource_name, cohort_day,
    SUM(cohorted_conversions) AS conversions,
    SUM(cohorted_value) AS conversions_value,
    SUM(unknown_lag_conversions) AS unknown_conversions,
    SUM(unknown_lag_value) AS unknown_value,
    COUNTIF(unavailable_reason IN ('no lag row for reported conversions',
      'lag row without a number', 'no total row for the conversion window')
      OR unknown_lag_conversions IS NULL OR unknown_lag_value IS NULL)
      AS unavailable_rows
  FROM campaign_rows
  GROUP BY click_date, account_id, campaign_id, ad_network_type,
    metric_basis, conversion_action_resource_name, cohort_day
),
asset_group_cells AS (
  SELECT
    click_date, account_id, campaign_id, ad_network_type, metric_basis,
    conversion_action_resource_name, cohort_day,
    SUM(cohorted_conversions) AS conversions,
    SUM(cohorted_value) AS conversions_value,
    SUM(unknown_lag_conversions) AS unknown_conversions,
    SUM(unknown_lag_value) AS unknown_value,
    COUNTIF(unavailable_reason IN ('no lag row for reported conversions',
      'lag row without a number', 'no total row for the conversion window')
      OR unknown_lag_conversions IS NULL OR unknown_lag_value IS NULL)
      AS unavailable_rows
  FROM asset_group_rows
  GROUP BY click_date, account_id, campaign_id, ad_network_type,
    metric_basis, conversion_action_resource_name, cohort_day
),
cells AS (
  SELECT
    COALESCE(c.click_date, a.click_date) AS click_date,
    COALESCE(c.account_id, a.account_id) AS account_id,
    COALESCE(c.campaign_id, a.campaign_id) AS campaign_id,
    COALESCE(c.ad_network_type, a.ad_network_type) AS ad_network_type,
    COALESCE(c.metric_basis, a.metric_basis) AS metric_basis,
    COALESCE(c.conversion_action_resource_name,
      a.conversion_action_resource_name) AS conversion_action_resource_name,
    COALESCE(c.cohort_day, a.cohort_day) AS cohort_day,
    c.cohort_day IS NOT NULL AS in_campaign,
    a.cohort_day IS NOT NULL AS in_asset_group,
    COALESCE(c.unavailable_rows, 0) + COALESCE(a.unavailable_rows, 0) > 0
      AS has_unavailable_row,
    (c.conversions IS NULL) != (a.conversions IS NULL)
      OR (c.conversions_value IS NULL) != (a.conversions_value IS NULL)
      OR ABS(c.conversions - a.conversions) > {{ tol('c.conversions') }}
      OR ABS(c.conversions_value - a.conversions_value)
        > {{ tol('c.conversions_value') }}
      OR ABS(COALESCE(c.unknown_conversions, 0)
        - COALESCE(a.unknown_conversions, 0))
        > {{ tol('COALESCE(c.unknown_conversions, 0)') }}
      OR ABS(COALESCE(c.unknown_value, 0) - COALESCE(a.unknown_value, 0))
        > {{ tol('COALESCE(c.unknown_value, 0)') }} AS numbers_differ
  FROM campaign_cells AS c
  FULL OUTER JOIN asset_group_cells AS a
    ON a.click_date = c.click_date
    AND a.account_id = c.account_id
    AND a.campaign_id = c.campaign_id
    AND a.ad_network_type IS NOT DISTINCT FROM c.ad_network_type
    AND a.metric_basis = c.metric_basis
    AND a.conversion_action_resource_name IS NOT DISTINCT FROM
      c.conversion_action_resource_name
    AND a.cohort_day = c.cohort_day
),
classified AS (
  SELECT
    x.in_campaign,
    x.in_asset_group,
    COALESCE(x.numbers_differ, FALSE) AS numbers_differ,
    COALESCE(x.has_unavailable_row, FALSE) AS has_unavailable_row,
    w.window_count = 1
      OR (d.cohort_day IS NOT NULL AND x.cohort_day < w.shared_window)
      AS is_compared
  FROM cells AS x
  INNER JOIN family_windows AS w
    ON w.click_date = x.click_date
    AND w.account_id = x.account_id
    AND w.campaign_id = x.campaign_id
    AND w.ad_network_type IS NOT DISTINCT FROM x.ad_network_type
    AND w.metric_basis = x.metric_basis
    AND w.conversion_action_resource_name IS NOT DISTINCT FROM
      x.conversion_action_resource_name
  LEFT JOIN configured_days AS d
    ON d.cohort_day = x.cohort_day
),
campaign_cost AS (
  SELECT
    click_date, account_id, campaign_id, ad_network_type,
    MAX(click_day_cost) AS cost
  FROM campaign_rows
  GROUP BY click_date, account_id, campaign_id, ad_network_type
),
asset_group_cost AS (
  SELECT
    click_date, account_id, campaign_id, ad_network_type,
    SUM(cost) AS cost
  FROM (
    SELECT
      click_date, account_id, campaign_id, asset_group_id, ad_network_type,
      MAX(click_day_cost) AS cost
    FROM asset_group_rows
    GROUP BY click_date, account_id, campaign_id, asset_group_id,
      ad_network_type
  )
  GROUP BY click_date, account_id, campaign_id, ad_network_type
),
cost_differences AS (
  SELECT 1 AS difference
  FROM campaign_cost AS c
  INNER JOIN asset_group_cost AS a
    ON a.click_date = c.click_date
    AND a.account_id = c.account_id
    AND a.campaign_id = c.campaign_id
    AND a.ad_network_type IS NOT DISTINCT FROM c.ad_network_type
  WHERE (c.cost IS NULL) != (a.cost IS NULL)
    OR ABS(c.cost - a.cost) > {{ tol('c.cost') }}
),
counts AS (
  SELECT p.*, k.cost_keys
  FROM (
    SELECT
      COUNTIF(is_compared AND NOT in_asset_group) AS campaign_only,
      COUNTIF(is_compared AND NOT in_campaign) AS asset_group_only,
      COUNTIF(is_compared AND in_campaign AND in_asset_group
        AND numbers_differ AND NOT has_unavailable_row) AS numbers,
      COUNTIF(is_compared AND in_campaign AND in_asset_group
        AND has_unavailable_row) AS unavailable_cells,
      COUNTIF(NOT is_compared) AS left_out
    FROM classified
  ) AS p
  CROSS JOIN (SELECT COUNT(*) AS cost_keys FROM cost_differences) AS k
)
SELECT
  campaign_only + asset_group_only + cost_keys + numbers = 0 AS passed,
  campaign_only + asset_group_only + cost_keys + numbers AS observed,
  0 AS expected,
  CONCAT(
    'asset-group cohort cells must sum to campaign cohort cells over the ',
    'published days; campaign cells without asset-group cells: ',
    CAST(campaign_only AS STRING),
    '; asset-group cells without a campaign cell: ',
    CAST(asset_group_only AS STRING),
    '; keys with differing click-day cost: ', CAST(cost_keys AS STRING),
    '; cells with differing numbers: ', CAST(numbers AS STRING),
    '; cells with an unavailable row on either grain, left out: ',
    CAST(unavailable_cells AS STRING),
    '; rows left out where the two grains end on different windows: ',
    CAST(left_out AS STRING)
  ) AS detail
FROM counts
