-- Key uniqueness covers the rebuilt and the published window, whichever is
-- longer: publish copies the cohort rows without grouping. A measured or
-- carried cell holds a count and a value at every grain; one without either
-- fails.
WITH
duplicate_groups AS (
  SELECT COUNT(*) AS row_count
  FROM `{{ project }}.{{ marts_dataset }}.mart_cohort_campaign`
  WHERE click_date BETWEEN DATE_SUB(@as_of, INTERVAL {{ [window_days, reporting_window_days] | max }} DAY) AND @as_of
  GROUP BY click_date, account_id, campaign_id, ad_network_type,
    metric_basis, conversion_action_resource_name, cohort_day
  HAVING COUNT(*) > 1
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_cohort_asset_group`
  WHERE click_date BETWEEN DATE_SUB(@as_of, INTERVAL {{ [window_days, reporting_window_days] | max }} DAY) AND @as_of
  GROUP BY click_date, account_id, campaign_id, asset_group_id,
    ad_network_type, metric_basis, conversion_action_resource_name,
    cohort_day
  HAVING COUNT(*) > 1
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_cohort_asset`
  WHERE click_date BETWEEN DATE_SUB(@as_of, INTERVAL {{ [window_days, reporting_window_days] | max }} DAY) AND @as_of
  GROUP BY click_date, account_id, campaign_id, asset_group_id, asset_id,
    field_type, ad_network_type, metric_basis,
    conversion_action_resource_name, cohort_day
  HAVING COUNT(*) > 1
),
null_keys AS (
  SELECT COUNT(*) AS row_count
  FROM `{{ project }}.{{ marts_dataset }}.mart_cohort_campaign`
  WHERE click_date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND (account_id IS NULL OR campaign_id IS NULL OR metric_basis IS NULL
      OR cohort_day IS NULL OR provenance IS NULL OR (maturity IS NULL AND provenance != 'unavailable') OR cohort_counting IS NULL)
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_cohort_asset_group`
  WHERE click_date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND (account_id IS NULL OR campaign_id IS NULL OR asset_group_id IS NULL
      OR metric_basis IS NULL OR cohort_day IS NULL OR provenance IS NULL
      OR (maturity IS NULL AND provenance != 'unavailable') OR cohort_counting IS NULL)
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_cohort_asset`
  WHERE click_date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND (account_id IS NULL OR campaign_id IS NULL OR asset_group_id IS NULL
      OR asset_id IS NULL OR field_type IS NULL OR metric_basis IS NULL
      OR cohort_day IS NULL OR provenance IS NULL OR (maturity IS NULL AND provenance != 'unavailable') OR cohort_counting IS NULL)
),
cells_without_numbers AS (
  SELECT COUNT(*) AS row_count
  FROM `{{ project }}.{{ marts_dataset }}.mart_cohort_campaign`
  WHERE click_date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND provenance IN ('measured', 'carried')
    AND (cohorted_conversions IS NULL OR cohorted_value IS NULL)
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_cohort_asset_group`
  WHERE click_date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND provenance IN ('measured', 'carried')
    AND (cohorted_conversions IS NULL OR cohorted_value IS NULL)
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_cohort_asset`
  WHERE click_date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND provenance IN ('measured', 'carried')
    AND (cohorted_conversions IS NULL OR cohorted_value IS NULL)
),
violations AS (
  SELECT row_count FROM duplicate_groups
  UNION ALL
  SELECT row_count FROM null_keys WHERE row_count > 0
  UNION ALL
  SELECT row_count FROM cells_without_numbers WHERE row_count > 0
)
SELECT
  COUNT(*) = 0 AS passed,
  COUNT(*) AS observed,
  0 AS expected,
  CONCAT(
    'cohort marts must have unique grains and non-null required keys, and ',
    'every measured or carried cell a count and a value; measured or carried ',
    'cells without a count or a value: ',
    CAST((SELECT SUM(row_count) FROM cells_without_numbers) AS STRING)
  ) AS detail
FROM violations
