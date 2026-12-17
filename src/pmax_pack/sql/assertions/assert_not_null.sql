-- A breakdown row without a date sits outside every date range, so its
-- branch reads the NULL partition beside the window.
WITH violations AS (
  SELECT 'campaign' AS family, COUNT(*) AS row_count
  FROM `{{ project }}.{{ marts_dataset }}.mart_performance_campaign`
  WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND (account_id IS NULL OR campaign_id IS NULL OR metric_basis IS NULL)
  UNION ALL
  SELECT 'asset_group', COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_performance_asset_group`
  WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND (account_id IS NULL OR campaign_id IS NULL OR asset_group_id IS NULL OR metric_basis IS NULL)
  UNION ALL
  SELECT 'asset', COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_performance_asset`
  WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    AND (account_id IS NULL OR campaign_id IS NULL
      OR asset_group_id IS NULL OR asset_id IS NULL
      OR field_type IS NULL OR metric_basis IS NULL)
  UNION ALL
  SELECT 'placement', COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_placement`
  WHERE (date IS NULL OR date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of)
    AND (account_id IS NULL OR campaign_id IS NULL OR date IS NULL)
  UNION ALL
  SELECT 'search_term', COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_search_term`
  WHERE (date IS NULL OR date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of)
    AND (account_id IS NULL OR campaign_id IS NULL OR date IS NULL)
  UNION ALL
  SELECT 'country', COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_country`
  WHERE (date IS NULL OR date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of)
    AND (account_id IS NULL OR campaign_id IS NULL OR date IS NULL)
  UNION ALL
  SELECT 'product', COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_product`
  WHERE (date IS NULL OR date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of)
    AND (account_id IS NULL OR campaign_id IS NULL OR date IS NULL)
  UNION ALL
  SELECT 'product_group', COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_product_group`
  WHERE (date IS NULL OR date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of)
    AND (account_id IS NULL OR campaign_id IS NULL OR asset_group_id IS NULL OR date IS NULL)
  UNION ALL
  SELECT 'asset_approvals', COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_asset_approvals`
  WHERE snapshot_date = @as_of
    AND (account_id IS NULL OR campaign_id IS NULL OR asset_group_id IS NULL
      OR asset_id IS NULL OR field_type IS NULL)
)
SELECT
  SUM(row_count) = 0 AS passed,
  SUM(row_count) AS observed,
  0 AS expected,
  'null required keys in performance, breakdown and approval marts' AS detail
FROM violations
