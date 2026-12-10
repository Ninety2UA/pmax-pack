-- Required set: performance, lag, and cohort at campaign and asset-group
-- grain. Entity marts are not in this empty-table contract because some are
-- legitimately empty; customer timezone completeness is enforced at observe.
-- The first-run exemption needs a real fact: every account is on its first
-- run and the snapshot holds campaigns, none of them enabled, or every enabled
-- one starts (Ads start date) on or after the run day. No campaign row at all,
-- or an unknown start date, is never exempt: a NULL verdict counts as false.
WITH
account_state AS (
  SELECT
    COUNT(DISTINCT c.account_id) AS account_count,
    COUNT(DISTINCT IF(f.first_snapshot_date = @as_of, c.account_id, NULL))
      AS first_run_account_count
  FROM `{{ project }}.{{ marts_dataset }}.mart_entities_customer` AS c
  LEFT JOIN `{{ project }}.{{ ops_dataset }}.first_snapshot` AS f
    ON f.account_id = c.account_id
  WHERE c.snapshot_date = @as_of
),
campaign_state AS (
  SELECT
    COUNT(*) AS campaign_count,
    COUNTIF(status = 'ENABLED') AS enabled_campaign_count,
    MIN(IF(status = 'ENABLED', DATE(start_date_time), NULL))
      AS earliest_enabled_start
  FROM `{{ project }}.{{ marts_dataset }}.mart_entities_campaign`
  WHERE snapshot_date = @as_of
    AND NOT COALESCE(inferred_removed, FALSE)
),
counts AS (
  SELECT 'mart_performance_campaign' AS table_name, COUNT(*) AS row_count
  FROM `{{ project }}.{{ marts_dataset }}.mart_performance_campaign`
  WHERE date BETWEEN
    DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
  UNION ALL
  SELECT 'mart_performance_asset_group', COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_performance_asset_group`
  WHERE date BETWEEN
    DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
  UNION ALL
  SELECT 'int_lag_prefix_campaign', COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.int_lag_prefix_campaign`
  WHERE click_date BETWEEN
    DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
  UNION ALL
  SELECT 'int_lag_prefix_asset_group', COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.int_lag_prefix_asset_group`
  WHERE click_date BETWEEN
    DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
  UNION ALL
  SELECT 'mart_cohort_campaign', COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_cohort_campaign`
  WHERE click_date BETWEEN
    DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
  UNION ALL
  SELECT 'mart_cohort_asset_group', COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_cohort_asset_group`
  WHERE click_date BETWEEN
    DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
),
violations AS (
  SELECT c.table_name
  FROM counts AS c
  CROSS JOIN account_state AS a
  CROSS JOIN campaign_state AS s
  WHERE c.row_count = 0
    AND NOT COALESCE(
      a.account_count > 0
      AND a.first_run_account_count = a.account_count
      AND s.campaign_count > 0
      AND (s.enabled_campaign_count = 0 OR s.earliest_enabled_start >= @as_of),
      FALSE
    )
)
SELECT
  COUNT(*) = 0 AS passed,
  COUNT(*) AS observed,
  0 AS expected,
  COALESCE(
    'empty required tables: ' || STRING_AGG(table_name, ', ' ORDER BY table_name),
    'all required tables are non-empty or carry the first-run downgrade'
  ) AS detail
FROM violations
