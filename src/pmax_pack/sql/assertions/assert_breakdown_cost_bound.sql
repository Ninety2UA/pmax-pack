-- SOFT: breakdown cost against the campaign's own cost over the published
-- range, per day, account, campaign and network. A sum above the campaign
-- cost, or breakdown cost on a day without a campaign row, is a warning only
-- and the publish goes on. Google documents that product cost does not exceed
-- the campaign's; for search terms and countries it documents no relation.
-- Product groups count their published rows only: the leaves of the Shopping
-- source.
-- Cost only: product impressions and clicks do not add up to the campaign's.
WITH
campaign_cost AS (
  SELECT date, account_id, campaign_id, ad_network_type, SUM(network_cost) AS cost
  FROM `{{ project }}.{{ marts_dataset }}.mart_performance_campaign`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
    AND metric_basis = 'NETWORK'
  GROUP BY date, account_id, campaign_id, ad_network_type
),
breakdown_cost AS (
  SELECT 'search_terms' AS table_name, date, account_id, campaign_id, ad_network_type,
    SUM(cost) AS cost
  FROM `{{ project }}.{{ marts_dataset }}.mart_search_term`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
  GROUP BY date, account_id, campaign_id, ad_network_type
  UNION ALL
  SELECT 'countries' AS table_name, date, account_id, campaign_id, ad_network_type,
    SUM(cost) AS cost
  FROM `{{ project }}.{{ marts_dataset }}.mart_country`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
  GROUP BY date, account_id, campaign_id, ad_network_type
  UNION ALL
  SELECT 'products' AS table_name, date, account_id, campaign_id, ad_network_type,
    SUM(cost) AS cost
  FROM `{{ project }}.{{ marts_dataset }}.mart_product`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
  GROUP BY date, account_id, campaign_id, ad_network_type
  UNION ALL
  SELECT 'product_groups' AS table_name, date, account_id, campaign_id, ad_network_type,
    SUM(cost) AS cost
  FROM `{{ project }}.{{ marts_dataset }}.mart_product_group`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
    AND node_scope = 'leaf' AND listing_source = 'SHOPPING'
  GROUP BY date, account_id, campaign_id, ad_network_type
),
above AS (
  SELECT b.table_name, COUNT(*) AS keys
  FROM breakdown_cost AS b
  LEFT JOIN campaign_cost AS c
    ON c.date = b.date AND c.account_id = b.account_id
    AND c.campaign_id = b.campaign_id
    AND c.ad_network_type IS NOT DISTINCT FROM b.ad_network_type
  WHERE b.cost > 0 AND (c.cost IS NULL OR b.cost > c.cost)
  GROUP BY b.table_name
)
SELECT
  COUNT(*) = 0 AS passed,
  IFNULL(SUM(keys), 0) AS observed,
  0 AS expected,
  CONCAT(
    'breakdown cost per day, campaign and network above the campaign cost (a warning)',
    IF(COUNT(*) = 0, '', CONCAT('; per table: ',
      STRING_AGG(CONCAT(table_name, ' ', CAST(keys AS STRING)), ', ' ORDER BY table_name)))
  ) AS detail
FROM above
