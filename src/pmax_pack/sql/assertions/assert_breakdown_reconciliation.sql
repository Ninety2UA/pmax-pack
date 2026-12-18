-- Each breakdown mart against the covered raw load over the published range:
-- the raw rows summed by every key column, joined null-safe, every key on
-- both sides, counts exactly, cost exactly as the NUMERIC the mart derives
-- from the raw micros, conversions within the floating-point summation
-- tolerance, NULL and zero told apart (runner.reconcile).
WITH
placement_mart AS (
  SELECT date, account_id, campaign_id, ad_network_type, placement_type, placement,
    display_name, target_url, impressions
  FROM `{{ project }}.{{ marts_dataset }}.mart_placement`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
),
placement_raw AS (
  SELECT date, account_id, campaign_id, ad_network_type, placement_type, placement,
    display_name, target_url, SUM(impressions) AS impressions
  FROM {{ raw_latest_load('breakdown_placement', 'published') }}
  GROUP BY date, account_id, campaign_id, ad_network_type, placement_type, placement,
    display_name, target_url
),
search_term_mart AS (
  SELECT date, account_id, campaign_id, ad_network_type, search_term, impressions,
    clicks, cost, conversions, conversions_value,
    all_conversions, all_conversions_value
  FROM `{{ project }}.{{ marts_dataset }}.mart_search_term`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
),
search_term_raw AS (
  SELECT date, account_id, campaign_id, ad_network_type, search_term,
    SUM(impressions) AS impressions, SUM(clicks) AS clicks, SAFE_DIVIDE(CAST(SUM(cost_micros) AS NUMERIC), CAST(1000000 AS NUMERIC)) AS cost,
    SUM(conversions) AS conversions, SUM(conversions_value) AS conversions_value,
    SUM(all_conversions) AS all_conversions, SUM(all_conversions_value) AS all_conversions_value
  FROM {{ raw_latest_load('breakdown_search_term', 'published') }}
  GROUP BY date, account_id, campaign_id, ad_network_type, search_term
),
country_mart AS (
  SELECT date, account_id, campaign_id, ad_network_type, country_criterion_id,
    location_targeted, impressions, clicks, cost,
    conversions, conversions_value, all_conversions, all_conversions_value
  FROM `{{ project }}.{{ marts_dataset }}.mart_country`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
),
country_raw AS (
  SELECT date, account_id, campaign_id, ad_network_type, country_criterion_id,
    location_targeted,
    SUM(impressions) AS impressions, SUM(clicks) AS clicks, SAFE_DIVIDE(CAST(SUM(cost_micros) AS NUMERIC), CAST(1000000 AS NUMERIC)) AS cost,
    SUM(conversions) AS conversions, SUM(conversions_value) AS conversions_value,
    SUM(all_conversions) AS all_conversions, SUM(all_conversions_value) AS all_conversions_value
  FROM {{ raw_latest_load('breakdown_country', 'published') }}
  GROUP BY date, account_id, campaign_id, ad_network_type, country_criterion_id,
    location_targeted
),
product_mart AS (
  SELECT date, account_id, campaign_id, ad_network_type, product_merchant_id, product_channel,
    product_language, product_feed_label, product_item_id, product_title, product_brand,
    product_type_l1, product_type_l2, product_type_l3, product_type_l4, product_type_l5,
    impressions, clicks, cost, conversions,
    conversions_value, all_conversions, all_conversions_value
  FROM `{{ project }}.{{ marts_dataset }}.mart_product`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
),
product_raw AS (
  SELECT date, account_id, campaign_id, ad_network_type, product_merchant_id, product_channel,
    product_language, product_feed_label, product_item_id, product_title, product_brand,
    product_type_l1, product_type_l2, product_type_l3, product_type_l4, product_type_l5,
    SUM(impressions) AS impressions, SUM(clicks) AS clicks, SAFE_DIVIDE(CAST(SUM(cost_micros) AS NUMERIC), CAST(1000000 AS NUMERIC)) AS cost,
    SUM(conversions) AS conversions, SUM(conversions_value) AS conversions_value,
    SUM(all_conversions) AS all_conversions, SUM(all_conversions_value) AS all_conversions_value
  FROM {{ raw_latest_load('breakdown_product', 'published') }}
  GROUP BY date, account_id, campaign_id, ad_network_type, product_merchant_id, product_channel,
    product_language, product_feed_label, product_item_id, product_title, product_brand,
    product_type_l1, product_type_l2, product_type_l3, product_type_l4, product_type_l5
),
product_group_mart AS (
  SELECT date, account_id, campaign_id, asset_group_id, ad_network_type, listing_group_filter_id,
    listing_group_type, listing_source,
    impressions, clicks, cost, conversions,
    conversions_value, all_conversions, all_conversions_value
  FROM `{{ project }}.{{ marts_dataset }}.mart_product_group`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
),
product_group_raw AS (
  SELECT date, account_id, campaign_id, asset_group_id, ad_network_type, listing_group_filter_id,
    listing_group_type, listing_source,
    SUM(impressions) AS impressions, SUM(clicks) AS clicks, SAFE_DIVIDE(CAST(SUM(cost_micros) AS NUMERIC), CAST(1000000 AS NUMERIC)) AS cost,
    SUM(conversions) AS conversions, SUM(conversions_value) AS conversions_value,
    SUM(all_conversions) AS all_conversions, SUM(all_conversions_value) AS all_conversions_value
  FROM {{ raw_latest_load('breakdown_product_group', 'published') }}
  GROUP BY date, account_id, campaign_id, asset_group_id, ad_network_type, listing_group_filter_id,
    listing_group_type, listing_source
),
-- The rows product_groups publishes: the mart's leaves of the Shopping source
-- against the raw rows whose own type is a unit and whose source is Shopping.
product_group_mart_published AS (
  SELECT date, account_id, campaign_id, asset_group_id, ad_network_type, listing_group_filter_id,
    listing_group_type, listing_source,
    impressions, clicks, cost, conversions,
    conversions_value, all_conversions, all_conversions_value
  FROM `{{ project }}.{{ marts_dataset }}.mart_product_group`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
    AND node_scope = 'leaf' AND listing_source = 'SHOPPING'
),
product_group_raw_published AS (
  SELECT * FROM product_group_raw
  WHERE listing_group_type IN ('UNIT_INCLUDED', 'UNIT_EXCLUDED') AND listing_source = 'SHOPPING'
),
checks AS (
  {{ reconcile('placement_mart', 'placement_raw',
       ['date', 'account_id', 'campaign_id', 'ad_network_type', 'placement_type',
        'placement', 'display_name', 'target_url'],
       ['impressions']) | indent(2) }}
  UNION ALL
  {{ reconcile('search_term_mart', 'search_term_raw',
       ['date', 'account_id', 'campaign_id', 'ad_network_type', 'search_term'],
       ['impressions', 'clicks', 'cost'],
       ['conversions', 'conversions_value', 'all_conversions', 'all_conversions_value'])
     | indent(2) }}
  UNION ALL
  {{ reconcile('country_mart', 'country_raw',
       ['date', 'account_id', 'campaign_id', 'ad_network_type', 'country_criterion_id',
        'location_targeted'],
       ['impressions', 'clicks', 'cost'],
       ['conversions', 'conversions_value', 'all_conversions', 'all_conversions_value'])
     | indent(2) }}
  UNION ALL
  {{ reconcile('product_mart', 'product_raw',
       ['date', 'account_id', 'campaign_id', 'ad_network_type', 'product_merchant_id',
        'product_channel', 'product_language', 'product_feed_label', 'product_item_id',
        'product_title', 'product_brand', 'product_type_l1', 'product_type_l2',
        'product_type_l3', 'product_type_l4', 'product_type_l5'],
       ['impressions', 'clicks', 'cost'],
       ['conversions', 'conversions_value', 'all_conversions', 'all_conversions_value'])
     | indent(2) }}
  UNION ALL
  {{ reconcile('product_group_mart', 'product_group_raw',
       ['date', 'account_id', 'campaign_id', 'asset_group_id', 'ad_network_type',
        'listing_group_filter_id', 'listing_group_type', 'listing_source'],
       ['impressions', 'clicks', 'cost'],
       ['conversions', 'conversions_value', 'all_conversions', 'all_conversions_value'])
     | indent(2) }}
  UNION ALL
  {{ reconcile('product_group_mart_published', 'product_group_raw_published',
       ['date', 'account_id', 'campaign_id', 'asset_group_id', 'ad_network_type',
        'listing_group_filter_id', 'listing_group_type', 'listing_source'],
       ['impressions', 'clicks', 'cost'],
       ['conversions', 'conversions_value', 'all_conversions', 'all_conversions_value'])
     | indent(2) }}
)
SELECT
  LOGICAL_AND(passed) AS passed,
  SUM(observed) AS observed,
  0 AS expected,
  STRING_AGG(detail, '; ') AS detail
FROM checks
