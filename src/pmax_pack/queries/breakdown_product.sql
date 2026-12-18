SELECT
  campaign.id AS campaign_id,
  campaign.advertising_channel_type AS advertising_channel_type,
  segments.date AS date,
  segments.ad_network_type AS ad_network_type,
  segments.product_merchant_id AS product_merchant_id,
  segments.product_channel AS product_channel,
  segments.product_language AS product_language,
  segments.product_feed_label AS product_feed_label,
  segments.product_item_id AS product_item_id,
  segments.product_title AS product_title,
  segments.product_brand AS product_brand,
  segments.product_type_l1 AS product_type_l1,
  segments.product_type_l2 AS product_type_l2,
  segments.product_type_l3 AS product_type_l3,
  segments.product_type_l4 AS product_type_l4,
  segments.product_type_l5 AS product_type_l5,
  metrics.impressions AS impressions,
  metrics.clicks AS clicks,
  metrics.cost_micros AS cost_micros,
  metrics.conversions AS conversions,
  metrics.conversions_value AS conversions_value,
  metrics.all_conversions AS all_conversions,
  metrics.all_conversions_value AS all_conversions_value
FROM shopping_performance_view
WHERE campaign.advertising_channel_type = 'PERFORMANCE_MAX'
  AND segments.date BETWEEN '{start_date}' AND '{end_date}'
