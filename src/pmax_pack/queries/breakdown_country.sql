SELECT
  customer.id AS account_id,
  campaign.id AS campaign_id,
  campaign.advertising_channel_type AS advertising_channel_type,
  segments.date AS date,
  segments.ad_network_type AS ad_network_type,
  user_location_view.country_criterion_id AS country_criterion_id,
  user_location_view.targeting_location AS location_targeted,
  metrics.impressions AS impressions,
  metrics.clicks AS clicks,
  metrics.cost_micros AS cost_micros,
  metrics.conversions AS conversions,
  metrics.conversions_value AS conversions_value,
  metrics.all_conversions AS all_conversions,
  metrics.all_conversions_value AS all_conversions_value
FROM user_location_view
WHERE campaign.advertising_channel_type = 'PERFORMANCE_MAX'
  AND segments.date BETWEEN '{start_date}' AND '{end_date}'
