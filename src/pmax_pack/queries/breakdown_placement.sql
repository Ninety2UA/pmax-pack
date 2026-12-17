SELECT
  customer.id AS account_id,
  campaign.id AS campaign_id,
  campaign.advertising_channel_type AS advertising_channel_type,
  segments.date AS date,
  segments.ad_network_type AS ad_network_type,
  performance_max_placement_view.resource_name AS placement_resource_name,
  performance_max_placement_view.placement_type AS placement_type,
  performance_max_placement_view.placement AS placement,
  performance_max_placement_view.display_name AS display_name,
  performance_max_placement_view.target_url AS target_url,
  metrics.impressions AS impressions
FROM performance_max_placement_view
WHERE campaign.advertising_channel_type = 'PERFORMANCE_MAX'
  AND segments.date BETWEEN '{start_date}' AND '{end_date}'
