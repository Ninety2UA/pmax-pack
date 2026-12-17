SELECT
  customer.id AS account_id,
  campaign.id AS campaign_id,
  asset_group.id AS asset_group_id,
  asset_group_listing_group_filter.id AS listing_group_filter_id,
  asset_group_listing_group_filter.type AS listing_group_type,
  asset_group_listing_group_filter.listing_source AS listing_source,
  asset_group_listing_group_filter.parent_listing_group_filter AS parent_listing_group_filter,
  asset_group_listing_group_filter.path AS path_dimensions
FROM asset_group_listing_group_filter
WHERE campaign.advertising_channel_type = 'PERFORMANCE_MAX'
