-- Performance marts are checked over the rebuilt and the published window,
-- whichever is longer: publish copies their rows without grouping.
WITH duplicate_groups AS (
  SELECT COUNT(*) AS row_count
  FROM `{{ project }}.{{ marts_dataset }}.mart_performance_campaign`
  WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ [window_days, reporting_window_days] | max }} DAY) AND @as_of
  GROUP BY date, account_id, campaign_id, metric_basis, ad_network_type,
    conversion_action_id, conversion_action_resource_name
  HAVING COUNT(*) > 1
  UNION ALL
  -- campaign_truth publishes the NETWORK rows without a conversion action key.
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_performance_campaign`
  WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ [window_days, reporting_window_days] | max }} DAY) AND @as_of
    AND metric_basis = 'NETWORK'
  GROUP BY date, account_id, campaign_id, ad_network_type
  HAVING COUNT(*) > 1
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_performance_asset_group`
  WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ [window_days, reporting_window_days] | max }} DAY) AND @as_of
  GROUP BY date, account_id, campaign_id, asset_group_id, metric_basis,
    ad_network_type, conversion_action_id, conversion_action_resource_name
  HAVING COUNT(*) > 1
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_performance_asset`
  WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ [window_days, reporting_window_days] | max }} DAY) AND @as_of
  GROUP BY date, account_id, campaign_id, asset_group_id, asset_id,
    field_type, metric_basis, ad_network_type, conversion_action_id,
    conversion_action_resource_name
  HAVING COUNT(*) > 1
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_placement`
  WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ [window_days, reporting_window_days] | max }} DAY) AND @as_of
  GROUP BY date, account_id, campaign_id, ad_network_type, placement_type, placement,
    display_name, target_url
  HAVING COUNT(*) > 1
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_search_term`
  WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ [window_days, reporting_window_days] | max }} DAY) AND @as_of
  GROUP BY date, account_id, campaign_id, ad_network_type, search_term
  HAVING COUNT(*) > 1
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_country`
  WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ [window_days, reporting_window_days] | max }} DAY) AND @as_of
  GROUP BY date, account_id, campaign_id, ad_network_type, country_criterion_id,
    location_targeted
  HAVING COUNT(*) > 1
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_product`
  WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ [window_days, reporting_window_days] | max }} DAY) AND @as_of
  GROUP BY date, account_id, campaign_id, ad_network_type, product_merchant_id, product_channel,
    product_language, product_feed_label, product_item_id, product_title, product_brand,
    product_type_l1, product_type_l2, product_type_l3, product_type_l4, product_type_l5
  HAVING COUNT(*) > 1
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_product_group`
  WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ [window_days, reporting_window_days] | max }} DAY) AND @as_of
  GROUP BY date, account_id, campaign_id, asset_group_id, ad_network_type, listing_group_filter_id,
    listing_group_type, listing_source
  HAVING COUNT(*) > 1
  UNION ALL
  -- The listing group snapshot has no mart_entities table of its own, and
  -- mart_product_group keeps one row per node, which would hide a duplicate.
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.int_entities_listing_group_filter`
  WHERE snapshot_date = @as_of
  GROUP BY snapshot_date, account_id, campaign_id, asset_group_id, listing_group_filter_id
  HAVING COUNT(*) > 1
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_entities_campaign`
  WHERE snapshot_date = @as_of
  GROUP BY snapshot_date, account_id, campaign_id
  HAVING COUNT(*) > 1
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_entities_asset_group`
  WHERE snapshot_date = @as_of
  GROUP BY snapshot_date, account_id, campaign_id, asset_group_id
  HAVING COUNT(*) > 1
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_entities_asset`
  WHERE snapshot_date = @as_of
  GROUP BY snapshot_date, account_id, campaign_id, asset_group_id,
    asset_id, field_type
  HAVING COUNT(*) > 1
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_asset_approvals`
  WHERE snapshot_date = @as_of
  GROUP BY snapshot_date, account_id, campaign_id, asset_group_id,
    asset_id, field_type
  HAVING COUNT(*) > 1
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_entities_asset_group_signal`
  WHERE snapshot_date = @as_of
  GROUP BY snapshot_date, account_id, campaign_id, asset_group_id,
    signal_resource_name
  HAVING COUNT(*) > 1
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_entities_campaign_asset`
  WHERE snapshot_date = @as_of
  GROUP BY snapshot_date, account_id, campaign_id, asset_resource_name,
    field_type
  HAVING COUNT(*) > 1
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_entities_conversion_action`
  WHERE snapshot_date = @as_of
  GROUP BY snapshot_date, account_id, conversion_action_id
  HAVING COUNT(*) > 1
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_entities_customer`
  WHERE snapshot_date = @as_of
  GROUP BY snapshot_date, account_id
  HAVING COUNT(*) > 1
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_bp_campaign`
  WHERE snapshot_date = @as_of
  GROUP BY snapshot_date, account_id, campaign_id
  HAVING COUNT(*) > 1
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_bp_asset_group`
  WHERE snapshot_date = @as_of
  GROUP BY snapshot_date, account_id, campaign_id, asset_group_id
  HAVING COUNT(*) > 1
  UNION ALL
  SELECT COUNT(*)
  FROM `{{ project }}.{{ marts_dataset }}.mart_bp_extended`
  WHERE snapshot_date = @as_of
  GROUP BY snapshot_date, account_id, campaign_id, asset_group_id
  HAVING COUNT(*) > 1
)
SELECT
  COUNT(*) = 0 AS passed,
  COUNT(*) AS observed,
  0 AS expected,
  'duplicate published-mart grain groups' AS detail
FROM duplicate_groups
