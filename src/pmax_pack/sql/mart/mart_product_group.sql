-- Listing groups per day, asset group, network and node: the covered load of
-- breakdown_product_group summed by every returned dimension, every row kept.
-- node_scope comes from the row's own type: an included or excluded unit is a
-- leaf, a subdivision is a subdivision, a type Google did not return is
-- unknown. The node's path and root flag come from the listing group snapshot
-- at or before the day that is not a tombstone, else the earliest later one,
-- never one after @as_of ('assumed-current'); a path of an earlier snapshot
-- than the day's is 'carried', and a node no snapshot holds has no path
-- ('unavailable'). The asset group name follows the same labels. Campaign and asset group come from their snapshots by
-- the same order, the currency from the customer snapshot. Cost is NUMERIC in
-- the account currency, exact to the micro.
BEGIN TRANSACTION;
DELETE FROM `{{ project }}.{{ marts_dataset }}.mart_product_group` WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of;
INSERT INTO `{{ project }}.{{ marts_dataset }}.mart_product_group` (
  date, account_id, campaign_id, asset_group_id, ad_network_type, listing_group_filter_id,
  listing_group_type, listing_source, node_scope, listing_group_path, is_root,
  impressions, clicks, cost, conversions, conversions_value, all_conversions,
  all_conversions_value, currency_code, campaign_name, campaign_status, asset_group_name,
  attribute_provenance, asset_group_provenance, listing_group_provenance, run_id
)
WITH facts AS (
  SELECT
    date, account_id, campaign_id, asset_group_id, ad_network_type, listing_group_filter_id,
    listing_group_type, listing_source,
    SUM(impressions) AS impressions,
    SUM(clicks) AS clicks,
    SUM(cost_micros) AS cost_micros,
    SUM(conversions) AS conversions,
    SUM(conversions_value) AS conversions_value,
    SUM(all_conversions) AS all_conversions,
    SUM(all_conversions_value) AS all_conversions_value
  FROM {{ raw_latest_load('breakdown_product_group', 'window') }}
  GROUP BY date, account_id, campaign_id, asset_group_id, ad_network_type,
    listing_group_filter_id, listing_group_type, listing_source
),
asset_groups AS (
  SELECT s.date, s.account_id, s.campaign_id, s.asset_group_id, e.asset_group_name,
    CASE
      WHEN e.first_seen_date IS NULL THEN 'unavailable'
      WHEN s.date < e.first_seen_date THEN 'assumed-current'
      WHEN e.attribute_provenance = 'observed' AND e.snapshot_date < s.date THEN 'carried'
      ELSE e.attribute_provenance
    END AS asset_group_provenance
  FROM (SELECT DISTINCT date, account_id, campaign_id, asset_group_id FROM facts) AS s
  LEFT JOIN `{{ project }}.{{ marts_dataset }}.v_int_entities_asset_group` AS e
    ON e.account_id = s.account_id AND e.campaign_id = s.campaign_id
    AND e.asset_group_id = s.asset_group_id AND e.snapshot_date <= @as_of
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY s.date, s.account_id, s.campaign_id, s.asset_group_id
    ORDER BY IF(e.snapshot_date <= s.date, 0, 1),
      IF(e.snapshot_date <= s.date, e.snapshot_date, NULL) DESC,
      e.snapshot_date ASC
  ) = 1
),
nodes AS (
  SELECT s.date, s.account_id, s.asset_group_id, s.listing_group_filter_id,
    e.listing_group_path, e.is_root,
    CASE
      WHEN e.first_seen_date IS NULL THEN 'unavailable'
      WHEN s.date < e.first_seen_date THEN 'assumed-current'
      WHEN e.attribute_provenance = 'observed' AND e.snapshot_date < s.date THEN 'carried'
      ELSE e.attribute_provenance
    END AS listing_group_provenance
  FROM (SELECT DISTINCT date, account_id, asset_group_id, listing_group_filter_id
        FROM facts) AS s
  LEFT JOIN `{{ project }}.{{ marts_dataset }}.v_int_entities_listing_group_filter` AS e
    ON e.account_id = s.account_id AND e.asset_group_id = s.asset_group_id
    AND e.listing_group_filter_id = s.listing_group_filter_id
    AND e.snapshot_date <= @as_of AND NOT e.inferred_removed
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY s.date, s.account_id, s.asset_group_id, s.listing_group_filter_id
    ORDER BY IF(e.snapshot_date <= s.date, 0, 1),
      IF(e.snapshot_date <= s.date, e.snapshot_date, NULL) DESC,
      e.snapshot_date ASC
  ) = 1
)
SELECT
  f.date, f.account_id, f.campaign_id, f.asset_group_id, f.ad_network_type,
  f.listing_group_filter_id, f.listing_group_type, f.listing_source,
  CASE
    WHEN f.listing_group_type IN ('UNIT_INCLUDED', 'UNIT_EXCLUDED') THEN 'leaf'
    WHEN f.listing_group_type = 'SUBDIVISION' THEN 'subdivision'
    ELSE 'unknown'
  END AS node_scope,
  n.listing_group_path, n.is_root,
  f.impressions, f.clicks,
  SAFE_DIVIDE(CAST(f.cost_micros AS NUMERIC), CAST(1000000 AS NUMERIC)) AS cost,
  f.conversions, f.conversions_value, f.all_conversions, f.all_conversions_value,
  c.currency_code, s.campaign_name, s.campaign_status, g.asset_group_name,
  s.attribute_provenance, g.asset_group_provenance, n.listing_group_provenance, @run_id
FROM facts AS f
LEFT JOIN {{ campaign_as_of('facts') }} AS s
  ON s.date = f.date AND s.account_id = f.account_id AND s.campaign_id = f.campaign_id
LEFT JOIN {{ customer_as_of('facts') }} AS c
  ON c.date = f.date AND c.account_id = f.account_id
LEFT JOIN asset_groups AS g
  ON g.date = f.date AND g.account_id = f.account_id AND g.campaign_id = f.campaign_id
  AND g.asset_group_id = f.asset_group_id
LEFT JOIN nodes AS n
  ON n.date = f.date AND n.account_id = f.account_id AND n.asset_group_id = f.asset_group_id
  AND n.listing_group_filter_id IS NOT DISTINCT FROM f.listing_group_filter_id;
COMMIT TRANSACTION;
