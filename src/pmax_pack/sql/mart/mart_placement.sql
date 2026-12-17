-- Placements per day, campaign, network and placement: the covered load of
-- breakdown_placement summed by every returned dimension, so two source rows
-- that share a key add up. An unset placement, name or URL stays NULL and is
-- its own key. The campaign comes from the spine as of the day.
BEGIN TRANSACTION;
DELETE FROM `{{ project }}.{{ marts_dataset }}.mart_placement` WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of;
INSERT INTO `{{ project }}.{{ marts_dataset }}.mart_placement` (
  date, account_id, campaign_id, ad_network_type, placement_type, placement,
  display_name, target_url, impressions, campaign_name, campaign_status,
  attribute_provenance, run_id
)
WITH facts AS (
  SELECT
    date, account_id, campaign_id, ad_network_type, placement_type, placement,
    display_name, target_url,
    SUM(impressions) AS impressions
  FROM {{ raw_latest_load('breakdown_placement', 'window') }}
  GROUP BY date, account_id, campaign_id, ad_network_type, placement_type, placement,
    display_name, target_url
)
SELECT
  f.date, f.account_id, f.campaign_id, f.ad_network_type, f.placement_type, f.placement,
  f.display_name, f.target_url, f.impressions, s.campaign_name, s.campaign_status,
  s.attribute_provenance, @run_id
FROM facts AS f
LEFT JOIN {{ campaign_as_of('facts') }} AS s
  ON s.date = f.date AND s.account_id = f.account_id AND s.campaign_id = f.campaign_id;
COMMIT TRANSACTION;
