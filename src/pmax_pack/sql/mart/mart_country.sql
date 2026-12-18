-- Countries per day, campaign, network, user country and targeting: the
-- covered load of breakdown_country summed by every returned dimension. An
-- unset country id or targeting flag stays NULL and is its own key. Country
-- code and name come from the account's country list of @as_of, joined on the
-- account and the id; an id the list does not hold keeps its id with an empty
-- code and name. Cost is NUMERIC in the account currency, exact to the micro.
BEGIN TRANSACTION;
DELETE FROM `{{ project }}.{{ marts_dataset }}.mart_country` WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of;
INSERT INTO `{{ project }}.{{ marts_dataset }}.mart_country` (
  date, account_id, campaign_id, ad_network_type, country_criterion_id, location_targeted,
  country_code, country_name, impressions, clicks, cost, conversions, conversions_value,
  all_conversions, all_conversions_value, currency_code, campaign_name, campaign_status,
  attribute_provenance, run_id
)
WITH facts AS (
  SELECT
    date, account_id, campaign_id, ad_network_type, country_criterion_id, location_targeted,
    SUM(impressions) AS impressions,
    SUM(clicks) AS clicks,
    SUM(cost_micros) AS cost_micros,
    SUM(conversions) AS conversions,
    SUM(conversions_value) AS conversions_value,
    SUM(all_conversions) AS all_conversions,
    SUM(all_conversions_value) AS all_conversions_value
  FROM {{ raw_latest_load('breakdown_country', 'window') }}
  GROUP BY date, account_id, campaign_id, ad_network_type, country_criterion_id,
    location_targeted
),
countries AS (
  SELECT account_id, country_criterion_id, country_code, country_name
  FROM {{ raw_latest('entities_geo_target_country', 'as_of') }}
)
SELECT
  f.date, f.account_id, f.campaign_id, f.ad_network_type, f.country_criterion_id,
  f.location_targeted, g.country_code, g.country_name, f.impressions, f.clicks,
  SAFE_DIVIDE(CAST(f.cost_micros AS NUMERIC), CAST(1000000 AS NUMERIC)) AS cost,
  f.conversions, f.conversions_value, f.all_conversions, f.all_conversions_value,
  c.currency_code, s.campaign_name, s.campaign_status, s.attribute_provenance, @run_id
FROM facts AS f
LEFT JOIN countries AS g
  ON g.account_id = f.account_id AND g.country_criterion_id = f.country_criterion_id
LEFT JOIN {{ campaign_as_of('facts') }} AS s
  ON s.date = f.date AND s.account_id = f.account_id AND s.campaign_id = f.campaign_id
LEFT JOIN {{ customer_as_of('facts') }} AS c
  ON c.date = f.date AND c.account_id = f.account_id;
COMMIT TRANSACTION;
