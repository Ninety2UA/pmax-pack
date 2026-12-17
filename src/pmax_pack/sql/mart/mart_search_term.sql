-- Search terms per day, campaign, network and term: the covered load of
-- breakdown_search_term summed by every returned dimension. Terms keep the
-- case and spacing Google returned; an unset term stays NULL and is its own
-- key. A measure Google left unset on every row of a key stays NULL. Cost is
-- NUMERIC in the account currency, exact to the micro. The campaign comes
-- from the spine as of the day, the currency from the customer snapshot.
BEGIN TRANSACTION;
DELETE FROM `{{ project }}.{{ marts_dataset }}.mart_search_term` WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of;
INSERT INTO `{{ project }}.{{ marts_dataset }}.mart_search_term` (
  date, account_id, campaign_id, ad_network_type, search_term,
  impressions, clicks, cost, conversions, conversions_value, all_conversions,
  all_conversions_value, currency_code, campaign_name, campaign_status,
  attribute_provenance, run_id
)
WITH facts AS (
  SELECT
    date, account_id, campaign_id, ad_network_type, search_term,
    SUM(impressions) AS impressions,
    SUM(clicks) AS clicks,
    SUM(cost_micros) AS cost_micros,
    SUM(conversions) AS conversions,
    SUM(conversions_value) AS conversions_value,
    SUM(all_conversions) AS all_conversions,
    SUM(all_conversions_value) AS all_conversions_value
  FROM {{ raw_latest_load('breakdown_search_term', 'window') }}
  GROUP BY date, account_id, campaign_id, ad_network_type, search_term
)
SELECT
  f.date, f.account_id, f.campaign_id, f.ad_network_type, f.search_term,
  f.impressions, f.clicks,
  SAFE_DIVIDE(CAST(f.cost_micros AS NUMERIC), CAST(1000000 AS NUMERIC)) AS cost,
  f.conversions, f.conversions_value, f.all_conversions, f.all_conversions_value,
  c.currency_code, s.campaign_name, s.campaign_status, s.attribute_provenance, @run_id
FROM facts AS f
LEFT JOIN {{ campaign_as_of('facts') }} AS s
  ON s.date = f.date AND s.account_id = f.account_id AND s.campaign_id = f.campaign_id
LEFT JOIN {{ customer_as_of('facts') }} AS c
  ON c.date = f.date AND c.account_id = f.account_id;
COMMIT TRANSACTION;
