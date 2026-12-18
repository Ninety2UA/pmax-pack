-- Products per day, campaign, network and product: the covered load of
-- breakdown_product summed by every returned dimension. A product is its
-- merchant, channel, language, feed label and item id, with the title, brand
-- and type levels Google returned for the day; a field Google left unset
-- stays NULL and is its own key, an empty text stays empty. Measures are kept
-- as Google reported them, nothing is allocated further. Cost is NUMERIC in
-- the account currency, exact to the micro. The campaign comes from the spine
-- as of the day, the currency from the customer snapshot.
BEGIN TRANSACTION;
DELETE FROM `{{ project }}.{{ marts_dataset }}.mart_product` WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of;
INSERT INTO `{{ project }}.{{ marts_dataset }}.mart_product` (
  date, account_id, campaign_id, ad_network_type, product_merchant_id, product_channel,
  product_language, product_feed_label, product_item_id, product_title, product_brand,
  product_type_l1, product_type_l2, product_type_l3, product_type_l4, product_type_l5,
  impressions, clicks, cost, conversions, conversions_value, all_conversions,
  all_conversions_value, currency_code, campaign_name, campaign_status,
  attribute_provenance, run_id
)
WITH facts AS (
  SELECT
    date, account_id, campaign_id, ad_network_type, product_merchant_id, product_channel,
    product_language, product_feed_label, product_item_id, product_title, product_brand,
    product_type_l1, product_type_l2, product_type_l3, product_type_l4, product_type_l5,
    SUM(impressions) AS impressions,
    SUM(clicks) AS clicks,
    SUM(cost_micros) AS cost_micros,
    SUM(conversions) AS conversions,
    SUM(conversions_value) AS conversions_value,
    SUM(all_conversions) AS all_conversions,
    SUM(all_conversions_value) AS all_conversions_value
  FROM {{ raw_latest_load('breakdown_product', 'window') }}
  GROUP BY date, account_id, campaign_id, ad_network_type, product_merchant_id,
    product_channel, product_language, product_feed_label, product_item_id, product_title,
    product_brand, product_type_l1, product_type_l2, product_type_l3, product_type_l4,
    product_type_l5
)
SELECT
  f.date, f.account_id, f.campaign_id, f.ad_network_type, f.product_merchant_id,
  f.product_channel, f.product_language, f.product_feed_label, f.product_item_id,
  f.product_title, f.product_brand, f.product_type_l1, f.product_type_l2,
  f.product_type_l3, f.product_type_l4, f.product_type_l5,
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
