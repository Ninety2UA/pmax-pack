-- SOFT: the product group rows of the published range that product_groups
-- does not publish: subdivisions, nodes without a type, and leaves of the
-- webpage and retail sources. They stay in mart_product_group; the check counts
-- them per account, scope, source and currency, with their cost, and the
-- publish goes on. Cost is never summed across accounts or currencies, and a
-- cost Google left unset is counted as unavailable, not as 0.
WITH
unpublished AS (
  SELECT account_id, node_scope, IFNULL(listing_source, 'NULL') AS listing_source,
    IFNULL(currency_code, 'no currency') AS currency_code,
    COUNT(*) AS row_count, COUNTIF(cost IS NULL) AS uncosted, SUM(cost) AS cost
  FROM `{{ project }}.{{ marts_dataset }}.mart_product_group`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
    AND (node_scope != 'leaf' OR listing_source IS DISTINCT FROM 'SHOPPING')
  GROUP BY account_id, node_scope, listing_source, currency_code
)
SELECT
  COUNT(*) = 0 AS passed,
  IFNULL(SUM(row_count), 0) AS observed,
  0 AS expected,
  CONCAT(
    'product group rows not published (subdivisions, nodes without a type, other sources)',
    IF(COUNT(*) = 0, '', CONCAT('; per account, scope and source: ',
      STRING_AGG(CONCAT('account ', CAST(account_id AS STRING), ' ', node_scope, ' ', listing_source, ' ',
        CAST(row_count AS STRING),
        ' rows, cost ', IFNULL(CONCAT(CAST(cost AS STRING), ' ', currency_code), 'unavailable'),
        IF(uncosted > 0 AND cost IS NOT NULL,
          CONCAT(' (', CAST(uncosted AS STRING), ' rows without a cost)'), '')),
        ', ' ORDER BY account_id, node_scope, listing_source, currency_code)))
  ) AS detail
FROM unpublished
