-- A campaign serving with a budget at the start of the last complete day
-- (the run day's partial day is never judged) must report cost on that day.
-- Status and cost belong to the same day, as in the report's anomaly list.
WITH
campaigns AS (
  SELECT
    account_id,
    campaign_id,
    ANY_VALUE(status) AS status,
    MAX(budget_amount) AS budget_amount
  FROM `{{ project }}.{{ marts_dataset }}.mart_entities_campaign`
  WHERE snapshot_date = DATE_SUB(@as_of, INTERVAL 1 DAY)
    AND NOT inferred_removed
  GROUP BY account_id, campaign_id
),
cost AS (
  SELECT account_id, campaign_id, SUM(network_cost) AS cost
  FROM `{{ project }}.{{ marts_dataset }}.mart_performance_campaign`
  WHERE date = DATE_SUB(@as_of, INTERVAL 1 DAY)
    AND metric_basis = 'NETWORK'
  GROUP BY account_id, campaign_id
),
violations AS (
  SELECT 1 AS violation
  FROM campaigns AS c
  LEFT JOIN cost AS p USING (account_id, campaign_id)
  WHERE c.status = 'ENABLED'
    AND c.budget_amount > 0
    AND COALESCE(p.cost, 0) = 0
)
SELECT
  COUNT(*) = 0 AS passed,
  COUNT(*) AS observed,
  0 AS expected,
  'serving campaigns with budget should not report zero cost on the last complete day' AS detail
FROM violations
