-- SOFT: an account whose breakdown coverage in the published range comes
-- from another run than the load run of its newest complete snapshot day.
-- That is the state after a night that failed between the family E swap and
-- the other loads: the breakdown tables and the other tables then come from
-- two fetches until the next run. The newest complete day is looked up
-- through @as_of with no lower bound, so a marker older than the window still
-- counts; an account with coverage and no complete day at all cannot be
-- verified and warns on its own.
WITH
newest AS (
  SELECT account_id, source_run_id
  FROM `{{ project }}.{{ marts_dataset }}.int_complete_snapshot_days`
  WHERE snapshot_date <= @as_of
  QUALIFY ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY snapshot_date DESC) = 1
),
covered AS (
  SELECT DISTINCT account_id, run_id
  FROM `{{ project }}.{{ raw_dataset }}.breakdown_coverage`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND @as_of
),
judged AS (
  SELECT DISTINCT c.account_id,
    IF(n.account_id IS NULL, 'unverified', 'mismatched') AS kind
  FROM covered AS c
  LEFT JOIN newest AS n ON n.account_id = c.account_id
  WHERE n.account_id IS NULL OR c.run_id != n.source_run_id
)
SELECT
  COUNT(*) = 0 AS passed,
  COUNT(*) AS observed,
  0 AS expected,
  CONCAT(
    'breakdown coverage must come from the load run of the newest complete snapshot day of each account',
    IFNULL(CONCAT('; accounts: ',
      STRING_AGG(IF(kind = 'mismatched', CAST(account_id AS STRING), NULL), ', '
        ORDER BY account_id)), ''),
    IFNULL(CONCAT('; accounts without a complete snapshot day through as_of: ',
      STRING_AGG(IF(kind = 'unverified', CAST(account_id AS STRING), NULL), ', '
        ORDER BY account_id)), '')
  ) AS detail
FROM judged
