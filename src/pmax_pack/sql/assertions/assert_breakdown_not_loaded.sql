-- SOFT: accounts and days of the published range that hold no coverage for a
-- breakdown table. Such a day was never loaded (a rebuild before the first
-- run that fetched the breakdown reports, or a rebuild as of an earlier day):
-- nothing is published for it. The accounts are those of the night's
-- customer snapshot, those with any coverage in the range and those with
-- campaign performance in the range, so a rebuild without a customer
-- snapshot and without coverage still counts its accounts' days.
WITH
coverage AS (
  SELECT table_name, account_id, date
  FROM `{{ project }}.{{ raw_dataset }}.breakdown_coverage`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
),
accounts AS (
  SELECT DISTINCT account_id
  FROM {{ raw_latest('entities_customer', 'as_of') }} AS c
  WHERE c.snapshot_date = @as_of
  UNION DISTINCT
  SELECT DISTINCT account_id FROM coverage
  UNION DISTINCT
  SELECT DISTINCT account_id
  FROM `{{ project }}.{{ marts_dataset }}.mart_performance_campaign`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
),
expected AS (
  SELECT t AS table_name, a.account_id, d AS date
  FROM UNNEST(ARRAY<STRING>[{% for t in breakdown_tables %}'{{ t }}'{{ ", " if not loop.last }}{% endfor %}]) AS t
  CROSS JOIN accounts AS a
  CROSS JOIN UNNEST(GENERATE_DATE_ARRAY(
    DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY),
    DATE_SUB(@as_of, INTERVAL 1 DAY))) AS d
),
per_table AS (
  SELECT e.table_name, COUNT(*) AS days
  FROM expected AS e
  LEFT JOIN coverage AS c
    ON c.table_name = e.table_name AND c.account_id = e.account_id AND c.date = e.date
  WHERE c.table_name IS NULL
  GROUP BY e.table_name
)
SELECT
  COUNT(*) = 0 AS passed,
  IFNULL(SUM(days), 0) AS observed,
  0 AS expected,
  CONCAT(
    'account days of the published range without breakdown coverage are not loaded and publish nothing',
    IF(COUNT(*) = 0, '', CONCAT('; per table: ',
      STRING_AGG(CONCAT(table_name, ' ', CAST(days AS STRING)), ', ' ORDER BY table_name)))
  ) AS detail
FROM per_table
