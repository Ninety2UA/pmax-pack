-- Every account and day of the published range for which a breakdown table
-- holds coverage: the breakdown tables share one coverage run, each table has
-- one coverage row, and the raw rows of each table are exactly the rows that
-- coverage row counts, all of its run. It fails on a day covered for some of
-- the tables and not the others, on two runs for one account and day, on a
-- second coverage row, on a raw row of another run than its coverage row or
-- without one, on a count that differs, and on coverage of a table the pack
-- does not publish. A day no table has coverage for was never loaded: it
-- passes here, publishes nothing, and the SOFT assert_breakdown_not_loaded
-- counts it.
WITH
coverage AS (
  SELECT table_name, account_id, date, run_id, row_count
  FROM `{{ project }}.{{ raw_dataset }}.breakdown_coverage`
  WHERE date BETWEEN
      DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
      AND DATE_SUB(@as_of, INTERVAL 1 DAY)
),
raw_rows AS (
  SELECT * FROM {{ breakdown_raw_counts('published') }}
),
per_day AS (
  SELECT account_id, date,
    COUNT(DISTINCT table_name) AS tables,
    COUNT(DISTINCT run_id) AS runs
  FROM coverage
  GROUP BY account_id, date
),
violations AS (
  SELECT 'coverage of a table that is not published' AS kind
  FROM coverage
  WHERE table_name NOT IN UNNEST(ARRAY<STRING>[{% for t in breakdown_tables %}'{{ t }}'{{ ", " if not loop.last }}{% endfor %}])
  UNION ALL
  SELECT 'second coverage row'
  FROM coverage
  GROUP BY table_name, account_id, date
  HAVING COUNT(*) > 1
  UNION ALL
  SELECT 'covered for some tables only'
  FROM per_day
  WHERE tables != {{ breakdown_tables | length }}
  UNION ALL
  SELECT 'two coverage runs'
  FROM per_day
  WHERE runs > 1
  UNION ALL
  SELECT 'raw rows without their coverage run'
  FROM raw_rows AS r
  LEFT JOIN coverage AS c
    ON c.table_name = r.table_name AND c.account_id = r.account_id
    AND c.date = r.date AND c.run_id = r.run_id
  WHERE c.table_name IS NULL
  UNION ALL
  SELECT 'raw count differs from the coverage count'
  FROM coverage AS c
  LEFT JOIN raw_rows AS r
    ON r.table_name = c.table_name AND r.account_id = c.account_id
    AND r.date = c.date AND r.run_id = c.run_id
  WHERE IFNULL(r.raw_count, 0) != c.row_count
)
SELECT
  COUNT(*) = 0 AS passed,
  COUNT(*) AS observed,
  0 AS expected,
  CONCAT(
    'every covered account and day of the published range must have one coverage run for all breakdown tables and raw rows equal to its counts',
    IF(COUNT(*) = 0, '', CONCAT('; found: ', STRING_AGG(DISTINCT kind, ', ')))
  ) AS detail
FROM violations
