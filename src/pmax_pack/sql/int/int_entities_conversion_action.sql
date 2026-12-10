-- primary_for_goal is the last column; the deploy migration adds it to tables
-- created before it.
-- One atomic statement replaces the run day's partition: MERGE with a
-- constant false condition inserts every source row and deletes the
-- target rows of @as_of, scanning only that partition.
MERGE `{{ project }}.{{ marts_dataset }}.int_entities_conversion_action` AS T
USING (
WITH
bounds AS (
  SELECT s.account_id, s.conversion_action_id,
    MIN(s.snapshot_date) AS first_seen_date,
    MAX(s.snapshot_date) AS last_seen_date
  FROM {{ raw_latest('entities_conversion_action', 'history') }} AS s
  JOIN `{{ project }}.{{ marts_dataset }}.int_complete_snapshot_days` AS c
    USING (account_id, snapshot_date)
  WHERE s.snapshot_date <= @as_of
  GROUP BY s.account_id, s.conversion_action_id
),
next_complete AS (
  SELECT b.account_id, b.conversion_action_id, b.first_seen_date,
    b.last_seen_date, MIN(c.snapshot_date) AS next_complete_date
  FROM bounds AS b
  LEFT JOIN `{{ project }}.{{ marts_dataset }}.int_complete_snapshot_days` AS c
    ON c.account_id = b.account_id AND c.snapshot_date > b.last_seen_date
  GROUP BY b.account_id, b.conversion_action_id, b.first_seen_date, b.last_seen_date
)
SELECT s.snapshot_date, s.account_id, s.conversion_action_id,
  s.conversion_action_name, s.category, s.counting_type, s.status,
  s.click_through_lookback_window_days, s.view_through_lookback_window_days,
  s.include_in_conversions_metric, s.conversion_action_type,
  CAST(NULL AS DATE) AS first_seen_date,
  CAST(NULL AS DATE) AS last_seen_date, FALSE AS inferred_removed,
  'observed' AS attribute_provenance,
  s.source_run_id, @run_id AS built_by_run_id,
  -- Read by name from the raw row, not as a column: the pipeline must rebuild
  -- from a raw table loaded before the field existed (a release verified in
  -- the twin datasets before the deploy, or a rebuild between the migration
  -- and the first nightly load). That row has no such key and yields NULL.
  SAFE_CAST(JSON_VALUE(TO_JSON_STRING(s), '$.primary_for_goal') AS BOOL)
    AS primary_for_goal
FROM {{ raw_latest('entities_conversion_action', 'as_of') }} AS s
JOIN bounds AS b USING (account_id, conversion_action_id)
JOIN `{{ project }}.{{ marts_dataset }}.int_complete_snapshot_days` AS c
  USING (account_id, snapshot_date)
WHERE s.snapshot_date = @as_of
UNION ALL
SELECT n.next_complete_date, n.account_id, n.conversion_action_id,
  CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING), 'REMOVED',
  CAST(NULL AS INT64), CAST(NULL AS INT64), CAST(NULL AS BOOL),
  CAST(NULL AS STRING), CAST(NULL AS DATE), CAST(NULL AS DATE), TRUE,
  'inferred-removed', CAST(NULL AS STRING), @run_id, CAST(NULL AS BOOL)
FROM next_complete AS n
WHERE n.next_complete_date = @as_of
) AS S
ON FALSE
WHEN NOT MATCHED THEN INSERT ROW
WHEN NOT MATCHED BY SOURCE AND T.snapshot_date = @as_of THEN DELETE;
