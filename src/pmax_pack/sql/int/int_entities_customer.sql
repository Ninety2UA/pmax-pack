-- One atomic statement replaces the run day's partition: MERGE with a
-- constant false condition inserts every source row and deletes the
-- target rows of @as_of, scanning only that partition.
MERGE `{{ project }}.{{ marts_dataset }}.int_entities_customer` AS T
USING (
-- The customer row carries no first-seen or last-seen dates (v_int_entities_
-- customer derives them), so no history scan is needed: the run day's row
-- on a complete snapshot day is the whole input.
SELECT s.snapshot_date, s.account_id, s.descriptive_name, s.currency_code,
  s.time_zone, s.status, s.manager, CAST(NULL AS DATE) AS first_seen_date,
  CAST(NULL AS DATE) AS last_seen_date, 'observed' AS attribute_provenance,
  s.source_run_id, @run_id AS built_by_run_id
FROM {{ raw_latest('entities_customer', 'as_of') }} AS s
JOIN`{{ project }}.{{ marts_dataset }}.int_complete_snapshot_days` AS c
  USING (account_id, snapshot_date)
WHERE s.snapshot_date = @as_of
) AS S
ON FALSE
WHEN NOT MATCHED THEN INSERT ROW
WHEN NOT MATCHED BY SOURCE AND T.snapshot_date = @as_of THEN DELETE;
