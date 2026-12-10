-- A day counts as a complete snapshot for an account only when the latest
-- customer row and at least one latest campaign row come from the same load
-- run. A raw load that failed part way (the customer table written, the
-- campaign table not) therefore cannot mark the day complete, and the entity
-- builds cannot read campaigns missing from that load as removals.
-- One atomic statement replaces the run day's partition: MERGE with a
-- constant false condition inserts every source row and deletes the
-- target rows of @as_of, scanning only that partition.
MERGE `{{ project }}.{{ marts_dataset }}.int_complete_snapshot_days` AS T
USING (
SELECT c.account_id, c.snapshot_date, c.source_run_id, @run_id AS built_by_run_id
FROM {{ raw_latest('entities_customer', 'as_of') }} AS c
WHERE c.snapshot_date = @as_of
  AND EXISTS (
    SELECT 1
    FROM {{ raw_latest('entities_campaign', 'as_of') }} AS k
    WHERE k.snapshot_date = @as_of
      AND k.account_id = c.account_id
      AND k.source_run_id = c.source_run_id
  )
) AS S
ON FALSE
WHEN NOT MATCHED THEN INSERT ROW
WHEN NOT MATCHED BY SOURCE AND T.snapshot_date = @as_of THEN DELETE;
