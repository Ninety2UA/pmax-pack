-- One atomic statement replaces the run day's partition: MERGE with a
-- constant false condition inserts every source row and deletes the
-- target rows of @as_of, scanning only that partition.
MERGE `{{ project }}.{{ marts_dataset }}.int_entities_customer_asset` AS T
USING (
SELECT s.snapshot_date, s.account_id, s.asset_id, s.asset_resource_name,
  s.field_type, s.status, s.primary_status, s.primary_status_reasons,
  s.source_run_id, @run_id AS built_by_run_id
FROM {{ raw_latest('entities_customer_asset', 'as_of') }} AS s
JOIN `{{ project }}.{{ marts_dataset }}.int_complete_snapshot_days` AS c
  USING (account_id, snapshot_date)
WHERE s.snapshot_date = @as_of
) AS S
ON FALSE
WHEN NOT MATCHED THEN INSERT ROW
WHEN NOT MATCHED BY SOURCE AND T.snapshot_date = @as_of THEN DELETE;
