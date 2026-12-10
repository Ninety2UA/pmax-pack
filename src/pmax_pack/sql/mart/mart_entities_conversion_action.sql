-- One atomic statement replaces the run day's partition: MERGE with a
-- constant false condition inserts every source row and deletes the
-- target rows of @as_of, scanning only that partition.
MERGE `{{ project }}.{{ marts_dataset }}.mart_entities_conversion_action` AS T
USING (
SELECT snapshot_date, account_id, conversion_action_id,
  conversion_action_name, category, counting_type, status,
  click_through_lookback_window_days, view_through_lookback_window_days,
  include_in_conversions_metric, conversion_action_type, first_seen_date,
  last_seen_date, inferred_removed, attribute_provenance, @run_id AS run_id
FROM `{{ project }}.{{ marts_dataset }}.v_int_entities_conversion_action`
WHERE snapshot_date = @as_of
) AS S
ON FALSE
WHEN NOT MATCHED THEN INSERT ROW
WHEN NOT MATCHED BY SOURCE AND T.snapshot_date = @as_of THEN DELETE;
