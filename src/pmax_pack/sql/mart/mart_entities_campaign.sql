-- One atomic statement replaces the run day's partition: MERGE with a
-- constant false condition inserts every source row and deletes the
-- target rows of @as_of, scanning only that partition.
MERGE `{{ project }}.{{ marts_dataset }}.mart_entities_campaign` AS T
USING (
SELECT snapshot_date, account_id, campaign_id, campaign_name, status,
  primary_status, primary_status_reasons, advertising_channel_type,
  asset_automation_settings, positive_geo_target_type,
  negative_geo_target_type, start_date_time, end_date_time, budget_id,
  SAFE_DIVIDE(CAST(budget_amount_micros AS NUMERIC), CAST(1000000 AS NUMERIC))
    AS budget_amount,
  budget_explicitly_shared, budget_period, url_expansion_opt_out,
  first_seen_date, last_seen_date, inferred_removed,
  attribute_provenance, @run_id AS run_id
FROM `{{ project }}.{{ marts_dataset }}.v_int_entities_campaign`
WHERE snapshot_date = @as_of
) AS S
ON FALSE
WHEN NOT MATCHED THEN INSERT ROW
WHEN NOT MATCHED BY SOURCE AND T.snapshot_date = @as_of THEN DELETE;
