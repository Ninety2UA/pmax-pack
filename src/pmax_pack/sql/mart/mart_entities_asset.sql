-- One atomic statement replaces the run day's partition: MERGE with a
-- constant false condition inserts every source row and deletes the
-- target rows of @as_of, scanning only that partition.
MERGE `{{ project }}.{{ marts_dataset }}.mart_entities_asset` AS T
USING (
SELECT snapshot_date, account_id, campaign_id, asset_group_id, asset_id,
  field_type, status, primary_status, primary_status_reasons, source,
  asset_name, asset_type, orientation, text, image_url,
  image_height_pixels, image_width_pixels, video_id, video_title,
  first_seen_date, last_seen_date, inferred_removed,
  attribute_provenance, @run_id AS run_id
FROM `{{ project }}.{{ marts_dataset }}.v_int_entities_asset`
WHERE snapshot_date = @as_of
) AS S
ON FALSE
WHEN NOT MATCHED THEN INSERT ROW
WHEN NOT MATCHED BY SOURCE AND T.snapshot_date = @as_of THEN DELETE;
