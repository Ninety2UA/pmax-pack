-- The listing group tree of each asset group on the run day, with a tombstone
-- on the first complete day a node is gone, as the other entity tables do.
-- The path text joins the node's path dimensions in Google's order; a root has
-- no parent and an empty path (Google's path leaves out the root).
-- One atomic statement replaces the run day's partition: MERGE with a
-- constant false condition inserts every source row and deletes the
-- target rows of @as_of, scanning only that partition.
MERGE `{{ project }}.{{ marts_dataset }}.int_entities_listing_group_filter` AS T
USING (
WITH
bounds AS (
  SELECT s.account_id, s.campaign_id, s.asset_group_id, s.listing_group_filter_id,
    MIN(s.snapshot_date) AS first_seen_date, MAX(s.snapshot_date) AS last_seen_date
  FROM {{ raw_latest('entities_listing_group_filter', 'history') }} AS s
  JOIN `{{ project }}.{{ marts_dataset }}.int_complete_snapshot_days` AS c
    USING (account_id, snapshot_date)
  WHERE s.snapshot_date <= @as_of
  GROUP BY s.account_id, s.campaign_id, s.asset_group_id, s.listing_group_filter_id
),
next_complete AS (
  SELECT b.account_id, b.campaign_id, b.asset_group_id, b.listing_group_filter_id,
    b.first_seen_date, b.last_seen_date, MIN(c.snapshot_date) AS next_complete_date
  FROM bounds AS b
  LEFT JOIN `{{ project }}.{{ marts_dataset }}.int_complete_snapshot_days` AS c
    ON c.account_id = b.account_id AND c.snapshot_date > b.last_seen_date
  GROUP BY b.account_id, b.campaign_id, b.asset_group_id, b.listing_group_filter_id,
    b.first_seen_date, b.last_seen_date
)
SELECT s.snapshot_date, s.account_id, s.campaign_id, s.asset_group_id,
  s.listing_group_filter_id, s.listing_group_type, s.listing_source,
  s.parent_listing_group_filter,
  IFNULL((
    SELECT STRING_AGG(
      CONCAT(d.dimension,
        IF(d.level IS NULL, '', CONCAT(' ', d.level)),
        IF(d.attribute_index IS NULL, '', CONCAT(' ', d.attribute_index)),
        ': ', IF(d.is_everything_else, 'everything else', IFNULL(d.value, ''))),
      ' > ' ORDER BY d.position)
    FROM UNNEST(s.path_dimensions) AS d
  ), '') AS listing_group_path,
  s.parent_listing_group_filter IS NULL AS is_root,
  CAST(NULL AS DATE) AS first_seen_date,
  CAST(NULL AS DATE) AS last_seen_date, FALSE AS inferred_removed,
  'observed' AS attribute_provenance,
  s.source_run_id, @run_id AS built_by_run_id
FROM {{ raw_latest('entities_listing_group_filter', 'as_of') }} AS s
JOIN bounds AS b USING (account_id, campaign_id, asset_group_id, listing_group_filter_id)
JOIN `{{ project }}.{{ marts_dataset }}.int_complete_snapshot_days` AS c
  USING (account_id, snapshot_date)
WHERE s.snapshot_date = @as_of
UNION ALL
SELECT n.next_complete_date, n.account_id, n.campaign_id, n.asset_group_id,
  n.listing_group_filter_id, CAST(NULL AS STRING), CAST(NULL AS STRING),
  CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS BOOL),
  CAST(NULL AS DATE), CAST(NULL AS DATE), TRUE, 'inferred-removed',
  CAST(NULL AS STRING), @run_id
FROM next_complete AS n
WHERE n.next_complete_date = @as_of
) AS S
ON FALSE
WHEN NOT MATCHED THEN INSERT ROW
WHEN NOT MATCHED BY SOURCE AND T.snapshot_date = @as_of THEN DELETE;
