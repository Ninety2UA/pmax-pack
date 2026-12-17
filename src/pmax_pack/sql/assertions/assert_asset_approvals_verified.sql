-- HARD: every account with asset link rows on @as_of has the complete-day
-- marker of @as_of, and the rows that make up each link come from the run
-- the marker names: the link row, the asset row of the same day that gives
-- its text and name, and the asset group row of the same day that gives its
-- name. A reload that stopped part way (the links, the assets or the asset
-- groups replaced, the customer and campaign rows not) would otherwise
-- publish the status of one run with the text or names of another. A link
-- needs its asset row; an asset group row the run did not load is left out
-- of the check and publishes no name. A marker without a run, or a link,
-- asset or group row without one, never verifies. An account without link
-- rows on @as_of passes.
WITH
links AS (
  SELECT account_id, campaign_id, asset_group_id, asset_id, source_run_id
  FROM {{ raw_latest('entities_asset_group_asset', 'as_of', [
    'snapshot_date', 'account_id', 'campaign_id', 'asset_group_id', 'asset_id', 'field_type']) }}
),
assets AS (
  SELECT account_id, campaign_id, asset_group_id, asset_id, source_run_id
  FROM {{ raw_latest('entities_asset', 'as_of', [
    'snapshot_date', 'account_id', 'campaign_id', 'asset_group_id', 'asset_id']) }}
),
asset_groups AS (
  SELECT account_id, campaign_id, asset_group_id, source_run_id
  FROM {{ raw_latest('entities_asset_group', 'as_of', [
    'snapshot_date', 'account_id', 'campaign_id', 'asset_group_id']) }}
),
marker AS (
  SELECT account_id, source_run_id
  FROM `{{ project }}.{{ marts_dataset }}.int_complete_snapshot_days`
  WHERE snapshot_date = @as_of
),
unverified AS (
  SELECT l.account_id
  FROM links AS l
  LEFT JOIN marker AS m ON m.account_id = l.account_id
  LEFT JOIN assets AS a
    ON a.account_id = l.account_id AND a.campaign_id = l.campaign_id
    AND a.asset_group_id = l.asset_group_id AND a.asset_id = l.asset_id
  LEFT JOIN asset_groups AS g
    ON g.account_id = l.account_id AND g.campaign_id = l.campaign_id
    AND g.asset_group_id = l.asset_group_id
  GROUP BY l.account_id
  HAVING COUNTIF(
    m.account_id IS NULL OR m.source_run_id IS NULL
    OR l.source_run_id IS DISTINCT FROM m.source_run_id
    OR a.account_id IS NULL OR a.source_run_id IS DISTINCT FROM m.source_run_id
    OR (g.account_id IS NOT NULL AND g.source_run_id IS DISTINCT FROM m.source_run_id)
  ) > 0
)
SELECT
  COUNT(*) = 0 AS passed,
  COUNT(*) AS observed,
  0 AS expected,
  CONCAT(
    'asset links of the run day, their asset rows and their asset group rows must come '
    'from the run its complete-day marker names',
    IF(COUNT(*) = 0, '', CONCAT('; accounts: ',
      STRING_AGG(CAST(account_id AS STRING), ', ' ORDER BY account_id)))
  ) AS detail
FROM unverified
