-- Publish complete click days as one generation after validation.
-- The non-session query rolls back on an uncaught error.
-- Each INSERT copies its mart rows as they are, with no grouping: the HARD
-- assert_unique_keys and assert_cohort_integrity prove one row per published
-- key over the whole published window before this step runs.
BEGIN TRANSACTION;

TRUNCATE TABLE `{{ project }}.{{ reporting_dataset }}.performance_campaign`;
INSERT INTO `{{ project }}.{{ reporting_dataset }}.performance_campaign` (
  date,
  account_id,
  campaign_id,
  campaign_name,
  campaign_status,
  metric_basis,
  ad_network_type,
  conversion_action_id,
  conversion_action_resource_name,
  conversion_action_name,
  currency_code,
  attribute_provenance,
  network_impressions,
  network_clicks,
  network_cost,
  network_conversions,
  network_conversions_value,
  network_all_conversions,
  network_all_conversions_value,
  action_conversions,
  action_conversions_value,
  action_all_conversions,
  action_all_conversions_value,
  as_of,
  run_id
)
SELECT
  date,
  account_id,
  campaign_id,
  campaign_name,
  campaign_status,
  metric_basis,
  ad_network_type,
  conversion_action_id,
  conversion_action_resource_name,
  conversion_action_name,
  currency_code,
  attribute_provenance,
  network_impressions,
  network_clicks,
  network_cost,
  network_conversions,
  network_conversions_value,
  network_all_conversions,
  network_all_conversions_value,
  action_conversions,
  action_conversions_value,
  action_all_conversions,
  action_all_conversions_value,
  @as_of AS as_of,
  @run_id AS run_id
FROM `{{ project }}.{{ marts_dataset }}.mart_performance_campaign`
WHERE date BETWEEN
  DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
  AND DATE_SUB(@as_of, INTERVAL 1 DAY);

TRUNCATE TABLE `{{ project }}.{{ reporting_dataset }}.performance_asset_group`;
INSERT INTO `{{ project }}.{{ reporting_dataset }}.performance_asset_group` (
  date,
  account_id,
  campaign_id,
  asset_group_id,
  asset_group_name,
  asset_group_status,
  asset_group_primary_status,
  ad_strength,
  metric_basis,
  ad_network_type,
  conversion_action_id,
  conversion_action_resource_name,
  conversion_action_name,
  currency_code,
  attribute_provenance,
  network_impressions,
  network_clicks,
  network_cost,
  network_conversions,
  network_conversions_value,
  action_conversions,
  action_conversions_value,
  network_all_conversions,
  network_all_conversions_value,
  action_all_conversions,
  action_all_conversions_value,
  as_of,
  run_id
)
SELECT
  date,
  account_id,
  campaign_id,
  asset_group_id,
  asset_group_name,
  asset_group_status,
  asset_group_primary_status,
  ad_strength,
  metric_basis,
  ad_network_type,
  conversion_action_id,
  conversion_action_resource_name,
  conversion_action_name,
  currency_code,
  attribute_provenance,
  network_impressions,
  network_clicks,
  network_cost,
  network_conversions,
  network_conversions_value,
  action_conversions,
  action_conversions_value,
  network_all_conversions,
  network_all_conversions_value,
  action_all_conversions,
  action_all_conversions_value,
  @as_of AS as_of,
  @run_id AS run_id
FROM `{{ project }}.{{ marts_dataset }}.mart_performance_asset_group`
WHERE date BETWEEN
  DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
  AND DATE_SUB(@as_of, INTERVAL 1 DAY);

TRUNCATE TABLE `{{ project }}.{{ reporting_dataset }}.performance_asset`;
INSERT INTO `{{ project }}.{{ reporting_dataset }}.performance_asset` (
  date,
  account_id,
  campaign_id,
  asset_group_id,
  asset_id,
  metric_basis,
  ad_network_type,
  conversion_action_id,
  conversion_action_resource_name,
  conversion_action_name,
  field_type,
  asset_status,
  asset_primary_status,
  asset_type,
  currency_code,
  attribute_provenance,
  network_impressions,
  network_clicks,
  network_cost,
  network_conversions,
  network_conversions_value,
  action_conversions,
  action_conversions_value,
  network_all_conversions,
  network_all_conversions_value,
  action_all_conversions,
  action_all_conversions_value,
  as_of,
  run_id
)
SELECT
  date,
  account_id,
  campaign_id,
  asset_group_id,
  asset_id,
  metric_basis,
  ad_network_type,
  conversion_action_id,
  conversion_action_resource_name,
  conversion_action_name,
  field_type,
  asset_status,
  asset_primary_status,
  asset_type,
  currency_code,
  attribute_provenance,
  network_impressions,
  network_clicks,
  network_cost,
  network_conversions,
  network_conversions_value,
  action_conversions,
  action_conversions_value,
  network_all_conversions,
  network_all_conversions_value,
  action_all_conversions,
  action_all_conversions_value,
  @as_of AS as_of,
  @run_id AS run_id
FROM `{{ project }}.{{ marts_dataset }}.mart_performance_asset`
WHERE date BETWEEN
  DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
  AND DATE_SUB(@as_of, INTERVAL 1 DAY);

TRUNCATE TABLE `{{ project }}.{{ reporting_dataset }}.asset_performance`;
INSERT INTO `{{ project }}.{{ reporting_dataset }}.asset_performance` (
  date,
  account_id,
  campaign_id,
  asset_group_id,
  asset_id,
  metric_basis,
  ad_network_type,
  conversion_action_id,
  conversion_action_resource_name,
  conversion_action_name,
  field_type,
  asset_status,
  asset_primary_status,
  asset_primary_status_reasons_text,
  asset_name,
  asset_type,
  orientation,
  text,
  image_url,
  image_height_pixels,
  image_width_pixels,
  video_id,
  video_title,
  currency_code,
  attribute_provenance,
  network_impressions,
  network_clicks,
  network_cost,
  network_conversions,
  network_conversions_value,
  action_conversions,
  action_conversions_value,
  network_all_conversions,
  network_all_conversions_value,
  action_all_conversions,
  action_all_conversions_value,
  as_of,
  run_id
)
SELECT
  date,
  account_id,
  campaign_id,
  asset_group_id,
  asset_id,
  metric_basis,
  ad_network_type,
  conversion_action_id,
  conversion_action_resource_name,
  conversion_action_name,
  field_type,
  asset_status,
  asset_primary_status,
  ARRAY_TO_STRING(asset_primary_status_reasons, ', ') AS asset_primary_status_reasons_text,
  asset_name,
  asset_type,
  orientation,
  text,
  image_url,
  image_height_pixels,
  image_width_pixels,
  video_id,
  video_title,
  currency_code,
  attribute_provenance,
  network_impressions,
  network_clicks,
  network_cost,
  network_conversions,
  network_conversions_value,
  action_conversions,
  action_conversions_value,
  network_all_conversions,
  network_all_conversions_value,
  action_all_conversions,
  action_all_conversions_value,
  @as_of AS as_of,
  @run_id AS run_id
FROM `{{ project }}.{{ marts_dataset }}.mart_performance_asset`
WHERE date BETWEEN
  DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
  AND DATE_SUB(@as_of, INTERVAL 1 DAY);

TRUNCATE TABLE `{{ project }}.{{ reporting_dataset }}.campaign_truth`;
INSERT INTO `{{ project }}.{{ reporting_dataset }}.campaign_truth` (
  date,
  account_id,
  campaign_id,
  campaign_name,
  campaign_status,
  ad_network_type,
  currency_code,
  attribute_provenance,
  impressions,
  clicks,
  cost,
  conversions,
  conversions_value,
  all_conversions,
  all_conversions_value,
  as_of,
  run_id
)
SELECT
  date,
  account_id,
  campaign_id,
  campaign_name,
  campaign_status,
  ad_network_type,
  currency_code,
  attribute_provenance,
  network_impressions AS impressions,
  network_clicks AS clicks,
  network_cost AS cost,
  network_conversions AS conversions,
  network_conversions_value AS conversions_value,
  network_all_conversions AS all_conversions,
  network_all_conversions_value AS all_conversions_value,
  @as_of AS as_of,
  @run_id AS run_id
FROM `{{ project }}.{{ marts_dataset }}.mart_performance_campaign`
WHERE date BETWEEN
  DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
  AND DATE_SUB(@as_of, INTERVAL 1 DAY)
  AND metric_basis = 'NETWORK';

TRUNCATE TABLE `{{ project }}.{{ reporting_dataset }}.cohort_campaign`;
INSERT INTO `{{ project }}.{{ reporting_dataset }}.cohort_campaign` (
  click_date,
  account_id,
  campaign_id,
  ad_network_type,
  metric_basis,
  conversion_action_id,
  conversion_action_resource_name,
  conversion_action_name,
  cohort_day,
  is_window_rung,
  cohort_label,
  window_days,
  window_provenance,
  provenance,
  unavailable_reason,
  maturity,
  observed_through,
  click_day_cost,
  cohorted_conversions,
  cohorted_value,
  unknown_lag_conversions,
  unknown_lag_value,
  stale_cell_count,
  missing_cost_cell_count,
  as_of,
  run_id,
  cohort_counting
)
SELECT
  click_date,
  account_id,
  campaign_id,
  ad_network_type,
  metric_basis,
  conversion_action_id,
  conversion_action_resource_name,
  conversion_action_name,
  cohort_day,
  is_window_rung,
  cohort_label,
  window_days,
  window_provenance,
  provenance,
  unavailable_reason,
  maturity,
  observed_through,
  click_day_cost,
  cohorted_conversions,
  cohorted_value,
  unknown_lag_conversions,
  unknown_lag_value,
  stale_cell_count,
  missing_cost_cell_count,
  @as_of AS as_of,
  @run_id AS run_id,
  cohort_counting
FROM `{{ project }}.{{ marts_dataset }}.mart_cohort_campaign`
WHERE click_date BETWEEN
  DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
  AND DATE_SUB(@as_of, INTERVAL 1 DAY)
  AND click_day_cost IS NOT NULL
  -- An unknown window (NULL) keeps the fixed ages up to the reporting window.
  AND cohort_day <= LEAST(COALESCE(window_days, {{ reporting_window_days }}),
    {{ reporting_window_days }})
  AND (
    cohort_day IN ({{ cohort_days | join(', ') }})
    OR (is_window_rung
      AND cohort_day = LEAST(window_days, {{ reporting_window_days }}))
  )
  AND cohort_day > 0;

TRUNCATE TABLE `{{ project }}.{{ reporting_dataset }}.cohort_asset_group`;
INSERT INTO `{{ project }}.{{ reporting_dataset }}.cohort_asset_group` (
  click_date,
  account_id,
  campaign_id,
  asset_group_id,
  ad_network_type,
  metric_basis,
  conversion_action_id,
  conversion_action_resource_name,
  conversion_action_name,
  cohort_day,
  is_window_rung,
  cohort_label,
  window_days,
  window_provenance,
  provenance,
  unavailable_reason,
  maturity,
  observed_through,
  click_day_cost,
  cohorted_conversions,
  cohorted_value,
  unknown_lag_conversions,
  unknown_lag_value,
  stale_cell_count,
  missing_cost_cell_count,
  as_of,
  run_id,
  cohort_counting
)
SELECT
  click_date,
  account_id,
  campaign_id,
  asset_group_id,
  ad_network_type,
  metric_basis,
  conversion_action_id,
  conversion_action_resource_name,
  conversion_action_name,
  cohort_day,
  is_window_rung,
  cohort_label,
  window_days,
  window_provenance,
  provenance,
  unavailable_reason,
  maturity,
  observed_through,
  click_day_cost,
  cohorted_conversions,
  cohorted_value,
  unknown_lag_conversions,
  unknown_lag_value,
  stale_cell_count,
  missing_cost_cell_count,
  @as_of AS as_of,
  @run_id AS run_id,
  cohort_counting
FROM `{{ project }}.{{ marts_dataset }}.mart_cohort_asset_group`
WHERE click_date BETWEEN
  DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
  AND DATE_SUB(@as_of, INTERVAL 1 DAY)
  AND click_day_cost IS NOT NULL
  -- An unknown window (NULL) keeps the fixed ages up to the reporting window.
  AND cohort_day <= LEAST(COALESCE(window_days, {{ reporting_window_days }}),
    {{ reporting_window_days }})
  AND (
    cohort_day IN ({{ cohort_days | join(', ') }})
    OR (is_window_rung
      AND cohort_day = LEAST(window_days, {{ reporting_window_days }}))
  )
  AND cohort_day > 0;

TRUNCATE TABLE `{{ project }}.{{ reporting_dataset }}.cohort_asset`;
INSERT INTO `{{ project }}.{{ reporting_dataset }}.cohort_asset` (
  click_date,
  account_id,
  campaign_id,
  asset_group_id,
  asset_id,
  field_type,
  ad_network_type,
  metric_basis,
  conversion_action_id,
  conversion_action_resource_name,
  conversion_action_name,
  cohort_day,
  is_window_rung,
  cohort_label,
  window_days,
  window_provenance,
  provenance,
  unavailable_reason,
  maturity,
  observed_through,
  click_day_cost,
  cohorted_conversions,
  cohorted_value,
  unknown_lag_conversions,
  unknown_lag_value,
  stale_cell_count,
  missing_cost_cell_count,
  as_of,
  run_id,
  cohort_counting
)
SELECT
  click_date,
  account_id,
  campaign_id,
  asset_group_id,
  asset_id,
  field_type,
  ad_network_type,
  metric_basis,
  conversion_action_id,
  conversion_action_resource_name,
  conversion_action_name,
  cohort_day,
  is_window_rung,
  cohort_label,
  window_days,
  window_provenance,
  provenance,
  unavailable_reason,
  maturity,
  observed_through,
  click_day_cost,
  cohorted_conversions,
  cohorted_value,
  unknown_lag_conversions,
  unknown_lag_value,
  stale_cell_count,
  missing_cost_cell_count,
  @as_of AS as_of,
  @run_id AS run_id,
  cohort_counting
FROM `{{ project }}.{{ marts_dataset }}.mart_cohort_asset`
WHERE click_date BETWEEN
  DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
  AND DATE_SUB(@as_of, INTERVAL 1 DAY)
  AND click_day_cost IS NOT NULL
  -- An unknown window (NULL) keeps the fixed ages up to the reporting window.
  AND cohort_day <= LEAST(COALESCE(window_days, {{ reporting_window_days }}),
    {{ reporting_window_days }})
  AND (
    cohort_day IN ({{ cohort_days | join(', ') }})
    OR (is_window_rung
      AND cohort_day = LEAST(window_days, {{ reporting_window_days }}))
  );

TRUNCATE TABLE `{{ project }}.{{ reporting_dataset }}.placements`;
INSERT INTO `{{ project }}.{{ reporting_dataset }}.placements` (
  date,
  account_id,
  campaign_id,
  campaign_name,
  campaign_status,
  ad_network_type,
  placement_type,
  placement,
  display_name,
  target_url,
  attribute_provenance,
  impressions,
  as_of,
  run_id
)
SELECT
  date,
  account_id,
  campaign_id,
  campaign_name,
  campaign_status,
  ad_network_type,
  placement_type,
  placement,
  display_name,
  target_url,
  attribute_provenance,
  impressions,
  @as_of AS as_of,
  @run_id AS run_id
FROM `{{ project }}.{{ marts_dataset }}.mart_placement`
WHERE date BETWEEN
  DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
  AND DATE_SUB(@as_of, INTERVAL 1 DAY);

TRUNCATE TABLE `{{ project }}.{{ reporting_dataset }}.search_terms`;
INSERT INTO `{{ project }}.{{ reporting_dataset }}.search_terms` (
  date,
  account_id,
  campaign_id,
  campaign_name,
  campaign_status,
  ad_network_type,
  search_term,
  currency_code,
  attribute_provenance,
  impressions,
  clicks,
  cost,
  conversions,
  conversions_value,
  all_conversions,
  all_conversions_value,
  as_of,
  run_id
)
SELECT
  date,
  account_id,
  campaign_id,
  campaign_name,
  campaign_status,
  ad_network_type,
  search_term,
  currency_code,
  attribute_provenance,
  impressions,
  clicks,
  cost,
  conversions,
  conversions_value,
  all_conversions,
  all_conversions_value,
  @as_of AS as_of,
  @run_id AS run_id
FROM `{{ project }}.{{ marts_dataset }}.mart_search_term`
WHERE date BETWEEN
  DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
  AND DATE_SUB(@as_of, INTERVAL 1 DAY);

TRUNCATE TABLE `{{ project }}.{{ reporting_dataset }}.countries`;
INSERT INTO `{{ project }}.{{ reporting_dataset }}.countries` (
  date,
  account_id,
  campaign_id,
  campaign_name,
  campaign_status,
  ad_network_type,
  country_criterion_id,
  location_targeted,
  country_code,
  country_name,
  currency_code,
  attribute_provenance,
  impressions,
  clicks,
  cost,
  conversions,
  conversions_value,
  all_conversions,
  all_conversions_value,
  as_of,
  run_id
)
SELECT
  date,
  account_id,
  campaign_id,
  campaign_name,
  campaign_status,
  ad_network_type,
  country_criterion_id,
  location_targeted,
  country_code,
  country_name,
  currency_code,
  attribute_provenance,
  impressions,
  clicks,
  cost,
  conversions,
  conversions_value,
  all_conversions,
  all_conversions_value,
  @as_of AS as_of,
  @run_id AS run_id
FROM `{{ project }}.{{ marts_dataset }}.mart_country`
WHERE date BETWEEN
  DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
  AND DATE_SUB(@as_of, INTERVAL 1 DAY);

-- The products of the published window, as the mart holds them: Google's
-- values, nothing allocated further.
TRUNCATE TABLE `{{ project }}.{{ reporting_dataset }}.products`;
INSERT INTO `{{ project }}.{{ reporting_dataset }}.products` (
  date,
  account_id,
  campaign_id,
  campaign_name,
  campaign_status,
  ad_network_type,
  product_merchant_id,
  product_channel,
  product_language,
  product_feed_label,
  product_item_id,
  product_title,
  product_brand,
  product_type_l1,
  product_type_l2,
  product_type_l3,
  product_type_l4,
  product_type_l5,
  currency_code,
  attribute_provenance,
  impressions,
  clicks,
  cost,
  conversions,
  conversions_value,
  all_conversions,
  all_conversions_value,
  as_of,
  run_id
)
SELECT
  date,
  account_id,
  campaign_id,
  campaign_name,
  campaign_status,
  ad_network_type,
  product_merchant_id,
  product_channel,
  product_language,
  product_feed_label,
  product_item_id,
  product_title,
  product_brand,
  product_type_l1,
  product_type_l2,
  product_type_l3,
  product_type_l4,
  product_type_l5,
  currency_code,
  attribute_provenance,
  impressions,
  clicks,
  cost,
  conversions,
  conversions_value,
  all_conversions,
  all_conversions_value,
  @as_of AS as_of,
  @run_id AS run_id
FROM `{{ project }}.{{ marts_dataset }}.mart_product`
WHERE date BETWEEN
  DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
  AND DATE_SUB(@as_of, INTERVAL 1 DAY);

-- The leaves of the Shopping source of the published window. Subdivisions,
-- nodes without a type and the webpage and retail sources stay in the mart.
TRUNCATE TABLE `{{ project }}.{{ reporting_dataset }}.product_groups`;
INSERT INTO `{{ project }}.{{ reporting_dataset }}.product_groups` (
  date,
  account_id,
  campaign_id,
  campaign_name,
  campaign_status,
  asset_group_id,
  asset_group_name,
  ad_network_type,
  listing_group_filter_id,
  listing_group_type,
  listing_source,
  listing_group_path,
  is_root,
  currency_code,
  attribute_provenance,
  asset_group_provenance,
  listing_group_provenance,
  impressions,
  clicks,
  cost,
  conversions,
  conversions_value,
  all_conversions,
  all_conversions_value,
  as_of,
  run_id
)
SELECT
  date,
  account_id,
  campaign_id,
  campaign_name,
  campaign_status,
  asset_group_id,
  asset_group_name,
  ad_network_type,
  listing_group_filter_id,
  listing_group_type,
  listing_source,
  listing_group_path,
  is_root,
  currency_code,
  attribute_provenance,
  asset_group_provenance,
  listing_group_provenance,
  impressions,
  clicks,
  cost,
  conversions,
  conversions_value,
  all_conversions,
  all_conversions_value,
  @as_of AS as_of,
  @run_id AS run_id
FROM `{{ project }}.{{ marts_dataset }}.mart_product_group`
WHERE date BETWEEN
  DATE_SUB(@as_of, INTERVAL {{ reporting_window_days }} DAY)
  AND DATE_SUB(@as_of, INTERVAL 1 DAY)
  AND node_scope = 'leaf' AND listing_source = 'SHOPPING';

-- The asset links of the @as_of snapshot with their approval state: the
-- table is a snapshot, not a window, so it holds no row of an earlier day.
TRUNCATE TABLE `{{ project }}.{{ reporting_dataset }}.asset_approvals`;
INSERT INTO `{{ project }}.{{ reporting_dataset }}.asset_approvals` (
  snapshot_date,
  account_id,
  campaign_id,
  campaign_name,
  campaign_status,
  asset_group_id,
  asset_group_name,
  asset_id,
  field_type,
  asset_type,
  asset_text_or_name,
  status,
  primary_status,
  primary_status_reasons_text,
  policy_approval_status,
  policy_review_status,
  policy_topics_text,
  policy_topic_count,
  policy_state,
  primary_status_since,
  primary_status_basis,
  policy_approval_status_since,
  policy_approval_status_basis,
  policy_review_status_since,
  policy_review_status_basis,
  as_of,
  run_id
)
SELECT
  m.snapshot_date,
  m.account_id,
  m.campaign_id,
  c.campaign_name,
  c.status AS campaign_status,
  m.asset_group_id,
  g.asset_group_name,
  m.asset_id,
  m.field_type,
  a.asset_type,
  -- gaarf stores an asset text or name Google did not send as empty text,
  -- so an empty label is unavailable, never published as text.
  COALESCE(NULLIF(a.text, ''), NULLIF(a.asset_name, '')) AS asset_text_or_name,
  m.status,
  m.primary_status,
  ARRAY_TO_STRING(m.primary_status_reasons, ', ') AS primary_status_reasons_text,
  m.policy_approval_status,
  m.policy_review_status,
  m.policy_topics_text,
  m.policy_topic_count,
  m.policy_state,
  m.primary_status_since,
  m.primary_status_basis,
  m.policy_approval_status_since,
  m.policy_approval_status_basis,
  m.policy_review_status_since,
  m.policy_review_status_basis,
  @as_of AS as_of,
  @run_id AS run_id
FROM `{{ project }}.{{ marts_dataset }}.mart_asset_approvals` AS m
LEFT JOIN (
  SELECT account_id, campaign_id, campaign_name, status
  FROM `{{ project }}.{{ marts_dataset }}.v_int_entities_campaign`
  WHERE snapshot_date = @as_of
) AS c
  ON c.account_id = m.account_id AND c.campaign_id = m.campaign_id
LEFT JOIN (
  SELECT account_id, campaign_id, asset_group_id, asset_group_name
  FROM `{{ project }}.{{ marts_dataset }}.v_int_entities_asset_group`
  WHERE snapshot_date = @as_of
) AS g
  ON g.account_id = m.account_id AND g.campaign_id = m.campaign_id
  AND g.asset_group_id = m.asset_group_id
LEFT JOIN (
  SELECT account_id, campaign_id, asset_group_id, asset_id, field_type, asset_type, text,
    asset_name
  FROM `{{ project }}.{{ marts_dataset }}.v_int_entities_asset`
  WHERE snapshot_date = @as_of
) AS a
  ON a.account_id = m.account_id AND a.campaign_id = m.campaign_id
  AND a.asset_group_id = m.asset_group_id AND a.asset_id = m.asset_id
  AND a.field_type IS NOT DISTINCT FROM m.field_type
WHERE m.snapshot_date = @as_of;

COMMIT TRANSACTION;
