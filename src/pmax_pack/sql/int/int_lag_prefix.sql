-- Family C cohort prefixes at campaign and asset-group grain. All
-- grain-neutral rules are evaluated once in lag_prefix_cells, then projected
-- to the two stable internal tables. Aggregate keys come from the lag buckets
-- and from every family A key with cost: a spending day without a bucket on
-- a basis gets the account-day window from int_lookback_windows (unknown when
-- there is none) and the family A refresh. Its cells hold Google's reported
-- zero only when the family A row reports count 0 and value 0 on that basis;
-- a reported count or value without a lag row, or with lag rows that carry
-- nothing on the basis (with or without cost), leaves every age unavailable.
CREATE TEMP TABLE lag_prefix_cells AS
WITH
configured_days AS (
{% for day in cohort_days if day > 0 %}
  SELECT {{ day }} AS cohort_day{% if not loop.last %} UNION ALL{% endif %}
{% endfor %}
),
timezones AS (
  SELECT account_id, ANY_VALUE(time_zone) AS time_zone
  FROM (
    SELECT account_id, time_zone
    FROM `{{ project }}.{{ marts_dataset }}.int_performance_campaign`
    WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of AND time_zone IS NOT NULL
    UNION ALL
    SELECT account_id, time_zone
    FROM `{{ project }}.{{ marts_dataset }}.int_performance_asset_group`
    WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of AND time_zone IS NOT NULL
  )
  GROUP BY account_id
),
-- The goals migration can leave a campaign-goal-primary action's legacy
-- inclusion flag false even while Google reports it in Conversions. Treat a
-- nonzero family B/C count or value as PRIMARY membership evidence.
primary_action_evidence AS (
  SELECT
    click_date,
    account_id,
    conversion_action_resource_name,
    COUNTIF(COALESCE(conversions, 0) != 0
      OR COALESCE(conversions_value, 0) != 0) > 0 AS has_primary_conversions
  FROM (
    SELECT *
    FROM (
      SELECT
        'campaign' AS grain,
        date AS click_date,
        account_id,
        campaign_id,
        ad_network_type,
        conversion_action_resource_name,
        action_conversions AS conversions,
        action_conversions_value AS conversions_value
      FROM `{{ project }}.{{ marts_dataset }}.int_performance_campaign`
      WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
        AND metric_basis = 'CONVERSION_ACTION'
      UNION ALL
      SELECT
        'campaign',
        date,
        account_id,
        campaign_id,
        ad_network_type,
        conversion_action,
        conversions,
        conversions_value
      FROM {{ raw_latest('lag_campaign', 'window') }}
      WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
      UNION ALL
      SELECT
        'asset_group',
        date,
        account_id,
        campaign_id,
        ad_network_type,
        conversion_action,
        conversions,
        conversions_value
      FROM {{ raw_latest('conv_asset_group', 'window') }}
      WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
      UNION ALL
      SELECT
        'asset_group',
        date,
        account_id,
        campaign_id,
        ad_network_type,
        conversion_action,
        conversions,
        conversions_value
      FROM {{ raw_latest('lag_asset_group', 'window') }}
      WHERE date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
    )
    -- Asset-group rows are evidence only where the campaign tables hold no
    -- row of the action for that day, campaign and network; where they hold
    -- one, the campaign rows decide, as in int_lookback_windows.
    QUALIFY grain = 'campaign' OR COUNTIF(grain = 'campaign') OVER (
      PARTITION BY click_date, account_id, campaign_id, ad_network_type,
        conversion_action_resource_name
    ) = 0
  )
  GROUP BY click_date, account_id, conversion_action_resource_name
),
source_buckets AS (
  SELECT
    'campaign' AS grain,
    b.date AS click_date,
    b.account_id,
    b.campaign_id,
    CAST(NULL AS INT64) AS asset_group_id,
    b.ad_network_type,
    SAFE_CAST(REGEXP_EXTRACT(b.conversion_action, r'/(\d+)$') AS INT64)
      AS conversion_action_id,
    b.conversion_action AS conversion_action_resource_name,
    b.conversion_action_name,
    b.conversion_lag_bucket,
    b.conversions,
    b.conversions_value,
    b.all_conversions,
    b.all_conversions_value,
    DATE(b.loaded_at, COALESCE(t.time_zone, 'UTC')) AS source_refresh_date,
    b.loaded_at AS source_refresh_ts,
    b.source_run_id
  FROM {{ raw_latest('lag_campaign', 'window') }} AS b
  LEFT JOIN timezones AS t USING (account_id)
  WHERE b.date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
  UNION ALL
  SELECT
    'asset_group', b.date, b.account_id, b.campaign_id, b.asset_group_id,
    b.ad_network_type,
    SAFE_CAST(REGEXP_EXTRACT(b.conversion_action, r'/(\d+)$') AS INT64),
    b.conversion_action, b.conversion_action_name, b.conversion_lag_bucket,
    b.conversions, b.conversions_value, b.all_conversions,
    b.all_conversions_value,
    DATE(b.loaded_at, COALESCE(t.time_zone, 'UTC')), b.loaded_at,
    b.source_run_id
  FROM {{ raw_latest('lag_asset_group', 'window') }} AS b
  LEFT JOIN timezones AS t USING (account_id)
  WHERE b.date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
),
-- An action key takes its name from the lookback row of its click day, as
-- the asset cells do, so a name that changes between two lag rows never
-- splits a key. Without a lookback name it takes the first name its lag rows
-- of that day hold at either grain, in sort order.
lag_action_names AS (
  SELECT
    click_date,
    account_id,
    conversion_action_resource_name,
    MIN(conversion_action_name) AS conversion_action_name
  FROM source_buckets
  GROUP BY click_date, account_id, conversion_action_resource_name
),
windows AS (
  SELECT
    click_date,
    account_id,
    metric_basis,
    conversion_action_resource_name,
    conversion_action_name,
    click_through_lookback_window_days,
    window_provenance,
    include_in_conversions_metric
  FROM `{{ project }}.{{ marts_dataset }}.int_lookback_windows`
  WHERE click_date BETWEEN
    DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
),
action_buckets AS (
  SELECT
    b.* REPLACE (
      COALESCE(w.conversion_action_name, n.conversion_action_name)
        AS conversion_action_name
    ),
    CASE b.conversion_lag_bucket
      WHEN 'LESS_THAN_ONE_DAY' THEN 1
      WHEN 'ONE_TO_TWO_DAYS' THEN 2
      WHEN 'TWO_TO_THREE_DAYS' THEN 3
      WHEN 'THREE_TO_FOUR_DAYS' THEN 4
      WHEN 'FOUR_TO_FIVE_DAYS' THEN 5
      WHEN 'FIVE_TO_SIX_DAYS' THEN 6
      WHEN 'SIX_TO_SEVEN_DAYS' THEN 7
      WHEN 'SEVEN_TO_EIGHT_DAYS' THEN 8
      WHEN 'EIGHT_TO_NINE_DAYS' THEN 9
      WHEN 'NINE_TO_TEN_DAYS' THEN 10
      WHEN 'TEN_TO_ELEVEN_DAYS' THEN 11
      WHEN 'ELEVEN_TO_TWELVE_DAYS' THEN 12
      WHEN 'TWELVE_TO_THIRTEEN_DAYS' THEN 13
      WHEN 'THIRTEEN_TO_FOURTEEN_DAYS' THEN 14
      WHEN 'FOURTEEN_TO_TWENTY_ONE_DAYS' THEN 21
      WHEN 'TWENTY_ONE_TO_THIRTY_DAYS' THEN 30
      WHEN 'THIRTY_TO_FORTY_FIVE_DAYS' THEN 45
      WHEN 'FORTY_FIVE_TO_SIXTY_DAYS' THEN 60
      WHEN 'SIXTY_TO_NINETY_DAYS' THEN 90
      ELSE NULL
    END AS bucket_upper_day,
    -- An action without a snapshot has no known window (int_lookback_windows
    -- marks it unavailable); its buckets are capped by the cohort age only.
    w.click_through_lookback_window_days AS action_window_days,
    COALESCE(w.window_provenance, 'unavailable') AS action_window_provenance,
    w.include_in_conversions_metric,
    COALESCE(w.include_in_conversions_metric, FALSE)
      OR COALESCE(p.has_primary_conversions, FALSE) AS contributes_to_primary
  FROM source_buckets AS b
  LEFT JOIN windows AS w
    ON w.click_date = b.click_date
    AND w.account_id = b.account_id
    AND w.metric_basis = 'CONVERSION_ACTION'
    AND w.conversion_action_resource_name = b.conversion_action_resource_name
  LEFT JOIN primary_action_evidence AS p
    ON p.click_date = b.click_date
    AND p.account_id = b.account_id
    AND p.conversion_action_resource_name IS NOT DISTINCT FROM
      b.conversion_action_resource_name
  LEFT JOIN lag_action_names AS n
    ON n.click_date = b.click_date
    AND n.account_id = b.account_id
    AND n.conversion_action_resource_name IS NOT DISTINCT FROM
      b.conversion_action_resource_name
),
-- The first age whose prefix sums a bucket; NULL when no age does (unknown
-- lag, or for a named action a bucket that ends after its window). A bucket
-- inside the action's window counts once it has ended. On PRIMARY and
-- ALL_CONVERSIONS a bucket that starts inside the window and ends after it
-- (a 20-day action's 14 to 21 day bucket) counts from the age at which the
-- action's window closes: every conversion it holds was reported inside
-- that window. A bucket that starts at or after the window is a conversion
-- Google reported all the same, so the aggregate counts it once the bucket
-- has ended and a finished aggregate rung holds what Google's total holds.
-- A bucket that ends after the key's window (a named action's, or the
-- longest of an aggregate's) is counted by no age before the final rung;
-- an uncapped final rung counts it (prefixes).
counted_buckets AS (
  SELECT
    *,
    IF(action_window_days IS NULL OR bucket_upper_day <= action_window_days,
      bucket_upper_day, NULL) AS action_counted_from_day,
    CASE
      WHEN action_window_days IS NULL
        OR bucket_upper_day <= action_window_days THEN bucket_upper_day
      WHEN bucket_lower_day < action_window_days THEN action_window_days
      ELSE bucket_upper_day
    END AS aggregate_counted_from_day
  FROM (
    SELECT
      *,
      CASE conversion_lag_bucket
        WHEN 'FOURTEEN_TO_TWENTY_ONE_DAYS' THEN 14
        WHEN 'TWENTY_ONE_TO_THIRTY_DAYS' THEN 21
        WHEN 'THIRTY_TO_FORTY_FIVE_DAYS' THEN 30
        WHEN 'FORTY_FIVE_TO_SIXTY_DAYS' THEN 45
        WHEN 'SIXTY_TO_NINETY_DAYS' THEN 60
        -- Every other known bucket is one day long.
        ELSE bucket_upper_day - 1
      END AS bucket_lower_day
    FROM action_buckets
  )
),
basis_buckets AS (
  SELECT
    grain, click_date, account_id, campaign_id, asset_group_id,
    ad_network_type, 'CONVERSION_ACTION' AS metric_basis,
    conversion_action_id, conversion_action_resource_name,
    conversion_action_name, bucket_upper_day,
    action_counted_from_day AS counted_from_day, conversions,
    conversions_value, source_refresh_date, source_refresh_ts, source_run_id,
    action_window_days, action_window_provenance
  FROM counted_buckets
  UNION ALL
  SELECT
    grain, click_date, account_id, campaign_id, asset_group_id,
    ad_network_type, 'PRIMARY', CAST(NULL AS INT64), CAST(NULL AS STRING),
    'Primary conversions', bucket_upper_day, aggregate_counted_from_day,
    conversions, conversions_value,
    source_refresh_date, source_refresh_ts, source_run_id,
    action_window_days, action_window_provenance
  FROM counted_buckets
  WHERE contributes_to_primary
  UNION ALL
  SELECT
    grain, click_date, account_id, campaign_id, asset_group_id,
    ad_network_type, 'ALL_CONVERSIONS', CAST(NULL AS INT64),
    CAST(NULL AS STRING), 'All conversions', bucket_upper_day,
    aggregate_counted_from_day, all_conversions, all_conversions_value,
    source_refresh_date, source_refresh_ts, source_run_id, action_window_days,
    action_window_provenance
  FROM counted_buckets
),
keys_from_buckets AS (
  SELECT
    grain, click_date, account_id, campaign_id, asset_group_id,
    ad_network_type, metric_basis, conversion_action_id,
    conversion_action_resource_name, conversion_action_name,
    IF(COUNTIF(action_window_days IS NULL) > 0, NULL,
      LEAST(MAX(action_window_days), {{ reporting_window_days }})) AS window_days,
    CASE
      WHEN COUNTIF(action_window_days IS NULL) > 0 THEN 'unavailable'
      WHEN MAX(action_window_days) > {{ reporting_window_days }}
        THEN 'capped by reporting window'
      WHEN COUNTIF(action_window_provenance = 'assumed-current') > 0
        THEN 'assumed-current'
      ELSE 'observed'
    END AS window_provenance,
    -- Every lag row of the key holds a count and a value, and they sum to 0
    -- and 0: the rows carry no conversion on the basis.
    COUNTIF(conversions IS NULL OR conversions_value IS NULL) = 0
      AND SUM(conversions) = 0 AND SUM(conversions_value) = 0
      AS lag_rows_carry_nothing
  FROM basis_buckets
  GROUP BY grain, click_date, account_id, campaign_id, asset_group_id,
    ad_network_type, metric_basis, conversion_action_id,
    conversion_action_resource_name, conversion_action_name
),
-- Every family A row of the window, whatever its cost: whether a key's
-- volume row reports a figure is read from it whether or not the key spent.
volume_rows AS (
  SELECT
    'campaign' AS grain, v.date AS click_date, v.account_id, v.campaign_id,
    CAST(NULL AS INT64) AS asset_group_id, v.ad_network_type,
    v.cost_micros > 0 AS has_spend,
    DATE(v.loaded_at, COALESCE(t.time_zone, 'UTC')) AS spend_refresh_date,
    v.loaded_at AS spend_refresh_ts, v.source_run_id AS spend_source_run_id,
    v.conversions, v.conversions_value, v.all_conversions,
    v.all_conversions_value
  FROM {{ raw_latest('volume_campaign', 'window') }} AS v
  LEFT JOIN timezones AS t USING (account_id)
  WHERE v.date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
  UNION ALL
  SELECT
    'asset_group', v.date, v.account_id, v.campaign_id, v.asset_group_id,
    v.ad_network_type, v.cost_micros > 0,
    DATE(v.loaded_at, COALESCE(t.time_zone, 'UTC')),
    v.loaded_at, v.source_run_id, v.conversions, v.conversions_value,
    v.all_conversions, v.all_conversions_value
  FROM {{ raw_latest('volume_asset_group', 'window') }} AS v
  LEFT JOIN timezones AS t USING (account_id)
  WHERE v.date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
),
aggregate_bases AS (
  SELECT 'PRIMARY' AS metric_basis, 'Primary conversions' AS conversion_action_name
  UNION ALL
  SELECT 'ALL_CONVERSIONS', 'All conversions'
),
-- Each family A key on each aggregate basis, and whether its row reports a
-- figure there: a count or a value other than 0, or a missing one.
volume_bases AS (
  SELECT
    s.*,
    a.metric_basis,
    a.conversion_action_name,
    COALESCE(NOT (
      IF(a.metric_basis = 'ALL_CONVERSIONS', s.all_conversions, s.conversions) = 0
      AND IF(a.metric_basis = 'ALL_CONVERSIONS', s.all_conversions_value,
        s.conversions_value) = 0), TRUE) AS reports_figure
  FROM volume_rows AS s
  CROSS JOIN aggregate_bases AS a
),
-- A spending key with no bucket on a basis. Its window is the account day's;
-- without one only the window is unknown. Its cells are a reported zero only
-- when the family A row reports count 0 and value 0 on the basis; a nonzero
-- or missing count or value without a lag row is not filled with zero.
keys_from_spend AS (
  SELECT
    s.grain, s.click_date, s.account_id, s.campaign_id, s.asset_group_id,
    s.ad_network_type, s.metric_basis, CAST(NULL AS INT64) AS conversion_action_id,
    CAST(NULL AS STRING) AS conversion_action_resource_name,
    s.conversion_action_name,
    LEAST(w.click_through_lookback_window_days, {{ reporting_window_days }})
      AS window_days,
    CASE
      WHEN w.click_through_lookback_window_days IS NULL THEN 'unavailable'
      WHEN w.click_through_lookback_window_days > {{ reporting_window_days }}
        THEN 'capped by reporting window'
      ELSE w.window_provenance
    END AS window_provenance,
    s.spend_refresh_date, s.spend_refresh_ts, s.spend_source_run_id,
    s.reports_figure AS lag_row_missing
  FROM volume_bases AS s
  LEFT JOIN windows AS w
    ON w.click_date = s.click_date
    AND w.account_id = s.account_id
    AND w.metric_basis = s.metric_basis
  LEFT JOIN keys_from_buckets AS k
    ON k.grain = s.grain
    AND k.click_date = s.click_date
    AND k.account_id = s.account_id
    AND k.campaign_id = s.campaign_id
    AND k.asset_group_id IS NOT DISTINCT FROM s.asset_group_id
    AND k.ad_network_type IS NOT DISTINCT FROM s.ad_network_type
    AND k.metric_basis = s.metric_basis
  WHERE s.has_spend AND k.grain IS NULL
),
-- A PRIMARY or ALL_CONVERSIONS key whose lag rows carry nothing on the basis
-- while its family A row reports a figure is read as the key without a lag
-- row above: the reported conversions sit in no bucket, so no age has a
-- number. Its ages and window stay those of its lag rows. The volume row is
-- read whatever its cost, since a key with lag rows has its rows without
-- having spent; a key with no volume row has no figure reported against it.
keys AS (
  SELECT
    k.grain, k.click_date, k.account_id, k.campaign_id, k.asset_group_id,
    k.ad_network_type, k.metric_basis, k.conversion_action_id,
    k.conversion_action_resource_name, k.conversion_action_name,
    k.window_days, k.window_provenance,
    CAST(NULL AS DATE) AS spend_refresh_date,
    CAST(NULL AS TIMESTAMP) AS spend_refresh_ts,
    CAST(NULL AS STRING) AS spend_source_run_id,
    COALESCE(k.lag_rows_carry_nothing AND s.reports_figure, FALSE)
      AS lag_row_missing
  FROM keys_from_buckets AS k
  LEFT JOIN volume_bases AS s
    ON s.grain = k.grain
    AND s.click_date = k.click_date
    AND s.account_id = k.account_id
    AND s.campaign_id = k.campaign_id
    AND s.asset_group_id IS NOT DISTINCT FROM k.asset_group_id
    AND s.ad_network_type IS NOT DISTINCT FROM k.ad_network_type
    AND s.metric_basis = k.metric_basis
  UNION ALL
  SELECT * FROM keys_from_spend
),
-- An unknown window has no window rung; its configured ages stay.
ladder AS (
  SELECT
    k.*,
    d.cohort_day,
    COALESCE(d.cohort_day = k.window_days, FALSE) AS is_window_rung
  FROM keys AS k
  CROSS JOIN configured_days AS d
  WHERE d.cohort_day <= COALESCE(k.window_days, {{ reporting_window_days }})
  UNION DISTINCT
  SELECT k.*, k.window_days, TRUE
  FROM keys AS k
  WHERE k.window_days IS NOT NULL
),
-- A final window rung not capped by the reporting window holds every lag
-- row of a known bucket: Google reports some conversions in a bucket at or
-- beyond the window on record (an engaged-view conversion, an uploaded
-- conversion of a click made under a longer window). Every other rung sums
-- the buckets counted by its age.
prefixes AS (
  SELECT
    l.*,
    SUM(IF(b.counted_from_day <= l.cohort_day
      OR (l.is_window_rung AND l.window_provenance != 'capped by reporting window'
        AND b.bucket_upper_day IS NOT NULL), b.conversions, 0))
      AS prefix_conversions,
    SUM(IF(b.counted_from_day <= l.cohort_day
      OR (l.is_window_rung AND l.window_provenance != 'capped by reporting window'
        AND b.bucket_upper_day IS NOT NULL), b.conversions_value, 0))
      AS prefix_value,
    SUM(IF(b.grain IS NOT NULL AND b.bucket_upper_day IS NULL,
      b.conversions, 0)) AS unknown_lag_conversions,
    SUM(IF(b.grain IS NOT NULL AND b.bucket_upper_day IS NULL,
      b.conversions_value, 0)) AS unknown_lag_value,
    -- SUM skips a NULL, so a lag row without a count or a value inside a
    -- summed range is flagged instead of being added as zero.
    COUNTIF((b.counted_from_day <= l.cohort_day
      OR (l.is_window_rung AND l.window_provenance != 'capped by reporting window'
        AND b.bucket_upper_day IS NOT NULL))
      AND (b.conversions IS NULL OR b.conversions_value IS NULL)) > 0
      AS prefix_has_null_row,
    COUNTIF(b.grain IS NOT NULL AND b.bucket_upper_day IS NULL
      AND (b.conversions IS NULL OR b.conversions_value IS NULL)) > 0
      AS unknown_lag_has_null_row,
    COALESCE(MAX(b.source_refresh_date), l.spend_refresh_date)
      AS bucket_refresh_date,
    COALESCE(MAX(b.source_refresh_ts), l.spend_refresh_ts) AS bucket_refresh_ts,
    COALESCE(MIN(b.source_run_id), l.spend_source_run_id) AS bucket_source_run_id
  FROM ladder AS l
  LEFT JOIN basis_buckets AS b
    ON b.grain = l.grain
    AND b.click_date = l.click_date
    AND b.account_id = l.account_id
    AND b.campaign_id = l.campaign_id
    AND b.asset_group_id IS NOT DISTINCT FROM l.asset_group_id
    AND b.ad_network_type IS NOT DISTINCT FROM l.ad_network_type
    AND b.metric_basis = l.metric_basis
    AND b.conversion_action_resource_name IS NOT DISTINCT FROM
      l.conversion_action_resource_name
  GROUP BY l.grain, l.click_date, l.account_id, l.campaign_id,
    l.asset_group_id, l.ad_network_type, l.metric_basis,
    l.conversion_action_id, l.conversion_action_resource_name,
    l.conversion_action_name, l.window_days, l.window_provenance,
    l.spend_refresh_date, l.spend_refresh_ts, l.spend_source_run_id,
    l.lag_row_missing, l.cohort_day, l.is_window_rung
),
totals AS (
  SELECT
    'campaign' AS grain, date AS click_date, account_id, campaign_id,
    CAST(NULL AS INT64) AS asset_group_id, ad_network_type,
    'PRIMARY' AS metric_basis,
    CAST(NULL AS STRING) AS conversion_action_resource_name,
    conversions AS total_conversions, conversions_value AS total_value,
    DATE(v.loaded_at, COALESCE(t.time_zone, 'UTC')) AS total_refresh_date,
    v.loaded_at AS total_refresh_ts, v.source_run_id
  FROM {{ raw_latest('volume_campaign', 'window') }} AS v
  LEFT JOIN timezones AS t USING (account_id)
  WHERE v.date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
  UNION ALL
  SELECT
    'campaign', date, account_id, campaign_id, CAST(NULL AS INT64),
    ad_network_type, 'ALL_CONVERSIONS', CAST(NULL AS STRING),
    all_conversions, all_conversions_value,
    DATE(v.loaded_at, COALESCE(t.time_zone, 'UTC')), v.loaded_at,
    v.source_run_id
  FROM {{ raw_latest('volume_campaign', 'window') }} AS v
  LEFT JOIN timezones AS t USING (account_id)
  WHERE v.date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
  UNION ALL
  SELECT
    'campaign', date, account_id, campaign_id, CAST(NULL AS INT64),
    ad_network_type, 'CONVERSION_ACTION', conversion_action, conversions,
    conversions_value, DATE(v.loaded_at, COALESCE(t.time_zone, 'UTC')),
    v.loaded_at, v.source_run_id
  FROM {{ raw_latest('conv_campaign', 'window') }} AS v
  LEFT JOIN timezones AS t USING (account_id)
  WHERE v.date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
  UNION ALL
  SELECT
    'asset_group', date, account_id, campaign_id, asset_group_id,
    ad_network_type, 'PRIMARY', CAST(NULL AS STRING), conversions,
    conversions_value, DATE(v.loaded_at, COALESCE(t.time_zone, 'UTC')),
    v.loaded_at, v.source_run_id
  FROM {{ raw_latest('volume_asset_group', 'window') }} AS v
  LEFT JOIN timezones AS t USING (account_id)
  WHERE v.date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
  UNION ALL
  SELECT
    'asset_group', date, account_id, campaign_id, asset_group_id,
    ad_network_type, 'ALL_CONVERSIONS', CAST(NULL AS STRING),
    all_conversions, all_conversions_value,
    DATE(v.loaded_at, COALESCE(t.time_zone, 'UTC')), v.loaded_at,
    v.source_run_id
  FROM {{ raw_latest('volume_asset_group', 'window') }} AS v
  LEFT JOIN timezones AS t USING (account_id)
  WHERE v.date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
  UNION ALL
  SELECT
    'asset_group', date, account_id, campaign_id, asset_group_id,
    ad_network_type, 'CONVERSION_ACTION', conversion_action, conversions,
    conversions_value, DATE(v.loaded_at, COALESCE(t.time_zone, 'UTC')),
    v.loaded_at, v.source_run_id
  FROM {{ raw_latest('conv_asset_group', 'window') }} AS v
  LEFT JOIN timezones AS t USING (account_id)
  WHERE v.date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of
),
boundary_flags AS (
  SELECT
    p.*,
    p.window_days NOT IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12,
      13, 14, 21, 30, 45, 60, 90) AS is_non_boundary_window
  FROM prefixes AS p
),
window_total_flags AS (
  SELECT
    p.*,
    p.is_window_rung
      AND p.window_provenance != 'capped by reporting window'
      AND p.is_non_boundary_window AS reads_window_total,
    -- Window rungs have cohort_day = window_days in the ladder.
    p.is_window_rung
      AND p.cohort_day = {{ reporting_window_days }}
      AND p.is_non_boundary_window AS reporting_cap_unavailable,
    p.lag_row_missing AS lag_row_unavailable
  FROM boundary_flags AS p
),
-- A rung that reads the raw total keeps the total's own rule.
lag_number_flags AS (
  SELECT
    p.*,
    p.prefix_has_null_row AND NOT COALESCE(p.reads_window_total, FALSE)
      AS lag_number_unavailable
  FROM window_total_flags AS p
),
resolved AS (
  SELECT
    p.*,
    IF(p.reads_window_total,
      t.total_conversions, p.prefix_conversions) AS cohorted_conversions,
    IF(p.reads_window_total,
      t.total_value, p.prefix_value) AS cohorted_value,
    IF(p.reads_window_total,
      t.total_refresh_date, p.bucket_refresh_date) AS source_refresh_date,
    IF(p.reads_window_total,
      t.total_refresh_ts, p.bucket_refresh_ts) AS source_refresh_ts,
    IF(p.reads_window_total,
      t.source_run_id, p.bucket_source_run_id) AS source_run_id,
    -- A rung that reads the raw total has no number without a total row
    -- holding both a count and a value.
    p.reads_window_total
      AND (t.total_conversions IS NULL OR t.total_value IS NULL)
      AS window_total_unavailable
  FROM lag_number_flags AS p
  LEFT JOIN totals AS t
    ON t.grain = p.grain
    AND t.click_date = p.click_date
    AND t.account_id = p.account_id
    AND t.campaign_id = p.campaign_id
    AND t.asset_group_id IS NOT DISTINCT FROM p.asset_group_id
    AND t.ad_network_type IS NOT DISTINCT FROM p.ad_network_type
    AND t.metric_basis = p.metric_basis
    AND t.conversion_action_resource_name IS NOT DISTINCT FROM
      p.conversion_action_resource_name
)
SELECT
  grain, click_date, account_id, campaign_id, asset_group_id,
  ad_network_type, metric_basis, conversion_action_id,
  conversion_action_resource_name, conversion_action_name, cohort_day,
  is_window_rung,
  CONCAT('D', CAST(cohort_day AS STRING), IF(is_window_rung, ' window', ''))
    AS cohort_label,
  window_days,
  IF(reporting_cap_unavailable, 'capped by reporting window', window_provenance)
    AS window_provenance,
  IF(reporting_cap_unavailable OR lag_row_unavailable
    OR lag_number_unavailable OR window_total_unavailable,
    NULL, cohorted_conversions) AS cohorted_conversions,
  IF(reporting_cap_unavailable OR lag_row_unavailable
    OR lag_number_unavailable OR window_total_unavailable,
    NULL, cohorted_value) AS cohorted_value,
  -- The unknown-lag sum has no number when one of its rows has none; the
  -- bucketed ages never sum those rows and keep theirs.
  IF(lag_row_unavailable OR unknown_lag_has_null_row, NULL, unknown_lag_conversions)
    AS unknown_lag_conversions,
  IF(lag_row_unavailable OR unknown_lag_has_null_row, NULL, unknown_lag_value)
    AS unknown_lag_value,
  IF(reporting_cap_unavailable OR lag_row_unavailable
    OR lag_number_unavailable OR window_total_unavailable,
    'unavailable', 'measured') AS provenance,
  -- The reporting cap keeps its own reason where more than one applies. A
  -- missing lag row comes next: it leaves every age of the key unavailable,
  -- so all of them carry the same reason. A lag row without a number follows:
  -- it concerns the ages whose range holds it. A missing total concerns the
  -- window rung alone.
  CASE
    WHEN reporting_cap_unavailable
      THEN 'reporting window is not a lag bucket boundary'
    WHEN lag_row_unavailable THEN 'no lag row for reported conversions'
    WHEN lag_number_unavailable THEN 'lag row without a number'
    WHEN window_total_unavailable
      THEN 'no total row for the conversion window'
  END AS unavailable_reason,
  -- Rung k holds conversions up to k days after a click late on the click
  -- day, so it is final only from the morning after click date + k.
  IF(reporting_cap_unavailable OR lag_row_unavailable
    OR lag_number_unavailable OR window_total_unavailable,
    NULL,
    IF(source_refresh_date > DATE_ADD(click_date, INTERVAL cohort_day DAY),
      'complete', 'immature')) AS maturity,
  source_refresh_ts AS observed_through, source_refresh_date, source_run_id,
  @run_id AS built_by_run_id,
  'google_lag' AS cohort_counting
FROM resolved;

BEGIN TRANSACTION;
DELETE FROM `{{ project }}.{{ marts_dataset }}.int_lag_prefix_campaign`
WHERE click_date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of;
DELETE FROM `{{ project }}.{{ marts_dataset }}.int_lag_prefix_asset_group`
WHERE click_date BETWEEN DATE_SUB(@as_of, INTERVAL {{ window_days }} DAY) AND @as_of;

INSERT INTO `{{ project }}.{{ marts_dataset }}.int_lag_prefix_campaign` (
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
  cohorted_conversions,
  cohorted_value,
  unknown_lag_conversions,
  unknown_lag_value,
  provenance,
  unavailable_reason,
  maturity,
  observed_through,
  source_refresh_date,
  source_run_id,
  built_by_run_id,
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
  cohorted_conversions,
  cohorted_value,
  unknown_lag_conversions,
  unknown_lag_value,
  provenance,
  unavailable_reason,
  maturity,
  observed_through,
  source_refresh_date,
  source_run_id,
  built_by_run_id,
  cohort_counting
FROM lag_prefix_cells
WHERE grain = 'campaign';

INSERT INTO `{{ project }}.{{ marts_dataset }}.int_lag_prefix_asset_group` (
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
  cohorted_conversions,
  cohorted_value,
  unknown_lag_conversions,
  unknown_lag_value,
  provenance,
  unavailable_reason,
  maturity,
  observed_through,
  source_refresh_date,
  source_run_id,
  built_by_run_id,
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
  cohorted_conversions,
  cohorted_value,
  unknown_lag_conversions,
  unknown_lag_value,
  provenance,
  unavailable_reason,
  maturity,
  observed_through,
  source_refresh_date,
  source_run_id,
  built_by_run_id,
  cohort_counting
FROM lag_prefix_cells
WHERE grain = 'asset_group';
COMMIT TRANSACTION;
