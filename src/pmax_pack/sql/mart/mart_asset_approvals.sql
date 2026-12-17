-- The approval state of every asset link in the snapshot of @as_of, and for
-- each of its three statuses (primary, policy approval, policy review) the
-- first day the pack stored the current value, with what that date rests on.
--
-- A day is known for an account when it is a complete snapshot day at or
-- before @as_of, the account has link rows that day, and every one of them
-- comes from the load run the complete-day marker names: a day of another
-- run, or one without link rows, says nothing sure about any link. For the
-- two policy statuses a day is known only when its link rows were asked for
-- the policy fields (policy_summary_collected). The rows are joined to the
-- marker by account and day and the run is compared after the join, so a day
-- of another run counts as not known instead of as a day without links.
--
-- The run of the current value is the island of consecutive calendar days
-- that ends at @as_of and on which the day is known and the link carries the
-- same value. Its first day is the date. The day before it decides the basis:
-- change-observed (known, another value), first-reported (known, no value),
-- link-first-seen (known, link absent), and when it is not known
-- coverage-start (no earlier known day) or after-gap. A status the row of
-- @as_of does not carry is not-collected, one Google sent no value for is
-- not-reported; both have no date. No date is written for a state the pack
-- did not see.
-- One atomic statement replaces the run day's partition: MERGE with a
-- constant false condition inserts every source row and deletes the target
-- rows of @as_of, scanning only that partition.
MERGE `{{ project }}.{{ marts_dataset }}.mart_asset_approvals` AS T
USING (
WITH
marker AS (
  SELECT account_id, snapshot_date, source_run_id
  FROM `{{ project }}.{{ marts_dataset }}.int_complete_snapshot_days`
  WHERE snapshot_date <= @as_of
),
-- The history is read with the columns the walk compares only; the wide
-- columns of a link are read from the snapshot of @as_of.
links AS (
  SELECT snapshot_date, account_id, campaign_id, asset_group_id, asset_id, field_type,
    primary_status, policy_approval_status, policy_review_status,
    IFNULL(policy_summary_collected, FALSE) AS collected, source_run_id
  FROM {{ raw_latest('entities_asset_group_asset', 'history', [
    'snapshot_date', 'account_id', 'campaign_id', 'asset_group_id', 'asset_id', 'field_type',
    'primary_status', 'policy_approval_status', 'policy_review_status',
    'policy_summary_collected']) }}
),
account_days AS (
  SELECT m.account_id, m.snapshot_date,
    COUNT(l.account_id) AS link_rows,
    COUNTIF(l.source_run_id = m.source_run_id) AS marker_rows,
    LOGICAL_AND(l.collected) AS collected
  FROM marker AS m
  LEFT JOIN links AS l
    ON l.account_id = m.account_id AND l.snapshot_date = m.snapshot_date
  GROUP BY m.account_id, m.snapshot_date
),
known AS (
  SELECT account_id, snapshot_date, IFNULL(collected, FALSE) AS policy_known
  FROM account_days
  WHERE link_rows > 0 AND marker_rows = link_rows
),
first_known AS (
  SELECT account_id,
    MIN(snapshot_date) AS primary_status_first,
    MIN(IF(policy_known, snapshot_date, NULL)) AS policy_first
  FROM known
  GROUP BY account_id
),
-- The links of @as_of are built only on a known day: the marker of
-- @as_of names the run of every link row of the account. A day that is not
-- known stops the HARD check assert_asset_approvals_verified, so no row is
-- left out without a word. Policy fields count as collected only when every
-- link row of the day carries them.
current_links AS (
  SELECT l.* EXCEPT (policy_summary_collected),
    IFNULL(l.policy_summary_collected, FALSE) AND k.policy_known AS collected
  FROM {{ raw_latest('entities_asset_group_asset', 'as_of') }} AS l
  JOIN known AS k
    ON k.account_id = l.account_id AND k.snapshot_date = l.snapshot_date
),
{% for status, policy in [('primary_status', false), ('policy_approval_status', true), ('policy_review_status', true)] %}
{{ status }}_run AS (
  SELECT c.account_id, c.campaign_id, c.asset_group_id, c.asset_id, c.field_type,
    l.snapshot_date,
    DATE_DIFF(@as_of, l.snapshot_date, DAY) - ROW_NUMBER() OVER (
      PARTITION BY c.account_id, c.campaign_id, c.asset_group_id, c.asset_id, c.field_type
      ORDER BY l.snapshot_date DESC) + 1 AS island
  FROM current_links AS c
  JOIN links AS l
    ON l.account_id = c.account_id AND l.campaign_id = c.campaign_id
    AND l.asset_group_id = c.asset_group_id AND l.asset_id = c.asset_id
    AND l.field_type IS NOT DISTINCT FROM c.field_type
  LEFT JOIN known AS k
    ON k.account_id = l.account_id AND k.snapshot_date = l.snapshot_date
  WHERE c.{{ status }} IS NOT NULL{% if policy %} AND c.collected{% endif %}
    AND l.{{ status }} = c.{{ status }}
    AND k.account_id IS NOT NULL{% if policy %} AND k.policy_known AND l.collected{% endif %}
),
{{ status }}_dated AS (
  SELECT r.account_id, r.campaign_id, r.asset_group_id, r.asset_id, r.field_type,
    r.since,
    CASE
      WHEN (k.account_id IS NULL{% if policy %} OR NOT k.policy_known{% endif %})
        AND f.{{ 'policy_first' if policy else 'primary_status_first' }} < DATE_SUB(r.since, INTERVAL 1 DAY)
        THEN 'after-gap'
      WHEN k.account_id IS NULL{% if policy %} OR NOT k.policy_known{% endif %} THEN 'coverage-start'
      WHEN b.account_id IS NULL THEN 'link-first-seen'
      WHEN b.{{ status }} IS NULL THEN 'first-reported'
      ELSE 'change-observed'
    END AS basis
  FROM (
    SELECT account_id, campaign_id, asset_group_id, asset_id, field_type,
      MIN(snapshot_date) AS since
    FROM {{ status }}_run
    WHERE island = 0
    GROUP BY account_id, campaign_id, asset_group_id, asset_id, field_type
  ) AS r
  LEFT JOIN known AS k
    ON k.account_id = r.account_id AND k.snapshot_date = DATE_SUB(r.since, INTERVAL 1 DAY)
  LEFT JOIN links AS b
    ON b.account_id = r.account_id AND b.campaign_id = r.campaign_id
    AND b.asset_group_id = r.asset_group_id AND b.asset_id = r.asset_id
    AND b.field_type IS NOT DISTINCT FROM r.field_type
    AND b.snapshot_date = DATE_SUB(r.since, INTERVAL 1 DAY)
  LEFT JOIN first_known AS f
    ON f.account_id = r.account_id
),
{% endfor %}
topics AS (
  SELECT account_id, campaign_id, asset_group_id, asset_id, field_type,
    ARRAY_AGG(STRUCT(topic AS topic, type AS type) ORDER BY topic, type) AS policy_topics,
    STRING_AGG(CONCAT(IFNULL(topic, ''), ': ', IFNULL(type, '')), ', ' ORDER BY topic, type)
      AS policy_topics_text,
    COUNT(*) AS pairs
  FROM (
    SELECT DISTINCT c.account_id, c.campaign_id, c.asset_group_id, c.asset_id, c.field_type,
      e.topic, e.type
    FROM current_links AS c
    CROSS JOIN UNNEST(c.policy_topic_entries) AS e
    WHERE c.collected
  )
  GROUP BY account_id, campaign_id, asset_group_id, asset_id, field_type
),
states AS (
  SELECT c.*,
    CASE
      WHEN NOT c.collected THEN 'not-collected'
      WHEN c.policy_approval_status IS NULL AND c.policy_review_status IS NULL
        THEN 'not-reported'
      ELSE 'collected'
    END AS policy_state
  FROM current_links AS c
)
SELECT c.snapshot_date, c.account_id, c.campaign_id, c.asset_group_id, c.asset_id,
  c.field_type, c.status, c.primary_status, c.primary_status_reasons,
  IF(c.collected, c.policy_approval_status, NULL) AS policy_approval_status,
  IF(c.collected, c.policy_review_status, NULL) AS policy_review_status,
  IF(c.policy_state = 'collected', t.policy_topics, NULL) AS policy_topics,
  IF(c.policy_state = 'collected', IFNULL(t.policy_topics_text, ''), NULL) AS policy_topics_text,
  IF(c.policy_state = 'collected', IFNULL(t.pairs, 0), NULL) AS policy_topic_count,
  c.policy_state,
  IF(c.primary_status IS NULL, NULL, p.since) AS primary_status_since,
  IF(c.primary_status IS NULL, 'not-reported', p.basis) AS primary_status_basis,
{% for status in ['policy_approval_status', 'policy_review_status'] %}
  CASE WHEN c.collected AND c.{{ status }} IS NOT NULL THEN {{ status }}_d.since END
    AS {{ status }}_since,
  CASE
    WHEN NOT c.collected THEN 'not-collected'
    WHEN c.{{ status }} IS NULL THEN 'not-reported'
    ELSE {{ status }}_d.basis
  END AS {{ status }}_basis,
{% endfor %}
  c.source_run_id, @run_id AS run_id
FROM states AS c
{% for alias, cte in [('p', 'primary_status_dated'),
                      ('policy_approval_status_d', 'policy_approval_status_dated'),
                      ('policy_review_status_d', 'policy_review_status_dated'), ('t', 'topics')] %}
LEFT JOIN {{ cte }} AS {{ alias }}
  ON {{ alias }}.account_id = c.account_id AND {{ alias }}.campaign_id = c.campaign_id
  AND {{ alias }}.asset_group_id = c.asset_group_id AND {{ alias }}.asset_id = c.asset_id
  AND {{ alias }}.field_type IS NOT DISTINCT FROM c.field_type
{% endfor %}
) AS S
ON FALSE
WHEN NOT MATCHED THEN INSERT ROW
WHEN NOT MATCHED BY SOURCE AND T.snapshot_date = @as_of THEN DELETE;
