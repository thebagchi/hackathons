-- First human approval per deploy_id. Later votes stay on human_feedback
-- and do not move this row, so the action is not waiting on the whole group.
-- Leave this statement running.

CREATE TABLE `human_decisions` (
  `deploy_id` STRING,
  `author` STRING,
  `role` STRING,
  `verdict` STRING,
  `action` STRING,
  `decided_at` TIMESTAMP(3),
  PRIMARY KEY (`deploy_id`) NOT ENFORCED
) DISTRIBUTED BY (`deploy_id`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact',
  'kafka.consumer.isolation-level' = 'read-uncommitted'
) AS
SELECT
  COALESCE(f.deploy_id, 'unknown') AS deploy_id,
  f.author,
  f.role,
  f.verdict,
  f.`action`,
  f.event_time AS decided_at
FROM `human_feedback` f
JOIN (
  SELECT deploy_id, MIN(event_time) AS decided_at
  FROM `human_feedback`
  WHERE verdict = 'APPROVE'
  GROUP BY deploy_id
) first_approval
  ON f.deploy_id = first_approval.deploy_id
 AND f.event_time = first_approval.decided_at
WHERE f.verdict = 'APPROVE'
  AND f.deploy_id IS NOT NULL;
