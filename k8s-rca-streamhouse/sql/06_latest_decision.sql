-- One current decision per deploy_id. rca_findings stays the full history.
-- Create this empty table before the agent statement. The agent reads it,
-- and the INSERT at the end of agent/rca_agent.sql keeps it current.
-- A temporal join sees the previous finding, not the row being written now.

CREATE TABLE IF NOT EXISTS `latest_decision` (
  `deploy_id` STRING,
  `service` STRING,
  `severity` STRING,
  `recommended_action` STRING,
  `hypothesis` STRING,
  `confidence` DOUBLE,
  `decided_at` TIMESTAMP(3),
  PRIMARY KEY (`deploy_id`) NOT ENFORCED
) DISTRIBUTED BY (`deploy_id`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact',
  'kafka.consumer.isolation-level' = 'read-uncommitted'
);
