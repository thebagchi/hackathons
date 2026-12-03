-- One current row per deploy_id. LAST_VALUE follows event time, so a new
-- rollout event updates only that deployment.
-- Leave this statement running.
--
-- COALESCE makes the key non-null. This pool rejects an upsert primary key
-- when the grouped column is still typed as nullable.

CREATE TABLE `current_deployments` (
  `deploy_id` STRING,
  `service` STRING,
  `namespace` STRING,
  `version` STRING,
  `previous_version` STRING,
  `cluster` STRING,
  `status` STRING,
  `replicas_desired` INT,
  `replicas_ready` INT,
  `updated_at` TIMESTAMP(3),
  WATERMARK FOR `updated_at` AS `updated_at` - INTERVAL '5' SECOND,
  PRIMARY KEY (`deploy_id`) NOT ENFORCED
) DISTRIBUTED BY (`deploy_id`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact',
  'kafka.consumer.isolation-level' = 'read-uncommitted'
) AS
SELECT
  COALESCE(deploy_id, 'unknown') AS deploy_id,
  LAST_VALUE(service) AS service,
  LAST_VALUE(namespace) AS namespace,
  LAST_VALUE(version) AS version,
  LAST_VALUE(previous_version) AS previous_version,
  LAST_VALUE(cluster) AS cluster,
  LAST_VALUE(event_type) AS status,
  LAST_VALUE(replicas_desired) AS replicas_desired,
  LAST_VALUE(replicas_ready) AS replicas_ready,
  LAST_VALUE(event_time) AS updated_at
FROM `deployment_events`
WHERE deploy_id IS NOT NULL
GROUP BY deploy_id;
