-- One current row per deploy_id, and one changelog version per rollout event.
-- Leave this statement running.
--
-- A GROUP BY would fold every event for a deploy_id into a single version at
-- the final timestamp. The temporal join in deployment_impact would then see
-- only that last version and drop the earlier windows, so the anomaly model
-- would train on the tail and never flag the spike.
--
-- Each source event is its own upsert. COALESCE makes the key non-null. This
-- pool rejects an upsert primary key when the grouped column is still nullable.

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
  service,
  namespace,
  version,
  previous_version,
  cluster,
  event_type AS status,
  replicas_desired,
  replicas_ready,
  event_time AS updated_at
FROM `deployment_events`
WHERE deploy_id IS NOT NULL;
