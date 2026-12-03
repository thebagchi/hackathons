-- Source tables.
--
-- This Flink pool rejects value.format = json. It accepts raw, so each Kafka
-- topic carries one JSON string. A second table parses that string into the
-- columns the rest of the pipeline reads.
--
-- The producer writes deployment_events_raw, pod_logs_raw, metrics_raw,
-- and human_feedback_raw. event_time is "yyyy-MM-dd HH:mm:ss.SSS".

CREATE TABLE IF NOT EXISTS `deployment_events_raw` (
  `val` STRING
) DISTRIBUTED INTO 1 BUCKETS WITH (
  'changelog.mode' = 'append',
  'value.format' = 'raw',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.startup.mode' = 'earliest-offset'
);

CREATE TABLE IF NOT EXISTS `pod_logs_raw` (
  `val` STRING
) DISTRIBUTED INTO 1 BUCKETS WITH (
  'changelog.mode' = 'append',
  'value.format' = 'raw',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.startup.mode' = 'earliest-offset'
);

CREATE TABLE IF NOT EXISTS `metrics_raw` (
  `val` STRING
) DISTRIBUTED INTO 1 BUCKETS WITH (
  'changelog.mode' = 'append',
  'value.format' = 'raw',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.startup.mode' = 'earliest-offset'
);

CREATE TABLE IF NOT EXISTS `human_feedback_raw` (
  `val` STRING
) DISTRIBUTED INTO 1 BUCKETS WITH (
  'changelog.mode' = 'append',
  'value.format' = 'raw',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.startup.mode' = 'earliest-offset'
);

CREATE TABLE `deployment_events` (
  `deploy_id` STRING,
  `service` STRING,
  `namespace` STRING,
  `version` STRING,
  `previous_version` STRING,
  `cluster` STRING,
  `event_type` STRING,
  `replicas_desired` INT,
  `replicas_ready` INT,
  `event_time` TIMESTAMP(3),
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
) DISTRIBUTED INTO 1 BUCKETS WITH (
  'changelog.mode' = 'append',
  'kafka.consumer.isolation-level' = 'read-uncommitted'
) AS
SELECT
  JSON_VALUE(`val`, '$.deploy_id') AS deploy_id,
  JSON_VALUE(`val`, '$.service') AS service,
  JSON_VALUE(`val`, '$.namespace') AS namespace,
  JSON_VALUE(`val`, '$.version') AS version,
  JSON_VALUE(`val`, '$.previous_version') AS previous_version,
  JSON_VALUE(`val`, '$.cluster') AS cluster,
  JSON_VALUE(`val`, '$.event_type') AS event_type,
  CAST(JSON_VALUE(`val`, '$.replicas_desired') AS INT) AS replicas_desired,
  CAST(JSON_VALUE(`val`, '$.replicas_ready') AS INT) AS replicas_ready,
  TO_TIMESTAMP(JSON_VALUE(`val`, '$.event_time'), 'yyyy-MM-dd HH:mm:ss.SSS') AS event_time
FROM `deployment_events_raw`;

CREATE TABLE `pod_logs` (
  `deploy_id` STRING,
  `service` STRING,
  `pod` STRING,
  `level` STRING,
  `message` STRING,
  `event_time` TIMESTAMP(3),
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
) DISTRIBUTED INTO 1 BUCKETS WITH (
  'changelog.mode' = 'append',
  'kafka.consumer.isolation-level' = 'read-uncommitted'
) AS
SELECT
  JSON_VALUE(`val`, '$.deploy_id') AS deploy_id,
  JSON_VALUE(`val`, '$.service') AS service,
  JSON_VALUE(`val`, '$.pod') AS pod,
  JSON_VALUE(`val`, '$.level') AS level,
  JSON_VALUE(`val`, '$.message') AS message,
  TO_TIMESTAMP(JSON_VALUE(`val`, '$.event_time'), 'yyyy-MM-dd HH:mm:ss.SSS') AS event_time
FROM `pod_logs_raw`;

CREATE TABLE `metrics` (
  `deploy_id` STRING,
  `service` STRING,
  `error_rate` DOUBLE,
  `latency_p99_ms` DOUBLE,
  `restart_count` INT,
  `cpu_pct` DOUBLE,
  `disk_used_pct` DOUBLE,
  `log_bytes_mb` DOUBLE,
  `event_time` TIMESTAMP(3),
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
) DISTRIBUTED INTO 1 BUCKETS WITH (
  'changelog.mode' = 'append',
  'kafka.consumer.isolation-level' = 'read-uncommitted'
) AS
SELECT
  JSON_VALUE(`val`, '$.deploy_id') AS deploy_id,
  JSON_VALUE(`val`, '$.service') AS service,
  CAST(JSON_VALUE(`val`, '$.error_rate') AS DOUBLE) AS error_rate,
  CAST(JSON_VALUE(`val`, '$.latency_p99_ms') AS DOUBLE) AS latency_p99_ms,
  CAST(JSON_VALUE(`val`, '$.restart_count') AS INT) AS restart_count,
  CAST(JSON_VALUE(`val`, '$.cpu_pct') AS DOUBLE) AS cpu_pct,
  CAST(JSON_VALUE(`val`, '$.disk_used_pct') AS DOUBLE) AS disk_used_pct,
  CAST(JSON_VALUE(`val`, '$.log_bytes_mb') AS DOUBLE) AS log_bytes_mb,
  TO_TIMESTAMP(JSON_VALUE(`val`, '$.event_time'), 'yyyy-MM-dd HH:mm:ss.SSS') AS event_time
FROM `metrics_raw`;

CREATE TABLE `human_feedback` (
  `deploy_id` STRING,
  `author` STRING,
  `role` STRING,
  `verdict` STRING,
  `action` STRING,
  `message` STRING,
  `event_time` TIMESTAMP(3),
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
) DISTRIBUTED INTO 1 BUCKETS WITH (
  'changelog.mode' = 'append',
  'kafka.consumer.isolation-level' = 'read-uncommitted'
) AS
SELECT
  JSON_VALUE(`val`, '$.deploy_id') AS deploy_id,
  JSON_VALUE(`val`, '$.author') AS author,
  JSON_VALUE(`val`, '$.role') AS role,
  JSON_VALUE(`val`, '$.verdict') AS verdict,
  JSON_VALUE(`val`, '$.action') AS `action`,
  JSON_VALUE(`val`, '$.message') AS message,
  TO_TIMESTAMP(JSON_VALUE(`val`, '$.event_time'), 'yyyy-MM-dd HH:mm:ss.SSS') AS event_time
FROM `human_feedback_raw`;
