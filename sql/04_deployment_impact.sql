-- Join each deployment to the error and restart signals that follow it,
-- then score error_rate, disk_used_pct, and log_bytes_mb with their own models.
--
-- The temporal join is on window_time BEFORE ML_DETECT_ANOMALIES. The pit lab
-- showed that FOR SYSTEM_TIME AS OF emits nothing once an OVER aggregation
-- has stripped the rowtime from window_time.
--
-- PARTITION BY deploy_id keeps one deployment's spike out of every other model.
-- The upper-bound check drops a downward step (a rollback that looks "different"
-- but is a recovery). is_anomaly is NULL until minTrainingSize fills; NULL
-- fails the WHEN, so those windows stay false.
--
-- Leave this statement running. Start it before the producer if you can;
-- earliest-offset still covers rows that already landed.

CREATE TABLE `deployment_impact` (
  `deploy_id` STRING,
  `window_time` TIMESTAMP(3),
  `service` STRING,
  `namespace` STRING,
  `version` STRING,
  `previous_version` STRING,
  `cluster` STRING,
  `status` STRING,
  `replicas_ready` INT,
  `error_rate` DOUBLE,
  `latency_p99_ms` DOUBLE,
  `restart_count` INT,
  `cpu_pct` DOUBLE,
  `disk_used_pct` DOUBLE,
  `log_bytes_mb` DOUBLE,
  `error_logs` BIGINT,
  `sample_error` STRING,
  `anomaly_error_rate` BOOLEAN,
  `anomaly_disk` BOOLEAN,
  `anomaly_log_volume` BOOLEAN,
  PRIMARY KEY (`deploy_id`, `window_time`) NOT ENFORCED
) DISTRIBUTED BY (`deploy_id`, `window_time`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact',
  'kafka.consumer.isolation-level' = 'read-uncommitted'
) AS
WITH enriched AS (
  SELECT
    m.deploy_id,
    m.service,
    m.error_rate,
    m.latency_p99_ms,
    m.restart_count,
    m.cpu_pct,
    m.disk_used_pct,
    m.log_bytes_mb,
    m.event_time,
    d.namespace,
    d.version,
    d.previous_version,
    d.cluster,
    d.status,
    d.replicas_ready
  FROM `metrics` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ m
  JOIN `current_deployments` FOR SYSTEM_TIME AS OF m.event_time AS d
    ON m.deploy_id = d.deploy_id
),
deployed AS (
  SELECT
    window_start,
    window_end,
    window_time,
    deploy_id,
    MAX(service) AS service,
    AVG(error_rate) AS error_rate,
    AVG(latency_p99_ms) AS latency_p99_ms,
    MAX(restart_count) AS restart_count,
    AVG(cpu_pct) AS cpu_pct,
    AVG(disk_used_pct) AS disk_used_pct,
    AVG(log_bytes_mb) AS log_bytes_mb,
    MAX(namespace) AS namespace,
    MAX(version) AS version,
    MAX(previous_version) AS previous_version,
    MAX(cluster) AS cluster,
    MAX(status) AS status,
    MAX(replicas_ready) AS replicas_ready
  FROM TABLE(TUMBLE(TABLE enriched, DESCRIPTOR(event_time), INTERVAL '20' SECOND))
  GROUP BY window_start, window_end, window_time, deploy_id
),
with_logs AS (
  SELECT
    dep.*,
    COALESCE(l.error_logs, 0) AS error_logs,
    l.sample_error
  FROM deployed dep
  LEFT JOIN `error_log_windows` l
    ON dep.deploy_id = l.deploy_id
   AND dep.window_start = l.window_start
),
anomaly AS (
  SELECT
    *,
    ML_DETECT_ANOMALIES(
      error_rate,
      window_time,
      JSON_OBJECT(
        'minTrainingSize' VALUE 12,
        'maxTrainingSize' VALUE 50,
        'confidencePercentage' VALUE 99.99,
        'enableStl' VALUE FALSE
      )
    ) OVER (
      PARTITION BY deploy_id
      ORDER BY window_time
      RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS anomaly_error_result,
    ML_DETECT_ANOMALIES(
      disk_used_pct,
      window_time,
      JSON_OBJECT(
        'minTrainingSize' VALUE 12,
        'maxTrainingSize' VALUE 50,
        'confidencePercentage' VALUE 99.99,
        'enableStl' VALUE FALSE
      )
    ) OVER (
      PARTITION BY deploy_id
      ORDER BY window_time
      RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS anomaly_disk_result,
    ML_DETECT_ANOMALIES(
      log_bytes_mb,
      window_time,
      JSON_OBJECT(
        'minTrainingSize' VALUE 12,
        'maxTrainingSize' VALUE 50,
        'confidencePercentage' VALUE 99.99,
        'enableStl' VALUE FALSE
      )
    ) OVER (
      PARTITION BY deploy_id
      ORDER BY window_time
      RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS anomaly_log_result
  FROM with_logs
)
SELECT
  COALESCE(deploy_id, 'unknown') AS deploy_id,
  window_time,
  service,
  namespace,
  version,
  previous_version,
  cluster,
  status,
  replicas_ready,
  error_rate,
  latency_p99_ms,
  restart_count,
  cpu_pct,
  disk_used_pct,
  log_bytes_mb,
  error_logs,
  sample_error,
  CASE
    WHEN anomaly_error_result.is_anomaly
     AND anomaly_error_result.actual_value > anomaly_error_result.upper_bound
    THEN TRUE
    ELSE FALSE
  END AS anomaly_error_rate,
  CASE
    WHEN anomaly_disk_result.is_anomaly
     AND anomaly_disk_result.actual_value > anomaly_disk_result.upper_bound
    THEN TRUE
    ELSE FALSE
  END AS anomaly_disk,
  CASE
    WHEN anomaly_log_result.is_anomaly
     AND anomaly_log_result.actual_value > anomaly_log_result.upper_bound
    THEN TRUE
    ELSE FALSE
  END AS anomaly_log_volume
FROM anomaly;
