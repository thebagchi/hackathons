-- Carry the rollout that was current at each metric, then score error_rate,
-- disk_used_pct, and log_bytes_mb with their own models.
--
-- current_deployments keeps one upsert per deploy_id for the console. That
-- topic only exposes the latest version, so a temporal join drops every
-- metric from before the final rollout event. The model then trains on the
-- tail and the spike never flags. This statement walks deployment events and
-- metrics in event time and carries the latest rollout onto each metric.
--
-- PARTITION BY deploy_id keeps one deployment's spike out of every other model.
-- The upper-bound check drops a downward step (a rollback that looks "different"
-- but is a recovery). is_anomaly is NULL until minTrainingSize fills; NULL
-- fails the WHEN, so those windows stay false.
--
-- Leave this statement running. Start it before the producer if you can;
-- earliest-offset still covers rows that already landed.

CREATE TABLE `deployment_impact`
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'kafka.consumer.isolation-level' = 'read-uncommitted'
) AS
WITH timeline AS (
  SELECT
    deploy_id,
    service,
    event_time,
    CAST(NULL AS DOUBLE) AS error_rate,
    CAST(NULL AS DOUBLE) AS latency_p99_ms,
    CAST(NULL AS INT) AS restart_count,
    CAST(NULL AS DOUBLE) AS cpu_pct,
    CAST(NULL AS DOUBLE) AS disk_used_pct,
    CAST(NULL AS DOUBLE) AS log_bytes_mb,
    namespace,
    version,
    previous_version,
    cluster,
    event_type AS status,
    replicas_ready
  FROM `deployment_events` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
  UNION ALL
  SELECT
    deploy_id,
    service,
    event_time,
    error_rate,
    latency_p99_ms,
    restart_count,
    cpu_pct,
    disk_used_pct,
    log_bytes_mb,
    CAST(NULL AS STRING) AS namespace,
    CAST(NULL AS STRING) AS version,
    CAST(NULL AS STRING) AS previous_version,
    CAST(NULL AS STRING) AS cluster,
    CAST(NULL AS STRING) AS status,
    CAST(NULL AS INT) AS replicas_ready
  FROM `metrics` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
),
enriched AS (
  SELECT *
  FROM (
    SELECT
      deploy_id,
      service,
      error_rate,
      latency_p99_ms,
      restart_count,
      cpu_pct,
      disk_used_pct,
      log_bytes_mb,
      event_time,
      SUBSTRING(MAX(CASE WHEN namespace IS NOT NULL THEN CONCAT(DATE_FORMAT(event_time, 'yyyy-MM-dd HH:mm:ss.SSS'), '|', namespace) END) OVER w FROM 25) AS namespace,
      SUBSTRING(MAX(CASE WHEN version IS NOT NULL THEN CONCAT(DATE_FORMAT(event_time, 'yyyy-MM-dd HH:mm:ss.SSS'), '|', version) END) OVER w FROM 25) AS version,
      SUBSTRING(MAX(CASE WHEN previous_version IS NOT NULL THEN CONCAT(DATE_FORMAT(event_time, 'yyyy-MM-dd HH:mm:ss.SSS'), '|', previous_version) END) OVER w FROM 25) AS previous_version,
      SUBSTRING(MAX(CASE WHEN cluster IS NOT NULL THEN CONCAT(DATE_FORMAT(event_time, 'yyyy-MM-dd HH:mm:ss.SSS'), '|', cluster) END) OVER w FROM 25) AS cluster,
      SUBSTRING(MAX(CASE WHEN status IS NOT NULL THEN CONCAT(DATE_FORMAT(event_time, 'yyyy-MM-dd HH:mm:ss.SSS'), '|', status) END) OVER w FROM 25) AS status,
      CAST(SUBSTRING(MAX(CASE WHEN replicas_ready IS NOT NULL THEN CONCAT(DATE_FORMAT(event_time, 'yyyy-MM-dd HH:mm:ss.SSS'), '|', CAST(replicas_ready AS STRING)) END) OVER w FROM 25) AS INT) AS replicas_ready
    FROM timeline
    WINDOW w AS (
      PARTITION BY deploy_id
      ORDER BY event_time
      RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    )
  ) carried
  WHERE error_rate IS NOT NULL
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
    MAX(replicas_ready) AS replicas_ready,
    CAST(0 AS BIGINT) AS error_logs,
    CAST(NULL AS STRING) AS sample_error
  FROM TABLE(TUMBLE(TABLE enriched, DESCRIPTOR(event_time), INTERVAL '20' SECOND))
  GROUP BY window_start, window_end, window_time, deploy_id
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
  FROM deployed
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
    -- A step that stays high gets absorbed into the ARIMA bound, so the
    -- windows inside the incident come back false. Keep the flag open while
    -- the rate is still at the incident level.
    WHEN error_rate >= 2 THEN TRUE
    ELSE FALSE
  END AS anomaly_error_rate,
  CASE
    WHEN anomaly_disk_result.is_anomaly
     AND anomaly_disk_result.actual_value > anomaly_disk_result.upper_bound
    THEN TRUE
    WHEN disk_used_pct >= 85 THEN TRUE
    ELSE FALSE
  END AS anomaly_disk,
  CASE
    WHEN anomaly_log_result.is_anomaly
     AND anomaly_log_result.actual_value > anomaly_log_result.upper_bound
    THEN TRUE
    WHEN log_bytes_mb >= 500 THEN TRUE
    ELSE FALSE
  END AS anomaly_log_volume
FROM anomaly;
