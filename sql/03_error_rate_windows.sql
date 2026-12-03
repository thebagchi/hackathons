-- 20-second features. Same window the pit lab uses for a lap.
-- Anomaly detection is not here. It runs in deployment_impact, after the
-- temporal join, and it is partitioned by deploy_id.
-- Leave both statements running.

CREATE TABLE `error_rate_windows`
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'kafka.consumer.isolation-level' = 'read-uncommitted'
) AS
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
  AVG(log_bytes_mb) AS log_bytes_mb
FROM TABLE(TUMBLE(TABLE `metrics`, DESCRIPTOR(event_time), INTERVAL '20' SECOND))
GROUP BY window_start, window_end, window_time, deploy_id;

CREATE TABLE `error_log_windows`
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'kafka.consumer.isolation-level' = 'read-uncommitted'
) AS
SELECT
  window_start,
  window_end,
  window_time,
  deploy_id,
  SUM(CASE WHEN level = 'ERROR' THEN 1 ELSE 0 END) AS error_logs,
  MAX(CASE WHEN level = 'ERROR' THEN message ELSE CAST(NULL AS STRING) END) AS sample_error
FROM TABLE(TUMBLE(TABLE `pod_logs`, DESCRIPTOR(event_time), INTERVAL '20' SECOND))
GROUP BY window_start, window_end, window_time, deploy_id;
