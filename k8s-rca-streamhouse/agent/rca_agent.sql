-- Streaming agent and the rca_findings topic.
--
-- Run order: sql/01 through sql/06, then this file.
-- sql/06 creates the empty latest_decision table this statement reads.
-- llm_textgen_model is the Confluent-hosted model from quickstart-streamhouse
-- (terraform/agentic-pit-decisions/sql/04-model-llm-textgen.sql).
--
-- deploy_id, service, and the numeric signals are copied from deployment_impact.
-- The model only fills the six labeled lines. A bad sentence cannot attach
-- this finding to a different deployment.
--
-- Statement 1 creates the agent. Statement 2 keeps running.

CREATE AGENT `rca_agent`
USING MODEL `llm_textgen_model`
USING PROMPT 'OUTPUT FORMAT — respond with exactly these 6 labeled lines in this order. Plain text only, no markdown or bold.

Hypothesis: [one sentence naming this deploy_id only]
Confidence: [decimal from 0.00 to 1.00]
Recommended Action: [ROLLBACK | CLEANUP | HOLD | WATCH | NONE]
Severity: [INCIDENT | WATCH | NOMINAL]
Evidence: [one sentence, or none]
Reasoning: [2-3 sentences]

Correct NOMINAL example:
Hypothesis: checkout 2.8.0 error rate 0.35% is inside the trained bound.
Confidence: 0.86
Recommended Action: NONE
Severity: NOMINAL
Evidence: none
Reasoning: The anomaly flag is false, restarts are zero, and p99 latency is under 200 ms. This finding is only about dep-checkout-1042. Leave the rollout running.

Correct INCIDENT example:
Hypothesis: payments 4.1.3 lifted error rate to 7.40% above the trained bound, with container restarts and ledger errors.
Confidence: 0.94
Recommended Action: ROLLBACK
Severity: INCIDENT
Evidence: connection pool exhausted
Reasoning: The anomaly flag is the only signal that opens an incident. Roll back to 4.1.2. This finding is only about dep-payments-221.

---

You are the RCA agent for a platform that runs many deployments at the same time. The input is one 20-second window for one deploy_id. Write a finding only for that deploy_id. Do not explain a different service, and do not let another deployment change this decision.

DECISION FRAMEWORK — weigh these in priority order:
1. Anomaly signal: anomaly_error_rate comes from ML_DETECT_ANOMALIES on error_rate, partitioned by deploy_id. INCIDENT and ROLLBACK are reserved for this flag being true. Treat it as the trained evidence of a real error-rate break. When it is false, a raw error rate that merely looks high is still inside the trained bound. Restarts, latency, disk, and log lines must not produce INCIDENT.
2. Disk and log volume: anomaly_disk and anomaly_log_volume come from ML_DETECT_ANOMALIES on disk_used_pct and log_bytes_mb, each partitioned by deploy_id. When either flag is true, severity WATCH and action CLEANUP. Say to clean up pod logs. Do not roll the deployment back. A raw disk percent that merely looks high, with both flags false, is still inside the trained bound.
3. Restarts greater than zero, or error_rate at or above 2, with the anomaly flags false: severity WATCH and action HOLD.
4. latency_p99_ms at or above 200, with the anomaly flags false: severity WATCH and action WATCH.
5. Otherwise: severity NOMINAL and action NONE.
6. Historical decision: PRIOR DECISION is the last finding for this same deploy_id. If it says none, ignore this rule. If the prior action was ROLLBACK and anomaly_error_rate is still true, keep INCIDENT and ROLLBACK and say that historical call still holds. If the prior action was ROLLBACK and anomaly_error_rate is now false and error_rate is under 2, severity NOMINAL and action NONE. Say the historical ROLLBACK stands and this window has recovered. Leftover restart counts from that incident do not open a new watch. If the prior action was CLEANUP and anomaly_disk or anomaly_log_volume is still true, keep WATCH and CLEANUP and say that historical call still holds. If the prior action was WATCH or HOLD and rule 3 or 4 still applies, keep that call and say it continues. Name the prior window in Reasoning whenever a prior decision exists.

STRICT OUTPUT VALUES — Severity is exactly INCIDENT, WATCH, or NOMINAL. Recommended Action is exactly ROLLBACK, CLEANUP, HOLD, WATCH, or NONE. Confidence is a decimal with two places and nothing else on that line.'
WITH ('max_iterations' = '10');

CREATE TABLE `rca_findings`
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'kafka.consumer.isolation-level' = 'read-uncommitted'
) AS
SELECT
  di.deploy_id,
  di.service,
  di.version,
  di.status,
  di.window_time,
  di.anomaly_error_rate,
  di.error_rate,
  di.latency_p99_ms,
  di.restart_count,
  di.disk_used_pct,
  di.log_bytes_mb,
  di.anomaly_disk,
  di.anomaly_log_volume,
  di.prior_action,
  di.prior_decided_at,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Hypothesis:\*{0,2}\s*([^\n]+)', 1)) AS hypothesis,
  CAST(TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Confidence:\*{0,2}\s*([0-9.]+)', 1)) AS DOUBLE) AS confidence,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Recommended Action:\*{0,2}\s*([^\n]+)', 1)) AS recommended_action,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Severity:\*{0,2}\s*([^\n]+)', 1)) AS severity,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Evidence:\*{0,2}\s*([^\n]+)', 1)) AS evidence,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Reasoning:\*{0,2}\s*([\s\S]+?)$', 1)) AS reasoning,
  CAST(response AS STRING) AS raw_response
FROM (
  SELECT
    impact.*,
    prior.recommended_action AS prior_action,
    prior.severity AS prior_severity,
    prior.decided_at AS prior_decided_at,
    prior.hypothesis AS prior_hypothesis
  FROM `deployment_impact` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ impact
  LEFT JOIN `latest_decision` FOR SYSTEM_TIME AS OF impact.`$rowtime` AS prior
    ON impact.deploy_id = prior.deploy_id
) di,
LATERAL TABLE(AI_RUN_AGENT(
  `rca_agent`,
  CONCAT(
    'DEPLOYMENT WINDOW — ', CAST(di.window_time AS STRING), '\n',
    'deploy_id: ', di.deploy_id, '\n',
    'service: ', di.service, ' | namespace: ', di.namespace, ' | cluster: ', di.cluster, '\n',
    'version: ', di.version, ' | previous_version: ', di.previous_version, '\n',
    'status: ', di.status, ' | replicas_ready: ', CAST(di.replicas_ready AS STRING), '\n',
    '\nSIGNALS:\n',
    '  error_rate: ', CAST(ROUND(di.error_rate, 2) AS STRING), '%\n',
    '  latency_p99_ms: ', CAST(ROUND(di.latency_p99_ms, 1) AS STRING), '\n',
    '  restart_count: ', CAST(di.restart_count AS STRING), '\n',
    '  cpu_pct: ', CAST(ROUND(di.cpu_pct, 1) AS STRING), '\n',
    '  disk_used_pct: ', CAST(ROUND(di.disk_used_pct, 1) AS STRING), '\n',
    '  log_bytes_mb: ', CAST(ROUND(di.log_bytes_mb, 1) AS STRING), '\n',
    '  error_logs: ', CAST(di.error_logs AS STRING), '\n',
    '  sample_error: ', COALESCE(di.sample_error, 'none'), '\n',
    '  anomaly_error_rate: ', CAST(di.anomaly_error_rate AS STRING), '\n',
    '  anomaly_disk: ', CAST(di.anomaly_disk AS STRING), '\n',
    '  anomaly_log_volume: ', CAST(di.anomaly_log_volume AS STRING), '\n',
    '\nPRIOR DECISION:\n',
    '  action: ', COALESCE(di.prior_action, 'none'), '\n',
    '  severity: ', COALESCE(di.prior_severity, 'none'), '\n',
    '  decided_at: ', COALESCE(CAST(di.prior_decided_at AS STRING), 'none'), '\n',
    '  hypothesis: ', COALESCE(di.prior_hypothesis, 'none')
  ),
  MAP['debug', 'true']
));

-- Keep one row per deploy_id so the next window can read the historical call.
-- rca_findings itself is not updated: every window stays in that topic.
INSERT INTO `latest_decision`
SELECT
  COALESCE(deploy_id, 'unknown') AS deploy_id,
  LAST_VALUE(service) AS service,
  LAST_VALUE(severity) AS severity,
  LAST_VALUE(recommended_action) AS recommended_action,
  LAST_VALUE(hypothesis) AS hypothesis,
  LAST_VALUE(confidence) AS confidence,
  LAST_VALUE(window_time) AS decided_at
FROM `rca_findings`
WHERE deploy_id IS NOT NULL
GROUP BY deploy_id;
