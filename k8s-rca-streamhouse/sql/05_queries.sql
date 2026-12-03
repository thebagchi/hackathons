-- Ad-hoc reads. Stop each cell when you are done so the pool can idle.
-- Do not stop current_deployments, the window tables, deployment_impact,
-- or rca_findings. Those are the running pipeline.

-- Current rollout of every deployment.
SELECT deploy_id, service, version, status, replicas_ready, updated_at
FROM `current_deployments`;

-- The payments spike. Other deploy_ids stay false.
SELECT deploy_id, service, version, error_rate, restart_count, anomaly_error_rate, sample_error
FROM `deployment_impact`
WHERE anomaly_error_rate = TRUE;

-- Decision currently in force. One row per deploy_id.
SELECT deploy_id, service, severity, recommended_action, hypothesis, decided_at
FROM `latest_decision`;

-- Full history for one deployment, oldest first. The recovery row cites the earlier ROLLBACK.
SELECT window_time, severity, recommended_action, prior_action, hypothesis, reasoning
FROM `rca_findings`
WHERE deploy_id = 'dep-payments-221';
