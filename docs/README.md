# Architecture

How the RCA pipeline is built on the F1 Agentic Pit Decisions lab in `quickstart-streamhouse`. How to run it is in the [project README](../README.md).

A pit call becomes an RCA finding. The entity key changes from `car_number` to `deploy_id`. The model is the lab's `llm_textgen_model` (`terraform/agentic-pit-decisions/sql/04-model-llm-textgen.sql`).

![Pipeline](rca-pipeline.svg)

## Lab correspondence

| This project | Pit-decisions file | Role |
|---|---|---|
| `sql/01_sources.sql` | `terraform/agentic-pit-decisions/sql/01-source-car-telemetry.sql` | Kafka topics as Flink sources |
| `sql/02_current_deployments.sql` | `race_standings` in the enrichment join | Upsert of the current entity |
| `sql/04_deployment_impact.sql` | `docs/agentic-pit-decisions/sql/enrichment_anomaly.sql` | Temporal join, then `ML_DETECT_ANOMALIES` |
| `agent/rca_agent.sql` | `streaming_agent_create_agent.sql`, `streaming_agent_pit_decisions.sql` | `CREATE AGENT`, then one finding per scored row |
| `sql/06_latest_decision.sql` | append-only `pit_decisions` | Also an upsert of the last call, so the next window can read it |
| `sql/07_human_decisions.sql` | — | Earliest `APPROVE` per `deploy_id` |

SQL is submitted with the lab shell `uv run f1-sql --file` (`scripts/pit_decisions/sql_shell.py`).

## Planes

```
Sources
  deployment_events, pod_logs, metrics, human_feedback
        │  Kafka, keyed by deploy_id
        ▼
Flink
  current_deployments     LAST_VALUE, upsert, primary key deploy_id
  error_rate_windows       20s tumble of error rate, latency, restarts, disk, log bytes
  error_log_windows        error-line counts for the same tumble
  deployment_impact        temporal join, then three anomaly models
        │  one row per deploy_id per window
        ▼
Agent
  rca_agent on llm_textgen_model
  reads latest_decision FOR SYSTEM_TIME AS OF the window
  appends rca_findings
  upserts latest_decision from that append
        │
        ▼
Serving
  console, Flink SQL, Lightning Tables, MCP
  human_decisions is the first approval, not a second model
```

## Why the join is before the models

`deployment_impact` joins `current_deployments` on `window_time` before the `OVER` aggregations. The pit lab showed that `FOR SYSTEM_TIME AS OF` emits nothing once an `OVER` has stripped the rowtime from `window_time`. The same order is used when the agent reads `latest_decision`: the prior call is joined in a CTE, then `AI_RUN_AGENT` runs.

`deploy_id` on `rca_findings` is copied from `deployment_impact`. The model fills the six labeled lines. It does not choose which deployment the row belongs to.

## Isolation

`ML_DETECT_ANOMALIES` is `PARTITION BY deploy_id`, once each for `error_rate`, `disk_used_pct`, and `log_bytes_mb`. Training size, bounds, and the anomaly flag belong to that deployment. The payments step never enters the checkout or search model.

The flag is the incident, and only when the value is above the upper bound. A downward step after a rollback is a recovery, so it does not open a new incident. `is_anomaly` is null until the training window fills, and null fails the `WHEN`, so those windows stay quiet. That is the rule in `enrichment_anomaly.sql`.

## Decision

The agent weighs one window of one `deploy_id`, in this order:

1. `anomaly_error_rate` true and above the bound: `INCIDENT` / `ROLLBACK`.
2. `anomaly_disk` or `anomaly_log_volume` true: `WATCH` / `CLEANUP`. Delete pod logs. Do not roll back.
3. Restarts above zero, or error rate at 2% or more, with the flags false: `WATCH` / `HOLD`.
4. p99 at 200 ms or more, flags false: `WATCH` / `WATCH`.
5. Otherwise: `NOMINAL` / `NONE`.
6. History overrides a fresh reading when the prior call is still the right one. Prior `ROLLBACK` and the error-rate flag still true stays `ROLLBACK`. Prior `ROLLBACK` and the error rate back under 2% becomes `NONE`, and the reasoning names that earlier rollback. Leftover restarts do not open a watch. Prior `CLEANUP` with disk or log volume still anomalous stays `CLEANUP`.

## History and reviewers

| Table | Mode | What it is for |
|---|---|---|
| `rca_findings` | append | Full trail. One row per deployment per window. |
| `latest_decision` | upsert, key `deploy_id` | The call the next window reads. Created empty before the agent statement, then filled from `rca_findings`. |
| `human_feedback` | append | Every vote: author, role, verdict, action. |
| `human_decisions` | upsert, key `deploy_id` | The earliest `APPROVE` only. Later votes stay on `human_feedback` and do not move this row. |

The console draws the append trail (`ROLLBACK w15–w20 → NONE w21`) and the taken-by line from the earliest approval.

## What reads the result

`current_deployments` is the live rollout. `rca_findings` is the history, the same shape as `pit_decisions`. Lightning Tables on those two topics are what MCP and other agents query. The console reads `latest_decision` for the call now in force and `human_decisions` for who confirmed it.

```sql
SELECT deploy_id, service, version, status, replicas_ready
FROM `current_deployments`;
```

```sql
SELECT deploy_id, service, error_rate, restart_count, anomaly_error_rate,
       disk_used_pct, anomaly_disk, anomaly_log_volume
FROM `deployment_impact`
WHERE anomaly_error_rate = TRUE
   OR anomaly_disk = TRUE
   OR anomaly_log_volume = TRUE;
```

```sql
SELECT window_time, severity, recommended_action, prior_action, hypothesis, reasoning
FROM `rca_findings`
WHERE deploy_id = 'dep-payments-221';
```

## Modules

| Path | In the architecture |
|---|---|
| `sql/` | Sources, upserts, windows, the anomaly join, history, and the approval upsert. Run in file order. |
| `agent/` | Prompt and the statement that joins the prior decision, calls the model, and writes both `rca_findings` and `latest_decision`. |
| `producer/` | The five overlapping rollouts produced onto the Kafka topics. Findings are not produced here. |
| `dashboard/` | Reads the serving tables. Deploy and connect only start or attach the pipeline above. |
