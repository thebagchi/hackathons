# Kubernetes RCA on Streamhouse

One root-cause call per Kubernetes deployment, every 20 seconds. It runs on the cluster from the sibling lab [quickstart-streamhouse](../quickstart-streamhouse), [F1 Agentic Pit Decisions](../quickstart-streamhouse/docs/agentic-pit-decisions/walkthrough.md). A pit call becomes an RCA finding. The entity key changes from `car_number` to `deploy_id`.

## Salient points

- Many deployments share one timeline. Each `deploy_id` has its own `ML_DETECT_ANOMALIES` model, so a payments spike never trains checkout or search.
- Two kinds of incident at once. An error-rate break is a payment issue and recommends `ROLLBACK`. Disk or log volume past the bound is disk full and recommends `CLEANUP`, not a rollback.
- The next call sees the last one. `rca_findings` keeps every window. `latest_decision` holds the current call, and recovery can cite an earlier `ROLLBACK` instead of reopening on leftover restarts.
- Three reviewers, one confirmation. Priya, Luis, and Mina vote in parallel. The first `APPROVE` is enough. Later votes are kept and do not delay the action.
- Same cluster as the pit lab. SQL goes through `uv run f1-sql`. The agent runs on `llm_textgen_model`. Lightning and MCP read `current_deployments` and `rca_findings`.

## Run

From `quickstart-streamhouse`, create the cluster, the Flink pool, `llm_textgen_model`, and `tmp/agentic-pit-decisions-card.env`:

```powershell
uv run deploy --lab agentic-pit-decisions
```

From this directory, open the console:

```powershell
python dashboard/server.py
```

http://127.0.0.1:8765

| Button | What it does |
|---|---|
| Deploy pipeline | Submits each SQL file with the lab shell `uv run f1-sql --file`, then produces the rollout topics into that Kafka cluster. |
| Connect to existing | Attaches when `current_deployments` and `rca_findings` are already in the catalog. |
| Refresh from cluster | Reads `current_deployments`, `latest_decision`, and `human_decisions` back from Flink. |

The streaming agent writes `rca_findings`. The producer sends `deployment_events`, `pod_logs`, `metrics`, and `human_feedback`. Priya, Luis, and Mina can approve a `ROLLBACK` or `CLEANUP`. The first approval confirms it.

When the log says the pipeline is running, enable Lightning Tables on `current_deployments` and `rca_findings`. The architecture is in [docs/README.md](docs/README.md).

## History

`rca_findings` keeps every window. `latest_decision` keeps the last call for that `deploy_id`, and the next window reads it before writing. The card shows the trail, for example `ROLLBACK w15–w20 → NONE w21`.

On payments, recovery is `NONE` and it names the earlier `ROLLBACK`. On search, a prior `CLEANUP` stays while the disk is still full. Checkout and notifications never pick up the payments incident.

```sql
SELECT window_time, recommended_action, prior_action, reasoning
FROM `rca_findings`
WHERE deploy_id = 'dep-payments-221';
```

## What you see

![Pipeline](docs/rca-pipeline.svg)

![Console](docs/rca-console.svg)

| deploy_id | Call |
|---|---|
| `dep-payments-221` | Payment issue. `ROLLBACK`, then `NONE` after recovery. |
| `dep-search-15` | Disk full. `CLEANUP`. |
| `dep-inventory-88` | Latency watch once p99 crosses 200 ms. |
| `dep-checkout-1042` | Nominal. |
| `dep-notify-7` | Nominal. It starts during the payments incident and stays on its own trail. |
