# rca_agent

Streaming agent for one deployment window at a time. The Flink statement in `rca_agent.sql` calls this once per `deployment_impact` row. `deploy_id` on the output row comes from that table, not from the model.

The local dashboard applies these rules in `producer/scenario.py` so the dummy anomaly is visible without a model call.

## Output

Exactly these 6 lines, plain text, in this order:

```text
Hypothesis: [one sentence naming this deploy_id only]
Confidence: [decimal from 0.00 to 1.00]
Recommended Action: [ROLLBACK | CLEANUP | HOLD | WATCH | NONE]
Severity: [INCIDENT | WATCH | NOMINAL]
Evidence: [one sentence, or none]
Reasoning: [2-3 sentences]
```

## Decision order

1. `anomaly_error_rate` is the output of `ML_DETECT_ANOMALIES` on `error_rate`, partitioned by `deploy_id`. `INCIDENT` and `ROLLBACK` are reserved for this flag being true. A raw error rate that merely looks high, with the flag false, is still inside the trained bound.
2. `anomaly_disk` and `anomaly_log_volume` are `ML_DETECT_ANOMALIES` on `disk_used_pct` and `log_bytes_mb`, each partitioned by `deploy_id`. Either flag means `WATCH` and `CLEANUP`: delete pod logs. Do not roll the deployment back. A raw disk percent under the trained bound does not qualify.
3. Restarts, or an error rate at or above 2 percent, with the flags false: `WATCH` and `HOLD`.
4. p99 latency at or above 200 ms, with the flags false: `WATCH` and `WATCH`.
5. Otherwise: `NOMINAL` and `NONE`.
6. Historical decision. `PRIOR DECISION` is the last finding for this same `deploy_id`, kept in `latest_decision`. `rca_findings` keeps every earlier call.
   - No prior: decide from rules 1–5.
   - Prior `ROLLBACK` and the error-rate flag still true: stay `INCIDENT` / `ROLLBACK`. Say that historical call still holds.
   - Prior `ROLLBACK`, error-rate flag now false, error rate under 2 percent: `NOMINAL` / `NONE`. The historical rollback stands and this window has recovered. Leftover restarts from that incident do not open a new watch.
   - Prior `CLEANUP` and a disk or log-volume flag still true: stay `WATCH` / `CLEANUP`.
   - Prior `WATCH` or `HOLD` while rule 3 or 4 still applies: keep that call and say it continues.

A finding names only the `deploy_id` in the input. Another service's history does not change this row.
