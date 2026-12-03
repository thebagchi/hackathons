"""The deploy button submits the pipeline in one order, and skips nothing."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from dashboard.flink_deploy import (
    CARD,
    QUICKSTART,
    as_records,
    canonical,
    connect_report,
    f1_sql_command,
    feedback_row,
    issue_name,
    merge_board,
    missing,
    pipeline,
    split_statements,
    submission_outcome,
    table_name,
)


class DeployPlanTest(unittest.TestCase):
    def test_pipeline_order(self):
        labels = [label for label, _ in pipeline()]
        self.assertEqual(
            labels,
            [
                "sources",
                "sources",
                "sources",
                "sources",
                "sources",
                "sources",
                "sources",
                "sources",
                "current_deployments",
                "windows",
                "windows",
                "deployment_impact",
                "decision_history",
                "agent",
                "agent",
                "agent",
                "human_decisions",
            ],
        )
        self.assertIn("CREATE TABLE", pipeline()[0][1])
        agent_sql = [sql for label, sql in pipeline() if label == "agent"]
        self.assertIn("CREATE AGENT", agent_sql[0])
        self.assertIn("rca_findings", agent_sql[1])
        self.assertIn("PRIOR DECISION", agent_sql[1])
        self.assertIn("INSERT INTO `latest_decision`", agent_sql[2])

    def test_comments_do_not_split_the_agent(self):
        text = (ROOT / "agent" / "rca_agent.sql").read_text(encoding="utf-8")
        parts = split_statements(text)
        self.assertEqual(len(parts), 3)

    def test_card_keys_fill_the_form(self):
        creds = canonical(
            {
                "F1_FLINK_REST_ENDPOINT": "https://flink.example",
                "F1_ORGANIZATION_ID": "org",
                "F1_ENVIRONMENT_ID": "env-1",
                "F1_COMPUTE_POOL_ID": "lfcp-1",
                "F1_CATALOG": "env",
                "F1_DATABASE": "cluster",
                "F1_FLINK_API_KEY": "key",
                "F1_FLINK_API_SECRET": "secret",
                "F1_KAFKA_BOOTSTRAP": "pkc.example:9092",
                "F1_KAFKA_API_KEY": "kkey",
                "F1_KAFKA_API_SECRET": "ksecret",
                "F1_CLUSTER_ID": "lkc-1",
            }
        )
        self.assertEqual(missing(creds), [])
        self.assertEqual(creds["catalog"], "env")

    def test_connect_accepts_an_existing_deployment(self):
        ok, present, absent = connect_report({"current_deployments", "rca_findings", "orders"})
        self.assertTrue(ok)
        self.assertEqual(present, ["current_deployments", "rca_findings"])
        self.assertIn("human_decisions", absent)
        self.assertFalse(connect_report({"current_deployments"})[0])
        self.assertEqual(table_name(["`metrics`"]), "metrics")
        self.assertEqual(table_name({"name": "rca_findings"}), "rca_findings")

    def test_live_board_keeps_payment_and_disk_apart(self):
        rows = as_records([["+I", "dep-payments-221", "payments"]], ["deploy_id", "service"])
        self.assertEqual(rows, [{"deploy_id": "dep-payments-221", "service": "payments"}])
        self.assertEqual(issue_name("ROLLBACK", "payments"), "Payment issue")
        self.assertEqual(issue_name("CLEANUP", "search"), "Disk full")
        cards = {
            row["deploy_id"]: row
            for row in merge_board(
                [{"deploy_id": "dep-payments-221", "service": "payments", "version": "4.1.3", "status": "DEGRADED", "replicas_ready": 4, "replicas_desired": 6}],
                [
                    {"deploy_id": "dep-payments-221", "service": "payments", "severity": "INCIDENT", "recommended_action": "ROLLBACK", "hypothesis": "ledger errors", "confidence": "0.94", "decided_at": 1},
                    {"deploy_id": "dep-search-15", "service": "search", "severity": "WATCH", "recommended_action": "CLEANUP", "hypothesis": "disk full", "confidence": 0.91, "decided_at": 2},
                ],
                [{"deploy_id": "dep-payments-221", "author": "Priya", "role": "SRE", "verdict": "APPROVE", "action": "ROLLBACK", "decided_at": 3}],
            )
        }
        self.assertEqual(cards["dep-payments-221"]["rca"]["issue"], "Payment issue")
        self.assertEqual(cards["dep-search-15"]["rca"]["issue"], "Disk full")
        self.assertEqual(cards["dep-payments-221"]["review"]["taken_by"]["author"], "Priya")
        self.assertEqual(cards["dep-payments-221"]["review"]["taken_by"]["action"], "ROLLBACK")
        self.assertEqual(
            [person["author"] for person in cards["dep-search-15"]["review"]["reviewers"]],
            ["Priya", "Luis", "Mina"],
        )
        self.assertIsNone(cards["dep-search-15"]["review"]["taken_by"])

    def test_approval_row_is_a_feedback_record(self):
        from dashboard.flink_deploy import DeployError

        row = feedback_row("dep-search-15", "Luis", "cleanup")
        self.assertEqual(row["author"], "Luis")
        self.assertEqual(row["role"], "service owner")
        self.assertEqual(row["verdict"], "APPROVE")
        self.assertEqual(row["action"], "CLEANUP")
        self.assertIn("dep-search-15", row["deploy_id"])
        with self.assertRaises(DeployError):
            feedback_row("dep-search-15", "Sam", "ROLLBACK")

    def test_existing_object_does_not_drop_later_statements(self):
        self.assertEqual(submission_outcome(0, "RUNNING"), "ok")
        self.assertEqual(submission_outcome(1, "Agent rca_agent already exists in Catalog"), "skip")
        self.assertEqual(submission_outcome(1, "FAILED: Encountered TIMESTAMP_DIFF"), "fail")
        decided = {
            row["deploy_id"]: row
            for row in merge_board(
                [],
                [
                    {"deploy_id": "dep-payments-221", "service": "payments", "severity": "WATCH", "recommended_action": "HOLD", "hypothesis": "later", "confidence": 0.4, "decided_at": "2026-12-03 06:07:39.999"},
                    {"deploy_id": "dep-payments-221", "service": "payments", "severity": "INCIDENT", "recommended_action": "ROLLBACK", "hypothesis": "earlier", "confidence": 0.9, "decided_at": "2026-12-03 06:05:00.000"},
                ],
                [],
            )
        }
        self.assertEqual(decided["dep-payments-221"]["rca"]["recommended_action"], "HOLD")
        self.assertEqual(decided["dep-payments-221"]["rca"]["issue"], "")

    def test_sql_is_submitted_with_the_quickstart_shell(self):
        command = f1_sql_command(QUICKSTART / "docs" / "agentic-pit-decisions" / "sql" / "enrichment_anomaly.sql")
        self.assertEqual(command[:4], ["uv", "run", "--project", str(QUICKSTART)])
        self.assertIn("f1-sql", command)
        self.assertEqual(command[command.index("--creds") + 1], str(CARD))
        self.assertTrue(command[-1].endswith("enrichment_anomaly.sql"))


if __name__ == "__main__":
    unittest.main()
