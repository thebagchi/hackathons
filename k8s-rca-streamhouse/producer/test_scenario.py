"""The anomaly stays on payments. Neighbouring deployments do not inherit it."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from producer.scenario import build_scenario, topic_records


def _by_id(frame: dict) -> dict:
    return {row["deploy_id"]: row for row in frame["deployments"]}


class ScenarioTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.scenario = build_scenario()
        cls.frames = cls.scenario["frames"]

    def test_baseline_has_no_anomaly(self):
        frame = _by_id(self.frames[13])
        self.assertNotIn("dep-notify-7", frame)
        for row in frame.values():
            self.assertFalse(row["anomaly_error_rate"])
            self.assertEqual(row["rca"]["severity"], "NOMINAL")

    def test_only_payments_is_an_incident(self):
        frame = _by_id(self.frames[14])
        self.assertTrue(frame["dep-payments-221"]["anomaly_error_rate"])
        self.assertEqual(frame["dep-payments-221"]["rca"]["severity"], "INCIDENT")
        self.assertEqual(frame["dep-payments-221"]["rca"]["recommended_action"], "ROLLBACK")
        self.assertGreater(frame["dep-payments-221"]["error_rate"], 5)
        for deploy_id, row in frame.items():
            if deploy_id == "dep-payments-221":
                continue
            self.assertFalse(row["anomaly_error_rate"])
            self.assertNotEqual(row["rca"]["severity"], "INCIDENT")

    def test_payments_stays_incident_when_notify_joins(self):
        before = _by_id(self.frames[15])["dep-payments-221"]
        during = _by_id(self.frames[16])
        self.assertIn("dep-notify-7", during)
        self.assertEqual(during["dep-notify-7"]["rca"]["severity"], "NOMINAL")
        self.assertEqual(during["dep-payments-221"]["rca"]["severity"], "INCIDENT")
        self.assertEqual(during["dep-payments-221"]["status"], "DEGRADED")
        self.assertEqual(before["rca"]["recommended_action"], "ROLLBACK")
        self.assertNotIn("checkout", during["dep-payments-221"]["rca"]["hypothesis"])
        self.assertNotIn("notifications", during["dep-payments-221"]["rca"]["hypothesis"])
        self.assertIn("Historical decision", during["dep-payments-221"]["rca"]["reasoning"])
        self.assertEqual(during["dep-payments-221"]["rca"]["prior_action"], "ROLLBACK")

    def test_recovery_keeps_the_rollback_as_history(self):
        incident = _by_id(self.frames[19])["dep-payments-221"]
        recovered = _by_id(self.frames[20])["dep-payments-221"]
        self.assertEqual(incident["rca"]["recommended_action"], "ROLLBACK")
        self.assertEqual(recovered["status"], "ROLLED_BACK")
        self.assertFalse(recovered["anomaly_error_rate"])
        self.assertEqual(recovered["rca"]["severity"], "NOMINAL")
        self.assertEqual(recovered["rca"]["recommended_action"], "NONE")
        self.assertEqual(recovered["rca"]["prior_action"], "ROLLBACK")
        self.assertIn("earlier ROLLBACK", recovered["rca"]["reasoning"])
        actions = [item["recommended_action"] for item in recovered["decisions"]]
        self.assertIn("ROLLBACK", actions)
        self.assertEqual(actions[-1], "NONE")
        self.assertGreater(recovered["restart_count"], 0)

    def test_checkout_is_unchanged_by_the_incident(self):
        early = _by_id(self.frames[14])["dep-checkout-1042"]
        late = _by_id(self.frames[23])["dep-checkout-1042"]
        self.assertEqual(early["status"], "SUCCEEDED")
        self.assertEqual(late["rca"]["severity"], "NOMINAL")
        self.assertEqual(late["rca"]["recommended_action"], "NONE")
        self.assertFalse(late["anomaly_error_rate"])

    def test_inventory_latency_is_a_watch_not_an_incident(self):
        quiet = _by_id(self.frames[17])["dep-inventory-88"]
        watched = _by_id(self.frames[18])["dep-inventory-88"]
        self.assertEqual(quiet["rca"]["severity"], "NOMINAL")
        self.assertEqual(watched["rca"]["severity"], "WATCH")
        self.assertEqual(watched["rca"]["recommended_action"], "WATCH")
        self.assertFalse(watched["anomaly_error_rate"])
        self.assertGreaterEqual(watched["latency_p99_ms"], 200)

    def test_topics_keep_the_error_logs_on_payments(self):
        topics = topic_records(self.scenario)
        errors = [row for row in topics["pod_logs"] if row["level"] == "ERROR"]
        self.assertTrue(errors)
        self.assertTrue(any(row["deploy_id"] == "dep-payments-221" for row in errors))
        self.assertTrue(
            all(
                row["deploy_id"] == "dep-payments-221"
                or (row["deploy_id"] == "dep-search-15" and "disk" in row["message"])
                for row in errors
            )
        )
        self.assertEqual(topics["human_feedback"][0]["deploy_id"], "dep-payments-221")
        self.assertEqual(topics["human_feedback"][0]["author"], "Priya")
        self.assertEqual(topics["human_feedback"][0]["verdict"], "APPROVE")
        times = [row["event_time"] for row in topics["metrics"]]
        self.assertEqual(times, sorted(times))

    def test_first_approval_does_not_wait_for_the_others(self):
        opened = _by_id(self.frames[14])["dep-payments-221"]["review"]
        taken = _by_id(self.frames[15])["dep-payments-221"]["review"]
        later = _by_id(self.frames[18])["dep-payments-221"]["review"]
        self.assertTrue(opened["needed"])
        self.assertIsNone(opened["taken_by"])
        self.assertEqual(taken["taken_by"]["author"], "Priya")
        self.assertEqual(later["taken_by"]["author"], "Priya")
        mina = next(row for row in later["reviewers"] if row["author"] == "Mina")
        self.assertIsNone(mina["verdict"])
        luis = next(row for row in later["reviewers"] if row["author"] == "Luis")
        self.assertEqual(luis["verdict"], "APPROVE")
        search_waiting = _by_id(self.frames[16])["dep-search-15"]["review"]
        search_taken = _by_id(self.frames[17])["dep-search-15"]["review"]
        self.assertIsNone(search_waiting["taken_by"])
        self.assertEqual(search_taken["taken_by"]["author"], "Luis")
        self.assertIsNone(_by_id(self.frames[17])["dep-checkout-1042"]["review"]["taken_by"])

    def test_search_disk_anomaly_suggests_log_cleanup(self):
        quiet = _by_id(self.frames[15])["dep-search-15"]
        flagged = _by_id(self.frames[16])["dep-search-15"]
        later = _by_id(self.frames[18])["dep-search-15"]
        others = _by_id(self.frames[16])
        self.assertFalse(quiet["anomaly_disk"])
        self.assertFalse(quiet["anomaly_log_volume"])
        self.assertTrue(flagged["anomaly_disk"])
        self.assertTrue(flagged["anomaly_log_volume"])
        self.assertGreater(flagged["disk_used_pct"], 85)
        self.assertEqual(flagged["rca"]["recommended_action"], "CLEANUP")
        self.assertEqual(flagged["rca"]["severity"], "WATCH")
        self.assertIn("Clean up pod logs", flagged["rca"]["reasoning"])
        self.assertEqual(later["rca"]["prior_action"], "CLEANUP")
        self.assertEqual(later["rca"]["recommended_action"], "CLEANUP")
        self.assertNotEqual(others["dep-checkout-1042"]["rca"]["recommended_action"], "CLEANUP")
        self.assertFalse(others["dep-payments-221"]["anomaly_disk"])
        self.assertEqual(others["dep-payments-221"]["rca"]["recommended_action"], "ROLLBACK")
        together = _by_id(self.frames[17])
        self.assertEqual(together["dep-payments-221"]["rca"]["issue"], "Payment issue")
        self.assertEqual(together["dep-search-15"]["rca"]["issue"], "Disk full")
        self.assertEqual(together["dep-checkout-1042"]["rca"]["issue"], "")


if __name__ == "__main__":
    unittest.main()
