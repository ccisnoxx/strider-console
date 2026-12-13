"""控制回执与关批证据交叉核对的反例，端到端运行见 scripts/sc302。"""

import unittest
from types import SimpleNamespace

from strider_console.services.delivery import assess_observation


class BatchAssessmentTests(unittest.TestCase):
    def setUp(self):
        self.worker = SimpleNamespace(
            id="exec",
            control_run_id="control",
            owner_epoch=2,
            control_status="succeeded",
            exit_status="VERIFIED",
            exit_code=0,
            evidence_status="CONFIRMED",
        )
        self.snapshot = {
            "spider_kind": "BatchSpider",
            "trigger_id": "trigger",
            "deployment": {"id": "local"},
            "crawl_run_id": "crawl",
            "runtime_run_id": "runtime",
        }
        self.result = {
            "execution_status": "succeeded",
            "delivery_status": "complete",
            "succeeded": 10,
            "dead": 0,
            "uncertain": 0,
            "pending_events": 0,
            "failed_events": 0,
            "shutdown_incomplete": False,
            "source_succeeded": 2,
            "source_failed": 0,
        }
        self.receipt = {
            "run_id": "control",
            "owner_epoch": 2,
            "status": "succeeded",
            "exit_code": 0,
            "run_result": self.result,
        }
        self.batch = {
            "dispatch": {"counts": {"active": 0, "pending_nodes": 0, "unsettled": 0}},
            "origin": "takeover",
            "batch_id": "42",
            "batch_epoch": 2,
            "closed_by": "peer",
            "settlement": {"total": 2, "done": 2, "succeeded": 2, "failed": 0},
        }

    def assert_unknown(self, reason):
        view, blockers = assess_observation(
            self.worker,
            self.snapshot,
            self.receipt,
            {"tasks": self.batch, "failures": [], "gaps": [], "business": None},
            summaries=[],
        )
        self.assertEqual(view["acceptance_status"], "UNKNOWN")
        self.assertIn("batch." + reason, blockers)
        self.assertIsNone(view["batch_monitor"]["settlement"])
        self.assertFalse(view["batch_monitor"]["confirmed"])

    def test_missing_execution_receipt_is_not_a_peer_close(self):
        self.receipt = None
        self.assert_unknown("runner_missing")

    def test_stale_owner_even_with_matching_counts(self):
        self.receipt["owner_epoch"] = 1
        self.assert_unknown("runner_missing")

    def test_explicit_gap_is_not_overridden_by_closed_record(self):
        self.result["missing_evidence"] = ["batch_settlement"]
        self.assert_unknown("runner_missing")

    def test_local_or_peer_close_must_be_observed(self):
        self.batch["closed_by"] = None
        self.assert_unknown("closer_missing")

    def test_run_and_batch_are_not_added(self):
        self.result["source_succeeded"] = 4
        self.assert_unknown("receipt_mismatch")

    def test_incomplete_close_is_not_success(self):
        self.batch["settlement"]["total"] = 3
        self.assert_unknown("invalid_outcome")

    def test_not_due_cannot_explain_successful_requests(self):
        self.batch = {"origin": "not_due", "dispatch": self.batch["dispatch"]}
        self.assert_unknown("receipt_mismatch")
