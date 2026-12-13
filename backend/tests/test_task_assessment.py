"""任务监控的结算边界。真实 Worker / 浏览器场景见 scripts/sc301。"""

import unittest
from types import SimpleNamespace

from strider_console.services.delivery import assess_observation


class TaskAssessmentTests(unittest.TestCase):
    def setUp(self):
        self.worker = SimpleNamespace(
            id="execution",
            control_run_id="control",
            owner_epoch=2,
            exit_status="VERIFIED",
            evidence_status="CONFIRMED",
            control_status="succeeded",
            exit_code=0,
        )
        self.snapshot = {
            "trigger_id": "trigger",
            "deployment": {"id": "local"},
            "crawl_run_id": "crawl",
            "runtime_run_id": "runtime",
            "spider_kind": "TaskSpider",
        }
        self.receipt = {
            "run_id": "control",
            "owner_epoch": 2,
            "status": "succeeded",
            "exit_code": 0,
            "run_result": {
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
            },
        }
        self.check = {
            "business": {"committed_count": 10},
            "failures": [],
            "gaps": [],
            "tasks": {
                "stock": {"counts": {"total": 3, "done": 3, "succeeded": 2, "failed": 1}},
                "settlement": {"counts": {"done": 2, "succeeded": 2, "failed": 0}},
                "dispatch": {"counts": {"active": 0, "unsettled": 0, "pending_nodes": 0}},
            },
        }

    def assess(self):
        return assess_observation(
            self.worker, self.snapshot, self.receipt, self.check, summaries=[]
        )

    def test_partial_evidence_overrides_numerical_agreement(self):
        self.receipt["run_result"]["missing_evidence"] = ["source_settlement"]
        view, blockers = self.assess()
        self.assertEqual(view["acceptance_status"], "UNKNOWN")
        self.assertIn("missing.source_settlement", blockers)
        self.assertIsNone(view["task_monitor"]["settlement"])
        self.assertEqual(view["task_monitor"]["retained"]["done"], 2)

    def test_older_owner_cannot_confirm_current_receipts(self):
        self.receipt["owner_epoch"] = 1
        view, blockers = self.assess()
        self.assertIn("receipt_identity_mismatch", blockers)
        self.assertIsNone(view["task_monitor"]["settlement"])
        self.assertFalse(view["task_monitor"]["confirmed"])

    def test_pending_dispatch_prevents_release_even_after_task_success(self):
        clean, blockers = self.assess()
        self.assertEqual((clean["acceptance_status"], blockers), ("PASSED", []))
        self.check["tasks"]["dispatch"]["counts"]["pending_nodes"] = 1
        view, blockers = self.assess()
        self.assertEqual(view["acceptance_status"], "UNKNOWN")
        self.assertEqual(blockers, ["task.dispatch_pending"])
        self.assertEqual(view["task_monitor"]["settlement"]["done"], 2)
