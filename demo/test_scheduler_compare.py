"""Reject unmatched workloads or unbacked measured completions without a live database."""
import json
from pathlib import Path
from shutil import copytree
from tempfile import TemporaryDirectory
import unittest

from replay_scheduler import read_trial, replay

ROOT = Path(__file__).parent / "evidence/scheduler"


class SchedulerEvidence(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.folder = self.base/"pair-1"/"before"
        copytree(ROOT/"pair-1"/"before", self.folder)

    def test_replay_all(self):
        self.assertEqual(replay(ROOT), json.loads((ROOT/"summary.json").read_text()))

    def test_changed_start(self):
        path = self.folder/"pair-1-b.json"
        cfg = json.loads(path.read_text())
        cfg["start_unix_ms"] += 1
        path.write_text(json.dumps(cfg))
        with self.assertRaisesRegex(ValueError, "arrival offset"):
            read_trial(self.base, 1, "before")

    def test_unexpected_paid_dispatch(self):
        path = self.folder/"pair-1-proof.json"
        proof = json.loads(path.read_text())
        sends, = proof["provider_receipts_and_ledger_totals"]
        sends["physical_attempt_ids"].append("unmatched")
        sends["settled_units"] += 32
        path.write_text(json.dumps(proof))
        with self.assertRaisesRegex(ValueError, "unexpected provider dispatch"):
            read_trial(self.base, 1, "before")

    def test_changed_worker_count(self):
        path = self.folder/"result.json"
        result = json.loads(path.read_text())
        result["workers_per_cell"] = 3
        path.write_text(json.dumps(result))
        with self.assertRaisesRegex(ValueError, "different worker"):
            read_trial(self.base, 1, "before")
