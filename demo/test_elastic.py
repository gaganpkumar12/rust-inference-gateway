"""Replay and adversarial checks for the three-way capacity experiment."""
import json
from pathlib import Path
from shutil import copytree
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from replay_elastic import replay
from replay_skew import audit_capacity, measure

ROOT = Path(__file__).parent / "evidence/elastic"


class ElasticEvidence(unittest.TestCase):
    def test_archived_comparison(self):
        data = replay(ROOT)
        self.assertEqual(data, json.loads((ROOT / "summary.json").read_text()))
        self.assertTrue(data["comparison"]["passed"])
        for run in data["elastic"]["trials"]:
            borrower = run["large"]["tenant"]
            self.assertGreater(run["loans_with_warmup"][borrower], 0)
            self.assertTrue(run["passed"])

    def test_one_lost_answer_cannot_hide_in_an_aggregate(self):
        report = replay(ROOT)
        trial = report["elastic"]["trials"][0]
        trial["small"]["timely"] = report["protected"]["trials"][0]["small"]["timely"] - 1
        with patch("replay_elastic.replay_skew", return_value=report):
            self.assertFalse(replay(ROOT)["comparison"]["passed"])

    def test_no_gain_is_not_a_pass(self):
        data = replay(ROOT)
        data["elastic"]["totals"] = data["protected"]["totals"]
        with patch("replay_elastic.replay_skew", return_value=data):
            self.assertFalse(replay(ROOT)["comparison"]["passed"])

    def test_reject_incorrect_policy_or_duplicate_loan(self):
        source = ROOT / "pair-1/elastic"
        trial = measure(ROOT, 1, "elastic")[0]
        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            trace = json.loads((source / "capacity.json").read_text())
            trace[0]["elastic"] = False
            (folder / "capacity.json").write_text(json.dumps(trace))
            with self.assertRaisesRegex(ValueError, "configuration"):
                audit_capacity(folder, "elastic", trial)
            trace[0]["elastic"] = True
            trace.append(trace[-1])
            (folder / "capacity.json").write_text(json.dumps(trace))
            with self.assertRaisesRegex(ValueError, "duplicate"):
                audit_capacity(folder, "elastic", trial)

    def test_reject_relaxed_queue_deadline(self):
        with TemporaryDirectory() as tmp:
            folder = Path(tmp) / "pair-1/elastic"
            copytree(ROOT / "pair-1/elastic", folder)
            path = folder / "result.json"
            cfg = json.loads(path.read_text())
            cfg["queue_timeout_ms"] = 500
            path.write_text(json.dumps(cfg))
            with self.assertRaisesRegex(ValueError, "capacity or timeout"):
                measure(Path(tmp), 1, "elastic")
