"""Integrity checks for the saved 10:1 experiments."""
import json
from pathlib import Path
from shutil import copytree
from tempfile import TemporaryDirectory
import unittest

from replay_skew import measure, replay

ROOT = Path(__file__).parent / "evidence/skew"


class SkewEvidence(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name)
        self.folder = self.base / "pair-1/protected"
        copytree(ROOT / "pair-1/protected", self.folder)

    def test_replay_in_both_directions(self):
        report = replay(ROOT)
        self.assertEqual(report, json.loads((ROOT / "summary.json").read_text()))
        self.assertTrue(report["protected"]["passed"])
        self.assertFalse(report["shared"]["passed"])
        for trial in report["protected"]["trials"]:
            self.assertEqual(trial["large"]["offered"], trial["small"]["offered"] * 10)

    def check_tamper(self, name, edit, message):
        path = self.folder / name
        data = json.loads(path.read_text())
        edit(data)
        path.write_text(json.dumps(data))
        with self.assertRaisesRegex(ValueError, message):
            measure(self.base, 1, "protected")

    def test_cannot_lower_heavy_rate(self):
        self.check_tamper("pair-1-a.json", lambda c: c.update(offered_per_second=10), "rate or delay")

    def test_cannot_remove_spikes(self):
        self.check_tamper("pair-1-b.json", lambda c: c.update(prompt_prefixes=["delay-40 "]), "rate or delay")

    def test_cannot_add_a_worker(self):
        self.check_tamper("result.json", lambda c: c["routing"].update(shared_workers=3), "capacity")

    def test_missing_receipt(self):
        self.check_tamper("pair-1-proof.json", lambda c: c["provider_timings"].popitem(), "receipt drift")

    def test_cannot_report_instant_service(self):
        def change_time(proof):
            next(iter(proof["provider_timings"].values()))["elapsed_us"] = 1
        self.check_tamper("pair-1-proof.json", change_time, "provider delay")

    def test_cannot_reuse_a_success(self):
        def duplicate(proof):
            rows = proof["charged_successes"]["b"]
            rows[0]["attempt_id"] = rows[1]["attempt_id"]
        self.check_tamper("pair-1-proof.json", duplicate, "unverified or reused")
