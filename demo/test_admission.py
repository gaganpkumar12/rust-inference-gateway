"""Recompute the benchmark and reject edits that would skew the comparison."""
import json
from pathlib import Path
from shutil import copytree
from tempfile import TemporaryDirectory
import unittest

from replay_admission import measured, replay

ROOT = Path(__file__).parent / "evidence/admission"


class AdmissionEvidence(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.folder = self.base / "pair-1/on"
        copytree(ROOT / "pair-1/on", self.folder)

    def test_replay(self):
        for folder in [ROOT, ROOT.with_name("admission-idle-bug")]:
            with self.subTest(folder=folder.name):
                self.assertEqual(replay(folder), json.loads((folder / "summary.json").read_text()))

    def test_cannot_extend_queue_deadline(self):
        path = self.folder / "result.json"
        result = json.loads(path.read_text())
        result["queue_timeout_ms"] += 100
        path.write_text(json.dumps(result))
        with self.assertRaisesRegex(ValueError, "capacity or deadline"):
            measured(self.base, 1, "on")

    def test_cannot_delay_one_tenant(self):
        path = self.folder / "pair-1-b.json"
        cfg = json.loads(path.read_text())
        cfg["start_unix_ms"] += 1
        path.write_text(json.dumps(cfg))
        with self.assertRaisesRegex(ValueError, "offset drift"):
            measured(self.base, 1, "on")

    def test_cannot_hide_a_provider_send(self):
        path = self.folder / "pair-1-proof.json"
        proof = json.loads(path.read_text())
        group, = proof["provider_receipts_and_ledger_totals"]
        group["physical_attempt_ids"].append("extra")
        group["settled_units"] += 32
        path.write_text(json.dumps(proof))
        with self.assertRaisesRegex(ValueError, "unaccounted provider work"):
            measured(self.base, 1, "on")

    def test_late_load_generator_invalidates_run(self):
        path = self.folder / "pair-1-a.jsonl"
        rows = [json.loads(line) for line in path.read_text().splitlines()]
        for row in rows:
            if row["steady"] and row["end_to_end_ms"] > 20:
                row["scheduling_lag_ms"] = 21
        path.write_text("".join(json.dumps(r)+"\n" for r in rows))
        with self.assertRaisesRegex(ValueError, "uncalibrated"):
            measured(self.base, 1, "on")
