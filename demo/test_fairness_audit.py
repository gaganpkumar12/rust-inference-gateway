from copy import deepcopy
import json
from pathlib import Path
import unittest

from fairness_audit import audit, plan, replay

HISTORICAL = Path(__file__).parent / "evidence/equal-capacity"
FIRST = HISTORICAL / "trial-1-cell-1"


class AuditTest(unittest.TestCase):
    def setUp(self):
        self.cfg = {k:json.loads(Path(f"{FIRST}-{k}.json").read_text()) for k in ("a","b")}
        self.rows = {k:[json.loads(line) for line in Path(f"{FIRST}-{k}.jsonl").read_text().splitlines()]
                     for k in self.cfg}
        self.proof = json.loads(Path(f"{FIRST}-proof.json").read_text())

    def test_historical(self):
        first = replay(HISTORICAL)["trial-1-cell-1"]
        self.assertEqual((first["a"]["qualified"],first["b"]["qualified"]), (5,43))
        self.assertEqual(first["a"]["disqualified"], {"queue_timeout":67})

    def test_schedule(self):
        a, b = [plan(117, i, 60) for i in (0, 1)]
        self.assertEqual(a, plan(117, 0, 60))
        self.assertEqual(a["launch_order"], b["launch_order"][::-1])
        self.assertEqual(sum(plan(0,0,0)["offset_ms"].values()), 0)

    def test_bad_receipt_or_charge(self):
        for field in ("attempt_id","request_id","settled_units"):
            proof = deepcopy(self.proof)
            proof["charged_successes"]["a"][0][field] = None
            with self.subTest(field=field), self.assertRaises(ValueError):
                audit(self.rows, self.cfg, proof)
        group, = self.proof["provider_receipts_and_ledger_totals"]
        group["physical_attempt_ids"][1] = group["physical_attempt_ids"][0]
        with self.assertRaisesRegex(ValueError, "duplicate provider"):
            audit(self.rows, self.cfg, self.proof)

    def test_schedule_drift(self):
        self.rows["a"][0]["scheduled_unix_ms"] += 1
        with self.assertRaisesRegex(ValueError, "schedule mismatch"):
            audit(self.rows, self.cfg, self.proof)

    def test_late_or_missing_success(self):
        for r in self.rows["a"]:
            if r["status"] == 200 and r["steady"]:
                r["end_to_end_ms"] = 2501
        a = audit(self.rows, self.cfg, self.proof)["a"]
        self.assertEqual(a["qualified"], 0)
        self.assertIsNone(a["longest_between_successes_ms"])
        self.assertEqual(a["longest_silence_in_window_ms"], 6000)
        self.assertEqual(a["disqualified"]["late_200"], 5)
