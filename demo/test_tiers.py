"""Integrity and regression checks for the three-policy burst trials."""
import json
from pathlib import Path
from shutil import copytree
from tempfile import TemporaryDirectory
import unittest

from replay_tiers import check_events, lines, replay, trial
from tiers import route, workload

ROOT = Path(__file__).parent / "evidence/tiers"


class TierEvidence(unittest.TestCase):
    def test_replay_both_sizes_and_all_three_policies(self):
        report = replay(ROOT)
        self.assertEqual(report, json.loads((ROOT / "summary.json").read_text()))
        self.assertTrue(report["passed"])
        self.assertEqual(set(report["sizes"]), {"5", "10"})

    def test_arrivals_vary_by_seed_and_tenant(self):
        for n in [5, 10]:
            first, second = (workload(n, seed)[3]["offers"] for seed in (317, 829))
            self.assertEqual(len(set(tuple(x) for x in first.values())), n)
            for name, times in first.items():
                self.assertNotEqual(times, second[name])
                self.assertEqual(times, sorted(set(times)))
            self.assertGreater(max(sum(1000*k <= t < 1000*(k+1) for t in first["t02"])
                                   for k in range(2,14)), 4)

    def test_tampered_manifests_and_charges(self):
        cases = [
            ("n5-s317-t01.json", lambda d: d["offer_offsets_ms"].pop(), "driver schedule"),
            ("n5-s317-t04.json", lambda d: d.update(prompt_prefixes=["delay-20 "]), "driver schedule"),
            ("result.json", lambda d: d["routing"]["tenants"]["t00"].update(weight=3), "profile"),
            ("result.json", lambda d: d.update(queue_timeout_ms=200), "deadline"),
            ("n5-s317-proof.json", lambda d: d["settled_by_tenant"].update(t01=0), "tenant charges"),
        ]
        for file, edit, message in cases:
            with self.subTest(file=file), TemporaryDirectory() as tmp:
                base = Path(tmp)
                folder = base / "n5-s317/weighted"
                copytree(ROOT / "n5-s317/weighted", folder)
                data = json.loads((folder / file).read_text())
                edit(data)
                (folder / file).write_text(json.dumps(data))
                with self.assertRaisesRegex(ValueError, message):
                    trial(base, 5, 317, "weighted")

    def test_spending_a_first_slot_is_detected_even_below_global_capacity(self):
        head = lines(ROOT / "n5-s317/weighted/events.jsonl")[0]
        starts = [dict(message="start", id=i, index=0, active=i) for i in range(5)]
        with self.assertRaisesRegex(ValueError, "protected first slot"):
            check_events([head]+starts, route(5, "weighted"), "weighted")

    def test_trace_cannot_lose_a_completion(self):
        events = lines(ROOT / "n5-s317/weighted/events.jsonl")
        with self.assertRaisesRegex(ValueError, "undrained"):
            check_events(events[:-1], route(5, "weighted"), "weighted")
