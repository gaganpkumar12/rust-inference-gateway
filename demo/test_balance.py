"""Checks for tier-aware loans and matched measurements on the ten-tenant workload."""

import json
import unittest

from replay_balance import CFG, ROOT, compare
from replay_turns import verify_choices


class BalanceTests(unittest.TestCase):
    def test_three_basic_starts_outrank_four_pro_starts_in_raw_counts_only(self):
        def start(i, active, recent, peers=()):
            return dict(message="start", index=i, active=active, recent=recent, peers=json.dumps(peers))

        events = [{}]
        for i in (0, 3):
            for k in range(2):
                events.extend([start(i, 0, k), dict(message="finish", index=i)])
        events.extend([start(0, 0, 2), start(3, 0, 2), start(3, 1, 3)])
        raw = events + [start(0, 1, 3, [3])]
        balanced = events + [start(3, 2, 4, [0])]
        self.assertEqual(verify_choices(raw, CFG)["raw_count_inversions"], {"t03": 1})
        with self.assertRaisesRegex(ValueError, "lower-priority"):
            verify_choices(raw, CFG, tier_factor=2)
        self.assertEqual(verify_choices(balanced, CFG, tier_factor=2)["raw_count_inversions"], {})
        with self.assertRaisesRegex(ValueError, "lower-priority"):
            verify_choices(balanced, CFG)

    def test_history_rolls_over(self):
        events = [{}]
        for i in range(51):
            events.extend(
                [
                    dict(index=0, message="start", active=0, recent=min(i, 48), peers="[]"),
                    dict(index=0, message="finish"),
                ]
            )
        self.assertEqual(verify_choices(events, CFG, tier_factor=2)["contested_loans"], 0)
        events[-2]["recent"] = 49
        with self.assertRaisesRegex(ValueError, "recent count drift"):
            verify_choices(events, CFG, tier_factor=2)

    def test_desktop_replay(self):
        data = compare(ROOT / "balance")
        old = data["totals"]["original"]
        regressed = data["totals"]["regression"]
        for name, within, loans in [("t08", 47, -83), ("t09", 96, -128)]:
            self.assertEqual(regressed["within"][name] - old["within"][name], within)
            self.assertEqual(regressed["borrowed"][name] - old["borrowed"][name], loans)
        self.assertEqual(regressed["relative_to_target"], dict(t02=0, t08=-36, t09=-32))
        failed = data["stress"]["stress1"]
        self.assertEqual(failed["charged_missing"], 3)
        self.assertEqual(failed["missing"], {"headers_deadline": 3})
        self.assertEqual(failed["gaps"], 11)
        self.assertEqual(max(failed["driver_max_p95"]), 19)
        second = data["stress"]["stress2"]
        self.assertEqual(second["charged_missing"], 11)
        self.assertEqual(second["missing"], {"headers_deadline": 11})
        self.assertEqual(second["gaps"], 7)
        self.assertEqual(max(second["driver_max_p95"]), 24)
        trials = data["trials"]
        self.assertEqual({r["driver"] for pair in trials.values() for r in pair}, {failed["driver"]})
        self.assertEqual(sum(r["raw_count_inversions"]["t08"] for r in trials["regression"]), 74)
        self.assertEqual(sum(r["raw_count_inversions"]["t09"] for r in trials["regression"]), 160)
        self.assertEqual(trials["regression"][0]["gateway"], trials["before"][0]["gateway"])
        self.assertNotEqual(trials["before"][0]["gateway"], trials["after"][0]["gateway"])
        for r in trials["after"]:
            self.assertEqual(r["raw_count_inversions"], {})
        repeat = data["totals"]["after"]
        self.assertEqual(repeat["relative_to_target"], dict(t02=5, t08=1, t09=1))
        self.assertEqual((repeat["steady"], repeat["seconds"]), (2668, 120))
        self.assertEqual((repeat["gaps"], repeat["light"]), (0, 280))
        self.assertEqual(data["matched"]["omitted_repeat_and_burst"], [[1, 4], [2, 3]])
        self.assertEqual(data["matched"]["matched_seconds"], 96)
        self.assertEqual(data["all_final_rps"], 20.433)
