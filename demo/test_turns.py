"""Evidence regression checks for weighted lending and the original t02 gap."""

import json
import unittest

from replay_turns import ROOT, compare, read_lines, verify_choices
from tiers import route


class TurnTests(unittest.TestCase):
    def test_original_gap_was_recorded_on_arrival_to_an_empty_queue(self):
        trial = ROOT / "gaps/after1"
        bursts = json.loads((trial / "report.json").read_text())["bursts"]
        events = [e for b in bursts for e in b["gap_events"]]
        self.assertEqual(events, [dict(index=2, active=0, gap_ms=1026, empty_ms=630)])
        rows = read_lines(trial / "requests.jsonl.gz")
        self.assertEqual(sum(s["error"] == "queue_timeout" for s in rows if s["tenant"] == "t02"), 184)

    def test_replay_rejects_an_unearned_loan(self):
        cfg = route(10, "weighted")

        def start(i, active, recent, peers=()):
            return dict(message="start", index=i, active=active, recent=recent, peers=json.dumps(peers))

        events = [{}, start(0, 0, 0), start(0, 1, 1), start(2, 0, 0), dict(message="finish", index=0)]
        with self.assertRaisesRegex(ValueError, "lower-priority"):
            verify_choices(events + [start(0, 1, 2, [2])], cfg)
        # A below-share enterprise peer must come first even with a long history.
        with self.assertRaisesRegex(ValueError, "lower-priority"):
            verify_choices(events + [start(4, 0, 0), start(4, 1, 1), start(2, 1, 1, [4])], cfg)
        with self.assertRaisesRegex(ValueError, "recent count drift"):
            verify_choices(events + [start(2, 1, 0, [0])], cfg)

    def test_only_the_last_two_rotations_count(self):
        cfg = route(10, "weighted")
        events = [{}]
        for i in range(34):
            events.extend(
                [
                    dict(index=0, message="start", active=0, recent=min(i, 32), peers="[]"),
                    dict(index=0, message="finish"),
                ]
            )
        self.assertEqual(verify_choices(events, cfg)["contested_loans"], 0)
        events[-2]["recent"] = 33
        with self.assertRaisesRegex(ValueError, "recent count drift"):
            verify_choices(events, cfg)

    def test_matched_trials(self):
        result = compare()
        historic = result["historical_t02"]
        self.assertEqual(
            historic["before"], dict(timely=203, steady=175, first=65, borrowed=138, expired=357)
        )
        self.assertEqual(historic["after"], dict(timely=195, steady=171, first=64, borrowed=131, expired=365))
        self.assertEqual(result["all_runs"]["before"]["t02"]["timely"], 202)
        self.assertEqual(result["all_runs"]["after"]["t02"]["timely"], 224)
        self.assertEqual(result["comparison"]["omitted_repeat_and_burst"], [[2, 2], [2, 4]])
        self.assertEqual(result["all_runs"]["including_repeat"]["seconds"], 180)
        self.assertEqual(result["runs"]["after2"]["gaps"], 2)
        qualified = result["calibrated_runs"]["including_repeat"]
        self.assertEqual((qualified["seconds"], qualified["rps"]), (120, 22.15))
        self.assertEqual((qualified["gaps"], qualified["light"]), (0, 280))
        self.assertEqual(qualified["t02"], dict(timely=228, steady=196, first=61, borrowed=167, expired=332))
        drivers = set()
        hashes = {"before": set(), "after": set()}
        for name, details in result["runs"].items():
            recorded = json.loads((ROOT / "turns" / name / "report.json").read_text())
            drivers.add(recorded["driver_sha256"])
            version = "after" if name == "repeat" else name[:-1]
            hashes[version].add(recorded["sha256"])
            if version == "after":
                self.assertGreater(details["contested_loans"], 0)
                self.assertGreater(details["wins_over_lower_ratio"].get("t02", 0), 0)
        for i in (1, 2):
            previous = json.loads((ROOT / "gaps" / f"after{i}" / "report.json").read_text())
            self.assertIn(previous["sha256"], hashes["before"])
            self.assertIn(previous["driver_sha256"], drivers)
        self.assertEqual(len(drivers), 1)
        self.assertEqual([len(v) for v in hashes.values()], [1, 1])
        self.assertNotEqual(hashes["before"], hashes["after"])
