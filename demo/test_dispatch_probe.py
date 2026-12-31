"""Recompute the timing and fairness results from matched, anonymized driver traces."""

from collections import Counter
import gzip
import json
from pathlib import Path
import unittest

from dispatch_probe import summarize
from tiers import SEEDS, workload

ROOT = Path(__file__).resolve().parent / "evidence/dispatch"


class DispatchEvidence(unittest.TestCase):
    def test_incident_totals(self):
        stats = [json.loads(line) for line in (ROOT / "historical.jsonl").read_text().splitlines()]
        original = json.loads((ROOT.parent / "observability/ten-tenants.json").read_text())
        self.assertEqual(stats[-1]["starvation_events_total"], 55)
        self.assertEqual(stats[-1]["provider_duration_seconds_count"], original["rounds"][-1]["receipts"])
        self.assertEqual(sum(burst["client_no_response"] for burst in original["rounds"]), 56)

    def test_desktop_gap_was_separate_from_the_light_rejection(self):
        folder = ROOT / "desktop-after"
        bursts = json.loads((folder / "report.json").read_text())["bursts"]
        self.assertEqual([sum(b["starvation"].values()) for b in bursts], [0, 0, 1, 1, 1])
        self.assertEqual(bursts[2]["starvation"]["basic"], 1)
        with gzip.open(folder / "requests.jsonl.gz", "rt") as stream:
            samples = [json.loads(line) for line in stream]
        light = [r for r in samples if r["tenant"] in {"t01", "t06"} and r["status"] != 200]
        self.assertEqual([(r["burst"], r["status"]) for r in light], [(1, 429)])
        by_id = {r["ordinal"]: r for r in samples if r["burst"] == 2 and r["tenant"] == "t02"}
        offers = workload(10, bursts[2]["seed"])[3]["offers"]["t02"]
        self.assertEqual([by_id[i]["status"] for i in range(19, 24)], [200, 200, 429, 429, 200])
        self.assertLess(offers[23] - offers[22], 1000)
        self.assertGreater(offers[23] - offers[21], 1000)
        self.assertLess(by_id[23]["queue_ms"], 5)

    def verify(self, folder):
        report = json.loads((folder / "report.json").read_text())
        with gzip.open(folder / "requests.jsonl.gz", "rt") as stream:
            samples = [json.loads(line) for line in stream]
        bursts = report["bursts"]
        self.assertEqual(summarize(bursts, samples), report["summary"])
        self.assertEqual(len(samples), len(bursts) * 700)
        for i, burst in enumerate(bursts):
            seed = SEEDS[i % len(SEEDS)]
            self.assertEqual(burst["seed"], seed)
            offers = workload(10, seed)[3]["offers"]
            rows = [r for r in samples if r["burst"] == i]
            self.assertEqual(len(rows), 700)
            self.assertEqual(
                {(r["tenant"], r["ordinal"]) for r in rows},
                {(t, j) for t, v in offers.items() for j in range(len(v))},
            )
            self.assertEqual(dict(Counter(str(r["status"]) for r in rows)), burst["responses"])
            self.assertTrue(all(r["canonical"] and r["charged"] for r in rows if r["status"] == 200))
            self.assertEqual(sum(r["status"] == 0 for r in rows), burst["client_no_response"])
            self.assertTrue(all(r["error"] for r in rows if r["status"] == 0))
            self.assertTrue(all(r["steady"] == (offers[r["tenant"]][r["ordinal"]] >= 2000) for r in rows))
            self.assertEqual(burst["held_units"] + burst["invalid_lanes"] + burst["gap_units"], 0)
            self.assertEqual(burst["ledger_units"], burst["provider_units"])
            self.assertEqual(burst["ledger_units"], burst["receipts"] * 32)
            self.assertEqual(set(burst["starvation"]), {"basic", "pro", "enterprise"})
        return report

    def test_matched_trials(self):
        for profile in ("pressure", "desktop"):
            with self.subTest(profile=profile):
                before, after = [
                    self.verify(ROOT / f"{profile}-{variant}") for variant in ("before", "after")
                ]
                self.assertEqual(before["driver_sha256"], after["driver_sha256"])
                self.assertEqual(before["cpus"], after["cpus"])
                self.assertEqual(len(before["bursts"]), len(after["bursts"]))
                self.assertNotEqual(before["sha256"], after["sha256"])
                self.assertFalse(before["tuned"])
                self.assertTrue(after["tuned"])
                for report in (before, after):
                    self.assertLessEqual(report["summary"]["p95_ms"]["driver_lag"], 20)
                baseline, fixed = before["summary"], after["summary"]
                if profile == "pressure":
                    self.assertEqual(baseline["missing"], {"headers_deadline": 14})
                    self.assertEqual(baseline["charged_missing"], 14)
                    self.assertEqual(fixed["light_timely"], fixed["light_offered"])
                self.assertEqual(fixed["missing"], {})
                self.assertLess(fixed["starvation"], baseline["starvation"])
                self.assertGreater(fixed["steady_rps"], baseline["steady_rps"])
                self.assertEqual(len(baseline["tenants"]), 10)
                for name, old in baseline["tenants"].items():
                    new = fixed["tenants"][name]
                    self.assertEqual(new["offered"], old["offered"])
                    self.assertGreaterEqual(new["timely"], old["timely"], name)
                    self.assertGreaterEqual(new["steady"], old["steady"], name)
    def test_capped_ledger_reproduction(self):
        data = json.loads((ROOT / "diagnostic.json").read_text())
        rows = [r for b in data["limited"] for r in b["missing"]]
        self.assertEqual(Counter(r["http_status"] for r in rows), {200: 30, 202: 7})
        self.assertTrue(all(r["driver_ms"] >= 2500 and r["elapsed_ms"] > 2500 for r in rows))
        self.assertEqual(sum(bool(r.get("settled")) for r in rows), 30)
        for rounds in data.values():
            self.assertEqual(
                rounds[-1]["receipts"],
                sum(b["client_ok"] + sum(bool(r.get("settled")) for r in b["missing"]) for b in rounds),
            )

    def test_injected_read_latency(self):
        data = json.loads((ROOT / "delay.json").read_text())
        self.assertEqual(data["deadline_ms"], 2500)
        self.assertEqual(data["sends"], len(data["samples"]))
        self.assertEqual(data["settled"], data["sends"] * 32)
        for variant, gets, expected in (("before", 12, 0), ("after", 6, 200)):
            rows = [s for s in data["samples"] if s["version"] == variant]
            self.assertEqual([s["delay_ms"] for s in rows], [0, 240, 240, 240])
            self.assertEqual([s["status"] for s in rows], [200, expected, expected, expected])
            self.assertTrue(all(s["gets"] == gets and s["replay"] == 200 for s in rows))
