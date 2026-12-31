"""Replay Mac measurements and test the lab's transient failure handling."""

from collections import Counter
import gzip
import json
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

from dispatch_probe import summarize
from observe import wait_for_drain
from replay_tiers import check_events
from tiers import SEEDS, route, workload

ROOT = Path(__file__).resolve().parent / "evidence/stalls"


def read(path):
    return json.loads(path.read_text())


class DrainTests(unittest.TestCase):
    def test_retry_transient_read_but_never_ignore_a_partial_snapshot(self):
        lab = Mock()
        lane = {
            "active_slots": 0,
            "limits": {"budget": 100},
            "periods": {"a": {"settled": 5, "available": 95, "held": 0, "overage": 0}},
        }
        cfg = {"tenants": {"t00": {"lanes": [0, 1]}}}
        lab.admin.side_effect = [(200, lane), (503, {}), (200, lane), (200, lane)]
        self.assertEqual(wait_for_drain(lab, cfg), (Counter(t00=10), 0))
        self.assertEqual(lab.admin.call_count, 4)
        lab.admin.side_effect = [(401, {})]
        with self.assertRaisesRegex(RuntimeError, "401"):
            wait_for_drain(lab, cfg)

    def test_persistent_read_failure_still_fails_closed(self):
        lab = Mock()
        lab.admin.return_value = (503, {})

        def expire(check, seconds):
            self.assertEqual(seconds, 20)
            self.assertIsNone(check())
            raise AssertionError("timeout")

        with (
            patch("observe.until", side_effect=expire),
            self.assertRaisesRegex(AssertionError, "lane 0"),
        ):
            wait_for_drain(lab, {"tenants": {"t00": {"lanes": [0]}}})


class StallEvidence(unittest.TestCase):
    def test_boot_and_dispatch_failure_injection(self):
        old = read(ROOT / "faults-before.json")
        for version in ("after", "confirmed"):
            with self.subTest(version=version):
                self.check_faults(old, read(ROOT / f"faults-{version}.json"))

    def check_faults(self, old, new):
        self.assertFalse(old["bootstrap"]["ready"])
        self.assertTrue(new["bootstrap"]["ready"])
        self.assertLess(new["bootstrap"]["seconds"], 30)
        self.assertGreater(new["bootstrap"]["attempts"], old["bootstrap"]["attempts"])
        before, after = old["dispatch"], new["dispatch"]
        for sample in (before, after):
            self.assertGreater(sample["interrupted_writes"], 0)
            self.assertEqual(sample["sends"], 0)
            self.assertEqual(sample["settled"], 0)
        self.assertEqual((before["status"], after["status"]), (202, 502))
        self.assertFalse(before["drained"])
        self.assertGreater(before["held"], 0)
        self.assertEqual(before["active"], 1)
        self.assertTrue(after["drained"])
        self.assertLess(after["drain_seconds"], 20)
        self.assertEqual(after["phase"], "cancelled")
        self.assertEqual(
            (after["held"], after["active"], after["invalid_lanes"]), (0, 0, 0)
        )

    def verify(self, folder):
        report = read(folder / "report.json")
        with gzip.open(folder / "requests.jsonl.gz", "rt") as stream:
            samples = [json.loads(line) for line in stream]
        self.assertEqual(summarize(report["bursts"], samples), report["summary"])
        if "workers" in report:
            with gzip.open(folder / "events.jsonl.gz", "rt") as stream:
                events = [json.loads(line) for line in stream]
            starts, loans, peak = check_events(
                events, route(10, "weighted"), "weighted"
            )
            self.assertEqual(
                report["workers"],
                dict(
                    starts=sum(starts.values()), borrowed=sum(loans.values()), peak=peak
                ),
            )
            self.assertEqual(report["summary"]["borrowed"], sum(loans.values()))
            self.assertEqual(len(starts), 10)
            self.assertGreater(sum(loans.values()), 0)
        self.assertEqual(len(samples), 700 * len(report["bursts"]))
        receipts = 0
        for i, b in enumerate(report["bursts"]):
            self.assertEqual(b["seed"], SEEDS[i % len(SEEDS)])
            rows = [s for s in samples if s["burst"] == i]
            self.assertEqual(len(rows), 700)
            schedule = workload(10, b["seed"])[3]["offers"]
            self.assertEqual(
                {(s["tenant"], s["ordinal"]) for s in rows},
                {(t, n) for t, times in schedule.items() for n in range(len(times))},
            )
            self.assertEqual(Counter(str(s["status"]) for s in rows), b["responses"])
            self.assertEqual(b["client_no_response"], b["responses"].get("0", 0))
            self.assertEqual(b["client_ok"], b["responses"].get("200", 0))
            self.assertTrue(all(s["canonical"] for s in rows if s["status"] == 200))
            self.assertEqual(
                (b["held_units"], b["gap_units"], b["invalid_lanes"]), (0, 0, 0)
            )
            receipts += sum(s["charged"] for s in rows)
            self.assertEqual(receipts, b["receipts"])
            self.assertEqual(b["ledger_units"], receipts * 32)
            self.assertEqual(b["ledger_units"], b["provider_units"])
        return report

    def test_same_driver_and_load(self):
        for case in ("boot", "pressure", "desktop"):
            with self.subTest(case=case):
                before = self.verify(ROOT / f"{case}-before")
                cold = self.verify(ROOT / f"{case}-after")
                reports = [before, cold]
                if case != "desktop":
                    staged = self.verify(ROOT / f"{case}-ready")
                    reports.append(staged)
                    check = staged["readiness"]
                    self.assertEqual(
                        [wave["width"] for wave in check["waves"]], [1, 2, 4, 8, 16]
                    )
                    self.assertTrue(
                        all(
                            w["calls"] == 16 and w["max_ms"] <= 2500
                            for w in check["waves"]
                        )
                    )
                    self.assertEqual(
                        (check["receipts"], check["units"], check["gap_units"]),
                        (80, 2560, 0),
                    )
                self.assertIsNone(cold.get("readiness"))
                for report in reports:
                    self.assertEqual(report["driver_sha256"], before["driver_sha256"])
                    self.assertEqual(
                        len(report["bursts"]), 5 if case == "desktop" else 2
                    )
                    self.assertEqual(report["cpus"], 0 if case == "desktop" else 0.65)
                    self.assertEqual(report["from_boot"], case == "boot")
                    self.assertTrue(report["tuned"])
                    self.assertLessEqual(report["summary"]["p95_ms"]["driver_lag"], 20)
                    if report is not before:
                        self.assertNotEqual(report["sha256"], before["sha256"])
                        self.assertEqual(
                            report["bursts"][-1]["unserved"],
                            dict(basic=0, pro=0, enterprise=0),
                        )
                # The capped cold-start trial is an intermediate result. Compare
                # the recommended staged run and publish both measurements.
                first, last = before["summary"], reports[-1]["summary"]
                self.assertGreaterEqual(last["steady_rps"], first["steady_rps"])
                self.assertGreaterEqual(last["light_timely"], first["light_timely"])
                self.assertLess(last["starvation"], first["starvation"])
                self.assertFalse(last["missing"])
                if case == "desktop":
                    for t, counts in first["tenants"].items():
                        self.assertGreaterEqual(
                            last["tenants"][t]["timely"], counts["timely"]
                        )

    def test_native_and_live_dashboard(self):
        report = self.verify(ROOT / "native-after")
        self.assertTrue(report["native"])
        self.assertEqual(report["cpus"], 0)
        self.assertEqual(len(report["bursts"]), 5)
        self.assertEqual(
            report["driver_sha256"],
            read(ROOT / "desktop-before/report.json")["driver_sha256"],
        )
        self.assertEqual(sum(report["bursts"][-1]["unserved"].values()), 0)
        self.assertFalse(report["summary"]["missing"])
        board = read(ROOT / "grafana.json")
        self.assertEqual(board["panels"], 19)
        snapshot = report["bursts"][board["rounds"] - 1]
        for key in ("receipts", "provider_units", "ledger_units", "gap_units"):
            self.assertEqual(board[key], snapshot[key])
        self.assertEqual(board["unserved_queue_events"], snapshot["unserved"])

    def test_worker_trace_matches_staged_desktop_run(self):
        report = self.verify(ROOT / "desktop-ready")
        self.assertIn("workers", report)
        self.assertEqual(
            report["driver_sha256"],
            read(ROOT / "desktop-before/report.json")["driver_sha256"],
        )
        self.assertEqual(
            report["sha256"], read(ROOT / "boot-ready/report.json")["sha256"]
        )
        self.assertEqual((report["cpus"], len(report["bursts"])), (0, 5))
        self.assertEqual(sum(report["bursts"][-1]["unserved"].values()), 0)
        self.assertEqual(report["readiness"]["receipts"], 80)
        self.assertEqual(report["readiness"]["gap_units"], 0)
        self.assertEqual(report["workers"]["starts"], report["bursts"][-1]["receipts"])
