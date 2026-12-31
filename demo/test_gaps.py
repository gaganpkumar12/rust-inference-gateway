"""Regression checks for the archived three start gaps and the matched replays."""

import json
import unittest

from replay_gaps import ROOT, access, audit, paired


class GapTests(unittest.TestCase):
    def test_archived_candidates(self):
        result = audit(ROOT / "stalls/desktop-ready")
        self.assertTrue(result["calibrated"])
        self.assertEqual(result["steady"], 1244)
        gaps = result["estimates"]
        self.assertEqual([(g["burst"], g["tenant"]) for g in gaps], [(3, "t03"), (5, "t02"), (5, "t02")])
        self.assertEqual([g["rejections"] for g in gaps], [3, 2, 4])
        for event in gaps:
            self.assertGreaterEqual(event["quiet_ms"], 600)
            self.assertLess(event["next_wait_ms"], 1)

    def test_missing_two_light_offers_fails_even_if_rate_meets_minimum(self):
        samples = [
            dict(
                ordinal=i,
                steady=True,
                status=429 if i in (2, 3) else 200,
                canonical=i not in (2, 3),
                ms=100,
            )
            for i in range(20)
        ]
        # With 20 offers, 18 successes satisfy the ratio. Two consecutive
        # misses must still fail, even though the responses are closely spaced.
        offsets = [2000 + i * 600 for i in range(20)]
        with self.assertRaisesRegex(ValueError, "light tenant"):
            access(samples, offsets, True)

    def test_calibration_excludes_the_same_position_from_both_sides(self):
        runs = {
            v + str(i): dict(driver_max_p95=[20] * 5, steady_by_burst=[240] * 5)
            for v in ("before", "after")
            for i in (1, 2)
        }
        runs["before1"]["driver_max_p95"][3] = 21
        runs["after1"]["steady_by_burst"][3] = 300
        comparison = paired(runs)
        self.assertEqual(comparison["matched_seconds"], 108)
        self.assertEqual(comparison["omitted_repeat_and_burst"], [[1, 4]])
        self.assertEqual(comparison["all_rps"]["after"], 20.5)
        self.assertEqual(comparison["calibrated_rps"], dict(before=20.0, after=20.0))

    def test_paired_desktop_runs(self):
        runs = {}
        drivers = set()
        binaries = {"before": set(), "after": set()}
        for version in binaries:
            for repeat in (1, 2):
                with self.subTest(version=version, repeat=repeat):
                    folder = ROOT / "gaps" / f"{version}{repeat}"
                    result = audit(folder, traced=version == "after")
                    runs[folder.name] = result
                    report = json.loads((folder / "report.json").read_text())
                    drivers.add(report["driver_sha256"])
                    binaries[version].add(report["sha256"])
                    self.assertEqual(result["steady"], round(report["summary"]["steady_rps"] * 60))
                    self.assertLessEqual(result["light_silence_ms"], 2500)
        self.assertEqual(len(drivers), 1)
        self.assertEqual([len(v) for v in binaries.values()], [1, 1])
        self.assertNotEqual(binaries["before"], binaries["after"])
        comparison = paired(runs)
        self.assertGreater(comparison["matched_seconds"], 0)
        self.assertGreaterEqual(comparison["calibrated_rps"]["after"], 21.48)

    def test_recovery_against_the_original_three_gap_run(self):
        baseline = json.loads((ROOT / "stalls/desktop-ready/report.json").read_text())
        old = baseline["summary"]
        for name in ("after1", "after2"):
            with self.subTest(name=name):
                report = json.loads((ROOT / "gaps" / name / "report.json").read_text())
                self.assertEqual(report["driver_sha256"], baseline["driver_sha256"])
                new = report["summary"]
                self.assertGreaterEqual(new["steady_rps"], 21.48)
                self.assertLess(new["starvation"], old["starvation"])
                self.assertEqual(new["light_timely"], new["light_offered"])
                for tenant, previous in old["tenants"].items():
                    observed = new["tenants"][tenant]
                    self.assertEqual(observed["offered"], previous["offered"])
                    for metric in ("steady", "timely"):
                        self.assertGreaterEqual(observed[metric], previous[metric], tenant)
        final = audit(ROOT / "gaps/after2", traced=True)
        self.assertTrue(final["calibrated"])
        self.assertEqual(final["traced_gaps"], 0)
