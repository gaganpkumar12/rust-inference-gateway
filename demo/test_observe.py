import json
from collections import Counter
from pathlib import Path
import tempfile
import unittest
from observe import ROOT, billing_gap, read_receipts


class BillingTest(unittest.TestCase):
    def test_opposite_differences_cannot_cancel(self):
        self.assertEqual(billing_gap(dict(a=2, b=6), dict(a=6, b=2)), 8)
        self.assertEqual(billing_gap(dict(a=2), dict(b=2)), 4)
        self.assertEqual(billing_gap(dict(a=2), dict(a=2)), 0)

    def test_receipts_use_independent_usage_and_require_correlation(self):
        card = json.loads((ROOT / "fixtures/local-price.json").read_text())
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            receipt = dict(correlation="x", ended=True, contract_violation=False,
                           outcome=dict(type="usage", usage=dict(input_tokens=7, output_tokens=5)))
            with self.assertRaises(FileNotFoundError):
                read_receipts(folder, {"x"}, card, {"t00"})
            (folder/"x.json").write_text(json.dumps(receipt))
            (folder/"x.latency").write_text(json.dumps(dict(tenant="t00")))
            self.assertEqual(read_receipts(folder, {"x"}, card, {"t00"}), Counter(t00=17))
            receipt["correlation"] = "other"
            (folder/"x.json").write_text(json.dumps(receipt))
            with self.assertRaises(ValueError):
                read_receipts(folder, {"x"}, card, {"t00"})

    def test_recorded_live_run_matches_scraped_metrics(self):
        run = json.loads((ROOT/"demo/evidence/observability/ten-tenants.json").read_text())
        metrics = run["prometheus"]
        successes = 0
        for burst in run["rounds"]:
            self.assertEqual(burst["held_units"], 0)
            self.assertEqual(burst["provider_units"], burst["receipts"] * 32)
            self.assertEqual(burst["ledger_units"], burst["provider_units"])
            self.assertEqual(burst["gap_units"] + burst["invalid_lanes"], 0)
            self.assertEqual(burst["client_offered"], sum(burst["responses"].values()))
            successes += burst["responses"]["200"]
        self.assertEqual(sum(metrics['responses_total{outcome="ok"}'].values()), successes)
        self.assertEqual(sum(metrics["provider_duration_seconds_count"].values()), run["rounds"][-1]["receipts"])
        self.assertEqual(metrics["billing_ledger_units"]["all"], run["rounds"][-1]["ledger_units"])
        self.assertEqual(set(metrics["starvation_events_total"]), {"basic", "pro", "enterprise"})
