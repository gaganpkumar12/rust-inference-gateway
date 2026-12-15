"""Model a qualification campaign from measured per-result charges and rate."""
import argparse
import json
import math

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--target", type=int, choices=(1_000_000, 5_000_000), required=True)
for name in ("wru", "rru", "usd-per-million-wru", "usd-per-million-rru", "other-usd-per-hour",
             "measured-cell-goodput", "approved-usd"):
    parser.add_argument("--" + name, type=float, required=True)
parser.add_argument("--utilization", type=float, default=0.7)
parser.add_argument("--pass-through", type=float, default=0.85)
args = parser.parse_args()
if not (0 < args.utilization <= 1 and 0 < args.pass_through <= 1 and args.measured_cell_goodput > 0
        and min(args.wru, args.rru, args.usd_per_million_wru, args.usd_per_million_rru,
                args.other_usd_per_hour, args.approved_usd) >= 0):
    parser.error("invalid measured values")
seconds = 3 * (600 + 1800) + (600 + 7200)
qualified = args.target * seconds
storage = qualified / 1_000_000 * (args.wru * args.usd_per_million_wru + args.rru * args.usd_per_million_rru)
other = args.other_usd_per_hour * seconds / 3600
print(json.dumps({"kind": "CAPACITY_MODELED", "target_goodput": args.target,
                  "offered_per_second": math.ceil(args.target / args.pass_through),
                  "cells_before_failure_headroom": math.ceil(args.target / (args.measured_cell_goodput * args.utilization)),
                  "campaign_seconds": seconds, "forecast_write_units_per_second": args.target * args.wru,
                  "forecast_read_units_per_second": args.target * args.rru,
                  "estimated_read_write_usd": storage, "estimated_other_usd": other,
                  "forecast_total_usd": storage + other, "within_approved_spend": storage + other <= args.approved_usd}, indent=2))
