"""Compare equivalent workloads on one local cell and two disjoint tenant home cells."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import platform
from statistics import median
import subprocess
import time

from fairness_audit import plan, audit
from interview import check, lane
from harness import Lab, request, until

TENANTS = ("a", "b")
BUDGET = 1_000_000
LANES = 4
SLOTS = 8
CHARGE = 32
WARMUP = 2
DEADLINE_MS = 2500
DRIVER_P95_LIMIT_MS = 20


def routing(tenants, worker_count):
    return {
        "operator_tenant": "operations", "shared_workers": worker_count, "reserved_workers": 0, "shared_queue": 64,
        "tenants": {tenant: {
            "weight": 1, "queue_limit": 48, "max_active": 8, "reserved": False,
            "rate_per_second": 200, "rate_burst": 200,
            "lanes": [{"generation": 1, "budget_units": BUDGET // LANES, "slots": SLOTS // LANES}
                      for _ in range(LANES)],
        } for tenant in tenants},
    }


def p95(values):
    return sorted(values)[math.ceil(len(values) * 0.95) - 1] if values else None


def driver_rows(home, label, rates, seconds, directory, schedule, prefixes=None):
    start_ms = int(time.time() * 1000) + 2500
    with ExitStack() as stack:
        runs = []
        for tenant in schedule["launch_order"]:
            lab = home[tenant]
            rate = rates[tenant]
            path = directory / f"{label}-{tenant}.json"
            output = path.with_suffix(".jsonl")
            config = {
                "run_id": label, "worker_id": tenant, "provider": "stub", "start_unix_ms": start_ms + schedule["offset_ms"][tenant],
                "warmup_seconds": WARMUP, "steady_seconds": seconds, "seed": schedule["seed"],
                "offered_per_second": rate, "deadline_ms": DEADLINE_MS, "max_in_flight": 128,
                "prompt_bytes": 32, "max_tokens": 16,
                "targets": [{"base_url": lab.gateway, "token_env": "DEMO_JWT", "weight": 1}],
            }
            if "offers" in schedule:
                config["offer_offsets_ms"] = schedule["offers"][tenant]
            if prefixes is not None:
                config["prompt_prefixes"] = prefixes[tenant]
            path.write_text(json.dumps(config, indent=2) + "\n")
            process = subprocess.Popen([lab.binary.with_name("gateway-load"), path, output],
                                       env={**lab.env, "DEMO_JWT": lab.tokens[tenant]})

            def stop(proc=process):
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
            stack.callback(stop)
            runs.append((tenant, process, output))
        rows = {}
        for tenant, process, output in runs:
            rate = rates[tenant]
            check(process.wait(timeout=seconds + WARMUP + 20) == 0, f"{tenant} load generator failed")
            rows[tenant] = [json.loads(line) for line in output.read_text().splitlines()]
            check(len(rows[tenant]) == rate * (WARMUP + seconds), f"{tenant} lost scheduled sample records")
            check(sum(row["steady"] for row in rows[tenant]) == rate * seconds, f"{tenant} had a different steady window")
        return rows


def verify_success(tenant, lab, row):
    code, status = request(lab.gateway, f"/v1/requests/{row['request_id']}", lab.tokens[tenant])
    check(code == 200 and len(status["attempts"]) == 1, f"missing durable attempt for {row['request_id']}")
    attempt = status["attempts"][0]
    check(row["attempt_id"] == status["canonical_attempt_id"] == attempt["attempt_id"]
          and attempt["cost"] == {"state": "charged", "amount": CHARGE} and not attempt["slot_held"],
          f"response and ledger disagree for {row['request_id']}")
    return {"request_id": row["request_id"], "attempt_id": attempt["attempt_id"], "settled_units": attempt["cost"]["amount"]}


def trial(cell_count, label, rate, seconds, directory, total_workers, schedule, *,
          cell_route=None, prefixes=None):
    tenants = tuple(cell_route["tenants"]) if cell_route else TENANTS
    rates = rate if isinstance(rate, dict) else {t: rate for t in tenants}
    if cell_route is not None:
        check(cell_count == 1 and cell_route["shared_workers"] == total_workers
              and cell_route["reserved_workers"] == 0, "unexpected capacity")
    with ExitStack() as stack:
        groups = [tenants] if cell_count == 1 else [(tenant,) for tenant in tenants]
        cells = []
        workers_per_cell = total_workers // cell_count
        for group in groups:
            shared_stub = cells[0][1] if cells else None
            lab = stack.enter_context(Lab(fairness=True, provider_timeout=1200,
                                          routing=cell_route or routing(group, workers_per_cell), shared_stub=shared_stub))
            cells.append((group, lab))
        home = {tenant: lab for group, lab in cells for tenant in group}
        check(len({lab.env["TABLE_NAME"] for _, lab in cells}) == cell_count, "cells must have distinct table names")
        if cell_count == 2:
            for tenant, other in (("a", "b"), ("b", "a")):
                code, _ = home[other].infer("wrong-home", tenant=tenant, token=home[other].issuer.token(tenant))
                check(code == 403, f"wrong home accepted tenant {tenant}: HTTP {code}")
        rows = driver_rows(home, label, rates, seconds, directory, schedule, prefixes)
        for _, lab in cells:
            lab.process("reconciler")

        def drained_balances():
            balances = {tenant: [lane(home[tenant], tenant, index) for index in range(LANES)] for tenant in tenants}
            snapshots = [balance for tenant_lanes in balances.values() for balance in tenant_lanes]
            if all(not balance["held"] and not balance["active_slots"] for balance in snapshots):
                return {tenant: sum(balance["settled"] for balance in balances[tenant]) for tenant in tenants}

        balances = until(drained_balances, seconds=25)
        charged = {}
        with ThreadPoolExecutor(12) as workers:
            counts = {}
            for tenant, samples in rows.items():
                successful = [row for row in samples if row["status"] == 200]
                ids = {row["attempt_id"] for row in successful}
                check(None not in ids and len(ids) == len(successful), f"{tenant} emitted duplicate or empty canonical IDs")
                charged[tenant] = list(workers.map(lambda row: verify_success(tenant, home[tenant], row), successful))
                counts[tenant] = ids
        sent = cells[0][1].sent()
        confirmed = set().union(*counts.values())
        check(sum(map(len, counts.values())) == len(confirmed), "duplicate attempt across tenant homes")
        check(confirmed <= sent, "successful response lacked a provider send receipt")
        units = sum(balances.values())
        check(units == len(sent) * CHARGE, "ledger charge disagrees with the count of physical provider invocations")
        proof = {
            "provider_receipts_and_ledger_totals": [{
                "tenants": tenants, "physical_attempt_ids": sorted(sent), "settled_units": units,
            }],
            "charged_successes": charged,
            "settled_by_tenant": balances,
        }
        if prefixes is not None:
            proof["provider_timings"] = {
                aid: json.loads((cells[0][1].journal / f"{aid}.latency").read_text())
                for aid in sorted(sent)
            }
        (directory / f"{label}-proof.json").write_text(json.dumps(proof, indent=2) + "\n")
        steady = [row for samples in rows.values() for row in samples if row["steady"]]
        qualified = [row for row in steady if row["status"] == 200 and row["end_to_end_ms"] <= DEADLINE_MS]
        lag = {tenant: p95([row["scheduling_lag_ms"] for row in samples if row["steady"]])
               for tenant, samples in rows.items()}
        return {
            "schedule": schedule,
            "tenant_audit": audit(rows, {t: json.loads((directory/f"{label}-{t}.json").read_text()) for t in tenants}, proof),
            "trial": label, "cells": cell_count, "workers_per_cell": workers_per_cell, "offered": len(steady), "status_counts": dict(Counter(row["status"] for row in steady)),
            "rejections_by_reason": dict(Counter(row.get("error") or "unspecified" for row in steady if row["status"] == 429)),
            "qualified": len(qualified), "verified_completions_per_s": len(qualified) / seconds,
            "completion_p95_ms": p95([row["end_to_end_ms"] for row in qualified]), "generator_p95_ms": lag,
            "generator_calibrated": max(lag.values()) <= DRIVER_P95_LIMIT_MS,
            "receipts_including_warmup": len(sent), "settled_units_including_warmup": sum(balances.values()),
            "per_tenant_qualified": {tenant: sum(row["steady"] and row["status"] == 200 and row["end_to_end_ms"] <= DEADLINE_MS
                                                 for row in samples) for tenant, samples in rows.items()},
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rate", type=int, default=12, help="offered requests per second per tenant")
    parser.add_argument("--seconds", type=int, default=6, help="steady seconds per trial")
    parser.add_argument("--total-workers", type=int, default=2, help="even gateway worker budget for both layouts")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--max-skew-ms", type=int, default=60, help="use 0 for simultaneous arrivals")
    parser.add_argument("--quick", action="store_true", help="run one paired comparison for a live screen share")
    parser.add_argument("--out", type=Path, default=Path("evidence/interview-scale"))
    args = parser.parse_args()
    if not 1 <= args.rate <= 100 or not 3 <= args.seconds <= 30 or args.total_workers not in range(2, 17, 2):
        parser.error("use a rate of 1–100 per tenant, a steady window of 3–30 seconds, and an even worker budget of 2–16")
    if not 0 <= args.seed < 2**64 or not 0 <= args.max_skew_ms <= 500:
        parser.error("seed must fit u64 and skew must be between 0 and 500 ms")
    args.out.mkdir(parents=True, exist_ok=False)
    order = [1, 2] if args.quick else [1, 2, 2, 1]
    print(f"Fixed workload: {2 * args.rate} offered/s per trial. Running cell counts {order}.", flush=True)
    results = []
    for index, cells in enumerate(order, start=1):
        result = trial(cells, f"trial-{index}-cell-{cells}", args.rate, args.seconds, args.out, args.total_workers,
                       plan(args.seed, (index - 1)//2, args.max_skew_ms))
        results.append(result)
        print(f"{cells} cell(s)  {result['verified_completions_per_s']:.1f} verified/s  "
              f"p95 {result['completion_p95_ms']} ms  HTTP {result['status_counts']}  "
              f"driver p95 {result['generator_p95_ms']}", flush=True)
    medians = {cells: median(row["verified_completions_per_s"] for row in results if row["cells"] == cells)
               for cells in (1, 2)}
    report = {
        "seed": args.seed, "max_skew_ms": args.max_skew_ms,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(), "host": {"os": platform.system(), "cpu": platform.machine()},
        "scope": "One host, debug binaries, DynamoDB Local. Two-cell trials use separate tables and gateways with one shared model stub.",
        "per_tenant_offered_per_s": args.rate, "steady_seconds": args.seconds, "warmup_seconds": WARMUP,
        "total_gateway_workers": args.total_workers, "provider_stubs": 1, "stub_delay_ms": int(os.getenv("STUB_DELAY_MS", "15")),
        "lanes_per_tenant": LANES, "budget_units_per_tenant": BUDGET, "slots_per_tenant": SLOTS,
        "deadline_ms": DEADLINE_MS, "trial_order": order, "trials": results,
        "median_verified_completions_per_s": medians,
        "observed_ratio_if_calibrated": round(medians[2] / medians[1], 3)
        if medians[1] and all(row["generator_calibrated"] for row in results) else None,
    }
    (args.out / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(f"Evidence: {args.out / 'report.json'}", flush=True)


if __name__ == "__main__":
    main()
