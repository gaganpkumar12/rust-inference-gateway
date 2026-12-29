"""Verify outcomes and measure early shedding separately from useful completions."""
from collections import Counter
import json
from pathlib import Path
from statistics import median
import sys

from admission_compare import SCENARIOS
from fairness_audit import audit, require
from scale import p95
from scheduler_compare import schedule


def measured(root, pair, mode):
    scenario, rate = SCENARIOS[pair-1]
    label = f"pair-{pair}"
    folder = root/label/mode
    result = json.loads((folder/"result.json").read_text())
    plan = schedule(scenario)
    require(result["trial"] == label and result["schedule"] == plan and result["mode"] == mode,
            "pair identity mismatch")
    require((result["cells"],result["workers_per_cell"],result["queue_timeout_ms"],result["stub_delay_ms"],
             result["offered_per_second"]) == (1,2,150,180,rate), "different capacity or deadline")
    configs, rows = {}, {}
    for tenant in ("a", "b"):
        file = folder/f"{label}-{tenant}"
        cfg = json.loads(file.with_suffix(".json").read_text())
        require(cfg["run_id"] == label and cfg["provider"] == "stub" and cfg["seed"] == plan["seed"]
                and cfg["offered_per_second"] == rate and cfg["steady_seconds"] == 12
                and cfg["warmup_seconds"] == 2 and cfg["prompt_bytes"] == 32 and cfg["max_tokens"] == 16
                and cfg["max_in_flight"] == 128, "workload changed")
        configs[tenant] = cfg
        rows[tenant] = [json.loads(line) for line in file.with_suffix(".jsonl").read_text().splitlines()]
    start = min(cfg["start_unix_ms"] for cfg in configs.values())
    require({t:c["start_unix_ms"] - start for t,c in configs.items()} == plan["offset_ms"], "offset drift")
    proof = json.loads((folder/f"{label}-proof.json").read_text())
    tenants = audit(rows, configs, proof)
    require(tenants == result["tenant_audit"] and
            {t: data["qualified"] for t, data in tenants.items()} == result["per_tenant_qualified"],
            "tenant records changed")
    samples = [r for group in rows.values() for r in group]
    sent = sum(len(g["physical_attempt_ids"]) for g in proof["provider_receipts_and_ledger_totals"])
    require(sum(r["status"] == 200 for r in samples) == sent == result["receipts_including_warmup"]
            and sent*32 == result["settled_units_including_warmup"], "unaccounted provider work")
    for row in samples:
        if row.get("error") in ("queue_timeout","admission_rejected"):
            require(row["status"] == 429 and row["attempt_id"] is None, "rejection came with a dispatch")
            require(mode == "on" or row["error"] != "admission_rejected", "adaptive rejection in control")
    lag = {t:p95([r["scheduling_lag_ms"] for r in group if r["steady"]]) for t,group in rows.items()}
    require(max(lag.values()) <= 20 and lag == result["generator_p95_ms"] and result["generator_calibrated"],
            "uncalibrated load generator")
    steady = [r for r in samples if r["steady"]]
    successes = [r["end_to_end_ms"] for r in steady if r["status"] == 200 and r["end_to_end_ms"] <= 2500]
    reasons = Counter(r.get("error") or "unspecified" for r in steady if r["status"] == 429)
    require(dict(reasons) == result["rejections_by_reason"] and result["qualified"] == len(successes)
            and len(steady) == result["offered"] == 24*rate, "summary drift")
    require({str(k): n for k, n in Counter(r["status"] for r in steady).items()} == result["status_counts"]
            and result["completion_p95_ms"] == p95(successes)
            and result["verified_completions_per_s"] == len(successes)/12, "status or latency drift")
    early = [r["end_to_end_ms"] for r in steady if r.get("error") == "admission_rejected"]
    timeouts = [r["end_to_end_ms"] for r in steady if r.get("error") == "queue_timeout"]
    a,b = (tenants[t]["qualified"] for t in ("a","b"))
    summary = dict(pair=pair, per_tenant_rate=rate, offered=len(steady), a=a,b=b, gap=abs(a-b),
                   timeouts=len(timeouts),early=len(early),timely=len(successes),
                   other_misses=len(steady)-len(timeouts)-len(early)-len(successes),
                   worst_silence_ms=max(t["longest_silence_in_window_ms"] for t in tenants.values()),
                   completion_p95_ms=p95(successes), driver_p95_max_ms=max(lag.values()),
                   refusal_ms=sum(timeouts+early), provider_sends_with_warmup=sent)
    return summary, early, timeouts, successes, (result["binary_sha256"], result["driver_sha256"])


def replay(root):
    report = {}
    binaries = set()
    for mode in ("off","on"):
        runs, early, timeouts, successes = [], [], [], []
        for pair in range(1,len(SCENARIOS)+1):
            row, e, t, s, versions = measured(root, pair, mode)
            binaries.add(versions)
            runs.append(row)
            if row["per_tenant_rate"] == 12:
                early.extend(e)
                timeouts.extend(t)
                successes.extend(s)
        heavy = [r for r in runs if r["per_tenant_rate"] == 12]
        totals = {k:sum(r[k] for r in heavy) for k in ("offered","a","b","timely","timeouts","early","other_misses",
                                                     "refusal_ms","provider_sends_with_warmup")}
        totals.update(max_gap=max(r["gap"] for r in heavy), worst_silence_ms=max(r["worst_silence_ms"] for r in heavy),
                      timeout_median_ms=median(timeouts) if timeouts else None,
                      early_median_ms=median(early) if early else None,
                      completion_p95_ms=p95(successes))
        report[mode] = dict(overload=totals, runs=runs)
    require(len(binaries) == 1, "gateway or driver changed")
    return report


if __name__ == "__main__":
    print(json.dumps(replay(Path(sys.argv[1])),indent=2))
