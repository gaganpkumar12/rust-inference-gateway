"""Recompute paired scheduler results from manifests, requests, provider receipts and ledger proofs."""
from collections import Counter
import json
from pathlib import Path
from statistics import median
import sys

from fairness_audit import audit, require
from scheduler_compare import CASES, schedule
from scale import p95


def read_trial(base, pair, variant):
    label = f"pair-{pair}"
    folder = base/label/variant
    result = json.loads((folder/"result.json").read_text())
    spec = schedule(pair)
    require(result["trial"] == label and result["variant"] == variant and result["schedule"] == spec,
            "experiment identity changed")
    require(result["workers_per_cell"] == 2 and result["cells"] == 1 and result["stub_delay_ms"] == 180
            and result["queue_timeout_ms"] == 150, "different worker or latency settings")
    configs, requests = {}, {}
    for tenant in ("a", "b"):
        file = folder/f"{label}-{tenant}"
        cfg = json.loads(file.with_suffix(".json").read_text())
        require(cfg["run_id"] == label and cfg["seed"] == spec["seed"] and cfg["offered_per_second"] == 12
                and cfg["steady_seconds"] == 12 and cfg["warmup_seconds"] == 2 and cfg["max_in_flight"] == 128
                and cfg["prompt_bytes"] == 32 and cfg["max_tokens"] == 16 and cfg["provider"] == "stub",
                "workload changed")
        configs[tenant] = cfg
        requests[tenant] = [json.loads(line) for line in file.with_suffix(".jsonl").read_text().splitlines()]
    start = min(c["start_unix_ms"] for c in configs.values())
    require({k:c["start_unix_ms"] - start for k,c in configs.items()} == spec["offset_ms"], "arrival offset changed")
    proof = json.loads((folder/f"{label}-proof.json").read_text())
    details = audit(requests, configs, proof)
    require(details == result["tenant_audit"], "tenant evidence changed")
    sent = sum(len(group["physical_attempt_ids"]) for group in proof["provider_receipts_and_ledger_totals"])
    successes = sum(r["status"] == 200 for samples in requests.values() for r in samples)
    require(sent == successes == result["receipts_including_warmup"], "unexpected provider dispatch")
    require(sent*32 == result["settled_units_including_warmup"], "settlement drift")
    steady = [r for samples in requests.values() for r in samples if r["steady"]]
    lag = {t:p95([r["scheduling_lag_ms"] for r in rows if r["steady"]]) for t,rows in requests.items()}
    require(lag == result["generator_p95_ms"] and max(lag.values()) <= 20 and result["generator_calibrated"],
            "driver p95 above 20 ms or inconsistent")
    qualified = {t:detail["qualified"] for t,detail in details.items()}
    require(qualified == result["per_tenant_qualified"] and sum(qualified.values()) == result["qualified"],
            "completion count changed")
    statuses = dict(Counter(str(r["status"]) for r in steady))
    require(len(steady) == result["offered"] == 288 and statuses == result["status_counts"], "offer mismatch")
    latencies = [r["end_to_end_ms"] for r in steady if r["status"] == 200 and r["end_to_end_ms"] <= 2500]
    require(p95(latencies) == result["completion_p95_ms"], "latency mismatch")
    timeouts = sum(r.get("error") == "queue_timeout" for r in steady)
    return dict(pair=pair, offset_b_minus_a_ms=spec["offset_ms"]["b"]-spec["offset_ms"]["a"],
                **qualified, gap=abs(qualified["a"] - qualified["b"]), qualified=len(latencies),
                queue_timeouts=timeouts, other_misses=288-timeouts-len(latencies),
                worst_silence_ms=max(t["longest_silence_in_window_ms"] for t in details.values()),
                completion_p95_ms=p95(latencies), driver_p95_max_ms=max(lag.values()), sends_with_warmup=sent,
                driver=result["driver_sha256"], binary=result["binary_sha256"])


def replay(base):
    runs = {v:[read_trial(base, i, v) for i in range(1,len(CASES)+1)] for v in ("before", "after")}
    require(len({r["driver"] for group in runs.values() for r in group}) == 1, "load generator changed")
    summary = {}
    for variant, group in runs.items():
        require(len({r["binary"] for r in group}) == 1, "binary drift within variant")
        summary[variant] = dict(
            measured_offers=288*len(group), qualified=sum(t["qualified"] for t in group),
            queue_timeouts=sum(t["queue_timeouts"] for t in group),
            other_misses=sum(t["other_misses"] for t in group),
            sends_including_warmup=sum(t["sends_with_warmup"] for t in group),
            median_absolute_gap=median(t["gap"] for t in group), largest_absolute_gap=max(t["gap"] for t in group),
            median_worst_silence_ms=median(t["worst_silence_ms"] for t in group),
            worst_silence_ms=max(t["worst_silence_ms"] for t in group),
            median_of_trial_p95_ms=median(t["completion_p95_ms"] for t in group))
    require(runs["before"][0]["binary"] != runs["after"][0]["binary"], "same binary on both sides")
    return dict(summary=summary, runs=runs)


if __name__ == "__main__":
    print(json.dumps(replay(Path(sys.argv[1])), indent=2))
