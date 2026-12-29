"""Reconcile the 10:1 load test from manifests, individual responses and provider receipts."""
from collections import Counter
import json
from pathlib import Path
import sys

from fairness_audit import audit, require
from scale import DRIVER_P95_LIMIT_MS, p95
from skew import CASES, SECONDS, route, workload


def read(path):
    return json.loads(path.read_text())


def measure(root, pair, mode):
    plan = workload(pair)
    label = f"pair-{pair}"
    folder = root / label / mode
    record = read(folder / "result.json")
    require(record["mode"] == mode and record["trial"] == label and record["plan"] == plan
            and record["schedule"] == plan["schedule"], "different schedule or policy")
    require(record["routing"] == route(mode) and record["adaptive"] is True
            and (record["cells"], record["workers_per_cell"], record["queue_timeout_ms"],
                 record["provider_timeout_ms"]) == (1, 2, 150, 1200), "capacity or timeout drift")
    configs, rows = {}, {}
    for tenant, rate in plan["rates"].items():
        path = folder / f"{label}-{tenant}"
        cfg = read(path.with_suffix(".json"))
        require(cfg["offered_per_second"] == rate and cfg["run_id"] == label
                and cfg["seed"] == plan["schedule"]["seed"] and cfg["steady_seconds"] == SECONDS
                and cfg["warmup_seconds"] == 2 and cfg["provider"] == "stub"
                and cfg["max_in_flight"] == 128 and cfg["prompt_bytes"] == 32
                and cfg["max_tokens"] == 16 and cfg["prompt_prefixes"] == plan["prefixes"][tenant],
                "rate or delay pattern changed")
        configs[tenant] = cfg
        rows[tenant] = [json.loads(line) for line in path.with_suffix(".jsonl").read_text().splitlines()]
    start = min(c["start_unix_ms"] for c in configs.values())
    require({t: c["start_unix_ms"] - start for t, c in configs.items()} == plan["schedule"]["offset_ms"]
            and configs["a"]["targets"] == configs["b"]["targets"], "start offset or target drift")
    proof = read(folder / f"{label}-proof.json")
    tenants = audit(rows, configs, proof)
    require(tenants == record["tenant_audit"] and
            {t: v["qualified"] for t, v in tenants.items()} == record["per_tenant_qualified"],
            "tenant summary drift")
    receipts, = proof["provider_receipts_and_ledger_totals"]
    timings = proof["provider_timings"]
    require(set(timings) == set(receipts["physical_attempt_ids"])
            and len(timings) == record["receipts_including_warmup"]
            and receipts["settled_units"] == record["settled_units_including_warmup"], "receipt drift")
    successes = 0
    stats, lag = {}, {}
    for tenant, samples in rows.items():
        steady = sorted((r for r in samples if r["steady"]), key=lambda r: r["ordinal"])
        lag[tenant] = p95([r["scheduling_lag_ms"] for r in steady])
        prefixes = plan["prefixes"][tenant]
        for r in samples:
            if r["status"] != 200:
                require(r["status"] == 429 and r["attempt_id"] is None, "unexpected failure or dispatch")
                continue
            successes += 1
            observed = timings[r["attempt_id"]]
            ms = int(prefixes[r["ordinal"] % len(prefixes)].split("-")[1])
            require(observed["tenant"] == tenant and observed["requested_ms"] == ms
                    and ms*1000 <= observed["elapsed_us"] <= (r["end_to_end_ms"] + 2)*1000,
                    "wrong tenant or provider delay")
        longest = current = 0
        latencies = []
        for r in steady:
            if r["status"] == 200 and r["end_to_end_ms"] <= 2500:
                latencies.append(r["end_to_end_ms"])
                current = 0
            else:
                current += 1
                longest = max(longest, current)
        stats[tenant] = dict(tenant=tenant, offered=len(steady), timely=len(latencies),
                             p95_ms=p95(latencies), consecutive_misses=longest,
                             silence_ms=tenants[tenant]["longest_silence_in_window_ms"],
                             misses=tenants[tenant]["disqualified"])
    require(successes == len(timings), "unmatched provider send")
    require(lag == record["generator_p95_ms"] and record["generator_calibrated"]
            and max(lag.values()) <= DRIVER_P95_LIMIT_MS, "driver timing invalid")
    steady = [r for group in rows.values() for r in group if r["steady"]]
    qualified = sum(s["timely"] for s in stats.values())
    require(len(steady) == record["offered"] and qualified == record["qualified"]
            and dict(Counter(r["error"] for r in steady if r["status"] == 429))
            == record["rejections_by_reason"], "outcome drift")
    small, large = (stats[plan[k]] for k in ("quiet", "heavy"))
    # Per run. Never average away a single starved tenant or a long blackout.
    passed = (small["timely"] * 10 >= 9 * small["offered"]
              and small["consecutive_misses"] <= 1
              and small["silence_ms"] * plan["rates"][plan["quiet"]] <= 2500
              and large["timely"] > 0)
    return dict(pair=pair, profile=plan["profile"], small=small, large=large, passed=passed,
                driver_p95_ms=lag, sends_with_warmup=successes,
                delay_counts=dict(Counter(str(t["requested_ms"]) for t in timings.values())),
                injected_p95_us=p95([t["elapsed_us"] for t in timings.values()])), (
        record["binary_sha256"], record["driver_sha256"]), set(timings)


def audit_capacity(folder, mode, trial):
    events = read(folder / "capacity.json")
    config = route(mode)
    limits = [config["tenants"][t]["max_active"] for t in ("a", "b")]
    require(events and events[0] == dict(message="worker policy", workers=2, adaptive=True,
                                        elastic=mode == "elastic", limits=str(limits)),
            "gateway configuration does not match declared policy")
    loans = events[1:]
    require(not loans or mode == "elastic", "unexpected loan")
    require(len({e["id"] for e in loans}) == len(loans) <= trial["sends_with_warmup"],
            "duplicate or impossible loan count")
    for event in loans:
        require(event["message"] == "borrowed worker" and event["index"] in (0, 1),
                "invalid borrower trace")
    return {t: sum(e["index"] == i for e in loans) for i, t in enumerate(("a", "b"))}


def replay(root, *, compare_elastic=False):
    report, versions, attempts = {}, set(), set()
    modes = ("shared", "protected", "elastic") if compare_elastic else ("shared", "protected")
    for mode in modes:
        trials = []
        for pair in range(1, len(CASES)+1):
            trial, binary, ids = measure(root, pair, mode)
            require(not ids.intersection(attempts), "reused provider attempt")
            attempts.update(ids)
            versions.add(binary)
            if compare_elastic:
                trial["loans_with_warmup"] = audit_capacity(root / f"pair-{pair}" / mode, mode, trial)
            trials.append(trial)
        totals = {}
        for role in ("small", "large"):
            group = [trial[role] for trial in trials]
            totals[role] = dict(offered=sum(t["offered"] for t in group),
                                timely=sum(t["timely"] for t in group),
                                max_misses=max(t["consecutive_misses"] for t in group),
                                worst_silence_ms=max(t["silence_ms"] for t in group),
                                misses=dict(sum((Counter(t["misses"]) for t in group), Counter())))
        report[mode] = dict(totals=totals, trials=trials, passed=all(t["passed"] for t in trials))
    require(len(versions) == 1, "different executables")
    report["sends_with_warmup"] = len(attempts)
    return report


if __name__ == "__main__":
    report = replay(Path(sys.argv[1]))
    print(json.dumps(report, indent=2))
    if not report["protected"]["passed"]:
        sys.exit("Small-tenant protection check failed")
