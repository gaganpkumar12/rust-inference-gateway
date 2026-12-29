"""Rebuild per-tenant metrics and verify dispatch invariants from the archived 5/10-tenant runs."""
from collections import Counter
import json
from pathlib import Path
import sys

from fairness_audit import audit, require
from scale import DRIVER_P95_LIMIT_MS, DEADLINE_MS, WARMUP, CHARGE, p95
from tiers import CASES, MODES, ROOT, SECONDS, TIERS, route, workload


def read(path):
    return json.loads(path.read_text())


def lines(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def check_events(events, cfg, mode):
    routes = cfg["tenants"]
    weights = [routes[t]["weight"] for t in sorted(routes)]
    limits = [routes[t]["max_active"] for t in sorted(routes)]
    workers = cfg["shared_workers"]
    require(events and events[0] == dict(message="policy", elastic=mode == "weighted",
            workers=workers, adaptive=True, weights=str(weights), limits=str(limits)), "wrong live policy")
    active = [0]*len(weights)
    starts = Counter()
    loans = Counter()
    ids = set()
    peak = 0
    for event in events[1:]:
        i = event["index"]
        require(0 <= i < len(active), "unknown tenant in trace")
        if event["message"] == "start":
            require(event["id"] not in ids and active[i] == event["active"], "duplicate or missing start")
            ids.add(event["id"])
            starts[i] += 1
            if active[i] >= weights[i]:
                loans[i] += 1
            active[i] += 1
            peak = max(peak, sum(active))
            require(active[i] <= limits[i] and peak <= workers, "worker limit exceeded")
            if mode == "weighted":
                require(sum(max(a-1, 0) for a in active) <= workers-len(active),
                        "protected first slot was lent")
        else:
            active[i] -= 1
            require(event["message"] == "finish" and active[i] == event["active"] >= 0, "bad completion")
    require(not any(active), "undrained workers")
    return starts, loans, peak


def trial(root, n, seed, mode):
    label = f"n{n}-s{seed}"
    folder = root / label / mode
    cfg = route(n, mode)
    clients, rates, prefixes, schedule = workload(n, seed)
    rec = read(folder / "result.json")
    require(rec["mode"] == mode and rec["trial"] == label and rec["clients"] == clients
            and rec["routing"] == cfg and rec["schedule"] == schedule, "profile or schedule drift")
    require((rec["workers_per_cell"], rec["cells"], rec["queue_timeout_ms"], rec["provider_timeout_ms"])
            == (cfg["shared_workers"], 1, 150, 1200), "capacity or deadline drift")
    if mode == "weighted":
        require(cfg == read(ROOT / f"fixtures/weighted-{n}.json"), "wrong deployment profile")
    starts, excess, peak = check_events(lines(folder / "events.jsonl"), cfg, mode)
    manifests, rows, lag = {}, {}, {}
    for name in clients:
        path = folder / f"{label}-{name}"
        c = manifests[name] = read(path.with_suffix(".json"))
        require(c["offer_offsets_ms"] == schedule["offers"][name] and c["prompt_prefixes"] == prefixes[name]
                and c["seed"] == seed and c["provider"] == "stub" and c["run_id"] == label
                and c["offered_per_second"] == rates[name] and c["warmup_seconds"] == WARMUP
                and c["steady_seconds"] == SECONDS and c["max_in_flight"] == 128
                and c["max_tokens"] == 16 and c["prompt_bytes"] == 32, "driver schedule changed")
        rows[name] = sorted(lines(path.with_suffix(".jsonl")), key=lambda r: r["ordinal"])
        lag[name] = p95([r["scheduling_lag_ms"] for r in rows[name] if r["steady"]])
    require(len({c["start_unix_ms"] for c in manifests.values()}) == 1 and
            all(c["targets"] == manifests["t00"]["targets"] for c in manifests.values()), "unaligned drivers")
    require(rec["generator_calibrated"] and lag == rec["generator_p95_ms"]
            and max(lag.values()) <= DRIVER_P95_LIMIT_MS, "uncalibrated load")
    proof = read(folder / f"{label}-proof.json")
    stats = audit(rows, manifests, proof)
    require(stats == rec["tenant_audit"] and {k: v["qualified"] for k, v in stats.items()}
            == rec["per_tenant_qualified"], "tenant drift")
    group, = proof["provider_receipts_and_ledger_totals"]
    receipts = set(group["physical_attempt_ids"])
    timings = proof["provider_timings"]
    require(receipts == set(timings) and len(receipts) == rec["receipts_including_warmup"]
            and len(receipts)*CHARGE == rec["settled_units_including_warmup"]
            and set(group["tenants"]) == set(clients), "unmatched receipts")
    results = {}
    seen = set()
    for i, (name, client) in enumerate(clients.items()):
        steady = [r for r in rows[name] if r["steady"]]
        missed = worst = 0
        latencies = []
        for r in rows[name]:
            if r["status"] == 200:
                aid = r["attempt_id"]
                seen.add(aid)
                obs = timings[aid]
                expected = int(prefixes[name][r["ordinal"] % len(prefixes[name])].split("-")[1])
                require(obs["tenant"] == name and obs["requested_ms"] == expected
                        and expected*1000 <= obs["elapsed_us"] <= (r["end_to_end_ms"]+2)*1000,
                        "provider delay mismatch")
            else:
                require(r["status"] == 429 and r["attempt_id"] is None, "unexpected response")
        for r in steady:
            if r["status"] == 200 and r["end_to_end_ms"] <= DEADLINE_MS:
                latencies.append(r["end_to_end_ms"])
                missed = 0
            else:
                missed += 1
                worst = max(worst, missed)
        sent = sum(r["status"] == 200 for r in rows[name])
        require(sent == starts[i] and proof["settled_by_tenant"][name] == CHARGE*sent,
                "starts, receipts or tenant charges disagree")
        silence = stats[name]["longest_silence_in_window_ms"]
        passed = len(latencies) > 0
        if client["role"] == "light":
            passed = (10*len(latencies) >= 9*len(steady) and worst <= 1 and silence <= 2500)
        results[name] = dict(**client, offered=len(steady), timely=len(latencies), p95_ms=p95(latencies),
                             max_misses=worst, silence_ms=silence, passed=passed,
                             above_weight_starts_with_warmup=excess[i])
    require(seen == receipts, "unmatched send")
    measured = [r for batch in rows.values() for r in batch if r["steady"]]
    require(rec["offered"] == len(measured) and rec["qualified"] == sum(t["timely"] for t in results.values())
            and rec["rejections_by_reason"] == dict(Counter(r["error"] for r in measured if r["status"] == 429)),
            "summary drift")
    return dict(tenants=results, seed=seed, peak=peak, max_driver_p95_ms=max(lag.values()),
                offered=len(measured), timely=rec["qualified"], rejections=rec["rejections_by_reason"],
                passed=all(t["passed"] for t in results.values())), receipts, (
                    rec["binary_sha256"], rec["driver_sha256"])


def totals(group):
    return dict(offered=sum(t["offered"] for t in group), timely=sum(t["timely"] for t in group))


def replay(root):
    report, seen, versions = {}, set(), set()
    for n in sorted({n for n, _ in CASES}):
        modes = {}
        for mode in MODES:
            runs = []
            for size, seed in CASES:
                if size != n:
                    continue
                row, receipts, versions_pair = trial(root, n, seed, mode)
                require(not receipts.intersection(seen), "duplicate cross-run attempt")
                seen.update(receipts)
                versions.add(versions_pair)
                runs.append(row)
            clients = [t for r in runs for t in r["tenants"].values()]
            light = [t for t in clients if t["role"] == "light"]
            modes[mode] = dict(**totals(clients), light=totals(light),
                light_worst_silence_ms=max(t["silence_ms"] for t in light),
                above_weight_starts_with_warmup=sum(t["above_weight_starts_with_warmup"] for t in clients),
                tiers={tier: totals([t for t in clients if t["tier"] == tier]) for tier in TIERS},
                passed=all(r["passed"] for r in runs), trials=runs)
        report[str(n)] = modes
    require(len(versions) == 1, "different executables")
    passed = all(m["weighted"]["passed"] and m["weighted"]["above_weight_starts_with_warmup"] > 0
                 and m["weighted"]["timely"] > m["strict"]["timely"] for m in report.values())
    return dict(sizes=report, sends_with_warmup=len(seen), settled_units=len(seen)*CHARGE, passed=passed)


if __name__ == "__main__":
    result = replay(Path(sys.argv[1]))
    print(json.dumps(result, indent=2))
    if not result["passed"]:
        sys.exit("One or more weighted fairness, borrowing or throughput checks failed")
