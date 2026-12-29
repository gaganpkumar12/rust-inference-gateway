"""Replay the paired calibration runs using only their saved inputs and receipts."""
from collections import Counter
import json
from pathlib import Path
import random
import sys


def require(condition, message):
    if not condition:
        raise ValueError(message)


def plan(seed, pair, max_skew_ms):
    rng = random.Random(seed)
    first = rng.choice(["a", "b"])
    for _ in range(pair + 1):
        skew = rng.randint(1, max_skew_ms) if max_skew_ms else 0
    if pair % 2:
        first = "b" if first == "a" else "a"
    other = "b" if first == "a" else "a"
    return {"seed": seed, "launch_order": [first, other], "offset_ms": {first: 0, other: skew}}


def audit(rows, manifests, proof):
    sent = set()
    used = set()
    results = {}
    for group in proof["provider_receipts_and_ledger_totals"]:
        ids = group["physical_attempt_ids"]
        require(len(set(ids)) == len(ids) and not sent.intersection(ids), "duplicate provider receipt")
        require(group["settled_units"] == 32 * len(ids), "provider total differs from ledger")
        sent.update(ids)
    require(set(rows) == set(manifests) == set(proof["charged_successes"]), "tenant list drift")
    for tenant in manifests:
        cfg, samples = manifests[tenant], rows[tenant]
        rate, warm, seconds = (cfg[k] for k in ("offered_per_second", "warmup_seconds", "steady_seconds"))
        require(cfg["worker_id"] == tenant and cfg["deadline_ms"] == 2500, "unexpected driver settings")
        require(sorted(r["ordinal"] for r in samples) == list(range((warm+seconds)*rate)), "missing or duplicate offer")
        charged = proof["charged_successes"][tenant]
        by_request = {c["request_id"]: c for c in charged}
        require(len(by_request) == len(charged), "duplicate charged request")
        steady, qualified = [], []
        offsets = cfg.get("offer_offsets_ms")
        if offsets is not None:
            require(len(offsets) == len(samples) and offsets == sorted(set(offsets))
                    and 0 <= offsets[0] <= offsets[-1] < (warm+seconds)*1000, "invalid offsets")
        for r in samples:
            offset = offsets[r["ordinal"]] if offsets is not None else r["ordinal"]*1000//rate
            require(r["scheduled_unix_ms"] == cfg["start_unix_ms"] + offset
                    and r["steady"] == (offset >= warm*1000), "offer schedule mismatch")
            require(0 <= r["scheduling_lag_ms"] <= r["end_to_end_ms"], "invalid latency")
            if r["steady"]:
                steady.append(r)
            if r["status"] != 200:
                continue
            c = by_request.pop(r["request_id"], None)
            aid = r["attempt_id"]
            require(c and aid and aid in sent and aid not in used and c["attempt_id"] == aid
                    and c["settled_units"] == 32, "unverified or reused success")
            used.add(aid)
            if r["steady"] and r["end_to_end_ms"] <= cfg["deadline_ms"]:
                qualified.append(r["scheduled_unix_ms"] + r["end_to_end_ms"])
        require(not by_request, "unmatched charged success")
        qualified.sort()
        start = cfg["start_unix_ms"] + warm*1000
        end = start + seconds*1000
        observed = [start] + [t for t in qualified if t <= end] + [end]
        reasons = Counter(r.get("error") or ("late_200" if r["status"] == 200 else str(r["status"]))
                          for r in steady if r["status"] != 200 or r["end_to_end_ms"] > cfg["deadline_ms"])
        results[tenant] = {
            "offered": len(steady), "qualified": len(qualified), "disqualified": dict(reasons),
            "longest_end_to_end_ms": max(r["end_to_end_ms"] for r in steady),
            "longest_between_successes_ms": max((b-a for a,b in zip(qualified, qualified[1:])), default=None),
            "longest_silence_in_window_ms": max(b-a for a,b in zip(observed, observed[1:])),
        }
    return results


def replay(directory):
    report = json.loads((directory/"report.json").read_text())
    results = {}
    for index, trial in enumerate(report["trials"]):
        label = trial["trial"]
        require(label == f"trial-{index+1}-cell-{trial['cells']}", "unexpected trial")
        require(trial["workers_per_cell"] * trial["cells"] == report["total_gateway_workers"], "capacity drift")
        cfg = {k: json.loads((directory/f"{label}-{k}.json").read_text()) for k in ("a", "b")}
        start = min(c["start_unix_ms"] for c in cfg.values())
        for k,c in cfg.items():
            require(c["run_id"] == label and c["offered_per_second"] == report["per_tenant_offered_per_s"]
                    and c["steady_seconds"] == report["steady_seconds"] and c["warmup_seconds"] == report["warmup_seconds"]
                    and c["deadline_ms"] == report["deadline_ms"], "manifest drift")
            if "schedule" in trial:
                expected = plan(report["seed"], index//2, report["max_skew_ms"])
                require(trial["schedule"] == expected and c["seed"] == expected["seed"] and
                        c["start_unix_ms"]-start == expected["offset_ms"][k], "start order drift")
        rows = {k:[json.loads(line) for line in (directory/f"{label}-{k}.jsonl").read_text().splitlines()] for k in cfg}
        details = audit(rows, cfg, json.loads((directory/f"{label}-proof.json").read_text()))
        require({k:v["qualified"] for k,v in details.items()} == trial["per_tenant_qualified"], "summary drift")
        require(trial.get("tenant_audit", details) == details, "tenant metrics drift")
        results[label] = details
    return results


if __name__ == "__main__":
    print(json.dumps(replay(Path(sys.argv[1])), indent=2))
