"""Offline timing reconstruction and fairness checks for staged desktop trials."""

from collections import Counter
import gzip
import json
from pathlib import Path
from statistics import mean

from dispatch_probe import summarize
from fairness_audit import require
from replay_tiers import check_events
from scale import DEADLINE_MS, DRIVER_P95_LIMIT_MS, WARMUP, p95
from tiers import SECONDS, SEEDS, route, workload

ROOT = Path(__file__).resolve().parent / "evidence"
WINDOW = 1000
N = 10


def read_lines(path):
    with gzip.open(path, "rt") as stream:
        return [json.loads(line) for line in stream]


def candidates(samples, offsets):
    """Estimate intervals between starts. Client offsets omit ingress and authentication."""
    calls = [(offsets[s["ordinal"]] + s["lag"], s) for s in samples]
    starts = sorted((at + s["queue_ms"], at) for at, s in calls if s["status"] == 200)
    for (prev, _), (end, accepted) in zip(starts, starts[1:]):
        if end - prev < WINDOW:
            continue
        # A rejection may have been waiting when the earlier job started.
        rejected = [
            (at, s)
            for at, s in calls
            if s["error"] == "queue_timeout" and at < end and offsets[s["ordinal"]] + s["ms"] > prev
        ]
        if not rejected:
            continue
        arrivals = sorted([at for at, _ in rejected] + [accepted])
        first = max(prev, arrivals[0])
        if end - first < WINDOW or any(b - a > WINDOW for a, b in zip(arrivals, arrivals[1:])):
            continue
        # Client completion includes response transport. This estimates a
        # conservative lower bound on time between the last timeout and return.
        last_reply = max(offsets[s["ordinal"]] + s["ms"] for _, s in rejected)
        yield dict(
            start_ms=round(prev, 1),
            next_ms=round(end, 1),
            rejections=len(rejected),
            next_wait_ms=round(end - accepted, 3),
            quiet_ms=max(0, accepted - last_reply),
        )


def access(samples, offsets, light):
    start = WARMUP * 1000
    end = start + SECONDS * 1000
    times = [start]
    streak = worst = count = total = 0
    for s in samples:
        offset = offsets[s["ordinal"]]
        require(s["steady"] == (offset >= start), "changed warm-up boundary")
        if not s["steady"]:
            continue
        total += 1
        if s["status"] == 200 and s["canonical"] and s["ms"] <= DEADLINE_MS:
            count += 1
            streak = 0
            if offset + s["ms"] <= end:
                times.append(offset + s["ms"])
        else:
            streak += 1
            worst = max(worst, streak)
    times.sort()
    times.append(end)
    silence = max(b - a for a, b in zip(times, times[1:]))
    require(count > 0, "tenant had no timely answers")
    if light:
        require(10 * count >= 9 * total and worst <= 1 and silence <= 2500, "light tenant access failed")
    return silence


def audit(folder, traced=False):
    report = json.loads((folder / "report.json").read_text())
    rows = read_lines(folder / "requests.jsonl.gz")
    bursts = report["bursts"]
    require(len(bursts) == 5 and len(rows) == 3500, "incomplete desktop run")
    require(
        report["tuned"]
        and not report["native"]
        and not report["cpus"]
        and not report["legacy_ledger"]
        and not report["from_boot"],
        "different ledger",
    )
    ready = report["readiness"]
    require(
        ready["receipts"] == 80
        and ready["units"] == 2560
        and not ready["gap_units"]
        and [w["width"] for w in ready["waves"]] == [1, 2, 4, 8, 16]
        and all(w["calls"] == 16 and w["max_ms"] <= DEADLINE_MS for w in ready["waves"]),
        "incomplete startup check",
    )
    summary = summarize(bursts, rows)
    require(summary == report["summary"], "changed summary")
    starts, loans, peak = check_events(
        read_lines(folder / "events.jsonl.gz"), route(N, "weighted"), "weighted"
    )
    require(
        report["workers"] == dict(starts=sum(starts.values()), borrowed=sum(loans.values()), peak=peak)
        and sum(loans.values()) == summary["borrowed"] > 0,
        "worker totals",
    )
    counts, recorded, estimates, silences = Counter(), Counter(), [], []
    lag_by_burst, steady_by_burst = [], []
    for i, b in enumerate(bursts):
        lag = {}
        require(b["seed"] == SEEDS[i % len(SEEDS)], "wrong seed")
        clients, _, _, schedule = workload(N, b["seed"])
        burst = [s for s in rows if s["burst"] == i]
        require(Counter(str(s["status"]) for s in burst) == b["responses"], "wrong responses")
        require(
            all(
                s["status"] in (200, 429) and (s["status"] == 200) == s["canonical"] == s["charged"]
                for s in burst
            ),
            "missing, unconfirmed or charged rejection",
        )
        for j, (t, client) in enumerate(sorted(clients.items())):
            samples = sorted((s for s in burst if s["tenant"] == t), key=lambda s: s["ordinal"])
            offsets = schedule["offers"][t]
            require([s["ordinal"] for s in samples] == list(range(len(offsets))), "offer drift")
            lag[t] = p95([s["lag"] for s in samples if s["steady"]])
            counts[j] += sum(s["charged"] for s in samples)
            light = client["role"] == "light"
            silence = access(samples, offsets, light)
            if light:
                silences.append(silence)
            estimates.extend(dict(burst=i + 1, tenant=t, **c) for c in candidates(samples, offsets))
        lag_by_burst.append(max(lag.values()))
        steady_by_burst.append(
            sum(s["steady"] and s["canonical"] and s["ms"] <= DEADLINE_MS for s in burst)
        )
        if traced:
            for event in b["gap_events"]:
                require(
                    0 <= event["index"] < N
                    and 0 <= event["active"] <= 8
                    and event["gap_ms"] >= WINDOW
                    and 0 <= event["empty_ms"] <= event["gap_ms"],
                    "invalid gap",
                )
                recorded[clients[sorted(clients)[event["index"]]]["tier"]] += 1
            require(dict(recorded) == {k: v for k, v in b["starvation"].items() if v}, "gap trace drift")
        require(
            sum(counts.values()) == b["receipts"]
            and 32 * b["receipts"] == b["ledger_units"] == b["provider_units"]
            and b["healthy"]
            and not any(b[k] for k in ("held_units", "invalid_lanes", "gap_units")),
            "incomplete reconciliation",
        )
        require(b["unserved"] == dict(basic=0, pro=0, enterprise=0), "unserved queue")
    require(counts == starts, "per-tenant starts differ from receipts")
    overhead = [s["elapsed_ms"] - s["queue_ms"] - s["provider_ms"] for s in rows if s["charged"]]
    return dict(
        calibrated=max(lag_by_burst) <= DRIVER_P95_LIMIT_MS,
        driver_max_p95=lag_by_burst,
        steady=sum(steady_by_burst),
        steady_by_burst=steady_by_burst,
        rps=summary["steady_rps"],
        light_silence_ms=max(silences),
        mean_overhead_ms=round(mean(overhead), 2),
        estimates=estimates,
        traced_gaps=sum(recorded.values()) if traced else None,
    )


def paired(runs):
    """Keep both all-burst results and the same calibrated burst positions on both sides."""
    totals = {"before": [], "after": []}
    matched = {"before": [], "after": []}
    excluded = []
    for repeat in (1, 2):
        pair = {v: runs[f"{v}{repeat}"] for v in totals}
        for i in range(5):
            valid = all(r["driver_max_p95"][i] <= DRIVER_P95_LIMIT_MS for r in pair.values())
            if not valid:
                excluded.append([repeat, i + 1])
            for version, r in pair.items():
                count = r["steady_by_burst"][i]
                totals[version].append(count)
                if valid:
                    matched[version].append(count)

    def rates(data):
        return {k: round(mean(v) / SECONDS, 3) if v else None for k, v in data.items()}

    return dict(
        all_rps=rates(totals),
        calibrated_rps=rates(matched),
        omitted_repeat_and_burst=excluded,
        matched_seconds=len(matched["before"]) * SECONDS,
    )


if __name__ == "__main__":
    runs = {
        name: audit(ROOT / "gaps" / name, traced=name.startswith("after"))
        for name in ("before1", "after1", "after2", "before2")
    }
    print(
        json.dumps(
            dict(archive=audit(ROOT / "stalls/desktop-ready"), runs=runs, comparison=paired(runs)),
            indent=2,
        )
    )
