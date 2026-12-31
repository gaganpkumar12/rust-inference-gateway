"""Reconstruct borrowing, burst outcomes and rival choices from saved worker traces."""

import argparse
from collections import Counter, deque
from fractions import Fraction
import json
from pathlib import Path

from fairness_audit import require
from replay_gaps import ROOT, audit, paired, read_lines
from tiers import SECONDS, route


def verify_choices(events, cfg, *, tier_factor=0):
    """Independent replay of the comparison at each start, before changing occupancy."""
    workers = cfg["shared_workers"]
    weights = [tenant["weight"] for _, tenant in sorted(cfg["tenants"].items())]
    active = [0] * len(weights)
    recent = deque(maxlen=(3 if tier_factor else 2) * workers)
    reversals = Counter()
    changed = Counter()
    contested = 0
    for event in events[1:]:
        i = event["index"]
        if event["message"] == "finish":
            active[i] -= 1
            continue
        peers = json.loads(event["peers"])
        require(
            i not in peers and len(set(peers)) == len(peers) and all(0 <= j < len(active) for j in peers),
            "invalid peer trace",
        )
        require(recent.count(i) == event["recent"], "recent count drift")
        require(active[i] == event["active"], "occupancy drift")

        def rank(j):
            ratio = Fraction(active[j], weights[j])
            service = Fraction(recent.count(j), 1 + tier_factor * weights[j])
            return (0, 0, ratio) if ratio < 1 else (1, service, ratio)

        # An idle tenant is always eligible. If the winner already has a
        # worker, a loan was available and all ready peers could compete.
        if active[i] >= weights[i] and peers:
            contested += 1
        for j in peers:
            require(rank(i) <= rank(j), "lower-priority tenant started")
            # Compare the same history under both orderings. This counts
            # rival pairs at an instant, not predicted extra completions.
            if active[i] >= weights[i] and recent.count(j) > recent.count(i):
                if Fraction(recent.count(j), 1 + 2 * weights[j]) < Fraction(
                    recent.count(i), 1 + 2 * weights[i]
                ):
                    reversals[f"t{j:02}"] += 1
        if any(active[i] * weights[j] > active[j] * weights[i] for j in peers):
            changed[f"t{i:02}"] += 1
        active[i] += 1
        recent.append(i)
    return dict(
        contested_loans=contested,
        wins_over_lower_ratio=dict(sorted(changed.items())),
        raw_count_inversions=dict(sorted(reversals.items())),
    )


def inspect_run(path, new=False, traced=True):
    report = json.loads((path / "report.json").read_text())
    events = read_lines(path / "events.jsonl.gz")
    rows = read_lines(path / "requests.jsonl.gz")
    check = audit(path, traced=traced)
    starts = [e for e in events if e["message"] == "start" and e["index"] == 2]
    calls = [s for s in rows if s["tenant"] == "t02"]
    results = report["summary"]["tenants"]["t02"]
    require(len(calls) == 280 and len(starts) == results["timely"], "t02 count mismatch")
    require(all(s["status"] == 200 or s["error"] == "queue_timeout" for s in calls), "unexpected outcome")
    by_seed = Counter()
    for row in calls:
        if row["canonical"]:
            by_seed[str(report["bursts"][row["burst"]]["seed"])] += 1
    check.pop("estimates")
    check.update(
        t02=dict(
            timely=len(starts),
            steady=results["steady"],
            first=sum(e["active"] == 0 for e in starts),
            borrowed=sum(e["active"] > 0 for e in starts),
            expired=len(calls) - len(starts),
            by_seed=dict(by_seed),
        ),
        successes={k: t["timely"] for k, t in report["summary"]["tenants"].items()},
        gaps=report["summary"]["starvation"],
        light=report["summary"]["light_timely"],
    )
    if new:
        check.update(verify_choices(events, route(10, "weighted")))
    return check


def totals(group):
    return {
        field: sum(r["t02"][field] for r in group)
        for field in ("timely", "steady", "first", "borrowed", "expired")
    }


def aggregate(group):
    if not group:
        return None
    seconds = sum(len(r["steady_by_burst"]) * SECONDS for r in group)
    return dict(
        rps=round(sum(r["steady"] for r in group) / seconds, 3),
        seconds=seconds,
        t02=totals(group),
        gaps=sum(r["gaps"] for r in group),
        light=sum(r["light"] for r in group),
        successes={k: sum(r["successes"][k] for r in group) for k in group[0]["successes"]},
    )


def compare(root=ROOT / "turns"):
    prior = {
        v: totals([inspect_run(ROOT / "gaps" / f"{v}{i}", traced=v == "after") for i in (1, 2)])
        for v in ("before", "after")
    }
    runs = {
        name: inspect_run(root / name, new=not name.startswith("before"))
        for name in ("before1", "after1", "after2", "before2", "repeat")
    }
    groups = {
        "before": [runs["before1"], runs["before2"]],
        "after": [runs["after1"], runs["after2"]],
    }
    groups["including_repeat"] = [*groups["after"], runs["repeat"]]
    return dict(
        historical_t02=prior,
        runs=runs,
        comparison=paired(runs),
        all_runs={k: aggregate(g) for k, g in groups.items()},
        calibrated_runs={k: aggregate([r for r in g if r["calibrated"]]) for k, g in groups.items()},
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", nargs="?", type=Path, default=ROOT / "turns")
    print(json.dumps(compare(parser.parse_args().folder), indent=2))
