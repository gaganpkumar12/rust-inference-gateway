"""Compare tier borrowing across the archived regression and fresh desktop runs."""

import argparse
from collections import Counter
import json
from pathlib import Path

from dispatch_probe import summarize
from fairness_audit import require
from replay_tiers import check_events
from scale import DEADLINE_MS, p95
from replay_gaps import ROOT, audit, paired, read_lines
from replay_turns import verify_choices
from tiers import SECONDS, route

CFG = route(10, "weighted")
TIERS = sorted(CFG["tenants"])
TARGETS = dict(t02=228, t08=461, t09=622)


def trial(path, policy):
    report = json.loads((path / "report.json").read_text())
    check = audit(path, traced=True)
    events = read_lines(path / "events.jsonl.gz")
    rows = read_lines(path / "requests.jsonl.gz")
    summary = report["summary"]
    require(all(r["canonical"] or r["error"] == "queue_timeout" for r in rows), "unexpected rejection")
    loans = Counter()
    for event in events[1:]:
        name = TIERS[event["index"]]
        if event["message"] == "start" and event["active"] >= CFG["tenants"][name]["weight"]:
            loans[name] += 1
    choices = {}
    if policy != "ratio":
        choices = verify_choices(events, CFG, tier_factor={"raw": 0, "pilot": 1, "balanced": 2}[policy])
    return dict(
        policy=policy,
        driver=report["driver_sha256"],
        gateway=report["sha256"],
        calibrated=check["calibrated"],
        driver_max_p95=check["driver_max_p95"],
        steady_by_burst=check["steady_by_burst"],
        successes_by_burst=[
            dict(
                Counter(
                    r["tenant"] for r in rows if r["burst"] == i and r["canonical"] and r["ms"] <= DEADLINE_MS
                )
            )
            for i in range(len(report["bursts"]))
        ],
        steady=check["steady"],
        seconds=len(check["steady_by_burst"]) * SECONDS,
        rps=check["rps"],
        light=summary["light_timely"],
        gaps=check["traced_gaps"],
        p95_ms=summary["p95_ms"]["timely"],
        overhead_ms=check["mean_overhead_ms"],
        timely={t: summary["tenants"][t]["timely"] for t in TIERS},
        borrowed={t: loans[t] for t in TIERS},
        **choices,
    )


def stress(path):
    """Audit overload separately. Never count a missing reply as a timely completion."""
    report = json.loads((path / "report.json").read_text())
    events = read_lines(path / "events.jsonl.gz")
    rows = read_lines(path / "requests.jsonl.gz")
    bursts = report["bursts"]
    require(len(bursts) == 5 and len(rows) == 3500, "incomplete stress trial")
    summary = summarize(bursts, rows)
    require(summary == report["summary"], "stress counts changed")
    starts, _, _ = check_events(events, CFG, "weighted")
    verify_choices(events, CFG, tier_factor=2)
    lag = []
    for i, b in enumerate(bursts):
        local = [r for r in rows if r["burst"] == i]
        require(Counter(str(r["status"]) for r in local) == b["responses"], "stress response mismatch")
        lag.append(max(p95([r["lag"] for r in local if r["tenant"] == k and r["steady"]]) for k in TIERS))
        require(
            b["healthy"]
            and b["ledger_units"] == b["provider_units"] == b["receipts"] * 32
            and not any(b[k] for k in ("gap_units", "invalid_lanes", "held_units")),
            "stress billing mismatch",
        )
    require(sum(starts.values()) == bursts[-1]["receipts"], "unreconciled stress starts")
    return dict(
        steady=sum(t["steady"] for t in summary["tenants"].values()),
        rps=summary["steady_rps"],
        timely={t: summary["tenants"][t]["timely"] for t in TIERS},
        missing=summary["missing"],
        charged_missing=summary["charged_missing"],
        light=summary["light_timely"],
        gaps=summary["starvation"],
        unserved=bursts[-1]["unserved"],
        p95_ms=summary["p95_ms"]["timely"],
        driver_max_p95=lag,
        gateway=report["sha256"],
        driver=report["driver_sha256"],
    )


def combine(runs):
    def counts(field):
        return {k: sum(r[field][k] for r in runs) for k in TIERS}

    require(len({r["gateway"] for r in runs}) == 1, "mixed gateway builds")
    require(len({r["driver"] for r in runs}) == 1, "mixed drivers")
    timely = counts("timely")
    borrowed = counts("borrowed")
    seconds = sum(r["seconds"] for r in runs)
    steady = sum(r["steady"] for r in runs)
    return dict(
        seconds=seconds,
        steady=steady,
        rps=round(steady / seconds, 3),
        calibrated=all(r["calibrated"] for r in runs),
        gaps=sum(r["gaps"] for r in runs),
        light=sum(r["light"] for r in runs),
        timely=timely,
        borrowed=borrowed,
        within={k: timely[k] - borrowed[k] for k in TIERS},
        relative_to_target={k: timely[k] - v for k, v in TARGETS.items()} if len(runs) == 2 else None,
    )


def compare(folder):
    historical = ROOT / "turns"
    runs = {
        "original": [trial(historical / name, "ratio") for name in ("before1", "before2")],
        "regression": [trial(historical / name, "raw") for name in ("after1", "repeat")],
        "before": [trial(folder / name, "raw") for name in ("before1", "before2")],
        "pilot": [trial(ROOT / "balance" / name, "pilot") for name in ("pilot1", "pilot2")],
        "after": [trial(folder / name, "balanced") for name in ("after1", "after2")],
    }
    require(
        len({r["driver"] for pair in (runs["before"], runs["after"]) for r in pair}) == 1, "driver changed"
    )
    overload = {p.name: stress(p) for p in sorted(folder.glob("stress*")) if p.is_dir()}
    for result in overload.values():
        for key in ("driver", "gateway"):
            require(result[key] == runs["after"][0][key], "different stress build")
    final = [*overload.values(), *runs["after"]]
    positions = {f"{k}{n}": r for k in ("before", "after") for n, r in enumerate(runs[k], 1)}
    matched = paired(positions)
    matched["timely"] = {
        k: {
            name: sum(
                counts.get(name, 0)
                for n, r in enumerate(runs[k], 1)
                for i, counts in enumerate(r["successes_by_burst"], 1)
                if [n, i] not in matched["omitted_repeat_and_burst"]
            )
            for name in TARGETS
        }
        for k in ("before", "after")
    }
    return dict(
        matched=matched,
        stress=overload,
        trials=runs,
        totals={name: combine(pair) for name, pair in runs.items()},
        all_final_rps=round(sum(r["steady"] for r in final) / (len(final) * 5 * SECONDS), 3),
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", nargs="?", type=Path, default=ROOT / "balance")
    print(json.dumps(compare(parser.parse_args().folder), indent=2))
