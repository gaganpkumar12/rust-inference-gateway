"""Audit three matched policies and score recovery against the strict control."""
import json
from pathlib import Path
import sys

from replay_skew import replay as replay_skew
from scale import p95

MODES = ("shared", "protected", "elastic")


def timely(row):
    return row["small"]["timely"] + row["large"]["timely"]


def replay(root):
    report = replay_skew(root, compare_elastic=True)
    for mode in MODES:
        entry = report[mode]
        entry["timely"] = timely(entry["totals"])
        for role in ("small", "large"):
            latencies = []
            for row in entry["trials"]:
                label = f"pair-{row['pair']}"
                log = root / label / mode / f"{label}-{row[role]['tenant']}.jsonl"
                for line in log.read_text().splitlines():
                    r = json.loads(line)
                    if r["steady"] and r["status"] == 200 and r["end_to_end_ms"] <= 2500:
                        latencies.append(r["end_to_end_ms"])
            entry["totals"][role]["p95_ms"] = p95(latencies)
        entry["loans_with_warmup"] = sum(sum(t["loans_with_warmup"].values()) for t in entry["trials"])
    shared, strict, elastic = [report[k] for k in MODES]
    gain = elastic["timely"] - strict["timely"]
    gap = shared["timely"] - strict["timely"]
    no_lost_answers = all(e["small"]["timely"] >= s["small"]["timely"]
                          for s, e in zip(strict["trials"], elastic["trials"]))
    report["comparison"] = dict(
        strict_to_elastic_gain=gain, strict_to_shared_gap=gap,
        recovery_pct=round(100 * gain / gap, 1) if gap > 0 else None,
        matched_small_counts=no_lost_answers,
        passed=bool(strict["passed"] and elastic["passed"] and no_lost_answers
                    and gain > 0 and elastic["loans_with_warmup"] > 0))
    return report


if __name__ == "__main__":
    data = replay(Path(sys.argv[1]))
    print(json.dumps(data, indent=2))
    if not data["comparison"]["passed"]:
        sys.exit("Check protected and elastic fairness, loan activity and aggregate throughput gain")
