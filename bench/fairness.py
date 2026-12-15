"""Compare a calibrated B workload with and without delayed/throttled A traffic."""
from collections import Counter
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from harness import Lab


def p95(values):
    return sorted(values)[math.ceil(len(values) * 0.95) - 1] if values else None


def experiment(lab, phase, noisy):
    start = int(time.time() * 1000) + 3000
    manifests = [("b", 12, [])]
    if noisy:
        manifests.append(("a", 65, ["throttle ", "noisy ", "noisy ", "noisy ", "noisy "]))
    runs = []
    driver = lab.binary.with_name("gateway-load")
    env = {**lab.env, "FAIRNESS_A_TOKEN": lab.tokens["a"], "FAIRNESS_B_TOKEN": lab.tokens["b"]}
    for tenant, rate, prefixes in manifests:
        config = {"run_id": f"fairness-{phase}", "worker_id": tenant, "provider": "stub",
                  "start_unix_ms": start, "warmup_seconds": 1, "steady_seconds": 8, "seed": 1000,
                  "offered_per_second": rate, "deadline_ms": 2500, "max_in_flight": 128,
                  "prompt_bytes": 32, "prompt_prefixes": prefixes, "max_tokens": 16,
                  "targets": [{"base_url": lab.gateway, "token_env": f"FAIRNESS_{tenant.upper()}_TOKEN", "weight": 1}]}
        config_path = lab.dir / f"{phase}-{tenant}.json"
        samples_path = lab.dir / f"{phase}-{tenant}.jsonl"
        config_path.write_text(json.dumps(config))
        runs.append((tenant, samples_path, subprocess.Popen([driver, config_path, samples_path], env=env)))
    outcomes = []
    try:
        for tenant, path, process in runs:
            if process.wait(timeout=30) != 0:
                raise RuntimeError(f"the {tenant} generator failed")
            outcomes.extend(dict(json.loads(line), tenant=tenant) for line in path.read_text().splitlines())
    finally:
        for _, _, process in runs:
            if process.poll() is None:
                process.kill()
                process.wait()
    b = [row for row in outcomes if row["tenant"] == "b" and row["steady"]]
    succeeded = [row for row in b if row["status"] == 200 and row["attempt_id"]]
    return {
        "b_offered": len(b), "b_completed": len(succeeded),
        "b_rejected": sum(row["status"] == 429 for row in b),
        "b_transport_failures": sum(row["status"] == 0 for row in b),
        "b_latency_p95_ms": p95([row["end_to_end_ms"] for row in succeeded]),
        "b_driver_p95_ms": p95([row["scheduling_lag_ms"] for row in b]),
        "a_rejected": sum(row["tenant"] == "a" and row["status"] == 429 for row in outcomes),
        "a_rejected_by_code": dict(Counter(row["error"] for row in outcomes if row["tenant"] == "a" and row["status"] == 429))
    }, outcomes


def report():
    destination = Path(os.environ.get("EVIDENCE_DIR", "evidence"))
    destination.mkdir(parents=True, exist_ok=True)
    with Lab(fairness=True, rust_log="rust_inference_gateway=debug") as lab:
        for tenant in ("a", "b"):
            for index in range(4):
                assert lab.infer(f"warm-{tenant}-{index}", tenant=tenant)[0] == 200
        baseline, baseline_rows = experiment(lab, "baseline", False)
        burst, burst_rows = experiment(lab, "burst", True)
        balances = {tenant: lab.admin(f"{tenant}/lanes/0")[1] for tenant in ("a", "b")}
        for account in balances.values():
            for counters in account["periods"].values():
                assert counters["available"] + counters["held"] + counters["settled"] == account["limits"]["budget"]
                assert counters["overage"] == 0
            assert account["active_slots"] <= account["limits"]["slots"]
        timed = {}
        for path in lab.logs.glob("gateway-*.log"):
            for line in path.read_text().splitlines():
                if not line.startswith("{"):
                    continue
                event = json.loads(line)
                request_id = event.get("span", {}).get("request_id")
                if request_id:
                    timed.setdefault(request_id, {}).update(event.get("fields", {}))
        for phase, rows in ((baseline, baseline_rows), (burst, burst_rows)):
            for metric in ("queue_ms", "admission_ms", "provider_ms"):
                observed = [timed[row["request_id"]][metric] for row in rows
                            if row["tenant"] == "b" and row["steady"] and row["status"] == 200
                            and metric in timed.get(row["request_id"], {})]
                phase[f"b_{metric.removesuffix('_ms')}_p95_ms"] = p95(observed)
        completed = {row["attempt_id"] for row in baseline_rows + burst_rows if row["status"] == 200}
        assert None not in completed and completed.issubset(lab.sent())
    if not baseline["b_completed"] or not burst["b_completed"]:
        raise RuntimeError("no tenant B completions")
    delta = burst["b_latency_p95_ms"] / baseline["b_latency_p95_ms"] - 1
    retained = burst["b_completed"] / baseline["b_completed"]
    component_delta = {}
    for component in ("queue", "admission", "provider", "driver"):
        key = f"b_{component}_p95_ms"
        if burst[key] is not None and baseline[key] is not None:
            component_delta[component] = burst[key] - baseline[key]
    calibrated = max(baseline["b_driver_p95_ms"], burst["b_driver_p95_ms"]) <= 20
    passed = calibrated and delta <= 0.2 and retained >= 0.99
    explanation = None
    if not passed:
        lead = max(component_delta, key=component_delta.get) if component_delta else None
        detail = f"The largest measured component change was {lead} p95 ({component_delta[lead]:+.1f} ms). " if lead else ""
        explanation = detail + "The generator, stub, and DynamoDB Local share one host, so this run cannot isolate the source of interference."
    summary = {"environment": "DynamoDB Local and separate network stub", "baseline": baseline, "burst": burst,
               "b_offered_per_second": 12, "a_burst_per_second": 65, "generator_calibrated": calibrated,
               "b_p95_delta": delta, "b_goodput_retained": retained, "target_met": passed,
               "thresholds": {"b_p95_delta_max": 0.2, "b_goodput_retained_min": 0.99, "b_driver_p95_ms_max": 20},
               "component_p95_delta_ms": component_delta, "explanation_if_missed": explanation}
    (destination / "local-fairness.json").write_text(json.dumps(summary, indent=2) + "\n")
    (destination / "local-fairness-requests.jsonl").write_text(
        "".join(json.dumps({"phase": phase, **row}) + "\n" for phase, rows in
                (("baseline", baseline_rows), ("burst", burst_rows)) for row in rows))
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    report()
