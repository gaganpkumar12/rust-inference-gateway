"""A bounded AWS smoke or sequential Nova Micro contract run."""
import json
import math
import os
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from harness import request, until


def run(provider):
    base = os.environ["GATEWAY_URL"].rstrip("/")
    token = os.environ["GATEWAY_JWT"]
    if not base.startswith("https://"):
        raise SystemExit("Cloud probes require an HTTPS gateway")
    count = 5
    interval = 0.5
    cap = 16
    if provider == "bedrock":
        if os.environ.get("APPROVED_LIVE") != "1":
            raise SystemExit("Set APPROVED_LIVE=1 only for the authorized sandbox account and budget")
        rpm = int(os.environ["LIVE_PROBE_RPM"])
        tpm = int(os.environ["LIVE_PROBE_TPM"])
        daily = int(os.environ["LIVE_PROBE_DAILY_TOKENS"])
        quota_tokens_per_call = int(os.environ["LIVE_PROBE_TOKEN_CEILING"])
        count = int(os.environ.get("LIVE_PROBE_COUNT", "100"))
        if not 1 <= count <= 100 or min(rpm, tpm, daily, quota_tokens_per_call) <= 0:
            raise SystemExit("Invalid approved live probe envelope")
        if count * quota_tokens_per_call > daily or quota_tokens_per_call > tpm:
            raise SystemExit("Run exceeds the approved token envelope")
        interval = max(60 / rpm, 60 * quota_tokens_per_call / tpm) * 1.1
    prefix = f"{provider}-probe-{time.time_ns()}"
    samples = []
    for index in range(count):
        started = time.monotonic()
        code, payload = request(base, "/v1/inference", token,
                                {"prompt": "Reply with the word ready.", "max_tokens": cap}, f"{prefix}-{index}")
        if code == 202:
            until(lambda: request(base, payload["status_url"], token)[1].get("canonical_attempt_id"), seconds=30)
            code, payload = request(base, "/v1/inference", token,
                                    {"prompt": "Reply with the word ready.", "max_tokens": cap}, f"{prefix}-{index}")
        elapsed_ms = (time.monotonic() - started) * 1000
        if code != 200:
            raise RuntimeError(f"probe stopped at request {index + 1} with {code}: {payload.get('error')}")
        status_code, status = request(base, payload["status_url"], token)
        if status_code != 200 or len(status["attempts"]) != 1:
            raise RuntimeError("missing unique funded attempt")
        attempt = status["attempts"][0]
        if attempt["provider"] != provider or attempt["cost"]["state"] != "charged" or attempt["slot_held"]:
            raise RuntimeError("unexpected provider or unsettled attempt")
        if attempt["usage"]["output_tokens"] > cap or attempt["mismatch"]:
            raise RuntimeError("provider cap or price bound failed")
        samples.append({"request_id": status["request_id"], "attempt_id": attempt["attempt_id"],
                        "latency_ms": elapsed_ms, "usage": attempt["usage"], "charge_units": attempt["cost"]["amount"]})
        time.sleep(max(0, interval - (time.monotonic() - started)))
    sample_ms = sorted(entry["latency_ms"] for entry in samples)
    report = {"provider": provider, "count": len(samples), "samples": samples,
              "p50_ms": sample_ms[math.ceil(len(samples) * 0.50) - 1],
              "p95_ms": sample_ms[math.ceil(len(samples) * 0.95) - 1],
              "p99_ms": sample_ms[math.ceil(len(samples) * 0.99) - 1],
              "charge_units": sum(entry["charge_units"] for entry in samples)}
    target = Path(os.environ.get("EVIDENCE_DIR", "evidence"))
    target.mkdir(parents=True, exist_ok=True)
    result = target / f"{prefix}.json"
    result.write_text(json.dumps(report, indent=2) + "\n")
    print(result)


if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in {"stub", "bedrock"}:
        raise SystemExit("usage: cloud_probe.py stub|bedrock")
    run(sys.argv[1])
