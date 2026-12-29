"""Measure the same fairness-fixed executable with adaptive admission off and on."""
import argparse
import json
import os
from pathlib import Path
from urllib.parse import urlparse

from fairness_audit import require
from scale import trial
from scheduler_compare import digest, schedule

# Include both leaders, simultaneous offers and a low-load control.
SCENARIOS = [(1, 12), (2, 12), (5, 12), (6, 12), (1, 2)]


def measure(root, pair, mode):
    scenario, rate = SCENARIOS[pair-1]
    endpoint = urlparse(os.environ["DYNAMODB_ENDPOINT"])
    require(endpoint.scheme == "http" and endpoint.hostname == "127.0.0.1", "use loopback DynamoDB Local")
    binary = Path(os.environ["GATEWAY_BIN"]).resolve()
    os.environ.update(STUB_DELAY_MS="180", ADAPTIVE_ADMISSION="1" if mode == "on" else "0")
    label = f"pair-{pair}"
    folder = root/label/mode
    folder.mkdir(parents=True, exist_ok=False)
    result = trial(1, label, rate, 12, folder, 2, schedule(scenario))
    result.update(mode=mode, binary_sha256=digest(binary), driver_sha256=digest(binary.with_name("gateway-load")),
                  queue_timeout_ms=150, stub_delay_ms=180, offered_per_second=rate)
    (folder/"result.json").write_text(json.dumps(result, indent=2)+"\n")
    print(label, mode, result["per_tenant_qualified"], result["rejections_by_reason"],
          result["generator_p95_ms"], flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("pair", type=int, choices=range(1,len(SCENARIOS)+1))
    parser.add_argument("mode", choices=("off","on"))
    args = parser.parse_args()
    measure(args.out, args.pair, args.mode)
