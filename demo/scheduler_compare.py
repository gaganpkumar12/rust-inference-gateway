"""Matched two-worker scheduler experiments. Use a new local database per measured trial."""
import argparse
import hashlib
import json
import os
from pathlib import Path
from urllib.parse import urlparse

from fairness_audit import plan, require
from scale import trial

# Repeat the archived schedule, reverse the leader and include simultaneous arrivals.
CASES = [(117, 0, 60), (117, 1, 60), (117, 0, 60), (117, 1, 60), (83, 0, 0), (83, 1, 60)]


def digest(file):
    return hashlib.sha256(file.read_bytes()).hexdigest()


def schedule(pair):
    return plan(*CASES[pair - 1])


def measure(folder, pair, variant):
    endpoint = urlparse(os.environ["DYNAMODB_ENDPOINT"])
    require(endpoint.scheme == "http" and endpoint.hostname == "127.0.0.1", "use loopback DynamoDB Local")
    binary = Path(os.environ["GATEWAY_BIN"]).resolve()
    os.environ["STUB_DELAY_MS"] = "180"
    folder.mkdir(parents=True, exist_ok=False)
    row = trial(1, f"pair-{pair}", 12, 12, folder, 2, schedule(pair))
    row.update(variant=variant, binary_sha256=digest(binary),
               driver_sha256=digest(binary.with_name("gateway-load")), stub_delay_ms=180, queue_timeout_ms=150)
    (folder/"result.json").write_text(json.dumps(row, indent=2)+"\n")
    print(pair,variant,row["per_tenant_qualified"],row["generator_p95_ms"], flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out",type=Path)
    parser.add_argument("pair",type=int, choices=range(1,len(CASES)+1))
    parser.add_argument("variant",choices=("before","after"))
    args = parser.parse_args()
    measure(args.out/f"pair-{args.pair}"/args.variant,args.pair,args.variant)
