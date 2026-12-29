"""Isolate the cost of serial read stages, using a shared stub and two gateway replicas."""

from argparse import ArgumentParser
from contextlib import ExitStack
import json
import os
import socket
from pathlib import Path
import time

from dispatch_probe import ROOT, DEADLINE_MS, digest, trace
from interview import lane
from harness import Faults, Lab, request, until


def compare(before, after):
    os.environ.update(TOKIO_WORKER_THREADS="2", LAB_RUST_LOG="warn,rust_inference_gateway::http=debug")
    with Lab(fairness=True, provider_timeout=1200) as lab, ExitStack() as stack:
        replicas = {}
        for label, binary in (("before", before), ("after", after)):
            lab.binary = binary.resolve()
            proxy = Faults(stack, lab.endpoint)
            existing = set(lab.logs.glob("gateway-*.log"))
            base, _ = lab.start_gateway(DYNAMODB_ENDPOINT=proxy.url)
            (log,) = set(lab.logs.glob("gateway-*.log")) - existing
            replicas[label] = (base, proxy, log)

        results = []
        prompt = "delay-460 ".ljust(32, "x")
        for i, delay in enumerate((0, 240, 240, 240)):
            for label in ("before", "after") if i % 2 == 0 else ("after", "before"):
                base, proxy, log = replicas[label]
                reads = []

                def slow_read(key):
                    reads.append(key)
                    time.sleep(delay / 1000)

                proxy.before_get = slow_read
                key = f"delay-{label}-{i}"
                started = time.monotonic()
                try:
                    status, _ = request(
                        base,
                        "/v1/inference",
                        lab.tokens["a"],
                        {"prompt": prompt, "max_tokens": 16},
                        key,
                        timeout=DEADLINE_MS / 1000,
                    )
                except (TimeoutError, socket.timeout):
                    status = 0
                elapsed = round((time.monotonic() - started) * 1000, 1)
                rid = digest("v1", "a", key)
                server = until(lambda: trace(log)[rid].get("elapsed_ms"))
                proxy.before_get = None
                # Replay through the independent replica after completion, never before.
                code, response = lab.infer(key, prompt)
                attempt = response["result"]["attempt_id"]
                if code != 200 or attempt not in lab.sent() or len(lab.sent()) != len(results) + 1:
                    raise AssertionError("missing canonical result or duplicate execution")
                results.append(
                    dict(
                        version=label,
                        delay_ms=delay,
                        gets=len(reads),
                        status=status,
                        client_ms=elapsed,
                        server_ms=round(server, 1),
                        replay=code,
                    )
                )
        balance = lane(lab)
        if balance["held"] or balance["active_slots"] or balance["settled"] != len(results) * 32:
            raise AssertionError("incomplete settlement")
        return dict(
            samples=results, sends=len(lab.sent()), settled=balance["settled"], deadline_ms=DEADLINE_MS
        )


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("--after", type=Path, default=ROOT / "target/debug/rust-inference-gateway")
    args = parser.parse_args()
    print(json.dumps(compare(args.before, args.after), indent=2))
