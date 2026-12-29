"""Inject lost table-creation replies and a pre-commit dispatch outage in the local lab."""

import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import re
import subprocess
import time

from observe import ROOT, wait_for_drain
from harness import Faults, Lab
from interview import lane


def bootstrap(binary):
    # Drop both responses after the service processes CreateTable. Keep the
    # ordinary two SDK attempts, 2s attempt timeout and 30s lab boot budget.
    lab = Lab()
    with lab.stack:
        proxy = Faults(lab.stack, lab.endpoint)
        proxy.slow_creates = 2
        env = dict(lab.env, DYNAMODB_ENDPOINT=proxy.url)
        started = time.monotonic()
        boot = subprocess.run([binary, "init-local"], env=env, timeout=30, capture_output=True, text=True)
        elapsed = round(time.monotonic() - started, 3)
        if boot.returncode and "timed out" not in boot.stderr:
            raise RuntimeError(boot.stderr)
        if boot.returncode == 0:
            lab.binary = binary
            lab.gateway, _ = lab.start_gateway()
            if lane(lab)["held"] or lane(lab, "b")["held"]:
                raise AssertionError("initialized lanes contain holds")
        return dict(ready=boot.returncode == 0, attempts=proxy.create_attempts, seconds=elapsed)


def dispatch(binary):
    lab = Lab()
    lab.binary = binary
    cfg = json.loads(Path(lab.env["ROUTING_FILE"]).read_text())
    with lab, ExitStack() as stack:
        faults = Faults(stack, lab.endpoint)
        gateway, _ = lab.start_gateway(DYNAMODB_ENDPOINT=faults.url)
        # Deliberately isolate foreground recovery. A dead reconciler cannot
        # remove this attempt on a timer during the 20-second drain.
        faults.arm("dispatch_started", before_commit=True)
        started = time.monotonic()
        code, reply = lab.infer("dispatch-not-committed", base=gateway)
        client = round(time.monotonic() - started, 3)
        faults.disarm()
        state = lab.status(reply)[1]["attempts"][0]
        if not faults.events or lab.sent():
            raise AssertionError("expected an interrupted dispatch with no provider calls")
        started = time.monotonic()
        try:
            _, errors = wait_for_drain(lab, cfg)
            drained = True
        except AssertionError as error:
            if "ledger failed to drain" not in str(error):
                raise
            drained = False
            errors = None
        balance = lane(lab)
        return dict(
            status=code,
            client_seconds=client,
            phase=state["phase"],
            sends=len(lab.sent()),
            drained=drained,
            drain_seconds=round(time.monotonic() - started, 3),
            held=balance["held"],
            active=balance["active_slots"],
            settled=balance["settled"],
            invalid_lanes=errors,
            interrupted_writes=len(faults.events),
        )


def run(binary):
    return dict(bootstrap=bootstrap(binary), dispatch=dispatch(binary))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "target/debug/rust-inference-gateway")
    args = parser.parse_args()
    if not re.fullmatch(r"http://127\.0\.0\.1:\d+", os.getenv("DYNAMODB_ENDPOINT", "")):
        parser.error("set DYNAMODB_ENDPOINT to a disposable loopback DynamoDB Local database")
    os.environ.update(TOKIO_WORKER_THREADS="2")
    print(json.dumps(run(args.binary.resolve()), indent=2))
