"""Bounded local tier lab. Prometheus scrapes cached data, never the ledger directly."""
from collections import Counter
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import signal
from tempfile import TemporaryDirectory
from threading import Event, Thread, Lock
import time

from tiers import ROOT, SEEDS, SECONDS, route, workload
from scale import Lab, driver_rows, until


HELP = {
    "healthy": "One after a complete comparison with no subsequent collection failure.",
    "held_units": "Synthetic units held for in-flight work at the last lane sample.",
    "tenants": "Configured tenant count for this run.",
    "checked_timestamp_seconds": "Unix time of the most recent complete comparison.",
    "gap_units": "Sum of absolute tenant-level differences after drain, in synthetic units.",
    "ledger_units": "Cumulative settled and overage units at the last drain.",
    "provider_units": "Cumulative units independently priced from provider receipts.",
    "invalid_lanes": "Lanes with overage or a conservation error at the last drain.",
    "receipts": "Physical sends with terminal evidence at the last drain.",
    "rounds": "Completed load and reconciliation rounds in this run.",
    "client_no_response": "Offers without an HTTP response in the last complete burst.",
    "client_ok": "HTTP 200 responses received in the last complete burst.",
    "client_offered": "Requests scheduled in the last complete burst including warm-up.",
    "client_rejected": "HTTP 429 responses received in the last complete burst.",
}


def ledger(lab, cfg):
    settled = Counter()
    held = active = errors = 0
    for tenant, config in cfg["tenants"].items():
        for i in range(len(config["lanes"])):
            code, account = lab.admin(f"{tenant}/lanes/{i}")
            if code != 200:
                raise RuntimeError(f"lane read failed with HTTP {code}")
            active += account["active_slots"]
            for balance in account["periods"].values():
                held += balance["held"]
                settled[tenant] += balance["settled"] + balance["overage"]
                errors += int(balance["available"] + balance["held"] + balance["settled"]
                              != account["limits"]["budget"] or balance["overage"] != 0)
    return settled, held, active, errors


def read_receipts(folder, ids, card, tenants):
    # Only the scripted usage path is valid for this lab. Fail closed on missing evidence.
    price = card["price"]
    if price["quantum"] != 1 or any(price[k]["per_tokens"] != 1 for k in ("input", "output")):
        raise ValueError("expected the local per-token price card")
    units = Counter()
    for attempt in ids:
        evidence = json.loads((folder / f"{attempt}.json").read_text())
        tenant = json.loads((folder / f"{attempt}.latency").read_text())["tenant"]
        if (tenant not in tenants or evidence["correlation"] != attempt or not evidence["ended"]
                or evidence["contract_violation"] or evidence["outcome"]["type"] != "usage"):
            raise ValueError("unexpected or uncorrelated stub evidence")
        usage = evidence["outcome"]["usage"]
        units[tenant] += sum(usage[f"{k}_tokens"] * price[k]["units"] for k in ("input", "output"))
    return units


def billing_gap(expected, settled):
    # Never cancel an overcharge for one tenant against another's undercharge.
    return sum(abs(expected.get(t, 0) - settled.get(t, 0)) for t in set(expected) | set(settled))


@contextmanager
def exporter(values):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/metrics":
                self.send_error(404)
                return
            body = "".join(f"# HELP gateway_billing_{k} {HELP[k]}\n"
                           f"# TYPE gateway_billing_{k} gauge\ngateway_billing_{k} {v}\n"
                           for k, v in values.copy().items()).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass

    with HTTPServer(("127.0.0.1", 19101), Handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield
        finally:
            server.shutdown()
            thread.join()


def run(n, rounds, *, db_port=18000, binary=None, ready=None, record=None):
    cfg = route(n, "weighted")
    os.environ.update(DYNAMODB_ENDPOINT=f"http://127.0.0.1:{db_port}", TOKIO_WORKER_THREADS="2",
                      METRICS_LISTEN="127.0.0.1:19100", ADAPTIVE_ADMISSION="1",
                      GATEWAY_BIN=str(binary or ROOT/"target/debug/rust-inference-gateway"))
    lab = Lab(fairness=True, provider_timeout=1200, routing=cfg)
    card = json.loads(Path(lab.env["PRICE_CARD"]).read_text())
    values = dict(healthy=0, held_units=0, tenants=n)
    stopped = Event()
    signal.signal(signal.SIGTERM, lambda *_: stopped.set())
    signal.signal(signal.SIGINT, lambda *_: stopped.set())
    sampling = Lock()
    with lab, exporter(values):
        if ready is not None:
            ready()
        lab.process("reconciler")
        seen = set()
        expected = Counter()
        home = dict.fromkeys(cfg["tenants"], lab)

        def sample():
            while not stopped.wait(3):
                try:
                    with sampling:
                        values["held_units"] = ledger(lab, cfg)[1]
                except Exception as error:
                    values["healthy"] = 0
                    print("Lane sample failed", type(error).__name__, flush=True)

        sampler = Thread(target=sample, daemon=True)
        sampler.start()
        try:
            for i in range(rounds):
                if stopped.is_set() or (ROOT / ".local/observe.stop").exists():
                    break
                seed = SEEDS[i % len(SEEDS)]
                _, rates, prefixes, schedule = workload(n, seed)
                with TemporaryDirectory() as folder:
                    rows = driver_rows(home, f"live-{i}", rates, SECONDS, Path(folder), schedule, prefixes)

                def drained():
                    settled, held, active, errors = ledger(lab, cfg)
                    return (settled, errors) if not held and not active else None

                with sampling:
                    settled, errors = until(drained, seconds=20)
                    values["held_units"] = 0
                sent = lab.sent()
                if not seen <= sent:
                    raise ValueError("stub journal lost a send")
                expected.update(read_receipts(lab.journal, sent - seen, card, home))
                seen = sent
                gap = billing_gap(expected, settled)
                responses = Counter(row["status"] for samples in rows.values() for row in samples)
                values.update(client_no_response=responses[0], client_ok=responses[200],
                              client_offered=sum(responses.values()), client_rejected=responses[429])
                values.update(healthy=1, checked_timestamp_seconds=int(time.time()), gap_units=gap,
                              ledger_units=sum(settled.values()), provider_units=sum(expected.values()),
                              invalid_lanes=errors, receipts=len(sent), rounds=i+1)
                print(json.dumps(dict(values, seed=seed, responses=responses)), flush=True)
                if record is not None:
                    record(lab, rows, dict(values, seed=seed, responses=responses))
                if stopped.wait(2):
                    break
        finally:
            stopped.set()
            sampler.join(timeout=12)


@contextmanager
def lab_lock():
    import fcntl
    state = ROOT / ".local" / "observe.lock"
    state.parent.mkdir(exist_ok=True)
    with state.open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("another observability lab is running")
        (state.parent / "observe.stop").unlink(missing_ok=True)
        yield


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tenants", choices=(5, 10), type=int, default=5)
    parser.add_argument("--rounds", type=int, default=45)
    args = parser.parse_args()
    if not 1 <= args.rounds <= 90:
        parser.error("use 1 to 90 rounds")
    with lab_lock():
        run(args.tenants, args.rounds)
