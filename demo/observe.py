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


class LedgerUnavailable(RuntimeError):
    """Transient lane-read failure during a local verification pass."""


def ledger(lab, cfg):
    settled = Counter()
    held = active = errors = 0
    for tenant, config in cfg["tenants"].items():
        for i in range(len(config["lanes"])):
            code, account = lab.admin(f"{tenant}/lanes/{i}")
            if code == 503:
                raise LedgerUnavailable(f"temporary ledger read failure for {tenant}, lane {i}")
            if code != 200:
                raise RuntimeError(f"lane read failed with HTTP {code}")
            active += account["active_slots"]
            for balance in account["periods"].values():
                held += balance["held"]
                settled[tenant] += balance["settled"] + balance["overage"]
                errors += int(balance["available"] + balance["held"] + balance["settled"]
                              != account["limits"]["budget"] or balance["overage"] != 0)
    return settled, held, active, errors


def wait_for_drain(lab, cfg):
    last = "no complete lane snapshot"

    def drained():
        nonlocal last
        try:
            settled, held, active, errors = ledger(lab, cfg)
        except LedgerUnavailable as error:
            last = str(error)
            return None
        last = f"held={held} active={active} invalid_lanes={errors}"
        return (settled, errors) if not held and not active else None

    try:
        return until(drained, seconds=20)
    except AssertionError as error:
        raise AssertionError(f"ledger failed to drain in 20s ({last})") from error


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


def check_local_ledger(cfg, card):
    """Verify a fresh local JVM with a separate table, process and receipt journal."""
    from concurrent.futures import ThreadPoolExecutor
    from scale import DEADLINE_MS, request

    started = time.monotonic()
    probe = Lab(fairness=True, provider_timeout=1200, routing=cfg)
    probe.env.pop("METRICS_LISTEN", None)
    probe.env["FRONTIER_SHARDS"] = "2"
    probe.logs = probe.dir
    slots = [tenant for tenant, c in cfg["tenants"].items() for _ in range(c["weight"])]
    samples = []
    client_timeout = DEADLINE_MS / 1000

    def check_one(i):
        before = time.monotonic()
        code, body = request(probe.gateway, "/v1/inference", probe.tokens[slots[i % len(slots)]],
                             {"prompt": "delay-40 ".ljust(32, "x"), "max_tokens": 16},
                             f"ready-{i}", timeout=client_timeout)
        ms = (time.monotonic()-before)*1000
        if code != 200 or body.get("state") != "completed" or ms > DEADLINE_MS:
            raise RuntimeError(f"local readiness failed on call {i}, HTTP {code}, {ms:.0f} ms")
        return round(ms, 1)

    with probe, ThreadPoolExecutor(max_workers=len(slots)) as pool:
        # Exercise every weighted slot at each level, ending at full concurrency.
        # Stage sizes are fixed. No retries, no customer load, no extra deadline.
        waves = []
        for width in (1, 2, 4, 8, len(slots)):
            start = len(samples)
            for i in range(start, start + len(slots), width):
                samples.extend(pool.map(check_one, range(i, i+width)))
            waves.append(dict(width=width, calls=len(slots), max_ms=max(samples[start:])))
        settled, errors = wait_for_drain(probe, cfg)
        receipts = probe.sent()
        expected = read_receipts(probe.journal, receipts, card, cfg["tenants"])
        if errors or len(receipts) != len(samples) or billing_gap(expected, settled):
            raise RuntimeError("local readiness billing mismatch")
    summary = dict(seconds=round(time.monotonic()-started, 3), waves=waves,
                   receipts=len(receipts), units=sum(settled.values()), gap_units=0)
    print(json.dumps({"readiness": summary}), flush=True)
    return summary


def run(n, rounds, *, db_port=18000, binary=None, ready=None, record=None, legacy_ledger=False,
        preflight=False):
    cfg = route(n, "weighted")
    os.environ.update(DYNAMODB_ENDPOINT=f"http://127.0.0.1:{db_port}", TOKIO_WORKER_THREADS="2",
                      METRICS_LISTEN="127.0.0.1:19100", ADAPTIVE_ADMISSION="1",
                      GATEWAY_BIN=str(binary or ROOT/"target/debug/rust-inference-gateway"))
    lab = Lab(fairness=True, provider_timeout=1200, routing=cfg)
    # Query two 24-entry pages per tick in the local lab. All processes
    # use the same fresh table and register the same shard count.
    lab.env["FRONTIER_SHARDS"] = "16" if legacy_ledger else "2"
    card = json.loads(Path(lab.env["PRICE_CARD"]).read_text())
    values = dict(healthy=0, held_units=0, tenants=n)
    stopped = Event()
    signal.signal(signal.SIGTERM, lambda *_: stopped.set())
    signal.signal(signal.SIGINT, lambda *_: stopped.set())
    sampling = Lock()
    with lab, exporter(values):
        if ready is not None:
            ready()
        readiness = check_local_ledger(cfg, card) if preflight else None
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

                with sampling:
                    settled, errors = wait_for_drain(lab, cfg)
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
    return readiness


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
    parser.add_argument("--native", action="store_true", help="Start a loopback-only JVM on the Mac")
    parser.add_argument("--preflight", action="store_true", help="Audit a separate synthetic ledger before offering traffic")
    args = parser.parse_args()
    if not 1 <= args.rounds <= 90:
        parser.error("use 1 to 90 rounds")
    with lab_lock():
        if args.native:
            from native_ledger import native_ledger
            with native_ledger() as (_, port):
                run(args.tenants, args.rounds, db_port=port, preflight=args.preflight)
        else:
            run(args.tenants, args.rounds, preflight=args.preflight)
