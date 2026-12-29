"""Matched live tier tests. Only the drivers receive the seeded schedules."""
import argparse
import json
import os
from pathlib import Path
import random
import re
from tempfile import TemporaryDirectory

from fairness_audit import require
from scale import routing, trial, WARMUP
from scheduler_compare import digest

ROOT = Path(__file__).resolve().parents[1]
MODES = ("shared", "strict", "weighted")
SEEDS = (317, 829)
CASES = [(n, seed) for n in (5, 10) for seed in SEEDS]
SECONDS = 12
TIERS = {"basic": 1, "pro": 2, "enterprise": 3}


def customers(n, seed):
    result = {}
    for i in range(n):
        group, slot = divmod(i, 5)
        hot = (0, 4, 3)[(SEEDS.index(seed) + group) % 3]
        tier = ("basic", "basic", "basic", "pro", "enterprise")[slot]
        role = "light" if slot == 1 else ("hot" if slot == hot else "bursty")
        result[f"t{i:02}"] = {"tier": tier, "role": role, "weight": TIERS[tier]}
    return result


def route(n, mode):
    require(mode in MODES, "unknown mode")
    tenants = customers(n, SEEDS[0])
    workers = sum(t["weight"] for t in tenants.values())
    cfg = routing(tenants, workers)
    cfg.update(shared_queue=n*24, elastic_borrowing=mode == "weighted")
    for t, slot in cfg["tenants"].items():
        w = tenants[t]["weight"]
        slot.update(weight=w, max_active=w if mode == "strict" else 8, queue_limit=24)
        for grant in slot["lanes"]:
            grant["slots"] = 8
    return cfg


def offsets(rng, role, rate, seconds):
    if role == "light":
        return [i*1000 + rng.randint(280, 430) for i in range(seconds)]
    duration = seconds * 1000
    count = rate*seconds
    # The high-volume sender maintains a jittered base and adds flash crowds.
    base = count // 2 if role == "hot" else 0
    times = {int((i + rng.random()) * duration / base) for i in range(base)}
    windows = []
    for _ in range(rng.randint(3, 7) if seconds > WARMUP else 2):
        width = rng.randint(220, 850)
        windows.append((rng.randrange(duration-width), width))
    while len(times) < count:
        start, width = rng.choice(windows)
        times.add(start + rng.randrange(width))
    return sorted(times)


def workload(n, seed):
    clients = customers(n, seed)
    rates, offers, prefixes = {}, {}, {}
    for i, (name, client) in enumerate(clients.items()):
        rng = random.Random(seed*100 + i)
        role = client["role"]
        rate = rates[name] = {"hot": 12, "bursty": 4, "light": 1}[role]
        offers[name] = offsets(rng, role, rate, WARMUP)
        offers[name] += [WARMUP*1000 + t for t in offsets(rng, role, rate, SECONDS)]
        prefixes[name] = [f"delay-{rng.choice((290, 370, 460, 590))} " for _ in range(32)]
    order = list(clients)
    random.Random(seed).shuffle(order)
    schedule = dict(seed=seed, launch_order=order, offset_ms=dict.fromkeys(order, 0), offers=offers)
    return clients, rates, prefixes, schedule


def measure(root, n, seed, mode):
    label = f"n{n}-s{seed}"
    folder = root / label / mode
    folder.mkdir(parents=True)
    cfg = route(n, mode)
    clients, rates, prefixes, schedule = workload(n, seed)
    binary = Path(os.environ["GATEWAY_BIN"])
    with TemporaryDirectory() as tmp:
        os.environ.update(LAB_LOG_DIR=tmp, LAB_RUST_LOG="warn,tiers=debug")
        result = trial(1, label, rates, SECONDS, folder, cfg["shared_workers"], schedule,
                       cell_route=cfg, prefixes=prefixes)
        log, = Path(tmp).glob("gateway-*.log")
        events = []
        for line in log.read_text().splitlines():
            if line.startswith("{"):
                entry = json.loads(line)
                if entry.get("target") == "tiers":
                    events.append(entry["fields"])
        require(events and events[0]["message"] == "policy", "missing scheduler trace")
        (folder / "events.jsonl").write_text("".join(json.dumps(e)+"\n" for e in events))
    result.update(mode=mode, clients=clients, routing=cfg, queue_timeout_ms=150, provider_timeout_ms=1200,
                  binary_sha256=digest(binary), driver_sha256=digest(binary.with_name("gateway-load")))
    (folder / "result.json").write_text(json.dumps(result, indent=2)+"\n")
    print(label, mode, result["qualified"], result["per_tenant_qualified"],
          "max driver p95", max(result["generator_p95_ms"].values()), result["status_counts"], flush=True)
    return result["generator_calibrated"]


def run(root):
    require(re.fullmatch(r"http://127\.0\.0\.1:\d+", os.environ.get("DYNAMODB_ENDPOINT", "")),
            "use disposable loopback DynamoDB Local")
    os.environ.update(GATEWAY_BIN=str(ROOT/"target/debug/rust-inference-gateway"),
                      ADAPTIVE_ADMISSION="1", TOKIO_WORKER_THREADS="2", STUB_DELAY_MS="180")
    root.mkdir(parents=True)
    for i, (n, seed) in enumerate(CASES):
        order = MODES[i:]+MODES[:i] if i < 3 else MODES[::-1]
        for attempt in range(1, 4):
            calibrated = [measure(root, n, seed, mode) for mode in order]
            if all(calibrated):
                break
            excluded = root / "excluded" / f"attempt-{attempt}"
            excluded.mkdir(parents=True, exist_ok=True)
            folder = root / f"n{n}-s{seed}"
            folder.rename(excluded / folder.name)
            print("Repeated full schedule for excessive driver lag", n, seed, attempt, flush=True)
        else:
            raise RuntimeError("load generator timing failed three times")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    run(parser.parse_args().out)
