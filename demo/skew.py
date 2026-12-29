"""Replayable 10:1 paired experiment using a scripted loopback provider."""
import argparse
import json
import os
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from unittest.mock import patch

from fairness_audit import require
from scale import routing, trial
from scheduler_compare import digest

ROOT = Path(__file__).resolve().parents[1]
PROFILES = {
    "mixed": (2, [40, 110, 320, 200], 37),
    "spikes": (1, [60, 600, 720, 120], 55),
}
CASES = [("mixed", "a"), ("mixed", "b"), ("spikes", "a"), ("spikes", "b")]
SECONDS = 12


def workload(pair):
    profile, heavy = CASES[pair - 1]
    quiet = "b" if heavy == "a" else "a"
    rate, delays, offset = PROFILES[profile]
    return {
        "profile": profile, "heavy": heavy, "quiet": quiet,
        "rates": {heavy: 10 * rate, quiet: rate},
        "schedule": {"seed": 117, "launch_order": [heavy, quiet],
                     "offset_ms": {heavy: 0, quiet: offset}},
        "prefixes": {t: [f"delay-{ms} " for ms in delays] for t in ("a", "b")},
    }


def route(mode):
    cfg = routing(("a", "b"), 2)
    if mode == "elastic":
        for tenant in cfg["tenants"].values():
            tenant["max_active"] = 2
        cfg["elastic_borrowing"] = True
        fixture = json.loads((ROOT / "fixtures/two-tenant-elastic.json").read_text())
        require(fixture == cfg, "elastic fixture differs from expected worker limits")
        return fixture
    if mode == "protected":
        for tenant in cfg["tenants"].values():
            tenant["max_active"] = 1
        fixture = json.loads((ROOT / "fixtures/two-tenant-isolation.json").read_text())
        require(fixture == cfg, "isolation fixture differs from expected worker limits")
        return fixture
    require(mode == "shared", "unknown policy")
    return cfg


def measure(root, pair, mode, capture=False):
    plan = workload(pair)
    label = f"pair-{pair}"
    folder = root / label / mode
    folder.mkdir(parents=True)
    cfg = route(mode)
    binary = Path(os.environ["GATEWAY_BIN"])
    with TemporaryDirectory() as tmp:
        options = {"LAB_LOG_DIR": tmp, "LAB_RUST_LOG": "warn,capacity=debug"} if capture else {}
        with patch.dict(os.environ, options):
            record = trial(1, label, plan["rates"], SECONDS, folder, 2, plan["schedule"],
                           cell_route=cfg, prefixes=plan["prefixes"])
        if capture:
            log, = Path(tmp).glob("gateway-*.log")
            events = []
            for line in log.read_text().splitlines():
                if line.startswith("{"):
                    event = json.loads(line)
                    if event.get("target") == "capacity":
                        events.append(event["fields"])
            require(events and events[0]["message"] == "worker policy", "missing gateway policy trace")
            (folder / "capacity.json").write_text(json.dumps(events, indent=2) + "\n")
    record.update(mode=mode, plan=plan, routing=cfg, queue_timeout_ms=150,
                  provider_timeout_ms=1200, adaptive=True,
                  binary_sha256=digest(binary), driver_sha256=digest(binary.with_name("gateway-load")))
    (folder / "result.json").write_text(json.dumps(record, indent=2) + "\n")
    print(label, mode, plan["profile"], "small", plan["quiet"], record["per_tenant_qualified"],
          record["generator_p95_ms"], record["rejections_by_reason"], flush=True)
    return record["generator_calibrated"]


def run(root, elastic=False):
    require(re.fullmatch(r"http://127\.0\.0\.1:\d+", os.environ.get("DYNAMODB_ENDPOINT", "")),
            "set DYNAMODB_ENDPOINT to a disposable loopback database")
    os.environ.update(ADAPTIVE_ADMISSION="1", TOKIO_WORKER_THREADS="2", STUB_DELAY_MS="180",
                      GATEWAY_BIN=str(ROOT / "target/debug/rust-inference-gateway"))
    root.mkdir(parents=True)
    for pair in range(1, len(CASES)+1):
        order = ("shared", "protected") if pair % 2 else ("protected", "shared")
        if elastic:
            # Rotate the first three starts and reverse the first order on the fourth.
            modes = ("shared", "protected", "elastic")
            shift = pair - 1
            order = modes[shift:] + modes[:shift] if pair <= 3 else modes[::-1]
        for attempt in range(1, 4):
            calibrated = [measure(root, pair, mode, capture=elastic) for mode in order]
            if all(calibrated):
                break
            excluded = root / "excluded" / f"attempt-{attempt}"
            excluded.mkdir(parents=True, exist_ok=True)
            (root / f"pair-{pair}").rename(excluded / f"pair-{pair}")
            print("Excluded full comparison for driver lag", pair, attempt, flush=True)
        else:
            raise RuntimeError("driver failed calibration three times")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--elastic", action="store_true", help="compare all three policies")
    args = parser.parse_args()
    run(args.out, args.elastic)
