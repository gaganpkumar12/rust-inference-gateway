"""Replay ten-tenant bursts against fresh, isolated DynamoDB Local instances."""

import argparse
from collections import Counter, defaultdict
from contextlib import contextmanager
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
from tempfile import TemporaryDirectory
from urllib.request import urlopen

from native_ledger import native_ledger
from replay_tiers import check_events
from observe import ROOT, lab_lock, run
from scale import DEADLINE_MS
from tiers import customers, route, SECONDS, WARMUP


def digest(*parts):
    h = hashlib.sha256()
    for part in parts:
        value = part.encode()
        h.update(len(value).to_bytes(8, "big"))
        h.update(value)
    return h.hexdigest()


def p95(values):
    return round(sorted(values)[math.ceil(0.95 * len(values)) - 1], 1) if values else None


@contextmanager
def database(tuned, boot_cpus=0):
    opts = "-Xmx256m -XX:ActiveProcessorCount=2"
    if tuned:
        opts += " -XX:TieredStopAtLevel=1 -XX:+UseSerialGC"
    db = subprocess.check_output(
        [
            "docker",
            "run",
            "-d",
            "--rm",
            "--memory=512m",
            *(["--cpus", str(boot_cpus)] if boot_cpus else []),
            "-e",
            "JAVA_TOOL_OPTIONS=" + opts,
            "-p",
            "127.0.0.1::8000",
            "amazon/dynamodb-local:3.1.0",
            "-jar",
            "DynamoDBLocal.jar",
            "-inMemory",
            "-sharedDb",
        ],
        text=True,
    ).strip()
    try:
        addr = subprocess.check_output(["docker", "port", db, "8000/tcp"], text=True).strip()
        subprocess.run(
            [
                "curl",
                "-s",
                "--retry",
                "60",
                "--retry-all-errors",
                "--retry-delay",
                "1",
                "--max-time",
                "2",
                "http://" + addr,
            ],
            stdout=subprocess.DEVNULL,
            check=True,
        )
        yield db, int(addr.rsplit(":", 1)[1])
    finally:
        subprocess.run(["docker", "stop", "-t", "1", db], stdout=subprocess.DEVNULL, check=True)


def counters(text, name):
    return {k: int(v) for k, v in re.findall(r"^gateway_" + name + r'\{tier="([a-z]+)"\} (\d+)$', text, re.M)}


def trace(path):
    results = defaultdict(dict)
    gaps = []
    for line in path.read_text().splitlines():
        if not line.startswith("{"):
            continue
        event = json.loads(line)
        fields = event["fields"]
        if event.get("target") == "start_gaps":
            gaps.append({key: fields[key] for key in ("index", "active", "gap_ms", "empty_ms")})
            continue
        request = fields.get("request_id") or next(
            (s["request_id"] for s in event.get("spans", []) if "request_id" in s), None
        )
        if request:
            results[request].update(
                {
                    k: v
                    for k, v in fields.items()
                    if k.endswith("_ms") or k in ("http_status", "attempt_id", "settled")
                }
            )
    return results, gaps


def summarize(bursts, samples):
    timing = defaultdict(list)
    tenants = defaultdict(Counter)
    outcomes = Counter()
    misses = Counter()
    for row in samples:
        tenant = tenants[row["tenant"]]
        tenant["offered"] += 1
        success = row["status"] == 200 and row["canonical"] and row["ms"] <= DEADLINE_MS
        tenant["timely"] += int(success)
        tenant["steady"] += int(success and row["steady"])
        outcomes[str(row["status"])] += 1
        if row["status"] == 0:
            misses[row["error"]] += 1
            tenant["missing"] += 1
            if row["charged"]:
                tenant["charged_missing"] += 1
        timing["driver_lag"].append(row["lag"])
        if success:
            timing["timely"].append(row["ms"])
        if "provider_ms" in row and "elapsed_ms" in row:
            for k in ("queue_ms", "provider_ms", "admission_ms", "elapsed_ms"):
                timing[k].append(row[k])
            timing["outside_queue_and_provider"].append(
                row["elapsed_ms"] - row["provider_ms"] - row["queue_ms"]
            )
    light = [k for k, v in customers(10, 317).items() if v["role"] == "light"]
    final = bursts[-1]
    return dict(
        timely=sum(t["timely"] for t in tenants.values()),
        steady_rps=round(sum(t["steady"] for t in tenants.values()) / (SECONDS * len(bursts)), 3),
        light_timely=sum(tenants[t]["timely"] for t in light),
        light_offered=len(light) * (SECONDS + WARMUP) * len(bursts),
        starvation=sum(final["starvation"].values()),
        borrowed=sum(final["loans"].values()),
        charged_missing=sum(t["charged_missing"] for t in tenants.values()),
        p95_ms={k: p95(v) for k, v in timing.items()},
        outcomes=outcomes,
        missing=misses,
        tenants=tenants,
    )


def measure(args):
    args.output.mkdir(parents=True, exist_ok=False)
    backend = native_ledger() if args.native else database(args.tuned, args.cpus if args.from_boot else 0)
    with TemporaryDirectory() as tmp, backend as (db, port):
        folder = Path(tmp)
        binary = folder / "rust-inference-gateway"
        shutil.copy2(args.binary, binary)
        driver = ROOT / "target/debug/gateway-load"
        (folder / "gateway-load").symlink_to(driver)
        os.environ.update(
            LAB_LOG_DIR=tmp,
            LAB_RUST_LOG="warn,rust_inference_gateway::http=debug,rust_inference_gateway::budget=debug,tiers=debug,start_gaps=debug",
        )
        bursts, samples = [], []

        def capture(lab, rows, values):
            text = urlopen("http://127.0.0.1:19100/metrics", timeout=5).read().decode()
            values.update(
                starvation=counters(text, "starvation_events_total"),
                loans=counters(text, "borrowed_starts_total"),
            )
            unserved = counters(text, "unserved_queue_events_total")
            if unserved:
                values["unserved"] = unserved
            if len(values["starvation"]) != 3 or values["gap_units"] or values["invalid_lanes"]:
                raise RuntimeError("missing metrics or billing mismatch")
            logs, gaps = trace(next(folder.glob("gateway-*.log")))
            # The file spans all bursts. Keep only newly observed events.
            previous = sum(len(b["gap_events"]) for b in bursts)
            values["gap_events"] = gaps[previous:]
            for tenant, offers in sorted(rows.items()):
                for r in sorted(offers, key=lambda o: o["ordinal"]):
                    key = f"live-{len(bursts)}-{tenant}-{r['ordinal']}"
                    request = digest("v1", tenant, key)
                    if r["request_id"] and r["request_id"] != request:
                        raise RuntimeError("idempotency mapping changed")
                    obs = logs.get(request, {})
                    attempt = obs.get("attempt_id")
                    receipt = bool(attempt and (lab.journal / f"{attempt}.json").exists())
                    canonical = receipt and r["attempt_id"] == attempt and bool(obs.get("settled"))
                    samples.append(
                        dict(
                            tenant=tenant,
                            ordinal=r["ordinal"],
                            burst=len(bursts),
                            status=r["status"],
                            error=r["error"],
                            ms=r["end_to_end_ms"],
                            lag=r["scheduling_lag_ms"],
                            steady=r["steady"],
                            charged=receipt and bool(obs.get("settled")),
                            canonical=canonical,
                            **{
                                k: round(v, 3)
                                for k, v in obs.items()
                                if k.endswith("_ms") or k == "http_status"
                            },
                        )
                    )
            bursts.append(values)

        def ready():
            # For the post-boot profile, apply the cap after schema creation.
            if args.cpus and not args.from_boot:
                subprocess.run(
                    ["docker", "update", "--cpus", str(args.cpus), db], check=True, stdout=subprocess.DEVNULL
                )

        readiness = run(
            10,
            args.rounds,
            db_port=port,
            binary=binary,
            ready=ready,
            record=capture,
            legacy_ledger=args.legacy_ledger,
            preflight=args.preflight,
        )
        if len(bursts) != args.rounds:
            raise RuntimeError("incomplete run")
        with gzip.open(args.output / "requests.jsonl.gz", "wt") as out:
            for sample in samples:
                print(json.dumps(sample, separators=(",", ":")), file=out)
        # Read the closed log once, outside the measured windows. Preserve only
        # the policy and worker transitions, never prompts or request headers.
        events = []
        for line in next(folder.glob("gateway-*.log")).read_text().splitlines():
            if line.startswith("{"):
                entry = json.loads(line)
                if entry.get("target") == "tiers":
                    events.append(entry["fields"])
        with gzip.open(args.output / "events.jsonl.gz", "wt") as out:
            for event in events:
                print(json.dumps(event, separators=(",", ":")), file=out)
        starts, loans, peak = check_events(events, route(10, "weighted"), "weighted")
        if sum(loans.values()) != sum(bursts[-1]["loans"].values()):
            raise RuntimeError("worker trace and borrowing counters disagree")
        report = dict(
            workers=dict(starts=sum(starts.values()), borrowed=sum(loans.values()), peak=peak),
            cpus=args.cpus,
            readiness=readiness,
            from_boot=args.from_boot,
            legacy_ledger=args.legacy_ledger,
            native=args.native,
            tuned=args.tuned or args.native,
            sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
            driver_sha256=hashlib.sha256(driver.read_bytes()).hexdigest(),
            bursts=bursts,
            summary=summarize(bursts, samples),
        )
        (args.output / "report.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
        print(report["summary"], flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--binary", type=Path, default=ROOT / "target/debug/rust-inference-gateway")
    parser.add_argument("--cpus", type=float, default=0)
    parser.add_argument(
        "--legacy-ledger", action="store_true", help="Reproduce the earlier 16-shard local settings"
    )
    parser.add_argument("--from-boot", action="store_true", help="Apply the CPU limit before table creation")
    parser.add_argument(
        "--native", action="store_true", help="Use the loopback-only Mac JVM instead of a Docker database"
    )
    parser.add_argument("--tuned", action="store_true")
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--preflight", action="store_true", help="Measure the staged ledger check separately")
    args = parser.parse_args()
    if not 1 <= args.rounds <= 20 or not 0 <= args.cpus <= 8:
        parser.error("use 1–20 bursts and 0–8 CPUs (0 uses the Docker default)")
    if args.native and (args.cpus or args.from_boot):
        parser.error("Docker CPU limits require the container backend")
    with lab_lock():
        measure(args)
