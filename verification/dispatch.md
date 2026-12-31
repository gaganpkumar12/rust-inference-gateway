# When a gateway bills a call and the client sees nothing

A reproducible cause was slow ledger access while workers were occupied. A worker stays busy through reservation, dispatch, the provider call and settlement. During a stall, tenants can keep offering work and see no new start for a second. A request that already started can outlive the client's 2.5 s deadline. The provider can still finish, the ledger can charge the call and a replay can retrieve the result.

## What the original run shows

The [five recorded bursts](../demo/evidence/observability/ten-tenants.json) had 3,500 offers, 652 HTTP 200s, 2,792 HTTP 429s, 56 offers with no HTTP status and 708 provider receipts. The ledger matched all 22,656 units. The 55 episodes are **intervals of demand without a new start**, counted by tenant and then grouped by tier. They are not request counts. The two original totals cannot be joined by request ID.

| Burst | Episodes | No status | Calls | Mean provider ms | Approx. busy worker seconds per call |
|---|---:|---:|---:|---:|---:|
| 1 | 20 | 32 | 87 | 466 | 2.37 |
| 2 | 12 | 16 | 123 | 451 | 1.50 |
| 3 | 5 | 2 | 186 | 456 | 0.97 |
| 4 | 8 | 6 | 127 | 471 | 1.48 |
| 5 | 10 | 0 | 185 | 457 | 0.94 |

From the [one-second Prometheus samples](../demo/evidence/dispatch/historical.jsonl), take counter deltas through Unix seconds 1798537810, 1798537830, 1798537849, 1798537871 and 1798537891. Divide provider duration by calls. Approximate occupancy by summing active workers times one second and dividing by calls. This estimate includes workers that did no provider work. The provider average changed little while occupancy more than doubled between the fastest and slowest bursts.

## Reproducing the failure

[Original gateway controls](../demo/evidence/dispatch/diagnostic.json), two 700-offer bursts each. The first used the existing warm local database. The other two used fresh DynamoDB Local containers capped at 0.65 CPU from boot. In all three, the same Rust code handled traffic.

| Ledger | HTTP 200 | No status | Episodes | Light successes / 56 |
|---|---:|---:|---:|---:|
| Warm, uncapped | 591 | 0 | 1 | 56 |
| Cold, limited | 193 | 37 | 31 | 27 |
| Cold, limited, C1 and Serial GC | 460 | 4 | 3 | 51 |

The capped run reproduced the symptoms. All 37 missing responses reached the driver cutoff. Matching synthetic idempotency keys to server logs found 30 late HTTP 200s with settlement and seven late HTTP 202s. The 223 receipts match 193 timely plus 30 late successes. A pending response is not a success or proof that it is safe to send another call. Keep the original key and poll or replay it. In burst one, p95 server time outside queueing and provider invocation reached 5,175 ms. This residual includes ledger calls, retries, counting tokens and runtime scheduling. The JVM-only control suggests startup contention matters, but does not separately identify compilation, GC or host scheduling time.

## What changed

- On a fresh uncontended inference, [the store](../src/budget/store.rs) reuses the revisions acknowledged by reservation and dispatch for the next conditional write. It still reads the changing lane balance and keeps atomic gate, retired-card, quota and revision checks. A cancellation changes the revision and stops dispatch. Uncertain dispatch never authorizes a provider send.
- [The HTTP worker](../src/http.rs) can return the canonical result directly when its own settlement transaction committed that result. Conflicts or uncertain writes discard optimistic state and reload. A competing replica's result wins if already committed. Debug spans separate dispatch and settlement latency.
- [The load driver](../src/bin/gateway-load.rs) now distinguishes scheduling lag, capacity overflow, connection and send failures, header deadlines, body deadlines and invalid bodies. The original deadline still starts at the scheduled offer. An incomplete body cannot qualify as a timely canonical result.
- [The local dashboard lab](../observability/compose.yaml) uses C1 compilation and Serial GC for DynamoDB Local, retaining the two logical processors, 256 MiB heap and 512 MiB container limit. This does not configure managed DynamoDB.

## Matched desktop replay

Apple M1, 8 GiB, Docker Desktop, Rust 1.94 debug binaries. Both runs used a fresh uncapped local ledger, the same updated driver, two Tokio threads, 16 weighted elastic workers, ten tenants with weights 1, 2 and 3, adaptive admission, the reconciler and live metrics. Each burst has 2 s warm-up and 12 s measurement. Seeds were 317, 829, 317, 829, 317. Scripted provider delays were 290, 370, 460 or 590 ms. Queue, provider and client timeouts stayed at 150, 1,200 and 2,500 ms. The one-second starvation rule and protected first slots stayed unchanged.

| Measure | [Before](../demo/evidence/dispatch/desktop-before/report.json) | [After](../demo/evidence/dispatch/desktop-after/report.json) |
|---|---:|---:|
| Offers including warm-up | 3,500 | 3,500 |
| Timely confirmed HTTP 200 | 1,350 | 1,554 |
| Steady timely responses/s | 18.63 | 21.48 |
| HTTP 429 / HTTP 202 | 2,149 / 1 | 1,946 / 0 |
| Missing client responses | 0 | 0 |
| Start-gap episodes, Basic / Pro / Enterprise | 1 / 2 / 3 | 1 / 0 / 0 |
| Light tenants, timely / offered | 134 / 140 | 139 / 140 |
| Starts above weighted share | 686 | 777 |
| Timely client p95 | 1,054 ms | 777 ms |
| Server p95 outside queue and provider | 403.2 ms | 98.8 ms |
| Driver scheduling lag p95 | 2 ms | 2 ms |
| Physical receipts | 1,351 | 1,554 |
| Settled units | 43,232 | 49,728 |
| Unmatched units / holds after drain | 0 / 0 | 0 / 0 |

Every tenant improved on the same schedule. Timely counts in tenant order from t00 to t09 went from **185, 67, 89, 114, 232, 60, 67, 78, 180, 278** to **216, 69, 106, 134, 269, 68, 70, 94, 220, 308**. The light tenants were t01 and t06. Tier totals went from 546 to 623 Basic, 294 to 354 Pro and 510 to 577 Enterprise. These are empirical outcomes for this workload. The existing scheduler tests separately check weighted concurrency under saturation.

The remaining Basic episode occurred in burst three. The timing is consistent with t02. Two calls scheduled at 4,239 and 4,369 ms succeeded. Offers at 4,385 and 4,599 ms expired in the queue. The next offer arrived at 5,395 ms and waited only 3 ms. The [monitor](../src/scheduler/monitor.rs) bridges gaps of up to one second between offers, including rejected offers. This can count one episode even with work in progress and no single request waiting a second. Tier counters alone do not prove attribution. The light tenant's one rejection was in a different burst, while its prior call took 1,619 ms.

The desktop comparison measures the combined Rust and local JVM changes on a shared laptop. Host pressure varied. It is a paired observation, not a statistical guarantee. The historical run had much heavier contention and should not be used as the throughput baseline.

## Isolating the Rust change

The [latency probe](../demo/ledger_delay.py) alternates old and new replicas against the same stub, price card and database. Each receives one control request and three independent requests with a 240 ms delay on every GetItem. Reads issued in parallel overlap. The provider sleeps 460 ms. Each client uses a 2.5 s local HTTP timeout. A third replica replays each key after tracing completion. [Raw measurements](../demo/evidence/dispatch/delay.json) show eight unique sends, eight successful replays and 256 units settled without a remaining hold or active slot.

| Uncontended path | Before | After |
|---|---:|---:|
| Reads per call, verified at proxy | 12 | 6 |
| Control client ms | 555.6 | 531.0 |
| Missed responses with delay | 3 / 3 | 0 / 3 |
| Median server ms with delay | 2,817.3 | 1,534.8 |
| Delayed client ms | Deadline on all three | 1,511.8–1,559.7 |

This is a targeted fault injection. It proves a mechanism that can strand replies. The original 56 missing responses had no individual error reasons, so the exact breakdown remains unknown.

## Repeat under a constrained ledger

For this pair both databases started without a cap. The harness applied 0.65 CPU to each database after initialization, before the reconciler and driver started. The updated version ran first. The same two bursts offered 1,400 requests per version. This is a stress case, separate from the desktop and capped-from-boot controls.

| Measure | [Before](../demo/evidence/dispatch/pressure-before/report.json) | [After](../demo/evidence/dispatch/pressure-after/report.json) |
|---|---:|---:|
| Start-gap episodes | 15 | 1 |
| Missing responses | 14 | 0 |
| Timely successes / HTTP 429 | 345 / 1,041 | 615 / 785 |
| Steady timely responses/s | 12.50 | 21.79 |
| Light successes / 56 | 40 | 56 |
| Timely client p95 | 2,063 ms | 790 ms |
| Provider p95 | 607.5 ms | 606.2 ms |
| Server p95 outside queue and provider | 1,902.9 ms | 111.9 ms |
| Receipts / units settled | 359 / 11,488 | 615 / 19,680 |
| Unmatched units / holds after drain | 0 / 0 | 0 / 0 |

All 14 missing responses in the baseline hit the deadline waiting for headers. Each matched a server HTTP 200 and a settled receipt. Every tenant gained timely completions, including when excluding warm-up. The one remaining Basic episode occurred during the first burst. A busy Basic sender, t00, had an estimated 1.12 s gap between starts during startup. The scheduler does not preempt a running provider call. This is a remaining limit on continuous progress under load.

Two earlier attempts on the updated stack failed under heavier host pressure. One hit the database SDK's 2 s attempt timeout in initialization with the cap applied from boot. Another with the cap applied after initialization failed a lane sample and the 20 s drain check. Neither produced a complete comparable result. No timeouts or accounting checks were relaxed for the repeat. These failures limit the claim to the completed runs. A stalled ledger can still delay clients and leave in-flight funds held until reconciliation.

## Reproduce on Docker Desktop for Mac

Use a checkout containing the baseline commit, Rust from the toolchain file, Python 3.9+, curl, OpenSSL and Docker Desktop. Stop the native traffic driver before starting the comparison. Leave Grafana and Prometheus running for equivalent scrape load. Each replay starts a disposable, loopback-only ledger. No paid model or AWS credentials are needed.

```sh
export CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0
mkdir -p .local
run=$(mktemp -d "$PWD/.local/dispatch.XXXXXX")
mkdir "$run/base"
git archive 018b3ef | tar -x -C "$run/base"
cargo build --locked --manifest-path "$run/base/Cargo.toml" --target-dir "$run/target" --bins
old="$run/target/debug/rust-inference-gateway"
cargo build --locked --bins
python3 demo/dispatch_probe.py "$run/desktop-before" --binary "$old"
python3 demo/dispatch_probe.py "$run/desktop-after" --tuned
python3 demo/dispatch_probe.py "$run/pressure-after" --rounds 2 --cpus 0.65 --tuned
python3 demo/dispatch_probe.py "$run/pressure-before" --rounds 2 --cpus 0.65 --binary "$old"
```

For the read-delay probe and acceptance suite, use a disposable local endpoint. The lab creates fresh tables. The commands below use the running observability database. Starting a new Compose configuration can recreate an existing in-memory database, so finish any active experiment first.

```sh
docker compose -f observability/compose.yaml up -d dynamodb
export DYNAMODB_ENDPOINT=http://127.0.0.1:18000 TOKIO_WORKER_THREADS=2
curl --retry 40 --retry-all-errors --retry-delay 1 --max-time 3 -s "$DYNAMODB_ENDPOINT" >/dev/null
python3 demo/ledger_delay.py "$old"
python3 tests/acceptance.py -v
cargo test --locked
make test-scheduler-evidence
```

Each completed dispatch probe stores a report with binary hashes, cumulative per-tier counters and per-burst drain checks, plus compressed JSON lines with one sanitized observation per offer. Recompute the archived reports without Docker using `python3 -m unittest discover -s demo -p test_dispatch_probe.py`. Admission and settlement timings come from debug events. The harness requires a matching provider receipt, acknowledged settlement trace, matching attempt and HTTP 200 by the scheduled deadline for a timely success. The steady rate excludes the first two seconds of each burst. The receipt audit also checks per-tenant totals and rejects duplicate sends. Historical identifiers, prompts and credentials are not required.
