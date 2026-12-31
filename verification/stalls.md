# Start gaps, startup timeouts and stuck reservations

The earlier [dispatch investigation](dispatch.md) ended with one Basic start gap per profile and two incomplete stress runs. This follow-up uses the previous gateway at `322f71c` as the control. The original failures left a startup timeout and a drain timeout but no DynamoDB request IDs or attempt histories. The injected faults below reproduce concrete failure paths. They cannot identify the original failed transaction retrospectively.

## What one episode meant

The original `gateway_starvation_events_total` counter still increments after one second of demand without a new start. Successive offers up to a second apart count, including rejections. A tenant can be receiving service throughout that interval.

- In desktop burst three, Basic t02 had two successful requests scheduled at 4,239 and 4,369 ms. Offers at 4,385 and 4,599 ms expired. The next offer arrived at 5,395 ms and waited about 3 ms. That sequence can trigger the original counter. The new cold Docker run reproduced that pattern. Its two rejections took 154 and 156 ms while earlier calls were active. At the next offer the queue wait was 2.5 ms. A replay in [monitor.rs](../src/scheduler/monitor.rs) checks both the gap and the absence of continuous deprivation.
- In capped burst one, t00 had three starts in the first 160 ms. Two took about 1.2 seconds. Demand continued until the next start around 1,276 ms. This was slow turnover with calls in flight. The original tier counters do not uniquely identify a tenant, so both attributions are reconstructions.
- The second Grafana line, `gateway_unserved_queue_events_total`, counts a full second with a nonempty queue and **zero** active workers for that tenant. It checks transitions at enqueue, expiration, cancellation, start and finish, plus scrapes. Emptying the queue or getting a worker ends an interval. Repeated 150 ms queue expiries may leave gaps between offers. A zero here cannot establish that every tenant received every requested start. Read it with the original counter, timely completions and HTTP 429s.

## Failure injection

[Probe](../demo/stall_probe.py) · [Before](../demo/evidence/stalls/faults-before.json) · [Initial fix](../demo/evidence/stalls/faults-after.json) · [Final confirmation](../demo/evidence/stalls/faults-confirmed.json)

| Injected fault | Control | Final build |
|---|---|---|
| Two lost table creation replies | Exited after two attempts in 6.42 s | Ready on attempt three in 6.14 s |
| Dispatch failed before commit, sweeper offline | HTTP 202, 34 units and one slot held after 20.01 s | HTTP 502 in 724 ms, clean drain check in 20 ms |
| Provider sends and settled units in that dispatch | 0 and 0 | 0 and 0 |

**Initialization.** The local proxy withholds two CreateTable responses after DynamoDB sees the operation. The old CLI exits on the SDK timeout. The new CLI retries local initialization for typed CreateTable and GetItem timeouts or uncertain schema, price card or lane writes, up to three passes with bounded backoff. An existing table is accepted, schema and price card registrations are checked and existing lanes are skipped. Both lane reads must succeed for the probe to declare readiness. A second test drops two frontier registration writes before commit and verifies recovery followed by rejection of a different shard count. Invalid configuration, mismatched schema and other failures still propagate. The SDK 2 s attempt and 6 s operation limits and the lab's 30 s startup limit are unchanged.

**Dispatch.** The proxy drops both dispatch attempts before commit. The original reservation expires on the same 20 s horizon as the drain check. With no sweeper available, its hold can survive the check. The probe deliberately isolates that foreground case on both binaries. The new worker tries conditional cancellation on a failed dispatch. Only a still-reserved attempt can release funds and its slot. A concurrent dispatch changes the revision, so the two writes cannot both win. Confirmed cancellation returns HTTP 502 with no charge. It does not count as a successful inference. If dispatch committed but the acknowledgement vanished, the existing quarantine and no-resend rules still apply. Provider timeouts and lost evidence may legitimately prevent a drain.

**Verification.** A temporary HTTP 503 during lane inspection discards the partial snapshot and retries a complete pass within the original polling window. Other HTTP errors fail immediately. The drain diagnostic reports the last observed holds, active slots or unavailable lane. A transient read cannot turn an incomplete audit into a healthy one.

## Load-test method

- 8 GiB Apple M1 Mac, Rust 1.94 debug builds, scripted provider, fresh in-memory DynamoDB Local 3.1.0 per trial, loopback HTTP. Ten tenants share 16 weighted elastic workers at 1:2:3 with protected first slots and adaptive admission. Queue, provider and scheduled client cutoffs are 150, 1,200 and 2,500 ms.
- Every burst schedules 700 offers using the original alternating seeds 317 and 829, with 2 s warm-up and 12 s measured. The throughput column excludes warm-up. Client counts and light-tenant totals include it. A timely success requires a confirmed canonical attempt by the deadline. HTTP 429, HTTP 202 and no response never qualify.
- The Docker profiles have the same 512 MiB memory limit, two JVM logical processors, 256 MiB heap, C1 compilation and Serial GC. The boot cap applies 0.65 CPU before startup. The workload cap applies the same limit after registration. Desktop has no extra CPU limit. Grafana and Prometheus were running. The host was shared, with substantial variation in swap and background work. These are observations, not a statistically isolated effect.
- The new local lab queries two reconciliation shards instead of sixteen every second. Each page can return 24 due items. This setting applies to fresh lab tables only. Production shard counts and existing tables are untouched. Stub token counting runs locally. Uncontended reads on that path fell from six to three. Both fences remain in reserve and dispatch transactions, and remote counts and explicit retries keep the preflight. A fresh request tries a conditional insert on the first pass. A conflict reloads the current request. A duplicate that lost the last slot checks for the winner before reporting a capacity error.
- An intermediate build limited each process to four concurrent ledger operations. The [desktop](../demo/evidence/stalls/desktop-pilot/report.json), [boot](../demo/evidence/stalls/boot-pilot/report.json) and [workload](../demo/evidence/stalls/pressure-pilot/report.json) runs delivered 12.87, 10.96 and 8.71 timely responses/s with 31, 18 and 20 start gaps. These runs regressed relative to the first controls, and the limit was removed. During the desktop trial mean settlement time rose from about 88 ms in burst one to 560 ms in burst five. The corresponding provider means were 453 and 467 ms. Background host pressure also varied. These measurements cannot isolate the semaphore's contribution.

### Staged startup for capped databases

Run `make observe TENANTS=10 ROUNDS=5 PREFLIGHT=1` to check the local database before sending the main workload. This flag is optional. A separate gateway, table, signing keys and receipt journal exercise the same JVM with 16 short synthetic calls at each concurrency of 1, 2, 4, 8 and 16. Any missed deadline, incorrect receipt count or billing mismatch stops the run. The calls cost 2,560 synthetic units per trial, excluded from all measured bursts. The staged checks took 11.55 seconds under the boot cap and 10.02 seconds under the post-registration cap. This extra startup time matters for a short-lived process.

The cold post-registration trial **regressed** from 14.25 to 12.88 timely responses/s and missed five replies. The staged version delivered 18.50/s and missed none. Its light senders completed all 56 offers. Under the boot cap, throughput rose from 13.83 to 16.17/s with the check. All light senders gained over their controls, but individual counts varied. Under the boot cap t04 lost two completions and t08 lost nine. With the cap applied after registration, t05 lost one. The boot-capped Pro total fell from 117 to 115. Basic and Enterprise gained, and all three tiers gained in the post-registration trial. No scheduling weights, protected allocations or time limits changed. These results do not guarantee identical service to every tenant under CPU pressure.

The desktop and cold capped pairs used the first recovery build. A subsequent startup-only change preserves write errors when schema registration is uncertain. The staged runs and native run use that build. Each report records the binary and driver hashes. A lid-close sleep interrupted a separate series. This included [a disrupted pressure run](../demo/evidence/stalls/pressure-interrupted/report.json) and a native drain failure with 160 units held across four slots. Neither is included in paired results. The machine was kept awake during the repeat. A separate startup failure exposed the lost schema error above.

### Desktop comparison

On the fresh Docker pair, timely throughput improved 57.0% and each of the ten tenants completed more calls. The p95 time spent outside the queue and provider on instrumented calls fell from 1,663 to 156 ms. Provider p95 was similar at 614 and 607 ms. The old run logged 36 charges without a client response. The new run logged none. Of the remaining offers, 1,998 received explicit HTTP 429s. These rejections are still real overload.

The earlier [fast desktop result](dispatch.md) was 21.48/s with 139 of 140 light calls and one gap. Against that historical high, the new cold Docker run was 3.2% slower and lost one light completion. The fresh control was considerably slower than the historical one. Host contention varied and these are separate trials. This comparison cannot establish a production throughput gain or prove an absence of regressions under all conditions.

The optional native JVM used a 192 MiB heap. It delivered 20.65/s, 138 of 140 light calls, one start gap and no missing responses. The [Grafana snapshot](../demo/evidence/stalls/grafana.json) records the first native drain. The live check evaluated all 19 panels and both exporters passed `promtool check metrics`. Native is a separate deployment option without a paired native control.

### Checking the protected slots

The final Docker trial used the staged startup check (8.52 s) and the final binary. It served 1,497 requests by their deadlines, including 140/140 light offers, and rejected 2,003 with HTTP 429. Every tenant completed more offers than in the fresh desktop control. Steady throughput was 20.73/s, up 56.5% against that control and 3.5% below the previous 21.48/s result. All 47,904 synthetic units reconciled.

The [archived worker events](../demo/evidence/stalls/desktop-ready/events.jsonl.gz) feed the existing [weighted scheduler replay](../demo/replay_tiers.py). At every start it checks the live policy, per-tenant concurrency, the 16-worker limit and the maximum of six concurrent second-or-later slots. It also checks unique starts, completions and drain. All 1,497 starts passed, with peak concurrency 16 and 761 starts above the tenant's weight. Earlier trials preserved only counters and request logs. The probe now saves this trace after the measured run.

The original counter recorded one Pro gap in burst three and two Basic gaps in burst five. The time series for t03 in burst three and t02 in burst five contain candidate gaps of about 1,029 and 1,049 ms. In each case the next successful offer had less than 1 ms of queue time. The tier totals alone cannot pin down every event. All tiers had zero continuous unserved-queue episodes. These checks do not establish a universal one-second start guarantee. In particular, a 150 ms queue limit allows repeated rejections without a continuously occupied queue.

## Results on this Mac

The original gap counter is unchanged. Unserved counts are available only on the new binary. Light is the combined number of timely completions for t01 and t06. The native run uses the same provider and offer schedule, a local JVM and no Docker CPU limit.

| Run | Timely / offered | Steady/s | Light | Start gaps | Unserved | No HTTP status | Timely p95 ms | Receipts | Billing gap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| [desktop-before](../demo/evidence/stalls/desktop-before/report.json) | 958 / 3500 | 13.25 | 107/140 | 28 | — | 36 | 1725 | 994 | 0 |
| [desktop-after](../demo/evidence/stalls/desktop-after/report.json) | 1502 / 3500 | 20.80 | 138/140 | 1 | 0 | 0 | 815 | 1502 | 0 |
| [desktop-ready](../demo/evidence/stalls/desktop-ready/report.json) | 1497 / 3500 | 20.73 | 140/140 | 3 | 0 | 0 | 813 | 1497 | 0 |
| [boot-before](../demo/evidence/stalls/boot-before/report.json) | 377 / 1400 | 13.83 | 41/56 | 13 | — | 19 | 1674 | 396 | 0 |
| [boot-after](../demo/evidence/stalls/boot-after/report.json) | 442 / 1400 | 15.58 | 50/56 | 9 | 0 | 2 | 1629 | 444 | 0 |
| [boot-ready](../demo/evidence/stalls/boot-ready/report.json) | 456 / 1400 | 16.17 | 50/56 | 8 | 0 | 0 | 1337 | 456 | 0 |
| [pressure-before](../demo/evidence/stalls/pressure-before/report.json) | 401 / 1400 | 14.25 | 49/56 | 9 | — | 1 | 1922 | 402 | 0 |
| [pressure-after](../demo/evidence/stalls/pressure-after/report.json) | 364 / 1400 | 12.88 | 46/56 | 14 | 0 | 5 | 1960 | 369 | 0 |
| [pressure-ready](../demo/evidence/stalls/pressure-ready/report.json) | 528 / 1400 | 18.50 | 56/56 | 1 | 0 | 0 | 1048 | 528 | 0 |
| [native-after](../demo/evidence/stalls/native-after/report.json) | 1479 / 3500 | 20.65 | 138/140 | 1 | 0 | 0 | 853 | 1479 | 0 |

### Timely completions by tenant

These counts include warm-up. Each paired row uses the same offers and roles per tenant. The two capped cases have fewer bursts than desktop. The subscription weights govern concurrency, so completion ratios also depend on arrivals and service time.

| Run | t00 | t01 | t02 | t03 | t04 | t05 | t06 | t07 | t08 | t09 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| desktop-before | 131 | 54 | 64 | 90 | 151 | 41 | 53 | 49 | 109 | 216 |
| desktop-after | 198 | 69 | 99 | 133 | 271 | 69 | 69 | 86 | 206 | 302 |
| desktop-ready | 196 | 70 | 95 | 128 | 276 | 68 | 70 | 82 | 213 | 299 |
| boot-before | 22 | 21 | 20 | 35 | 90 | 19 | 20 | 25 | 82 | 43 |
| boot-after | 41 | 25 | 25 | 40 | 99 | 18 | 25 | 25 | 77 | 67 |
| boot-ready | 47 | 27 | 30 | 42 | 88 | 22 | 23 | 29 | 73 | 75 |
| pressure-before | 37 | 25 | 20 | 36 | 88 | 21 | 24 | 24 | 67 | 59 |
| pressure-after | 32 | 23 | 22 | 30 | 80 | 15 | 23 | 21 | 64 | 54 |
| pressure-ready | 63 | 28 | 33 | 44 | 102 | 20 | 28 | 31 | 77 | 102 |
| native-after | 197 | 69 | 95 | 128 | 265 | 63 | 69 | 88 | 212 | 293 |

t00–t02 and t05–t07 are Basic. t03 and t08 are Pro. t04 and t09 are Enterprise. For the exact per-tenant offer counts, open a row’s report above.

## Reproduction

Use a checkout containing the baseline commit, Rust 1.94, Python 3.9+, OpenSSL, curl, Docker Desktop and Make. The native option additionally needs a JDK with javac (tested on JDK 21). All runs use the same load driver. Keep the Mac awake and the lid open for each trial. The probe binds loopback ports 19100 and 19101 and refuses to overlap another lab. Start Grafana and Prometheus for the same scrape workload.

```sh
export CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0
mkdir -p .local
run=$(mktemp -d "$PWD/.local/stalls.XXXXXX")
mkdir "$run/base"
git archive 322f71c | tar -x -C "$run/base"
cargo build --locked --manifest-path "$run/base/Cargo.toml" --target-dir "$run/target" --bins
old="$run/target/debug/rust-inference-gateway"
cargo build --locked --bins
docker compose -f observability/compose.yaml up -d prometheus grafana
python3 demo/dispatch_probe.py "$run/boot-before" --tuned --legacy-ledger --binary "$old" --cpus 0.65 --from-boot --rounds 2
python3 demo/dispatch_probe.py "$run/pressure-before" --tuned --legacy-ledger --binary "$old" --cpus 0.65 --rounds 2
python3 demo/dispatch_probe.py "$run/desktop-before" --tuned --legacy-ledger --binary "$old"
python3 demo/dispatch_probe.py "$run/boot-after" --tuned --cpus 0.65 --from-boot --rounds 2
python3 demo/dispatch_probe.py "$run/pressure-after" --tuned --cpus 0.65 --rounds 2
python3 demo/dispatch_probe.py "$run/desktop-after" --tuned
python3 demo/dispatch_probe.py "$run/boot-ready" --tuned --cpus 0.65 --from-boot --rounds 2 --preflight
python3 demo/dispatch_probe.py "$run/pressure-ready" --tuned --cpus 0.65 --rounds 2 --preflight
python3 demo/dispatch_probe.py "$run/native-after" --native
python3 demo/dispatch_probe.py "$run/desktop-ready" --tuned --preflight
```

For the fault tests, use a disposable database on loopback. Both binaries run against separate, newly generated tables. Avoid recreating an active in-memory database.

```sh
docker compose -f observability/compose.yaml up -d dynamodb
export DYNAMODB_ENDPOINT=http://127.0.0.1:18000 TOKIO_WORKER_THREADS=2
curl -s --retry 40 --retry-all-errors --retry-delay 1 --max-time 3 "$DYNAMODB_ENDPOINT" >/dev/null
python3 demo/stall_probe.py --binary "$old"
python3 demo/stall_probe.py
python3 tests/acceptance.py -v
cargo test --locked
make test-scheduler-evidence
```

Each profile contains a JSON report and gzipped observations indexed by burst, synthetic tenant and offer ordinal. Verify the committed data offline with `python3 -m unittest discover -s demo -p test_stalls.py`. The old and new hashes will vary with the build environment. Driver hashes must agree within a comparison. For a live view, run `make observe-check` in another terminal after a completed burst.
