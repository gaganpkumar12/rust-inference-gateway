# What happened during the three start gaps?

[Interactive timeline and results](../demo/evidence/gaps/comparison.html) · [Trace replay](../demo/replay_gaps.py)

Both updated runs exceeded 21.48 timely responses/s. With all ten load generators meeting their timing limits in every burst, the second run delivered **22.15/s**, recorded **zero start gaps** and served **140/140 light offers**. The first updated run recorded one gap after the queue had emptied.

The [previous five bursts](../demo/evidence/stalls/desktop-ready/report.json) logged one Pro gap in burst three and two Basic gaps in burst five. The [offline replay](../demo/replay_gaps.py) matches those counts to three likely intervals. The original logs identify the tier only. The tenant and start times below are estimates.

| Burst | Tenant | Estimated starts, ms into burst | Expired offers between starts | Quiet time after last rejection | Next queue wait |
|---|---|---|---:|---:|---:|
| 3 | t03, Pro | 8,572 → 9,601 | 3 | 768 ms | 0.239 ms |
| 5 | t02, Basic | 4,391 → 5,398 | 2 | 644 ms | 0.235 ms |
| 5 | t02, Basic | 5,731 → 6,780 | 4 | 604 ms | 0.207 ms |

The [monitor](../src/scheduler/monitor.rs) bridges offers up to one second apart, including rejected requests. If another offer is already queued at a start, the interval begins at that start. Otherwise the first subsequent offer starts it. This explains why even the second row, where one rejected offer arrived just before a start, can count.

The [client traces](../demo/evidence/stalls/desktop-ready/requests.jsonl.gz) show earlier work in flight during short-lived waits. After those waits expired, each tenant went quiet for over 600 ms. The next offer itself could trigger the counter and still start almost immediately. All nine HTTP 429s are real rejections. A second of continuous queue deprivation would require work waiting the whole time with zero active workers. The separate queue monitor recorded none.

The replay estimates ingress from scheduled offset plus driver lag, adds the recorded queue time to estimate a start and uses the last client rejection time to estimate quiet time. Transport, authentication and clock rounding can affect attribution. For future bursts the gateway logs the numeric tenant index, active workers, interval duration and time since the queue emptied at the transition. The offline replay cross-checks those events against cumulative tier counters. No new Prometheus labels, customer identifiers or prompt data are needed.

## Where the time went

The historical [21.48/s run](../demo/evidence/dispatch/desktop-after/report.json) averaged 14.6 ms in admission, 6.0 ms in dispatch and 15.0 ms in settlement. During the 20.73/s run these grew to 28.6, 13.2 and 28.3 ms. Mean provider time stayed close at 455 and 450 ms. A worker stays occupied until settlement, so slower ledger calls directly delay turnover. A new control on the same Mac already reached 21.53/s. Host pressure varies between runs.

[Lane snapshots](../src/budget/store.rs) remove two redundant consistent reads on an uncontended warm path. A successful write can supply its updated balance and revision to one future conditional write. A cold call uses two reads and a warm call uses one, down from three. The request lookup still runs. The process keeps at most 1,024 single-use entries keyed by tenant and lane. No lock spans a database operation.

- Reservations still check the request, lane revision and both fences atomically. A stale snapshot cannot authorize a write. A provisional denial triggers a fresh read before rejecting.
- Settlement can only reuse its own acknowledged reservation revision on the first attempt. A conflicting write, a missing snapshot or an uncertain reservation takes the durable read path. Operator reads, explicit retries and reconciliation still read the ledger.
- The optimization depends on monotonically increasing lane revisions. Keep the store scoped to one table and restart processes when replacing that table. A heavily contended lane can trade a saved read for a conditional conflict. The [acceptance tests](../tests/acceptance.py) cover remote limit changes, remote releases, concurrent duplicate requests, settlement races and ambiguous writes.

## Measurements on the 8 GB Apple M1 Mac

Each trial ran five 700-offer bursts with seeds 317, 829, 317, 829 and 317, ten tenants, fixed 1:2:3 weights, 16 weighted elastic workers and the same scripted provider. Prometheus and Grafana stayed up. The queue cutoff was 150 ms, the provider timeout 1,200 ms and the scheduled client deadline 2,500 ms. Each burst used two seconds of warm-up and twelve seconds of measured offers. Throughput counts timely canonical answers to measured offers over 60 seconds per trial. Other counts and timely latency include warm-up. The separate 80-call startup check was excluded on both versions.

The archive is the previous staged run. The four fresh trials follow execution order, reversing the order of the binaries in the second pair. All four used the same driver and fresh in-memory DynamoDB Local containers with a 512 MiB limit, a 256 MiB heap and no CPU quota. The old executable matches the archived SHA-256. These are synthetic measurements on a shared machine.

| Trial | Timely/s | Timely/3,500 | HTTP 429 | p95 ms | Start gaps | Light/140 | Longest light silence, ms | Borrowed starts | Mean overhead, ms | Worst driver p95, ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| [archive](../demo/evidence/stalls/desktop-ready/report.json) | 20.73 | 1,497 | 2,003 | 813 | 3 | 140 | 1,511 | 761 | 79.84 | 6 |
| [before1](../demo/evidence/gaps/before1/report.json) | 21.53 | 1,553 | 1,947 | 784 | 3 | 140 | 1,717 | 800 | 51.02 | 82 |
| [after1](../demo/evidence/gaps/after1/report.json) | 21.87 | 1,584 | 1,916 | 768 | 1 | 140 | 1,469 | 804 | 33.52 | 22 |
| [after2](../demo/evidence/gaps/after2/report.json) | 22.15 | 1,590 | 1,910 | 769 | 0 | 140 | 1,314 | 823 | 35.33 | 7 |
| [before2](../demo/evidence/gaps/before2/report.json) | 20.77 | 1,514 | 1,986 | 828 | 3 | 139 | 1,657 | 756 | 63.46 | 19 |

Overhead is elapsed gateway time outside the queue and provider for charged requests. It includes ledger work. Start gaps use the original one-second threshold. Every run had zero unserved-queue episodes, missing replies, held balances after drain and tenant billing discrepancies. All worker traces passed the protected-slot, concurrency and drain checks.

### Per-tenant timely completions

The counts include warm-up. Basic tenants t01 and t06 are the light senders. For t03 and t08 the weight is two, and for t04 and t09 it is three. All others have weight one.

| Run | t00 | t01 | t02 | t03 | t04 | t05 | t06 | t07 | t08 | t09 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| archive | 196 | 70 | 95 | 128 | 276 | 68 | 70 | 82 | 213 | 299 |
| before1 | 215 | 70 | 101 | 134 | 272 | 68 | 70 | 95 | 214 | 314 |
| after1 | 216 | 70 | 96 | 137 | 288 | 73 | 70 | 97 | 222 | 315 |
| after2 | 216 | 70 | 99 | 136 | 281 | 75 | 70 | 94 | 225 | 324 |
| before2 | 204 | 70 | 102 | 129 | 269 | 68 | 69 | 93 | 216 | 294 |

### Interpreting the controls

- Across all 7,000 offers per version, steady throughput rose from **21.15 to 22.01/s** (+4.1%). The two updated runs served 3,174 calls including warm-up, compared with 3,067 for the controls. Pooled timely p95 went from 804 to 768 ms. Mean overhead fell from 57.16 to 34.43 ms.
- Timing mattered. In the first pair, the worst per-tenant p95 scheduling lag exceeded the [20 ms driver limit](../demo/scale.py) in control bursts 2 and 4 (25 and 82 ms) and updated burst 5 (22 ms). Removing those same three positions from **both** sides leaves seven paired bursts, or 84 measured seconds per version. The rates are 21.29 and **22.13/s** (+4.0%). Keeping only the fully calibrated second pair gives 20.77 and **22.15/s**.
- Both updated runs beat the 21.48/s historical result. The final one returned 1,590 timely successes and 1,910 explicit HTTP 429 responses. It recorded 823 borrowed starts and matched all 50,880 units. The [first updated trial](../demo/evidence/gaps/after1/report.json) recorded a single 1,026 ms gap for t02 in burst one. At detection it had zero active workers and its queue had been empty for 630 ms. The second recorded none. The signal can recur when the next offer follows an idle interval.
- Both updated trials matched or improved every tenant's count relative to the archive, including when warm-up is excluded. Against the two fresh controls combined, t02 fell from 203 to 195 completions across 560 offers (175 to 171 during the measured windows). All other tenants held steady or gained. Steady totals improved in every tier, from 1,022 to 1,047 Basic, 566 to 592 Pro and 950 to 1,002 Enterprise. The scheduler still protects a first slot for every tenant. Per-tenant completion counts vary with which requests get admitted and their service times.
- The [access checks](../demo/replay_gaps.py) require a timely answer per tenant per measured burst. Each light sender must complete at least 90% of measured offers with no consecutive misses and no more than 2.5 seconds of silence. Both updated runs passed all checks, serving all 280 light offers combined, including warm-up. No worker-count, weight, admission or deadline setting changed. Two trials per build cannot establish a universal speedup or a gap-free guarantee.

## Reproduce on an 8 GB Mac

Use a checkout containing commit `3c291cd`, Rust 1.94, Python 3.9+, Docker Desktop, curl and OpenSSL. Run from the root, keep the lid open and avoid other benchmark runs. The lab needs ports 19100 and 19101 free. The same load generator serves both binaries. The measurement probe uses a disposable database per trial. Startup verification has a separate table, process and receipt journal.

```sh
export CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0
mkdir -p .local
run=$(mktemp -d "$PWD/.local/gaps.XXXXXX")
mkdir "$run/base"
git archive 3c291cd | tar -x -C "$run/base"
cargo build --locked --manifest-path "$run/base/Cargo.toml" --target-dir "$run/base-target" --bins
old="$run/base-target/debug/rust-inference-gateway"
cargo build --locked --bins
docker compose -f observability/compose.yaml up -d prometheus grafana
for name in before1 after1 after2 before2; do
  case "$name" in
    before*) binary="$old" ;;
    after*) binary=target/debug/rust-inference-gateway ;;
  esac
  caffeinate -i python3 demo/dispatch_probe.py "$run/$name" --binary "$binary" --tuned --preflight
done
```

Replay the committed traces without Docker or Rust.

```sh
python3 demo/replay_gaps.py
python3 -m unittest discover -s demo -p test_gaps.py
make test-scheduler-evidence
```

For gateway integration tests use a disposable loopback DynamoDB Local endpoint. Keep existing in-memory databases running if they have data you need.

```sh
docker compose -f observability/compose.yaml up -d dynamodb
export DYNAMODB_ENDPOINT=http://127.0.0.1:18000 TOKIO_WORKER_THREADS=2
curl -sS --retry 40 --retry-all-errors --retry-delay 1 --max-time 3 "$DYNAMODB_ENDPOINT" >/dev/null
python3 tests/acceptance.py -v
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```
