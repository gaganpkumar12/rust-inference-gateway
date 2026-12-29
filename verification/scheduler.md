# Why 60 timely answers went to one tenant and 35 to the other

[Explore the matched trials](../demo/evidence/scheduler/comparison.html) · [Raw results](../demo/evidence/scheduler/summary.json) · [Archived workload](../demo/evidence/offsets-117/report.json)

Two equally configured customers were sharing two workers. The scheduler rotated tenants on every dequeue. It checked whether the caller was still waiting only after consuming that tenant's turn. A request that expired in line could therefore spend a turn without doing any useful work.

## What the original run shows

Each tenant offered 144 requests over 12 seconds. A got 60 timely responses and 84 queue timeouts. B got 35 timely responses and 109 queue timeouts. All 193 misses were queue timeouts. The first five seconds of offers accounted for the entire 25-answer gap, with 33 versus 8 successes. In the last seven seconds both got 27. The archive records client outcomes and provider receipts, but has no internal dequeue trace. It cannot identify the precise sequence of worker decisions in that historical run.

Each tenant submitted a request about every 83 ms. The queue allowed a 150 ms wait. The model stub alone needed 180 ms per answer, before accounting and network overhead. Two workers can finish at most about 11.1 such calls per second against 24 arrivals per second. While the workers were busy, a tenant could have an expired request at the front and a later, still valid one behind it.

## Reproducing the defect

The [controlled regression](../tests/scheduler.rs) occupies both workers and queues A1, B-expired, A2 and B1. After B-expired times out, two worker slots open. Both A and B have live requests.

| Scheduler | First two live starts | Reason |
|---|---|---|
| Original | A1, A2 | B's expired request rotated the queue past B1. |
| Fixed | A1, B1 | B keeps its turn when the expired head is removed. |

The original implementation also left a cancelled waiter occupying the last queue slot while the worker was busy. Both tests failed on the [original code](../demo/evidence/scheduler/baseline-tests.txt). The same public API tests now pass.

## Matched measurements

| Pair | Relative arrivals | Original A / B | Fixed A / B | Gap | Worst silence (ms) | p95 (ms) |
|---|---|---|---|---|---|---|
| 1 | A leads by 12 ms | 55 / 26 | 46 / 46 | 29 → 0 | 3796 → 501 | 628 → 416 |
| 2 | B leads by 11 ms | 44 / 46 | 46 / 46 | 2 → 0 | 586 → 476 | 444 → 425 |
| 3 | A leads by 12 ms | 59 / 28 | 42 / 42 | 31 → 0 | 2673 → 607 | 550 → 513 |
| 4 | B leads by 11 ms | 13 / 62 | 47 / 47 | 49 → 0 | 5358 → 535 | 815 → 423 |
| 5 | Simultaneous | 42 / 46 | 39 / 39 | 4 → 0 | 764 → 818 | 465 → 790 |
| 6 | A leads by 55 ms | 35 / 50 | 46 / 46 | 15 → 0 | 3069 → 511 | 657 → 430 |

| Across six paired trials | Original | Fixed |
|---|---:|---:|
| Median gap | 22 | 0 |
| Largest gap | 49 | 0 |
| Longest silence in the steady window (ms) | 5358 | 818 |
| Median worst silence (ms) | 2871 | 523 |
| Timely answers per 1,728 offers | 506 | 532 |
| Queue timeouts | 1222 | 1196 |
| Other misses | 0 | 0 |
| Provider sends including warm-up | 577 | 622 |

The disadvantaged tenant reversed in pair 4. This fits a timing-dependent scheduling defect. The fixed version shared worker starts much more evenly. Throughput was lower in pairs 3 and 5. Under simultaneous arrivals in pair 5 the total fell from 88 to 78 and p95 rose from 465 to 790 ms. Aggregate throughput also depends on local database and host timing.

A success requires an HTTP 200 within 2,500 ms, one distinct canonical attempt, a provider receipt and the corresponding 32-unit charge. The gap is the absolute difference between the tenants' success counts in one trial. The worst silence is the longest interval without a timely completion for either tenant, including the edges of the steady window. The latency column reports the 95th percentile for timely responses. Each pair has 144 measured offers per tenant on each version.

We ran the debug binaries serially on an 8 GB Apple Silicon Mac with Rust 1.94.0, one local provider stub and a new in-memory DynamoDB Local 3.1.0 container limited to 512 MiB per trial. Each trial used two warm-up seconds and twelve measured seconds. Both versions had one cell, two shared workers, zero reserved workers, identical queue limits, equal weights and the same load-generator binary. The driver repeated each relative schedule against both versions. Odd pairs ran original first and even pairs ran fixed first. Operating system scheduling and storage latency can vary.

The original driver qualification limit was 20 ms p95 scheduling lag for each tenant. An initial trial while a build was competing for resources recorded 22 ms and 44 ms. It is [retained separately](../demo/evidence/scheduler/excluded/driver-lag/result.json) and excluded. The replacement met the threshold.

This experiment tests fairness under sustained equal demand. Results can differ with unequal traffic, unequal service costs, additional replicas and other host loads. Short local measurements do not establish a production service guarantee. The fix does not add worker capacity. With 1,196 of 1,728 offers still timing out, evaluate admission rate and capacity separately from fairness.

## Implementation and tradeoffs

- Dropping a waiting request unlinks its entry and releases queue capacity. A worker rechecks elapsed time and verifies that the start notification succeeds before counting an active job or spending a weighted turn.
- If a timer races a start, the caller closes the start channel and checks for an already delivered acknowledgement. Once started, the worker owns the operation through settlement even if the client disconnects.
- Queue accounting, selection and start acknowledgement share one mutex. Work runs and discarded futures are destroyed outside that lock. Already admitted rate-limit tokens stay spent.
- A normal live dequeue is constant time. Skipping stale entries costs one check per removed entry. Cancelling a waiting request scans its bounded tenant queue and, when it empties a ready tenant, scans the ready ring. The lab limits these to 48 waiting jobs per tenant and two tenants. Revisit that tradeoff for much larger pools.
- To inspect a fresh diagnostic run, set `LAB_RUST_LOG=warn,rust_inference_gateway::scheduler=debug` and set `LAB_LOG_DIR` to a private local directory. Scheduler events use local queue IDs and tenant indexes. Timed comparisons run without debug logging.

## Verification

[Local test log](../demo/evidence/scheduler/verification.txt) · Six scheduler tests passed, followed by 30 consecutive repetitions of the scheduler suite. Four accounting tests and twelve HTTP and storage acceptance tests also passed. The offline evidence suite runs as part of `make verify`. It rejects changed arrivals, worker counts and unexpected provider sends. All measured trials reconciled every successful response to a unique provider attempt and charge, including warm-up. The total number of provider receipts equals the total number of successful responses in every included trial.

## Recheck the results

From the repository root, use the following offline checks. The last two commands rebuild the JSON and interactive HTML to temporary files.

~~~sh
cargo test --locked --test scheduler
python3 -m unittest discover -s demo -p 'test_*.py'
python3 demo/replay_scheduler.py demo/evidence/scheduler > /tmp/scheduler-results.json
python3 demo/scheduler_report.py demo/evidence/scheduler > /tmp/scheduler-comparison.html
~~~

To repeat the live comparison from a checkout with the baseline commit available, use Docker Desktop and the pinned Rust toolchain. The old source is exported to a temporary directory. The runner uses a fresh loopback-only database per trial. Keep the host free of competing builds while measuring.

~~~bash
set -euo pipefail
tmp=$(mktemp -d)
git archive fc518fbbdf893317a166b497a6960794530a3be4 | tar -x -C "$tmp"
export CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0
CARGO_TARGET_DIR="$tmp/target" cargo build --locked --bins --manifest-path "$tmp/Cargo.toml"
CARGO_TARGET_DIR="$PWD/target" cargo build --locked --bins
cmp "$tmp/target/debug/gateway-load" target/debug/gateway-load || cp target/debug/gateway-load "$tmp/target/debug/gateway-load"
for pair in 1 2 3 4 5 6; do
  order=(before after)
  if (( pair % 2 == 0 )); then order=(after before); fi
  for variant in "${order[@]}"; do
    binary="$PWD/target/debug/rust-inference-gateway"
    if [[ "$variant" == before ]]; then binary="$tmp/target/debug/rust-inference-gateway"; fi
    GATEWAY_BIN="$binary" bash demo/run_scheduler_pair.sh "$tmp/results" "$pair" "$variant"
  done
done
python3 demo/replay_scheduler.py "$tmp/results"
~~~
