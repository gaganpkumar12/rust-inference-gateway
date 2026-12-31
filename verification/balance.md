# What happened to Pro t08 and Enterprise t09?

The two repeat trials on the 8 GB M1 delivered **22.23 timely responses/s** with **233** successes for Basic t02, **462** for Pro t08 and **623** for Enterprise t09. The corresponding differences from the requested recovery targets were t02 +5, t08 +1, t09 +1. Across all four trials of this build, including the two initial runs during other local work, throughput was **20.43/s** with 14 billed replies missing their client deadline during those initial trials.

## Reconstructing the losses

The reported losses are from the [previous timing-valid comparison](turns.md). This compares the two original controls against after1 and repeat in that study. Both pairs used the same ten-tenant workload. A within-share start has fewer jobs active than the tenant's tier weight immediately before dispatch. All other starts use borrowed capacity.

| Tenant | Start type | Before recent history | With raw recent counts | Change |
|---|---|---:|---:|---:|
| t08 · Pro | Within share | 149 | 196 | +47 |
| | Borrowed | 312 | 229 | −83 |
| | **Total** | **461** | **425** | **−36** |
| t09 · Enterprise | Within share | 365 | 461 | +96 |
| | Borrowed | 257 | 129 | −128 |
| | **Total** | **622** | **590** | **−32** |
| t02 · Basic | Within share | 66 | 61 | −5 |
| | Borrowed | 136 | 167 | +31 |
| | **Total** | **202** | **228** | **+26** |

All three had identical offers across versions. The difference in successes corresponds to queue timeouts. Fewer simultaneous jobs can move later starts from the borrowed category to the within-share category. The net change in starts matters more than either category alone.

The 32-start history previously counted every start equally. This penalized a Pro or Enterprise tenant for using its included capacity. If Basic had three recent starts and Pro four, the old scheduler preferred Basic for the next spare worker, even if both were at their respective entitlements. The [Rust regression test](../tests/scheduler.rs) blocks workers, queues both borrowers and releases exactly one permit. It reproduced the earlier choice and now selects Pro.

The [trace replay](../demo/replay_balance.py) finds **74** decisions involving ready t08 and **160** involving ready t09 where the borrower had fewer starts but a higher recent count per unit of the new lending score, evaluated over the same old history. These are competing pairs at decision time. A queued peer can expire before dispatch, and changing a start also changes later availability. These figures cannot be converted directly into extra completions.

## How lending works

- One first worker stays protected per tenant. With 16 workers and ten tenants, at most six jobs can be running beyond those first slots.
- Before reaching the tier entitlement, the active-to-weight ratio still takes priority. The fully contended Basic, Pro and Enterprise concurrency split stays 1:2:3.
- If both contenders would borrow, compare recent starts divided by **(2 × tier weight + 1)**. The extra equal unit gives bursty tenants a chance to borrow. The scores in the example are 3/3 for Basic and 4/5 for Pro. The lower score wins. Equal scores use active-to-weight ratio, then FIFO. The denominators are only for choosing between loans. They do not create new workers.
- The window covers three worker rotations (48 real starts here), so a short burst has less influence on the next decision. Expired or cancelled jobs consume no turns. The bounded history rolls forward by starts, including across pauses. It uses O(workers + tenants) storage, amortized constant work per update and a linear scan of ready tenants per selection. No tenant IDs, traffic seeds or provider delays participate in ranking.

## Finishing the ledger write

A first pilot used a divisor of weight + 1 and kept the execution slot through settlement. Across two runs, t02 reached 233 and throughput reached 22.04/s. t08 reached 448 and t09 reached 610, leaving shortfalls of 13 and 12. The pilot recorded no gaps. The final design increases the influence of tier weight and overlaps the last write with the next execution.

The [settlement handoff](../src/scheduler/settlement.rs) allows a weighted execution worker to take a new request once the provider reports that execution has ended for the matching attempt without a contract violation. It transfers the original future, including its retry path, to a tracked Tokio task. No additional provider workers are allocated. For the tested 16-worker configuration, **up to four additional settlement futures** can run concurrently. The worker count now measures the execution portion of the call. The end-to-end in-flight count can exceed 16. This distinction matters for comparisons.

- A timeout, mismatch or missing completion signal keeps settlement on the worker. If all four handoffs are occupied, the next worker finishes inline. The maximum is the worker count divided by four, rounded up.
- The durable ledger still holds the slot and budget until evidence is applied. A terminal signal by itself cannot release the ledger hold or emit a successful client response.
- The detached future survives client cancellation. The shutdown count includes it before the original worker can decrement its count. Tests block the write, disconnect a caller, exercise the saturated handoff limit, and verify drain behavior. The existing process shutdown deadline still applies.

The updated binary also requests DynamoDB capacity breakdowns only if trace logging is enabled. This avoids returning unused metadata. The read consistency, idempotency lookup, transaction conditions, model fences, cancellation and settlement checks stay in place. The benchmark measures the combined changes. It cannot isolate the throughput effect of each change separately.

## Measurement protocol

The 8 GB M1 Mac ran two controls using the exact previous gateway binary followed by two pilot trials, two stressed final-build trials and two repeats. Each trial used a fresh in-memory DynamoDB Local container (512 MiB cap, 256 MiB heap), Docker Desktop, Prometheus, Grafana and the same load driver. Preflight uses a separate journal and table. Five 700-offer bursts alternate seeds 317 and 829, starting at 317. Each burst has two seconds of warm-up and 12 measured seconds. Tenant counts include warm-up. Throughput counts timely steady responses over 60 seconds per trial. Deadlines remain 150 ms for the queue, 1,200 ms for the provider and 2,500 ms for the client.

The benchmarks are local scripted workloads. Host contention and the order of trials affect timing. A trial meets the existing load generator timing rule when each tenant's p95 scheduling lag stays at or below 20 ms in every burst. All trials are retained.

### Overload during the first final-build trial

[stress1](../demo/evidence/balance/stress1/report.json) ran during other local test processes. The driver lag check passed (worst tenant p95 of 19 ms). This was a real failure of the client response check. It remains in the all-runs result. The normal replay rejects it. A separate stress replay verifies worker decisions, late responses and billing without treating those responses as successes.

The gateway logged three late HTTP 200s, but the clients received no headers by 2,500 ms. All three attempts have a charge recorded and a terminal provider receipt. Each missed reply belongs to burst one.

| Tenant and offer ordinal | Queue, ms | Reservation, ms | Dispatch, ms | Provider, ms | Settlement, ms | Gateway total, ms |
|---|---:|---:|---:|---:|---:|---:|
| t05 #15 | 0 | 9 | 9 | 475 | 2,104 | 2,605 |
| t05 #23 | 108 | 1,771 | 164 | 605 | 99 | 2,803 |
| t09 #127 | 147 | 1,285 | 218 | 603 | 253 | 2,544 |

This run delivered **18.97/s**, with 11 raw start gaps and 137/140 timely light responses. There were no full-second episodes of a continuously queued tenant without an active worker. All 1,365 physical calls reconciled. The failure coincided with several concurrent local jobs and long ledger stalls. The evidence does not isolate a specific process or establish how the old gateway would behave under the same interference. The handoff can free an execution worker during settlement. It cannot guarantee a reply before the deadline when the ledger stalls.

[stress2](../demo/evidence/balance/stress2/report.json) was also affected by concurrent work. Its worst driver p95 was 24 ms, above the 20 ms limit. It served 1,351 calls, delivered 18.30/s, recorded seven gaps and missed 11 billed client responses. Six misses were t08, three t04, one t03 and one t06. Of the ledger and provider phases, reservation was the longest for six misses, dispatch for three and settlement for two. All 1,362 provider receipts reconciled.

**Together the two original final-build trials delivered 18.63/s** with 185 t02, 384 t08 and 529 t09 timely successes. They failed the client response checks. The following repeat pair used the same driver and gateway hashes after waiting for a lull in concurrent builds. These stress trials are reported alongside the repeats. There was no matched overloaded control. The repeats cannot establish performance under arbitrary desktop contention.

## Measured results

[Interactive comparison](../demo/evidence/balance/comparison.html) · [Raw evidence](../demo/evidence/balance)

| Trial | Req/s | t02 | t08 | t09 | Light | Gaps | p95 ms | Lag ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| [before1](../demo/evidence/balance/before1/report.json) | 21.40 | 115 | 208 | 282 | 140 | 1 | 786 | 14 |
| [before2](../demo/evidence/balance/before2/report.json) | 22.10 | 117 | 209 | 289 | 140 | 0 | 763 | 24 |
| [pilot1](../demo/evidence/balance/pilot1/report.json) | 22.03 | 116 | 221 | 304 | 140 | 0 | 765 | 18 |
| [pilot2](../demo/evidence/balance/pilot2/report.json) | 22.05 | 117 | 227 | 306 | 140 | 0 | 768 | 17 |
| [stress1](../demo/evidence/balance/stress1/report.json) | 18.97 | 89 | 204 | 260 | 137 | 11 | 1254 | 19 |
| [stress2](../demo/evidence/balance/stress2/report.json) | 18.30 | 96 | 180 | 269 | 133 | 7 | 1401 | 24 |
| [after1](../demo/evidence/balance/after1/report.json) | 22.20 | 116 | 229 | 315 | 140 | 0 | 766 | 46 |
| [after2](../demo/evidence/balance/after2/report.json) | 22.27 | 117 | 233 | 308 | 140 | 0 | 771 | 7 |

The two fresh controls served 2,610 timely steady requests over 120 seconds (21.75/s). The updated pair served 2,668 over 120 seconds (22.23/s). The p95 column measures end-to-end latency for timely responses. Lag is the worst individual tenant p95 across all bursts.

### All tenants, including warm-up

| Tenant | Weight | Historical¹ | Fresh control | Updated | Δ fresh | Δ historical |
|---|---:|---:|---:|---:|---:|---:|
| t00 | 1 | 437 | 423 | 370 | -53 | -67 |
| t01 | 1 | 140 | 140 | 140 | +0 | +0 |
| t02 | 1 | 228 | 232 | 233 | +1 | +5 |
| t03 | 2 | 284 | 276 | 306 | +30 | +22 |
| t04 | 3 | 546 | 526 | 558 | +32 | +12 |
| t05 | 1 | 192 | 188 | 184 | -4 | -8 |
| t06 | 1 | 140 | 140 | 140 | +0 | +0 |
| t07 | 1 | 219 | 229 | 201 | -28 | -18 |
| t08 | 2 | 425 | 417 | 462 | +45 | +37 |
| t09 | 3 | 590 | 571 | 623 | +52 | +33 |

¹ Historical refers to the two previously timing-valid raw-count trials. The recovery goals are 228 for t02, 461 for t08 and 622 for t09. The latter two are from the earlier occupancy-only controls.

### Changes in the type of starts

| Tenant | Within before | Within after | Loans before | Loans after |
|---|---:|---:|---:|---:|
| t02 | 60 | 63 | 172 | 170 |
| t08 | 180 | 179 | 237 | 283 |
| t09 | 469 | 424 | 102 | 199 |

The fresh controls recorded a 24 ms driver p95 in burst three of before2. Before1 recorded a 1,009 ms t02 start gap with an empty queue for 643 ms. Both controls are included. The final repeats had 0 start gaps and served 280 of 280 light requests. No missing replies, continuously unserved queues, protected-capacity violations or billing discrepancies were observed in those repeats.

Some tenants lost completions relative to the fresh controls (t00 -53, t05 -4, t07 -28). In particular t00 is a heavy Basic sender on seed 317. The new rule reduces the spare service it can repeatedly claim when competing with higher tiers. The first-slot and weighted-share tests protect access. They cannot guarantee improved throughput to every sender. Two repeats on the same two seeds do not establish production service levels.

The original final-build pair and the repeat pair together served 418 t02, 846 t08 and 1152 t09 responses. These counts cover twice as many offers as the table. Across the four trials, there were 18 raw gaps and no continuous one-second intervals of a nonempty tenant queue without an active worker. All trial outcomes are included in the replay.

### Same-position timing comparison

The fresh baseline and repeat comparison above includes every burst. The 20 ms driver timing check also flags before2 burst 3, after1 burst 4. Excluding each flagged burst position on both sides leaves 96 measured seconds per build. The rates are 21.67 and 22.28/s. With warm-up included on those same positions, t02 went from 187 to 189, t08 went from 319 to 359, t09 went from 463 to 514. The matched subset contains fewer offers and should not be compared to the full-count targets.

## Reproduce on an 8 GB Mac

Use a checkout containing commit `6189054`, Rust 1.94, Python 3.9+, Docker Desktop, curl and OpenSSL. Run from the root, keep the lid open and avoid other benchmark runs. The lab needs ports 19100 and 19101 free. The same load generator serves both binaries. The measurement probe uses a disposable database per trial. Startup verification has a separate table, process and receipt journal.

```sh
export CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0
mkdir -p .local
run=$(mktemp -d "$PWD/.local/balance.XXXXXX")
mkdir "$run/base"
git archive 6189054 | tar -x -C "$run/base"
cargo build --locked --manifest-path "$run/base/Cargo.toml" --target-dir "$run/base-target" --bins
old="$run/base-target/debug/rust-inference-gateway"
cargo build --locked --bins
docker compose -f observability/compose.yaml up -d prometheus grafana
for name in before1 before2 after1 after2; do
  case "$name" in
    before*) binary="$old" ;;
    after*) binary=target/debug/rust-inference-gateway ;;
  esac
  caffeinate -i python3 demo/dispatch_probe.py "$run/$name" --binary "$binary" --tuned --preflight
done
python3 demo/replay_balance.py "$run"
```

A fresh run compares the original and final binaries. The replay uses the archived pilot for context. Replay all committed traces without Docker or Rust with the following commands.

```sh
python3 demo/replay_balance.py
python3 -m unittest discover -s demo -p test_balance.py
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
