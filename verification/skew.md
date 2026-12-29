# Protecting a smaller tenant during 10× traffic and provider spikes

[Per-request scorecard](../demo/evidence/skew/comparison.html) · [Audited measurements](../demo/evidence/skew/summary.json) · [Opt-in routing profile](../fixtures/two-tenant-isolation.json)

## Results on the 8 GB Mac

The smaller tenant received **17 of 72 timely answers (23.6%) with shared capacity and 72 of 72 (100%) with protection**. Both spike controls went silent for the full 12 seconds. In the protected tests, the longest stretch without a small-tenant answer was 1.561 seconds. The measured window includes idle time between offers.

| Workload | Smaller tenant | Small timely, shared → protected | Longest silence, ms | Small p95, ms | Large timely, shared → protected |
|---|---|---:|---:|---:|---:|
| 20 vs 2 per second, mixed | B | 9/24 → 24/24 | 3,135 → 747 | 512 → 395 | 82 → 47 |
| 20 vs 2 per second, mixed | A | 8/24 → 24/24 | 3,479 → 715 | 542 → 396 | 93 → 46 |
| 10 vs 1 per second, spikes | B | 0/12 → 12/12 | 12,000 → 1,561 | — → 791 | 45 → 30 |
| 10 vs 1 per second, spikes | A | 0/12 → 12/12 | 12,000 → 1,559 | — → 799 | 42 → 25 |

Each column with arrows compares the shared and protected runs. Latency p95 covers timely answers only. A dash indicates no timely answers. All 55 misses for the smaller tenant were queue timeouts. The longest run of misses dropped from twelve to zero. In both modes the busy tenant continued receiving answers with no measured silence over 828 ms.

**Cost of isolation.** The larger tenant fell from 262/720 to 148/720. With 792 offers per mode, the total fell from 279 to 220, a 21.1% reduction. Across both tenants, queue timeouts rose from 505 to 572 and early refusals fell from eight to zero. Strict isolation recovered 55 small-tenant answers while giving up 114 large-tenant answers. Use the profile where protecting a smaller customer's access is worth the lost throughput.

Across all eight trials including warm-up, the ledger matched 591 provider receipts and 18,912 settled units. Measured delay p95 ranged from 322.3 to 322.6 ms in mixed runs and 720.6 to 722.4 ms in spike runs. The largest driver p95 was 7 ms. No trials were discarded. The comparison covers one run per direction and profile on a local synthetic workload.

## Why a weighted queue can still starve a customer

A worker cannot interrupt a provider call to start a new request. With two shared workers, the busy tenant can have two calls in flight when its peer arrives. If both need more than another 150 ms, the peer times out before a worker can give it a turn. Adaptive admission already lets an underrepresented customer enter the queue. It cannot free an occupied worker.

The protected profile uses the scheduler's existing `max_active` limit of one **for both tenants**. It applies this limit when dispatching under the scheduler mutex. A single tenant can fill only 48 of 64 shared queue entries. This preserves a worker and queue space for an arriving peer even when all 48 slots in the busy tenant's queue are occupied. The [regression](../tests/scheduler.rs) holds the dispatches open, fills the queue, submits a peer request and only then releases the busy jobs. The peer times out with unrestricted concurrency and succeeds with the cap. The test swaps the two roles.

The protection is opt-in. The paired test loads `fixtures/two-tenant-isolation.json` for the protected run. The shared control uses the same routing with both active limits set to eight, above the two-worker pool size. Existing service defaults are unchanged. For a fresh local two-tenant deployment, use the fixture as the gateway's `ROUTING_FILE` and provision the corresponding grants. The fixture includes demo funding. Preserve the correct grants, lane generations and budgets when adapting limits to an existing deployment.

This allocation covers one replica with two tenants, two workers and the specified queue limits. More tenants need a new capacity plan. A slow call by the smaller tenant itself can delay its own next request. Shared CPU, database contention, rate limits, budget exhaustion, outages and provider timeouts remain possible. A spare worker may sit idle while the larger tenant waits.

## Measurement and pass criteria

- Apple M1 with 8 GB RAM, Rust 1.94.0 debug binaries, a networked local provider stub and DynamoDB Local 3.1.0 in a 512 MiB container with a 256 MiB Java heap. Each trial used a new table. Tokio used two runtime threads per process.
- One gateway, two shared workers, equal weights, adaptive admission on, 150 ms queue limit, 1,200 ms provider timeout and 2,500 ms client deadline in both modes. Each trial had two warm-up seconds and twelve measured seconds. The load generator scheduled offers independently of earlier responses. Odd pairs ran shared first. Even pairs ran protected first.
- Both tenants cycle the same scripted stub delays by **offered request ordinal**, including warm-up. The mixed profile runs at 20 vs 2 requests/s, with delays of 40, 110, 320 and 200 ms. The larger tenant leads by 37 ms. The spike profile runs at 10 vs 1 request/s, with 60, 600, 720 and 120 ms and a 55 ms lead. Each profile reverses the tenant identities. Different offers can reach the provider under each policy.
- A timely answer requires HTTP 200 by the deadline, a canonical attempt, a distinct physical invocation and a verified 32-unit charge. The audit also matches stub tenant, requested delay and observed sleep time for every invocation including warm-up. It checks each tenant's driver p95 lag against 20 ms. The runner retains failed timing attempts separately and repeats the entire affected pair up to three total attempts.
- The experiment checks each protected run separately. The smaller tenant needs at least 90% timely answers, no consecutive misses and at most 2.5 offer intervals without a timely completion. That silence limit is 1,250 ms for mixed and 2,500 ms for spikes. It includes both edges of the measured window. The larger tenant must also complete work. These are local regression criteria. They do not establish a service guarantee.

## Run or verify

From the repository root, use Python 3 to recompute the report offline.

```sh
python3 demo/replay_skew.py demo/evidence/skew
python3 demo/skew_report.py demo/evidence/skew > /tmp/tenant-isolation.html
make test-scheduler-evidence
```

For a live repeat, install the pinned Rust toolchain, Docker, Python 3, curl and OpenSSL. Use a new output directory.

```sh
CARGO_BUILD_JOBS=1 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 make test-skew
cargo test --locked --test scheduler full_noisy_queue
```

The Make target uses a timestamped directory under `evidence/`. Override it with `SKEW_OUT`. It starts and stops its own disposable database unless `DYNAMODB_ENDPOINT` points to a loopback instance. A caller-managed database retains its test tables. A failed protected run exits nonzero and keeps the measurements. The stub's `delay-N` prompt prefix is available only in scripted sandbox mode, with N between 1 and 8,000 ms.
