# Weighted elastic scheduling during multi-tenant bursts

[Open the burst comparison](../demo/evidence/tiers/comparison.html) · [Inspect the recorded results](../demo/evidence/tiers/summary.json) · [Review the Rust selector](../src/scheduler/weighted.rs)

## Results on the 8 GB Mac

With five tenants, weighted elastic scheduling delivered **36.3% more timely answers than strict isolation**. With ten tenants it delivered **37.1% more**. All 72 light Basic offers received verified answers under both protected policies. The shared control served 57 of those offers. This experiment measures the tradeoff between reserving access and maximizing total completions.

| Size | Policy | Timely / offered | Timely per second | Light Basic | Longest light silence | Light p95 | Access checks |
|---|---|---:|---:|---:|---:|---:|---|
| 5 | Shared | 328/600 | 13.67 | 20/24 | 2,971 ms | 569 ms | Fail |
| 5 | Strict | 193/600 | 8.04 | 24/24 | 1,292 ms | 654 ms | Pass |
| 5 | Weighted elastic | 263/600 | 10.96 | 24/24 | 1,277 ms | 645 ms | Pass |
| 10 | Shared | 712/1,200 | 29.67 | 37/48 | 3,249 ms | 744 ms | Fail |
| 10 | Strict | 380/1,200 | 15.83 | 48/48 | 1,284 ms | 663 ms | Pass |
| 10 | Weighted elastic | 521/1,200 | 21.71 | 48/48 | 1,322 ms | 650 ms | Pass |

The light p95 uses all timely responses from the designated one-request-per-second tenants at each size. Customer counts include high-volume Basic clients too. Shared's five-tenant p95 excludes four missed offers. Per-second numbers divide the two measured runs' timely count by 24 seconds.

| Tenants | Tier | Offered | Shared | Strict | Weighted elastic |
|---|---|---:|---:|---:|---:|
| 5 | Basic | 312 | 158 | 69 | 125 |
| 5 | Pro | 96 | 53 | 31 | 39 |
| 5 | Enterprise | 192 | 117 | 93 | 99 |
| 10 | Basic | 528 | 275 | 117 | 201 |
| 10 | Pro | 288 | 186 | 86 | 127 |
| 10 | Enterprise | 384 | 251 | 177 | 193 |

**What the totals hide.** Under seed 829 with ten tenants, Enterprise customer `t09` completed 14 of 48 offers under weighted elastic versus 17 under strict. It was the only tenant whose timely count declined from strict in a matched trial. An extra slot already on loan cannot be reclaimed until a job finishes. The traces establish the observed difference, but do not isolate a single cause for those three misses. The ten-tenant worst light silence also rose by 38 ms compared with strict. Use strict limits when instantly available tier capacity matters more than aggregate throughput.

The five-tenant workload ranged from 7 to 51 offers in a second. The ten-tenant workload ranged from 24 to 87. The weighted mode registered 153 and 323 starts above tier weight respectively, including warm-up. All runs respected the protected first-slot rule in weighted mode. Across the twelve trials, 2,878 provider receipts matched 92,096 settled units, including warm-up. The highest per-driver p95 scheduling lag was 15 ms. No trials were excluded.

Total shared throughput stayed higher. The weighted policy still had 337 and 679 queue timeouts for five and ten tenants respectively. These are two reproducible synthetic schedules per size on one host. They establish neither production throughput nor guaranteed tail latency for arbitrary arrivals.

## What a subscription buys

| Tier | Weight | Jobs in flight under full contention |
|---|---:|---:|
| Basic | 1 | 1 |
| Pro | 2 | 2 |
| Enterprise | 3 | 3 |

A tier controls concurrent execution. An Enterprise request can take longer than a Basic request, so completed requests per second need not follow the same ratio. These roles are assigned by the server's routing configuration. Clients cannot change their tier through the load generator.

Each group of five customers has three Basic, one Pro and one Enterprise subscription. The [five-tenant fixture](../fixtures/weighted-5.json) has eight shared workers. The [ten-tenant fixture](../fixtures/weighted-10.json) has sixteen. Compare policies **within** a pool size. These measurements cannot isolate the effect of doubling tenants because the worker budget doubles as well.

### Dispatch and reclaim

- **Shared** uses the existing weighted turns and permits up to eight active requests per tenant.
- **Strict** caps simultaneous work at the tenant's weight. Spare capacity can remain idle.
- **Weighted elastic** protects one first slot per tenant and permits a maximum of eight active requests per tenant in these profiles. The remaining three or six slots can move between queues. In this historical experiment the scheduler gave the next job to the eligible tenant with the smallest ratio of active workers to tier weight. The ready ring broke ties in FIFO order. The [current selector](balance.md) also compares recent service relative to tier weight when both candidates would borrow. A tenant below its weight outranks a tenant already at or above its weight.

The policy limits the sum of each tenant's active jobs beyond its first to the worker count minus the tenant count. As a result, an idle tenant can get a first worker even when every additional worker is on loan. The dispatcher compares integer cross-products and scans the tenant list and ready ring under the existing mutex. A selection takes linear time in tenant count and constant additional space. Expired entries are discarded before a real start. In the original experiment workers handled settlement inline. The current weighted scheduler can hand off a bounded number of writes after terminal evidence arrives. Borrowers yield at job boundaries, so a returning Enterprise tenant can wait to regain its second and third workers.

The [scheduler tests](../tests/scheduler.rs) block all jobs and check the exact 1/2/3 split with all tenants queued in either order. A second test fills the additional slots with Basic traffic, verifies each peer can start and releases just one borrowed worker. The waiting Enterprise job takes it even with expired and cancelled entries ahead of it. Invalid limits, incompatible pools, duplicate tenant IDs and insufficient queue headroom are rejected.

### Workload and verification

The local experiments used Rust 1.94.0 debug binaries on an Apple M1 with 8 GB of RAM. The gateway, networked provider stub and load generators used two Tokio runtime threads per process. Every trial used a new table in DynamoDB Local 3.1.0, with a 512 MiB container limit and 256 MiB Java heap. Each mode used the same executable, timing trace, tier weights, queue and rate limits, pricing, grants, 150 ms queue limit, adaptive admission, 1,200 ms provider timeout and 2,500 ms response deadline.

- Each size has two seeds, 317 and 829. They change burst timing and the identities of the busiest customers. Every five-tenant group contains a light Basic client, a sustained high-volume client and three intermittent clients. Light traffic offers one request per second with jitter. The high-volume client offers 12 per second on average, half distributed across the window and half clustered. Each intermittent client averages four requests per second, clustered in three to seven randomly placed windows lasting 220–850 ms. Windows can overlap. Seeded per-tenant prompt sequences exercise provider delays of 290, 370, 460 and 590 ms.
- The [driver](../src/bin/gateway-load.rs) schedules by offered ordinal regardless of earlier responses. Only the drivers get the future timeline. The gateway sees arrivals as they happen. The same trace is replayed for all three policies. Each trial includes two warm-up seconds and twelve measured seconds. The runner rotates policy order, then reverses the first order in the last comparison. It retains and repeats a complete set of three if any driver misses the 20 ms p95 scheduling-lag limit, up to three attempts.
- The [offline audit](../demo/replay_tiers.py) checks each scheduled offer and recomputes timely responses against canonical attempt IDs, provider delay receipts, settled per-tenant charges and the 32-unit price. It replays live worker starts and finishes to check tenant and pool caps, the protected first-slot rule and final drain. Starts above a weight include warm-up. Timely counts exclude it.
- Every tenant must receive an answer during each trial. Each light Basic tenant must also achieve at least 90% timely responses, at most one consecutive miss and no more than 2.5 seconds without a timely answer, including the edges of the measured interval. The weighted comparison requires those access checks, observed borrowing and more total timely answers than strict at each size. These are local regression thresholds. Silence also includes time between offers. A customer can still time out on its own backlog.

## Reproduce

Use Python 3 for offline checks.

```sh
python3 demo/replay_tiers.py demo/evidence/tiers
python3 demo/tiers_report.py demo/evidence/tiers > /tmp/gateway-tiers.html
make test-scheduler-evidence
```

For a live repeat, use the pinned Rust toolchain, Docker, Python 3, curl and OpenSSL.

```sh
CARGO_BUILD_JOBS=1 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 make test-tiers
```

The runner writes a new timestamped folder under `evidence/`. Override it with `TIERS_OUT`. It stops its disposable database on exit. If you supply a loopback `DYNAMODB_ENDPOINT`, that instance retains its trial tables.

For a fresh local gateway, set `ROUTING_FILE` to a weighted fixture. The profiles contain demo budgets and grants. Preserve the appropriate lane generations, limits and budgets when adapting any live routing file. With `elastic_borrowing` enabled, three or more distinct shared tenants use the weighted policy. It requires no reserved workers, one worker per unit of weight, at least one additional slot beyond the tenant count, active limits at least as high as weights, and room for all tenant queues. The original two-tenant forecasting mode and non-elastic defaults are unchanged.
