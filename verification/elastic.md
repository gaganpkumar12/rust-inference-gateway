# Elastic worker borrowing under 10× demand

[Open the three-policy comparison](../demo/evidence/elastic/comparison.html) · [Inspect the measurements](../demo/evidence/elastic/summary.json) · [Read the scheduler policy](../src/scheduler/elastic.rs)

## Measured on the 8 GB Mac

**Elastic borrowing recovered 75% of the throughput lost under strict isolation** while serving all 72 small-tenant offers on time. Each policy received 792 measured requests. The controls ran again alongside elastic, so all comparisons use the same executable and relative arrival schedules.

| Across four schedules | Shared | Strict | Elastic |
|---|---:|---:|---:|
| Timely answers | 285 | 221 | 269 |
| Timely answers per second | 5.94 | 4.60 | 5.60 |
| Smaller tenant, out of 72 | 17 | 72 | 72 |
| Larger tenant, out of 720 | 268 | 149 | 197 |
| Smaller tenant's longest silence | 9,736 ms | 1,566 ms | 1,562 ms |
| Smaller tenant's most consecutive misses | 9 | 0 | 0 |
| Smaller tenant's timely p95 | 687 ms | 809 ms | 815 ms |
| Queue timeouts, both tenants | 505 | 571 | 523 |
| Early refusals, both tenants | 2 | 0 | 0 |
| All four fairness checks passed | No | Yes | Yes |

Shared completed 64 more requests than strict. Elastic completed 48 more than strict, recovering 48 / 64 of that gap and increasing timely throughput by 21.7% relative to strict. All 48 additional answers went to the larger tenant. Elastic still trailed shared by 16 answers, and 523 offers still expired. In these tests the only elastic misses were for the larger tenant.

| Smaller tenant and profile | Small timely, shared / strict / elastic | All timely, shared / strict / elastic | Loans including warm-up |
|---|---:|---:|---:|
| B, mixed | 5 / 24 / 24 | 94 / 65 / 92 | 36 |
| A, mixed | 8 / 24 / 24 | 98 / 73 / 85 | 38 |
| B, spikes | 3 / 12 / 12 | 47 / 41 / 46 | 18 |
| A, spikes | 1 / 12 / 12 | 46 / 42 / 46 | 18 |

The larger tenant borrowed in both directions. The trace counted 110 loans with warm-up. All 922 distinct provider sends across all modes including warm-up matched 29,504 charged units. The largest driver p95 was 3 ms. All twelve runs passed timing calibration on the first attempt.

**Interpretation.** The smaller tenant's pooled p95 rose 6 ms versus strict, and its longest silence in the last spike trial rose from 1,539 to 1,562 ms. The shared p95 covers only 17 successful answers, which makes comparisons with 72 successes misleading. The test uses periodic traffic, simulated provider delays and one trial per policy and schedule. The measurements show preserved completion counts and passing fairness checks under these conditions. Unpredictable returns, a different service-time distribution or multiple replicas can change the outcome. Choose strict isolation when an idle worker must remain available.

## How a loan works

The earlier [strict isolation experiment](skew.md) left a spare worker idle whenever the smaller tenant had no work. Elastic scheduling treats one worker as each tenant's first claim. A tenant may occupy the second worker only if its peer has no work waiting and the scheduler allows a loan. No extra executor, queue deadline or billing budget is added.

1. On a new arrival that enters the queue, record the tenant's last three interarrival gaps and queue allowance. On worker completion, record total occupied time, including ledger and provider work. These observations are local to the replica. The scheduler never reads a prompt, a scripted delay, the identity of the high-volume tenant or the load schedule.
2. With a recently active peer, wait for three full arrival gaps and six completed jobs. Estimate the peer's next arrival using the shortest recent gap. Use the longest of up to twelve recent job durations to estimate when the **already running job** will finish. The next free worker can serve the peer even if the newly borrowed job is still running.
3. Lend only if that estimated finish falls before or at the next predicted arrival plus half the peer's latest queue allowance. The other half is a buffer for jitter. If the expected arrival is overdue or the existing job is already beyond its estimate, leave the slot free.
4. After three seconds without a peer enqueue, allow borrowing on the next dispatch check even without a forecast. When the peer returns, rebuild its gap history. A waiting peer with no active job gets the next available worker before the borrower can take a second slot. A cancelled or expired job cannot take a turn.

For example, assume one job has already run for 220 ms and the slowest recent job took 400 ms. Its remaining time is estimated at 180 ms. If the peer is expected in 150 ms with a queue allowance of 150 ms, the lending window is 225 ms. A second job can start. If the peer is due in 50 ms, the window is only 125 ms and the scheduler holds the worker for the peer.

The fixed two-tenant policy uses constant additional memory and work per dispatch. The existing scheduler mutex protects admission, dispatch, arrival history and loan decisions together. Unused slots stay available for normal work. Running calls are never cancelled to reclaim capacity. A surprise arrival or unusually slow job can still cause a timeout. The returning-peer regression deliberately demonstrates this limit and checks that the next live peer request gets priority.

## Experiment design

- An 8 GB Apple M1 Mac ran Rust 1.94.0 debug builds, a loopback provider stub, and DynamoDB Local 3.1.0 with a 512 MiB container limit and a 256 MiB Java heap. Each process used two Tokio runtime threads. Every trial used a fresh database table.
- All three modes used the same binary, load driver, two shared workers, no reserved workers, equal weights, adaptive admission, 64 shared queue entries, 48 per-tenant queue entries, a 150 ms queue deadline, a 1,200 ms provider timeout and a 2,500 ms answer deadline. The shared control has a per-tenant cap of eight, effectively limited by the two workers. Strict sets that cap to one. Elastic sets a hard limit of two and applies the borrowing rule.
- Each mode replayed four 12-second measured schedules, preceded by two seconds of warm-up per run. The mixed schedules offer 20 vs 2 requests per second, with 40, 110, 320 and 200 ms delays and a 37 ms lead for the busier tenant. The spike schedules offer 10 vs 1 requests per second with delays of 60, 600, 720 and 120 ms and a 55 ms lead. Each tenant takes both roles. Delays repeat by offered ordinal, so a rejection does not shift later offers. Different subsets of offers can reach the provider.
- The first three schedules rotate the policy order. The fourth reverses the first. The driver limit is 20 ms p95 scheduling lag for each tenant. A failed timing check retains and repeats the entire three-mode set, up to three attempts. There is no retry for a poor fairness or throughput result.
- The audit checks individual offer schedules, startup policy logs, loan events, canonical attempts, provider receipts, injected delays and 32-unit charges. It counts distinct 200 responses inside 2.5 seconds as timely. Reported service rates divide measured completions by 48 seconds per mode. Worker loans and settlement audits include warm-up. Response counts exclude it. A loan is a second concurrent dispatch, and its count does not measure incremental completions.

The [previous fairness checks](skew.md) apply separately to each schedule. The smaller tenant needs at least 90% timely responses, no consecutive misses and silence of at most 2.5 arrival intervals. The larger tenant must also make progress. Silence includes the edges of the measured window. For the comparison to pass, both strict and elastic must clear these checks, elastic must match or exceed strict's smaller-tenant count **in each schedule**, a loan must be observed, and overall timely answers must increase relative to strict.

## Use and reproduce

The new profile is opt-in. For a fresh local deployment, select [two-tenant-elastic.json](../fixtures/two-tenant-elastic.json) through `ROUTING_FILE` at gateway startup. The profile uses `elastic_borrowing: true`. It requires exactly two shared workers, no reserved workers and two distinct tenants of weight one with hard concurrency caps of two. Neither queue may consume the entire shared queue. Invalid combinations fail at gateway startup. Preserve existing budgets, lane grants and generations when adapting any example. The original routing default stays unchanged.

Use Python 3 for offline verification from the repository root.

```sh
python3 demo/replay_elastic.py demo/evidence/elastic
python3 demo/elastic_report.py demo/evidence/elastic > /tmp/elastic.html
make test-scheduler-evidence
```

To rerun live, use the pinned Rust toolchain, Docker, Python 3, curl and OpenSSL.

```sh
CARGO_BUILD_JOBS=1 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 make test-elastic
```

The runner writes a timestamped folder under `evidence/`. Set `ELASTIC_OUT` to select a fresh directory. The runner stops its disposable local database when finished. An explicitly supplied loopback `DYNAMODB_ENDPOINT` retains trial tables. The offline comparison and the Make target exit nonzero if the comparison fails.
