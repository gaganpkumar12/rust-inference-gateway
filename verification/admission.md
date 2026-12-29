# Adaptive admission for the inference gateway

[Open the comparison](../demo/evidence/admission/comparison.html) · [Inspect the counts](../demo/evidence/admission/summary.json) · [View the estimator](../src/scheduler/admission.rs)

## Results on the 8 GB Mac

**Queue timeouts fell 33.9% and total client time spent waiting for refusals fell 34.6%.** The two tenants finished with 181 timely answers each. The four overloaded runs offered 576 requests per tenant in each mode. Both modes used the corrected worker wake-up logic described below.

| Across four overload pairs | Admission off | Admission on |
|---|---:|---:|
| Queue timeouts | 808 | 534 |
| Early refusals | 0 | 256 |
| All HTTP 429 responses | 808 | 790 |
| Timely answers | 344 | 362 |
| Other misses | 0 | 0 |
| Timely answers by tenant A / B | 172 / 172 | 181 / 181 |
| Largest tenant gap in a single run | 0 | 1 |
| Longest silence for either tenant | 703 ms | 606 ms |
| Timely answer p95 | 486 ms | 449 ms |
| Total client time on the two refusal paths | 135.303 s | 88.429 s |

Of the 274 fewer timeouts, 256 were offset by early refusals and 18 by additional timely answers. The median early refusal took **7 ms**. The median queue timeout took **161 ms** in both modes. The 46.874 seconds saved sum client waits that can overlap in real time. The gateway still refused 790 of 1,152 offers. Faster feedback helps callers abandon a request or back off, while more successful answers require enough worker and provider capacity.

| Arrival schedule | Timely A / B off | Timely A / B on | Queue timeouts off → on | Early refusals on | Longest silence in ms off → on | Timely p95 in ms off → on |
|---|---:|---:|---:|---:|---:|---:|
| A leads by 12 ms | 50 / 50 | 48 / 48 | 188 → 133 | 59 | 456 → 520 | 386 → 401 |
| B leads by 11 ms | 42 / 42 | 47 / 47 | 204 → 124 | 70 | 552 → 539 | 486 → 417 |
| Together | 38 / 38 | 44 / 43 | 212 → 121 | 80 | 703 → 606 | 644 → 445 |
| A leads by 55 ms | 42 / 42 | 42 / 43 | 204 → 156 | 47 | 483 → 474 | 450 → 461 |
| Light load, A leads by 12 ms | 24 / 24 | 24 / 24 | 0 → 0 | 0 | 598 → 625 | 356 → 403 |

The tenants finished even overall, with a one-answer difference in two adaptive runs. Silence measures the longest interval without a timely answer for either tenant, including the edges of the measured window. All 48 light-load offers succeeded in both modes after the wake-up fix, with no early refusals. Across the ten measured runs and their warm-ups, 944 unique provider sends matched the charged attempts, totaling 30,208 units.

**Limits of this result.** The first overload pair lost four answers, and its worst silence rose by 64 ms. Light-load p95 rose by 47 ms. The host ran other applications. A small sample with variable local storage latency cannot establish a repeatable throughput gain or show which individual refusals would have timed out. Both the lower aggregate p95 and the 5.2% increase in timely answers are observations. The next useful check is replaying uneven tenant traffic and variable provider times on a quieter host.

The [first 55 ms pair](../demo/evidence/admission/excluded/attempt-1/pair-4/on/result.json) missed the driver timing limit at 36 and 34 ms with admission enabled. Both halves were kept separately and repeated. The largest driver p95 in the final runs was 19 ms.

## What changes for a caller

The [earlier scheduler change](scheduler.md) kept expired requests from consuming turns. This experiment starts with that fix on both sides. When capacity is scarce, a caller can spend 150 ms waiting for a worker and still get a 429. A quick, explicit refusal lets the client move on, use a fallback, or retry with jitter and a bounded retry budget if the deadline permits.

1. Existing rate, tenant queue and global queue checks run first. A rate token is spent as before.
2. Shared and reserved workers keep separate service histories. Each records the full time spent executing a job, excluding queue time. A rolling window of eight completed jobs uses its fastest duration to avoid extrapolating from a single slow call.
3. A tenant below its configured share of active workers can always pass this additional check. The comparison uses the tenant's active count times total pool weight against pool size times tenant weight. Dispatch still uses weighted scheduling and the existing active limits.
4. The gateway subtracts each worker's elapsed time from that optimistic estimate. It returns HTTP 429 with code `admission_rejected` only if **every** worker in the pool looks busy past the queue budget plus a 10% margin. At 150 ms the threshold is 165 ms. An idle worker, incomplete window or two seconds without a completion disables prediction.
5. Early refusals never enter the queue, take a turn, launch a provider call or place a billing hold. Work accepted into the queue can still receive `queue_timeout`. The original deadline stays in force. Set `ADAPTIVE_ADMISSION=0` on the gateway and restart to disable the predictor. The default is `1`.

This is a per-replica estimate. It scans the pool's workers under the scheduler lock only when the history and share checks allow prediction and the fastest sample exceeds the threshold. Storage scales with worker count. Sudden speedups and mixed request sizes can cause unnecessary refusals. Faster completions immediately lower the estimate. A slow job already past the estimate gives the queue the benefit of the doubt. No global fairness or throughput guarantee follows from this rule.

## Why the first comparison had to be repeated

The [first suite](../demo/evidence/admission-idle-bug/summary.json) found a second bug. At just two requests per second per tenant, A led B by 12 ms. A got 24 answers, B got zero and all of B's requests hit the 150 ms queue timeout **in both modes**. Neither run recorded an early rejection. This isolated the problem from the admission policy.

The worker registered a Tokio notification before checking the ready queue, which prevents lost wakeups. It kept that registration alive across the job. A new arrival could wake a busy worker while an idle worker remained asleep. The [regression test](../tests/scheduler.rs) holds one worker, gives its peer a chance to sleep, then submits B. It [failed with admission disabled](../demo/evidence/admission-idle-bug/regression.txt). The registration now goes out of scope before executing a job. The test passes with the first worker still blocked.

The first four overload pairs had 872 queue timeouts and 280 timely answers with admission off, versus 698 timeouts, 183 early refusals and 271 timely answers with it on. These numbers belong to the earlier worker implementation. We retained the whole first suite, including the initial cold-database calibration and failed timing checks. The final comparison reruns every pair using the corrected worker in **both** modes to isolate the effect of admission.

## How the comparison works

The Mac has an Apple M1 and 8 GB of memory. A single debug gateway binary and a single driver binary ran serial trials with Rust 1.94.0. A disposable DynamoDB Local 3.1.0 container had a 512 MiB limit, a 256 MiB Java heap cap and a fresh table for every trial. The network provider was a local stub with 180 ms delay. Each run used one cell, two shared workers, no reserved workers, two equal-weight tenants, a 64-entry shared queue and the same 150 ms queue deadline.

Each tenant offered 12 requests per second for two warm-up seconds and twelve measured seconds. Four arrival schedules gave 1,152 measured offers per mode. The fifth pair offered two requests per second per tenant, separately. Odd pairs ran with the gate off first. Even pairs ran with it on first. The measurement includes client scheduling delay. The audit credits a 200 within 2,500 ms only after verifying its distinct canonical attempt, provider receipt and 32-unit charge. Warm-up is included in receipt checks and excluded from response metrics.

The driver must start requests within 20 ms at p95 for each tenant in both halves. If a run misses that limit, the script saves both halves and retries the whole pair, up to three attempts. Other applications continued running. Relative arrival schedules and offered rates are fixed, while database, host and network timings vary. The comparison measures local behavior under these conditions.

## Reproduce or audit

From the repository root, use Python 3 for the offline checks. The raw records are in [the evidence directory](../demo/evidence/admission).

```sh
python3 demo/replay_admission.py demo/evidence/admission
python3 demo/admission_report.py demo/evidence/admission > /tmp/gateway-admission.html
make test-scheduler-evidence
```

For new measurements use Docker, OpenSSL, curl, Python 3 and the pinned Rust toolchain. Use a fresh output directory. The script starts and stops its own database unless a loopback DYNAMODB_ENDPOINT is supplied. A caller-managed database retains its trial tables.

```sh
CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 cargo build --locked --bins
cargo test --locked
bash demo/run_admission.sh evidence/my-admission
python3 demo/admission_report.py evidence/my-admission > evidence/my-admission/comparison.html
```
