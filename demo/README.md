# Show the gateway in a backend interview

**Open with the failure.** “I built an inference gateway that protects a tenant’s budget even when the model provider times out and the gateway crashes. I’ll kill the worker while a charge is unresolved, then show what the replacement knows from the ledger.”

Screen-share one terminal at a readable font size. Budget about seven minutes. Run the scale benchmark before the interview and keep its report open for the comparison. Launch it on screen only if the interviewer wants to watch the measurement.

## Rehearse once before the call

From the project root, with the pinned Rust toolchain, Python, OpenSSL and Docker Compose:

```sh
docker compose up -d --wait dynamodb
make build
make interview
make interview-burst
make interview-scale
```

An existing DynamoDB Local instance also works. Set `DYNAMODB_ENDPOINT` to its loopback URL. If you built elsewhere, set `CARGO_TARGET_DIR` to your build directory. Each run starts its own fixture issuer, gateway processes and provider stub. It creates fresh test tables and prints newly observed IDs and ledger values.

During the call, use `make interview` and `make interview-burst`. Point to the invariant `available + held + settled = 60` throughout the first demo. Enter advances each checkpoint. Both commands can also run without pauses via `python3 demo/interview.py spotlight` or `python3 demo/interview.py burst`.

For a live benchmark repeat, use a fresh output directory:

```sh
STUB_DELAY_MS=180 python3 demo/scale.py --total-workers 2 --quick --out evidence/interview-live
```

The Make target holds the total at two gateway workers and one provider stub in both topologies. The one-cell layout gets both workers. The two-cell layout gets one worker per cell. Both use the same fixed 180 ms stub delay. To rerun into a fresh directory:

```sh
make interview-scale OUT=evidence/interview-constrained
```

The full comparison alternates **1, 2, 2, 1** cells. The quick version runs one pair. Simulator delays, provider receipt files and real gateway responses come from active local processes. The terminal captures are the fallback if screen-sharing or the local runtime fails.

## Seven-minute screen-share

| Time | Action | What to point out |
| --- | --- | --- |
| 0:00–0:40 | Say the opening line. Show the 60-credit, two-slot tenant. | Quote, physical attempt and logical request are separate concepts. |
| 0:40–2:30 | Run the timeout and process kill in `make interview`. | The request gets HTTP 202. The dead PID is shown. The surviving gateway sees the same attempt with **36 held, 24 available**. |
| 2:30–3:20 | Retry the exact key, then try a fresh request that needs 31 credits. | The replay stays pending. The fresh request gets `429 budget_denied` even with a free slot. The provider journal still has one send. |
| 3:20–4:15 | Start the reconciler and replay the same evidence twice. | Actual usage settles **28**. The tenant gets **8** credits back. The same key returns the canonical result, and the previously denied request can now run. |
| 4:15–5:10 | Run `make interview-burst`. | **100 distinct requests across two real gateway processes** produce **two** durable attempts, **two** provider receipts and **98** rejections. |
| 5:10–7:00 | Open the measured scale report and explain where you would look next. | Compare verified completions/sec, completion p95, rejection counts and generator lag at the same offered load. Completion p95 covers completed calls, so read it alongside the rejection count. Connect every HTTP 200 to its charged attempt and the independent provider journal. |

For a deeper recovery demo, use `make bedrock-recovery-local`. It exercises the Bedrock adapter and automatic evidence intake with loopback AWS fixtures. See the [recovery runbook](../runbooks/bedrock-recovery.md).

If they ask to see the code, open [reservation and dispatch](../src/budget/store.rs), [DynamoDB conditional writes](../src/budget/dynamo.rs), or [the reconciliation sweep](../src/reconcile.rs). Follow the same attempt ID through the HTTP output, the durable attempt, and the stub receipt.

Close with the engineering choice: “The hard invariant lives with the durable reservation. Each physical attempt has a budget owner. I scale by giving each tenant one home cell and allocating disjoint credit and slot grants within it.”

## Explain the scalability evidence

Open the [measured results](evidence/README.md), then use the limits below to explain what each measurement supports.

- **Replica safety.** The contention demo tests two gateway processes sharing the same ledger and racing for the same two slots.
- **Scale-out at a controlled load.** The cell comparison uses two tenants with the same budgets, slot grants, prompt size, seeds, offered rates and measurement windows in both topologies. One cell hosts both tenants. Two cells give each tenant a separate gateway and table. Both layouts share the same total worker capacity and each trial has one stub and one provider journal. The benchmark verifies HTTP successes against durable attempt IDs and checks total settled credits against physical sends after drain.
- **Isolation under load.** The existing [noisy-neighbor experiment](../verification/README.md) measured 85 of 96 Tenant B completions both alone and with Tenant A’s burst. Its local p95 was 762 ms and 760 ms. Those numbers support relative isolation in that test and put the absolute latency gap on screen.
- **Fleet qualification.** The cell comparison shares one host and one DynamoDB Local process. It measures a laptop-sized workload with a stub. To qualify a cloud target, repeat on separate load generators against real AWS cells, compare 1, 2 and 4 cells under a fixed acceptance deadline, then ramp per-cell load. Repeat with hot-tenant skew and cell loss. Report verified goodput, tail latency, rejections, generator lag, cost and reconciliation drift. The [AWS and capacity runbook](../runbooks/aws-and-scale.md) describes the longer campaign.

If the two-cell throughput is similar to the one-cell result, say so. The offered rate can cap the result. If p95 degrades or a generator falls behind, show it and explain which component you would measure next. The code’s topology and the observed performance are two useful interview topics.

## Questions to be ready for

| Interviewer asks | Answer |
| --- | --- |
| Why hold credits after a timeout? | A timeout leaves the upstream outcome unknown. Releasing credits immediately can let the next request spend money that the first attempt already consumed. A correlated usage record settles the amount. |
| What happens if the provider finishes and the gateway dies? | The gateway reserved before dispatch. Another process can recover the existing attempt and reconcile late evidence. A repeated idempotency key reuses the logical request. |
| What guarantee are you making? | One dispatch per funded attempt and one canonical result per logical request. An explicit retry creates a separately funded attempt. Both attempts can legitimately incur a provider bill. |
| What if the provider reports more than the quote? | The gateway records the observed usage and overage, then fences that model from new work until an operator corrects the price card. |
| What could bottleneck at scale? | A hot tenant lane, DynamoDB transaction conflicts or throttling, provider limits, and shared resources in the load generator. Trace the admission, provider and settlement stages separately. |
| How would you handle a tenant larger than one cell? | Give that tenant disjoint credit and slot grants with explicit ownership. Transfer grants only after the old owner is fenced or reconciled. Measure the capacity lost to unused grants and routing skew. |

Portfolio line: **Built and failure-tested a Rust inference gateway with durable budget reservations, provider receipt reconciliation and tenant isolation. Verified two funded attempts from 100 concurrent requests across two replicas, then measured one-cell versus two-cell goodput with equal worker and provider capacity.**

## Who gets useful responses under load?

The results in this section predate the scheduler fix. Running the commands today measures the current implementation.

With the existing local harness, gateway binaries and DynamoDB Local running, reproduce the paired experiment from the repository root. Choose a fresh output directory each time.

~~~sh
STUB_DELAY_MS=180 python3 demo/scale.py --seconds 12 --rate 12 --total-workers 2 --seed 117 --max-skew-ms 60 --out evidence/new-pairs
python3 demo/fairness_audit.py demo/evidence/offsets-117
python3 -m unittest discover -s demo -p test_fairness_audit.py
~~~

The last two commands work offline. The generator schedules each tenant independently at 12 requests per second. A seed selects which tenant starts first and a bounded arrival offset. Each pair repeats the same relative schedule across layouts. The next pair reverses the leading tenant and layout order. Use `--max-skew-ms 0` for simultaneous scheduled starts.

[Recorded results](evidence/offsets-117/report.json) use two workers, one local model stub and two seconds of warm-up followed by twelve measured seconds per tenant. Each tenant offered 144 measured requests in every trial.

| Pair | Worker layout | A / B within 2.5 seconds | A / B queue timeouts | A / B longest silence in ms |
|---|---|---|---|---|
| A leads by 12 ms | Shared | 60 / 35 | 84 / 109 | 433 / 1,978 |
| A leads by 12 ms | Split | 46 / 46 | 98 / 98 | 441 / 427 |
| B leads by 11 ms | Split | 48 / 48 | 96 / 96 | 538 / 546 |
| B leads by 11 ms | Shared | 48 / 48 | 96 / 96 | 492 / 496 |

The first pair exposes an uneven outcome at similar total throughput. The second shared trial was even. Four short local trials cannot establish a persistent scheduling bias. The [follow-up scheduler investigation](../verification/scheduler.md) isolates an expired queue entry that could spend a tenant's turn. It includes six matched comparisons on the shared pool.

The audit pairs every HTTP 200, including warm-up, with a distinct provider attempt and a matching 32-unit charge. It checks aggregate physical sends against settled units. Only measured offers completing within 2,500 ms earn credit. End-to-end time includes driver lag. Completion gaps use scheduled time plus elapsed time. Silence includes the two window edges and excludes completions after the end of the window. Queue timeouts and other rejection reasons are counted separately.

## Demonstrate adaptive admission

Open the [local scorecard](evidence/admission/comparison.html). Start with the light-load row. An [earlier run](evidence/admission-idle-bug/summary.json) starved B even with a spare worker. Show the staggered-arrival regression in `tests/scheduler.rs`, then compare the two modes after the wake-up fix.

Explain the two kinds of 429. A queue timeout costs the caller a wait. An early refusal lets it act sooner. Check the verified answer counts, their split by tenant and the longest interval without an answer before describing the benefit. The [experiment notes](../verification/admission.md) include fresh-run and offline replay commands.

## Demonstrate two tenants with a 10× demand gap

Open the [request timeline](evidence/skew/comparison.html) and expand the two spike runs. Both tenant identities can go a full twelve seconds without an answer in the shared control. Explain how one busy tenant can occupy both workers past the queue deadline. Then show the same offers with each tenant capped at one worker. The smaller tenant recovers, and the larger tenant completes fewer jobs. Discuss that choice using the [measured totals and the blocked-worker regression](../verification/skew.md).

## Demonstrate elastic borrowing

Open the [three-policy view](evidence/elastic/comparison.html). Compare the green smaller-tenant bars first, then the total answers. Explain why 110 recorded loans and 48 incremental timely answers measure different things. In the [scheduler regression](../tests/scheduler.rs), an unexpected return can expire while both workers are busy, and the next live peer request wins the first free slot. The [experiment notes](../verification/elastic.md) cover which workloads justify strict isolation.

## Demonstrate weighted subscription tiers

Open [the burst report](evidence/tiers/comparison.html) and expand the ten-tenant schedule for seed 829. Follow the traffic peaks for sustained Pro demand and the intermittent Enterprise tenant `t09`. Explain why shared mode can complete more total work but leave light tenants waiting. Show how the weighted scheduler protects a first slot and how an extra slot already on loan can delay a returning customer. Use the [test design and results](../verification/tiers.md) for the assumptions behind the figures.
