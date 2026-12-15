# Interview proof

## Billing safety

- [Timeout, gateway kill and late settlement](spotlight.txt). The surviving gateway reads the existing attempt. The budget stays at 24 available, 36 held and 0 settled until the reconciler observes usage. Two repeats of the evidence leave the single 28-credit settlement intact. The new request succeeds using part of the refunded credits.
- [100 callers racing across two gateways](burst.txt). Exactly two slot claims, two physical sends, 98 rejections and zero overage. The two provider journal IDs match the two funded attempt IDs.
- [Regression run](regression.log). All 12 tests passed in the full HTTP and storage acceptance suite, including the settlement read race discovered during rehearsal.

The paused screen-share command also ran through all five stages against the Docker Compose DynamoDB service.

## Automatic Bedrock-style recovery with local services

The [local recovery record](bedrock-recovery-local.json) captures the gateway and replacement process IDs and the same attempt ID before and after the restart. The real gateway and reconciler used DynamoDB Local and signed HTTP requests to loopback Bedrock and CloudWatch fixtures.

| Step | Available | Held | Settled | Active slots |
| --- | ---: | ---: | ---: | ---: |
| Before invocation | 1,000 | 0 | 0 | 0 |
| Timeout and gateway replacement | 972 | 28 | 0 | 1 |
| Automatic reconciliation | 984 | 0 | 16 | 0 |

An operator submission returned HTTP 403, a log from the wrong IAM role preserved both reservations, and two copies of the trusted fixture record produced one charge and one canonical response from one simulated provider call. This is local recovery evidence. A live AWS contract and IAM check requires the approved sandbox in the [Bedrock runbook](../../runbooks/bedrock-recovery.md).

## Primary comparison with equal worker and provider capacity

The [capacity-matched report](equal-capacity/report.json) holds the shared gateway worker budget at **two**, with one stub and a fixed 180 ms provider delay in both layouts. Both layouts received **24 scheduled requests/sec** and used the same tenant budgets, slot ceilings, payloads and one-host DynamoDB Local runtime. One cell has two workers. Two cells each have one worker and their own table. The per-cell shared queue limit is unchanged. Every reported success joins a charged attempt and the shared stub's independent receipt. The per-trial proof JSON and raw generator samples are beside the report.

| Layout | Verified completions/sec by trial | Median verified/sec | Completion p95 range |
| --- | --- | ---: | ---: |
| One cell, two workers | 8.00, 8.67 | 8.33 | 388–564 ms |
| Two cells, one worker each | 8.67, 7.00 | 7.83 | 381–515 ms |

The two-cell median was **0.94×** the one-cell median. This fixed-capacity, single-host test shows independent tenant homes and consistent billing under load. Throughput varied between runs and the split layout showed no goodput gain. The maximum generator p95 lag was 8 ms.

## Earlier capacity-addition experiments

Every row below used **24 scheduled requests/sec** total, split evenly between two tenants. Both layouts used the same per-tenant budget, four budget lanes, eight slots, payload size and 2.5-second completion deadline. Four trials per row ran in **1, 2, 2, 1** cell order, with a two-second warm-up and six steady seconds each. Counts include only unique successful results verified against charged durable attempts and provider receipts. Rejection and p95 details are in the per-trial reports.

| Profile | One cell, verified/s | Two cells, verified/s | Ratio | Max generator p95 lag |
| --- | ---: | ---: | ---: | ---: |
| [One worker per cell, 180 ms stub delay](provider-bound/report.json) | 2.5 | 5.0 | 2.00× | 20 ms |
| [One worker per cell, 15 ms stub delay](constrained/report.json) | 7.9 | 14.4 | 1.82× | 12 ms |
| [Eight workers per cell, 15 ms stub delay](calibrated/report.json) | 23.6 | 21.7 | 0.92× | 6 ms |

These are medians of the two runs for each layout. In the 180 ms profile, the individual one-cell rates were 3.0 and 2.0/s. Both two-cell trials finished at 5.0/s. Steady completions per trial went from 12–18 in one cell to 30 in two, out of 144 scheduled arrivals. The remaining arrivals returned HTTP 429. The eight-worker profile was variable and had lower median goodput with two cells. Both layouts in every run shared one host and one DynamoDB Local process. Each cell had a separate gateway, ledger table and network stub with its own journal. The packaged run used debug binaries.

A [final one-pair rehearsal](final-rehearsal/report.json) on the patched build measured **22 → 46** verified completions from 144 scheduled arrivals in each layout. It includes the [one-cell](final-rehearsal/trial-1-cell-1-proof.json) and [two-cell](final-rehearsal/trial-2-cell-2-proof.json) joins from HTTP successes to charged attempts and separate provider receipt IDs.

An [earlier single-lane, 48 requests/sec trial](overloaded-generator.json) had a 154 ms generator p95 in one of its trials. Its ratio was excluded because the generator missed the calibration limit of 20 ms.

The earlier 2× observation came from adding a worker and a stub. Present it as an observation from the capacity-addition experiment. For interview questions about topology at a fixed resource budget, lead with the capacity-matched comparison above. The [AWS qualification runbook](../../runbooks/aws-and-scale.md) defines separate deployment and sustained-load checks for fleet or live model claims. The [existing isolation experiment](../../verification/README.md) measures the effect of one tenant's burst on a second tenant.

Each profile folder includes the four trials' request samples and manifests. Loopback ports and start times are specific to the captured run. The [demo guide](../README.md) shows how to generate a fresh comparison.
