# Rust inference gateway

A student project that enforces tenant budget and physical-call concurrency across gateway replicas. Its normal local path uses Axum, a separate network provider, and the same DynamoDB transactions used by the AWS deployment. The Nova Micro adapter and the CloudWatch invocation evidence reader are enabled by the separate `live-bedrock` build feature.

## Live operations

Run `make observe` on Docker Desktop for Mac and open [Grafana](http://127.0.0.1:13000/d/inference-live/inference-gateway-live-operations). Watch Basic, Pro and Enterprise traffic compete for workers. Each burst ends with an independent comparison of stub receipts and the DynamoDB ledger. Use `make observe-check` in another terminal after the first burst and `make observe-down` to stop the lab.

[Operating guide and measurements](verification/observability.md) · [Live capture](demo/evidence/observability/live.png) · [Dashboard JSON](observability/dashboards/live.json)

## Missing responses and starvation

**Tier-aware borrowing.** The two repeat trials on the 8 GB M1 delivered **22.23 timely responses/s** with **233** successes for Basic t02, **462** for Pro t08 and **623** for Enterprise t09. The corresponding differences from the requested recovery targets were t02 +5, t08 +1, t09 +1. Across all four trials of this build, including the two initial runs during other local work, throughput was **20.43/s** with 14 billed replies missing their client deadline during those initial trials. [Review the per-tenant changes](demo/evidence/balance/comparison.html) or [replay the investigation](verification/balance.md).

**Earlier borrowing experiment.** When competing tenants reached their shares, the original history-based scheduler favored the one with fewer starts in the last two worker rotations. On the same 8 GB M1, Basic t02 improved from 202 to 224 timely responses out of 560 in the original four trials. One delayed trial brought updated throughput down to 21.59/s against 21.99/s for the controls. The two updated trials meeting the driver timing limit, including a repeat, delivered **228/560 at 22.15/s** with zero start gaps. Across all three updated runs the rate was 21.77/s with two gaps. See the [per-tenant comparison](demo/evidence/turns/comparison.html) and [full investigation](verification/turns.md) for timing and trade-offs.

**Start-gap investigation.** Reusing confirmed lane revisions reduced an uncontended warm inference from three reads to one. Two ten-tenant trials on an 8 GB M1 Mac averaged 22.01 timely responses/s against 21.15/s for the fresh controls. The updated runs recorded one and zero start gaps, with all 280 light offers served. The [timeline](demo/evidence/gaps/comparison.html) and [benchmark report](verification/gaps.md) show the three original gaps, driver timing checks and individual tenant results.

**Earlier startup failures and slow drains.** On an 8 GiB M1 Mac, a fresh ten-tenant replay raised desktop throughput from 13.25 to 20.80 timely responses/s. All ten tenants improved. The original one-second start-gap count fell from 28 to one. No tenant had a continuously queued second without a worker. A final staged desktop run served all 140 light offers, recorded three gaps and passed a replay of all 1,497 worker starts. Both CPU-capped tests completed with zero missing responses after an optional staged startup check. The [follow-up report](verification/stalls.md) includes the cold-start regression, individual tenant results and injected database failures. Run `make observe TENANTS=10 ROUNDS=5 PREFLIGHT=1` for the staged lab.

**Earlier investigation.** On an 8 GiB M1 Mac, the gateway cut uncontended DynamoDB reads from 12 to 6. Replaying the same 3,500 offers with the updated gateway and a lighter local JVM raised steady throughput from 18.63 to 21.48 timely responses/s. All ten tenants improved and start-gap episodes fell from six to one. Both desktop runs had zero missing responses. A separate slow-read test reproduced missed replies on the original gateway and verified recovery with the same client deadline.

[Incident analysis, limitations and reproduction](verification/dispatch.md) · [Before and after evidence](demo/evidence/dispatch)

## Fair access under overload

A test with two shared workers gave equally funded tenants 60 and 35 timely answers. Expired requests could still consume weighted turns. Workers now verify that a request is live before spending the turn, and a cancelled waiter releases capacity. The [investigation and reproduction guide](verification/scheduler.md) includes the controlled regression, six paired trials and the remaining capacity limit.

- [Interactive comparison](demo/evidence/scheduler/comparison.html) · open locally in a browser
- [Per-trial metrics](demo/evidence/scheduler/summary.json) · recompute with `python3 demo/replay_scheduler.py demo/evidence/scheduler`
- [Scheduler tests](tests/scheduler.rs) · run `cargo test --locked --test scheduler`

## Adaptive admission

With two shared workers and the same 150 ms queue deadline, four paired tests on an 8 GB Mac recorded **808 → 534 queue timeouts** across 1,152 offers per mode. Adaptive admission returned 256 early refusals. Timely answers increased from 344 to 362, split 181 / 181. The local provider was synthetic.

The gateway estimates when a worker can start the next request. If all workers look too busy, it can refuse before enqueueing. Tenants below their weighted active share bypass that prediction. The gateway returns HTTP 429 with `admission_rejected` for an early refusal or `queue_timeout` for an expired wait. Set `ADAPTIVE_ADMISSION=0` at gateway startup to disable prediction.

[Results and tradeoffs](verification/admission.md) · [Scorecard](demo/evidence/admission/comparison.html) · [Replay the evidence](demo/replay_admission.py)

## 10× tenant traffic and variable latency

With two workers, a 150 ms queue deadline and 40–720 ms simulated provider delays, the smaller tenant got **17/72 → 72/72** timely answers across four paired tests. Both tenants took turns sending 10× more traffic. The opt-in [isolation profile](fixtures/two-tenant-isolation.json) caps each tenant at one active job. Total timely answers fell from 279 to 220. The existing routing defaults remain unchanged.

Run `make test-skew` with Docker running for a fresh local comparison, or `python3 demo/replay_skew.py demo/evidence/skew` to check the saved receipts. [Read the methodology and limits](verification/skew.md) or [open the per-request scorecard](demo/evidence/skew/comparison.html).

## Elastic capacity borrowing

The [opt-in elastic profile](fixtures/two-tenant-elastic.json) lends an idle worker when recent service times and peer arrivals leave room. A waiting tenant with no active job gets first claim on the next available worker. Running calls are never interrupted.

On the same 10× workload with two shared workers, the three-way comparison recorded **285 shared, 221 strict and 269 elastic** timely answers. Elastic recovered 75% of the 64-answer gap and matched strict's 72/72 smaller-tenant completions. A surprise arrival can still time out. The policy supports two equal-weight tenants on one two-worker pool.

[Explore the results](demo/evidence/elastic/comparison.html) · [Read the policy and limitations](verification/elastic.md) · Run `make test-elastic` with Docker or `python3 demo/replay_elastic.py demo/evidence/elastic` offline.

## Weighted elastic scheduling for 5 and 10 tenants

The [five-tenant](fixtures/weighted-5.json) and [ten-tenant](fixtures/weighted-10.json) profiles give Basic, Pro and Enterprise weights of 1, 2 and 3. Each tenant keeps a first worker available while additional capacity can move between queues.

In the original seeded experiment, before the [borrowing change](verification/turns.md), the gateway completed **263 vs 193** timely answers with five tenants and **521 vs 380** with ten compared with strict tier caps. Both modes served every light Basic request. Shared queues completed more total work but missed 15 of 72 light requests. The [results and limitations](verification/tiers.md) include a per-tenant regression and the cost of protecting first slots.

[Explore the burst timelines](demo/evidence/tiers/comparison.html) · Run `make test-tiers` with Docker or verify offline with `python3 demo/replay_tiers.py demo/evidence/tiers`.

## Run locally

Install Docker with Compose. From this directory:

```sh
make up
TOKEN=$(curl -fsS http://127.0.0.1:8090/token/a | python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')
curl -fsS http://127.0.0.1:8080/v1/inference \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Idempotency-Key: student-demo-1' \
  -H 'Content-Type: application/json' \
  -d '{"prompt":"Hello from the gateway","max_tokens":16}'
```

Repeat the request to retrieve the same canonical result. Change the prompt under the same key to see the conflict. Use a fresh key with `"prompt":"late demo"` to get a `202`. Poll the returned `status_url` with the same token. After the separate reconciler records the provider evidence, repeat the original POST to get its result. `make down` stops the Compose services and preserves the local ledger and provider journal volumes.

Compose includes a fixture-only issuer and a scripted stub on a private Compose network. The issuer's token route is bound to loopback on the host. Use a real identity provider and separate secrets on AWS.

## Show it in an interview

The [live demo guide](demo/README.md) walks through a gateway crash with an unresolved provider charge, a 100-request race across two replicas, and a measured one-cell versus two-cell run.

## Verify

Use the pinned Rust toolchain, Python 3.10 or later, OpenSSL and a DynamoDB Local endpoint. `docker compose up -d dynamodb` is enough to run the tests because the harness starts its own test issuer, provider, and gateway replicas. If you run DynamoDB Local with Java, set `DYNAMODB_ENDPOINT` to its URL.

| Command | What it checks |
| --- | --- |
| `make test-domain` | Worked 1,000-unit trace, UTC rollover, stale generations, checked price rounding, and 100 seeded independent histories |
| `make test-http` | JWT claims, key rotation, tenant isolation, idempotency, input limits, cancellation, and continuation after a client disconnect |
| `make test-races` | Two actual gateway processes racing 100 callers, a DynamoDB reserve response dropped after commit, and a generation handoff with an outstanding hold |
| `make test-dispatch` | Uncertain dispatch acknowledgement, replacement workers, and competing canonical result assignments |
| `make test-ambiguity` | Late, duplicate, absent, and mismatched evidence, independent slot and money release, and model fencing after an overage |
| `make demo-budget-burst` | Fixed-rate tenant B with and without tenant A's contention, rejection counts, p95, goodput, and ledger checks |
| `make drill-recovery` | Worker kill, retained commitments, and separate-process reconciliation |
| `make bedrock-recovery-local` | Bedrock-style timeout, gateway restart, and automatic settlement through signed loopback provider and log fixtures |
| `make verify-bundle` | Full local checks, measured fairness report, and Terraform static validation |

The [verification report](verification/README.md) includes the acceptance test log and measured fairness run. The Docker service bindings are loopback-only. The Java test alternative can be launched with a dedicated working directory using `java -Djava.library.path=./DynamoDBLocal_lib -jar DynamoDBLocal.jar -sharedDb -dbPath .`.

## Request lifecycle

1. Validate an RS256 tenant JWT against the configured issuer, audience and rotating JWKS. Resolve a tenant-local request ID from the idempotency key.
2. Apply a per-replica tenant rate limit and schedule work through bounded weighted queues. Reserved workers give the demo's tenant B a separate executor pool.
3. Compute an immutable quote from the normalized input and the output cap. Commit the lane, request and attempt in one conditional transaction.
4. Confirm dispatch authorization and invoke the provider once. A lost dispatch response leaves the attempt ambiguous. A retry requires explicit authorization, a new hold, and a new slot.
5. Commit confirmed usage, slot disposition, and the winning canonical result. The reconciler independently checks outstanding attempts using a sharded deadline index.
6. Keep uncertain money and execution quarantined independently. A usage contract breach records observed usage, reports any overage separately from funded spend, and fences the affected model across the cell. An operator can reopen on a corrected card and the old card is retired atomically.

The request record stores bounded output text for exact replays. Status reads return safe metadata and the canonical attempt ID. Logs and traces carry internal IDs, timings and dispositions. The provider journal stores separate send receipts and terminal evidence.

## API

| Endpoint | Scope and input |
| --- | --- |
| `POST /v1/inference` | `inference:write`. Send `Idempotency-Key`, `prompt`, and `max_tokens`. |
| `GET /v1/requests/{id}` | `inference:read`. The authenticated tenant supplies the request ID. |
| `POST /v1/requests/{id}/retry` | `inference:retry`. Resend the original `prompt` and `max_tokens` with `previous_attempt` set to the latest attempted ID. At most three funded physical attempts share a logical request. |
| `GET/PUT /v1/admin/tenants/{tenant}/lanes/{lane}` | `inference:admin` for the tenant or `inference:operator` for the configured operator tenant. PUT accepts `generation`, `budget_units`, `slots`, and optional `advance_generation`. |
| `POST /v1/admin/tenants/{tenant}/attempts/{id}/{action}` | Admin or operator. Actions are `cancel`, `assume-maximum` with an audit reference, and stub-only `evidence` with the additional `inference:evidence` scope. The Bedrock reconciler reads the dedicated invocation log group. |
| `POST /v1/admin/model/reopen` | Configured operator tenant with both `inference:operator` and `inference:evidence`. Send `triggering_attempt` and `audit_reference` from a gateway on the corrected price card. |

A valid submission can return `200` with a canonical result, `202` with a status URL, `409` for idempotency or generation conflicts, `429` for capacity, or `503` for closed pricing or unavailable dependencies. Terminal upstream failures return `502`. Error envelopes contain stable codes.

## Scale and deployment

Each cell has its own ALB, Fargate services, table, IAM roles, ADOT sidecar and CloudWatch signals. Tenants have a static home cell. Within a cell, stable request hashing distributes requests across pre-funded lanes and the deadline index uses separately configurable shards. Per-tenant ceilings should be approved before deployment and verified across cell manifests. A hot tenant's maximum concurrency and spend are the sum of its disjoint lane grants.

See [deployment and benchmark runbook](runbooks/aws-and-scale.md) for the optional AWS setup, quota checks, benchmark manifests, economics and promotion gates. See the [recovery runbook](runbooks/recovery.md) for operator procedures and the [Bedrock drill](runbooks/bedrock-recovery.md) for a live timeout and restart. The local report measures a laptop-sized lab. Live AWS quotas, model usage behavior, and the 1M/s and 5M/s targets require their own measured and authorized runs.
