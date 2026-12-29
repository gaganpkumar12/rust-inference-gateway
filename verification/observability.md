# Operating the local inference dashboard

The local dashboard answers two questions separately. Who is getting service when the gateway is overloaded? Do the charges agree with the work the provider performed?

![Grafana during the ten-tenant run](../demo/evidence/observability/live.png)

## Start and stop

Use a Mac with Docker Desktop running, Rust from `rust-toolchain.toml`, Python 3.9+, Make, curl and OpenSSL. Run the following from the repository root. The gateway, stub, issuer, reconciler, load generators and receipt checker run natively. No AWS credentials or paid inference calls are needed.

```sh
make observe                         # five tenants, 45 bursts
# Alternative for a short stress run
make observe TENANTS=10 ROUNDS=5
```

Run one profile at a time. Open [Grafana](http://127.0.0.1:13000/d/inference-live/inference-gateway-live-operations) and [Prometheus targets](http://127.0.0.1:19090/targets). The first build and Grafana initialization can take a few minutes. Grafana refreshes every 10 seconds. Allow one complete burst for billing and two for the initial live check.

```sh
make observe-check                    # from a second terminal during a run
make observe-down                     # finish this burst and remove this lab's containers and volumes
```

Ctrl+C requests a stop after the current burst. When the driver ends, the native processes exit. Grafana and Prometheus stay up for historical inspection until teardown. The billing tile turns stale and the scrape tile goes offline. Each invocation uses a fresh table and resets process counters. Tear down between extended sessions to reclaim in-memory tables. The local stack uses fixed loopback ports 13000, 18000, 19090, 19100 and 19101. The two native targets rely on Docker Desktop's host networking via `host.docker.internal`. Anonymous viewing is for a private Mac. Do not forward the UI or the unauthenticated metrics ports to a shared network.

### Running the ledger natively on a memory-constrained Mac

Use `make observe-mac TENANTS=10 ROUNDS=5` with Docker Desktop and a JDK with `javac` (tested on Apple Silicon with JDK 21). This starts Prometheus and Grafana in Docker. It copies the matching DynamoDB Local 3.1.0 JAR and SQLite library from a stopped image container into a temporary folder, removes that container and launches the database in a local JVM with a 192 MiB maximum heap. The Java runner binds Jetty to 127.0.0.1 on a temporary port. The process ends with the run. Previously running database containers are left alone. The normal Docker command remains available. A native run does not impose a Docker CPU quota.

For the optional staged startup check, add `PREFLIGHT=1` to either Make command. It uses a separate synthetic table and audits its receipts before starting the measured bursts.

Use [the stall investigation](stalls.md) for the controlled startup and dispatch faults, matched replays, and the limitations of the two gap signals.

## Signals and interpretation

| Signal | Interpretation |
|---|---|
| Throughput | HTTP 200 responses from the inference and retry handlers per second over 15 seconds. Includes replay hits. This is separate from physical invocations and client-observed success. |
| Queue depth | Current waiting jobs grouped by tier. The 1 s scrape can miss a 150 ms queue spike. Compare with timeout and rejection rates. |
| Borrowed workers | Sum of each tenant's active jobs above its weight, only under elastic policies. Short loans also increment the borrowed-start counter. An idle peer cannot cancel out a borrower's excess. |
| Starvation | A tenant has queued work or repeated offers at most 1 s apart and gets no worker start for 1 s. Rejected offers count as demand. A dispatch resets the episode. The chart shows Prometheus's estimated increase over 30 s. The tile counts currently affected tenants. This measures access to a worker, not completion latency. |
| No worker | A tenant had a nonempty queue and no active worker continuously for a second. A previous request still running, a queue emptying, or a new start breaks this condition. Check the original start gaps and individual 429s alongside this series. |
| Provider p95 | Histogram estimate over 30 s from the actual invocation boundary, including errors and timeouts. Excludes queue and settlement. Blank intervals mean no observations. |
| Billing | During load, held units are sampled every 3 s. After drain, the lab reads actual stub usage, checks the correlation and tenant, applies the local price card and compares cumulative units against all configured DynamoDB lanes. It sums absolute differences by tenant, checks budget conservation and flags overages. Opposite errors across tenants cannot cancel. |
| Last burst | Client-side totals include the two-second warm-up. HTTP 429 is an explicit refusal. A client without a response may still incur a charge. |

The Rust listener is disabled unless `METRICS_LISTEN` is set to a loopback socket such as `127.0.0.1:19100`. It serves only `/metrics`. Routing weights 1, 2 and 3 map to Basic, Pro and Enterprise. Remaining weights use Other. No tenant names, prompts, request IDs or tokens are labels. Rust gauges copy aggregated scheduler state under its mutex and encode after releasing it. The lab's separate `127.0.0.1:19101/metrics` exporter serves cached comparisons. Scrapes never initiate database reads. The receipt check covers the local scripted provider and the local per-token price card. It does not establish production invoice accuracy or per-attempt equality within a tenant.

## Investigating a signal

- **Offline or stale** — Inspect both targets and `docker compose -f observability/compose.yaml ps`. Reconciliation goes stale before the first valid drain, on a failed sample, after a missed scrape or after 45 s without a completed comparison. A failed receipt check stops the driver. Check its terminal output.
- **Repeated starvation** — Compare queue depth, borrowed starts, rejections and provider p95. If several tiers stall together, inspect Docker memory pressure and ledger latency before changing scheduling weights. The one-second threshold is a diagnostic choice, not a subscription guarantee.
- **Mismatch** — Stop new traffic, inspect invalid lanes, the unmatched amount and the last verified round. Check for duplicate sends, missing receipt files and unresolved holds. Do not replay a charged request to repair monitoring. Capture evidence before ending the ephemeral lab.
- **Blank panels under memory pressure** — Check `docker stats --no-stream`. Use five tenants and avoid compiling during the run. The first test hit Grafana's 384 MiB limit repeatedly and stalled panel requests. The verified configuration caps Grafana at 768 MiB, Prometheus at 256 MiB and DynamoDB Local at 512 MiB with a 256 MiB Java heap. Those limits exclude native processes and Docker Desktop overhead. Prometheus retains up to two hours with a 128 MB block-size retention target.

## Recorded ten-tenant stress test

On an 8 GB M1 Mac, five bursts offered 3,500 requests including warm-up. The driver alternated seeds 317 and 829, using 16 workers and a 150 ms queue deadline. Of those offers, 652 returned HTTP 200, 2,792 returned HTTP 429, and 56 had no client response. The provider recorded 708 calls and the ledger agreed on 22,656 synthetic units with zero per-tenant gap at all five drains. The excess of calls over client successes illustrates why counting successful responses is insufficient for billing. The aggregates alone cannot link an individual missing response to a particular charge.

| Tier | HTTP 200 | Provider calls | Starts above share | Starvation episodes | Peak sampled queue | Peak sampled borrowed workers |
|---|---:|---:|---:|---:|---:|---:|
| Basic | 276 | 300 | 141 | 26 | 12 | 5 |
| Pro | 144 | 155 | 69 | 11 | 7 | 3 |
| Enterprise | 232 | 253 | 89 | 18 | 11 | 3 |

[Recorded bursts and Prometheus snapshots](../demo/evidence/observability/ten-tenants.json) include startup contention. This is an overload demonstration, not a controlled throughput comparison. The screenshot shows an intermediate burst. The final counters use the last sample for each series in a 10-second range after drain. Peaks use the recorded run window and need not coincide. Recheck the accounting with `python3 -m unittest discover -s demo -p test_observe.py`. Run `cargo test --locked` for scheduler metrics and isolation tests.

The [follow-up investigation](dispatch.md) separates this historical run from matched replays, a capped database reproduction and a controlled slow-read test. New runs use the lighter DynamoDB Local JVM configuration.
