# Why t02 lost eight completions

**Result on the 8 GB M1.** In the two updated runs meeting the load generator timing limit, including one repeat, t02 received **228 of 560** timely responses. Fresh controls gave it 202. Those updated runs delivered exactly **2,658 steady successes in 120 seconds (22.15/s)** with no raw start gaps. The individual rates were 22.18 and 22.12/s. Across all three updated runs, the rate was **21.77/s** with two gaps. This meets the earlier peak on a timing-valid average only. It does not establish a throughput floor.

## What the previous traces establish

The [previous study](gaps.md) offered Basic t02 exactly 560 requests per version, across two five-burst runs. The [offline replay](../demo/replay_turns.py) pairs the same schedules and checks client responses, worker starts, receipts and ledger totals. Warm-up counts are included except where indicated.

| t02, two trials | Earlier controls | Previous gateway `ff3f17e` | Difference |
|---|---:|---:|---:|
| Starts with no other active call | 65 | 64 | −1 |
| Starts on borrowed capacity | 138 | 131 | −7 |
| Timely completions | 203 | 195 | −8 |
| Queue timeouts, HTTP 429 | 357 | 365 | +8 |
| Timely completions excluding warm-up | 175 | 171 | −4 |
| Seed 317, six bursts | 145 | 144 | −1 |
| Seed 829, four bursts | 58 | 51 | −7 |

These are overlapping breakdowns. All eight additional misses were queue expiries. No started t02 call went missing, and no protected slot was lent out. The demand spikes compete for six movable workers. Completing work sooner changes which requests meet the 150 ms wait limit, which provider delays run next and which other queues are ready. The original event stream lacks the losing candidates, so it cannot prove which individual choices caused all eight misses.

**The remaining gap was a separate observation.** The [first previously updated run](../demo/evidence/gaps/after1/report.json) recorded a 1,026 ms gap in burst one, seed 317. t02 had no active worker and its queue had already been empty for 630 ms at detection. The three earlier calls scheduled at 3,817, 4,128 and 4,239 ms spent 293, 163 and 218 ms settling. Offers at 4,369, 4,385 and 4,599 ms timed out in the queue. The next offer, at 5,395 ms, waited only 0.379 ms. The monitor counts a new offer within a second of the previous one as continued demand, even if the previous offer expired. Most of the eight lost completions occurred on the other seed. The count can recur whenever rejected offers and idle time combine this way.

See the [follow-up on t08 and t09](balance.md) for the current borrowing policy.

## What changed

The previous selector used only the instantaneous active count divided by weight, with FIFO for ties. When a busy tenant finished a borrowed job, it could immediately regain that loan ahead of a bursty peer with the same occupancy and weight. The [deterministic regression](../tests/scheduler.rs) queued the repeat borrower first and reproduced that outcome before the change.

The selector measured in this experiment applied three rules.

1. Protect the first slot of every tenant. With 16 workers and ten tenants, at most six concurrent jobs can be second or subsequent calls.
2. Serve below-share demand before lending. Compare active counts relative to subscription weights. Under full contention the weights remain 1, 2 and 3.
3. When both candidates would borrow, prefer the tenant with fewer actual starts in the previous two worker rotations, 32 starts in this profile. Compare active count divided by weight on a tie, then keep ready-queue order. No timer banks credits and no running work is preempted.

This is a bounded work-count window. It ages by starts and persists across pauses until old entries roll off. It gives short bursts a chance to compete with repeating borrowers. It can reduce extra completions for sustained senders. It does not guarantee a particular number of borrowed workers or identical response rates. The window is a design choice. Its optimal size depends on workload. The ring and counters add O(workers + tenants) space and amortized O(1) updates. Selection still scans the ready tenants. Expired and cancelled jobs spend no turn.

The debug log now records anonymous ready peers and recent service at each start. The offline audit reconstructs the window, checks the winner against each recorded peer and validates the [existing weighted access rules](../demo/replay_tiers.py). An alternate winner at a particular instant does not imply a net extra success. A different choice would also change subsequent worker availability.

## Measurement protocol

The original **22.15/s** was the fastest previous updated trial. Both previous trials together averaged 22.01/s. A two-run t02 count and a one-run throughput peak measure different things. Here the new controls use `ff3f17e` and the previous driver. Trial order was control, updated, updated, control. A timing failure in the second updated trial prompted one more run of the identical updated binary. The repeat remains separate from the original four trials.

Each trial on the 8 GB M1 Mac used Docker Desktop, a fresh DynamoDB Local container (512 MiB limit, 256 MiB JVM heap, no Docker CPU quota), the same preflight, ten tenants, 16 workers and five 700-offer bursts. Seeds alternate 317 and 829 starting with 317. The queue budget is 150 ms. Each burst has two seconds of warm-up and 12 measured seconds. Rates count timely steady responses over 60 seconds per trial. Success counts, raw gap events and light completions include warm-up. A trial passes the existing timing check only when every tenant's steady p95 driver lag is at most 20 ms in every burst. A timing failure does not invalidate what clients experienced.

## Measured outcomes

[Interactive comparison](../demo/evidence/turns/comparison.html) · [Independent replay](../demo/replay_turns.py)

| Trial | Timely/s | All timely | t02 / 280 | t02 loans | Light / 140 | Raw gaps | Timely p95, ms | Worst driver p95, ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| [before1](../demo/evidence/turns/before1/report.json) | 21.80 | 1,574 | 100 | 66 | 140 | 0 | 773 | 13 |
| [after1](../demo/evidence/turns/after1/report.json) | 22.18 | 1,602 | 114 | 84 | 140 | 0 | 764 | 9 |
| [after2](../demo/evidence/turns/after2/report.json) | 21.00 | 1,506 | 110 | 81 | 139 | 2 | 858 | 227 |
| [before2](../demo/evidence/turns/before2/report.json) | 22.18 | 1,601 | 102 | 70 | 140 | 0 | 764 | 5 |
| [repeat](../demo/evidence/turns/repeat/report.json) | 22.12 | 1,599 | 114 | 83 | 140 | 0 | 759 | 5 |

- **All four original trials.** t02 rose from 202 to **224 of 560**. First-slot starts fell from 66 to 59 and borrowed starts rose from 136 to 165. Its queue expiries fell from 358 to 336. With warm-up excluded, t02 rose from 177 to 191. The gateway averaged 21.99 then 21.59 timely responses/s. The first pair alone rose from 21.80 to 22.18/s.
- **Matched bursts.** In after2, bursts two and four exceeded the existing 20 ms per-tenant p95 driver lag limit at 227 and 23 ms. Excluding those positions on both sides leaves 96 seconds per version and rates of 22.19 and 21.97/s. This comparison still includes burst one of after2, with the t03 gap.
- **Including the repeat.** The three updated trials combined delivered 21.77/s with 338 t02 completions out of 840 offers. Across the two complete updated trials meeting the timing limit, throughput was 22.15/s with 228 t02 successes out of 560 offers and zero raw start gaps.
- **Service and accounting.** Across 17,500 offers there were no missing client responses, no continuously queued tenants without a worker for a full second, no violations of protected first slots, no outstanding holds and no billing mismatches. One light offer missed in after2. Every light tenant still met the original access tests.

### Who gained and who yielded capacity

The two original updated runs recorded 446 and 402 starts where contenders competed for loans. In each run t02 won 29 times while a ready peer had a lower active-to-weight ratio. This measures where the new ordering mattered at that instant. It cannot forecast what would have happened to the rest of the burst under another policy.

| Tenant | Tier | Controls | Updated | Change | Updated with timing check¹ |
|---|---|---:|---:|---:|---:|
| t00 | Basic | 443 | 417 | -26 | 437 |
| t01 | Basic | 140 | 140 | +0 | 140 |
| t02 | Basic | 202 | 224 | +22 | 228 |
| t03 | Pro | 279 | 281 | +2 | 284 |
| t04 | Enterprise | 555 | 525 | -30 | 546 |
| t05 | Basic | 144 | 189 | +45 | 192 |
| t06 | Basic | 140 | 139 | -1 | 140 |
| t07 | Basic | 189 | 212 | +23 | 219 |
| t08 | Pro | 461 | 415 | -46 | 425 |
| t09 | Enterprise | 622 | 566 | -56 | 590 |

¹ The last column uses after1 plus repeat, the two updated trials meeting the timing limit. The change column uses after1 plus after2 versus the original controls. Both controls passed the timing check.

Even on the timing-valid comparison, t00, t04, t08 and t09 lost 6, 9, 36 and 32 responses, while t02, t03, t05 and t07 gained 26, 5, 48 and 30. t02 gained 31 borrowed starts and lost five first-slot starts. The two light tenants stayed at 140 each. The access checks protect minimum service and do not guarantee that every tenant improves.

### Did the original gap disappear?

In the first updated trial, t02 completed the 4,369 and 4,385 ms offers, with 7 ms of settlement each. Both fresh controls completed those offers too. The historical gap did not recur at that point. This is evidence that the old gap was timing-sensitive and cannot be attributed solely to the old scheduler.

In after2, t03 recorded 1,028 ms between demand and a new start in burst one, including 770 ms of empty queue time. In burst two, t02 recorded 1,067 ms while two calls were active at detection, in the same burst as the 227 ms driver lag. Neither qualified as continuous lack of service. The monitor, driver, provider script, deadlines and accounting rules were unchanged.

## Reproduce on an 8 GB Mac

Use a checkout containing commit `ff3f17e`, Rust 1.94, Python 3.9+, Docker Desktop, curl and OpenSSL. Run from the root, keep the lid open and avoid other benchmark runs. The lab needs ports 19100 and 19101 free. The same load generator serves both binaries. The measurement probe uses a disposable database per trial. Startup verification has a separate table, process and receipt journal.

```sh
export CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0
mkdir -p .local
run=$(mktemp -d "$PWD/.local/turns.XXXXXX")
mkdir "$run/base"
git archive ff3f17e | tar -x -C "$run/base"
cargo build --locked --manifest-path "$run/base/Cargo.toml" --target-dir "$run/base-target" --bins
old="$run/base-target/debug/rust-inference-gateway"
cargo build --locked --bins
docker compose -f observability/compose.yaml up -d prometheus grafana
for name in before1 after1 after2 before2 repeat; do
  case "$name" in
    before*) binary="$old" ;;
    after*|repeat) binary=target/debug/rust-inference-gateway ;;
  esac
  caffeinate -i python3 demo/dispatch_probe.py "$run/$name" --binary "$binary" --tuned --preflight
done
python3 demo/replay_turns.py "$run"
```

Replay the committed traces without Docker or Rust.

```sh
python3 demo/replay_turns.py
python3 -m unittest discover -s demo -p test_turns.py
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
