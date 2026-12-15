# Verification results

The gateway and stub ran as separate local processes against DynamoDB Local. The gateway used the ordinary DynamoDB transaction and conditional-write implementation. No AWS resources were provisioned during verification.

| Check | Result |
| --- | --- |
| Default local binaries | Built with Cargo and the checked-in lockfile |
| Live adapter and cloud telemetry | Rust all-feature type and Clippy checks passed |
| Accounting | 4 tests passed, including the independent 1,000-unit trace and 100 seeded operation histories |
| Full HTTP and storage acceptance | 11 tests passed against DynamoDB Local |
| Cross-process contention | Exactly 2 funded attempts and 2 provider sends from 100 simultaneous callers |
| Driver smoke | 60 offered requests, 60 distinct successful results matched to charged canonical attempts and provider receipts |
| Escrow fixtures | Two tenant home cells passed the disjoint funding check |
| Compose and Terraform | Compose configuration, Terraform formatting and Terraform validation passed |

[Acceptance log](acceptance.log) · [Driver summary](driver-summary.json)

## Bedrock evidence intake and restart

The [local recovery drill](../demo/evidence/README.md#automatic-bedrock-style-recovery-with-local-services) uses the AWS SDK, a real gateway restart, DynamoDB Local and signed loopback provider and log fixtures. Both log-source tests passed, including pagination, duplicate delivery and conflicting evidence. The [Bedrock sandbox runbook](../runbooks/bedrock-recovery.md) records the separate live qualification step.

## Noisy-neighbor experiment

Tenant B offered 12 requests/sec in both phases. Tenant A added a 65 requests/sec burst, including scripted delay and throttles. Each comparison window measured 96 scheduled B requests after warming the route.

| Tenant B | Alone | With tenant A |
| --- | ---: | ---: |
| Completed | 85 / 96 | 85 / 96 |
| Rejected | 11 | 11 |
| End-to-end p95 | 762 ms | 760 ms |
| Generator p95 scheduling lag | 8 ms | 5 ms |

The run retained 100% of baseline B goodput and stayed within the relative p95 target. Local p95 still exceeded the 100 ms fleet target. The local run used debug binaries, one host, and DynamoDB Local. An earlier Python-driven trial had substantial generator lag. The measured result above uses the native Rust generator.

[Fairness summary](local-fairness.json) · [Per-request samples](local-fairness-requests.jsonl)

## Guide checkpoints

| Rounds | Delivered or deferred |
| --- | --- |
| 01–05 | Built and verified locally, including restart, ambiguous charges, and one canonical result across separately billed attempts |
| 06 | Built and measured locally with tenant rate limits, bounded weighted queues and reserved workers |
| 07–08 | Added Terraform, telemetry, a digest-pinned deployment path, the Nova Micro adapter, and bounded cloud probes. AWS deployment and model contract checks are deferred until sandbox setup. |
| 09 | Rehearsed worker replacement and late evidence locally. The AWS point-in-time restore drill requires an isolated cell and its independently captured provider frontier. |
| 10–11 | Added an open-loop load generator, a spend model, static tenant home cells with disjoint grants, and an independent verifier. The small local driver run is recorded above. Paid capacity ramps and 1M/sec qualification are deferred. |
| 12 | Added soak and accounting gates. A batching prototype is conditional on measuring a write bottleneck. 5M/sec qualification is deferred. |

The cloud acceptance results to collect are listed in the [AWS and capacity runbook](../runbooks/aws-and-scale.md). The ordinary local build uses the network stub. The AWS image uses explicit Cargo features for telemetry and Bedrock.
