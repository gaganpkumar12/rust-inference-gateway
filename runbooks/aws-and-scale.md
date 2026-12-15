# AWS and capacity qualification

## Personal sandbox

Run the local suite first. The paid setup requires a sandbox account, an authenticated AWS CLI profile, a Region, an ACM certificate/domain, an HTTPS issuer/JWKS, a Secrets Manager secret containing a random stub service token, and an approved spend ceiling. Cloud resources remain off until you decide to provision them.

1. Review a separate Terraform state per cell. Use remote state and locking if collaborating. Supply the values in `infra/variables.tf`. Bootstrap the ECR repository with `-target=aws_ecr_repository.gateway` and push the image built with `--build-arg CARGO_FEATURES=cloud-telemetry`. Use the immutable image digest for the cell's full plan. Supply a pinned multi-architecture ADOT collector image digest accessible from Fargate.
2. Set `provider_mode=stub`, inject the synthetic price card and reviewed routing file as JSON, and limit `ingress_cidrs` to the generator/operator source ranges. Use `python3 bench/escrow.py fixtures/escrow.example.json` to verify global ceilings across cell manifests before applying reviewed cell plans.
3. Once the cell is healthy, create each lane with the operator PUT route. The manifest caps allocation to that lane. Route each tenant to its one configured home cell. Keep lane count and shard count stable for that table.
4. Use the ACM hostname with `GATEWAY_URL` and supply the application tenant JWT in `GATEWAY_JWT`. Run `make smoke-aws-stub`. Save CloudWatch latency, reconciliation age, ECS deployment history, and actual DynamoDB consumed capacity. Set `RUST_LOG=info,rust_inference_gateway=trace` only for a short sample when you need per-operation capacity.
5. Check role permissions and drain behavior. The stub role mounts only its encrypted provider journal and has no Bedrock permissions. Use `gateway_count=0` to stop admission before retiring the demo. Preserve the exported ledger before removing deletion protection for a separately approved table teardown. Review NAT, ALB and EFS charges even when tasks are idle.

Account-specific Terraform planning and real service smoke are AWS acceptance checks. `terraform validate` checks configuration locally.

## Nova Micro contract

Build a separate image with `--build-arg CARGO_FEATURES=live-bedrock,cloud-telemetry`. Deploy it in a separate least-privilege cell using `provider_mode=bedrock`. Supply `allow_live_bedrock=true`, the dated Region-specific price card and an independently verified quota allocation. The runtime requires a fresh price card and fails closed if CountTokens fails.

The price card uses integer units with exact rational per-token rates and a billing quantum. Calculate the conversion from your selected billing unit and verify every billed dimension for text-only `amazon.nova-micro-v1:0` before activation. The same normalized message goes to CountTokens and Converse. The app debits the verified per-cell minute and day quota before dispatch and pins that quota in the cell ledger. Keep external users of the account below separately allocated quotas.

1. Verify model availability, on-demand invocation mode, CountTokens and Converse permissions, quota burn rate, price and output cap in the specific Region. Use a cutoff and safety margin before testing.
2. Set `GATEWAY_URL`, `GATEWAY_JWT`, `APPROVED_LIVE=1`, `LIVE_PROBE_RPM`, `LIVE_PROBE_TPM`, `LIVE_PROBE_DAILY_TOKENS` and a conservative `LIVE_PROBE_TOKEN_CEILING` that includes both quota-counted dimensions. Start with `LIVE_PROBE_COUNT=1 make demo-live`. After approval and a successful contract check, run the bounded default 100 calls.
3. Verify Bedrock request metadata joins the funded attempt in your restricted invocation records. Use only synthetic prompts if enabling account-level invocation logging. Confirm retention and remove demo logging when finished. The demo records API durations and gateway-accounted charge. Compare that provisional charge with restricted provider/billing evidence.

[AWS Nova Micro model card](https://docs.aws.amazon.com/bedrock/latest/userguide/model-card-amazon-nova-micro.html) · [Bedrock pricing](https://aws.amazon.com/bedrock/pricing/) · [Runtime quotas](https://docs.aws.amazon.com/bedrock/latest/userguide/quotas-runtime.html)

The [Bedrock timeout and restart drill](bedrock-recovery.md) exercises automatic settlement against the restricted invocation log group. It requires its own approved sandbox run.

## Stub-backed scale

The load driver uses open-loop scheduled arrivals, reusable HTTP connections and bounded in-flight work. Every sample records its scheduled send time, delay, response code and successful request/attempt identity. Use multiple calibrated generator hosts and align their clocks. Start with a representative local or AWS cell and use separate isolated uniform, skew and fault profiles.

- Ramp gradually through measured single-cell limits. Check p99, driver lag, DynamoDB conflicts and capacity, retained holds, exhausted lane grants, provider journal throughput and executor queue age. Plan separate cell allocations and enough headroom for one failure domain.
- Explain increased p95 and loss of goodput in the noisy-neighbor trial using queue, store and provider component timings. Repeat against Fargate and real DynamoDB.
- Use a unique run ID and generator ID per worker in the driver manifest. All workers in the same run share the scheduled start. Split quotas and approved traffic across targets using weights and real externally provisioned cells.
- Before each paid run, estimate both ordinary and transactional capacity, indexes, storage, logs, cross-AZ traffic, ALB, EFS, generators and every repeated window. Use `python3 bench/cost.py --help` for the model. Enter measured observations and current Region rates.
- Use three 30-minute steady windows after a 10-minute warm-up each and a two-hour soak. Record backlog and unresolved trends with timestamps. Provision a dedicated ledger per qualifying campaign and capture all DynamoDB export items plus every stub send receipt after fencing admission. Each receipt export is a plain text file with one attempt UUID per line. Treat a stub journal entry matching `*.duplicate.*` as a failed dispatch invariant. Client outputs are JSONL. The verifier checks unique canonical responses against true funded and charged attempts and the stub's receipt set. Partition raw exports by cell for parallel collection, preserve complete coverage and hashes, and size verifier scratch separately before a major run. The bundled offline verifier uses SQLite and should itself be profiled at the intended campaign size.
- Run `make bench-cell MANIFEST=driver.json SAMPLES=samples.jsonl` on each generator. Run `make bench-fleet PLAN=qualification.json` after collecting the independent artifacts. An example shape is under `fixtures/`. Use a fresh plan and endpoint for each environment.

A 1M/s or 5M/s statement requires passing evidence for the full requested rate. Capacity calculations are forecasts. The live Nova Micro test is a separate result. Consider lane-local reservation/settlement batching only after a measured single-cell bottleneck justifies it. Any batch must use separate attempt/request records and confirmed owner-fenced commit proof for each dispatch.
