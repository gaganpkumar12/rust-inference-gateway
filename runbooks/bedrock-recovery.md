# Bedrock timeout and restart drill

The gateway puts its durable attempt UUID in Bedrock Converse `requestMetadata.gateway_attempt`. The reconciler uses its IAM identity to read the dedicated CloudWatch Logs group and the Bedrock delivery stream. It checks the log schema, account, Region, model, gateway role, dispatch time and attempt UUID. A successful terminal Converse record must include matching token counts and a complete response. The existing settlement transaction applies that observation and records the provider request ID. Missing, incomplete, contradictory or untrusted records leave the unresolved reservations in place. Application logs report identifiers and status. Bedrock invocation logging itself can contain prompts and responses. [Bedrock invocation log format](https://docs.aws.amazon.com/bedrock/latest/userguide/model-invocation-logging.html) · [Converse request metadata](https://docs.aws.amazon.com/bedrock/latest/userguide/cost-mgmt-request-metadata.html)

## Rehearse locally

Start DynamoDB Local and run the same recovery path with signed loopback Bedrock and CloudWatch fixtures:

```sh
docker compose up -d --wait dynamodb
make bedrock-recovery-local
```

An existing Java-based DynamoDB Local instance works as well. Set `DYNAMODB_ENDPOINT` to its literal loopback URL, for example `http://127.0.0.1:8127`, before running the Make target.

The drill uses real gateway and reconciler processes and the actual DynamoDB transaction path. It kills the original process after a witnessed mock provider response is discarded, then verifies that an evidence-scoped operator request and a log from the wrong IAM role both leave the hold intact. Two copies of the trusted fixture record settle the single charge and release the slot. The result is written to `evidence/bedrock-recovery-local.json`. The test build uses fake AWS credentials and accepts only explicit loopback endpoints for DynamoDB, Bedrock and CloudWatch. No AWS account or live model is used.

## Prepare the approved sandbox

1. Use an isolated account and Region with synthetic prompts, an appropriate secret-handling policy, a dated Nova Micro price card, and a budget for one Converse request plus its CountTokens call and sandbox resources. Use a dedicated DynamoDB table, one tenant, one lane and one slot. Keep any other gateways and reconcilers on that table stopped during the drill. The standard gateway image uses `live-bedrock` without the drill feature.
2. The Bedrock Terraform cell provisions the dedicated log group, an AWS Bedrock delivery role scoped to its invocation stream and a separate reconciler role with `logs:FilterLogEvents` on that group. Configure invocation logging only after the sandbox account owner reviews the current settings. The setting is shared by Bedrock invocations in that account and Region. The command below uses the prepared Terraform output and requires an approved sandbox control profile. Preserve the previous configuration if it exists and restore it when finished. [CloudWatch Logs permissions](https://docs.aws.amazon.com/AmazonCloudWatch/latest/logs/permissions-reference-cwl.html)

```sh
aws --profile "$BEDROCK_CONTROL_AWS_PROFILE" --region "$AWS_REGION" \
  bedrock get-model-invocation-logging-configuration
terraform -chdir=infra output -json bedrock_invocation_logging_config > sandbox-invocation-logging.json
aws --profile "$BEDROCK_CONTROL_AWS_PROFILE" --region "$AWS_REGION" \
  bedrock put-model-invocation-logging-configuration \
  --logging-config file://sandbox-invocation-logging.json
```

3. Keep log writes scoped to the Bedrock delivery role. Review account-level IAM grants for the group. Use separate CLI profiles for the gateway task role and the reconciler task role. For a local runner that assumes the Terraform task roles, supply the optional exact same-account `sandbox_drill_principal_arn` and give that identity `sts:AssumeRole` on those two roles. Omit the optional trust from ordinary deployments. When using SSO, the AWS CLI can export temporary credentials through a `credential_process` source profile for the Rust applications. Use HTTPS issuer/JWKS settings and obtain separate application JWTs for the test tenant and the operator.
4. Register the price card and quota, and provision the tenant's single lane through the ordinary operator API. The lane must have zero active slots and zero held credits immediately before the drill. Turn off that setup gateway and any existing reconciler before starting the local runner.

## Run one paid invocation

Set the existing live gateway configuration variables for `PRICE_CARD` or `PRICE_CARD_JSON`, `LIVE_QUOTA` or `LIVE_QUOTA_JSON`, the routing file, HTTPS issuer/JWKS, Region and DynamoDB table. Set these sandbox variables before running the command.

| Variable | Value |
| --- | --- |
| `APPROVED_LIVE` | `1` for this specific authorized sandbox run |
| `AWS_PROFILE` | Named profile for the configured gateway IAM role |
| `BEDROCK_RECONCILER_AWS_PROFILE` | Named profile for the separate reconciler IAM role |
| `BEDROCK_CONTROL_AWS_PROFILE` | Named profile with read access to Bedrock invocation logging configuration |
| `BEDROCK_SANDBOX_ACCOUNT` | Approved 12-digit AWS account |
| `BEDROCK_GATEWAY_ROLE_ARN` | Terraform `bedrock_gateway_role_arn` output |
| `BEDROCK_INVOCATION_LOG_GROUP` | Log group in the invocation logging config |
| `DRILL_TENANT` | Dedicated one-lane tenant |
| `DRILL_MAX_BUDGET_UNITS` | Approved maximum for the tenant's configured credit budget |
| `GATEWAY_JWT`, `GATEWAY_OPERATOR_JWT` | Tenant and operator JWTs supplied in the environment |

```sh
cargo build --locked --features bedrock-drill --bin rust-inference-gateway
make bedrock-recovery
```

The runner submits one new logical request. The drill build deliberately discards the real successful Bedrock response inside the gateway adapter. The normal caller deadline expires, and the gateway returns HTTP 202 with the credits and execution slot retained. The runner kills that gateway, starts a replacement, verifies that replay still sees the same funded attempt, and then starts the reconciler. It checks that one matching AWS request ID appears in the dedicated log stream, the canonical result is available, the slot is released and the ledger moved exactly one usage charge. The synthetic fault runs only in an explicitly approved loopback gateway built with `bedrock-drill`.

The sanitized report goes under `evidence/` or `EVIDENCE_DIR`. It contains the attempt ID, provider request ID, gateway PIDs and ledger snapshots. Keep the entry for an unresolved drill attempt until evidence is available. The runner stops its spawned processes on exit and never submits a new attempt to compensate for an ambiguous one. Keep the reconciler deployed before removing logging if in-flight evidence still needs to be collected.

An eight-second gateway timeout and a four-minute evidence wait are drill settings. Delivery delay, provider API latency and supported logging payloads must be measured in the sandbox.
