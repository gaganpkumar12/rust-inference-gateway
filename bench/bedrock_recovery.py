"""Prove one real Bedrock invocation can settle automatically after a gateway timeout and restart."""
from contextlib import ExitStack
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
from harness import port, request, until

STREAM = "aws/bedrock/modelinvocations"
MODEL = "amazon.nova-micro-v1:0"
PROMPT = {"prompt": "Reply with the single word ready.", "max_tokens": 8}
WITNESS = "sandbox dropped a completed Bedrock response"


def check(ok, message):
    if not ok:
        raise RuntimeError(message)


def keys(*names):
    for name in names:
        check(os.getenv(name), f"Set {name} in the sandbox environment")
    return [os.environ[name] for name in names]


def aws(profile, region, *command):
    output = subprocess.check_output(
        ["aws", "--no-cli-pager", "--output", "json", "--region", region, "--profile", profile, *command],
        text=True, timeout=50,
    )
    return json.loads(output)


def start(stack, binary, base_env, directory, role, profile, label, drop=False):
    address = f"127.0.0.1:{port()}"
    path = directory / f"{label}.log"
    output = stack.enter_context(path.open("w"))
    env = {
        **base_env, "AWS_PROFILE": profile, "LISTEN": address,
        "BEDROCK_DRILL_DROP_RESPONSE": "1" if drop else "0",
    }
    process = subprocess.Popen([binary, role], env=env, stdout=output, stderr=subprocess.STDOUT)

    def stop():
        if process.poll() is None:
            process.kill()
            process.wait(timeout=10)

    stack.callback(stop)
    endpoint = f"http://{address}"
    if role == "gateway":
        def ready():
            if process.poll() is not None:
                raise RuntimeError(f"{label} failed to start: {path.read_text(errors='replace')[-1200:]}")
            return request(endpoint, "/readyz", timeout=2)[0] == 200
        until(ready, seconds=25)
    return endpoint, process, path


def snapshot(endpoint, path, token):
    code, response = request(endpoint, path, token)
    check(code == 200, f"snapshot {path} returned HTTP {code}")
    return response


def inspect_attempt(endpoint, status, token):
    current = snapshot(endpoint, status, token)
    check(len(current["attempts"]) == 1, "expected exactly one funded attempt")
    attempt = current["attempts"][0]
    check(attempt["provider"] == "bedrock", "expected Bedrock attempt")
    return current, attempt


def response_witness(path, attempt_id):
    for line in path.read_text().splitlines():
        if not line.startswith("{"):
            continue
        fields = json.loads(line).get("fields", {})
        if fields.get("message") == WITNESS and fields.get("attempt_id") == attempt_id:
            return fields["provider_id"]
    raise RuntimeError("the deadline elapsed without a witnessed successful AWS response")


def main():
    check(os.getenv("APPROVED_LIVE") == "1", "Approval for an isolated live sandbox is required")
    check(shutil.which("aws"), "Install the AWS CLI and configure sandbox profiles")
    gateway_profile, reconciler_profile, control_profile, region, account, table = keys(
        "AWS_PROFILE", "BEDROCK_RECONCILER_AWS_PROFILE", "BEDROCK_CONTROL_AWS_PROFILE",
        "AWS_REGION", "BEDROCK_SANDBOX_ACCOUNT", "TABLE_NAME",
    )
    group, role_arn, tenant, jwt, operator, cap = keys(
        "BEDROCK_INVOCATION_LOG_GROUP", "BEDROCK_GATEWAY_ROLE_ARN", "DRILL_TENANT",
        "GATEWAY_JWT", "GATEWAY_OPERATOR_JWT", "DRILL_MAX_BUDGET_UNITS",
    )
    check(not any(name.startswith(("AWS_ENDPOINT_URL", "AWS_CONTAINER_CREDENTIALS")) or
                  name in {"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"} for name in os.environ),
          "use sandbox profiles without AWS endpoint or credential overrides")
    check(os.getenv("LOCAL_MODE") != "1" and not os.getenv("DYNAMODB_ENDPOINT"), "remove local gateway overrides")
    arn, partition, service, arn_region, role_account, resource = role_arn.split(":", 5)
    check(arn == "arn" and service == "iam" and not arn_region and role_account == account
          and resource.startswith("role/"), "gateway role must be in the approved account")
    role_prefix = f"arn:{partition}:sts::{account}:assumed-role/{resource.removeprefix('role/')}/"
    gateway_arn = aws(gateway_profile, region, "sts", "get-caller-identity")
    reconciler_arn = aws(reconciler_profile, region, "sts", "get-caller-identity")
    control = aws(control_profile, region, "sts", "get-caller-identity")
    check(all(x["Account"] == account for x in (gateway_arn, reconciler_arn, control)), "sandbox account mismatch")
    check(gateway_arn["Arn"].startswith(role_prefix) and not reconciler_arn["Arn"].startswith(role_prefix),
          "configure separate gateway and reconciler identities")
    logging = aws(control_profile, region, "bedrock", "get-model-invocation-logging-configuration")["loggingConfig"]
    check(logging.get("textDataDeliveryEnabled") is True
          and logging.get("cloudWatchConfig", {}).get("logGroupName") == group,
          "sandbox Bedrock invocation logging must target the approved group")
    check(int(cap) > 0, "set a positive approved ledger cap")
    routing_json = os.getenv("ROUTING_FILE_JSON")
    routing = json.loads(routing_json) if routing_json else json.loads(Path(keys("ROUTING_FILE")[0]).read_text())
    check(len(routing.get("tenants", {}).get(tenant, {}).get("lanes", [])) == 1,
          "the drill tenant must route to exactly one lane")
    aws(reconciler_profile, region, "logs", "filter-log-events",
        "--log-group-name", group, "--limit", "1", "--no-paginate",
        "--filter-pattern", '{ $.requestMetadata.gateway_attempt = "preflight-no-invocation" }')
    binary = Path(os.getenv("GATEWAY_BIN", str(Path(os.getenv("CARGO_TARGET_DIR", ROOT / "target")) / "debug" / "rust-inference-gateway"))).resolve()
    check(binary.is_file(), "build the gateway with --features bedrock-drill")
    env = {
        **os.environ, "PROVIDER": "bedrock", "ENABLE_LIVE_BEDROCK": "1",
        "PROVIDER_TIMEOUT_MS": "8000", "RUST_LOG": "info,rust_inference_gateway=debug",
    }
    lane_path = f"/v1/admin/tenants/{tenant}/lanes/0"
    key = f"bedrock-recovery-{uuid4()}"
    with TemporaryDirectory(prefix="bedrock-drill-") as directory, ExitStack() as stack:
        base, old, log = start(stack, binary, env, Path(directory), "gateway", gateway_profile, "original", drop=True)
        before = snapshot(base, lane_path, operator)
        period = str(before["current"])
        initial = before["periods"][period]
        check(0 < before["limits"]["budget"] <= int(cap) and before["limits"]["slots"] == 1
              and before["active_slots"] == 0 and initial["held"] == 0 and initial["overage"] == 0,
              "use a quiet dedicated one-lane tenant with one slot and an approved budget")
        code, pending = request(base, "/v1/inference", jwt, PROMPT, key, timeout=20)
        check(code == 202, f"expected the injected timeout to return HTTP 202, received {code}")
        status = pending["status_url"]
        _, held = inspect_attempt(base, status, jwt)
        check(held["phase"] == "ambiguous" and held["slot_held"] and held["cost"]["state"] == "held",
              "the timeout did not preserve both reservations")
        attempt_id = held["attempt_id"]
        provider_id = response_witness(log, attempt_id)
        old.kill()
        old.wait(timeout=10)
        replacement, new, _ = start(stack, binary, env, Path(directory), "gateway", gateway_profile, "replacement")
        check(request(replacement, "/v1/inference", jwt, PROMPT, key)[0] == 202, "replay should remain pending before reconciliation")
        _, still_held = inspect_attempt(replacement, status, jwt)
        check(still_held["attempt_id"] == attempt_id and still_held["slot_held"]
              and still_held["cost"]["state"] == "held", "restart changed the funded attempt or released its reservation")
        staged = snapshot(replacement, lane_path, operator)
        check(staged["active_slots"] == before["active_slots"] + 1
              and staged["periods"][period]["held"] == initial["held"] + held["quote_units"],
              "the funded reservation was not durable across restart")
        print(f"HTTP 202 retained credits and slot across restart ({old.pid} -> {new.pid}). Awaiting CloudWatch evidence.", flush=True)
        _, worker, _ = start(stack, binary, env, Path(directory), "reconciler", reconciler_profile, "reconciler")

        def recovered():
            check(worker.poll() is None, "reconciler stopped")
            current, attempt = inspect_attempt(replacement, status, jwt)
            if current["canonical_attempt_id"] == attempt_id:
                return attempt

        final = until(recovered, seconds=240)
        charge = final["cost"]["amount"]
        check(final["cost"]["state"] == "charged" and not final["slot_held"]
              and not final["mismatch"] and 0 < charge <= held["quote_units"], "invalid automatic settlement")
        landed = snapshot(replacement, lane_path, operator)
        numbers = landed["periods"][period]
        check(landed["active_slots"] == before["active_slots"]
              and numbers["held"] == initial["held"] and numbers["overage"] == initial["overage"]
              and numbers["settled"] == initial["settled"] + charge
              and numbers["available"] == initial["available"] - charge,
              "ledger did not move exactly one charge from held to settled")
        check(request(replacement, "/v1/inference", jwt, PROMPT, key)[0] == 200, "canonical replay failed")
        log_page = aws(reconciler_profile, region, "logs", "filter-log-events",
                       "--log-group-name", group, "--log-stream-names", STREAM,
                       "--filter-pattern", f'{{ $.requestMetadata.gateway_attempt = "{attempt_id}" }}')
        records = [json.loads(event["message"]) for event in log_page.get("events", [])]
        remote_ids = {record["requestId"] for record in records
                      if record.get("operation") == "Converse" and record.get("modelId") == MODEL
                      and record.get("accountId") == account and record.get("region") == region
                      and record.get("identity", {}).get("arn", "").startswith(role_prefix)
                      and record.get("requestMetadata", {}).get("gateway_attempt") == attempt_id}
        check(remote_ids == {provider_id}, f"expected one completed provider invocation, got {len(remote_ids)}")
        report = {
            "provider": MODEL, "region": region, "table": table, "request_id": pending["request_id"],
            "attempt_id": attempt_id, "canonical_attempt_id": attempt_id, "provider_request_id": provider_id,
            "distinct_matching_invocation_logs": len(remote_ids), "charge_units": charge, "usage": final["usage"],
            "before": initial, "after_restart_held": staged["periods"][period], "after_reconciliation": numbers,
            "gateway_pids": [old.pid, new.pid], "automatic_evidence": "CloudWatch Logs",
        }
        output = Path(os.getenv("EVIDENCE_DIR", "evidence")) / f"{key}.json"
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(report, indent=2) + "\n")
        print(output)


if __name__ == "__main__":
    main()
