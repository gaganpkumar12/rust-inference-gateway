"""Replay the Bedrock recovery drill through signed loopback AWS service fixtures."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
from threading import Lock
import time
from urllib.parse import unquote

from bedrock_recovery import MODEL, PROMPT, STREAM, check, inspect_attempt, response_witness, snapshot, start
from harness import Lab, QuietHandler, raw_json, request, serve, until

ACCOUNT = "123456789012"
GATEWAY_ROLE = f"arn:aws:iam::{ACCOUNT}:role/local-gateway"
LOG_GROUP = "/bedrock/local-drill/invocations"
PROVIDER_ID = "local-bedrock-invocation-1"


class AwsFixture:
    def __init__(self, stack):
        self.lock = Lock()
        self.receipt = None
        self.invocations = 0
        self.lookups = 0
        self.trusted = False
        fixture = self

        class Runtime(QuietHandler):
            def do_POST(self):
                if "/bedrock/aws4_request" not in self.headers.get("Authorization", ""):
                    self.send(403)
                    return
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                path = unquote(self.path)
                headers = (("content-type", "application/json"), ("x-amzn-requestid", PROVIDER_ID))
                if path == f"/model/{MODEL}/count-tokens":
                    self.send(200, raw_json({"inputTokens": 12}), headers)
                    return
                if path != f"/model/{MODEL}/converse" or body["inferenceConfig"]["maxTokens"] != PROMPT["max_tokens"]:
                    self.send(400)
                    return
                response = {
                    "output": {"message": {"role": "assistant", "content": [{"text": "Ready."}]}},
                    "usage": {"inputTokens": 12, "outputTokens": 2, "totalTokens": 14},
                    "stopReason": "end_turn", "metrics": {"latencyMs": 3},
                }
                with fixture.lock:
                    fixture.invocations += 1
                    fixture.receipt = {
                        "schemaType": "ModelInvocationLog", "schemaVersion": "1.0",
                        "timestamp": datetime.now(timezone.utc).isoformat(),
                        "accountId": ACCOUNT, "region": "us-east-1", "modelId": MODEL,
                        "operation": "Converse", "requestId": PROVIDER_ID,
                        "requestMetadata": body["requestMetadata"],
                        "input": {"inputTokenCount": 12},
                        "output": {"outputTokenCount": 2, "outputBodyJson": response},
                    }
                self.send(200, raw_json(response), headers)

        class Logs(QuietHandler):
            def do_POST(self):
                if ("/logs/aws4_request" not in self.headers.get("Authorization", "")
                        or self.headers.get("x-amz-target") != "Logs_20140328.FilterLogEvents"):
                    self.send(403)
                    return
                query = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                with fixture.lock:
                    receipt = fixture.receipt
                    allowed_filter = f'{{ $.requestMetadata.gateway_attempt = "{receipt["requestMetadata"]["gateway_attempt"]}" }}' if receipt else None
                    if (query["logGroupName"] != LOG_GROUP or query["logStreamNames"] != [STREAM]
                            or query["filterPattern"] != allowed_filter):
                        self.send(400)
                        return
                    fixture.lookups += 1
                    role = "local-gateway" if fixture.trusted else "local-gateway-untrusted"
                    record = {**receipt, "identity": {"arn": f"arn:aws:sts::{ACCOUNT}:assumed-role/{role}/fixture"}}
                event = {"logStreamName": STREAM, "message": json.dumps(record)}
                self.send(200, raw_json({"events": [event, event]}), (("content-type", "application/x-amz-json-1.1"),))

        self.runtime = serve(stack, Runtime)
        self.logs = serve(stack, Logs)

    def allow_trusted_record(self):
        with self.lock:
            self.trusted = True


def main():
    with Lab() as lab:
        mock = AwsFixture(lab.stack)
        card = json.loads((Path(lab.env["PRICE_CARD"])).read_text())
        now = int(time.time())
        card.update(version="mock-bedrock-drill-v1", model=MODEL, provenance="https://example.invalid/fixture",
                    activates_at=now - 60, expires_at=now + 3600)
        env = {
            **lab.env, "PROVIDER": "bedrock", "BEDROCK_DRILL_LOCAL": "1",
            "BEDROCK_DRILL_RUNTIME_URL": mock.runtime, "BEDROCK_DRILL_LOGS_URL": mock.logs,
            "BEDROCK_INVOCATION_LOG_GROUP": LOG_GROUP, "BEDROCK_GATEWAY_ROLE_ARN": GATEWAY_ROLE,
            "PRICE_CARD_JSON": json.dumps(card), "PROVIDER_TIMEOUT_MS": "1200",
            "LIVE_QUOTA_JSON": json.dumps({
                "requests_per_minute": 4, "tokens_per_minute": 1000, "tokens_per_day": 1000, "output_token_weight": 1,
            }),
            "RUST_LOG": "info",
        }
        old_base, old, log = start(lab.stack, lab.binary, env, lab.dir, "gateway", "local", "original", drop=True)
        lane = "/v1/admin/tenants/a/lanes/0"
        before = snapshot(old_base, lane, lab.tokens["ops"])
        period = str(before["current"])
        initial = before["periods"][period]
        key = "local-bedrock-recovery"
        code, pending = request(old_base, "/v1/inference", lab.tokens["a"], PROMPT, key)
        check(code == 202, f"expected timeout HTTP 202, got {code}")
        status_url = pending["status_url"]
        _, held = inspect_attempt(old_base, status_url, lab.tokens["a"])
        attempt_id = held["attempt_id"]
        check(held["phase"] == "ambiguous" and held["slot_held"] and held["cost"]["state"] == "held",
              "timeout must preserve the hold and slot")
        check(response_witness(log, attempt_id) == PROVIDER_ID, "gateway must witness exactly the mock invocation")
        old.kill()
        old.wait(timeout=10)
        new_base, new, _ = start(lab.stack, lab.binary, env, lab.dir, "gateway", "local", "replacement")
        code, replay = request(new_base, "/v1/inference", lab.tokens["a"], PROMPT, key)
        check(code == 202 and pending["request_id"] == replay["request_id"], "replay must stay on the existing attempt")
        _, durable = inspect_attempt(new_base, status_url, lab.tokens["a"])
        check(durable["attempt_id"] == attempt_id and durable["cost"]["state"] == "held" and durable["slot_held"],
              "restart released or replaced the funded attempt")
        staged = snapshot(new_base, lane, lab.tokens["ops"])
        check(staged["active_slots"] == 1 and staged["periods"][period]["held"] == held["quote_units"],
              "restart did not preserve the actual lane reservation")
        forged = {"correlation": attempt_id, "provider_id": PROVIDER_ID, "ended": True, "outcome": {"type": "proven_zero"}}
        code, _ = lab.admin(f"a/attempts/{attempt_id}/evidence", forged, "POST")
        check(code == 403, "manual evidence must be rejected even with an evidence-scoped operator token")
        start(lab.stack, lab.binary, env, lab.dir, "reconciler", "local", "reconciler")
        until(lambda: mock.lookups >= 2, seconds=30)
        _, untrusted = inspect_attempt(new_base, status_url, lab.tokens["a"])
        check(untrusted["slot_held"] and untrusted["cost"]["state"] == "held",
              "an invocation record from the wrong role released a hold")
        mock.allow_trusted_record()

        def settled():
            current, attempt = inspect_attempt(new_base, status_url, lab.tokens["a"])
            if current["canonical_attempt_id"] == attempt_id and attempt["cost"]["state"] == "charged":
                return attempt

        final = until(settled, seconds=35)
        charge = final["cost"]["amount"]
        after = snapshot(new_base, lane, lab.tokens["ops"])
        final_balance = after["periods"][period]
        check(charge == 16 and final_balance["settled"] == initial["settled"] + 16
              and final_balance["available"] == initial["available"] - 16 and final_balance["held"] == 0
              and after["active_slots"] == 0 and not final["slot_held"],
              "trusted duplicated log delivery must settle and release exactly once")
        code, result = request(new_base, "/v1/inference", lab.tokens["a"], PROMPT, key)
        check(code == 200 and result["result"]["attempt_id"] == attempt_id and mock.invocations == 1,
              "replay must return the canonical result from one provider invocation")
        report = {
            "environment": "DynamoDB Local and signed loopback Bedrock/CloudWatch fixtures",
            "bedrock_contacted": False, "timeout_http": 202, "gateway_pids": [old.pid, new.pid],
            "manual_evidence_http": 403, "wrong_role_preserved_hold_and_slot": True,
            "request_id": pending["request_id"], "attempt_id": attempt_id, "provider_request_id": PROVIDER_ID,
            "canonical_attempt_id": result["result"]["attempt_id"], "provider_invocations": mock.invocations,
            "final_charge_units": charge, "before": initial, "after_restart": staged["periods"][period],
            "after_automatic_recovery": final_balance, "slots_after_restart": staged["active_slots"],
            "slots_after_recovery": after["active_slots"], "duplicate_terminal_receipts": 2,
        }
        output = Path(os.getenv("EVIDENCE_DIR", "evidence")) / "bedrock-recovery-local.json"
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps(report, indent=2))
        print(output)


if __name__ == "__main__":
    main()
