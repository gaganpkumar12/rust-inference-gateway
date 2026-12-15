"""Live billing and cross-replica proofs using the local test issuer and provider."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from harness import Lab, until


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def emit(label, **data):
    print(f"\n{label}", flush=True)
    balance_fields = ("available", "held", "settled", "overage", "active_slots", "slot_limit")
    for field, value in data.items():
        if field not in balance_fields:
            print(f"  {field.replace('_', ' '):22} {value}", flush=True)
    available, held, settled, overage, active, total = (data[field] for field in balance_fields)
    print(f"  Ledger                 {available} available | {held} held | {settled} settled | {overage} overage", flush=True)
    print(f"  Slots                  {active}/{total} active", flush=True)


def checkpoint(enabled, message):
    if enabled and sys.stdin.isatty():
        input(f"\n{message}  Press Enter. ")


def lane(lab, tenant="a", index=0):
    code, snapshot = lab.admin(f"{tenant}/lanes/{index}")
    check(code == 200, f"lane snapshot returned HTTP {code}: {snapshot}")
    balance = snapshot["periods"][str(snapshot["current"])]
    check(balance["available"] + balance["held"] + balance["settled"] == snapshot["limits"]["budget"], "ledger conservation failed")
    check(balance["overage"] == 0, "ledger reported overage")
    return {**balance, "active_slots": snapshot["active_slots"], "slot_limit": snapshot["limits"]["slots"]}


def spotlight(step):
    prompt, key = "late showcase", "interview-spotlight"
    with Lab() as lab:
        code, _ = lab.admin("a/lanes/0", {"generation": 1, "budget_units": 60, "slots": 2}, "PUT")
        check(code == 200, f"test budget update returned HTTP {code}")
        endpoint, worker = lab.start_gateway()
        emit("1. Before the call", **lane(lab))
        checkpoint(step, "The stub will take 2.5 seconds. The gateway waits 0.6 seconds.")
        code, pending = lab.infer(key, prompt, base=endpoint)
        check(code == 202, f"expected a pending response, got HTTP {code}: {pending}")
        worker.kill()
        worker.wait(timeout=5)
        code, status = lab.status(pending)
        check(code == 200 and len(status["attempts"]) == 1, "replacement could not see the funded attempt")
        attempt = status["attempts"][0]
        attempt_id = attempt["attempt_id"]
        held = lane(lab)
        check(attempt["slot_held"] and attempt["cost"]["state"] == "held", f"lost reservation: {attempt}")
        check((held["available"], held["held"], held["settled"], held["active_slots"]) == (24, 36, 0, 1), f"unexpected hold: {held}")
        check(lab.sent() == {attempt_id}, "expected exactly one physical invocation")
        emit("2. Timeout and gateway killed", http=202, failed_pid=worker.pid, request_id=pending["request_id"],
             attempt_id=attempt_id, phase=attempt["phase"], quote=attempt["quote_units"], provider_sends=1, **held)

        checkpoint(step, "A replica takes over HTTP traffic. One slot is still free.")
        code, same = lab.infer(key, prompt)
        check(code == 202 and same["request_id"] == pending["request_id"], "same-key request did not reuse the pending attempt")
        deny, body = lab.infer("interview-next", "test", cap=15)
        check(deny == 429 and body["error"]["code"] == "budget_denied", f"expected a budget denial, got {deny}: {body}")
        check(lab.sent() == {attempt_id}, "replay or denied request invoked the provider")
        emit("3. Same key stays pending and new work is denied", same_key_http=code, fresh_key_http=deny,
             reason=body["error"]["code"], fresh_quote=31, provider_sends=1, **held)

        checkpoint(step, "Start reconciliation and let the worker read the stub's recorded usage.")
        lab.process("reconciler")

        def resolved():
            code, value = lab.status(pending)
            check(code == 200, f"unexpected status during reconciliation: {code} {value}")
            return value["canonical_attempt_id"] == attempt_id

        until(resolved, seconds=15)
        code, completed = lab.infer(key, prompt)
        check(code == 200 and completed["result"]["attempt_id"] == attempt_id, "canonical response changed attempt")
        _, final = lab.status(completed)
        charge = final["attempts"][0]["cost"]
        settled = lane(lab)
        check(charge == {"state": "charged", "amount": 28}, f"unexpected charge: {charge}")
        check((settled["available"], settled["held"], settled["settled"], settled["active_slots"]) == (32, 0, 28, 0), f"unexpected settlement: {settled}")
        evidence = json.loads((lab.journal / f"{attempt_id}.json").read_text())
        for _ in range(2):
            code, _ = lab.admin(f"a/attempts/{attempt_id}/evidence", evidence, "POST")
            check(code == 204, f"duplicate evidence returned HTTP {code}")
        check(lane(lab) == settled, "evidence replay changed the ledger")
        check(lab.infer(key, prompt) == (200, completed), "canonical replay changed")
        check(lab.sent() == {attempt_id}, "settlement replay invoked the provider")
        emit("4. Late usage settled once", http=200, canonical_attempt=completed["result"]["attempt_id"],
             result=completed["result"]["text"], actual_charge=28, released_credits=8,
             identical_evidence_replays=2, provider_sends=1, **settled)
        code, final_call = lab.infer("interview-next", "test", cap=15)
        check(code == 200 and lab.sent() == {attempt_id, final_call["result"]["attempt_id"]},
              "released credits did not fund the previously denied request exactly once")
        emit("5. Previously denied request succeeds", http=200, provider_sends=2, **lane(lab))


def burst(step):
    with Lab() as lab, ThreadPoolExecutor(100) as workers:
        replica, process = lab.start_gateway()
        initial = lane(lab)
        check(initial["active_slots"] == 0, "expected an empty lane")
        emit("Ready for contention", requests=100, gateway_processes=2, second_pid=process.pid, **initial)
        checkpoint(step, "Submit 100 distinct requests whose provider outcomes stay unresolved.")
        results = list(workers.map(lambda i: lab.infer(f"interview-race-{i}", "unresolved test",
                                                       base=replica if i % 2 else lab.gateway), range(100)))
        statuses = Counter(code for code, _ in results)
        check(statuses == {202: 2, 429: 98}, f"expected two admissions and 98 rejections, got {statuses}")
        admitted = {lab.status(body)[1]["attempts"][0]["attempt_id"] for code, body in results if code == 202}
        check(admitted == lab.sent(), f"provider receipts and durable attempts differ: {admitted}")
        balance = lane(lab)
        check(balance["active_slots"] == 2 and balance["held"] == 72, f"unexpected slot or credit state: {balance}")
        emit("Cross-replica invariant passed", funded=2, denied=98, provider_sends=len(admitted),
             attempt_ids=sorted(admitted), **balance)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=("spotlight", "burst"), nargs="?", default="spotlight")
    parser.add_argument("--step", action="store_true", help="pause at presenter checkpoints")
    args = parser.parse_args()
    {"spotlight": spotlight, "burst": burst}[args.scenario](args.step)


if __name__ == "__main__":
    main()
