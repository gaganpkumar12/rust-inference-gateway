"""End-to-end tests against DynamoDB Local or a compatible ephemeral test endpoint."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
from pathlib import Path
import socket
import subprocess
from threading import Event
import time
import unittest

from harness import Faults, Lab, request, until


class GatewayTests(unittest.TestCase):
    def test_rotating_jwks_and_tenant_denials_do_not_dispatch(self):
        with Lab() as lab:
            def assert_denied(**claims):
                token = lab.issuer.token("a", **claims)
                self.assertEqual(lab.infer("identity", token=token)[0], 401)

            self.assertEqual(request(lab.gateway, "/v1/inference", body={}, key="no-token")[0], 401)
            assert_denied(aud="wrong")
            assert_denied(iss="wrong")
            assert_denied(alg="HS256")
            assert_denied(exp=int(time.time()) - 5)
            assert_denied(kid="unknown")
            self.assertEqual(lab.infer("scope", token=lab.issuer.token("a", "inference:read"))[0], 403)
            self.assertEqual(lab.infer("tenant", token=lab.issuer.token("unknown"))[0], 403)
            self.assertEqual(lab.infer("prompt", "x" * 8400)[0], 400)
            self.assertEqual(lab.infer("body", "x" * 22000)[0], 413)
            self.assertEqual(lab.sent(), set())
            code, first = lab.infer("key")
            self.assertEqual(code, 200, first)
            self.assertEqual(lab.status(first, tenant="b")[0], 404)
            self.assertEqual(lab.admin("b/lanes/0", token=lab.issuer.token("a", "inference:admin"))[0], 403)
            self.assertEqual(lab.infer("key", "changed")[0], 409)
            self.assertEqual(lab.infer("key")[1], first)
            self.assertEqual(len(lab.sent()), 1)
            status = lab.status(first)[1]
            self.assertNotIn("result", status)
            self.assertNotIn("provider_id", status["attempts"][0])
            lab.issuer.rotate("second")
            time.sleep(0.3)
            token = lab.issuer.token("a")
            self.assertEqual(lab.infer("rotated", token=token)[0], 200)
            time.sleep(0.3)
            self.assertEqual(lab.infer("old", token=lab.tokens["a"])[0], 401)
            self.assertEqual(len(lab.sent()), 2)

    def test_reserve_concurrent_replicas_admit_only_two(self):
        with Lab() as lab, ThreadPoolExecutor(100) as pool:
            second, _ = lab.start_gateway()
            jobs = [pool.submit(lab.infer, f"burst-{index}", "unresolved test", base=second if index % 2 else None)
                    for index in range(100)]
            results = [job.result() for job in jobs]
            pending = [body for code, body in results if code == 202]
            self.assertEqual(len(pending), 2, {code: sum(c == code for c, _ in results) for code, _ in results})
            self.assertTrue(all(code in (202, 429) for code, _ in results))
            ids = {lab.status(body)[1]["attempts"][0]["attempt_id"] for body in pending}
            self.assertEqual(lab.sent(), ids)
            _, lane = lab.admin("a/lanes/0")
            self.assertEqual(lane["active_slots"], 2)
            balance = next(iter(lane["periods"].values()))
            self.assertEqual(balance["held"], 2 * (4 + 32))
            self.assertEqual(balance["available"] + balance["held"] + balance["settled"], 1000)

    def test_bootstrap_lost_frontier_write_recovers_and_rejects_schema_drift(self):
        lab = Lab()
        with lab.stack:
            proxy = Faults(lab.stack, lab.endpoint)
            proxy.arm("schema", count=2, before_commit=True)
            env = dict(lab.env, DYNAMODB_ENDPOINT=proxy.url, FRONTIER_SHARDS="2")
            subprocess.run([lab.binary, "init-local"], env=env, check=True, timeout=30)
            self.assertEqual(len(proxy.events), 2)
            bad = subprocess.run([lab.binary, "init-local"], env=dict(env, FRONTIER_SHARDS="16"),
                                 capture_output=True, text=True, timeout=30)
            self.assertNotEqual(bad.returncode, 0)
            self.assertIn("frontier shard count differs", bad.stderr)

    def test_uncontended_inference_read_budget(self):
        with Lab() as lab, ExitStack() as stack:
            faults = Faults(stack, lab.endpoint)
            replica, _ = lab.start_gateway(DYNAMODB_ENDPOINT=faults.url)
            reads, phases = [], []
            faults.before_get = reads.append
            faults.before_attempt_write = lambda record: phases.append(record["phase"])
            answer = lab.infer("read-budget", base=replica)
            self.assertEqual(answer[0], 200)
            self.assertEqual(phases, ["reserved", "dispatch_started", "terminal"])
            self.assertLessEqual(len(reads), 3)
            self.assertEqual(lab.infer("read-budget"), answer)
            self.assertEqual(len(lab.sent()), 1)

    def test_warm_lane_uses_one_read_and_respects_remote_limit_changes(self):
        with Lab() as lab, ExitStack() as stack:
            proxy = Faults(stack, lab.endpoint)
            replica, _ = lab.start_gateway(DYNAMODB_ENDPOINT=proxy.url)
            reads = []
            proxy.before_get = reads.append
            self.assertEqual(lab.infer("prime", base=replica)[0], 200)
            self.assertEqual(len(reads), 2)
            reads.clear()
            self.assertEqual(lab.infer("warm", base=replica)[0], 200)
            self.assertEqual(len(reads), 1)
            self.assertIn("#REQ#", reads[0])
            # A stale positive hint cannot authorize a send. Another replica
            # closes the lane and its new revision must win at commit time.
            limits = dict(generation=1, budget_units=1000, slots=0)
            self.assertEqual(lab.admin("a/lanes/0", limits, "PUT")[0], 200)
            self.assertEqual(lab.infer("blocked", base=replica)[0], 429)
            self.assertEqual(len(lab.sent()), 2)
            self.assertEqual(lab.admin("a/lanes/0")[1]["active_slots"], 0)

    def test_stale_lane_cannot_reject_after_another_replica_released_capacity(self):
        with Lab() as lab, ExitStack() as stack:
            proxy = Faults(stack, lab.endpoint)
            replica, _ = lab.start_gateway(DYNAMODB_ENDPOINT=proxy.url)
            limits = dict(generation=1, budget_units=1000, slots=1)
            self.assertEqual(lab.admin("a/lanes/0", limits, "PUT")[0], 200)
            code, pending = lab.infer("ongoing", "unresolved one", base=replica)
            self.assertEqual(code, 202)
            attempt = lab.status(pending)[1]["attempts"][0]["attempt_id"]
            evidence = dict(correlation=attempt, ended=True, outcome={"type": "proven_zero"})
            self.assertEqual(lab.admin(f"a/attempts/{attempt}/evidence", evidence, "POST")[0], 204)
            reads = []
            proxy.before_get = reads.append
            self.assertEqual(lab.infer("released", base=replica)[0], 200)
            self.assertTrue(any("#LANE#" in key for key in reads))
            self.assertEqual(len(lab.sent()), 2)

    def test_cancel_wins_after_funding_before_dispatch_write(self):
        with Lab() as lab, ExitStack() as stack, ThreadPoolExecutor(1) as pool:
            faults = Faults(stack, lab.endpoint)
            replica, _ = lab.start_gateway(DYNAMODB_ENDPOINT=faults.url)
            reached, resume = Event(), Event()

            def pause(record):
                if record["phase"] == "dispatch_started":
                    reached.set()
                    resume.wait(5)

            faults.before_attempt_write = pause
            future = pool.submit(lab.infer, "cancel-at-dispatch", base=replica)
            try:
                self.assertTrue(reached.wait(5))
                code, pending = lab.infer("cancel-at-dispatch")
                self.assertEqual(code, 202)
                attempt = lab.status(pending)[1]["attempts"][0]["attempt_id"]
                self.assertEqual(lab.admin(f"a/attempts/{attempt}/cancel", {}, "POST")[0], 204)
            finally:
                resume.set()
            self.assertEqual(future.result(timeout=10)[0], 502)
            self.assertFalse(lab.sent())
            self.assertEqual(lab.admin("a/lanes/0")[1]["active_slots"], 0)

    def test_replica_settles_during_optimistic_write(self):
        with Lab() as lab, ExitStack() as stack, ThreadPoolExecutor(1) as pool:
            faults = Faults(stack, lab.endpoint)
            replica, _ = lab.start_gateway(DYNAMODB_ENDPOINT=faults.url)
            reached, resume = Event(), Event()
            ids = []

            def pause(record):
                if record["phase"] == "terminal" and not ids:
                    ids.append(record["id"])
                    reached.set()
                    resume.wait(5)

            faults.before_attempt_write = pause
            future = pool.submit(lab.infer, "settle-race", base=replica)
            try:
                self.assertTrue(reached.wait(5))
                attempt, = ids
                evidence = json.loads((lab.journal / f"{attempt}.json").read_text())
                self.assertEqual(lab.admin(f"a/attempts/{attempt}/evidence", evidence, "POST")[0], 204)
            finally:
                resume.set()
            code, response = future.result(timeout=10)
            self.assertEqual(code, 200)
            self.assertEqual(lab.infer("settle-race"), (200, response))
            self.assertEqual(lab.sent(), {attempt})
            lane = lab.admin("a/lanes/0")[1]
            self.assertEqual(lane["active_slots"], 0)
            self.assertEqual(next(iter(lane["periods"].values()))["settled"], 26)

    def test_lost_reserve_response_reloads_the_same_attempt(self):
        with Lab() as lab, ExitStack() as stack:
            faults = Faults(stack, lab.endpoint)
            gateway, _ = lab.start_gateway(DYNAMODB_ENDPOINT=faults.url)
            faults.arm("reserved")
            code, first = lab.infer("lost-ack", base=gateway)
            self.assertIn(code, (200, 202), first)
            self.assertTrue(faults.events)
            self.assertEqual(len({token for _, token in faults.events}), 1)
            faults.disarm()
            code, second = lab.infer("lost-ack", base=gateway)
            self.assertEqual(first["request_id"], second["request_id"])
            self.assertEqual(len(lab.status(second)[1]["attempts"]), 1)
            self.assertEqual(len(lab.sent()), 1)
            self.assertEqual(code, 200, second)

    def test_duplicate_winning_last_slot_replays_instead_of_rejecting(self):
        with Lab() as lab, ExitStack() as stack, ThreadPoolExecutor(1) as pool:
            proxy = Faults(stack, lab.endpoint)
            gateway, _ = lab.start_gateway(DYNAMODB_ENDPOINT=proxy.url)
            reached, resume = Event(), Event()

            def pause_lane(key):
                if "#LANE#" in key:
                    reached.set()
                    resume.wait(5)

            self.assertEqual(lab.infer("first-slot", "unresolved one")[0], 202)
            proxy.before_get = pause_lane
            duplicate = pool.submit(lab.infer, "last-slot", "unresolved two", base=gateway)
            try:
                self.assertTrue(reached.wait(5))
                code, winner = lab.infer("last-slot", "unresolved two")
                self.assertEqual(code, 202)
                self.assertEqual(lab.admin("a/lanes/0")[1]["active_slots"], 2)
            finally:
                resume.set()
            self.assertEqual(duplicate.result(timeout=10), (code, winner))
            self.assertEqual(len(lab.sent()), 2)
            self.assertEqual(len(lab.status(winner)[1]["attempts"]), 1)

    def test_dispatch_not_committed_releases_reservation(self):
        with Lab() as lab, ExitStack() as stack:
            faults = Faults(stack, lab.endpoint)
            gateway, _ = lab.start_gateway(DYNAMODB_ENDPOINT=faults.url)
            faults.arm("dispatch_started", before_commit=True)
            code, first = lab.infer("dispatch-before-commit", base=gateway)
            self.assertTrue(faults.events)
            self.assertEqual(code, 502, first)
            self.assertEqual(lab.infer("dispatch-before-commit"), (code, first))
            attempt, = lab.status(first)[1]["attempts"]
            self.assertEqual(attempt["phase"], "cancelled")
            self.assertFalse(attempt["slot_held"])
            self.assertFalse(lab.sent())
            lane = lab.admin("a/lanes/0")[1]
            self.assertEqual(lane["active_slots"], 0)
            balance = lane["periods"][str(lane["current"])]
            self.assertEqual((balance["held"], balance["settled"]), (0, 0))
            self.assertEqual(balance["available"], lane["limits"]["budget"])

    def test_uncertain_dispatch_is_never_reissued(self):
        with Lab() as lab, ExitStack() as stack:
            faults = Faults(stack, lab.endpoint)
            gateway, process = lab.start_gateway(DYNAMODB_ENDPOINT=faults.url)
            faults.arm("dispatch_started")
            code, first = lab.infer("dispatch-uncertain", base=gateway)
            self.assertEqual(code, 202, first)
            self.assertTrue(faults.events)
            process.kill()
            process.wait()
            self.assertEqual(lab.infer("dispatch-uncertain")[0], 202)
            state = lab.status(first)[1]["attempts"][0]
            self.assertEqual(state["phase"], "dispatch_started")
            self.assertTrue(state["slot_held"])
            self.assertEqual(state["cost"]["state"], "held")
            self.assertEqual(lab.sent(), set())
            lab.process("reconciler")
            until(lambda: lab.status(first)[1]["attempts"][0]["phase"] == "ambiguous")

    def test_killed_after_provider_result_before_settlement(self):
        with Lab() as lab, ExitStack() as stack, ThreadPoolExecutor(1) as pool:
            faults = Faults(stack, lab.endpoint)
            gateway, process = lab.start_gateway(DYNAMODB_ENDPOINT=faults.url)
            faults.arm("terminal", count=30, before_commit=True)
            future = pool.submit(lab.infer, "killed-after-result", base=gateway)
            until(lambda: bool(faults.events))
            process.kill()
            process.wait()
            with self.assertRaises(OSError):
                future.result()
            code, pending = lab.infer("killed-after-result")
            self.assertEqual(code, 202, pending)
            before = lab.status(pending)[1]["attempts"][0]
            self.assertEqual(before["cost"]["state"], "held")
            self.assertEqual(lab.sent(), {before["attempt_id"]})
            lab.process("reconciler")
            completed = until(lambda: body if (code_body := lab.infer("killed-after-result"))[0] == 200 and (body := code_body[1]) else None)
            self.assertEqual(completed["result"]["attempt_id"], before["attempt_id"])
            self.assertEqual(len(lab.sent()), 1)

    def test_cancelled_reservation_and_client_disconnect(self):
        with Lab(provider_timeout=3000) as lab, ExitStack() as stack:
            faults = Faults(stack, lab.endpoint)
            gateway, process = lab.start_gateway(DYNAMODB_ENDPOINT=faults.url)
            faults.arm("reserved")
            with ThreadPoolExecutor(1) as pool:
                future = pool.submit(lab.infer, "killed-after-reserve", base=gateway)
                until(lambda: bool(faults.events))
                process.kill()
                process.wait()
                with self.assertRaises(OSError):
                    future.result()
            code, state = lab.infer("killed-after-reserve")
            self.assertEqual(code, 202)
            attempt = lab.status(state)[1]["attempts"][0]["attempt_id"]
            self.assertEqual(lab.admin(f"a/attempts/{attempt}/cancel", {}, "POST")[0], 204)
            self.assertEqual(lab.admin(f"a/attempts/{attempt}/cancel", {}, "POST")[0], 204)
            self.assertEqual(lab.infer("killed-after-reserve")[0], 502)
            self.assertFalse(lab.sent())

            # A short client deadline drops the response future while the provider is still running.
            with self.assertRaises((TimeoutError, socket.timeout)):
                request(lab.gateway, "/v1/inference", lab.tokens["a"], {"prompt": "noisy disconnect", "max_tokens": 16}, "disconnect", timeout=0.2)
            code, outcome = until(lambda: (r if (r := lab.infer("disconnect", "noisy disconnect"))[0] == 200 else None))
            self.assertEqual(code, 200)
            self.assertEqual(lab.sent(), {outcome["result"]["attempt_id"]})

    def test_timeout_after_charge_retains_and_later_settles_hold(self):
        with Lab() as lab:
            second, proc = lab.start_gateway()
            code, pending = lab.infer("timeout", "billed-timeout evidence", base=second)
            self.assertEqual(code, 202)
            proc.kill()
            proc.wait()
            previous = lab.status(pending)[1]["attempts"][0]
            self.assertTrue(previous["slot_held"])
            self.assertEqual(previous["cost"]["state"], "held")
            id = previous["attempt_id"]
            lab.process("reconciler")
            settled = until(lambda: (v if (v := lab.status(pending)[1]["attempts"][0])["cost"]["state"] == "charged" else None))
            self.assertFalse(settled["slot_held"])
            evidence = json.loads((lab.journal / f"{id}.json").read_text())
            self.assertEqual(lab.admin(f"a/attempts/{id}/evidence", evidence, "POST", token=lab.tokens["a"])[0], 403)
            self.assertEqual(lab.admin(f"a/attempts/{id}/evidence", dict(evidence, correlation="wrong"), "POST")[0], 409)
            before = lab.admin("a/lanes/0")[1]
            self.assertEqual(lab.admin(f"a/attempts/{id}/evidence", evidence, "POST")[0], 204)
            self.assertEqual(lab.admin(f"a/attempts/{id}/evidence", evidence, "POST")[0], 204)
            self.assertEqual(lab.admin("a/lanes/0")[1], before)

    def test_replay_sees_canonical_result_when_settlement_crosses_its_reads(self):
        with Lab() as lab, ExitStack() as stack, ThreadPoolExecutor(1) as pool:
            faults = Faults(stack, lab.endpoint)
            replica, _ = lab.start_gateway(DYNAMODB_ENDPOINT=faults.url)
            code, pending = lab.infer("settlement-replay-race", "late test")
            self.assertEqual(code, 202)
            attempt = lab.status(pending)[1]["attempts"][0]["attempt_id"]
            journal = lab.journal / f"{attempt}.json"
            until(journal.exists)
            evidence = json.loads(journal.read_text())
            reached, settled = Event(), Event()

            def pause_attempt_read(key):
                if key.endswith("#" + attempt):
                    reached.set()
                    settled.wait(timeout=5)

            faults.before_get = pause_attempt_read
            replay = pool.submit(lab.infer, "settlement-replay-race", "late test", base=replica)
            try:
                self.assertTrue(reached.wait(timeout=5), "gateway did not reach the attempt read")
                self.assertEqual(lab.admin(f"a/attempts/{attempt}/evidence", evidence, "POST")[0], 204)
            finally:
                settled.set()
            code, replayed = replay.result(timeout=10)
            self.assertEqual(code, 200, replayed)
            self.assertEqual(replayed["result"]["attempt_id"], attempt)
            self.assertEqual(lab.sent(), {attempt})

    def test_retry_can_bill_twice_but_canonical_response_is_single(self):
        with Lab() as lab:
            code, pending = lab.infer("double", "late test")
            self.assertEqual(code, 202)
            old = lab.status(pending)[1]["attempts"][0]["attempt_id"]
            time.sleep(3)
            code, _ = request(lab.gateway, pending["status_url"] + "/retry", lab.tokens["a"],
                              {"previous_attempt": old, "prompt": "late test", "max_tokens": 16})
            self.assertEqual(code, 202)
            attempts = lab.status(pending)[1]["attempts"]
            self.assertEqual(len(attempts), 2)
            ids = [attempt["attempt_id"] for attempt in attempts]
            self.assertEqual(lab.sent(), set(ids))
            with ThreadPoolExecutor(2) as pool:
                jobs = [pool.submit(lab.admin, f"a/attempts/{id}/evidence",
                                    {"correlation": id, "ended": True, "provider_id": "stub-" + id,
                                     "outcome": {"type": "usage", "usage": {"input_tokens": 2, "output_tokens": 12}, "result": f"winner-{index}"}},
                                    "POST") for index, id in enumerate(ids)]
                self.assertEqual([job.result()[0] for job in jobs], [204, 204])
            first = lab.infer("double", "late test")
            self.assertEqual(first[0], 200)
            self.assertIn(first[1]["result"]["text"], ["winner-0", "winner-1"])
            self.assertEqual(lab.infer("double", "late test"), first)
            final = lab.status(pending)[1]
            self.assertEqual(final["canonical_attempt_id"], first[1]["result"]["attempt_id"])
            self.assertTrue(all(v["cost"] == {"state": "charged", "amount": 26} and not v["slot_held"] for v in final["attempts"]))
            self.assertEqual(next(iter(lab.admin("a/lanes/0")[1]["periods"].values()))["settled"], 52)

    def test_lane_epoch_rejects_stale_reserve_but_allows_old_settle(self):
        with Lab() as lab:
            _, before = lab.infer("held", "unresolved old")
            id = lab.status(before)[1]["attempts"][0]["attempt_id"]
            self.assertEqual(lab.admin("a/lanes/0", {"generation":1,"budget_units":1,"slots":0}, "PUT")[0], 429)
            code, after = lab.admin("a/lanes/0", {"generation":1,"budget_units":1000,"slots":2,"advance_generation":True}, "PUT")
            self.assertEqual(code, 200, after)
            self.assertEqual(after["generation"], 2)
            self.assertEqual(lab.infer("stale")[0], 409)
            evidence = {"correlation":id,"ended":True,"provider_id":"stub-" + id,"outcome":None}
            self.assertEqual(lab.admin(f"a/attempts/{id}/evidence", evidence, "POST")[0], 204)
            self.assertEqual(lab.status(before)[1]["attempts"][0]["cost"]["state"], "held")
            self.assertFalse(lab.status(before)[1]["attempts"][0]["slot_held"])
            self.assertEqual(lab.admin(f"a/attempts/{id}/assume-maximum", {"audit_reference":"incident-100"}, "POST")[0], 204)
            final = lab.admin("a/lanes/0")[1]
            self.assertEqual(final["generation"], 2)
            self.assertEqual(final["active_slots"], 0)
            balance = next(iter(final["periods"].values()))
            self.assertEqual(balance["held"], 0)
            self.assertEqual(balance["settled"] + balance["available"], 1000)

    def test_breach_records_real_overage_and_fences_the_model(self):
        with Lab() as lab:
            code, result = lab.infer("over", "breach demo", cap=3)
            self.assertEqual(code, 502)
            _, status = lab.status(result)
            self.assertTrue(status["attempts"][0]["mismatch"])
            balance = next(iter(lab.admin("a/lanes/0")[1]["periods"].values()))
            self.assertEqual(balance["overage"], 2)
            self.assertEqual(balance["settled"], 9)
            self.assertEqual(balance["held"], 0)
            self.assertEqual(lab.infer("fenced", tenant="b")[0], 503)
            self.assertEqual(len(lab.sent()), 1)
            change = {"triggering_attempt": status["attempts"][0]["attempt_id"], "audit_reference": "repair-1"}
            path = "/v1/admin/model/reopen"
            self.assertEqual(request(lab.gateway, path, lab.tokens["ops"], change)[0], 409)
            card = json.loads(Path(lab.env["PRICE_CARD"]).read_text(encoding="utf8"))
            card["version"] = "stub-v2"
            corrected, _ = lab.start_gateway(PRICE_CARD_JSON=json.dumps(card))
            self.assertEqual(request(corrected, path, lab.tokens["ops"], change)[0], 204)
            self.assertEqual(lab.infer("retired", tenant="b")[0], 503)
            self.assertEqual(lab.infer("corrected", tenant="b", base=corrected)[0], 200)

    def test_zero_charge_and_independent_execution_evidence(self):
        with Lab() as lab:
            code, rejected = lab.infer("reject", "reject known")
            self.assertEqual(code, 502)
            rejected = lab.status(rejected)[1]["attempts"][0]
            self.assertEqual(rejected["cost"]["state"], "proven_zero")
            self.assertFalse(rejected["slot_held"])
            code, pending = lab.infer("cost", "cost-only evidence")
            self.assertEqual(code, 202)
            lab.process("reconciler")
            charged = until(lambda: (v if (v := lab.status(pending)[1]["attempts"][0])["cost"]["state"] == "charged" else None))
            self.assertTrue(charged["slot_held"])
            id = charged["attempt_id"]
            ended = {"correlation":id,"ended":True,"provider_id":"stub-" + id,"outcome":None}
            self.assertEqual(lab.admin(f"a/attempts/{id}/evidence", ended, "POST")[0], 204)
            self.assertFalse(lab.status(pending)[1]["attempts"][0]["slot_held"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
