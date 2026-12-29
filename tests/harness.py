"""Local E2E harness. Test keys are generated in an ephemeral directory."""
import base64
from contextlib import ExitStack
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
from threading import Lock, Thread
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
ISSUER = "https://local-gateway-test.invalid"
AUDIENCE = "gateway"
SCOPES = "inference:read inference:write inference:retry"
ADMIN = "inference:operator inference:evidence"


def encode(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=")


def raw_json(value):
    return json.dumps(value, separators=(",", ":")).encode()


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def request(base, path, token=None, body=None, key=None, method=None, timeout=10):
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    if key:
        headers["Idempotency-Key"] = key
    if body is not None:
        headers["Content-Type"] = "application/json"
    req = Request(base + path, data=raw_json(body) if body is not None else None, headers=headers, method=method)
    try:
        with urlopen(req, timeout=timeout) as response:
            code, payload = response.status, response.read()
    except HTTPError as error:
        code, payload = error.code, error.read()
    return code, json.loads(payload) if payload else {}


def until(check, seconds=12):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except (OSError, URLError):
            pass
        time.sleep(0.06)
    raise AssertionError("condition timed out")


class QuietHandler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def send(self, code, payload=b"", headers=()):
        self.send_response(code)
        for name, value in headers:
            if name.lower() not in {"connection", "transfer-encoding", "content-length", "server", "date"}:
                self.send_header(name, value)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        try:
            self.wfile.write(payload)
        except BrokenPipeError:
            pass


def serve(stack, handler):
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    server.request_queue_size = 256
    Thread(target=server.serve_forever, daemon=True).start()
    stack.callback(server.server_close)
    stack.callback(server.shutdown)
    return f"http://127.0.0.1:{server.server_port}"


class Issuer:
    def __init__(self, stack, directory):
        self.active = {}
        self.keys = {}
        self.directory = directory
        self.rotate("first")
        issuer = self

        class JWKS(QuietHandler):
            def do_GET(self):
                self.send(200, raw_json({"keys": list(issuer.active.values())}))

        self.url = serve(stack, JWKS)

    def rotate(self, kid):
        key = self.directory / f"{kid}.pem"
        subprocess.run(["openssl", "genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048", "-out", str(key)],
                       check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        modulus = subprocess.check_output(["openssl", "rsa", "-in", str(key), "-noout", "-modulus"]).decode().strip().split("=")[1]
        self.keys[kid] = key
        self.active = {kid: {"kty": "RSA", "use": "sig", "kid": kid, "alg": "RS256",
                             "n": encode(bytes.fromhex(modulus)).decode(), "e": "AQAB"}}
        self.kid = kid

    def token(self, tenant, scope=SCOPES, **overrides):
        kid = overrides.pop("kid", self.kid)
        alg = overrides.pop("alg", "RS256")
        claims = {"tenant": tenant, "scope": scope, "sub": f"test-{tenant}", "iss": ISSUER,
                  "aud": AUDIENCE, "exp": int(time.time()) + 7200, **overrides}
        data = b".".join(encode(raw_json(value)) for value in [{"alg": alg, "kid": kid}, claims])
        signature = subprocess.check_output(["openssl", "dgst", "-sha256", "-sign", str(self.keys.get(kid, self.keys[self.kid]))], input=data)
        return (data + b"." + encode(signature)).decode()


class Faults:
    def __init__(self, stack, target):
        self.target = urlsplit(target)
        self.events = []
        self.lock = Lock()
        self.phase = None
        self.token = None
        self.drop_count = 0
        self.before_commit = False
        self.before_get = None
        self.slow_creates = 0
        self.create_attempts = 0
        self.before_attempt_write = None
        faults = self

        class DynamoProxy(QuietHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                payload = json.loads(body)
                phase = None
                target = self.headers.get("x-amz-target", "")
                if target.endswith(".GetItem") and faults.before_get is not None:
                    faults.before_get(payload["Key"]["pk"]["S"])
                if target.endswith(".TransactWriteItems"):
                    for operation in payload["TransactItems"]:
                        value = operation.get("Put", {}).get("Item", {}).get("value", {}).get("S")
                        if value:
                            record = json.loads(value)
                            if not isinstance(record, dict):
                                if operation["Put"]["Item"]["pk"]["S"] == "SCHEMA#frontier-shards":
                                    phase = "schema"
                                continue
                            phase = record.get("phase") or phase
                            if record.get("phase") and faults.before_attempt_write:
                                faults.before_attempt_write(record)
                with faults.lock:
                    bypass = faults.before_commit and faults.drop_count > 0 and phase == faults.phase
                    if bypass:
                        faults.drop_count -= 1
                        faults.events.append((phase, payload.get("ClientRequestToken")))
                if bypass:
                    self.close_connection = True
                    try:
                        self.connection.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    return
                dial = http.client.HTTPConnection(faults.target.hostname, faults.target.port, timeout=8)
                try:
                    dial.request("POST", self.path, body, dict(self.headers))
                    result = dial.getresponse()
                    response = result.read()
                    if target.endswith(".CreateTable"):
                        with faults.lock:
                            faults.create_attempts += 1
                            delay = faults.create_attempts <= faults.slow_creates
                        if delay:
                            # The service already received the operation. Lose only
                            # the reply, including on a retry of the same table.
                            time.sleep(2.25)
                            return
                    with faults.lock:
                        token = payload.get("ClientRequestToken")
                        drop = phase == faults.phase and faults.drop_count > 0 and result.status == 200
                        if drop:
                            faults.token = token
                            faults.drop_count -= 1
                            faults.events.append((phase, token))
                    if drop:
                        self.close_connection = True
                        try:
                            self.connection.shutdown(socket.SHUT_RDWR)
                        except OSError:
                            pass
                        return
                    self.send(result.status, response, result.getheaders())
                finally:
                    dial.close()

        self.url = serve(stack, DynamoProxy)

    def arm(self, phase, count=10, before_commit=False):
        with self.lock:
            self.phase, self.drop_count, self.before_commit = phase, count, before_commit
            self.token = None
            self.events.clear()

    def disarm(self):
        with self.lock:
            self.phase, self.drop_count = None, 0


class Lab:
    def __init__(self, endpoint=None, provider_timeout=600, fairness=False, rust_log="warn", routing=None, shared_stub=None):
        self.stack = ExitStack()
        self.endpoint = endpoint or os.getenv("DYNAMODB_ENDPOINT", "http://127.0.0.1:8000")
        self.dir = Path(self.stack.enter_context(tempfile.TemporaryDirectory(prefix="gateway-lab-")))
        self.logs = Path(os.getenv("LAB_LOG_DIR", str(self.dir)))
        self.logs.mkdir(parents=True, exist_ok=True)
        self.issuer = Issuer(self.stack, self.dir)
        target = Path(os.getenv("CARGO_TARGET_DIR", str(ROOT / "target"))).resolve()
        self.binary = Path(os.getenv("GATEWAY_BIN", target / "debug/rust-inference-gateway"))
        self.owns_stub = shared_stub is None
        self.journal = (self.dir / "journal") if self.owns_stub else shared_stub.journal
        if self.owns_stub:
            self.journal.mkdir()
        if routing is None:
            routing = json.loads((ROOT / "fixtures/local-routing.json").read_text())
            routing["tenants"]["b"]["lanes"][0]["budget_units"] = 1000000
            if not fairness:
                routing["shared_workers"] = 100
                routing["shared_queue"] = 300
                routing["tenants"]["a"].update(weight=1, queue_limit=200, max_active=100, rate_per_second=1000, rate_burst=250)
        routefile = self.dir / "routing.json"
        routefile.write_text(json.dumps(routing))
        self.stub = f"http://127.0.0.1:{port()}" if self.owns_stub else shared_stub.stub
        stub_token = secrets.token_urlsafe(24) if self.owns_stub else shared_stub.env["STUB_TOKEN"]
        self.env = {
            **os.environ, "AWS_REGION": "us-east-1", "AWS_EC2_METADATA_DISABLED": "true",
            "AWS_MAX_ATTEMPTS": "2", "LOCAL_MODE": "1", "PROVIDER": "stub",
            "DYNAMODB_ENDPOINT": self.endpoint, "TABLE_NAME": "lab_" + secrets.token_hex(8),
            "PRICE_CARD": str(ROOT / "fixtures/local-price.json"), "ROUTING_FILE": str(routefile),
            "STUB_URL": self.stub, "STUB_TOKEN": stub_token, "STUB_JOURNAL": str(self.journal),
            "STUB_SCRIPT": "1", "JWT_ISSUER": ISSUER, "JWT_AUDIENCE": AUDIENCE, "JWKS_URL": self.issuer.url,
            "PROVIDER_TIMEOUT_MS": str(provider_timeout), "QUEUE_TIMEOUT_MS": "150" if fairness else "1500",
            "RUST_LOG": os.environ.get("LAB_RUST_LOG", rust_log),
        }
        self.tokens = {tenant: self.issuer.token(tenant) for tenant in routing["tenants"]}
        self.tokens["ops"] = self.issuer.token("operations", ADMIN)
        self.gateway = None

    def __enter__(self):
        try:
            if not self.binary.is_file():
                raise FileNotFoundError(f"Missing {self.binary}. Run make build or set CARGO_TARGET_DIR.")
            subprocess.run([self.binary, "init-local"], env=self.env, check=True, timeout=30)
            if self.owns_stub:
                self.process("stub", self.stub)
                until(lambda: request(self.stub, "/healthz")[0] == 200)
            self.gateway, _ = self.start_gateway()
            return self
        except BaseException:
            self.stack.close()
            raise

    def __exit__(self, *_):
        self.stack.close()

    def process(self, role, base=None, **overrides):
        env = dict(self.env, **overrides)
        if base:
            env["LISTEN"] = urlsplit(base).netloc
        output = self.stack.enter_context((self.logs / f"{role}-{secrets.token_hex(3)}.log").open("w"))
        proc = subprocess.Popen([self.binary, role], env=env, stdout=output, stderr=subprocess.STDOUT)

        def stop():
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=4)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()

        self.stack.callback(stop)
        return proc

    def start_gateway(self, **overrides):
        base = f"http://127.0.0.1:{port()}"
        proc = self.process("gateway", base, **overrides)
        until(lambda: request(base, "/readyz")[0] == 200)
        return base, proc

    def infer(self, key, prompt="hello", tenant="a", base=None, cap=16, token=None):
        return request(base or self.gateway, "/v1/inference", token or self.tokens[tenant],
                       {"prompt": prompt, "max_tokens": cap}, key)

    def status(self, response, tenant="a", base=None, token=None):
        return request(base or self.gateway, response["status_url"], token or self.tokens[tenant])

    def admin(self, path, body=None, method=None, token=None):
        return request(self.gateway, "/v1/admin/tenants/" + path, token or self.tokens["ops"], body, method=method)

    def sent(self):
        if list(self.journal.glob("*.duplicate.*")):
            raise AssertionError("the provider received a duplicate physical send")
        return {file.stem for file in self.journal.glob("*.sent")}
