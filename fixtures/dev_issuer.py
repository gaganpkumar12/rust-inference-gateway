"""Ephemeral JWT issuer for loopback Compose demos."""
import json
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit
from contextlib import ExitStack

from harness import ADMIN, Issuer, QuietHandler, raw_json


with ExitStack() as stack:
    issuer = Issuer(stack, Path(stack.enter_context(TemporaryDirectory(prefix="dev-jwt-"))))

    class Dev(QuietHandler):
        def do_GET(self):
            path = urlsplit(self.path).path
            if path == "/jwks":
                self.send(200, raw_json({"keys": list(issuer.active.values())}))
            elif path in ("/token/a", "/token/b", "/token/operations"):
                tenant = path.rsplit("/", maxsplit=1)[-1]
                token = issuer.token(tenant, ADMIN) if tenant == "operations" else issuer.token(tenant)
                self.send(200, json.dumps({"access_token": token}).encode())
            else:
                self.send(404)

    ThreadingHTTPServer(("0.0.0.0", 8090), Dev).serve_forever()
