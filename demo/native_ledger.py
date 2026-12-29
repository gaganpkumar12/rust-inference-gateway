"""Run the exact local test engine on the Mac, without a database VM port hop."""

from contextlib import contextmanager
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import time
import socket

IMAGE = "amazon/dynamodb-local:3.1.0"


@contextmanager
def native_ledger():
    # Use the pinned lab distribution, including its matching SQLite dylib.
    # A stopped container is just a source of files, never a second DB server.
    with TemporaryDirectory(prefix="native-ledger-") as folder:
        base = Path(folder)
        source = subprocess.check_output(["docker", "create", IMAGE], text=True).strip()
        try:
            for name in ("DynamoDBLocal.jar", "DynamoDBLocal_lib"):
                subprocess.run(["docker", "cp", f"{source}:/home/dynamodblocal/{name}", folder], check=True)
        finally:
            subprocess.run(["docker", "rm", "-v", source], stdout=subprocess.DEVNULL, check=True)
        cp = os.pathsep.join((".", "DynamoDBLocal.jar", "DynamoDBLocal_lib/*"))
        subprocess.run(
            [
                "javac",
                "-proc:none",
                "-cp",
                cp,
                "-d",
                ".",
                Path(__file__).resolve().with_name("LocalLedger.java"),
            ],
            cwd=folder,
            check=True,
        )
        with socket.socket() as available:
            available.bind(("127.0.0.1", 0))
            port = available.getsockname()[1]
        with (base / "ledger.log").open("w") as log:
            server = subprocess.Popen(
                [
                    "java",
                    "-Xmx192m",
                    "-XX:ActiveProcessorCount=2",
                    "-XX:TieredStopAtLevel=1",
                    "-XX:+UseSerialGC",
                    "-Dsqlite4java.library.path=./DynamoDBLocal_lib",
                    "-cp",
                    cp,
                    "LocalLedger",
                    str(port),
                ],
                cwd=folder,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
            try:
                end = time.monotonic() + 30
                while server.poll() is None and time.monotonic() < end:
                    try:
                        with socket.create_connection(("127.0.0.1", port), timeout=0.25):
                            break
                    except OSError:
                        time.sleep(0.1)
                else:
                    raise RuntimeError(
                        "native ledger failed to start: " + (base / "ledger.log").read_text()[-800:]
                    )
                yield None, port
            finally:
                if server.poll() is None:
                    server.terminate()
                    try:
                        server.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        server.kill()
                        server.wait()
