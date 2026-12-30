"""A package served by a real Publisher, for the tests that check the results page's model through Malloy. Stdlib only.

HISTORY_SERVER names the server to run (default: this repository's built one). HISTORY_SERVER_REQUIRED=1 makes a missing
server a failure instead of a skip: CI sets it in the job that builds the server. HISTORY_PORTS is "<rest>,<mcp>"
(default: two free ports).
"""
from __future__ import annotations

import json
import os
import pathlib
import shutil
import socket
import subprocess
import time
import unittest
import urllib.error
import urllib.request
from typing import Any

REPO = pathlib.Path(__file__).resolve().parents[3]
SERVER = pathlib.Path(os.environ.get("HISTORY_SERVER") or REPO / "packages" / "server" / "dist" / "server.mjs")


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def port_free(port: int) -> None:
    """Refuse a port something already listens on. It asks by connecting, not by binding: a bind can fail on a
    port a stopped server left in TIME_WAIT, and can pass beside a server bound to every address."""
    with socket.socket() as s:
        s.settimeout(2)
        if s.connect_ex(("127.0.0.1", port)) == 0:
            raise AssertionError(f"port {port} is already in use, so a query would be answered by whatever holds "
                                 f"it. Fix: stop that server, or set HISTORY_PORTS to two free ports.")


def need_server(case: type[unittest.TestCase] | unittest.TestCase) -> None:
    """Skip when the server is not built, or when nothing here can write the Parquet store it reads
    (neither the `duckdb` command nor `uv`), unless the run says it must be there."""
    missing = (None if SERVER.is_file() else f"Publisher is not built at {SERVER}. Fix: bun run build, or set "
               f"HISTORY_SERVER.")
    if missing is None and not (shutil.which("duckdb") or shutil.which("uv")):
        missing = ("neither the `duckdb` command nor `uv` is on PATH, and the store the server reads is Parquet. "
                   "Fix: install the DuckDB CLI.")
    if missing is None:
        return
    if os.environ.get("HISTORY_SERVER_REQUIRED") == "1":
        raise AssertionError(missing)
    raise unittest.SkipTest(missing)


class Served:
    """One Publisher serving one package folder, by its folder's name, in watch mode, so it reads the folder in place."""

    def __init__(self, root: pathlib.Path, package: pathlib.Path):
        ports = os.environ.get("HISTORY_PORTS")
        self.port, self.mcp = (int(p) for p in ports.split(",")) if ports else (free_port(), free_port())
        # wait() takes any "serving" on the port as this server's. If another server holds the port, this
        # one exits and every query goes to the other, which answers from rows of its own.
        for port in (self.port, self.mcp):
            port_free(port)
        self.name = package.name
        root.mkdir(parents=True, exist_ok=True)
        (root / "publisher.config.json").write_text(json.dumps({"frozenConfig": False, "environments": [{
            "name": "default", "connections": [],
            "packages": [{"name": package.name, "location": str(package)}]}]}))
        self.log = root / "server.log"
        self._out = self.log.open("w")
        env = {**os.environ, "EMBEDDING_API_KEY": "", "PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY": ""}
        self.proc = subprocess.Popen(
            ["node", str(SERVER), "--port", str(self.port), "--mcp-port", str(self.mcp), "--host", "127.0.0.1",
             "--root", str(root), "--config", str(root / "publisher.config.json"), "--watch-env", "default",
             "--no-mcp-config-file-enabled"],
            cwd=root, env=env, stdout=self._out, stderr=subprocess.STDOUT)
        try:
            self.wait()
        except BaseException:
            # The caller never gets this server to stop: a package that did not load is the answer, and the
            # server must not stay on its port to answer the next run from this tree's files.
            self.stop()
            raise

    def wait(self, seconds: float = 300) -> None:
        """Until the server serves the package. A CI runner is slow to start it, so the wait is long and
        the failure says what the server last answered."""
        end = time.time() + seconds
        last = "no answer yet"
        while time.time() < end:
            if self.proc.poll() is not None:
                raise AssertionError(f"Publisher exited: {self.log.read_text()[-2000:]}")
            try:
                st = json.load(urllib.request.urlopen(f"http://127.0.0.1:{self.port}/api/v0/status", timeout=30))
                last = f"operationalState {st.get('operationalState')!r}"
                if st.get("operationalState") == "serving":
                    if st.get("loadErrors"):
                        raise AssertionError(f"A package did not load: {json.dumps(st['loadErrors'])[:3000]}")
                    return
            except (urllib.error.URLError, ConnectionError, TimeoutError, ValueError) as e:
                last = f"{type(e).__name__}: {e}"
            time.sleep(0.5)
        raise AssertionError(f"Publisher did not reach serving in {seconds:g}s (last: {last}): "
                             f"{self.log.read_text()[-2000:]}")

    def rows(self, query: str, model: str = "index.malloy") -> list[dict[str, Any]]:
        body = json.dumps({"query": query, "compactJson": True}).encode()
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/api/v0/environments/default/packages/{self.name}/models/{model}/query",
            data=body, headers={"content-type": "application/json"})
        try:
            return json.loads(json.load(urllib.request.urlopen(req, timeout=120))["result"])
        except urllib.error.HTTPError as e:
            raise AssertionError(f"{query}: HTTP {e.code}: {e.read().decode()[:2000]}") from None

    def stop(self) -> None:
        self.proc.terminate()
        try:
            self.proc.wait(timeout=20)
        except subprocess.TimeoutExpired:
            self.proc.kill()
        self._out.close()
