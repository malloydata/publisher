"""The history package served by a real Publisher, for the tests that check the
history model through Malloy. Stdlib only. Not used outside the tests.

The oracle for the model is Malloy as Publisher runs it: a test builds the
package with history_model.py over a record the real writers wrote, starts
the built server (packages/server/dist/server.mjs) on it, and reads rows over
REST, as the app does.

HISTORY_SERVER names the server to run (default: this repository's built
one). HISTORY_SERVER_REQUIRED=1 makes a missing server a failure instead of
a skip: CI sets it in the job that builds the server. HISTORY_PORTS is
"<rest>,<mcp>" (default: two free ports).
"""
from __future__ import annotations

import json
import os
import pathlib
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


def need_server(case: type[unittest.TestCase] | unittest.TestCase) -> None:
    """Skip when the server is not built, unless the run says it must be there."""
    if SERVER.is_file():
        return
    if os.environ.get("HISTORY_SERVER_REQUIRED") == "1":
        raise AssertionError(f"Publisher is not built at {SERVER}. Fix: bun run build, or set HISTORY_SERVER.")
    raise unittest.SkipTest(f"Publisher is not built at {SERVER} (bun run build)")


class Served:
    """One Publisher serving `packages` ({name: folder}) in environment `default`, in watch mode, so it reads
    each folder in place."""

    def __init__(self, root: pathlib.Path, packages: dict[str, pathlib.Path]):
        ports = os.environ.get("HISTORY_PORTS")
        self.port, self.mcp = (int(p) for p in ports.split(",")) if ports else (free_port(), free_port())
        root.mkdir(parents=True, exist_ok=True)
        (root / "publisher.config.json").write_text(json.dumps({"frozenConfig": False, "environments": [{
            "name": "default", "connections": [],
            "packages": [{"name": n, "location": str(p)} for n, p in packages.items()]}]}))
        self.log = root / "server.log"
        self._out = self.log.open("w")
        # Every fixture is a package of its own, each compiling the whole history model: past about twenty, the
        # server outgrows node's default heap.
        env = {**os.environ, "EMBEDDING_API_KEY": "",
               "NODE_OPTIONS": os.environ.get("NODE_OPTIONS") or "--max-old-space-size=8192"}
        self.proc = subprocess.Popen(
            ["node", str(SERVER), "--port", str(self.port), "--mcp-port", str(self.mcp), "--host", "127.0.0.1",
             "--root", str(root), "--config", str(root / "publisher.config.json"), "--watch-env", "default",
             "--no-mcp-config-file-enabled"],
            cwd=root, env=env, stdout=self._out, stderr=subprocess.STDOUT)
        self.wait()

    def wait(self, seconds: float = 300) -> None:
        """Until the server serves every package. A CI runner is slow to start it, so the wait is long and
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

    def rows(self, package: str, query: str, model: str = "history.malloy") -> list[dict[str, Any]]:
        body = json.dumps({"query": query, "compactJson": True}).encode()
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/api/v0/environments/default/packages/{package}/models/{model}/query",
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


def check(config: pathlib.Path, root: pathlib.Path, env: dict[str, str] | None = None) -> tuple[int, str]:
    """The server's check mode over a config: every package compiled, nothing served. (exit code, output)."""
    r = subprocess.run(["node", str(SERVER), "--check", "--config", str(config)], cwd=root,
                       capture_output=True, text=True, env={**os.environ, "EMBEDDING_API_KEY": "", **(env or {})},
                       timeout=300)
    return r.returncode, r.stdout + r.stderr


def stored(out: pathlib.Path) -> dict[str, str]:
    """R's batches in `out` stored by the real local writer (record.local_load)
    in a fresh store beside it, and each stored table as history_model.sources
    names it: its Parquet file's path. Needs the DuckDB CLI, as the tests that run the SQL do: skipped without."""
    import shutil
    import record
    if not shutil.which("duckdb"):
        raise unittest.SkipTest("no DuckDB CLI: the stored record is Parquet")
    store = out.parent / f"{out.name}-store"
    shutil.rmtree(store, ignore_errors=True)
    record.local_load(store, sorted(out.glob(f"{record.PREFIX}*__*.csv"), key=record.name_order))
    return {t: f"'{record.store_file(store, t)}'" for t in record.SCHEMA}
