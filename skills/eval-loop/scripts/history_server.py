"""The history package served by a real Publisher, for the tests that check the
history model through Malloy. Stdlib only. Not used outside the tests.

The oracle for the model is Malloy as Publisher runs it: a test stores a
record the real writers wrote, the server serves the package history_model.py
lays down over it, and the test reads rows over REST, as the app does. One
server serves one package; the fixtures take turns as its rows (Served).

HISTORY_SERVER names the server to run (default: this repository's built
one). HISTORY_SERVER_REQUIRED=1 makes a missing server a failure instead of
a skip: CI sets it in the job that builds the server. HISTORY_PORTS is
"<rest>,<mcp>" (default: two free ports).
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
    """One Publisher serving one history package (`history`), in watch mode, so it reads the folder in place.
    The fixtures share it: each is a rows/ folder of its own (record.local_load), and rows(name, ...) moves that
    folder into the package before it queries. Every fixture's model files are the same (the template's, over the
    local record); only its stored rows differ, and the record is read from its Parquet files on every query, so
    no reload is needed. One package keeps the server small however many fixtures there are: each package it
    serves compiles the whole history model."""

    def __init__(self, root: pathlib.Path, fixtures: dict[str, pathlib.Path] | None = None,
                 package: pathlib.Path | None = None):
        """`package`: serve this package folder, by its folder's name, and no history package."""
        ports = os.environ.get("HISTORY_PORTS")
        self.port, self.mcp = (int(p) for p in ports.split(",")) if ports else (free_port(), free_port())
        # wait() takes any "serving" on the port as this server's. If another server holds the port, this
        # one exits and every query goes to the other, which answers from rows of its own.
        for port in (self.port, self.mcp):
            port_free(port)
        root.mkdir(parents=True, exist_ok=True)
        self.package = package or build_package(root / "history")
        self.fixtures = dict(fixtures or {})
        self.current: str | None = None
        (root / "publisher.config.json").write_text(json.dumps({"frozenConfig": False, "environments": [{
            "name": "default", "connections": [],
            "packages": [{"name": package.name if package else "history", "location": str(self.package)}]}]}))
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

    def rows_dir(self, name: str) -> pathlib.Path:
        """Where fixture `name`'s stored rows are now: in the package while it is the one served."""
        return self.package / "rows" if name == self.current else self.fixtures[name]

    def use(self, name: str) -> None:
        """Make fixture `name`'s rows the package's."""
        if name == self.current:
            return
        served = self.package / "rows"
        if self.current is not None:
            served.rename(self.fixtures[self.current])
        else:
            shutil.rmtree(served, ignore_errors=True)
        self.fixtures[name].rename(served)
        self.current = name

    def rows(self, name: str, query: str, model: str = "history.malloy") -> list[dict[str, Any]]:
        self.use(name)
        body = json.dumps({"query": query, "compactJson": True}).encode()
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/api/v0/environments/default/packages/history/models/{model}/query",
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


def build_package(home: pathlib.Path) -> pathlib.Path:
    """The history package history_model.py lays down, over an empty local record."""
    import contextlib
    import io
    import history_model
    import record
    home.mkdir(parents=True, exist_ok=True)
    (home / "publisher.json").write_text('{"name": "optimization", "version": "0.1.0", "description": "test"}')
    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        record.local_load(home / "rows", [])
        history_model.main(["--record", "local", "--package", str(home), "--new-package"])
    return home


def store(out: pathlib.Path, rows: pathlib.Path, refill: bool = True) -> pathlib.Path:
    """R's batches in `out` stored by the real local writer (record.local_load) in `rows`, as R push stores
    them; or, when `out` is a local store already (its tables' Parquet files), a copy of it, with any batches
    beside them merged in (`fill_facts.py <a Parquet store> --to <folder>` writes the fact tables as batches
    and copies the other tables' Parquet files). Needs DuckDB (the `duckdb` command, or uv): skipped with
    neither."""
    import record
    import record_io
    import record_schema
    if not (shutil.which("duckdb") or shutil.which("uv")):
        raise unittest.SkipTest("neither the DuckDB CLI nor uv: the stored record is Parquet")
    shutil.rmtree(rows, ignore_errors=True)
    if any(out.glob("*.parquet")):
        rows.mkdir(parents=True)
        for f in out.glob("*.parquet"):   # a local store already: its tables as they are
            shutil.copy2(f, rows / f.name)
    record.local_load(rows, sorted(out.glob(f"{record_schema.PREFIX}*__*.csv"), key=record_io.name_order))
    if refill:   # without it, the facts are what R's commands wrote as they went
        fill(rows)
    return rows


def fill(rows: pathlib.Path) -> None:
    """The stored facts of the record in `rows` (a local store) filled, as `R end` fills a local record: the
    model reads them, and a fixture written row by row holds none of its own. A filled record is unchanged."""
    import tempfile
    import record
    import record_io
    import record_schema
    with tempfile.TemporaryDirectory() as t:
        filled = pathlib.Path(t) / "filled"
        record.fill_facts(rows, to=filled)
        record.local_load(rows, sorted(filled.glob(f"{record_schema.PREFIX}*__*.csv"), key=record_io.name_order))


_SHARED: dict[str, Any] = {}


def model_rows(out: pathlib.Path, query: str, model: str = "history.malloy", refill: bool = True) -> list[dict[str, Any]]:
    """`query` through the history model over what R stored in `out` (model_views)."""
    return model_views(out, [query], model, refill)[0]


def model_views(out: pathlib.Path, queries: list[str], model: str = "history.malloy",
                refill: bool = True) -> list[list[dict[str, Any]]]:
    """Each query through the history model over what R stored in `out`: one Publisher for the whole test run,
    started on first use and stopped when the run ends, serving one package whose rows are `out`'s. For the
    tests beside the writers (record_test, history_model_test); history_malloy_test serves its own fixtures.
    `refill` False serves the facts R's commands wrote, as they are, not filled again (store)."""
    server, name = served(out, refill)
    return [server.rows(name, q, model) for q in queries]


def served(out: pathlib.Path, refill: bool = True) -> tuple[Served, str]:
    """The one Publisher of the test run (model_views), with what R stored in `out` as a fixture of its own:
    (the server, the fixture's name). `server.use(name)` makes its rows the package's."""
    need_server(unittest.TestCase)
    if "server" not in _SHARED:
        import atexit
        import tempfile
        root = pathlib.Path(tempfile.mkdtemp())
        _SHARED["root"], _SHARED["n"] = root, 0
        _SHARED["server"] = Served(root / "server")
        atexit.register(lambda: (_SHARED["server"].stop(), shutil.rmtree(root, ignore_errors=True)))
    server: Served = _SHARED["server"]
    _SHARED["n"] += 1
    name = f"r{_SHARED['n']}"
    server.fixtures[name] = store(out, _SHARED["root"] / name, refill)
    return server, name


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
    import record_io
    import record_schema
    if not shutil.which("duckdb"):
        raise unittest.SkipTest("no DuckDB CLI: the stored record is Parquet")
    store = out.parent / f"{out.name}-store"
    shutil.rmtree(store, ignore_errors=True)
    record.local_load(store, sorted(out.glob(f"{record_schema.PREFIX}*__*.csv"), key=record_io.name_order))
    return {t: f"'{record.store_file(store, t)}'" for t in record_schema.SCHEMA}
