#!/usr/bin/env python3
"""`dlt_sync.py run` against a real Publisher, end to end: the setup SKILL.md gives, then the lifecycle a user goes through.

DLT_LIVE_PUBLISHER says which Publisher: a released version (it starts `npx @malloy-publisher/server@<version>`) or the path of a
built `packages/server/dist/server.mjs` (it starts that with `node`). Either needs Node 24 or newer and a Postgres catalog database,
so the test runs only where the variable is set; CI sets it to this tree's build, with a Postgres service, in the `runtime_test` job. Locally:

    docker run -d --name dlt-sync-pg -p 127.0.0.1:5433:5432 -e POSTGRES_PASSWORD=dev postgres:16
    DLT_LIVE_PUBLISHER=0.26.3 uv run --with-requirements ../requirements.lock.txt python -m unittest dlt_publisher_live_test

DLT_LIVE_PG_PORT (5433), DLT_LIVE_PG_HOST (127.0.0.1), DLT_LIVE_PG_USER (postgres) and DLT_LIVE_PG_PASSWORD (dev) say where the database is.
"""
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
import uuid
from pathlib import Path

PUBLISHER = os.environ.get("DLT_LIVE_PUBLISHER")
SCRIPTS = Path(__file__).resolve().parent
ASSETS = SCRIPTS.parent / "assets"
EXAMPLE = ASSETS / "example_source.py"
READY_SECONDS = 300  # a first `npx` downloads the server
STEP_SECONDS = 600  # one `run` or `reset`, so a hung child fails the test instead of the job's time limit

MODEL = """##! experimental.virtual_source
type: OrdersT is { id :: number, customer :: string, status :: string, total :: number, updated_at :: timestamptz }

source: orders is lake.table('shop.orders')::OrdersT extend {
  primary_key: id
  measure: order_count is count()
}
"""
TYPE_CHANGE = EXAMPLE.read_text().replace('"total": 10.5 + i,', '"total": str(10.5 + i),')


def server_command():
    """A built server's path runs under node; anything else is a released version."""
    if Path(PUBLISHER).is_file():
        return ["node", PUBLISHER]
    return ["npx", "--yes", f"@malloy-publisher/server@{PUBLISHER}"]


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class Server:
    """The server, started the way SKILL.md starts it, until it prints PUBLISHER_READY or fails."""

    def __init__(self, workspace, env):
        self.lines = []
        self.outcome = None
        self.settled = threading.Event()
        self.process = subprocess.Popen(
            [*server_command(), "--config", "publisher.config.json", "--watch-env", "dlt-sync", "--host", "127.0.0.1", "--port", str(env["port"]), "--mcp-port", str(free_port())],
            cwd=workspace,
            env={**os.environ, "PUBLISHER_ADMIN_PORT": str(env["admin"]), "PUBLISHER_ADMIN_HOST": "127.0.0.1", "PUBLISHER_ADMIN_CATALOG_DATABASE": env["database"]},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            start_new_session=True,  # npx, its shell and node are one group, which is stopped together
        )
        threading.Thread(target=self.read, daemon=True).start()

    def read(self):
        for line in self.process.stdout:
            self.lines.append(line)
            for marker in ("PUBLISHER_READY", "PUBLISHER_INIT_FAILED", "PUBLISHER_UNSUPPORTED_NODE"):
                if marker in line and not self.settled.is_set():
                    self.outcome = marker
                    self.settled.set()
        if not self.settled.is_set():
            self.outcome = "EXITED"
            self.settled.set()

    def wait_ready(self):
        if not self.settled.wait(READY_SECONDS) or self.outcome != "PUBLISHER_READY":
            self.stop()
            raise AssertionError(f"the server did not become ready ({self.outcome}):\n" + "".join(self.lines[-40:]))

    def stop(self):
        if self.process.poll() is None:
            os.killpg(self.process.pid, signal.SIGTERM)
            try:
                self.process.wait(30)
            except subprocess.TimeoutExpired:
                os.killpg(self.process.pid, signal.SIGKILL)
                self.process.wait()


@unittest.skipUnless(PUBLISHER, "DLT_LIVE_PUBLISHER names the Publisher to run against: a released version, or the path of a built dist/server.mjs")
class LiveRunTests(unittest.TestCase):
    """One lifecycle in order, each step building on the one before: the tables are created before the model names them."""

    @classmethod
    def setUpClass(cls):
        cls.tmp = Path(tempfile.mkdtemp(prefix="dlt-sync-live-"))
        cls.workspace = cls.tmp / "ws"
        shutil.copytree(ASSETS, cls.workspace)
        cls.catalog = f"dlt_sync_{uuid.uuid4().hex[:8]}"
        pg = {"host": os.environ.get("DLT_LIVE_PG_HOST", "127.0.0.1"), "port": int(os.environ.get("DLT_LIVE_PG_PORT", "5433")), "user": os.environ.get("DLT_LIVE_PG_USER", "postgres"), "password": os.environ.get("DLT_LIVE_PG_PASSWORD", "dev")}
        config_path = cls.workspace / "publisher.config.json"
        config = json.loads(config_path.read_text())
        catalog = config["environments"][0]["connections"][0]["ducklakeConnection"]["catalog"]
        catalog["metadataSchema"] = cls.catalog  # the catalog's name is its metadata schema, so a run of its own
        catalog["postgresConnection"].update(host=pg["host"], port=pg["port"], userName=pg["user"], password=pg["password"])
        config_path.write_text(json.dumps(config))
        cls.ports = {"port": free_port(), "admin": free_port()}
        database = f"host={pg['host']} port={pg['port']} user={pg['user']} password={pg['password']} dbname=postgres"
        cls.server = Server(cls.workspace, {**cls.ports, "database": database})
        cls.home = cls.tmp / "home"  # `run` keeps a catalog's data under ~/.dlt-sync: a directory of this test's, gone with it
        cls.home.mkdir()
        cls.addClassCleanup(shutil.rmtree, cls.tmp, True)
        cls.addClassCleanup(cls.drop_metadata, pg)  # after the server has stopped
        cls.addClassCleanup(cls.server.stop)
        cls.server.wait_ready()
        cls.api = f"http://127.0.0.1:{cls.ports['port']}/api/v0"
        cls.admin = f"http://127.0.0.1:{cls.ports['admin']}/api/v0"
        (cls.tmp / "type_change.py").write_text(TYPE_CHANGE)

    @classmethod
    def drop_metadata(cls, pg):
        """The catalog's metadata schema in Postgres, which Publisher has no route to drop; skipped where there is no `psql`."""
        if shutil.which("psql"):
            subprocess.run(
                ["psql", "-h", pg["host"], "-p", str(pg["port"]), "-U", pg["user"], "-d", "postgres", "-c", f'DROP SCHEMA IF EXISTS "{cls.catalog}" CASCADE'],
                env={**os.environ, "PGPASSWORD": pg["password"]},
                capture_output=True,
                timeout=60,
            )

    def cli(self, source=None, *args, **env):
        done = subprocess.run(
            [sys.executable, str(SCRIPTS / "dlt_sync.py"), "run", source or f"{EXAMPLE}:shop", "--admin", self.admin, "--api", self.api, "--catalog", self.catalog, *args],
            env={**os.environ, "HOME": str(self.home), **env},
            capture_output=True,
            text=True,
            cwd=str(self.tmp),
            timeout=STEP_SECONDS,
        )
        return done.returncode, done.stdout, done.stderr

    def ok(self, *args, **env):
        code, out, err = self.cli(*args, **env)
        self.assertEqual(code, 0, f"{args}\n{out}\n{err}")
        return out

    def send(self, method, url, body=None):
        request = urllib.request.Request(url, method=method, data=None if body is None else json.dumps(body).encode(), headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=120) as response:
                return json.loads(response.read() or b"null")
        except urllib.error.HTTPError as error:
            with error:
                return {"code": error.code, **json.loads(error.read())}

    def count(self, table, column="*"):
        """The table's rows (or, with a column, its non-null values) through the serving route the driver reads progress from."""
        answer = self.send("POST", f"{self.api}/environments/dlt-sync/connections/lake/sqlQuery", {"sqlStatement": f'SELECT count({column}) AS n FROM "lake"."shop"."{table}"'})
        return int(json.loads(answer["data"])["rows"][0]["n"])

    def test_the_lifecycle(self):
        # 1. A first run creates both tables from the source.
        out = self.ok()
        self.assertIn("loaded 10 inserted", out)
        self.assertIn("loaded 5 inserted", out)
        self.assertEqual((self.count("orders"), self.count("products")), (10, 5))

        # 2. The model names the tables once they exist, and Publisher serves them under its type contract.
        (self.workspace / "models" / "lake.malloy").write_text(MODEL)
        reloaded = self.send("GET", f"{self.api}/environments/dlt-sync/packages/models?reload=true")
        self.assertNotIn("code", reloaded, reloaded)
        answer = self.send("POST", f"{self.api}/environments/dlt-sync/packages/models/models/lake.malloy/query", {"query": "run: orders -> { aggregate: n is order_count }", "compactJson": True})
        self.assertEqual(json.loads(answer["result"]), [{"n": 10}], answer)

        # 3. The same source again changes nothing.
        out = self.ok()
        self.assertEqual(out.count("no change"), 2, out)
        self.assertEqual(self.count("orders"), 10)

        # 4. Three new rows are the only ones that merge; the run starts an hour before the table's newest value, which it read from the table.
        out = self.ok(SOURCES__SHOP__ORDER_COUNT="13")
        self.assertIn("range 0 2025-01-01T08:00:00Z", out)
        self.assertEqual(self.count("orders"), 13)

        # 5. An expiry of every snapshot changes nothing the driver reads: the next run resumes where the table is, rather than from 2000.
        expired = self.send("DELETE", f"{self.admin}/catalogs/{self.catalog}/snapshots?olderThan=2100-01-01T00:00:00Z")
        self.assertNotIn("code", expired, expired)
        self.assertGreater(expired["snapshotsExpired"], 0, expired)  # the latest snapshot is kept, so the earlier loads' are what goes
        out = self.ok(None, "--type", "orders.total=number", SOURCES__SHOP__ORDER_COUNT="14")  # one column held to a type
        self.assertIn("range 0 2025-01-01T11:00:00Z", out)
        self.assertNotIn("2000-01-01", out.split("stream products")[0])  # the replace stream is whole by definition
        self.assertEqual(self.count("orders"), 14)
        self.assertEqual(self.count("orders", "customer"), 14)  # and the rows it rewrote kept every other column's values

        # 6. A column that changes type is refused with its fix, the other stream still runs, and the table keeps what it had.
        code, out, err = self.cli(f"{self.tmp / 'type_change.py'}:shop", SOURCES__SHOP__ORDER_COUNT="14")
        self.assertEqual(code, 1, out)
        self.assertIn("LOAD_COLUMN_MISMATCH", err)
        self.assertIn("`total` is DOUBLE in the table and VARCHAR in this run", err)
        self.assertIn("staged files kept in", err)
        self.assertEqual(self.count("orders"), 14)

        # 7. A source that now returns nothing empties a replace table within the row allowance, as the builder's replace does (docs/ingest-design.md, Appendix F: the skill and the builder are one rule).
        out = self.ok(SOURCES__SHOP__PRODUCT_COUNT="0", SOURCES__SHOP__ORDER_COUNT="14")
        self.assertEqual(self.count("products"), 0, out)
        self.assertEqual(self.count("orders"), 14)

        # 8. `reset` drops the sync's tables.
        done = subprocess.run([sys.executable, str(SCRIPTS / "dlt_sync.py"), "reset", "shop", "--admin", self.admin, "--catalog", self.catalog], env={**os.environ, "HOME": str(self.home)}, capture_output=True, text=True, timeout=STEP_SECONDS)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(self.send("GET", f"{self.admin}/catalogs/{self.catalog}/schemas/shop/tables/orders").get("code"), 404)


if __name__ == "__main__":
    unittest.main()
