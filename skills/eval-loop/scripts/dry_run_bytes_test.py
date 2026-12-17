"""dry_run_bytes.py: BigQuery dry-run bytes for workload queries and builds."""
import http.server
import json
import pathlib
import sys
import threading
import types
import unittest
import unittest.mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import dry_run_bytes as drb  # noqa: E402
import simulate as sim  # noqa: E402

JOB = {"kind": "bigquery#job", "statistics": {"totalBytesProcessed": "1332943",
                                              "query": {"totalBytesProcessed": "1332943"}}}


def bq(stdout="", code=0, stderr=""):
    """A stand-in for subprocess.run that answers like `bq`, and records the call."""
    calls = []

    def run(argv, **kw):
        calls.append(argv)
        return types.SimpleNamespace(returncode=code, stdout=stdout, stderr=stderr)
    run.calls = calls
    return run


class Server(http.server.BaseHTTPRequestHandler):
    connections: list = []
    compiled: list = []

    def log_message(self, *a):
        pass

    def reply(self, body, code=200):
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(body).encode())

    def do_GET(self):
        if self.path.endswith("/connections"):
            return self.reply(Server.connections)
        self.reply({}, 404)

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        Server.compiled.append(body)
        if "broken" in body["source"]:
            return self.reply({"status": "error", "problems": [{"severity": "error", "message": "no such field"}]})
        self.reply({"status": "success", "problems": [], "sql": f"SELECT /* {body['source']} */ 1"})


class WithServer(unittest.TestCase):
    def setUp(self):
        self.srv = http.server.HTTPServer(("127.0.0.1", 0), Server)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.srv.server_port}"
        Server.compiled = []
        Server.connections = [{"name": "bq", "type": "bigquery",
                               "bigqueryConnection": {"defaultProjectId": "proj-1"}}]
        which = unittest.mock.patch.object(drb.shutil, "which", return_value="/usr/bin/bq")
        which.start()
        self.addCleanup(which.stop)

    def tearDown(self):
        self.srv.shutdown()
        self.srv.server_close()


class Access(WithServer):
    def test_a_bigquery_connection_names_the_project_to_bill(self):
        self.assertEqual(drb.bigquery_access(self.url, "e", "p"), ("proj-1", None))
        self.assertEqual(drb.bigquery_access(self.url, "e", "p", "mine"), ("mine", None))

    def test_through_a_proxy_it_skips_and_says_why(self):
        Server.connections = [{"name": "bq", "type": "publisher"}]
        project, why = drb.bigquery_access(self.url, "e", "p")
        self.assertIsNone(project)
        self.assertIn("through a proxy", why)
        self.assertIn("Fix: pass --bq-project <project>", why)
        self.assertEqual(drb.bigquery_access(self.url, "e", "p", "mine"), ("mine", None))

    def test_without_the_bq_command_it_skips(self):
        with unittest.mock.patch.object(drb.shutil, "which", return_value=None):
            self.assertEqual(drb.bigquery_access(self.url, "e", "p"),
                             (None, "the bq command is not installed, so no dry run can be sent to BigQuery"))

    def test_a_connection_with_no_project_asks_for_one(self):
        Server.connections = [{"name": "bq", "type": "bigquery", "bigqueryConnection": {}}]
        self.assertIn("--bq-project", drb.bigquery_access(self.url, "e", "p")[1])


class DryRun(unittest.TestCase):
    def test_the_job_is_read_past_bq_s_warnings(self):
        run = bq("warning: urllib3 does not match\n" + json.dumps(JOB) + "\n")
        self.assertEqual(drb.dry_run("SELECT 1", "proj-1", run), (1332943, None))
        argv = run.calls[0]
        self.assertIn("--dry_run", argv)
        self.assertIn("--project_id=proj-1", argv)
        self.assertEqual(argv[-1], "SELECT 1")

    def test_a_failed_dry_run_is_unknown_with_its_reason_never_zero(self):
        n, why = drb.dry_run("SELECT x", "p", bq(code=1, stderr="Unrecognized name: x"))
        self.assertIsNone(n)
        self.assertIn("Unrecognized name: x", why)
        self.assertEqual(drb.dry_run("SELECT 1", "p", bq("{}"))[0], None)


class BuildQuery(unittest.TestCase):
    def test_each_table_kind_s_build_query(self):
        self.assertEqual(drb.build_query({"kind": "rollup", "source": "s", "grain": ["a", "b"],
                                          "measures": ["m"]}),
                         "run: s -> { group_by: a, b; aggregate: m }")
        self.assertEqual(drb.build_query({"kind": "extract", "source": "s", "columns": ["a", "b"]}),
                         "run: s -> { select: a, b }")
        self.assertEqual(drb.build_query({"kind": "materialized", "source": "s"}),
                         "run: s -> { select: * }")
        self.assertIsNone(drb.build_query({"kind": "answer", "source": "answer:q"}))


class Annotate(WithServer):
    ROWS = [{"qid": "a", "modelPath": "m.malloy", "query": "run: s -> v", "query_cost_bytes": 1_000_000,
             "shape": {"sourceName": "s"}},
            {"qid": "b", "modelPath": "m.malloy", "query": "run: s -> w", "query_cost_bytes": None,
             "shape": {"sourceName": "s"}},
            {"qid": "c", "modelPath": "m.malloy", "query": "run: s -> broken", "shape": {"sourceName": "s"}}]

    def test_every_query_and_build_is_sized_and_each_failure_kept(self):
        rows = [dict(r) for r in self.ROWS]
        tables = [{"kind": "rollup", "source": "s", "grain": ["a"], "measures": ["m"]}]
        got = drb.annotate(self.url, "e", "p", rows, tables, run=bq(json.dumps(JOB)))
        self.assertEqual((got["project"], got["queries"], got["builds"]), ("proj-1", 2, 1))
        self.assertEqual([r["dry_run_bytes"] for r in rows], [1332943, 1332943, None])
        self.assertIn("no such field", rows[2]["dry_run_error"])
        self.assertEqual(tables[0]["dry_run_build_bytes"], 1332943)
        # The build compiles through the model its source's queries use.
        self.assertEqual(Server.compiled[-1]["source"], "run: s -> { group_by: a; aggregate: m }")
        self.assertEqual(got["failed"], ["c: compile returned no SQL: no such field"])
        # Only "a" both reported and was dry-run.
        self.assertEqual(got["cross_check"]["queries"], 1)
        self.assertAlmostEqual(got["cross_check"]["median_ratio"], 1.333)

    def test_through_a_proxy_nothing_is_sent(self):
        Server.connections = [{"name": "bq", "type": "publisher"}]
        rows = [dict(r) for r in self.ROWS]
        got = drb.annotate(self.url, "e", "p", rows, [], run=bq(json.dumps(JOB)))
        self.assertIn("through a proxy", got["skipped"])
        self.assertEqual(Server.compiled, [])
        self.assertNotIn("dry_run_bytes", rows[1])

    def test_through_a_proxy_bq_project_sends_the_dry_run_to_bigquery_directly(self):
        Server.connections = [{"name": "bq", "type": "publisher"}]
        rows = [dict(r) for r in self.ROWS]
        run = bq(json.dumps(JOB))
        got = drb.annotate(self.url, "e", "p", rows, [], project="mine", run=run)
        self.assertNotIn("skipped", got)
        self.assertEqual(got["project"], "mine")
        self.assertEqual(rows[1]["dry_run_bytes"], 1332943)
        # bq bills the named project; nothing goes through the proxy.
        self.assertTrue(run.calls and all("--project_id=mine" in argv for argv in run.calls))


class InTheSimulation(unittest.TestCase):
    OBJ = {"objective": "weighted_ms", "max_staleness_hours": 24.0, "max_build_ms_per_day": None,
           "max_usd_per_day": None, "usd_per_tib_scanned": 6.25, "table_read_ms": 10.0}

    def row(self, qid, reported, dry):
        return {"qid": qid, "source": "s", "median_ms": 100, "count": 1, "served_by": {"kind": "live"},
                "query_cost_bytes": reported, "dry_run_bytes": dry,
                "shape": {"sourceName": "s", "groupedBy": ["a"], "filteredBy": [], "measures": ["m"]}}

    def test_a_reported_count_wins_and_a_dry_run_fills_an_unknown_one(self):
        rows = [self.row("a", 2e9, 9e9), self.row("b", None, 3e9)]
        opt, preds = sim.score(rows, [], self.OBJ, "baseline")
        self.assertEqual({p["qid"]: (p["bytes"], p["bytes_basis"]) for p in preds},
                         {"a": (2e9, "reported"), "b": (3e9, "dry_run")})
        self.assertEqual(opt["warehouse_bytes_per_day"], 5e9)
        self.assertEqual(opt["bytes_basis"]["queries"], {"dry_run": 1, "reported": 1})
        # With neither, the day's bytes are unknown.
        opt, _ = sim.score([self.row("c", None, None)], [], self.OBJ, "baseline")
        self.assertIsNone(opt["warehouse_bytes_per_day"])
        self.assertEqual(opt["bytes_basis"]["queries"], {"unknown": 1})

    def test_a_build_s_dry_run_beats_the_whole_source_but_not_a_real_build(self):
        rows = [self.row("a", 2e9, None)]
        t = {"kind": "rollup", "source": "s", "grain": ["a"], "measures": ["m"], "rows": 10,
             "dry_run_build_bytes": 4e9}
        obj = {**self.OBJ, "source_bytes": {"s": 9e9}}
        opt, _ = sim.score(rows, [t], obj, "x")
        self.assertEqual((opt["build_bytes"], opt["builds"][0]["bytes_basis"]), (4e9, "dry_run"))
        self.assertEqual(opt["basis_detail"]["build_bytes"]["method"], "a BigQuery dry run of each build's query")
        built = {**obj, "build_bytes": {"s": 3e9}}   # a check keys it by name, else source
        opt, _ = sim.score(rows, [t], built, "x")
        self.assertEqual((opt["build_bytes"], opt["builds"][0]["bytes_basis"]), (3e9, "measured"))

    def test_the_report_says_why_no_dry_run_ran(self):
        lines = sim.dry_run_lines({"skipped": "the package reaches its warehouse through a proxy"})
        self.assertEqual(lines, ["dry run: skipped: the package reaches its warehouse through a proxy. "
                                 "Bytes a query did not report stay unknown"])


if __name__ == "__main__":
    unittest.main()
