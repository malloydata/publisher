#!/usr/bin/env python3
"""Tests for surface_load.py against a stub Publisher that, like one DuckDB
session, answers one query at a time: a surface opened at once takes the sum
of its tiles, and a 503 is a refusal at the concurrency cap."""
import contextlib
import http.server
import io
import json
import pathlib
import shutil
import sys
import tempfile
import threading
import time
import unittest

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import surface_load as sl  # noqa: E402

SLEEP_S = 0.1


class SerialStub(http.server.BaseHTTPRequestHandler):
    """Each query sleeps SLEEP_S holding one lock; `refuse` answers 503 instead."""
    lock = threading.Lock()
    # A 503 body to answer instead of the rows: the cap's, by default.
    refuse = None
    CAP = {"code": 503, "reason": "ADMISSION_REFUSED", "message": "Publisher pod is at its maximum "
           "concurrent query cap (32). Retry after in-flight queries complete, or raise "
           "PUBLISHER_QUERY_MAX_CONCURRENT."}
    status: dict = {"operationalState": "serving"}
    calls = 0

    def log_message(self, *a):
        pass

    def do_GET(self):
        body = json.dumps(SerialStub.status if self.path == "/api/v0/status" else {}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        SerialStub.calls += 1
        if SerialStub.refuse:
            self.send_response(503)
            self.end_headers()
            self.wfile.write(json.dumps(SerialStub.refuse).encode())
            return
        with SerialStub.lock:
            time.sleep(SLEEP_S)
        result = {"schema": {"fields": [{"name": "n"}]},
                  "data": {"array_value": [{"kind": "record_cell", "record_value": [{"number_value": 1}]}]}}
        out = json.dumps({"result": json.dumps(result), "executionTimeMs": 1}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(out)


class SurfaceLoad(unittest.TestCase):
    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        self.srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), SerialStub)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.addCleanup(self.srv.server_close)
        self.addCleanup(self.srv.shutdown)
        SerialStub.refuse, SerialStub.calls = None, 0
        SerialStub.status = {"operationalState": "serving"}
        self.set = self.root / "set"
        self.set.mkdir()
        (self.set / "eval.toml").write_text(
            f'[model]\nenvironment = "e"\npackage = "p"\nport = {self.srv.server_port}\n'
            f'[paths]\nworkdir = "{self.root / "w"}"\n')
        (self.set / "set.json").write_text('{"name": "s"}')
        self.wl = self.root / "wl.jsonl"
        self.wl.write_text("".join(json.dumps({"qid": f"t{i}", "query": f"run: s -> v{i}", "modelPath": "m.malloy",
                                               "surface": "dashboard"}) + "\n" for i in range(4))
                           + json.dumps({"qid": "ai", "query": "run: s -> x", "modelPath": "m.malloy",
                                         "surface": "ai"}) + "\n")

    def run_main(self, *extra):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = sl.main(["--set", str(self.set), "--queries", str(self.wl), "--surface", "dashboard",
                            "--rounds", "1", "--no-warmup", "--label", "l1", *extra])
        return code, out.getvalue(), self.root / "w" / "surface-load" / "l1" / "result.json"

    def test_one_user_waits_for_the_sum_of_its_tiles_on_one_session(self):
        code, out, f = self.run_main("--users", "1")
        self.assertEqual(code, 0)
        [lvl] = json.loads(f.read_text())["levels"]
        self.assertEqual((lvl["users"], lvl["opens"], lvl["tiles"], lvl["answered"]), (1, 1, 4, 4))
        # Four tiles fired at once behind one lock: the page waits for all four in turn.
        # No ceiling: a busy test runner can stall any request.
        self.assertGreaterEqual(lvl["dashboard_max_ms"], 4 * SLEEP_S * 1000 * 0.95)
        # The last tile in line waited for the others.
        self.assertGreaterEqual(max(v["max_ms"] for v in lvl["by_tile"].values()), 4 * SLEEP_S * 1000 * 0.95)
        self.assertEqual((lvl["refused_at_cap"], lvl["errors"]), (0, {}))
        self.assertEqual(SerialStub.calls, 4)   # only the dashboard's tiles; not the `ai` row
        self.assertIn("surface dashboard: 4 tiles", out)

    def test_two_identical_tiles_are_two_requests(self):
        # qr.workload merges the same query on two lines into one row.
        same = json.dumps({"query": "run: s -> v", "modelPath": "m.malloy", "surface": "dashboard"}) + "\n"
        self.wl.write_text(same * 2)
        _, _, f = self.run_main("--users", "1")
        [lvl] = json.loads(f.read_text())["levels"]
        self.assertEqual((lvl["tiles"], SerialStub.calls), (2, 2))

    def test_the_unnamed_lines_of_a_query_named_elsewhere_are_the_not_named_surface(self):
        # qr.workload puts the line with no surface under "(not named)" when
        # another line of the query names one; that surface opens it.
        q = {"query": "run: s -> v", "modelPath": "m.malloy"}
        self.wl.write_text(json.dumps({**q, "surface": "dashboard"}) + "\n" + json.dumps(q) + "\n")
        _, _, f = self.run_main("--users", "1", "--surface", "(not named)")
        [lvl] = json.loads(f.read_text())["levels"]
        self.assertEqual((lvl["tiles"], SerialStub.calls), (1, 1))

    def test_a_query_never_named_is_on_the_not_named_surface(self):
        # rules.by_surface reports a query no line names a surface for under
        # "(not named)", so that surface opens it too.
        a = {"query": "run: s -> v", "modelPath": "m.malloy", "surface": "dashboard"}
        b = {"query": "run: s -> w", "modelPath": "m.malloy"}
        self.wl.write_text(json.dumps(a) + "\n" + json.dumps(b) + "\n")
        _, _, f = self.run_main("--users", "1", "--surface", "(not named)")
        [lvl] = json.loads(f.read_text())["levels"]
        self.assertEqual((lvl["tiles"], SerialStub.calls), (1, 1))

    def test_two_users_wait_for_each_other(self):
        _, _, f = self.run_main("--users", "2")
        [lvl] = json.loads(f.read_text())["levels"]
        self.assertEqual((lvl["opens"], lvl["tiles"]), (2, 8))
        self.assertGreaterEqual(lvl["dashboard_max_ms"], 8 * SLEEP_S * 1000 * 0.95)

    def test_a_503_counts_as_refused_at_cap_not_an_error(self):
        SerialStub.refuse = SerialStub.CAP
        _, out, f = self.run_main("--users", "1,2")
        r = json.loads(f.read_text())
        self.assertEqual([lvl["refused_at_cap"] for lvl in r["levels"]], [4, 8])
        self.assertEqual([lvl["errors"] for lvl in r["levels"]], [{}, {}])
        self.assertEqual([lvl["answered"] for lvl in r["levels"]], [0, 0])
        self.assertIsNone(r["levels"][0]["tile_p50_ms"])
        self.assertTrue(r["sentAsWritten"])

    def test_another_503_is_an_error_by_reason_not_the_cap(self):
        SerialStub.refuse = {"code": 503, "reason": "QUERY_RESOURCES_EXHAUSTED",
                             "message": "the database engine ran out of memory for this query"}
        _, out, f = self.run_main("--users", "1")
        [lvl] = json.loads(f.read_text())["levels"]
        self.assertEqual(lvl["refused_at_cap"], 0)
        self.assertEqual(lvl["errors"], {"503 QUERY_RESOURCES_EXHAUSTED": 4})
        self.assertIn("503 QUERY_RESOURCES_EXHAUSTED: 4", out)

    def test_a_stale_package_is_refused(self):
        SerialStub.status = {"loadErrors": [{"environment": "e", "package": "p", "stale": True,
                                             "message": "m.malloy:1:1: error"}]}
        with self.assertRaises(SystemExit) as cm:
            self.run_main("--users", "1")
        self.assertIn("--allow-stale to load it", str(cm.exception))
        self.assertEqual(SerialStub.calls, 0)

    def test_an_unknown_surface_names_the_ones_there(self):
        with self.assertRaises(SystemExit) as cm:
            sl.main(["--set", str(self.set), "--queries", str(self.wl), "--surface", "nope"])
        self.assertIn("ai, dashboard", str(cm.exception))

    def test_users_must_be_positive(self):
        for bad in ("0", "a,b", ""):
            with self.assertRaises(SystemExit):
                sl.parse_users(bad)
        self.assertEqual(sl.parse_users("1,4,8"), [1, 4, 8])


if __name__ == "__main__":
    unittest.main()
