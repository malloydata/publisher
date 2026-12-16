#!/usr/bin/env python3
"""Tests for local_history.py: a server log into prod_queries and prod_table_builds rows."""
import contextlib
import io
import json
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import local_history as lh  # noqa: E402
import logs_store_test as recorded  # noqa: E402

REC = {"environment": "e", "package": "p", "modelPath": "m.malloy", "source": "orders",
       "durationMs": 40, "executionTimeMs": 35, "rowCount": 3, "outcome": "ok",
       "givenNames": ["STATE"], "scannedBytes": 2048, "shape": {"key": "k1"},
       "path": {"servedBy": {"kind": "rollup", "tableId": "t9", "tier": "storage"}}}
BUILD = {"runId": "r1", "packageName": "p", "sourceName": "orders", "sourceEntityId": "t9",
         "kind": "rollup", "tier": "storage", "method": "full", "durationMs": 2000, "rows": 2291}
HEAD = "--- dev server started 2026-11-29T10:00:00Z (Publisher 0.18.7) ---"
ACCESS = "\x1b[32minfo\x1b[39m: Access record " + json.dumps(REC)
BUILT = "info: materialization.build.finished " + json.dumps(BUILD)


class Rows(unittest.TestCase):
    def test_a_record_becomes_a_row_with_what_answered_it(self):
        r = lh.query_row(REC, "2026-11-28T10:00:00Z")
        self.assertEqual((r["served_by"], r["table_id"], r["engine"], r["shape_key"], r["given_names"],
                          r["bytes_scanned"], r["execution_ms"]),
                         ("rollup", "t9", "lake", "k1", "STATE", 2048, 35))

    def test_a_database_table_ran_in_the_warehouse_and_an_extract_in_the_lake(self):
        db = lh.query_row({**REC, "path": {"servedBy": {"kind": "rollup", "tableId": "t9",
                                                         "tier": "database"}}}, "t")
        self.assertEqual((db["served_by"], db["engine"]), ("rollup", "warehouse"))
        ex = lh.query_row({**REC, "path": {"servedBy": {"kind": "extract"}}}, "t")
        self.assertEqual((ex["served_by"], ex["engine"]), ("extract", "lake"))

    def test_a_live_record_with_no_path_is_live(self):
        r = lh.query_row({**REC, "path": None, "servedFrom": None}, "t")
        self.assertEqual((r["served_by"], r["engine"]), ("live", "warehouse"))


class Log(unittest.TestCase):
    def write(self, d, name, lines):
        p = pathlib.Path(d) / name
        p.write_text("\n".join(lines) + "\n")
        return p

    def test_queries_and_builds_take_their_sessions_time(self):
        with tempfile.TemporaryDirectory() as d:
            log = self.write(d, "publisher.log", [HEAD, ACCESS, "info: something else", BUILT])
            queries, built = lh.from_log(log)
        self.assertEqual([q["at"] for q in queries], ["2026-11-29T10:00:00Z"])
        [b] = built
        # Written when the build ended, so it started its duration earlier.
        self.assertEqual((b["build_id"], b["rows"], b["build_ms"], b["started_at"], b["bytes_scanned"],
                          b["status"]),
                         ("r1|t9", 2291, 2000, "2026-11-29T09:59:58+00:00", None, "ok"))

    def test_a_refused_query_is_no_row_and_is_counted(self):
        # Trimmed from Publisher 0.22.1's log: a refused query's record has an
        # outcome and a status, and no decision, source or gates.
        refused = [
            'info: Access record {"adHoc":true,"durationMs":5,"environment":"default","event":"access",'
            '"modelPath":"index.malloy","outcome":"denied_filter","package":"feederwatch","status":403}',
            'info: Access record {"adHoc":true,"durationMs":3,"environment":"default","event":"access",'
            '"modelPath":"index.malloy","outcome":"denied_lock","package":"feederwatch","status":403}',
            'info: Access record {"adHoc":true,"durationMs":4,"environment":"default","event":"access",'
            '"modelPath":"index.malloy","outcome":"refused_surface","package":"feederwatch","status":404}',
            'info: Access record {"adHoc":true,"durationMs":93,"environment":"default","event":"access",'
            '"modelPath":"index.malloy","outcome":"bad_request","package":"feederwatch","status":400}']
        left: dict = {}
        with tempfile.TemporaryDirectory() as d:
            queries, _ = lh.from_log(self.write(d, "publisher.log", [HEAD, ACCESS, *refused]), left)
        self.assertEqual(len(queries), 1)
        self.assertEqual(left, {"denied_filter": 1, "denied_lock": 1, "refused_surface": 1, "bad_request": 1})

    def test_a_query_of_the_logs_environment_is_no_row_and_is_counted(self):
        # A config may declare its own `logs` environment, so its queries are
        # said to be left out, never dropped silently.
        logs_read = "info: Access record " + json.dumps({**REC, "environment": "logs"})
        left: dict = {}
        with tempfile.TemporaryDirectory() as d:
            queries, _ = lh.from_log(self.write(d, "publisher.log", [HEAD, ACCESS, logs_read]), left)
        self.assertEqual(len(queries), 1)
        self.assertEqual(left, {lh.LOGS_READ: 1})

    def test_an_environment_of_your_own_named_logs_is_kept_when_asked(self):
        logs_query = "info: Access record " + json.dumps({**REC, "environment": "logs"})
        left: dict = {}
        with tempfile.TemporaryDirectory() as d:
            queries, _ = lh.from_log(self.write(d, "publisher.log", [HEAD, ACCESS, logs_query]),
                                     left, keep_logs_environment=True)
        self.assertEqual(len(queries), 2)
        self.assertEqual(left, {})

    def test_two_identical_queries_are_two_rows_and_a_rotation_adds_nothing_twice(self):
        with tempfile.TemporaryDirectory() as d:
            log = self.write(d, "publisher.log", [HEAD, ACCESS, ACCESS])
            before = [q["execution_id"] for q in lh.from_log(log)[0]]
            # The file rotates: its lines move to publisher.log.1 and the
            # session goes on in a fresh publisher.log.
            log.rename(pathlib.Path(d) / "publisher.log.1")
            self.write(d, "publisher.log", [ACCESS])
            after = [q["execution_id"] for q in lh.from_log(pathlib.Path(d) / "publisher.log")[0]]
        self.assertEqual(len(set(before)), 2)
        self.assertEqual(after[:2], before)
        self.assertEqual(len(set(after)), 3)

    def test_a_json_format_line_keeps_its_own_time(self):
        line = json.dumps({"level": "info", "message": "Access record", **REC,
                           "timestamp": "2026-11-28T10:00:00Z"})
        with tempfile.TemporaryDirectory() as d:
            [q], _ = lh.from_log(self.write(d, "publisher.log", [HEAD, line]))
        self.assertEqual(q["at"], "2026-11-28T10:00:00Z")


class Store(unittest.TestCase):
    """The same events read both ways: the store path's rows are the log
    path's, apart from each row's id and time, which are what it fixes."""

    def both(self):
        with tempfile.TemporaryDirectory() as d:
            log = pathlib.Path(d) / "publisher.log"
            log.write_text("\n".join(recorded.LIVE["log"]) + "\n")
            log_left: dict = {}
            from_log = lh.from_log(log, log_left)
        store_left: dict = {}
        with recorded.replay(self):
            from_store = lh.from_store(recorded.BASE, store_left)
        return from_log, log_left, from_store, store_left

    def test_both_paths_make_the_same_rows_from_the_same_events(self):
        (lq, lb), log_left, (sq, sb), store_left = self.both()
        self.assertEqual((len(sq), len(sb)), (13, 1))
        self.assertEqual(log_left, store_left)
        for log_rows, store_rows, rid, at in ((lq, sq, "execution_id", "at"),
                                              (lb, sb, "build_id", "started_at")):
            self.assertEqual([list(r) for r in store_rows], [list(r) for r in log_rows])
            strip = lambda r: json.dumps({k: v for k, v in r.items() if k not in (rid, at)},  # noqa: E731
                                         sort_keys=True)
            self.assertEqual(sorted(map(strip, store_rows)), sorted(map(strip, log_rows)))

    def test_a_store_row_is_named_and_timed_by_the_store(self):
        _, _, (sq, sb), _ = self.both()
        ids = {r["event_id"] for e in recorded.LIVE["exchanges"]
               if "run: queries" in e["query"] and "select: event_id, recorded_at, record" in e["query"]
               for r in json.loads(e["response"]["result"])}
        self.assertTrue({q["execution_id"] for q in sq} <= ids)
        # Each query keeps its own time; the readable log gave them all one.
        self.assertEqual(len({q["at"] for q in sq}), len(sq))
        self.assertEqual([q["at"] for q in sq], sorted(q["at"] for q in sq))
        # Recorded at 06:54:36.053 when the 31 ms build ended.
        self.assertEqual((sb[0]["started_at"], sb[0]["build_ms"]),
                         ("2026-12-09T06:54:36.022000+00:00", 31))

    def test_a_server_without_the_store_says_to_use_the_log(self):
        with tempfile.TemporaryDirectory() as d, \
                mock.patch("urllib.request.urlopen", recorded.not_found), \
                contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(SystemExit) as cm:
                lh.main(["--set", d, "--publisher", recorded.BASE, "--out", d])
        self.assertIn("Fix: read its log instead, with --log <server root>/publisher.log",
                      str(cm.exception))


if __name__ == "__main__":
    unittest.main()
