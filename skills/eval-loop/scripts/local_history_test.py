#!/usr/bin/env python3
"""Tests for local_history.py: access records into prod_queries rows."""
import json
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import local_history as lh  # noqa: E402

REC = {"environment": "e", "package": "p", "modelPath": "m.malloy", "source": "orders",
       "durationMs": 40, "executionTimeMs": 35, "rowCount": 3, "outcome": "ok",
       "givenNames": ["STATE"], "scannedBytes": 2048, "shape": {"key": "k1"},
       "path": {"servedBy": {"kind": "rollup", "tableId": "t9", "tier": "storage"}}}


class Rows(unittest.TestCase):
    def test_a_record_becomes_a_row_with_what_answered_it(self):
        r = lh.query_row(REC, "2026-11-28T10:00:00Z")
        self.assertEqual((r["served_by"], r["table_id"], r["engine"], r["shape_key"], r["given_names"],
                          r["bytes_scanned"], r["execution_ms"]),
                         ("rollup", "t9", "credible", "k1", "STATE", 2048, 35))

    def test_a_live_record_with_no_path_is_live(self):
        r = lh.query_row({**REC, "path": None, "servedFrom": None}, "t")
        self.assertEqual((r["served_by"], r["engine"]), ("live", None))

    def test_log_lines_in_either_format_are_read_and_each_line_is_its_own_row(self):
        line = "\x1b[32minfo\x1b[39m: Access record " + json.dumps(REC)
        jline = json.dumps({"level": "info", "message": "Access record", **REC,
                            "timestamp": "2026-11-28T10:00:00Z"})
        with tempfile.TemporaryDirectory() as d:
            log = pathlib.Path(d) / "server.log"
            log.write_text("\n".join([line, line, "info: something else", jline]) + "\n")
            rows = lh.from_log(log)
            again = lh.from_log(log)
        self.assertEqual(len(rows), 3)
        # Two identical queries stay two rows; pulling the file twice gives the same ids.
        self.assertEqual(len({r["execution_id"] for r in rows}), 3)
        self.assertEqual([r["execution_id"] for r in rows], [r["execution_id"] for r in again])
        self.assertEqual(rows[2]["at"], "2026-11-28T10:00:00Z")


if __name__ == "__main__":
    unittest.main()
