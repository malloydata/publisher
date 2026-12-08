#!/usr/bin/env python3
"""Tests for hosted_history.py: logs-package rows into prod_queries and prod_table_builds rows."""
import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import hosted_history as hh  # noqa: E402

ACCESS = {"timestamp": "2026-11-29T10:00:00Z", "trace_id": "t1", "environment_name": "test",
          "package": "p", "version": "1.0.1", "model_path": "m.malloy", "source": "orders",
          "served_by_kind": "rollup", "served_by_table_id": "abc", "served_by_tier": "storage",
          "duration_ms": 40, "execution_time_ms": 31, "scanned_bytes": None, "row_count": 12,
          "outcome": "ok", "shape_key": "k1", "given_names_json": '["STATE", "REGION"]'}
BUILD = {"timestamp": "2026-11-29T10:00:05Z", "run_id": "r1", "source_entity_id": "abc",
         "package": "p", "version": "1.0.1", "source_name": "orders", "kind": "rollup",
         "duration_ms": 5000, "rows": 2291, "bytes_read": 0, "destination_name": "credible",
         "result": "built"}


class Rows(unittest.TestCase):
    def test_an_access_row_keeps_what_answered_it_and_unreported_bytes_stay_null(self):
        r = hh.query_row(ACCESS)
        self.assertEqual((r["served_by"], r["table_id"], r["engine"], r["model_version"],
                          r["execution_ms"], r["given_names"], r["bytes_scanned"]),
                         ("rollup", "abc", "credible", "1.0.1", 31, "REGION,STATE", None))

    def test_two_queries_in_one_trace_are_two_rows(self):
        a = hh.query_row(ACCESS)
        b = hh.query_row({**ACCESS, "shape_key": "k2"})
        self.assertNotEqual(a["execution_id"], b["execution_id"])
        self.assertEqual(a["execution_id"], hh.query_row(ACCESS)["execution_id"])

    def test_a_database_table_ran_in_the_warehouse_and_an_extract_in_the_lake(self):
        db = hh.query_row({**ACCESS, "served_by_tier": "database"})
        self.assertEqual((db["served_by"], db["engine"]), ("rollup", "warehouse"))
        ex = hh.query_row({**ACCESS, "served_by_kind": "extract", "served_by_tier": None})
        self.assertEqual((ex["served_by"], ex["engine"]), ("extract", "credible"))

    def test_a_live_query_reads_live(self):
        r = hh.query_row({**ACCESS, "served_by_kind": None, "served_by_tier": None})
        self.assertEqual((r["served_by"], r["engine"]), ("live", "warehouse"))

    def test_a_build_starts_its_duration_before_it_ended_and_a_reported_zero_stays_zero(self):
        r = hh.build_row(BUILD)
        self.assertEqual((r["build_id"], r["started_at"], r["bytes_scanned"], r["status"],
                          r["storage_destination"]),
                         ("r1|abc", "2026-11-29T10:00:00+00:00", 0, "ok", "credible"))
        self.assertEqual(hh.build_row({**BUILD, "result": "failed"})["status"], "failed")


if __name__ == "__main__":
    unittest.main()
