#!/usr/bin/env python3
"""Tests for host_build_rows.py: a hosted package's build runs beside a replay."""
import json
import pathlib
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import host_build_rows  # noqa: E402

RUNS = [
    {"id": "b2", "buildNumber": 2, "trigger": "PUBLISH", "status": "BUILDING", "triggeringVersionId": "0.2.5",
     "startedAt": "2026-12-04T07:24:02Z", "completedAt": None,
     "buildPlan": {"reusedSources": ["orders"]}},
    {"id": "b1", "buildNumber": 1, "trigger": "PUBLISH", "status": "READY", "triggeringVersionId": "0.2.4",
     "startedAt": "2026-12-04T01:43:42Z", "completedAt": "2026-12-04T01:58:42Z", "partialFailure": True,
     "buildPlan": {"builtSources": ["orders"],
                   "refusedSources": [{"name": "order_lines", "reason": "upstream_table_unusable", "message": "m"}],
                   "builtDimensions": ["orders.state (orders.malloy)"],
                   "failedDimensions": {"orders.region (orders.malloy)": "its table was refused"},
                   "skippedDimensions": {"orders.id (orders.malloy)": {"reason": "non_string", "message": "only strings"}}}},
]


class Rows(unittest.TestCase):
    def test_a_cli_banner_before_the_json_is_skipped(self):
        text = "Using env, pinned in config.\nTotal runs available: 2\n" + json.dumps(RUNS)
        self.assertEqual([r["id"] for r in host_build_rows.parse(text)], ["b2", "b1"])
        self.assertEqual(host_build_rows.parse("no runs"), [])
        # A banner that holds a bracket is not where the JSON starts.
        text = "Using env [dev], pinned.\n" + json.dumps(RUNS)
        self.assertEqual([r["id"] for r in host_build_rows.parse(text)], ["b2", "b1"])
        with self.assertRaises(ValueError):
            host_build_rows.parse("Runs:\n[not json\n")

    def test_each_run_counts_what_it_did_and_says_whether_it_ran_during_the_replay(self):
        builds, units = host_build_rows.rows(RUNS, "2026-12-04T08:00:00Z", "2026-12-04T08:05:00Z")
        b2, b1 = builds
        # Still running when listed, so it ran through the replay.
        self.assertEqual((b2["status"], b2["build_ms"], b2["overlaps_replay"], b2["sources_reused"]),
                         ("BUILDING", None, True, 1))
        self.assertEqual((b1["build_ms"], b1["overlaps_replay"], b1["sources_built"], b1["sources_refused"],
                          b1["indexes_built"], b1["indexes_failed"], b1["indexes_skipped"]),
                         (900_000, False, 1, 1, 1, 1, 1))
        got = {(u["build_id"], u["unit_kind"], u["outcome"]): u["reason"] for u in units}
        self.assertEqual(got[("b1", "source", "refused")], "upstream_table_unusable")
        self.assertEqual(got[("b1", "index", "skipped")], "non_string")
        self.assertEqual(got[("b1", "index", "failed")], "its table was refused")

    def test_a_run_listed_without_its_plan_has_unknown_counts_not_zero(self):
        (b,), units = host_build_rows.rows([{"id": "b3", "status": "READY"}], None, None)
        self.assertEqual((b["has_plan"], b["indexes_built"], b["overlaps_replay"], units), (False, None, None, []))

    def test_a_plan_that_leaves_out_indexes_has_unknown_index_counts(self):
        (b,), _ = host_build_rows.rows([{"id": "b4", "buildPlan": {"sourceCount": 1, "builtSources": ["orders"]}}],
                                       None, None)
        self.assertEqual((b["sources_built"], b["sources_failed"], b["indexes_built"]), (1, 0, None))

    def test_no_file_gives_no_rows(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, True)
        self.assertEqual(host_build_rows.run_rows(d, None, None), ([], []))


if __name__ == "__main__":
    unittest.main()
