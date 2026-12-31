#!/usr/bin/env python3
"""Tests for perf_findings.py: one issue per source, the code each state gets,
and a re-run that replaces rather than duplicates."""
import json
import pathlib
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import perf_findings as pf  # noqa: E402

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent / "eval-answer" / "scripts"))
import ledger  # noqa: E402


def row(qid, source, ms, slow, served=("none",)):
    return {"qid": qid, "source": source, "median_ms": ms, "slow": slow,
            "served_from": list(served), "error": None}


class Findings(unittest.TestCase):
    def setUp(self):
        self.run = pathlib.Path(tempfile.mkdtemp())
        (self.run / "run.json").write_text(json.dumps({
            "phase": "query-replay", "budgetMs": 100, "packageVersion": {"id": "1.0.0"},
            "materialization": {"persistSources": ["orders"], "refusedSources": ["patients"],
                                "bound": False}}))
        rows = [row("a", "orders", 900, True), row("b", "patients", 300, True),
                row("c", "items", 500, True), row("d", "items", 150, True),
                row("e", "items", 20, False), row("f", "events", 30, False, ["live_fallback"])]
        (self.run / "results.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))

    def tearDown(self):
        shutil.rmtree(self.run, ignore_errors=True)

    def test_each_source_gets_one_issue_with_the_code_its_state_calls_for(self):
        got = {i["issue_id"]: (i["primary_code"], i["qids"]) for i in pf.findings(self.run)}
        self.assertEqual(got, {
            "perf-orders": ("TABLE-NOT-BUILT", ["a"]),
            "perf-patients": ("TABLE-REFUSED", ["b"]),
            "perf-items": ("SLOW-QUERY", ["c", "d"]),
            "perf-fallback-events": ("LIVE-FALLBACK", ["f"]),
        })
        issue = next(i for i in pf.findings(self.run) if i["issue_id"] == "perf-items")
        self.assertEqual((issue["component"], issue["owner"]), ("performance", "model"))
        self.assertEqual(issue["evidence"]["medianMs"], {"c": 500, "d": 150})

    def test_a_declared_table_not_built_is_reported_when_nothing_is_slow(self):
        (self.run / "results.jsonl").write_text(json.dumps(row("a", "orders", 40, False)) + "\n")
        got = [(i["primary_code"], i["qids"]) for i in pf.findings(self.run)]
        self.assertEqual(got, [("TABLE-NOT-BUILT", ["a"])])

    def test_the_codes_are_the_skills_codes(self):
        skill = (pathlib.Path(pf.__file__).resolve().parent.parent / "SKILL.md").read_text()
        for code in ("TABLE-REFUSED", "TABLE-NOT-BUILT", "SLOW-QUERY", "LIVE-FALLBACK", "GATE-BLOCKED"):
            self.assertIn(f"| `{code}` |", skill)

    def test_a_string_comparison_the_table_cannot_prove_is_publishers_not_a_grain_problem(self):
        # Seen through a proxy on Publisher 0.18.8: the path report's
        # considered[] names ROW_LEVEL_GATE for a rollup whose source filters
        # on a string. Every other path field may be missing.
        r = {**row("g", "events", 40, False), "shape": {"sourceName": "events"},
             "skipped": [{"kind": "rollup", "outcome": "skipped", "reason": "ROW_LEVEL_GATE",
                          "detail": "the query's source scopes its rows by `country`, which a stored table does not compare as its source does"}]}
        (self.run / "results.jsonl").write_text(json.dumps(r) + "\n")
        (issue,) = [i for i in pf.findings(self.run) if i["primary_code"] == "GATE-BLOCKED"]
        self.assertEqual((issue["qids"], issue["owner"]), (["g"], "publisher"))
        self.assertIn("string comparison the stored table can't prove (collation)", issue["diagnosis"])
        self.assertIn("not a grain problem", issue["diagnosis"])
        self.assertIn("by `country`", issue["diagnosis"])

    def test_a_row_level_gate_that_compares_no_string_is_no_collation_fault(self):
        for detail in (None, "the query carries a gate or reads a given, and reads a table stored as of its build"):
            skip = {"kind": "rollup", "outcome": "skipped", "reason": "ROW_LEVEL_GATE", "detail": detail}
            (self.run / "results.jsonl").write_text(json.dumps(
                {**row("g", "events", 40, False), "skipped": [skip]}) + "\n")
            self.assertNotIn("GATE-BLOCKED", [i["primary_code"] for i in pf.findings(self.run)])

    def test_a_rerun_replaces_its_own_issues(self):
        pf.write(self.run)
        pf.write(self.run)
        issues = [e for e in ledger.read_findings(self.run) if e["kind"] == "issue"]
        self.assertEqual(len(issues), 4)


class HotSource(unittest.TestCase):
    """With no budget set nothing is slow, and the costliest source is still named."""

    def setUp(self):
        self.run = pathlib.Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.run, ignore_errors=True)

    def findings(self, rows, persisted=()):
        (self.run / "run.json").write_text(json.dumps({
            "phase": "query-replay", "budgetMs": None,
            "materialization": {"persistSources": list(persisted), "bound": True}}))
        (self.run / "results.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
        return {i["issue_id"]: i for i in pf.findings(self.run)}

    def test_the_source_most_of_the_time_goes_to_is_named_by_how_often_its_queries_ran(self):
        # `items` is slower per query; `orders` ran forty times.
        rows = [{**row("a", "orders", 10, False), "count": 40}, row("b", "items", 90, False)]
        got = self.findings(rows)
        self.assertEqual(list(got), ["perf-hot-orders"])
        i = got["perf-hot-orders"]
        self.assertEqual((i["primary_code"], i["qids"], i["evidence"]["weightedMs"]),
                         ("HOT-SOURCE", ["a"], 400.0))
        self.assertIn("82%", i["diagnosis"])

    def test_time_a_rollup_already_answers_does_not_count_and_skip_reasons_come_along(self):
        # `orders` is the bigger source, but a rollup answers its frequent query;
        # what is left live on it is small, so `items` is the one to work on.
        rows = [{**row("a", "orders", 10, False), "count": 40, "served_by": {"kind": "rollup"}},
                {**row("b", "orders", 5, False), "served_by": {"kind": "live"}},
                {**row("c", "items", 300, False), "served_by": {"kind": "live"},
                 "skipped": [{"reason": "GRAIN_TOO_COARSE"}, {"reason": "GRAIN_TOO_COARSE"}],
                 "shape": {"sourceName": "items", "groupedBy": ["brand"]}}]
        got = self.findings(rows)
        self.assertEqual(list(got), ["perf-hot-items"])
        ev = got["perf-hot-items"]["evidence"]
        self.assertEqual(ev["skipReasons"], {"GRAIN_TOO_COARSE": 1})
        self.assertEqual(ev["shapes"]["c"]["groupedBy"], ["brand"])

    def test_a_query_with_no_time_is_left_out_not_counted_as_zero(self):
        # Before: a slow query with no median crashed the sort, and an untimed
        # one counted as 0 ms toward its source's share.
        rows = [{**row("a", "orders", None, True), "count": 5}, row("b", "items", 90, False)]
        got = self.findings(rows)
        self.assertEqual(list(got), ["perf-hot-items"])
        self.assertEqual(got["perf-hot-items"]["evidence"]["weightedMs"], 90.0)

    def test_a_source_that_is_already_persisted_is_not(self):
        rows = [{**row("a", "orders", 10, False), "count": 40}, row("b", "items", 90, False)]
        self.assertEqual(self.findings(rows, persisted=["orders"]), {})

    def test_a_persisted_leader_does_not_hide_the_next_unpersisted_source(self):
        rows = [row("a", "orders", 50, False), row("b", "items", 40, False),
                row("c", "users", 10, False)]
        got = self.findings(rows, persisted=["orders"])
        self.assertEqual(list(got), ["perf-hot-items"])
        self.assertIn("40%", got["perf-hot-items"]["diagnosis"])

    def test_time_spread_thin_across_sources_names_none(self):
        rows = [row(str(n), f"s{n}", 10, False) for n in range(5)]      # 20% each
        self.assertEqual(self.findings(rows), {})

    def test_a_query_whose_source_cannot_be_read_is_left_out(self):
        self.assertEqual(self.findings([row("a", None, 500, False)]), {})


if __name__ == "__main__":
    unittest.main()
