"""Tests for boxes/measure_rules.py: Measure's rules, each with one home."""
import pathlib
import unittest

from boxes import measure_rules as M

SCRIPTS = pathlib.Path(__file__).resolve().parent.parent


class VoidKind(unittest.TestCase):
    def test_each_kind(self):
        self.assertIsNone(M.void_kind({"qid": "q"}))
        self.assertEqual(M.void_kind({"error": "error_max_turns", "breaches": ["Read touched evals/"]}),
                         "truncated")
        self.assertEqual(M.void_kind({"error": "server_dead",
                                      "breaches": ["server unreachable before the attempt"]}), "failed")
        self.assertEqual(M.void_kind({"breaches": ["mcp server 'publisher' failed"]}), "failed")
        self.assertEqual(M.void_kind({"breaches": ["earlier turn 1: mcp server 'publisher' pending"]}), "failed")
        self.assertEqual(M.void_kind({"breaches": ["mcp server 'publisher' failed",
                                                   "host tool available to the answerer: Bash"]}),
                         "contaminated")

    def test_a_recorded_score_reads_back_to_its_kind(self):
        self.assertEqual([M.void_kind_of_score(r) for r in (
            "answerer_truncated", "contaminated", "environment_failure: server_dead",
            "environment_failure", "golden_missing", None, "judge_error: x")],
            ["truncated", "contaminated", "failed", "failed", None, None, None])

    def test_a_run_json_names_its_void_items(self):
        self.assertEqual(M.voided_in_run({"truncated": ["a"], "contaminated": ["b"], "failed": ["c"]}),
                         {"a": "truncated", "b": "contaminated", "c": "failed"})
        self.assertEqual(M.voided_in_run({}), {})


class RunStatus(unittest.TestCase):
    def test_each_branch(self):
        st = M.run_status
        self.assertEqual(st(stopped=True, moved=None, items=3, void=0), "aborted")
        self.assertEqual(st(stopped=False, moved="1.1.0", items=3, void=0), "incomplete")
        self.assertEqual(st(stopped=False, moved=None, items=3, void=3), "incomplete")
        self.assertEqual(st(stopped=False, moved=None, items=4, void=2), "complete")  # half is not more
        self.assertEqual(st(stopped=False, moved=None, items=4, void=1, unretried=1), "incomplete")
        self.assertEqual(st(stopped=False, moved=None, items=4, void=0), "complete")
        self.assertEqual(st(stopped=False, moved=None, items=0, void=0), "complete")


class Timing(unittest.TestCase):
    def test_the_share_of_runs_over_a_second_counts_each_run(self):
        # The report gives the share of runs over 1 s; run 1's R measure never printed it.
        rows = [{"median_ms": 2000.0, "count": 1}, {"median_ms": 50.0, "count": 3},
                {"median_ms": None, "count": 9}, {"median_ms": 5000.0, "error": "HTTP 500", "count": 9}]
        self.assertEqual(M.share_over(rows, 1000.0), 0.25)
        self.assertIsNone(M.share_over([], 1000.0))

    def test_the_typical_time_counts_each_query_as_often_as_it_runs(self):
        rows = [{"median_ms": 100.0, "count": 19}, {"median_ms": 5000.0, "count": 1},
                {"error": "x", "median_ms": None}]
        self.assertEqual(M.typical_ms(rows), 100.0)
        self.assertEqual(M.typical_ms(rows, 0.95), 100.0)
        self.assertEqual(M.typical_ms([{"median_ms": 10.0}, {"median_ms": 30.0}]), 10.0)
        self.assertIsNone(M.typical_ms([]))

    def test_repeats_come_from_config(self):
        class Cfg:
            def get(self, section, key):
                return 7 if (section, key) == ("performance", "repeats") else None
        self.assertEqual(M.repeats(Cfg()), 7)
        self.assertEqual(M.repeats(), 3)

    def test_the_cost_cap(self):
        self.assertEqual(M.cost_cap(10, 0.25), 3.75)
        self.assertEqual(M.cost_cap(1, 0.25), M.CAP_FLOOR_USD)


class OverCap(unittest.TestCase):
    def test_paid_work_past_its_cap_is_refused_with_a_sample_that_fits_or_a_cap_that_does(self):
        # The second paid run's judge check: 15 answers, about $4.01, cap $2.
        why, fixes = M.over_cap(4.01, 2, 15, "answer")
        self.assertEqual(why, "expects about $4.01 for 15 answer(s), past its cost cap $2, so it would stop part "
                              "way and store nothing")
        self.assertEqual(fixes, ["--sample 7", "--max-cost-usd 7"])
        self.assertIsNone(M.over_cap(4.01, 6.03, 15, "answer"))


class OneHome(unittest.TestCase):
    """A second copy of a Measure rule fails here."""

    def test_the_old_copies_are_gone(self):
        record = (SCRIPTS / "record.py").read_text()
        for gone in ("CAP_MARGIN = ", "CAP_FLOOR_USD = ", "DEFAULT_ANSWER_USD = 0.25", '"--repeats", "3"',
                     "VOID_REASONS = "):
            self.assertNotIn(gone, record, gone)
        rb = (SCRIPTS / "run_baseline.py").read_text()
        for gone in ("def voided_reason(", "strikes >= 4", "2 * len(todo) > len(cases)",
                     'default=30)', "default=900)"):
            self.assertNotIn(gone, rb, gone)
        rules = (SCRIPTS / "rules.py").read_text()
        self.assertNotIn("def weighted_percentile(", rules)
        qr = (SCRIPTS / "query_replay.py").read_text()
        self.assertNotIn('summary["errors"] == summary["queries"]', qr)
        rr = (SCRIPTS / "retrieval_replay.py").read_text()
        self.assertNotIn('summary["errors"] == summary["cases"]', rr)


class QueryRecord(unittest.TestCase):
    """ME1: one reader for each query that was run, from a query response's path report or an access record."""
    PATH = {"servedBy": {"kind": "live"}, "query": {
        "sourceName": "order_items", "groupedBy": ["customers.customer_id"], "filteredBy": ["status"],
        "measures": ["total_sales"]}}

    def test_a_query_response(self):
        from boxes import measure_rules as mr
        r = mr.query_record({"path": self.PATH}, query="run: x", seq=2, model_path="m.malloy", final=True)
        self.assertEqual({k: r[k] for k in ("seq", "source", "view", "joins", "fields", "failed", "final", "known")},
                         {"seq": 2, "source": "order_items", "view": None, "joins": ["customers"],
                          "fields": ["customers.customer_id", "status", "total_sales"], "failed": False,
                          "final": True, "known": True})
        self.assertEqual(list(r), list(mr.QUERY_RECORD))

    def test_an_access_record_reads_the_same_way(self):
        from boxes import measure_rules as mr
        logged = {"source": "order_items", "outcome": "ok",
                  "shape": {"dimensions": ["customers.customer_id"], "measures": ["count()"],
                            "filteredDimensions": ["status"]},
                  "fieldsRead": [{"path": "customers.customer_id"}, {"path": "status"}, {"path": "sale_price"}]}
        r = mr.query_record(logged)
        # An expression is left out; the field it reads comes from fieldsRead.
        self.assertEqual((r["source"], r["fields"]), ("order_items", ["customers.customer_id", "status", "sale_price"]))

    def test_no_report_is_unknown_and_an_error_is_a_failure(self):
        from boxes import measure_rules as mr
        r = mr.query_record({}, query="run: x", error="HTTP 400: no such field")
        self.assertEqual((r["known"], r["source"], r["fields"], r["failed"]), (False, None, [], True))
        self.assertEqual(mr.final_record([r, {**r, "final": True, "seq": 9}])["seq"], 9)


if __name__ == "__main__":
    unittest.main()
