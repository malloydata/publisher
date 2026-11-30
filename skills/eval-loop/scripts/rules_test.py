import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import rules  # noqa: E402


class AnsweredBy(unittest.TestCase):
    def test_access_record(self):
        self.assertEqual(rules.answered_by_record({"outcome": "ok"}), "live")
        self.assertEqual(rules.answered_by_record(
            {"outcome": "ok", "path": {"servedBy": {"kind": "rollup"}}}), "rollup")
        self.assertIsNone(rules.answered_by_record({"outcome": "ok", "pathUnavailable": True}))
        self.assertIsNone(rules.answered_by_record({"outcome": "error"}))
        self.assertIsNone(rules.answered_by_record({"outcome": "ok", "path": {}}))

    def test_rest_path(self):
        self.assertIsNone(rules.answered_by_path(None))
        self.assertEqual(rules.answered_by_path({"servedBy": {"kind": "live"}}), "live")

    def test_hosted_row(self):
        self.assertEqual(rules.answered_by_hosted({"outcome": "ok"}), "live")
        self.assertEqual(rules.answered_by_hosted({"outcome": "ok", "served_by_kind": "materialized"}),
                         "materialized")
        self.assertIsNone(rules.answered_by_hosted({"outcome": "refused"}))


class Percentile(unittest.TestCase):
    def test_interpolates(self):
        self.assertEqual(rules.percentile([1, 2, 3, 4], 0.5), 2.5)
        self.assertEqual(rules.percentile([10], 0.95), 10)
        self.assertIsNone(rules.percentile([None], 0.5))
        self.assertEqual(rules.percentile([None, 3, 1], 1.0), 3)

    def test_weighted(self):
        self.assertEqual(rules.weighted_percentile([(100, 19), (5000, 1)], 0.95), 100)
        self.assertEqual(rules.weighted_percentile([(100, 18), (5000, 2)], 0.95), 5000)
        self.assertIsNone(rules.weighted_percentile([], 0.95))


class Passed(unittest.TestCase):
    def test_one_reading_of_a_verdict(self):
        import flip_table
        self.assertIs(flip_table.passed("match"), True)
        for v in ("no_match", "wrong", "refused_wrongly"):
            self.assertIs(flip_table.passed(v), False)
        for v in ("near_match", "needs_human", None, "something new"):
            self.assertIsNone(flip_table.passed(v))


class UnknownIsNotLive(unittest.TestCase):
    def test_simulate_leaves_out_a_query_with_no_answerer(self):
        import json, tempfile, contextlib, io
        import simulate
        d = pathlib.Path(tempfile.mkdtemp())
        rows = [{"qid": "a", "median_ms": 5, "served_by": {"kind": "live"}},
                {"qid": "b", "median_ms": 5, "served_by": {}}]
        (d / "results.jsonl").write_text("\n".join(json.dumps(r) for r in rows))
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            got = simulate.read_replay(d)
        self.assertEqual([r["qid"] for r in got], ["a"])
        self.assertIn("1 of 2 queries", err.getvalue())


if __name__ == "__main__":
    unittest.main()
