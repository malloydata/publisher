#!/usr/bin/env python3
"""shared_keys: which keys the report names, and what it says of them."""
import pathlib
import sys
import tempfile
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import shared_keys  # noqa: E402
import simulate as sim  # noqa: E402

MODEL = """source: shops is bq.table('p.d.shops') extend { dimension: size is floor_area }
source: lines is bq.table('p.d.lines') extend {
  join_one: shops on SHOP = shops.shop and YEAR = shops.year
  dimension: order_id is ORDER_ID
  dimension: shop_id is SHOP
  measure: line_count is count()
  measure: orders is count(ORDER_ID)
  measure: lines_per_order is line_count / orders
}
source: recent is lines extend { where: YEAR > 2020 }
"""


def row(qid, query, ms=2000.0, count=1, **shape):
    return {"qid": qid, "query": query, "median_ms": ms, "count": count, "served_by": {"kind": "live"},
            "shape": {"sourceName": "lines", "groupedBy": [], "measures": [], "filteredBy": [], **shape}}


class SharedKeys(unittest.TestCase):
    def find(self, rows):
        with tempfile.TemporaryDirectory() as d:
            repo = pathlib.Path(d)
            (repo / "m.malloy").write_text(MODEL)
            return shared_keys.find(rows, sim.extracts.read_model(repo), sim.source_distinct_needs(repo), 1000.0)

    def test_a_distinct_count_is_one_key_however_the_query_writes_it(self):
        got = self.find([
            row("measure", "run: lines -> { aggregate: orders }", measures=["orders"], count=2),
            row("inline", "run: lines -> { aggregate: n is count(order_id) }", measures=["order_id"]),
            row("built_on", "run: recent -> { aggregate: lines_per_order }", measures=["lines_per_order"],
                sourceName="recent"),
            row("fast", "run: lines -> { aggregate: orders }", ms=5.0, measures=["orders"]),
            row("other", "run: lines -> { aggregate: line_count }", measures=["line_count"])])
        self.assertEqual([(k["source"], k["key"], k["slow_share"], k["through"]) for k in got],
                         [("lines", ["ORDER_ID"], 0.8, ["recent"])])
        self.assertEqual(got[0]["queries"], ["built_on", "fast", "inline", "measure"])
        self.assertEqual(sorted(got[0]["slow"]), ["built_on", "inline", "measure"])

    def test_the_first_stage_of_a_query_that_summarizes_its_groups_is_a_key(self):
        two = "run: lines -> { group_by: shop_id, YEAR, size is shops.size } -> { group_by: size }"
        by = ["shop_id", "YEAR", "shops.size"]
        got = self.find([row("a", two, groupedBy=by), row("b", two, groupedBy=by),
                         # One stage works out no groups to summarize, and a shop's size alone is no key of lines.
                         row("one", "run: lines -> { group_by: shop_id, YEAR }", groupedBy=["shop_id", "YEAR"]),
                         row("c", two, groupedBy=["shops.size"]), row("d", two, groupedBy=["shops.size"])])
        self.assertEqual([(k["key"], k["slow"]) for k in got], [(["SHOP", "YEAR"], ["a", "b"])])

    def test_a_key_more_slow_runs_share_than_fastest_speeds_up_is_said_beside_it(self):
        keys = [{"source": "lines", "key": ["LINE"], "slow": ["a"], "slow_share": 0.9, "rows": 90, "source_rows": 100},
                {"source": "lines", "key": ["ORDER_ID"], "slow": ["a", "b"], "slow_share": 0.6}]
        opts = [{"option": "x", "also": ["fastest"], "feasible": True}]
        preds = [{"option": "x", "count": n, "before_ms": was, "predicted_ms": new}
                 for n, was, new in ((1, 2000.0, 50.0), (2, 2000.0, 1900.0), (1, 2000.0, 2000.0), (9, 100.0, 5.0))]
        said = sim.beyond_fastest(opts, preds, keys, 1000.0, 0.1)
        self.assertIn("fastest speeds up 25% of the slow runs, and 60% of them share one key: lines by ORDER_ID "
                      "(2 slow queries)", said)
        self.assertIsNone(sim.beyond_fastest(opts, preds, [{**keys[1], "slow_share": 0.25}], 1000.0, 0.1))
        self.assertIsNone(sim.beyond_fastest([{**opts[0], "feasible": False}], preds, keys, 1000.0, 0.1))

    def test_the_report_gives_evidence_and_never_malloy(self):
        k = {"source": "lines", "key": ["ORDER_ID"], "queries": ["a", "b", "c"], "slow": ["a", "b"],
             "slow_share": 0.5, "through": []}
        said = "\n".join(shared_keys.lines([{**k, "rows": 10, "source_rows": 100}], 0.5))
        self.assertIn("lines by ORDER_ID: 2 slow queries, 50% of the slow runs; 3 queries in all; 10 keys in 100 rows",
                      said)
        self.assertNotIn("->", said)
        self.assertIn("not known (simulate --count-rows)", "\n".join(shared_keys.lines([k], 0.5)))
        # A key with nearly a row of its own for each row is said, and is no reason for a source.
        fine = "\n".join(shared_keys.lines([{**k, "rows": 90, "source_rows": 100}], 0.5))
        self.assertIn("a row per key saves little", fine)
        self.assertNotIn("evidence", fine)


if __name__ == "__main__":
    unittest.main()
