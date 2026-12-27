#!/usr/bin/env python3
"""gate_shape: what is said of a source an access gate allows no table over, and which new sources over its table are
refused. The table itself, built by a real Publisher, is loop_end_to_end_test.GatedSource."""
import pathlib
import sys
import tempfile
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import gate_shape  # noqa: E402
import simulate as sim  # noqa: E402
from shared_keys_test import row  # noqa: E402

BASE = """given: AREAS :: string[]
#(access_filter) area in $AREAS
source: visits is db.table('p.visits') extend { measure: total is n.sum() }
source: visits_here is visits extend { dimension: big is n > 10 }
source: sites is db.table('p.sites') extend { primary_key: site }
source: by_site is sites extend { join_many: visits on site = visits.site }
"""
GATE = "#(access_filter) area in $AREAS\n"
GOOD = GATE + """source: visits_by_area is db.table('p.visits') -> {
  group_by: area, day is seen.day
  aggregate: n is n.sum()
} extend { measure: total is n.sum() }
"""


class GateShape(unittest.TestCase):
    def sources(self, text):
        with tempfile.TemporaryDirectory() as d:
            (pathlib.Path(d) / "m.malloy").write_text(text)
            return sim.declared_sources(pathlib.Path(d)), sim.gate_refusals(pathlib.Path(d))

    def problems(self, new):
        got = gate_shape.check(self.sources(BASE + new)[0], {n for _, n in self.sources(BASE)[0]})
        return got["new"], got["problems"]

    def test_the_allowed_shape_passes(self):
        self.assertEqual(self.problems(GOOD), (["visits_by_area"], []))

    def test_each_planted_shape_is_refused_for_its_own_reason(self):
        for name, was, now, said in (
                ("the gate's field is not grouped by", "group_by: area, day", "group_by: day",
                 "the gate reads area, which the copied part does not group by"),
                ("a limit in the copied part", "n is n.sum()\n", "n is n.sum()\n  limit: 1000\n",
                 "the copied part has `limit:`"),
                ("a total over every caller", "n is n.sum()\n", "n is n.sum(), share is n.sum() / all(n.sum())\n",
                 "the copied part has `all(`"),
                ("a window", "n is n.sum()\n", "n is n.sum()\n  calculate: r is rank()\n", "the copied part has `calculate:`"),
                ("a given in the copied part", "  aggregate:", "  where: area in $AREAS\n  aggregate:",
                 "the copied part reads a given"),
                ("a gate with other text", GATE, "#(access_filter) area in $AREAS or area is null\n",
                 "and visits, over the same table, has #(access_filter) area in $AREAS"),
                ("no gate", GATE, "", "it declares no gate"),
                ("a source without a gate gains a name", GATE + "source: visits_by_area is db.table('p.visits') ->",
                 "source: raw is db.table('p.visits')\n" + GATE + "source: visits_by_area is raw ->", "it reads raw")):
            with self.subTest(name):
                self.assertEqual(GOOD.count(was), 1)
                found = self.problems(GOOD.replace(was, now))[1]
                self.assertTrue([p for p in found if p.startswith("visits_by_area") and said in p], found)

    def test_an_edit_that_adds_no_source_over_a_gated_table_has_nothing_to_check(self):
        self.assertEqual(self.problems("source: more is visits extend { measure: x is count() }\n"
                                       "source: site_count is db.table('p.sites') -> { aggregate: c is count() }\n"), ([], []))

    def test_an_inherited_filter_is_reported_with_its_field_share_and_section(self):
        shape = lambda s: {"sourceName": s, "groupedBy": [], "measures": [], "filteredBy": []}  # noqa: E731
        rows = [row("here", "q", count=6, shape=None) | {"shape": shape("visits_here")},
                row("other", "q", count=3) | {"shape": shape("sites")},
                row("joined", "q", count=1) | {"shape": shape("by_site")},
                row("fast", "q", ms=5.0, count=90) | {"shape": shape("visits_here")}]
        refused = self.sources(BASE)[1]
        # A gate a source joins stops a warehouse table over it, not an extract, so `either` leaves by_site a way.
        self.assertEqual([b["source"] for b in gate_shape.blocked(rows, refused, ["stored", "extract"], 1000.0)],
                         ["visits_here"])
        found = gate_shape.blocked(rows, refused, ["stored"], 1000.0)
        self.assertEqual([(b["source"], b["fields"], b["inherited"], b["slow_share"]) for b in found],
                         [("visits_here", ["area"], True, .6), ("by_site", ["area"], False, .1)])
        said = gate_shape.beyond_fastest(found, .3)
        self.assertIn("fastest speeds up 30% of the slow runs, and 60% of them read visits_here", said)
        self.assertIn("(it reads area)", said)
        self.assertIn('"A new source for a shared key"', said)
        self.assertIsNone(gate_shape.beyond_fastest(found, .6))
        self.assertIsNone(gate_shape.beyond_fastest(found[1:], 0), "a joined gate cannot be declared on a new source")

    def test_a_rewritten_query_on_the_new_source_must_say_what_runs_when_it_has_no_row(self):
        new = "run: visits_by_area -> { group_by: area }"
        self.assertEqual(gate_shape.no_fallback(["visits_by_area"], [
            {"qid": "bare", "query": new}, {"qid": "whole", "query": new, "when_empty": "run: visits_here -> x"},
            {"qid": "old", "query": "run: visits -> x"}]), ["bare"])


if __name__ == "__main__":
    unittest.main()
