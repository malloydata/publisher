"""The simulation through the boxes gives simulate.py's own forecast, and its keep rule."""
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import compare, decide, measure_replay, score_simulation, values
from boxes.store import Store

import simulate as sim  # noqa: E402
from simulate_test import OBJ, ROWS  # noqa: E402

TABLE = {"kind": "rollup", "source": "order_items", "grain": ["category", "region"], "measures": ["total_sales"],
         "tier": "estimate"}


def base_measurement():
    items = [{"qid": r["qid"], "query": f"run: order_items -> {r['qid']}", "modelPath": "m.malloy",
              "count": r["count"]} for r in ROWS]
    w = values.Workload(set_name="t", version="v1", items=items)
    rows = [{**r, "query": i["query"], "givens": None, "error": None} for r, i in zip(ROWS, items)]
    return w, measure_replay.measurement_of(items, rows, {}, "sb-base", w.id, "t0", "t1")


def run(obj, aims):
    w, m = base_measurement()
    cand = score_simulation.candidate_of({"option": "candidate", "tables": [TABLE]}, "sb-base", aims)
    before = score_simulation.score(m, w, obj)
    after = score_simulation.score(m, w, obj, cand)
    return after, decide.decide(compare.compare(before, after), decide.SIMULATION_RULE, cand.aims, cand.id)


class Referee(unittest.TestCase):
    def test_covered_queries_predicted_times_and_reasons_are_simulates_own(self):
        opts, preds = sim.options(ROWS, [TABLE], OBJ, candidate=True)
        today = {p["qid"]: (p["covered"], p["predicted_ms"], p["why_not"]) for p in preds if p["option"] == "candidate"}
        sc, _ = run(OBJ, [])
        boxed = {v["qid"]: (v["status"] == "stored", v["predicted_ms"], None if v["status"] == "stored" else v["why"])
                 for v in sc.items}
        self.assertEqual(boxed, today)
        self.assertEqual(today, {
            "by_category": (True, 10.0, None), "by_cat_region": (True, 10.0, None),
            "returned": (False, 15.0, "GRAIN_TOO_COARSE: the grain lacks status"),
            "by_brand": (False, 200.0, "GRAIN_TOO_COARSE: the grain lacks brand")})
        self.assertEqual(sc.totals["saved_ms_per_day"],
                         next(o for o in opts if o["option"] == "candidate")["saved_ms_per_day"])


class KeepRule(unittest.TestCase):
    def test_kept_when_the_aimed_queries_would_be_stored_within_budget(self):
        _, d = run(OBJ, ["by_category"])
        self.assertEqual((d.result, d.reason), ("kept", "kept: every aimed item improved (1); build within budget "
                                                        "held (True -> True); cost within budget held (True -> True)"))

    def test_dropped_when_an_aimed_query_stays_live_or_the_builds_break_the_budget(self):
        _, d = run(OBJ, ["by_brand"])
        self.assertEqual(d.reason, "dropped: aimed items did not improve: by_brand")
        _, d = run({**OBJ, "max_build_ms_per_day": 100.0}, ["by_category"])
        self.assertEqual(d.reason, "dropped: build within budget fell (True -> False)")

    def test_a_scorecard_reads_back_equal(self):
        sc, _ = run(OBJ, ["by_category"])
        with tempfile.TemporaryDirectory() as t:
            st = Store(pathlib.Path(t), "p")
            st.write_scorecard(sc)
            self.assertEqual(st.scorecard(sc.id), sc)


if __name__ == "__main__":
    unittest.main()
