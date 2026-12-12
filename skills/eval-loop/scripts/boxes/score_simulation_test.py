"""The simulation through the boxes gives simulate.py's own forecast, and its keep rule."""
import dataclasses
import json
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
        self.assertEqual((d.result, d.reason), ("kept", "kept: every aimed item improved (1); no aimed item slower "
                                                        "by more than 20% and 10 ms; build within budget held (True "
                                                        "-> True); cost within budget held (True -> True)"))

    def test_dropped_when_the_stored_table_would_be_slower_than_the_query_runs_live(self):
        """The storefront case: a rollup predicted at 40 ms for a query that ran live in 7 ms."""
        rows = [{**ROWS[0], "median_ms": 7, "count": 1}]
        items = [{"qid": r["qid"], "query": "run: order_items -> by_category", "modelPath": "m.malloy", "count": 1}
                 for r in rows]
        w = values.Workload(set_name="t", version="v1", items=items)
        m = measure_replay.measurement_of(items, [{**r, "query": items[0]["query"], "givens": None, "error": None}
                                                  for r in rows], {}, "sb-base", w.id, "t0", "t1")
        obj = {**OBJ, "table_read_ms": 40.0}
        cand = score_simulation.candidate_of({"option": "rollup", "tables": [TABLE]}, "sb-base", ["by_category"])
        before, after = score_simulation.score(m, w, obj), score_simulation.score(m, w, obj, cand)
        self.assertEqual([(v["status"], v["predicted_ms"]) for v in (*before.items, *after.items)],
                         [("live", 7.0), ("stored", 40.0)])
        d = decide.decide(compare.compare(before, after), decide.simulation_rule(0.2, 10.0), cand.aims, cand.id)
        self.assertEqual((d.result, d.reason), ("dropped", "dropped: 1 aimed item(s) slower by more than 20% and "
                                                           "10 ms: by_category 7.000 -> 40.000 ms"))
        # Within the band and floor it holds: 7 ms to 15 ms is under the 10 ms floor.
        obj = {**OBJ, "table_read_ms": 15.0}
        after = score_simulation.score(m, w, obj, cand)
        d = decide.decide(compare.compare(score_simulation.score(m, w, obj), after), decide.simulation_rule(0.2, 10.0),
                          cand.aims, cand.id)
        self.assertEqual(d.result, "kept")

    def test_dropped_when_an_aimed_query_stays_live_or_the_builds_break_the_budget(self):
        _, d = run(OBJ, ["by_brand"])
        self.assertEqual(d.reason, "dropped: aimed items did not improve: by_brand")
        _, d = run({**OBJ, "max_build_ms_per_day": 100.0}, ["by_category"])
        self.assertEqual(d.reason, "dropped: build within budget fell (True -> False)")

    def test_a_scorecard_reads_back_equal(self):
        sc, d = run(OBJ, ["by_category"])
        self.assertEqual((sc.key_id, sc.candidate_id), ("", d.candidate_id))
        cand = score_simulation.candidate_of({"option": "candidate", "tables": [TABLE]}, "sb-base", ["by_category"])
        self.assertEqual((cand.diff, cand.tables), ("", [TABLE]))
        with tempfile.TemporaryDirectory() as t:
            st = Store(pathlib.Path(t), "p")
            st.write_scorecard(sc)
            st.write_candidate(cand)
            self.assertEqual(st.scorecard(sc.id), sc)
            self.assertEqual(st.candidate(cand.id), cand)
            self.assertEqual(st.rows("candidate")[0]["kind"], "latency")

    def test_a_candidate_and_scorecard_stored_before_their_fields_read_back_with_their_ids(self):
        """Before Candidate had `tables` its diff held them as JSON, and the Scorecard named it in key_id."""
        old = values.Candidate(base_subject_id="sb-base", diff=json.dumps({"tables": [TABLE]}), aims=["by_category"],
                               title="candidate")
        w, m = base_measurement()
        sc = score_simulation.score(m, w, OBJ, old)
        sc = dataclasses.replace(sc, key_id=old.id, candidate_id="")
        with tempfile.TemporaryDirectory() as t:
            st = Store(pathlib.Path(t), "p")
            st.write_candidate(old)
            st.write_scorecard(sc)
            back = st.candidate(old.id)
            self.assertEqual((back.id, back.tables, score_simulation.tables_of(back)), (old.id, [], [TABLE]))
            self.assertEqual(st.scorecard(sc.id).id, sc.id)


if __name__ == "__main__":
    unittest.main()
