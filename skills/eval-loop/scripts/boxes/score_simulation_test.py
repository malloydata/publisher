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


class ACandidatesTables(unittest.TestCase):
    def test_a_candidate_holds_no_path_of_the_machine_that_simulated_it(self):
        path = "orders@file:///Users/someone/models (1)/a, b: c/orders.malloy"
        option = {"option": "x", "tables": [{**TABLE, "name": path}, {"kind": "refused", "source": path, "name": path,
                                            "verdict_message": f"{path} is refused", "rows": 3, "grain": []}]}
        got = score_simulation.candidate_of(option, "sb-base").tables
        self.assertEqual(got, [{**TABLE, "name": "orders"}, {"kind": "refused", "source": "orders", "name": "orders",
                               "verdict_message": "orders is refused", "rows": 3, "grain": []}])
        self.assertEqual(option["tables"][0]["name"], path)


class KeepRule(unittest.TestCase):
    def test_kept_when_the_aimed_queries_would_be_stored_within_budget(self):
        _, d = run(OBJ, ["by_category"])
        self.assertEqual((d.result, d.reason), ("kept", "kept: every aimed item improved (1); no aimed item slower "
                                                        "by more than 20% and 30 ms; build within budget held (True "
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

    def test_two_forecasts_read_off_different_base_replays_are_not_compared(self):
        # The same class as a replay scored against the wrong baseline: the baseline forecast and the
        # candidate's must stand on one base replay, or their difference is the two replays' too.
        w, m = base_measurement()
        other = measure_replay.measurement_of(w.items, [{**it["event"], "median_ms": 999.0} for it in m.items], {},
                                              "sb-base", w.id, "t8", "t9")
        self.assertNotEqual(other.id, m.id)
        cand = score_simulation.candidate_of({"option": "candidate", "tables": [TABLE]}, "sb-base", [])
        with self.assertRaisesRegex(compare.CompareRefused, "the two forecasts read different base replays"):
            compare.compare(score_simulation.score(m, w, OBJ), score_simulation.score(other, w, OBJ, cand))

    def test_two_forecasts_made_with_other_constants_are_not_compared(self):
        # The same class: one base replay, and the baseline forecast read with other constants than the
        # candidate's. Their difference would be the constants' as much as the tables'.
        w, m = base_measurement()
        cand = score_simulation.candidate_of({"option": "candidate", "tables": [TABLE]}, "sb-base", [])
        with self.assertRaisesRegex(compare.CompareRefused, "the two forecasts were made with different constants"):
            compare.compare(score_simulation.score(m, w, OBJ),
                            score_simulation.score(m, w, {**OBJ, "table_read_ms": 400.0}, cand))

    def test_a_forecast_decides_only_the_candidate_it_was_made_for(self):
        # The second review: B's tables leave its aimed query live, so B is dropped on its own forecast.
        # Handed the Comparison of A's forecast, the CLI decided B on A's numbers and kept it.
        w, m = base_measurement()
        a = score_simulation.candidate_of({"option": "a", "tables": [TABLE]}, "sb-base", ["by_category"])
        b = score_simulation.candidate_of({"option": "b", "tables": [{**TABLE, "grain": ["region"]}]}, "sb-base",
                                          ["by_category"])
        before = score_simulation.score(m, w, OBJ)
        of_a = compare.compare(before, score_simulation.score(m, w, OBJ, a))
        of_b = compare.compare(before, score_simulation.score(m, w, OBJ, b))
        self.assertEqual((of_a.candidate_id, of_b.candidate_id), (a.id, b.id))
        self.assertEqual(decide.decide(of_a, decide.SIMULATION_RULE, a.aims, a.id).result, "kept")
        self.assertEqual(decide.decide(of_b, decide.SIMULATION_RULE, b.aims, b.id).result, "dropped")
        with self.assertRaises(ValueError) as e:
            decide.decide(of_a, decide.SIMULATION_RULE, b.aims, b.id)
        self.assertEqual(str(e.exception),
                         f"Refused: this comparison is of candidate {a.id}, so it does not decide candidate "
                         f"{b.id}. Fix: compare the scorecard made for {b.id} (box.py score --instrument "
                         f"simulation --candidate {b.id}), then decide that comparison.")
        # The forecast with no table names no candidate: the baseline alone decides nothing of anyone.
        self.assertEqual(compare.compare(before, before).candidate_id, "")

    def test_the_cli_refuses_another_candidates_forecast_and_stores_nothing(self):
        import contextlib
        import io
        import json
        import box as box_cli
        w, m = base_measurement()
        with tempfile.TemporaryDirectory() as t:
            st = Store(pathlib.Path(t), "p")
            subject = values.Subject(content_hash="base", environment="e", package="p", model_path="m.malloy",
                                     mcp_url="", publisher="http://localhost:1", search_mode="")
            m = measure_replay.measurement_of(w.items, [it["event"] for it in m.items], {}, subject.id, w.id, "t0", "t1")
            st.write_workload(w), st.write_subject(subject), st.write_measurement(m, subject, w)
            opts = pathlib.Path(t) / "options.json"
            opts.write_text(json.dumps({"options": [{"option": "a", "tables": [TABLE]},
                                                    {"option": "b", "tables": [{**TABLE, "grain": ["region"]}]}]}))
            sets = pathlib.Path(t) / "set"
            sets.mkdir()

            def box(*args):
                out = io.StringIO()
                with contextlib.redirect_stdout(out):
                    code = box_cli.main([args[0], "--record", t, *args[1:]])
                return code, out.getvalue()

            def made(*args):
                code, out = box(*args)
                self.assertEqual(code, 0, out)
                return out.split(" ", 2)[1].rstrip(":")
            ids = {o: made("candidate", "--subject", subject.id, "--options", str(opts), "--option", o, "--aim",
                           "by_category") for o in ("a", "b")}
            base = made("score", "--instrument", "simulation", "--measurement", m.id, "--set", str(sets))
            sc = {o: made("score", "--instrument", "simulation", "--measurement", m.id, "--set", str(sets),
                          "--candidate", ids[o]) for o in ("a", "b")}
            cmp_ = {o: made("compare", "--base", base, "--candidate", sc[o]) for o in ("a", "b")}
            code, out = box("decide", "--comparison", cmp_["a"], "--candidate", ids["b"])
            self.assertEqual(code, 1, out)
            self.assertIn(f"Refused: this comparison is of candidate {ids['a']}, so it does not decide candidate "
                          f"{ids['b']}", out)
            self.assertEqual(st.rows("decision"), [])
            # Each on its own forecast.
            self.assertIn("kept", box("decide", "--comparison", cmp_["a"], "--candidate", ids["a"])[1])
            self.assertIn("dropped", box("decide", "--comparison", cmp_["b"], "--candidate", ids["b"])[1])
            # A comparison read back from the record still names its candidate.
            self.assertEqual(st.comparison(cmp_["a"]).candidate_id, ids["a"])

    def test_an_aimed_query_the_forecast_does_not_hold_is_unread_never_kept(self):
        # Finding 3's rule, which the simulation's rule already kept: an aim outside the evidence is unknown.
        _, d = run(OBJ, ["by_category", "not_a_query"])
        self.assertEqual((d.result, d.reason), ("undecided", "undecided: aimed items not judged on both sides: "
                                                             "not_a_query"))

    def test_a_scorecard_reads_back_equal(self):
        sc, d = run(OBJ, ["by_category"])
        self.assertEqual((sc.golden_id, sc.candidate_id), ("", d.candidate_id))
        cand = score_simulation.candidate_of({"option": "candidate", "tables": [TABLE]}, "sb-base", ["by_category"])
        self.assertEqual((cand.diff, cand.tables), ("", [TABLE]))
        with tempfile.TemporaryDirectory() as t:
            st = Store(pathlib.Path(t), "p")
            st.write_scorecard(sc)
            st.write_candidate(cand)
            self.assertEqual(st.scorecard(sc.id), sc)
            self.assertEqual(st.candidate(cand.id), cand)
            self.assertEqual(st.rows("candidate")[0]["kind"], "latency")


if __name__ == "__main__":
    unittest.main()
