"""simulate.py: options from a replay, a dry-run candidate, and the check against a replay."""
import io
import json
import pathlib
import shutil
import sys
import tempfile
import unittest
import unittest.mock
import urllib.error

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import simulate as sim  # noqa: E402

OBJ = {"objective": "weighted_ms", "max_staleness_hours": 6.0, "max_build_ms_per_day": None,
       "max_usd_per_day": None, "usd_per_compute_hour": 3.0, "usd_per_tb_scanned": None,
       "table_read_ms": 10.0}


def row(qid, grouped, measures, ms, count=1, filtered=(), kind="live", source="order_items"):
    return {"qid": qid, "source": source, "median_ms": ms, "count": count,
            "served_by": {"kind": kind},
            "shape": {"sourceName": source, "groupedBy": list(grouped),
                      "filteredBy": list(filtered), "measures": list(measures)}}


# Shapes as Publisher 0.18.1's path report gave them for the perfshop bench.
ROWS = [row("by_category", ["category"], ["total_sales"], 35, 120),
        row("by_cat_region", ["category", "region"], ["total_sales"], 55, 30),
        row("returned", ["category"], ["order_item_count"], 15, 15, filtered=["status"]),
        row("by_brand", ["brand"], ["total_sales"], 200, 8)]


class Coverage(unittest.TestCase):
    def table(self, grain, measures):
        return {"kind": "rollup", "source": "order_items", "grain": grain, "measures": measures}

    def test_a_grain_answers_a_query_whose_fields_and_measures_it_holds(self):
        t = self.table(["category", "region"], ["total_sales"])
        self.assertEqual(sim.covers(t, ROWS[0]), (True, None))
        self.assertEqual(sim.covers(t, ROWS[1]), (True, None))

    def test_a_filter_field_must_be_in_the_grain_too(self):
        ok, why = sim.covers(self.table(["category"], ["order_item_count"]), ROWS[2])
        self.assertFalse(ok)
        self.assertEqual(why, "GRAIN_TOO_COARSE: the grain lacks status")

    def test_a_measure_the_table_does_not_store_is_named(self):
        ok, why = sim.covers(self.table(["category"], ["total_margin"]), ROWS[0])
        self.assertEqual((ok, why), (False, "MISSING_FIELD: the table does not store total_sales"))

    def test_a_query_with_no_shape_is_never_counted_as_answered(self):
        self.assertFalse(sim.covers(self.table(["category"], ["total_sales"]),
                                    {**ROWS[0], "shape": None})[0])


class Options(unittest.TestCase):
    def test_proposed_grains_are_each_live_querys_and_their_union(self):
        grains = [t["grain"] for t in sim.proposed_tables(ROWS)]
        self.assertIn(["category"], grains)
        self.assertIn(["category", "status"], grains)
        self.assertIn(["brand", "category", "region", "status"], grains)
        # A query a table already answers proposes nothing.
        done = [row("q", ["x"], ["m"], 5, kind="rollup")]
        self.assertEqual(sim.proposed_tables(done), [])

    def test_an_option_predicts_time_saved_build_and_staleness(self):
        t = {"kind": "rollup", "source": "order_items", "grain": ["category", "region"],
             "measures": ["total_sales"], "tier": "estimate"}
        opt, preds = sim.score(ROWS, [t], OBJ, "x")
        # by_category and by_cat_region drop to table_read_ms.
        self.assertEqual(opt["covered"], 2)
        self.assertEqual(opt["saved_ms_per_day"], 120 * 25 + 30 * 45)
        # Built about as slowly as the slowest live query on the source, four
        # times a day to keep data within six hours.
        self.assertEqual((opt["build_ms"], opt["refreshes_per_day"], opt["staleness_hours"]),
                         (200, 4, 6.0))
        # Build time is a limit, never netted against the time saved.
        self.assertNotIn("net_ms_per_day", opt)
        self.assertEqual(opt["build_ms_per_day"], 800)
        base, _ = sim.score(ROWS, [], OBJ, "baseline")
        self.assertLess(opt["usd_per_day"], base["usd_per_day"])
        self.assertEqual(opt["usd_per_day"],
                         round(opt["warehouse_usd_per_day"] + opt["credible_usd_per_day"], 4))
        # A warehouse table is read on the warehouse; a Credible one at
        # Credible's rate, when one is given.
        self.assertEqual(opt["credible_usd_per_day"], 0.0)
        on = {**OBJ, "table_storage": "credible", "credible_usd_per_compute_hour": 3.0}
        dear, _ = sim.score(ROWS, [t], on, "x")
        cheap, _ = sim.score(ROWS, [t], {**on, "credible_usd_per_compute_hour": 0.01}, "x")
        self.assertLess(cheap["credible_usd_per_day"], dear["credible_usd_per_day"])
        self.assertLess(cheap["warehouse_usd_per_day"], opt["warehouse_usd_per_day"])
        either, _ = sim.score(ROWS, [t], {**on, "table_storage": "either",
                                          "credible_usd_per_compute_hour": 0.01}, "x")
        self.assertEqual(either["usd_per_day"], cheap["usd_per_day"])
        self.assertEqual({p["qid"]: p["predicted_ms"] for p in preds}["by_category"], 10.0)

    def test_a_limit_makes_an_option_infeasible_and_says_why(self):
        t = {"kind": "rollup", "source": "order_items", "grain": ["brand"],
             "measures": ["total_sales"], "tier": "estimate"}
        opt, _ = sim.score(ROWS, [t], {**OBJ, "max_build_ms_per_day": 100.0}, "x")
        self.assertFalse(opt["feasible"])
        self.assertIn("its builds take 800 ms of warehouse time a day (200 ms a refresh, 4 a day), over the "
                      "daily build budget of 100 ms (max_build_ms_per_day)", opt["why_not"])

    def test_options_rank_feasible_first_then_by_the_objective(self):
        opts, _ = sim.options(ROWS, sim.proposed_tables(ROWS), OBJ, candidate=False)
        feasible = [o for o in opts if o["feasible"]]
        base = next(o for o in feasible if o["option"] == "baseline")
        self.assertTrue(all(o["objective_after"] <= base["objective_after"] for o in feasible))
        after = [o["objective_after"] for o in opts if o["feasible"]]
        self.assertEqual(after, sorted(after))

    def test_bytes_a_server_did_not_report_are_unknown_not_zero(self):
        # Through a proxy to a host, queryCostBytes is null on every query.
        rows = [{**r, "query_cost_bytes": None} for r in ROWS]
        opts, _ = sim.options(rows, sim.proposed_tables(rows), OBJ, candidate=False)
        built = [o for o in opts if o.get("tables")]
        self.assertTrue(built)
        for o in opts:
            self.assertIsNone(o["warehouse_bytes_per_day"], o["option"])
            self.assertGreater(o["bytes_unreported"], 0)
        self.assertTrue(all(o["build_bytes"] is None for o in built))
        self.assertIn("bytes scanned not reported", sim.report({"options": opts, "predictions": [],
                                                                "objective": OBJ, "assumptions": [],
                                                                "unmergeable": [], "label": "x",
                                                                "tier": "estimate", "from": "r",
                                                                "packageErrors": []}))
        # Reported bytes still add up.
        rows = [{**r, "query_cost_bytes": 1000} for r in ROWS]
        base = next(o for o in sim.options(rows, [], OBJ, candidate=False)[0] if o["option"] == "baseline")
        self.assertEqual(base["bytes_unreported"], 0)
        self.assertGreater(base["warehouse_bytes_per_day"], 0)

    def test_no_table_is_proposed_on_a_source_the_router_blocked_for_a_string_comparison(self):
        blocked_row = {**ROWS[0], "skipped": [{"kind": "rollup", "outcome": "skipped",
                                               "reason": "ROW_LEVEL_GATE", "detail": "collation"}]}
        blocked = sim.rules.string_gate_blocks([blocked_row])
        self.assertEqual(list(blocked), ["order_items"])
        tables = sim.proposed_tables(ROWS)
        self.assertTrue(tables)
        self.assertEqual(sim.block_tables(tables, blocked), [])
        self.assertEqual(len(blocked["order_items"]["tables"]), len(tables))
        text = sim.report({"options": [], "predictions": [], "objective": OBJ, "assumptions": [],
                           "unmergeable": [], "label": "x", "tier": "estimate", "from": "r",
                           "packageErrors": [], "gate_blocked": blocked})
        self.assertIn("blocked: a string comparison the stored table can't prove (collation)", text)
        self.assertIn("propose no other table", text)
        # A grain skip blocks nothing.
        grain = {**ROWS[0], "skipped": [{"reason": "GRAIN_TOO_COARSE"}]}
        self.assertEqual(sim.rules.string_gate_blocks([grain]), {})

    def test_p95_counts_each_query_as_often_as_it_ran(self):
        self.assertEqual(sim.rules.weighted_percentile([(10, 99), (1000, 1)], 0.95), 10)
        self.assertEqual(sim.rules.weighted_percentile([(10, 90), (1000, 10)], 0.95), 1000)


LATENCY = {**OBJ, "objective": "latency", "max_staleness_hours": 24.0,
           "max_build_ms_per_day": 3_600_000.0, "slow_query_ms": 1000.0, "latency_band": 0.2,
           "usd_per_compute_hour": None}


def copy_of(source, rows):
    return {"kind": "materialized", "source": source, "name": f"copy of {source}", "grain": [],
            "measures": [], "tier": "estimate", "rows": rows}


class LatencyGoal(unittest.TestCase):
    """The default goal: lower each query's latency with answers unchanged.
    Build time is a limit (a daily budget), never netted against the time a
    replay saved, and a workload's counts never decide go or no-go."""

    # Each query ran once in the week, as in a demo: 4.8 s saved a day in all.
    SLOW = [row("q1", ["category"], ["total_sales"], 2600),
            row("q2", ["brand"], ["total_sales"], 2400),
            row("q3", ["region"], ["order_item_count"], 300)]

    def test_a_long_daily_build_that_cuts_each_querys_latency_is_chosen(self):
        # One build takes 11.7 s a day to save 4.8 s on queries that ran
        # once: rejected when build time was netted against query time.
        t = {"kind": "rollup", "source": "order_items", "grain": ["brand", "category", "region"],
             "measures": ["order_item_count", "total_sales"], "tier": "estimate", "build_ms": 11_700.0}
        picked, how = sim.choose(self.SLOW, [t], LATENCY)
        self.assertEqual(picked, [t], how)
        opt, _ = sim.score(self.SLOW, picked, LATENCY, "fastest")
        self.assertTrue(opt["feasible"], opt["why_not"])
        self.assertGreater(opt["build_ms_per_day"], opt["saved_ms_per_day"])
        self.assertEqual((opt["p50_before_ms"], opt["p50_after_ms"]), (2400, 10.0))
        self.assertEqual((opt["p95_before_ms"], opt["p95_after_ms"]), (2600, 10.0))
        self.assertEqual((opt["slow_share_before"], opt["slow_share_after"]), (0.6667, 0.0))
        self.assertEqual((opt["build_ms"], opt["refreshes_per_day"], opt["max_build_ms_per_day"]),
                         (11_700.0, 1, 3_600_000.0))
        self.assertEqual(opt["faster_queries"], 3)

    def test_how_often_a_query_ran_does_not_decide_whether_it_is_chosen(self):
        t = {"kind": "rollup", "source": "order_items", "grain": ["category"],
             "measures": ["total_sales"], "tier": "estimate", "build_ms": 600_000.0}
        for count in (1, 1000):
            rows = [{**self.SLOW[0], "count": count}, *self.SLOW[1:]]
            self.assertEqual(sim.choose(rows, [t], LATENCY)[0], [t], count)

    def test_builds_over_the_daily_budget_are_refused_with_the_reason(self):
        t = {"kind": "rollup", "source": "order_items", "grain": ["category"],
             "measures": ["total_sales"], "tier": "estimate", "build_ms": 200_000.0}
        hourly = {**LATENCY, "max_staleness_hours": 1.0}
        opt, _ = sim.score(self.SLOW, [t], hourly, "x")
        self.assertFalse(opt["feasible"])
        self.assertEqual(opt["why_not"],
                         "its builds take 80 min of warehouse time a day (3.33 min a refresh, 24 a day), "
                         "over the daily build budget of 60 min (max_build_ms_per_day)")
        picked, how = sim.choose(self.SLOW, [t], hourly)
        self.assertEqual(picked, [])
        # The same table refreshed daily fits the budget and is chosen.
        self.assertEqual(sim.choose(self.SLOW, [t], LATENCY)[0], [t])

    def test_a_table_that_moves_no_query_past_the_noise_is_not_built(self):
        fast = [row("q", ["category"], ["total_sales"], 11)]
        t = {"kind": "rollup", "source": "order_items", "grain": ["category"],
             "measures": ["total_sales"], "tier": "estimate"}
        self.assertEqual(sim.choose(fast, [t], LATENCY)[0], [])

    def test_between_equally_fast_sets_the_one_with_fewer_tables_wins(self):
        a = {"kind": "rollup", "source": "order_items", "grain": ["brand", "category", "region"],
             "measures": ["order_item_count", "total_sales"], "tier": "estimate", "rows": 10}
        b = {"kind": "rollup", "source": "order_items", "grain": ["category"],
             "measures": ["total_sales"], "tier": "estimate", "rows": 10}
        self.assertEqual(sim.choose(self.SLOW, [b, a], LATENCY)[0], [a])

    def test_the_report_states_the_goal_and_each_querys_forecast(self):
        tables = sim.proposed_tables(self.SLOW)
        opts, preds = sim.options(self.SLOW, tables, LATENCY, candidate=False)
        self.assertEqual([o["option"] for o in opts if o.get("how_found")], ["fastest"])
        said = sim.report({"objective": LATENCY, "options": opts, "predictions": preds,
                           "assumptions": [], "label": "s"})
        self.assertIn("goal: lower the latency of each query, with every answer unchanged: the share of "
                      "runs over 1 s, then the p95, then the p50. Limits, not costs to net against the "
                      "time saved: tables refresh daily, and a day's builds take at most 60 min of "
                      "warehouse time", said)
        self.assertIn("fastest, query by query", said)
        self.assertIn("q1", said.split("fastest, query by query")[1])


class StoredSources(unittest.TestCase):
    """A stored copy of a source: the model's shape unchanged, only where the
    data is read from. Scored from its rows and a measured read speed."""

    def distinct(self, qid, ms, source="order_items"):
        return {**row(qid, ["category"], ["buyers"], ms, source=source), "distinct_count": True,
                "unmergeable": ["buyers is a distinct count (count(x))"]}

    def test_every_source_with_a_live_query_gets_a_stored_copy_candidate(self):
        tables = sim.proposed_tables([self.distinct("d", 2000)])
        self.assertEqual([(t["kind"], t["source"]) for t in tables], [("materialized", "order_items")])

    def test_a_small_copy_answers_distinct_counts_no_rollup_can_and_is_chosen(self):
        rows = [self.distinct("d1", 2000), self.distinct("d2", 3000)]
        copy = copy_of("order_items", 400_000)
        self.assertEqual(sim.choose(rows, [copy], LATENCY)[0], [copy])
        opt, preds = sim.score(rows, [copy], LATENCY, "x")
        self.assertEqual((opt["covered"], opt["p95_after_ms"]), (2, 10.0))
        self.assertEqual({p["method"] for p in preds}, {"small table (400,000 rows)"})

    def test_a_large_copy_is_forecast_from_its_rows_and_a_measured_read_speed(self):
        plain = row("sum", ["category"], ["total_sales"], 3000)
        copy = copy_of("order_items", 64_000_000)
        f = sim.costmodel.read_forecast(copy, plain, LATENCY)
        # 64 million rows at 64 million rows a second, plus a table read.
        self.assertEqual((f["ms"], f["low"], f["high"]), (1010.0, 252.5, 4040.0))
        self.assertEqual(f["method"], "stored copy, from its size: 64,000,000 rows at 64,000,000 rows a "
                                      "second, measured on Credible dev")
        self.assertEqual(sim.choose([plain], [copy], LATENCY)[0], [copy])
        # A distinct count reads far slower: forecast slower than live, so not chosen.
        d = self.distinct("d", 3000)
        slow = sim.costmodel.read_forecast(copy, d, LATENCY)
        self.assertGreater(slow["ms"], 3000)
        self.assertIn("(a distinct count)", slow["method"])
        self.assertEqual(sim.choose([d], [copy], LATENCY)[0], [])
        # A speed measured on this target replaces the default.
        fast = {**LATENCY, "stored_distinct_rows_per_second": 640_000_000.0}
        self.assertEqual(sim.costmodel.read_forecast(copy, d, fast)["ms"], 110.0)
        self.assertEqual(sim.choose([d], [copy], fast)[0], [copy])

    def test_a_copy_whose_rows_nobody_counted_is_shown_but_not_chosen(self):
        plain = row("sum", ["category"], ["total_sales"], 3000)
        copy = {**copy_of("order_items", None)}
        self.assertIn("rows unknown", sim.costmodel.read_forecast(copy, plain, LATENCY)["method"])
        self.assertEqual(sim.choose([plain], [copy], LATENCY)[0], [])

    def test_a_query_through_a_join_needs_the_joined_source_stored_too(self):
        q = row("by_user", ["users.country"], ["total_sales"], 3000)
        obj = {**LATENCY, "join_aliases": {"order_items": {"users": "people"}}}
        items, people = copy_of("order_items", 1000), copy_of("people", 1000)
        opt, preds = sim.score([q], [items], obj, "x")
        self.assertEqual(opt["covered"], 0)
        self.assertEqual(preds[0]["why_not"], "JOIN_NOT_STORED: the query reads people through a join, "
                                              "and this option does not store it")
        # The smallest set that moves the query is both sources.
        self.assertEqual(sim.choose([q], [items, people], obj)[0], [items, people])
        # A source read only through a join gets a stored-copy candidate of its own.
        self.assertEqual([t["source"] for t in sim.proposed_tables([q], obj) if t["kind"] == "materialized"],
                         ["order_items", "people"])

    def test_join_names_are_read_from_the_model(self):
        d = pathlib.Path(tempfile.mkdtemp())
        (d / "m.malloy").write_text(
            "source: people is c.table('p') extend {}\n"
            "source: base is c.table('o') extend { join_one: users is people on user_id = users.id }\n"
            "source: order_items is base extend { join_one: products with product_id }\n")
        self.assertEqual(sim.join_aliases(d)["order_items"], {"users": "people", "products": "products"})
        shutil.rmtree(d)


class StoredJoins(unittest.TestCase):
    def test_joins_are_read_with_those_a_source_inherits(self):
        import tempfile
        d = pathlib.Path(tempfile.mkdtemp())
        (d / "m.malloy").write_text(
            "source: sites is t1 extend { measure: n is count() }\n"
            "source: obs is t2 extend {\n  join_one: species with code\n"
            "  join_one: sites on a = sites.a\n}\n"
            "source: fw is obs extend { view: v is { group_by: x } }\n")
        got = sim.model_joins(d)
        self.assertEqual((got["obs"], got["fw"], got["sites"]), ({"species", "sites"}, {"species", "sites"}, set()))

    def test_a_stored_copy_of_a_joined_source_blocks_rollups_on_sources_that_join_it(self):
        obj = {**OBJ, "table_storage": "credible", "joins": {"order_items": {"users"}}}
        copy = {"kind": "materialized", "source": "users", "rows": 10}
        roll = {"kind": "rollup", "source": "order_items", "grain": ["category"],
                "measures": ["total_sales"]}
        both, _ = sim.score(ROWS, [copy, roll], obj, "x")
        self.assertFalse(both["feasible"])
        self.assertIn("users (which order_items joins) is stored", both["why_not"])
        alone, _ = sim.score(ROWS, [roll], obj, "x")
        self.assertTrue(alone["feasible"])
        # The greedy search takes the best step that keeps the option
        # buildable, not the best step alone.
        with unittest.mock.patch.object(sim, "EXACT_LIMIT", 0):
            got, how = sim.choose(ROWS, [copy, roll], {**obj, "measured": {}})
        self.assertTrue(how.startswith("greedy"))
        self.assertEqual([t["kind"] for t in got], ["rollup"])


class RouterRules(unittest.TestCase):
    T = {"kind": "rollup", "source": "order_items", "grain": ["brand.name", "category"],
         "measures": ["total_sales"]}

    def row(self, query):
        return {**row("q", ["brand.name"], ["total_sales"], 100), "query": query}

    def test_a_joined_field_is_served_only_under_a_name_of_the_querys_own(self):
        ok, why = sim.covers(self.T, self.row("run: order_items -> { group_by: brand.name; aggregate: total_sales }"))
        self.assertFalse(ok)
        self.assertIn("JOINED_FIELD", why)
        ok, _ = sim.covers(self.T, self.row("run: order_items -> { group_by: b is brand.name; aggregate: total_sales }"))
        self.assertTrue(ok)

    def test_a_field_the_router_refused_on_a_built_rollup_is_not_predicted_again(self):
        t = {**self.T, "grain": ["category"], "refused_fields": {"order_items": ["category"]}}
        ok, why = sim.covers(t, ROWS[0])
        self.assertFalse(ok)
        self.assertIn("REFUSED_FIELD", why)

    def test_a_check_learns_the_fields_the_router_refused(self):
        t = {"kind": "rollup", "source": "order_items", "grain": ["category"],
             "measures": ["total_sales"], "tier": "dry-run", "name": "tbl"}
        opts, preds = sim.options(ROWS, [t], OBJ, candidate=True)
        replay = [{**r, "min_ms": r["median_ms"], "served_by": {"kind": "live"},
                   "skipped": [{"kind": "rollup", "reason": "MISSING_FIELD", "detail": "the stored rollup cannot answer "
                                "with live's columns: the stored `category` (DOUBLE) cannot hold "
                                "live's integer exactly"}]} for r in ROWS]
        got = sim.check({"objective": OBJ, "options": opts, "predictions": preds}, replay)
        self.assertEqual(got["calibration"]["refused_fields"], {"order_items": ["category"]})


class ModelChanges(unittest.TestCase):
    def test_a_model_change_is_shown_but_never_picked_unless_allowed(self):
        r = {**row("q", ["season"], ["species_richness"], 900), "n_rows": 37, "query_cost_bytes": 2e9,
             "unmergeable": ["species_richness is a distinct count (count(x))"]}
        tables = sim.answer_tables([r])
        self.assertTrue(tables[0]["model_change"])
        got, _ = sim.choose([r], tables, OBJ)
        self.assertEqual(got, [])
        got, _ = sim.choose([r], tables, {**OBJ, "allow_model_changes": True})
        self.assertEqual([t["kind"] for t in got], ["answer"])

    def test_the_greedy_search_ends_with_no_table_another_makes_redundant(self):
        # `wide` answers both queries and `narrow` only one: whatever order the
        # search adds them in, the add-then-drop passes end on `wide` alone.
        a = {**row("a", ["x"], ["m"], 900, count=10), "query_cost_bytes": 2e9}
        b = {**row("b", ["y"], ["m"], 900, count=10), "query_cost_bytes": 2e9}
        narrow = {"kind": "answer", "source": "s1", "name": "narrow", "answers": ["a"], "rows": 5,
                  "build_ms": 10, "build_bytes": 0}
        wide = {"kind": "answer", "source": "s2", "name": "wide", "answers": ["a", "b"], "rows": 5,
                "build_ms": 10, "build_bytes": 0}
        obj = {**OBJ, "allow_model_changes": True}
        with unittest.mock.patch.object(sim, "EXACT_LIMIT", 0):
            got, _ = sim.choose([a, b], [narrow, wide], obj)
        self.assertEqual([t["name"] for t in got], ["wide"])


class Answers(unittest.TestCase):
    def test_an_answer_table_answers_its_own_query_distinct_counts_included(self):
        r = {**row("q", ["season"], ["species_richness"], 900), "n_rows": 37, "query_cost_bytes": 2e9,
             "unmergeable": ["species_richness is a distinct count (count(x))"]}
        [t] = sim.answer_tables([r])
        self.assertEqual((t["kind"], t["answers"], t["rows"], t["build_bytes"]), ("answer", ["q"], 37, 2e9))
        opt, preds = sim.score([r], [t], OBJ, "x")
        self.assertEqual((preds[0]["covered"], preds[0]["predicted_ms"]), (True, 10.0))
        self.assertTrue(t["model_change"])


class CountRows(unittest.TestCase):
    def test_a_rollup_is_counted_by_its_grain_groups_in_one_row(self):
        sent = []

        def fake(base, env, pkg, model, malloy, **kw):
            sent.append((model, malloy))
            return [{"rows__": 42}]
        cfg = unittest.mock.MagicMock()
        cfg.get.side_effect = lambda s, k: {"environment": "e", "package": "p"}[k]
        t = {"kind": "rollup", "source": "order_items", "grain": ["category", "brand.name"]}
        with unittest.mock.patch("publisher_rest.query", fake):
            failed = sim.count_rows(cfg, [{**ROWS[0], "modelPath": "m.malloy"}], [t])
        self.assertEqual((failed, t["rows"]), ([], 42))
        self.assertEqual(sent, [("m.malloy", "run: order_items -> { group_by: g0__ is category, "
                                             "g1__ is brand.name; aggregate: n__ is count() } "
                                             "-> { aggregate: rows__ is count() }")])
        # A second count of the same table reads the cache, not the warehouse.
        import tempfile
        cache = pathlib.Path(tempfile.mkdtemp()) / "row-counts.json"
        with unittest.mock.patch("publisher_rest.query", fake):
            sim.count_rows(cfg, [{**ROWS[0], "modelPath": "m.malloy"}], [dict(t, rows=None)], cache)
            again = dict(t, rows=None)
            sim.count_rows(cfg, [{**ROWS[0], "modelPath": "m.malloy"}], [again], cache)
        self.assertEqual((len(sent), again["rows"], again["rows_method"]), (2, 42, "counted (cached)"))


class HandTables(unittest.TestCase):
    def test_a_table_a_model_change_adds_answers_the_queries_it_names(self):
        t = {"kind": "materialized", "source": "summary", "grain": [], "measures": [],
             "rows": 2000, "answers": ["by_brand"]}
        opt, preds = sim.score(ROWS, [t], OBJ, "x")
        covered = {p["qid"] for p in preds if p["covered"]}
        self.assertEqual(covered, {"by_brand"})
        by = {p["qid"]: p for p in preds}["by_brand"]
        self.assertEqual((by["predicted_ms"], by["method"]), (10.0, "small table (2,000 rows)"))

    def test_a_table_built_on_another_needs_it_in_the_same_option(self):
        base = {"name": "facts", "kind": "materialized", "source": "summary", "rows": 4e6, "answers": []}
        roll = {"name": "roll", "kind": "rollup", "source": "summary", "rows": 2000,
                "answers": ["by_brand"], "requires": ["facts"]}
        alone, _ = sim.score(ROWS, [roll], OBJ, "x")
        self.assertFalse(alone["feasible"])
        self.assertIn("needs facts", alone["why_not"])
        got, _ = sim.choose(ROWS, [base, roll], OBJ)
        self.assertEqual(sorted(t["name"] for t in got), ["facts", "roll"])


class Solver(unittest.TestCase):
    T = {"kind": "rollup", "source": "order_items", "tier": "estimate"}

    def test_the_fastest_set_within_the_cost_limits_is_chosen_exactly(self):
        # Refreshed every 2 hours, each table costs 12 builds of 200 ms a day.
        # The category table saves 3000 ms a day of query time and the brand
        # table 1520. With no cost limit both are worth it; a build limit that
        # fits one keeps the faster; a query limit then forces the brand table,
        # because by_brand runs 200 ms live, over 150.
        a = {**self.T, "grain": ["category"], "measures": ["total_sales"]}
        b = {**self.T, "grain": ["brand"], "measures": ["total_sales"]}
        obj = {**OBJ, "max_staleness_hours": 2.0}
        free, how = sim.choose(ROWS, [a, b], obj)
        self.assertEqual(sorted(t["grain"][0] for t in free), ["brand", "category"])
        self.assertTrue(how.startswith("exact: every combination of 2"))
        one, _ = sim.choose(ROWS, [a, b], {**obj, "max_build_ms_per_day": 3000.0})
        self.assertEqual([t["grain"] for t in one], [["category"]])
        forced, _ = sim.choose(ROWS, [a, b], {**obj, "max_build_ms_per_day": 3000.0,
                                              "max_query_ms": 150.0})
        self.assertEqual([t["grain"] for t in forced], [["brand"]])

    def test_between_two_equally_fast_sets_the_cheaper_wins(self):
        a = {**self.T, "grain": ["category"], "measures": ["total_sales"]}
        wider = {**self.T, "grain": ["category", "region"], "measures": ["total_sales"]}
        rows = [ROWS[0]]
        got, _ = sim.choose(rows, [a, wider], OBJ)
        self.assertEqual(len(got), 1)

    def test_a_slow_query_no_table_can_answer_is_named_as_a_model_fix(self):
        a = {**self.T, "grain": ["category"], "measures": ["total_sales"]}
        got, why = sim.choose(ROWS, [a], {**OBJ, "max_query_ms": 150.0})
        self.assertEqual(got, [])
        self.assertIn("no candidate table answers by_brand", why)
        opts, _ = sim.options(ROWS, [a], {**OBJ, "max_query_ms": 150.0}, candidate=False)
        fastest = next(o for o in opts if o["option"] == "fastest")
        self.assertFalse(fastest["feasible"])
        self.assertIn("fix the query or the model", fastest["why_not"])

    def test_the_fastest_option_ranks_first_among_feasible_ones(self):
        opts, _ = sim.options(ROWS, sim.proposed_tables(ROWS), OBJ, candidate=False)
        self.assertEqual(opts[0]["option"], "fastest")
        self.assertTrue(all(opts[0]["objective_after"] <= o["objective_after"]
                            for o in opts if o["feasible"]))


class DryRun(unittest.TestCase):
    def reply(self, body):
        resp = unittest.mock.MagicMock()
        resp.__enter__.return_value.read.return_value = json.dumps(body).encode()
        return resp

    def test_a_candidates_tables_come_from_its_build_plan_and_verdicts(self):
        body = {"buildPlan": {"sources": {"r@f": {
                    "name": "r", "preaggregate": {"baseSourceName": "order_items",
                                                  "grainDimensions": ["category", "region"],
                                                  "measures": ["total_sales"]}}},
                    "refusedSources": {"order_items.total_margin[category,region]@f": {
                        "reason": "join_not_in_grain",
                        "message": "it aggregates through join `products`"}}},
                "serveVerdicts": [{"sourceName": "r", "verdict": "awaiting_build", "message": "m"}],
                "warnings": [{"severity": "error", "message": "bad drill"}]}
        with unittest.mock.patch.object(sim.urllib.request, "urlopen", return_value=self.reply(body)):
            tables, errors = sim.dry_run_tables("http://h", "e", "p-sim", pathlib.Path("/c"))
        self.assertEqual((tables[0]["grain"], tables[0]["verdict"]),
                         (["category", "region"], "awaiting_build"))
        self.assertEqual(tables[1]["verdict"], "refused")
        self.assertIn("(join_not_in_grain): it aggregates through join", tables[1]["verdict_message"])
        self.assertEqual(errors, ["bad drill"])

    def test_a_package_that_will_not_load_is_one_refused_option_with_the_servers_words(self):
        err = urllib.error.HTTPError("u", 400, "Bad", {},
                                     io.BytesIO(b'{"message": "[rollup-not-mergeable]"}'))
        with unittest.mock.patch.object(sim.urllib.request, "urlopen", side_effect=err):
            tables, _ = sim.dry_run_tables("http://h", "e", "p-sim", pathlib.Path("/c"))
        opt, _ = sim.score(ROWS, tables, OBJ, "candidate")
        self.assertFalse(opt["feasible"])
        self.assertIn("rollup-not-mergeable", opt["why_not"])
        self.assertEqual(opt["covered"], 0)


class Simulation(unittest.TestCase):
    """What the materialization design adds: the dry run's summary, coverage read
    off a replay under simulated materialization, and how each number is known."""

    def test_the_summary_sets_state_and_facts_with_their_basis_and_band(self):
        tables = [{"name": "r", "kind": "rollup", "source": "order_items", "grain": ["category"],
                   "measures": ["total_sales"], "tier": "dry-run", "verdict": "awaiting_build"},
                  {"name": "s", "kind": "materialized", "source": "slow", "grain": [],
                   "measures": [], "tier": "dry-run", "verdict": "awaiting_build"}]
        sim.apply_summary(tables, {"mode": "simulated", "items": [
            {"name": "r", "sourceID": "r@m.malloy", "state": "awaiting_build", "serves": "after_build",
             "facts": [{"fact": "rowCount", "value": "1,204", "basis": "predicted",
                        "method": "catalog", "band": {"high": "1500"}},
                       {"fact": "buildCost", "value": "8.5e6 bytes", "basis": "predicted"},
                       {"fact": "freshness", "value": "host build times", "basis": "not_knowable_locally"}]},
            {"name": "s", "sourceID": "s@m.malloy", "state": "not_buildable", "serves": "live",
             "reason": "destination_missing", "message": "no destination named lake"}]})
        self.assertEqual((tables[0]["rows"], tables[0]["rows_basis"], tables[0]["rows_band"]),
                         (1204.0, "predicted", [None, 1500.0]))
        self.assertEqual(tables[0]["build_bytes"], 8.5e6)
        self.assertEqual((tables[1]["verdict"], tables[1]["verdict_message"]),
                         ("refused", "no destination named lake"))

    def served(self, qid, kind, source="order_items"):
        return {"qid": qid, "median_ms": 30, "source": source,
                "served_by": {"kind": kind, "mode": "simulated", "measuredOn": "live"},
                "shape": {"sourceName": source}}

    def test_coverage_is_exact_from_a_simulated_replay_and_beats_the_grain_rule(self):
        # The grain rule says (category) answers by_category only; the router,
        # under simulation, also sent `returned` to it (say a filter it folds).
        t = {"name": "r", "kind": "rollup", "source": "order_items", "grain": ["category"],
             "measures": ["total_sales"], "tier": "dry-run"}
        served = [self.served("by_category", "rollup"), self.served("returned", "rollup"),
                  {**self.served("by_brand", "live")}]
        self.assertEqual(sim.served_coverage([t], served), [])
        self.assertEqual((t["answers"], t["coverage_basis"]), (["by_category", "returned"], "exact"))
        opt, _ = sim.score(ROWS, [t], OBJ, "candidate")
        self.assertEqual((opt["queries_served"], opt["runs_served"], opt["coverage_basis"]),
                         (2, 135, "exact"))
        self.assertIn("covered:exact", opt["basis"])

    def test_two_candidates_on_one_source_keep_the_predicted_rule(self):
        ts = [{"name": "a", "kind": "rollup", "source": "order_items", "grain": ["category"],
               "measures": ["total_sales"]},
              {"name": "b", "kind": "rollup", "source": "order_items", "grain": ["brand"],
               "measures": ["total_sales"]}]
        self.assertEqual(sim.served_coverage(ts, [self.served("by_category", "rollup")]), ["a", "b"])
        self.assertNotIn("answers", ts[0])
        opt, _ = sim.score(ROWS, ts, OBJ, "candidate")
        self.assertEqual(opt["coverage_basis"], "predicted")

    def test_a_persisted_view_answers_as_a_stored_table(self):
        t = {"name": "v", "kind": "materialized", "source": "order_items", "grain": [], "measures": []}
        sim.served_coverage([t], [self.served("by_category", "view")])
        self.assertEqual(t["answers"], ["by_category"])

    def test_every_number_says_how_it_is_known(self):
        t = {"kind": "rollup", "source": "order_items", "grain": ["category"],
             "measures": ["total_sales"], "rows": 40, "rows_method": "counted"}
        opt, _ = sim.score(ROWS, [t], OBJ, "x")
        b = opt["basis_detail"]
        self.assertEqual(b["objective_before"]["basis"], "exact")
        self.assertEqual(b["objective_after"]["band"], [opt["objective_low"], opt["objective_high"]])
        self.assertEqual((b["rows"]["basis"], opt["rows"]), ("exact", 40))
        self.assertEqual(b["freshness"]["basis"], "not_knowable_locally")
        self.assertEqual((opt["coverage_basis"], opt["changes_shape"]), ("predicted", False))
        # A rollup's build bytes are a guess from the largest query, not an upper bound.
        self.assertIsNone(opt["build_bytes_high"])
        base, _ = sim.score(ROWS, [], OBJ, "baseline")
        self.assertEqual((base["coverage_basis"], base["objective_basis"]), ("exact", "exact"))


class Check(unittest.TestCase):
    def test_predictions_are_compared_with_what_the_replay_measured(self):
        t = {"kind": "rollup", "source": "order_items", "grain": ["category"],
             "measures": ["total_sales"], "tier": "dry-run"}
        opts, preds = sim.options(ROWS, [t], OBJ, candidate=True)
        measured = [{**ROWS[0], "median_ms": 4, "served_by": {"kind": "rollup"}},
                    {**ROWS[1], "served_by": {"kind": "rollup"}},   # predicted live
                    ROWS[2], ROWS[3]]
        got = sim.check({"options": opts, "predictions": preds, "objective": OBJ}, measured)
        self.assertEqual([c["qid"] for c in got["coverage_wrong"]], ["by_cat_region"])
        self.assertEqual(got["assumed_table_read_ms"], 10.0)
        self.assertIn(got["measured_table_read_ms"], (4, 55))


class Main(unittest.TestCase):
    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp())
        self.set = self.root / "set"
        self.set.mkdir()
        (self.set / "set.json").write_text('{"name": "s"}')
        (self.set / "eval.toml").write_text(
            f'[paths]\nworkdir = "{self.root / "w"}"\n[model]\npackage = "p"\nenvironment = "e"\n'
            f'[performance]\nobjective = "weighted_ms"\nmax_staleness_hours = 6\n')
        run = self.root / "w" / "runs" / "perf-01"
        run.mkdir(parents=True)
        (run / "results.jsonl").write_text("".join(json.dumps(r) + "\n" for r in ROWS))

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def test_a_simulation_writes_its_options_predictions_and_assumptions(self):
        with unittest.mock.patch("sys.stdout", new_callable=io.StringIO) as out:
            self.assertEqual(sim.main(["--set", str(self.set), "--from", "perf-01"]), 0)
        d = self.root / "w" / "simulations" / "sim-perf-01"
        got = json.loads((d / "options.json").read_text())
        self.assertEqual(got["tier"], "estimate")
        self.assertTrue(any("table_read_ms" in a for a in got["assumptions"]))
        self.assertTrue((d / "options.csv").read_text().startswith("option,kind,source,grain"))
        self.assertIn("objective: lower weighted_ms, data at most 6 h old, builds at most 3.6e+06 ms a day",
                      out.getvalue())

    def test_the_options_app_is_a_package_over_the_simulation_with_yes_no_flags(self):
        with unittest.mock.patch("sys.stdout", new_callable=io.StringIO):
            sim.main(["--set", str(self.set), "--from", "perf-01", "--package"])
        pkg = self.root / "w" / "simulations" / "sim-perf-01" / "package"
        self.assertTrue((pkg / "speed_options.malloy").is_file())
        self.assertTrue((pkg / "public" / "app.js").is_file())
        options = (pkg / "options.csv").read_text()
        self.assertIn(",yes,", options)
        self.assertNotIn("True", options)
        self.assertTrue((pkg / "assumptions.csv").read_text().startswith("kind,text\nobjective,"))

    def test_served_must_be_a_replay_under_simulated_materialization(self):
        run = self.root / "w" / "runs" / "perf-02"
        run.mkdir(parents=True)
        (run / "results.jsonl").write_text("".join(json.dumps(r) + "\n" for r in ROWS))
        (run / "run.json").write_text('{"phase": "query-replay", "materializationMode": "local"}')
        with self.assertRaises(SystemExit) as e:
            with unittest.mock.patch("sys.stdout", new_callable=io.StringIO):
                sim.main(["--set", str(self.set), "--from", "perf-01", "--served", "perf-02"])
        self.assertIn("--watch-env <env> --materialize-simulate", str(e.exception))
        self.assertIn("mode 'local'", str(e.exception))

    def test_the_csv_carries_the_tradeoff_columns_and_their_basis(self):
        with unittest.mock.patch("sys.stdout", new_callable=io.StringIO):
            sim.main(["--set", str(self.set), "--from", "perf-01"])
        header = (self.root / "w" / "simulations" / "sim-perf-01" / "options.csv").read_text().splitlines()[0]
        for col in ("queries_served", "runs_served", "coverage_basis", "rows_basis", "build_basis",
                    "changes_shape", "basis"):
            self.assertIn(col, header.split(","))

    def test_a_bad_objective_names_the_fix(self):
        (self.set / "eval.toml").write_text((self.set / "eval.toml").read_text()
                                            .replace('"weighted_ms"', '"fastest"'))
        with self.assertRaises(SystemExit) as e:
            sim.main(["--set", str(self.set), "--from", "perf-01"])
        self.assertIn('Fix: objective = "latency"', str(e.exception))


class Calibrate(unittest.TestCase):
    def test_the_check_ranks_each_guess_and_a_calibration_replaces_them(self):
        t = {"kind": "rollup", "source": "order_items", "grain": ["category", "region"],
             "measures": ["total_sales"], "tier": "dry-run", "name": "tbl"}
        opts, preds = sim.options(ROWS, [t], OBJ, candidate=True)
        s = {"objective": OBJ, "options": opts, "predictions": preds}
        replay = [{**r, "median_ms": 4 if r["qid"] in ("by_category", "by_cat_region") else r["median_ms"],
                   "served_by": {"kind": "rollup" if r["qid"] in ("by_category", "by_cat_region") else "live"}}
                  for r in ROWS]
        got = sim.check(s, replay, [{"source": "tbl", "buildMs": 50, "scannedBytes": 3e8}])
        # Both table reads took 4 ms; an uncounted rollup's band is 10/3 to 90 ms.
        self.assertEqual((got["table_reads"], got["table_reads_in_band"]), (2, 2))
        self.assertEqual((got["predicted_build_ms"], got["measured_build_ms"]), (200, 50))
        self.assertEqual(got["calibration"], {"table_read_ms": 4, "build_factor": 0.25,
                                              "build_bytes": {"tbl": 3e8}})
        by = {g["guess"].split(":")[0]: g["error_ms_per_day"] for g in got["guesses"]}
        self.assertEqual(by["build time"], (50 - 200) * 4)
        covered = sum(r["count"] for r in ROWS if r["qid"] in ("by_category", "by_cat_region"))
        self.assertEqual(by["table_read_ms"], (4 - 10) * covered)
        # Largest first.
        self.assertEqual([abs(g["error_ms_per_day"]) for g in got["guesses"]],
                         sorted((abs(g["error_ms_per_day"]) for g in got["guesses"]), reverse=True))
        cal = sim.calibrate(OBJ, self.write(got))
        again, _ = sim.score(ROWS, [t], cal, "x")
        self.assertEqual((again["build_ms"], again["build_bytes"]), (50, 3e8))

    def write(self, got):
        import tempfile
        f = pathlib.Path(tempfile.mkdtemp()) / "check.json"
        f.write_text(json.dumps(got))
        self.addCleanup(lambda: f.unlink())
        return f

class Local(unittest.TestCase):
    def test_only_a_server_on_this_machine_can_dry_run_a_directory(self):
        self.assertTrue(sim.local_server("http://localhost:4900"))
        self.assertTrue(sim.local_server("http://127.0.0.1:4831/"))
        self.assertFalse(sim.local_server("https://acme.example.com"))


class HistoryOptions(unittest.TestCase):
    SIM = {"label": "s", "options": [{"option": "baseline"}, {"option": "fastest", "how_found": "exact"},
                                    {"option": "rollup-a"}, {"option": "rollup-b"}]}

    def test_keeps_the_baseline_and_the_chooser_picks(self):
        self.assertEqual(sim.history_options(self.SIM), ["baseline", "fastest"])
        self.assertEqual(sim.history_options(self.SIM, ["rollup-b"]), ["baseline", "fastest", "rollup-b"])

    def test_an_unknown_option_is_refused(self):
        with self.assertRaises(SystemExit) as e:
            sim.history_options(self.SIM, ["nope"])
        self.assertIn("has no such option", str(e.exception))


class CheckAgainstAnotherBuild(unittest.TestCase):
    """A replay of a different build is not evidence about this option."""

    def sim(self):
        return {"objective": {"table_read_ms": 50},
                "options": [{"option": "A", "tables": [{"kind": "rollup", "source": "obs", "name": "r1"},
                                                       {"kind": "materialized", "source": "fw", "name": "c"}],
                             "build_ms": 10}],
                "predictions": [{"option": "A", "qid": "q1", "source": "obs", "covered": True,
                                 "answered_by": "rollup", "predicted_ms": 50},
                                {"option": "A", "qid": "q2", "source": "fw", "covered": True,
                                 "answered_by": "materialized", "predicted_ms": 50}]}

    def test_a_replay_with_none_of_the_tables_is_refused(self):
        rows = [{"qid": "q1", "source": "obs", "median_ms": 900, "served_by": {"kind": "live"}},
                {"qid": "q9", "source": "visits", "median_ms": 40, "served_by": {"kind": "rollup"}}]
        with self.assertRaises(SystemExit) as e:
            sim.check(self.sim(), rows, option="A")
        self.assertIn("measured a different build", str(e.exception))

    def test_a_table_the_replay_never_built_is_left_out_not_wrong(self):
        rows = [{"qid": "q1", "source": "obs", "median_ms": 40, "min_ms": 40, "served_by": {"kind": "rollup"}},
                {"qid": "q2", "source": "fw", "median_ms": 900, "served_by": {"kind": "live"}}]
        got = sim.check(self.sim(), rows, option="A")
        self.assertEqual((got["queries"], got["coverage_wrong"], got["skipped"]), (1, [], ["q2"]))
        self.assertEqual(got["tables_not_in_replay"], ["materialized of fw"])


class DistinctCountRollups(unittest.TestCase):
    """With rollup_distinct_counts (Publisher #2140), a distinct count of a
    plain field is in reach of a rollup whose grain has that field."""

    def test_needs_follow_arithmetic_and_stop_at_an_average(self):
        import tempfile
        d = pathlib.Path(tempfile.mkdtemp())
        (d / "m.malloy").write_text(
            "source: o is x.table('t') extend {\n"
            "  measure: checklists is count(SUB_ID)\n"
            "  measure: birds is how_many.sum()\n"
            "  measure: per_checklist is birds / checklists\n"
            "  measure: richness is count(species.code)\n"
            "  measure: avg_birds is how_many.avg()\n"
            "  measure: odd is count(concat(a, b))\n}\n")
        got = sim.distinct_needs(d)
        self.assertEqual(got["checklists"], {"SUB_ID"})
        self.assertEqual(got["per_checklist"], {"SUB_ID"})
        self.assertEqual(got["richness"], {"species.code"})
        self.assertEqual(got["birds"], set())
        self.assertIsNone(got["avg_birds"])
        self.assertIsNone(got["odd"])

    def test_a_rollup_covers_only_with_the_counted_field_in_its_grain(self):
        row = {"qid": "q", "shape": {"sourceName": "o", "groupedBy": ["state"], "measures": ["checklists"]},
               "needs_grain": ["SUB_ID"], "unmergeable": []}
        no = {"kind": "rollup", "source": "o", "grain": ["state"], "measures": ["checklists"]}
        yes = {**no, "grain": ["state", "SUB_ID"]}
        self.assertEqual(sim.covers(no, row)[0], False)
        self.assertIn("DISTINCT_NOT_IN_GRAIN", sim.covers(no, row)[1])
        self.assertEqual(sim.covers(yes, row), (True, None))
        tables = sim.proposed_tables([{**row, "served_by": {"kind": "live"}}])
        self.assertIn(["SUB_ID", "state"], [t["grain"] for t in tables if t["kind"] == "rollup"])




class SimulationFolder(unittest.TestCase):
    def test_the_folder_is_named_by_the_replay_not_its_path(self):
        self.assertEqual(sim.sim_label("/abs/w/runs/perf-01"), "sim-perf-01")
        self.assertEqual(sim.sim_label("perf-01/"), "sim-perf-01")
        self.assertEqual(sim.sim_label("perf-01"), "sim-perf-01")



class OwnReplaysOnly(unittest.TestCase):
    def test_measured_reads_come_only_from_the_target_packages_replays(self):
        import tempfile
        runs = pathlib.Path(tempfile.mkdtemp())
        for name, pkg, at in (("mine", "p", "2"), ("other", "q", "3"), ("old", None, "1")):
            d = runs / name
            d.mkdir()
            (d / "run.json").write_text(json.dumps({"phase": "query-replay", "package": pkg, "started": at}))
            (d / "results.jsonl").write_text(json.dumps({"qid": "a", "served_by": {"kind": "rollup"}}) + "\n")
        self.assertEqual(sim.replays_newest_first(runs, "p"), ["mine", "old"])
        self.assertEqual(sim.replays_newest_first(runs), ["other", "mine", "old"])



class MeasureNames(unittest.TestCase):
    """`call_count` and `total_cost_usd`, declared on llm_usage under #(doc)
    tags, were reported as "aggregated in the query, not a measure the model
    names"."""

    def test_every_measure_in_a_tagged_block_is_read(self):
        import tempfile
        d = pathlib.Path(tempfile.mkdtemp())
        (d / "m.malloy").write_text(
            "source: llm_usage is bq.table('x') extend {\n"
            "  #(doc) Calls and spend\n  measure:\n"
            "    #(doc) Calls\n    call_count is count()\n"
            "    #(doc) Spend\n    total_cost_usd is cost_usd.sum()\n"
            "  measure: users is count(user_id), avg_cost is cost_usd.avg()\n"
            "  dimension: d is 1\n}\n")
        kinds = sim.measure_kinds(d)
        self.assertEqual(set(kinds), {"call_count", "total_cost_usd", "users", "avg_cost"})
        self.assertIsNone(kinds["call_count"])
        self.assertIsNone(kinds["total_cost_usd"])
        self.assertIn("distinct count", kinds["users"])
        self.assertEqual(sim.unmergeable({"measures": ["call_count", "total_cost_usd"]}, kinds), [])



class RollupMeasures(unittest.TestCase):
    """Rollup options listed dimensions (event_date, package, user) and
    distinct counts as measures, and no rollup put a distinct count's field
    in its grain, so a workload of distinct counts had no coverage."""

    OBJ = {"measure_kinds": {"total": None, "n_users": "a distinct count (count(x))",
                             "avg_cost": "an average"},
           "distinct_needs": {"total": set(), "n_users": {"user"}, "avg_cost": None}}

    def test_only_the_models_mergeable_measures_are_held(self):
        r = row("q", ["event_date"], ["event_date", "package", "total"], 900, source="usage")
        (rollup,) = [t for t in sim.proposed_tables([r], self.OBJ) if t["kind"] == "rollup"]
        self.assertEqual(rollup["measures"], ["total"])

    def test_a_distinct_count_is_held_with_its_field_in_the_grain(self):
        r = {**row("q", ["event_date"], ["n_users"], 900, source="usage"), "needs_grain": ["user"]}
        (rollup,) = [t for t in sim.proposed_tables([r], self.OBJ) if t["kind"] == "rollup"]
        self.assertEqual((rollup["grain"], rollup["measures"]), (["event_date", "user"], ["n_users"]))
        self.assertTrue(sim.rollup_measure("n_users", ["user"], self.OBJ))
        self.assertFalse(sim.rollup_measure("n_users", ["event_date"], self.OBJ))
        self.assertFalse(sim.rollup_measure("avg_cost", ["user"], self.OBJ))
        self.assertTrue(sim.rollup_measure("anything", [], {}))   # no model text: as before

    def test_rollup_distinct_counts_is_on_by_default(self):
        from unittest import mock
        base = {"objective": "latency", "table_storage": "warehouse"}
        cfg = mock.Mock()
        cfg.get = lambda section, key: base.get(key)
        self.assertTrue(sim.objective(cfg)["rollup_distinct_counts"])
        cfg.get = lambda section, key: {**base, "rollup_distinct_counts": False}.get(key)
        self.assertFalse(sim.objective(cfg)["rollup_distinct_counts"])



class DeclaredTables(unittest.TestCase):
    """Locally nothing is built, so a replay never shows a declared table
    served, and the simulator proposed it again."""

    def model(self):
        import tempfile
        d = pathlib.Path(tempfile.mkdtemp())
        (d / "m.malloy").write_text(
            "#(materialize) storage=\"lake\" freshness.window=\"24h\"\n"
            "source: usage is bq.table('u') extend {\n"
            "  #(rollup) grain=[\"event_date\"]\n  measure: total is cost.sum()\n}\n"
            "#@ persist\nsource: old is bq.table('o')\n"
            "source: plain is bq.table('p')\n")
        return d

    def test_declared_tables_are_read_from_the_tags(self):
        got = sim.declared_tables(self.model())
        self.assertEqual(got["materialized"], {"usage": "lake", "old": ""})
        self.assertEqual(got["rollups"], [("usage", ("event_date",))])

    def test_a_declared_table_is_not_proposed_again_and_is_reported(self):
        obj = {"declared": sim.declared_tables(self.model())}
        rows = [row("a", ["event_date"], ["total"], 900, source="usage"),
                row("b", ["x"], ["total"], 900, source="plain")]
        tables = sim.proposed_tables(rows, obj)
        self.assertFalse([t for t in tables if t["source"] == "usage" and
                          (t["kind"] == "materialized" or t.get("grain") == ["event_date"])])
        self.assertTrue([t for t in tables if t["source"] == "plain" and t["kind"] == "materialized"])
        text = sim.report({"options": [], "predictions": [], "objective": OBJ, "assumptions": [],
                           "unmergeable": [], "label": "x", "tier": "estimate", "from": "r",
                           "packageErrors": [], "declared": {
                               "materialized": obj["declared"]["materialized"],
                               "rollups": [list(r) for r in obj["declared"]["rollups"]]}})
        self.assertIn("declared: a stored copy of usage (storage=lake); its effect is measured only on a host",
                      text)
        self.assertIn("declared: a rollup of usage at [event_date]", text)



class PredictedRefusals(unittest.TestCase):
    def test_the_two_refusals_the_model_text_shows(self):
        import tempfile
        d = pathlib.Path(tempfile.mkdtemp())
        (d / "m.malloy").write_text(
            "#(materialize) storage=\"lake\"\nsource: base is bq.table('b')\n"
            "source: ext is base extend { dimension: y is 1 }\n"
            "source: orders is bq.table('o') extend { join_one: users is bq.table('u') on uid = users.id }\n")
        obj = {"declared": sim.declared_tables(d), "extends": sim.model_extends(d),
               "joins": sim.model_joins(d)}
        self.assertEqual(obj["extends"], {"ext": "base"})
        tables = [{"kind": "materialized", "source": "ext", "name": "copy of ext"},
                  {"kind": "materialized", "source": "orders", "name": "copy of orders"}]
        sim.predicted_refusals(tables, obj)
        ext, orders = tables
        self.assertEqual(ext["verdict"], "refused")
        self.assertIn("predicted refusal (upstream_table_unusable)", ext["verdict_message"])
        self.assertEqual([p["code"] for p in orders["predicted_refusals"]], ["cross_connection_join"])
        self.assertNotIn("verdict", orders)                     # it still serves its other queries
        text = sim.report({"options": [], "predictions": [], "objective": OBJ, "assumptions": [],
                           "unmergeable": [], "label": "x", "tier": "estimate", "from": "r",
                           "packageErrors": [], "predicted_refusals": orders["predicted_refusals"]})
        self.assertIn("predicted refusal (cross_connection_join): a query on orders that joins users runs live", text)



class UnsizedSources(unittest.TestCase):
    def test_a_stored_copy_with_no_source_bytes_is_said_to_be_a_guess(self):
        text = sim.report({"options": [], "predictions": [], "objective": OBJ, "assumptions": [],
                           "unmergeable": [], "label": "x", "tier": "estimate", "from": "r",
                           "packageErrors": [], "unsized_sources": ["events"]})
        self.assertIn("build of a stored copy of events: its bytes and time are a guess", text)
        self.assertIn("search_database_schema tool with tableName", text)
        self.assertIn("source_bytes = { events = <bytes> }", text)



class NotCheckableDryRun(unittest.TestCase):
    """Over a proxy to a host, a dry run refuses every storage= table as
    storage_source_unsupported. That is not "no table would serve"."""

    def test_storage_source_unsupported_is_not_checkable_not_refused(self):
        body = {"buildPlan": {"sources": {}, "refusedSources": {
            "events@1": {"reason": "storage_source_unsupported", "message": "a proxy source"}}},
            "serveVerdicts": [], "warnings": []}

        class R:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return json.dumps(body).encode()
        import tempfile
        d = pathlib.Path(tempfile.mkdtemp())
        (d / "publisher.json").write_text('{"name": "p", "version": "1.0.0"}')
        with unittest.mock.patch.object(sim.urllib.request, "urlopen", lambda *a, **k: R()):
            tables, _ = sim.dry_run_tables("http://h", "e", "p-sim", d)
        (t,) = tables
        self.assertEqual((t["verdict"], t["kind"], t["source"]), ("not_checkable", "materialized", "events"))
        self.assertEqual(sim.dry_run_outcome(tables), "not_checkable")
        self.assertEqual(sim.dry_run_outcome([{"verdict": "refused"}]), "no_table_serves")
        self.assertEqual(sim.dry_run_outcome([{"verdict": "serves"}, {"verdict": "not_checkable"}]), "serves")
        text = sim.report({"options": [], "predictions": [], "objective": OBJ, "assumptions": [],
                           "unmergeable": [], "label": "x", "tier": "dry-run", "from": "r",
                           "packageErrors": [], "dry_run": "not_checkable"})
        self.assertIn("dry run: not checkable here", text)
        self.assertIn("never reject it as no_table_serves", text)

if __name__ == "__main__":
    unittest.main()


MODEL = """
source: o is t extend {
  #" Lines.
  measure: line_count is count()
  measure: revenue is amount.sum()
  measure: big_revenue is amount.sum() { where: amount > 100 }
  measure: orders is count(order_id)
  measure: per_order is revenue / nullif(orders, 0)
  measure: avg_amount is amount.avg()
  measure: share is big_revenue / revenue
}
"""


class Mergeable(unittest.TestCase):
    def kinds(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        (d / "m.malloy").write_text(MODEL)
        return sim.measure_kinds(d)

    def test_an_aggregate_written_in_the_query_is_not_one_a_rollup_holds(self):
        kinds = {"birds_counted": None}
        got = sim.unmergeable({"measures": ["bird_count", "birds_counted"]}, kinds)
        self.assertEqual(got, ["bird_count is aggregated in the query, not a measure the model names"])

    def test_a_name_two_sources_define_differently_counts_as_the_one_that_cannot_merge(self):
        import tempfile
        d = pathlib.Path(tempfile.mkdtemp())
        (d / "raw.malloy").write_text("source: raw is t extend {\n  measure: checklists is count(checklist_id)\n}\n")
        (d / "summary.malloy").write_text("source: per_checklist is raw -> { group_by: checklist_id } extend {\n  measure: checklists is count()\n}\n")
        self.assertEqual(sim.measure_kinds(d)["checklists"], "a distinct count (count(x))")

    def test_sums_counts_filters_and_arithmetic_over_them_can_be_added_up(self):
        k = self.kinds()
        for name in ("line_count", "revenue", "big_revenue", "share"):
            self.assertIsNone(k[name], name)

    def test_a_distinct_count_an_average_and_a_ratio_over_one_cannot(self):
        k = self.kinds()
        self.assertEqual(k["orders"], "a distinct count (count(x))")
        self.assertEqual(k["avg_amount"], "an average")
        self.assertEqual(k["per_order"], "built from orders, a distinct count (count(x))")

    def test_a_query_using_one_is_not_answered_by_any_rollup_and_says_why(self):
        r = {**row("q", ["category"], ["revenue", "orders"], 50),
             "unmergeable": sim.unmergeable({"measures": ["revenue", "orders"]}, self.kinds())}
        t = {"kind": "rollup", "source": "order_items", "grain": ["category"],
             "measures": ["revenue", "orders"]}
        ok, why = sim.covers(t, r)
        self.assertFalse(ok)
        self.assertEqual(why, "NOT_MERGEABLE: orders is a distinct count (count(x))")
        # No rollup; only a stored copy, which holds any measure.
        self.assertEqual([t["kind"] for t in sim.proposed_tables([r])], ["materialized"])

    def test_no_repo_means_no_opinion(self):
        self.assertEqual(sim.measure_kinds(None), {})


class Bytes(unittest.TestCase):
    def test_a_warehouse_billed_by_bytes_is_priced_by_the_bytes_live_queries_and_builds_read(self):
        rows = [{**row("a", ["category"], ["total_sales"], 100, count=10), "query_cost_bytes": 2e9},
                {**row("b", ["brand"], ["total_sales"], 100, count=5), "query_cost_bytes": 1e9}]
        obj = {**OBJ, "usd_per_compute_hour": None, "usd_per_tb_scanned": 6.25,
               "max_staleness_hours": 168.0}
        base, _ = sim.score(rows, [], obj, "baseline")
        self.assertEqual(base["warehouse_bytes_per_day"], 25e9)
        self.assertAlmostEqual(base["usd_per_day"], 25e9 / 1e12 * 6.25, places=3)
        t = {"kind": "rollup", "source": "order_items", "grain": ["category"],
             "measures": ["total_sales"], "tier": "estimate"}
        opt, _ = sim.score(rows, [t], obj, "x")
        # "a" is answered by the table; the build reads the source once a week.
        self.assertEqual(opt["refreshes_per_day"], 1 / 7)
        self.assertEqual(opt["warehouse_bytes_per_day"], round(5e9 + 2e9 / 7))

    def test_a_stored_copy_on_credible_prices_its_full_read_its_write_and_its_storage(self):
        rows = [{**row("a", ["category"], ["total_sales"], 100, count=10), "query_cost_bytes": 2e9},
                {**row("b", ["brand"], ["total_sales"], 100, count=5), "query_cost_bytes": 1e9}]
        # A small copy, so its reads take table_read_ms (10 ms here).
        copy = {"kind": "materialized", "source": "order_items", "grain": [], "measures": [],
                "tier": "estimate", "rows": 1000}
        obj = {**OBJ, "usd_per_compute_hour": None, "usd_per_tb_scanned": 6.25,
               "max_staleness_hours": 168.0, "table_storage": "credible",
               "credible_usd_per_compute_hour": 3600.0, "credible_usd_per_gb_month": 0.03,
               "source_bytes": {"order_items": 9e9}}
        opt, _ = sim.score(rows, [copy], obj, "x")
        # The build reads all 9 GB once a week, not the 2 GB the largest query read.
        self.assertEqual(opt["build_bytes"], 9e9)
        self.assertEqual(opt["warehouse_bytes_per_day"], round(9e9 / 7))
        self.assertEqual(opt["warehouse_usd_per_day"], 0.008)
        # Credible: 150 ms of reads a day plus the 14.3 ms build it writes, at $0.001 a ms.
        self.assertEqual(opt["build_ms_per_day"], 14.3)
        self.assertEqual(opt["credible_usd_per_day"], 0.1643)
        self.assertEqual(opt["build_usd_per_day"], round(9e9 / 7 / 1e12 * 6.25 + 0.0143, 4))
        # 9 GB stored for a day at $0.03 a GB-month.
        self.assertEqual(opt["storage_usd_per_day"], 0.009)
        self.assertEqual(opt["usd_per_day"], 0.1813)

    def test_without_source_bytes_a_copy_reads_the_largest_query_and_says_that_is_too_low(self):
        rows = [{**row("a", ["category"], ["total_sales"], 100), "query_cost_bytes": 2e9}]
        copy = {"kind": "materialized", "source": "order_items", "grain": [], "measures": [],
                "tier": "estimate"}
        obj = {**OBJ, "usd_per_compute_hour": None, "usd_per_tb_scanned": 6.25,
               "credible_usd_per_gb_month": 0.03}
        opt, _ = sim.score(rows, [copy], obj, "x")
        self.assertEqual(opt["build_bytes"], 2e9)
        self.assertIsNone(opt["storage_usd_per_day"])
        said = " ".join(sim.assumptions(obj, "estimate"))
        self.assertIn("source_bytes is unset", said)

    def test_a_build_s_measured_bytes_replace_the_guess(self):
        rows = [{**row("a", ["category"], ["total_sales"], 100), "query_cost_bytes": 2e9}]
        copy = {"kind": "materialized", "source": "order_items", "name": "order_items",
                "grain": [], "measures": [], "tier": "dry-run"}
        obj = {**OBJ, "usd_per_tb_scanned": 6.25, "source_bytes": {"order_items": 9e9},
               "build_bytes": {"order_items": 7.5e9}}
        opt, _ = sim.score(rows, [copy], obj, "x")
        self.assertEqual(opt["build_bytes"], 7.5e9)

    def test_a_rollup_build_on_the_warehouse_is_not_charged_to_credible(self):
        rows = [{**row("a", ["category"], ["total_sales"], 100), "query_cost_bytes": 2e9}]
        t = {"kind": "rollup", "source": "order_items", "grain": ["category"],
             "measures": ["total_sales"], "tier": "estimate"}
        obj = {**OBJ, "max_staleness_hours": 24.0, "table_storage": "warehouse",
               "source_bytes": {"order_items": 9e9}}
        opt, _ = sim.score(rows, [t], obj, "x")
        # A rollup reads the columns its queries need, not the whole source.
        self.assertEqual(opt["build_bytes"], 2e9)
        self.assertEqual(opt["credible_usd_per_day"], 0.0)
        self.assertEqual(opt["build_usd_per_day"], round(100 / 3_600_000 * 3.0, 4))


class OvernightBugs(unittest.TestCase):
    """Four things a platform run hit on a local package, 2026-12-04."""

    def repo(self, files):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        for name, text in files.items():
            (d / name).write_text(text)
        return d

    def test_a_plain_count_is_not_a_distinct_count_on_its_own_source(self):
        # Two sources name `call_count`: a plain count() on one, a distinct
        # count on the other. Each query is judged by its own source's measure.
        d = self.repo({
            "llm.malloy": "source: llm_usage is t extend {\n  measure:\n    -- ----- Volume -----\n\n"
                          "    #(doc) Total number of LLM calls.\n    call_count is count()\n"
                          "    total_cost is sum(cost)\n}\n"
                          "source: llm_by_org is llm_usage extend {\n  dimension: x is 1\n}\n",
            "turns.malloy": "source: turns is t2 extend {\n  measure: call_count is count(request_id)\n}\n"})
        rows = [row("a", ["org"], ["call_count"], 3000, source="llm_usage"),
                row("b", ["org"], ["call_count"], 3000, source="turns"),
                row("c", ["org"], ["call_count"], 3000, source="llm_by_org")]
        obj = dict(LATENCY, rollup_distinct_counts=True)
        sim.classify_rows(rows, d, obj)
        a, b, c = rows
        self.assertEqual((a["unmergeable"], a["distinct_count"], a.get("needs_grain")), ([], False, None))
        self.assertEqual((b["unmergeable"], b["distinct_count"], b.get("needs_grain")),
                         ([], True, ["request_id"]))
        # An extension reads its parent's measures.
        self.assertEqual((c["unmergeable"], c["distinct_count"]), ([], False))
        # A rollup of llm_usage may hold call_count at any grain.
        self.assertTrue(sim.rollup_measure("call_count", ["org"], obj, "llm_usage"))
        self.assertFalse(sim.rollup_measure("call_count", ["org"], obj, "turns"))
        # A query-based source does not inherit the measures of what it reads.
        q = self.repo({"m.malloy": "source: raw is t extend {\n  measure: n is count(id)\n}\n"
                                   "source: per_id is raw -> { group_by: id } extend {\n"
                                   "  measure: m is count()\n}\n"})
        self.assertNotIn("n", sim.source_measure_kinds(q)["per_id"])

    def count_cfg(self):
        cfg = unittest.mock.MagicMock()
        cfg.get.side_effect = lambda s, k: {"environment": "e", "package": "p"}[k]
        return cfg

    def test_a_grain_with_a_private_field_is_counted_as_at_most_its_sources_rows(self):
        sent = []

        def fake(base, env, pkg, model, malloy, **kw):
            sent.append(malloy)
            if "group_by" in malloy:
                raise urllib.error.HTTPError("u", 400, "Bad Request", {},
                                             io.BytesIO(b'{"message":"\'duration_ms_num\' is private"}'))
            return [{"rows__": 9_000_000}]
        t = {"kind": "rollup", "source": "llm_usage", "grain": ["request_id", "duration_ms_num"]}
        with unittest.mock.patch("publisher_rest.query", fake):
            failed = sim.count_rows(self.count_cfg(), [{**ROWS[0], "modelPath": "m.malloy"}], [t])
        self.assertEqual(failed, [])
        self.assertEqual(sent[-1], "run: llm_usage -> { aggregate: rows__ is count() }")
        self.assertEqual(t["rows"], 9_000_000)
        self.assertIn("at most", t["rows_method"])
        # 9 million rows is not small: no gain is forecast, and it is never chosen.
        q = row("q", ["request_id"], ["call_count"], 3000, source="llm_usage")
        t.update(measures=["call_count"])
        self.assertNotIn("small", sim.costmodel.read_forecast(t, q, LATENCY)["method"])
        self.assertEqual(sim.choose([q], [t], LATENCY)[0], [])

    def test_a_rollup_whose_count_failed_is_not_assumed_small(self):
        def fake(base, env, pkg, model, malloy, **kw):
            raise urllib.error.HTTPError("u", 500, "Server Error", {}, io.BytesIO(b"down"))
        t = {"kind": "rollup", "source": "order_items", "grain": ["category"], "measures": ["total_sales"]}
        with unittest.mock.patch("publisher_rest.query", fake):
            failed = sim.count_rows(self.count_cfg(), [{**ROWS[0], "modelPath": "m.malloy"}], [t])
        self.assertEqual(len(failed), 1)
        self.assertIsNone(t["rows"])
        self.assertTrue(t["rows_count_failed"])
        q = row("q", ["category"], ["total_sales"], 3000)
        f = sim.costmodel.read_forecast(t, q, LATENCY)
        self.assertNotIn("assumed small", f["method"])
        self.assertEqual(f["ms"], 3000)
        self.assertEqual(sim.choose([q], [t], LATENCY)[0], [])
        # A rollup nobody tried to count is still assumed small, as before.
        fresh = {k: v for k, v in t.items() if k != "rows_count_failed"}
        self.assertIn("assumed small", sim.costmodel.read_forecast(fresh, q, LATENCY)["method"])

    def test_tables_given_by_hand_are_the_candidates_fastest_chooses_from(self):
        # {"kind": "materialized", "source": ...} stores a source the model
        # already has: an annotation, not a model change.
        given = [{"kind": "materialized", "source": "order_items", "name": "copy-order_items",
                  "rows": 400_000}]
        tables = sim.hand_tables(given)
        self.assertFalse(tables[0]["model_change"])
        q = row("q", ["category"], ["total_sales"], 3000)
        got, how = sim.choose([q], tables, LATENCY)
        self.assertEqual([t["name"] for t in got], ["copy-order_items"])
        # A table that names the queries it answers is a new source: a model change.
        self.assertTrue(sim.hand_tables([{"kind": "materialized", "source": "s", "answers": ["q"]}])[0]
                        ["model_change"])
        # When none is a candidate, the reason names each table and why.
        changed = sim.hand_tables([{"kind": "materialized", "source": "order_items", "name": "new",
                                    "rows": 400_000, "model_change": True}])
        got, how = sim.choose([q], changed, LATENCY)
        self.assertEqual(got, [])
        self.assertIn("new: a model change", how)
        self.assertNotIn("every combination of 0", how)
