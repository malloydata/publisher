"""simulate.py: options from a replay, a dry-run candidate, and the check against a replay."""
import io
import json
import pathlib
import re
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


def answered_by(rows_of):
    """timed_query over a stand-in that gives a query's rows, or raises."""
    def one(*a, **k):
        try:
            return {"rows": rows_of(*a, **k), "error": None}
        except Exception as e:  # noqa: BLE001
            return {"rows": [], "error": str(e)}
    return one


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
        # Its stored size is unknown (no rows counted), so its cost is too: never $0 of storage.
        self.assertEqual((opt["stored_bytes"], opt["stored_bytes_unreported"], opt["usd_per_day"]), (None, 1, None))
        priced = {**OBJ, "usd_per_gb_month": 0.02, "usd_per_tb_scanned": 5.0}
        opt, _ = sim.score([{**r, "query_cost_bytes": 2e9} for r in ROWS], [{**t, "rows": 40}], priced, "x")
        base, _ = sim.score([{**r, "query_cost_bytes": 2e9} for r in ROWS], [], priced, "baseline")
        self.assertLess(opt["usd_per_day"], base["usd_per_day"])
        self.assertAlmostEqual(opt["usd_per_day"], opt["warehouse_usd_per_day"] + opt["lake_usd_per_day"], 3)
        # A rollup lives in the warehouse whatever table_storage says, so the
        # lake bills nothing for it.
        self.assertEqual(opt["lake_usd_per_day"], 0.0)
        self.assertEqual(opt["locations"], {sim.table_name(t): "warehouse"})
        on = {**priced, "table_storage": "lake", "lake_usd_per_compute_hour": 3.0}
        same, _ = sim.score([{**r, "query_cost_bytes": 2e9} for r in ROWS], [{**t, "rows": 40}], on, "x")
        self.assertEqual((same["lake_usd_per_day"], same["usd_per_day"]),
                         (0.0, opt["usd_per_day"]))
        # A stored copy lives in the warehouse in every mode: storage= is
        # retired. An extract lives in the lake, read and written at the
        # lake's rate.
        copy = {"kind": "materialized", "source": "order_items", "grain": [], "measures": [],
                "tier": "estimate", "rows": 1000}
        for mode in ("warehouse", "lake", "either"):
            self.assertEqual(sim.table_location(copy, {"table_storage": mode}), "warehouse")
        ex = {"kind": "extract", "source": "order_items", "name": "extract of order_items",
              "columns": None, "grain": [], "measures": [], "tier": "estimate", "rows": 1000}
        sized = [{**r, "query_cost_bytes": 2e9} for r in ROWS]
        dear, _ = sim.score(sized, [ex], on, "x")
        cheap, _ = sim.score(sized, [ex], {**on, "lake_usd_per_compute_hour": 0.01}, "x")
        self.assertLess(cheap["lake_usd_per_day"], dear["lake_usd_per_day"])
        self.assertLess(cheap["warehouse_usd_per_day"], opt["warehouse_usd_per_day"])
        self.assertEqual(cheap["locations"], {"extract of order_items": "lake"})
        # One option, two tables, two places: each priced where it lives.
        both, _ = sim.score(ROWS, [t, {**copy, "location": "lake"}], on, "x")
        self.assertEqual(sorted(both["locations"].values()), ["lake", "warehouse"])
        self.assertEqual(sorted(b["location"] for b in both["builds"]), ["lake", "warehouse"])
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
        obj = {**OBJ, "warehouse_billing": "bytes"}
        opts, _ = sim.options(rows, sim.proposed_tables(rows), obj, candidate=False)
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
        # A grain skip blocks nothing.
        grain = {**ROWS[0], "skipped": [{"reason": "GRAIN_TOO_COARSE"}]}
        self.assertEqual(sim.rules.string_gate_blocks([grain]), {})

    def test_only_a_string_comparison_among_the_row_level_gate_skips_blocks_a_source(self):
        def blocked(detail, kind="materialized"):
            skip = {"kind": kind, "outcome": "skipped", "reason": "ROW_LEVEL_GATE"}
            return list(sim.rules.string_gate_blocks([{**ROWS[0], "skipped": [
                {**skip, "detail": detail} if detail else skip]}]))
        # The gate verdict, an access decision over a table as of its build, and a column held inexactly.
        for detail in ("Every published entry point over this table carries a row-level gate it cannot keep "
                       "yet, so its queries are answered live.",
                       "the query carries a gate or reads a given, and reads a table stored as of its build",
                       "the query's source scopes its rows by a column a stored table does not hold exactly"):
            self.assertEqual(blocked(detail), [], detail)
        # A rollup that cannot keep the source's gate: no detail.
        self.assertEqual(blocked(None, "rollup"), [])
        self.assertEqual(blocked("the query's source scopes its rows by a column a stored table does not "
                                 "compare as its source does"), ["order_items"])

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


class StoredSources(unittest.TestCase):
    """A stored copy of a source: the model's shape unchanged, only where the
    data is read from. Scored from its rows and a measured read speed."""

    def test_a_large_copy_is_forecast_from_its_rows_and_a_measured_read_speed(self):
        plain = row("sum", ["category"], ["total_sales"], 3000)
        copy = copy_of("order_items", 64_000_000)
        here = {**LATENCY, "stored_scan_rows_per_second": 64e6, "stored_distinct_rows_per_second": 5e6}
        f = sim.costmodel.read_forecast(copy, plain, here)
        # 64 million rows at 64 million rows a second, plus a table read.
        self.assertEqual((f["ms"], f["low"], f["high"]), (1010.0, 252.5, 4040.0))
        self.assertEqual(f["method"], "stored copy, from its size: 64,000,000 rows at 64,000,000 rows a "
                                      "second, stored_scan_rows_per_second as set")
        self.assertEqual(sim.choose([plain], [copy], here)[0], [copy])
        # A distinct count reads far slower: forecast slower than live, so not chosen.
        d = self.distinct("d", 3000)
        slow = sim.costmodel.read_forecast(copy, d, here)
        self.assertGreater(slow["ms"], 3000)
        self.assertIn("(a distinct count)", slow["method"])
        self.assertEqual(sim.choose([d], [copy], here)[0], [])
        fast = {**LATENCY, "stored_distinct_rows_per_second": 640_000_000.0}
        self.assertEqual(sim.costmodel.read_forecast(copy, d, fast)["ms"], 110.0)
        self.assertEqual(sim.choose([d], [copy], fast)[0], [copy])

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


    def test_a_guessed_read_is_reported_as_not_known_never_as_slower_or_0_faster(self):
        d = self.distinct("d", 3000)
        copy = {**copy_of("order_items", 64_000_000), "name": "copy of order_items"}
        opts, preds = sim.options([d], [copy], LATENCY, candidate=False)
        opt = next(o for o in opts if o["kind"] == "materialized")
        self.assertIsNone(opt["faster_queries"])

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

    def test_an_extract_of_a_joined_source_blocks_rollups_on_sources_that_join_it(self):
        obj = {**OBJ, "table_storage": "either", "joins": {"order_items": {"users"}}}
        copy = {"kind": "extract", "source": "users", "name": "extract of users", "columns": None,
                "grain": [], "measures": [], "rows": 10}
        roll = {"kind": "rollup", "source": "order_items", "grain": ["category"],
                "measures": ["total_sales"]}
        both, _ = sim.score(ROWS, [copy, roll], obj, "x")
        self.assertFalse(both["feasible"])
        self.assertIn("a rollup on order_items is refused while users (which order_items joins) is "
                      "extracted (extract_reader_stored)", both["why_not"])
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

    def test_a_joined_field_the_query_groups_by_is_served_bare(self):
        # Verified on 0.23.0: a rollup by [season, species.species_level_code,
        # state_province] served `group_by: species.species_level_code` bare
        # (servedBy.kind rollup). Only a named view compiled before the notes
        # were carried is declined (annotatedPathDecline).
        ok, why = sim.covers(self.T, self.row("run: order_items -> { group_by: brand.name; aggregate: total_sales }"))
        self.assertEqual((ok, why), (True, None))
        ok, _ = sim.covers(self.T, self.row("run: order_items -> { group_by: b is brand.name; aggregate: total_sales }"))
        self.assertTrue(ok)
        ok, why = sim.covers(self.T, self.row("run: order_items -> by_brand"))
        self.assertFalse(ok)
        self.assertIn("JOINED_FIELD: the query reads a named view", why)

    def test_a_field_the_router_refused_on_a_built_rollup_is_not_predicted_again(self):
        t = {**self.T, "grain": ["category"], "refused_fields": {"order_items": ["category"]}}
        ok, why = sim.covers(t, ROWS[0])
        self.assertFalse(ok)
        self.assertIn("REFUSED_FIELD", why)


class ModelChanges(unittest.TestCase):


    def test_among_sets_equally_fast_only_those_that_may_be_picked_are_compared_by_cost(self):
        """Tables p and u are equally fast alone. Their pair is the cheapest in dollars and the slowest in time, and
        may not be picked, since neither table earns its place in it. It must not lend u, which has no price and takes
        more time than p, a place ahead of p."""
        from unittest import mock
        rows = [row("a", ["status"], [], 1000)]
        p, u = ({"kind": "rollup", "source": "order_items", "name": n, "grain": ["status"]} for n in ("p", "u"))
        costs = {"": (900.0, 9.0, 9.0), "p": (100.0, 0.5, 20.0), "u": (100.0, None, 30.0), "pu": (100.0, 0.4, 50.0)}

        def score(_rows, ts, _obj, _label):
            after, usd, ms = costs["".join(sorted(t["name"] for t in ts))]
            return {"objective_after": after, "usd_per_day": usd, "warehouse_ms_per_day": ms, "cost_unit": "ms",
                    "warehouse_bytes_per_day": None, "blocked": [], "feasible": True, "build_ms_per_day": 0.0,
                    "slow_share_after": 0, "p95_after_ms": after, "p50_after_ms": after, "mean_after_ms": after,
                    "saved_ms_per_day": 0.0}, []
        with mock.patch.object(sim, "score", score), mock.patch.object(
                sim, "earns", lambda o, without, _obj: o["objective_after"] < without["objective_after"]), \
                mock.patch.object(sim, "covers", lambda t, r: (True, None)):
            got, how = sim.choose(rows, [u, p], {**OBJ, "objective": "p95_ms"})
        self.assertEqual([t["name"] for t in got], ["p"], how)

    def test_a_query_of_unknown_bytes_does_not_hide_what_the_others_cost(self):
        """q1 reads 20 GB 10 times a day, at least $1.14; q2's bytes are not logged. The table answers both, and its one
        build a day reads 20 GB: $0.115. As it is the database works less time, and it cannot cost less."""
        rows = [row("q1", ["status"], [], 2500, count=10), row("q2", ["status"], [], 400, count=10)]
        rows[0]["query_cost_bytes"], rows[1]["query_cost_bytes"] = 20 * 10 ** 9, None
        t = {"kind": "rollup", "source": "order_items", "grain": ["status"], "measures": [], "rows": 5, "bytes": 1000,
             "build_ms": 60_000, "build_bytes": 20 * 10 ** 9}
        obj = {**OBJ, "objective": "targets", "targets": sim.domains.settings(lambda k: None), "warehouse_billing": "bytes",
               "usd_per_tib_scanned": 6.25, "usd_per_gb_month": 0.02}
        opts, preds = sim.options(rows, [t], obj, False)
        base = next(o for o in opts if o["option"] == "baseline")
        self.assertIsNone(base["usd_per_day"])
        self.assertAlmostEqual(base["usd_known_per_day"], 1.137, 3)
        cheap = next(o for o in opts if sim.is_option(o, "cheapest"))
        self.assertEqual(len(cheap["tables"]), 1)
        self.assertAlmostEqual(cheap["usd_per_day"], 0.115, 3)
        self.assertLess(base["warehouse_ms_per_day"], cheap["warehouse_ms_per_day"])

    def test_no_option_named_cheapest_costs_more_than_another_allowed_set_that_was_scored(self):
        """Over random workloads, prices and sizes, for the exact and the greedy search and every objective: the
        cheapest is first in one order of every allowed set scored, so none has fewer known dollars."""
        from unittest import mock
        import random
        rnd, real, named, greedy = random.Random(11), sim.score, 0, 0
        grains, places = ["status", "category", "month"], ["order_items", "users", "events"]
        for case in range(600):
            rows = []
            for i in range(rnd.randint(3, 5)):
                r = row(f"q{i}", [rnd.choice(grains)], [], rnd.choice([300, 900, 2500, 9000]), count=rnd.choice([1, 5]),
                        source=rnd.choice(places))
                r["query_cost_bytes"] = rnd.choice([None, None, 10 ** 8, 5 * 10 ** 10])
                rows.append(r)
            tables = []
            for i in range(rnd.randint(3, 5)):
                t = {"kind": "rollup", "source": rnd.choice(places), "measures": [], "name": f"t{i}",
                     "grain": sorted(rnd.sample(grains, rnd.randint(1, 3)))}
                if rnd.random() < 0.8:
                    t.update(rows=rnd.choice([100, 40_000]), bytes=rnd.choice([10 ** 4, 10 ** 9, 10 ** 11]))
                tables.append(t)
            obj = {**OBJ, "objective": sim.OBJECTIVES[case % len(sim.OBJECTIVES)],
                   **rnd.choice([{}, {}, {"max_usd_per_day": 2.0}]),
                   # What each table's build reads, so a set is priced or not by the tables it holds.
                   "build_bytes": {t["name"]: rnd.choice([10 ** 8, 10 ** 10, 10 ** 11]) for t in tables if rnd.random() < 0.7},
                   **rnd.choice([{"warehouse_billing": "bytes", "usd_per_tib_scanned": 6.25},
                                 {"warehouse_billing": "bytes", "usd_per_tib_scanned": 6.25},
                                 {"warehouse_billing": "uptime", "usd_per_compute_hour": 3.0},
                                 {"warehouse_billing": "fixed"}]),
                   **rnd.choice([{}, {"usd_per_gb_month": 0.02}, {"usd_per_gb_month": 0.02}])}
            if obj["objective"] == "targets":
                obj["targets"] = {"serving": "warehouse", "freshness_hours": 24.0, "tail_ms": rnd.choice([1000.0, 20000.0]),
                                  "domain": {}, "lake_slots": 4, "warehouse_slots": 8, "warehouse_serial": False}
            # In half the cases each set's cost is drawn, known or not, so that every way costs can disagree comes up.
            scored, drawn = {}, {}

            def score(rows_, ts, obj_, label):
                got, preds = real(rows_, ts, obj_, label)
                names = frozenset(t["name"] for t in ts)
                scored[names] = ts
                if case % 8 < 4:
                    if names not in drawn:
                        drawn[names] = {"usd_per_day": rnd.choice([None, rnd.randint(1, 9)]),
                                        "usd_known_per_day": rnd.randint(0, 9), "cost_unit": "bytes",
                                        "warehouse_bytes_per_day": rnd.choice([None, rnd.randint(1, 9)]),
                                        "warehouse_ms_per_day": rnd.randint(1, 9)}
                    got = {**got, **drawn[names]}
                return got, preds
            limit = rnd.choice([0, sim.EXACT_LIMIT])
            with mock.patch.object(sim, "score", score), mock.patch.object(sim, "EXACT_LIMIT", limit):
                opts, _ = sim.options(rows, tables, dict(obj), False)
            cheap = next((o for o in opts if sim.is_option(o, "cheapest") and o["feasible"]), None)
            if cheap is None:
                continue
            base = score(rows, [], obj, "baseline")[0]
            full = {**obj, "baseline_cost": sim.today_of(base), "baseline_live_bytes": base["live_bytes_per_day"]}
            for names, ts in list(scored.items()):
                if names & set(cheap.get("never_picked") or {}):
                    continue
                o = score(rows, ts, full, "x")[0]
                if o["feasible"] and o["usd_per_day"] is not None:
                    # With no price, what its known part costs is the least it can cost.
                    if cheap["usd_per_day"] is None:
                        self.assertLess(sim.costmodel.least_usd(cheap), o["usd_per_day"], (case, limit, names))
                        continue
                    self.assertLessEqual(cheap["usd_per_day"], o["usd_per_day"], (case, limit, obj["objective"], names))
            named, greedy = named + 1, greedy + (limit == 0)
        self.assertGreater(min(greedy, named - greedy), 25, "too few cases reached the check")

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


class CountRows(unittest.TestCase):
    def test_a_rollup_is_counted_by_its_grain_groups_in_one_row(self):
        sent = []

        def fake(base, env, pkg, model, malloy, **kw):
            sent.append((model, malloy))
            return [{"rows__": 42}]
        cfg = unittest.mock.MagicMock()
        cfg.get.side_effect = lambda s, k: {"environment": "e", "package": "p"}[k]
        t = {"kind": "rollup", "source": "order_items", "grain": ["category", "brand.name"]}
        with unittest.mock.patch("boxes.measure_replay.timed_query", answered_by(fake)):
            failed = sim.count_rows(cfg, [{**ROWS[0], "modelPath": "m.malloy"}], [t])
        self.assertEqual((failed, t["rows"]), ([], 42))
        # A source no query reads yet, in a package that may have no index.malloy.
        with unittest.mock.patch("boxes.measure_replay.timed_query", answered_by(fake)):
            sim.count_rows(cfg, [{**ROWS[0], "modelPath": "m.malloy"}],
                           [{"kind": "materialized", "source": "new_source", "grain": []}])
        self.assertEqual(sent.pop()[0], "m.malloy")
        self.assertEqual(sent, [("m.malloy", "run: order_items extend { dimension: g0__ is category, "
                                             "g1__ is brand.name } -> { group_by: g0__, g1__; "
                                             "aggregate: n__ is count() } "
                                             "-> { aggregate: rows__ is count() }")])
        # A second count of the same table reads the cache, not the warehouse.
        import tempfile
        cache = pathlib.Path(tempfile.mkdtemp()) / "row-counts.json"
        with unittest.mock.patch("boxes.measure_replay.timed_query", answered_by(fake)):
            sim.count_rows(cfg, [{**ROWS[0], "modelPath": "m.malloy"}], [dict(t, rows=None)], cache)
            again = dict(t, rows=None)
            sim.count_rows(cfg, [{**ROWS[0], "modelPath": "m.malloy"}], [again], cache)
        self.assertEqual((len(sent), again["rows"], again["rows_method"]), (2, 42, "counted (cached)"))


    def test_an_answer_with_no_count_is_a_failed_count_and_not_cached(self):
        cfg = unittest.mock.MagicMock()
        cfg.get.side_effect = lambda s, k: {"environment": "e", "package": "p"}[k]
        cache = pathlib.Path(tempfile.mkdtemp()) / "row-counts.json"
        self.addCleanup(shutil.rmtree, cache.parent, True)
        t = {"kind": "materialized", "source": "order_items", "grain": []}
        with unittest.mock.patch("boxes.measure_replay.timed_query", answered_by(lambda *a, **kw: [])):
            failed = sim.count_rows(cfg, [{**ROWS[0], "modelPath": "m.malloy"}], [t], cache)
        self.assertEqual((t["rows"], t.get("rows_count_failed")), (None, True))
        self.assertIn("no row count", failed[0])
        self.assertEqual(json.loads(cache.read_text()), {})


class Lookups(unittest.TestCase):
    """A stored figure that cannot be added up, guarded so it reads one row: a lookup, not a distinct count."""

    MODEL = """#(access_filter) org in $ORGS
source: visits is bq.table('p.d.v') extend {
  measure:
    visitors is pick null when count(unique_visitors) > 1
      else unique_visitors.max()
}
source: east is visits extend { where: region = 'east' }
"""

    def setUp(self):
        self.repo = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.repo, True)
        self.cfg = unittest.mock.MagicMock()
        self.cfg.get.side_effect = lambda s, k: {"environment": "e", "package": "p"}[k]

    def found(self, model=MODEL, source="visits", fields=("site", "week", "region")):
        (self.repo / "m.malloy").write_text(model)
        obj = {**LATENCY, "rollup_distinct_counts": True, "gate_refusals": sim.gate_refusals(self.repo),
               "gated_sources": sim.gated_sources(self.repo), "gate_fields": sim.gate_fields(self.repo),
               "source_filters": sim.source_filters(self.repo), "declared": sim.declared_tables(self.repo)}
        rows = [{**row("q", list(fields), ["visitors"], 3000, source=source), "givens": {"ORGS": ["a"]}}]
        sim.classify_rows(rows, self.repo, obj)
        return rows, obj, sim.lookups.propose(rows, obj)

    def check(self, rows, obj, tables, answers):
        sent = []

        def fake(base, env, pkg, model, malloy, givens=None, **kw):
            sent.append((malloy, givens))
            return [answers[min(len(sent), len(answers)) - 1]]
        with unittest.mock.patch("boxes.measure_replay.timed_query", answered_by(fake)), \
             unittest.mock.patch("check_findable.current_entities",
                                 return_value=({"visits": {"dimension:region", "dimension:unique_visitors"}}, None)):
            sim.check_lookup_keys(self.cfg, rows, tables, None, obj)
        return sent, "\n".join(sim.lookups.lines(tables))

    def test_the_guard_is_read_in_its_close_variants_and_nothing_else_is(self):
        same = {"a": "pick null when count(x) > 1 else x.max()", "b": "pick x.min() when count(x) = 1 else null",
                "c": "pick null when count() > 1 else max(x)", "n": "count()", "top": "x.max()",
                "d": "pick null when n > 1 else top"}
        got = sim.lookups.read(same)
        self.assertEqual(set(got), {"a", "b", "c", "d"})
        self.assertEqual((got["b"]["agg"], got["d"]["rows"], got["d"]["stored"]), ("min", "n", "top"))
        self.assertEqual(sim.lookups.read({"a": "pick null when count(site) > 1 else x.max()", "b": "count(x)",
                                           "c": "pick null when count(x) > 5 else x.max()",
                                           "d": "pick 0 when count(x) > 1 else x.sum()"}), {})


class HonestForecasts(unittest.TestCase):
    """What a count was asked with, what is not known, and a copy that would hold far more than anyone reads."""

    def counted(self, rows, table, obj, answer):
        cfg = unittest.mock.MagicMock()
        cfg.get.side_effect = lambda s, k: {"environment": "e", "package": "p"}[k]
        sent = []

        def fake(base, env, pkg, model, malloy, givens=None, **kw):
            sent.append((malloy, givens))
            return [answer(malloy, givens)]
        with unittest.mock.patch("boxes.measure_replay.timed_query", answered_by(fake)):
            self.assertEqual(sim.count_rows(cfg, rows, [table], None, obj), [])
        return sent

    def test_a_gated_source_is_counted_with_the_workloads_givens(self):
        rows = [{**row(f"q{i}", ["site"], ["n"], 3000, count=9 - i, source="v"), "givens": {"ORG": o}}
                for i, o in enumerate("abcd")]
        t = {"kind": "rollup", "source": "v", "grain": ["site"], "tier": "estimate"}
        sent = self.counted(rows, t, {"gated_sources": {"v": "a gate"}}, lambda q, g: {"rows__": ord(g["ORG"])})
        self.assertEqual([g for _, g in sent], [{"ORG": "a"}, {"ORG": "b"}, {"ORG": "c"}])
        self.assertEqual(t["rows"], ord("c"))
        self.assertEqual(t["rows_method"],
                         'at least: counted with ORG="a"; ORG="b"; ORG="c", 3 of 4 given values: 97, 98, 99')
        # A source with no gate holds the same rows for every value: one count.
        t = {"kind": "rollup", "source": "v", "grain": ["site"], "tier": "estimate"}
        self.assertEqual(len(self.counted(rows, t, {"gated_sources": {}}, lambda q, g: {"rows__": 5})), 1)
        self.assertEqual(t["rows_method"], "counted")

    def test_an_unknown_time_is_not_no_gain(self):
        rows = [row("q", ["site"], ["n"], 3273, source="v")]
        t = {"kind": "materialized", "source": "v", "name": "copy of v", "grain": [], "tier": "estimate"}
        t["rows_count_failed"] = True
        _, [p] = sim.score(rows, [t], OBJ, "x")
        self.assertEqual(p["cannot_tell"], "the rows of copy of v are not known: the count failed")

    def test_a_full_copy_of_a_table_the_queries_barely_read_is_not_proposed(self):
        q = "run: v -> {{ where: day = @2026-01-0{}, f = 'a}}'; group_by: site; aggregate: n }}"
        rows = [{**row(f"q{i}", ["site"], ["n"], 3000, source="v"), "query": q.format(i)} for i in (1, 2)]
        t = {"kind": "materialized", "source": "v", "name": "copy of v", "grain": [], "tier": "estimate"}
        sent = self.counted(rows, t, None, lambda q, g: {"rows__": 50_000_000, "r0__": 400_000, "r1__": 1_000_000})
        self.assertEqual([m for m, _ in sent], [
            "run: v -> { aggregate: rows__ is count(), r0__ is count() { where: day = @2026-01-01, f = 'a}' }, "
            "r1__ is count() { where: day = @2026-01-02, f = 'a}' } }"])
        kept, [d] = sim.narrow_copies([t], rows, OBJ)
        self.assertEqual(kept, [])
        self.assertIn("would hold 50,000,000 rows, and the query that reads the most of them (q2) reads 1,000,000 "
                      "(2.00%). Rule: no full copy over 1,000,000 rows unless a query reads at least 10% of it", d["why"])
        # A query that reads a tenth, one nobody could count, and a small table: each keeps the copy.
        for keep in ({"reads": {"q1": 1, "q2": 5_000_000}}, {"reads": {"q1": 1}}, {"rows": 900_000}):
            self.assertEqual(sim.narrow_copies([{**t, **keep}], rows, OBJ)[1], [])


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
             "reason": "connection_cannot_hold_table", "message": "its connection cannot hold a table"}]})
        self.assertEqual((tables[0]["rows"], tables[0]["rows_basis"], tables[0]["rows_band"]),
                         (1204.0, "predicted", [None, 1500.0]))
        self.assertEqual(tables[0]["build_bytes"], 8.5e6)
        self.assertEqual((tables[1]["verdict"], tables[1]["verdict_message"]),
                         ("refused", "its connection cannot hold a table"))

    def served(self, qid, kind, source="order_items"):
        return {"qid": qid, "median_ms": 30, "source": source,
                "served_by": {"kind": kind, "mode": "simulated", "measuredOn": "live"},
                "shape": {"sourceName": source}}


    def test_two_candidates_on_one_source_keep_the_predicted_rule(self):
        ts = [{"name": "a", "kind": "rollup", "source": "order_items", "grain": ["category"],
               "measures": ["total_sales"]},
              {"name": "b", "kind": "rollup", "source": "order_items", "grain": ["brand"],
               "measures": ["total_sales"]}]
        self.assertNotIn("answers", ts[0])
        opt, _ = sim.score(ROWS, ts, OBJ, "candidate")
        self.assertEqual(opt["coverage_basis"], "predicted")


    def test_a_query_refused_under_simulation_is_not_covered(self):
        t = {"kind": "rollup", "source": "order_items", "grain": ["category"],
             "measures": ["total_sales"], "served_refusals": ["by_category"]}
        ok, why = sim.covers(t, ROWS[0])
        self.assertFalse(ok)
        self.assertTrue(why.startswith("REFUSED"), why)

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


class Local(unittest.TestCase):
    def test_only_a_server_on_this_machine_can_dry_run_a_directory(self):
        self.assertTrue(sim.local_server("http://localhost:4900"))
        self.assertTrue(sim.local_server("http://127.0.0.1:4831/"))
        self.assertFalse(sim.local_server("https://acme.example.com"))


class ServerGrammar(unittest.TestCase):
    def test_what_the_server_refuses_reads_as_not_mergeable(self):
        kinds = sim.kinds_of({"p90": "percentile_cont(ms, 0.9)", "names": "string_agg_distinct(name)",
                              "share": "count() / all(count())", "rest": "sum(x) - exclude(sum(x), y)",
                              "total": "x.sum()"})
        self.assertEqual({k: v is not None for k, v in kinds.items()},
                         {"p90": True, "names": True, "share": True, "rest": True, "total": False})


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


class OwnReplaysOnly(unittest.TestCase):

    def test_a_simulated_replay_measured_no_table_read(self):
        import shutil
        import tempfile
        runs = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, runs, ignore_errors=True)
        row = {"qid": "a", "served_by": {"kind": "rollup", "tableId": "t"}, "min_ms": 5, "median_ms": 6}
        for name, mode, at in (("real", None, "1"), ("simmed", "simulated", "2")):
            d = runs / name
            d.mkdir()
            (d / "run.json").write_text(json.dumps({"phase": "query-replay", "package": "p", "started": at,
                                                    "materializationMode": mode}))
            (d / "results.jsonl").write_text(json.dumps(row) + "\n")
        # A table timed on live measured nothing either.
        import costmodel
        self.assertEqual(list(costmodel.measured_reads([row, {**row, "qid": "b", "table_time": False}])), ["a"])
        # A check made against a simulated replay does not calibrate.
        f = runs / "check-simmed.json"
        f.write_text(json.dumps({"calibration": {"table_read_ms": 1}}))
        f2 = runs / "check-real.json"
        f2.write_text(json.dumps({"calibration": {"table_read_ms": 1}}))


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

    def test_a_rollup_in_any_spelling_malloy_routes_is_declared_and_a_retired_one_is_not(self):
        import tempfile
        d = pathlib.Path(tempfile.mkdtemp())
        (d / "m.malloy").write_text(
            "source: a is bq.table('a') extend {\n"
            "  #|(rollup)\n    grain=[\"x\"]\n  |#\n  measure: n is count()\n"
            "  #(preaggregate) grain=[\"y\"]\n  measure: m is count()\n"
            "  #@ preaggregate grain=\"z\"\n  measure: k is count()\n"
            "  #(doc) see #(rollup) grain=[\"w\"]\n  measure: j is count()\n}\n")
        self.assertEqual(sim.declared_tables(d)["rollups"],
                         [("a", ("x",))])

    def test_a_declared_table_is_not_proposed_again_and_is_reported(self):
        obj = {"declared": sim.declared_tables(self.model())}
        rows = [row("a", ["event_date"], ["total"], 900, source="usage"),
                row("b", ["x"], ["total"], 900, source="plain")]
        tables = sim.proposed_tables(rows, obj)
        self.assertFalse([t for t in tables if t["source"] == "usage" and
                          (t["kind"] == "materialized" or t.get("grain") == ["event_date"])])
        self.assertTrue([t for t in tables if t["source"] == "plain" and t["kind"] == "materialized"])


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
        users = {"kind": "materialized", "source": "users", "name": "copy of users"}
        sim.predicted_refusals([users, {"kind": "answer", "source": "orders", "name": "stored view orders.v"}], obj)
        [note] = users["predicted_refusals"]
        self.assertEqual(note["code"], "upstream_table_unusable")
        self.assertIn("storing users may stop stored view orders.v", note["why"])


    def test_a_rollup_inheriting_a_where_from_a_file_the_target_does_not_import(self):
        # FeederWatch on 0.23.0: index.malloy imported species, sites and
        # feederwatch.malloy; observations_base.malloy holds `where: VALID = 1`.
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, True)
        (d / "observations_base.malloy").write_text(
            "##! experimental.access_modifiers\n"
            "source: observations_base is duckdb.table('data/observations.parquet')\n"
            "include {\n  internal: *\n}\nextend {\n  where: VALID = 1\n"
            "  measure: checklist_count is count(SUB_ID)\n}\n")
        (d / "feederwatch.malloy").write_text(
            'import "species.malloy"\nimport "observations_base.malloy"\n'
            "source: observations is observations_base extend {\n"
            "  measure: raptor_checklists is checklist_count { where: species.is_raptor }\n"
            "  view: ny is { where: state_province = 'US-NY'; aggregate: checklist_count }\n}\n"
            "source: checklists is (\n  observations -> {\n    group_by: checklist_id, season\n  }\n)\n")
        (d / "species.malloy").write_text("source: species is duckdb.table('data/species.parquet')\n")
        (d / "index.malloy").write_text('import "species.malloy"\nimport "feederwatch.malloy"\n')
        obj = {"source_filters": sim.source_filters(d), "target_model": "index.malloy",
               "target_imports": sorted(sim.model_imports(d, "index.malloy"))}
        (d / "x.malloy").write_text("source: x is species extend {\n  where: a = 'p: {q}', b ? 'r' |\n    's'\n"
                                    "  measure: n is count() { where: c = 1 }\n  where: e\n}\n")
        self.assertEqual(sim.source_filters(d)["x"]["filters"], ["a = 'p: {q}', b ? 'r' | 's'", "e"])
        # A filtered measure's and a view's where: are not the source's.
        self.assertEqual({k: v["where"] for k, v in obj["source_filters"].items()},
                         {"observations_base": True, "observations": False, "checklists": False,
                          "species": False})
        tables = [{"kind": "rollup", "source": "observations", "grain": ["season"]},
                  {"kind": "rollup", "source": "checklists", "grain": ["season"]},
                  {"kind": "rollup", "source": "species", "grain": ["x"]}]
        sim.predicted_refusals(tables, obj)
        obs, chk, sp = tables
        for t in (obs, chk):
            (p,) = t["predicted_refusals"]
            self.assertEqual((p["code"], p["fix"], p["in"]),
                             ("inherited_filter_unverified", 'import "observations_base.malloy"',
                              "index.malloy"))
            self.assertIn('Add `import "observations_base.malloy"` in index.malloy', p["why"])
            # No fixed release named: the refusal is Publisher's today, whichever release runs.
            self.assertNotRegex(p["why"], r"Publisher \d")
            self.assertNotIn("verdict", t)                      # a prediction, not refused
        self.assertNotIn("predicted_refusals", sp)
        # A higher file that is not imported is found past one that is.
        (d / "lower.malloy").write_text('import "feederwatch.malloy"\nsource: lower is observations extend { where: b }\n'
                                        "source: low is lower extend {}\n")
        low = {"kind": "rollup", "source": "low", "grain": ["season"]}
        sim.predicted_refusals([low], {**obj, "source_filters": sim.source_filters(d),
                                       "target_imports": [*obj["target_imports"], "lower.malloy"]})
        self.assertEqual([p["fix"] for p in low["predicted_refusals"]], ['import "observations_base.malloy"'])
        # With the import, nothing is predicted.
        (d / "index.malloy").write_text('import "feederwatch.malloy"\nimport "observations_base.malloy"\n')
        obj["target_imports"] = sorted(sim.model_imports(d, "index.malloy"))
        tables = [{"kind": "rollup", "source": "checklists", "grain": ["season"]}]
        sim.predicted_refusals(tables, obj)
        self.assertNotIn("predicted_refusals", tables[0])

    def test_a_filtered_distinct_count_is_distinct_not_in_grain_as_the_server_says(self):
        # heavy-raptor-seasons: `checklist_count { where: species.is_raptor }`,
        # whose path report lists species.is_raptor among its measures.
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, True)
        (d / "m.malloy").write_text(
            "source: observations is duckdb.table('o.parquet') extend {\n"
            "  join_one: species is duckdb.table('s.parquet') on SPECIES_CODE = species.SPECIES_CODE\n"
            "  measure: checklist_count is count(SUB_ID)\n}\n")
        q = row("heavy-raptor-seasons", ["season", "country"], ["checklist_count", "species.is_raptor"],
                3180, source="observations")
        obj = {"rollup_distinct_counts": True}
        sim.classify_rows([q], d, obj)
        self.assertEqual(q["unmergeable"], [])
        self.assertEqual(q["needs_grain"], ["SUB_ID", "species.is_raptor"])
        t = {"kind": "rollup", "source": "observations", "grain": ["country", "season"],
             "measures": ["checklist_count"]}
        ok, why = sim.covers(t, q)
        self.assertFalse(ok)
        self.assertTrue(why.startswith("DISTINCT_NOT_IN_GRAIN: a distinct count needs SUB_ID, "
                                       "species.is_raptor in the grain"), why)
        # The grain the lattice proposes for it holds both, so it answers:
        # the filter field is no stored measure.
        full = {**t, "grain": ["SUB_ID", "country", "season", "species.is_raptor"]}
        self.assertEqual(sim.covers(full, q), (True, None))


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
        # "a" is answered by the rollup, which lives in the warehouse: its read
        # scans the table, whose size nobody counted, so the day's bytes are
        # unknown, never a free read.
        self.assertIsNone(opt["warehouse_bytes_per_day"])
        self.assertEqual(opt["bytes_unreported"], 1)
        # Counted, each read is billed at least BigQuery's 10 MiB; the build
        # reads the source once a week.
        opt, _ = sim.score(rows, [{**t, "rows": 500}], obj, "x")
        self.assertEqual(opt["refreshes_per_day"], 1 / 7)
        self.assertEqual(opt["warehouse_bytes_per_day"], round(10 * 10 * 2 ** 20 + 5e9 + 2e9 / 7))

    def test_a_stored_copy_in_the_lake_prices_its_full_read_its_write_and_its_storage(self):
        rows = [{**row("a", ["category"], ["total_sales"], 100, count=10), "query_cost_bytes": 2e9},
                {**row("b", ["brand"], ["total_sales"], 100, count=5), "query_cost_bytes": 1e9}]
        # A small copy, so its reads take table_read_ms (10 ms here), placed
        # in the lake by hand (`location`): a proposal never stores one there.
        copy = {"kind": "materialized", "source": "order_items", "grain": [], "measures": [],
                "tier": "estimate", "rows": 1000, "location": "lake"}
        obj = {**OBJ, "usd_per_compute_hour": None, "usd_per_tb_scanned": 6.25,
               "max_staleness_hours": 168.0, "table_storage": "lake",
               "lake_usd_per_compute_hour": 3600.0, "lake_usd_per_gb_month": 0.03,
               "source_bytes": {"order_items": 9e9}}
        opt, _ = sim.score(rows, [copy], obj, "x")
        # The build reads all 9 GB once a week, not the 2 GB the largest query read.
        self.assertEqual(opt["build_bytes"], 9e9)
        self.assertEqual(opt["warehouse_bytes_per_day"], round(9e9 / 7))
        self.assertEqual(opt["warehouse_usd_per_day"], 0.008)
        # The lake: 150 ms of reads a day plus the 14.3 ms build it writes, at $0.001 a ms.
        self.assertEqual(opt["build_ms_per_day"], 14.3)
        self.assertEqual(opt["lake_usd_per_day"], 0.1643)
        self.assertEqual(opt["build_usd_per_day"], round(9e9 / 7 / 1e12 * 6.25 + 0.0143, 4))
        # 9 GB stored for a day at $0.03 a GB-month.
        self.assertEqual(opt["storage_usd_per_day"], 0.009)
        self.assertAlmostEqual(opt["usd_per_day"], 0.1813, 4)

    def test_without_source_bytes_a_copy_reads_the_largest_query_and_says_that_is_too_low(self):
        rows = [{**row("a", ["category"], ["total_sales"], 100), "query_cost_bytes": 2e9}]
        copy = {"kind": "materialized", "source": "order_items", "grain": [], "measures": [],
                "tier": "estimate"}
        obj = {**OBJ, "usd_per_compute_hour": None, "usd_per_tb_scanned": 6.25,
               "lake_usd_per_gb_month": 0.03}
        opt, _ = sim.score(rows, [copy], obj, "x")
        self.assertEqual(opt["build_bytes"], 2e9)
        self.assertIsNone(opt["storage_usd_per_day"])

    def test_a_build_s_measured_bytes_replace_the_guess(self):
        rows = [{**row("a", ["category"], ["total_sales"], 100), "query_cost_bytes": 2e9}]
        copy = {"kind": "materialized", "source": "order_items", "name": "order_items",
                "grain": [], "measures": [], "tier": "dry-run"}
        obj = {**OBJ, "usd_per_tb_scanned": 6.25, "source_bytes": {"order_items": 9e9},
               "build_bytes": {"order_items": 7.5e9}}
        opt, _ = sim.score(rows, [copy], obj, "x")
        self.assertEqual(opt["build_bytes"], 7.5e9)

    def test_a_rollup_build_on_the_warehouse_is_not_charged_to_the_lake(self):
        rows = [{**row("a", ["category"], ["total_sales"], 100), "query_cost_bytes": 2e9}]
        t = {"kind": "rollup", "source": "order_items", "grain": ["category"],
             "measures": ["total_sales"], "tier": "estimate"}
        obj = {**OBJ, "max_staleness_hours": 24.0, "table_storage": "warehouse",
               "source_bytes": {"order_items": 9e9}}
        opt, _ = sim.score(rows, [t], obj, "x")
        # A rollup reads the columns its queries need, not the whole source.
        self.assertEqual(opt["build_bytes"], 2e9)
        self.assertEqual(opt["lake_usd_per_day"], 0.0)
        self.assertEqual(opt["build_bytes_per_day"], 2e9)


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

    def test_a_grain_with_an_internal_field_is_counted_through_a_refinement(self):
        # FeederWatch: `internal: *` hides SUB_ID from a query's group_by (400
        # "'SUB_ID' is internal"), but an extension of the source may use it.
        sent = []

        def fake(base, env, pkg, model, malloy, **kw):
            sent.append(malloy)
            if "extend" not in malloy and "group_by" in malloy:
                raise urllib.error.HTTPError("u", 400, "Bad Request", {},
                                             io.BytesIO(b'{"message":"\'SUB_ID\' is internal"}'))
            return [{"rows__": 4_072_905 if "group_by" in malloy else 44_900_000}]
        rollup = {"kind": "rollup", "source": "observations", "grain": ["SUB_ID", "count_month", "season"],
                  "measures": ["checklist_count"], "tier": "estimate"}
        copy = {"kind": "materialized", "source": "observations", "grain": [], "tier": "estimate"}
        with unittest.mock.patch("boxes.measure_replay.timed_query", answered_by(fake)):
            failed = sim.count_rows(self.count_cfg(), [{**ROWS[0], "modelPath": "index.malloy"}],
                                    [rollup, copy])
        self.assertEqual(failed, [])
        self.assertEqual(sent[0], "run: observations extend { dimension: g0__ is SUB_ID, "
                                  "g1__ is count_month, g2__ is season } -> { group_by: g0__, g1__, g2__; "
                                  "aggregate: n__ is count() } -> { aggregate: rows__ is count() }")
        self.assertEqual((rollup["rows"], rollup["rows_method"]), (4_072_905, "counted"))
        # A tenth of its source's rows: it survives the row-grain cut.
        kept, dropped = sim.row_grain_rollups([rollup, copy])
        self.assertEqual((kept, dropped), ([rollup, copy], []))

    def test_a_grain_that_cannot_be_counted_is_kept_with_rows_unknown(self):
        sent = []

        def fake(base, env, pkg, model, malloy, **kw):
            sent.append(malloy)
            if "group_by" in malloy:
                raise urllib.error.HTTPError("u", 400, "Bad Request", {},
                                             io.BytesIO(b'{"message":"\'duration_ms_num\' is private"}'))
            return [{"rows__": 9_000_000}]
        t = {"kind": "rollup", "source": "llm_usage", "grain": ["request_id", "duration_ms_num"],
             "tier": "estimate"}
        copy = {"kind": "materialized", "source": "llm_usage", "grain": [], "tier": "estimate",
                "rows": 9_000_000}
        with unittest.mock.patch("boxes.measure_replay.timed_query", answered_by(fake)):
            failed = sim.count_rows(self.count_cfg(), [{**ROWS[0], "modelPath": "m.malloy"}], [t])
        self.assertEqual(len(failed), 1)
        self.assertIn("kept with rows unknown (at most its source's 9,000,000)", failed[0])
        self.assertEqual(sent[-1], "run: llm_usage -> { aggregate: rows__ is count() }")
        self.assertIsNone(t["rows"])
        self.assertEqual(t["rows_at_most"], 9_000_000)
        self.assertTrue(t["rows_count_failed"])
        # Not dropped as a row-grain rollup on its source's rows, and said in the report.
        self.assertEqual(sim.row_grain_rollups([t, copy]), ([t, copy], []))
        # Rows unknown is not small: no gain is forecast, and it is never chosen.
        q = row("q", ["request_id"], ["call_count"], 3000, source="llm_usage")
        t.update(measures=["call_count"])
        self.assertNotIn("small", sim.costmodel.read_forecast(t, q, LATENCY)["method"])
        self.assertEqual(sim.choose([q], [t], LATENCY)[0], [])

    def test_an_old_fallback_count_in_the_cache_is_counted_again(self):
        cache = pathlib.Path(tempfile.mkdtemp()) / "row-counts.json"
        cache.write_text(json.dumps({"p|rollup|observations|SUB_ID|season": {
            "rows": 44_900_000, "method": "at most its source's rows (the grain could not be counted)"}}))
        t = {"kind": "rollup", "source": "observations", "grain": ["SUB_ID", "season"]}
        with unittest.mock.patch("boxes.measure_replay.timed_query", answered_by(lambda *a, **k: [{"rows__": 4_000_000}])):
            sim.count_rows(self.count_cfg(), [{**ROWS[0], "modelPath": "m.malloy"}], [t], cache)
        self.assertEqual((t["rows"], t["rows_method"]), (4_000_000, "counted"))

    def test_a_proposed_rollup_at_its_sources_row_grain_is_not_proposed(self):
        copy = {"kind": "materialized", "source": "llm_usage", "grain": [], "tier": "estimate",
                "rows": 9_302_286}
        fine = {"kind": "rollup", "source": "llm_usage", "grain": ["request_id", "user_email"],
                "measures": ["call_count"], "tier": "estimate", "rows": 9_302_306,
                "rows_method": "counted (cached)"}
        coarse = {"kind": "rollup", "source": "llm_usage", "grain": ["provider"],
                  "measures": ["call_count"], "tier": "estimate", "rows": 3}
        hand = dict(fine, tier="hand")
        kept, dropped = sim.row_grain_rollups([copy, fine, coarse, hand])
        self.assertEqual(kept, [copy, coarse, hand])
        self.assertEqual([(d["source"], d["rows"], d["source_rows"]) for d in dropped],
                         [("llm_usage", 9_302_306, 9_302_286)])
        self.assertIn("has 9,302,306 groups, and llm_usage has 9,302,286 rows", dropped[0]["why"])
        # Half the rows is the line: just under it is kept.
        kept, _ = sim.row_grain_rollups([copy, dict(fine, rows=4_651_142)])
        self.assertEqual(len(kept), 2)

    def test_a_rollup_whose_count_failed_is_not_assumed_small(self):
        def fake(base, env, pkg, model, malloy, **kw):
            raise urllib.error.HTTPError("u", 500, "Server Error", {}, io.BytesIO(b"down"))
        t = {"kind": "rollup", "source": "order_items", "grain": ["category"], "measures": ["total_sales"]}
        with unittest.mock.patch("boxes.measure_replay.timed_query", answered_by(fake)):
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


class LocalRunBugs(unittest.TestCase):
    """What a local run against a real warehouse, through a proxy, hit (2026-12-06)."""


    def test_an_unknown_size_says_unknown_never_source_bytes_or_null(self):
        q = row("q", ["category"], ["total_sales"], 3000)
        copy = {"kind": "materialized", "source": "order_items", "name": "copy", "grain": [],
                "measures": [], "tier": "hand"}
        opt, preds = sim.score([q], [copy], {**OBJ, "max_staleness_hours": 24.0}, "o")
        # No source_bytes for order_items: the stored size is unknown.
        self.assertIsNone(opt["stored_bytes"])
        self.assertEqual(opt["stored_bytes_basis"], "unknown")
        # No query reported its bytes, so the one build's count is unknown too.
        self.assertIsNone(opt["builds"][0]["bytes"])
        self.assertEqual(opt["builds"][0]["bytes_basis"], "unknown")
        # With source_bytes set, the basis names it.
        sized = {**OBJ, "max_staleness_hours": 24.0, "source_bytes": {"order_items": 5e9}}
        opt, _ = sim.score([q], [copy], sized, "o")
        self.assertEqual(opt["stored_bytes_basis"], "source_bytes (the warehouse's size)")
        self.assertEqual((opt["builds"][0]["bytes"], opt["builds"][0]["bytes_basis"]),
                         (5e9, "source_bytes"))
        # A live query that reported no bytes has basis "unknown", not null.
        _, preds = sim.score([q], [], OBJ, "baseline")
        self.assertEqual((preds[0]["bytes"], preds[0]["bytes_basis"]), (None, "unknown"))

    def test_a_days_warehouse_time_is_inside_its_own_bounds_when_the_cache_answers_some_runs(self):
        q = {**row("q", ["x"], ["y"], 1000, count=10), "tags": ["dashboard"]}
        o, _ = sim.score([q], [], {**OBJ, "cache_hit_rate": {"dashboard": 0.9}}, "baseline")
        self.assertAlmostEqual(o["warehouse_ms_per_day"], 1000.0)
        self.assertAlmostEqual(o["warehouse_ms_per_day_low"], 1000.0)
        self.assertAlmostEqual(o["warehouse_ms_per_day_high"], 1000.0)

    def test_an_empty_table_is_read_for_no_bytes_at_either_end(self):
        t = {"kind": "rollup", "source": "order_items", "grain": ["category"], "measures": ["total_sales"], "tier": "hand",
             "rows": 0}
        _, [p] = sim.score([row("q", ["category"], ["total_sales"], 3000, count=10)], [t], OBJ, "o")
        self.assertEqual((p["bytes_low"], p["bytes"], p["bytes_high"]), (0, 0, 0))

    def test_warehouse_time_leaves_out_reads_the_lake_answers(self):
        lake = {**OBJ, "table_storage": "lake", "max_staleness_hours": 24.0}
        q = row("q", ["category"], ["total_sales"], 3000, count=10)
        p = row("p", ["x"], ["y"], 500, count=2, source="other")
        copy = {"kind": "materialized", "source": "order_items", "name": "copy", "grain": [],
                "measures": [], "tier": "hand", "rows": 1000, "build_ms": 4000.0, "location": "lake"}
        opt, preds = sim.score([q, p], [copy], lake, "o")
        on = {x["qid"]: x["ran_on"] for x in preds}
        self.assertEqual(on, {"q": "lake", "p": "warehouse"})
        # A lake read scans no warehouse bytes: a known 0, and its basis says
        # so. Only an unknown is null, with basis "unknown".
        self.assertEqual({x["qid"]: (x["bytes"], x["bytes_basis"]) for x in preds},
                         {"q": (0, "lake"), "p": (None, "unknown")})
        # p's two live runs, and one build a day; q's ten lake reads are not counted.
        self.assertEqual(opt["build_ms_per_day"], 4000.0)
        self.assertEqual(opt["warehouse_ms_per_day"], 500 * 2 + 4000.0)

    def test_a_copy_over_a_parent_extracted_in_the_same_option_is_refused(self):
        lake = {**OBJ, "table_storage": "either", "max_staleness_hours": 24.0,
                "extends": {"turn_activity": "agent_turns"}, "declared": {"materialized": {}}}
        parent = {"kind": "extract", "source": "agent_turns", "name": "extract of agent_turns",
                  "columns": None, "grain": [], "measures": [], "tier": "hand", "rows": 1000}
        copy = {"kind": "materialized", "source": "turn_activity", "name": "copy of turn_activity",
                "grain": [], "measures": [], "tier": "hand", "rows": 1000}
        q = row("q", ["day"], ["turns"], 3000, source="turn_activity")
        opt, preds = sim.score([q], [parent, copy], lake, "o")
        self.assertEqual(preds[0]["predicted_ms"], 3000)
        self.assertFalse(preds[0]["covered"])
        self.assertIn("a stored copy on turn_activity is refused while this option extracts agent_turns, "
                      "which turn_activity extends (extract_reader_stored)", opt["why_not"])
        # Alone, the copy of turn_activity is not refused.
        _, preds = sim.score([q], [copy], lake, "o")
        self.assertTrue(preds[0]["covered"])
        self.assertLess(preds[0]["predicted_ms"], 3000)

    def test_a_declared_storage_parent_refuses_a_copy_two_extends_down(self):
        obj = {"declared": {"materialized": {"base": "lake"}},
               "extends": {"mid": "base", "leaf": "mid"}, "joins": {}}
        tables = [{"kind": "materialized", "source": "leaf", "name": "copy of leaf"}]
        sim.predicted_refusals(tables, obj)
        self.assertEqual(tables[0]["verdict"], "refused")
        self.assertIn("leaf extends base, a storage= source", tables[0]["verdict_message"])

    def test_a_join_named_in_doc_text_or_a_comment_is_not_a_join(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        (d / "m.malloy").write_text(
            "source: turns is bq.table('t') extend {\n"
            "  #(doc) One row a turn; join_one: a is agents gives its agent.\n"
            "  // join_many: c is calls\n"
            "  -- join_one: e is events\n"
            "  /* join_cross: g is groups */\n"
            "  join_one: users is bq.table('u') on uid = users.id\n"
            "}\n"
            "#(doc) source: fake is turns, in words\n"
            "source: recent is turns extend { where: day > @2026 }\n")
        self.assertEqual(sim.model_joins(d), {"turns": {"users"}, "recent": {"users"}})
        self.assertEqual(sim.join_aliases(d), {"turns": {"users": "users"}, "recent": {"users": "users"}})
        self.assertEqual(sim.model_extends(d), {"recent": "turns"})
        self.assertEqual(set(sim.extracts.read_model(d)["joins"]["turns"]), {"users"})

    def test_an_unset_lake_price_is_unknown_not_zero_dollars(self):
        lake = {**OBJ, "table_storage": "lake", "max_staleness_hours": 24.0,
                "usd_per_tb_scanned": 5.0, "warehouse_billing": "bytes"}
        q = row("q", ["category"], ["total_sales"], 3000, count=10)
        copy = {"kind": "materialized", "source": "order_items", "name": "copy", "grain": [],
                "measures": [], "tier": "hand", "rows": 1000, "build_ms": 4000.0, "bytes": 1e9, "location": "lake"}
        opt, _ = sim.score([{**q, "query_cost_bytes": 1e9}], [copy], lake, "o")
        self.assertIsNone(opt["lake_usd_per_day"])
        self.assertIsNone(opt["usd_per_day"])
        self.assertIsNone(opt["build_usd_per_day"])
        # Under a dollar cap the same option is unpriced: listed, never feasible.
        capped, _ = sim.score([{**q, "query_cost_bytes": 1e9}], [copy], {**lake, "max_usd_per_day": 5.0}, "o")
        self.assertEqual((capped["feasible"], capped["unpriced"]), (False, True))
        self.assertIn("cannot be checked: its cost a day is unknown (lake_usd_per_compute_hour is unset", capped["why_not"])
        # Set to 0 on purpose, it stays $0.
        opt, _ = sim.score([{**q, "query_cost_bytes": 1e9}], [copy],
                           {**lake, "lake_usd_per_compute_hour": 0.0}, "o")
        self.assertEqual(opt["lake_usd_per_day"], 0.0)
        # Its storage price is still unset: the stored copy's storage, and the day, stay unknown.
        self.assertEqual((opt["storage_usd_per_day"], opt["usd_per_day"]), (None, None))
        opt, _ = sim.score([{**q, "query_cost_bytes": 1e9}], [copy],
                           {**lake, "lake_usd_per_compute_hour": 0.0, "lake_usd_per_gb_month": 0.0}, "o")
        self.assertEqual(opt["storage_usd_per_day"], 0.0)
        self.assertIsNotNone(opt["usd_per_day"])


class Collation(unittest.TestCase):
    """A replay that ran a query live instead of from a stored copy over a
    string comparison is forecast live; a stored read no replay checked
    says collation unknown."""

    # A served-copy decline as the path report gives it.
    DECLINED = {"kind": "materialized", "outcome": "skipped", "reason": "COMPARISON_SEMANTICS",
                "detail": "the query filters on `status`, which a stored table does not compare as its "
                          "source does: its source compares the string under a collation the stored "
                          "table does not keep",
                "comparison": {"field": "status", "compare": "none", "why": "collation_mismatch"}}
    OBJ = {**OBJ, "max_staleness_hours": 24.0}
    COPY = {"kind": "materialized", "source": "order_items", "name": "copy", "grain": [], "measures": [],
            "tier": "hand", "rows": 1000}

    def test_a_query_a_replay_ran_live_over_a_collation_is_forecast_live(self):
        filtered = row("f", ["category"], ["total_sales"], 1194, filtered=["status"])
        plain = row("p", ["category"], ["total_sales"], 1000)
        built = [{**filtered, "skipped": [self.DECLINED]},
                 {**plain, "served_by": {"kind": "materialized", "measuredOn": "table"}, "median_ms": 40}]
        evidence = sim.rules.stored_read_evidence({"perf-built": built})
        self.assertEqual(evidence["f"]["refused"][0]["kind"], "materialized")
        self.assertEqual(evidence["p"]["served"], [{"kind": "materialized", "run": "perf-built"}])
        opt, preds = sim.score([filtered, plain], [self.COPY], {**self.OBJ, "stored_reads": evidence}, "o")
        by = {p["qid"]: p for p in preds}
        self.assertEqual((by["f"]["predicted_ms"], by["f"]["covered"]), (1194, False))
        self.assertTrue(by["f"]["why_not"].startswith("COLLATION: replay perf-built ran it live, not from "
                                                     "a materialized table: the query filters on `status`"))
        self.assertTrue(by["p"]["covered"])
        self.assertEqual(by["p"]["collation"], "served")
        self.assertEqual(opt["collation_unknown"], 0)


    def test_an_older_server_s_sentence_alone_is_read_as_a_collation_decline(self):
        old = {k: v for k, v in self.DECLINED.items() if k != "comparison"} | {"reason": "NOT_SERVED"}
        self.assertTrue(sim.rules.compares_strings_differently(old))
        # A server before 0.32 sent the leg's own code.
        coded = {"reason": "NOT_SERVED", "declineCode": "served_copy_filter_comparison"}
        self.assertTrue(sim.rules.compares_strings_differently(coded))
        self.assertFalse(sim.rules.compares_strings_differently({"reason": "GRAIN_TOO_COARSE"}))

    def test_a_stored_read_no_replay_checked_says_collation_unknown(self):
        q = row("q", ["category"], ["total_sales"], 3000, filtered=["status"])
        opt, preds = sim.score([q], [self.COPY], self.OBJ, "o")
        self.assertTrue(preds[0]["covered"])
        self.assertEqual(preds[0]["collation"], "unknown")
        self.assertEqual(opt["collation_unknown"], 1)
        # A simulated replay routes to a table that does not exist: no check.
        sim_only = sim.rules.stored_read_evidence(
            {"sim": [{**q, "served_by": {"kind": "materialized", "mode": "simulated", "measuredOn": "live"}}]})
        self.assertEqual(sim_only, {})
        # A live forecast has no collation to know.
        _, base = sim.score([q], [], self.OBJ, "baseline")
        self.assertIsNone(base[0]["collation"])


class CollationProbe(unittest.TestCase):
    """Publisher logs a source whose collation probe failed, and answers a
    query comparing its strings live: the forecast reads that log."""

    # Two lines as Publisher main (e250c8f2a) wrote them on the agent_analytics
    # replay through the proxy, colour codes included, and one in JSON form.
    LOG = ('\x1b[33mwarn\x1b[39m: BigQuery dry run could not judge every string field of a source; a query '
           'comparing one it did not judge answers live {"connectionName":"bq_connection",'
           '"reason":"dry_run_failed","sourceName":"agent_turns"}\n'
           '\x1b[32minfo\x1b[39m: BigQuery dry run could not judge every string field of a source; a query '
           'comparing one it did not judge answers live {"connectionName":"bq_connection",'
           '"reason":"probe_failed","sourceName":"order_items"}\n'
           '\x1b[32minfo\x1b[39m: GET /api/v0/status {"duration":"1ms"}\n'
           '{"level":"warn","message":"BigQuery dry run could not judge every string field of a source; a '
           'query comparing one it did not judge answers live","connectionName":"c","reason":"canary_failed",'
           '"sourceName":"users"}\n')
    COPY = {"kind": "materialized", "source": "order_items", "name": "copy", "grain": [], "measures": [],
            "tier": "hand", "rows": 1000}

    def setUp(self):
        import tempfile
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        (self.tmp / "publisher.log").write_text(self.LOG)
        (self.tmp / "rows").mkdir()

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def answers(self, qid, rows):
        (self.tmp / "rows" / f"{qid}.json").write_text(json.dumps(rows))


    def test_with_no_probe_result_a_stored_read_stays_unknown(self):
        q = row("cat", ["category"], ["total_sales"], 900)
        q["compares"] = ["category"]
        _, preds = sim.score([q], [self.COPY], {**OBJ, "max_staleness_hours": 24.0,
                                                "probe_gaps": {"agent_turns": "dry_run_failed"}}, "o")
        self.assertTrue(preds[0]["covered"])
        self.assertEqual(preds[0]["collation"], "unknown")


class FreshnessWindow(unittest.TestCase):
    """A #(materialize) that declares only freshness.window is refreshed by
    the host's scheduler, so it needs no materialization.schedule (which the
    host refuses beside a freshness policy)."""

    def test_a_window_with_no_schedule_is_feasible(self):
        q = row("q", ["category"], ["total_sales"], 3000)
        copy = {"kind": "materialized", "source": "order_items", "name": "copy", "grain": [],
                "measures": [], "tier": "dry-run", "rows": 1000,
                "freshness": {"window": "24h", "fallback": "live"}}
        opt, _ = sim.score([q], [copy], {**OBJ, "max_staleness_hours": 24.0}, "o")
        self.assertTrue(opt["feasible"], opt["why_not"])
        # Refreshes a day come from the window: one a day for 24 h.
        self.assertEqual(opt["refreshes_per_day"], 1)


class AccessGates(unittest.TestCase):
    """A table Publisher would refuse for an access gate is not proposed, and the report says why once."""

    MODEL = """#(doc) Read through #(access_filter) sources only.
source: plain is bq.table('p.d.plain') extend { measure: n is count() }
#(access_filter) org = $ORG
source: filtered is bq.table('p.d.f') extend { measure: n is count() }
#(authorize) $ROLE = 'a'
source: locked is bq.table('p.d.l') extend { measure: n is count() }
source: from_filtered is filtered -> { group_by: org } extend { measure: n is count() }
source: wide_filtered is filtered extend { dimension: x is org }
source: from_locked is locked -> { select: org } extend { measure: n is count() }
source: joiner is plain extend { join_one: filtered on org = filtered.org }
source: from_joiner is joiner -> { select: org } extend { measure: n is count() }
"""

    def setUp(self):
        self.repo = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.repo, True)
        (self.repo / "m.malloy").write_text(self.MODEL)

    def test_what_publisher_refuses_by_form(self):
        got = sim.gate_refusals(self.repo)
        # Its own gate, and a gate its own joins reach, stay outside the copied query.
        self.assertEqual(set(got["extract"]), {"from_filtered", "wide_filtered", "from_locked", "from_joiner"})
        # An inherited lock and its own gate are kept on every read of a stored table.
        self.assertEqual(set(got["stored"]), {"from_filtered", "wide_filtered", "joiner", "from_joiner"})
        self.assertEqual(got["gates"]["stored"]["wide_filtered"], (["org"], True))

    def test_a_source_that_inherits_a_gate_and_joins_another_is_not_helped_by_declaring_one(self):
        with (self.repo / "m.malloy").open("a") as f:
            f.write("source: both is filtered extend { join_one: locked on org = locked.org }\n"
                    "source: from_both is both extend {}\n")
        got = sim.gate_refusals(self.repo)
        self.assertEqual((got["gates"]["stored"]["both"][1], got["gates"]["extract"]["from_both"][1]), (False, False))
        self.assertIn("it inherits the row filter of filtered, and it joins locked", got["stored"]["both"])

    def test_a_name_is_read_in_its_own_file_and_what_that_imports(self):
        """Checked on a server: `orders` and `daily` build, `real` and `daily_a` are refused."""
        gated = "#(access_filter) tenant in $T\nsource: {} is duckdb.table('c')\n"
        for name, text in {
                "c.malloy": gated.format("customers"),
                "o.malloy": "source: orders is duckdb.table('o') extend {\n"
                            "  join_one: customers is duckdb.table('c') on x = customers.id\n}\n",
                "o2.malloy": 'import "c.malloy"\nsource: real is duckdb.table(\'o\') extend { join_one: customers with x }\n',
                "a.malloy": gated.format("base") + "source: daily_a is base -> { group_by: x }\n",
                "b.malloy": "source: base is duckdb.table('b')\nsource: daily is base -> { group_by: x }\n",
                "r.malloy": 'import { open is customers } from "c.malloy"\nsource: renamed is open -> { group_by: x }\n',
                "two.malloy": "source: first is duckdb.table('t')\nsource: totals is first -> { group_by: x }\n"
                              "#(access_filter) tenant in $T\nsource:\n  last is duckdb.table('t')\n"}.items():
            (self.repo / name).write_text(text)
        (self.repo / "m.malloy").unlink()
        self.assertEqual(set(sim.gate_refusals(self.repo)["stored"]), {"real", "daily_a", "renamed"})
        self.assertEqual(set(sim.gated_sources(self.repo)), {"customers", "real", "daily_a", "renamed", "last"})

    def test_a_listed_source_and_a_quoted_name_are_read(self):
        (self.repo / "m.malloy").write_text("""source: a is duckdb.table('t') extend { dimension: q is 'x {' }
  #(access_filter) tenant in $T
  b is duckdb.table('t')
  c is b extend { join_one: d is a on d.k = k }
#(access_filter) tenant in $T
source: `my base` is duckdb.table('t')
source: `o` is `my base` extend { dimension: x is a }
query: z is a -> { group_by: x }
""")
        self.assertEqual({n: d["gates"] for (_, n), d in sim.declared_sources(self.repo).items()},
                         {"a": [], "b": ["access_filter"], "c": [], "my_base": ["access_filter"], "o": []})
        self.assertEqual(set(sim.gate_refusals(self.repo)["stored"]), {"c", "o"})

    def test_none_is_proposed_and_each_is_said_once(self):
        names = ("plain", "filtered", "from_filtered", "from_locked")
        rows = [row(f"{s}{i}", ["org"], ["n"], 9000, source=s) for s in names for i in (1, 2)]
        obj = {**LATENCY, "table_storage": "either", "gate_refusals": sim.gate_refusals(self.repo),
               "extract_model": sim.extracts.read_model(self.repo)}
        made = {(t["kind"], t["source"]) for t in sim.proposed_tables(rows, obj)}
        self.assertEqual({s for k, s in made if k == "extract"}, {"plain", "filtered"})
        self.assertEqual({s for k, s in made if k == "materialized"}, {"plain", "filtered", "from_locked"})
        self.assertNotIn(("rollup", "from_filtered"), made)


class PriceBasis(unittest.TestCase):
    """A warehouse price a set leaves unset is BigQuery's public list price,
    and the option and the report say so (costmodel.with_list_prices)."""

    def objective(self, prices, types={"bigquery"}):
        from unittest import mock
        base = {"objective": "latency", "table_storage": "warehouse", **prices}
        if types is not None:
            patch = mock.patch.object(sim, "objective_dialects", return_value=types)
            patch.start()
            self.addCleanup(patch.stop)
        cfg = mock.Mock()
        cfg.get = lambda section, key: base.get(key)
        return sim.objective(cfg)

    def report(self, o):
        return sim.report({"options": [], "predictions": [], "objective": o, "assumptions": [],
                           "unmergeable": [], "label": "x", "tier": "estimate", "from": "r",
                           "packageErrors": []})

    def test_an_unpriced_set_is_priced_at_list_prices_and_says_so(self):
        o = self.objective({})
        self.assertEqual((o["warehouse_billing"], o["usd_per_tib_scanned"], o["min_bytes_per_query"]),
                         ("bytes", 6.25, sim.costmodel.MIN_BYTES))
        self.assertAlmostEqual(o["usd_per_gb_month"], 0.02 / 1.073741824)
        self.assertEqual(o["price_basis"], "list_price")
        self.assertEqual(o["list_priced"],
                         "warehouse_billing,usd_per_tib_scanned,min_bytes_per_query,usd_per_gb_month")
        # Lake prices have no public list: unset stays unknown.
        self.assertIsNone(o.get("lake_usd_per_compute_hour"))
        self.assertIsNone(o.get("lake_usd_per_gb_month"))
        opt, _ = sim.score([row("q", ["category"], ["total_sales"], 900)], [], {**LATENCY, **o}, "baseline")
        self.assertEqual(opt["price_basis"], "list_price")

    def test_a_price_the_set_gives_wins(self):
        o = self.objective({"usd_per_tib_scanned": 5.0, "usd_per_gb_month": 0.01})
        self.assertEqual((o["usd_per_tib_scanned"], o["usd_per_gb_month"]), (5.0, 0.01))
        self.assertEqual(o["list_priced"], "min_bytes_per_query")
        full = self.objective({"usd_per_tib_scanned": 5.0, "usd_per_gb_month": 0.01,
                               "min_bytes_per_query": 0.0})
        self.assertEqual((full["price_basis"], full["list_priced"], full["min_bytes_per_query"]),
                         ("price_card", None, 0.0))

    def test_an_unknown_connection_type_reports_bytes_and_no_dollars(self):
        o = self.objective({}, types={None})
        opt, _ = sim.score([{**row("q", ["category"], ["total_sales"], 900), "query_cost_bytes": 5 * 10**9}], [],
                           {**LATENCY, **o}, "baseline")
        self.assertIsNone(opt["usd_per_day"])
        self.assertGreater(opt["live_bytes_per_day"], 0)

    def test_a_duckdb_model_is_not_priced_at_bigquerys_list(self):
        repo = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, repo, True)
        (repo / "m.malloy").write_text("source: obs is duckdb.table('data/obs.parquet') extend {\n"
                                       "  measure: n is count()\n}\n")
        o = self.objective({"repo": str(repo)}, types=None)
        self.assertEqual(o["not_priced"], "not priced (DuckDB: no list price)")
        self.assertIsNone(o["price_basis"])
        self.assertIsNone(o.get("usd_per_tib_scanned"))
        self.assertIsNone(o.get("warehouse_billing"))
        opt, _ = sim.score([row("q", ["category"], ["total_sales"], 900)], [], {**LATENCY, **o}, "baseline")
        self.assertIsNone(opt["usd_per_day"])
        self.assertIsNone(opt["warehouse_usd_per_day"])
        self.assertEqual(opt["cost_method"], "not priced (DuckDB: no list price)")
        # A BigQuery connection the server's config names is still list-priced.
        (repo / "m.malloy").write_text("source: obs is bq.table('p.d.obs')\n")
        (repo / "publisher.config.json").write_text(json.dumps(
            {"environments": [{"name": "e", "connections": [{"name": "bq", "type": "bigquery"}]}]}))
        self.assertEqual(self.objective({"repo": str(repo)}, types=None)["price_basis"], "list_price")

    def test_a_warehouse_billed_by_time_gets_no_bigquery_prices(self):
        o = self.objective({"usd_per_compute_hour": 3.0})
        self.assertEqual(o["price_basis"], "price_card")
        self.assertIsNone(o.get("usd_per_tib_scanned"))
        self.assertIsNone(o.get("usd_per_gb_month"))


class UnknownBuildTime(unittest.TestCase):
    """A source with no timed query builds in an unknown time, never 0 ms."""

    def test_a_source_with_no_timed_query_has_an_unknown_build_time(self):
        q = row("by_user", ["users.country"], ["total_sales"], 3000)
        obj = {**LATENCY, "join_aliases": {"order_items": {"users": "people"}}}
        items, people = copy_of("order_items", 1000), copy_of("people", 1000)
        opt, _ = sim.score([q], [items, people], obj, "x")
        self.assertEqual([b["ms"] for b in opt["builds"]], [3000.0, None])
        self.assertEqual(opt["build_untimed"], ["people"])
        self.assertIsNone(opt["build_ms"])
        self.assertIsNone(opt["build_ms_per_day"])
        self.assertIsNone(opt["warehouse_ms_per_day"])
        # Unknown neither passes nor fails the build budget...
        self.assertTrue(opt["feasible"], opt["why_not"])
        # ...but a known part over it still refuses the option, as a floor.
        tight = {**obj, "max_build_ms_per_day": 1000.0}
        opt, _ = sim.score([q], [items, people], tight, "x")
        self.assertIn("its builds take at least 3 s of warehouse time a day", opt["why_not"])

    def test_an_unknown_build_time_prices_lake_compute_unknown(self):
        self.assertEqual(sim.costmodel.lake_usd({"lake_usd_per_compute_hour": 1.0}, 0, None, 0),
                         (None, 0.0))


class RouterOrderTest(unittest.TestCase):
    def test_rollups_fewest_grain_fields_first_then_the_copy(self):
        copy = {"kind": "materialized", "source": "checklists"}
        wide = {"kind": "rollup", "source": "checklists", "grain": ["a", "b", "c"]}
        narrow = {"kind": "rollup", "source": "checklists", "grain": ["a"]}
        answer = {"kind": "answer", "source": "checklists", "name": "q1"}
        self.assertEqual(sorted([copy, wide, narrow, answer], key=sim.router_order),
                         [answer, narrow, wide, copy])

    def test_a_copy_listed_first_does_not_take_a_rollups_query(self):
        # FeederWatch's dry run listed the checklists copy ahead of its rollup,
        # and every checklist query was scored on the copy; the server routes
        # them to the rollup.
        copy = {"kind": "materialized", "source": "order_items", "tier": "estimate", "name": "c"}
        rollup = {"kind": "rollup", "source": "order_items", "grain": ["category"],
                  "measures": ["total_sales"], "tier": "estimate", "name": "r"}
        _, preds = sim.score(ROWS, [copy, rollup], OBJ, "x")
        by = {p["qid"]: p["table"] for p in preds}
        self.assertEqual(by["by_category"], "r")
        self.assertEqual(by["by_brand"], "c")


SLOWOBJ = {**OBJ, "objective": "latency", "max_staleness_hours": 24.0, "max_build_ms_per_day": 3_600_000.0,
           "slow_query_ms": 1000.0, "latency_band": 0.2, "usd_per_compute_hour": None}


def distinct(qid, grouped, ms, count=1, query=None, source="observations", n_rows=10):
    """A slow distinct count no coarse rollup holds: its grain needs SUB_ID."""
    return {**row(qid, grouped, ["checklist_count"], ms, count, source=source),
            "needs_grain": sorted({*grouped, "SUB_ID"}), "n_rows": n_rows,
            "query": query or f"run: {source} -> {{ group_by: {', '.join(grouped)}; aggregate: checklist_count }}"}


class StoredResults(unittest.TestCase):
    """An exact stored result for each slow live query no rollup or copy
    serves, proposed by default: `#(materialize)` on the view it calls, else
    the query as a named query with `#(materialize)`."""

    MODEL = ('source: observations is duckdb.table("o.parquet") extend {\n'
             '  measure: checklist_count is count(SUB_ID)\n'
             '  view: by_season is {\n'
             '    group_by: season\n'
             '    aggregate: checklist_count\n'
             '  }\n'
             '  view: profile is {\n'
             '    group_by: state\n'
             '    nest: by_decade is { group_by: decade; aggregate: checklist_count }\n'
             '  }\n'
             '}\n'
             '#(access_filter) "state = $STATE"\n'
             'source: private_obs is duckdb.table("p.parquet") extend {\n'
             '  view: by_season is { group_by: season; aggregate: n is count() }\n'
             '}\n'
             'source: obs_view is private_obs extend {}\n')

    def setUp(self):
        self.repo = pathlib.Path(tempfile.mkdtemp())
        (self.repo / "m.malloy").write_text(self.MODEL)
        self.obj = {**SLOWOBJ, "model_definitions": sim.model_definitions(self.repo),
                    "gated_sources": sim.gated_sources(self.repo), "target_model": "m.malloy"}

    def tearDown(self):
        shutil.rmtree(self.repo, ignore_errors=True)

    def test_a_view_called_as_written_is_stored_with_materialize_on_the_view(self):
        rows = [distinct("a", ["season"], 3000, 5, query="run: observations -> by_season"),
                distinct("b", ["season"], 2800, 2, query="run: observations -> by_season")]
        [t] = sim.stored_results(rows, [], self.obj)
        self.assertEqual((t["form"], t["kind"], t["answers"], t["annotation"], t["file"], t["line"]),
                         ("view", "answer", ["a", "b"], "#(materialize)", "m.malloy", 3))
        # An annotation on a view the model already has is the edit itself,
        # not a change of the model's shape for a person (run 1).
        self.assertEqual((t["build_ms"], t["rows"], t["tier"], t["model_change"]), (3000, 10, "annotation", False))
        self.assertIn("on the line above `view: by_season is` in m.malloy:3", t["change"])
        opt, preds = sim.score(rows, [t], self.obj, "x")
        self.assertEqual([p["predicted_ms"] for p in preds], [10.0, 10.0])
        self.assertFalse(opt["changes_shape"])

    def test_a_call_with_backticks_is_the_same_call(self):
        self.assertEqual([t["annotation"] for t in sim.stored_results(
            [distinct("a", ["season"], 3000, 5, query="run: `observations` -> `by_season` ")], [], self.obj)],
            ["#(materialize)"])
        (self.repo / "m.malloy").write_text(re.sub(r"\b(observations|by_season) is", r"`\1` is", self.MODEL)
                                            .replace("view: `by", "#(materialize)\n  view: `by"))
        self.assertIn("observations.by_season", sim.model_definitions(self.repo)["views"])
        self.assertIn("view:observations.by_season", sim.declared_tables(self.repo)["results"])

    def test_a_result_that_groups_by_nothing_is_never_stored(self):
        for body, one_row in (("s -> { aggregate: n is count() }", True),
                              ("s -> { group_by: g; aggregate: n } -> { aggregate: m is n.max() }", True),
                              ("s extend { dimension: g is x } -> { aggregate: n\n where: g = '}' }", True),
                              ("s -> { aggregate: n is count(); where: status = 'group_by:' }", True),
                              ("s -> { group_by: g; aggregate: n }", False), ("s -> { select: g }", False),
                              ("s -> by_g", False), ("s -> by_g + { aggregate: n }", False)):
            self.assertEqual(sim.groups_by_nothing(body), one_row, body)
        (self.repo / "m.malloy").write_text(self.MODEL + "query: totals is observations -> { aggregate: n is count() }\n")
        defs = sim.model_definitions(self.repo)
        self.assertEqual(sim.stored_results([distinct("a", [], 3000, 5, query="run: totals")], [],
                                            obj := {**self.obj, "model_definitions": defs}), [])
        self.assertIn("a: it aggregates with no group_by", obj["result_skips"][0])

    def test_an_ad_hoc_query_is_not_stored_by_default(self):
        # The answer form serves only the new `run: stored_x`; a confirm
        # replay sends the query as written and never reads it.
        q = "run: observations -> { group_by: season; aggregate: checklist_count }"
        self.assertEqual(sim.stored_results([distinct("dash-season", ["season"], 3800, 40, query=q)],
                                            [], self.obj), [])
        self.assertIn("dash-season: an ad hoc query", "\n".join(self.obj["result_skips"]))

    def test_rewrite_callers_proposes_a_named_query_for_a_slow_ad_hoc_query(self):
        q = "run: observations -> { group_by: season; aggregate: checklist_count }"
        got = sim.stored_results([distinct("dash-season", ["season"], 3800, 40, query=q)], [], self.obj,
                                 ad_hoc=True)
        self.assertEqual([(t["form"], t["answers"]) for t in got], [("answer", ["dash-season"])])

    def test_an_ad_hoc_query_becomes_a_named_query_with_materialize(self):
        q = "run: observations -> { group_by: season; aggregate: checklist_count }"
        [t] = sim.stored_results([distinct("dash-season", ["season"], 3800, 40, query=q)], [], self.obj, ad_hoc=True)
        self.assertEqual(t["form"], "answer")
        self.assertEqual(t["annotation"], "#(materialize)\nquery: stored_dash_season is observations -> "
                                          "{ group_by: season; aggregate: checklist_count }")
        self.assertIn("rewrite the caller of dash-season to `run: stored_dash_season`", t["change"])
        self.assertNotIn("export list", t["change"])

    def test_a_target_with_an_export_list_is_told_to_export_the_new_query(self):
        # FeederWatch: index.malloy ends `export { observations, ... }`, and the
        # three proposed queries built nothing ("materializes nothing it can
        # name here") until they were added to it.
        q = "run: observations -> { group_by: season; aggregate: checklist_count }"
        [t] = sim.stored_results([distinct("dash-season", ["season"], 3800, 40, query=q)], [],
                                 {**self.obj, "target_exports": True}, ad_hoc=True)
        self.assertIn("above its `export { }` line", t["change"])
        self.assertIn("add stored_dash_season to that list", t["change"])

    def test_a_stored_result_over_an_inherited_where_is_predicted_refused(self):
        # FeederWatch: a stored `observations -> {...}` was refused 403
        # INHERITED_FILTER_UNVERIFIED, like the rollup, until index.malloy
        # imported observations_base.malloy.
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, True)
        (d / "observations_base.malloy").write_text(
            "source: observations_base is duckdb.table('o.parquet') extend {\n  where: VALID = 1\n}\n")
        (d / "feederwatch.malloy").write_text(
            'import "observations_base.malloy"\n'
            "source: observations is observations_base extend {\n  dimension: y is 1\n}\n")
        (d / "index.malloy").write_text('import "feederwatch.malloy"\n')
        obj = {"source_filters": sim.source_filters(d), "extends": sim.model_extends(d),
               "target_model": "index.malloy",
               "target_imports": sorted(sim.model_imports(d, "index.malloy"))}
        t = {"kind": "answer", "source": "observations", "name": "stored result of dash-season"}
        sim.predicted_refusals([t], obj)
        (p,) = t["predicted_refusals"]
        self.assertEqual(p["fix"], 'import "observations_base.malloy"')
        self.assertIn("a stored result on observations", p["why"])

    def test_a_nested_result_a_given_and_a_gated_source_are_never_proposed(self):
        rows = [distinct("nests", ["state"], 3000, query="run: observations -> profile"),
                distinct("adhoc-nest", ["state"], 3000,
                         query="run: observations -> { group_by: state; nest: x is { group_by: season } }"),
                {**distinct("given", ["season"], 3000), "givens": {"STATE": "NY"}},
                distinct("gated", ["season"], 3000, source="private_obs",
                         query="run: private_obs -> by_season"),
                distinct("extends-gated", ["season"], 3000, source="obs_view")]
        self.assertEqual(sim.stored_results(rows, [], self.obj, ad_hoc=True), [])
        said = "\n".join(self.obj["result_skips"])
        self.assertIn("nests: its result nests (nested_result)", said)
        self.assertIn("adhoc-nest: its result nests", said)
        self.assertIn("given: it reads a given", said)
        self.assertIn("gated: private_obs has a row-level gate (#(access_filter))", said)
        self.assertIn("extends-gated: obs_view has it derives from private_obs", said)

    def test_only_slow_queries_no_fast_rollup_or_copy_serves_and_it_can_be_turned_off(self):
        fast = distinct("fast", ["season"], 400)
        served = {**row("served", ["season"], ["total"], 3000, source="observations"), "n_rows": 3}
        roll = {"kind": "rollup", "source": "observations", "grain": ["season"], "measures": ["total"],
                "rows": 50}
        slow = distinct("slow", ["season"], 3000)
        got = sim.stored_results([fast, served, slow], [roll], self.obj, ad_hoc=True)
        self.assertEqual([t["answers"] for t in got], [["slow"]])
        self.assertIn("served: rollup of observations by season serves it in about 10 ms",
                      self.obj["result_skips"])
        self.assertEqual(sim.stored_results([slow], [], {**self.obj, "stored_results": False}, ad_hoc=True), [])

    def test_several_stored_results_on_one_source_are_separate_options(self):
        rows = [distinct("a", ["season"], 3000), distinct("b", ["decade"], 3000)]
        tables = sim.stored_results(rows, [], self.obj, ad_hoc=True)
        opts, _ = sim.options(rows, tables, self.obj, candidate=False)
        names = [o["option"] for o in opts]
        self.assertIn("answer-stored-result-of-a", names)
        self.assertIn("answer-stored-result-of-b", names)


class Lattice(unittest.TestCase):
    """Rollup grains: each query's own, and unions of pairs and triples of
    mergeable queries' grains, pruned by dominance and a per-source cap."""

    def test_a_field_a_distinct_count_needs_never_widens_a_union(self):
        rows = [row("a", ["season"], ["total"], 900), row("b", ["state"], ["total"], 900),
                distinct("c", ["season"], 900, source="order_items")]
        grains = [t["grain"] for t in sim.proposed_tables(rows) if t["kind"] == "rollup"]
        self.assertIn(["season", "state"], grains)
        # Its own grain is still tried, but SUB_ID is in no union.
        self.assertIn(["SUB_ID", "season"], grains)
        self.assertNotIn(["SUB_ID", "season", "state"], grains)

    def test_unions_are_pairs_and_triples_and_say_where_they_came_from(self):
        rows = [row(q, [g], ["total"], 900) for q, g in (("a", "w"), ("b", "x"), ("c", "y"), ("d", "z"))]
        got = {tuple(t["grain"]): t["lattice"] for t in sim.proposed_tables(rows) if t["kind"] == "rollup"}
        self.assertEqual(got[("w", "x")], "pair")
        self.assertEqual(got[("w", "x", "y")], "triple")
        self.assertNotIn(("w", "x", "y", "z"), got)
        self.assertEqual(got[("w",)], "query")

    def test_a_wider_grain_that_covers_the_same_queries_is_dominated(self):
        # b's grain holds a's and covers only what a's does (c's measure is
        # not held at a grain without region, and b's filter needs status).
        a = {"kind": "rollup", "source": "s", "grain": ["x"], "measures": ["m"]}
        b = {"kind": "rollup", "source": "s", "grain": ["x", "y"], "measures": ["m"]}
        rs = [row("q", ["x"], ["m"], 900, source="s")]
        kept, cut = sim.prune_lattice([a, b], rs)
        self.assertEqual((kept, cut), ([a], []))
        self.assertEqual(a["covers"], ["q"])

    def test_the_cap_keeps_the_rollups_covering_the_most_live_time_and_says_what_it_cut(self):
        rows = [row(f"q{i}", [f"f{i}"], ["total"], 100 * (i + 1)) for i in range(6)]
        obj = {}
        with unittest.mock.patch.object(sim, "LATTICE_CAP", 3):
            tables = sim.proposed_tables(rows, obj)
        rollups = [t for t in tables if t["kind"] == "rollup"]
        self.assertEqual(len(rollups), 3)
        # The triple of the three slowest queries covers the most time.
        self.assertEqual(rollups[0]["grain"], ["f3", "f4", "f5"])
        self.assertGreater(len(obj["lattice_cut"]["order_items"]), 0)


class Surfaces(unittest.TestCase):
    def test_each_surface_has_its_p95_slow_share_and_open_time(self):
        rows = [{**row("d1", ["x"], ["total"], 2000, 40), "surfaces": {"dashboard": 40}},
                {**row("d2", ["y"], ["total"], 600, 40), "surfaces": {"dashboard": 40}},
                {**row("adhoc", ["z"], ["total"], 300, 2), "surfaces": {"adhoc": 2}}]
        t = {"kind": "rollup", "source": "order_items", "grain": ["x"], "measures": ["total"], "rows": 9}
        targets = sim.domains.settings(lambda k: None)
        serial = {**SLOWOBJ, "targets": {**targets, "warehouse_serial": True}}
        opt, _ = sim.score(rows, [t], serial, "x")
        dash = next(x for x in opt["surfaces"] if x["surface"] == "dashboard")
        self.assertEqual((dash["queries"], dash["runs"], dash["slow_share_before"], dash["slow_share_after"]),
                         (2, 80, 0.5, 0.0))
        self.assertEqual((dash["p95_before_ms"], dash["p95_after_ms"]), (2000, 600))
        # On DuckDB the tiles run one after another: the open time is the sum.
        self.assertEqual((dash["open_before_ms"], dash["open_after_ms"]), (2600, 610))
        parallel, _ = sim.score(rows, [t], {**SLOWOBJ, "targets": targets}, "x")
        self.assertEqual(next(x for x in parallel["surfaces"] if x["surface"] == "dashboard")["open_before_ms"],
                         2000)

    def test_a_surface_run_less_than_once_a_day_keeps_its_runs(self):
        # workload_from_logs writes runs a day: 0.4286 is three runs a week.
        rows = [{**row("d1", ["x"], ["total"], 5000, 0.4286), "surface": "dashboard"},
                {**row("d2", ["y"], ["total"], 6000, 0.5), "surface": "dashboard"}]
        opt, _ = sim.score(rows, [], SLOWOBJ, "x")
        [dash] = opt["surfaces"]
        self.assertEqual((dash["runs"], dash["p95_before_ms"], dash["slow_share_before"]), (0.9286, 6000, 1.0))

    def test_a_duckdb_model_serializes_and_a_warehouse_does_not(self):
        self.assertTrue(sim.serial_dialects({"duckdb"}))
        self.assertFalse(sim.serial_dialects({"duckdb", "bigquery"}))
        self.assertFalse(sim.serial_dialects({None}))
        self.assertFalse(sim.serial_dialects(None))


class MinimumGain(unittest.TestCase):
    """A table in the fastest set must earn its place: not a rollup that
    saves 64 ms a run over a copy that already serves its queries."""

    def test_a_rollup_that_saves_little_over_a_table_already_chosen_is_not_added(self):
        # A copy serves both queries in about 104 ms; the rollup saves 64 ms
        # on 40 runs, 2.6 s a day, under the 10 s floor, and moves no run
        # under slow_query_ms.
        rows = [row("slow", ["x"], ["total"], 5000, 40, source="s"),
                row("other", ["y"], ["total"], 5000, 40, source="s")]
        copy_ = {**copy_of("s", 4_000_000), "name": "copy of s"}
        roll = {"kind": "rollup", "source": "s", "grain": ["x"], "measures": ["total"], "rows": 50}
        obj = {**SLOWOBJ, "table_read_ms": 40.0, "stored_scan_rows_per_second": 64e6}
        got, how = sim.choose(rows, [copy_, roll], obj)
        self.assertEqual([t["kind"] for t in got], ["materialized"], how)
        # With the floor lowered, it earns its place again.
        got, _ = sim.choose(rows, [copy_, roll], {**obj, "min_table_saved_ms_per_day": 1000})
        self.assertEqual(sorted(t["kind"] for t in got), ["materialized", "rollup"])

    def test_no_fastest_set_is_never_read_as_no_option_that_helps(self):
        # The copy is feasible and makes the one slow query faster, and saves too little a day to earn its place.
        rows = [row("slow", ["x"], ["total"], 3000, 3, source="s")]
        obj = {**SLOWOBJ, "latency_band": 0.1, "stored_scan_rows_per_second": 64e6}
        opts, preds = sim.options(rows, [{**copy_of("s", 160_000_000), "name": "copy of s"}], obj, False)
        by = {o["option"]: o for o in opts}
        self.assertFalse(by["fastest"]["feasible"])
        helps = next(p for p in preds if p["option"] == "materialized-s-all")
        self.assertTrue(by["materialized-s-all"]["feasible"])
        self.assertLess(helps["predicted_ms"], 0.9 * helps["before_ms"])

    def test_a_query_over_the_limit_names_the_table_left_out_that_answers_it(self):
        rows = [row("slow", ["x"], ["total"], 3000, 3, source="s")]
        _, why = sim.choose(rows, [{**copy_of("s", 160_000_000), "name": "copy of s"}], {**SLOWOBJ, "max_query_ms": 500.0})
        self.assertIn("a table left out of the search does: copy of s: large and unmeasured", why)
        self.assertNotIn("not a table", why)

    def test_an_option_with_an_unknown_time_beside_no_gain_is_not_zero_faster(self):
        rows = [row("a", ["x"], ["total"], 11, 3), row("b", ["y"], ["total"], 3000, 3, source="s")]
        tables = [{"kind": "rollup", "source": "order_items", "grain": ["x"], "measures": ["total"], "rows": 5},
                  copy_of("s", 160_000_000)]
        o, _ = sim.score(rows, tables, SLOWOBJ, "all")
        self.assertEqual((o["covered"], o["cannot_tell"]["queries"], o["faster_queries"]), (2, 1, None))

    def test_a_table_earns_by_time_a_day_by_runs_under_the_slow_line_or_by_the_objective(self):
        base = {"feasible": True, "slow_runs_after": 0, "objective_after": 100.0, "saved_ms_per_day": 0.0}
        self.assertFalse(sim.earns({**base, "saved_ms_per_day": 9000.0}, base, SLOWOBJ))
        self.assertTrue(sim.earns({**base, "saved_ms_per_day": 10000.0}, base, SLOWOBJ))
        self.assertTrue(sim.earns(base, {**base, "slow_runs_after": 1}, SLOWOBJ))
        # The objective worse by more than the band (latency_band 0.2) without it.
        self.assertTrue(sim.earns(base, {**base, "objective_after": 121.0}, SLOWOBJ))
        self.assertFalse(sim.earns(base, {**base, "objective_after": 119.0}, SLOWOBJ))
        # Another table needs it.
        self.assertTrue(sim.earns(base, {**base, "feasible": False}, SLOWOBJ))

    def test_widening_the_keep_rule_s_band_for_noise_does_not_change_which_tables_earn(self):
        # Run 1: latency_band 0.99, set for noise, took `fastest` from 6 tables to 3.
        # The table's own gain bar is min_table_gain, whose default is its own.
        base = {"feasible": True, "slow_runs_after": 0, "objective_after": 100.0, "saved_ms_per_day": 0.0}
        wide = {**SLOWOBJ, "latency_band": 0.99}
        self.assertTrue(sim.earns(base, {**base, "objective_after": 121.0}, wide))
        self.assertEqual(sim.gain_band(wide), 0.2)
        self.assertEqual(sim.gain_band({**wide, "min_table_gain": 0.5}), 0.5)


class Pareto(unittest.TestCase):
    def test_the_fastest_search_keeps_the_sets_no_other_beats_on_all_three(self):
        rows = [row("a", ["x"], ["total"], 3000, 10), row("b", ["y"], ["total"], 2000, 10)]
        ta = {"kind": "rollup", "source": "order_items", "grain": ["x"], "measures": ["total"], "rows": 5}
        tb = {"kind": "rollup", "source": "order_items", "grain": ["y"], "measures": ["total"], "rows": 5}
        tab = {"kind": "rollup", "source": "order_items", "grain": ["x", "y"], "measures": ["total"],
               "rows": 25, "build_ms": 99_000.0}
        opts, _ = sim.options(rows, [ta, tb, tab], SLOWOBJ, candidate=False)
        front = next(o for o in opts if o["option"] == "fastest")["pareto"]
        sets = [sorted(p["tables"]) for p in front]
        self.assertIn([], sets)
        self.assertIn(["rollup of order_items by x"], sets)
        self.assertIn(["rollup of order_items by x", "rollup of order_items by y"], sets)
        # Each point beats every other on at least one of the three.
        for p in front:
            for q in front:
                if p is not q:
                    self.assertFalse(q["table_count"] <= p["table_count"]
                                     and q["build_ms_per_day"] <= p["build_ms_per_day"]
                                     and (q["slow_share_after"], q["p95_after_ms"], q["p50_after_ms"],
                                          q["mean_after_ms"]) <= (p["slow_share_after"], p["p95_after_ms"],
                                                                  p["p50_after_ms"], p["mean_after_ms"]))

    def test_the_front_is_kept_when_the_fastest_set_is_also_the_cheapest(self):
        # Under targets the cheapest is listed first, and a fastest search
        # that picks the same tables becomes one of its other names.
        rows = [row("a", ["x"], ["total"], 3000, 10)]
        ta = {"kind": "rollup", "source": "order_items", "grain": ["x"], "measures": ["total"], "rows": 5}

        def choose(rows_, tables, o, goal, archive=None, pool=None):
            if archive is not None:
                archive.update(pareto=[{"tables": ["rollup of order_items by x"]}], sets_scored=4)
            return [ta], "picked"
        obj = {**SLOWOBJ, "objective": "targets", "targets": sim.domains.settings(lambda k: None)}
        with unittest.mock.patch.object(sim, "choose", choose):
            opts, _ = sim.options(rows, [ta], obj, candidate=False)
        [lead] = [o for o in opts if o["option"] == "cheapest"]
        self.assertIn("fastest", lead["also"])
        self.assertEqual((lead["pareto"], lead["sets_scored"]), ([{"tables": ["rollup of order_items by x"]}], 4))


class ManagedStorage(unittest.TestCase):
    def test_one_line_keeps_a_view_a_named_query_or_a_source_written_as_a_query_and_nothing_else(self):
        """What takes `#(extract)` as it is written is offered. Everything else is left out with its reason."""
        model = ("source: items is db.table('p.d.items') extend {\n  join_one: makers is db.table('p.d.makers') on maker_id = makers.id\n"
                 "  measure: n is count()\n  view: by_day is { group_by: day; aggregate: n }\n  view: one_row is { aggregate: n }\n}\n"
                 "source: lines is db.table('p.d.items') -> { select: id, day } extend {\n  measure: n is count()\n}\n"
                 "query: daily is items -> { group_by: day; aggregate: n }\n")
        with tempfile.TemporaryDirectory() as tmp:
            repo = pathlib.Path(tmp)
            (repo / "m.malloy").write_text(model)
            obj: dict = {}
            sim.read_model(obj, repo, repo, "m.malloy")
            rows = [{"qid": q, "query": text, "median_ms": 900, "n_rows": 3, "served_by": {"kind": "live"},
                     "shape": {"sourceName": source, "groupedBy": ["day"], "measures": ["n"]}}
                    for q, text, source in (("q1", "run: items -> by_day", "items"), ("q2", "run: items -> one_row", "items"), ("q3", "run: daily", "items"),
                                            ("q4", "run: items -> { group_by: day; aggregate: n }", "items"), ("q5", "run: lines -> { group_by: day; aggregate: n }", "lines"))]
            tables = sim.managed_tables(rows, obj, repo)
        self.assertEqual(sorted((t["kind"], t["form"], t["source"], t.get("view")) for t in tables),
                         [("answer", "query", "items", "daily"), ("answer", "view", "items", "by_day"), ("answer", "view", "items", "one_row"),
                          ("extract", "source", "lines", None)])
        self.assertTrue(all(sim.table_location(t, obj) == sim.LAKE and not t["model_change"] for t in tables))
        left = "\n".join(obj["result_skips"])
        self.assertIn("q4, q5: an ad hoc query", left)
        self.assertIn("a copy of items: items is written on a table", left)

    def test_what_a_query_adds_to_a_call_decides_whether_its_copy_surely_answers(self):
        """The server compiles a `limit:` and a later stage over the copy. Anything else it may refuse, and a `limit:` over the view's own may give fewer rows."""
        own = {"by_season": "{ group_by: season; aggregate: n }", "top": "{ group_by: season; aggregate: n; limit: 10 }", "again": "by_season"}
        limits = {v: sim.limits_rows(f" {body}\n") for v, body in own.items()}
        self.assertEqual(limits, {"by_season": False, "top": True, "again": True})
        self.assertEqual([sim.limits_rows(b) for b in (" items -> { group_by: a }", " items -> top", " items -> { group_by: a } + top", " items -> { nest: k is { group_by: b } } -> { select: a }")],
                         [False, True, True, False])
        for view, added, sure in (("by_season", "", True), ("by_season", "+ { limit: 1 }", True), ("by_season", "-> { select: season; limit: 3 }", True),
                                  ("by_season", "+ { limit: 5; } -> { group_by: a is { x } } -> { select: a }", True), ("top", "", True), ("top", "-> { select: season }", True),
                                  ("top", "+ { limit: 20 }", False), ("again", "+ { limit: 1 }", False), ("by_season", "+ { where: n > 1 }", False),
                                  ("by_season", "+ { limit: 1; where: n > 1 }", False), ("by_season", "+ { limit: 1 } + { where: n > 1 }", False),
                                  ("by_season", "-> { timezone: 'America/Lima'; select: season }", False), ("by_season", "-> other", False)):
            row = {"qid": "q", "query": f"run: birds -> {view} {added}", "modelPath": "m.malloy", "shape": {"sourceName": "birds"}}
            got = sim.copy_calls([row], {"view": view, "source": "birds", "file": "m.malloy", "form": "view", "limits": limits[view]}, {"birds"}, {})
            self.assertEqual((got[0], not got[1]), ({}, sure), (view, added, got))

    def test_a_copy_is_offered_as_safe_only_for_calls_the_rule_knows(self):
        """A view or named query kept in managed storage is never run live. Only a call, on its own source, on a file
        that holds the whole declaring file, is taken to be answered (copy_calls). One with a query known to be refused is
        left out with the reason, and so is one the model names again. Any other query that names it is in `unsure`."""
        views = "".join(f"  view: {v} is {{ group_by: day; aggregate: n }}\n" for v in ("by_day", "top", "by_cat", "wide", "deep"))
        with tempfile.TemporaryDirectory() as tmp:
            repo = pathlib.Path(tmp)
            (repo / "base.malloy").write_text(f"source: items is db.table('p.d.items') extend {{\n  measure: n is count()\n{views}}}\n"
                                              "source: more is items extend {\n  view: tile is by_cat + { limit: 3 }\n}\n"
                                              "query: daily is items -> { group_by: day; aggregate: n }\n")
            (repo / "named.malloy").write_text('import { items, daily } from "base.malloy"\n')
            (repo / "whole.malloy").write_text('import "base.malloy"\n')
            (repo / "renamed.malloy").write_text('import { it is items, d is daily } from "base.malloy"\n')
            obj: dict = {}
            sim.read_model(obj, repo, repo, "base.malloy")
            rows = [{"qid": q, "query": text, "modelPath": path, "median_ms": 900, "n_rows": 3, "served_by": {"kind": "live"},
                     "shape": {"sourceName": source, "groupedBy": ["day"], "measures": ["n"]}}
                    for q, text, path, source in (
                        ("q1", "run: items -> by_day", "base.malloy", "items"), ("q2", "run: `items` -> `by_day`", "whole.malloy", "items"),
                        ("q3", "run: items -> by_day + { limit: 3 }", "base.malloy", "items"), ("q4", "run: items -> by_day -> { select: day }", "base.malloy", "items"),
                        ("q5", "run: it -> by_day", "renamed.malloy", "items"), ("q6", "run: items extend { } -> by_day", "base.malloy", None),
                        ("q7", "run: items -> top", "named.malloy", "items"), ("q8", "run: items -> by_cat", "base.malloy", "items"),
                        ("q9", "run: items -> wide", "base.malloy", "items"), ("q10", "run: items -> { nest: wide }", "base.malloy", "items"),
                        ("q11", "run: items -> deep", "base.malloy", "items"), ("q12", "run: more -> deep", "base.malloy", "more"),
                        ("q13", "run: daily", "base.malloy", "items"), ("q14", "run: daily", "named.malloy", "items"),
                        ("q15", "run: daily + { where: day = 1 }", "base.malloy", "items"), ("q16", "run: d", "renamed.malloy", "items"))]
            tables, too = sim.managed_tables(rows, obj, repo), {**obj}
            fewer = sim.managed_tables(rows, too, repo, [{"qid": "q17", "query": "run: items -> { nest: by_day }", "modelPath": "base.malloy"}])
        self.assertEqual([t["view"] for t in fewer], ["daily"])        # a query that could not be timed counts too
        self.assertIn("items.by_day: q17 would fail under a copy of it: it nests the view", "\n".join(too["result_skips"]))
        self.assertEqual([(t["view"], t["answers"], sorted(t["unsure"])) for t in tables],
                         [("by_day", ["q1", "q2"], ["q5", "q6"]), ("daily", ["q13", "q14"], ["q15"])])       # q3 adds a limit and q4 a later stage
        left = "\n".join(obj["result_skips"])
        for said in ('items.top: q7 would fail under a copy of it: it runs on named.malloy, which takes only some names from base.malloy (`import { items, daily } from`)',
                     'With `import "base.malloy"` there', "items.by_cat: the model names it again at base.malloy:10", "cannot be told from the text",
                     "items.wide: q10 would fail under a copy of it: it nests the view",
                     "items.deep: q12 would fail under a copy of it: it calls the view through more, which extends items"):
            self.assertIn(said, left)


if __name__ == "__main__":
    unittest.main()
