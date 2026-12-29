#!/usr/bin/env python3
"""The cost block and the limits (cost_report.py, simulate.score), against a recorded run on public data.

FEEDERWATCH is a real replay of the Project FeederWatch reports' queries on BigQuery: for each query its runs a day,
its median ms, the bytes it was billed for, and which of two hand-written tables would answer it."""
import json
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import cost_report  # noqa: E402
import costmodel  # noqa: E402
import simulate as sim  # noqa: E402

FEEDERWATCH = [
    (0.2903, 1117, 838052138, 'checklists'), (0.2581, 566, 6122541, None), (0.2581, 508, 4987669, None),
    (0.2581, 933, 4987669, None), (0.2258, 391, 361058976, 'checklists'), (0.1935, 1885, 1432663700,
    'checklists'), (0.1935, 1144, 8013269, None), (0.1935, 1743, 1289790098, 'checklists'), (0.1935, 931,
    1565530047, None), (0.1613, 344, 0, None), (0.129, 580, 1400969338, None), (0.129, 802, 2389280029, None),
    (0.129, 586, 2291884500, 'checklists'), (0.129, 782, 1968641484, None), (0.129, 6155, 3784473319, None),
    (0.129, 677, 1967048896, 'checklists'), (0.129, 1580, 2788813006, 'checklists'), (0.129, 2218, 2088727531,
    'site_seasons'), (0.129, 681, 1233435481, 'checklists'), (0.129, 879, 1289790098, 'checklists'), (0.129,
    1684, 1597970873, None), (0.129, 460, 677258798, 'checklists'), (0.129, 556, 1092110602, 'checklists'),
    (0.129, 1672, 2381296666, 'checklists'), (0.129, 1144, 1596593714, None), (0.129, 1010, 1652441662, None),
    (0.129, 2441, 1713837972, 'checklists'), (0.129, 1239, 2012239442, 'checklists'), (0.129, 378, 0, None),
    (0.129, 1531, 1711951812, 'checklists'), (0.129, 500, 1173855912, 'checklists'), (0.129, 651, 1516903524,
    None), (0.129, 477, 1154251960, 'checklists'), (0.129, 2681, 2088727531, 'site_seasons'), (0.129, 553,
    1092110602, 'checklists'), (0.129, 483, 1092110602, 'checklists'), (0.129, 3983, 2075069771, 'checklists'),
    (0.129, 1171, 1598019033, None), (0.129, 1638, 2428105022, None), (0.129, 585, 2653274868, 'checklists'),
    (0.129, 680, 1596720985, 'checklists'), (0.129, 665, 1930494132, 'checklists'), (0.129, 556, 1930494132,
    'checklists'), (0.129, 1843, 2283282218, 'checklists'), (0.129, 787, 2744304844, None)]

BIGQUERY = {"objective": "latency", "max_staleness_hours": 24.0, "max_build_ms_per_day": None, "table_read_ms": 100.0,
            "table_storage": "warehouse", "warehouse_billing": "bytes", "usd_per_tib_scanned": 6.25,
            "min_bytes_per_query": 10 * 2 ** 20, "usd_per_gb_month": 0.02, "price_basis": "list_price"}
GB = 1e9


def replay(logged=True, **over):
    return [{"qid": f"q{i}", "source": "observations", "median_ms": ms, "count": n, "query_cost_bytes": b,
             "served_by": {"kind": "live"}, "logged": {"runs": n * 31, "days": 31} if logged else None,
             "shape": {"sourceName": "observations", "groupedBy": [], "filteredBy": [], "measures": []}, **over}
            for i, (n, ms, b, _) in enumerate(FEEDERWATCH)]


def tables(**checklists):
    """checklists: 4,072,905 rows of 12 columns, its build between the largest query it replaces (2.79 GB) and the
    largest on its source (3.78 GB). site_seasons: 349,226 rows of 5, its build measured at 2.09 GB."""
    def one(name, rows, columns, **more):
        return {"kind": "answer", "source": name, "name": name, "rows": rows, "tier": "hand", "measures": [],
                "grain": [f"c{i}" for i in range(columns)],
                "answers": [f"q{i}" for i, r in enumerate(FEEDERWATCH) if r[3] == name], **more}
    return [one("checklists", 4_072_905, 12,
                **{"build_bytes": 2_788_813_006, "build_bytes_high": 3_784_473_319, **checklists}),
            one("site_seasons", 349_226, 5, build_bytes=2_088_727_531)]


def simulated(rows, ts, obj):
    opts, preds = sim.options(rows, ts, obj, candidate=False)
    return {"options": opts, "predictions": preds, "objective": obj, "assumptions": [], "unmergeable": [],
            "label": "x", "tier": "hand", "from": "r", "packageErrors": [],
            "closest_to_limits": (cost_report.closest(opts, obj) or {}).get("option")}


def text(s):
    return "\n".join(cost_report.limit_lines(s) + cost_report.lines(s))


class RecordedRun(unittest.TestCase):
    def day(self, hours=24.0, **over):
        return sim.score(replay(), tables(), {**BIGQUERY, "max_staleness_hours": hours, **over}, "x")[0]

    def test_today(self):
        base = sim.score(replay(), [], BIGQUERY, "baseline")[0]
        self.assertAlmostEqual(base["warehouse_bytes_per_day_low"] / GB, 9.29, 2)
        self.assertEqual(base["warehouse_bytes_per_day_low"], base["warehouse_bytes_per_day_high"])
        self.assertAlmostEqual(base["usd_per_day"], 0.0528, 4)

    def test_two_tables_refreshed_daily_and_weekly(self):
        for hours, low, high, usd in ((24.0, 8.16, 11.94, (0.046, 0.069)), (168.0, 3.98, 6.91, (0.022, 0.040))):
            o = self.day(hours)
            self.assertAlmostEqual(o["warehouse_bytes_per_day_low"] / GB, low, 1)
            self.assertAlmostEqual(o["warehouse_bytes_per_day_high"] / GB, high, 1)
            self.assertGreater(o["usd_per_day_low"], usd[0])
            self.assertLess(o["usd_per_day_high"], usd[1])
        parts = self.day()["cost_parts"]
        self.assertAlmostEqual(parts["live"]["bytes_low"] / GB, 3.24, 2)
        self.assertAlmostEqual(parts["reads"]["bytes_low"] / GB, 0.04, 2)
        self.assertAlmostEqual(parts["reads"]["bytes_high"] / GB, 2.83, 2)
        self.assertAlmostEqual(parts["builds"]["bytes_high"] / GB, 5.87, 2)

    def test_reads_that_pay_for_each_build(self):
        chk, site = self.day()["break_even"]
        self.assertAlmostEqual(chk["break_even_reads_per_refresh_low"], 1.8, 1)
        self.assertAlmostEqual(chk["break_even_reads_per_refresh_high"], 5.1, 1)
        self.assertAlmostEqual(chk["reads_per_refresh"], 3.61, 2)
        self.assertEqual(chk["pays_for_builds"], "about even")
        self.assertAlmostEqual(site["break_even_reads_per_refresh_high"], 1.0, 1)
        self.assertAlmostEqual(site["reads_per_refresh"], 0.258, 3)
        self.assertEqual(site["pays_for_builds"], "no")
        # A refresh rarer than the reads: a week holds 1.8 of them.
        weekly = self.day(168.0)["break_even"][1]
        self.assertAlmostEqual(weekly["reads_per_refresh"], 1.806, 3)
        self.assertEqual(weekly["pays_for_builds"], "yes")

    def test_a_table_that_costs_more_than_it_saves_is_still_the_pick(self):
        s = simulated(replay(), [tables()[1]], BIGQUERY)
        best = next(o for o in s["options"] if o["option"] == "fastest")
        self.assertTrue(best["feasible"])
        self.assertEqual(best["pays_for_builds"], "no")
        self.assertIsNone(best["why_not"])
        said = text(s)
        self.assertIn("With fastest, predicted, refreshed daily: 10.8 GB read a day (17% more)", said)
        self.assertIn("It costs 1.55 to 1.56 GB a day more than it saves", said)
        self.assertIn("site_seasons: a build pays for itself after 1 read; the log shows 0.26 between refreshes, so it "
                      "costs more than it saves. Refreshed every 4 days or less often, it pays", said)
        self.assertIn("Cheapest: the model as it is; not the simulation's pick, whose aim is speed", said)
        self.assertIn("this workload reads 0.25 TiB a month, so the bill may be $0", said)

    def test_what_a_person_reads_of_the_tables_they_wrote(self):
        said = text(simulated(replay(), tables(), BIGQUERY))
        for line in ("Today, measured: the 45 replayed queries, 6.74 runs a day: 9.29 GB read a day. At list price: "
                     "$0.0528 a day, $1.58 a month",
                     "With all, predicted, refreshed daily: 8.16 to 11.9 GB read a day (12% less to 29% more)",
                     "Still answered live: 3.24 GB, from the replay",
                     "checklists: a build pays for itself after 1.8 to 5.1 reads; the log shows 3.6 between "
                     "refreshes, about even",
                     "Refreshed weekly instead: 3.98 to 6.91 GB read a day (26% to 57% less)"):
            self.assertIn(line, said)


class Unknowns(unittest.TestCase):
    def test_runs_someone_typed_say_nothing_of_break_even(self):
        s = simulated(replay(logged=False), tables(), BIGQUERY)
        o = next(o for o in s["options"] if o["option"] == "all")
        self.assertIsNone(o["reads_per_refresh"])
        self.assertIsNone(o["pays_for_builds"])
        self.assertIn("Cannot say how many there are: the workload's runs do not come from a log", text(s))

    def test_a_table_nothing_reads_has_no_break_even(self):
        t = {**tables()[1], "answers": []}
        [b] = sim.score(replay(), [t], BIGQUERY, "x")[0]["break_even"]
        self.assertEqual((b["queries"], b["reads_per_refresh"], b["pays_for_builds"]), (0, None, None))
        self.assertIn("answers no query itself", cost_report.break_even_line(b))

    def test_a_read_no_cheaper_than_the_live_query_never_pays(self):
        rows = replay(query_cost_bytes=5e6)
        [b] = sim.score(rows, [tables()[1]], BIGQUERY, "x")[0]["break_even"]
        self.assertEqual(b["pays_for_builds"], "never")
        self.assertIn("never, on cost alone", cost_report.break_even_line(b))

    def test_bytes_nobody_reported_stay_unknown(self):
        s = simulated(replay(query_cost_bytes=None), tables(build_bytes=None, build_bytes_high=None), BIGQUERY)
        for o in s["options"]:
            self.assertIsNone(o["usd_per_day_low"])
            self.assertIsNone(o["warehouse_bytes_per_day_high"])
        self.assertIn("unknown bytes a day", text(s))
        self.assertNotIn("$0", text(s).split("Not in these numbers")[0])

    def test_a_build_with_no_upper_bound_has_no_most(self):
        t = tables(build_bytes=None, build_bytes_high=None)[0]
        o = sim.score(replay(), [t], BIGQUERY, "x")[0]
        self.assertEqual((o["builds"][0]["bytes_low"], o["builds"][0]["bytes_high"]), (2_788_813_006, None))
        self.assertIsNone(o["usd_per_day_high"])
        self.assertIn("the most is unknown; a dry run (--dry-run-bytes) settles it",
                      cost_report.build_known(o["builds"][0]))
        # The size of what it reads bounds it.
        sized = sim.score(replay(), [t], {**BIGQUERY, "source_bytes": {"observations": 9e9}}, "x")[0]
        self.assertEqual(sized["builds"][0]["bytes_high"], 9e9)
        dry = sim.score(replay(), [{**t, "dry_run_build_bytes": 3e9}], BIGQUERY, "x")[0]["builds"][0]
        self.assertEqual((dry["bytes_low"], dry["bytes_high"]), (3e9, 3e9))

    def test_a_replay_that_read_the_table_replaces_the_range(self):
        q = next(f"q{i}" for i, r in enumerate(FEEDERWATCH) if r[3] == "site_seasons")
        ran = {"qid": q, "min_ms": 90.0, "median_ms": 95.0, "source": "site_seasons",
               "served_by": {"kind": "answer", "tableId": "t1"}}
        t = {**tables()[1], "tableId": "t1"}
        for read, low, high in ((14e6, 14e6, 14e6), (0, 10 * 2 ** 20, 349_226 * 5 * 16)):
            seen = {k: [m] for k, m in costmodel.measured_reads([{**ran, "query_cost_bytes": read}]).items()}
            o = sim.score([r for r in replay() if r["qid"] == q], [t], {**BIGQUERY, "measured": seen}, "x")[0]
            # 0 bytes is the result cache's answer: it says nothing of what a read costs.
            self.assertAlmostEqual(o["cost_parts"]["reads"]["bytes_low"], 0.129 * low, delta=1)
            self.assertAlmostEqual(o["cost_parts"]["reads"]["bytes_high"], 0.129 * high, delta=1)


class OtherWarehouses(unittest.TestCase):
    def test_a_fixed_cost_database_is_counted_in_its_own_time(self):
        """One stored view on a local database: 4.60 s of queries and a 4.80 s build against 4.83 s a day."""
        rows = [{"qid": "a", "source": "s", "median_ms": 335.0, "count": 1, "served_by": {"kind": "live"},
                 "logged": {"runs": 30, "days": 30}, "shape": {"sourceName": "s", "groupedBy": ["x"], "filteredBy": [],
                                                   "measures": []}},
                {"qid": "b", "source": "o", "median_ms": 4498.4, "count": 1, "served_by": {"kind": "live"},
                 "shape": {"sourceName": "o", "groupedBy": [], "filteredBy": [], "measures": []}}]
        t = {"kind": "answer", "source": "s", "name": "v", "grain": ["x"], "measures": [], "tier": "hand", "rows": 40,
             "answers": ["a"], "build_ms": 4799.0}
        obj = {**{k: v for k, v in BIGQUERY.items() if "usd" not in k and "price" not in k},
               "warehouse_billing": "fixed"}
        o = sim.score(rows, [t], obj, "x")[0]
        self.assertEqual(o["cost_unit"], "ms")
        self.assertAlmostEqual(o["cost_parts"]["live"]["ms_low"], 4498, 0)
        self.assertEqual(o["cost_parts"]["builds"]["ms_low"], 4799)
        self.assertGreater(o["warehouse_ms_per_day_low"], 9290)
        self.assertLess(o["warehouse_ms_per_day_high"], 9600)
        self.assertEqual(o["pays_for_builds"], "no")
        s = simulated(rows, [t], {**obj, "max_cost_vs_baseline": 1.0})
        self.assertIn("4.83 s of database time a day", text(s))
        self.assertIn("over max_cost_vs_baseline (100% of today's cost)", text(s))

    def test_a_dollar_limit_that_cannot_be_checked_is_never_met(self):
        obj = {**BIGQUERY, "warehouse_billing": "time", "usd_per_compute_hour": 2.0, "max_usd_per_day": 5.0}
        s = simulated(replay(), tables(), obj)
        for o in s["options"]:
            if o["tables"]:
                self.assertFalse(o["feasible"])
                self.assertIn("max_usd_per_day $5 cannot be checked", o["why_not"])
                self.assertIsNone(o["usd_per_day_high"])
        said = text(s)
        self.assertIn("no option with a table meets every limit", said)
        self.assertIn("limit on the model as it is: unpriced: max_usd_per_day $5 cannot be checked", said)

    def test_a_warehouse_billed_while_it_runs_shows_both_bounds(self):
        obj = {**BIGQUERY, "warehouse_billing": "uptime", "usd_per_compute_hour": 2.0}
        said = text(simulated(replay(), tables(), obj))
        self.assertIn("A query has no cost of its own here: if the warehouse already runs for others, $0.00434 a day; "
                      "if this is all it runs, up to $2.25 a day", said)
        self.assertIn("reading it wakes the warehouse too", said)


class Cheapest(unittest.TestCase):
    """No option is called cheapest for having a price the others lack."""
    NO_STORAGE = {k: v for k, v in BIGQUERY.items() if k != "usd_per_gb_month"}

    def line(self, obj, objective="latency", count=50):
        # Read often enough that a table costs less by any measure.
        rows = replay(count=count, logged=None)
        s = simulated(rows, tables(), {**obj, "objective": objective})
        named = {n: o for o in s["options"] for n in [o["option"], *(o.get("also") or [])]}
        self.assertTrue(named["cheapest"]["tables"])
        return s, named["cheapest"], cost_report.cheapest_line(s, named["cheapest"])

    def test_a_lake_with_no_price_is_compared_in_bytes(self):
        s, cheap, said = self.line({**BIGQUERY, "table_storage": "lake"})
        self.assertIsNone(cheap["usd_per_day"])
        self.assertIn("Option all is forecast to cost less (1.22 TB read a day, at least $6.93), but the search never picks one of its "
                      "tables: checklists (large and unmeasured, so its read time is a guess)", said)
        cheap["never_picked"] = {}
        said = cost_report.cheapest_line(s, cheap)
        self.assertIn("An option with no price is compared by the bytes the warehouse reads "
                      "(lake_usd_per_compute_hour is unset", said)
        self.assertIn("the managed lake's own work is not in that", said)

    def test_an_unpriced_table_on_an_uptime_warehouse_is_compared_in_time(self):
        """And when what its known compute costs is already as much as today, today is the cheapest."""
        obj = {**self.NO_STORAGE, "warehouse_billing": "uptime", "usd_per_compute_hour": 2.0}
        s = simulated(replay(count=50, logged=None), tables(), {**obj, "objective": "latency"})
        cheap = next(o for o in s["options"] if "cheapest" in [o["option"], *(o.get("also") or [])])
        self.assertEqual(cheap["tables"], [])
        table = next(o for o in s["options"] if o["option"] == "fastest")
        self.assertIsNone(table["usd_per_day"])
        self.assertGreaterEqual(table["usd_known_per_day"], cheap["usd_per_day"])
        s["options"] = [cheap, {**table, "usd_known_per_day": 0.0}]
        said = cost_report.cheapest_line(s, cheap)
        self.assertIn("An option with no price is compared by the time the database works", said)
        self.assertIn("the storage price is unset", said)

    def test_on_a_fixed_bill_nothing_costs_less_than_no_table(self):
        """The model as it is adds $0 there, and what a table's storage costs is unknown but never below that."""
        obj = {**{k: v for k, v in self.NO_STORAGE.items() if "usd" not in k}, "warehouse_billing": "fixed"}
        s = simulated(replay(count=50, logged=None), tables(), {**obj, "objective": "latency"})
        cheap = next(o for o in s["options"] if "cheapest" in [o["option"], *(o.get("also") or [])])
        self.assertEqual((cheap["tables"], cheap["usd_per_day"]), ([], 0))
        self.assertIn("Cheapest: the model as it is", cost_report.cheapest_line(s, cheap))

    def test_with_every_price_it_is_the_fewest_dollars(self):
        _, cheap, said = self.line(BIGQUERY)
        self.assertNotIn("is compared", said)

    def test_an_option_whose_least_is_lower_is_named_beside_it(self):
        s = simulated(replay(), tables(), BIGQUERY)
        said = next(x for x in cost_report.lines(s) if "Cheapest" in x)
        self.assertIn("Cheapest, as predicted: the model as it is", said)
        self.assertIn("Option all may cost less (8.16 to 11.9 GB read a day, $0.0466 to $0.0684), but the search never "
                      "picks one of its tables: checklists (large and unmeasured", said)

    def option(self, name, **more):
        return {"option": name, "tables": [{"kind": "rollup", "source": name}], "builds": [{}], "feasible": True,
                "cost_unit": "bytes", "p95_after_ms": 900.0, "usd_per_day": None, "warehouse_bytes_per_day": None,
                "warehouse_ms_per_day": None, "cost_unknown": "the bytes of 1 query are not reported", **more}

    def test_an_option_whose_known_part_costs_more_is_never_said_to_cost_less(self):
        cheap = self.option("a", usd_per_day=0.115, usd_per_day_low=0.115, usd_per_day_high=0.115, warehouse_ms_per_day=90.0,
                            warehouse_ms_per_day_low=90.0, warehouse_ms_per_day_high=90.0)
        dear = self.option("b", usd_known_per_day=1.14, warehouse_ms_per_day=29.0, warehouse_ms_per_day_low=29.0,
                           warehouse_ms_per_day_high=29.0)
        self.assertNotIn("cost less", cost_report.cheapest_line({"options": [cheap, dear]}, cheap))
        dear["usd_known_per_day"] = 0.05
        said = cost_report.cheapest_line({"options": [cheap, {**dear, "tables": [{"kind": "rollup", "source": "b"}]}]},
                                         {**cheap, "never_picked": {"rollup b": "large and unmeasured"}})
        self.assertIn("Option b is forecast to cost less (29 ms of database time a day, at least $0.05: not every query's "
                      "bytes are known)", said)

    def test_an_option_whose_least_is_no_lower_is_left_out(self):
        a, b = (self.option(n, usd_per_day=x + 0.001, usd_per_day_low=x, usd_per_day_high=None, warehouse_bytes_per_day=1e9,
                            warehouse_bytes_per_day_low=1e9, warehouse_bytes_per_day_high=None)
                for n, x in (("a", 0.0606), ("b", 0.0616)))
        a["usd_per_day"] = 0.0650
        self.assertNotIn("Option b", cost_report.cheapest_line({"options": [a, b]}, a))

    def test_a_report_prints_a_tables_short_name_and_no_path(self):
        # A folder's name may hold what ends a path in free text: a space, a bracket, a comma, a colon.
        path = "turns@file:///Users/someone/models (1)/a, b: c/latency/turns.malloy"
        cheap = self.option("a", usd_per_day=1.0, usd_per_day_low=1.0, usd_per_day_high=1.0,
                            never_picked={path: "large and unmeasured"})
        other = self.option("all", usd_per_day=0.5, usd_per_day_low=0.5, usd_per_day_high=0.5,
                            tables=[{"kind": "materialized", "source": "turns", "name": path}])
        said = costmodel.without_paths(cost_report.cheapest_line({"options": [cheap, other]}, cheap),
                                       costmodel.path_names([cheap, other]))
        self.assertIn("one of its tables: turns (large and unmeasured)", said)
        s = simulated(replay(), [{**tables()[1], "name": path}], BIGQUERY)
        self.assertIn(path, sim.full_report(s))
        for part in self.PARTS:
            self.assertNotIn(part, sim.report(s))
        with tempfile.TemporaryDirectory() as d:
            sim.write_csvs(pathlib.Path(d), s)
            for f in pathlib.Path(d).glob("*.csv"):
                for part in self.PARTS:
                    self.assertNotIn(part, f.read_text(), f.name)

    PARTS = ("file://", "(1)", "b: c", "turns.malloy")

    def test_a_check_prints_no_path_in_any_of_its_lines(self):
        path = "turns@file:///Users/someone/models (1)/a, b: c/latency/turns.malloy"
        s = {"options": [{"option": "a", "tables": [{"kind": "rollup", "source": path, "name": path}]}]}
        got = {"queries": 1, "table_reads": 0, "table_reads_in_band": 0, "out_of_band": [], "coverage_wrong": [{"qid": "q1", "predicted_covered": True, "answered_by_table": False,
                                                 "router_said": ["x" * 170 + f": {path} was passed over"]}],
               "assumed_table_read_ms": 10, "skipped": ["q2"], "tables_not_in_replay": [f"rollup of {path} by day"],
               "grain_unchecked": [f"rollup of {path} by week"],
               "guesses": [{"error_ms_per_day": 5, "guess": f"build time of {path}"}]}
        said = "\n".join(sim.check_report(got, s, "after", pathlib.Path("check-after.json")))
        for part in self.PARTS:
            self.assertNotIn(part, said)
        self.assertIn("never used rollup of turns by day: 1 predictions", said)
        self.assertIn("rollup of turns by week matched on kind and source alone", said)
        self.assertIn("+5  build time of turns", said)
        self.assertIn("q1: predicted a table, measured live\n      router: xxx", said)
        self.assertIn(": turns was passed over", said)

    def test_the_line_is_one_sentence_for_the_result_and_one_for_the_reason(self):
        for obj in (BIGQUERY, self.NO_STORAGE, {**BIGQUERY, "table_storage": "lake"}):
            _, _, said = self.line(obj)
            self.assertLessEqual(said.count(". "), 1, said)
        s, cheap, _ = self.line(BIGQUERY)
        self.assertNotIn("cheapest,", cost_report.cheapest_line(s, {**cheap, "option": "cheapest"}))

    def test_an_option_with_no_known_cost_leaves_the_cheapest_unsaid(self):
        s, cheap, _ = self.line(self.NO_STORAGE)
        s["options"][-1].update(feasible=True, warehouse_bytes_per_day=None, warehouse_ms_per_day=None, usd_per_day=None, cost_unknown="2 builds report no bytes")
        self.assertIn("Cheapest: cannot say: what", cost_report.cheapest_line(s, cheap))


class InsideItsRange(unittest.TestCase):
    def test_every_point_lies_between_its_least_and_its_most(self):
        burst = {"runs": 10, "days": 1.0, "at": [float(i) for i in range(10)]}
        spread = {"runs": 10, "days": 1.0, "at": [i * 8000.0 for i in range(10)]}
        kinds = [{"warehouse_billing": "bytes"}, {"warehouse_billing": "fixed"}, {"warehouse_billing": "time"},
                 *({"warehouse_billing": "uptime", "usd_per_compute_hour": 2.0, **more} for more in (
                     {}, {"active_hours_per_day": 0.1}, {"active_hours_per_day": 24, "auto_suspend_seconds": 60},
                     {"auto_suspend_seconds": 3590, "active_hours_per_day": 10}))]
        for kind in kinds:
            for where in ("warehouse", "lake"):
                for logged in (None, burst, spread):
                    for count in (0.1, 10, 61, 400):
                        for hours in (6.0, 168.0):
                            obj = {**BIGQUERY, "table_storage": where, "lake_usd_per_compute_hour": 1.0,
                                   "lake_usd_per_gb_month": 0.02, "max_staleness_hours": hours, **kind}
                            for o in simulated(replay(count=count, logged=logged), tables(), obj)["options"]:
                                for key in ("usd_per_day", "warehouse_bytes_per_day", "warehouse_ms_per_day"):
                                    low, x, high = (o[f"{key}_low"], o[key], o[f"{key}_high"])
                                    if None not in (low, x, high):
                                        with self.subTest(key=key, kind=kind, where=where, count=count, option=o["option"]):
                                            # Each number is rounded by itself.
                                            slack = 2e-6 if key == "usd_per_day" else 3
                                            self.assertLessEqual(low - slack, x)
                                            self.assertLessEqual(x, high + slack)

    def test_ten_runs_in_one_burst_are_one_wake_up(self):
        row = {**replay()[0], "median_ms": 1000.0, "count": 10,
               "logged": {"runs": 10, "days": 1.0, "at": [float(i) for i in range(10)]}}
        o = sim.score([row], [], {**BIGQUERY, "warehouse_billing": "uptime", "usd_per_compute_hour": 2.0}, "baseline")[0]
        # Up from the first run's start to 600 s after the last one's end: 9 + 1 + 600 s at $2 an hour.
        self.assertAlmostEqual(o["usd_per_day"], 610 / 3600 * 2, 5)
        self.assertEqual(o["usd_per_day"], o["usd_per_day_high"])


class SaidRight(unittest.TestCase):
    def test_the_logs_own_rate_is_read_and_not_the_count(self):
        rows = [{**r, "count": r["count"] / 2} for r in replay()]
        o = sim.score(rows, tables(), BIGQUERY, "x")[0]
        self.assertAlmostEqual({b["table"]: b for b in o["break_even"]}["checklists"]["reads_per_refresh"], 3.61, 2)

    def test_eight_tiny_tables_refreshed_weekly_are_billed_the_minimum_each(self):
        zero = {f"{u}_{e}": 0 for u in ("bytes", "ms") for e in ("low", "high")}
        o = {"cost_unit": "bytes", "cost_parts": {"live": {**zero, "bytes_low": 83.9e6, "bytes_high": 83.9e6}, "reads": zero},
             "builds": [{"bytes": 1000, "bytes_low": 1000, "bytes_high": 1000}] * 8}
        self.assertAlmostEqual(cost_report.refreshed(o, 168, BIGQUERY)[0], 83.9e6 + 8 * 10 * 2 ** 20 / 7, delta=1)

    def test_tables_that_refresh_at_different_times_are_each_named(self):
        b = [{"table": "a", "per_day": 1.0}, {"table": "b", "per_day": 1 / 7}]
        self.assertEqual(cost_report.often({"builds": b, "refreshes_per_day": 1.0}), "a daily, b weekly")
        self.assertEqual(cost_report.often({"builds": b[:1], "refreshes_per_day": 1.0}), "daily")

    def test_a_given_build_time_is_no_guess_and_a_dry_run_is_not_the_replay(self):
        obj = {**{k: v for k, v in BIGQUERY.items() if "usd" not in k}, "warehouse_billing": "fixed"}
        said = text(simulated(replay(), [{**t, "build_ms": 3000.0} for t in tables()], obj))
        self.assertIn("each build's time as given", said)
        self.assertNotIn("a guess", said)
        dry = [{**r, "query_cost_bytes": None, "dry_run_bytes": r["query_cost_bytes"]} for r in replay()]
        self.assertIn("from dry runs", next(x for x in text(simulated(dry, tables(), BIGQUERY)).splitlines()
                                            if "Still answered live" in x))


class PredictedAgainstMeasured(unittest.TestCase):
    def check(self, **over):
        t = {**tables()[1], "kind": "rollup", "answers": None, "source": "observations", "grain": ["c"]}
        shape = {"sourceName": "observations", "groupedBy": [], "filteredBy": [], "measures": []}
        rows = [{"qid": q, "source": "observations", "median_ms": ms, "min_ms": ms, "count": n, "query_cost_bytes": b,
                 "served_by": {"kind": "live"}, "shape": {**shape, "groupedBy": g}}
                for q, ms, n, b, g in (("a", 2000.0, 4, 2 * GB, ["c"]), ("b", 1000.0, 2, GB, ["d"]))]
        sims = simulated(rows, [t], BIGQUERY)
        name = next(o["option"] for o in sims["options"] if o.get("tables"))
        ran = [{**rows[0], "median_ms": 100.0, "min_ms": 90.0, "query_cost_bytes": 20e6,
                "served_by": {"kind": "rollup", "grain": ["c"]}, **over}, rows[1]]
        built = [{"source": "site_seasons", "buildMs": 3000.0, "scannedBytes": 2.5 * GB}]
        return sim.check(sims, ran, built, name)

    def test_each_part_beside_what_was_measured(self):
        got = self.check()
        cost = got["cost"]
        self.assertEqual(cost["bytes"]["live"], {"low": 2 * GB, "high": 2 * GB, "measured": 2 * GB})
        self.assertEqual(cost["bytes"]["reads"]["measured"], 80e6)
        self.assertEqual(cost["bytes"]["builds"]["measured"], 2.5 * GB)
        self.assertAlmostEqual(cost["bytes"]["day"]["measured"], 4.58 * GB, 3)
        self.assertEqual(cost["bytes"]["day"]["today"], 10 * GB)
        self.assertEqual(cost["ms"]["day"]["measured"], 400 + 2000 + 3000)
        said = "\n".join(sim.check_lines(got, "r"))
        self.assertIn("measured 4.58 GB, above the forecast; today 10 GB, so 54% less", said)

    def test_a_read_that_reported_no_bytes_leaves_the_day_unknown(self):
        got = self.check(query_cost_bytes=None)
        self.assertIsNone(got["cost"]["bytes"]["reads"]["measured"])
        self.assertIsNone(got["cost"]["bytes"]["day"]["measured"])
        self.assertIn("reads of the tables: predicted", "\n".join(sim.check_lines(got, "r")))


class Nearest(unittest.TestCase):
    def test_a_build_of_unknown_time_is_not_nearer_for_it(self):
        def option(name, *ms):
            return {"option": name, "tables": [{}], "feasible": False, "blocked": ["over max_build_ms_per_day"],
                    "limits": [], "builds": [{"ms": x, "per_day": 1.0} for x in ms]}
        known, unknown = option("b", 1500.0), option("a", 1100.0, None)
        self.assertEqual(cost_report.closest([unknown, known], {"max_build_ms_per_day": 1000}), known)


class CheckedDay(unittest.TestCase):
    """cost_report.measured_cost, by hand: each side of the day from its own evidence."""
    def cost(self, preds, replay, builds=(), **obj):
        opt = {"option": "x", "refreshes_per_day": 1.0, "builds": [b for b, _ in builds]}
        base = [{**p, "option": "baseline", "covered": False, "ran_on": "warehouse", "bytes": GB, "bytes_basis": "reported"}
                for p in preds]
        sims = {"objective": {**BIGQUERY, **obj}, "predictions": [*base, *({**p, "option": "x"} for p in preds)]}
        return cost_report.measured_cost(sims, opt, [{"qid": p["qid"], "count": p["count"]} for p in preds],
                                         {m["qid"]: m for m in replay}, list(builds))

    def pred(self, qid, where="warehouse", covered=True, count=10, **more):
        return {"qid": qid, "count": count, "covered": covered, "ran_on": where, "bytes": 0 if where == "lake" else GB,
                "predicted_ms": 100.0, "low_ms": 50.0, "high_ms": 200.0, "before_ms": 1000.0, "uncached_ms": 1000.0, **more}

    def test_a_query_forecast_for_the_lake_that_ran_live_is_the_warehouses(self):
        lake = {"served_by": {"kind": "extract"}, "median_ms": 80.0, "query_cost_bytes": 0}
        live = {"served_by": {"kind": "live"}, "median_ms": 1000.0, "query_cost_bytes": GB}
        got = self.cost([self.pred("a", "lake"), self.pred("b", "lake")], [{"qid": "a", **lake}, {"qid": "b", **live}])
        self.assertEqual(got["bytes"]["day"], {"low": 0, "high": 0, "measured": 10 * GB, "today": 20 * GB})
        self.assertEqual(got["lake"], {"predicted": 2, "measured": 1})
        said = "\n".join(cost_report.measured_lines(got))
        self.assertIn("queries still answered live: predicted 0 bytes, measured 10 GB, above the forecast "
                      "(0 queries forecast here, 1 ran here)", said)
        self.assertNotIn("reads of the tables", said)
        self.assertIn("not counted: what the managed lake does (2 of these queries were forecast there, 1 ran there)", said)

    def test_what_the_lake_answers_today_is_not_in_the_warehouses_today(self):
        """Today one query runs live, 10 s a day, and an extract answers the other: the warehouse works 10 s."""
        ps = [self.pred("a"), self.pred("b", "lake")]
        sims = {"objective": BIGQUERY, "predictions": [
            {**ps[0], "option": "baseline", "covered": False, "bytes_basis": "reported"},
            {**ps[1], "option": "baseline", "bytes_basis": "lake"}, *({**p, "option": "x"} for p in ps)]}
        replay = {"a": {"served_by": {"kind": "rollup"}, "median_ms": 100.0, "query_cost_bytes": GB},
                  "b": {"served_by": {"kind": "extract"}, "median_ms": 80.0, "query_cost_bytes": 0}}
        got = cost_report.measured_cost(sims, {"option": "x", "builds": []},
                                        [{"qid": q, "count": 10} for q in "ab"], replay, [])
        self.assertEqual((got["ms"]["day"]["today"], got["bytes"]["day"]["today"]), (10_000, 10 * GB))
        self.assertEqual(got["today_basis"], "measured")

    def test_each_build_counts_at_its_own_tables_rate(self):
        def b(name, per_day):
            return {"table": name, "per_day": per_day, "bytes": 7 * GB, "ms": 1000.0}
        got = self.cost([], [], [(b("w", 1 / 7), {"scannedBytes": 7 * GB, "buildMs": 1000}),
                                 (b("d", 1.0), {"scannedBytes": 7 * GB, "buildMs": 1000})])
        self.assertEqual(got["bytes"]["builds"], {"low": 8 * GB, "high": 8 * GB, "measured": 8 * GB})
        got = self.cost([], [], [(b("w", 1 / 7), None), (b("d", 1.0), {"scannedBytes": 7 * GB, "buildMs": 1000})])
        self.assertIsNone(got["bytes"]["day"]["measured"])
        self.assertEqual(got["builds_unreported"], 1)

    def test_a_weekly_and_a_daily_table_built_as_forecast_cost_what_was_forecast(self):
        """Each reads 10 GB a build, one a week and one a day: 11.4 GB a day, 37% less than today's 18.1 GB."""
        p = self.pred("a", count=1, bytes=0)
        builds = [({"table": t, "per_day": n, "bytes": 10 * GB, "ms": 1000.0}, {"scannedBytes": 10 * GB, "buildMs": 1000})
                  for t, n in (("w", 1 / 7), ("d", 1.0))]
        got = self.cost([p], [{"qid": "a", "served_by": {"kind": "rollup"}, "median_ms": 100.0, "query_cost_bytes": 0}],
                        builds, min_bytes_per_query=0)
        got["bytes"]["day"]["today"] = 18.1 * GB
        self.assertAlmostEqual(got["bytes"]["day"]["measured"] / GB, 11.43, 2)
        self.assertEqual(got["bytes"]["day"]["measured"], got["bytes"]["day"]["high"])
        self.assertIn("37% less", "\n".join(cost_report.measured_lines(got)))

    def test_a_build_is_matched_to_one_table_or_to_none(self):
        opt = {"tables": [{"kind": "materialized", "source": "a", "name": "a"}, {"kind": "rollup", "source": "a", "name": "r"}],
               "builds": [{"table": "a"}, {"table": "r"}]}
        a, r, other = {"source": "a"}, {"source": "r"}, {"source": "z"}
        self.assertEqual([m for _, m in sim.match_builds(opt, [r, a, other])], [a, r])
        self.assertEqual([m for _, m in sim.match_builds(opt, [a, dict(a)])], [None, None])

    def test_the_result_cache_is_taken_off_once(self):
        p = self.pred("a", covered=False, cache_hit_rate=0.5, low_ms=505.0, high_ms=505.0, before_ms=505.0)
        got = self.cost([p], [{"qid": "a", "served_by": {"kind": "live"}, "median_ms": 1000.0, "query_cost_bytes": GB}])
        self.assertEqual(got["ms"]["live"], {"low": 5000, "high": 5000, "measured": 5000})
        self.assertEqual(got["bytes"]["live"], {"low": 5 * GB, "high": 5 * GB, "measured": 5 * GB})
        self.assertEqual(got["ms"]["day"]["today"], 5000)
        # A read of a table has no result cache in front of it.
        got = self.cost([{**p, "covered": True}], [{"qid": "a", "served_by": {"kind": "rollup"}, "median_ms": 100.0,
                                                    "query_cost_bytes": GB}])
        self.assertEqual(got["ms"]["reads"]["measured"], 1000)


class Log(unittest.TestCase):
    LOG = {"runs": 100, "days": 2.0, "bytes": 40 * GB, "bytes_runs": 80, "cached_runs": 30}

    def test_the_share_of_the_log_the_replay_prices(self):
        rows = [{"logged": {"runs": 6, "days": 2.0, "bytes": GB, "bytes_runs": 5, "cached_runs": 1, "log": self.LOG}},
                {"logged": {"runs": 4, "days": 2.0, "log": self.LOG}}]
        share, whole, cached = cost_report.log_lines(rows)
        self.assertEqual(share, "They are 10% of the log's runs. The rest is not priced")
        self.assertEqual(whole, "The whole log read at least 20 GB a day (80 of its 100 runs say)")
        self.assertTrue(cached.startswith("20% of these queries' logged runs read 0 bytes"))

    def test_a_typed_workload_and_a_log_with_no_bytes(self):
        self.assertIn("do not come from a log", cost_report.log_lines([{"count": 3}])[0])
        log = {"runs": 4, "days": 1.0}
        self.assertEqual(cost_report.log_lines([{"logged": {**log, "log": log}}]), ["They are 100% of the log's runs"])


class OwnReplays(unittest.TestCase):
    def test_every_replay_of_the_run_counts_and_no_other(self):
        with tempfile.TemporaryDirectory() as d:
            runs = pathlib.Path(d)
            self.assertEqual(cost_report.replays_words(runs, "w1"), "")
            for label, read in (("l-w1-1", [2 * GB, 1 * GB]), ("l-w1-2", [3 * GB, None]), ("l-w2-1", [50 * GB])):
                (runs / label).mkdir()
                (runs / label / "results.jsonl").write_text("".join(json.dumps({"replay_bytes": b}) + "\n" for b in read))
            self.assertEqual(cost_report.replays_words(runs, "w1"),
                             "this run's own 2 replays read at least 6 GB: 1 query failed or did not say. No option's cost holds it")
            (runs / "l-w3-1").mkdir()
            (runs / "l-w3-1" / "results.jsonl").write_text('{"qid": "a"}\n')
            self.assertIn("unknown number of bytes", cost_report.replays_words(runs, "w3"))


class Limits(unittest.TestCase):
    def test_when_nothing_meets_the_limits_each_stop_and_the_closest_are_named(self):
        s = simulated(replay(), tables(), {**BIGQUERY, "max_bytes_per_day": 1e9})
        said = text(s)
        self.assertIn("limit on the model as it is: reads 9.29 GB a day, over max_bytes_per_day 1 GB", said)
        self.assertIn("answer-site_seasons: reads 10.8 GB a day, over max_bytes_per_day 1 GB", said)
        self.assertEqual(s["closest_to_limits"], "answer-checklists")
        self.assertIn("closest: answer-checklists: 6.6 to 10.4 GB read a day", said)
        self.assertIn("its speed is not known", said)

    def test_a_met_limit_says_nothing(self):
        s = simulated(replay(), tables(), {**BIGQUERY, "max_bytes_per_day": 20e9, "max_usd_per_day": 1.0})
        self.assertIsNone(s["closest_to_limits"])
        self.assertEqual(cost_report.limit_lines(s), [])

    def test_the_cheapest_is_listed_beside_the_fastest_and_never_leads(self):
        s = simulated(replay(), tables(), BIGQUERY)
        named = {n: i for i, o in enumerate(s["options"]) for n in [o["option"], *(o.get("also") or [])]}
        self.assertIn("cheapest", named)
        self.assertEqual(named["fastest"], 0)

    def test_an_option_ruled_out_by_more_than_a_limit_is_not_the_closest(self):
        o = {"option": "a", "tables": [1], "feasible": False, "blocked": ["needs x, which this option does not build"]}
        self.assertIsNone(cost_report.closest([o], {}))


if __name__ == "__main__":
    unittest.main()
