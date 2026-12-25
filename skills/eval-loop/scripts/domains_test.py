"""domains.py: per-domain targets, the report load estimate, and the
`targets` objective in simulate.py (cheapest that meets them, else closest)."""
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import domains  # noqa: E402
import simulate as sim  # noqa: E402

SETTINGS = domains.settings(lambda k: {"tail_ms": 1000.0, "freshness_hours": 24.0,
                                       "domain": {"orders": {"tail_ms": 800.0}}}.get(k))


def tile(qid, ms, max_ms=None, count=10, source="orders", report="sales.malloy", kind="live"):
    return {"qid": qid, "source": source, "median_ms": ms, "max_ms": max_ms or ms, "count": count,
            "modelPath": report, "served_by": {"kind": kind},
            "shape": {"sourceName": source, "groupedBy": ["category"], "filteredBy": [],
                      "measures": ["total"]}}


def pred(qid, ms, count=10, ran_on="warehouse", method="measured live", source="orders"):
    return {"qid": qid, "source": source, "count": count, "predicted_ms": ms, "ran_on": ran_on,
            "method": method}


class Settings(unittest.TestCase):
    def test_a_domain_takes_its_own_target_and_the_package_default_otherwise(self):
        self.assertEqual(domains.target(SETTINGS, "orders"), (24.0, 800.0))
        self.assertEqual(domains.target(SETTINGS, "users"), (24.0, 1000.0))

    def test_defaults_and_the_older_staleness_name(self):
        s = domains.settings(lambda k: {"max_staleness_hours": 6.0}.get(k))
        self.assertEqual((s["serving"], s["freshness_hours"], s["tail_ms"], s["lake_slots"]),
                         ("lake", 6.0, 1000.0, 4))
        self.assertEqual(domains.settings(lambda k: {"serving": "either"}.get(k))["serving"], "either")
        with self.assertRaises(SystemExit) as e:
            domains.settings(lambda k: {"serving": "pond"}.get(k))
        self.assertIn("Fix: serving = \"lake\"", str(e.exception))

    def test_a_report_is_a_malloy_file_with_an_artifact_tag(self):
        with tempfile.TemporaryDirectory() as d:
            root = pathlib.Path(d)
            (root / "model.malloy").write_text("source: orders is duckdb.table('o')\n")
            (root / "dash").mkdir()
            (root / "dash" / "sales.malloy").write_text("## artifact layout=grid\nimport '../model.malloy'\n")
            self.assertEqual(domains.report_paths(root), {"dash/sales.malloy"})


class LoadEstimate(unittest.TestCase):
    def test_tiles_load_in_waves_of_the_slots_each_as_long_as_its_slowest(self):
        # 20 tiles on 4 slots: 5 waves. Slowest first, so a wave of 900s and
        # four waves of 100s.
        tiles = [900.0] * 4 + [100.0] * 16
        self.assertEqual(domains.waves_ms(tiles, 4), 900 + 4 * 100)
        self.assertEqual(domains.waves_ms(tiles, 20), 900)
        self.assertEqual(domains.waves_ms([], 4), 0)

    def test_lake_and_warehouse_tiles_load_side_by_side_on_their_own_slots(self):
        s = {**SETTINGS, "lake_slots": 2, "warehouse_slots": 8}
        tiles = [(50.0, "lake")] * 6 + [(700.0, "warehouse")]
        self.assertEqual(domains.load_ms(tiles, s), 700.0)   # 3 waves of 50 ms beside one of 700


class SurfacesAsPages(unittest.TestCase):
    """A workload line names its `surface` and no `report`; a replay row
    carries `surfaces`. Either is the page a query loads on."""

    def test_a_surface_counts_where_report_is_absent(self):
        self.assertEqual(domains.reports_of({"surfaces": {"dashboard": 40, "drill": 2}}, set()),
                         ["dashboard (surface)", "drill (surface)"])
        self.assertEqual(domains.reports_of({"surface": "dashboard", "count": 5}, set()),
                         ["dashboard (surface)"])
        self.assertEqual(domains.reports_of({"surface": "dashboard", "report": "r.malloy"}, set()),
                         ["r.malloy"])
        self.assertEqual(domains.surfaces_of({"surface": "dashboard", "count": 5}), {"dashboard": 5})

    def test_a_slow_tile_on_a_surface_misses_its_target(self):
        rows = [{**tile("t1", 300, max_ms=900), "modelPath": "index.malloy", "surfaces": {"dashboard": 10}}]
        [r] = domains.check(rows, [pred("t1", 300)], [], SETTINGS, set())
        self.assertEqual(r["why_not"], "domain orders: tile t1 of report dashboard (surface) takes 900 ms at "
                                       "its slowest, over tail_ms 800 ms")

    def test_on_duckdb_a_pages_tiles_add_up(self):
        s = {**SETTINGS, "warehouse_serial": True}
        tiles = [(300.0, "warehouse")] * 4 + [(50.0, "lake")] * 2
        self.assertEqual(domains.load_ms(tiles, s), 1200.0)
        self.assertEqual(domains.load_ms(tiles, SETTINGS), 300.0)
        rows = [{**tile(f"t{i}", 300), "surfaces": {"dashboard": 10}} for i in range(4)]
        [r] = domains.check(rows, [pred(f"t{i}", 300) for i in range(4)], [], s, set())
        self.assertIn("report dashboard (surface) loads in about 1.2 s (4 tiles loading together", r["why_not"])


class Check(unittest.TestCase):
    def test_a_domain_meets_its_targets_only_when_p95_every_tile_and_the_load_are_under_tail(self):
        rows = [tile(f"t{i}", 300, max_ms=500) for i in range(8)]
        preds = [pred(f"t{i}", 300) for i in range(8)]
        [r] = domains.check(rows, preds, [], SETTINGS, {"sales.malloy"})
        # 8 warehouse tiles on 8 slots: one wave, as long as the slowest repeat.
        self.assertEqual((r["domain"], r["p95_ms"], r["slowest_tile_ms"], r["report_load_ms"], r["meets"]),
                         ("orders", 300, 500, 500.0, True))
        self.assertEqual((r["report_load_basis"], r["staleness_hours"]), ("estimate", None))

    def test_a_tile_judged_on_its_slowest_repeat_misses_and_names_the_tile_and_report(self):
        rows = [tile("t1", 300, max_ms=900), tile("t2", 300)]
        [r] = domains.check(rows, [pred("t1", 300), pred("t2", 300)], [], SETTINGS, {"sales.malloy"})
        self.assertFalse(r["meets"])
        self.assertEqual(r["why_not"], "domain orders: tile t1 of report sales.malloy takes 900 ms at its "
                                       "slowest, over tail_ms 800 ms")

    def test_a_tile_a_table_answers_is_judged_on_the_table_s_time_not_the_live_one(self):
        # FeederWatch run 2: cl-richness-buckets was forecast at 39 ms from a
        # replay of its table, and its tile was judged on the live replay's
        # slowest repeat, 5.26 s: "0 of 3 sources meet both".
        rows = [tile("t1", 5000, max_ms=5260), tile("t2", 300)]
        preds = [{**pred("t1", 39, method="measured in l-3"), "covered": True}, pred("t2", 300)]
        [r] = domains.check(rows, preds, [], SETTINGS, {"sales.malloy"})
        self.assertEqual((r["slowest_tile"], r["slowest_tile_ms"], r["meets"]), ("t2", 300, True))

    def test_twenty_fast_tiles_miss_on_concurrency_alone(self):
        s = {**SETTINGS, "lake_slots": 4}
        rows = [tile(f"t{i:02}", 300) for i in range(20)]
        preds = [pred(f"t{i:02}", 300, ran_on="lake", method="small table") for i in range(20)]
        [r] = domains.check(rows, preds, [], s, {"sales.malloy"})
        self.assertEqual((r["p95_ms"], r["slowest_tile_ms"], r["report_load_ms"], r["report_tiles"]),
                         (300, 300, 1500.0, 20))
        self.assertEqual(r["p95_basis"], "forecast")
        self.assertIn("report sales.malloy loads in about 1.5 s (20 tiles loading together; an estimate)",
                      r["why_not"])

    def test_a_query_not_on_a_report_counts_for_p95_and_never_as_a_tile(self):
        rows = [{**tile("q", 2000), "modelPath": "model.malloy"}]
        [r] = domains.check(rows, [pred("q", 2000)], [], SETTINGS, {"sales.malloy"})
        self.assertEqual((r["slowest_tile"], r["report_load_ms"]), (None, None))
        self.assertEqual(r["why_not"], "domain orders: its slowest 5% of runs take 2 s (p95), over "
                                       "tail_ms 800 ms")

    def test_a_table_refreshes_for_its_domain_and_a_slower_refresh_misses(self):
        rows = [tile("q", 100)]
        builds = [{"source": "orders", "per_day": 1}]
        s = {**SETTINGS, "domain": {"orders": {"freshness_hours": 1.0}}}
        [r] = domains.check(rows, [pred("q", 100)], builds, s, set())
        self.assertEqual(r["why_not"], "domain orders: its tables refresh every 24 h, over freshness_hours 1")
        self.assertEqual(domains.refreshes_per_day(1.0), 24.0)
        self.assertEqual(domains.refreshes_per_day(168.0), 24 / 168)


# The `targets` objective in simulate.options.
OBJ = {"objective": "targets", "max_staleness_hours": 24.0, "max_build_ms_per_day": None,
       "max_usd_per_day": None, "usd_per_compute_hour": None, "table_read_ms": 40.0,
       "warehouse_billing": "fixed", "table_storage": "warehouse", "targets": SETTINGS,
       "reports": ["sales.malloy"]}
ROLLUP = {"kind": "rollup", "source": "orders", "grain": ["category"], "measures": ["total"], "rows": 1000,
          "name": "orders_by_category"}


class Objective(unittest.TestCase):
    def test_the_pick_is_the_cheapest_option_that_meets_every_target(self):
        rows = [tile(f"t{i}", 1500) for i in range(6)]
        opts, _ = sim.options(rows, [ROLLUP], OBJ, candidate=False)
        base = next(o for o in opts if o["option"] == "baseline")
        self.assertFalse(base["feasible"])
        self.assertIn("domain orders: its slowest 5% of runs take 1.5 s (p95), over tail_ms 800 ms",
                      base["why_not"])
        self.assertEqual(opts[0]["option"], "cheapest")
        self.assertTrue(opts[0]["feasible"])
        self.assertEqual([t["name"] for t in opts[0]["tables"]], ["orders_by_category"])
        self.assertTrue(opts[0]["domains"][0]["meets"])

    def test_when_no_option_meets_a_target_the_closest_is_shown_with_what_misses(self):
        rows = [tile(f"t{i}", 1500) for i in range(6)]
        obj = {**OBJ, "targets": {**SETTINGS, "domain": {"orders": {"tail_ms": 10.0}}}}
        opts, _ = sim.options(rows, [ROLLUP], obj, candidate=False)
        self.assertNotIn("cheapest", [o["option"] for o in opts])
        near = next(o for o in opts if o["option"] == "closest")
        self.assertTrue(near["closest"])
        self.assertFalse(near["feasible"])
        self.assertEqual([t["name"] for t in near["tables"]], ["orders_by_category"])
        self.assertIn("domain orders: tile t0 of report sales.malloy takes 40 ms at its slowest, over "
                      "tail_ms 10 ms", near["why_not"])
        sim_ = {"objective": obj, "options": opts}
        self.assertIs(sim.pick(sim_), near)
        rows_out = sim.domain_rows(sim_)
        self.assertEqual({(r["option"], r["chosen"]) for r in rows_out if r["chosen"]}, {("closest", True)})

    def test_a_stricter_freshness_refreshes_more_often_and_costs_more_build_time(self):
        rows = [tile(f"t{i}", 1500) for i in range(6)]
        daily, _ = sim.score(rows, [ROLLUP], OBJ, "x")
        hourly, _ = sim.score(rows, [ROLLUP], {**OBJ, "targets": {
            **SETTINGS, "domain": {"orders": {"freshness_hours": 1.0}}}}, "x")
        self.assertEqual((daily["refreshes_per_day"], hourly["refreshes_per_day"]), (1.0, 24.0))
        self.assertEqual(hourly["build_ms_per_day"], daily["build_ms_per_day"] * 24)


if __name__ == "__main__":
    unittest.main()
