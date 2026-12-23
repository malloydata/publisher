#!/usr/bin/env python3
"""Tests for costmodel.py: each warehouse's bill, the lake's, and the read forecast."""
import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "eval-answer" / "scripts"))

import costmodel as cm  # noqa: E402
import simulate as sim  # noqa: E402


def q(count, ms, gb=0.0, cache=0.0):
    return {"count": count, "ms": ms, "bytes": gb * 1e9, "cache": cache}


class Warehouses(unittest.TestCase):
    def test_bytes_bills_each_query_at_least_the_minimum_and_cached_runs_free(self):
        obj = {"usd_per_tb_scanned": 6.25}
        usd, _ = cm.warehouse_usd(obj, [q(10, 500, gb=2.0, cache=0.2), q(100, 50, gb=0.001)], [], 1)
        # 8 billed runs of 2 GB, and 100 tiny ones billed the 10 MiB minimum each.
        self.assertAlmostEqual(usd, (8 * 2e9 + 100 * 10 * 2 ** 20) / 1e12 * 6.25)

    def test_bigquery_bills_per_tib_and_a_cached_run_is_free(self):
        obj = {"usd_per_tib_scanned": 6.25}
        self.assertAlmostEqual(cm.scan_usd(2 ** 40, obj), 6.25)
        self.assertEqual(cm.scan_usd(0, obj), 0.0)
        self.assertAlmostEqual(cm.scan_usd(1, obj), 10 * 2 ** 20 / 2 ** 40 * 6.25)

    def test_two_per_byte_prices_are_refused(self):
        with self.assertRaises(SystemExit) as e:
            cm.per_byte({"usd_per_tib_scanned": 6.25, "usd_per_tb_scanned": 6.25})
        self.assertIn("expected one", str(e.exception))

    def test_one_query_costs_where_it_ran(self):
        obj = {"usd_per_tib_scanned": 6.25, "lake_usd_per_compute_hour": 3.6}
        self.assertAlmostEqual(cm.query_usd("warehouse", 900, 2 ** 40, obj), 6.25)
        self.assertAlmostEqual(cm.query_usd("lake", 1000, None, obj), 0.001)
        self.assertEqual(cm.query_usd("warehouse", 5, 1, {"warehouse_billing": "fixed"}), 0.0)
        self.assertIsNone(cm.query_usd("warehouse", 5, 1, {"warehouse_billing": "uptime",
                                                           "usd_per_compute_hour": 2.0}))

    def test_uptime_bills_the_hours_the_warehouse_runs_not_the_queries(self):
        obj = {"warehouse_billing": "uptime", "usd_per_compute_hour": 6.0,
               "auto_suspend_seconds": 600, "active_hours_per_day": 10}
        # Three queries in ten hours: each wakes the warehouse for its run and
        # ten minutes after it.
        sparse, _ = cm.warehouse_usd(obj, [q(3, 2000)], [], 1)
        self.assertAlmostEqual(sparse, 3 * (2 + 600) / 3600 * 6.0)
        # 300 queries in ten hours: it never suspends, so 30 times the queries
        # cost far less than 30 times as much.
        busy, _ = cm.warehouse_usd(obj, [q(300, 2000)], [], 1)
        self.assertAlmostEqual(busy, (10 * 3600 + 600) / 3600 * 6.0)
        # Serving two of the three from the lake saves two wake-ups.
        fewer, _ = cm.warehouse_usd(obj, [q(1, 2000)], [], 1)
        self.assertAlmostEqual(sparse - fewer, 2 * 602 / 3600 * 6.0)

    def test_a_fixed_cost_database_costs_nothing_a_query(self):
        usd, how = cm.warehouse_usd({"warehouse_billing": "fixed"}, [q(1000, 5000)], [], 1)
        self.assertEqual(usd, 0.0)
        self.assertIn("fixed-cost", how)

    def test_billing_by_bytes_with_no_byte_price_is_not_priced(self):
        usd, how = cm.warehouse_usd({"warehouse_billing": "bytes"}, [q(10, 500, gb=1.0)], [], 1)
        self.assertIsNone(usd)
        self.assertIn("no per-byte price", how)

    def test_an_unknown_billing_says_what_is_allowed(self):
        with self.assertRaises(SystemExit) as e:
            cm.billing({"warehouse_billing": "credits"})
        self.assertIn("bytes, time, uptime, fixed", str(e.exception))


class Lake(unittest.TestCase):
    def test_compute_and_storage_at_the_price_card_less_any_free_allowance(self):
        obj = {"lake_usd_per_compute_hour": 2.40, "lake_usd_per_gb_month": 0.10}
        compute, storage = cm.lake_usd(obj, read_ms=3.6e6, write_ms=0, stored_bytes=3e9)
        self.assertAlmostEqual((compute, storage), (2.40, 3 * 0.10 / 30))
        free = {**obj, "lake_free_compute_hours_per_month": 30, "lake_free_storage_gb": 1}
        compute, storage = cm.lake_usd(free, read_ms=3.6e6, write_ms=0, stored_bytes=3e9)
        self.assertAlmostEqual((compute, storage), (0.0, 2 * 0.10 / 30))

    def test_an_unset_compute_price_is_unknown_and_a_zero_one_is_zero(self):
        compute, _ = cm.lake_usd({}, read_ms=3.6e6, write_ms=0, stored_bytes=0)
        self.assertIsNone(compute)
        compute, _ = cm.lake_usd({"lake_usd_per_compute_hour": 0.0}, read_ms=3.6e6,
                                     write_ms=0, stored_bytes=0)
        self.assertEqual(compute, 0.0)
        # No lake work costs nothing whatever the rate.
        self.assertEqual(cm.lake_usd({}, read_ms=0, write_ms=0, stored_bytes=0)[0], 0.0)
        self.assertIsNone(cm.query_usd("lake", 1000, None, {}))
        self.assertEqual(cm.query_usd("lake", 1000, None, {"lake_usd_per_compute_hour": 0}), 0.0)


class NullIsUnknown(unittest.TestCase):
    """A time, a size or a price nobody gave is unknown, never 0
    (reference/latency-data.md)."""

    def test_an_unknown_time_or_an_unset_rate_prices_a_query_unknown(self):
        self.assertIsNone(cm.query_usd("lake", None, None, {"lake_usd_per_compute_hour": 2.0}))
        timed = {"warehouse_billing": "time", "usd_per_compute_hour": 3.6}
        self.assertIsNone(cm.query_usd("warehouse", None, None, timed))
        self.assertAlmostEqual(cm.query_usd("warehouse", 1000, None, timed), 0.001)
        self.assertIsNone(cm.query_usd("warehouse", 1000, None, {"warehouse_billing": "time"}))

    def test_bytes_with_no_per_byte_price_are_unknown_and_a_cache_hit_is_free(self):
        self.assertIsNone(cm.scan_usd(1e9, {}))
        self.assertEqual(cm.scan_usd(0, {}), 0.0)

    def test_a_build_with_no_time_makes_a_bill_by_time_unknown(self):
        obj = {"warehouse_billing": "time", "usd_per_compute_hour": 3.0}
        usd, how = cm.warehouse_usd(obj, [q(1, 1000)], [{"ms": None, "bytes": None}], 1)
        self.assertIsNone(usd)
        self.assertIn("0 queries and 1 builds have no time", how)
        for b in ("time", "uptime"):
            self.assertIsNotNone(cm.warehouse_usd({**obj, "warehouse_billing": b}, [q(1, 1000)],
                                                  [{"ms": 500, "bytes": None}], 1)[0])

    def test_storage_is_unknown_when_its_size_or_its_price_is(self):
        self.assertIsNone(cm.storage_usd({"usd_per_gb_month": 0.02}, None, "usd_per_gb_month"))
        self.assertIsNone(cm.storage_usd({}, 3e9, "usd_per_gb_month"))
        self.assertEqual(cm.storage_usd({}, 0, "usd_per_gb_month"), 0.0)
        self.assertAlmostEqual(cm.storage_usd({"usd_per_gb_month": 0.03}, 3e9, "usd_per_gb_month"), 0.003)
        self.assertIsNone(cm.lake_usd({}, 0, 0, 3e9)[1])

    def test_the_history_models_rule_keeps_an_unknown_time_unknown(self):
        sql = cm.query_usd_sql("ran_on", "ms", "b")
        self.assertNotIn("coalesce(ms", sql)


class Forecast(unittest.TestCase):
    OBJ = {"table_read_ms": 50.0, "table_read_band": (36.0, 150.0)}
    ROW = {"qid": "q1", "median_ms": 900.0}

    def test_a_measured_read_beats_any_estimate(self):
        obj = {**self.OBJ, "measured": {"q1": {"warm_ms": 320.0, "median_ms": 7000.0, "table": "t",
                                               "kind": "materialized"}}}
        f = cm.read_forecast({"kind": "materialized", "rows": 45e6, "tableId": "t"}, self.ROW, obj)
        self.assertEqual((f["ms"], f["low"], f["high"], f["method"]), (320.0, 320.0, 7000.0, "measured"))

    def test_a_measurement_belongs_to_the_table_that_was_measured(self):
        obj = {**self.OBJ, "measured": {"q1": {"warm_ms": 320.0, "median_ms": 400.0,
                                               "table": "copy1", "kind": "materialized"}}}
        rollup = cm.read_forecast({"kind": "rollup", "rows": 500}, self.ROW, obj)
        self.assertNotEqual(rollup["method"], "measured")
        copy = cm.read_forecast({"kind": "materialized", "rows": 45e6}, self.ROW, obj)
        self.assertEqual(copy["method"], "measured")

    def test_a_small_table_reads_in_table_read_ms_inside_its_band(self):
        f = cm.read_forecast({"kind": "rollup", "rows": 13_594}, self.ROW, self.OBJ)
        self.assertEqual((f["ms"], f["low"], f["high"]), (50.0, 36.0, 150.0))

    def test_an_unmeasured_large_table_is_forecast_no_faster_than_live(self):
        # A large rollup, or a stored copy whose rows nobody counted.
        for t in ({"kind": "rollup", "rows": 45e6}, {"kind": "materialized"}):
            f = cm.read_forecast(t, self.ROW, self.OBJ)
            self.assertEqual((f["ms"], f["high"]), (900.0, 900.0 * 30))
            self.assertIn("no gain assumed", f["method"])

    def test_a_large_stored_copy_is_forecast_from_its_rows_and_a_measured_read_speed(self):
        # 45 million rows at 64 million rows a second, plus one table read:
        # the 0.7 s a hosted deployment measured on such a copy.
        f = cm.read_forecast({"kind": "materialized", "rows": 45e6}, self.ROW, self.OBJ)
        self.assertEqual(f["ms"], round(self.OBJ["table_read_ms"] + 45e6 / 64e6 * 1000, 1))
        self.assertEqual((f["low"], f["high"]), (f["ms"] / 4, f["ms"] * 4))
        # A distinct count over the same copy reads far slower: 45 million rows
        # at 5 million a second, about 9 s rather than under one.
        d = cm.read_forecast({"kind": "materialized", "rows": 45e6}, {**self.ROW, "distinct_count": True},
                             self.OBJ)
        self.assertEqual(d["ms"], round(self.OBJ["table_read_ms"] + 45e6 / 5e6 * 1000, 1))
        self.assertGreater(d["ms"], 10 * f["ms"])
        self.assertFalse(cm.unmeasured_large({"kind": "materialized", "rows": 45e6}, [self.ROW], self.OBJ))
        self.assertTrue(cm.unmeasured_large({"kind": "materialized"}, [self.ROW], self.OBJ))


class Unmeasured(unittest.TestCase):
    ROW = {"qid": "a", "source": "s", "median_ms": 900.0, "count": 10, "tags": ["dashboard"],
           "query_cost_bytes": 2e9, "served_by": {"kind": "live"},
           "shape": {"sourceName": "s", "groupedBy": ["x"], "filteredBy": [], "measures": ["m"]}}
    OBJ = {"objective": "weighted_ms", "max_staleness_hours": 168.0, "max_build_ms_per_day": None,
           "max_usd_per_day": None, "usd_per_tb_scanned": 6.25, "table_read_ms": 50.0,
           "table_storage": "lake", "cache_hit_rate": {"dashboard": 0.2}}
    COPY = {"kind": "materialized", "source": "s", "name": "copy of s", "grain": [], "measures": []}

    def test_an_unmeasured_copy_is_forecast_at_todays_time_cache_included(self):
        base, _ = sim.score([self.ROW], [], self.OBJ, "b")
        copy, _ = sim.score([self.ROW], [self.COPY], self.OBJ, "c")
        self.assertEqual(copy["objective_after"], base["objective_after"])

    def test_the_search_never_picks_an_unmeasured_large_table_but_does_once_measured(self):
        got, _ = sim.choose([self.ROW], [self.COPY], self.OBJ)
        self.assertEqual(got, [])
        measured = {**self.OBJ, "measured": {"a": {"warm_ms": 300.0, "median_ms": 400.0,
                                                   "kind": "materialized"}}}
        got, _ = sim.choose([self.ROW], [self.COPY], measured)
        self.assertEqual([t["name"] for t in got], ["copy of s"])


class Budget(unittest.TestCase):
    def test_a_share_of_todays_cost_and_a_dollar_cap(self):
        self.assertIsNone(cm.within_budget(3.3, {"max_cost_vs_baseline": 1.1}, 3.0))
        self.assertIn("over 110%", cm.within_budget(3.4, {"max_cost_vs_baseline": 1.1}, 3.0))
        self.assertIn("max_usd_per_day", cm.within_budget(3.4, {"max_usd_per_day": 3.0}, None))
        # A cap set and the cost unknown: unpriced, not within budget.
        self.assertTrue(cm.within_budget(None, {"max_usd_per_day": 3.0}, None).startswith("unpriced: "))
        self.assertTrue(cm.within_budget(None, {"max_cost_vs_baseline": 1.1}, 3.0).startswith("unpriced: "))
        self.assertIsNone(cm.within_budget(None, {}, None))

    def test_with_no_budget_the_options_show_what_each_step_buys_and_the_cheapest(self):
        rows = [{"qid": "a", "source": "s", "median_ms": 900.0, "count": 10, "tags": ["dashboard"],
                 "query_cost_bytes": 2e9, "served_by": {"kind": "live"},
                 "shape": {"sourceName": "s", "groupedBy": ["x"], "filteredBy": [],
                           "measures": ["m"]}}]
        t = {"kind": "rollup", "source": "s", "grain": ["x"], "measures": ["m"], "tier": "hand",
             "rows": 500}
        obj = {"objective": "weighted_ms", "max_staleness_hours": 168.0, "max_build_ms_per_day": None,
               "max_usd_per_day": None, "usd_per_tb_scanned": 6.25, "table_read_ms": 50.0,
               "table_storage": "lake", "lake_usd_per_compute_hour": 2.4,
               "cache_hit_rate": {"dashboard": 0.2}}
        opts, _ = sim.options(rows, [t], obj, candidate=False)
        # An option that picks the same tables as another is one row, with
        # its other names in `also`.
        names = {n for o in opts for n in [o["option"], *(o.get("also") or [])]}
        self.assertTrue({"baseline", "fastest", "fastest-100", "fastest-110", "fastest-150",
                         "cheapest"} <= names)
        base = next(o for o in opts if o["option"] == "baseline")
        # 20% of the dashboard's runs come from the cache: free, and quick.
        self.assertAlmostEqual(base["usd_per_day"], round(8 * 2e9 / 1e12 * 6.25, 4))
        self.assertEqual(base["objective_after"], round(10 * (0.8 * 900 + 0.2 * 250), 1))


class BilledBytes(unittest.TestCase):
    def test_floor_only_on_a_warehouse_billed_by_bytes(self):
        import costmodel as cm
        by_bytes = {"usd_per_tib_scanned": 6.25}
        self.assertEqual(cm.billed_bytes(1000, by_bytes), cm.MIN_BYTES)
        self.assertEqual(cm.billed_bytes(0, by_bytes), 0)
        self.assertIsNone(cm.billed_bytes(None, by_bytes))
        self.assertEqual(cm.billed_bytes(1000, {"usd_per_compute_hour": 3.6}), 1000)

    def test_unreported_bytes_make_a_bill_by_bytes_unknown_not_cheaper(self):
        # A null queryCostBytes is "not reported" (always, through a proxy to
        # a host), never 0, so it is never priced at $0.
        import costmodel as cm
        live = [{"bytes": None, "count": 1, "cache": 0.0, "ms": 5},
                {"bytes": 2 ** 40, "count": 1, "cache": 0.0, "ms": 5}]
        usd, note = cm.warehouse_usd({"usd_per_tib_scanned": 6.25}, live, [], 1.0)
        self.assertIsNone(usd)
        self.assertIn("1 queries and 0 builds report no bytes, so the cost is not known", note)
        usd, _ = cm.warehouse_usd({"usd_per_tib_scanned": 6.25}, live[1:], [], 1.0)
        self.assertAlmostEqual(usd, 6.25)


class Measurements(unittest.TestCase):
    OBJ = {"table_read_ms": 50}

    def test_every_replay_is_kept_and_the_matching_one_used(self):
        import costmodel as cm
        roll = {"warm_ms": 40.0, "kind": "rollup", "table": "r1", "source": "obs"}
        copy = {"warm_ms": 9000.0, "kind": "materialized", "table": "c1", "source": "obs"}
        obj = {**self.OBJ, "measured": {"q": [roll, copy]}}
        got = cm.read_forecast({"kind": "materialized", "source": "obs"}, {"qid": "q", "median_ms": 900}, obj)
        self.assertEqual(got["ms"], 9000.0)

    def test_a_copy_of_another_source_does_not_vouch(self):
        import costmodel as cm
        copy = {"warm_ms": 300.0, "kind": "materialized", "table": "c1", "source": "observations"}
        obj = {**self.OBJ, "measured": {"q": [copy]}}
        got = cm.read_forecast({"kind": "materialized", "source": "fw"}, {"qid": "q", "median_ms": 900}, obj)
        self.assertTrue(got["method"].startswith("unmeasured"), got["method"])

    def test_the_same_id_with_other_text_is_another_query(self):
        import costmodel as cm
        copy = {"warm_ms": 300.0, "kind": "materialized", "source": "obs", "query": "run: obs -> a"}
        obj = {**self.OBJ, "measured": {"q": [copy]}}
        got = cm.read_forecast({"kind": "materialized", "source": "obs"},
                               {"qid": "q", "median_ms": 900, "query": "run: obs -> b"}, obj)
        self.assertTrue(got["method"].startswith("unmeasured"), got["method"])




class StoredReadDefaults(unittest.TestCase):
    """The defaults measured on a hosted stored copy of 302,560 rows
    (FeederWatch, 2026-12-03): a warm read of about 40 ms, and distinct
    counts at no less than 5 million rows a second."""

    def test_a_302k_row_distinct_count_is_forecast_faster_stored_than_live(self):
        import costmodel as cm
        sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent / "eval-answer" / "scripts"))
        import config
        obj = {"table_read_ms": config.BUILTIN[("performance", "table_read_ms")]}
        self.assertEqual(obj["table_read_ms"], 40.0)
        self.assertEqual(cm.STORED_DISTINCT_ROWS_PER_SECOND, 5_000_000)
        table = {"kind": "materialized", "source": "checklists", "rows": 302_560}
        row = {"qid": "q", "median_ms": 500.0, "distinct_count": True}
        ms, how = cm.stored_read_ms(table, row, obj)
        self.assertLess(ms, 500.0)          # about 100 ms: 40 + 302,560 / 5,000,000 s
        self.assertAlmostEqual(ms, 100.5, places=1)
        self.assertIn("a distinct count", how)
        got = cm.read_forecast(table, row, {**obj, "small_table_rows": 100_000})
        self.assertLess(got["ms"], 500.0)
        # The old 220,000 rows a second forecast this read slower than live.
        old = cm.stored_read_ms(table, row, {**obj, "stored_distinct_rows_per_second": 220_000})[0]
        self.assertGreater(old, 500.0)

class ListPriceDialects(unittest.TestCase):
    def test_only_a_dialect_the_list_knows_is_list_priced(self):
        self.assertEqual(cm.not_priced_note({"duckdb"}), "not priced (DuckDB: no list price)")
        self.assertIsNone(cm.not_priced_note({"bigquery", "duckdb"}))
        # A dialect nobody could read keeps the old assumption, BigQuery's list.
        # A type nobody could read is never assumed to be BigQuery, whose list this is.
        for unknown in ({"duckdb", None}, {"bigquery", None}, {None}, None):
            self.assertIn("names the type of every connection", cm.not_priced_note(unknown))
            self.assertIsNone(cm.with_list_prices({}, unknown).get("usd_per_tib_scanned"))
        o = cm.with_list_prices({"objective": "latency"}, {"duckdb"})
        self.assertEqual((o["price_basis"], o["list_priced"], o.get("usd_per_tib_scanned")),
                         (None, None, None))
        self.assertEqual(cm.warehouse_usd(o, [{"count": 1, "ms": 5, "bytes": 1e9, "cache": 0}], [], 1),
                         (None, "not priced (DuckDB: no list price)"))
        # A price the set gives is still used, as a price card.
        o = cm.with_list_prices({"usd_per_compute_hour": 2.0}, {"duckdb"})
        self.assertEqual((o["price_basis"], o["not_priced"]), ("price_card", None))
        o = cm.with_list_prices({}, {"bigquery"})
        self.assertEqual((o["price_basis"], o["usd_per_tib_scanned"]), ("list_price", 6.25))


if __name__ == "__main__":
    unittest.main()
