#!/usr/bin/env python3
"""Tests for costmodel.py: each warehouse's bill, the lake's, and the read forecast."""
import pathlib
import sys
import random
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


class CostOrder(unittest.TestCase):
    """The order options are put in by cost, checked by its properties over many random sets of options."""

    def sets(self):
        rnd = random.Random(7)
        for _ in range(400):
            yield [{"usd_per_day": rnd.choice([None, rnd.randint(0, 6)]), "usd_known_per_day": rnd.choice([0, rnd.randint(0, 6)]),
                    "cost_unit": rnd.choice(["bytes", "bytes", "ms"]),
                    "warehouse_bytes_per_day": rnd.choice([None, rnd.randint(0, 6)]),
                    "warehouse_ms_per_day": rnd.choice([None, rnd.randint(0, 6), rnd.randint(0, 6)])}
                   for _ in range(rnd.randint(1, 7))], rnd

    @staticmethod
    def sign(x):
        return (x > 0) - (x < 0)

    def same(self, a, b):
        """Two orders of the same options are one order."""
        return all(self.sign(a[i] - a[j]) == self.sign(b[i] - b[j]) for i in range(len(a)) for j in range(i))

    def test_known_dollars_are_never_overturned(self):
        for os_, _ in self.sets():
            at = cm.cost_order(os_)
            for i, a in enumerate(os_):
                for j, b in enumerate(os_):
                    if None not in (a["usd_per_day"], b["usd_per_day"]):
                        self.assertEqual(self.sign(at[i] - at[j]), self.sign(a["usd_per_day"] - b["usd_per_day"]))

    def test_a_table_of_unknown_size_does_not_flip_two_priced_options(self):
        a, b = ({"usd_per_day": usd, "cost_unit": "bytes", "warehouse_bytes_per_day": None, "warehouse_ms_per_day": ms}
                for usd, ms in ((0.0024, 10.0), (0.0008, 90.0)))
        for ms in (None, 1.0, 50.0, 500.0):
            x = {**a, "usd_per_day": None, "warehouse_ms_per_day": ms}
            at = cm.cost_order([a, b, x])
            self.assertLess(at[1], at[0], ms)

    def test_none_goes_before_one_that_costs_no_more_than_its_known_part(self):
        for os_, _ in self.sets():
            at = cm.cost_order(os_)
            for i, x in enumerate(os_):
                for j, p in enumerate(os_):
                    if x["usd_per_day"] is None and p["usd_per_day"] is not None and p["usd_per_day"] <= x["usd_known_per_day"]:
                        self.assertGreater(at[i], at[j], (x, p))
                        self.assertEqual(cm.compared_in(x, p), "usd")

    def test_it_is_the_rule_as_written(self):
        """Against the rule done the slow way, one option at a time."""
        for os_, _ in self.sets():
            known, places = [cm.costs_known(o) for o in os_], []
            for unit in ("usd", "bytes", "ms"):
                new = [i for i in range(len(os_)) if next((u for u in ("usd", "bytes", "ms") if u in known[i]), None) == unit]
                spots = []
                for i in new:
                    start = 0 if unit == "usd" else max(
                        [n + 1 for n, p in enumerate(places) for j in p if known[j].get("usd", 99) <= cm.least_usd(os_[i])],
                        default=0)
                    at = next((n for n in range(start, len(places)) if any(
                        known[j].get(unit, -1) >= known[i][unit] for j in places[n])), len(places))
                    joins = at < len(places) and max(known[j].get(unit, -1) for j in places[at]) == known[i][unit]
                    spots.append(((at, 1 if joins else 0, 0 if joins else known[i][unit]), i))
                slots = {(n, 1, 0): list(p) for n, p in enumerate(places)}
                for spot, i in spots:
                    slots.setdefault(spot, []).append(i)
                places = [slots[k] for k in sorted(slots)]
            places += [[i for i in range(len(os_)) if not known[i]]]
            want = {i: n for n, p in enumerate(p for p in places if p) for i in p}
            self.assertEqual(cm.cost_order(os_), [want[i] for i in range(len(os_))], os_)

    def test_nothing_goes_before_an_option_that_costs_nothing(self):
        for os_, _ in self.sets():
            at = cm.cost_order(os_)
            for i in (i for i, o in enumerate(os_) if o["usd_per_day"] == 0):
                self.assertEqual(at[i], 0)

    def test_an_option_less_known_never_changes_the_order_of_the_others(self):
        for os_, rnd in self.sets():
            before = cm.cost_order(os_)
            unpriced = {"usd_per_day": None, "cost_unit": "ms", "warehouse_ms_per_day": rnd.choice([None, rnd.randint(0, 6)])}
            self.assertTrue(self.same(before, cm.cost_order([*os_, unpriced])[:-1]))
            priced = [{**o, "usd_per_day": 3 if o["usd_per_day"] is None else o["usd_per_day"]} for o in os_]
            for x in (unpriced, {**unpriced, "cost_unit": "bytes", "warehouse_bytes_per_day": rnd.randint(0, 6)}):
                self.assertTrue(self.same(cm.cost_order(priced), cm.cost_order([*priced, x])[:-1]))

    def test_the_order_they_are_given_in_does_not_matter(self):
        for os_, rnd in self.sets():
            to = list(range(len(os_)))
            rnd.shuffle(to)
            got = cm.cost_order([os_[i] for i in to])
            self.assertTrue(self.same([cm.cost_order(os_)[i] for i in to], got))

    def test_an_unpriced_option_is_placed_by_a_number_it_shares(self):
        """It is ahead of a priced one only when it, or one placed between them, costs no more in a unit both have;
        so an option with no price is first exactly when it costs least in that unit, and last when it costs most."""
        priced = [{"usd_per_day": n, "cost_unit": "bytes", "warehouse_bytes_per_day": n * 10, "warehouse_ms_per_day": n}
                  for n in (1, 2, 3)]
        for bytes_, place in ((5, 0), (15, 1), (25, 2), (35, 3)):
            x = {"usd_per_day": None, "cost_unit": "bytes", "warehouse_bytes_per_day": bytes_, "warehouse_ms_per_day": 0}
            self.assertEqual(cm.cost_order([*priced, x])[-1], place)
        for ms, place in ((0.5, 0), (2.5, 2), (9, 3)):
            x = {"usd_per_day": None, "cost_unit": "ms", "warehouse_bytes_per_day": None, "warehouse_ms_per_day": ms}
            self.assertEqual(cm.cost_order([*priced, x])[-1], place)

    def test_with_no_price_it_is_the_fewest_bytes_and_with_no_bytes_the_least_time(self):
        for os_, _ in self.sets():
            bare = [{**o, "usd_per_day": None} for o in os_]
            by_bytes = [{**o, "cost_unit": "bytes", "warehouse_bytes_per_day": o["warehouse_bytes_per_day"] or 0} for o in bare]
            by_ms = [{**o, "cost_unit": "ms", "warehouse_ms_per_day": o["warehouse_ms_per_day"] or 0} for o in bare]
            for xs, key in ((by_bytes, "warehouse_bytes_per_day"), (by_ms, "warehouse_ms_per_day")):
                self.assertTrue(self.same([x[key] for x in xs], cm.cost_order(xs)))

    def test_one_with_nothing_known_is_last_and_compared_with_none(self):
        blank = {"usd_per_day": None, "cost_unit": "bytes", "warehouse_bytes_per_day": None, "warehouse_ms_per_day": None}
        known = {**blank, "warehouse_ms_per_day": 9.0}
        self.assertEqual(cm.cost_order([blank, known, blank]), [1, 0, 1])
        self.assertIsNone(cm.compared_in(blank, known))


class Ranges(unittest.TestCase):
    def test_reads_that_pay_for_a_build(self):
        # A build of 10 against a read that saves 5 to 4: two to two and a half.
        self.assertEqual(cm.break_even((10, 10), 6, (1, 2)), (2.0, 2.5))
        self.assertEqual(cm.break_even((10, None), 6, (1, 1)), (2.0, None))
        # A read of the whole table would save nothing: the most is unknown.
        self.assertEqual(cm.break_even((10, 10), 6, (1, 6)), (2.0, None))
        # A read never cheaper than the live run: no number of reads pays.
        self.assertEqual(cm.break_even((10, 10), 1, (1, 6)), (cm.math.inf, cm.math.inf))
        self.assertEqual(cm.break_even((None, None), 6, (1, 1)), (None, None))
        self.assertEqual(cm.break_even((10, 10), None, (1, 1)), (None, None))

    def test_whether_the_reads_there_are_pay(self):
        need = (1.8, 5.1)
        self.assertEqual([cm.pays(r, need) for r in (0, 1.7, 3.6, 5.1, None)],
                         ["no", "no", "about even", "yes", None])
        # Enough for the least it needs, and nobody knows the most: unknown, not even.
        self.assertIsNone(cm.pays(100, (1.8, None)))
        self.assertIsNone(cm.pays(3, (None, None)))

    def test_a_warehouse_that_runs_for_nothing_else_wakes_for_each_run(self):
        # 10 s, then 20 s later 5 s, then an hour later 1 s; it suspends after 60 s and bills at least 100 s.
        runs = ((0.0, 10.0), (20.0, 5.0), (3600.0, 1.0))
        self.assertEqual(cm.awake_seconds(runs, 60, 100), 100 + 100)
        self.assertEqual(cm.awake_seconds(runs, 60, 10), 85 + 61)
        self.assertEqual(cm.awake_seconds((), 60, 100), 0.0)

    def test_uptime_has_two_bounds(self):
        obj = {"warehouse_billing": "uptime", "usd_per_compute_hour": 3.6, "auto_suspend_seconds": 60}
        low, high, how = cm.uptime_bounds(obj, [q(10, 2000)], [{"ms": 5000, "bytes": None}], 1)
        # Already running: 20 s of queries and 5 s of build. Alone: 10 wakes of 62 s and one of 65 s.
        self.assertAlmostEqual(low, 25 / 1000)
        self.assertAlmostEqual(high, (620 + 65) / 1000)
        self.assertIn("not known", how)
        # The log says all ten ran within a second of each other: one wake.
        timed = {**q(10, 2000), "at": tuple(float(i) / 10 for i in range(10)), "at_days": 1}
        _, high, how = cm.uptime_bounds(obj, [timed], [], 1)
        self.assertAlmostEqual(high, (0.9 + 2 + 60) / 1000)
        self.assertIn("log", how)
        # A query the result cache always answers wakes nothing; one it answers at times costs at most either count.
        self.assertEqual(cm.uptime_bounds(obj, [{**timed, "cache": 1.0}], [], 1)[:2], (0.0, 0.0))
        _, high, how = cm.uptime_bounds(obj, [{**timed, "cache": 0.9}], [], 1)
        self.assertAlmostEqual(high, 62 / 1000)
        self.assertIn("do not say which runs the result cache answered", how)
        self.assertEqual(cm.uptime_bounds({"warehouse_billing": "uptime"}, [q(1, 1)], [], 1)[:2], (None, None))
        # A day has 24 hours, however many runs.
        self.assertAlmostEqual(cm.uptime_bounds(obj, [q(10_000, 2000)], [], 1)[1], 86.4)

    def test_the_free_allowance_and_the_minimum_for_each_table(self):
        obj = {"usd_per_tib_scanned": 6.0, "warehouse_billing": "bytes"}
        tib = 2 ** 40
        day = [{"count": 1, "ms": 1, "bytes": tib / 10, "cache": 0.0}]     # 3 TiB in 30 days
        self.assertAlmostEqual(cm.warehouse_usd(obj, day, [], 1)[0] * 30, 18.0)
        self.assertAlmostEqual(cm.warehouse_usd({**obj, "free_tib_per_month": 1}, day, [], 1)[0] * 30, 12.0)
        self.assertEqual(cm.warehouse_usd({**obj, "free_tib_per_month": 5}, day, [], 1)[0], 0.0)
        self.assertEqual(cm.billed_bytes(1, obj, 3), 3 * 10 * 2 ** 20)
        self.assertEqual(cm.billed_bytes(0, obj, 3), 0)


class NullIsUnknown(unittest.TestCase):
    """A time, a size or a price nobody gave is unknown, never 0
    (reference/latency-data.md)."""

    def test_an_unknown_time_or_an_unset_rate_prices_a_query_unknown(self):
        self.assertIsNone(cm.query_usd("lake", None, None, {"lake_usd_per_compute_hour": 2.0}))
        timed = {"warehouse_billing": "time", "usd_per_compute_hour": 3.6}
        self.assertIsNone(cm.query_usd("warehouse", None, None, timed))
        # Slots or compute units do not follow from seconds, so a rate does not price a query.
        self.assertIsNone(cm.query_usd("warehouse", 1000, None, timed))

    def test_bytes_with_no_per_byte_price_are_unknown_and_a_cache_hit_is_free(self):
        self.assertIsNone(cm.scan_usd(1e9, {}))
        self.assertEqual(cm.scan_usd(0, {}), 0.0)

    def test_a_warehouse_billed_by_compute_used_is_never_priced(self):
        usd, how = cm.warehouse_usd({"warehouse_billing": "time", "usd_per_compute_hour": 3.0}, [q(1, 1000)], [], 1)
        self.assertIsNone(usd)
        self.assertIn("do not follow from how long it runs", how)

    def test_a_build_with_no_time_makes_a_bill_by_uptime_unknown(self):
        obj = {"warehouse_billing": "uptime", "usd_per_compute_hour": 3.0}
        usd, how = cm.warehouse_usd(obj, [q(1, 1000)], [{"ms": None, "bytes": None}], 1)
        self.assertIsNone(usd)
        self.assertIn("the time of 1 build is not known", how)
        self.assertIsNotNone(cm.warehouse_usd(obj, [q(1, 1000)], [{"ms": 500, "bytes": None}], 1)[0])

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
        obj = {**self.OBJ, "stored_scan_rows_per_second": 64e6, "stored_distinct_rows_per_second": 5e6}
        f = cm.read_forecast({"kind": "materialized", "rows": 45e6}, self.ROW, obj)
        self.assertEqual(f["ms"], round(self.OBJ["table_read_ms"] + 45e6 / 64e6 * 1000, 1))
        self.assertEqual((f["low"], f["high"]), (f["ms"] / 4, f["ms"] * 4))
        # A distinct count over the same copy reads far slower: 45 million rows
        # at 5 million a second, about 9 s rather than under one.
        d = cm.read_forecast({"kind": "materialized", "rows": 45e6}, {**self.ROW, "distinct_count": True},
                             obj)
        self.assertEqual(d["ms"], round(self.OBJ["table_read_ms"] + 45e6 / 5e6 * 1000, 1))
        self.assertGreater(d["ms"], 10 * f["ms"])
        self.assertFalse(cm.unmeasured_large({"kind": "materialized", "rows": 45e6}, [self.ROW], obj))
        self.assertTrue(cm.unmeasured_large({"kind": "materialized"}, [self.ROW], obj))

    def test_a_large_copy_has_no_forecast_until_a_read_speed_is_measured_here(self):
        # The built-in distinct-count speed called this copy 9 s, and so slower than live.
        copy, distinct = {"kind": "materialized", "name": "copy of s", "rows": 45e6}, {**self.ROW, "distinct_count": True}
        f = cm.read_forecast(copy, distinct, self.OBJ)
        self.assertEqual(f["cannot_tell"], "how fast this target reads copy of s (45,000,000 rows) is not known: "
                                           "build it and measure")
        self.assertEqual(f["ms"], 900.0)
        # Each speed stands for itself: a measured scan says nothing about a distinct count.
        scan = {**self.OBJ, "stored_scan_rows_per_second": 64e6}
        self.assertTrue(cm.unmeasured_large(copy, [distinct], scan))
        self.assertFalse(cm.unmeasured_large(copy, [distinct, self.ROW], scan))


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
        def why(usd, obj, today=None, **more):
            cost = {"usd_per_day": usd, "cost_unit": "bytes", "warehouse_bytes_per_day": None, **more}
            [c] = cm.cost_checks(cost, {"warehouse_billing": "bytes", **obj}, {"usd_per_day": today})
            return c["status"], c["why"]
        self.assertEqual(why(3.3, {"max_cost_vs_baseline": 1.1}, 3.0), (cm.MEETS, None))
        self.assertEqual(why(3.4, {"max_cost_vs_baseline": 1.1}, 3.0),
                         (cm.OVER, "costs $3.4 a day against today's $3, over max_cost_vs_baseline (110% of today's cost)"))
        self.assertEqual(why(3.4, {"max_usd_per_day": 3.0}), (cm.OVER, "costs $3.4 a day, over max_usd_per_day $3"))
        # A cap set and the cost unknown: it cannot be checked, which is not a pass.
        status, said = why(None, {"max_usd_per_day": 3.0})
        self.assertEqual(status, cm.CANNOT_CHECK)
        self.assertIn("unpriced: max_usd_per_day $3 cannot be checked: its cost a day is unknown", said)
        self.assertEqual(why(None, {"max_cost_vs_baseline": 1.1}, 3.0)[0], cm.CANNOT_CHECK)
        self.assertEqual(cm.cost_checks({"usd_per_day": None}, {}), [])

    def test_a_range_that_crosses_a_limit_may_be_over_it(self):
        cost = {"usd_per_day_low": 0.04, "usd_per_day_high": 0.06, "warehouse_bytes_per_day_low": 8e9,
                "warehouse_bytes_per_day_high": None, "cost_unit": "bytes"}
        obj = {"warehouse_billing": "bytes", "max_usd_per_day": 0.05, "max_bytes_per_day": 9e9}
        usd, read = cm.cost_checks(cost, obj)
        self.assertEqual((usd["status"], read["status"]), (cm.MAY_BE_OVER, cm.CANNOT_CHECK))
        self.assertEqual(usd["why"], "costs $0.04 to $0.06 a day, so it may be over max_usd_per_day $0.05")
        self.assertIn("reads at least 8 GB a day. Fix: ", read["why"])
        # Over at its least is over, whatever its most.
        self.assertEqual(cm.cost_checks(cost, {"max_bytes_per_day": 7e9})[0]["status"], cm.OVER)

    def test_no_more_than_today_needs_no_price(self):
        """With no price: bytes where the cost is counted in them, else the time the database works."""
        now = {"warehouse_bytes_per_day": 10e9, "warehouse_ms_per_day": 5000.0}
        for unit, key, cost, want in (("bytes", "warehouse_bytes_per_day", 9e9, cm.MEETS),
                                      ("bytes", "warehouse_bytes_per_day", 11e9, cm.OVER),
                                      ("ms", "warehouse_ms_per_day", 9400.0, cm.OVER)):
            [c] = cm.cost_checks({"cost_unit": unit, key: cost}, {"max_cost_vs_baseline": 1.0}, now)
            self.assertEqual(c["status"], want)
        # A day within the free allowance costs $0, which is known: $0 is no more than it, and anything is over.
        for usd, want in ((0.0, cm.MEETS), (0.01, cm.OVER)):
            [c] = cm.cost_checks({"usd_per_day": usd, "lake": True}, {"max_cost_vs_baseline": 1.0, "warehouse_billing": "bytes"},
                                 {"usd_per_day": 0.0})
            self.assertEqual(c["status"], want)
            self.assertLess(c["over_by"], float("inf"))
        # What the managed lake does is in neither, so there it cannot be checked.
        [c] = cm.cost_checks({"cost_unit": "ms", "warehouse_ms_per_day": 1.0, "lake": True},
                             {"max_cost_vs_baseline": 1.0}, now)
        self.assertEqual(c["status"], cm.CANNOT_CHECK)
        # A fixed-cost database costs $0 more either way: its time is what is compared.
        [c] = cm.cost_checks({"cost_unit": "ms", "warehouse_ms_per_day": 6000.0, "usd_per_day": 0.0},
                             {"max_cost_vs_baseline": 1.0, "warehouse_billing": "fixed"}, {**now, "usd_per_day": 0.0})
        self.assertEqual(c["status"], cm.OVER)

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
        self.assertIn("the bytes of 1 query are not reported, so the cost is not known", note)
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
