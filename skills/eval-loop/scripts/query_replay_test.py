#!/usr/bin/env python3
"""Tests for query_replay.py: which queries replay, the rows hash, timing, the
comparison rule, and a whole replay against a stub server."""
import argparse
import contextlib
import http.server
import io
import json
import pathlib
import shutil
import sys
import tempfile
import threading
import unittest
import unittest.mock

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
import query_replay as qr  # noqa: E402
import publisher_rest  # noqa: E402
import run_index as ri  # noqa: E402
import export_run as ex  # noqa: E402


def answer_run(d: pathlib.Path, outcomes: dict, model_paths: dict | None = None) -> pathlib.Path:
    d.mkdir(parents=True)
    (d / "run.json").write_text(json.dumps({"runId": d.name, "phase": "baseline",
                                            "modelPath": "m.malloy", "status": "complete"}))
    ev = []
    for q, (verdict, query) in outcomes.items():
        ev.append({"kind": "attempt", "qid": q, "final_query": query, "final_givens": None,
                   "final_model_path": (model_paths or {}).get(q)})
        ev.append({"kind": "score", "qid": q, "verdict": verdict})
    (d / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in ev))
    return d


def result(qid, median, sha="s1", **kw):
    return {"qid": qid, "query": "run: t -> v", "givens": None, "median_ms": median,
            "rows_sha": sha, "error": None, **kw}


class Queries(unittest.TestCase):
    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def test_only_passing_cases_with_a_query_replay_at_their_own_model(self):
        run = answer_run(self.root / "a", {
            "p1": ("match", "run: orders -> by_month"),
            "p2": ("match", None),
            "f1": ("no_match", "run: orders -> x"),
            "n1": ("near_match", "run: orders -> y"),
            "p3": ("match", "run: items -> z")}, {"p3": "other.malloy"})
        got = {q["qid"]: (q["modelPath"], q["source"]) for q in qr.queries_from(run, "m.malloy")}
        self.assertEqual(got, {"p1": ("m.malloy", "orders"), "p3": ("other.malloy", "items")})

    def test_a_replay_of_a_replay_runs_the_same_queries(self):
        d = self.root / "r"
        d.mkdir()
        (d / "run.json").write_text(json.dumps({"phase": "query-replay"}))
        (d / "results.jsonl").write_text(json.dumps(
            {"qid": "q", "query": "run: a -> b", "givens": {"g": 1}, "modelPath": "m.malloy",
             "source": "a", "median_ms": 3}) + "\n")
        self.assertEqual(qr.queries_from(d, None), [
            {"qid": "q", "tags": None, "query": "run: a -> b", "givens": {"g": 1},
             "modelPath": "m.malloy", "count": 1, "source": "a"}])

    def test_source_of(self):
        self.assertEqual(qr.source_of("  run: order_items -> {\n group_by: x }"), "order_items")
        self.assertEqual(qr.source_of("source: oi is order_items extend {\n dimension: d is 1\n}\n"
                                      "run: oi -> { aggregate: c is count() }"), "order_items")
        # A local source over a connection is its own: there is nothing served to name.
        self.assertEqual(qr.source_of("source: t is duckdb.table('x')\nrun: t -> { select: * }"), "t")
        self.assertIsNone(qr.source_of(None))


class Rows(unittest.TestCase):
    def test_order_and_last_digit_float_noise_do_not_change_the_hash(self):
        a = [{"c": "x", "v": 0.1 + 0.2}, {"c": "y", "v": 2}]
        b = [{"v": 2, "c": "y"}, {"c": "x", "v": 0.3}]
        self.assertEqual(qr.rows_sha(a), qr.rows_sha(b))

    def test_a_real_difference_changes_it(self):
        self.assertNotEqual(qr.rows_sha([{"v": 0.3}]), qr.rows_sha([{"v": 0.31}]))
        self.assertNotEqual(qr.rows_sha([{"v": 1}]), qr.rows_sha([{"v": 1}, {"v": 1}]))

    def test_a_whole_number_is_the_same_value_as_an_int_or_a_float(self):
        # A rollup summing in another order lands 9212760 where the live
        # query returned 9212760.0, or 9212759.999999 where it returned 9212760.
        self.assertEqual(qr.rows_sha([{"s": 9212760.0}]), qr.rows_sha([{"s": 9212760}]))
        self.assertEqual(qr.rows_sha([{"s": 9212759.99999999}]), qr.rows_sha([{"s": 9212760}]))
        self.assertNotEqual(qr.rows_sha([{"s": 9212761}]), qr.rows_sha([{"s": 9212760}]))


class Timing(unittest.TestCase):
    def a(self, repeats=3):
        return unittest.mock.Mock(publisher="http://h", environment="e", package="p",
                                  timeout=5, repeats=repeats)

    def calls(self, times, bytes_):
        it = iter(zip(times, bytes_))
        def one(*a, **k):
            ms, b = next(it)
            return {"rows": [{"n": 1}], "error": None, "executionTimeMs": ms, "servedFrom": None,
                    "queryCostBytes": b, "roundTripMs": 50,
                    "path": {"servedBy": {"kind": "live"}}}
        return one

    def test_when_the_result_cache_answers_the_repeats_the_first_call_is_the_query(self):
        with unittest.mock.patch.object(qr, "timed_query", side_effect=self.calls([850, 240, 260, 250],
                                                                                   [2_000_000_000, 0, 0, 0])):
            row = qr.time_one({"qid": "q", "query": "x", "modelPath": "m"}, self.a(), None)
        self.assertEqual((row["median_ms"], row["cached_median_ms"], row["query_cost_bytes"],
                          row["result_cache"]), (850, 250, 2_000_000_000, "repeats"))

    def test_a_query_the_cache_answered_every_time_is_marked_and_not_passed_off_as_timed(self):
        with unittest.mock.patch.object(qr, "timed_query", side_effect=self.calls([250, 240, 260, 250],
                                                                                   [0, 0, 0, 0])):
            row = qr.time_one({"qid": "q", "query": "x", "modelPath": "m"}, self.a(), None)
        self.assertEqual((row["median_ms"], row["result_cache"]), (250, "every call"))
        self.assertEqual(qr.summarize([row], None)["cached_every_call"], ["q"])

    def test_bytes_not_reported_are_never_read_as_zero(self):
        # Through a proxy to a host every queryCostBytes is null: not
        # reported. A null must not look like a cache hit (0 bytes), and a
        # total over nothing reported is unknown, not 0.
        with unittest.mock.patch.object(qr, "timed_query", side_effect=self.calls([900, 400, 420, 410],
                                                                                   [None] * 4)):
            row = qr.time_one({"qid": "q", "query": "x", "modelPath": "m"}, self.a(), None)
        self.assertNotIn("result_cache", row)
        self.assertEqual(row["median_ms"], 410)
        s = qr.summarize([row], None)
        self.assertEqual((s["cost_bytes"], s["weighted_cost_bytes"], s["cost_bytes_unreported"]),
                         (None, None, 1))
        other = {**row, "qid": "r", "query_cost_bytes": 10, "count": 3}
        s = qr.summarize([row, other], None)
        self.assertEqual((s["cost_bytes"], s["weighted_cost_bytes"], s["cost_bytes_unreported"]), (10, 30, 1))

    def test_a_query_that_reads_bytes_every_time_is_timed_as_before(self):
        with unittest.mock.patch.object(qr, "timed_query", side_effect=self.calls([900, 400, 420, 410],
                                                                                   [5, 5, 5, 5])):
            row = qr.time_one({"qid": "q", "query": "x", "modelPath": "m"}, self.a(), None)
        self.assertEqual((row["median_ms"], row.get("result_cache")), (410, None))

    def test_a_cold_replay_sends_each_call_a_new_always_true_filter_and_times_every_call(self):
        a = self.a()
        a.cold = True
        with unittest.mock.patch.object(qr, "timed_query", side_effect=self.calls(
                [900, 880, 940, 910], [2_000_000_000] * 4)) as tq:
            row = qr.time_one({"qid": "q", "query": "run: a -> b", "modelPath": "m"}, a, None)
        sent = [c.args[4] for c in tq.call_args_list]
        # The warm-up goes as written; the timed calls each get a new filter.
        self.assertEqual(sent[0], "run: a -> b")
        self.assertEqual(len(set(sent[1:])), 3)
        for text in sent[1:]:
            self.assertRegex(text, r"^run: a -> b \+ \{ where: '(cold-[A-Za-z0-9-]+)' = '\1' \}$")
        # No call is taken for the cache: every timed call is the query's own.
        self.assertEqual((row["median_ms"], row["timing"], row.get("result_cache")),
                         (910, "cold: server", None))
        self.assertEqual(row["cost_bytes_calls"], [2_000_000_000] * 3)

    def test_a_cold_replay_sends_a_query_a_table_answered_as_written(self):
        a = self.a()
        a.cold = True
        answer = {"rows": [{"n": 1}], "error": None, "executionTimeMs": 40, "servedFrom": "storage",
                  "queryCostBytes": None, "roundTripMs": 60,
                  "path": {"servedBy": {"kind": "rollup", "tableId": "t1"}}}
        with unittest.mock.patch.object(qr, "timed_query", return_value=answer) as tq:
            row = qr.time_one({"qid": "q", "query": "run: a -> b", "modelPath": "m"}, a, None)
        self.assertEqual({c.args[4] for c in tq.call_args_list}, {"run: a -> b"})
        self.assertEqual(row["timing"], "server")

    def test_the_warm_up_is_dropped_and_the_median_kept(self):
        times = iter([900, 10, 30, 20])
        calls = lambda *a, **k: {"rows": [{"n": 1}], "error": None, "executionTimeMs": next(times),
                                 "servedFrom": None, "queryCostBytes": None, "roundTripMs": 50}
        with unittest.mock.patch.object(qr, "timed_query", side_effect=calls) as tq:
            row = qr.time_one({"qid": "q", "query": "run: a -> b", "modelPath": "m"}, self.a(), "1.0.0")
        self.assertEqual(tq.call_count, 4)
        self.assertEqual(tq.call_args.kwargs["version"], "1.0.0")
        self.assertEqual((row["median_ms"], row["max_ms"], row["timing"]), (20, 30, "server"))
        self.assertEqual(row["served_from"], ["none"])
        self.assertFalse(row["unstable_rows"])

    def test_an_older_server_falls_back_to_the_round_trip_and_says_so(self):
        trips = iter([1, 7, 9, 8])
        calls = lambda *a, **k: {"rows": [], "error": None, "executionTimeMs": None,
                                 "servedFrom": None, "queryCostBytes": None,
                                 "roundTripMs": next(trips)}
        with unittest.mock.patch.object(qr, "timed_query", side_effect=calls):
            row = qr.time_one({"qid": "q", "query": "x", "modelPath": "m"}, self.a(), None)
        self.assertEqual((row["median_ms"], row["timing"]), (8, "roundTrip"))

    def test_rows_that_move_between_calls_mark_the_query_unstable(self):
        rows = iter([[{"n": 1}], [{"n": 2}], [{"n": 1}], [{"n": 1}]])
        calls = lambda *a, **k: {"rows": next(rows), "error": None, "executionTimeMs": 5,
                                 "servedFrom": None, "queryCostBytes": None, "roundTripMs": 6}
        with unittest.mock.patch.object(qr, "timed_query", side_effect=calls):
            row = qr.time_one({"qid": "q", "query": "x", "modelPath": "m"}, self.a(), None)
        self.assertTrue(row["unstable_rows"])

    def test_an_error_on_any_call_is_the_row(self):
        res = iter([None, "HTTP 400: bad", None, None])
        calls = lambda *a, **k: {"rows": [], "error": next(res), "executionTimeMs": 5,
                                 "servedFrom": None, "queryCostBytes": None, "roundTripMs": 6}
        with unittest.mock.patch.object(qr, "timed_query", side_effect=calls):
            row = qr.time_one({"qid": "q", "query": "x", "modelPath": "m"}, self.a(), None)
        self.assertEqual((row["error"], row["median_ms"]), ("HTTP 400: bad", None))


# Path reports as Publisher 0.18.1 returned them for a package with two rollups
# on `total_sales`, at (category) and (category, region).
ROLLUP_PATH = {"query": {"sourceName": "order_items", "groupedBy": ["category"], "filteredBy": [],
                         "measures": ["total_sales"]},
               "servedBy": {"kind": "rollup", "origin": "rollup", "tableId": "632f", "tier": "database"},
               "considered": [{"tableId": "632f", "kind": "rollup", "origin": "rollup",
                               "outcome": "used"}],
               "notConsidered": [], "warnings": []}
LIVE_PATH = {"query": {"sourceName": "order_items", "groupedBy": [], "filteredBy": [],
                       "measures": ["total_sales", "total_margin"]},
             "servedBy": {"kind": "live"},
             "considered": [{"tableId": "632f", "kind": "rollup", "origin": "rollup",
                             "outcome": "skipped", "reason": "MISSING_FIELD",
                             "detail": "the query aggregates `total_margin`, which the rollup does not store"},
                            {"tableId": "bfdf", "kind": "rollup", "origin": "rollup",
                             "outcome": "skipped", "reason": "MISSING_FIELD",
                             "detail": "the query aggregates `total_margin`, which the rollup does not store"}],
             "notConsidered": [], "warnings": []}


class PathReport(unittest.TestCase):
    def a(self):
        return unittest.mock.Mock(publisher="http://h", environment="e", package="p",
                                  timeout=5, repeats=2)

    def timed(self, paths):
        it = iter(paths)
        return lambda *a, **k: {"rows": [{"n": 1}], "error": None, "executionTimeMs": 5,
                                "servedFrom": "database", "queryCostBytes": None,
                                "path": next(it), "roundTripMs": 6}

    def test_a_rollup_answer_is_recorded_with_its_table_and_the_query_shape(self):
        with unittest.mock.patch.object(qr, "timed_query", side_effect=self.timed([ROLLUP_PATH] * 3)):
            row = qr.time_one({"qid": "q", "query": "run: oi -> by_category", "modelPath": "m",
                               "source": "oi"}, self.a(), None)
        self.assertEqual(row["served_by"], {"kind": "rollup", "tableId": "632f", "origin": "rollup",
                                            "tier": "database"})
        self.assertTrue(row["served_by_stable"])
        self.assertEqual(row["skipped"], [])
        self.assertEqual(row["shape"]["groupedBy"], ["category"])
        # The router's source wins over the name read off the query text.
        self.assertEqual(row["source"], "order_items")

    def test_a_live_answer_keeps_each_skip_reason_once_with_its_detail(self):
        with unittest.mock.patch.object(qr, "timed_query", side_effect=self.timed([LIVE_PATH] * 3)):
            row = qr.time_one({"qid": "q", "query": "x", "modelPath": "m"}, self.a(), None)
        self.assertEqual(row["served_by"], {"kind": "live"})
        self.assertEqual([(s["tableId"], s["reason"]) for s in row["skipped"]],
                         [("632f", "MISSING_FIELD"), ("bfdf", "MISSING_FIELD")])
        self.assertIn("total_margin", row["skipped"][0]["detail"])

    def test_answers_that_change_table_between_calls_are_not_stable(self):
        with unittest.mock.patch.object(qr, "timed_query",
                                        side_effect=self.timed([LIVE_PATH, ROLLUP_PATH, LIVE_PATH])):
            row = qr.time_one({"qid": "q", "query": "x", "modelPath": "m"}, self.a(), None)
        self.assertFalse(row["served_by_stable"])

    def test_a_server_with_no_path_report_is_unknown_not_live(self):
        with unittest.mock.patch.object(qr, "timed_query", side_effect=self.timed([None] * 3)):
            row = qr.time_one({"qid": "q", "query": "x", "modelPath": "m"}, self.a(), None)
        self.assertEqual(row["served_by"], {"kind": None})
        self.assertIsNone(row["shape"])

    def test_the_summary_counts_what_answered_and_the_time_still_live(self):
        rows = [{"qid": "a", "source": "oi", "median_ms": 5, "count": 10,
                 "served_by": {"kind": "rollup"}, "served_from": ["database"]},
                {"qid": "b", "source": "oi", "median_ms": 100, "count": 2,
                 "served_by": {"kind": "live"}, "served_from": ["none"]},
                {"qid": "c", "source": "oi", "median_ms": 7, "count": 1,
                 "served_by": {"kind": None}, "served_from": ["none"]}]
        s = qr.summarize(rows, None)
        self.assertEqual(s["answered_by"], {"live": 1, "rollup": 1, "unknown": 1})
        self.assertEqual(s["by_source"]["oi"]["weighted_ms"], 257)
        self.assertEqual(s["by_source"]["oi"]["live_weighted_ms"], 200)


# A path report as simulated materialization returns it (docs/materialization.md,
# "Simulated materialization"): the router picks the rollup, which was never
# built, so the rows and the time come from live.
SIMULATED_PATH = {**ROLLUP_PATH, "servedBy": {**ROLLUP_PATH["servedBy"], "mode": "simulated",
                                              "measuredOn": "live"}}
BUILT_PATH = {**ROLLUP_PATH, "servedBy": {**ROLLUP_PATH["servedBy"], "mode": "local",
                                          "measuredOn": "table"}}


class Simulated(PathReport):
    def test_a_simulated_table_is_recorded_and_its_time_is_not_the_tables(self):
        with unittest.mock.patch.object(qr, "timed_query",
                                        side_effect=self.timed([SIMULATED_PATH] * 3)):
            row = qr.time_one({"qid": "q", "query": "run: oi -> by_category", "modelPath": "m"},
                              self.a(), None)
        self.assertEqual(row["served_by"], {"kind": "rollup", "tableId": "632f", "origin": "rollup",
                                            "tier": "database", "mode": "simulated",
                                            "measuredOn": "live"})
        self.assertIs(row["table_time"], False)
        self.assertEqual(row["timing"], "live, not the table's (measuredOn: live): server")

    def test_a_built_table_and_an_older_server_time_the_table(self):
        with unittest.mock.patch.object(qr, "timed_query", side_effect=self.timed([BUILT_PATH] * 3)):
            built = qr.time_one({"qid": "q", "query": "x", "modelPath": "m"}, self.a(), None)
        with unittest.mock.patch.object(qr, "timed_query", side_effect=self.timed([ROLLUP_PATH] * 3)):
            older = qr.time_one({"qid": "q", "query": "x", "modelPath": "m"}, self.a(), None)
        with unittest.mock.patch.object(qr, "timed_query", side_effect=self.timed([LIVE_PATH] * 3)):
            live = qr.time_one({"qid": "q", "query": "x", "modelPath": "m"}, self.a(), None)
        self.assertEqual((built["table_time"], older["table_time"], live["table_time"]),
                         (True, True, None))
        self.assertEqual(built["timing"], "server")

    def test_the_summary_lists_tables_not_timed_and_the_mode(self):
        rows = [{"qid": "a", "source": "oi", "median_ms": 900, "served_from": ["database"],
                 "served_by": {"kind": "rollup", "mode": "simulated", "measuredOn": "live"},
                 "table_time": False},
                {"qid": "b", "source": "oi", "median_ms": 100, "served_from": ["none"],
                 "served_by": {"kind": "live"}, "table_time": None}]
        self.assertEqual(qr.summarize(rows, None)["table_not_timed"], ["a"])
        self.assertEqual(qr.materialization_mode({}, rows), "simulated")
        # The package's status says first.
        self.assertEqual(qr.materialization_mode({"mode": "local"}, rows), "local")
        self.assertIsNone(qr.materialization_mode({}, rows[1:]))

    def test_a_comparison_does_not_call_a_simulated_table_faster(self):
        old = [result("a", 1000), result("b", 1000)]
        new = [{**result("a", 990), "table_time": False}, result("b", 200)]
        c = qr.compare(old, new, band=0.2, min_delta_ms=10)
        self.assertEqual(c["not_timed"], ["a"])
        self.assertEqual([e["qid"] for e in c["faster"]], ["b"])
        self.assertEqual((c["total_before_ms"], c["total_after_ms"]), (1000, 200))
        self.assertIn("speed not compared, the table was routed to but timed on live (simulated): a",
                      "\n".join(qr.fmt_compare(c, "x", "y")))


class Compare(unittest.TestCase):
    def test_band_and_floor(self):
        old = [result("fast", 1000), result("slow", 100), result("same", 1000),
               result("tiny", 2)]
        new = [result("fast", 200), result("slow", 200), result("same", 1100),
               result("tiny", 6)]
        c = qr.compare(old, new, band=0.2, min_delta_ms=10)
        self.assertEqual([e["qid"] for e in c["faster"]], ["fast"])
        self.assertEqual([e["qid"] for e in c["slower"]], ["slow"])
        # 10% is inside the band; 2 -> 6 ms is x3 but under the 10 ms floor.
        self.assertEqual(c["within_band"], 2)
        self.assertEqual((c["total_before_ms"], c["total_after_ms"]), (2102, 1506))
        self.assertFalse(c["blocked"])

    def test_two_replays_of_one_version_say_how_large_the_noise_is(self):
        old = [result("a", 1000), result("b", 100), result("tiny", 2)]
        new = [result("a", 1270), result("b", 95), result("tiny", 6)]
        c = qr.compare(old, new, band=0.2, min_delta_ms=10)
        self.assertEqual((c["swing"], c["swing_qid"]), (0.27, "a"))
        self.assertNotIn("noise", "\n".join(qr.fmt_compare(c, "x", "y")))
        said = "\n".join(qr.fmt_compare({**c, "sameVersion": True}, "x", "y"))
        self.assertIn("the largest move is 27% (a). Set [performance] latency_band at least "
                      "that high; it is 20%", said)

    def test_changed_rows_and_new_errors_block_and_are_not_timed(self):
        old = [result("a", 100, "s1"), result("b", 100), result("c", 100, "s1", unstable_rows=True),
               result("d", 100)]
        new = [result("a", 10, "s2"), result("b", None, None, error="HTTP 500"),
               result("c", 100, "s9"), {**result("d", 10), "query": "run: t -> other"}]
        c = qr.compare(old, new, band=0.2)
        self.assertEqual((c["rows_changed"], c["broke"], c["unstable"], c["query_changed"]),
                         (["a"], ["b"], ["c"], ["d"]))
        self.assertEqual(c["faster"], [])
        self.assertTrue(c["blocked"])
        self.assertIn("BLOCKED", "\n".join(qr.fmt_compare(c, "x", "y")))


class SameData(unittest.TestCase):
    """Same answers is judged on the same data: a stored copy holds its
    source as of its build, so rows that differ because the source moved
    since the baseline are not a changed answer."""

    def test_a_changed_answer_on_data_that_did_not_move_blocks(self):
        old = [result("a", 2000, "s1", source="orders")]
        new = [result("a", 100, "s2", source="orders")]
        c = qr.compare(old, new, band=0.2, moved=qr.data_moved({"orders": 500}, {"orders": 500}))
        self.assertEqual((c["rows_changed"], c["data_moved"], c["blocked"]), (["a"], [], True))

    def test_other_rows_on_a_source_whose_data_moved_do_not_block_and_are_named(self):
        old = [result("a", 2000, "s1", source="orders"), result("b", 2000, "s1", source="users")]
        new = [result("a", 100, "s2", source="orders"), result("b", 100, "s2", source="users")]
        moved = qr.data_moved({"orders": 500, "users": 9}, {"orders": 520, "users": 9})
        self.assertEqual(moved, {"orders": [500, 520]})
        c = qr.compare(old, new, band=0.2, moved=moved)
        # orders moved: undecided, still timed. users did not: its changed answer blocks.
        self.assertEqual((c["data_moved"], c["rows_changed"], c["blocked"]), (["a"], ["b"], True))
        self.assertEqual([e["qid"] for e in c["faster"]], ["a"])
        said = "\n".join(qr.fmt_compare(c, "x", "y"))
        self.assertIn("orders held 500 rows then and 520 now", said)
        self.assertIn("not a changed answer, and not a confirmed one", said)

    def test_a_source_that_could_not_be_counted_is_not_assumed_to_have_moved(self):
        self.assertEqual(qr.data_moved({"orders": None}, {"orders": 520}), {})
        self.assertEqual(qr.data_moved(None, {"orders": 520}), {})

    def test_each_source_is_counted_once_as_the_replay_read_it(self):
        a = unittest.mock.Mock(publisher="http://h", environment="e", package="p", timeout=5)
        rows = [{"qid": "q1", "source": "orders", "modelPath": "m.malloy", "error": None},
                {"qid": "q2", "source": "orders", "modelPath": "m.malloy", "error": None},
                {"qid": "q3", "source": "users", "modelPath": "u.malloy", "error": "HTTP 500"}]
        with unittest.mock.patch.object(qr.publisher_rest, "timed_query",
                                        return_value={"rows": [{"rows__": 42}], "error": None}) as tq:
            self.assertEqual(qr.source_rows(a, rows, "1.0.0"), {"orders": 42})
        self.assertEqual(tq.call_count, 1)
        self.assertEqual(tq.call_args.args[4], "run: orders -> { aggregate: rows__ is count() }")
        with unittest.mock.patch.object(qr.publisher_rest, "timed_query",
                                        return_value={"rows": [], "error": "HTTP 403"}):
            self.assertEqual(qr.source_rows(a, rows, None), {"orders": None})


class StubPublisher(http.server.BaseHTTPRequestHandler):
    bodies: list = []
    rows = [{"category": "a", "n": 1}]
    fail = False

    def log_message(self, *a):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        StubPublisher.bodies.append(body)
        if StubPublisher.fail:
            self.send_response(500)
            self.end_headers()
            self.wfile.write(b'{"message": "down"}')
            return
        result = {"schema": {"fields": [{"name": k} for k in self.rows[0]]},
                  "data": {"array_value": [{"kind": "record_cell", "record_value": [
                      {"number_value": v} if isinstance(v, (int, float)) else {"string_value": v}
                      for v in r.values()]} for r in self.rows]}}
        out = json.dumps({"result": json.dumps(result), "executionTimeMs": 12,
                          "servedFrom": "storage", "queryCostBytes": None}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(out)


class Rest(unittest.TestCase):
    def test_timed_query_pins_the_version_and_reads_the_timings(self):
        srv = http.server.HTTPServer(("127.0.0.1", 0), StubPublisher)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            StubPublisher.bodies = []
            r = publisher_rest.timed_query(f"http://127.0.0.1:{srv.server_port}", "e", "p",
                                           "m.malloy", "run: t -> v", version="1.0.1",
                                           givens={"region": "west"})
        finally:
            srv.shutdown()
            srv.server_close()
        self.assertEqual(StubPublisher.bodies[0]["versionId"], "1.0.1")
        self.assertEqual(StubPublisher.bodies[0]["givens"], {"region": "west"})
        self.assertEqual((r["error"], r["executionTimeMs"], r["servedFrom"], r["rows"]),
                         (None, 12, "storage", [{"category": "a", "n": 1}]))
        self.assertIsInstance(r["roundTripMs"], float)


class Replay(unittest.TestCase):
    """A whole replay, then a second one compared with it, against a stub server."""

    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp())
        self.set = self.root / "set"
        self.set.mkdir()
        (self.set / "eval.toml").write_text(
            f'[model]\nenvironment = "e"\npackage = "p"\n[paths]\nworkdir = "{self.root / "w"}"\n'
            '[performance]\nbudget_ms = 15\nrepeats = 2\n')
        (self.set / "set.json").write_text('{"name": "s"}')
        (self.set / "cases.jsonl").write_text('{"qid": "q1", "tags": ["join"]}\n{"qid": "q2"}\n')
        answer_run(self.root / "w" / "runs" / "base", {"q1": ("match", "run: orders -> a"),
                                                         "q2": ("match", "run: items -> b")})
        self.srv = http.server.HTTPServer(("127.0.0.1", 0), StubPublisher)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.srv.server_port}"

    def tearDown(self):
        self.srv.shutdown()
        self.srv.server_close()
        shutil.rmtree(self.root, ignore_errors=True)

    def replay(self, label, *extra, mat=None):
        out = io.StringIO()
        with unittest.mock.patch.object(qr, "package_version", return_value={"id": "1.0.0"}), \
                unittest.mock.patch.object(qr, "materialization_state", return_value=mat or {}), \
                unittest.mock.patch.object(qr.publisher_rest, "package_identity",
                                           return_value={"sourceContentSha": "s1"}), \
                contextlib.redirect_stdout(out):
            code = qr.main(["--set", str(self.set), "--from", "base", "--label", label,
                            "--publisher", self.url, *extra])
        return code, out.getvalue(), self.root / "w" / "runs" / label

    def test_a_replay_records_its_pins_rows_and_summary(self):
        code, out, d = self.replay("perf-1", mat={"persistSources": ["orders"], "bound": False})
        self.assertEqual(code, 0)
        self.assertIn("no bound table", out)
        meta = json.loads((d / "run.json").read_text())
        self.assertEqual((meta["phase"], meta["fromRun"], meta["repeats"], meta["budgetMs"]),
                         ("query-replay", "base", 2, 15))
        self.assertEqual(meta["packageVersion"]["id"], "1.0.0")
        # What the server says it served, for a later run to compare with.
        self.assertEqual(meta["packageSha"], "s1")
        self.assertEqual(StubPublisher.bodies[-1]["versionId"], "1.0.0")
        rows = [json.loads(x) for x in (d / "results.jsonl").read_text().splitlines()]
        self.assertEqual([r["qid"] for r in rows], ["q1", "q2"])
        self.assertEqual(rows[0]["tags"], ["join"])
        self.assertNotIn("rows", rows[0])
        self.assertEqual(json.loads((d / "rows" / "q1.json").read_text()), StubPublisher.rows)
        s = json.loads((d / "summary.json").read_text())
        self.assertEqual((s["p50_ms"], s["served_from_storage"], s["slow"]), (12, 2, []))
        # The run list and the export read it back.
        kinds = {r["run"]: r["kind"] for r in ri.runs(self.root / "w")}
        self.assertEqual(kinds["perf-1"], "perf")
        m = ex.export(d, self.set, d / "export")
        self.assertEqual(m["tables"]["eval_query_timings"]["rows"], 2)
        self.assertEqual(m["tables"]["eval_attempts"]["rows"], 0)

    def test_an_unversioned_package_records_its_publisher_json_version(self):
        with unittest.mock.patch.object(qr.rb, "base_version", return_value="1.2.0"), \
                unittest.mock.patch.object(qr.rb, "served_package_dir", return_value=None):
            a = argparse.Namespace(publisher=self.url, environment="e", package="p",
                                   target_version=None)
            with unittest.mock.patch.object(qr, "package_version", return_value={"id": None}):
                pin = qr.pin_version(a)
        self.assertEqual((pin["id"], pin["baseVersion"]), (None, "1.2.0"))

    def test_a_target_version_is_pinned_unchecked_where_no_version_list_is_served(self):
        a = argparse.Namespace(publisher=self.url, environment="e", package="p",
                               target_version="0.2.2")
        with unittest.mock.patch.object(qr, "package_version", return_value={"id": "0.2.1"}), \
                unittest.mock.patch.object(qr, "package_versions", return_value=[]):
            pin = qr.pin_version(a)
        self.assertEqual((pin["id"], pin["pinned"], pin["listed"]), ("0.2.2", True, False))
        # A server that does list versions still refuses one it does not hold.
        with unittest.mock.patch.object(qr, "package_version", return_value={"id": "0.2.1"}), \
                unittest.mock.patch.object(qr, "package_versions", return_value=[{"id": "0.2.1"}]):
            with self.assertRaises(SystemExit):
                qr.pin_version(a)

    def test_a_second_replay_with_changed_rows_is_blocked(self):
        self.replay("perf-1")
        old = StubPublisher.rows
        StubPublisher.rows = [{"category": "a", "n": 2}]
        try:
            code, out, _ = self.replay("perf-2", "--from", "perf-1", "--baseline", "perf-1")
        finally:
            StubPublisher.rows = old
        self.assertEqual(code, 1)
        self.assertIn("rows changed  q1", out)

    def test_a_replay_in_which_every_query_errored_is_aborted_and_never_the_record(self):
        StubPublisher.fail = True
        try:
            code, out, d = self.replay("perf-dead")
        finally:
            StubPublisher.fail = False
        self.assertEqual(code, 1)
        self.assertIn("every query errored", out)
        self.assertEqual(json.loads((d / "run.json").read_text())["status"], "aborted")
        self.assertIsNone(ri.record(ri.set_runs(qr.config.load(self.set)), "perf"))

    def test_a_workload_file_is_replayed_and_its_counts_weigh_the_total(self):
        wl = self.root / "day.jsonl"
        wl.write_text('{"query": "run: orders -> a", "count": 3}\n'
                      '\n'
                      '{"query": "run: items -> b", "modelPath": "other.malloy"}\n'
                      '{"query": "run: orders -> a", "count": 2}\n')
        out = io.StringIO()
        with unittest.mock.patch.object(qr, "package_version", return_value={"id": "1.0.0"}), \
                unittest.mock.patch.object(qr, "materialization_state", return_value={}), \
                contextlib.redirect_stdout(out):
            code = qr.main(["--set", str(self.set), "--queries", str(wl), "--label", "day-1",
                            "--publisher", self.url, "--model-path", "m.malloy"])
        self.assertEqual(code, 0)
        d = self.root / "w" / "runs" / "day-1"
        rows = [json.loads(x) for x in (d / "results.jsonl").read_text().splitlines()]
        by_query = {r["query"]: r for r in rows}
        self.assertEqual(len(rows), 2)                                # the repeat merged
        self.assertEqual(by_query["run: orders -> a"]["count"], 5)
        self.assertEqual(by_query["run: items -> b"]["modelPath"], "other.malloy")
        self.assertTrue(all(r["qid"].startswith("wl-") for r in rows))
        s = json.loads((d / "summary.json").read_text())
        self.assertEqual((s["total_ms"], s["weighted_ms"]), (24.0, 72.0))   # 12 ms each: 5 + 1
        self.assertEqual(s["by_source"]["orders"]["weighted_ms"], 60.0)
        self.assertEqual(json.loads((d / "run.json").read_text())["fromRun"], "day.jsonl")
        # one day's queries are not the stored workload, so never the record
        self.assertIsNone(ri.record(ri.set_runs(qr.config.load(self.set)), "perf"))
        # the same file tomorrow names its queries the same, so the two compare
        again = qr.workload(wl, "m.malloy")
        self.assertEqual(sorted(q["qid"] for q in again), sorted(r["qid"] for r in rows))

    def test_a_workload_line_that_is_not_a_query_is_named_with_the_fix(self):
        wl = self.root / "bad.jsonl"
        for text, said in (('{"q": "x"}\n', "`query` string"), ("not json\n", "one JSON object per line"),
                           ('{"query": "run: a -> b", "count": 0}\n', "count")):
            wl.write_text(text)
            with self.assertRaises(SystemExit) as e:
                qr.workload(wl, None)
            self.assertIn(said, str(e.exception))

    def test_from_and_queries_are_one_or_the_other(self):
        for extra in ([], ["--from", "base", "--queries", "x"]):
            with self.assertRaises(SystemExit) as e:
                qr.main(["--set", str(self.set), "--publisher", self.url, *extra])
            self.assertIn("exactly one of --from", str(e.exception))

    def test_a_replay_records_what_the_tables_cost_and_shows_the_baselines(self):
        one = {"builds": [{"source": "orders", "rows": 9, "buildMs": 400, "scannedBytes": None}]}
        two = {"builds": [{"source": "orders", "rows": 9, "buildMs": 300, "scannedBytes": None},
                          {"source": "items", "rows": 2, "buildMs": None, "scannedBytes": None}]}
        _, _, d1 = self.replay("perf-1", mat=one)
        code, out, d2 = self.replay("perf-2", "--from", "perf-1", "--baseline", "perf-1", mat=two)
        b = json.loads((d2 / "summary.json").read_text())["build"]
        self.assertEqual((b["tables"], b["build_ms"], b["scanned_bytes"], b["rows"]),
                         (2, 300, None, 11))
        self.assertEqual(b["unreported"], {"build_ms": 1, "scanned_bytes": 2})
        self.assertIn("build cost: 2 table(s), 300 ms to build (1 did not report a build time)", out)
        self.assertIn("(baseline: 1 table(s), 400 ms to build)", out)
        row = next(r for r in ri.set_runs(qr.config.load(self.set)) if r["run"] == "perf-2")
        self.assertEqual(row["build_ms"], 300)

    def test_a_package_with_no_built_table_has_no_build_cost(self):
        _, out, d = self.replay("perf-1")
        self.assertIsNone(json.loads((d / "summary.json").read_text())["build"])
        self.assertNotIn("build cost", out)
        self.assertIsNone(qr.build_summary([]))

    def test_a_slice_limits_the_queries(self):
        code, _, d = self.replay("perf-s", "--tag", "join")
        self.assertEqual(code, 0)
        self.assertEqual([json.loads(x)["qid"] for x in (d / "results.jsonl").read_text().splitlines()],
                         ["q1"])

    def test_a_replay_of_some_queries_is_never_the_record(self):
        code, _, d = self.replay("perf-o", "--only", "q2")
        self.assertEqual(code, 0)
        self.assertEqual(json.loads((d / "run.json").read_text())["slice"],
                         {"name": "only", "qids": ["q2"]})
        self.assertIsNone(ri.record(ri.set_runs(qr.config.load(self.set)), "perf"))
        self.replay("perf-all")
        self.assertEqual(ri.record(ri.set_runs(qr.config.load(self.set)), "perf")["run"],
                         "perf-all")

    def test_versions_shows_each_versions_replay_and_the_speed_between(self):
        w = self.root / "w"
        for name, ver, ms in (("p-a", "1.0.0", 100), ("p-b", "1.1.0", 20)):
            d = w / "runs" / name
            d.mkdir(parents=True)
            (d / "run.json").write_text(json.dumps({"phase": "query-replay", "status": "complete",
                                                    "started": name, "latencyBand": 0.2,
                                                    "packageVersion": {"id": ver}}))
            (d / "results.jsonl").write_text(json.dumps(result("q1", ms)) + "\n")
            (d / "summary.json").write_text(json.dumps({"p50_ms": ms, "total_ms": ms, "queries": 1}))
        # A later replay of 1.0.0 in which every query errored does not replace the good one.
        d = w / "runs" / "p-c"
        d.mkdir(parents=True)
        (d / "run.json").write_text(json.dumps({"phase": "query-replay", "status": "complete",
                                                "started": "p-c", "packageVersion": {"id": "1.0.0"}}))
        (d / "results.jsonl").write_text(json.dumps({**result("q1", None, None), "error": "HTTP 400"}) + "\n")
        (d / "summary.json").write_text(json.dumps({"p50_ms": None, "queries": 1, "errors": 1}))
        rows = ri.versions(ri.runs(w))
        self.assertEqual(next(r for r in rows if r["version"] == "1.0.0")["perf"]["run"], "p-a")
        top = next(r for r in rows if r["version"] == "1.1.0")
        self.assertEqual(top["speed"], {"faster": 1, "slower": 0, "rows_changed": 0,
                                        "compared": 1, "total_ratio": 0.2})
        self.assertIn("vs 1.0.0: 1 faster, 0 slower", "\n".join(ri.fmt_versions(rows)))

    def test_unpublished_versions_get_a_row_each(self):
        w = self.root / "w"
        for name, base in (("u-a", "1.1.0"), ("u-b", "1.2.0")):
            d = w / "runs" / name
            d.mkdir(parents=True)
            (d / "run.json").write_text(json.dumps({
                "phase": "query-replay", "status": "complete", "started": name,
                "packageVersion": {"id": None, "baseVersion": base}}))
            (d / "results.jsonl").write_text(json.dumps(result("q1", 10)) + "\n")
            (d / "summary.json").write_text(json.dumps({"p50_ms": 10, "total_ms": 10, "queries": 1}))
        names = [r["version"] for r in ri.versions(ri.runs(w))]
        self.assertEqual(names[:2], ["1.2.0 (unpublished)", "1.1.0 (unpublished)"])




class WorkloadRows(unittest.TestCase):
    """What a workload line may say beyond the query: the surface that asked
    it, and a model path a notebook or a rename has left behind."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def wl(self, *rows):
        p = self.tmp / "w.jsonl"
        p.write_text("".join(json.dumps(r) + "\n" for r in rows))
        return qr.workload(p, "m.malloy")

    def test_runs_are_kept_per_surface_and_the_time_splits_by_them(self):
        qs = self.wl({"query": "run: a -> b", "count": 4, "surface": "dashboard"},
                     {"query": "run: a -> b", "count": 1, "surface": "ai"},
                     {"query": "run: c -> d", "count": 2})
        one = next(q for q in qs if q["query"] == "run: a -> b")
        self.assertEqual((one["count"], one["surfaces"]), (5, {"dashboard": 4, "ai": 1}))
        rows = [{**q, "median_ms": 10.0, "error": None, "served_from": ["none"]} for q in qs]
        by = qr.summarize(rows, None)["by_surface"]
        self.assertEqual(by["dashboard"], {"queries": 1, "runs": 4, "weighted_ms": 40.0})
        self.assertEqual(by["ai"]["weighted_ms"], 10.0)
        self.assertEqual(by[qr.rules.UNNAMED_SURFACE]["runs"], 2)
        self.assertIsNone(qr.summarize([{**rows[1], "surfaces": None}], None)["by_surface"])

    def test_a_surface_that_is_not_text_is_refused_with_the_fix(self):
        with self.assertRaises(SystemExit) as e:
            self.wl({"query": "run: a -> b", "surface": 3})
        self.assertIn("Fix:", str(e.exception))

    def test_a_notebook_resolves_to_the_model_it_imports_and_gone_models_drop(self):
        qs = self.wl({"query": "run: a -> b", "modelPath": "nb/story.malloynb"},
                     {"query": "run: a -> c", "modelPath": "two.malloynb"},
                     {"query": "run: a -> d", "modelPath": "old.malloy"},
                     {"query": "run: a -> e", "modelPath": "m.malloy"})
        texts = {"nb/story.malloynb": '>>>malloy\nimport "../m.malloy"\nrun: a -> b',
                 "two.malloynb": 'import "m.malloy"\nimport "x.malloy"'}
        kept, out = qr.resolve_models(qs, {"m.malloy", "x.malloy"}, texts.get)
        self.assertEqual(sorted(q["query"] for q in kept), ["run: a -> b", "run: a -> e"])
        nb = next(q for q in kept if q["query"] == "run: a -> b")
        self.assertEqual((nb["modelPath"], nb["notebook"]), ("m.malloy", "nb/story.malloynb"))
        self.assertEqual((len(out["notebook"]), len(out["gone"])), (1, 1))
        # A model the package no longer serves: sent to index.malloy when it
        # exports the query's source (a data app sends every query there).
        qs2 = self.wl({"query": "run: orders -> by_day", "modelPath": "old.malloy"},
                      {"query": "run: refunds -> x", "modelPath": "old.malloy"})
        kept, out = qr.resolve_models(qs2, {"index.malloy", "m.malloy"}, texts.get,
                                      {"index.malloy": {"orders"}}.get)
        self.assertEqual([(q["source"], q["modelPath"], q["loggedModelPath"]) for q in kept],
                         [("orders", "index.malloy", "old.malloy")])
        self.assertEqual((len(out["remapped"]), len(out["gone"])), (1, 1))
        # No index.malloy and one served model: that model is the fallback.
        kept, out = qr.resolve_models(qs2[:1], {"m.malloy"}, texts.get, {"m.malloy": {"orders"}}.get)
        self.assertEqual([q["modelPath"] for q in kept], ["m.malloy"])
        # Several models and no index.malloy: nothing to send it to.
        kept, out = qr.resolve_models(qs2[:1], {"a.malloy", "b.malloy"}, texts.get, lambda m: {"orders"})
        self.assertEqual((kept, len(out["gone"])), ([], 1))
        # The served list unknown: nothing is dropped for its model.
        kept, out = qr.resolve_models(qs, None, texts.get)
        self.assertEqual((len(kept), out["gone"]), (3, []))



class PathReport(unittest.TestCase):
    """What a replay keeps from Publisher's path report. Every field is
    optional: a live answer has servedFrom null and no measuredOn, mode or
    tableSql."""

    def test_skipped_keeps_outcome_reason_and_detail(self):
        path = {"servedBy": {"kind": "live"},
                "considered": [{"kind": "rollup", "outcome": "skipped", "reason": "ROW_LEVEL_GATE",
                                "detail": "collation"}, {"kind": "rollup"}]}
        self.assertEqual(qr.skipped(path), [{"kind": "rollup", "outcome": "skipped",
                                             "reason": "ROW_LEVEL_GATE", "detail": "collation"}])
        self.assertEqual(qr.served_by(path), {"kind": "live"})
        self.assertIsNone(qr.table_time(qr.served_by(path)))
        self.assertEqual(qr.skipped(None), [])



class ColdForms(unittest.TestCase):
    """A refined view is checked again in query scope, so a view that
    outputs a private field fails refined although it runs as written."""

    def a(self):
        return unittest.mock.Mock(publisher="http://h", environment="e", package="p",
                                  timeout=5, repeats=3, cold=True)

    def server(self, refuse_source_form):
        sent = []

        def timed(base, env, pkg, model, text, **kw):
            sent.append(text)
            refined = "+ { where: 'cold-" in text
            on_source = "extend { where: 'cold-" in text
            if refined or (on_source and refuse_source_form):
                return {"rows": [], "error": "HTTP 400: 'duration_ms_num' is private (field-not-accessible)",
                        "executionTimeMs": None, "servedFrom": None, "queryCostBytes": None,
                        "roundTripMs": None, "path": None}
            return {"rows": [{"n": 1}], "error": None, "executionTimeMs": 100, "servedFrom": None,
                    "queryCostBytes": 10, "roundTripMs": 120, "path": {"servedBy": {"kind": "live"}}}
        return timed, sent

    def test_a_view_that_fails_refined_is_busted_on_its_source(self):
        timed, sent = self.server(refuse_source_form=False)
        with unittest.mock.patch.object(qr, "timed_query", side_effect=timed):
            row = qr.time_one({"qid": "q", "query": "run: rides -> by_hour", "modelPath": "m"}, self.a(), None)
        self.assertIsNone(row["error"])
        self.assertTrue(row["timing"].startswith("cold: "))
        self.assertNotEqual(row.get("cold"), False)
        self.assertTrue(all("rides extend { where: 'cold-" in t for t in sent[-3:]), sent)

    def test_with_no_buster_that_compiles_it_is_timed_as_written_and_said(self):
        timed, sent = self.server(refuse_source_form=True)
        with unittest.mock.patch.object(qr, "timed_query", side_effect=timed):
            row = qr.time_one({"qid": "q", "query": "run: rides -> by_hour", "modelPath": "m"}, self.a(), None)
        self.assertIsNone(row["error"])                      # never counted as an error
        self.assertIs(row["cold"], False)
        self.assertIn("is private", row["cold_reason"])
        self.assertTrue(row["timing"].startswith("not cold"))
        self.assertEqual(sent[-3:], ["run: rides -> by_hour"] * 3)



class SameAnswersOnAGrowingLog(unittest.TestCase):
    def test_as_of_filters_a_named_log_source_and_counts_the_rest(self):
        qs = [{"qid": "a", "query": "run: events -> by_day"}, {"qid": "b", "query": "run: users -> n"}]
        qr.apply_as_of(qs, "2026-12-03T10:00:00Z", ["events=event_ts"])
        self.assertEqual(qs[0]["sent"], "run: events -> by_day + { where: `event_ts` <= @2026-12-03 10:00:00 }")
        self.assertEqual(qs[0]["as_of_form"], "refine")
        self.assertEqual(qs[0]["query"], "run: events -> by_day")      # compared by its logged text
        self.assertTrue(qs[1]["as_of_not_applied"])
        with self.assertRaises(SystemExit) as e:
            qr.apply_as_of([{"qid": "a", "query": "run: events -> x"}], "yesterday", [])
        self.assertIn("Fix:", str(e.exception))

    def test_as_of_quotes_a_reserved_word_field(self):
        for given in ("timestamp", "`timestamp`"):
            qs = [{"qid": "a", "query": "run: llm_usage -> by_day"}]
            qr.apply_as_of(qs, "2026-12-03", [f"llm_usage={given}"])
            self.assertEqual(qs[0]["sent"], "run: llm_usage -> by_day + { where: `timestamp` <= @2026-12-03 }")
        qs = [{"qid": "a", "query": "run: turns -> n"}]
        qr.apply_as_of(qs, "2026-12-03", ["turns=session.started_at"])
        self.assertIn("where: `session`.`started_at` <= @2026-12-03", qs[0]["sent"])

    def test_as_of_refines_a_one_stage_query_so_a_stored_table_can_answer_it(self):
        # Extending the source makes a new source, which no stored table of
        # `events` answers; a refinement keeps the query on `events`.
        qs = [{"qid": "v", "query": "run: events -> { group_by: d aggregate: n }"},
              {"qid": "p", "query": "run: events -> by_day -> { aggregate: days is count() }"}]
        qr.apply_as_of(qs, "2026-12-03", ["events=ts"])
        self.assertEqual(qs[0]["sent"], "run: events -> { group_by: d aggregate: n } + { where: `ts` <= @2026-12-03 }")
        self.assertEqual(qs[0]["as_of_form"], "refine")
        # A pipeline: the filter must reach the first stage, so the source is extended.
        self.assertEqual(qs[1]["sent"],
                         "run: events extend { where: `ts` <= @2026-12-03 } -> by_day -> { aggregate: days is count() }")
        self.assertEqual(qs[1]["as_of_form"], "extend")

    def test_a_view_that_fails_refined_is_cut_off_on_its_source_instead(self):
        # Refining a view that outputs a private field fails ("is private"),
        # as it does for the cold buster: the cutoff goes on the source.
        sent = []

        def timed(base, env, pkg, model, text, **kw):
            sent.append(text)
            if "+ { where: `timestamp`" in text:
                return {"rows": [], "error": "HTTP 400: 'duration_ms_num' is private (field-not-accessible)",
                        "executionTimeMs": None, "servedFrom": None, "queryCostBytes": None,
                        "roundTripMs": None, "path": None}
            return {"rows": [{"n": 1}], "error": None, "executionTimeMs": 100, "servedFrom": None,
                    "queryCostBytes": 10, "roundTripMs": 120, "path": {"servedBy": {"kind": "live"}}}
        qs = [{"qid": "q", "query": "run: llm_usage -> most_expensive_calls", "modelPath": "m"}]
        qr.apply_as_of(qs, "2026-12-04T07:00:00Z", ["llm_usage=timestamp"])
        a = unittest.mock.Mock(publisher="http://h", environment="e", package="p", timeout=5, repeats=3,
                               cold=False)
        with unittest.mock.patch.object(qr, "timed_query", side_effect=timed):
            row = qr.time_one(qs[0], a, None)
        self.assertIsNone(row["error"])
        self.assertEqual(row["as_of_form"], "extend")
        self.assertIn("is private", row["as_of_reason"])
        self.assertTrue(all(t.startswith("run: llm_usage extend { where: `timestamp` <= @2026-12-04 07:00:00 }")
                            for t in sent[1:]), sent)
        self.assertEqual(qr.summarize([row], None)["as_of_extended"], ["q"])
        # A refined query that fails for another reason, and fails extended
        # too, keeps its refined form and its own error.
        with unittest.mock.patch.object(qr, "timed_query", return_value={
                "rows": [], "error": "HTTP 503", "executionTimeMs": None, "servedFrom": None,
                "queryCostBytes": None, "roundTripMs": None, "path": None}):
            qs = [{"qid": "r", "query": "run: llm_usage -> v", "modelPath": "m"}]
            qr.apply_as_of(qs, "2026-12-04", ["llm_usage=timestamp"])
            row = qr.time_one(qs[0], a, None)
        self.assertEqual((row["as_of_form"], row["error"]), ("refine", "HTTP 503"))

    def test_floats_a_hair_apart_are_the_same_answer(self):
        a = [{"k": "x", "s": 9212760.000000001}, {"k": "y", "s": 1.0}]
        b = [{"k": "y", "s": 1.0}, {"k": "x", "s": 9212760.0}]
        self.assertTrue(qr.rows_close(a, b))
        self.assertFalse(qr.rows_close(a, [{"k": "y", "s": 1.0}, {"k": "x", "s": 9212761.0}]))
        old = [{"qid": "q", "query": "run: s -> v", "givens": None, "rows_sha": "1", "n_rows": 2, "rows": a,
                "median_ms": 100.0, "error": None}]
        new = [{**old[0], "rows_sha": "2", "rows": b}]
        c = qr.compare(old, new, 0.2)
        self.assertEqual((c["rows_changed"], c["within_float_tolerance"], c["blocked"]), ([], ["q"], False))

if __name__ == "__main__":
    unittest.main()
