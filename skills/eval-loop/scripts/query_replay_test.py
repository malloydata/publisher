#!/usr/bin/env python3
"""Tests for query_replay.py: which queries replay, the rows hash, timing, the
comparison rule, and a whole replay against a stub server."""
import argparse
import contextlib
import datetime
import gc
import http.server
import io
import json
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import unittest.mock
import urllib.error

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
import query_replay as qr  # noqa: E402
import reconcile_jobs  # noqa: E402
from boxes.chain import rows_lists  # noqa: E402
from boxes import decide_rules  # noqa: E402
from boxes.decide_rules import MIN_DELTA_MS  # noqa: E402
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


def compare(old, new, band, min_delta_ms=MIN_DELTA_MS, moved=None, expected=None, touched=None, rewritten=None):
    """Two replays' rows, query by query, through Measure, Score and Compare
    (boxes/chain.rows_lists). `moved` names each source whose row count
    moved, then and now; the rows carry each count. A row here may leave out
    `served_from`, which a real one always holds."""
    before, after = ({s: n[i] for s, n in (moved or {}).items()} for i in (0, 1))
    old, new = ([{"served_from": [], **r} for r in rows] for rows in (old, new))
    return rows_lists(old, new, band, min_delta_ms, before, after, expected, touched, rewritten)


_NO_SQL = unittest.mock.patch.object(qr, "compiled_sql", return_value=(None, "no server in this test"))


def setUpModule():
    # No test here reaches a server for a query's SQL unless it says so.
    _NO_SQL.start()


def tearDownModule():
    _NO_SQL.stop()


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
             "source": "a", "median_ms": 3, "logged": {"runs": 4, "days": 2.0}}) + "\n")
        self.assertEqual(qr.queries_from(d, None), [
            {"qid": "q", "tags": None, "query": "run: a -> b", "givens": {"g": 1},
             "modelPath": "m.malloy", "count": 1, "source": "a", "logged": {"runs": 4, "days": 2.0}}])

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

    def test_a_difference_in_the_tenth_digit_changes_the_hash(self):
        # At 9 digits each pair hashed as the same rows, so compare() never looked.
        for x, y in ((123456789.4, 123456789.0), (1e15, 1e15 + 4e5), (0.1234567891, 0.1234567894)):
            self.assertNotEqual(qr.rows_sha([{"x": x}]), qr.rows_sha([{"x": y}]), (x, y))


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

    def test_a_stored_table_s_answers_come_from_the_result_cache_too(self):
        with unittest.mock.patch.object(qr, "timed_query", side_effect=[
                {**got, "path": {"servedBy": {"kind": "rollup", "tableId": "t", "tier": "database"}}}
                for one in [self.calls([3000, 80, 82, 81], [2_000_000_000, 0, 0, 0])] for got in (one(), one(), one(), one())]):
            row = qr.time_one({"qid": "q", "query": "x", "modelPath": "m"}, self.a(), None)
        self.assertEqual((row["median_ms"], row["result_cache"]), (3000, "repeats"))

    def test_a_rewritten_query_with_no_rows_runs_what_its_caller_would_and_counts_both_times(self):
        def server(rows_of):
            return lambda url, env, pkg, model, query, *a, **k: {
                "rows": rows_of[query.split(" + ")[0]], "error": None, "executionTimeMs": 40 if "new" in query else 900,
                "servedFrom": None, "queryCostBytes": 5, "roundTripMs": 50, "path": {"servedBy": {"kind": "live"}}}
        q = {"qid": "q", "query": "run: new -> x", "when_empty": "run: old -> x", "modelPath": "m"}
        with unittest.mock.patch.object(qr, "timed_query", side_effect=server({"run: new -> x": [], "run: old -> x": [{"n": 8}]})):
            row = qr.time_one(q, self.a(), None)
        self.assertEqual((row["rows"], row["median_ms"], row["fell_back"], row["query"], row["sql_sha"]),
                         ([{"n": 8}], 940, True, "run: new -> x", None))
        self.assertIn("1 of 1 queries with a when_empty returned no rows, so their old text ran too: q",
                      qr.fmt_fell_back([q], [row])[0])
        with unittest.mock.patch.object(qr, "timed_query", side_effect=server({"run: new -> x": [{"n": 8}]})):
            row = qr.time_one(q, self.a(), None)
        self.assertEqual((row["median_ms"], row.get("fell_back")), (40, None))
        self.assertIn("NOT TESTED: a key the stored table lacks", qr.fmt_fell_back([q], [row])[0])

    def test_a_fallback_keeps_both_queries_spread_jobs_and_bytes(self):
        sent = []
        def server(url, env, pkg, model, query, *a, **k):  # noqa: E306
            sent.append(query)
            new = "new" in query
            return {"rows": [] if new else [{"n": 8}], "error": None, "servedFrom": None, "roundTripMs": 50,
                    "executionTimeMs": [5, 10, 10, 1000][len(sent) - 1] if new else 900, "queryCostBytes": 7 if new else 5,
                    "queryCorrelationId": f"c{len(sent)}", "path": {"servedBy": {"kind": "live"}}}
        q = {"qid": "q", "query": "run: new -> x", "when_empty": "run: old -> x", "modelPath": "m"}
        with unittest.mock.patch.object(qr, "timed_query", side_effect=server):
            row = qr.time_one(q, self.a(), None)
        self.assertEqual((row["min_ms"], row["median_ms"], row["max_ms"]), (910, 910, 1900))
        self.assertEqual((row["correlation_ids"], row["cost_bytes_calls"], row["query_cost_bytes"]),
                         (["c2", "c3", "c4", "c6", "c7", "c8"], [7, 7, 7, 5, 5, 5], 12))
        jobs = [{"job_id": f"j{i}", "labels": [{"key": "query_id", "value": f"c{i}"}], "creation_time": "2026-12-01T00:00:00Z",
                 "total_bytes_processed": 1, "total_bytes_billed": 1} for i in range(1, 9)]
        got = reconcile_jobs.reconcile([row], jobs)
        self.assertEqual((got["queries"][0]["reported_bytes"], got["queries"][0]["calls_matched"], got["unmatched_jobs"]),
                         (36, 6, []))

    def test_the_text_run_when_empty_has_its_own_cutoff_and_a_row_claims_none_it_lacks(self):
        ts = "2026-12-03T10:00:00Z"
        for fields, cut in ((["new=day", "old=ts"], True), (["new=day"], False), (["old=ts"], False)):
            with self.subTest(fields):
                sent = []
                def server(url, env, pkg, model, query, *a, **k):  # noqa: E306
                    sent.append(query)
                    return {"rows": [] if "new" in query else [{"n": 8}], "error": None, "executionTimeMs": 9, "servedFrom": None,
                            "queryCostBytes": 5, "roundTripMs": 50, "path": {"servedBy": {"kind": "live"}}}
                qs = [{"qid": "q", "query": "run: new -> x", "when_empty": "run: old -> x", "modelPath": "m"}]
                qr.apply_as_of(qs, ts, fields)
                with unittest.mock.patch.object(qr, "timed_query", side_effect=server):
                    row = qr.time_one(qs[0], self.a(), None)
                self.assertEqual({"`ts` <= " in s for s in sent if "old" in s}, {"old=ts" in fields})
                self.assertEqual((row.get("as_of"), row.get("as_of_not_applied")), (ts, None) if cut else (None, True))

    def test_a_query_the_cache_answered_every_time_is_marked_and_not_passed_off_as_timed(self):
        with unittest.mock.patch.object(qr, "timed_query", side_effect=self.calls([250, 240, 260, 250],
                                                                                   [0, 0, 0, 0])):
            row = qr.time_one({"qid": "q", "query": "x", "modelPath": "m"}, self.a(), None)
        self.assertEqual((row["median_ms"], row["result_cache"]), (250, "every call"))
        self.assertEqual(qr.summarize([row], None)["cached_every_call"], ["q"])

    def test_a_row_keeps_a_hash_of_the_sql_its_query_compiles_to_or_why_not(self):
        # The keep rule reads it (decide_rules.untouched): the same hash on
        # both sides means the change cannot have touched the query.
        with unittest.mock.patch.object(qr, "timed_query", side_effect=self.calls([90, 80, 85, 82], [1] * 4)), \
                unittest.mock.patch.object(qr, "compiled_sql", return_value=("SELECT 1", None)) as cs:
            row = qr.time_one({"qid": "q", "query": "run: t -> v", "modelPath": "m", "givens": {"g": 1}},
                              self.a(), "2.0.0")
        self.assertEqual(row["sql_sha"], __import__("hashlib").sha256(b"SELECT 1").hexdigest()[:16])
        self.assertEqual(cs.call_args.args[3:5], ("m", "run: t -> v"))
        self.assertEqual((cs.call_args.kwargs["givens"], cs.call_args.kwargs["version"]), ({"g": 1}, "2.0.0"))
        with unittest.mock.patch.object(qr, "timed_query", side_effect=self.calls([90, 80, 85, 82], [1] * 4)), \
                unittest.mock.patch.object(qr, "compiled_sql", return_value=(None, "HTTP 400: no")):
            row = qr.time_one({"qid": "q", "query": "x", "modelPath": "m"}, self.a(), None)
        self.assertEqual((row["sql_sha"], row["sql_said"]), (None, "HTTP 400: no"))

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
        # The goal's third number, which the report gives: runs over 1 s.
        s = qr.summarize([row, {**other, "median_ms": 1500.0}], None)
        self.assertEqual((s["slow_query_ms"], s["share_over_slow"]), (1000.0, 0.75))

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
        # Nor does another version of the package get one of them: it would be answered from the first one's cached result.
        with unittest.mock.patch.object(qr, "timed_query", side_effect=self.calls([900, 880, 940, 910], [2_000_000_000] * 4)) as tq:
            qr.time_one({"qid": "q", "query": "run: a -> b", "modelPath": "m"}, a, "2.0.0")
        self.assertFalse(set(sent[1:]) & {c.args[4] for c in tq.call_args_list})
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

    def test_each_timed_call_keeps_its_correlation_id_and_the_warm_up_its_own(self):
        ids = iter(["w", "c1", "c2", "c3"])
        calls = lambda *a, **k: {"rows": [{"n": 1}], "error": None, "executionTimeMs": 5,
                                 "servedFrom": None, "queryCostBytes": 1000, "roundTripMs": 9,
                                 "queryCorrelationId": next(ids)}
        with unittest.mock.patch.object(qr, "timed_query", side_effect=calls):
            row = qr.time_one({"qid": "q", "query": "run: a -> b", "modelPath": "m"}, self.a(), None)
        # In the order of cost_bytes_calls, so a reconcile pairs each id with its bytes.
        self.assertEqual(row["correlation_ids"], ["c1", "c2", "c3"])
        self.assertEqual(row["cost_bytes_calls"], [1000] * 3)
        self.assertEqual(row["warmup_correlation_id"], "w")

    def test_each_call_keeps_its_own_server_time_and_what_answered_it(self):
        # A cold first call answered live, then warm calls from a stored table:
        # per call, so the switch shows, and the server time apart from the round trip.
        answers = iter([(900, "w", None), (60, "c1", "t-1"), (40, "c2", "t-1"), (45, "c3", "t-1")])
        def one(*_a, **_k):
            ms, cid, table = next(answers)
            sb = {"kind": "materialized", "tableId": table, "tier": "storage"} if table else {"kind": "live"}
            return {"rows": [{"n": 1}], "error": None, "executionTimeMs": ms, "servedFrom": None,
                    "queryCostBytes": 7, "roundTripMs": ms + 100, "queryCorrelationId": cid,
                    "path": {"servedBy": sb}}
        with unittest.mock.patch.object(qr, "timed_query", side_effect=one):
            row = qr.time_one({"qid": "q", "query": "run: a -> b", "modelPath": "m"}, self.a(), None)
        self.assertEqual([(c["ms"], c["round_trip_ms"], c["correlation_id"], c["table_id"], c["tier"])
                          for c in row["call_log"]],
                         [(900, 1000, "w", None, None), (60, 160, "c1", "t-1", "storage"),
                          (40, 140, "c2", "t-1", "storage"), (45, 145, "c3", "t-1", "storage")])

    def test_every_call_sent_is_logged_in_order_with_its_role_and_times(self):
        # A cold replay whose first cache-buster fails ("is private") and
        # whose second runs: five calls sent, one warm-up, three timed, and
        # the failed one apart, so a reconcile can tie jobs to calls by time.
        a = self.a()
        a.cold = True
        answers = iter([None, "HTTP 400: is private", None, None, None])
        def one(*_a, **_k):
            err = next(answers)
            return {"rows": [{"n": 1}], "error": err, "executionTimeMs": 5, "servedFrom": None,
                    "queryCostBytes": None, "roundTripMs": 9, "path": {"servedBy": {"kind": "live"}}}
        with unittest.mock.patch.object(qr, "timed_query", side_effect=one):
            row = qr.time_one({"qid": "q", "query": "run: a -> b", "modelPath": "m"}, a, None)
        log = row["call_log"]
        self.assertEqual([(c["role"], c["error"]) for c in log],
                         [("warmup", False), ("other", True), ("timed", False), ("timed", False),
                          ("timed", False)])
        for c in log:
            self.assertRegex(c["start"], r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")
            self.assertLessEqual(c["start"], c["end"])
        self.assertEqual([c["start"] for c in log], sorted(c["start"] for c in log))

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
        calls = lambda *a, **k: {"rows": [{"n": 1}], "error": None, "executionTimeMs": None,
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
        # A rollup is a table in the warehouse; the lake answered nothing here.
        self.assertEqual(s["served_from_storage"], 0)
        extract = {"qid": "d", "source": "oi", "median_ms": 7, "count": 1,
                   "served_by": {"kind": "extract"}, "served_from": ["extract"]}
        old = {**extract, "qid": "e", "served_by": {"kind": "materialized"}, "served_from": ["storage"]}
        self.assertEqual(qr.summarize(rows + [extract, old], None)["served_from_storage"], 2)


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
        c = compare(old, new, band=0.2, min_delta_ms=10)
        self.assertEqual(c["not_timed"], ["a"])
        self.assertEqual([e["qid"] for e in c["faster"]], ["b"])
        self.assertEqual((c["total_before_ms"], c["total_after_ms"]), (1000, 200))
        self.assertIn("speed not compared, no call timed the query (a table timed on live under "
                      "simulation, or the result cache answered every call): a",
                      "\n".join(qr.fmt_compare(c, "x", "y")))


class Compare(unittest.TestCase):
    def test_band_and_floor(self):
        old = [result("fast", 1000), result("slow", 100), result("same", 1000),
               result("tiny", 2)]
        new = [result("fast", 200), result("slow", 200), result("same", 1100),
               result("tiny", 6)]
        c = compare(old, new, band=0.2, min_delta_ms=10)
        self.assertEqual([e["qid"] for e in c["faster"]], ["fast"])
        self.assertEqual([e["qid"] for e in c["slower"]], ["slow"])
        # 10% is inside the band; 2 -> 6 ms is x3 but under the 10 ms floor.
        self.assertEqual(c["within_band"], 2)
        self.assertEqual((c["total_before_ms"], c["total_after_ms"]), (2102, 1506))
        self.assertFalse(c["blocked"])

    def test_a_declared_rewrite_is_compared_on_rows_and_time_and_an_undeclared_one_is_not(self):
        old = [result("by-month", 2000), result("other", 500)]
        new = [{**result("by-month", 20), "query": "run: by_month_since_2010"},
               {**result("other", 500), "query": "run: t -> other"}]
        c = compare(old, new, band=0.2, min_delta_ms=10, rewritten={"by-month"})
        self.assertEqual((c["rewritten"], c["query_changed"]), (["by-month"], ["other"]))
        self.assertEqual([e["qid"] for e in c["faster"]], ["by-month"])
        self.assertFalse(c["blocked"])
        self.assertIn("returned the old text's rows for 1 of 1: by-month", "\n".join(qr.fmt_compare(c, "x", "y")))
        # The rewrite must return the old text's rows.
        new[0]["rows_sha"] = "s2"
        c = compare(old, new, band=0.2, min_delta_ms=10, rewritten={"by-month"})
        self.assertEqual((c["rows_changed"], c["blocked"]), (["by-month"], True))
        self.assertIn("rows for 0 of 1. Not for by-month", "\n".join(qr.fmt_compare(c, "x", "y")))
        # Without the declaration a changed text is left out, as before.
        c = compare(old, new, band=0.2, min_delta_ms=10)
        self.assertEqual(c["query_changed"], ["by-month", "other"])

    def test_a_result_the_default_row_limit_cut_off_cannot_show_rows_held(self):
        old = [result("big", 1000), result("ok", 100)]
        new = [{**result("big", 500), "rows_capped": 1000}, result("ok", 100)]
        c = compare(old, new, band=0.2, min_delta_ms=10)
        self.assertEqual((c["rows_unverifiable"], c["rows_capped"], c["blocked"]), (["big"], ["big"], True))
        self.assertIn("default row limit cut these results off", "\n".join(qr.fmt_compare(c, "x", "y")))

    def test_a_cut_result_blocks_only_on_a_source_the_edit_touched(self):
        old = [{**result("mine", 1000), "source": "orders"}, {**result("other", 1000), "source": "items"},
               {**result("tabled", 1000), "source": "items"}, result("ok", 100)]
        new = [{**result("mine", 500), "source": "orders", "rows_capped": 100000},
               {**result("other", 500), "source": "items", "rows_capped": 100000},
               # A table answered it: the served path changed, whatever the edit named.
               {**result("tabled", 500), "source": "items", "rows_capped": 100000,
                "served_by": {"kind": "rollup"}},
               result("ok", 100)]
        c = compare(old, new, band=0.2, min_delta_ms=10, touched={"orders"})
        self.assertEqual((c["rows_capped"], c["rows_capped_untouched"], c["blocked"]),
                         (["mine", "tabled"], ["other"], True))
        c = compare(old[1:2] + old[3:], new[1:2] + new[3:], band=0.2, min_delta_ms=10, touched={"orders"})
        self.assertEqual((c.get("rows_capped"), c["rows_capped_untouched"], c["blocked"], c["compared"]),
                         (None, ["other"], False, 1))
        said = "\n".join(qr.fmt_compare(c, "x", "y"))
        self.assertIn("not verified, not blocking", said)
        self.assertNotIn("BLOCKED", said)

    def test_a_rewritten_query_blocks_when_its_old_source_was_touched(self):
        old = [{**result("w1", 1000), "source": "orders", "rows_capped": 100000}]
        new = [{**result("w1", 500), "source": "daily", "rows_capped": 100000}]
        c = compare(old, new, band=0.2, min_delta_ms=10, touched={"orders"})
        self.assertEqual((c.get("rows_capped"), c.get("rows_capped_untouched"), c["blocked"]), (["w1"], None, True))

    def test_no_tally_leaves_the_speed_lines_out(self):
        # A latency confirm prints the keep rule's tally, with each query's
        # noise; run 2 printed the replay's own first, which disagreed with it.
        c = compare([result("a", 1000), result("b", 100)], [result("a", 10), result("b", 100)],
                    band=0.2, min_delta_ms=10)
        self.assertIn("1 faster, 0 slower, 1 within the band", "\n".join(qr.fmt_compare(c, "x", "y")))
        said = "\n".join(qr.fmt_compare(c, "x", "y", tally=False))
        self.assertNotIn("faster", said)
        self.assertIn("speed: y vs x", said)

    def test_two_replays_of_one_version_say_how_large_the_noise_is(self):
        old = [result("a", 1000), result("b", 100), result("tiny", 2)]
        new = [result("a", 1270), result("b", 95), result("tiny", 6)]
        c = compare(old, new, band=0.2, min_delta_ms=10)
        self.assertEqual((c["swing"], c["swing_qid"]), (0.27, "a"))
        self.assertNotIn("noise", "\n".join(qr.fmt_compare(c, "x", "y")))
        said = "\n".join(qr.fmt_compare({**c, "sameVersion": True}, "x", "y"))
        # Run 1 printed "356% ... Set [performance] latency_band at least that
        # high", and eval.toml refuses a band above 1.
        self.assertIn("the largest move is 27% (a). A latency confirm counts each query's moves between "
                      "replays of the unchanged model in its noise; no setting needs to cover it", said)
        self.assertNotIn("latency_band", said)

    def test_changed_rows_and_new_errors_block_and_are_not_timed(self):
        old = [result("a", 100, "s1"), result("b", 100), result("c", 100, "s1", unstable_rows=True),
               result("d", 100)]
        new = [result("a", 10, "s2"), result("b", None, None, error="HTTP 500"),
               result("c", 100, "s9"), {**result("d", 10), "query": "run: t -> other"}]
        c = compare(old, new, band=0.2)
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
        c = compare(old, new, band=0.2, moved=qr.data_moved({"orders": 500}, {"orders": 500}))
        self.assertEqual((c["rows_changed"], c["data_moved"], c["blocked"]), (["a"], [], True))

    def test_other_rows_on_a_source_whose_data_moved_do_not_block_and_are_named(self):
        old = [result("a", 2000, "s1", source="orders"), result("b", 2000, "s1", source="users")]
        new = [result("a", 100, "s2", source="orders"), result("b", 100, "s2", source="users")]
        moved = qr.data_moved({"orders": 500, "users": 9}, {"orders": 520, "users": 9})
        self.assertEqual(moved, {"orders": [500, 520]})
        c = compare(old, new, band=0.2, moved=moved)
        # orders moved: a is set aside, not timed. users did not: its changed answer blocks.
        self.assertEqual((c["data_moved"], c["set_aside"], c["rows_changed"], c["blocked"]),
                         (["a"], ["a"], ["b"], True))
        self.assertEqual(c["faster"], [])
        said = "\n".join(qr.fmt_compare(c, "x", "y"))
        self.assertIn("orders held 500 rows then and 520 now", said)
        self.assertIn("not a changed answer, and not a confirmed one", said)

    def test_moved_data_sets_aside_only_its_own_queries_and_a_slower_query_still_drops_the_candidate(self):
        # orders moved under a; b reads users, which did not move, and got
        # slower. One moved source used to make the whole candidate
        # undecided, which hid b. Now a is set aside and b is judged.
        old = [result("a", 2000, "s1", source="orders"), result("b", 100, "s1", source="users")]
        new = [result("a", 100, "s2", source="orders"), result("b", 300, "s1", source="users")]
        c = compare(old, new, band=0.2, moved={"orders": [500, 520]})
        self.assertEqual((c["data_moved"], c["set_aside"], c["blocked"]), (["a"], ["a"], False))
        self.assertEqual([e["qid"] for e in c["slower"]], ["b"])
        self.assertEqual(c["faster"], [])
        self.assertEqual(decide_rules.latency_keep(c), ("dropped", "slower"))

    def test_a_query_whose_source_moved_is_not_timed_even_when_its_rows_held(self):
        old = [result("a", 100, "s1", source="orders"), result("b", 100, "s1", source="users")]
        new = [result("a", 400, "s1", source="orders"), result("b", 100, "s1", source="users")]
        c = compare(old, new, band=0.2, moved={"orders": [500, 520]})
        self.assertEqual((c["set_aside"], c["slower"], c["blocked"]), (["a"], [], False))

    def test_moved_data_leaves_the_candidate_undecided_only_when_nothing_else_compares_or_an_aimed_query_moved(self):
        old = [result("a", 2000, "s1", source="orders"), result("b", 100, "s1", source="users")]
        new = [result("a", 100, "s2", source="orders"), result("b", 100, "s1", source="users")]
        both = compare(old, new, band=0.2, moved={"orders": [500, 520], "users": [9, 10]})
        self.assertEqual(decide_rules.latency_keep(both), ("undecided", "nothing_compared"))
        one = compare(old, new, band=0.2, moved={"orders": [500, 520]})
        # b, on a source that did not move, is compared: no query is named, and the typical query (b alone)
        # got no faster, so nothing is kept.
        self.assertEqual(decide_rules.latency_keep(one), ("undecided", "no_measured_gain"))
        self.assertEqual(decide_rules.latency_keep(one, aimed={"a"}), ("undecided", "data_moved"))
        faster = compare(old, [new[0], result("b", 40, "s1", source="users")], band=0.2, moved={"orders": [500, 520]})
        self.assertEqual(decide_rules.latency_keep(faster, changes_code=False), ("kept", "latency_rule_held"))

    def test_a_source_that_could_not_be_counted_is_not_assumed_to_have_moved(self):
        self.assertEqual(qr.data_moved({"orders": None}, {"orders": 520}), {})
        self.assertEqual(qr.data_moved(None, {"orders": 520}), {})

    def test_each_source_is_counted_once_as_the_replay_read_it(self):
        a = unittest.mock.Mock(publisher="http://h", environment="e", package="p", timeout=5,
                               as_of=None, time_field=None)
        rows = [{"qid": "q1", "source": "orders", "modelPath": "m.malloy", "error": None},
                {"qid": "q2", "source": "orders", "modelPath": "m.malloy", "error": None},
                {"qid": "q3", "source": "users", "modelPath": "u.malloy", "error": "HTTP 500"}]
        with unittest.mock.patch.object(qr, "timed_query",
                                        return_value={"rows": [{"rows__": 42}], "error": None}) as tq:
            calls: dict = {}
            self.assertEqual(qr.source_rows(a, rows, "1.0.0", calls), {"orders": 42})
        # Each count is a warehouse job: when it ran is kept, for a reconcile.
        self.assertEqual((list(calls), calls["orders"]["modelPath"], calls["orders"]["error"]),
                         (["orders"], "m.malloy", False))
        self.assertLessEqual(calls["orders"]["start"], calls["orders"]["end"])
        self.assertEqual(tq.call_count, 1)
        self.assertEqual(tq.call_args.args[4], "run: orders -> { aggregate: rows__ is count() }")
        with unittest.mock.patch.object(qr, "timed_query",
                                        return_value={"rows": [], "error": "HTTP 403"}):
            self.assertEqual(qr.source_rows(a, rows, None), {"orders": None})

    def test_under_as_of_a_source_is_counted_with_the_same_cutoff(self):
        # A stored copy built after the cutoff and the live source then count
        # the same rows: uncut, the live count held rows written since.
        a = unittest.mock.Mock(publisher="http://h", environment="e", package="p", timeout=5,
                               as_of="2026-12-08T03:48:00Z", time_field=["orders=created_at"])
        rows = [{"qid": "q1", "source": "orders", "modelPath": "m.malloy", "error": None},
                {"qid": "q2", "source": "users", "modelPath": "u.malloy", "error": None}]
        with unittest.mock.patch.object(qr, "timed_query",
                                        return_value={"rows": [{"rows__": 7}], "error": None}) as tq:
            calls: dict = {}
            qr.source_rows(a, rows, None, calls)
        sent = {c.args[3]: c.args[4] for c in tq.call_args_list}
        self.assertEqual(sent["m.malloy"], "run: orders -> { where: `created_at` <= "
                         + qr.as_of_literal("2026-12-08T03:48:00Z") + "\n  aggregate: rows__ is count() }")
        # A source with no time field is counted whole, and says so.
        self.assertEqual(sent["u.malloy"], "run: users -> { aggregate: rows__ is count() }")
        self.assertEqual((calls["orders"]["as_of"], calls["users"]["as_of"]), ("2026-12-08T03:48:00Z", None))


class FloorAndNoise(unittest.TestCase):
    """What a target is read beside: the fastest the connection answers, and whether the timings can rank anything."""

    ROWS = [{"qid": "a", "source": "orders", "modelPath": "m.malloy", "givens": {"ORG": "x"}, "median_ms": 900,
             "min_ms": 850, "max_ms": 950, "served_by": {"kind": "live"}},
            {"qid": "b", "source": "orders", "modelPath": "m.malloy", "givens": {"ORG": "x"}, "median_ms": 2000,
             "min_ms": 1000, "max_ms": 4000, "served_by": {"kind": "live"}}]
    ARGS = argparse.Namespace(publisher="p", environment="e", package="k", timeout=9, as_of=None, time_field=None)

    def test_the_floor_is_a_query_that_reads_nothing_and_a_near_target_warns(self):
        sent = []

        def fake(*a, **kw):
            sent.append((a[4], kw["givens"]))
            return {"executionTimeMs": 800, "error": None}
        with unittest.mock.patch.object(qr, "timed_query", fake):
            low = qr.floor(self.ARGS, self.ROWS, None)
        self.assertEqual(sent[0], ("run: orders -> { where: false; aggregate: n__ is count() }", {"ORG": "x"}))
        self.assertEqual(low, {"ms": 800, "by": "a query on orders that reads no rows"})
        said = qr.fmt_floor(low, 1000)
        self.assertEqual(said[0], "floor 800 ms (a query on orders that reads no rows)   target 1000 ms")
        self.assertIn("80% of the target", said[1])
        self.assertEqual(len(qr.fmt_floor(low, 5000)), 1)
        # Refused, it is the fastest repeat.
        with unittest.mock.patch.object(qr, "timed_query", lambda *a, **k: {"error": "HTTP 403"}):
            self.assertEqual(qr.floor(self.ARGS, self.ROWS, None), {"ms": 850, "by": "the fastest repeat (a)"})

    def test_wide_repeats_are_called_too_noisy_with_how_many_to_use(self):
        got = qr.too_noisy(self.ROWS, 3, 0.2)
        self.assertEqual((got["qids"], got["repeats"]), (["b"], 15))
        self.assertEqual(qr.fmt_noise(got, 3), [
            "! the timings of 1 query are too noisy to rank options by (b): b took 1000 to 4000 ms over 3 repeats, "
            "2000 typical. Fix: replay with --repeats 15"])
        self.assertIsNone(qr.too_noisy(self.ROWS[:1], 3, 0.2))
        # Under min_delta_ms a wide share is the clock's noise, not the query's.
        self.assertIsNone(qr.too_noisy([{"qid": "c", "median_ms": 8, "min_ms": 4, "max_ms": 14}], 3, 0.2))

    def test_a_gated_source_is_counted_with_its_queries_givens(self):
        sent = []

        def fake(*a, **kw):
            sent.append(kw["givens"])
            return {"rows": [{"rows__": 3}], "error": None}
        with unittest.mock.patch.object(qr, "timed_query", fake):
            self.assertEqual(qr.source_rows(self.ARGS, self.ROWS, None), {"orders": 3})
            qr.source_rows(self.ARGS, [*self.ROWS, {**self.ROWS[0], "givens": {"ORG": "y"}}], None)
        self.assertEqual(sent, [{"ORG": "x"}, None])


class NoRowsHere(unittest.TestCase):
    """A query that returns nothing here has no time worth keeping, and says why it found nothing."""

    def row(self, rows, qid="q", givens=None):
        a = argparse.Namespace(publisher="p", environment="e", package="k", repeats=2, timeout=1)
        one = lambda *x, **k: {"rows": rows, "error": None, "executionTimeMs": 3, "servedFrom": None,  # noqa: E731
                               "queryCostBytes": 1, "roundTripMs": 5, "path": {"servedBy": {"kind": "live"}}}
        with unittest.mock.patch.object(qr, "timed_query", side_effect=one):
            return qr.time_one({"qid": qid, "query": "run: s -> v", "modelPath": "m", "source": "s", "givens": givens}, a, None)

    def test_it_is_left_out_of_every_time_and_is_no_error(self):
        empty, full = self.row([], "a", {"STORES": ["west"]}), {**self.row([{"n": 5}], "b"), "median_ms": 2000.0}
        s = qr.summarize([empty, full], None)
        self.assertEqual((s["empty"], s["errors"], s["queries"]), (["a"], 0, 2))
        self.assertEqual((s["p50_ms"], s["total_ms"], s["share_over_slow"]), (2000.0, 2000.0, 1.0))
        self.assertEqual((empty["median_ms"], empty["empty_ms"]), (None, 3))
        self.assertIsNotNone(empty["rows_sha"])           # an answer that turned empty is still a changed answer
        self.assertIsNone(qr.too_noisy([empty], 2, 0.1))

    def test_one_row_of_zeros_and_nulls_is_marked_and_stays_timed(self):
        zero, real = self.row([{"n": 0, "avg": None}], "a"), self.row([{"n": 0, "region": "north"}], "b")
        self.assertTrue(zero["maybe_empty"])
        self.assertNotIn("maybe_empty", real)
        self.assertEqual((zero["median_ms"], qr.summarize([zero, real], None)["maybe_empty"]), (3, ["a"]))

    def test_a_count_of_the_source_settles_the_row_of_zeros(self):
        rows = [self.row([{"n": 0}], "a", {"STORES": ["west"]}), self.row([{"n": 0}], "b")]
        qr.settle_empty(rows, {"s": 0})
        self.assertEqual([(r.get("empty"), r["median_ms"], "maybe_empty" in r) for r in rows], [(True, None, False)] * 2)
        rows = [self.row([{"n": 0}], "a")]
        qr.settle_empty(rows, {"s": 4})
        self.assertEqual((rows[0].get("empty"), rows[0]["median_ms"]), (None, 3))

    def test_the_likely_cause_is_said(self):
        rows = [self.row([], "a", {"STORES": ["west"]}), self.row([], "b")]
        said = "\n".join(qr.fmt_empty(rows, {"s": None}))
        self.assertIn('a: no rows; the given STORES=["west"] may name a value with no data here', said)
        self.assertIn("b: no rows; a value it filters on may have no data here", said)
        self.assertIn('s holds no rows here with STORES=["west"]', "\n".join(qr.fmt_empty(rows[:1], {"s": 0})))
        self.assertEqual(qr.fmt_empty([self.row([{"n": 5}])], {}), [])


class NoGivens(unittest.TestCase):
    def test_only_an_access_refusal_that_sent_no_givens_names_the_flag(self):
        rows = [{"qid": "a", "error": "HTTP 403: {\"reason\": \"ACCESS_DENIED\"}"},
                {"qid": "b", "error": "HTTP 400: Given 'REGION' has no value and no default"},
                {"qid": "c", "error": "HTTP 403: denied", "givens": {"REGION": "EU"}},
                {"qid": "d", "error": "HTTP 400: no such field"}, {"qid": "e", "error": None}]
        [line] = qr.fmt_no_givens(rows)
        self.assertIn("2 queries were refused for access and sent no givens: a, b.", line)
        self.assertIn("workload_from_logs.py --given NAME=VALUE", line)
        self.assertEqual(qr.fmt_no_givens(rows[2:]), [])


class StubPublisher(http.server.BaseHTTPRequestHandler):
    bodies: list = []
    rows = [{"category": "a", "n": 1}]
    fail = False
    fail_body = b'{"message": "down"}'

    # GET /api/v0/status's body, when a test sets one; otherwise GET is not
    # served at all (501), as before.
    status = None
    # Other GET routes a test serves: path -> (HTTP status, body).
    routes: dict = {}
    # (text, event): a query that holds the text is answered only once the event is set.
    hold: tuple | None = None

    def log_message(self, *a):
        pass

    def do_GET(self):
        code, body = StubPublisher.routes.get(self.path.split("?")[0], (None, None))
        if code:
            self.send_response(code)
            self.end_headers()
            self.wfile.write(json.dumps(body).encode())
            return
        if StubPublisher.status is None or self.path.split("?")[0] != "/api/v0/status":
            self.send_response(501)
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(StubPublisher.status).encode())

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        StubPublisher.bodies.append(body)
        if StubPublisher.hold and StubPublisher.hold[0] in (body.get("query") or ""):
            StubPublisher.hold[1].wait(30)
        if StubPublisher.fail:
            self.send_response(StubPublisher.fail if isinstance(StubPublisher.fail, int)
                               and not isinstance(StubPublisher.fail, bool) else 500)
            self.end_headers()
            self.wfile.write(StubPublisher.fail_body)
            return
        out = json.dumps({"result": json.dumps(self.rows), "executionTimeMs": 12,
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
            r = qr.timed_query(f"http://127.0.0.1:{srv.server_port}", "e", "p",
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


    def test_compiled_sql_asks_the_compile_route_for_the_sql_of_the_same_query(self):
        seen = []

        class Compile(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_POST(self):
                seen.append((self.path, json.loads(self.rfile.read(int(self.headers["Content-Length"])))))
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps({"status": "success", "problems": [], "sql": "SELECT 1"}).encode())
        srv = http.server.HTTPServer(("127.0.0.1", 0), Compile)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            got = qr.measure_replay.compiled_sql(f"http://127.0.0.1:{srv.server_port}", "e", "p", "m.malloy",
                                              "run: t -> v", version="1.0.1", givens={"region": "west"})
        finally:
            srv.shutdown()
            srv.server_close()
        self.assertEqual(got, ("SELECT 1", None))
        self.assertEqual(seen, [("/api/v0/environments/e/packages/p/models/m.malloy/compile?versionId=1.0.1",
                                 {"source": "run: t -> v", "scope": "append", "includeSql": True,
                                  "givens": {"region": "west"}})])

    def test_a_refused_query_keeps_its_status_and_reason(self):
        srv = http.server.HTTPServer(("127.0.0.1", 0), StubPublisher)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        StubPublisher.fail = 409
        StubPublisher.fail_body = json.dumps({
            "code": 409, "reason": "EXTRACT_AWAITING_BUILD",
            "message": "EXTRACT_AWAITING_BUILD: the extract into lake.orders (source orders in "
                       "o.malloy) cannot answer: it has no built table here yet." + " x" * 300}).encode()
        try:
            r = qr.timed_query(f"http://127.0.0.1:{srv.server_port}", "e", "p", "m.malloy",
                                           "run: orders -> v")
        finally:
            StubPublisher.fail, StubPublisher.fail_body = False, b'{"message": "down"}'
            srv.shutdown()
            srv.server_close()
        # The reason is read from the whole body, never cut off with the message.
        self.assertEqual((r["httpStatus"], r["errorReason"]), (409, "EXTRACT_AWAITING_BUILD"))
        self.assertTrue(r["error"].startswith("HTTP 409: "))

    def test_a_source_refused_extract_is_named_by_its_finding_not_a_legacy_reason(self):
        srv = http.server.HTTPServer(("127.0.0.1", 0), StubPublisher)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        StubPublisher.fail = 409
        StubPublisher.fail_body = json.dumps({
            "code": 409, "reason": "SOURCE_REFUSED",
            "finding": {"code": "load-table-expired"},
            "extract": {"target": "lake.orders", "modelPath": "o.malloy"},
            "detail": {"legacyReason": "EXTRACT_EXPIRED"},
            "message": "refused"}).encode()
        try:
            r = qr.timed_query(f"http://127.0.0.1:{srv.server_port}", "e", "p", "m.malloy",
                                           "run: orders -> v")
        finally:
            StubPublisher.fail, StubPublisher.fail_body = False, b'{"message": "down"}'
            srv.shutdown()
            srv.server_close()
        # A stray detail.legacyReason (0.25.x) is not read.
        self.assertEqual((r["errorReason"], r["errorFindingCode"], r["errorExtract"]),
                         ("SOURCE_REFUSED", "load-table-expired", True))
        self.assertNotIn("errorLegacyReason", r)
        self.assertEqual(qr.extract_refusal(r), "EXTRACT_EXPIRED")
        self.assertFalse(qr.retry_once(r))


# A path report for a query an extract answered (docs/extracts.md, "The path
# report"): servedBy.kind extract, with each extract it read.
EXTRACT_PATH = {"query": {"sourceName": "orders", "groupedBy": ["status"], "filteredBy": [],
                          "measures": ["revenue"]},
                "servedBy": {"kind": "extract", "extracts": [
                    {"target": "lake.orders", "physicalTableName": "orders__x0123456789abcdef__g3",
                     "generation": 3, "snapshot": 41, "dataAsOf": "2026-12-07T06:00:00Z"},
                    {"target": "lake.accounts", "physicalTableName": "accounts__x0123456789abcdef__g1",
                     "generation": 1, "snapshot": 40, "dataAsOf": "2026-12-06T06:00:00Z"}]},
                "considered": [], "notConsidered": [], "warnings": []}


class Extracts(unittest.TestCase):
    def a(self, repeats=2):
        return unittest.mock.Mock(publisher="http://h", environment="e", package="p",
                                  timeout=5, repeats=repeats)

    def answers(self, *reasons):
        """timed_query's answers in order: a reason is a refusal (409, or 400
        for the two refinement and timezone reasons), None an extract's answer."""
        sent = []
        it = iter(reasons)

        def one(*a, **k):
            reason = next(it, None)
            sent.append(reason)
            if reason:
                code = 400 if reason in ("EXTRACT_REFINEMENT_REFUSED", "EXTRACT_TIMEZONE_REFUSED") else 409
                return {"rows": [], "error": f"HTTP {code}: {{\"code\": {code}}}", "httpStatus": code,
                        "errorReason": reason, "executionTimeMs": None, "servedFrom": None,
                        "queryCostBytes": None, "path": None, "roundTripMs": None}
            return {"rows": [{"n": 1}], "error": None, "executionTimeMs": 7, "servedFrom": "extract",
                    "queryCostBytes": 0, "path": EXTRACT_PATH, "roundTripMs": 9}
        return one, sent

    def test_an_extract_answer_is_its_own_tier_with_its_data_age(self):
        one, _ = self.answers()
        with unittest.mock.patch.object(qr, "timed_query", side_effect=one):
            row = qr.time_one({"qid": "q", "query": "run: orders -> v", "modelPath": "m"}, self.a(), None)
        sb = row["served_by"]
        self.assertEqual((sb["kind"], sb["dataAsOf"]), ("extract", "2026-12-06T06:00:00Z"))
        self.assertEqual([e["generation"] for e in sb["extracts"]], [3, 1])
        self.assertEqual(qr.rules.ran_on(sb["kind"], sb.get("tier"), row["served_from"]), qr.rules.LAKE)
        s = qr.summarize([{**row, "slow": False}], None)
        self.assertEqual((s["answered_by"], s["served_from_storage"]), ({"extract": 1}, 1))
        self.assertEqual(s["extract_data_as_of"], "2026-12-06T06:00:00Z")

    def test_a_source_refused_extract_is_read_by_its_finding_and_extract(self):
        # Publisher 0.25.0: SOURCE_REFUSED, the finding's code and an extract object.
        got = {"errorReason": "SOURCE_REFUSED", "errorFindingCode": "load-table-unbuilt",
               "errorExtract": True}
        self.assertEqual(qr.extract_refusal(got), "EXTRACT_AWAITING_BUILD")
        self.assertTrue(qr.retry_once(got))
        # A legacy reason is never read: with no finding or extract it names nothing.
        legacy = {"errorReason": "SOURCE_REFUSED", "errorLegacyReason": "EXTRACT_AWAITING_BUILD"}
        self.assertIsNone(qr.extract_refusal(legacy))
        self.assertFalse(qr.retry_once(legacy))
        # A stored refuse table's unbuilt carries no extract object: no retry, no extract reason.
        stored = {"errorReason": "SOURCE_REFUSED", "errorFindingCode": "load-table-unbuilt"}
        self.assertIsNone(qr.extract_refusal(stored))
        self.assertFalse(qr.retry_once(stored))
        # Expiry is never retried.
        expired = {"errorReason": "SOURCE_REFUSED", "errorFindingCode": "load-table-expired", "errorExtract": True}
        self.assertEqual(qr.extract_refusal(expired), "EXTRACT_EXPIRED")
        self.assertFalse(qr.retry_once(expired))
        refused = {"errorReason": "SOURCE_REFUSED", "errorFindingCode": "extract-origin-unreachable",
                   "errorExtract": True}
        self.assertEqual(qr.extract_refusal(refused), "EXTRACT_REFUSED")
        self.assertFalse(qr.retry_once(refused))
        self.assertIsNone(qr.extract_refusal({"errorReason": "SOURCE_REFUSED"}))
        self.assertEqual(qr.extract_refusal({"errorReason": "EXTRACT_REFUSED"}), "EXTRACT_REFUSED")

    def test_awaiting_build_gets_one_retry_and_expired_none(self):
        # The first attempt is refused awaiting a build; its retry answers.
        one, sent = self.answers("EXTRACT_AWAITING_BUILD", None, None, None)
        with unittest.mock.patch.object(qr, "timed_query", side_effect=one):
            row = qr.time_one({"qid": "q", "query": "run: orders -> v", "modelPath": "m"}, self.a(), None)
        self.assertIsNone(row["error"])
        self.assertEqual(len(sent), 4)
        self.assertEqual([c["role"] for c in row["call_log"]], ["other", "warmup", "timed", "timed"])
        self.assertEqual(row["call_log"][0]["error_reason"], "EXTRACT_AWAITING_BUILD")
        # The refused call did not say what it read, so what the replay read is not known.
        self.assertIsNone(row["replay_bytes"])
        # An expired copy is not retried: every replica computes the same instant.
        self.assertFalse(qr.retry_once({"errorReason": "EXTRACT_EXPIRED"}))

    def test_a_refusal_that_outlasts_its_retry_is_a_failed_query_never_slow_or_live(self):
        one, sent = self.answers(*["EXTRACT_AWAITING_BUILD"] * 6)
        with unittest.mock.patch.object(qr, "timed_query", side_effect=one):
            row = qr.time_one({"qid": "q", "query": "run: orders -> v", "modelPath": "m"}, self.a(), None)
        # Three calls (a warm-up and two timed), each tried exactly twice.
        self.assertEqual(len(sent), 6)
        self.assertEqual((row["error_reason"], row["median_ms"]), ("EXTRACT_AWAITING_BUILD", None))
        self.assertTrue(row["error"].startswith("EXTRACT_AWAITING_BUILD: HTTP 409"))
        s = qr.summarize([row], 1)
        self.assertEqual((s["errors"], s["slow"], s["answered_by"]), (1, [], {}))
        self.assertEqual(s["extract_refused"], {"EXTRACT_AWAITING_BUILD": ["q"]})

    def test_refused_expired_never_retried_reasons_fail_at_once(self):
        for reason in ("EXTRACT_REFUSED", "EXTRACT_REFINEMENT_REFUSED", "EXTRACT_TIMEZONE_REFUSED"):
            one, sent = self.answers(*[reason] * 3)
            with unittest.mock.patch.object(qr, "timed_query", side_effect=one):
                row = qr.time_one({"qid": "q", "query": "run: orders -> v", "modelPath": "m"}, self.a(), None)
            self.assertEqual((len(sent), row["error_reason"]), (3, reason), reason)


class ReplayBase(unittest.TestCase):
    """A set of two queries and a stub server to replay them against."""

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

    def replay(self, label, *extra, mat=None, sha="s1", load=None, version="1.0.0", run="base"):
        """`mat`, `sha` and `load` are what the server says of its tables, its model and its load of it; a list says
        them one after the other, the last again from then on."""
        def says(x):
            left = list(x) if isinstance(x, list) else [x]
            return lambda *a, **k: left.pop(0) if len(left) > 1 else left[0]
        shas, loads, mats = says(sha), says(load), says(mat)

        def identity(*a):
            got = {"sourceContentSha": shas(), "servedRevision": loads()}
            return {k: v for k, v in got.items() if v}
        out = io.StringIO()
        with unittest.mock.patch.object(qr, "package_version", return_value={"id": version}), \
                unittest.mock.patch.object(qr, "materialization_state", lambda *a, **k: mats() or {}), \
                unittest.mock.patch.object(qr.publisher_rest, "package_identity", identity), \
                contextlib.redirect_stdout(out):
            code = qr.main(["--set", str(self.set), *(["--from", run] if run else []), "--label", label,
                            "--publisher", self.url, *extra])
        return code, out.getvalue(), self.root / "w" / "runs" / label


class Replay(ReplayBase):
    """A whole replay, then a second one compared with it, against a stub server."""

    STALE = {"operationalState": "serving", "loadErrors": [
        {"environment": "e", "package": "other", "message": "not this one", "stale": True},
        {"environment": "e", "package": "p", "stale": True, "failedAt": "2026-12-10T01:00:00Z",
         "message": "orders.malloy:3:1: error: no such field 'x'"}]}

    def test_a_replay_another_server_answered_is_not_written(self):
        said = [{"read": True, "stale": False, "bootId": b} for b in ("one", "two")]
        with unittest.mock.patch.object(qr, "model_status", side_effect=said), self.assertRaises(SystemExit) as cm:
            self.replay("perf-two")
        self.assertIn("another server answered", str(cm.exception))
        self.assertFalse((self.root / "w" / "runs" / "perf-two" / "run.json").exists())

    def test_a_stale_package_is_refused_before_anything_is_timed(self):
        StubPublisher.status, StubPublisher.bodies = self.STALE, []
        self.addCleanup(setattr, StubPublisher, "status", None)
        with self.assertRaises(SystemExit) as cm:
            self.replay("perf-stale")
        msg = str(cm.exception)
        self.assertIn("serves package p in e stale", msg)
        self.assertIn("no such field 'x'", msg)
        self.assertIn("fix the model", msg)
        self.assertIn("--allow-stale", msg)
        self.assertEqual(StubPublisher.bodies, [])
        self.assertFalse((self.root / "w" / "runs" / "perf-stale" / "run.json").exists())

    def test_allow_stale_times_it_and_records_the_check(self):
        StubPublisher.status = self.STALE
        self.addCleanup(setattr, StubPublisher, "status", None)
        code, out, d = self.replay("perf-stale-ok", "--allow-stale")
        self.assertEqual(code, 0)
        self.assertIn("served stale (--allow-stale)", out)
        st = json.loads((d / "run.json").read_text())["materialization"]["modelStatus"]
        self.assertEqual((st["read"], st["stale"], st["allowed"], st["failedAt"]),
                         (True, True, True, "2026-12-10T01:00:00Z"))

    def test_another_version_s_stale_entry_does_not_refuse_a_pinned_replay(self):
        StubPublisher.status = {"operationalState": "serving", "loadErrors": [
            {"environment": "e", "package": "p", "versionId": "0.9.0", "stale": True, "message": "old one"}]}
        self.addCleanup(setattr, StubPublisher, "status", None)
        code, _, d = self.replay("perf-pinned", "--target-version", "1.0.0")
        self.assertEqual(code, 0)
        self.assertEqual(json.loads((d / "run.json").read_text())["materialization"]["modelStatus"],
                         {"read": True, "stale": False})
        # The pinned version's own entry still refuses it.
        StubPublisher.status["loadErrors"][0]["versionId"] = "1.0.0"
        with self.assertRaises(SystemExit):
            self.replay("perf-pinned-stale", "--target-version", "1.0.0")

    def test_a_current_package_and_an_unreadable_status_are_recorded_not_refused(self):
        StubPublisher.status = {"operationalState": "serving", "loadErrors": [
            {"environment": "e", "package": "other", "stale": True, "message": "m"}]}
        self.addCleanup(setattr, StubPublisher, "status", None)
        code, _, d = self.replay("perf-current")
        self.assertEqual(code, 0)
        self.assertEqual(json.loads((d / "run.json").read_text())["materialization"]["modelStatus"],
                         {"read": True, "stale": False})
        StubPublisher.status = None
        code, _, d = self.replay("perf-unread")
        self.assertEqual(code, 0)
        st = json.loads((d / "run.json").read_text())["materialization"]["modelStatus"]
        self.assertEqual((st["read"], st["stale"]), (False, None))

    def test_a_transient_stale_package_is_told_to_wait_not_to_fix_the_model(self):
        st = {"read": True, "stale": True, "transient": True, "message": "database refused"}
        msg = qr.stale_refusal("http://x", "e", "p", st)
        self.assertIn("not a model fault", msg)
        self.assertNotIn("fix the model", msg)

    def test_an_unbuilt_extract_is_warned_as_refused_never_as_live(self):
        _, out, _ = self.replay("perf-x", mat={"persistSources": ["orders"], "extractSources": ["orders"],
                                               "extracts": [{"source": "orders", "state": "awaiting_build"}],
                                               "bound": False})
        self.assertNotIn("computes live", out)
        self.assertIn("1 extract(s) not serving: orders awaiting_build", out)
        # Once bound, nothing to say, whatever the package's binding fields.
        _, out, _ = self.replay("perf-y", mat={"persistSources": ["orders"], "extractSources": ["orders"],
                                               "extracts": [{"source": "orders", "state": "bound"}],
                                               "bound": True})
        self.assertNotIn("not serving", out)
        self.assertNotIn("computes live", out)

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
        # The stub has no status route, so the release is unknown, not guessed.
        self.assertIn("publisherVersion", meta)
        self.assertIsNone(meta["publisherVersion"])
        self.assertEqual(meta["publisherVersionOf"], "local")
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
        with unittest.mock.patch.object(qr, "base_version", return_value="1.2.0"), \
                unittest.mock.patch.object(qr, "served_package_dir", return_value=None):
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

    def test_one_version_is_noise_only_when_its_content_and_builds_are_unchanged(self):
        def same(**kw):
            _, _, d = self.replay("perf-2", "--from", "perf-1", "--baseline", "perf-1", **kw)
            got = json.loads((d / "summary.json").read_text())["compare"]["sameVersion"]
            shutil.rmtree(d)
            return got
        self.replay("perf-1")
        self.assertTrue(same())
        # A watched package keeps its version across an edit.
        self.assertFalse(same(sha="s2"))
        # A build changes what answers with no edit.
        self.assertFalse(same(mat={"builds": [{"source": "orders", "origin": "extract", "buildMs": 9434}]}))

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

    def test_a_replay_in_which_most_queries_errored_is_incomplete_and_never_the_record(self):
        StubPublisher.fail = True
        try:
            code, out, d = self.replay("perf-dead")
        finally:
            StubPublisher.fail = False
        self.assertEqual(code, 1)
        self.assertIn("! 2 of 2 queries errored, more than 50% of them", out)
        self.assertEqual(json.loads((d / "run.json").read_text())["status"], "incomplete")
        self.assertIsNone(ri.record(ri.set_runs(qr.config.load(self.set)), "perf"))

    def test_a_401_stops_at_the_first_query_and_names_the_token_variable(self):
        StubPublisher.fail, StubPublisher.bodies = 401, []
        try:
            with unittest.mock.patch.dict(qr.os.environ, {}, clear=False):
                qr.os.environ.pop("EVAL_PUBLISHER_TOKEN", None)
                with self.assertRaises(SystemExit) as e:
                    self.replay("perf-401")
        finally:
            StubPublisher.fail = False
        host = self.url.split("//", 1)[1]
        self.assertEqual(str(e.exception),
                         f"401 from {host}: set EVAL_PUBLISHER_TOKEN to a token for that host")
        # One query sent (its warm-up), not every query in the workload.
        self.assertEqual(len(StubPublisher.bodies), 1)
        self.assertFalse((self.root / "w" / "runs" / "perf-401" / "run.json").exists())

    def test_a_401_with_a_token_set_says_the_host_refused_it(self):
        StubPublisher.fail = 401
        try:
            with unittest.mock.patch.dict(qr.os.environ, {"EVAL_PUBLISHER_TOKEN": "t0k"}):
                with self.assertRaises(SystemExit) as e:
                    self.replay("perf-401b")
        finally:
            StubPublisher.fail = False
        self.assertIn("set EVAL_PUBLISHER_TOKEN to a token for that host (one is set, and that "
                      "host refused it)", str(e.exception))
        self.assertNotIn("t0k", str(e.exception))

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

    def test_a_query_on_a_linear_report_is_replayed(self):
        """GET /models leaves a report with layout="linear" out, and its queries were dropped as "no longer
        serves" although the server answers them at the report's own path."""
        wl = self.root / "day.jsonl"
        wl.write_text('{"qid": "tile", "query": "run: orders -> a", "modelPath": "story.malloy"}\n'
                      '{"qid": "old", "query": "run: orders -> b", "modelPath": "gone.malloy"}\n'
                      '{"qid": "model", "query": "run: orders -> c", "modelPath": "m.malloy"}\n')
        pkg = "/api/v0/environments/e/packages/p"
        models, story = (200, [{"path": "m.malloy"}]), (200, [{"path": "story.malloy", "layout": "linear"}])
        ran = lambda d: sorted(json.loads(x)["qid"] for x in (d / "results.jsonl").read_text().splitlines())  # noqa: E731
        for i, (routes, want, said) in enumerate((
                ({"/models": models, "/reports": story}, ["model", "tile"], "(renamed or deleted since they were logged): old"),
                # An older server has no such route: it lists every model it has under /models.
                ({"/models": models, "/reports": (404, {})}, ["model"], ": old, tile"),
                # A failed read says nothing about what is served: no query is left out for its model.
                ({"/models": models, "/reports": (500, {})}, ["model", "old", "tile"], ""),
                ({"/models": (500, {}), "/reports": story}, ["model", "old", "tile"], ""))):
            with self.subTest(i), unittest.mock.patch.dict(
                    StubPublisher.routes, {pkg + k: v for k, v in routes.items()}):
                code, out, d = self.replay(f"day-{i}", "--queries", str(wl), run=None)
                self.assertEqual((code, ran(d)), (0, want))
                self.assertIn(said, out)
                self.assertEqual("left out" in out, bool(said))

    def test_a_workload_built_from_logs_is_read_with_its_fractional_counts(self):
        import workload_from_logs as wfl
        wl = self.root / "from-logs.jsonl"
        lines = wfl.per_day([{"query": "run: a -> b", "modelPath": "m.malloy", "count": 3}], 7.0)
        wl.write_text("".join(json.dumps(w) + "\n" for w in lines))
        got = qr.workload(wl, None)
        self.assertEqual([q["count"] for q in got], [0.4286])

    def test_a_workload_line_that_is_not_a_query_is_named_with_the_fix(self):
        wl = self.root / "bad.jsonl"
        for text, said in (('{"q": "x"}\n', "`query` string"), ("not json\n", "one JSON object per line"),
                           ('{"query": "run: a -> b", "count": 0}\n', "positive number"),
                           ('{"query": "run: a -> b", "count": -0.5}\n', "positive number"),
                           ('{"query": "run: a -> b", "count": true}\n', "positive number"),
                           ('{"query": "run: a -> b", "count": "3"}\n', "positive number")):
            wl.write_text(text)
            with self.assertRaises(SystemExit) as e:
                qr.workload(wl, None)
            self.assertIn(said, str(e.exception))
        # Two lines of one query are one query: they agree on what the caller runs when it is empty.
        two = '{"query": "run: a -> b"%s}\n{"query": "run: a -> b"%s}\n'
        old = ', "when_empty": "run: c -> d"'
        wl.write_text(two % (old, old))
        self.assertEqual([(q["count"], q["when_empty"]) for q in qr.workload(wl, None)], [(2, "run: c -> d")])
        for lines in ((old, ""), ("", old)):
            wl.write_text(two % lines)
            with self.assertRaisesRegex(SystemExit, "Invalid when_empty on .*:2"):
                qr.workload(wl, None)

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
        self.assertEqual([(e["source"], e["build_ms"]) for e in b["each"]], [("orders", 300), ("items", None)])
        self.assertIn("build cost: 2 table(s), 300 ms to build (1 did not report a build time)", out)
        self.assertIn("(baseline: 1 table(s), 400 ms to build)", out)
        row = next(r for r in ri.set_runs(qr.config.load(self.set)) if r["run"] == "perf-2")
        self.assertEqual(row["build_ms"], 300)

    def test_two_tables_of_one_source_are_two_entries(self):
        b = qr.build_summary([{"source": "orders", "table": "s.by_day", "buildMs": 50, "rows": 30},
                              {"source": "orders", "table": "s.by_month", "buildMs": None, "rows": 1}])
        self.assertEqual([(e["table"], e["build_ms"]) for e in b["each"]], [("s.by_day", 50), ("s.by_month", None)])
        self.assertEqual((b["build_ms"], b["unreported"]["build_ms"]), (50, 1))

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
            (d / "results.jsonl").write_text(json.dumps(result("q1", ms, served_from=["none"])) + "\n")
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
            (d / "results.jsonl").write_text(json.dumps(result("q1", 10, served_from=["none"])) + "\n")
            (d / "summary.json").write_text(json.dumps({"p50_ms": 10, "total_ms": 10, "queries": 1}))
        names = [r["version"] for r in ri.versions(ri.runs(w))]
        self.assertEqual(names[:2], ["1.2.0 (unpublished)", "1.1.0 (unpublished)"])




class DescribedDraft(ReplayBase):
    def test_a_replay_records_the_files_whose_descriptions_alone_differed(self):
        from boxes import measure_replay, pin_replay
        for label, extra, want in (("perf-d", ("--only-described", "m.malloy"), ["m.malloy"]), ("perf-n", (), None)):
            code, out, d = self.replay(label, *extra)
            self.assertEqual((code, "the draft timed is not the published version: m.malloy" in out), (0, bool(want)))
            meta = json.loads((d / "run.json").read_text())
            self.assertEqual(meta.get("onlyDescribed"), want)
            m = measure_replay.measure_run(d, pin_replay.workload_of_run(d), pin_replay.subject_of_run(meta))
            self.assertEqual(m.settings.get("only_described"), want)


class StoppedReplay(ReplayBase):
    """A replay a host's time limit or a person kills: each finished timing is kept, the same command goes on
    from it, and what is there until then is no run."""

    def sent(self):
        return [b["query"] for b in StubPublisher.bodies if "query" in b]

    def stopped(self, label, **kw):
        """A replay stopped on its second query, the first one timed."""
        real = qr.time_one

        def time_one(q, a, version):
            if q["qid"] == "q2":
                raise KeyboardInterrupt
            return real(q, a, version)
        with unittest.mock.patch.object(qr, "time_one", time_one), self.assertRaises(KeyboardInterrupt):
            self.replay(label, **kw)
        gc.collect()  # the stopped command's process would have ended, and its lock with it
        del StubPublisher.bodies[:]
        d = self.root / "w" / "runs" / label
        self.assertEqual([x["row"]["qid"] for x in self.lines(d) if "row" in x], ["q1"])
        return d

    def lines(self, d):
        return [json.loads(x) for x in (d / qr.TIMINGS).read_text().splitlines()]

    def test_a_killed_replay_keeps_its_timings_and_the_same_command_goes_on(self):
        pkg = "/api/v0/environments/e/packages/p"
        words = ["--set", str(self.set), "--from", "base", "--label", "perf-k", "--publisher", self.url]
        d, go = self.root / "w" / "runs" / "perf-k", threading.Event()
        del StubPublisher.bodies[:]
        with unittest.mock.patch.dict(StubPublisher.routes, {pkg + "/status": (200, {"sourceContentSha": "s1"})}):
            with unittest.mock.patch.object(StubPublisher, "hold", ("items", go)):
                p = subprocess.Popen([sys.executable, str(HERE / "query_replay.py"), *words],
                                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                try:
                    until = time.monotonic() + 30
                    while not any("items" in q for q in self.sent()) and time.monotonic() < until:
                        time.sleep(0.02)
                finally:
                    p.kill()
                    p.wait()
                    go.set()
            self.assertEqual([x["row"]["qid"] for x in self.lines(d) if "row" in x], ["q1"])
            # Half a replay is no run: nothing lists it, and it is no replay to compare with or replay from.
            self.assertFalse((d / "run.json").exists() or (d / "results.jsonl").exists())
            self.assertNotIn("perf-k", [r["run"] for r in ri.runs(self.root / "w")])
            for flag in ("--baseline", "--from"):
                with self.assertRaises(SystemExit) as e:
                    qr.main([*(words[:2] if flag == "--from" else words[:4]), flag, "perf-k", "--publisher", self.url])
                self.assertIn(f"Invalid {flag} 'perf-k'", str(e.exception))
            del StubPublisher.bodies[:]
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertEqual(qr.main(words), 0)
        self.assertIn("going on: 1 of 2 queries are timed already", out.getvalue())
        self.assertFalse([q for q in self.sent() if "orders -> a" in q], "q1 is not timed again")
        self.assertEqual([json.loads(x)["qid"] for x in (d / "results.jsonl").read_text().splitlines()], ["q1", "q2"])
        self.assertEqual(json.loads((d / "rows" / "q1.json").read_text()), StubPublisher.rows)
        self.assertEqual(json.loads((d / "summary.json").read_text())["total_ms"], 24)
        meta = json.loads((d / "run.json").read_text())
        self.assertEqual((meta["status"], [x["timed"] for x in meta["continued"]]), ("complete", [1]))
        self.assertFalse((d / qr.TIMINGS).exists())

    def test_timings_of_another_model_workload_or_setting_are_put_aside(self):
        cold = ("--cold",)
        for i, (then, now, extra, why) in enumerate((
                ({}, {"sha": "s2"}, (), "the model changed since"),
                ({"mat": {"mode": "live"}}, {"mat": {"mode": "simulated"}}, (), "the tables changed since"),
                ({"mat": {}}, {"mat": {"persistSources": ["orders"], "bound": True}}, (), "the tables changed since"),
                ({}, {}, ("--only", "q1", "--only", "q2", "--repeats", "3"), "the settings changed since"),
                ({}, {}, cold, "the settings changed since"),
                ({}, {}, ("--only", "q1"), "the queries changed since"),
                ({"sha": None}, {"sha": None}, (), "the server did not say which model"))):
            with self.subTest(why, i=i):
                d = self.stopped(f"perf-{i}", **then)
                code, out, _ = self.replay(f"perf-{i}", *extra, **now)
                self.assertEqual(code, 0)
                self.assertIn(why, out)
                self.assertTrue([q for q in self.sent() if "orders -> a" in q], "q1 is timed again")
                self.assertTrue((d / "timings-1.jsonl").is_file())
                self.assertNotIn("continued", json.loads((d / "run.json").read_text()))

    def test_timings_hours_old_are_put_aside(self):
        d = self.stopped("perf-old")
        f = d / qr.TIMINGS
        f.write_text("".join(json.dumps({**x, **({"at": "2026-01-01T00:00:00Z"} if "at" in x else {})}) + "\n"
                             for x in self.lines(d)))
        self.assertIn("hours old", self.replay("perf-old")[1])

    def test_a_server_that_does_not_say_its_model_now_is_refused_and_the_timings_kept(self):
        for then, now in (({}, {"sha": None}), ({"mat": {"mode": "live"}}, {"mat": {}})):
            with self.subTest(now):
                label = f"perf-{len(then)}"
                d = self.stopped(label, **then)
                with self.assertRaises(SystemExit) as e:
                    self.replay(label, **now)
                self.assertIn("run the same command again once the server answers", str(e.exception))
                e = None
                gc.collect()
                self.assertIn("going on: 1 of 2", self.replay(label, **then)[1])

    def test_a_line_the_kill_cut_short_and_a_failed_query_are_asked_again(self):
        d = self.stopped("perf-cut")
        f = d / qr.TIMINGS
        row = next(x["row"] for x in self.lines(d) if "row" in x)
        bad = {**row, "qid": "q2", "error": "HTTP 500", "median_ms": None}
        f.write_text(f.read_text() + json.dumps({"at": qr.ledger.now(), "row": bad}) + "\n" + '{"at": "2026')
        code, out, _ = self.replay("perf-cut")
        self.assertEqual(code, 0)
        self.assertIn("going on: 1 of 2", out)
        rows = [json.loads(x) for x in (d / "results.jsonl").read_text().splitlines()]
        self.assertEqual([(r["qid"], r["error"]) for r in rows], [("q1", None), ("q2", None)])

    def clock(self, hours):
        """The replay's clock, set `hours` after a start."""
        at = f"2026-01-01T{int(hours):02d}:{round(hours % 1 * 60):02d}:00Z"
        return unittest.mock.patch.object(qr.ledger, "now", lambda: at)

    def test_commands_that_finish_no_query_still_go_on_hours_after_the_last_one_that_did(self):
        with self.clock(0):
            d = self.stopped("perf-h")

        def killed(*a):
            raise KeyboardInterrupt
        for hours in (1.5, 3, 4.5):
            with self.clock(hours), unittest.mock.patch.object(qr, "time_one", killed), \
                    self.assertRaises(KeyboardInterrupt):
                self.replay("perf-h")
            gc.collect()
            ended = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc).timestamp() + hours * 3600 + 110
            os.utime(d / qr.TIMINGS, (ended, ended))   # each command had 110 s
        with self.clock(6):
            _, out, _ = self.replay("perf-h")
        self.assertIn("going on: 1 of 2", out)
        self.assertEqual(self.lines_aside(d), [])

    def test_a_finished_baseline_is_as_fresh_as_the_confirm_going_on_beside_it(self):
        with self.clock(0):
            _, _, d = self.replay("perf-xb", "--until-recorded")
        confirm = self.root / "w" / "runs" / "perf-x"
        with self.clock(1.5):
            self.stopped("perf-x")
        with (confirm / qr.TIMINGS).open("a") as f:
            f.write('{"at": "2026')   # the kill cut this one short
        words = ("--until-recorded", "--beside", str(confirm))
        with self.clock(3):
            self.assertIn("every query is timed already", self.replay("perf-xb", *words)[1])
            self.assertIn("the model changed", self.replay("perf-xb", *words, sha="s2")[1])
        with self.clock(6):   # neither has gone on for over two hours
            self.assertIn("the last line there is 3.0 hours old", self.replay("perf-xb", *words, sha="s2")[1])

    def test_a_replay_still_running_is_never_joined_by_a_second(self):
        d = self.stopped("perf-two")
        first = qr.Timings(d)
        with self.assertRaises(SystemExit) as e:
            self.replay("perf-two")
        self.assertIn("another command is replaying into", str(e.exception))
        first.file.close()

    def test_a_model_changed_while_the_replay_ran_is_no_result(self):
        # Put back before the end too: B was seen after q2, and the end reads A again.
        for i, sha in enumerate((["s1", "s2"], ["s1", "s1", "s2", "s1"])):
            with self.subTest(sha):
                with self.assertRaises(SystemExit) as e:
                    self.replay(f"perf-e{i}", sha=sha, version=None)
                self.assertIn("the model changed while the replay ran", str(e.exception))
                self.assertEqual(sorted(f.name for f in (self.root / "w" / "runs" / f"perf-e{i}").iterdir()),
                                 ["timings-1.jsonl"])

    def test_a_new_load_of_the_same_model_is_no_change(self):
        """Each replica of a host says its own `servedRevision`, and a build gives a new one too."""
        code, _, _ = self.replay("perf-n", load=["r1", "r2", "r3", "r4", "r5"], version=None)
        self.assertEqual(code, 0)
        self.stopped("perf-l", load="r1", version=None)
        self.assertIn("going on: 1 of 2", self.replay("perf-l", load="r3", version=None)[1])

    def test_another_manifest_bound_is_a_change_of_tables(self):
        """A host can bind another manifest with as many tables, and this server built nothing."""
        bound = lambda d: {"manifestBindingStatus": "bound", "manifestEntryCount": 1, "boundManifestDigest": d}  # noqa: E731
        _, out, d = self.replay("perf-m", mat=[bound("a"), bound("b")])
        self.assertIn("the stored tables that serve changed", out)
        self.assertEqual(self.lines_aside(d), ["timings-1.jsonl"])

    # ---- tables built while a replay runs

    @staticmethod
    def built(at, **more):
        return {"mode": "local", "bound": True, "boundTables": {"big@m.malloy": ["big_t", at]}, **more}

    def test_a_build_that_changed_no_table_changes_no_replay(self):
        run = lambda k, s: {"latestMaterialization": {"id": k, "status": s}}  # noqa: E731
        code, out, d = self.replay("perf-b", mat=[self.built("T1", **run("1", "MANIFEST_FILE_READY")),
                                                  self.built("T1", **run("2", "FAILED"))])
        self.assertEqual((code, len(self.lines_aside(d))), (0, 0))
        self.assertNotIn("rebuilt", json.loads((d / "run.json").read_text()))

    def lines_aside(self, d):
        return sorted(f.name for f in d.glob("timings-*.jsonl"))

    def test_tables_built_again_while_it_ran_start_it_over_once(self):
        del StubPublisher.bodies[:]
        code, out, d = self.replay("perf-t", mat=[self.built("T1"), self.built("T2")])
        self.assertEqual((code, self.lines_aside(d)), (0, ["timings-1.jsonl"]))
        self.assertIn("big@m.malloy was built again at T2", out)
        self.assertEqual(sum("orders -> a" in q for q in self.sent()), 2 * 3, "every query is timed again")
        meta = json.loads((d / "run.json").read_text())
        self.assertNotIn("rebuilt", meta)   # all its timings are of the second build
        self.assertEqual(meta["materialization"]["boundTables"], {"big@m.malloy": ["big_t", "T2"]})

    def test_tables_on_a_schedule_shorter_than_the_replay_end_it_with_a_caveat(self):
        code, out, d = self.replay("perf-s", mat=[self.built(f"T{i}") for i in range(1, 9)])
        self.assertEqual((code, self.lines_aside(d)), (0, ["timings-1.jsonl"]))
        self.assertEqual(json.loads((d / "run.json").read_text())["rebuilt"], "big@m.malloy was built again at T3")
        self.assertIn("run.json's `rebuilt` says so", out)
        self.assertIn("some timings are of tables since replaced: big@m.malloy was built again at T3", out)
        from boxes import measure_replay, pin_replay
        m = measure_replay.measure_run(d, pin_replay.workload_of_run(d),
                                       pin_replay.subject_of_run(json.loads((d / "run.json").read_text())))
        self.assertEqual(m.settings["rebuilt"], "big@m.malloy was built again at T3")

    def test_tables_built_again_between_two_commands_start_it_over_once(self):
        d = self.stopped("perf-c", mat=self.built("T1"))
        self.stopped("perf-c", mat=self.built("T2"))
        self.assertEqual(self.lines_aside(d), ["timings-1.jsonl"])
        code, out, _ = self.replay("perf-c", mat=self.built("T3"))
        self.assertIn("going on: 1 of 2", out)
        self.assertEqual((code, self.lines_aside(d)), (0, ["timings-1.jsonl"]))
        self.assertEqual(json.loads((d / "run.json").read_text())["rebuilt"], "big@m.malloy was built again at T3")

    # ---- a run that ended and was not recorded (R measure, --until-recorded)

    def ended(self, label, **kw):
        code, _, d = self.replay(label, "--until-recorded", **kw)
        self.assertEqual(code, 0)
        self.assertTrue((d / "run.json").is_file())
        del StubPublisher.bodies[:]
        return d

    def test_a_run_that_ended_unrecorded_is_used_and_nothing_is_asked(self):
        d = self.ended("perf-u")
        was = [(d / n).read_text() for n in ("results.jsonl", "summary.json")]
        started = json.loads((d / "run.json").read_text())["started"]
        code, out, _ = self.replay("perf-u", "--until-recorded")
        self.assertEqual((code, self.sent()), (0, []))
        self.assertIn("every query is timed already", out)
        self.assertEqual([(d / n).read_text() for n in ("results.jsonl", "summary.json")], was)
        meta = json.loads((d / "run.json").read_text())
        self.assertEqual((meta["started"], "continued" in meta), (started, False))
        # Without the flag a folder that holds a run is refused, as ever.
        with self.assertRaises(SystemExit) as e:
            self.replay("perf-u")
        self.assertIn("already holds a run", str(e.exception))

    def test_a_run_that_ended_is_held_to_the_rule_a_stopped_one_is(self):
        def old(d):
            (d / qr.TIMINGS).write_text("".join(json.dumps(
                {**x, **({"at": "2026-01-01T00:00:00Z"} if "at" in x else {})}) + "\n" for x in self.lines(d)))
        for i, (then, now, extra, age, why) in enumerate((
                ({}, {"sha": "s2"}, (), None, "the model changed"),
                ({}, {}, ("--only", "q1"), None, "the queries changed"),
                ({}, {}, (), old, "hours old"))):
            with self.subTest(why):
                d = self.ended(f"perf-r{i}", **then)
                if age:
                    age(d)
                code, out, _ = self.replay(f"perf-r{i}", "--until-recorded", *extra, **now)
                self.assertEqual(code, 0)
                self.assertIn(why, out)
                self.assertTrue([q for q in self.sent() if "orders -> a" in q], "q1 is timed again")
        # A server that does not say keeps the run as it is.
        d = self.ended("perf-r9")
        with self.assertRaises(SystemExit) as e:
            self.replay("perf-r9", "--until-recorded", sha=None)
        self.assertIn(f"delete {d.resolve()} and run it again", str(e.exception))
        self.assertTrue((d / "run.json").is_file())

    # ---- queries that never answer

    def commands(self, label, qids, does, asks=3, ran=lambda i: 590):
        """Run the same command until it ends, each killed once it asked `asks` queries, and return what each
        asked. The query a command is killed on had then run for `ran(i)` seconds, `i` the command's number. `does[qid]`: "cut" is still running when its command is killed, "fail" fails; else it is timed."""
        wl = self.root / "wl.jsonl"
        wl.write_text("".join(json.dumps({"qid": q, "query": f"run: {q} -> v", "modelPath": "m.malloy"}) + "\n"
                              for q in qids))
        every = []
        for _ in range(20):
            asked = []

            def time_one(q, a, version):
                if len(asked) == asks:
                    raise KeyboardInterrupt
                asked.append(q["qid"])
                if does.get(q["qid"]) == "cut":
                    raise KeyboardInterrupt
                row = {**{k: q.get(k) for k in ("qid", "query", "modelPath", "source")}, "count": 1, "call_log": []}
                return ({**row, "error": "timed out", "median_ms": None} if does.get(q["qid"]) == "fail" else
                        {**row, "error": None, "median_ms": 5.0, "min_ms": 5.0, "max_ms": 5.0, "served_from": ["none"],
                         "rows": [], "rows_sha": "x", "n_rows": 1})
            every.append(asked)
            try:
                with unittest.mock.patch.object(qr, "time_one", time_one):
                    self.replay(label, "--queries", str(wl), run=None)
                return every, self.root / "w" / "runs" / label
            except KeyboardInterrupt:
                gc.collect()
                then = time.time() + ran(len(every) - 1)
                os.utime(self.root / "w" / "runs" / label / qr.TIMINGS, (then, then))
        self.fail(f"no end after 20 commands: {every}")

    def test_queries_that_always_fail_do_not_keep_the_others_from_being_timed(self):
        qids = ["a1", "a2", "a3", "b", "c", "d", "e"]
        every, d = self.commands("perf-f", qids, {q: "fail" for q in qids[:3]})
        self.assertEqual(every, [["a1", "a2", "a3"], ["c", "d", "e"], ["b", "a1", "a2"], ["a3"]])
        rows = [json.loads(x) for x in (d / "results.jsonl").read_text().splitlines()]
        self.assertEqual([(r["qid"], bool(r["error"])) for r in rows], [(q, q[0] == "a") for q in qids])

    def test_a_query_no_command_has_time_for_is_given_up_and_the_replay_ends(self):
        qids = ["a", "b", "c", "d", "e", "f", "g"]
        every, d = self.commands("perf-x", qids, {"a": "cut", "c": "cut"})
        self.assertEqual(every, [["a"], ["b", "c"], ["d", "e", "f"], ["c"], ["g"]])
        rows = {r["qid"]: r for r in map(json.loads, (d / "results.jsonl").read_text().splitlines())}
        self.assertEqual({q for q in rows if rows[q].get("not_measured")}, {"a", "c"})
        self.assertEqual({q for q in rows if rows[q]["error"]}, set())
        self.assertRegex(rows["a"]["not_measured"], r"it ran for 59\d s")
        self.assertEqual(json.loads((d / "summary.json").read_text())["not_measured"], ["a", "c"])

    def test_a_replay_killed_after_its_last_query_says_it_went_on(self):
        with unittest.mock.patch.object(qr, "source_rows", side_effect=KeyboardInterrupt), \
                self.assertRaises(KeyboardInterrupt):
            self.replay("perf-l")
        gc.collect()
        _, out, d = self.replay("perf-l")
        self.assertIn("every query is timed already", out)
        self.assertEqual([x["timed"] for x in json.loads((d / "run.json").read_text())["continued"]], [2])

    def test_no_call_follows_another_as_of_form_that_timed_out(self):
        got = [{"rows": [], "error": "is private"}, {"rows": [], "error": "timed out"}]
        with unittest.mock.patch.object(qr, "timed_query", side_effect=got):
            row = qr.time_one({"qid": "q", "query": "run: s -> v", "modelPath": "m.malloy", "as_of_form": "refine",
                               "sent": "r", "as_of_forms": [("refine", "r"), ("extend", "e")]},
                              argparse.Namespace(publisher="p", environment="e", package="p", timeout=1,
                                                 repeats=3, cold=True), None)
        self.assertEqual((row["error"], row["as_of_form"]), ("timed out", "extend"))

    def test_a_query_killed_young_is_asked_again_however_often(self):
        """Killed after 10 s five times, then given its time: it is timed, and never written off."""
        does = {"a": "cut"}

        def ran(i):
            if i == 5:
                does.clear()
            return 10
        every, d = self.commands("perf-y", ["a", "b"], does, ran=ran)
        self.assertEqual(sum(q == "a" for asked in every for q in asked), 7)
        rows = [json.loads(x) for x in (d / "results.jsonl").read_text().splitlines()]
        self.assertEqual([(r["qid"], r["median_ms"], r["error"], "not_measured" in r) for r in rows],
                         [("a", 5.0, None, False), ("b", 5.0, None, False)])

    def test_a_running_replay_marks_its_file_so_the_next_command_knows_how_long_it_ran(self):
        with unittest.mock.patch.object(qr, "ALIVE_EVERY_S", 0.02):
            d = self.stopped("perf-z")
            t = qr.Timings(d)
            t.ask("q2")
            os.utime(d / qr.TIMINGS, (0, 0))
            until = time.monotonic() + 5
            while (d / qr.TIMINGS).stat().st_mtime == 0 and time.monotonic() < until:
                time.sleep(0.02)
            self.assertGreater((d / qr.TIMINGS).stat().st_mtime, 0)
            del t  # the mark holds no lock of its own
            gc.collect()
            self.assertIn("going on: 1 of 2", self.replay("perf-z")[1])

    def test_a_query_that_was_not_measured_is_missing_and_never_failed(self):
        old = {"qid": "q", "query": "run: s -> v", "givens": None, "rows_sha": "1", "n_rows": 1, "rows": [{"n": 1}],
               "median_ms": 100.0, "error": None, "served_from": ["none"]}
        ok, cut = {**old, "qid": "p"}, qr.not_measured(old, 600)
        c = compare([old, ok], [cut, ok], 0.2)
        self.assertEqual((c["broke"], c["missing"], c["measured"]), ([], ["q"], ["p"]))
        self.assertEqual(decide_rules.latency_keep(c, answered={"p": "table"}, aimed=["p"]),
                         ("undecided", "answers_unchecked"))
        # The base did not measure it either: it says nothing for or against the candidate.
        for new in (cut, old):
            c = compare([cut, ok], [new, ok], 0.2)
            self.assertEqual((c["broke"], c["missing"], c["rows_changed"], c["fixed"]), ([], [], [], []))

    def test_no_timed_call_follows_one_that_timed_out(self):
        for at in (0, 1):
            with self.subTest(at=at):
                sent = []

                def timed_query(*a, **k):
                    sent.append(a)
                    return ({"rows": [], "error": "timed out"} if len(sent) > at else
                            {"rows": [{"n": 1}], "error": None, "executionTimeMs": 5, "servedFrom": None,
                             "roundTripMs": 6.0, "queryCostBytes": None})
                with unittest.mock.patch.object(qr, "timed_query", timed_query):
                    row = qr.time_one({"qid": "q", "query": "run: s -> v", "modelPath": "m.malloy",
                                       "as_of_forms": [("refine", "r"), ("extend", "e")]},
                                      argparse.Namespace(publisher="p", environment="e", package="p", timeout=1,
                                                         repeats=3, cold=True), None)
                self.assertEqual((len(sent), row["error"]), (at + 1, "timed out"))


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

    def test_what_a_log_said_of_a_query_adds_up_and_a_typed_line_drops_it(self):
        log = {"runs": 8, "days": 2.0, "bytes": 9, "bytes_runs": 8, "cached_runs": 1}
        a = {"query": "run: a -> b", "surface": "ai", "logged": {"runs": 3, "days": 2.0, "bytes": 5, "bytes_runs": 2,
                                                                 "cached_runs": 1, "at": [9.0], "log": log}}
        b = {**a, "surface": "dashboard", "logged": {"runs": 5, "days": 2.0, "at": [1.0], "log": log}}
        self.assertEqual(self.wl(a, b)[0]["logged"], {"runs": 8, "days": 2.0, "bytes": 5, "bytes_runs": 2,
                                                      "cached_runs": 1, "at": [1.0, 9.0], "log": log})
        self.assertNotIn("logged", self.wl(a, {"query": "run: a -> b"})[0])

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

    def test_skipped_keeps_a_served_copy_s_comparison(self):
        decline = {"kind": "materialized", "tableId": "t1", "outcome": "skipped", "reason": "COMPARISON_SEMANTICS",
                   "detail": "the query filters on `status`, which a stored table does not compare as "
                             "its source does",
                   "comparison": {"field": "status", "compare": "none", "why": "collation_mismatch"}}
        # What a server before 0.32 sent for the same skip.
        old = {**decline, "tableId": "t2", "reason": "NOT_SERVED", "code": "served_copy",
               "declineCode": "served_copy_filter_comparison"}
        path = {"servedBy": {"kind": "live"}, "considered": [decline, old]}
        self.assertEqual(qr.skipped(path), [decline, old])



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
        c = compare(old, new, 0.2)
        self.assertEqual((c["rows_changed"], c["within_float_tolerance"], c["blocked"]), ([], ["q"], False))

    def test_a_stored_baselines_rows_are_read_so_the_float_check_runs(self):
        # results.jsonl keeps the hash; the rows are in rows/<qid>.json.
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        def row(v):
            rows = [{"k": "a", "v": v}]
            return {"qid": "q", "query": "run: s -> v", "givens": None, "error": None, "median_ms": 100.0,
                    "rows_sha": qr.rows_sha(rows), "rows_sha_digits": qr.ROWS_SHA_DIGITS, "n_rows": 1,
                    "rows": rows}
        base = row(1000.000000001)   # 8e-12 apart: past 12 digits, inside rows_close
        (d / "rows").mkdir()
        (d / "rows" / "q.json").write_text(json.dumps(base.pop("rows")))
        qr.ledger.write_events(d / "results.jsonl", [base])
        stored = qr.load_rows(d, qr.ledger.read_jsonl(d / "results.jsonl"))
        c = compare(stored, [row(1000.000000009)], 0.2)
        self.assertEqual((c["rows_changed"], c["within_float_tolerance"], c["blocked"]), ([], ["q"], False))

    def test_a_hash_made_at_another_precision_is_hashed_again_or_blocks(self):
        rows = [{"k": "a", "v": 0.1234567891}]
        old = {"qid": "q", "query": "run: s -> v", "givens": None, "error": None, "median_ms": 100.0,
               "rows_sha": "nine-digit-hash", "n_rows": 1, "rows": rows}
        new = {**old, "rows_sha": qr.rows_sha(rows), "rows_sha_digits": qr.ROWS_SHA_DIGITS}
        c = compare([old], [new], 0.2)
        self.assertEqual((c["rows_changed"], c["rows_unverifiable"], c["blocked"]), ([], [], False))
        # Too many rows kept to hash again: it cannot be checked, so it blocks.
        c = compare([{**old, "n_rows": 900}], [new], 0.2)
        self.assertEqual((c["rows_unverifiable"], c["blocked"]), (["q"], True))


class CompareWhatWasNotMeasured(unittest.TestCase):
    def test_a_query_the_cache_answered_on_every_call_is_not_timed(self):
        for old, new in ((result("q", 3000, result_cache="repeats"), result("q", 200, result_cache="every call")),
                         (result("q", 200, result_cache="every call"), result("q", 3000))):
            c = compare([old], [new], 0.2)
            self.assertEqual((c["faster"], c["slower"], c["not_timed"]), ([], [], ["q"]))

    def test_a_query_the_candidate_did_not_run_blocks_unless_it_was_narrowed_out(self):
        c = compare([result("q1", 100), result("q2", 5000)], [result("q1", 50)], 0.2)
        self.assertEqual((c["missing"], c["blocked"]), (["q2"], True))
        self.assertIn("BLOCKED: 1 queries x ran were not run here", "\n".join(qr.fmt_compare(c, "x", "y")))
        c = compare([result("q1", 100), result("q2", 5000)], [result("q1", 50)], 0.2, expected={"q1"})
        self.assertEqual((c["missing"], c["blocked"]), ([], False))
        c = compare([result("q1", 100)], [result("q1", 50), result("q3", 9)], 0.2)
        self.assertEqual((c["added"], c["blocked"]), (["q3"], False))

    def test_a_baseline_replayed_cold_or_at_another_cutoff_is_refused(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        (d / "run.json").write_text(json.dumps({"cold": True, "asOf": None}))
        a = argparse.Namespace(baseline=d, cold=False, as_of=None)
        self.assertIn("--cold True there and False here", qr.unlike_baseline(a))
        a.cold, a.as_of = True, "2026-12-01"
        self.assertIn("--as-of None there and '2026-12-01' here", qr.unlike_baseline(a))
        a.as_of = None
        self.assertIsNone(qr.unlike_baseline(a))
        (d / "run.json").write_text("{}")   # a replay that never recorded either
        self.assertIsNone(qr.unlike_baseline(argparse.Namespace(baseline=d, cold=False, as_of="x")))

    def test_an_aborted_baseline_is_refused(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        (d / "run.json").write_text(json.dumps({"status": "aborted"}))
        self.assertIn("status is 'aborted'", qr.unlike_baseline(argparse.Namespace(baseline=d, cold=False,
                                                                                   as_of=None)))

    def test_a_compare_of_no_query_blocks(self):
        c = compare([result("q1", 100)], [result("q2", 50)], 0.2, expected={"q2"})
        self.assertEqual((c["compared"], c["blocked"]), (0, True))
        self.assertTrue(any("no answer was checked" in l for l in qr.fmt_compare(c, "b", "n")))


class AnsweringVersion(unittest.TestCase):
    """Which release ran the queries: the host's behind a proxy, never the local one."""

    def served(self, answers):
        def get_json(base, path, timeout=30):
            key = f"{base.rstrip('/')}/{path}"
            if key not in answers:
                raise urllib.error.URLError("no route")
            return answers[key]
        return unittest.mock.patch.object(qr.publisher_rest, "get_json", side_effect=get_json)

    LOCAL = "http://127.0.0.1:4000"
    PROXY = [{"name": "wh", "type": "publisher",
              "publisherConnection": {"connectionUri":
                                      "https://org.example.com/api/v0/environments/prod/connections/wh"}}]

    def test_behind_a_proxy_the_host_s_release_is_recorded_and_labelled(self):
        with self.served({f"{self.LOCAL}/api/v0/status": {"version": "0.18.1"},
                          f"{self.LOCAL}/api/v0/environments/e/connections": self.PROXY,
                          "https://org.example.com/api/v0/status": {"version": "0.18.11"}}):
            got = qr.answering_version(self.LOCAL, "e", "p")
        self.assertEqual(got, {"version": "0.18.11", "of": "host", "local": "0.18.1"})

    def test_a_host_that_does_not_say_is_unknown_not_the_local_release(self):
        with self.served({f"{self.LOCAL}/api/v0/status": {"version": "0.18.1"},
                          f"{self.LOCAL}/api/v0/environments/e/packages/p/connections": self.PROXY}):
            got = qr.answering_version(self.LOCAL, "e", "p")
        self.assertEqual(got, {"version": None, "of": "host", "local": "0.18.1"})

    def test_with_no_proxy_the_local_release_ran_them(self):
        with self.served({f"{self.LOCAL}/api/v0/status": {"version": "0.18.1"},
                          f"{self.LOCAL}/api/v0/environments/e/connections": [{"type": "duckdb"}]}):
            got = qr.answering_version(self.LOCAL, "e", "p")
        self.assertEqual(got, {"version": "0.18.1", "of": "local", "local": "0.18.1"})


if __name__ == "__main__":
    unittest.main()
