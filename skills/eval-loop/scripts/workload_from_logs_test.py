"""workload_from_logs.py: Publisher's debug log and other query rows become a replay workload."""
import contextlib
import io
import json
import pathlib
import sys
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import workload_from_logs as wl  # noqa: E402
import logs_store_test as recorded  # noqa: E402

# Lines as Publisher 0.18.1 writes them at debug level, colour codes included.
URL = "POST /api/v0/environments/bench/packages/perfshop/models/perfshop.malloy/query"


def line(payload, status=200, pkg="perfshop"):
    rec = {"durationMs": 56.1, "params": {}, "payload": payload, "query": {},
           "statusCode": status, "traceId": "0f92"}
    return f"\x1b[32minfo\x1b[39m: {URL.replace('perfshop/models', pkg + '/models')} {json.dumps(rec)}\n"


class PublisherLog(unittest.TestCase):
    def go(self, lines):
        return wl.workload(wl.from_publisher_log(lines, "perfshop"))

    def test_the_same_query_is_one_line_with_its_count(self):
        q = {"compactJson": True, "query": "run: order_items -> by_category"}
        got, skipped = self.go([line(q), line(q), line({"query": "run: o -> x"})])
        self.assertEqual(got[0], {"query": "run: order_items -> by_category",
                                  "modelPath": "perfshop.malloy", "count": 2})
        self.assertEqual(len(got), 2)
        self.assertEqual(skipped, {})

    def test_an_encoded_model_path_and_a_version_query_string_are_read(self):
        q = {"query": "run: o -> x"}
        enc = line(q).replace("perfshop.malloy/query", "reports%2Fsales.malloy/query")
        ver = line(q).replace("perfshop.malloy/query", "sales.malloy/query?versionId=1.0.0")
        got, skipped = self.go([enc, ver])
        self.assertEqual(sorted(w["modelPath"] for w in got), ["reports/sales.malloy", "sales.malloy"])
        self.assertEqual(skipped, {})

    def test_one_package_name_in_two_environments_is_refused_or_kept_apart(self):
        import contextlib
        import io
        import tempfile
        q = {"query": "run: o -> x"}
        other = line(q).replace("environments/bench/", "environments/prod/")
        with tempfile.NamedTemporaryFile("w", suffix=".log", delete=False) as f:
            f.write(line(q) + other)
        self.addCleanup(pathlib.Path(f.name).unlink)
        with contextlib.redirect_stdout(io.StringIO()) as out, contextlib.redirect_stderr(io.StringIO()) as err:
            code = wl.main(["--package", "perfshop", "--publisher-log", f.name])
        self.assertEqual(code, 2)
        self.assertIn("Fix: add --environment bench", err.getvalue())
        with contextlib.redirect_stdout(io.StringIO()) as out, contextlib.redirect_stderr(io.StringIO()):
            code = wl.main(["--package", "perfshop", "--environment", "prod", "--days", "1",
                            "--publisher-log", f.name])
        self.assertEqual((code, [json.loads(l)["count"] for l in out.getvalue().splitlines()]), (0, [1]))

    def test_givens_are_part_of_what_makes_a_query_the_same(self):
        got, _ = self.go([line({"query": "run: o -> x", "givens": {"REGION": "West"}}),
                          line({"query": "run: o -> x", "givens": {"REGION": "East"}})])
        self.assertEqual(sorted(w["givens"]["REGION"] for w in got), ["East", "West"])

    def test_a_named_query_or_view_call_is_rebuilt_as_run_text(self):
        got, _ = self.go([line({"queryName": "by_category", "sourceName": "order_items"}),
                          line({"queryName": "top_carriers"})])
        self.assertEqual(sorted(w["query"] for w in got),
                         ["run: `order_items` -> `by_category`", "run: `top_carriers`"])

    def test_a_rebuilt_name_is_quoted_as_one_identifier(self):
        got, _ = self.go([line({"queryName": "by-category", "sourceName": "order-items"}),
                          line({"queryName": "a`b"})])
        self.assertEqual(sorted(w["query"] for w in got),
                         ["run: `a\\`b`", "run: `order-items` -> `by-category`"])

    def test_failed_queries_other_packages_and_other_routes_are_left_out(self):
        other = "\x1b[32minfo\x1b[39m: GET /api/v0/environments/bench/packages/perfshop/status {}\n"
        got, skipped = self.go([line({"query": "run: o -> x"}, status=400),
                                line({"query": "run: o -> x"}, pkg="else"), other])
        self.assertEqual((got, skipped), ([], {"the query failed": 1}))

    def test_an_info_level_log_says_how_to_get_the_query_text(self):
        rec = {"durationMs": 5, "statusCode": 200}
        got, skipped = self.go([f"info: {URL} {json.dumps(rec)}\n"])
        self.assertEqual(skipped, {"no request body (the log is not at debug level)": 1})

    def test_refused_queries_are_left_out_and_counted_apart_from_failed_ones(self):
        # Trimmed from Publisher 0.22.1's log of a FeederWatch session: a
        # refused query's line has a status and the server's reason, nothing
        # else to replay.
        base = ("\x1b[32minfo\x1b[39m: POST /api/v0/environments/default/packages/feederwatch/models/"
                "index.malloy/query ")
        def real(query, status, reason):
            return base + json.dumps({"payload": {"compactJson": True, "query": query},
                                      "response": {"code": status, "reason": reason},
                                      "statusCode": status}) + "\n"
        lines = [real("run: backyard_counts -> { where: season = 2023 aggregate: checklist_count }",
                      403, "ACCESS_DENIED"),
                 real("run: duckdb.table('data/sites.parquet') -> { aggregate: c is count() }",
                      404, "NOT_QUERYABLE"),
                 real("run: feederwatch -> { group_by: PROJ_PERIOD_ID aggregate: m is min(Year*100) }",
                      400, "BAD_REQUEST"),
                 base + json.dumps({"payload": {"query": "run: feederwatch -> { aggregate: record_count }"},
                                    "statusCode": 200}) + "\n"]
        got, skipped = wl.workload(wl.from_publisher_log(lines, "feederwatch"))
        self.assertEqual([w["query"] for w in got], ["run: feederwatch -> { aggregate: record_count }"])
        self.assertEqual(skipped, {"refused (403)": 1, "refused (404)": 1, "the query failed": 1})


class PerDay(unittest.TestCase):
    def run_main(self, rows, *flags):
        import contextlib
        import io
        import tempfile
        with tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False) as f:
            f.write("".join(json.dumps(r) + "\n" for r in rows))
        self.addCleanup(pathlib.Path(f.name).unlink)
        with contextlib.redirect_stdout(io.StringIO()) as out, contextlib.redirect_stderr(io.StringIO()) as err:
            code = wl.main(["--package", "p", "--rows", f.name, *flags])
        return code, [json.loads(l) for l in out.getvalue().splitlines()], err.getvalue()

    ROW = {"package": "p", "modelPath": "m.malloy", "query": "run: a -> b"}

    def test_a_week_of_logs_is_counted_as_runs_a_day(self):
        rows = [{**self.ROW, "at": f"2026-11-{d:02d}T10:00:00Z"} for d in (1, 2, 3, 4, 5, 6, 8)]
        code, got, err = self.run_main(rows)
        self.assertEqual((code, got[0]["count"]), (0, 1.0))
        self.assertIn("7 runs over 7 days, from the timestamps", err)

    def test_days_overrides_the_timestamps(self):
        rows = [{**self.ROW, "at": "2026-11-01T10:00:00Z"}] * 14
        code, got, _ = self.run_main(rows, "--days", "7")
        self.assertEqual((code, got[0]["count"]), (0, 2.0))

    def test_no_timestamps_and_no_days_is_refused(self):
        code, got, err = self.run_main([self.ROW, self.ROW])
        self.assertEqual((code, got), (2, []))
        self.assertIn("Fix: pass --days", err)

    def test_given_fills_the_lines_that_have_none_and_says_how_many(self):
        rows = [{**self.ROW, "at": "2026-11-01T10:00:00Z"},
                {**self.ROW, "query": "run: a -> c", "givens": {"REGION": "US"}},
                {**self.ROW, "query": "run: a -> d"}]
        code, got, err = self.run_main(rows, "--given", "REGION=EU", "--given", "YEAR=2026")
        self.assertEqual(code, 0)
        self.assertEqual({w["query"]: w["givens"] for w in got},
                         {"run: a -> b": {"REGION": "EU", "YEAR": 2026}, "run: a -> c": {"REGION": "US"},
                          "run: a -> d": {"REGION": "EU", "YEAR": 2026}})
        self.assertNotIn("given_here", got[0])
        self.assertIn("--given REGION, YEAR was given to 2 of 3 lines", err)
        code, got, err = self.run_main(rows, "--given", "EU")
        self.assertEqual((code, got), (2, []))
        self.assertIn("expected NAME=VALUE", err)

    def test_a_refused_row_is_left_out_and_said(self):
        rows = [{**self.ROW, "at": "2026-11-01T10:00:00Z"},
                {**self.ROW, "query": "run: s -> x", "outcome": "denied_filter", "status": 403},
                {**self.ROW, "query": "run: s -> y", "outcome": "bad_request", "status": 400}]
        code, got, err = self.run_main(rows)
        self.assertEqual([w["query"] for w in got], ["run: a -> b"])
        self.assertIn("1 refused", err)
        self.assertIn("left out 1: refused (denied_filter)", err)
        self.assertIn("left out 1: the query failed (bad_request)", err)


    def test_the_window_spans_the_left_out_rows_too(self):
        # Two runs of a named view on one day among a month of ad-hoc traffic
        # are two runs in thirty days, not two runs a day.
        rows = [{**self.ROW, "at": "2026-11-15T10:00:00Z"}] * 2 + [
            {**self.ROW, "query": "run: s -> x", "outcome": "denied_filter", "status": 403,
             "at": at} for at in ("2026-11-01T10:00:00Z", "2026-12-01T10:00:00Z")]
        code, got, err = self.run_main(rows)
        self.assertEqual((code, got[0]["count"]), (0, round(2 / 30, 4)))
        self.assertIn("2 runs over 30 days, from the timestamps", err)


    def test_a_left_out_row_still_counts_its_environment(self):
        # A kept row in one environment and a left-out row in another are two
        # packages of one name, refused as any two environments are.
        rows = [{**self.ROW, "environment": "e1", "at": "2026-11-01T10:00:00Z"},
                {**self.ROW, "environment": "e2", "outcome": "bad_request", "status": 400,
                 "at": "2026-11-02T10:00:00Z"}]
        code, got, err = self.run_main(rows)
        self.assertEqual((code, got), (2, []))
        self.assertIn("Fix: add --environment e1", err)


class ScheduledTests(unittest.TestCase):
    """A question asked the same way in many sessions is told apart, and does not outweigh people."""

    run_main = PerDay.run_main
    ROWS = [*({"query": f"run: t -> v{i % 2}", "modelPath": "m", "package": "p", "session": f"s{i}",
               "question": "Is it up?", "at": "2026-12-01T00:00:00Z"} for i in range(6)),
            *({"query": "run: o -> top", "modelPath": "m", "package": "p", "session": s, "question": q,
               "at": "2026-12-01T00:00:00Z"} for s, q in (("a", "Best region?"), ("b", "Top region")))]

    def lines(self, *flags, rows=None):
        rc, out, err = self.run_main(rows or self.ROWS, "--days", "1", *flags)
        self.assertEqual(rc, 0)
        return {w["query"]: w for w in out}, err

    def test_a_scheduled_question_is_weighed_as_one_session_and_keeps_its_runs(self):
        got, err = self.lines()
        # The same question in 6 sessions, whichever of two queries the agent wrote for it.
        self.assertEqual([(w["group"], w["count"], w["runs"], w["sessions"])
                          for w in (got["run: t -> v0"], got["run: o -> top"])],
                         [("repeated", 1.0, 3.0, 3), ("one_off", 2.0, 2, 2)])
        self.assertIn("6 of the 8 runs", err)
        self.assertNotIn("Is it up?", json.dumps(got))
        self.assertEqual(self.lines("--repeated", "count")[0]["run: t -> v0"]["count"], 3.0)
        self.assertEqual(self.lines("--repeated-sessions", "7")[0]["run: t -> v0"]["group"], "one_off")

    def test_a_dashboard_and_a_log_with_no_sessions_are_weighed_as_they_ran(self):
        tile = [{**r, "surface": "dashboard"} for r in self.ROWS]
        self.assertEqual(self.lines(rows=tile)[0]["run: t -> v0"]["count"], 3.0)
        plain = [{k: v for k, v in r.items() if k != "session"} for r in self.ROWS]
        got = self.lines(rows=plain)[0]["run: t -> v0"]
        self.assertEqual((got["count"], "group" in got), (3.0, False))


class Rows(unittest.TestCase):
    def test_rows_with_given_names_and_no_values_are_left_out_not_guessed(self):
        rows = [json.dumps(r) for r in (
            {"package": "perfshop", "modelPath": "m.malloy", "query": "run: a -> b", "count": 40},
            {"package": "perfshop", "modelPath": "m.malloy", "query": "run: a -> c",
             "givenKeys": ["REGION"]},
            {"package": "other", "modelPath": "m.malloy", "query": "run: a -> b"})]
        got, skipped = wl.workload(wl.from_rows(rows, "perfshop"))
        self.assertEqual(got, [{"query": "run: a -> b", "modelPath": "m.malloy", "count": 40}])
        self.assertEqual(skipped, {"names givens without their values": 1})

    def test_a_surface_is_kept_and_keeps_its_runs_apart(self):
        rows = [json.dumps(r) for r in (
            {"package": "p", "modelPath": "m.malloy", "query": "run: a -> b", "count": 3, "surface": "dashboard"},
            {"package": "p", "modelPath": "m.malloy", "query": "run: a -> b", "count": 1, "surface": "ai"},
            {"package": "p", "modelPath": "m.malloy", "query": "run: a -> b", "count": 2, "surface": "ai"})]
        got, _ = wl.workload(wl.from_rows(rows, "p"))
        self.assertEqual(sorted((g["surface"], g["count"]) for g in got), [("ai", 3), ("dashboard", 3)])


class Store(unittest.TestCase):
    """The same requests read from the debug log and from the logs store."""

    def test_a_named_query_is_the_same_line_both_ways_and_ad_hoc_text_is_left_out(self):
        log, log_skipped = wl.workload(wl.from_publisher_log(recorded.LIVE["log"], "storefront"))
        with recorded.replay(self):
            items = list(wl.from_store(recorded.BASE, "storefront"))
        store, store_skipped = wl.workload(items)
        named = [w for w in log if " -> {" not in w["query"]]
        self.assertEqual(store, named)
        self.assertEqual(len(store), 6)
        self.assertEqual(store_skipped, {"ad-hoc query text is not in the logs store": 4,
                                         "the query failed (bad_request)": 1})
        self.assertEqual(log_skipped, {"the query failed": 1})
        # The store times every row, a left-out one too, so the window needs no --days.
        self.assertTrue(all(it["at"] for it in items))

    def test_a_server_without_the_store_says_to_use_the_log(self):
        err = io.StringIO()
        with mock.patch("urllib.request.urlopen", recorded.not_found), \
                contextlib.redirect_stderr(err):
            code = wl.main(["--package", "storefront", "--publisher", recorded.BASE])
        self.assertEqual(code, 2)
        self.assertIn("Fix: read its log instead, with --publisher-log <its log at debug level>",
                      err.getvalue())


if __name__ == "__main__":
    unittest.main()
