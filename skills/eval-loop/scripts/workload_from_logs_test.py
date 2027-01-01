"""workload_from_logs.py: Publisher's debug log and other query rows become a replay workload."""
import contextlib
import io
import json
import pathlib
import random
import sys
import tempfile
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

    def test_the_loop_s_own_timed_queries_and_row_counts_are_left_out_and_counted(self):
        from boxes import measure_replay
        text = self.ROW["query"]
        own = [cold(text, "q1-2-ab12-7") for cold in measure_replay.COLD_FORMS] + ["run: a -> { aggregate: rows__ is count() }"]
        self.assertNotIn(text, own)
        code, out, err = self.run_main([{**self.ROW, "query": q, "at": "2026-11-01T10:00:00Z"} for q in [text, *own]])
        self.assertEqual((code, [(w["query"], w["count"]) for w in out]), (0, [(text, 1)]))
        self.assertIn("left out 3: sent by the evaluation loop", err)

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

    def test_given_fills_a_given_logged_by_name_alone_and_never_part_of_them(self):
        rows = [{**self.ROW, "at": "2026-11-01T10:00:00Z", "givenKeys": keys, "givens": had, "surface": of}
                for keys, had, of in ((["REGION"], None, "ai"), (["REGION", "YEAR"], {"YEAR": 2025}, "ai"),
                                      (["REGION", "YEAR"], {"YEAR": 2025}, "dashboard"), (["REGION", "PLAN"], None, "ai"))]
        code, got, err = self.run_main(rows, "--given", "REGION=EU")
        self.assertEqual((code, [w["givens"] for w in got]),
                         (0, [{"REGION": "EU"}, {"YEAR": 2025, "REGION": "EU"}, {"YEAR": 2025, "REGION": "EU"}, {"REGION": "EU"}]))
        self.assertEqual([w.get("givenKeys") for w in got], [None, None, None, ["PLAN"]])     # never guessed: the line says what it needs
        self.assertIn("1 queries (1 runs) name givens whose values the log does not hold: PLAN", err)
        self.assertIn("left out 1: names givens without their values", err)
        self.assertIn("2 distinct queries (3 runs", err)   # one query on two surfaces is one query

    def test_a_line_that_merges_a_filled_run_with_a_logged_one_counts_as_given(self):
        rows = [{**self.ROW, "at": "2026-11-01T10:00:00Z", "givenKeys": ["REGION"]} for _ in range(2)]
        rows[0]["givens"] = {"REGION": "EU"}
        for order in (rows, rows[::-1]):
            _, got, err = self.run_main(order, "--given", "REGION=EU")
            self.assertEqual([w["givens"] for w in got], [{"REGION": "EU"}])
            self.assertIn("--given REGION was given to 1 of 1 lines", err)

    def test_what_the_log_cannot_tell_is_said_and_never_a_zero(self):
        rows = [{**self.ROW, "at": f"2026-11-01T10:0{i}:00Z", "durationMs": 1000, "givenKeys": ["REGION"]} for i in (0, 1)]
        _, _, err = self.run_main(rows, "--given", "REGION=EU", "--reuse-windows", "600")
        self.assertIn("likely automated runs: cannot say for 2 of the 2 runs, which name no session", err)
        self.assertIn("600 s: cannot say, since none of the 2 logged runs can be counted", err)
        _, _, err = self.run_main([*rows, *({**r, "givens": {"REGION": "US"}} for r in rows)],
                                  "--given", "REGION=EU", "--reuse-windows", "600")
        self.assertIn("600 s: 1 of the 2 runs that can be counted (4 logged), 1.0 s", err)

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
    """Every run counts. A likely test is marked only on evidence, and ranked down only when asked."""

    run_main = PerDay.run_main

    @staticmethod
    def rows(query, minutes, callers=("ann", "bo", "cy"), **more):
        """One run of `query` in a session of its own at each of `minutes`, the callers taking turns."""
        return [{"query": query, "modelPath": "m", "package": "p", "session": f"{query}{i}", "question": f"About {query}?",
                 "caller": callers[i % len(callers)], "at": 1_796_083_200 + 60 * m, **more}
                for i, m in enumerate(minutes)]

    UNEVEN = (0, 7, 9, 31, 90, 92, 140, 300)
    PEOPLE = rows("run: o -> top", (3, 50, 61))

    def lines(self, rows, *flags):
        rc, out, err = self.run_main(rows, "--days", "1", *flags)
        self.assertEqual(rc, 0)
        return out, {w["query"]: w for w in out}, err

    def test_a_popular_question_keeps_its_full_count_and_its_rank(self):
        """200 sessions of a heavy query were weighed as one run of it."""
        popular = self.rows("run: t -> heavy", [i * i % 1439 for i in range(200)])
        out, by, err = self.lines(self.PEOPLE + popular)
        self.assertEqual([w["query"] for w in out], ["run: t -> heavy", "run: o -> top"])
        w = out[0]
        self.assertEqual((w["group"], w["count"], w["runs"], w["sessions"]), ("asked", 200.0, 200, 200))
        self.assertNotIn("count_once", w)
        self.assertNotIn("scheduled test", err)
        # `once` weighs only a likely test, so popular stays popular there too.
        self.assertEqual(self.lines(self.PEOPLE + popular, "--likely-tests", "once")[0], out)

    def test_each_kind_of_evidence_marks_a_likely_test_and_shows_both_counts(self):
        q = "run: t -> up"
        for rows, flags, why in (
                (self.rows(q, self.UNEVEN, ("probe",)), (), "one caller asks it every time"),
                # Two people ask it too, so only the timer's own runs come at even times.
                (self.rows(q, [60 * i + i % 2 for i in range(8)], ("probe",)) + self.rows(q, (5, 70), ("ann", "bo"),
                 surface="ai"), (), "it comes at near-even times"),
                (self.rows(q, [60 * i for i in range(8)], ("",)), (), "it comes at near-even times"),
                (self.rows(q, self.UNEVEN[:2], ("probe",)), ("--test-caller", "probe"), "its caller is named a test"),
                (self.rows(q, self.UNEVEN[:2], ("probe",), surface="report"), ("--test-caller", "probe"),
                 "its caller is named a test")):
            with self.subTest(why=why, rows=len(rows)):
                out, _, err = self.lines(self.PEOPLE + rows, *flags)
                [w] = [w for w in out if w["group"] == "likely_test"]
                n = len([r for r in rows if r["caller"] in ("probe", "")])
                self.assertEqual((w["why_test"], w["count"], w["runs"], w["count_once"]), (why, float(n), n, 1.0))
                self.assertIn(why, err)
                self.assertIn(f"{n} of the {len(self.PEOPLE + rows)} runs, 1 counted as one session each", err)
                self.assertNotIn("probe", json.dumps(out))
                self.assertNotIn("About", json.dumps(out))

    def test_asked_for_a_likely_test_is_ranked_as_one_session(self):
        rows = self.PEOPLE + self.rows("run: t -> up", self.UNEVEN, ("probe",))
        out, _, _ = self.lines(rows)
        self.assertEqual([w["query"] for w in out], ["run: t -> up", "run: o -> top"])
        out, by, _ = self.lines(rows, "--likely-tests", "once")
        self.assertEqual([w["query"] for w in out], ["run: o -> top", "run: t -> up"])
        self.assertEqual((by["run: t -> up"]["count"], by["run: t -> up"]["runs"]), (1.0, 8))

    def test_no_evidence_marks_nothing(self):
        q = "run: t -> up"
        for name, rows in (("a log that names one caller", self.rows(q, self.UNEVEN, ("app",))),
                           ("too few sessions", self.PEOPLE + self.rows(q, (0, 60, 120, 180), ("probe",))),
                           ("tiles refresh on a timer", self.PEOPLE + [
                               *self.rows(q, range(0, 480, 60), ("app",), surface="dashboard"),
                               *self.rows(q + "2", range(0, 480, 60), ("app",), surface="report")]),
                           ("no sessions", [{k: v for k, v in r.items() if k != "session"}
                                            for r in self.rows(q, range(0, 480, 60))])):
            with self.subTest(name):
                out, by, _ = self.lines(rows)
                self.assertFalse([w for w in out if w.get("group") == "likely_test"])
                self.assertEqual(by[q]["count"], float(len([r for r in rows if r["query"] == q])))


class Automated(unittest.TestCase):
    """What the log itself shows of a monitor, a test suite, a popular question and one person's habit."""
    DAY = 86_400

    @staticmethod
    def flagged(streams, caller="app", many=5):
        """The questions called likely tests, with why, of {question: the seconds it ran at}: a session each."""
        items = [{"query": q, "question": q, "modelPath": "m", "session": f"{q}{i}", "count": 1, "at": t, "ms": 1,
                  "caller": caller if isinstance(caller, str) else caller[q]}
                 for q, ts in streams.items() for i, t in enumerate(ts)]
        return {it["question"]: it["why_test"] for it in wl.grouped(items, many) if it["group"] == wl.LIKELY_TEST}

    @staticmethod
    def monitor(rnd, runs=300):
        """Every 15 minutes, some seconds off, with one run in 20 missing and one in 30 late by five minutes or more."""
        return [900 * i + rnd.uniform(0, 40) + (rnd.uniform(300, 500) if rnd.random() < 1 / 30 else 0)
                for i in range(runs) if rnd.random() > .05]

    @staticmethod
    def suite(rnd, runs=60, questions=30, shuffled=True, pause=(600, 7200)):
        """`questions` tests seconds apart in each run, one in 30 of them missing, `pause` seconds between runs."""
        out, t = {}, 0.0
        for _ in range(runs):
            order = list(range(questions))
            if shuffled:
                rnd.shuffle(order)
            for q in order:
                t += rnd.uniform(1.5, 8.5)
                if rnd.random() > .03:
                    out.setdefault(f"test {q}", []).append(t)
            t += rnd.uniform(*pause)
        return out

    @staticmethod
    def people(rnd, every, questions, upto):
        """A question every `every` seconds or so, the first ones the most popular."""
        out, t = {}, 0.0
        while t < upto:
            t += rnd.expovariate(1 / every)
            out.setdefault(f"asked {rnd.choices(range(questions), [1 / (i + 1) for i in range(questions)])[0]}", []).append(t)
        return out

    def test_a_monitor_with_late_and_missing_runs_is_found_among_people_with_its_caller_id(self):
        for seed in range(5):
            rnd = random.Random(seed)
            got = self.flagged({"is it up": self.monitor(rnd), **self.people(rnd, 300, 20, 300 * 900)})
            self.assertEqual(got, {"is it up": "it comes at near-even times"})

    def test_a_test_suite_with_the_caller_id_everyone_has_is_found_and_the_people_are_not(self):
        """Seed 1 has a question asked, by chance, about as often as the suite runs."""
        for seed, how in ((1, {"shuffled": False}), (1, {}), (2, {}), (3, {"runs": 100, "pause": (2, 9)})):
            rnd = random.Random(seed)
            suite = self.suite(rnd, **how)
            got = self.flagged({**suite, **self.people(rnd, 60, 20, max(map(max, suite.values())))})
            self.assertEqual(set(got), set(suite))
            self.assertEqual(set(got.values()),
                             {"it comes with the same other questions each time, as often as they do"})

    def test_a_page_and_a_person_s_round_of_questions_are_no_test_suite(self):
        """The queries of a page come together by nature, and so do five questions one person asks each morning."""
        rnd = random.Random(4)
        opened = sorted(rnd.uniform(0, 5 * self.DAY) for _ in range(40))
        page = [{"query": f"run: tile_{n}", "modelPath": "m", "session": f"s{i}", "count": 1, "at": t + n / 10, "ms": 1,
                 "caller": "app"} for i, t in enumerate(opened) for n in range(20)]
        own = [r | {"session": f"{r['session']}-{r['query']}"} for r in page]
        ask = lambda rows: [r | {"question": r["query"]} for r in rows]  # noqa: E731
        six = lambda rows: [r for r in rows if int(r["query"].split("_")[1]) < 6]  # noqa: E731
        for name, rows, marked in (
                ("a page of six, no question on the rows", six(page), False),
                ("a page of twenty, a session for each query, no question on the rows", own, False),
                ("a page of twenty in one session, its queries named as questions", ask(page), False),
                ("six named questions, a session each", ask(six(own)), False),
                ("twenty named questions, a session each: nothing in a log tells it from a suite", ask(own), True)):
            with self.subTest(name):
                got = {it["group"] for it in wl.grouped(rows, 5)}
                self.assertEqual(got, {wl.LIKELY_TEST if marked else "asked"})
        # In a log that names other callers too.
        others = [{"query": f"run: other_{i}", "modelPath": "m", "session": f"o{i}", "count": 1, "at": i, "ms": 1,
                   "caller": f"c{i}"} for i in range(3)]
        got = [it["group"] for it in wl.grouped(six(page) + others, 5) if it["caller"] == "app"]
        self.assertEqual((len(got), set(got)), (240, {"asked"}))
        for minutes in (5, 20):
            round_of_five = {f"q{n}": [d * self.DAY + 9 * 3600 + rnd.uniform(-60, 60) * minutes + 20 * n for d in range(42)
                                       if d % 7 < 5] for n in range(5)}
            self.assertEqual(self.flagged(round_of_five), {})

    def test_no_popular_question_is_called_automated_however_busy_the_log(self):
        for seed in range(24):
            rnd = random.Random(seed)
            every, questions = rnd.choice((2, 10, 60, 600)), rnd.choice((5, 10, 30))
            with self.subTest(seed=seed, every=every, questions=questions):
                self.assertEqual(self.flagged(self.people(rnd, every, questions, 1200 * every)), {})

    def test_one_person_s_morning_question_is_not_called_automated_and_a_nightly_job_is(self):
        """About nine each weekday, some minutes off, by one caller in a log that names others."""
        rnd = random.Random(3)
        weekdays = [d for d in range(42) if d % 7 < 5]
        others = {q: [rnd.uniform(0, 42 * self.DAY) for _ in range(3)] for q in ("a", "b")}
        who = {"the morning number": "ann", "a": "bo", "b": "cy"}
        for off in (300, 1200):
            habit = [d * self.DAY + 9 * 3600 + rnd.uniform(-off, off) for d in weekdays]
            self.assertEqual(self.flagged({"the morning number": habit, **others}, who), {})
            self.assertEqual(self.flagged({"the morning number": habit}), {})
        job = [d * self.DAY + 9 * 3600 + rnd.uniform(0, 20) for d in weekdays]
        self.assertEqual(self.flagged({"the morning number": job}),
                         {"the morning number": "it comes at near-even times"})

    def test_the_owner_s_word_wins_and_the_figures_are_shown_with_and_without(self):
        rows = [{"package": "p", "query": q, "question": q, "modelPath": "m", "session": f"{q}{t}", "at": 1_796_083_200 + t,
                 "durationMs": ms} for q, ts, ms in (("Is it up", range(0, 9000, 900), 4000),
                                                     ("Sales by day", (100, 1300, 1900), 500)) for t in ts]
        _, _, err = PerDay.run_main(self, rows, "--days", "1")
        self.assertIn("in the log, every run: 13 runs, 41.5 s of logged time, 77% over 1 second, p50 4,000 ms, p95 4,000 ms",
                      err)
        self.assertIn("in the log, without likely automated runs: 3 runs, 1.5 s of logged time, 0% over 1 second", err)
        self.assertIn("MOST OF THE LOGGED TIME IS LIKELY AUTOMATED (96%)", err)
        _, out, err = PerDay.run_main(self, rows, "--days", "1", "--not-test-question", "is it", "--test-question", "sales")
        self.assertEqual({w["query"]: w["group"] for w in out}, {"Is it up": "asked", "Sales by day": "likely_test"})
        self.assertNotIn("MOST OF", err)


class Reuse(unittest.TestCase):
    """--reuse-windows, against a timeline counted by hand."""

    @staticmethod
    def run_at(at, seconds=10, area="EAST", **more):
        return {"package": "p", "query": "run: a -> b", "modelPath": "m", "at": 1_796_083_200 + at,
                "durationMs": seconds * 1000, "version": "1.0.0", "decision": "open", "givens": {"AREA": area}, **more}

    def reused(self, rows, *flags):
        rc, out, err = PerDay.run_main(self, rows, "--days", "1", "--reuse-windows", "600", *flags)
        self.assertEqual(rc, 0)
        got = [w["reuse"] for w in out if "givenKeys" not in w]
        return (sum(r["avoided"]["600"]["runs"] for r in got), sum(r["avoided"]["600"]["ms"] for r in got),
                sum(r["counted_runs"] for r in got)), err

    TIMELINE = ((0, 10), (5, 12), (300, 20), (610, 4), (1000, 30), (1100, 40), (1500, 50), (1700, 60))

    def test_the_hand_counted_timeline(self):
        """0 runs. 5 starts before 0 has finished. 300 is avoided (20 s). 610 may be within 600 s of the first or not,
        by which end the log's time is: read either way it is 606 s or more after, so it runs and starts a window.
        1000, 1100 are avoided (30 s, 40 s). 1500 is past 610's window: it runs. 1700 is avoided (60 s)."""
        rows = [self.run_at(at, s) for at, s in self.TIMELINE]
        got, err = self.reused(rows)
        self.assertEqual(got, (4, 150_000.0, 8))
        self.assertIn("repeated answers (counted in the log)", err)
        self.assertIn("  600 s: 4 of 8 logged runs, 150.0 s", err)
        self.assertNotIn("predicted", err)

    def test_two_given_values_versions_or_decisions_never_share(self):
        for a, b in (({}, {"area": "WEST"}), ({}, {"version": "1.1.0"}), ({}, {"decision": "bypassed"}),
                     ({}, {"givens": {"AREA": "EAST", "LIMIT": 1}}), ({}, {"modelPath": "n"})):
            with self.subTest(b):
                self.assertEqual(self.reused([self.run_at(0, **a), self.run_at(100, **b)])[0][:2], (0, 0))
                self.assertEqual(self.reused([self.run_at(0, **b), self.run_at(100, **b)])[0][:2], (1, 10_000.0))

    def test_a_run_whose_given_is_not_logged_is_not_counted_and_the_report_says_why(self):
        no_value = {"givens": None, "givenKeys": ["AREA"]}
        got, err = self.reused([self.run_at(0), self.run_at(100, area="[REDACTED]"), self.run_at(200, area="[REDACTED]"),
                                self.run_at(210, **no_value), self.run_at(220, **no_value)])
        self.assertEqual(got, (0, 0, 1))
        self.assertIn("not counted, since the log cannot say: 4 runs, a given is logged without its value", err)

    def test_a_given_filled_here_is_not_counted(self):
        got, err = self.reused([self.run_at(t, givens=None) for t in (0, 100)], "--given", "AREA=EAST")
        self.assertEqual(got, (0, 0, 0))
        self.assertIn("2 runs, its givens were filled by --given, not logged", err)

    def test_overlapping_failed_and_refused_runs_avoid_nothing_and_start_no_window(self):
        self.assertEqual(self.reused([self.run_at(0, 300), self.run_at(200, 300)])[0][:2], (0, 0))
        got, err = self.reused([self.run_at(0, status=500), self.run_at(10, status=403), self.run_at(100), self.run_at(200)])
        self.assertEqual(got, (1, 10_000.0, 2))
        self.assertIn("  600 s: 1 of 2 logged runs, 10.0 s", err)

    def test_a_query_on_the_current_time_is_flagged(self):
        _, err = self.reused([self.run_at(t, query="run: a -> { where: d > now - 7 days }") for t in (0, 100)])
        self.assertIn("(it reads the current time or a relative date: a reused answer is for the earlier time)", err)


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


class LoggedCost(unittest.TestCase):
    """What the log says its runs read, on each line."""

    def lines(self, rows, *flags):
        with tempfile.TemporaryDirectory() as d:
            f = pathlib.Path(d) / "rows.jsonl"
            f.write_text("".join(json.dumps({"package": "p", "modelPath": "m.malloy", **r}) + "\n" for r in rows))
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                self.assertEqual(wl.main(["--package", "p", "--rows", str(f), "--days", "2", *flags]), 0)
        return [json.loads(x) for x in out.getvalue().splitlines()], err.getvalue()

    ROWS = [{"query": "run: a -> x", "at": "2026-11-01T10:00:00Z", "scannedBytes": 3e9},
            {"query": "run: a -> x", "at": "2026-11-01T10:05:00Z", "scannedBytes": 0},
            {"query": "run: a -> y", "at": "2026-11-01T10:01:00Z"},
            {"query": "run: a -> z", "at": "2026-11-01T11:00:00Z", "scannedBytes": 1e9, "givenKeys": ["REGION"]},
            {"query": "run: a -> x", "at": "2026-11-01T09:00:00Z", "status": 500, "scannedBytes": 7e9}]

    def test_a_row_for_several_runs_counts_its_bytes_for_each_and_a_short_window_is_not_zero(self):
        got = wl.counted([{"scanned": 10, "count": 5}, {"scanned": None, "count": 2}], 0.00001)
        self.assertEqual(got, {"runs": 7, "days": 0.00001, "bytes": 50, "bytes_runs": 5, "cached_runs": 0})

    def test_bytes_and_cached_runs_on_each_line_and_over_the_whole_log(self):
        (x, y, z), said = self.lines(self.ROWS)
        # The run left out for its given counts in the log's total; the failed one does not.
        log = {"runs": 4, "days": 2.0, "bytes": 4_000_000_000, "bytes_runs": 3, "cached_runs": 1}
        self.assertEqual(x["logged"], {"runs": 2, "days": 2.0, "bytes": 3_000_000_000, "bytes_runs": 2,
                                       "cached_runs": 1, "log": log})
        # A run that reported nothing is not one that read 0 bytes.
        self.assertEqual(y["logged"], {"runs": 1, "days": 2.0, "log": log})
        self.assertEqual((z["query"], z["givenKeys"], z["count"]), ("run: a -> z", ["REGION"], 0.5))
        self.assertIn("read 2 GB a day for 3 of the 4 runs that ended well, on lines or left out; 33% of them read 0 "
                      "bytes", said)

    def test_each_line_has_the_middle_of_its_logged_times(self):
        slow = [{**self.ROWS[0], "durationMs": ms} for ms in (100, 9000, 300)]
        (x, y), _ = self.lines([*slow, self.ROWS[2]])
        self.assertEqual((x["loggedMs"], y.get("loggedMs")), (300, None))

    def test_the_start_of_each_run_only_when_asked(self):
        (x, *_), _ = self.lines(self.ROWS, "--run-times")
        self.assertEqual(x["logged"]["at"], [3600.0, 3900.0])
        (x,), _ = self.lines([{**self.ROWS[0], "count": 5}], "--run-times")
        self.assertNotIn("at", x["logged"])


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
