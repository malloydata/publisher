"""reconcile_jobs.py: a replay's reported bytes against BigQuery's job log."""
import datetime
import io
import json
import pathlib
import sys
import tempfile
import types
import unittest
import unittest.mock
from contextlib import redirect_stderr, redirect_stdout

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import reconcile_jobs as rj  # noqa: E402

ROWS = [{"qid": "a", "correlation_ids": ["c1", "c2"], "cost_bytes_calls": [100, 100]},
        {"qid": "b", "correlation_ids": ["c3"], "cost_bytes_calls": [None]},
        {"qid": "c", "correlation_ids": ["c4"], "cost_bytes_calls": [50]},
        {"qid": "d"}]
JOBS = [{"query_id": "c1", "job_id": "j1", "total_bytes_processed": "110", "total_bytes_billed": "10485760"},
        {"query_id": "c2", "job_id": "j2", "total_bytes_processed": "90", "total_bytes_billed": "10485760"},
        {"query_id": "c3", "job_id": "j3", "total_bytes_processed": "7", "total_bytes_billed": "10485760"}]


def bq(stdout="", code=0, stderr=""):
    calls = []

    def run(argv, **kw):
        calls.append(argv)
        return types.SimpleNamespace(returncode=code, stdout=stdout, stderr=stderr)
    run.calls = calls
    return run


class Reconcile(unittest.TestCase):
    def test_each_query_s_jobs_are_summed_and_set_beside_what_it_reported(self):
        got = rj.reconcile(ROWS, JOBS)
        by = {q["qid"]: q for q in got["queries"]}
        self.assertEqual((by["a"]["reported_bytes"], by["a"]["processed_bytes"], by["a"]["pct_diff_processed"]),
                         (200, 200, 0.0))
        # A call that reported nothing is unknown, never 0.
        self.assertIsNone(by["b"]["reported_bytes"])
        # A call no job matched is counted as unmatched; the log's bytes stay unknown.
        self.assertEqual((by["c"]["calls_matched"], by["c"]["processed_bytes"]), (0, None))
        self.assertEqual((got["calls"], got["calls_matched"], got["compared"]), (4, 3, 1))
        self.assertEqual(got["total"]["billed_bytes"], 2 * 10485760)
        self.assertEqual(got["total"]["pct_diff_billed"], -100.0)

    def test_with_every_call_s_bytes_null_the_total_is_unknown_not_0(self):
        # The live shape: a replay through a proxy whose host reports no
        # bytes, so every call's are null, and no job matched.
        rows = [{"qid": "a", "correlation_ids": ["c1", "c2", "c3"], "cost_bytes_calls": [None] * 3},
                {"qid": "b", "correlation_ids": ["c4", "c5", "c6"], "cost_bytes_calls": [None] * 3}]
        got = rj.reconcile(rows, [])
        self.assertEqual(got["total"], {"reported_bytes": None, "processed_bytes": None,
                                        "billed_bytes": None, "calls_unreported": 6,
                                        "pct_diff_processed": None, "pct_diff_billed": None})
        self.assertEqual(rj.lines({"project": "p", "region": "us", **got})[1:], [
            "  no query compared: reported bytes unknown",
            "  6 of 6 timed calls reported no bytes (unknown, not 0)",
            "  unmatched a: no call matched by its query_id label, and no tables were given to match by",
            "  unmatched b: no call matched by its query_id label, and no tables were given to match by"])

    def test_a_job_with_no_byte_count_makes_its_query_s_unknown(self):
        jobs = [{**JOBS[0]}, {**JOBS[1], "total_bytes_processed": None}]
        by = {q["qid"]: q for q in rj.reconcile(ROWS, jobs)["queries"]}
        self.assertEqual((by["a"]["processed_bytes"], by["a"]["billed_bytes"]), (None, 2 * 10485760))

    def test_the_sql_reads_the_label_and_refuses_an_unsafe_id(self):
        sql = rj.jobs_sql("my-proj", "us", ["c1", "x'; drop"], "2026-12-01T00:00:00Z")
        self.assertIn("`my-proj`.`region-us`.INFORMATION_SCHEMA.JOBS", sql)
        self.assertIn("l.key = 'query_id' AND l.value IN ('c1'))", sql)
        self.assertIn("TIMESTAMP('2026-12-01T00:00:00Z')", sql)
        with self.assertRaises(ValueError):
            rj.jobs_sql("p`x", "us", ["c1"])

    def test_the_job_rows_are_read_past_bq_s_warnings(self):
        run = bq("warning: something\n" + json.dumps(JOBS) + "\n")
        self.assertEqual(rj.fetch("SELECT 1", "p", run), (JOBS, None))
        self.assertNotIn("--dry_run", run.calls[0])
        self.assertEqual(rj.fetch("SELECT 1", "p", bq(code=1, stderr="Access Denied"))[0], None)


# The shape of the live test (2026-12-07): a laptop Publisher replays four
# queries through a proxy to a hosted Publisher, which runs them on BigQuery.
# The host labels each job itself (environment, org, host_app, project,
# class=ops, and a query_id it mints) and drops the laptop's labels, so no
# job carries a correlation id the replay kept. Every call reported null
# bytes. After the queries, the replay counts each source's rows.
HOST_SA = "bigquery-connection@host-proj.iam.gserviceaccount.com"
TABLES = {
    "tool_calls": ["ai_logs.tool_calls", "ai_logs.agent_turns"],
    "agent_turns": ["ai_logs.agent_turns", "ai_logs.agent_interactions", "ai_logs.llm_token_usage"],
    "llm_usage": ["ai_logs.llm_token_usage"],
    "turn_activity": ["ai_logs.agent_turns", "ai_logs.agent_interactions", "ai_logs.llm_token_usage",
                      "ai_logs.tool_calls"],
}
# What each source's count() reads: a join it does not use is left out.
COUNT_TABLES = {"tool_calls": ["ai_logs.tool_calls"], "agent_turns": TABLES["agent_turns"],
                "llm_usage": TABLES["llm_usage"], "turn_activity": TABLES["agent_turns"]}
BYTES = {"tool_calls": 507266218, "agent_turns": 309109486, "llm_usage": 518837645,
         "turn_activity": 774044193}
T0 = datetime.datetime(2026, 12, 7, 20, 1, 43, tzinfo=datetime.timezone.utc)


def at(ms):
    return (T0 + datetime.timedelta(milliseconds=ms)).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def host_job(n, ms, tables, processed):
    """One INFORMATION_SCHEMA.JOBS row as the host leaves it."""
    return {"job_id": f"job_{n}", "creation_time": at(ms), "user_email": HOST_SA,
            "labels": [{"key": "environment", "value": "host___prod-platform"},
                       {"key": "org", "value": "acme"}, {"key": "host_app", "value": "publisher"},
                       {"key": "project", "value": "analytics"}, {"key": "class", "value": "ops"},
                       {"key": "query_id", "value": f"host-minted-{n}"}],
            "referenced_tables": [{"project_id": "host-proj", "dataset_id": t.split(".")[0],
                                   "table_id": t.split(".")[1]} for t in tables],
            "total_bytes_processed": str(processed), "total_bytes_billed": str(processed // 1048576 * 1048576 + 1048576),
            "cache_hit": False}


def live_shape(sources=("tool_calls", "agent_turns", "llm_usage", "turn_activity"), call_log=True,
               counts=True, call_ms=800, job_after_ms=150):
    """The replay's rows, its source counts' times, and the job log: four
    calls a query (a warm-up and three timed), one job each, then a count
    per source."""
    rows, jobs, ms, n = [], [], 0, 0
    for i, src in enumerate(sources):
        log = []
        for k in range(4):
            log.append({"start": at(ms), "end": at(ms + call_ms), "role": "warmup" if k == 0 else "timed",
                        "error": False})
            jobs.append(host_job(n, ms + job_after_ms, TABLES[src], BYTES[src]))
            n, ms = n + 1, ms + call_ms + 5
        row = {"qid": f"q{i}-{src}", "source": src, "modelPath": f"{src}.malloy", "query": f"run: {src} -> v",
               "error": None, "cost_bytes_calls": [None] * 3,
               "correlation_ids": [f"local-{i}-{k}" for k in (1, 2, 3)], "warmup_correlation_id": f"local-{i}-0"}
        if call_log:
            row["call_log"] = log
        rows.append(row)
    # The counts run whether or not the replay kept their times.
    calls = {}
    for src in sorted(set(sources)):
        calls[src] = {"start": at(ms), "end": at(ms + 600), "modelPath": f"{src}.malloy", "error": False}
        jobs.append(host_job(n, ms + job_after_ms, COUNT_TABLES[src], 1000 + n))
        n, ms = n + 1, ms + 605
    tables = {r["qid"]: {"tables": TABLES[r["source"]]} for r in rows}
    tables.update({f"source_rows:{s}": {"tables": COUNT_TABLES[s]} for s in calls})
    return rows, (calls if counts else None), jobs, tables


class ByTablesAndTime(unittest.TestCase):
    def test_with_call_times_each_job_is_tied_to_its_call_through_the_host_s_own_labels(self):
        rows, calls, jobs, tables = live_shape()
        # A dashboard reading one of the same tables a minute later is no call of ours.
        jobs.append({**host_job(99, 60_000, ["ai_logs.llm_token_usage"], 5), "user_email": "someone@x.com"})
        got = rj.reconcile(rows, jobs, tables, calls)
        by = {q["qid"]: q for q in got["queries"]}
        self.assertEqual(got["calls_matched_by"], {"query_id": 0, "tables_and_time": 12})
        for i, src in enumerate(("tool_calls", "agent_turns", "llm_usage", "turn_activity")):
            q = by[f"q{i}-{src}"]
            self.assertEqual((q["matched_by"], q["calls_matched"], q["unmatched_reason"]),
                             ("tables_and_time", 3, None))
            # The jobs in order: the warm-up first, then each timed call's.
            self.assertEqual((q["warmup_job_id"], q["job_ids"]),
                             (f"job_{4 * i}", [f"job_{4 * i + k}" for k in (1, 2, 3)]))
            self.assertEqual(q["processed_bytes"], 3 * BYTES[src])
            # The calls reported nothing, so there is nothing to compare with.
            self.assertIsNone(q["pct_diff_processed"])
        self.assertEqual(sorted(c["source"] for c in got["source_rows_jobs"]), sorted(TABLES))
        self.assertEqual([(j["job_id"], j["user_email"]) for j in got["unmatched_jobs"]],
                         [("job_99", "someone@x.com")])
        self.assertIn("no replayed query or count read exactly these tables at this time",
                      got["unmatched_jobs"][0]["reason"])
        self.assertEqual(got["window"], {"start": at(0), "end": at(16 * 805 + 3 * 605 + 600), "from": "call_log"})

    def test_two_queries_on_one_source_back_to_back_are_told_apart_by_their_own_windows(self):
        # The second query's warm-up job starts 155 ms after the first query's
        # last call ended: inside the first's slack, but inside only the
        # second's own window. The count, whose time was not kept, starts
        # 155 ms after the second query: every call near it has its job.
        rows, calls, jobs, tables = live_shape(("llm_usage", "llm_usage"), counts=False)
        got = rj.reconcile(rows, jobs, tables)
        self.assertEqual([q["job_ids"] for q in got["queries"]],
                         [["job_1", "job_2", "job_3"], ["job_5", "job_6", "job_7"]])
        self.assertEqual([(j["job_id"], j["reason"]) for j in got["unmatched_jobs"]],
                         [("job_8", "no replayed query or count read exactly these tables at this time")])

    def test_a_job_just_outside_its_call_goes_to_the_one_call_near_it_with_no_job(self):
        rows, _, jobs, tables = live_shape(("llm_usage", "llm_usage"), counts=False)
        # The second query's warm-up job lands in the 5 ms gap between the
        # two queries: the first query's calls all have their jobs.
        jobs[4]["creation_time"] = at(4 * 805 - 3)
        got = rj.reconcile(rows, jobs, tables)
        self.assertEqual([q["warmup_job_id"] for q in got["queries"]], ["job_0", "job_4"])

    def test_a_job_two_queries_could_have_run_stays_unmatched_with_the_reason(self):
        rows, _, jobs, tables = live_shape(("llm_usage", "llm_usage"), counts=False)
        # The first query's last job is missing from the log, and the second
        # query's warm-up job lands in the gap: either could have run it.
        del jobs[3]
        jobs[3]["creation_time"] = at(4 * 805 - 3)
        got = rj.reconcile(rows, jobs, tables)
        self.assertEqual([q["matched_by"] for q in got["queries"]], [None, None])
        for q in got["queries"]:
            self.assertIn("job_4 could be its or another's", q["unmatched_reason"])
        why = {j["job_id"]: j["reason"] for j in got["unmatched_jobs"]}
        self.assertIn("2 replayed calls (q0-llm_usage, q1-llm_usage) read these tables in the same window",
                      why["job_4"])
        # Nothing is guessed: every job of both queries is listed, none summed.
        self.assertEqual(sorted(why), [f"job_{k}" for k in (0, 1, 2, 4, 5, 6, 7, 8)])
        self.assertEqual(got["total"]["processed_bytes"], None)

    def test_a_call_whose_tables_are_unknown_keeps_its_jobs_from_a_neighbour(self):
        # turn_activity's compile was refused (403), so its tables are unknown.
        rows, calls, jobs, tables = live_shape(counts=False)
        tables["q3-turn_activity"] = {"tables": None, "why": "compile answered HTTP 403"}
        got = rj.reconcile(rows, jobs, tables)
        by = {q["qid"]: q for q in got["queries"]}
        self.assertTrue(by["q3-turn_activity"]["unmatched_reason"].startswith(
            "its tables are unknown: compile answered HTTP 403"))
        self.assertEqual(by["q2-llm_usage"]["matched_by"], "tables_and_time")
        left = [j for j in got["unmatched_jobs"] if j["job_id"] in {f"job_{k}" for k in range(12, 16)}]
        self.assertEqual(len(left), 4)
        self.assertIn("whose tables are unknown", left[0]["reason"])

    def test_without_call_times_a_query_is_matched_only_when_its_jobs_are_one_a_call(self):
        # The live run itself: no call_log, no count times. Each count reads
        # the same tables as some queries, so those queries see one job too
        # many and stay unmatched; tool_calls' count reads fewer tables than
        # its query, and turn_activity's table set is its own.
        rows, _, jobs, tables = live_shape(call_log=False, counts=False)
        got = rj.reconcile(rows, jobs, tables, None, started=at(0), ended=at(20_000))
        by = {q["qid"]: q for q in got["queries"]}
        self.assertEqual(got["window"]["from"], "run")
        self.assertEqual((by["q0-tool_calls"]["matched_by"], by["q0-tool_calls"]["job_ids"],
                          by["q0-tool_calls"]["warmup_job_id"]),
                         ("tables_and_time", ["job_1", "job_2", "job_3"], "job_0"))
        self.assertEqual(by["q3-turn_activity"]["matched_by"], "tables_and_time")
        self.assertEqual(by["q2-llm_usage"]["unmatched_reason"],
                         "5 jobs read its tables in the run's window and it made 4 calls (a warm-up and "
                         "3 timed); the replay kept no call times to tell them apart")
        self.assertIsNone(by["q1-agent_turns"]["matched_by"])
        # 4 + 4 query jobs, and the four counts: none tied to a call, all listed.
        self.assertEqual(len(got["unmatched_jobs"]), 12)
        self.assertEqual(got["calls_matched_by"], {"query_id": 0, "tables_and_time": 6})

    def test_a_job_from_a_call_that_was_not_timed_is_listed_and_not_summed(self):
        # A cache-buster that compiled but failed at the warehouse still ran a job.
        rows, _, jobs, tables = live_shape(("llm_usage",), counts=False)
        log = rows[0]["call_log"]
        log.insert(1, {"start": at(801), "end": at(803), "role": "other", "error": True})
        jobs.append(host_job(50, 802, TABLES["llm_usage"], 7))
        got = rj.reconcile(rows, jobs, tables)
        self.assertEqual((got["queries"][0]["matched_by"], got["queries"][0]["processed_bytes"]),
                         ("tables_and_time", 3 * BYTES["llm_usage"]))
        self.assertIn(("job_50", "it ran during a call of q0-llm_usage that was not timed (other)"),
                      [(j["job_id"], j["reason"]) for j in got["unmatched_jobs"]])

    def test_without_call_times_two_queries_on_the_same_tables_are_ambiguous(self):
        rows, _, jobs, tables = live_shape(("llm_usage", "llm_usage"), call_log=False, counts=False)
        got = rj.reconcile(rows, jobs, tables, None, started=at(0), ended=at(10_000))
        self.assertEqual([q["matched_by"] for q in got["queries"]], [None, None])
        # The eight query jobs, and the count.
        self.assertEqual(len(got["unmatched_jobs"]), 9)

    def test_a_query_matched_by_its_label_is_not_matched_again_by_tables(self):
        rows, calls, jobs, tables = live_shape(("llm_usage",), counts=False)
        jobs = jobs[:4]
        for k, j in enumerate(jobs):
            j["labels"][-1]["value"] = rows[0]["warmup_correlation_id"] if k == 0 else rows[0]["correlation_ids"][k - 1]
        got = rj.reconcile(rows, jobs, tables)
        self.assertEqual((got["queries"][0]["matched_by"], got["calls_matched_by"]),
                         ("query_id", {"query_id": 3, "tables_and_time": 0}))


class Tables(unittest.TestCase):
    def test_the_tables_are_read_from_compiled_bigquery_sql(self):
        sql = ("WITH __stage0 AS (\n  SELECT EXTRACT(DAY FROM base.`timestamp`) as d\n"
               "  FROM ai_logs.tool_calls as base\n"
               "  LEFT JOIN `host-proj.ai_logs.agent_turns` AS agent_session_0 ON x IS DISTINCT FROM y.z\n"
               "  LEFT JOIN UNNEST(base.tags) as tags_0\n"
               "  LEFT JOIN `p`.`ds`.`events_*` AS e\n)\nSELECT * FROM __stage0")
        self.assertEqual(rj.sql_tables(sql), ["ai_logs.tool_calls", "host-proj.ai_logs.agent_turns",
                                              "p.ds.events_*"])

    def test_a_job_s_tables_must_be_exactly_the_query_s(self):
        job = ["host-proj.ai_logs.agent_turns", "host-proj.ai_logs.tool_calls"]
        self.assertTrue(rj.same_tables(["ai_logs.tool_calls", "host-proj.ai_logs.agent_turns"], job))
        self.assertFalse(rj.same_tables(["ai_logs.tool_calls"], job))
        self.assertFalse(rj.same_tables(["ai_logs.tool_calls", "ai_logs.agent_turns", "ai_logs.x"], job))
        self.assertFalse(rj.same_tables(["other-proj.ai_logs.tool_calls", "ai_logs.agent_turns"], job))
        self.assertTrue(rj.same_tables(["ds.events_*"], ["p.ds.events_20261201", "p.ds.events_20261202"]))
        self.assertFalse(rj.same_tables([], []))

    def test_the_log_read_asks_for_labelled_jobs_and_jobs_in_the_window_on_the_replay_s_datasets(self):
        sql = rj.jobs_sql("my-proj", "us", ["c1"], "2026-12-07T20:01:43Z",
                          (T0, T0 + datetime.timedelta(minutes=1)), ["ai_logs", "bad`ds"])
        self.assertIn("l.key = 'query_id' AND l.value IN ('c1')", sql)
        self.assertIn("creation_time BETWEEN TIMESTAMP('2026-12-07 20:01:43.000000+00:00') "
                      "AND TIMESTAMP('2026-12-07 20:02:43.000000+00:00')", sql)
        self.assertIn("t.dataset_id IN ('ai_logs')", sql)
        self.assertNotIn("bad", sql)
        with self.assertRaises(ValueError):
            rj.jobs_sql("my-proj", "us", [], None, None, None)


class Run(unittest.TestCase):
    def test_without_bigquery_access_it_skips_and_says_why(self):
        with unittest.mock.patch.object(rj, "bigquery_access",
                                        return_value=(None, "through a proxy")):
            self.assertEqual(rj.run("http://x", "e", "p", ROWS, "us", runner=bq("[]")),
                             {"skipped": "through a proxy"})
        self.assertIn("no correlation ids", rj.run("http://x", "e", "p", [{"qid": "a"}], "us")["skipped"])

    def test_the_report_states_the_match_and_the_difference(self):
        with unittest.mock.patch.object(rj, "bigquery_access", return_value=("proj", None)):
            got = rj.run("http://x", "e", "p", ROWS, "us", runner=bq(json.dumps(JOBS)))
        self.assertEqual(rj.lines(got), [
            "job log (proj, region-us): 3 of 4 timed calls matched a job: 3 by its query_id label, "
            "0 by the tables it read and when",
            "  1 queries compared: reported 200 bytes; the log says 200 processed (+0%) and "
            "20,971,520 billed (-100%)",
            "  1 of 4 timed calls reported no bytes (unknown, not 0)",
            "  unmatched c: its tables are unknown: the replay kept no model path or query"])
        self.assertEqual(rj.lines({"skipped": "no bq"}), ["job log: skipped: no bq"])

    def test_through_a_proxy_the_compiled_sql_and_the_log_tie_every_call(self):
        rows, calls, jobs, _ = live_shape()
        sql_of = {f"{src}.malloy": "SELECT 1 FROM " + " JOIN ".join(TABLES[src]) for src in TABLES}
        sql_of.update({f"count:{src}": "SELECT COUNT(1) FROM " + " JOIN ".join(COUNT_TABLES[src])
                       for src in TABLES})

        def compile_(base, env, pkg, model, text, givens):
            return sql_of["count:" + model[:-7] if "rows__" in text else model], None
        # What the read selects: query_id pulled out of the labels (the
        # host's own), the tables as one comma-joined string.
        log = [{**{k: v for k, v in j.items() if k not in ("labels", "referenced_tables")},
                "query_id": j["labels"][-1]["value"],
                "referenced_tables": ",".join(f"{t['project_id']}.{t['dataset_id']}.{t['table_id']}"
                                              for t in j["referenced_tables"])} for j in jobs]
        run = bq(json.dumps(log))
        with unittest.mock.patch.object(rj, "bigquery_access", return_value=("proj", None)):
            got = rj.run("http://x", "e", "p", rows, "us-central1", since=at(0), runner=run, counts=calls,
                         compile_=compile_)
        self.assertEqual((got["calls_matched_by"], got["unmatched_jobs"], len(got["source_rows_jobs"])),
                         ({"query_id": 0, "tables_and_time": 12}, [], 4))
        sql = run.calls[0][-1]
        self.assertIn("t.dataset_id IN ('ai_logs')", sql)
        self.assertIn("l.value IN ('local-0-0', 'local-0-1'", sql)
        self.assertEqual(rj.lines(got)[0], "job log (proj, region-us-central1): 12 of 12 timed calls matched "
                                           "a job: 0 by its query_id label, 12 by the tables it read and when")

    def test_through_a_proxy_a_named_project_reads_the_job_log_directly(self):
        proxy = [{"name": "bq", "type": "publisher"}]
        with unittest.mock.patch.object(rj.shutil, "which", return_value="/usr/bin/bq"), \
                unittest.mock.patch.object(rj.publisher_client, "send", return_value=json.dumps(proxy)):
            skipped = rj.run("http://x", "e", "p", ROWS, "us", runner=bq(json.dumps(JOBS)))
            run = bq(json.dumps(JOBS))
            got = rj.run("http://x", "e", "p", ROWS, "us", project="mine-1", runner=run)
        self.assertIn("through a proxy", skipped["skipped"])
        self.assertEqual((got["project"], got["calls_matched"]), ("mine-1", 3))
        self.assertIn("--project_id=mine-1", run.calls[0])
        self.assertIn("`mine-1`.`region-us`.INFORMATION_SCHEMA.JOBS", run.calls[0][-1])

    def test_the_command_reads_the_calls_the_loop_kept(self):
        import loop_host_local
        import loop_speed
        with tempfile.TemporaryDirectory() as d:
            host = types.SimpleNamespace(folder=pathlib.Path(d), settings={"publisher": "http://x", "environment": "e", "package": "p"})
            state = types.SimpleNamespace(host=host, run={"run_id": "r1"})
            for row in ROWS:
                loop_speed.keep_calls(state, row)
            with unittest.mock.patch.object(loop_host_local, "open_host", return_value=host), \
                    unittest.mock.patch.object(rj, "run", return_value={"skipped": "no bq"}) as run, redirect_stdout(io.StringIO()) as out:
                self.assertEqual(rj.main(["--loop", d, "--run", "r1", "--region", "eu"]), 0)
            self.assertEqual(run.call_args.args, ("http://x", "e", "p", ROWS, "eu", None))
            self.assertEqual(out.getvalue(), "job log: skipped: no bq\n")
            with unittest.mock.patch.object(loop_host_local, "open_host", return_value=host), redirect_stderr(io.StringIO()):
                self.assertEqual(rj.main(["--loop", d, "--run", "other"]), 2)

    def test_the_connection_names_the_project_and_without_bq_it_skips(self):
        conns = [{"name": "bq", "type": "bigquery", "bigqueryConnection": {"defaultProjectId": "proj-1"}}]
        with unittest.mock.patch.object(rj.publisher_client, "send", side_effect=lambda *a, **k: json.dumps(conns)):
            with unittest.mock.patch.object(rj.shutil, "which", return_value="/usr/bin/bq"):
                self.assertEqual(rj.bigquery_access("http://localhost", "e", "p"), ("proj-1", None))
                conns[0]["bigqueryConnection"] = {}
                self.assertIn("--project", rj.bigquery_access("http://localhost", "e", "p")[1])
            with unittest.mock.patch.object(rj.shutil, "which", return_value=None):
                self.assertIn("bq command is not installed", rj.bigquery_access("http://localhost", "e", "p")[1])


if __name__ == "__main__":
    unittest.main()
