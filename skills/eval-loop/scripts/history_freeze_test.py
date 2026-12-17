"""history_freeze.py: the yardstick a change to the history model is checked against.

Without a server: the app's table of queries is read whole, the documents'
queries are found, the proxy sends each query once and one at a time, two
freezes are compared, and the model's text stays within its budgets
(BUDGET). The budgets are what the model measures today. The rebuild lowers
them step by step; nothing may raise one without saying why.

With a built server (history_server.need_server) and a headless browser: a
fixture record is frozen twice and the two freezes are equal, and the
compiled definition stays within its budget.
"""
from __future__ import annotations

import contextlib
import dataclasses
import http.server
import io
import json
import pathlib
import re
import shutil
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from unittest import mock

sys.dont_write_bytecode = True
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import history_freeze as hf  # noqa: E402

# What the model measures today. It started the rebuild at 341 sources (2026-12-16, main df3a7e809). A count
# may go down, never up: lower the number here in the change that lowers it. Raised once, by the loop
# follow-ups merged on 2026-12-16 (#2626): four stored columns, one join and three queries of the app, one of
# which reads a stored table as stored (stored_measurement). Raised a second time, on purpose, by step S2 of
# the rebuild (2026-12-16): the facts the model worked out are now stored, each a column on the row of the
# box that owns it (boxes/facts.py: 88 columns on nine tables, a `fact_rules` column on each included), and
# one table of 9 columns, check_item, with its source in the record files. These are the columns that let steps S3 and S4
# delete the derived sources; sources, joins and depth are the numbers that must then come down.
BUDGET = {
    "stored_tables": 46,
    "stored_columns": 1120,           # S3b stored a change's life (decide_rules.candidate_life), kind_n, undecided, workflow.stop_reason
    "sources": 246,                   # S3: 24 gave way to the stored facts; S4: 11 nothing read; S3b: 20 more
    "joins": 220,                     # S5 part 2: a route reads its Routes value (route_rows)
    "deepest_base_chain": 8,          # sources under latency_history, down its base chain
    "deepest_chain_with_joins": 13,   # sources under workflows, counting joined sources
    "app_queries": 113,
    "app_sources": 60,
}
# The same for the compiled definition of history.malloy. Written out as JSON it is counted without the
# package folder's own path, which every source location repeats: that part moves with where the test runs.
# S3b part 2 (2026-12-17): a change's words and life moved out of the model; 91.0 MB, 4.28 MB, 262 entries. S5 part 1:
# 48 stored tables, each reader filters a shared table by from_table (a join reads a kind through a query, as
# Publisher refuses a filtered extend joined inline): 129.2 MB, 4.45 MB, 246 entries. The size is information,
# not a target (the owner, 2026-12-17): a budget follows what the model lands on.
# Measured at S2: 1,088.5 MB as JSON, 5.05 MB of distinct objects in memory, 324 names. Lowered by S3 and S4 of the
# rebuild (2026-12-16) to 314.7 MB, 4.67 MB and 289 names. Raised twice: by the loop
# follow-ups merged on 2026-12-16 (#2626), whose views added 0.1 MB; and by the rebuild's stored check_item
# source (one name, 2.4 KB in memory). Lowered by S3b (2026-12-17) to 118.3 MB, 4.40 MB and 269 names: a change's
# tries side by side are stored (decide_rules.tries_side_by_side), and the search check's chain is one source;
# then to 101.2 MB, 4.38 MB and 267: the options stop joining candidate_status.
# The word lists left the model and S5 part 2 merged issue, set_audit and price_card: 126.7 MB, 4.40 MB, 244. One
# named source for the voided measurements three sources join (measurement_voids): 127.2 MB, 4.39 MB, 245.
COMPILED_BUDGET = {"json_bytes_less_folder": 127_200_000, "memory_bytes_less_folder": 4_400_000, "entries": 245}


class AppQueries(unittest.TestCase):
    def test_every_entry_of_the_app_s_table_of_queries_is_read(self):
        js = hf.APP_JS.read_text()
        block = re.search(r"^const Q = \{\n(.*?)^\}\n", js, re.S | re.M).group(1)
        entries = re.findall(r"^  (\w+):", block, re.M)
        shapes = hf.app_queries(js)
        self.assertEqual(sorted({s.key for s in shapes}), sorted(entries))
        self.assertGreater(len(entries), 100)
        # One run's page is six queries under one entry, each with a name of its own.
        self.assertEqual([s.name for s in shapes if s.key == "run"],
                         ["run", "run[1]", "run[2]", "run[3]", "run[4]", "run[5]"])
        for s in shapes:
            self.assertTrue(s.source, s)
            self.assertNotIn("${", s.text, s)
            self.assertEqual("@ID" in s.text, bool(s.field), s)

    def test_a_query_s_text_names_its_entries_and_the_id_it_was_given(self):
        shapes = hf.app_queries()
        names = hf.shape_text(next(s for s in shapes if s.key == "names"), "t")
        self.assertEqual(names, "run: names -> every + { where: target = 't' }")
        self.assertEqual([(s.key, i) for s, i in hf.shapes_of(names, "t", shapes)], [("names", None)])
        # Two entries may write one text; an id is read back as it was given, quotes and all.
        text = "run: issues -> by_issue + { where: target = 't', run_id = 'r\\'1' }"
        self.assertEqual(sorted((s.key, i) for s, i in hf.shapes_of(text, "t", shapes)),
                         [("issues", "r'1"), ("runIssues", "r'1")])
        # A query written out in full is matched whole, and one for another target is not.
        meta = next(s for s in shapes if s.key == "setMeta")
        self.assertEqual([s.key for s, _ in hf.shapes_of(hf.shape_text(meta, "t"), "t", shapes)], ["setMeta"])
        self.assertEqual(hf.shapes_of(hf.shape_text(meta, "other"), "t", shapes), [])
        self.assertEqual(hf.shapes_of("run: answers -> { aggregate: n is count() }", "t", shapes), [])
        # A query written out in full that takes an id names the column the id is matched on.
        index = next(s for s in shapes if s.key == "measurementIndex")
        self.assertEqual((index.source, index.view, index.field), ("stored_measurement", "", "run_id"))
        self.assertEqual([(s.key, i) for s, i in hf.shapes_of(hf.shape_text(index, "t", "q-1a"), "t", shapes)],
                         [("measurementIndex", "q-1a")])

    def test_an_entry_written_a_new_way_is_refused_by_name(self):
        with self.assertRaisesRegex(ValueError, r"Cannot read Q\.odd"):
            hf.app_queries("const Q = {\n  fine: all('a', 'b'),\n  odd: build('a'),\n}\n")
        with self.assertRaisesRegex(ValueError, r"Cannot read Q\.odd"):
            hf.app_queries("const Q = {\n  odd: `run: a -> b ${more()}`,\n}\n")
        with self.assertRaisesRegex(ValueError, r"Cannot read Q\.odd"):
            hf.app_queries("const Q = {\n  odd: (a, b) => `run: a -> { where: x = ${S.lit(a)}, y = ${S.lit(b)} }`,\n}\n")


class Documents(unittest.TestCase):
    def test_every_example_of_the_querying_page_is_found_whole(self):
        text = hf.QUERYING.read_text()
        examples = hf.doc_examples(text)
        self.assertEqual(len(examples), len(re.findall(r"^ {4,}run: ", text, re.M)))
        self.assertGreater(len(examples), 10)
        for e in examples:
            self.assertEqual(e.count("{"), e.count("}"), e)
        joined = next(e for e in examples if "join_one" in e)
        self.assertTrue(joined.rstrip().endswith("}"))
        self.assertIn("} -> {", joined)

    def test_an_example_is_filled_from_the_record_or_says_what_is_missing(self):
        text, why = hf.fill("run: a -> v + { where: check_run = '<run>' and s = 's-<run>-base1' and qid = '<qid>' }",
                            {"run": "s-w1-base1", "workflow": "w1", "qid": "it's"})
        self.assertEqual(text, "run: a -> v + { where: check_run = 's-w1-base1' and s = 's-w1-base1' and qid = 'it\\'s' }")
        self.assertEqual(hf.fill("run: a -> v + { where: check_run = '<run>' }", {"run": None}),
                         (None, "the record holds nothing to put in place of <run>"))

    def test_the_views_documents_name_are_the_history_model_s(self):
        views = hf.doc_views(hf.template_source_names())
        named = {(s, v) for s, v, _ in views}
        for expected in (("recently_asked", "by_check"), ("retrieval_points", "in_run"), ("targets", "next_quality"),
                         ("targets", "next_latency"), ("workflows", "run_row")):
            self.assertIn(expected, named)
        # The optimization package has a model of its own: its document's views are not this model's.
        self.assertFalse([d for _, _, d in views if d in hf.NOT_THIS_MODEL])
        for odd in hf.DOC_WHOLE | hf.DOC_PER_RUN:
            self.assertIn(odd, named, "a view this tool runs another way is no longer named in any document")


class ModelTextReader(unittest.TestCase):
    def setUp(self):
        self.d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.d, ignore_errors=True)
        (self.d / "record.malloy").write_text(
            "// one source a table\n"
            "source: step is duckdb.table('rows/step.parquet') extend { primary_key: `key` }\n"
            "source: set_meta is duckdb.table('rows/set_meta.parquet')\n"
            'source: slots is duckdb.sql("""select 1 as slot union all select 2""")\n')
        (self.d / "steps.malloy").write_text(
            'import "record.malloy"\n'
            "#(doc) A join_one: fake is step in a note is not a join.\n"
            "source: step_rows is step extend { dimension: a is 1 }\n"
            "source: steps is step_rows -> { group_by: a } extend {\n"
            "  join_one: m is set_meta on m.a = a\n"
            "  join_many: slots on slots.slot = a\n"
            "}\n"
            "source: set_meta_now is set_meta -> { select: * }\n")
        (self.d / "history.malloy").write_text(
            'import "steps.malloy"\n'
            "import {\n  stored_step is step,\n  stored_set_meta is set_meta\n} from \"record.malloy\"\n"
            "source: set_meta is set_meta_now\n"
            'source: sql_one is duckdb.sql("""select * from read_parquet(\'rows/step.parquet\') -- source: no is x""")\n')
        self.model = hf.ModelText(self.d)

    def test_a_name_means_what_it_means_in_the_file_that_writes_it(self):
        names = self.model.names()
        # history.malloy's own set_meta, not the stored table of the same name; the table under its other name.
        self.assertEqual(names["set_meta"], "history.malloy:set_meta")
        self.assertEqual(names["stored_set_meta"], "record.malloy:set_meta")
        self.assertEqual(names["stored_step"], "record.malloy:step")
        self.assertNotIn("step", names)   # record.malloy is not imported whole by history.malloy
        self.assertEqual(self.model.sources["steps.malloy:set_meta_now"].base, "record.malloy:set_meta")
        self.assertNotIn("no", {s.name for s in self.model.sources.values()})

    def test_kinds_joins_and_how_deep(self):
        kinds = {s.name + "@" + s.file: s.kind for s in self.model.sources.values()}
        self.assertEqual(kinds, {"step@record.malloy": "table", "set_meta@record.malloy": "table",
                                 "slots@record.malloy": "constant", "step_rows@steps.malloy": "extend",
                                 "steps@steps.malloy": "query", "set_meta_now@steps.malloy": "query",
                                 "set_meta@history.malloy": "extend", "sql_one@history.malloy": "sql"})
        steps = self.model.sources["steps.malloy:steps"]
        self.assertEqual(steps.joins, ["record.malloy:set_meta", "record.malloy:slots"])
        self.assertEqual(self.model.sources["record.malloy:step"].table, "step")
        self.assertEqual((self.model.chain(steps.id, False), self.model.chain(steps.id, True)), (2, 2))
        self.assertEqual(self.model.chain("history.malloy:set_meta", False), 2)
        self.assertEqual(self.model.named("run: steps extend { join_one: x is stored_step on x.a = a } -> { select: * }"),
                         {"steps.malloy:steps", "record.malloy:step"})
        self.assertEqual(self.model.reaches(["history.malloy:set_meta"]),
                         {"history.malloy:set_meta", "steps.malloy:set_meta_now", "record.malloy:set_meta"})


class ModelSize(unittest.TestCase):
    def test_the_model_s_text_stays_within_its_budgets(self):
        with tempfile.TemporaryDirectory() as d:
            size = hf.text_size(hf.model_files(pathlib.Path(d) / "history"))
        over = {k: (size[k], limit) for k, limit in BUDGET.items() if size[k] > limit}
        self.assertEqual(over, {}, "the history model grew past a budget (measured, budget). Fix: take the growth "
                                   "out; a new fact for a page is a column on its owner, not a source")
        # Every stored table has a source of its own, and every declared source was told apart by kind.
        self.assertEqual(size["sources_by_kind"]["table"], size["stored_tables"])
        self.assertEqual(sum(size["sources_by_kind"].values()), size["sources"])
        self.assertEqual(sum(size["sources_by_reader"].values()), size["sources"])
        self.assertEqual(size["sources_by_reader"]["nothing"], len(size["sources_nothing_reaches"]))
        # cost.malloy is the package's second model: its three sources are counted apart, and no other is left out.
        self.assertEqual(size["sources_of_cost_malloy"], ["domain_costs", "option_costs", "timing_costs"])
        self.assertEqual(size["sources_outside_both_models"], [])


class _Upstream:
    """A stand-in for the Publisher: it counts the requests it gets and how many it held at once."""

    def __init__(self):
        up = self
        self.posts: list[str] = []
        self.inside = self.most = 0
        self.lock = threading.Lock()

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def send(self, status, body, ctype="application/json"):
                self.send_response(status)
                self.send_header("content-type", ctype)
                self.send_header("content-length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                self.send(200, b"<html>the app</html>", "text/html")

            def do_POST(self):
                asked = json.loads(self.rfile.read(int(self.headers["content-length"])))
                with up.lock:
                    up.posts.append(asked["query"])
                    up.inside += 1
                    up.most = max(up.most, up.inside)
                time.sleep(0.05)
                with up.lock:
                    up.inside -= 1
                if "refuse" in asked["query"]:
                    return self.send(400, json.dumps({"message": "no such source"}).encode())
                self.send(200, json.dumps({"result": json.dumps([{"q": asked["query"], "n": 1}])}).encode())

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"


class OneQueryAtATime(unittest.TestCase):
    def setUp(self):
        self.up = _Upstream()
        self.answers = hf.Answers(self.up.url, "default", "history")
        self.front = hf.proxy(self.answers)
        for server in (self.front, self.up.server):
            self.addCleanup(server.server_close)
            self.addCleanup(server.shutdown)
        self.url = f"http://127.0.0.1:{self.front.server_address[1]}"

    def post(self, text):
        req = urllib.request.Request(self.url + self.answers.path("history.malloy"),
                                     data=json.dumps({"compactJson": True, "query": text}).encode(),
                                     headers={"content-type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                return r.status, json.loads(r.read())
        except urllib.error.HTTPError as e:
            with e:
                return e.code, json.loads(e.read())

    def test_each_query_reaches_the_server_once_and_never_two_at_once(self):
        texts = [f"run: s{n % 5} -> v" for n in range(20)]
        got: list = []

        def ask(t: str) -> None:
            # A request that raises in its thread is kept as what it raised: join() would not say so.
            try:
                got.append(self.post(t))
            except Exception as e:  # noqa: BLE001
                got.append((type(e).__name__, str(e)))
        threads = [threading.Thread(target=ask, args=(t,)) for t in texts]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(sorted(self.up.posts), sorted(set(texts)))
        self.assertEqual(self.up.most, 1)
        self.assertEqual([s for s, _ in got], [200] * 20, got)
        # The tool's own query of the same text is the same request: it is not sent again.
        self.assertEqual(self.answers.run("run: s1 -> v"), {"status": "ok", "rows": [{"q": "run: s1 -> v", "n": 1}]})
        self.assertEqual(len(self.up.posts), 5)

    def test_a_refusal_is_kept_with_its_reason_and_the_rest_is_passed_on(self):
        self.assertEqual(self.post("run: refuse -> v"), (400, {"message": "no such source"}))
        self.assertEqual(self.answers.run("run: refuse -> v"), {"status": "refused", "http": 400, "reason": "no such source"})
        self.assertEqual(len(self.up.posts), 1)
        with urllib.request.urlopen(self.url + "/environments/default/packages/history/index.html", timeout=30) as r:
            self.assertEqual((r.status, r.read(), r.headers["content-type"]), (200, b"<html>the app</html>", "text/html"))
        # The page runtime's live-reload stream is not held open through the proxy.
        with urllib.request.urlopen(self.url + "/api/v0/environments/default/packages/history/events", timeout=30) as r:
            self.assertEqual(r.status, 204)


class _Kept(hf.Answers):
    """Answers with no server: each query's rows are given."""

    def __init__(self, rows: dict[str, list | None]):
        super().__init__("http://unused", "default", "history")
        for n, (text, r) in enumerate(rows.items()):
            asked = {"query": text, "compactJson": True}
            raw = (json.dumps({"result": json.dumps(r)}) if r is not None else json.dumps({"message": "refused here"})).encode()
            self.kept[("history.malloy", json.dumps(asked, sort_keys=True))] = {
                "model": "history.malloy", "asked": asked, "http": 200 if r is not None else 403,
                "content_type": "application/json", "raw": raw, "seconds": 0.0, "n": n}


class Compare(unittest.TestCase):
    def setUp(self):
        self.d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.d, ignore_errors=True)

    def frozen(self, name: str, rows: dict[str, list | None], pages: dict[str, str]) -> pathlib.Path:
        out = self.d / name
        f = hf.Freeze(_Kept(rows), "t", out, lambda s: None)
        f.write({p: {"text": text, "errors": [], "ready": True, "queries": list(rows)} for p, text in pages.items()}, [], {})
        return out

    def test_two_freezes_of_the_same_answers_are_equal_file_for_file(self):
        names = hf.shape_text(next(s for s in hf.app_queries() if s.key == "names"), "t")
        rows = {names: [{"what": "run", "id": "w1"}], "run: gone -> v": None}
        a = self.frozen("a", rows, {"overview": "Overview\n74 of 88", "run/w1": "A run"})
        b = self.frozen("b", rows, {"overview": "Overview\n74 of 88", "run/w1": "A run"})
        self.assertFalse(hf.differs(hf.compare(a, b), strict=True))
        for f in sorted(p.relative_to(a) for p in a.rglob("*") if p.is_file()):
            self.assertEqual((a / f).read_bytes(), (b / f).read_bytes(), f)
        frozen = json.loads((a / "freeze.json").read_text())
        by_text = {q["text"]: q for q in frozen["queries"]}
        # The app's query is named by its entry; the refused one keeps the server's reason.
        self.assertEqual((by_text[names]["q"], by_text[names]["readers"], by_text[names]["rows"]), ([{"q": "names"}], ["app"], 1))
        self.assertEqual((by_text["run: gone -> v"]["status"], by_text["run: gone -> v"]["http"],
                          by_text["run: gone -> v"]["reason"]), ("refused", 403, "refused here"))
        self.assertEqual(frozen["app_not_in_q"], ["run: gone -> v"])
        self.assertNotIn("names", frozen["app_never_sent"])
        self.assertIn("candidates", frozen["app_never_sent"])
        self.assertEqual(frozen["counts"], {"queries": 2, "refused": 1, "app_queries": 2, "pages": 2,
                                            "pages_not_finished": 0, "pages_with_errors": 0, "not_run": 0})

    def test_each_kind_of_difference_is_listed_apart(self):
        a = self.frozen("a", {"run: one -> v": [{"k": 1, "n": 2}, {"k": 2, "n": 3}], "run: two -> v": [{"k": 1}, {"k": 2}],
                              "run: three -> v": [{"k": 1}], "run: only_a -> v": []},
                        {"overview": "Answers right\n74 of 88", "quality": "Quality", "runs": "Runs", "questions": "q1\nq2\nq3"})
        b = self.frozen("b", {"run: one -> v": [{"k": 1, "n": 2}, {"k": 2, "n": 4}], "run: two -> v": [{"k": 2}, {"k": 1}],
                              "run: three -> v": None, "run: only_b -> v": []},
                        {"overview": "Answers right\n75 of 88", "quality": "Quality", "latency": "Latency", "questions": "q2\nq1\nq3"})
        got = hf.compare(a, b)
        diff = got["differs"]
        self.assertEqual(diff["queries_only_in_a"], ["run: only_a -> v"])
        self.assertEqual(diff["queries_only_in_b"], ["run: only_b -> v"])
        self.assertEqual([(x["text"], x["rows"], x["columns_that_differ_row_by_row"]) for x in diff["rows_differ"]],
                         [("run: one -> v", [2, 2], ["n"])])
        self.assertEqual([(x["text"], x["a"], x["b"]) for x in diff["status_differs"]], [("run: three -> v", "ok", "refused")])
        self.assertEqual((diff["pages_only_in_a"], diff["pages_only_in_b"]), (["runs"], ["latency"]))
        self.assertEqual([(p["page"], p["lines"]) for p in diff["pages_differ"]], [("overview", ["-74 of 88", "+75 of 88"])])
        # The same rows, or the same lines, in another order: listed apart.
        self.assertEqual(got["order_only"], {"queries": ["run: two -> v"], "pages": ["questions"]})
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual((hf.main(["compare", str(a), str(b)]), hf.main(["compare", str(a), str(a)])), (1, 0))

    def test_a_query_of_the_app_whose_text_changed_is_matched_by_its_entry_and_id(self):
        # The page is the same; only what its queries are written as changed (a model whose views moved).
        shapes = hf.app_queries()
        names, answer = (next(s for s in shapes if s.key == k) for k in ("names", "answer"))
        old = {hf.shape_text(names, "t"): [{"what": "run", "id": "w1"}],
               hf.shape_text(answer, "t", "r|q1|0"): [{"key": "r|q1|0", "outcome": "pass", "old_only": 1}],
               hf.shape_text(answer, "t", "r|q2|0"): [{"key": "r|q2|0", "outcome": "fail"}]}
        moved = [dataclasses.replace(s, text=s.text.replace("names -> every", "name_list -> every")
                                     .replace("answers -> one", "verdict -> page")) for s in shapes]
        new_names, new_answer = (next(s for s in moved if s.key == k) for k in ("names", "answer"))
        new = {hf.shape_text(new_names, "t"): [{"what": "run", "id": "w1"}],
               hf.shape_text(new_answer, "t", "r|q1|0"): [{"key": "r|q1|0", "outcome": "pass"}],
               hf.shape_text(new_answer, "t", "r|q2|0"): [{"key": "r|q2|0", "outcome": "pass"}]}
        a = self.frozen("a", old, {"overview": "Overview"})
        with mock.patch.object(hf, "app_queries", lambda js=None: moved):
            b = self.frozen("b", new, {"overview": "Overview"})
        diff = hf.compare(a, b)["differs"]
        self.assertEqual((diff["queries_only_in_a"], diff["queries_only_in_b"]), ([], []))
        self.assertEqual([(x["entry"], x["columns_only_in_a"], x["columns_that_differ_row_by_row"]) for x in diff["rows_differ"]],
                         [("Q.answer(r|q1|0)", ["old_only"], []), ("Q.answer(r|q2|0)", [], ["outcome"])])

    def test_a_query_only_this_tool_sends_is_saved_and_not_compared(self):
        def freeze(name: str, rows: dict) -> pathlib.Path:
            f = hf.Freeze(_Kept(rows), "t", self.d / name, lambda s: None)
            f.readers[("history.malloy", "run: answers -> { select: `key` }")] = {hf.OWN + "the pages to read"}
            f.readers[("history.malloy", "run: one -> v")] = {"R report"}   # a script reads this one
            f.write({}, [], {})
            return self.d / name
        a = freeze("a", {"run: answers -> { select: `key` }": [{"key": "k1"}], "run: one -> v": [{"n": 1}]})
        b = freeze("b", {"run: answers -> { select: `key` }": [{"key": "k2"}], "run: one -> v": [{"n": 1}]})
        c = freeze("c", {"run: answers -> { select: `key` }": [{"key": "k1"}], "run: one -> v": [{"n": 2}]})
        self.assertEqual(len(json.loads((a / "freeze.json").read_text())["queries"]), 2)
        self.assertFalse(hf.differs(hf.compare(a, b), strict=True))
        # The script's query is compared: its rows changed.
        got = hf.compare(a, c)["differs"]
        self.assertEqual([x["text"] for x in got["rows_differ"]], ["run: one -> v"])

    def test_a_ruled_difference_is_listed_apart_and_nothing_else_passes_with_it(self):
        # A ruling allows one entry's one column to differ on one record, and the lines of one page that match it.
        shapes = hf.app_queries()
        cand = next(s for s in shapes if s.key == "candidate")
        rule = hf.Ruled(ruling=3, facts=(9,), target="t", why="right on every try", queries=(r"Q\.candidate\(c3\)",),
                        columns=("effect_before",), pages=(r"candidate/c3",), lines=r"^Answers right: 7[47] of 88$")

        def pair(target: str, b_rows: list, b_page: str) -> dict:
            text = hf.shape_text(cand, target, "c3")
            a, b = self.d / f"a{target}{len(b_page)}", self.d / f"b{target}{len(b_page)}"
            for out, rows, page in ((a, [{"effect_before": 77, "n": 1}], "Answers right: 77 of 88"), (b, b_rows, b_page)):
                f = hf.Freeze(_Kept({text: rows}), target, out, lambda s: None)
                f.write({"candidate/c3": {"text": page, "errors": [], "ready": True, "queries": [text]}}, [], {})
            return hf.compare(a, b, (rule,))
        got = pair("t", [{"effect_before": 74, "n": 1}], "Answers right: 74 of 88")
        self.assertFalse(hf.differs(got, strict=True), json.dumps(got, indent=1))
        self.assertEqual([(r["ruling"], r.get("entry") or r.get("page")) for r in got["ruled"]],
                         [(3, None), (3, "candidate/c3")])
        # Another record, another column, another row count, or another line: each fails.
        self.assertTrue(hf.differs(pair("u", [{"effect_before": 74, "n": 1}], "Answers right: 74 of 88")))
        self.assertTrue(hf.differs(pair("t", [{"effect_before": 74, "n": 2}], "Answers right: 74 of 88")))
        self.assertTrue(hf.differs(pair("t", [{"effect_before": 74, "n": 1}, {"effect_before": 1, "n": 1}], "Answers right: 74 of 88")))
        self.assertTrue(hf.differs(pair("t", [{"effect_before": 74, "n": 1}], "Answers right: 74 of 89")))

    def test_a_stored_read_may_gain_only_its_table_s_fact_columns(self):
        # Ruling 5: `run: stored_step -> { select: * }` may gain step's fact columns, and nothing else may change.
        text = "run: stored_step -> { where: workflow_run_id = 'w'; select: *; limit: 100000 }"
        base = [{"seq": 1, "status": "done"}, {"seq": 2, "status": "stopped"}]

        made = iter(range(100))

        def pair(b_rows: list, q: str = text) -> dict:
            n = next(made)
            a, b = self.d / f"a{n}", self.d / f"b{n}"
            for out, rows in ((a, base), (b, b_rows)):
                f = hf.Freeze(_Kept({q: rows}), "t", out, lambda s: None)
                f.readers[("history.malloy", q)] = {"R begin --resume --print-queries"}
                f.write({}, [], {})
            return hf.compare(a, b)
        added = [{**r, "reading": "done", "fact_rules": "loop_rules.step_readings=1"} for r in base]
        got = pair(added)
        self.assertFalse(hf.differs(got, strict=True), json.dumps(got, indent=1))
        self.assertEqual([r["ruling"] for r in got["ruled"]], [5])
        # (a) a column the facts do not list, (b) a value changed, (c) a row missing or added: each fails.
        self.assertTrue(hf.differs(pair([{**r, "reading": "done", "other": 1} for r in base])))
        self.assertTrue(hf.differs(pair([{**added[0], "status": "stopped"}, added[1]])))
        self.assertTrue(hf.differs(pair(added[:1])))
        self.assertTrue(hf.differs(pair(added + [{"seq": 3, "status": "done", "reading": "done"}])))
        # Never a view, and never another table's columns.
        self.assertTrue(hf.differs(pair(added, "run: steps -> { where: workflow_run_id = 'w'; select: * }")))
        self.assertTrue(hf.differs(pair([{**r, "voided": False} for r in base])))

    def test_a_query_sent_on_one_side_only_passes_only_when_a_ruling_names_it(self):
        # Ruling 2: the run stands on another check, so the app asks for that check's tries and no longer the old one's.
        rule = hf.Ruled(ruling=2, facts=(2,), target="t", why="another check", pages=(r"quality",), lines=r".*",
                        moved=(r"run: search_tries -> fell_short_tries \+ \{ where: check_run = 's-(old|new)' \}",))
        old, new = ("run: search_tries -> fell_short_tries + { where: check_run = 's-%s' }" % x for x in ("old", "new"))

        def pair(target: str, b_text: str) -> dict:
            a, b = self.d / f"a{target}{len(b_text)}", self.d / f"b{target}{len(b_text)}"
            for out, text in ((a, old), (b, b_text)):
                f = hf.Freeze(_Kept({text: []}), target, out, lambda s: None)
                f.write({"quality": {"text": "Quality", "errors": [], "ready": True, "queries": [text]}}, [], {})
            return hf.compare(a, b, (rule,))
        got = pair("t", new)
        self.assertFalse(hf.differs(got, strict=True), json.dumps(got, indent=1))
        self.assertEqual(sorted((r["ruling"], r["text"]) for r in got["ruled"]), [(2, new), (2, old)])
        # Another record, or a query the ruling does not name: each fails.
        self.assertTrue(hf.differs(pair("u", new)))
        self.assertTrue(hf.differs(pair("t", "run: search_tries -> sentence + { where: check_run = 's-new' }")))

    def test_a_query_may_gain_or_lose_only_the_columns_a_ruling_names(self):
        shapes = hf.app_queries()
        opts = next(s for s in shapes if s.key == "options")
        rule = hf.Ruled(ruling=8, facts=(), target="*", why="words are the app's", queries=(r"Q\.options",),
                        removed=("label",), added=("pending",))

        made = iter(range(100))

        def pair(b_rows: list) -> dict:
            text, n = hf.shape_text(opts, "t"), next(made)
            a, b = self.d / f"ra{n}", self.d / f"rb{n}"
            for out, rows in ((a, [{"k": 1, "label": "kept"}]), (b, b_rows)):
                f = hf.Freeze(_Kept({text: rows}), "t", out, lambda s: None)
                f.write({"latency-options": {"text": "Options", "errors": [], "ready": True, "queries": [text]}}, [], {})
            return hf.compare(a, b, (rule,))
        self.assertFalse(hf.differs(pair([{"k": 1}]), strict=True))
        self.assertFalse(hf.differs(pair([{"k": 1, "pending": False}]), strict=True))
        self.assertTrue(hf.differs(pair([{"k": 2}])))                        # a value changed
        # Two rulings on one query: the gained column is set aside, and another ruling allows the changed value.
        other = hf.Ruled(ruling=3, facts=(9,), target="t", why="another fact", queries=(r"Q\.options",), columns=("k",))
        both = (rule, other)
        text = hf.shape_text(opts, "t")
        a, b = self.d / "two-a", self.d / "two-b"
        for out, rows in ((a, [{"k": 1, "label": "kept"}]), (b, [{"k": 2, "pending": True}])):
            hf.Freeze(_Kept({text: rows}), "t", out, lambda s: None).write(
                {"latency-options": {"text": "Options", "errors": [], "ready": True, "queries": [text]}}, [], {})
        self.assertFalse(hf.differs(hf.compare(a, b, both), strict=True))
        self.assertTrue(hf.differs(hf.compare(a, b, (other,))))
        self.assertTrue(hf.differs(pair([{"k": 1, "label": "kept", "x": 1}])))  # a column no ruling names

    def test_a_ruled_column_counts_only_in_its_direction(self):
        # Two rulings name the query, so the comparison sets their columns aside: only where one side has the
        # column, and only in the direction each allows.
        shapes = hf.app_queries()
        opts = next(s for s in shapes if s.key == "options")
        rules = (hf.Ruled(ruling=8, facts=(), target="*", why="words", queries=(r"Q\.options",), removed=("label",),
                          added=("pending", "kids.flag")),
                 hf.Ruled(ruling=7, facts=(), target="*", why="pending", queries=(r"Q\.options",), added=("late",)))
        made = iter(range(100))

        def pair(a_rows: list, b_rows: list) -> dict:
            text, n = hf.shape_text(opts, "t"), next(made)
            a, b = self.d / f"da{n}", self.d / f"db{n}"
            for out, rows in ((a, a_rows), (b, b_rows)):
                hf.Freeze(_Kept({text: rows}), "t", out, lambda s: None).write(
                    {"latency-options": {"text": "Options", "errors": [], "ready": True, "queries": [text]}}, [], {})
            return hf.compare(a, b, rules)
        base = [{"k": 1, "label": "x", "kids": [{"id": 1}]}]
        self.assertFalse(hf.differs(pair(base, [{"k": 1, "pending": True, "late": 1, "kids": [{"id": 1, "flag": 1}]}]),
                                    strict=True))
        self.assertTrue(hf.differs(pair([{"k": 1, "pending": True}], [{"k": 1}])))         # an added column lost
        self.assertTrue(hf.differs(pair([{"k": 1, "pending": True}], [{"k": 1, "pending": False}])))  # its value changed
        self.assertTrue(hf.differs(pair([{"k": 1}], [{"k": 1, "label": "x"}])))            # a removed column gained
        self.assertTrue(hf.differs(pair([{"k": 1, "kids": [{"id": 1, "flag": 1}]}], [{"k": 1, "kids": [{"id": 1}]}])))

    def test_two_refusals_are_the_same_only_with_one_status_and_reason(self):
        def refused(name: str, http: int, reason: str) -> pathlib.Path:
            f = hf.Freeze(_Kept({"run: gone -> v": None}), "t", self.d / name, lambda s: None)
            f.readers[("history.malloy", "run: gone -> v")] = {"R report"}
            got = f.answers.kept[next(iter(f.answers.kept))]
            got["http"], got["raw"] = http, json.dumps({"message": reason}).encode()
            f.write({}, [], {})
            return self.d / name
        a, b, c = refused("ra", 400, "no such source"), refused("rb", 400, "no such source"), refused("rc", 503, "busy")
        self.assertFalse(hf.differs(hf.compare(a, b), strict=True))
        got = hf.compare(a, c)["differs"]["status_differs"]
        self.assertEqual([(x["http"], x["reasons"]) for x in got], [([400, 503], ["no such source", "busy"])])

    def test_a_page_not_finished_or_with_new_errors_is_never_equal(self):
        def read(name: str, ready: bool = True, errors: list | None = None) -> pathlib.Path:
            hf.Freeze(_Kept({}), "t", self.d / name, lambda s: None).write(
                {"overview": {"text": "Overview", "errors": errors or [], "ready": ready, "queries": []}}, [], {})
            return self.d / name
        a = read("pa")
        got = hf.compare(a, read("pb", ready=False))["differs"]["pages_not_read"]
        self.assertEqual([(x["page"], x["not_finished"]) for x in got], [("overview", ["b"])])
        self.assertTrue(hf.differs(hf.compare(a, read("pc", errors=["the page says undefined"]))))
        # The same errors on both sides are the page's own: its text is compared.
        self.assertFalse(hf.differs(hf.compare(read("pd", errors=["e"]), read("pe", errors=["e"])), strict=True))

    def test_a_page_line_that_looks_like_a_diff_header_is_a_change(self):
        rule = hf.Ruled(ruling=2, facts=(2,), target="t", why="x", pages=(r"quality",), lines=r"^Found \d+$")

        def pair(a_text: str, b_text: str) -> dict:
            out = []
            for name, text in (("ha", a_text), ("hb", b_text)):
                shutil.rmtree(self.d / name, ignore_errors=True)
                hf.Freeze(_Kept({}), "t", self.d / name, lambda s: None).write(
                    {"quality": {"text": text, "errors": [], "ready": True, "queries": []}}, [], {})
                out.append(self.d / name)
            return hf.compare(*out, (rule,))
        self.assertFalse(hf.differs(pair("Quality\nFound 3", "Quality\nFound 4"), strict=True))
        self.assertTrue(hf.differs(pair("Quality\n-- a note\nFound 3", "Quality\nFound 3")))
        self.assertTrue(hf.differs(pair("Quality\nFound 3", "Quality\n++ a note\nFound 3")))

    def test_a_page_ruling_by_line_allows_those_lines_and_no_other(self):
        sha = (hf.page_line_sha("quality", "-Found 3"), hf.page_line_sha("quality", "+Found 4"))
        rule = hf.Ruled(ruling=2, facts=(2,), target="t", why="x", pages=(r"quality",), line_sha=sha)

        def pair(n: int, b_text: str) -> dict:
            a, b = self.d / f"la{n}", self.d / f"lb{n}"
            for out, text in ((a, "Quality\nFound 3\nHeading"), (b, b_text)):
                hf.Freeze(_Kept({}), "t", out, lambda s: None).write(
                    {"quality": {"text": text, "errors": [], "ready": True, "queries": []}}, [], {})
            return hf.compare(a, b, (rule,))
        self.assertFalse(hf.differs(pair(1, "Quality\nFound 4\nHeading"), strict=True))
        self.assertTrue(hf.differs(pair(2, "Quality\nFound 4")))            # a heading gone too
        self.assertTrue(hf.differs(pair(3, "Quality\nFound 5\nHeading")))  # another line
        self.assertEqual(len(hf.RULING_2_LINES), len(set(hf.RULING_2_LINES)))

    def test_each_ruling_names_its_facts_a_record_and_what_it_may_change(self):
        self.assertTrue(hf.RULED)
        for r in hf.RULED:
            self.assertIn(r.ruling, (1, 2, 3, 7, 8, 9), r)
            self.assertTrue((r.facts or r.added or r.removed) and r.target and r.why and (r.queries or r.texts or r.pages), r)
            self.assertTrue(r.queries == () or r.columns or r.rows or r.added or r.removed, r)

    def test_another_order_alone_fails_only_a_strict_comparison(self):
        a = self.frozen("a", {"run: two -> v": [{"k": 1}, {"k": 2}]}, {"questions": "q1\nq2"})
        b = self.frozen("b", {"run: two -> v": [{"k": 2}, {"k": 1}]}, {"questions": "q2\nq1"})
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual((hf.main(["compare", str(a), str(b)]), hf.main(["compare", "--strict", str(a), str(b)])), (0, 1))


class _NoRows(_Kept):
    """Answers with no server: every query has no rows."""

    def post(self, path: str, body: bytes) -> dict:
        model = path.split("/models/", 1)[-1].rsplit("/query", 1)[0]
        asked = json.loads(body)
        return self.kept.setdefault((model, json.dumps(asked, sort_keys=True)), {
            "model": model, "asked": asked, "http": 200, "content_type": "application/json",
            "raw": json.dumps({"result": "[]"}).encode(), "seconds": 0.0, "n": len(self.kept)})


class PagesFrom(unittest.TestCase):
    def test_an_earlier_freeze_with_no_pages_reads_no_page_and_starts_no_browser(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        hf.Freeze(_Kept({}), "t", d / "before", lambda s: None).write({}, [], {})
        answers = _NoRows({})
        with mock.patch.object(hf, "read_app_pages", side_effect=AssertionError("a page was read")), \
                mock.patch.object(hf, "proxy", side_effect=AssertionError("a browser was started")):
            frozen = hf.freeze(answers, d / "after", "t", pages_from=d / "before", say=lambda s: None)
        self.assertEqual(frozen["pages"], [])

    def test_an_earlier_freeze_s_pages_are_read_by_name_and_no_other(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        hf.Freeze(_Kept({}), "t", d / "before", lambda s: None).write(
            {p: {"text": p, "errors": [], "ready": True, "queries": []} for p in ("(how it works)", "quality", "run/w1")},
            [], {})
        front = mock.MagicMock(server_address=("127.0.0.1", 1))
        with mock.patch.object(hf, "read_app_pages", return_value=({}, [])) as read, \
                mock.patch.object(hf, "proxy", return_value=front):
            hf.freeze(_NoRows({}), d / "after", "t", pages_from=d / "before", say=lambda s: None)
        (base, listed, _), kw = read.call_args
        self.assertEqual((sorted(listed), kw), (["", "quality", "run/w1"], {"every": False}))


class ServerStops(unittest.TestCase):
    def test_a_server_that_does_not_load_is_stopped(self):
        import subprocess
        import history_server
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        started = []
        real = subprocess.Popen

        def popen(cmd, **kw):
            started.append(real(["sleep", "60"], stdout=kw.get("stdout"), stderr=kw.get("stderr")))
            return started[-1]

        def refuse(self, seconds=0):
            raise AssertionError("A package did not load")
        with mock.patch.object(history_server, "build_package", lambda home: home), \
                mock.patch.object(history_server.subprocess, "Popen", popen), \
                mock.patch.object(history_server.Served, "wait", refuse), \
                mock.patch.dict("os.environ", {"HISTORY_PORTS": ""}):
            with self.assertRaisesRegex(AssertionError, "did not load"):
                history_server.Served(d / "server")
        self.assertIsNotNone(started[0].poll(), "the server was left running")


class Served(unittest.TestCase):
    """A fixture record both guides can follow (history_malloy_test.guides: a quality run with a kept change,
    and a latency run), served by a real Publisher and frozen twice."""

    @classmethod
    def setUpClass(cls):
        import history_server
        history_server.need_server(cls)
        import history_malloy_test
        cls.tmp = pathlib.Path(tempfile.mkdtemp())
        rows = cls.tmp / "rows"
        rows.mkdir()
        with contextlib.redirect_stdout(io.StringIO()):
            history_malloy_test.guides(rows)
        cls.server, name = history_server.served(rows)
        cls.server.use(name)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def answers(self) -> hf.Answers:
        return hf.Answers(f"http://127.0.0.1:{self.server.port}", "default", "history")

    def test_a_record_frozen_twice_gives_the_same_freeze(self):
        import history_malloy_test
        history_malloy_test.page_browser()   # skips with no browser to read pages with, unless one is required
        quiet = lambda s: None
        # The fixture's rows name their target and hold no row of the table that lists targets, so it is given.
        a = hf.freeze(self.answers(), self.tmp / "a", target="t", say=quiet)
        b = hf.freeze(self.answers(), self.tmp / "b", target="t", pages_from=self.tmp / "a", say=quiet)
        self.assertEqual(a["target"], "t")
        diff = hf.compare(self.tmp / "a", self.tmp / "b")
        self.assertFalse(hf.differs(diff), json.dumps(diff, indent=1)[:3000])
        self.assertEqual(a["pages_that_changed_between_two_reads"], [])
        # Every page finished loading and drew: the fixed pages, and a page for each thing the app names.
        c = a["counts"]
        self.assertEqual((c["pages_not_finished"], c["pages_with_errors"]), (0, 0), [p for p in a["pages"] if not p["ready"] or p["errors"]])
        pages = {p["page"]: p for p in a["pages"]}
        # (The fixture names no run: its rows hold no row of the table a run's name is read from.)
        for kind in ("measurement", "question", "candidate", "answer", "query"):
            self.assertTrue([p for p in pages if p.startswith(kind + "/")], (kind, sorted(pages)))
        self.assertGreater(c["pages"], 55)
        # A page's queries are saved, each once, under the entry of the app's table that writes it.
        by_file = {q["file"]: q for q in a["queries"]}
        overview = [by_file[f] for f in pages["overview"]["queries"]]
        self.assertIn("names", {k["q"] for q in overview for k in q["q"]})
        self.assertIn("qualityHistory", {k["q"] for q in overview for k in q["q"]})
        self.assertEqual(a["app_not_in_q"], [], "the app sent a query its table of queries does not hold")
        self.assertEqual(len(a["queries"]), len({(q["model"], q["text"]) for q in a["queries"]}))
        saved = json.loads((self.tmp / "a" / pages["overview"]["queries"][0]).read_text())
        self.assertEqual(hf.rows_sha(saved["rows"])[0], saved["sha"])
        # The scripts' and the documents' queries were run through the same model.
        readers = {r for q in a["queries"] for r in q["readers"]}
        for r in ("app", "pull_set.py", "R begin --resume --print-queries", "doc: eval-loop/workflows/build-history-app.md"):
            self.assertIn(r, readers)
        # What the server refused is a short list, kept with the reason, and the same both times.
        refused = sorted(q["text"] for q in a["queries"] if q["status"] != "ok")
        self.assertEqual(refused, sorted(q["text"] for q in b["queries"] if q["status"] != "ok"))
        self.assertFalse([q for q in a["queries"] if "app" in q["readers"] and q["status"] != "ok"], "the server refused a query the app sends")
        # Every view the app reads orders its rows fully: no two different rows tie on its order_by, so the order a
        # page shows is the model's, never the database's (latency run 3 held such a tie in options -> by_option).
        self.assertEqual(hf.order_ties(self.tmp / "a"), [], "a view the app reads leaves rows tied. Fix: end its "
                                                           "order_by with the columns that name a row")

    def test_the_compiled_definition_stays_within_its_budget(self):
        if not shutil.which("node") or not (hf.REPO / "node_modules" / "@malloydata" / "malloy").is_dir():
            self.skipTest("no node, or no node_modules: Malloy cannot compile the model here")
        got = hf.compiled_size(hf.laid_down(self.tmp / "package"))
        over = {k: (got[k], limit) for k, limit in COMPILED_BUDGET.items() if got[k] > limit}
        self.assertEqual(over, {}, "the compiled history model grew past a budget (measured, budget)")
        self.assertGreater(got["memory_bytes_less_folder"], 0)


if __name__ == "__main__":
    unittest.main()
