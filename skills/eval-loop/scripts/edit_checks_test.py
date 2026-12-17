"""edit_checks.py asks the model server what a curate edit needs, and judges nothing."""
import contextlib
import io
import json
import pathlib
import tempfile
import types
import unittest
from unittest import mock

import edit_checks


class Check(unittest.TestCase):
    def setUp(self):
        self.set = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(lambda: __import__("shutil").rmtree(self.set, True))
        server = types.SimpleNamespace(publisher="http://model", environment="e", package="p", model_path="m.malloy")
        self.errors, self.bad, self.asked = [], {}, []

        def compile_one(base, env, pkg, model, text, **kw):
            self.asked.append((model, text, kw.get("givens")))
            return (None, self.bad[text]) if text in self.bad else ("select 1", None)
        for h in (mock.patch.object(edit_checks, "SERVER", lambda set_dir, publisher=None: server),
                  mock.patch.object(edit_checks, "COMPILE_PACKAGE", lambda *a, **k: list(self.errors)),
                  mock.patch.object(edit_checks, "COMPILE", compile_one)):
            h.start()
            self.addCleanup(h.stop)

    def workload(self, *rows):
        (self.set / "workload.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))

    def test_each_workload_query_is_compiled_on_its_own_model_and_never_run(self):
        self.workload({"qid": "a", "query": "run: s -> v"},
                      {"qid": "b", "query": "run: t -> w", "modelPath": "other.malloy", "givens": {"y": 2025}})
        errors, wl = edit_checks.check(self.set)
        self.assertEqual((errors, wl["queries"], wl["failed"], wl["missing"]), ([], 2, [], None))
        self.assertEqual(self.asked, [("m.malloy", "run: s -> v", None), ("other.malloy", "run: t -> w", {"y": 2025})])

    def test_a_query_that_stopped_compiling_is_named_with_why(self):
        self.workload({"qid": "a", "query": "run: s -> v"}, {"qid": "b", "query": "run: s -> gone"})
        self.bad = {"run: s -> gone": "compile error: 'gone' is not defined"}
        self.errors = ["m.malloy:3: 'gone' is not defined"]
        errors, wl = edit_checks.check(self.set)
        self.assertEqual(errors, ["m.malloy:3: 'gone' is not defined"])
        self.assertEqual(wl["failed"], [{"qid": "b", "why": "compile error: 'gone' is not defined"}])

    def test_a_query_whose_model_file_is_no_longer_served_fails_whatever_it_compiles_to(self):
        # A curate edit added an index.malloy: the package serves that file only, and a query people sent
        # to m.malloy answers 404. The compile route is not held to the surface, so it would say "compiles".
        self.workload({"qid": "a", "query": "run: s -> v"}, {"qid": "b", "query": "run: s -> v",
                                                             "modelPath": "index.malloy"})
        with mock.patch.object(edit_checks, "MODEL_PATHS", lambda *a: ["index.malloy", "overview.malloy"]):
            _, wl = edit_checks.check(self.set)
        self.assertEqual(wl["failed"], [{"qid": "a", "why": "its model file m.malloy is no longer served (the "
                                         "package serves index.malloy, overview.malloy): a query sent there "
                                         "answers 404"}])
        self.assertEqual(self.asked, [("index.malloy", "run: s -> v", None)])
        # A list that cannot be read says nothing of the file: the query is compiled as before.
        self.asked.clear()

        def down(*a):
            raise OSError("connection refused")
        with mock.patch.object(edit_checks, "MODEL_PATHS", down):
            self.assertEqual(edit_checks.check(self.set)[1]["failed"], [])

    def test_no_workload_and_no_server_are_said_not_passed(self):
        errors, wl = edit_checks.check(self.set)
        self.assertEqual(errors, [])
        self.assertIn("keeps no workload.jsonl and none was named", wl["missing"])
        named = self.set / "elsewhere.jsonl"
        named.write_text(json.dumps({"query": "run: s -> v"}) + "\n")
        self.assertEqual(edit_checks.check(self.set, named)[1]["queries"], 1)

        def down(*a, **k):
            raise edit_checks.CannotAsk("connection refused")
        with mock.patch.object(edit_checks, "COMPILE_PACKAGE", down):
            errors, wl = edit_checks.check(self.set)
        self.assertIsNone(errors)
        self.assertIn("could not be asked to compile the package (connection refused)", wl["missing"])

    def test_the_command_exits_by_what_it_found(self):
        self.workload({"qid": "a", "query": "run: s -> v"})
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(edit_checks.main(["--set", str(self.set)]), 0)
            self.bad = {"run: s -> v": "compile error"}
            self.assertEqual(edit_checks.main(["--set", str(self.set)]), 1)
        self.assertIn("1 of 1 workload queries compile on the edit", out.getvalue())
        self.assertIn("a: compile error", out.getvalue())

    def test_a_package_compile_reads_the_errors_of_the_reply(self):
        # The shape the compile route answers with: the place is under `at`.
        reply = {"status": "error", "problems": [
            {"severity": "error", "message": "'x' is not defined", "model": "m.malloy",
             "at": {"url": "m.malloy", "range": {"start": {"line": 4, "character": 2}}}},
            {"severity": "warning", "message": "unused"}]}

        class Resp(io.BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False
        sent = {}

        def urlopen(req, timeout=0):
            sent["url"], sent["body"] = req.full_url, json.loads(req.data)
            return Resp(json.dumps(reply).encode())
        with mock.patch.object(edit_checks.urllib.request, "urlopen", urlopen):
            got = edit_checks.package_problems("http://model", "e", "p", "m.malloy")
        self.assertEqual(got, ["m.malloy:4: 'x' is not defined"])
        self.assertEqual(sent["body"], {"scope": "package"})
        self.assertTrue(sent["url"].endswith("/api/v0/environments/e/packages/p/models/m.malloy/compile"))


class Surface(unittest.TestCase):
    """What curation can break that a compile does not show: a report's tiles and a data app's model files."""

    def setUp(self):
        self.repo = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(lambda: __import__("shutil").rmtree(self.repo, True))
        self.server = types.SimpleNamespace(publisher="http://model", environment="e", package="p",
                                            model_path="m.malloy", repo=self.repo)
        self.ran, self.bad = [], {}
        self.served = {"m.malloy": {"sources": [{"name": "s"}]}}

        def get(base, path, timeout=30):
            tail = path.split("/packages/p", 1)[1]
            if tail == "/reports":
                return [{"path": "overview.malloy"}, {"path": "story.malloy"}]
            if tail == "/reports/overview.malloy":
                return {"tiles": [{"kind": "query", "query": "tiles -> kpis", "label": "Key figures"},
                                  {"kind": "text", "name": "intro", "markdown": "hello"}]}
            if tail == "/reports/story.malloy":
                return {"tiles": [], "query": "by_month"}
            if tail[len("/models/"):] in self.served:
                return self.served[tail[len("/models/"):]]
            raise OSError("HTTP Error 404: Not Found")

        def run(base, env, pkg, model, text):
            self.ran.append((model, text))
            return [], self.bad.get(text)
        for h in (mock.patch.object(edit_checks, "GET", get), mock.patch.object(edit_checks, "RUN", run)):
            h.start()
            self.addCleanup(h.stop)

    def test_each_query_tile_is_run_on_its_report_s_own_path(self):
        got = edit_checks.reports_load(self.server)
        self.assertEqual(got, {"reports": 2, "tiles": 2, "failed": [], "missing": None})
        # A tile's query is an expression; a report's single query is a name. A text tile has nothing to run.
        self.assertEqual(self.ran, [("overview.malloy", "run: tiles -> kpis"), ("story.malloy", "run: by_month")])
        self.bad = {"run: tiles -> kpis": "HTTP 404: No published source named 'tiles'"}
        self.assertEqual(edit_checks.reports_load(self.server)["failed"], [
            {"report": "overview.malloy", "tile": "Key figures", "why": "HTTP 404: No published source named 'tiles'"}])

    def test_the_model_files_a_data_app_names_are_read_from_its_own_files(self):
        self.assertEqual(edit_checks.app_models(self.repo), ([], ""))          # no public/: no data app
        self.assertIn("not at hand", edit_checks.app_models(None)[1])
        (self.repo / "m.malloy").write_text("source: s is t\n")
        (self.repo / "other.malloy").write_text("source: o is t\n")
        app = self.repo / "public" / "app"
        app.mkdir(parents=True)
        # A name in a comment is not a query, a name that is no file of the package is not a model, and a
        # vendored library is not the app's.
        (app / "app.js").write_text('// see ../../other.malloy\nconst MODEL = "m.malloy";\nconst x = "gone.malloy";\n'
                                    'const url = "http://host/x"; /* "other.malloy" */\n')
        (self.repo / "public" / "vendor").mkdir()
        (self.repo / "public" / "vendor" / "lib.js").write_text('const y = "other.malloy";\n')
        self.assertEqual(edit_checks.app_models(self.repo), (["m.malloy"], ""))
        self.assertEqual(edit_checks.apps_query(self.server), {"models": ["m.malloy"], "failed": [], "missing": None})
        # Curated away: the server no longer serves the file, or serves it with nothing to query.
        self.served = {}
        self.assertEqual(edit_checks.apps_query(self.server)["failed"], [
            {"model": "m.malloy", "why": "the server does not serve it (HTTP Error 404: Not Found)"}])
        self.served = {"m.malloy": {"sources": [], "queries": []}}
        self.assertEqual(edit_checks.apps_query(self.server)["failed"], [
            {"model": "m.malloy", "why": "it publishes no source and no query now"}])

    def test_an_app_that_names_no_model_file_cannot_be_checked_and_says_so(self):
        (self.repo / "public").mkdir()
        (self.repo / "public" / "index.html").write_text("<script>Publisher.query(window.MODEL, q)</script>")
        named, why = edit_checks.app_models(self.repo)
        self.assertIsNone(named)
        self.assertEqual(why, "the data app under public/ (1 file(s)) quotes no model file of the package, so the "
                              "script cannot tell which model files it queries")
        self.assertEqual(edit_checks.apps_query(self.server)["missing"], why)


if __name__ == "__main__":
    unittest.main()
