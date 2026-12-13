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


if __name__ == "__main__":
    unittest.main()
