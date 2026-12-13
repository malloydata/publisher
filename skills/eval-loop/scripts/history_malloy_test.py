"""The history model checked through Malloy: a record the real writers made, the
package history_model.py builds over it, and the rows a real Publisher returns
for the views the app runs (history_server.py). No DuckDB command is needed.

The record is record_test.SearchFirstTest's search loop, run with its fake
servers: the base's search check, one change dropped at search, one kept that
reaches the bar, then the answer check of the kept change. It is copied twice:
while the kept change waits for its answer check, and after it.
"""
from __future__ import annotations

import contextlib
import io
import pathlib
import re
import shutil
import sys
import tempfile
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import history_model  # noqa: E402
import history_server  # noqa: E402
import record_test  # noqa: E402

TARGET = record_test.TARGET


class _Loop(record_test.SearchFirstTest):
    """The steps of record_test's search-first test, without its asserts, copying R's out folder twice. Named
    with a leading underscore and kept out of the module's tests (load_tests): it is a fixture, not a test."""

    def runTest(self):
        pass

    def make(self, wait: pathlib.Path, done: pathlib.Path) -> str:
        self.baseline()
        wf = self.state()["workflow"]
        self.R("measure", "--search")
        self.R("candidate", "--targets", "q3", "--title", "bad")
        self.served = "bad"
        self.R("measure", "--search")
        self.served = "base"
        self.R("candidate", "--targets", "q0,q1,q2", "--title", "good")
        self.served = "good"
        self.R("measure", "--search")
        shutil.copytree(self.out, wait)
        self.fake.accept_rules = {"score rises": {"ok": True, "detail": "net +3"}, "holdout held": {"ok": True}}
        self.fake.accept_score = {"rise": 0.3, "gained": ["q0", "q1", "q2"], "lost": [], "net": 3}
        for side in "ab":
            self.fake.run_meta[f"q-{wf}-2{side}-k"] = {"modelSha": "hash-good"}
        # The city's finding is still open: the answer check ends the search phase only with a reason.
        self.R("measure", "--why", "the city is in no table, so no search edit can find it")
        self.R("measure"), self.R("check"), self.R("decide")
        shutil.copytree(self.out, done)
        return wf


def package(rows: pathlib.Path, home: pathlib.Path) -> pathlib.Path:
    """The history package over R's out folder, as history_model.py --csv builds it."""
    home.mkdir(parents=True)
    shutil.copytree(rows, home / "rows")
    (home / "publisher.json").write_text('{"name": "optimization", "version": "0.1.0", "description": "test"}')
    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        history_model.main(["--csv", str(home / "rows"), "--target", TARGET, "--package", str(home), "--new-package"])
    return home


class SearchFamily(unittest.TestCase):
    """search_checks, search_items and search_moves, as the app reads them."""

    @classmethod
    def setUpClass(cls):
        history_server.need_server(cls)
        cls.tmp = pathlib.Path(tempfile.mkdtemp())
        loop = _Loop()
        loop.setUp()
        try:
            cls.wf = loop.make(cls.tmp / "out-wait", cls.tmp / "out-done")
        finally:
            loop.tearDown()
        cls.packages = {"wait": package(cls.tmp / "out-wait", cls.tmp / "wait"),
                        "done": package(cls.tmp / "out-done", cls.tmp / "done")}
        cls.server = history_server.Served(cls.tmp / "server", cls.packages)

    @classmethod
    def tearDownClass(cls):
        if getattr(cls, "server", None):
            cls.server.stop()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def run_view(self, pkg: str, source: str, view: str, where: str = "") -> list[dict]:
        more = f", {where}" if where else ""
        return self.server.rows(pkg, f"run: {source} -> {view} + {{ where: target = '{TARGET}'{more} }}")

    def test_each_check_says_where_its_change_stands(self):
        wf = self.wf
        got = {r["run_id"]: (r["state"], r["working_found"], r["working_items"], r["is_current"], r["bar_reached"])
               for r in self.run_view("wait", "search_checks", "over_time")}
        self.assertEqual(got, {f"s-{wf}-base1": ("base", 6, 10, False, False),
                               f"s-{wf}-c1": ("dropped", 0, 10, False, False),
                               f"s-{wf}-c2": ("waiting", 9, 10, True, True)})
        c2 = {r["run_id"]: r for r in self.run_view("wait", "search_checks", "over_time")}[f"s-{wf}-c2"]
        # The loop's standing as R measure --search stored it on the decision.
        self.assertEqual((c2["loop_base_found"], c2["loop_base_items"], c2["loop_lost"]), (6, 10, 0))
        self.assertEqual((c2["base_working_found"], c2["items_gained"], c2["result"]), (6, 3, "kept"))
        c1 = {r["run_id"]: r for r in self.run_view("wait", "search_checks", "over_time")}[f"s-{wf}-c1"]
        self.assertEqual((c1["result"], c1["answer_checked"]), ("dropped", False))
        self.assertTrue(c1["reason_code"])
        # After the answer check of the kept change, it reads as answer checked.
        done = {r["run_id"]: r["state"] for r in self.run_view("done", "search_checks", "over_time")}
        self.assertEqual(done[f"s-{wf}-c2"], "answer_checked")

    def test_the_run_counts_the_answer_checks_it_did_not_pay_for(self):
        self.assertEqual(self.run_view("wait", "search_checks", "by_run"), [
            {"workflow_run_id": self.wf, "changes_checked": 2, "dropped_free": 1, "waiting": 1, "checks": 3}])

    def test_each_question_at_the_newest_check_with_its_searches_and_causes(self):
        wf = self.wf
        rows = self.run_view("wait", "search_items", "current")
        self.assertEqual({r["run_id"] for r in rows}, {f"s-{wf}-c2"})
        self.assertEqual(len(rows), 10)
        q0 = next(r for r in rows if r["qid"] == "q0")
        self.assertEqual((q0["found"], q0["searches"], q0["searches_sent"]),
                         (True, "measure: total q0; dimension: region q0", 2))
        self.assertTrue(q0["first_hits"])
        # Missed first; a question not found carries the cause and owner Diagnose stored.
        self.assertFalse(rows[0]["found"])
        missed = [r for r in rows if not r["found"]]
        self.assertTrue(all(r["causes"] and r["owners"] for r in missed), missed)

    def test_every_query_the_app_runs_on_these_sources_runs(self):
        """Each all(...) and one(...) call in app.js on a source of the static files, as the app writes it:
        scoped by target, and by its field for one row."""
        static = "\n".join((history_model.PACKAGE_TEMPLATE / n).read_text() for n in history_model.STATIC_MODELS)
        ours = set(re.findall(r"^source: (\w+) is ", static, re.M))
        app = (history_model.TEMPLATE / "app.js").read_text()
        calls = [(s, v, None) for s, v in re.findall(r"\ball\('(\w+)', '(\w+)'\)", app) if s in ours]
        calls += [c for c in re.findall(r"\bone\('(\w+)', '(\w+)', '`?(\w+)`?'", app) if c[0] in ours]
        self.assertGreaterEqual(len(calls), 6)
        ids = {"workflow_run_id": self.wf, "candidate_id": f"{self.wf}_c2"}
        for source, view, field in calls:
            where = f"{field} = '{ids[field]}'" if field else ""
            self.assertTrue(self.run_view("wait", source, view, where), f"{source} -> {view} by {field}")

    def test_the_questions_a_change_moved(self):
        moved = self.run_view("wait", "search_moves", "of_candidate", f"candidate_id = '{self.wf}_c2'")
        self.assertEqual({(r["qid"], r["moved"]) for r in moved if r["moved"] != "same"},
                         {("q0", "gained"), ("q1", "gained"), ("q2", "gained")})


class Compiles(unittest.TestCase):
    """The whole history package compiles, in the server's check mode."""

    def test_the_package_compiles(self):
        history_server.need_server(self)
        tmp = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp, True)
        loop = _Loop()
        loop.setUp()
        try:
            loop.make(tmp / "out-wait", tmp / "out-done")
        finally:
            loop.tearDown()
        home = package(tmp / "out-done", tmp / "pkg")
        config = tmp / "publisher.config.json"
        config.write_text('{"frozenConfig": false, "environments": [{"name": "default", "connections": [], '
                          f'"packages": [{{"name": "optimization", "location": "{home}"}}]}}]}}')
        (tmp / "root").mkdir()
        code, out = history_server.check(config, tmp / "root")
        self.assertEqual(code, 0, out[-3000:])
        self.assertIn("PUBLISHER_CHECK_OK", out)


def load_tests(loader, tests, pattern):
    """Only this module's own tests: not the record_test methods _Loop inherits."""
    suite = unittest.TestSuite()
    for case in (SearchFamily, Compiles):
        suite.addTests(loader.loadTestsFromTestCase(case))
    return suite


if __name__ == "__main__":
    unittest.main()
