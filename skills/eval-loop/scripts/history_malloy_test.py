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
import history_model_test  # noqa: E402
import history_server  # noqa: E402
import record  # noqa: E402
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


def package(rows: pathlib.Path, home: pathlib.Path, target: str = TARGET) -> pathlib.Path:
    """The history package over R's out folder, as history_model.py --csv builds it."""
    home.mkdir(parents=True)
    shutil.copytree(rows, home / "rows")
    (home / "publisher.json").write_text('{"name": "optimization", "version": "0.1.0", "description": "test"}')
    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        history_model.main(["--csv", str(home / "rows"), "--target", target, "--package", str(home), "--new-package"])
    return home


def fixture(name: str, *writers) -> pathlib.Path:
    """A record history_model_test's fixture writers make (target `t`), as a folder of R's CSVs."""
    d = TMP / f"rows-{name}"
    d.mkdir()
    with contextlib.redirect_stdout(io.StringIO()):
        for w in writers:
            w(d)
    return d


def voided_try(d: pathlib.Path) -> None:
    """three_checks, with try b of the kept change's check voided."""
    wf = "t_2612100000"
    history_model_test.three_checks(d)
    history_model_test.write(d, "measurement_void", [{"run_id": f"q-{wf}-2b", "workflow_run_id": wf, "by": "a person",
                                                      "at": "2026-12-10T05:00:00+00:00", "why": "ran on the wrong model"}])
    history_model_test.write(d, "check_run", [{"workflow_run_id": wf, "check_n": n, "side": sd, "position": 0,
                                               "run_id": f"q-{wf}-{n}{sd}"} for n in (1, 2, 3) for sd in "ab"])


TMP: pathlib.Path
SERVER: history_server.Served | None = None
WF = ""


def setUpModule():
    """One Publisher for every test here, serving: the search loop's record while its kept change waits for its
    answer check (`wait`) and after it (`done`), and history_model_test's fixtures (target `t`)."""
    global TMP, SERVER, WF
    history_server.need_server(unittest.TestCase)
    TMP = pathlib.Path(tempfile.mkdtemp())
    loop = _Loop()
    loop.setUp()
    try:
        WF = loop.make(TMP / "out-wait", TMP / "out-done")
    finally:
        loop.tearDown()
    packages = {"wait": package(TMP / "out-wait", TMP / "wait"), "done": package(TMP / "out-done", TMP / "done")}
    for name, writers in FIXTURES.items():
        packages[name] = package(fixture(name, *writers), TMP / name, "t")
    SERVER = history_server.Served(TMP / "server", packages)


def tearDownModule():
    if SERVER:
        SERVER.stop()
    shutil.rmtree(TMP, ignore_errors=True)


def a_flip(d: pathlib.Path) -> None:
    """One flip in the kept change's check: q3 right on try a, wrong on try b, classified."""
    wf = "t_2612100000"
    history_model_test.write(d, "flip", [{"workflow_run_id": wf, "check_n": 2, "run_a": f"q-{wf}-2a",
                                          "run_b": f"q-{wf}-2b", "qid": "q3", "split": "dev", "verdict_a": "match",
                                          "verdict_b": "no_match", "cause": "answerer_slip", "dimension": "population"}])


FIXTURES = {"three_checks": (history_model_test.three_checks, a_flip), "voided": (voided_try,)}


class Served(unittest.TestCase):
    def run_view(self, pkg: str, source: str, view: str, where: str = "", target: str = TARGET) -> list[dict]:
        more = f", {where}" if where else ""
        return SERVER.rows(pkg, f"run: {source} -> {view} + {{ where: target = '{target}'{more} }}")


class SearchFamily(Served):
    """search_checks, search_items and search_moves, as the app reads them."""

    @classmethod
    def setUpClass(cls):
        cls.wf = WF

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
        ids = {"workflow_run_id": self.wf, "candidate_id": f"{self.wf}_c2", "qid": "q0", "run_id": f"q-{self.wf}-2a"}
        for source, view, field in calls:
            where = f"{field} = '{ids[field]}'" if field else ""
            got = self.run_view("done", source, view, where)
            if source.startswith("search_"):
                self.assertTrue(got, f"{source} -> {view} by {field}")

    def test_the_questions_a_change_moved(self):
        moved = self.run_view("wait", "search_moves", "of_candidate", f"candidate_id = '{self.wf}_c2'")
        self.assertEqual({(r["qid"], r["moved"]) for r in moved if r["moved"] != "same"},
                         {("q0", "gained"), ("q1", "gained"), ("q2", "gained")})


class CheckFamily(Served):
    """checks, check_splits, quality_points and flips, as the app reads them."""

    def test_the_quality_number_pools_each_check_of_the_model_in_use(self):
        """A baseline's check and a kept change's check are points; a dropped change's check never is. Each
        point pools its two tries, with record.wilson's range."""
        got = self.run_view("three_checks", "quality_points", "trend", "split = 'all'", "t")
        self.assertEqual([(r["check_n"], r["passed"], r["scored"], r["questions"]) for r in got],
                         [(1, 3, 8, 4), (2, 7, 8, 4)])
        for r in got:
            low, high = record.wilson(r["passed"], r["scored"])
            self.assertAlmostEqual(r["low"], low, places=12)
            self.assertAlmostEqual(r["high"], high, places=12)
            self.assertEqual(r["rate"], r["passed"] / r["scored"])

    def test_a_check_with_a_voided_try_is_no_point(self):
        self.assertEqual([r["check_n"] for r in self.run_view("voided", "quality_points", "trend", "split = 'all'", "t")],
                         [1])

    def test_each_check_names_its_tries_runs_and_rates(self):
        wf = WF
        k = {r["check_n"]: r for r in self.run_view("done", "checks", "in_run", f"workflow_run_id = '{wf}'")}
        self.assertEqual((k[2]["run_a"], k[2]["run_b"], k[2]["verdict"], k[2]["selection"], k[2]["role"]),
                         (f"q-{wf}-2a-k", f"q-{wf}-2b-k", "VALID", "all", "candidate"))
        rates = {(r["check_n"], r["side"], r["split"]): (r["passed"], r["scored"])
                 for r in self.run_view("done", "check_splits", "in_run", f"workflow_run_id = '{wf}'")}
        self.assertEqual(rates[(2, "b", "all")], (k[2]["passed_b"], k[2]["compared"]))

    def test_a_flip_says_its_class_and_who_fixes_it(self):
        from boxes import diagnose_rules
        (f,) = self.run_view("three_checks", "flips", "by_question", "qid = 'q3'", "t")
        self.assertEqual((f["check_n"], f["verdict_a"], f["verdict_b"], f["cause"], f["dimension"], f["owner"]),
                         (2, "match", "no_match", "answerer_slip", "population", diagnose_rules.flip_owner("answerer_slip")))
        self.assertEqual([(r["cause"], r["flips"]) for r in self.run_view("three_checks", "flips", "by_class", "", "t")],
                         [("answerer_slip", 1)])


class Compiles(unittest.TestCase):
    """The whole history package compiles, in the server's check mode."""

    def test_the_package_compiles(self):
        tmp = TMP / "check"
        config = tmp / "publisher.config.json"
        (tmp / "root").mkdir(parents=True)
        config.write_text('{"frozenConfig": false, "environments": [{"name": "default", "connections": [], '
                          f'"packages": [{{"name": "optimization", "location": "{TMP / "done"}"}}]}}]}}')
        code, out = history_server.check(config, tmp / "root")
        self.assertEqual(code, 0, out[-3000:])
        self.assertIn("PUBLISHER_CHECK_OK", out)


def load_tests(loader, tests, pattern):
    """Only this module's own tests: not the record_test methods _Loop inherits."""
    suite = unittest.TestSuite()
    for case in (SearchFamily, CheckFamily, Compiles):
        suite.addTests(loader.loadTestsFromTestCase(case))
    return suite


if __name__ == "__main__":
    unittest.main()
