"""read_pages.py: the command that reads history app pages as text, with no browser of the reader's own."""
import contextlib
import io
import json
import pathlib
import tempfile
import unittest

import read_pages

APP = "http://127.0.0.1:4866/environments/truth/packages/history/index.html?target=feederwatch"


def drew(pages: dict):
    """A stand-in for the browser: answers the pages it was asked for, and keeps what it was asked."""
    asked = {}

    def run(module, exe, base, names):
        asked.update(module=module, exe=exe, base=base, names=list(names))
        return {n: pages.get(n, {"text": f"text of {n}", "errors": []}) for n in names}
    return run, asked


class WhichPages(unittest.TestCase):
    def test_a_question_s_page_and_an_answer_s_are_refused(self):
        """They show a held-out question's text and the query of its right answer, and the agent that runs
        the loop never opens them. A person reads them in a browser."""
        for page in ("question/q7", "answer/r_d|q2|0"):
            why = read_pages.refusal(page)
            self.assertIn("held-out question", why, page)
            self.assertIn("Fix:", why, page)
        for page in ("run/w1", "candidate/w1_c2", "measurement/r_a", "quality", "quality-search", "candidates", ""):
            self.assertIsNone(read_pages.refusal(page), page)
        self.assertIn("expected a page of the app", read_pages.refusal("../secrets"))

    def test_the_address_keeps_the_target_and_drops_a_page_it_named(self):
        self.assertEqual(read_pages.base_of(APP + "#/quality"), APP + "&check=1")
        self.assertEqual(read_pages.base_of(APP + "&check=1"), APP + "&check=1")
        with self.assertRaises(read_pages.Refused) as e:
            read_pages.base_of("http://127.0.0.1:4866/")
        self.assertIn("index.html?target=<target>", e.exception.fix)


class TheCommand(unittest.TestCase):
    def main(self, argv, pages=None, browser=("pw.mjs", "chrome")):
        run, asked = drew(pages or {})
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = read_pages.main(argv, draw=run, find=lambda: browser)
        return code, out.getvalue(), err.getvalue(), asked

    def test_it_prints_each_page_s_text_under_its_name(self):
        code, out, _, asked = self.main(["--app", APP, "--page", "run/w1", "--page", "candidate/w1_c2"])
        self.assertEqual(code, 0)
        self.assertEqual(asked["names"], ["run/w1", "candidate/w1_c2"])
        self.assertEqual(asked["base"], APP + "&check=1")
        self.assertEqual(out, "==== run/w1\ntext of run/w1\n\n==== candidate/w1_c2\ntext of candidate/w1_c2\n\n")

    def test_a_held_out_question_the_app_names_is_not_named_here(self):
        """The app names one by its id, for a person. The agent that runs a loop reads this text."""
        page = {"candidate/w1_c2": {"text": "Broke\nHeld-out question q8\tpassed 3 of 3\nHow many orders? q2",
                                    "errors": [], "queries": [], "ready": True}}
        with tempfile.TemporaryDirectory() as t:
            argv = ["--app", APP, "--page", "candidate/w1_c2"]
            said = self.main(argv, pages=page)[1]
            self.main([*argv, "--out", t], pages=page)
            for text in (said, (pathlib.Path(t) / "candidate_w1_c2.txt").read_text()):
                self.assertIn("Held-out question\tpassed 3 of 3\nHow many orders? q2", text)
                self.assertNotIn("q8", text)

    def test_out_keeps_one_file_a_page(self):
        with tempfile.TemporaryDirectory() as t:
            code, out, _, _ = self.main(["--app", APP, "--page", "run/w1", "--page", "quality", "--out", t])
            self.assertEqual(code, 0)
            self.assertEqual(sorted(p.name for p in pathlib.Path(t).iterdir()), ["quality.txt", "run_w1.txt"])
            self.assertEqual((pathlib.Path(t) / "run_w1.txt").read_text(), "text of run/w1\n")
            self.assertIn(f"run/w1 -> {pathlib.Path(t) / 'run_w1.txt'}", out)

    def test_all_reads_every_page_that_needs_no_id(self):
        code, _, _, asked = self.main(["--app", APP, "--all", "--page", "run/w1"])
        self.assertEqual((code, asked["names"]), (0, [read_pages.EVERY_PAGE, "run/w1"]))

    def test_a_refused_page_stops_the_command_before_anything_is_drawn(self):
        code, out, err, asked = self.main(["--app", APP, "--page", "run/w1", "--page", "question/q7"])
        self.assertEqual((code, out, asked), (2, "", {}))
        self.assertTrue(err.startswith("Refused: question/q7"), err)

    def test_a_page_that_did_not_draw_is_said_and_the_exit_code_is_1(self):
        code, out, err, _ = self.main(["--app", APP, "--page", "run/w1"],
                                      {"run/w1": {"text": "", "errors": ["not read: Timeout 180000ms exceeded"]}})
        self.assertEqual(code, 1)
        self.assertIn("run/w1 did not draw: not read: Timeout 180000ms exceeded", err)
        self.assertEqual(out, "")

    def test_a_page_read_before_it_finished_loading_is_printed_and_said(self):
        code, out, err, _ = self.main(["--app", APP, "--page", "run/w1"],
                                      {"run/w1": {"text": "half a page", "errors": [], "queries": [], "ready": False}})
        self.assertEqual(code, 1)
        self.assertIn("half a page", out)
        self.assertIn("run/w1 had not finished loading when it was read", err)

    def test_a_page_with_a_part_that_failed_is_printed_and_the_exit_code_is_1(self):
        """The app draws a part whose query failed as "Could not load", says its own check failed, and is
        ready all the same. Read as a page that drew, the command exited 0 on it."""
        failed = "a part did not load: “Each run” Could not load: HTTP 400"
        code, out, err, _ = self.main(["--app", APP, "--page", "runs", "--page", "quality"],
                                      {"runs": {"text": "the rest of the page", "errors": [failed], "queries": [],
                                                "ready": True}})
        self.assertEqual(code, 1)
        self.assertIn(f"runs did not draw whole: {failed}", err)
        self.assertEqual(out, "==== runs\nthe rest of the page\n\n==== quality\ntext of quality\n\n")

    def test_the_browser_reads_the_app_s_own_check_and_each_part_that_failed(self):
        js = read_pages.READ_PAGES
        self.assertIn("document.body.dataset.check === 'fail'", js)
        self.assertIn("#main .state--error", js)
        self.assertIn("errors.push(...failed)", js)

    def test_no_browser_is_a_refusal_that_says_how_to_get_one(self):
        def none():
            raise read_pages.Refused("no headless browser in Playwright's cache", read_pages.BROWSER_FIX)
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = read_pages.main(["--app", APP, "--page", "run/w1"], draw=drew({})[0], find=none)
        self.assertEqual(code, 2)
        self.assertIn("Refused: no headless browser in Playwright's cache. Fix: bun install", err.getvalue())

    def test_no_page_named_is_a_usage_error(self):
        code, _, err, _ = self.main(["--app", APP])
        self.assertEqual(code, 2)
        self.assertIn("name a page", err)


class TheScriptTheBrowserRuns(unittest.TestCase):
    def test_it_is_the_one_the_page_tests_run(self):
        import history_malloy_test
        self.assertIs(history_malloy_test.READ_PAGES, read_pages.READ_PAGES)
        self.assertIn("JSON.parse(names)", read_pages.READ_PAGES)

    def test_the_browser_s_reply_is_read_as_json(self):
        def node(cmd, **kw):
            self.assertEqual(cmd[0], "node")
            self.assertEqual(json.loads(cmd[-1]), ["run/w1"])
            return type("P", (), {"returncode": 0, "stdout": json.dumps({"run/w1": {"text": "t", "errors": []}}),
                                  "stderr": ""})()
        self.assertEqual(read_pages.draw("pw.mjs", "chrome", APP + "&check=1", ["run/w1"], run=node),
                         {"run/w1": {"text": "t", "errors": []}})


if __name__ == "__main__":
    unittest.main()
