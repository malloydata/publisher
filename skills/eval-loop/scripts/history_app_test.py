"""The history app's lists against history_model.py's views.

Publisher cuts a query with no `limit:` at its default row cap and says so
only in a field the app's query helper does not read. So a list the app
reads whole (`all(source, view)` in app.js) must carry its own limit, and the
app says how many it lists of a count measure. Checked on the text of the
model: compiling Malloy needs a server.
"""
import os
import pathlib
import re
import shutil
import subprocess
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import history_model  # noqa: E402

APP = pathlib.Path(__file__).resolve().parent.parent / "templates" / "history-package" / "public" / "app.js"

# A view that lists rows and has no limit, with why its rows are few.
BOUNDED = {
    ("attention", "needs_person"): "one row for each kind of thing a person must look at",
    ("workflows", "work_by_kind"): "one row for each kind of work",
}


def model_text() -> str:
    """The model's text: history.malloy's template, and the static files it imports (their braces single)."""
    static = [(history_model.PACKAGE_TEMPLATE / n).read_text().replace("{", "{{").replace("}", "}}")
              for n in history_model.STATIC_MODELS]
    return "\n".join([history_model.MALLOY, *static])


def view_body(source: str, view: str) -> str | None:
    block = re.search(rf"^source: {source} is .*?(?=^source: |\Z)", model_text(), re.M | re.S)
    if not block:
        return None
    m = re.search(rf"^  view: {view} is \{{\{{(.*?)^  \}}\}}", block.group(0), re.M | re.S)
    return m.group(1) if m else None


class WholeLists(unittest.TestCase):
    def test_every_list_the_app_reads_whole_has_a_limit(self):
        calls = sorted(set(re.findall(r"\ball\('(\w+)', '(\w+)'\)", APP.read_text())))
        self.assertGreater(len(calls), 20)
        problems = []
        for source, view in calls:
            body = view_body(source, view)
            if body is None:
                problems.append(f"{source} -> {view}: no such view")
                continue
            lists = re.search(r"^    (group_by|select):", body, re.M)
            if lists and not re.search(r"^    limit: \d+", body, re.M) and (source, view) not in BOUNDED:
                problems.append(f"{source} -> {view}: lists rows with no limit")
        self.assertEqual(problems, [])

    def test_the_runs_and_candidates_lists_say_how_many_there_are(self):
        app = APP.read_text()
        # The counts come from measures, so a headline never counts a cut list.
        self.assertIn("all('workflows', 'run_total')", app)
        self.assertIn("all('candidates', 'status_counts')", app)
        self.assertIn("candidate_total is candidate_count", view_body("candidates", "status_counts"))
        self.assertIn("runs is workflow_count", view_body("workflows", "run_total"))


class AppText(unittest.TestCase):
    def test_a_missing_field_is_explained_without_naming_a_release(self):
        # A reader cannot map a release of another product to their own runs.
        for f in sorted(APP.parent.glob("*.js")):
            with self.subTest(file=f.name):
                self.assertNotIn("optimize-agents", f.read_text())


class NoWarehouseNamed(unittest.TestCase):
    def test_the_history_and_speed_options_packages_name_no_one_warehouse(self):
        # Their numbers come from the cost model, which prices any warehouse.
        templates = APP.parents[2]
        files = [templates / "history-package" / "cost.malloy.tmpl",
                 *sorted((templates / "history-package" / "public").glob("*.*")),
                 *sorted((templates / "speed-options-package").rglob("*.*"))]
        self.assertGreater(len(files), 4)
        for f in files:
            with self.subTest(file=f.name):
                self.assertNotIn("BigQuery", f.read_text())


class TheAppsWords(unittest.TestCase):
    def test_words_test_mjs_passes(self):
        """The app's own tests, which nothing else runs. No node: skipped here, a failure in CI."""
        node = shutil.which("node")
        if node is None:
            if os.environ.get("CI"):
                self.fail("no node on PATH, so the app's words are not tested. Fix: install Node.js 24.")
            self.skipTest("no node on PATH")
        r = subprocess.run([node, "--test", str(APP.with_name("words.test.mjs"))], capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, (r.stdout + r.stderr)[-6000:])
        self.assertRegex(r.stdout, r"(?m)^\S+ pass [1-9]\d\d", "node ran no tests")


if __name__ == "__main__":
    unittest.main()
