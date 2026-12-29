"""The two results apps' own scripts parse as ES modules: a page that fails to parse draws nothing, and only the page
tests (a server and a browser) would see it. A second `const` of one name in app.js did that once. Also the two rules
that keep a bad sign in sight on the results app's speed pages. Needs Node."""
import json
import pathlib
import shutil
import subprocess
import tempfile
import unittest

TEMPLATES = pathlib.Path(__file__).resolve().parent.parent / "templates"
APPS = {"history-package": ("app.js", "guide.js", "words.js"), "results-package": ("app.js", "lib.js")}


class AppParses(unittest.TestCase):
    def test_each_script_of_the_app_parses_as_a_module(self):
        node = shutil.which("node")
        if not node:
            self.skipTest("no node: the app's scripts are checked with `node --check`")
        with tempfile.TemporaryDirectory() as d:
            for package, name in ((p, n) for p, names in APPS.items() for n in names):
                copy = pathlib.Path(d) / (pathlib.Path(name).stem + ".mjs")
                shutil.copyfile(TEMPLATES / package / "public" / name, copy)   # the bytes as they are: node reads them, not this test
                r = subprocess.run([node, "--check", str(copy)], capture_output=True, text=True)
                self.assertEqual(r.returncode, 0, f"{package}/{name} does not parse as a module: {r.stderr.strip()[-600:]}")

    def test_a_name_declared_twice_is_caught(self):
        node = shutil.which("node")
        if not node:
            self.skipTest("no node")
        with tempfile.TemporaryDirectory() as d:
            bad = pathlib.Path(d) / "bad.mjs"
            bad.write_text("const A = 1\nconst A = 2\nexport { A }\n")
            self.assertNotEqual(subprocess.run([node, "--check", str(bad)], capture_output=True).returncode, 0)

    def lib(self, expression: str):
        """What an expression over the results app's lib.js gives."""
        node = shutil.which("node")
        if not node:
            self.skipTest("no node")
        with tempfile.TemporaryDirectory() as d:
            shutil.copyfile(TEMPLATES / "results-package" / "public" / "lib.js", pathlib.Path(d) / "lib.mjs")
            run = pathlib.Path(d) / "run.mjs"
            run.write_text(f"import * as lib from './lib.mjs'\nconsole.log(JSON.stringify({expression}))\n")
            r = subprocess.run([node, str(run)], capture_output=True, text=True)
            self.assertEqual(r.returncode, 0, r.stderr[-600:])
            return json.loads(r.stdout)

    def test_a_failed_query_is_listed_before_the_slowest(self):
        rows = [{"query_id": "slow", "ms": 990, "failed": 0}, {"query_id": "failed", "ms": 0, "failed": 3}, {"query_id": "quick", "ms": 5, "failed": 0}]
        self.assertEqual(self.lib(f"lib.worstFirst({json.dumps(rows)}, (q) => q.failed > 0, (q) => q.ms).map((q) => q.query_id)"), ["failed", "slow", "quick"])

    def test_a_query_whose_rows_were_not_compared_is_not_called_unchanged(self):
        cases = [("same", True, "same"), ("same", None, "unknown"), ("same", False, "changed"), ("faster", None, "changed"), ("noisy", True, "unknown")]
        rows = json.dumps([{"move": m, "same_rows": s} for m, s, _ in cases])
        self.assertEqual(self.lib(f"{rows}.map(lib.compares)"), [want for *_, want in cases])

    def test_a_query_on_one_line_is_laid_out_and_only_its_spaces_change(self):
        def out(*queries):
            return self.lib(f"{json.dumps(queries)}.map(lib.layOut)")
        one = "run: orders extend { join_one: c is customers on id = c.id } -> { where: a = 'x; y' and b > 1; group_by: c, d aggregate: n, m is sum(x) { where: y = 1 } limit: 5 }"
        self.assertEqual(out(one)[0], """run: orders extend {
  join_one: c is customers on id = c.id
} -> {
  where: a = 'x; y' and b > 1;
  group_by: c, d
  aggregate: n, m is sum(x) { where: y = 1 }
  limit: 5
}""")
        wide = "run: o -> { aggregate: first_long_name is count(pick a when b = 1, c), second_long_name is count() { where: y = 1 }, third is count(); order_by: third }"
        self.assertEqual(out(wide)[0], """run: o -> {
  aggregate:
    first_long_name is count(pick a when b = 1, c),
    second_long_name is count() { where: y = 1 },
    third is count();
  order_by: third
}""")
        self.assertEqual(out("run: o -> { nest: t is { group_by: q limit: 3 } aggregate: `where: r` }")[0],
                         "run: o -> {\n  nest: t is {\n    group_by: q\n    limit: 3\n  }\n  aggregate: `where: r`\n}")
        for same in ("run: o -> {\n group_by: a }", "run: o -> { group_by: a", "run: o -> { a } }", "run: o -> { where: a = 'x }", "run: o -> (a }", "run: o -> by_month", "", "not a query"):
            self.assertEqual(out(same), [same])
        comment = "run: o -> { group_by: a } // { where: b }"
        self.assertTrue(out(comment)[0].endswith("// { where: b }"))

    def test_an_edit_kept_on_search_and_again_on_answers_is_one_edit(self):
        def row(n, stage, version, result, run="r", base="start"):
            return {"run_id": run, "candidate_n": n, "stage": stage, "model_version": version, "base_model_version": base, "result": result}
        def once(*rows):
            return [tuple(x) for x in self.lib(f"lib.oncePerEdit({json.dumps(rows)}).map((c) => [c.candidate_n, c.result])")]
        self.assertEqual(once(row(1, "search", "a", "kept"), row(2, "search", "b", "dropped"), row(3, "answer", "a", "kept"), row(4, "answer", "c", "kept")),
                         [(2, "dropped"), (3, "kept"), (4, "kept")])
        # A question left to a person names the model it stands on, and is no test of it.
        self.assertEqual(once(row(5, "answer", "a", "waits", base="a"), row(3, "answer", "a", "kept"), row(1, "search", "a", "kept")), [(5, "waits"), (3, "kept")])
        # Two kept on search are tested on answers together, and dropped together. Another run's edit is its own.
        self.assertEqual(once(row(1, "search", "a", "kept"), row(2, "search", "b", "kept"), row(3, "answer", "b", "dropped"), row(1, "search", "b", "kept", "other")),
                         [(1, "dropped"), (3, "dropped"), (1, "kept")])


if __name__ == "__main__":
    unittest.main()
