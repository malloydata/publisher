"""The history app's own scripts parse as ES modules: a page that fails to parse draws nothing, and only the page
tests (a server and a browser) would see it. A second `const` of one name in app.js did that once. Needs Node."""
import pathlib
import shutil
import subprocess
import tempfile
import unittest

PUBLIC = pathlib.Path(__file__).resolve().parent.parent / "templates" / "history-package" / "public"


class AppParses(unittest.TestCase):
    def test_each_script_of_the_app_parses_as_a_module(self):
        node = shutil.which("node")
        if not node:
            self.skipTest("no node: the app's scripts are checked with `node --check`")
        with tempfile.TemporaryDirectory() as d:
            for name in ("app.js", "guide.js", "words.js"):
                copy = pathlib.Path(d) / (pathlib.Path(name).stem + ".mjs")
                shutil.copyfile(PUBLIC / name, copy)   # the bytes as they are: node reads them, not this test
                r = subprocess.run([node, "--check", str(copy)], capture_output=True, text=True)
                self.assertEqual(r.returncode, 0, f"{name} does not parse as a module: {r.stderr.strip()[-600:]}")

    def test_a_name_declared_twice_is_caught(self):
        node = shutil.which("node")
        if not node:
            self.skipTest("no node")
        with tempfile.TemporaryDirectory() as d:
            bad = pathlib.Path(d) / "bad.mjs"
            bad.write_text("const A = 1\nconst A = 2\nexport { A }\n")
            self.assertNotEqual(subprocess.run([node, "--check", str(bad)], capture_output=True).returncode, 0)


if __name__ == "__main__":
    unittest.main()
