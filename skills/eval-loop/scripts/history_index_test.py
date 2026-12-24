"""index.malloy publishes exactly the sources something reads (history_model.PUBLISHED). Stdlib only.

Each reader is read as text for the sources it names: the app's queries, the resume's printed queries, the reads
of pull_set.py, and the queries and source names on the skills' pages. No server is needed; history_malloy_test.py
runs the app through index.malloy on a real one."""
from __future__ import annotations

import contextlib
import io
import json
import pathlib
import re
import shutil
import sys
import tempfile
import unittest

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import history_model  # noqa: E402
import pull_set  # noqa: E402
import record  # noqa: E402
import record_schema  # noqa: E402

SKILLS = HERE.parent.parent
APP = history_model.TEMPLATE / "app.js"
QUERYING = "eval-loop/reference/querying-the-record.md"  # the page of example queries and sources to start from
BOXES = "eval-loop/reference/boxes.md"                   # names the search loop's sources in a list


def declared() -> set[str]:
    """Every source the package's model files declare, published or not."""
    return set(re.findall(r"^source: (\w+) is", history_model.model_text("local"), re.M))


def app_reads() -> set[str]:
    text = APP.read_text()
    q = text[text.index("const Q = {"):]
    q = q[:q.index("\n}\n")]
    return set(re.findall(r"\b(?:all|one)\('(\w+)'", q)) | set(re.findall(r"run: (\w+) ->", q))


def resume_reads() -> set[str]:
    out = io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
        record.print_resume_queries("w1")
    return {re.match(r"run: (\w+) ->", json.loads(line)["query"])[1] for line in out.getvalue().splitlines()}


def pull_reads() -> set[str]:
    names = {s for s, _ in (*pull_set.SOURCES.values(), *pull_set.ROUTE_SOURCES.values())}
    asked = []
    pull_set.write_answers(lambda q: asked.append(q) or [], "t", "w1", pathlib.Path(tempfile.mkdtemp()))
    return names | {re.search(r"run: (\w+)", q)[1] for q in asked}


def page_reads() -> dict[str, set[str]]:
    """The sources each page under skills/ sends a reader to: `<source> -> <view>`, "the `<source>` source" and
    `stored_<table>` on any page, and each example query, table row and list entry on the two pages about this
    record. Only a name this model declares counts (another is a target's own), and never the record file's name
    for a stored table (`workload`): a page that says one means the table."""
    known = (declared() - set(history_model.record_sources("local").values())) | {
        record_schema.stored_source(t) for t in record_schema.SCHEMA}
    out = {}
    for page in sorted(SKILLS.glob("eval-*/**/*.md")):
        text, name = page.read_text(), str(page.relative_to(SKILLS))
        got = re.findall(r"\b(\w+) -> (?:\w|\{)", text) + re.findall(r"`(\w+)` source", text)
        got += re.findall(r"\bstored_\w+", text)
        if name == QUERYING:
            text = text[:text.index("## Writing a source of the model")]  # its examples there are not to be run
            asked = re.findall(r"^\s+run: (\w+)", text, re.M) + re.findall(r"join_one: \w+ is (\w+) on", text)
            out[name] = set(asked) | set(re.findall(r"^\| `(\w+)` \|", text, re.M))
            continue
        if name == BOXES:
            got += re.findall(r"`(\w+_\w+)`", text)
        if set(got) & known:
            out[name] = set(got) & known
    return out


class Index(unittest.TestCase):
    def test_every_source_a_reader_names_is_published(self):
        published = set(history_model.PUBLISHED)
        readers = {"public/app.js": app_reads(), "record.py --print-queries": resume_reads(),
                   "pull_set.py": pull_reads(), **page_reads()}
        for name, floor in (("public/app.js", 50), ("record.py --print-queries", 10), ("pull_set.py", 8),
                            (QUERYING, 10)):
            self.assertGreaterEqual(len(readers[name]), floor, f"{name}: its reads were not found")
        missing = {r: sorted(names - published) for r, names in readers.items() if names - published}
        self.assertEqual(missing, {}, "add each to history_model.PUBLISHED, or stop reading it")

    def test_nothing_is_published_that_no_reader_names(self):
        self.assertEqual(sorted(set(history_model.APP_SOURCES) - app_reads()), [])
        pages = set().union(*page_reads().values())
        self.assertEqual(sorted(set(history_model.PAGE_SOURCES) - pages), [])
        self.assertEqual(len(history_model.PUBLISHED), len(set(history_model.PUBLISHED)))

    def test_every_reader_queries_the_index(self):
        self.assertIn(f"const MODEL = '{record_schema.HISTORY_INDEX}'", APP.read_text())
        for page in SKILLS.glob("eval-*/**/*.md"):
            self.assertNotIn("models/history.malloy", page.read_text(), page)

    def test_both_record_forms_publish_the_same_names(self):
        local, hosted = history_model.index_text("local"), history_model.index_text("hosted")
        self.assertEqual(local, hosted)
        exported = re.search(r"^export \{([^}]*)\}", local, re.M)[1]
        self.assertEqual(tuple(re.findall(r"\w+", exported)), history_model.PUBLISHED)

    def test_a_source_no_file_declares_is_refused_by_name(self):
        from unittest import mock
        with mock.patch.object(history_model, "PUBLISHED", ("answers", "nowhere")), \
                self.assertRaisesRegex(ValueError, "'nowhere'"):
            history_model.index_text("local")

    def test_a_rebuild_over_an_old_folder_adds_the_index_and_keeps_its_truth_models_queryable(self):
        if not (shutil.which("duckdb") or shutil.which("uv")):
            self.skipTest("neither the DuckDB CLI nor uv: the empty local record is Parquet")
        pkg = pathlib.Path(tempfile.mkdtemp()) / "optimization"
        (pkg / "truth" / "t").mkdir(parents=True)
        (pkg / "truth" / "t" / "truth.malloy").write_text("source: a is duckdb.sql('select 1 as x')\n")
        (pkg / "publisher.json").write_text('{"name": "optimization", "version": "0.3.4", "description": "mine"}')
        (pkg / "index.malloy").write_text("// an older one\n")
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            history_model.main(["--record", "local", "--package", str(pkg)])
        self.assertEqual((pkg / "index.malloy").read_text(), history_model.index_text("local"))
        self.assertEqual(json.loads((pkg / "publisher.json").read_text()),
                         {"name": "optimization", "version": "0.3.5", "description": "mine", "queryableSources": "all"})
        self.assertTrue((pkg / "truth" / "t" / "truth.malloy").is_file())


if __name__ == "__main__":
    unittest.main()
