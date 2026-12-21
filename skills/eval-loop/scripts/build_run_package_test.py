#!/usr/bin/env python3
"""The run package's Malloy source and its CSVs have to agree.

A `public:` naming a column write_csv does not write is a compile error that
takes the whole package down, so that direction is checked exhaustively. The
reverse is NOT an error: `include { public: ... }` is an allowlist, and leaving a
column undeclared is how the package hides one on purpose.

What is checked instead is the specific drift that happened: `retrievalMode`,
`targetVersion`, `modelGitSha` and `reExecution` were written to run.json,
summarised by flip_table's console, and then dropped here -- so two arms could
sit side by side in the data app with nothing saying they had measured different
models. Recorded at one end of the pipeline, invisible at the other.

Checked against the REAL headers, by building a package from a synthetic run
rather than by re-parsing build_run_package's column lists.
"""
from __future__ import annotations

import csv
import json
import pathlib
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

HERE = pathlib.Path(__file__).resolve().parent
SCRIPT = HERE / "build_run_package.py"
sys.path.insert(0, str(HERE))
import build_run_package  # noqa: E402
MALLOY = (HERE.parent / "templates" / "eval-run-package" / "eval_run.malloy.tmpl")

# `source: <name> is duckdb.table('data/<file>.csv')` then an `include { ... }`
# block of `public: <column>` lines, up to the closing brace.
SOURCE = re.compile(
    r"source:\s+(\w+)\s+is\s+duckdb\.table\('data/([\w.]+)\.csv'\)\s*"
    r"include\s*\{(.*?)\n\}", re.S)
PUBLIC = re.compile(r"^\s*public:\s+(\w+)\s*$", re.M)

RUN_JSON = {
    "runId": "r1", "label": "aa-1", "target": "platform",
    "answererModel": "sonnet", "effort": "medium",
    "started": "2026-09-07T00:00:00Z", "judgeVersion": "3",
    "datasetVersion": "1.0", "retrievalMode": "semantic",
    "targetVersion": "0.0.58", "modelGitSha": "abc123", "modelRepo": "/repo",
    "reExecution": {"attempted": 4, "ok": 3, "failed": 1, "noQuery": 0},
}
EVENTS = [
    {"kind": "attempt", "qid": "q1", "sample": 1, "phase": "baseline",
     "submitted": True, "final_query": "run: x -> y", "answer_text": "42",
     "final_givens": {"region": "West"}, "contaminated": False},
    {"kind": "score", "qid": "q1", "sample": 1, "phase": "baseline",
     "verdict": "match", "outcome": "pass"},
]


class TryColumns(unittest.TestCase):
    """Each try's outcome and a wrong answer's tag reach the package with the
    words a reader sees, by Score's rule and lists: the page types none, and
    near match is gone from the model, the report and the page."""

    SET = pathlib.Path("/nonexistent-set")

    def cols(self, score, golden=None):
        return build_run_package.try_columns(score, {"golden": golden or {"authority": "data"}}, self.SET)

    def test_a_wrong_answer_carries_the_judges_tag_in_words(self):
        got = self.cols({"verdict": "no_match", "wrong_tag": "another_population"})
        self.assertEqual(got, {"try_outcome": "wrong", "try_outcome_words": "Wrong",
                               "wrong_tag": "another_population", "wrong_tag_words": "Another population"})

    def test_a_right_answer_has_no_tag(self):
        got = self.cols({"verdict": "match", "wrong_tag": "another_population"})
        self.assertEqual((got["try_outcome"], got["try_outcome_words"], got["wrong_tag"]), ("right", "Right", None))

    def test_a_forbidden_field_is_wrong_whatever_the_judge_said(self):
        got = self.cols({"verdict": "no_match", "judge_verdict": "match", "must_not_use_hits": ["net_revenue"]})
        self.assertEqual((got["try_outcome"], got["wrong_tag"]), ("wrong", "another_definition"))

    def test_an_unclear_question_handled_as_the_set_asks_is_named(self):
        got = self.cols({"verdict": "match", "policy": "followed"}, {"authority": "nobody"})
        self.assertEqual(got["try_outcome"], "followed_policy")
        self.assertEqual(got["try_outcome_words"], "Handled an unclear question as the set asks")

    def test_a_try_left_for_a_person_has_no_outcome(self):
        got = self.cols({"verdict": "needs_human"})
        self.assertEqual(set(got.values()), {None})

    def test_near_match_is_gone_from_the_template(self):
        tmpl = MALLOY.parent
        for name in ("eval_run.malloy.tmpl", "run_report.malloy.tmpl", "public/app.js", "public/index.html"):
            with self.subTest(file=name):
                text = (tmpl / name).read_text()
                self.assertNotIn("near_match", text)
                self.assertNotIn("near match", text.lower())
        self.assertNotIn("partly", (tmpl / "public" / "app.js").read_text())


class SourcesMatchTheCsvs(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = pathlib.Path(tempfile.mkdtemp())
        run, sset, out = cls.tmp / "run1", cls.tmp / "set", cls.tmp / "pkg"
        run.mkdir()
        sset.mkdir()
        (run / "run.json").write_text(json.dumps(RUN_JSON))
        (run / "events.jsonl").write_text(
            "\n".join(json.dumps(e) for e in EVENTS) + "\n")
        (sset / "set.json").write_text(
            json.dumps({"datasetVersion": "1.0", "package": "ecommerce"}))
        (sset / "cases.jsonl").write_text(
            json.dumps({"qid": "q1", "question": "how many?"}) + "\n")
        p = subprocess.run(
            [sys.executable, str(SCRIPT), "--run", str(run),
             "--set", str(sset), "--out", str(out), "--without-diagnosis"],
            capture_output=True, text=True, timeout=300)
        assert p.returncode == 0, p.stderr
        cls.data = out / "data"
        cls.out = out

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def headers(self, stem: str) -> list[str]:
        return self.rows(stem)[0]

    def rows(self, stem: str, data: pathlib.Path | None = None) -> list[list]:
        with ((data or self.data) / f"{stem}.csv").open() as fh:
            return list(csv.reader(fh))

    def sources(self):
        found = SOURCE.findall(MALLOY.read_text())
        self.assertTrue(found, "no duckdb.table sources parsed from the model")
        return found

    def test_the_package_carries_a_malloy_report_and_no_notebook(self):
        report = self.out / "run_report.malloy"
        self.assertTrue(report.exists())
        self.assertIn("##| artifact", report.read_text())
        self.assertEqual(list(self.out.rglob("*.malloynb")), [])

    def test_every_declared_column_is_actually_written(self):
        for name, stem, block in self.sources():
            if not (self.data / f"{stem}.csv").exists():
                continue
            written = set(self.headers(stem))
            for col in PUBLIC.findall(block):
                self.assertIn(col, written,
                              f"{name} declares public: {col}, but "
                              f"{stem}.csv has no such column")

    # There is deliberately no "every written column is declared" test. Malloy's
    # `include { public: ... }` is an ALLOWLIST, so a column written and left
    # undeclared is how the package hides one on purpose -- `clusters.evidence`
    # and the duplicate `scores.contaminated` are both hidden that way. The
    # named-pin test below is the real guard: it pins the fields whose absence
    # was the defect, without asserting an invariant the mechanism contradicts.

    def test_the_run_level_pins_are_declared_and_not_merely_written(self):
        # The defect this closes: these reached run.json and flip_table's
        # console and stopped there, so the data app could show two arms with
        # nothing saying they had measured different models or retrievers.
        block = next(b for n, _, b in self.sources() if n == "runs")
        declared = set(PUBLIC.findall(block))
        for col in ("retrieval_mode", "target_version", "model_git_sha",
                    "model_repo", "reexec_attempted", "reexec_ok",
                    "reexec_failed", "reexec_no_query"):
            self.assertIn(col, declared,
                          f"runs.csv carries {col} and the source does not "
                          f"expose it, so no view can read it")

    def test_the_run_level_pins_carry_real_values(self):
        # Declared and written is not enough: the values have to survive the
        # copy out of run.json.
        head, first = self.rows("runs")[:2]
        row = dict(zip(head, first))
        self.assertEqual(row["retrieval_mode"], "semantic")
        self.assertEqual(row["target_version"], "0.0.58")
        self.assertEqual(row["model_git_sha"], "abc123")
        self.assertEqual(row["reexec_attempted"], "4")
        self.assertEqual(row["reexec_failed"], "1")

    def test_the_final_givens_are_shown_with_the_final_query(self):
        head, first = self.rows("attempts")[:2]
        row = dict(zip(head, first))
        self.assertEqual(row["final_query"], "run: x -> y")
        self.assertEqual(row["final_givens"], '{"region":"West"}')

    def test_a_run_without_the_new_fields_writes_them_empty_not_missing(self):
        # Older runs predate every one of them. The column must still exist, so
        # the model compiles, and read as null rather than as a value.
        tmp = pathlib.Path(tempfile.mkdtemp())
        try:
            run, sset, out = tmp / "run1", tmp / "set", tmp / "pkg"
            run.mkdir()
            sset.mkdir()
            (run / "run.json").write_text(json.dumps(
                {"runId": "old", "label": "old", "judgeVersion": "3"}))
            (run / "events.jsonl").write_text(
                "\n".join(json.dumps(e) for e in EVENTS) + "\n")
            (sset / "set.json").write_text(json.dumps({"package": "x"}))
            (sset / "cases.jsonl").write_text(
                json.dumps({"qid": "q1", "question": "q?"}) + "\n")
            p = subprocess.run(
                [sys.executable, str(SCRIPT), "--run", str(run),
                 "--set", str(sset), "--out", str(out),
                 "--without-diagnosis"],
                capture_output=True, text=True, timeout=300)
            self.assertEqual(p.returncode, 0, p.stderr)
            head, first = self.rows("runs", out / "data")[:2]
            row = dict(zip(head, first))
            for col in ("retrieval_mode", "target_version", "model_git_sha",
                        "reexec_attempted"):
                self.assertIn(col, row)
                self.assertEqual(row[col], "")
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


class WholeRunQueries(unittest.TestCase):
    """The app reads a few queries whole, one row per case (or per case, arm
    and entity). With no `limit:` Publisher cuts one at its default 1000 rows
    and the app shows a short run as if it were whole. Checked on the text:
    compiling Malloy needs a server."""

    # Named queries the app reads whole whose rows are one per arm or per cluster.
    FEW = {"run_summary", "run_effort", "run_retrieval", "backlog"}

    def test_every_query_the_app_reads_whole_has_a_limit(self):
        model = MALLOY.read_text()
        app = (MALLOY.parent / "public" / "app.js").read_text()
        main = app[app.index("async function main()"):]
        problems = []
        for text in re.findall(r"query\('(run: [^']+)'\)", main):
            name = re.match(r"run: (\w+)", text).group(1)
            if "->" in text:
                if "limit:" not in text:
                    problems.append(text)
                continue
            if name in self.FEW:
                continue
            body = re.search(rf"^query: {name} is .*?^\}}", model, re.M | re.S).group(0)
            if not re.search(r"^  limit: \d+", body, re.M):
                problems.append(name)
        self.assertEqual(problems, [])


class RowsGoldenInAFile(unittest.TestCase):
    """A rows golden kept in a CSV showed as unanswerable in the cases table."""

    def test_the_cases_table_shows_the_rows_from_the_file(self):
        tmp = pathlib.Path(tempfile.mkdtemp())
        try:
            run, sset, out = tmp / "run1", tmp / "set", tmp / "pkg"
            run.mkdir()
            (sset / "gold").mkdir(parents=True)
            (sset / "gold" / "q1.csv").write_text("region,total\nWest,12\n")
            (run / "run.json").write_text(json.dumps(RUN_JSON))
            (run / "events.jsonl").write_text(
                "\n".join(json.dumps(e) for e in EVENTS) + "\n")
            (sset / "set.json").write_text(json.dumps({"package": "x"}))
            (sset / "cases.jsonl").write_text(json.dumps(
                {"qid": "q1", "question": "q?",
                 "golden": {"kind": "rows", "path": "gold/q1.csv"}}) + "\n")
            p = subprocess.run(
                [sys.executable, str(SCRIPT), "--run", str(run),
                 "--set", str(sset), "--out", str(out), "--without-diagnosis"],
                capture_output=True, text=True, timeout=300)
            self.assertEqual(p.returncode, 0, p.stderr)
            with (out / "data" / "cases.csv").open() as fh:
                row = next(csv.DictReader(fh))
            self.assertNotIn("unanswerable", row["golden_display"])
            self.assertIn("1 rows", row["golden_display"])
            self.assertIn("West", row["golden_value"])
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


class RefusalsAndServing(unittest.TestCase):
    """The two ways a built report silently came out wrong, and its two URLs."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.run, self.sset = self.tmp / "run1", self.tmp / "set"
        self.run.mkdir()
        self.sset.mkdir()
        (self.run / "run.json").write_text(json.dumps(RUN_JSON))
        (self.run / "events.jsonl").write_text(
            "\n".join(json.dumps(e) for e in EVENTS) + "\n")
        (self.sset / "set.json").write_text(json.dumps({"name": "s"}))
        (self.sset / "cases.jsonl").write_text(
            json.dumps({"qid": "q1", "question": "q?"}) + "\n")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def build(self, *extra):
        return subprocess.run(
            [sys.executable, str(SCRIPT), "--run", str(self.run),
             "--set", str(self.sset), *extra],
            capture_output=True, text=True, timeout=300)

    def test_a_run_without_a_diagnosis_is_refused(self):
        p = self.build("--out", str(self.tmp / "pkg"))
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("no clusters.jsonl", p.stderr)
        self.assertIn("--without-diagnosis", p.stderr)
        self.assertFalse((self.tmp / "pkg").exists())

    def test_a_run_with_no_answer_attempt_is_refused_not_built_empty(self):
        """A retrieval-only run (searches, no answer) built a report of zero calls and zero entities that said it
        succeeded."""
        (self.run / "events.jsonl").write_text("\n".join(json.dumps(e) for e in EVENTS if e.get("kind") != "attempt")
                                               + "\n")
        p = self.build("--out", str(self.tmp / "pkg"), "--without-diagnosis")
        self.assertNotEqual(p.returncode, 0)
        self.assertIn(f"no answer attempt in {self.run}", p.stderr)
        self.assertFalse((self.tmp / "pkg").exists())

    def test_an_out_inside_a_malloy_package_is_refused(self):
        (self.tmp / "model").mkdir()
        (self.tmp / "model" / "publisher.json").write_text("{}")
        p = self.build("--out", str(self.tmp / "model" / "evals" / "pkg"),
                       "--without-diagnosis")
        self.assertNotEqual(p.returncode, 0)
        self.assertIn(f"inside the Malloy package {self.tmp.resolve() / 'model'}",
                      p.stderr)

    def test_both_urls_are_printed_and_written_on_the_truth_server(self):
        (self.run / "clusters.jsonl").write_text("")
        (self.sset / "eval.toml").write_text("[truth]\nport = 4881\n")
        out = self.tmp / "pkg"
        p = self.build("--out", str(out), "--no-register")
        self.assertEqual(p.returncode, 0, p.stderr)
        want = ["# data app:    http://localhost:4881/environments/truth/packages/pkg/",
                "# report:      http://localhost:4881/truth/pkg/run_report"]
        for line in want:
            self.assertIn(line, p.stdout)
            self.assertIn(line, (out / "README.md").read_text())

    def test_with_no_truth_section_it_registers_nowhere(self):
        # Not a guessed truth port, and not the model server: the package
        # holds the golden, and the model server is the answerer's.
        (self.run / "clusters.jsonl").write_text("")
        (self.sset / "eval.toml").write_text("[model]\nport = 4000\n")
        p = self.build("--out", str(self.tmp / "pkg"))
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertIn("# not registered: ", p.stdout)
        self.assertIn("--on-model-server", p.stdout)
        self.assertNotIn("curl", p.stdout)
        self.assertNotIn("4881", p.stdout)

    def test_on_model_server_prints_the_delete_that_must_follow(self):
        (self.run / "clusters.jsonl").write_text("")
        (self.run / "run.json").write_text(json.dumps(
            {"publisher": "http://localhost:4000", "environment": "examples"}))
        (self.sset / "eval.toml").write_text("[model]\nport = 4000\n")
        p = self.build("--out", str(self.tmp / "pkg"), "--on-model-server")
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertIn("# this is the MODEL server: the package holds the golden",
                      p.stdout)
        self.assertIn("curl -sS -X POST http://localhost:4000/api/v0/environments/"
                      "examples/packages", p.stdout)
        self.assertIn("curl -sS -X DELETE http://localhost:4000/api/v0/"
                      "environments/examples/packages/pkg", p.stdout)

    def test_the_registration_body_survives_a_quote_in_the_path(self):
        cfg = mock.Mock()
        cfg.truth_publisher.return_value = "http://localhost:4881"
        cfg.get.return_value = "truth"
        run = self.tmp / "r"
        run.mkdir()
        (run / "run.json").write_text("{}")
        out = self.tmp / "o'brien" / "pkg"
        lines = build_run_package.serving_lines(cfg, [run], out)
        body = shlex.split(lines[1].strip())[-1]
        self.assertEqual(json.loads(body)["location"], str(out.resolve()))


class AVersionPerBuild(unittest.TestCase):
    """A rebuilt report publishes as a new version, which becomes `latest`."""

    def test_each_build_declares_a_higher_version(self):
        tmp = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp, True)
        manifest = tmp / "publisher.json"
        manifest.write_text(json.dumps({"name": "eval-run", "version": "1.0.0"}))
        build_run_package.stamp_version(manifest)
        first = json.loads(manifest.read_text())
        build_run_package.stamp_version(manifest)
        second = json.loads(manifest.read_text())
        self.assertEqual(first["name"], "eval-run")
        major_minor = [v["version"].rsplit(".", 1)[0] for v in (first, second)]
        self.assertEqual(major_minor, ["1.0", "1.0"])
        patches = [int(v["version"].rsplit(".", 1)[1]) for v in (first, second)]
        self.assertGreater(patches[1], patches[0])


class Register(unittest.TestCase):
    """`package` registers the report on the truth server itself."""

    def serve(self, status):
        import http.server
        import threading
        seen = []

        class H(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                n = int(self.headers["content-length"])
                seen.append((self.path, json.loads(self.rfile.read(n))))
                self.send_response(status)
                self.end_headers()
                self.wfile.write(b"{}")

            def log_message(self, *a):
                pass

        srv = http.server.HTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.addCleanup(srv.shutdown)
        return f"http://127.0.0.1:{srv.server_port}", seen

    def test_it_posts_the_built_package(self):
        base, seen = self.serve(200)
        out = pathlib.Path(tempfile.mkdtemp()) / "eval-r1"
        self.assertIsNone(build_run_package.register(base, "truth", out))
        self.assertEqual(seen, [("/api/v0/environments/truth/packages",
                                 {"name": "eval-r1",
                                  "location": str(out.resolve())})])

    def test_a_refusal_is_returned_with_its_status(self):
        base, _ = self.serve(500)
        got = build_run_package.register(base, "truth", pathlib.Path("/x/eval-r1"))
        self.assertTrue(got.startswith("HTTP 500"), got)

    def test_no_server_is_returned_not_raised(self):
        got = build_run_package.register("http://127.0.0.1:9", "truth",
                                         pathlib.Path("/x/eval-r1"))
        self.assertIsNotNone(got)


class YesNoColumnsCompareAsStrings(unittest.TestCase):
    """A yes/no column is cast before it is compared to 'true' or 'false'.

    DuckDB reads a populated true/false CSV column as BOOLEAN and an empty one
    as VARCHAR. Since Malloy 0.0.442 an uncast `submitted = 'true'` fails on
    the BOOLEAN one with "Cannot compare a boolean to a string", which stopped
    the run package registering (HTTP 424). `::string = 'true'` works on both."""

    COMPARE = re.compile(r"([\w.:]+)\s*(?:=|!=|\?)\s*'(?:true|false)'")

    def test_every_template_casts_before_comparing(self):
        bad = []
        for t in sorted((HERE.parent / "templates").rglob("*.malloy.tmpl")):
            for n, line in enumerate(t.read_text().splitlines(), 1):
                code = line.split("--", 1)[0]
                for m in self.COMPARE.finditer(code):
                    if not m.group(1).endswith("::string"):
                        bad.append(f"{t.name}:{n}: {m.group(0)}")
        self.assertEqual(bad, [])

    # The run package reads its CSVs untyped, so each of these is BOOLEAN when
    # populated and VARCHAR when empty. Used bare, `where: unmeasured` fails on
    # the empty one ("Can't use type string"), which a run with no calls has.
    YES_NO = ("submitted", "contaminated", "failed", "counts", "is_error", "unmeasured")

    def test_the_run_package_never_reads_a_yes_no_column_bare(self):
        bad = []
        for n, line in enumerate(MALLOY.read_text().splitlines(), 1):
            code = line.split("--", 1)[0]
            if "where:" not in code:
                continue
            for col in self.YES_NO:
                for m in re.finditer(rf"(?<![\w.]){col}\b(?!::string| is\b)", code):
                    bad.append(f"{n}: {code.strip()}")
        self.assertEqual(bad, [])


if __name__ == "__main__":
    unittest.main()
