#!/usr/bin/env python3
"""No script the conductor runs prints a golden.

The agent that edits the model reads what these scripts print, and must never
see a golden (concepts.md, the blind rule): given one, the easiest edit is to
write the answer into the model. So what they print is statuses, counts and
question ids. A person reads a golden in the history app, or with a script's
`--show-values`.

Each test runs one script on a fixture whose goldens hold values that appear
nowhere else, and looks for them in everything written to stdout and stderr.

  cd skills/eval-loop/scripts && python3 -m unittest no_golden_output_test
"""
import contextlib
import io
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.dont_write_bytecode = True
HERE = pathlib.Path(__file__).resolve().parent
ANSWER = HERE.parent.parent / "eval-answer" / "scripts"
IMPORT = HERE.parent.parent / "eval-import" / "scripts"
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(ANSWER))

import derive_keys  # noqa: E402
import pull_set  # noqa: E402
import pull_set_test  # noqa: E402
import record  # noqa: E402
import publisher_rest  # noqa: E402
import verify_goldens  # noqa: E402

# Values no id, count, path or message could hold by accident.
SCALAR = 4711931
ROW_NAME = "Zanzibar-Quillfeather"
ROW_COUNT = 880133
DRIFTED = 9042557
RUBRIC_FIGURE = "61.7253%"
SECRETS = (str(SCALAR), ROW_NAME, str(ROW_COUNT), str(DRIFTED), RUBRIC_FIGURE)

CASES = [
    {"qid": "q-scalar", "question": "How many?", "split": "dev",
     "golden": {"kind": "scalar", "status": "provisional", "value": {"n": SCALAR},
                "canonicalQuery": "run: s -> { aggregate: n }", "rubric": f"Correct if it says {RUBRIC_FIGURE}.",
                "verification": {"verifyQuery": "run: s -> { aggregate: n is count() }",
                                 "primaryAxis": "the measure", "variesAxis": "a count"}}},
    {"qid": "q-rows", "question": "Which?", "split": "holdout",
     "golden": {"kind": "rows", "status": "provisional", "value": [{"name": ROW_NAME, "n": ROW_COUNT}],
                "canonicalQuery": "run: s -> { group_by: name; aggregate: n }",
                "verification": {"verifyQuery": "run: s -> { group_by: name; aggregate: n is count() }",
                                 "primaryAxis": "the measure", "variesAxis": "a count"}}},
]


def captured(fn):
    """(what fn returned, everything it wrote to stdout and stderr)."""
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        result = fn()
    return result, out.getvalue() + err.getvalue()


class NoGoldenIsPrinted(unittest.TestCase):
    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        (self.tmp / "set.json").write_text(json.dumps({"name": "s", "datasetVersion": "1", "truthPackage": "truth"}))
        (self.tmp / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in CASES))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def assertNoGolden(self, text: str):
        for secret in SECRETS:
            self.assertNotIn(secret, text, f"a golden's value ({secret}) was printed")

    def check_value(self, case, _a):
        """What a truth server would give: one golden drifted, one agrees. The
        detail holds both values, as the real check's does."""
        if case["qid"] == "q-scalar":
            return "diff", f"golden {{'n': {SCALAR}}} but the query returned {{'n': {DRIFTED}}}", [{"n": DRIFTED}]
        return "ok", f"1 row: {ROW_NAME} {ROW_COUNT}", [{"name": ROW_NAME, "n": ROW_COUNT}]

    def verify(self, **kw):
        receipts = [{"qid": "q-scalar", "field": "rubric", "figure": RUBRIC_FIGURE, "computed": DRIFTED,
                     "verdict": "contradicted", "query": f"run: s -> {{ where: name = '{ROW_NAME}' }}",
                     "why": f"the rubric says {RUBRIC_FIGURE}"}]
        with mock.patch.object(verify_goldens, "check_value", self.check_value), \
                mock.patch.object(verify_goldens, "verify_figures", return_value=receipts):
            # Port 9, which nothing answers: the checks are stubbed, and a name like
            # http://truth was looked up on the network for the calls that are not.
            return captured(lambda: verify_goldens.verify(self.tmp, "http://127.0.0.1:9", "env", promote=True,
                                                          verify_figures_flag=True, verbose=True, **kw))

    def test_verify_goldens_prints_statuses_and_ids_only(self):
        r, text = self.verify()
        self.assertNoGolden(text)
        # It still says what happened to each question, by id, and how many held-out ones there were.
        self.assertRegex(text, r"DIFF\s+q-scalar")
        self.assertRegex(text, r"held out: ok 1")
        self.assertNotIn("q-rows", text)
        self.assertEqual(r["drifted"], 1)

    def test_verify_goldens_shows_the_values_to_a_person_who_asks(self):
        _, text = self.verify(show_values=True)
        self.assertIn(str(DRIFTED), text)

    def test_verify_goldens_from_the_command_line_as_sample_logs_keys_runs_it(self):
        # No truth server answers: it re-derives nothing and runs its audits.
        (self.tmp / "set.json").write_text(json.dumps({"name": "s", "datasetVersion": "1"}))
        p = subprocess.run([sys.executable, str(ANSWER / "verify_goldens.py"), "--set", str(self.tmp), "--promote",
                            "--verbose"], capture_output=True, text=True, timeout=120)
        self.assertNoGolden(p.stdout + p.stderr)

    def test_import_cases_stamp_prints_no_key(self):
        p = subprocess.run([sys.executable, str(IMPORT / "import_cases.py"), "--set", str(self.tmp), "--stamp"],
                           capture_output=True, text=True, timeout=120)
        self.assertNoGolden(p.stdout + p.stderr)

    def test_derive_keys_prints_each_question_id_and_outcome_only(self):
        (self.tmp / "candidates.jsonl").write_text(json.dumps({"question": "how many races?", "asks": 3}) + "\n"
                                                   + json.dumps({"question": "who won most?", "asks": 1}) + "\n")
        answers = iter([{"golden": CASES[0]["golden"]}, {"golden": CASES[1]["golden"]}])

        def spawn(prompt, **kw):
            r = mock.Mock(cost_estimated_usd=0.0)
            r.text = json.dumps(next(answers))
            return r
        served = {"api/v0/environments/demo/packages/t-opt/models": [{"path": "truth/truth.malloy"}],
                  "api/v0/environments/demo/packages/t-opt/models/truth%2Ftruth.malloy":
                      {"sourceText": "source: races is x.table('r')"}}
        env = {k: v for k, v in os.environ.items() if not k.startswith("EVAL_TRUTH_")}
        with mock.patch.object(publisher_rest, "get_json", lambda base, path: served[path]), \
                mock.patch.object(derive_keys.agent_harness, "spawn_agent", spawn), \
                mock.patch.object(derive_keys, "split_for", side_effect=["dev", "holdout"] * 4), \
                mock.patch.dict(os.environ, env, clear=True):
            rc, text = captured(lambda: derive_keys.main([
                "--candidates", str(self.tmp / "candidates.jsonl"), "--set", str(self.tmp / "out"), "--source", "logs",
                "--truth-url", "https://data.example", "--truth-environment", "demo", "--truth-package", "t-opt",
                "--truth-model", "truth/truth.malloy", "--parallel", "1"]))
        self.assertEqual(rc, 0)
        self.assertNoGolden(text)
        self.assertIn('"key": 2', text)
        # The held-out one is counted: what became of it is never beside its id.
        by = {c["split"]: c["qid"] for f in self.tmp.rglob("new_cases.jsonl")
              for c in map(json.loads, f.read_text().splitlines())}
        self.assertIn(by["dev"], text)
        self.assertNotIn(by["holdout"], text)
        self.assertIn("1 held out", text)
        # The goldens were written to the file a person or the next script reads.
        written = "".join(p.read_text() for p in self.tmp.rglob("new_cases.jsonl"))
        self.assertIn(ROW_NAME, written)

    def test_pull_set_prints_counts_only(self):
        src = self.tmp / "src"
        src.mkdir()
        shutil.copy(self.tmp / "set.json", src / "set.json")
        (src / "cases.jsonl").write_text((self.tmp / "cases.jsonl").read_text())
        stored = pull_set.set_store.rows_from_set(src, "t", "w", "2026-12-03T00:00:00Z")
        for table, rows in stored.items():
            for r in rows:
                record.check_row(table, r)  # gives each row its key, as a stored row has
        model = pull_set_test.FakeModel(stored)
        with mock.patch.object(pull_set, "rest_runner", lambda *a: model):
            rc, text = captured(lambda: pull_set.main(["--target", "t", "--out", str(self.tmp / "set"), "--publisher",
                                                       "https://d", "--environment", "demo"]))
        self.assertEqual(rc, 0)
        self.assertNoGolden(text)
        # The set holds the goldens: the holdout golden in the sealed folder, never
        # in the working copy the conductor reads.
        self.assertNotIn(ROW_NAME, (self.tmp / "set" / "cases.jsonl").read_text())
        self.assertIn(ROW_NAME, (self.tmp / "set" / "held-out" / "cases.jsonl").read_text())


class TheScriptsSayWhatTheyPrint(unittest.TestCase):
    def test_record_py_passes_no_flag_that_prints_a_key(self):
        """`R sample-logs keys` runs verify_goldens and import_cases with their
        output on the conductor's stderr: never with --show-values."""
        src = (HERE / "record.py").read_text()
        self.assertNotIn("--show-values", src)
        self.assertEqual(len(re.findall(r'"verify_goldens\.py"\)', src)), 1)


if __name__ == "__main__":
    unittest.main()
