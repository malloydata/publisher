"""Tests for key_audit.py: what counts as reading a key, and what does not."""
from __future__ import annotations

import io
import json
import contextlib
import pathlib
import shutil
import sys
import tempfile
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import key_audit  # noqa: E402

QUERY = "run: orders -> {\n  where: channel = 'web'\n  aggregate: revenue_change is sum(delta)\n}"
RUBRIC = "Reports the quarter-over-quarter change for denim, broken out by channel."
CASE = {"id": "q-7", "question": "How did denim do?",
        "golden": {"kind": "scalar", "status": "verified", "value": {"denim_change": 1830000},
                   "canonicalQuery": QUERY, "rubric": RUBRIC}}
MODEL_LINE = "dimension: browser_family is lower(regexp_extract(user_agent, '^([A-Za-z]+)'))"
SHORT = {"id": "q-short", "golden": {"kind": "criteria", "rubric": "Says yes."}}


def tool_use(i, name, inp, ts="2026-12-06T10:05:00Z"):
    return {"type": "assistant", "timestamp": ts,
            "message": {"content": [{"type": "tool_use", "id": f"toolu_{i}", "name": name, "input": inp}]}}


def tool_result(i, text, ts="2026-12-06T10:05:01Z"):
    return {"type": "user", "timestamp": ts,
            "message": {"content": [{"type": "tool_result", "tool_use_id": f"toolu_{i}", "content": text}]}}


class AuditTest(unittest.TestCase):
    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.set = self.tmp / "set"
        self.set.mkdir()
        (self.set / "cases.jsonl").write_text(json.dumps(CASE) + "\n" + json.dumps(SHORT) + "\n")
        self.session = self.tmp / "projects" / "p" / "s1.jsonl"
        self.session.parent.mkdir(parents=True)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def write(self, entries, path=None):
        path = path or self.session
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("".join(json.dumps(e) + "\n" for e in entries))

    def hits(self, since=None):
        return key_audit.audit(self.set, key_audit.transcript_files([str(self.session)]),
                               key_audit.parse_time(since))

    def test_reading_the_set_file_is_strong(self):
        self.write([tool_use(1, "Read", {"file_path": str(self.set / "cases.jsonl")})])
        [h] = self.hits()
        self.assertEqual((h["strength"], h["check"], h["tool"], h["tool_use_id"], h["agent"]),
                         ("strong", "inputs", "Read", "toolu_1", "conductor"))

    def test_the_files_holding_the_judges_and_diagnosers_text_are_key_files(self):
        # The run summary and diagnose's console carry codes, counts and qids
        # only; the judge's note and reasons stay in these two places.
        self.write([
            tool_use(1, "Read", {"file_path": "/w/runs/r1/events.jsonl"}),
            tool_use(2, "Read", {"file_path": "/w/runs/r1/artifacts/q-7/judge.md"}),
            tool_use(3, "Bash", {"command": "jq .gold_note /w/runs/r1/events.jsonl"}),
        ])
        self.assertEqual([(h["strength"], h["tool_use_id"]) for h in self.hits()],
                         [("strong", "toolu_1"), ("strong", "toolu_2"), ("strong", "toolu_3")])

    def test_only_this_sets_cases_file_counts(self):
        other = self.tmp / "other-set"
        other.mkdir()
        (other / "cases.jsonl").write_text("{}\n")
        here = dict(tool_use(3, "Bash", {"command": "head -1 cases.jsonl"}), cwd=str(self.set))
        there = dict(tool_use(4, "Bash", {"command": "head -1 cases.jsonl"}), cwd=str(other))
        self.write([
            tool_use(1, "Read", {"file_path": str(other / "cases.jsonl")}),
            tool_use(2, "Bash", {"command": f"wc -l {self.tmp}/*/cases.jsonl"}),
            here, there,
            tool_use(5, "Bash", {"command": "cat cases.jsonl"}),
        ])
        # Another set's file is not this run's key. A glob that matches this
        # set's, a relative path from inside it, and a relative path with no
        # working directory recorded all count.
        self.assertEqual([h["tool_use_id"] for h in self.hits()], ["toolu_2", "toolu_3", "toolu_5"])

    def test_harness_commands_and_writes_are_not_reads(self):
        self.write([
            tool_use(1, "Bash", {"command": f"R measure --set {self.set}"}),
            tool_use(2, "Bash", {"command": f"python3 eval.py run --set {self.set}/cases.jsonl"}),
            tool_use(3, "Write", {"file_path": "/tmp/notes.md", "content": "never read cases.jsonl"}),
            tool_use(4, "SendMessage", {"to": "x", "message": "the golden is in opt.golden"}),
            tool_use(5, "Grep", {"pattern": "cases.jsonl", "path": "/repo/skills"}),
        ])
        self.assertEqual(self.hits(), [])

    def test_show_values_counts_even_from_the_harness(self):
        self.write([tool_use(1, "Bash", {"command": "python3 verify_goldens.py --show-values"})])
        self.assertEqual([h["what"] for h in self.hits()], [["--show-values"]])

    def test_stored_rows_and_mcp_queries_name_keys(self):
        self.write([
            tool_use(1, "Bash", {"command": "cat demo-opt/rows/answer/x.csv"}),
            tool_use(2, "mcp__credible__execute_query", {"query": "run: opt.golden -> { select: * }"}),
        ])
        self.assertEqual(len([h for h in self.hits() if h["strength"] == "strong"]), 2)

    def test_key_text_received_is_strong_whatever_the_whitespace(self):
        escaped = QUERY.replace("\n", "\\n      ")  # as it comes back inside a JSON string
        self.write([tool_use(1, "Bash", {"command": "ls"}), tool_result(1, f"rows: {escaped}")])
        [h] = self.hits()
        self.assertEqual((h["strength"], h["check"], h["qid"], h["what"]), ("strong", "content", "q-7", ["query"]))

    def test_a_message_from_another_agent_counts(self):
        self.write([{"type": "attachment", "timestamp": "2026-12-06T10:06:00Z",
                     "attachment": {"prompt": f"<cross-session-message>rubric: {RUBRIC}</cross-session-message>"}}])
        self.assertEqual([h["what"] for h in self.hits()], [["rubric"]])

    def model_and_key(self):
        """A key whose query copies a model line word for word, then goes on
        with text of its own. Returns the model file and the key-only text."""
        pkg = self.tmp / "pkg"
        pkg.mkdir()
        model = pkg / "sessions.malloy"
        model.write_text("source: sessions is duckdb.table('sessions.parquet') extend {\n"
                         f"  {MODEL_LINE}\n"
                         "  measure: session_count is count()\n}\n")
        own = "run: sessions -> { group_by: browser_family; aggregate: slow_share is avg(pick 1 when seconds > 900 else 0) }"
        case = {"id": "q-9", "golden": {"kind": "table", "canonicalQuery": f"{MODEL_LINE}\n{own}"}}
        (self.set / "cases.jsonl").write_text(json.dumps(case) + "\n")
        (self.set / "eval.toml").write_text('[model]\nrepo = "../pkg"\n')
        return model, own

    def test_reading_the_target_model_is_not_a_key_read(self):
        model, _ = self.model_and_key()
        numbered = "".join(f"{n:6}\t{l}\n" for n, l in enumerate(model.read_text().splitlines(), 1))
        self.write([tool_use(1, "Read", {"file_path": str(model)}), tool_result(1, numbered)])
        # Without the model to compare against, the shared line is a hit.
        self.assertEqual(len(key_audit.audit(self.set, key_audit.transcript_files([str(self.session)]),
                                             model=[])), 1)
        # The set's eval.toml names the package, so the line is left out.
        self.assertEqual(self.hits(), [])

    def test_key_text_that_is_not_in_the_model_is_still_caught(self):
        model, own = self.model_and_key()
        self.write([tool_use(1, "Read", {"file_path": str(model)}), tool_result(1, model.read_text()),
                    tool_use(2, "Bash", {"command": "ls"}), tool_result(2, own)])
        [h] = self.hits()
        self.assertEqual((h["strength"], h["qid"], h["what"], h["line"]), ("strong", "q-9", ["query"], 4))

    def test_a_number_alone_is_weak(self):
        self.write([tool_result(1, "denim changed by 1,830,000 this quarter")])
        [h] = self.hits()
        self.assertEqual((h["strength"], h["qid"]), ("weak", "q-7"))
        self.write([tool_result(1, "18300001 rows")])
        self.assertEqual(self.hits(), [])

    def test_short_rubric_proves_nothing(self):
        self.write([tool_result(1, "The answer says yes.")])
        self.assertEqual(self.hits(), [])

    def test_entries_before_the_run_are_skipped(self):
        self.write([tool_use(1, "Read", {"file_path": str(self.set / "cases.jsonl")}, ts="2026-12-06T09:00:00Z")])
        self.assertEqual(self.hits(since="2026-12-06T10:00:00Z"), [])

    def test_sub_agents_are_read_and_named(self):
        self.write([tool_use(1, "Bash", {"command": "ls"})])
        self.write([tool_result(9, f"rubric: {RUBRIC}")], self.session.with_suffix("") / "subagents" / "agent-abc.jsonl")
        [h] = self.hits()
        self.assertEqual(h["agent"], "sub-agent agent-abc")

    def test_report_never_prints_the_key(self):
        self.write([tool_result(1, f"{QUERY} {RUBRIC} 1830000")])
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = key_audit.main(["--set", str(self.set), "--transcript", str(self.session), "--json"])
        self.assertEqual(rc, 3)
        for secret in ("denim", "1830000", "revenue_change"):
            self.assertNotIn(secret, out.getvalue())
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            key_audit.main(["--set", str(self.set), "--transcript", str(self.session)])
        self.assertNotIn("denim", out.getvalue().lower())

    def test_session_transcript_from_the_environment(self):
        import os
        old = dict(os.environ)
        try:
            os.environ["CLAUDE_CONFIG_DIR"] = str(self.tmp)
            os.environ["CLAUDE_CODE_SESSION_ID"] = "s1"
            self.write([])
            self.assertEqual(key_audit.session_transcript(), self.session)
            os.environ["CLAUDE_CODE_SESSION_ID"] = "nope"
            self.assertIsNone(key_audit.session_transcript())
        finally:
            os.environ.clear()
            os.environ.update(old)


MARK = "ka-0123456789ab"


def begin(i="b", mark=MARK, cmd="R begin --task improve-quality --target t"):
    """R begin, run by this agent's own shell, and the mark it printed."""
    return [tool_use(i, "Bash", {"command": cmd}),
            tool_result(i, f"# workflow w: step 1 started\n# key audit mark {mark}: ...")]


class ConductorScopeTest(unittest.TestCase):
    """The audit reads only the transcript of the agent that ran R begin,
    laid out as Claude Code keeps a session: <session>.jsonl for the main
    agent, <session>/subagents/agent-<id>.jsonl for each sub-agent, and
    <session>/tool-results/ for long tool results."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.set = self.tmp / "set"
        self.set.mkdir()
        (self.set / "cases.jsonl").write_text(json.dumps(CASE) + "\n")
        self.main = self.tmp / "projects" / "p" / "s1.jsonl"
        self.subs = self.main.with_suffix("") / "subagents"
        self.subs.mkdir(parents=True)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def write(self, path, entries):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("".join(json.dumps(e) + "\n" for e in entries))

    def key_read(self, i="k"):
        return tool_use(i, "Read", {"file_path": str(self.set / "cases.jsonl")})

    def spawn(self, i, report):
        """The caller starts a sub-agent; its reply comes back as an Agent tool result."""
        return [tool_use(i, "Agent", {"prompt": "run the improve-quality workflow"}), tool_result(i, report)]

    def audit(self, marks=(MARK,)):
        files = key_audit.transcript_files([str(self.main)])
        return key_audit.audit(self.set, files, marks=list(marks))

    def test_a_caller_that_read_keys_does_not_void_its_conductor(self):
        # The caller wrote the set, so it read the key, and its untimed
        # request copies hold the key's text. It starts the conductor, whose
        # reply quotes the mark: an Agent result, not its own R command.
        self.write(self.main, [self.key_read(), {"type": "api-request-blob", "message": f"{QUERY}"},
                               *self.spawn("a", f"done; mark was {MARK}")])
        self.write(self.subs / "agent-c.jsonl", [*begin(), tool_use(2, "Bash", {"command": "R measure"})])
        self.assertEqual(self.audit(), [])
        # Without the mark, the whole session is read, as before: the caller's reads count.
        self.assertTrue(any(h["strength"] == "strong" for h in
                            key_audit.audit(self.set, key_audit.transcript_files([str(self.main)]))))

    def test_a_conductor_sub_agent_that_read_a_key_is_caught(self):
        self.write(self.main, self.spawn("a", "done"))
        self.write(self.subs / "agent-c.jsonl", [*begin(), self.key_read()])
        [h] = self.audit()
        self.assertEqual((h["agent"], pathlib.Path(h["file"]).name, h["tool_use_id"]),
                         ("conductor", "agent-c.jsonl", "toolu_k"))

    def test_the_repair_agents_own_reads_are_not_the_conductors(self):
        # The conductor is the main agent here; the repair agent it starts
        # reads keys by design, in its own file.
        self.write(self.main, [*begin(), *self.spawn("r", "q-7: rubric repaired; the key reads [golden]")])
        self.write(self.subs / "agent-r.jsonl", [self.key_read(), tool_result("k", f"{RUBRIC}")])
        self.assertEqual(self.audit(), [])

    def test_a_repair_reply_that_carries_key_text_is_caught(self):
        self.write(self.main, [*begin(), *self.spawn("r", f"repaired: the rubric is now {RUBRIC}")])
        [h] = self.audit()
        self.assertEqual((h["check"], h["qid"], h["what"], h["agent"]), ("content", "q-7", ["rubric"], "conductor"))

    def test_a_saved_tool_result_counts_only_for_the_agent_that_named_it(self):
        saved = self.main.with_suffix("") / "tool-results"
        saved.mkdir()
        (saved / "mine.txt").write_text(f"rows: {QUERY}")
        (saved / "theirs.txt").write_text(f"rows: {QUERY}")
        self.write(self.main, [tool_result("x", f"saved to {saved / 'theirs.txt'}")])
        self.write(self.subs / "agent-c.jsonl", [*begin(), tool_result(3, f"output saved to {saved / 'mine.txt'}")])
        [h] = self.audit()
        self.assertEqual((pathlib.Path(h["file"]).name, h["agent"]), ("mine.txt", "conductor (a saved tool result)"))

    def test_no_transcript_with_the_newest_mark_could_not_audit(self):
        # Only the caller holds the mark, quoted in its sub-agent's reply.
        self.write(self.main, [self.key_read(), *self.spawn("a", f"mark {MARK}")])
        self.write(self.subs / "agent-c.jsonl", [*begin(mark="ka-ffffffffffff")])
        with self.assertRaises(key_audit.NotFound):
            self.audit()
        with self.assertRaises(key_audit.NotFound):
            self.audit(marks=[])
        # An older mark found is not enough: the newest names who conducts now.
        with self.assertRaises(key_audit.NotFound):
            self.audit(marks=["ka-ffffffffffff", MARK])
        err = io.StringIO()
        with contextlib.redirect_stderr(err), contextlib.redirect_stdout(io.StringIO()):
            rc = key_audit.main(["--set", str(self.set), "--transcript", str(self.main), "--mark", MARK])
        self.assertEqual(rc, 3)
        self.assertIn("could not audit", err.getvalue())

    def test_the_r_wrapper_called_by_its_path_is_the_harness(self):
        # optimizing-locally.md runs R as skills/eval-loop/scripts/R. Its mark
        # names the conductor, as a bare `R begin` does.
        self.write(self.main, begin(cmd="skills/eval-loop/scripts/R begin --task improve-quality --target t"))
        self.assertEqual(self.audit(), [])
        self.assertFalse(key_audit.HARNESS.search("cat /x/R begin"))

    def test_a_mark_in_a_non_harness_command_does_not_count(self):
        # `cat` of another agent's transcript shows its mark: that does not
        # make this agent the conductor.
        self.write(self.main, begin(cmd=f"cat {self.subs}/agent-c.jsonl"))
        with self.assertRaises(key_audit.NotFound):
            self.audit()

    def test_the_session_is_found_from_the_environment_with_a_mark(self):
        import os
        old = dict(os.environ)
        try:
            os.environ["CLAUDE_CONFIG_DIR"] = str(self.tmp)
            os.environ["CLAUDE_CODE_SESSION_ID"] = "s1"
            self.write(self.main, [self.key_read(), *self.spawn("a", "done")])
            self.write(self.subs / "agent-c.jsonl", begin())
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(key_audit.main(["--set", str(self.set), "--mark", MARK]), 0)
                # With no mark and no transcript, it will not guess whose transcript to read.
                self.assertEqual(key_audit.main(["--set", str(self.set)]), 2)
        finally:
            os.environ.clear()
            os.environ.update(old)


if __name__ == "__main__":
    unittest.main()
