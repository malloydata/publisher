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


if __name__ == "__main__":
    unittest.main()
