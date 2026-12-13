#!/usr/bin/env python3
"""Tests for message_rows.py: an answer's transcript as stored rows."""
import json
import pathlib
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import message_rows  # noqa: E402

LINES = [
    {"type": "system", "subtype": "init", "model": "m1", "tools": ["Read", "mcp__publisher__get_context"],
     "cwd": "/private/where"},
    {"type": "assistant", "message": {"role": "assistant", "content": [
        {"type": "thinking", "thinking": "find revenue"},
        {"type": "tool_use", "id": "t1", "name": "mcp__publisher__get_context", "input": {"scopes": []}}]}},
    {"type": "rate_limit_event"},
    {"type": "user", "message": {"role": "user", "content": [
        {"type": "tool_result", "tool_use_id": "t1", "is_error": True, "content": [{"type": "text", "text": "scopes is required"}]}]}},
    {"type": "assistant", "message": {"role": "assistant", "content": [{"type": "text", "text": "x" * 70_001}]}},
    {"type": "result", "result": "Revenue was 12."},
]


class Rows(unittest.TestCase):
    def setUp(self):
        self.dir = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir, True)
        (self.dir / "artifacts" / "q1").mkdir(parents=True)
        (self.dir / "artifacts" / "q1" / "answerer.jsonl").write_text("\n".join(json.dumps(x) for x in LINES))

    def test_each_block_is_a_row_in_order_and_a_result_names_its_call(self):
        rows = message_rows.rows(self.dir / "artifacts" / "q1" / "answerer.jsonl")
        got = [(r["seq"], r["part"], r["kind"], r["tool"]) for r in rows if r["part"] == 1]
        self.assertEqual(got, [(1, 1, "init", None), (2, 1, "thinking", None),
                               (3, 1, "tool_use", "mcp__publisher__get_context"),
                               (4, 1, "tool_result", "mcp__publisher__get_context"),
                               (5, 1, "text", None), (6, 1, "result", None)])
        failed = next(r for r in rows if r["kind"] == "tool_result")
        self.assertEqual((failed["is_error"], failed["text"], failed["tool_use_id"]), (True, "scopes is required", "t1"))
        # The session's start keeps its model and tools, not the machine's paths.
        self.assertEqual(json.loads(rows[0]["text"]), {"model": "m1", "tools": ["Read", "mcp__publisher__get_context"]})

    def test_a_long_block_is_cut_into_pieces_and_nothing_is_lost(self):
        rows = [r for r in message_rows.rows(self.dir / "artifacts" / "q1" / "answerer.jsonl") if r["seq"] == 5]
        self.assertEqual([(r["part"], r["parts"], len(r["text"])) for r in rows],
                         [(1, 3, message_rows.CHUNK), (2, 3, message_rows.CHUNK), (3, 3, 70_001 - 2 * message_rows.CHUNK)])
        self.assertEqual("".join(r["text"] for r in rows), "x" * 70_001)

    def test_a_run_reads_each_attempts_transcript(self):
        events = [{"kind": "attempt", "qid": "q1", "sample": None, "transcriptPath": "artifacts/q1/answerer.jsonl"},
                  {"kind": "attempt", "qid": "q2", "sample": None}]
        rows = message_rows.run_rows(self.dir, events)
        self.assertEqual({(r["qid"], r["attempt"]) for r in rows}, {("q1", 0)})

    def test_an_unreadable_transcript_gives_no_rows(self):
        (self.dir / "bad.jsonl").write_text("{not json")
        self.assertEqual(message_rows.rows(self.dir / "bad.jsonl"), [])


if __name__ == "__main__":
    unittest.main()
