import argparse
import io
import json
import pathlib
import sys
import tempfile
import unittest
from unittest import mock
from contextlib import redirect_stdout, redirect_stderr

import review_transcripts as rt
import loop_agents
import transcript_facts_test as fixtures

IDS = rt.check_ids(rt.DEFAULT_RUBRIC.read_text())


def write_run(root: pathlib.Path, qids: list[str]) -> str:
    """A transcript a question, and the glob that finds them."""
    for q in qids:
        events = fixtures.transcript("West sold $48,213.50 across 812 orders.")
        (root / f"{q}.jsonl").write_text("\n".join(json.dumps(e) for e in events) + "\n")
    return f"{root}/q*.jsonl"


def fake_reviewer(verdicts: dict[str, str]):
    calls = []

    def review(prompt: str, workdir: pathlib.Path) -> tuple[str, float]:
        calls.append(prompt)
        assert (workdir / "transcript.jsonl").is_file()
        checks = [{"id": i, "result": verdicts.get(i, "pass"), "owner": "agent-skill",
                   "confidence": 8, "reason": f"{i} reason",
                   "evidence": [{"call": "#2", "quote": "aggregate"}]} for i in IDS]
        checks.append({"id": "made_up", "result": "fail"})
        return "Thinking {hard}...\n" + json.dumps({"checks": checks, "summary": "fine"}), 0.25
    review.calls = calls
    return review


class RubricTest(unittest.TestCase):
    def test_default_rubric_checks(self):
        self.assertEqual(IDS, ["faithful", "used_retrieved", "efficient", "recovered",
                               "scope", "ambiguity", "refusal"])

    def test_every_check_states_its_six_parts(self):
        text = rt.DEFAULT_RUBRIC.read_text()
        for block in text.split("\n## ")[1:]:
            for part in ("**Asks:**", "**Passes:**", "**Fails:**", "**N/a:**", "**Evidence:**", "**Owner:**"):
                self.assertIn(part, block, block.splitlines()[0])


class ParseTest(unittest.TestCase):
    def test_unknown_values_and_skipped_checks(self):
        text = json.dumps({"checks": [
            {"id": "faithful", "result": "fail", "owner": "nobody", "confidence": 42},
            {"id": "scope", "result": "maybe"}]})
        r = rt.parse_review(text, IDS)
        by = {c["id"]: c for c in r["checks"]}
        self.assertEqual(by["faithful"]["owner"], None)
        self.assertEqual(by["faithful"]["confidence"], 10)
        self.assertEqual(by["scope"]["result"], "missing")
        self.assertEqual(by["refusal"]["result"], "missing")
        self.assertIsNone(rt.parse_review("no json here", IDS))

    def test_a_long_reason_is_cut_at_a_word(self):
        long = "word " * 200
        r = rt.parse_review(json.dumps({"checks": [{"id": "faithful", "result": "pass", "reason": long}]}), IDS)
        reason = r["checks"][0]["reason"]
        self.assertLessEqual(len(reason), 400)
        self.assertTrue(reason.endswith("word..."))


class RunnerTest(unittest.TestCase):
    def run_main(self, args, reviewer=None):
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            return rt.main(args, reviewer=reviewer)

    def test_review_writes_reviews_and_a_summary(self):
        with tempfile.TemporaryDirectory() as d:
            root = pathlib.Path(d)
            run = write_run(root, ["q1", "q2", "q3"])
            out = root / "out"
            rev = fake_reviewer({"faithful": "fail", "refusal": "na"})
            self.assertEqual(self.run_main(
                ["--out", str(out), "--transcripts", run, "--sample", "2"], rev), 0)
            self.assertEqual(len(rev.calls), 2)
            self.assertIn("no data tools", rev.calls[0])
            self.assertIn("THE FACTS", rev.calls[0])
            reviews = [json.loads(x) for x in (out / "reviews.jsonl").read_text().splitlines()]
            self.assertEqual(len(reviews), 2)
            self.assertEqual([c["id"] for c in reviews[0]["checks"]], IDS)
            s = json.loads((out / "summary.json").read_text())
            self.assertEqual(s["per_check"]["faithful"]["fail"], 2)
            self.assertEqual(s["per_check"]["faithful"]["pass_rate"], 0.0)
            self.assertEqual(s["per_check"]["refusal"]["pass_rate"], None)
            self.assertEqual(s["failures"][0]["check"], "faithful")
            self.assertEqual(s["failures"][0]["count"], 2)
            self.assertEqual(s["facts"]["transcripts"], 3)
            # Two reviewers at $0.25 each, recorded per review and in total.
            self.assertEqual([r["cost_usd"] for r in reviews], [0.25, 0.25])
            self.assertEqual(s["costUsd"], 0.5)
            self.assertIn("faithful, owner agent-skill: 2", (out / "summary.md").read_text())
            self.assertIn("You have no golden and must not look for one", rev.calls[0])
            self.assertNotIn("answer key", rev.calls[0])

    def test_the_reviewer_is_told_how_and_can_only_read(self):
        self.assertIn("Read the question and the final answer first", rt.how_to_review())
        seen = {}

        def run(cmd, **kw):
            seen.update(cmd=cmd, **kw)
            return mock.Mock(stdout=json.dumps({"result": "said", "total_cost_usd": 0.5}))
        a = argparse.Namespace(mcp_url=None, mcp_server="publisher", model="m", turns=3, timeout=5)
        with mock.patch.object(rt.subprocess, "run", run):
            self.assertEqual(rt.spawn_reviewer(a)("p", pathlib.Path("/tmp")), ("said", 0.5))
        cmd = seen["cmd"]
        self.assertEqual((cmd[cmd.index("--tools") + 1], cmd[cmd.index("--allowedTools") + 1:]), ("Read", ["Read"]))
        self.assertIn("--strict-mcp-config", cmd)

    def test_facts_only_spawns_nothing(self):
        with tempfile.TemporaryDirectory() as d:
            root = pathlib.Path(d)
            run = write_run(root, ["q1"])
            out = root / "out"

            def boom(prompt, workdir):
                raise AssertionError("no reviewer in facts-only")
            self.assertEqual(self.run_main(["--out", str(out), "--transcripts", run, "--facts-only"], boom), 0)
            self.assertFalse((out / "reviews.jsonl").exists())
            self.assertEqual(json.loads((out / "summary.json").read_text())["facts"]["transcripts"], 1)

    def test_a_run_of_the_loop_is_read_from_its_rows_and_held_out_questions_are_left_out(self):
        steps = loop_agents.steps_of(fixtures.transcript("ignored")[:-1] + [
            {"type": "assistant", "message": {"content": [{"type": "text", "text": "Total 48,213.5"}]}}])
        rows = {"question": [{"question_id": "p:q1", "question_text": "Revenue by region?"}],
                "transcript_step": [{"run_id": "r", "model_version": "abcdef123", "question_id": q, "try_n": 1, **s}
                                    for q in ("p:q1", "p:hidden") for s in steps]}
        host = mock.Mock(rows=lambda table, **where: rows[table])
        with tempfile.TemporaryDirectory() as d, mock.patch("loop_host_local.open_host", return_value=host):
            mine = pathlib.Path(d) / "mine.md"
            mine.write_text("# Mine\n\n## only_check\n\n- **Asks:** x\n")
            rev = fake_reviewer({})
            self.assertEqual(self.run_main(["--out", d, "--loop", d, "--run", "r", "--rubric", str(mine)], rev), 0)
            [facts] = [json.loads(x) for x in (pathlib.Path(d) / "facts.jsonl").read_text().splitlines()]
            [review] = [json.loads(x) for x in (pathlib.Path(d) / "reviews.jsonl").read_text().splitlines()]
        self.assertEqual((facts["id"], facts["question"]), ("p-q1-1-abcdef12", "Revenue by region?"))
        self.assertEqual([c["status"] for c in facts["facts"]["calls"]], ["ok", "ok"])
        self.assertEqual(facts["facts"]["answer_figures"], 1)
        self.assertIn("Revenue by region?", rev.calls[0])
        self.assertEqual([c["id"] for c in review["checks"]], ["only_check"])

    def test_no_transcripts_is_an_actionable_error(self):
        with tempfile.TemporaryDirectory() as d:
            err = io.StringIO()
            with redirect_stdout(io.StringIO()), redirect_stderr(err):
                self.assertEqual(rt.main(["--out", d, "--transcripts", f"{d}/none/*.jsonl"]), 2)
            self.assertIn("Fix:", err.getvalue())


if __name__ == "__main__":
    unittest.main()
