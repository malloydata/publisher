import io
import json
import pathlib
import sys
import tempfile
import unittest
from contextlib import redirect_stdout, redirect_stderr

import review_transcripts as rt
from agent_harness import AgentResult
import transcript_facts_test as fixtures

IDS = rt.check_ids(rt.DEFAULT_RUBRIC.read_text())


def write_run(root: pathlib.Path, qids: list[str]) -> pathlib.Path:
    run = root / "run-1"
    for q in qids:
        d = run / "artifacts" / q
        d.mkdir(parents=True)
        events = fixtures.transcript("West sold $48,213.50 across 812 orders.")
        (d / "answerer.jsonl").write_text("\n".join(json.dumps(e) for e in events) + "\n")
    return run


def fake_reviewer(verdicts: dict[str, str]):
    calls = []

    def review(prompt: str, workdir: pathlib.Path) -> AgentResult:
        calls.append(prompt)
        assert (workdir / "transcript.jsonl").is_file()
        checks = [{"id": i, "result": verdicts.get(i, "pass"), "owner": "agent-skill",
                   "confidence": 8, "reason": f"{i} reason",
                   "evidence": [{"call": "#2", "quote": "aggregate"}]} for i in IDS]
        checks.append({"id": "made_up", "result": "fail"})
        return AgentResult(text="Thinking...\n" + json.dumps({"checks": checks, "summary": "fine"}),
                           cost_usd=0.25)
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

    def test_review_writes_reviews_summary_and_issues(self):
        with tempfile.TemporaryDirectory() as d:
            root = pathlib.Path(d)
            run = write_run(root, ["q1", "q2", "q3"])
            out = root / "out"
            rev = fake_reviewer({"faithful": "fail", "refusal": "na"})
            self.assertEqual(self.run_main(
                ["--out", str(out), "--run", str(run), "--sample", "2", "--findings", str(run)], rev), 0)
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
            issues = [json.loads(x) for x in (run / "findings.jsonl").read_text().splitlines()]
            self.assertEqual([e["kind"] for e in issues], ["issue", "issue_status"])
            self.assertEqual(issues[1]["status"], "open")
            self.assertEqual(issues[0]["subject"], "faithful")
            self.assertEqual(issues[0]["owner"], "agent-skill")
            self.assertEqual(issues[0]["diagnosedBy"], "eval-transcript-review")
            # Judged from transcripts, never probed: improve.py's prompt tells
            # the improver to probe an `unknown` claim before editing.
            self.assertEqual(issues[0]["sufficiency"], "unknown")
            self.assertIn("You have no golden\nand must not look for one", rev.calls[0])
            self.assertNotIn("answer key", rev.calls[0])

    def test_the_reviewer_holds_its_files_and_not_the_default_rubric(self):
        # The rubric goes in the prompt; installing rubric.md beside it sent a
        # set's own rubric and the default one together.
        import argparse
        from unittest import mock
        import agent_harness
        seen = {}

        def spawn(prompt, **kw):
            seen.update(kw)
            return agent_harness.AgentResult(text="{}")
        a = argparse.Namespace(mcp_url=None, mcp_server="publisher", model="m", turns=3, timeout=5)
        with mock.patch.object(agent_harness, "spawn_agent", spawn):
            rt.spawn_reviewer(a)("p", pathlib.Path("/tmp"))
        self.assertEqual((list(seen["skills"]), seen["files"]), ([], agent_harness.role_files("reviewer")))
        self.assertNotIn("eval-transcript-review/rubric.md", seen["files"])

    def test_facts_only_spawns_nothing(self):
        with tempfile.TemporaryDirectory() as d:
            root = pathlib.Path(d)
            run = write_run(root, ["q1"])
            out = root / "out"

            def boom(prompt, workdir):
                raise AssertionError("no reviewer in facts-only")
            self.assertEqual(self.run_main(["--out", str(out), "--run", str(run), "--facts-only"], boom), 0)
            self.assertFalse((out / "reviews.jsonl").exists())
            self.assertEqual(json.loads((out / "summary.json").read_text())["facts"]["transcripts"], 1)

    def test_set_rubric_and_question(self):
        with tempfile.TemporaryDirectory() as d:
            root = pathlib.Path(d)
            run = write_run(root, ["q1"])
            s = root / "set"
            s.mkdir()
            (s / "cases.jsonl").write_text(json.dumps({"qid": "q1", "question": "Revenue by region?"}) + "\n")
            (s / "review-rubric.md").write_text("# Mine\n\n## only_check\n\n- **Asks:** x\n")
            rev = fake_reviewer({})
            self.assertEqual(self.run_main(["--out", str(root / "o"), "--run", str(run), "--set", str(s)], rev), 0)
            self.assertIn("Revenue by region?", rev.calls[0])
            self.assertIn("only_check", rev.calls[0])
            r = json.loads((root / "o" / "reviews.jsonl").read_text())
            self.assertEqual([c["id"] for c in r["checks"]], ["only_check"])

    def test_no_transcripts_is_an_actionable_error(self):
        with tempfile.TemporaryDirectory() as d:
            err = io.StringIO()
            with redirect_stdout(io.StringIO()), redirect_stderr(err):
                self.assertEqual(rt.main(["--out", d, "--transcripts", f"{d}/none/*.jsonl"]), 2)
            self.assertIn("Fix:", err.getvalue())


if __name__ == "__main__":
    unittest.main()
