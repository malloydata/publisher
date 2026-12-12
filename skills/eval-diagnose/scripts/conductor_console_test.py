#!/usr/bin/env python3
"""No key-derived text reaches the conductor's console or run.json.

A live run printed the judge's `judge_doubt_note` in the run summary, and diagnose
printed a cluster root cause, both describing the golden's date window.
The conductor reads both and must never see a golden. Here every piece of text an
agent that holds the goldens writes (the judge's note, reason and model_gap, the
diagnoser's diagnosis, the clusterer's root cause) carries a sentinel, and the
summary and diagnose run over it with their stdout captured.
"""
import contextlib
import io
import json
import pathlib
import shutil
import sys
import tempfile
import unittest
from unittest import mock

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "eval-loop" / "scripts"))
import diagnose  # noqa: E402
import run_baseline  # noqa: E402
from agent_harness import AgentResult  # noqa: E402

SENTINEL = "SENTINEL-25-MAY-TO-15-SEP"
TOOLS = ["mcp__publisher__get_context", "mcp__publisher__execute_query", "Read", "Skill"]
SCOPE = [{"environment": "examples", "package": "storefront"}]
CARD = {"retrieval": "semantic", "sources": [{"source_info": {"resource_id": {
    "environment": "examples", "package": "storefront", "model_path": "storefront.malloy",
    "source": "order_items"}}, "entities": [{"name": "total_sales", "type": "measure"}]}]}


def transcript(i: str, answer: str) -> str:
    events = [
        {"type": "system", "subtype": "init", "tools": TOOLS, "model": "fixture",
         "mcp_servers": [{"name": "publisher", "status": "connected"}]},
        {"type": "assistant", "message": {"content": [{"type": "tool_use", "id": "a" + i,
         "name": "mcp__publisher__get_context", "input": {"scopes": SCOPE, "search_targets": [
             {"target_type": "measure", "search_text": "sales"}]}}]}},
        {"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": "a" + i,
         "is_error": False, "content": [{"type": "text", "text": json.dumps(CARD)}]}]}},
        {"type": "assistant", "message": {"content": [{"type": "tool_use", "id": "b" + i,
         "name": "mcp__publisher__execute_query", "input": {
             "environment": "examples", "package": "storefront", "modelPath": "storefront.malloy",
             "query": "run: order_items -> { aggregate: total_sales }"}}]}},
        {"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": "b" + i,
         "is_error": False, "content": [{"type": "text", "text": json.dumps(
             {"result": json.dumps([{"total_sales": 1}])})}]}]}},
        {"type": "assistant", "message": {"content": [{"type": "text", "text": answer}]}},
        {"type": "result", "subtype": "success", "is_error": False, "result": answer,
         "num_turns": 4, "total_cost_usd": 0.0, "usage": {"input_tokens": 1, "output_tokens": 1}},
    ]
    return "".join(json.dumps(e) + "\n" for e in events)


def verdict(v: str, judge_doubt: str = "verified") -> str:
    return json.dumps({"why": f"why {SENTINEL}", "verdict": v, "confidence": 9,
                       "column_pairing": None, "judge_doubt": judge_doubt,
                       "judge_doubt_note": None if judge_doubt == "verified" else f"the golden uses {SENTINEL}",
                       "depends_on": [], "model_gap": [f"summer {SENTINEL}"]})


class ConductorConsole(unittest.TestCase):
    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp()).resolve()
        self.addCleanup(shutil.rmtree, self.root, True)
        self.set_dir, work = self.root / "set", self.root / "work"
        self.set_dir.mkdir()
        golden = {"kind": "scalar", "value": {"n": 4512}, "status": "verified",
                  "rubric": "Summer is the window.",
                  "canonicalQuery": "run: order_items -> { aggregate: n is count() }"}
        cases = {"c-pass": "How many lines?", "c-fail": "Summer sales?",
                 "c-doubt": "Best customer?", "c-fail2": "Sales by region?"}
        (self.set_dir / "cases.jsonl").write_text("".join(
            json.dumps({"qid": q, "question": t, "split": "dev", "golden": golden,
                        "tags": [], "revision": 1}) + "\n" for q, t in cases.items()))
        (self.set_dir / "set.json").write_text(json.dumps({
            "name": "s", "datasetVersion": 1, "targetPackage": "storefront",
            "targetModelPath": "storefront.malloy"}))
        # Port 9, which nothing answers: the rebuild asks the server what it serves.
        (self.set_dir / "eval.toml").write_text(
            '[model]\nenvironment = "examples"\npackage = "storefront"\nport = 9\n'
            f'mcp_port = 9\n\n[paths]\nworkdir = "{work}"\n')
        self.run = work / "runs" / "fx"
        verdicts = {"c-pass": "match", "c-fail": "no_match", "c-doubt": "no_match",
                    "c-fail2": "no_match"}
        for q, v in verdicts.items():
            d = self.run / "artifacts" / q
            d.mkdir(parents=True)
            (d / "answerer.jsonl").write_text(transcript(q, "The total is 1."))
            (d / "judge.md").write_text(verdict(v, "suspect" if q == "c-doubt" else "verified"))

    def console(self, fn, argv) -> str:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(io.StringIO()):
            try:
                fn(argv)
            except SystemExit:
                pass
        return buf.getvalue()

    def rebuild(self) -> str:
        return self.console(run_baseline.main, ["--set", str(self.set_dir), "--label", "fx",
                                                 "--rebuild"])

    def test_the_run_summary_names_the_doubted_key_without_the_note(self):
        out = self.rebuild()
        self.assertIn("c-doubt", out)
        self.assertIn("not believed", out)
        self.assertNotIn(SENTINEL, out)
        meta = json.loads((self.run / "run.json").read_text())
        self.assertEqual([d["qid"] for d in meta["doubtedGoldens"]], ["c-doubt"])
        self.assertNotIn(SENTINEL, json.dumps(meta))
        # The note is still recorded, in the key file the repair agent reads.
        self.assertIn(SENTINEL, (self.run / "events.jsonl").read_text())

    def test_diagnose_prints_codes_counts_and_qids_only(self):
        self.rebuild()

        def agent(prompt, **kw):
            if kw["save_transcript"].name == "clustering.jsonl":
                return AgentResult(text="", cost_usd=0.0, json={"clusters": [{
                    "cluster_id": "season-window", "qids": ["c-fail", "c-fail2"],
                    "owner": "model", "component": "get_context/model",
                    "codes": ["RULE_UNWRITTEN"], "rootCause": f"The window {SENTINEL}",
                    "evidence": SENTINEL}]})
            return AgentResult(text="", cost_usd=0.0, json={
                "component": "get_context/model", "primary_code": "RULE_UNWRITTEN",
                "owner": "model", "severity": "high", "confidence": "high",
                "diagnosis": f"It used {SENTINEL}", "sufficiency": "unknown", "probes": [], "reasoning": SENTINEL})

        with mock.patch.object(diagnose, "spawn_agent", agent):
            out = self.console(diagnose.main, ["--run", str(self.run), "--set", str(self.set_dir),
                                               "--no-role-skills", "--no-effort"])
        self.assertIn("season-window", out)
        self.assertIn("UNDEFINED-TERM", (self.run / "findings.jsonl").read_text())
        self.assertIn("term(s) the model does not define", out)
        self.assertNotIn(SENTINEL, out)


if __name__ == "__main__":
    unittest.main()
