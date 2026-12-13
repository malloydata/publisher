#!/usr/bin/env python3
"""Tests for build_history.py: the rows it writes from a workdir of runs."""
import csv
import json
import pathlib
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent
                       / "eval-answer" / "scripts"))
import build_history  # noqa: E402
import config  # noqa: E402


def answer_run(d: pathlib.Path, version: str, verdicts: dict, package: str = "p") -> None:
    d.mkdir(parents=True)
    (d / "run.json").write_text(json.dumps({
        "status": "complete", "started": d.name, "package": package,
        "packageVersion": {"id": None, "baseVersion": version}}))
    ev = []
    for q, v in verdicts.items():
        ev += [{"kind": "attempt", "qid": q}, {"kind": "score", "qid": q, "verdict": v}]
    (d / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in ev))


def read(p: pathlib.Path) -> list[dict]:
    with p.open() as fh:
        return list(csv.DictReader(fh))


class History(unittest.TestCase):
    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp())
        s = self.root / "set"
        s.mkdir()
        (s / "set.json").write_text('{"name": "s"}')
        (s / "cases.jsonl").write_text(
            '{"qid": "a", "tags": ["join"]}\n{"qid": "b", "tags": ["join", "ratio"]}\n')
        (s / "eval.toml").write_text(f'[model]\npackage = "p"\n[paths]\nworkdir = "{self.root / "w"}"\n')
        self.cfg = config.load(s)
        runs = self.root / "w" / "runs"
        answer_run(runs / "r1", "1.0.0", {"a": "match", "b": "no_match"})
        answer_run(runs / "r2", "1.1.0", {"a": "match", "b": "match"})
        answer_run(runs / "x1", "1.1.0", {"a": "no_match", "b": "match"}, package="p.exp")

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def test_the_story_tables_name_the_edits_and_the_questions_that_flipped(self):
        out = self.cfg.optimization_dir()
        (out / "sets" / "v1").mkdir(parents=True)
        (out / "sets" / "v1" / "cases.jsonl").write_text('{"qid": "c", "question": "C?", "tags": ["failure"]}\n')
        answer_run(self.root / "w" / "runs" / "r3", "1.1.0", {"c": "match"})
        row = {"at": "2026-11-28T09:00:00+00:00", "what": "Doc on x", "outcome": "kept",
               "issueIds": ["r1:x-unwritten"], "targets": ["b"], "candidates": ["c1", "c2"],
               "failedRules": {}, "effect": {"targetsFixed": 1, "regressions": []},
               "patch": "--- a\n+++ b\n-old\n+new\n"}
        (self.cfg.set_dir / "attempts.jsonl").write_text(json.dumps(row) + "\n")
        (out / "attempts.jsonl").write_text(json.dumps(row) + "\n")   # the same edit, once
        build_history.build(self.cfg)
        attempts = read(out / "data" / "attempts.csv")
        self.assertEqual([(a["what"], a["targets_fixed"], a["lines_changed"]) for a in attempts],
                         [("Doc on x", "1", "2")])
        flips = [(f["vs"], f["version"], f["qid"], f["before"], f["after"])
                 for f in read(out / "data" / "flips.csv")]
        self.assertIn(("1.0.0 (unpublished)", "1.1.0 (unpublished)", "b", "wrong", "right"), flips)
        tags = [(r["run"], r["tag"]) for r in read(out / "data" / "tag_scores.csv")]
        self.assertIn(("r3", "failure"), tags)   # a set version's case has its tags

    def test_versions_tags_and_experiments(self):
        build_history.build(self.cfg)
        out = self.cfg.optimization_dir()
        versions = {r["version"]: r for r in read(out / "data" / "versions.csv")}
        self.assertEqual(versions["1.1.0 (unpublished)"]["run"], "r2")   # not the experiment
        self.assertEqual(versions["1.1.0 (unpublished)"]["fixed"], "1")
        tags = [(r["run"], r["tag"], r["passed"], r["decided"])
                for r in read(out / "data" / "tag_scores.csv")]
        self.assertIn(("r1", "join", "1", "2"), tags)
        self.assertIn(("r2", "ratio", "1", "1"), tags)
        lines = {r["run"]: r["experiment"] for r in read(out / "data" / "runs.csv")}
        self.assertEqual(lines["x1"], "exp")
        self.assertIn("##| artifact", (out / "optimization_report.malloy").read_text())
        # Model 1 sits beside it, its tables header-only until something is ingested.
        self.assertTrue((out / "history.malloy").is_file())
        self.assertEqual(read(out / "data" / "prod_turns.csv"), [])


    def test_each_routine_is_one_row_saying_what_it_did(self):
        rd = self.root / "w" / "routines"
        rd.mkdir(parents=True)
        (rd / "q1.json").write_text(json.dumps({
            "label": "q1", "kind": "quality", "mode": "improve", "started": "2026-11-02T07:00:00",
            "exit": 0, "reason": "9 of 12 passed. 2 of 2 accepted", "run": "q1",
            "number": {"passed": 9, "decided": 12, "costUsd": {"answerer": 1.0, "judge": 0.5,
                                                              "diagnose": None}},
            "improve": {"branch": "eval/q1", "costUsd": 2.0, "edits": [{"outcome": "kept"},
                                                       {"outcome": "dropped"}]}}))
        (rd / "s1.json").write_text(json.dumps({
            "label": "s1", "kind": "speed", "mode": "run", "started": "2026-11-01T07:00:00",
            "exit": 4, "reason": "1 query errored", "number": {"totalMs": 4180}}))
        (rd / "broken.json").write_text("{")
        build_history.build(self.cfg)
        out = self.cfg.optimization_dir()
        rows = read(out / "data" / "routines.csv")
        self.assertEqual([r["label"] for r in rows], ["s1", "q1"])          # oldest first
        q = rows[1]
        self.assertEqual((q["passed"], q["decided"], q["cost_usd"], q["edits_tried"],
                          q["edits_accepted"], q["branch"], q["keys_verified"]),
                         ("9", "12", "3.5", "2", "1", "eval/q1", "true"))
        s = rows[0]
        self.assertEqual((s["exit"], s["total_ms"], s["edits_tried"], s["keys_verified"]),
                         ("4", "4180", "", ""))
        self.assertIn('"routines -> latest"', (out / "optimization_report.malloy").read_text())


class DrillDown(History):
    """The per-question tables behind the app's drill-down: one answer row per
    question per run with the judge's reasons, the agent's tool calls in order,
    each diagnosed cause once per question it explains, and the golden."""

    def test_answers_calls_causes_and_keys(self):
        runs = self.root / "w" / "runs"
        d = runs / "r4"
        answer_run(d, "1.2.0", {})
        ev = [{"kind": "attempt", "qid": "a", "n_get_context": 1, "n_execute": 1, "final_query": "run: s -> v"},
              {"kind": "tool_call", "qid": "a", "tool": "get_context",
               "search_targets": [{"target_type": "measure", "search_text": "revenue"}],
               "rankedSummary": {"entityIds": [f"measure:s:m{i}" for i in range(14)]}},
              {"kind": "tool_call", "qid": "a", "tool": "execute_query", "query": "run: s -> v",
               "error": "boom"},
              {"kind": "score", "qid": "a", "verdict": "no_match", "reason": "Wrong total."}]
        (d / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in ev))
        (d / "findings.jsonl").write_text(json.dumps(
            {"kind": "issue", "issue_id": "r4:x", "qids": ["a", "b"], "owner": "model",
             "diagnosis": "Undocumented."}) + "\n")
        (d / "artifacts" / "a").mkdir(parents=True)
        (d / "artifacts" / "a" / "answerer.jsonl").write_text("x" * (build_history.TRANSCRIPT_CHARS + 10))
        (self.cfg.set_dir / "cases.jsonl").write_text(json.dumps({
            "qid": "a", "question": "A?", "split": "holdout", "golden": {
                "kind": "scalar", "value": {"v": 1}, "status": "verified", "canonicalQuery": "run: s -> v",
                "verification": {"verifyQuery": "run: s -> w", "primaryAxis": "one way"}}}) + "\n")
        build_history.build(self.cfg)
        data = self.cfg.optimization_dir() / "data"
        a = [r for r in read(data / "answers.csv") if r["run_id"] == "r4"]
        self.assertEqual([(r["qid"], r["passed"], r["judge_reason"], r["split"]) for r in a],
                         [("a", "false", "Wrong total.", "holdout")])
        calls = [r for r in read(data / "tool_calls.csv") if r["run_id"] == "r4"]
        self.assertEqual([(c["seq"], c["tool"], c["asked"], c["n_returned"], c["error"]) for c in calls],
                         [("1", "get_context", "measure: revenue", "14", ""),
                          ("2", "execute_query", "", "", "boom")])
        self.assertTrue(calls[0]["returned"].endswith("and 2 more"))
        causes = [(r["qid"], r["owner"]) for r in read(data / "issues.csv") if r["run_id"] == "r4"]
        self.assertEqual(causes, [("a", "model"), ("b", "model")])
        text = [r for r in read(data / "answer_texts.csv") if r["run_id"] == "r4"][0]["transcript"]
        self.assertIn("[cut at", text)
        key = read(data / "questions.csv")[0]
        self.assertEqual((key["qid"], key["golden_status"], key["verify_query"], key["derived_first"]),
                         ("a", "verified", "run: s -> w", "one way"))

    def test_options_and_their_per_query_forecasts(self):
        sim = self.root / "w" / "simulations" / "s1"
        sim.mkdir(parents=True)
        (sim / "options.json").write_text(json.dumps({
            "label": "s1", "tier": "estimate", "objective": {"objective": "weighted_ms"},
            "options": [{"option": "baseline", "objective_after": 10000, "usd_per_day": 2.0, "tables": [],
                         "feasible": True},
                        {"option": "fastest", "objective_after": 4000, "objective_low": 3000,
                         "objective_high": 9000, "usd_per_day": 1.5, "feasible": True,
                         "also": ["fastest-100"], "how_found": "exact",
                         "tables": [{"kind": "rollup", "source": "o", "grain": ["g"]}]}],
            "predictions": [{"option": "fastest", "qid": "q1", "count": 3, "before_ms": 900,
                             "predicted_ms": 50, "answered_by": "rollup", "table": "t"}]}))
        build_history.build(self.cfg)
        data = self.cfg.optimization_dir() / "data"
        o = {r["option"]: r for r in read(data / "options.csv")}
        self.assertEqual((o["fastest"]["seconds_per_day"], o["fastest"]["baseline_seconds"],
                          o["fastest"]["baseline_usd"], o["fastest"]["setpoints"], o["fastest"]["tables"]),
                         ("4.0", "10.0", "2.0", "fastest-100", "rollup of o by g"))
        p = read(data / "option_queries.csv")
        self.assertEqual([(r["qid"], r["count"], r["table_name"]) for r in p], [("q1", "3", "t")])

    def test_a_latency_objective_keeps_its_options_without_seconds_a_day(self):
        """`latency` is the default objective: its options and forecasts are
        kept, and its p95 is never shown as seconds a day."""
        sim = self.root / "w" / "simulations" / "s2"
        sim.mkdir(parents=True)
        (sim / "options.json").write_text(json.dumps({
            "label": "s2", "tier": "estimate", "objective": {"objective": "latency"},
            "options": [{"option": "baseline", "objective_after": 900, "tables": [], "feasible": True},
                        {"option": "fastest", "objective_after": 50, "feasible": True,
                         "tables": [{"kind": "rollup", "source": "o", "grain": ["g"]}]}],
            "predictions": [{"option": "fastest", "qid": "q1", "source": "o", "count": 3,
                             "before_ms": 900, "predicted_ms": 50, "table": "t"}]}))
        build_history.build(self.cfg)
        data = self.cfg.optimization_dir() / "data"
        o = {r["option"]: r for r in read(data / "options.csv")}
        self.assertEqual(sorted(o), ["baseline", "fastest"])
        self.assertEqual((o["fastest"]["seconds_per_day"], o["fastest"]["baseline_seconds"]), ("", ""))
        self.assertEqual([(r["qid"], r["source"]) for r in read(data / "option_queries.csv")], [("q1", "o")])


if __name__ == "__main__":
    unittest.main()
