"""record.py's state machine and SCHEMA, checked on fake run folders.

  cd skills/eval-loop/scripts && python3 -m unittest record_test

No eval, agent or network is run: `record.call` is replaced by a fake that
writes the run folders an eval run, a replay, flip triage or accept would.
"""
import contextlib
import csv
import datetime
import hashlib
import io
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import shlex
import unittest

sys.dont_write_bytecode = True
HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import history_model  # noqa: E402
import record  # noqa: E402

# R end and R decide audit this Claude Code session's transcript for reads of
# a key; a test run inside one must not read the developer's own session.
os.environ.pop("CLAUDE_CODE_SESSION_ID", None)
os.environ.pop("R_TRANSCRIPT", None)

PKG = HERE.parent.parent.parent  # the folder that holds skills/
TARGET = "ev-registrations-2026"  # the longest target name in this environment
QIDS = [f"q{i}" for i in range(10)]
# Columns a run's tables never have: a golden, a transcript, a diagnosis or a
# rejection note. The text a run does store is record.STORED_TEXT, column by
# column with its length limit. The set's own tables (record.SET_TABLES) hold
# goldens and their queries by design; only <target>-opt's model reads them.
FORBIDDEN = {"submitted", "golden", "answer_key", "diagnosis", "transcript", "what_changed", "fix", "note"}


class FakeEval:
    """Stands in for every command record.py runs. `verdicts[label]` says what
    a quality run answers; `accept_rc` what accept exits with."""

    def __init__(self, work: pathlib.Path):
        self.work = work
        self.calls: list[list[str]] = []
        self.verdicts: dict[str, dict[str, str]] = {}
        self.qids = QIDS  # the set's questions: what a run of every question answers
        self.default = {q: "match" for q in QIDS}
        self.accept_rules: dict = {}  # the `rules` accept writes into its result
        self.covered: list[dict] = []  # sample_logs.py's covered.jsonl: groups the set already holds
        self.accept_rc = 0
        self.accept_out = ""
        self.accept_rerun = {"baseline": ["q1"], "candidate": ["q1", "q4"]}
        self.rc_for: dict[str, int] = {}
        self.no_run: set[str] = set()
        self.classes: dict[str, str] = {}
        self.doubted: dict[str, list[str]] = {}
        self.attempt: dict = {}  # extra fields of every attempt event
        self.score: dict = {}    # extra fields of every score event

    def __call__(self, words, env_file, capture=False):
        self.calls.append(list(words))
        def flag(f):
            return words[words.index(f) + 1] if f in words else None
        if words[:2] == ["EVAL", "run"]:
            label = flag("--label")
            if label in self.no_run:
                return self.rc_for.get(label, 3), ""
            d = self.work / "runs" / label
            d.mkdir(parents=True, exist_ok=True)
            vs = self.verdicts.get(label, self.default)
            sl = flag("--slice")
            qids = QIDS[:5] if sl == "half-a" else QIDS[5:] if sl == "half-b" else self.qids
            if flag("--only"):
                qids = flag("--only").split(",")
            (d / "run.json").write_text(json.dumps({"status": "complete", "package": TARGET,
                                                    "packageVersion": {"id": "1.0.0"},
                                                    "answererModel": "sonnet", "judgeModel": "opus",
                                                    "maxTurns": 30, "answererCostUsd": 1.5,
                                                    "judgeCostUsd": 0.5,
                                                    "doubtedGoldens": [{"qid": q} for q in
                                                                       self.doubted.get(label, [])]}))
            with (d / "events.jsonl").open("w") as f:
                for q in qids:
                    f.write(json.dumps({"kind": "attempt", "qid": q, "sample": 0, **self.attempt}) + "\n")
                    f.write(json.dumps({"kind": "tool_call", "qid": q, "sample": 0, "tool": "get_context",
                                        "rankedSummary": {"entityIds": ["measure:s:total"]}}) + "\n")
                    f.write(json.dumps({"kind": "score", "qid": q, "sample": 0, "verdict": vs.get(q),
                                        **self.score}) + "\n")
            return 0, ""
        if words[:2] == ["EVAL", "query-replay"]:
            label = flag("--label")
            d = self.work / "runs" / label
            d.mkdir(parents=True, exist_ok=True)
            # query_replay's argparse keeps the last --package; no flag is the set's [model] package.
            pkg = [words[i + 1] for i, w in enumerate(words[:-1]) if w == "--package"]
            ver = [words[i + 1] for i, w in enumerate(words[:-1]) if w == "--target-version"]
            (d / "run.json").write_text(json.dumps({"status": "complete", "phase": "query-replay",
                                                    "package": pkg[-1] if pkg else TARGET,
                                                    "publisher": "https://host.example:443", "environment": "stg",
                                                    "packageVersion": {"id": ver[-1] if ver else None,
                                                                       "baseVersion": "0.2.4"}}))
            (d / "results.jsonl").write_text("".join(json.dumps(
                {"qid": f"w{i}", "source": "s", "median_ms": 100.0 * (i + 1), "max_ms": 120.0,
                 "min_ms": 90.0, "query": "run: s -> v", "count": 4,
                 # the warehouse reports the bytes it read for some rows, and none for others
                 "query_cost_bytes": 5000 * (i + 1) if i < 2 else None}) + "\n"
                for i in range(3)))
            return 0, ""
        if words[:2] == ["SCRIPT", "flip_triage.py"]:
            a, b = pathlib.Path(flag("--a")), pathlib.Path(flag("--b"))
            va = self.verdicts.get(a.name, self.default)
            vb = self.verdicts.get(b.name, self.default)
            with (b / "flips.jsonl").open("w") as f:
                for q in self.qids:
                    if q in va and va.get(q) != vb.get(q):
                        f.write(json.dumps({"run_a": a.name, "run_b": b.name, "qid": q, "split": "dev",
                                            "verdict_a": va.get(q), "verdict_b": vb.get(q),
                                            "class": self.classes.get(q, "model_ambiguous"),
                                            "dimension": "period"}) + "\n")
            return 0, ""
        if words[:2] == ["EVAL", "accept"]:
            if flag("--result"):
                res = pathlib.Path(flag("--result"))
                res.parent.mkdir(parents=True, exist_ok=True)
                res.write_text(json.dumps({"rerun": self.accept_rerun if self.accept_rc == 4 else {},
                                           "rules": self.accept_rules}))
            return self.accept_rc, self.accept_out
        if words[:2] == ["SCRIPT", "sample_logs.py"]:
            d = pathlib.Path(flag("--out"))
            (d / "candidates.jsonl").write_text("".join(json.dumps(
                {"question": q, "asks": 5, "users": 2, "first_seen": "2026-11-25", "last_seen": "2026-11-30"}) + "\n"
                for q in ("how many?", "how many in 2030?", "which is best?")))
            if self.covered:
                (d / "covered.jsonl").write_text("".join(json.dumps(g) + "\n" for g in self.covered))
            (d / "summary.json").write_text(json.dumps({"texts_read": 9, "asks": 12, "sampled": 1,
                                                        "by_kind": {"no_text": {"asks": 3}},
                                                        "window_start": flag("--since"),
                                                        "window_end": flag("--until")}))
            return 0, ""
        if words[:2] == ["SCRIPT", "derive_keys.py"]:
            if self.rc_for.get("derive_keys"):
                return self.rc_for["derive_keys"], ""
            import derive_keys
            d = pathlib.Path(flag("--candidates")).parent
            q1, q2, q3 = (derive_keys.qid_of(q) for q in ("how many?", "how many in 2030?", "which is best?"))
            (d / "new_cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in (
                {"qid": q1, "question": "how many?", "split": "dev", "state": "selected",
                 "golden": {"kind": "scalar", "value": {"n": 7}, "status": "provisional",
                            "canonicalQuery": "run: t -> { aggregate: n is count() }"}},
                {"qid": q2, "question": "how many in 2030?", "split": "test", "state": "selected",
                 "golden": {"kind": "unanswerable", "status": "provisional", "rubric": "r"}},
                {"qid": q3, "question": "which is best?", "split": "dev", "state": "selected"},
                {"qid": "q1", "question": "dup"})))
            return 0, ""
        if len(words) > 1 and str(words[1]).endswith("verify_goldens.py"):
            # The promoter: a refusal key has nothing to re-derive and is
            # verified; a key with a value stays provisional (no truth here).
            path = pathlib.Path(flag("--set")) / "cases.jsonl"
            cases = [json.loads(l) for l in path.read_text().splitlines() if l.strip()]
            for c in cases:
                if (c.get("golden") or {}).get("kind") == "unanswerable":
                    c["golden"]["status"] = "verified"
            path.write_text("".join(json.dumps(c) + "\n" for c in cases))
            return 0, ""
        if words[:2] == ["EVAL", "diagnose"]:
            d = self.work / "runs" / flag("--run")
            with (d / "events.jsonl").open("a") as f:
                f.write(json.dumps({"kind": "issue", "issue_id": "i1", "qids": ["q1", "q2"],
                                    "primary_code": "model_gap", "owner": "model"}) + "\n")
            return 0, ""
        return self.rc_for.get(words[0], 0), ""


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.out, self.work, self.set = self.tmp / "opt", self.tmp / "work", self.tmp / "set"
        self.set.mkdir()
        (self.set / "cases.jsonl").write_text("".join(json.dumps({"qid": q, "split": "dev"}) + "\n" for q in QIDS))
        (self.set / "slices.json").write_text(json.dumps({"half-a": {"qids": QIDS[:5]},
                                                          "half-b": {"qids": QIDS[5:]}}))
        (self.set / "workload.jsonl").write_text("{}\n")
        self.fake = FakeEval(self.work)
        self._call, self._utcnow = record.call, record.utcnow
        record.call = self.fake

    def tearDown(self):
        record.call, record.utcnow = self._call, self._utcnow
        shutil.rmtree(self.tmp, ignore_errors=True)

    def R(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        try:
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                rc = record.main([*argv[:1], "--out", str(self.out), "--set", str(self.set),
                                  "--workdir", str(self.work), *argv[1:]])
        finally:
            self.err = err.getvalue()
        return rc, out.getvalue()

    def refused(self, *argv) -> str:
        with self.assertRaises(SystemExit) as e:
            self.R(*argv)
        self.assertIn("Fix:", str(e.exception))
        return str(e.exception)

    def state(self):
        return json.loads((self.out / "state.json").read_text())

    def rows(self, prefix):
        out = []
        for f in sorted(self.out.glob(f"{prefix}*.csv")):
            with f.open() as h:
                out += list(csv.DictReader(h))
        return out

    def tables(self):
        return sorted(f.stem for f in self.out.glob("opt_*.csv"))

    def baseline(self, task="improve-quality"):
        self.R("begin", "--task", task, "--target", TARGET)
        self.R("measure")
        self.R("measure")
        return self.R("check")


class ImproveQualityTest(Base):
    def test_dry_walk_kept_then_pr(self):
        self.baseline()
        st = self.state()
        self.assertEqual(st["baseline_check"], 1)
        self.R("candidate", "--targets", "q1,q2", "--title", "Say which year", "--what", "doc line")
        wf = st["workflow"]
        cid = f"{wf}_c1"
        self.assertEqual(self.state()["candidates"]["1"]["last"], "open")
        self.R("measure")
        self.R("measure")
        self.R("check")
        self.R("decide")
        accept = next(c for c in self.fake.calls if c[:2] == ["EVAL", "accept"])
        runs = self.work / "runs"
        # Both baseline runs are pooled on one side; nothing is looked up by itself.
        self.assertEqual([accept[i + 1] for i, w in enumerate(accept) if w == "--baseline"],
                         [str(runs / f"q-{wf}-1a"), str(runs / f"q-{wf}-1b")])
        self.assertEqual(accept[accept.index("--aa") + 1], "none")
        self.assertNotIn("--final", accept)
        self.assertEqual([accept[i + 1] for i, w in enumerate(accept) if w == "--run"],
                         [str(runs / f"q-{wf}-2a"), str(runs / f"q-{wf}-2b")])
        self.assertIn("--no-record", accept)
        self.assertEqual(accept[accept.index("--targets") + 1], "q1,q2")
        self.R("pr", "--url", "https://example.com/o/r/pull/7")
        events = {r["event"]: r for r in self.rows("opt_candidate_event__")}
        self.assertEqual(set(events), {"open", "kept", "pr_opened"})
        self.assertEqual(events["pr_opened"]["pr_number"], "7")
        roles = {(r["run_id"], r["role"]) for r in self.rows("opt_candidate_run__")}
        self.assertIn((f"q-{wf}-1a", "baseline"), roles)
        self.assertIn((f"q-{wf}-2b", "candidate"), roles)
        checks = {r["check_n"]: r for r in self.rows("opt_check__")}
        self.assertEqual((checks["1"]["role"], checks["1"]["verdict"]), ("baseline", "VALID"))
        self.assertEqual((checks["2"]["role"], checks["2"]["candidate_id"]), ("candidate", cid))
        # The title and what changed are stored on the candidate, and only
        # there; the notes file keeps them too.
        self.assertIn("Say which year", (self.out / "notes" / f"{cid}.md").read_text())
        (cand,) = self.rows("opt_candidate__")
        self.assertEqual((cand["title"], cand["summary"]), ("Say which year", "doc line"))
        for f in self.out.glob("opt_*.csv"):
            if not f.name.startswith("opt_candidate__"):
                self.assertNotIn("Say which year", f.read_text())
        self.R("end")
        self.assertIsNone(self.state()["step"])

    def test_rejected_stores_rule_names_only(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure")
        self.R("measure")
        self.R("check")
        self.fake.accept_rc = 1
        self.fake.accept_out = ("acceptance: a, b against c\n  ok   twice          2 runs\n"
                                "  FAIL no regression  q3 in x\n  FAIL targets fixed  q1 in x (no_match)\n")
        self.R("decide")
        (ev,) = [r for r in self.rows("opt_candidate_event__") if r["event"] == "rejected"]
        self.assertEqual(ev["reason"], "no_regression,targets_fixed")
        self.assertIn("pr", self.refused("pr", "--url", "u"))

    def test_accept_could_not_check_records_nothing(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure"), self.R("measure"), self.R("check")
        self.fake.accept_rc = 3
        self.refused("decide")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "open")

    def test_flips_are_reported_with_a_range_never_gated(self):
        # 2 flips of 10 is over the old 10% gate. Flips are often the model's
        # gaps, which is what an improve loop is for: the check stays VALID.
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{wf}-1b"] = {**self.fake.default, "q1": "no_match", "q2": "no_match"}
        self.R("measure"), self.R("measure"), self.R("check")
        (ck,) = self.rows("opt_check__")
        self.assertEqual((ck["verdict"], ck["failed_test"], ck["flips"]), ("VALID", "", "2"))
        low, high = record.wilson(2, 10)
        self.assertAlmostEqual(float(ck["flip_low"]), low, places=9)
        self.assertAlmostEqual(float(ck["flip_high"]), high, places=9)
        self.assertEqual({r["cause"] for r in self.rows("opt_flip__")}, {"model_ambiguous"})
        self.R("candidate", "--targets", "q1", "--title", "t")  # a VALID baseline

    def test_invalid_is_only_the_harness(self):
        # No verdict for 1 of 10 (over 5%): the harness lost a case.
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{wf}-1a"] = {**self.fake.default, "q3": None}
        self.R("measure"), self.R("measure"), self.R("check")
        (ck,) = self.rows("opt_check__")
        self.assertEqual((ck["verdict"], ck["failed_test"]), ("INVALID", "unscored"))
        self.assertIn("VALID baseline", self.refused("candidate", "--targets", "q1", "--title", "t"))
        # The other two harness tests: doubted goldens and a run_failed flip
        # (test_run_failed_flip_makes_the_check_invalid). Flips are not one.
        self.assertEqual(record.MAX_DOUBTED, 2)
        self.assertFalse(hasattr(record, "MAX_FLIP_SHARE"))
        self.assertNotIn("flips", record.CHECK_TESTS)

    def doubted_check(self, doubts: list[str], matched_in_a: bool) -> dict:
        """A check where run b missed each of `doubts` and doubted its key;
        run a matched them, or missed them too."""
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        missed = {**self.fake.default, **{q: "no_match" for q in doubts}}
        self.fake.verdicts[f"q-{wf}-1b"] = missed
        if not matched_in_a:
            self.fake.verdicts[f"q-{wf}-1a"] = missed
        self.fake.doubted[f"q-{wf}-1b"] = doubts
        self.R("measure"), self.R("measure"), self.R("check")
        (ck,) = self.rows("opt_check__")
        return ck

    def test_a_doubt_matched_in_the_other_run_does_not_count(self):
        # Three doubts, each matched exactly in run a: the key was reachable,
        # so each is the flip's (model_ambiguous), not the harness's.
        ck = self.doubted_check(["q1", "q2", "q3"], matched_in_a=True)
        self.assertEqual((ck["verdict"], ck["failed_test"], ck["doubted"], ck["flips"]),
                         ("VALID", "", "0", "3"))
        wf = self.state()["workflow"]
        self.assertIn(f"q1: doubted, but matched in run q-{wf}-1a.", self.err)

    def test_a_doubt_no_run_matched_counts(self):
        ck = self.doubted_check(["q1"], matched_in_a=False)
        self.assertEqual((ck["verdict"], ck["doubted"]), ("VALID", "1"))
        self.assertIn("doubted goldens (counted, limit 2): q1", self.err)

    def test_three_counted_doubts_make_the_check_invalid(self):
        ck = self.doubted_check(["q1", "q2", "q3"], matched_in_a=False)
        self.assertEqual((ck["verdict"], ck["failed_test"], ck["doubted"]),
                         ("INVALID", "doubted_goldens", "3"))

    def test_run_failed_flip_makes_the_check_invalid(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{wf}-1b"] = {**self.fake.default, "q1": None}
        self.fake.classes["q1"] = "run_failed"
        self.R("measure"), self.R("measure"), self.R("check")
        (ck,) = self.rows("opt_check__")
        self.assertEqual(ck["verdict"], "INVALID")
        self.assertIn("run_failed", ck["failed_test"])

    def test_a_step_ends_with_a_code_for_why_it_stopped(self):
        """A run that cannot go on says why in one short code, which is stored
        and which the app shows in words: a step it could not end at all read
        as "lost"."""
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        self.R("end", "--status", "stopped", "--reason", "logs_unreadable")
        ended = [r for r in self.rows("opt_step__") if r["event"] == "ended"]
        self.assertEqual((ended[-1]["status"], ended[-1]["reason"]), ("stopped", "logs_unreadable"))
        # A code R does not know is stored too: a run is never unable to end a step.
        self.R("begin", "--task", "measure-quality")
        self.R("end", "--status", "skipped", "--reason", "warehouse_down")
        self.assertEqual([r for r in self.rows("opt_step__") if r["event"] == "ended"][-1]["reason"], "warehouse_down")
        # A sentence is still refused, and the refusal names the codes.
        self.R("begin", "--task", "improve-quality")
        msg = self.refused("end", "--status", "stopped", "--reason", "The logs could not be read.")
        self.assertIn("budget_reached", msg)
        self.assertIn("turn_limit", msg)
        for code in ("no_questions", "budget_reached", "turn_limit", "refused", "exit 3"):
            self.assertTrue(record.STEP_REASON.fullmatch(code), code)

    def test_the_app_says_why_a_step_stopped_in_words(self):
        model = history_model.build({t: [] for t in record.SCHEMA}, "duckdb", TARGET)
        for code, words in record.STEP_REASON_LABEL.items():
            self.assertIn(f"when '{code}' then '{words}'", model)
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        sql = history_model.step_reason_sql("reason")
        r = subprocess.run(["duckdb", "-csv", "-noheader", "-c",
                            "select " + sql + " from (values ('logs_unreadable'), ('exit 2'), ('warehouse_down'), "
                            "(''), (null)) t(reason)"], capture_output=True, text=True)
        self.assertEqual(r.stdout.splitlines(), ["the logs could not be read", "its command failed (exit 2)",
                                                 "warehouse down", "NULL", "NULL"], r.stderr)
        # The timeline and a run's kinds carry the words, and "lost" is said in full.
        self.assertIn("s.reason_label as reason", model)
        self.assertIn("kind_status.reason_label", model)
        self.assertEqual(record.STATUS_LABEL["lost"], "no end recorded")

    def test_refusals(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        self.assertIn("run a and run b", self.refused("check"))
        self.assertIn("no open quality candidate", self.refused("decide"))
        self.R("measure"), self.R("measure"), self.R("check")
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.assertIn("still open", self.refused("candidate", "--targets", "q2", "--title", "t"))
        self.assertIn("not VALID", self.refused("decide"))
        self.assertIn("not a code", self.refused("end", "--reason", "it broke"))
        for _ in range(2):
            self.R("reject", "--reason", "other", "--note", "why")
            self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("reject", "--reason", "other")
        self.assertIn("at most 3", self.refused("candidate", "--targets", "q1", "--title", "t"))
        self.assertNotIn("why", "".join(f.read_text() for f in self.out.glob("opt_*.csv")))

    def test_quality_candidate_needs_targets(self):
        self.baseline()
        self.assertIn("names the questions", self.refused("candidate", "--title", "t"))

    def test_quick_is_unverified_and_never_a_baseline(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        self.R("measure", "--quick")
        (ck,) = self.rows("opt_check__")
        self.assertEqual((ck["verdict"], ck["failed_test"]), ("unverified", "quick"))
        self.assertNotIn("baseline_check", self.state())

    def test_skip_triage_is_unverified(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure"), self.R("measure"), self.R("check", "--skip-triage")
        (ck,) = self.rows("opt_check__")
        self.assertEqual((ck["verdict"], ck["role"]), ("unverified", ""))
        self.assertFalse(any(c[:2] == ["SCRIPT", "flip_triage.py"] for c in self.fake.calls))

    def test_slices_fill_one_side_each(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        for s in ("half-a", "half-b", "half-a", "half-b"):
            self.R("measure", "--slice", s)
        self.R("check")
        (ck,) = self.rows("opt_check__")
        self.assertEqual(ck["run_a"], f"q-{wf}-1a-half-a,q-{wf}-1a-half-b")
        self.assertEqual(ck["verdict"], "VALID")
        # A side's rate sums its slices.
        total = {r["side"]: r for r in self.rows("opt_check_split__") if r["split"] == "all"}
        self.assertEqual({s: (r["passed"], r["scored"]) for s, r in total.items()},
                         {"a": ("10", "10"), "b": ("10", "10")})

    def test_check_stores_a_range_per_run_and_split(self):
        (self.set / "cases.jsonl").write_text("".join(
            json.dumps({"qid": q, "split": "holdout" if q in QIDS[7:] else "dev"}) + "\n" for q in QIDS))
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{wf}-1b"] = {**self.fake.default, "q8": "no_match"}
        self.R("measure"), self.R("measure"), self.R("check")
        got = {(r["side"], r["split"]): r for r in self.rows("opt_check_split__")}
        self.assertEqual(set(got), {(s, k) for s in "ab" for k in ("all", "dev", "holdout")})
        for (side, split), passed, scored in ((("a", "all"), 10, 10), (("b", "all"), 9, 10),
                                              (("b", "dev"), 7, 7), (("b", "holdout"), 2, 3)):
            r = got[(side, split)]
            self.assertEqual((int(r["passed"]), int(r["scored"])), (passed, scored), (side, split))
            low, high = record.wilson(passed, scored)
            self.assertAlmostEqual(float(r["low"]), low, places=9)
            self.assertAlmostEqual(float(r["high"]), high, places=9)
        self.assertEqual(got[("a", "holdout")]["high"], "1.0")

    def test_check_counts_questions_with_no_usable_key_apart(self):
        # Two keys are provisional: the runs leave them out (no verdict), and the
        # check counts them with the no-golden ones, not as unscored. 2 of 10 is
        # over the 5% limit, so counting them as unscored would make it INVALID.
        gaps = set(QIDS[-2:])
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {"qid": q, "split": "dev", "golden": {"status": "provisional" if q in gaps else "verified"}}) + "\n"
            for q in QIDS))
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        for run in ("1a", "1b"):
            self.fake.verdicts[f"q-{wf}-{run}"] = {**self.fake.default, **{q: None for q in gaps}}
        self.R("measure"), self.R("measure"), self.R("check")
        (ck,) = self.rows("opt_check__")
        self.assertEqual((ck["verdict"], ck["unscored"], ck["no_golden"]), ("VALID", "0", "2"))

    def test_turn_limit_exits_3_and_leaves_the_step_open(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.no_run.add(f"q-{wf}-1a")
        rc, _ = self.R("measure")
        self.assertEqual(rc, 3)
        names = self.tables()
        self.assertIn(f"opt_step__{wf}_2_c_mq", names)
        self.assertNotIn(f"opt_step__{wf}_2_e", names)
        self.fake.no_run.clear()
        self.assertEqual(self.R("measure")[0], 0)  # the same command, next turn

    def test_measure_refused_in_sample_logs(self):
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        self.assertIn("nothing to measure", self.refused("measure"))


class KeyAuditTest(Base):
    """R end and R decide read the run's transcript for reads of a key."""

    def transcript(self, *entries):
        f = self.tmp / "session.jsonl"
        f.write_text("".join(json.dumps(e) + "\n" for e in entries))
        return str(f)

    def read_of(self, path, ts):
        return {"type": "assistant", "timestamp": ts, "message": {"content": [
            {"type": "tool_use", "id": "toolu_9", "name": "Read", "input": {"file_path": path}}]}}

    def test_a_read_of_the_set_voids_the_candidates(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        wf = self.state()["workflow"]
        later = (record.utcnow() + datetime.timedelta(minutes=1)).isoformat()
        t = self.transcript(self.read_of(str(self.set / "cases.jsonl"), later))
        self.R("measure"), self.R("measure"), self.R("check")
        self.assertIn("read an answer key", self.refused("decide", "--transcript", t))
        self.assertEqual(self.state()["candidates"]["1"]["last"], "key_read")
        [ev] = [r for r in self.rows("opt_candidate_event__") if r["event"] == "key_read"]
        self.assertEqual(ev["candidate_id"], f"{wf}_c1")
        self.assertIn("conductor read the set's cases.jsonl", ev["reason"])
        self.assertIn("toolu_9", ev["reason"])
        self.assertTrue((self.out / "audit" / f"{wf}.json").is_file())
        # R end audits again and writes no second event.
        self.R("end", "--transcript", t)
        self.assertEqual(len([r for r in self.rows("opt_candidate_event__") if r["event"] == "key_read"]), 1)

    def test_a_read_before_the_run_and_no_transcript_change_nothing(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        t = self.transcript(self.read_of(str(self.set / "cases.jsonl"), "2020-01-01T00:00:00Z"))
        self.R("end", "--transcript", t)
        self.assertEqual(self.state()["candidates"]["1"]["last"], "open")
        self.R("end") if self.state().get("step") else None
        self.assertNotIn("key_read", [r["event"] for r in self.rows("opt_candidate_event__")])


class RerunTest(Base):
    """More runs needed: R decide asks, R measure --rerun runs them, R sets the roles."""

    def open_candidate(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure"), self.R("measure"), self.R("check")
        return self.state()["workflow"]

    def accepts(self):
        return [c for c in self.fake.calls if c[:2] == ["EVAL", "accept"]]

    def test_more_runs_needed_then_reruns_on_both_models(self):
        wf = self.open_candidate()
        self.assertIn("no reruns are asked for", self.refused("measure", "--rerun"))
        self.fake.accept_rc = 4
        self.assertEqual(self.R("decide")[0], 0)
        c = self.state()["candidates"]["1"]
        self.assertEqual((c["last"], c["rounds"], c["plan"]["baseline"], c["plan"]["candidate"]),
                         ("open", 1, ["q1"], ["q1", "q4"]))
        # Nothing is decided yet, so no candidate event but `open`.
        self.assertEqual({r["event"] for r in self.rows("opt_candidate_event__")}, {"open"})
        self.assertIn("not done", self.refused("decide"))
        for _ in range(6):
            self.assertEqual(self.R("measure", "--rerun")[0], 0)
        self.assertIn("round 1 is done", self.refused("measure", "--rerun"))
        runs = [c for c in self.fake.calls if c[:2] == ["EVAL", "run"]][-6:]
        labels = [r[r.index("--label") + 1] for r in runs]
        self.assertEqual(labels, [f"q-{wf}-c1r1c{i}" for i in (1, 2, 3)] + [f"q-{wf}-c1r1b{i}" for i in (1, 2, 3)])
        self.assertEqual({r[r.index("--only") + 1] for r in runs[:3]}, {"q1,q4"})
        self.assertEqual({r[r.index("--only") + 1] for r in runs[3:]}, {"q1"})
        m = {r["run_id"]: r for r in self.rows("opt_measurement__")}
        self.assertEqual((m[f"q-{wf}-c1r1b2"]["role"], m[f"q-{wf}-c1r1b2"]["rerun"],
                          m[f"q-{wf}-c1r1b2"]["candidate_id"]), ("baseline", "1", f"{wf}_c1"))
        self.assertEqual(m[f"q-{wf}-c1r1c1"]["role"], "candidate")
        self.assertEqual(m[f"q-{wf}-1a"]["rerun"], "")
        roles = {(r["run_id"], r["role"]) for r in self.rows("opt_candidate_run__")}
        self.assertIn((f"q-{wf}-c1r1b1", "baseline"), roles)
        self.assertIn((f"q-{wf}-c1r1c3", "candidate"), roles)
        # Round 2: every run on each side is named; still not final.
        self.R("decide")
        last = self.accepts()[-1]
        bases = [last[i + 1] for i, w in enumerate(last) if w == "--baseline"]
        cands = [last[i + 1] for i, w in enumerate(last) if w == "--run"]
        self.assertEqual((len(bases), len(cands)), (5, 5))
        self.assertTrue(bases[-1].endswith(f"q-{wf}-c1r1b3") and cands[-1].endswith(f"q-{wf}-c1r1c3"))
        self.assertNotIn("--final", last)
        for _ in range(6):
            self.R("measure", "--rerun")
        # After two rounds the decision is made on what is there.
        self.fake.accept_rc = 5
        self.R("decide")
        self.assertIn("--final", self.accepts()[-1])
        self.assertEqual(self.state()["candidates"]["1"]["last"], "inconclusive")
        ev = {r["event"] for r in self.rows("opt_candidate_event__")}
        self.assertEqual(ev, {"open", "inconclusive"})
        # Inconclusive is not a rejection, and the loop goes on.
        self.R("candidate", "--targets", "q2", "--title", "t2")

    def test_kept_edits_stack_and_one_pr_carries_them(self):
        wf = self.open_candidate()
        self.fake.accept_rc = 4
        self.R("decide")
        for _ in range(6):
            self.R("measure", "--rerun")
        self.fake.accept_rc = 0
        self.R("decide")
        st = self.state()
        self.assertEqual((st["baseline_check"], st["base_candidate"]), (2, f"{wf}_c1"))
        self.R("candidate", "--targets", "q2", "--title", "t2")
        cands = {r["candidate_id"]: r for r in self.rows("opt_candidate__")}
        self.assertEqual(cands[f"{wf}_c2"]["base_candidate_id"], f"{wf}_c1")
        self.assertEqual(cands[f"{wf}_c1"]["base_candidate_id"], "")
        # The kept candidate's runs, its reruns on the candidate included, are the new baseline.
        base = {r["run_id"] for r in self.rows("opt_candidate_run__")
                if r["candidate_id"] == f"{wf}_c2" and r["role"] == "baseline"}
        self.assertEqual(base, {f"q-{wf}-2a", f"q-{wf}-2b"} | {f"q-{wf}-c1r1c{i}" for i in (1, 2, 3)})
        self.R("measure"), self.R("measure"), self.R("check")
        self.R("decide")
        last = self.accepts()[-1]
        self.assertEqual(last[last.index("--baseline") + 1], str(self.work / "runs" / f"q-{wf}-2a"))
        self.R("pr", "--url", "https://x/pull/4")
        prs = {r["candidate_id"] for r in self.rows("opt_candidate_event__") if r["event"] == "pr_opened"}
        self.assertEqual(prs, {f"{wf}_c1", f"{wf}_c2"})

    def test_a_question_doubted_in_the_baseline_is_no_target(self):
        class Every(dict):
            def get(self, k, d=None):
                return ["q1"]
        self.fake.doubted = Every()
        self.baseline()
        self.assertIn("holds it for repair", self.refused("candidate", "--targets", "q1,q2", "--title", "t"))
        self.R("candidate", "--targets", "q2", "--title", "t")

    def test_targets_are_dev_questions(self):
        (self.set / "cases.jsonl").write_text("".join(
            json.dumps({"qid": q, "split": "holdout" if q == "q9" else "dev"}) + "\n" for q in QIDS))
        self.baseline()
        self.assertIn("dev questions", self.refused("candidate", "--targets", "q1,q9", "--title", "t"))

    def test_a_sliced_check_is_decided_once_its_slices_cover_the_set(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        for s in ("half-a", "half-b", "half-a", "half-b"):
            self.R("measure", "--slice", s)
        self.R("check")
        self.R("candidate", "--targets", "q1", "--title", "t")
        for s in ("half-a", "half-b", "half-a", "half-b"):
            self.R("measure", "--slice", s)
        self.R("check")
        self.R("decide")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")
        last = self.accepts()[-1]
        self.assertEqual(len([w for w in last if w == "--baseline"]), 4)
        self.assertIn(str(self.work / "runs" / f"q-{wf}-2b-half-b"), last)

    def test_resume_keeps_the_reruns(self):
        wf = self.open_candidate()
        self.fake.accept_rc = 4
        self.R("decide")
        for _ in range(4):
            self.R("measure", "--rerun")
        names = self.tmp / "tables.txt"
        names.write_text("\n".join(self.tables()))
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", wf, "--tables", str(names), "--target", TARGET)
        c = self.state()["candidates"]["1"]
        self.assertEqual(c["rounds"], 1)
        self.assertEqual(sorted(c["reruns"]["candidate"]), [f"q-{wf}-c1r1c{i}" for i in (1, 2, 3)])
        self.assertEqual(c["reruns"]["baseline"], [f"q-{wf}-c1r1b1"])


class SelectionBase(Base):
    """A set of 40 questions and a baseline check of every one of them."""

    S = [f"s{i:02d}" for i in range(40)]  # 24 dev, 8 holdout, 8 test
    MISS = {"s00": "no_match", "s01": "no_match", "s02": "no_match"}

    def setUp(self):
        super().setUp()
        split = lambda i: "dev" if i < 24 else "holdout" if i < 32 else "test"  # noqa: E731
        (self.set / "cases.jsonl").write_text("".join(json.dumps({"qid": q, "split": split(i)}) + "\n"
                                                      for i, q in enumerate(self.S)))
        self.fake.qids = self.S
        self.fake.default = {q: "match" for q in self.S}

    def baseline_of_every_question(self, task="improve-quality"):
        """The baseline check: s00-s02 fail both runs, holdout s24 fails run b."""
        self.R("begin", "--task", task, "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{wf}-1a"] = {**self.fake.default, **self.MISS}
        self.fake.verdicts[f"q-{wf}-1b"] = {**self.fake.default, **self.MISS, "s24": "no_match"}
        self.R("measure"), self.R("measure"), self.R("check")
        return wf

    def expected_focus(self, wf, targets=("s00", "s01", "s02")):
        holdout = [f"s{i}" for i in range(25, 32)]  # s24 passed only one run
        dev = sorted((f"s{i:02d}" for i in range(3, 24)),  # every dev question that passed both runs
                     key=lambda q: hashlib.sha256(f"{wf}|{q}".encode()).hexdigest())[:len(holdout)]
        return sorted({*targets, *holdout, *dev})

    def runs(self):
        return [c for c in self.fake.calls if c[:2] == ["EVAL", "run"]]

    @staticmethod
    def only(call):
        return call[call.index("--only") + 1].split(",") if "--only" in call else None

    def kept_on_focus(self):
        wf = self.baseline_of_every_question()
        self.R("candidate", "--targets", "s00,s01,s02", "--title", "t")
        self.R("measure", "--select", "focus"), self.R("measure"), self.R("check")
        self.R("decide")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")
        return wf

    def measurement(self, run_id):
        return next(r for r in self.rows("opt_measurement__") if r["run_id"] == run_id)



class SelectionTest(SelectionBase):
    """What a run measures (concepts.md, "Selection"): `all` by default,
    `focus` for a candidate when asked and thick enough, `all` with the
    reason stored when not, and a confirm check of every question before
    the pull request when anything screened on focus was kept."""

    def test_focus_is_the_targets_holdout_stable_passes_and_a_seeded_dev_sample(self):
        wf = self.baseline_of_every_question()
        self.R("candidate", "--targets", "s00,s01,s02", "--title", "t")
        self.assertEqual(self.R("measure", "--select", "focus")[0], 0)
        members = self.expected_focus(wf)
        self.assertEqual(len(members), 17)
        self.assertEqual(self.only(self.runs()[-1]), members)
        self.assertEqual(self.runs()[-1][self.runs()[-1].index("--label") + 1], f"q-{wf}-2a-f")
        # Run b answers exactly run a's questions, from state.json, with no --select.
        self.assertEqual(self.state()["pending"]["members"], members)
        self.R("measure")
        self.assertEqual(self.only(self.runs()[-1]), members)
        self.R("check")
        row = self.measurement(f"q-{wf}-2b-f")
        self.assertEqual(row["selection"], "focus")
        self.assertEqual(json.loads(row["selection_params"]),
                         {"requested": "focus", "seed": wf, "members": 17, "targets": 3, "holdout": 7,
                          "dev_sample": 7, "baseline_check": 1})
        self.assertEqual(self.measurement(f"q-{wf}-1a")["selection"], "all")
        self.assertEqual(json.loads(self.measurement(f"q-{wf}-1a")["selection_params"]),
                         {"requested": "all", "members": 40})
        # Every candidate of the run gets the same guard: only its targets differ.
        guard = set(self.expected_focus(wf, ()))
        self.assertEqual((set(members), set(self.expected_focus(wf, ("s03",)))), (guard | set(self.MISS), guard | {"s03"}))

    def test_a_check_is_judged_on_its_selections_size(self):
        """One answer with no verdict is 1 of 17 on focus: more than 5%, so the
        check is INVALID. Of the 40 in the set it would have passed."""
        wf = self.baseline_of_every_question()
        self.R("candidate", "--targets", "s00,s01,s02", "--title", "t")
        self.fake.verdicts[f"q-{wf}-2a-f"] = {**self.fake.default, "s25": None}
        self.R("measure", "--select", "focus"), self.R("measure"), self.R("check")
        ck = {r["check_n"]: r for r in self.rows("opt_check__")}
        self.assertEqual((ck["1"]["cases"], ck["2"]["cases"]), ("40", "17"))
        self.assertEqual((ck["2"]["unscored"], ck["2"]["verdict"], ck["2"]["failed_test"]), ("1", "INVALID", "unscored"))

    def assert_fell_back(self, wf, n, reason):
        call = self.runs()[-1]
        self.assertIsNone(self.only(call))
        self.assertEqual(call[call.index("--label") + 1], f"q-{wf}-{n}a")
        row = self.measurement(f"q-{wf}-{n}a")
        self.assertEqual(row["selection"], "all")
        self.assertEqual(json.loads(row["selection_params"])["requested"], "focus")
        self.assertEqual(json.loads(row["selection_params"])["reason"], reason)
        self.assertIn("fell back to every question", self.err)

    def test_fewer_than_three_targets_fall_back_to_all(self):
        wf = self.baseline_of_every_question()
        self.R("candidate", "--targets", "s00,s01", "--title", "t")
        self.R("measure", "--select", "focus")
        self.assert_fell_back(wf, 2, "few_targets")
        # Run b may name focus again: the check keeps run a's selection.
        self.R("measure", "--select", "focus")
        self.assertIsNone(self.only(self.runs()[-1]))
        self.assertEqual(json.loads(self.measurement(f"q-{wf}-2b")["selection_params"])["reason"], "few_targets")

    def test_no_holdout_stable_pass_falls_back_to_all(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{wf}-1a"] = {**self.fake.default, **{f"s{i}": "no_match" for i in range(24, 32)}}
        self.R("measure"), self.R("measure"), self.R("check")
        self.R("candidate", "--targets", "s00,s01,s02", "--title", "t")
        self.R("measure", "--select", "focus")
        self.assert_fell_back(wf, 2, "no_holdout_stable_pass")

    def test_a_small_set_falls_back_to_all(self):
        self.fake.qids, self.fake.default = QIDS, {q: "match" for q in QIDS}
        (self.set / "cases.jsonl").write_text("".join(json.dumps({"qid": q, "split": "dev"}) + "\n" for q in QIDS))
        self.baseline()
        wf = self.state()["workflow"]
        self.R("candidate", "--targets", "q1,q2,q3", "--title", "t")
        self.R("measure", "--select", "focus")
        self.assert_fell_back(wf, 2, "small_set")

    def test_a_candidate_built_on_one_kept_on_all_falls_back_to_all(self):
        wf = self.baseline_of_every_question()
        self.R("candidate", "--targets", "s00,s01", "--title", "t")  # falls back: few targets
        self.R("measure", "--select", "focus"), self.R("measure"), self.R("check"), self.R("decide")
        self.R("candidate", "--targets", "s03,s04,s05", "--title", "t2")
        self.R("measure", "--select", "focus")
        self.assert_fell_back(wf, 3, "base_kept_on_all")
        # Nothing was screened on focus, so there is no confirm check: today's loop.
        self.R("measure"), self.R("check"), self.R("decide")
        self.assertEqual(self.R("pr", "--url", "https://x/pull/2")[0], 0)

    def test_focus_needs_the_baseline_check_and_no_quick(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        self.assertIn("baseline check", self.refused("measure", "--select", "focus"))
        self.assertIn("--quick", self.refused("measure", "--select", "all", "--quick"))

    def test_refusals_within_a_check(self):
        wf = self.baseline_of_every_question()
        self.R("candidate", "--targets", "s00,s01,s02", "--title", "t")
        self.R("measure", "--select", "focus")
        self.assertIn("same questions", self.refused("measure", "--select", "all"))
        self.assertIn("slices", self.refused("measure", "--slice", "half-a"))
        self.R("measure"), self.R("check")
        self.fake.accept_rc = 4
        self.R("decide")
        self.assertIn("--select is for a quality check", self.refused("measure", "--rerun", "--select", "all"))
        self.assertEqual(self.state()["workflow"], wf)

    def test_focus_in_a_measure_is_refused(self):
        self.baseline_of_every_question(task="measure-quality")
        self.assertIn("--select focus", self.refused("measure", "--select", "focus"))

    def test_focus_from_a_focus_base_without_the_baseline_is_refused(self):
        self.kept_on_focus()
        st = self.state()
        del st["origin"]
        (self.out / "state.json").write_text(json.dumps(st))
        self.R("candidate", "--targets", "s03,s04,s05", "--title", "t2")
        msg = self.refused("measure", "--select", "focus")
        self.assertIn("the base is", msg)
        self.assertIn("baseline check of every question", msg)

    def test_a_kept_focus_candidate_stacks_on_the_original_baseline(self):
        wf = self.kept_on_focus()
        self.R("candidate", "--targets", "s03,s04,s05", "--title", "t2")
        cid = f"{wf}_c2"
        base = {r["run_id"] for r in self.rows("opt_candidate_run__") if r["candidate_id"] == cid
                and r["role"] == "baseline"}
        self.assertEqual(base, {f"q-{wf}-1a", f"q-{wf}-1b"})
        self.R("measure", "--select", "focus")
        self.assertEqual(self.only(self.runs()[-1]), self.expected_focus(wf, ("s03", "s04", "s05")))
        self.R("measure"), self.R("check")
        self.fake.accept_rc = 4
        self.fake.accept_rerun = {"baseline": ["s03"], "candidate": ["s03"]}
        self.R("decide")
        for _ in range(3):
            self.R("measure", "--rerun")
        self.R("measure", "--rerun")
        self.assertIn("the published model, without any edit of this workflow run", self.err)
        rr = self.measurement(f"q-{wf}-c2r1b1")
        self.assertEqual((rr["selection"], json.loads(rr["selection_params"])), ("rerun", {"requested": "rerun", "members": 1}))
        for _ in range(2):
            self.R("measure", "--rerun")
        self.fake.accept_rc = 0
        self.R("decide")
        accept = [c for c in self.fake.calls if c[:2] == ["EVAL", "accept"]][-1]
        bases = [pathlib.Path(accept[i + 1]).name for i, w in enumerate(accept) if w == "--baseline"]
        self.assertEqual(bases, [f"q-{wf}-1a", f"q-{wf}-1b"] + [f"q-{wf}-c2r1b{i}" for i in (1, 2, 3)])

    def test_the_confirm_check_answers_every_question_before_the_pull_request(self):
        wf = self.kept_on_focus()
        self.assertIn("confirm check", self.refused("pr", "--url", "https://x/pull/9"))
        self.assertIn("every question", self.refused("measure", "--select", "focus"))
        self.R("measure")
        call = self.runs()[-1]
        self.assertIsNone(self.only(call))
        self.assertEqual(call[call.index("--label") + 1], f"q-{wf}-3a-k")
        self.assertIn("confirm", self.refused("candidate", "--targets", "s03,s04,s05", "--title", "t2"))
        self.R("measure"), self.R("check")
        row = self.measurement(f"q-{wf}-3a-k")
        self.assertEqual((row["role"], row["candidate_id"], row["draft"], row["selection"]),
                         ("candidate", f"{wf}_c1", "true", "all"))
        self.assertEqual(json.loads(row["selection_params"])["confirm"], [f"{wf}_c1"])
        links = {(r["run_id"], r["role"]) for r in self.rows("opt_candidate_run__")}
        self.assertIn((f"q-{wf}-3a-k", "confirm"), links)
        ck = {r["check_n"]: r for r in self.rows("opt_check__")}
        self.assertEqual((ck["3"]["cases"], ck["3"]["role"]), ("40", "candidate"))
        self.assertEqual(self.state()["candidates"]["1"]["check"], 2)  # its own check stays the focus one
        self.fake.accept_rules = {"no regression": {"ok": True, "detail": "none"}}
        self.R("decide")
        accept = [c for c in self.fake.calls if c[:2] == ["EVAL", "accept"]][-1]
        names = lambda flag: [pathlib.Path(accept[i + 1]).name for i, w in enumerate(accept) if w == flag]  # noqa: E731
        self.assertEqual((names("--run"), names("--baseline")),
                         ([f"q-{wf}-3a-k", f"q-{wf}-3b-k"], [f"q-{wf}-1a", f"q-{wf}-1b"]))
        self.assertIn("--final", accept)
        self.assertEqual(accept[accept.index("--targets") + 1], "s00,s01,s02")
        self.assertEqual(self.state()["confirm"]["decided"], "confirmed")
        self.assertEqual(self.R("pr", "--url", "https://x/pull/9")[0], 0)

    def test_a_regression_at_the_confirm_check_rejects_every_kept_edit(self):
        wf = self.kept_on_focus()
        self.R("measure"), self.R("measure"), self.R("check")
        self.fake.accept_rc = 1
        self.fake.accept_rules = {"no regression": {"ok": False, "detail": "s07 (2 of 2 candidate attempts failed)"}}
        self.R("decide")
        events = {(r["candidate_id"], r["event"]): r for r in self.rows("opt_candidate_event__")}
        self.assertEqual(events[(f"{wf}_c1", "rejected")]["reason"], "no_regression")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "rejected")
        self.assertIn("no candidate is kept", self.refused("pr", "--url", "https://x/pull/9"))

    def test_an_invalid_confirm_check_decides_nothing_and_is_measured_again(self):
        wf = self.kept_on_focus()
        self.fake.doubted[f"q-{wf}-3a-k"] = ["s05", "s06", "s07"]
        for side in "ab":
            self.fake.verdicts[f"q-{wf}-3{side}-k"] = {**self.fake.default, "s05": "no_match", "s06": "no_match",
                                                       "s07": "no_match"}
        self.R("measure"), self.R("measure"), self.R("check")
        self.assertIn("INVALID", self.refused("decide"))
        self.R("measure")
        call = self.runs()[-1]
        self.assertEqual(call[call.index("--label") + 1], f"q-{wf}-4a-k")

    def test_resume_rebuilds_a_half_measured_focus_check_from_stored_rows(self):
        wf = self.baseline_of_every_question()
        self.R("candidate", "--targets", "s00,s01,s02", "--title", "t")
        self.R("measure", "--select", "focus")
        members = self.state()["pending"]["members"]
        stored = self.tmp / "stored"
        shutil.copytree(self.out, stored)
        names = self.tmp / "tables.txt"
        names.write_text("\n".join(self.tables()) + "\n")
        shutil.rmtree(self.work / "runs" / f"q-{wf}-2a-f")
        shutil.rmtree(self.out)
        self.R("begin", "--resume", wf, "--tables", str(names), "--target", TARGET, "--rows", str(stored))
        p = self.state()["pending"]
        self.assertEqual((p["selection"], p["members"]), ("focus", members))
        self.assertEqual(self.state()["candidates"]["1"]["targets"], ["s00", "s01", "s02"])  # from the stored rows
        self.R("measure")
        self.assertEqual(self.only(self.runs()[-1]), members)
        self.assertEqual(self.runs()[-1][self.runs()[-1].index("--label") + 1], f"q-{wf}-2b-f")
        self.R("check")
        ck = {r["check_n"]: r for r in self.rows("opt_check__")}
        self.assertEqual(ck["2"]["cases"], "17")

    def test_resume_knows_a_kept_focus_edit_needs_its_confirm_check(self):
        wf = self.kept_on_focus()
        names = self.tmp / "tables.txt"
        names.write_text("\n".join(self.tables()) + "\n")
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", wf, "--tables", str(names), "--target", TARGET)
        st = self.state()
        self.assertEqual((st["origin"]["check"], st["focus_used"], st["candidates"]["1"]["selection"]), (1, True, "focus"))
        self.assertIn("confirm check", self.refused("pr", "--url", "https://x/pull/9"))
        self.R("measure")
        self.assertEqual(self.runs()[-1][self.runs()[-1].index("--label") + 1], f"q-{wf}-3a-k")


class SelectionHistoryTest(SelectionBase):
    """The history model's selection numbers, run in DuckDB on the rows R wrote."""

    def setUp(self):
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        super().setUp()

    def sql(self, name: str, select: str) -> list[dict]:
        parts = {t: [f"read_csv('{f}', all_varchar = true)" for f in sorted(self.out.glob(f"{record.PREFIX}{t}__*.csv"))]
                 for t in record.SCHEMA}
        body = history_model.sources(parts, TARGET)[name]
        r = subprocess.run(["duckdb", "-json", "-c", f"select {select} from ({body}) x"], capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        return json.loads(r.stdout or "[]")

    def test_the_recently_asked_headline_is_holdout_and_test_only(self):
        wf = self.baseline_of_every_question(task="measure-quality")
        now = record.utcnow()
        at = lambda days: (now - datetime.timedelta(days=days)).isoformat(timespec="seconds")  # noqa: E731
        ask = lambda q, n, users, days=1: {"target": TARGET, "qid": q, "sample_id": "s1", "workflow_run_id": wf,  # noqa: E731
                                           "asks": n, "users": users, "first_seen": at(days + 1), "last_seen": at(days)}
        with contextlib.redirect_stdout(io.StringIO()):
            record.write(self.out, "case_ask", "manual", [
                ask("s24", 3, 2),  # holdout, failed run b: not passed
                ask("s25", 2, 1), ask("s32", 1, 1),  # holdout and test, passed both runs
                ask("s05", 4, 3),  # dev: in the all-splits figure only
                ask("s33", 9, 9, days=20)])  # asked before the window
            record.write(self.out, "log_sample", "manual", [{
                "sample_id": "s1", "workflow_run_id": wf, "target": TARGET, "log_kind": "questions",
                "question_source": "logs", "window_start": at(7), "window_end": at(0), "asks": 20}])
        (row,) = self.sql("recently_asked", "*")
        self.assertEqual((row["n"], row["passed"], row["all_n"], row["all_passed"], row["test_n"], row["test_passed"]),
                         (3, 2, 4, 3, 1, 1))
        low, high = record.wilson(2, 3)
        self.assertAlmostEqual(row["low"], low)
        self.assertAlmostEqual(row["high"], high)
        self.assertAlmostEqual(row["share_of_window_asks"], (3 + 2 + 1) / 20)
        self.assertAlmostEqual(row["users_rate"], 2 / 4)  # s25 and s32's people, of every holdout and test asker
        self.assertEqual(row["window_days"], history_model.RECENT_DAYS)

    def test_with_no_asks_the_view_has_no_headline(self):
        self.baseline_of_every_question(task="measure-quality")
        (row,) = self.sql("recently_asked", "n, window_asks")
        self.assertEqual((row["n"], row["window_asks"]), (0, None))

    def test_an_old_row_with_no_selection_reads_as_all(self):
        wf = self.baseline_of_every_question(task="measure-quality")
        with contextlib.redirect_stdout(io.StringIO()):
            record.write(self.out, "measurement", "old", [{"run_id": "old-run", "workflow_run_id": wf, "target": TARGET,
                                                          "kind": "quality"}])
        got = {r["run_id"]: r["selection"] for r in self.sql("measurement_totals", "run_id, selection")}
        self.assertEqual((got["old-run"], got[f"q-{wf}-1a"]), ("all", "all"))

    def test_a_fallback_reads_back_in_words(self):
        wf = self.baseline_of_every_question()
        self.R("candidate", "--targets", "s00,s01", "--title", "t")
        self.R("measure", "--select", "focus")
        got = {r["run_id"]: r for r in self.sql("measurement_totals", "run_id, selection, selection_requested, "
                                                "selection_reason, selection_reason_label, selection_members")}
        self.assertEqual({k: v for k, v in got[f"q-{wf}-2a"].items() if k != "run_id"},
                         {"selection": "all", "selection_requested": "focus", "selection_reason": "few_targets",
                          "selection_reason_label": record.FALLBACK_LABEL["few_targets"], "selection_members": 40})
        self.assertEqual((got[f"q-{wf}-1a"]["selection_requested"], got[f"q-{wf}-1a"]["selection_reason"]), ("all", None))

    def test_a_focus_candidates_effect_counts_the_same_questions_on_both_sides(self):
        wf = self.kept_on_focus()
        cid = f"{wf}_c1"
        (c,) = self.sql("candidate_status", "base_a::int as base_a, cand_a::int as cand_a, out_of::int as out_of, "
                                             "screened_on_focus, effect_from")
        # 17 focus questions: 14 passed on the baseline (the 3 targets failed), all 17 with the edit.
        self.assertEqual((c["base_a"], c["cand_a"], c["out_of"], c["screened_on_focus"], c["effect_from"]),
                         (14, 17, 17, "true", "candidate"))  # the DuckDB CLI writes a boolean as text
        self.R("measure"), self.R("measure"), self.R("check")
        (c,) = self.sql("candidate_status", "candidate_id, effect_from, effect_before::int as effect_before, "
                                             "effect_before_of::int as effect_before_of, effect_after::int as effect_after, "
                                             "effect_after_of::int as effect_after_of")
        self.assertEqual((c["candidate_id"], c["effect_from"], c["effect_before"], c["effect_before_of"],
                          c["effect_after"], c["effect_after_of"]), (cid, "confirm_check", 36, 40, 40, 40))  # the lower baseline try: 36
        label = {r["run_id"]: r["label"] for r in self.sql("measurement_totals", "run_id, label")}
        self.assertIn("every kept edit (through candidate 1) on every question", label[f"q-{wf}-3a-k"])
        self.assertIn("focus questions", label[f"q-{wf}-2a-f"])
        sel = {r["check_n"]: r["selection"] for r in self.sql("check_labelled", "check_n, selection")}
        self.assertEqual(sel, {1: "all", 2: "focus", 3: "all"})  # a run's quality range reads the `all` checks
        tl = [r["label"] for r in self.sql("timeline", "label") if r["label"].startswith("Compared")]
        self.assertIn("Compared the two tries on every kept edit, on every question (the confirm check)", tl)

    def test_the_set_page_counts_the_asks_of_each_window(self):
        wf = self.baseline_of_every_question(task="measure-quality")
        with contextlib.redirect_stdout(io.StringIO()):
            record.write(self.out, "log_sample", "manual", [{
                "sample_id": "s1", "workflow_run_id": wf, "target": TARGET, "log_kind": "questions",
                "question_source": "logs", "window_start": "2026-11-24", "window_end": "2026-12-01", "asks": 20}])
            record.write(self.out, "case_ask", "manual", [
                {"target": TARGET, "qid": q, "sample_id": "s1", "workflow_run_id": wf, "asks": n, "users": 1}
                for q, n in (("s01", 3), ("s30", 4))])
        (w,) = self.sql("log_samples", "sample_id, stored_questions_asked, stored_asks")
        self.assertEqual((w["stored_questions_asked"], w["stored_asks"]), (2, 7))


class StepsTest(Base):
    def test_exec_diagnose_records_issues_and_exit_codes(self):
        self.baseline()
        wf = self.state()["workflow"]
        self.R("exec", "--", "EVAL", "diagnose", "--set", str(self.set), "--run", f"q-{wf}-1a")
        issues = self.rows("opt_issue__")
        self.assertEqual({(r["qid"], r["code"]) for r in issues}, {("q1", "model_gap"), ("q2", "model_gap")})
        self.fake.rc_for["false"] = 2
        self.assertEqual(self.R("exec", "--", "false")[0], 2)
        ended = [r for r in self.rows("opt_step__") if r["event"] == "ended"]
        self.assertEqual(ended[-1]["reason"], "exit 2")
        self.fake.rc_for["slow"] = 3
        seq = self.state()["seq"]
        self.assertEqual(self.R("exec", "--", "slow")[0], 3)
        self.assertNotIn(f"opt_step__{wf}_{seq}_e", self.tables())

    def test_sample_logs_pick_then_keys(self):
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        logs, rows = self.tmp / "logs", self.tmp / "q.json"
        rows.write_text("[]")
        self.R("sample-logs", "pick", "--rows", str(rows), "--since", "2026-11-24", "--until", "2026-12-01",
               "--logs", str(logs))
        (ls,) = self.rows("opt_log_sample__")
        self.assertEqual((ls["asks"], ls["no_text"], ls["log_kind"], ls["window_end"]),
                         ("12", "3", "questions", "2026-12-01"))
        self.fake.rc_for["derive_keys"] = 3
        self.assertEqual(self.R("sample-logs", "keys", "--logs", str(logs))[0], 3)
        self.assertEqual(len((self.set / "cases.jsonl").read_text().splitlines()), len(QIDS))
        del self.fake.rc_for["derive_keys"]
        self.assertEqual(self.R("sample-logs", "keys", "--logs", str(logs))[0], 0)
        self.assertEqual(len((self.set / "cases.jsonl").read_text().splitlines()), len(QIDS) + 3)
        self.assertIn("import_cases.py", " ".join(self.fake.calls[-2]))
        self.assertIn("--stamp", self.fake.calls[-2])
        # Then the one writer of golden.status: a refusal key needs no truth
        # server to be verified, so a set from the logs scores those at once.
        self.assertIn("verify_goldens.py", " ".join(self.fake.calls[-1]))
        self.assertIn("--promote", self.fake.calls[-1])
        derive = [c for c in self.fake.calls if c[:2] == ["SCRIPT", "derive_keys.py"]]
        self.assertNotIn("--mcp-url", derive[-1])  # no eval.toml: derive_keys keeps its default
        self.assertNotIn("--truth-url", derive[-1])

    def test_new_keys_are_stored_verified_only_when_promoted(self):
        """A key both derivations agreed on is stored verified; any other
        needs review. The new cases, their goldens and their asks are stored."""
        import derive_keys
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        logs, rows = self.tmp / "logs", self.tmp / "q.json"
        rows.write_text("[]")
        self.R("sample-logs", "pick", "--rows", str(rows), "--logs", str(logs), "--until", "2026-12-01")
        self.R("sample-logs", "keys", "--logs", str(logs))
        q1, q2, q3 = (derive_keys.qid_of(q) for q in ("how many?", "how many in 2030?", "which is best?"))
        cases = {r["qid"]: r for r in self.rows("opt_case__")}
        self.assertEqual(set(cases), {q1, q2, q3})  # never the duplicate of q1 already in the set
        self.assertEqual({r["state"] for r in cases.values()}, {"selected"})
        goldens = {r["qid"]: r for r in self.rows("opt_golden__")}
        self.assertEqual({q: g["status"] for q, g in goldens.items()}, {q1: "needs_review", q2: "verified"})
        self.assertEqual(json.loads(goldens[q1]["value_json"]), {"n": 7})
        asks = {r["qid"]: r for r in self.rows("opt_case_ask__")}
        self.assertEqual(set(asks), {q1, q2, q3})
        self.assertEqual(asks[q1]["sample_id"], self.state()["sample_id"])
        self.assertEqual((asks[q1]["asks"], asks[q1]["users"]), ("5", "2"))

    def test_pick_stores_the_asks_of_questions_the_set_already_holds(self):
        """A covered group is asked again: its asks are stored as case_ask
        rows of this sample, groups that matched one question added up, so
        "asked in this window" is true of questions already in the set."""
        self.fake.covered = [
            {"qid": "q3", "asks": 4, "users": 2, "first_seen": "2026-11-26", "last_seen": "2026-11-29"},
            {"qid": "q3", "asks": 1, "users": 1, "first_seen": "2026-11-24", "last_seen": "2026-11-27"},
            {"qid": "q5", "asks": 2, "users": 1, "first_seen": "2026-11-28", "last_seen": "2026-11-28"}]
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        logs, rows = self.tmp / "logs", self.tmp / "q.json"
        rows.write_text("[]")
        self.R("sample-logs", "pick", "--rows", str(rows), "--logs", str(logs), "--until", "2026-12-01")
        sid = self.state()["sample_id"]
        asks = {r["qid"]: r for r in self.rows(f"opt_case_ask__{sid}_cov")}
        self.assertEqual({q: (r["asks"], r["users"], r["first_seen"], r["last_seen"], r["sample_id"])
                          for q, r in asks.items()},
                         {"q3": ("5", "2", "2026-11-24", "2026-11-29", sid),
                          "q5": ("2", "1", "2026-11-28", "2026-11-28", sid)})

    def test_keys_are_stored_when_the_seal_fails_the_first_time(self):
        """A seal that fails after the cases reached <set> leaves them to
        store: the next `keys` stores them, and does not store them twice."""
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        logs, rows = self.tmp / "logs", self.tmp / "q.json"
        rows.write_text("[]")
        self.R("sample-logs", "pick", "--rows", str(rows), "--logs", str(logs), "--until", "2026-12-01")
        def failing(words, *args, **kw):
            if len(words) > 1 and str(words[1]).endswith("import_cases.py"):
                return 1, ""
            return self.fake(words, *args, **kw)
        record.call = failing
        self.assertEqual(self.R("sample-logs", "keys", "--logs", str(logs))[0], 1)
        self.assertEqual(self.rows("opt_case__"), [])
        record.call = self.fake
        self.assertEqual(self.R("sample-logs", "keys", "--logs", str(logs))[0], 0)
        self.assertEqual(len(self.rows("opt_case__")), 3)
        self.assertEqual(self.state()["keys_to_store"], [])

    def test_resume_keeps_the_sample_and_the_next_set_batch(self):
        """After a move to a new machine, new cases still name their log
        sample, and their batch does not reuse a stored table's name."""
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        logs, rows = self.tmp / "logs", self.tmp / "q.json"
        rows.write_text("[]")
        self.R("sample-logs", "pick", "--rows", str(rows), "--logs", str(logs), "--until", "2026-12-01")
        self.R("sample-logs", "keys", "--logs", str(logs))
        before = self.state()
        names = self.tmp / "tables.txt"
        names.write_text("\n".join(self.tables()) + "\n")
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", before["workflow"], "--tables", str(names), "--target", TARGET)
        after = self.state()
        self.assertEqual((after["sample_id"], after["set_rows_n"]), (before["sample_id"], 1))

    def test_sample_logs_keys_use_the_sets_mcp_url(self):
        # On a laptop the model's MCP is not the box's 4040: a key deriver
        # pointed at the wrong port derives nothing.
        (self.set / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "p"\n'
                                            'mcp_url = "http://127.0.0.1:5740/mcp"\n')
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        logs, rows = self.tmp / "logs", self.tmp / "q.json"
        rows.write_text("[]")
        self.R("sample-logs", "pick", "--rows", str(rows), "--since", "2026-11-24", "--until", "2026-12-01",
               "--logs", str(logs))
        self.R("sample-logs", "keys", "--logs", str(logs))
        (derive,) = [c for c in self.fake.calls if c[:2] == ["SCRIPT", "derive_keys.py"]]
        self.assertEqual(derive[derive.index("--mcp-url") + 1], "http://127.0.0.1:5740/mcp")

    def test_sample_logs_keys_derive_on_the_truth_model(self):
        """With a [truth] server and a truthPackage, keys are derived on the
        truth model in <target>-opt, never through the model server."""
        (self.set / "eval.toml").write_text(
            '[model]\nenvironment = "box"\npackage = "p"\nmcp_url = "http://127.0.0.1:4040/mcp"\n'
            '[truth]\nenvironment = "demo"\npublisher = "https://data.example"\n')
        (self.set / "set.json").write_text(json.dumps({"truthPackage": "p-opt", "truthModel": "truth/truth.malloy"}))
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        logs, rows = self.tmp / "logs", self.tmp / "q.json"
        rows.write_text("[]")
        self.R("sample-logs", "pick", "--rows", str(rows), "--logs", str(logs), "--until", "2026-12-01")
        self.R("sample-logs", "keys", "--logs", str(logs))
        (derive,) = [c for c in self.fake.calls if c[:2] == ["SCRIPT", "derive_keys.py"]]
        flag = lambda f: derive[derive.index(f) + 1]  # noqa: E731
        self.assertEqual((flag("--truth-url"), flag("--truth-environment"), flag("--truth-package"),
                          flag("--truth-model")), ("https://data.example", "demo", "p-opt", "truth/truth.malloy"))
        self.assertNotIn("--mcp-url", derive)


class RoleTest(Base):
    def test_roles_are_inferred(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure")
        self.R("measure")
        self.R("check")
        self.R("decide")
        self.R("pr", "--url", "https://x/pull/3")
        wf = self.state()["workflow"]
        self.R("candidate-status", "--candidate", f"{wf}_c1", "--merged", "--version", "1.1.0")
        self.R("candidate-status", "--candidate", f"{wf}_c1", "--published", "--version", "1.1.0")
        self.R("measure", "--confirm", "1")
        self.R("measure")
        self.R("check")
        roles = {r["check_n"]: r["role"] for r in self.rows("opt_check__")}
        self.assertEqual(roles, {"1": "baseline", "2": "candidate", "3": "confirm"})
        self.assertIn("confirmed", {r["event"] for r in self.rows("opt_candidate_event__")})
        # A second workflow run in the same minute would reuse the id: refused.
        self.assertIn("this minute", self.refused("begin", "--task", "measure-quality", "--target", TARGET,
                                                  "--new"))

    def test_plain_measure_has_no_role(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        (m,) = self.rows("opt_measurement__")
        self.assertEqual((m["role"], m["side"], m["check_n"]), ("", "a", "1"))

    def test_sample_logs_leads_into_measure_quality(self):
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("end")
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertEqual(self.state()["workflow"], wf)
        self.assertEqual(len(self.rows("opt_workflow__")), 1)


class LatencyTest(Base):
    def test_a_latency_run_needs_no_quality_set(self):
        """A hosted latency run pulls no set: <set> holds no cases, goldens
        or set.json, and the workload comes from the logs."""
        for f in ("cases.jsonl", "slices.json", "workload.jsonl"):
            (self.set / f).unlink()
        wl = self.tmp / "workload.jsonl"
        wl.write_text("{}\n")
        self.R("begin", "--task", "measure-latency", "--target", TARGET, "--origin", "hosted")
        self.assertEqual(self.R("measure", "--workload", str(wl))[0], 0)
        self.assertEqual(len(self.rows("opt_timing__")), 3)

    def test_dry_walk_to_predict_and_pr(self):
        self.R("begin", "--task", "improve-latency", "--target", TARGET, "--origin", "hosted")
        wf = self.state()["workflow"]
        self.assertIn("no baseline replay", self.refused("candidate", "--option", "o1", "--title", "t"))
        self.R("measure")
        self.assertEqual(self.state()["baseline_replay"], f"l-{wf}-1")
        replay = next(c for c in self.fake.calls if c[:2] == ["EVAL", "query-replay"])
        self.assertIn("--cold", replay)
        self.assertNotIn("--baseline", replay)
        sim = self.tmp / "sim1"
        sim.mkdir()
        (sim / "options.csv").write_text("option,kind,usd_per_day,build_bytes,warehouse_bytes_per_day\n"
                                         "o1,materialize,1.5,2500000,9000000\n")
        (sim / "predictions.csv").write_text(
            "option,qid,source,count,bytes,before_ms,predicted_ms,covered,table,why_not\n"
            "o1,wl-1,orders,4,0,1200.0,300.0,yes,orders_stored,\n"
            "o1,wl-2,users,1,52000,800.0,800.0,no,,another source\n")
        self.R("options", "--simulation", str(sim))
        (o,) = self.rows("opt_option__")
        self.assertEqual((o["run_id"], o["usd_per_day"]), (f"l-{wf}-1", "1.5"))
        # What a refresh costs the warehouse is stored in bytes.
        self.assertEqual((o["build_bytes"], o["warehouse_bytes_per_day"]), ("2500000", "9000000"))
        # Each option's forecast for each replayed row: what the app's page of one row reads.
        covered, not_covered = self.rows("opt_option_query__")
        self.assertEqual((covered["simulation_id"], covered["option"], covered["query_id"], covered["covered"],
                          covered["before_ms"], covered["predicted_ms"], covered["stored_table"], covered["times_run"]),
                         ("sim1", "o1", "wl-1", "true", "1200.0", "300.0", "orders_stored", "4"))
        self.assertEqual((not_covered["covered"], not_covered["why_not"], not_covered["bytes"]),
                         ("false", "another source", "52000"))
        self.assertIn("names the simulated option", self.refused("candidate", "--title", "t"))
        self.R("candidate", "--option", "o1", "--title", "t")
        self.assertIn("not measured before it is published", self.refused("measure"))
        self.assertIn("kept (quality) or predicted", self.refused("pr", "--url", "u"))
        self.R("predict", "--metric", "p95_ms", "--before", "2600", "--after", "300", "--basis", "predicted")
        # A hosted run opens no pull request for the target: the candidate
        # stays proposed, with its prediction, for a person to publish.
        said = self.refused("pr", "--url", "https://x/pull/9")
        self.assertIn("publish_package there merges and publishes at once", said)
        self.assertIn("the candidate stays proposed", said)
        ev = {r["event"]: r for r in self.rows("opt_candidate_event__")}
        self.assertEqual((ev["predicted"]["metric"], ev["predicted"]["basis"]), ("p95_ms", "predicted"))
        self.assertEqual(set(ev), {"open", "predicted"})
        # A person publishes it from the draft, with no pull request between.
        self.R("candidate-status", "--candidate", f"{wf}_c1", "--published", "--version", "2")
        self.R("end")

    def test_confirm_replay_against_the_baseline(self):
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("measure")
        self.R("candidate", "--option", "o1", "--title", "t")
        self.R("predict", "--metric", "total_ms", "--before", "600", "--after", "300", "--basis", "predicted")
        self.R("pr", "--url", "https://x/pull/9")
        self.R("candidate-status", "--candidate", f"{wf}_c1", "--merged", "--version", "2")
        self.R("candidate-status", "--candidate", f"{wf}_c1", "--published", "--version", "2")
        self.R("end")
        later = record.utcnow() + datetime.timedelta(days=1)
        record.utcnow = lambda: later
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.assertNotEqual(self.state()["workflow"], wf)
        self.R("measure", "--confirm", f"{wf}_c1")
        last = [c for c in self.fake.calls if c[:2] == ["EVAL", "query-replay"]][-1]
        self.assertEqual(last[last.index("--baseline") + 1], f"l-{wf}-1")
        self.assertIn("confirmed", {r["event"] for r in self.rows("opt_candidate_event__")})
        self.assertIn("confirm", {r["role"] for r in self.rows("opt_candidate_run__")})

    def test_a_dry_run_that_could_not_check_is_recorded_with_the_prediction(self):
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        self.R("measure")
        self.R("candidate", "--option", "o1", "--title", "t")
        self.assertEqual(self.R("predict", "--metric", "p95_ms", "--before", "1200", "--after", "700",
                                "--basis", "predicted", "--dry-run", "not_checkable")[0], 0)
        (ev,) = [r for r in self.rows("opt_candidate_event__") if r["event"] == "predicted"]
        self.assertEqual(ev["dry_run"], "not_checkable")

    def test_a_candidate_can_take_an_earlier_runs_baseline_of_the_same_model(self):
        from unittest import mock
        (self.set / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "%s"\n'
                                            'publisher = "http://box"\n' % TARGET)
        old = self.work / "runs" / "l-old-1"
        old.mkdir(parents=True)
        (old / "run.json").write_text(json.dumps({"phase": "query-replay", "status": "complete",
                                                  "started": "2026-12-01T10:00:00+00:00",
                                                  "packageVersion": {"id": "1.0.0", "contentHash": "h1"}}))
        record.utcnow = lambda: datetime.datetime(2026, 12, 3, 10, 0, tzinfo=datetime.timezone.utc)
        watch = {"enabled": True, "environmentName": "e"}
        with mock.patch.object(record.publisher_rest, "get_json", lambda b, p, timeout=30: watch), \
                mock.patch.object(record.publisher_rest, "package_version",
                                  lambda b, e, p: {"id": "1.0.0", "contentHash": "h1"}):
            self.R("begin", "--task", "improve-latency", "--target", TARGET)
            self.assertIn("there is no baseline replay", self.refused("candidate", "--option", "o1", "--title", "t"))
            self.assertEqual(self.R("candidate", "--option", "o1", "--title", "t",
                                    "--baseline-replay", "l-old-1")[0], 0)
        self.assertIn("2 day(s) old, the same model content", self.err)
        self.assertEqual(self.state()["candidates"]["1"]["baseline"], "l-old-1")
        self.R("reject", "--reason", "other")
        with mock.patch.object(record.publisher_rest, "get_json", lambda b, p, timeout=30: watch), \
                mock.patch.object(record.publisher_rest, "package_version",
                                  lambda b, e, p: {"id": "1.1.0", "contentHash": "h2"}):
            self.assertIn("another model", self.refused("candidate", "--option", "o2", "--title", "t",
                                                        "--baseline-replay", "l-old-1"))

    def test_a_new_replay_of_an_unpublished_package_is_labelled_local(self):
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.R("measure")
        parts = {t: [f"read_csv('{f}', all_varchar = true)" for f in sorted(self.out.glob(f"{record.PREFIX}{t}__*.csv"))]
                 for t in record.SCHEMA}
        body = history_model.sources(parts, TARGET)["measurement_labelled"]
        r = subprocess.run(["duckdb", "-list", "-noheader", "-c", f"select label, host, published from ({body})"],
                           capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(r.stdout.strip(), "local 0.2.4, not published · replay|host.example:443|false")

    def test_options_says_what_it_recorded_and_what_comes_next(self):
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        self.R("measure")
        sim = self.tmp / "sim-x"
        sim.mkdir()
        (sim / "options.csv").write_text("option,kind\n")
        self.assertIn("no options", self.refused("options", "--simulation", str(sim)))
        (sim / "options.csv").write_text("option,kind\nbaseline,none\nall,materialize\n")
        self.assertEqual(self.R("options", "--simulation", str(sim))[0], 0)
        self.assertIn("# recorded 2 options from sim-x (baseline, all)", self.err)
        self.assertIn("R candidate --option <name>", self.err)

    def test_an_unversioned_baseline_is_compared_by_the_servers_source_hash(self):
        from unittest import mock
        (self.set / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "%s"\n'
                                            'publisher = "http://box"\n' % TARGET)
        old = self.work / "runs" / "l-old-1"
        old.mkdir(parents=True)
        meta = {"phase": "query-replay", "status": "complete", "started": "2026-12-01T10:00:00+00:00",
                "packageVersion": {"id": None, "contentHash": None, "baseVersion": "0.2.4"},
                "packageSha": "s1"}
        (old / "run.json").write_text(json.dumps(meta))
        record.utcnow = lambda: datetime.datetime(2026, 12, 3, 10, 0, tzinfo=datetime.timezone.utc)
        watch = {"enabled": True, "environmentName": "e"}

        def served(sha):
            return (mock.patch.object(record.publisher_rest, "get_json", lambda b, p, timeout=30: watch),
                    mock.patch.object(record.publisher_rest, "package_version",
                                      lambda b, e, p: {"id": None, "contentHash": None}),
                    mock.patch.object(record.publisher_rest, "package_identity",
                                      lambda b, e, p: {"sourceContentSha": sha} if sha else {}))
        a, b, c = served("s1")
        with a, b, c:
            self.R("begin", "--task", "improve-latency", "--target", TARGET)
            self.assertEqual(self.R("candidate", "--option", "o1", "--title", "t",
                                    "--baseline-replay", "l-old-1")[0], 0)
        self.assertIn("2 day(s) old, the same model content", self.err)
        self.R("reject", "--reason", "other")
        a, b, c = served("s2")
        with a, b, c:
            self.assertIn("another model", self.refused("candidate", "--option", "o2", "--title", "t",
                                                        "--baseline-replay", "l-old-1"))
        # A replay that recorded no hash says why it cannot be compared, and what to do.
        del meta["packageSha"]
        (old / "run.json").write_text(json.dumps(meta))
        a, b, c = served("s1")
        with a, b, c:
            self.assertEqual(self.R("candidate", "--option", "o3", "--title", "t",
                                    "--baseline-replay", "l-old-1")[0], 0)
        self.assertIn("l-old-1 recorded no hash of the model it replayed", self.err)
        self.assertIn("If the model changed since", self.err)

    def test_a_confirm_beside_another_package_replays_both_now(self):
        # A candidate published as a test package on a staging host, and the
        # untouched package on the same host, replayed side by side.
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("measure")
        self.R("candidate", "--option", "o1", "--title", "t")
        self.R("predict", "--metric", "total_ms", "--before", "600", "--after", "300", "--basis", "predicted")
        self.R("candidate-status", "--candidate", f"{wf}_c1", "--published", "--version", "2")
        self.R("end")
        record.utcnow = lambda: datetime.datetime(2030, 1, 1)
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.assertIn("--baseline-package", self.refused("measure", "--baseline-package", "x"))
        self.R("measure", "--confirm", f"{wf}_c1", "--baseline-package", TARGET, "--baseline-version", "1")
        replays = [c for c in self.fake.calls if c[:2] == ["EVAL", "query-replay"]][-2:]
        base, conf = replays
        self.assertEqual((base[base.index("--package") + 1], base[base.index("--target-version") + 1]),
                         (TARGET, "1"))
        self.assertEqual(conf[conf.index("--baseline") + 1], base[base.index("--label") + 1])
        roles = {r["run_id"]: r["role"] for r in self.rows("opt_measurement__")}
        self.assertEqual(roles[base[base.index("--label") + 1]], "baseline")
        self.assertIn("confirmed", {r["event"] for r in self.rows("opt_candidate_event__")})

    def test_a_candidate_published_as_its_own_package_is_replayed_there(self):
        # The candidate is a test package beside the untouched one: the
        # confirm replays the test package and the baseline replays the
        # untouched one, even when a --package also comes after `--`.
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("measure")
        self.R("candidate", "--option", "o1", "--title", "t")
        self.R("predict", "--metric", "total_ms", "--before", "600", "--after", "300", "--basis", "predicted")
        self.R("candidate-status", "--candidate", f"{wf}_c1", "--published", "--version", "2")
        self.R("end")
        record.utcnow = lambda: datetime.datetime(2030, 1, 1)
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.assertIn("--candidate-package", self.refused("measure", "--candidate-package", "x"))
        test_pkg = f"{TARGET}_test"
        self.R("measure", "--confirm", f"{wf}_c1", "--baseline-package", TARGET,
               "--candidate-package", test_pkg, "--candidate-version", "2",
               "--", "--package", "stray", "--target-version", "9", "--repeats", "5")
        base, conf = [c for c in self.fake.calls if c[:2] == ["EVAL", "query-replay"]][-2:]

        def last(words, f):
            return [words[i + 1] for i, w in enumerate(words[:-1]) if w == f][-1:] or [None]
        self.assertEqual((last(base, "--package")[0], last(base, "--target-version")[0]), (TARGET, None))
        self.assertEqual((last(conf, "--package")[0], last(conf, "--target-version")[0]), (test_pkg, "2"))
        # Every other flag after `--` still reaches both replays.
        self.assertEqual((last(base, "--repeats")[0], last(conf, "--repeats")[0]), ("5", "5"))
        pkgs = {r["run_id"]: r["package"] for r in self.rows("opt_measurement__")}
        self.assertEqual((pkgs[last(base, "--label")[0]], pkgs[last(conf, "--label")[0]]), (TARGET, test_pkg))
        # Where each ran, and whether its version was published (a version pinned by id is).
        got = {r["run_id"]: (r["host"], r["environment"], r["published"]) for r in self.rows("opt_measurement__")}
        self.assertEqual(got[last(conf, "--label")[0]], ("host.example:443", "stg", "true"))
        self.assertEqual(got[last(base, "--label")[0]], ("host.example:443", "stg", "false"))

    def confirm(self, compare, status="complete", served=None, summary=None):
        """A candidate published, then its confirm replay, whose comparison
        with the baseline is `compare`. Returns the candidate's events."""
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("measure")
        self.R("candidate", "--option", "fastest", "--title", "store the source")
        self.R("predict", "--metric", "p95_ms", "--before", "2600", "--after", "300", "--basis", "predicted")
        self.R("candidate-status", "--candidate", f"{wf}_c1", "--published", "--version", "2", "--target", TARGET)
        self.R("end")
        later = record.utcnow() + datetime.timedelta(days=1)
        record.utcnow = lambda: later
        self.R("begin", "--task", "measure-latency", "--target", TARGET)

        def with_compare(words, *args, **kw):
            got = self.fake(words, *args, **kw)
            if words[:2] == ["EVAL", "query-replay"]:
                d = self.fake.work / "runs" / words[words.index("--label") + 1]
                (d / "summary.json").write_text(json.dumps({"compare": compare, **(summary or {})}))
                if served is not None:
                    # What answered each query: `served` maps a qid to a path report's kind.
                    rows = [json.loads(l) for l in (d / "results.jsonl").read_text().splitlines()]
                    (d / "results.jsonl").write_text("".join(json.dumps(
                        {**r, "served_by": {"kind": served.get(r["qid"], "live")},
                         "served_from": ["storage" if served.get(r["qid"]) else "none"]}) + "\n"
                        for r in rows))
                if status != "complete":
                    meta = json.loads((d / "run.json").read_text())
                    (d / "run.json").write_text(json.dumps({**meta, "status": status}))
            return got
        record.call = with_compare
        self.R("measure", "--confirm", f"{wf}_c1")
        return {r["event"] for r in self.rows("opt_candidate_event__")}

    def test_a_confirm_replay_that_changed_an_answer_refuses_the_candidate(self):
        ev = self.confirm({"blocked": True, "rows_changed": ["w1"], "broke": [], "data_moved": []})
        self.assertIn("answers_changed", ev)
        self.assertNotIn("confirmed", ev)

    def test_a_confirm_replay_where_every_query_errored_leaves_it_undecided(self):
        ev = self.confirm({"blocked": True, "rows_changed": [], "broke": ["w1", "w2"], "data_moved": []},
                          status="aborted")
        self.assertNotIn("answers_changed", ev)
        self.assertNotIn("confirmed", ev)
        (u,) = [r for r in self.rows("opt_candidate_event__") if r["event"] == "undecided"]
        self.assertEqual(u["reason"], "aborted")

    def test_a_confirm_replay_no_table_answered_leaves_it_undecided(self):
        ok = {"blocked": False, "rows_changed": [], "broke": [], "data_moved": []}
        ev = self.confirm(ok, served={}, summary={"as_of_extended": ["w0", "w1"]})
        self.assertNotIn("confirmed", ev)
        self.assertNotIn("answers_changed", ev)
        self.assertIn("undecided: none of its tables answered a query in its confirm replay", self.err)
        self.assertIn("undecided", ev)
        self.assertEqual({r["reason"] for r in self.rows("opt_candidate_event__") if r["event"] == "undecided"},
                         {"none_from_storage"})
        self.assertIn("as_of_extended (w0, w1)", self.err)
        self.assertIn("run R measure --confirm", self.err)

    def test_a_confirm_replay_a_table_answered_is_confirmed(self):
        ok = {"blocked": False, "rows_changed": [], "broke": [], "data_moved": []}
        self.assertIn("confirmed", self.confirm(ok, served={"w0": "materialized"}))
        self.assertNotIn("undecided", self.err)

    def test_a_host_that_does_not_say_what_answered_is_confirmed_with_a_warning(self):
        ok = {"blocked": False, "rows_changed": [], "broke": [], "data_moved": []}
        self.assertIn("confirmed", self.confirm(ok))
        self.assertIn("could not tell whether any of its tables answered", self.err)

    def test_rows_that_differ_because_the_data_moved_do_not_refuse_it(self):
        ev = self.confirm({"blocked": False, "rows_changed": [], "broke": [], "data_moved": ["w1"]})
        self.assertNotIn("answers_changed", ev)
        # Undecided, not confirmed: those queries could not be compared.
        self.assertNotIn("confirmed", ev)
        self.assertEqual({r["reason"] for r in self.rows("opt_candidate_event__") if r["event"] == "undecided"},
                         {"data_moved"})

    def test_candidate_status_outside_state_needs_target(self):
        self.assertIn("--target", self.refused("candidate-status", "--candidate", "x_2612011200_c1",
                                               "--merged", "--version", "1"))
        self.R("candidate-status", "--candidate", "x_2612011200_c1", "--merged", "--version", "1",
               "--target", "x")
        (ev,) = self.rows("opt_candidate_event__")
        self.assertEqual((ev["workflow_run_id"], ev["event"]), ("x_2612011200", "merged"))


class BatchedLoadTest(Base):
    """Hosted loads wait for `R flush`, once a turn: a hosted load takes about
    13 seconds a table, and a run that loaded each batch made 46 tables."""

    def walk(self, origin, flush_each_turn):
        """An optimize-quality run over four turns: sample the logs; measure
        the base and check it; open a candidate and measure it;
        decide and record the pull request. Returns the tables loaded."""
        loaded = []

        def turn(*verbs):
            for v in verbs:
                rc, out = self.R(*v)
                loaded.extend(json.loads(l)["table"] for l in out.splitlines() if l.startswith("{"))
            if flush_each_turn:
                rc, out = self.R("flush")
                got = [json.loads(l)["table"] for l in out.splitlines() if l.startswith("{")]
                loaded.extend(got)
                if got:
                    self.R("flush", "--loaded", *got)
        logs, rows = self.tmp / "logs", self.tmp / "q.json"
        rows.write_text("[]")
        turn(("begin", "--task", "sample-logs", "--target", TARGET, "--origin", origin),
             ("sample-logs", "pick", "--rows", str(rows), "--logs", str(logs)),
             ("end",),
             ("begin", "--task", "improve-quality", "--target", TARGET))
        turn(("measure",), ("measure",), ("check",))
        turn(("candidate", "--targets", "q1,q2", "--title", "t"), ("measure",), ("measure",), ("check",))
        turn(("decide",), ("pr", "--url", "https://example.com/o/r/pull/7"), ("end",))
        return loaded

    def test_a_flush_a_turn_loads_far_fewer_tables(self):
        per_batch = self.walk("local", False)
        shutil.rmtree(self.out)
        shutil.rmtree(self.work)
        record.utcnow = lambda: self._utcnow() + datetime.timedelta(minutes=2)  # a new workflow id
        batched = self.walk("hosted", True)
        print(f"\n# tables loaded: {len(per_batch)} one per batch, {len(batched)} flushed once a turn: "
              f"{sorted(t.split('__')[0] for t in batched)}",
              file=sys.stderr)
        self.assertEqual(len(set(per_batch)), len(per_batch))
        self.assertLessEqual(len(batched), len(per_batch) * 0.6)
        # Every row reached a loaded table, with its key, once.
        def keys(names, where):
            got = set()
            for n in names:
                f = next(iter([*(self.out / "load").glob(n + ".csv"), *self.out.glob(n + ".csv")]))
                with f.open() as h:
                    got |= {(n.split("__")[0], r["key"]) for r in csv.DictReader(h)}
            return got
        written = set()
        for f in self.out.glob("opt_*.csv"):
            with f.open() as h:
                written |= {(f.stem.split("__")[0], r["key"]) for r in csv.DictReader(h)}
        self.assertEqual(keys(batched, self.out), written)

    def test_a_merged_table_keeps_the_last_row_per_key_and_its_batch(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET, "--origin", "hosted")
        rc, out = self.R("measure")
        self.assertEqual(out, "")  # nothing to load until the flush
        record.write(self.out, "workflow", "w_again", [{"workflow_run_id": self.state()["workflow"],
                                                        "target": TARGET, "origin": "local"}])
        rc, out = self.R("flush")
        lines = [json.loads(l) for l in out.splitlines()]
        wf = self.state()["workflow"]
        (wfl,) = [l for l in lines if l["table"].startswith("opt_workflow__")]
        with (pathlib.Path(wfl["dir"]) / wfl["filename"]).open() as h:
            (row,) = list(csv.DictReader(h))
        self.assertEqual((row["origin"], row["batch"]), ("local", "w_again"))
        # measurement is read by name on resume: still one table per batch.
        self.assertIn(f"opt_measurement__q_{wf}_1a_n", [l["table"] for l in lines])
        # A load that did not complete is printed again until confirmed.
        tables = [l["table"] for l in lines]
        self.assertEqual([json.loads(l)["table"] for l in self.R("flush")[1].splitlines()], tables)
        self.R("flush", "--loaded", *tables[1:])
        self.assertEqual([json.loads(l)["table"] for l in self.R("flush")[1].splitlines()], tables[:1])
        self.R("flush", "--loaded", tables[0])
        self.assertEqual(self.R("flush")[1], "")

    def test_resume_reads_the_step_state_from_a_flushed_step_table(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET, "--origin", "hosted")
        self.R("measure"), self.R("measure"), self.R("check")
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure")
        _, out = self.R("flush")
        before = self.state()
        loaded = [json.loads(l)["table"] for l in out.splitlines()]
        self.assertTrue(any(re.fullmatch(rf"opt_step__{before['workflow']}_l001_s\d+_iq_o1", t) for t in loaded),
                        loaded)
        names = self.tmp / "tables.txt"
        names.write_text("\n".join(loaded) + "\n")
        shutil.rmtree(self.out)
        self.R("begin", "--resume", before["workflow"], "--tables", str(names), "--target", TARGET,
               "--origin", "hosted")
        after = self.state()
        for k in ("seq", "step", "last_task", "baseline_check", "flush_n"):
            self.assertEqual(after.get(k), before.get(k), k)
        self.assertEqual(after["candidates"]["1"]["last"], "open")
        self.assertEqual(after["pending"]["n"], 2)
        self.R("measure")
        _, out = self.R("flush")
        self.assertTrue(any("_l002_" in json.loads(l)["table"] for l in out.splitlines()))


class StepStatusTest(Base):
    def test_the_next_step_ends_the_one_left_open(self):
        """A step the conductor never ended read as running in the app, then
        lost: the next step of the same run now ends it."""
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        ended = [r for r in self.rows(f"opt_step__{wf}_1_e")]
        self.assertEqual([(r["seq"], r["task"], r["status"]) for r in ended], [("1", "sample-logs", "done")])
        self.assertEqual(self.state()["step"]["seq"], 2)

    def test_begin_names_when_this_runs_own_asks_start(self):
        record.utcnow = lambda: datetime.datetime(2026, 12, 2, 19, 5, 30, tzinfo=datetime.timezone.utc)
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        self.assertIn("own asks in the logs are those since @2026-12-02 19:05:00 (UTC)", self.err)


class ResumeTest(Base):
    def test_resume_from_names_only(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure")  # candidate run a: a half-measured check
        before = self.state()
        names = self.tmp / "tables.txt"
        names.write_text("\n".join(self.tables()) + "\nunrelated_table\n")
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", before["workflow"], "--tables", str(names), "--target", TARGET)
        after = self.state()
        self.assertEqual(after["seq"], before["seq"])
        self.assertEqual(after["step"], before["step"])
        self.assertEqual(after["baseline_check"], 1)
        self.assertEqual(after["candidates"]["1"]["last"], "open")
        self.assertEqual(after["pending"]["n"], 2)
        self.assertEqual([r["label"] for r in after["pending"]["a"]], [r["label"] for r in before["pending"]["a"]])
        # Run b, the check and the decision go on from rebuilt state.
        self.R("measure")
        self.R("check")
        self.assertIn("targets are not known", self.refused("decide"))
        self.R("decide", "--targets", "q1")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")

    def test_a_run_that_is_gone_refuses_with_fix(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure"), self.R("measure"), self.R("check")
        shutil.rmtree(self.work / "runs" / f"q-{self.state()['workflow']}-1a")
        self.assertIn("measure the baseline again", self.refused("decide"))

    def test_a_check_survives_a_new_machine_from_stored_rows(self):
        """Run a was measured on a machine that is gone: its folder and state
        are lost, its rows were stored. Run b on the new machine, then the
        check compares them from those rows."""
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        # The judge doubted q3's golden in run a, and neither run matched it:
        # a doubt the check counts, read back from the stored rows.
        self.fake.doubted[f"q-{wf}-1a"] = ["q3"]
        for side in "ab":
            self.fake.verdicts[f"q-{wf}-1{side}"] = {**self.fake.default, "q3": "no_match"}
        self.R("measure")
        stored = self.tmp / "stored"
        shutil.copytree(self.out, stored)
        names = self.tmp / "tables.txt"
        names.write_text("\n".join(self.tables()) + "\n")
        shutil.rmtree(self.work / "runs" / f"q-{wf}-1a")
        shutil.rmtree(self.out)
        self.R("begin", "--resume", wf, "--tables", str(names), "--target", TARGET, "--rows", str(stored))
        self.R("measure")
        self.assertEqual(self.R("check")[0], 0)
        (ck,) = [r for r in self.rows("opt_check__")]
        self.assertEqual((ck["verdict"], ck["doubted"], ck["passed_a"], ck["passed_b"]), ("VALID", "1", "9", "9"))

    def test_flips_compared_from_stored_rows_are_unclassified(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{wf}-1b"] = {**self.fake.default, "q2": "no_match"}
        self.R("measure")
        stored = self.tmp / "stored"
        shutil.copytree(self.out, stored)
        names = self.tmp / "tables.txt"
        names.write_text("\n".join(self.tables()) + "\n")
        shutil.rmtree(self.work / "runs" / f"q-{wf}-1a")
        shutil.rmtree(self.out)
        self.R("begin", "--resume", wf, "--tables", str(names), "--target", TARGET, "--rows", str(stored))
        self.R("measure")
        self.R("check")
        (ck,) = self.rows("opt_check__")
        self.assertEqual((ck["verdict"], ck["failed_test"], ck["flips"]), ("unverified", "unclassified_flips", "1"))
        self.assertFalse([c for c in self.fake.calls if c[:2] == ["SCRIPT", "flip_triage.py"]])

    def test_a_lost_run_with_no_stored_rows_refuses_with_fix(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("measure")
        names = self.tmp / "tables.txt"
        names.write_text("\n".join(self.tables()) + "\n")
        shutil.rmtree(self.work / "runs" / f"q-{wf}-1a")
        empty = self.tmp / "empty"
        empty.mkdir()
        self.R("begin", "--resume", wf, "--tables", str(names), "--target", TARGET, "--rows", str(empty))
        self.R("measure")
        self.assertIn("R check --abandon", self.refused("check"))


class AbandonTest(Base):
    def test_an_open_check_can_be_abandoned(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")  # run a only
        self.assertEqual(self.R("check", "--abandon")[0], 0)
        (ck,) = self.rows("opt_check__")
        self.assertEqual((ck["verdict"], ck["failed_test"], ck["check_n"], ck["run_b"]), ("INVALID", "abandoned", "1", ""))
        self.assertIsNone(self.state()["pending"])
        # The next measure starts check 2 with run a.
        self.R("measure")
        self.assertEqual((self.state()["pending"]["n"], len(self.state()["pending"]["a"])), (2, 1))

    def test_abandon_works_when_the_run_folder_is_gone(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("measure")
        names = self.tmp / "tables.txt"
        names.write_text("\n".join(self.tables()) + "\n")
        shutil.rmtree(self.work / "runs" / f"q-{wf}-1a")
        self.R("begin", "--resume", wf, "--tables", str(names), "--target", TARGET)
        self.assertEqual(self.R("check", "--abandon")[0], 0)
        self.assertEqual(self.rows("opt_check__")[-1]["failed_test"], "abandoned")

    def test_nothing_to_abandon(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn("no check is open", self.refused("check", "--abandon"))


class ServedGuardTest(Base):
    """What the model server serves, checked before every measurement."""

    def setUp(self):
        super().setUp()
        (self.set / "eval.toml").write_text('[model]\nenvironment = "box"\npackage = "%s"\n'
                                            'publisher = "http://box"\n' % TARGET)
        self.served = {TARGET: {"m.malloy": "source: s is d.table('x')"}, "optimize-agents": {}}
        self.published = {TARGET: {"m.malloy": "source: s is d.table('x')"}}
        self._http = record.publisher_rest.get_json
        record.publisher_rest.get_json = self.http

    def tearDown(self):
        record.publisher_rest.get_json = self._http
        super().tearDown()

    watch = {"enabled": True, "environmentName": "box"}

    def http(self, base, path, timeout=30):
        if path.endswith("watch-mode/status"):
            if isinstance(self.watch, Exception):
                raise self.watch
            return self.watch
        pkgs = self.served if base == "http://box" else self.published
        parts = path.split("/")
        if path.endswith("/packages"):
            return [{"name": n} for n in pkgs]
        pkg = parts[5]
        if parts[-1] == "models":
            return [{"path": m} for m in pkgs[pkg]]
        import urllib.parse
        return {"sourceText": pkgs[pkg][urllib.parse.unquote(parts[-1])]}

    def test_an_improve_loop_needs_a_model_server_that_watches_the_target(self):
        self.watch = {"enabled": False, "environmentName": ""}
        msg = self.refused("begin", "--task", "improve-quality", "--target", TARGET)
        self.assertIn("not in watch mode", msg)
        self.assertIn("--watch-env box --reinit", msg)
        self.assertFalse((self.out / "state.json").exists())  # nothing recorded
        self.watch = {"enabled": True, "environmentName": "other"}
        self.assertIn("it watches other", self.refused("begin", "--task", "improve-latency", "--target", TARGET))

    def test_a_watched_target_or_a_measurement_alone_begins(self):
        self.assertEqual(self.R("begin", "--task", "improve-quality", "--target", TARGET)[0], 0)
        self.watch = {"enabled": False, "environmentName": ""}
        shutil.rmtree(self.out)
        self.assertEqual(self.R("begin", "--task", "measure-quality", "--target", TARGET)[0], 0)
        # A hosted run edits a host's draft, not a watched folder.
        shutil.rmtree(self.out)
        self.assertEqual(self.R("begin", "--task", "improve-quality", "--target", TARGET,
                                "--origin", "hosted")[0], 0)

    def test_an_unreadable_watch_status_is_a_note_not_a_refusal(self):
        self.watch = OSError("connection refused")
        self.assertEqual(self.R("begin", "--task", "improve-quality", "--target", TARGET)[0], 0)
        self.assertIn("cannot read", self.err)

    def test_a_clean_server_measures(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertEqual(self.R("measure")[0], 0)

    def test_another_package_with_models_is_refused(self):
        self.served[f"{TARGET}-opt"] = {"history.malloy": "source: goldens is store.sql('...')"}
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn(f"also serves {TARGET}-opt", self.refused("measure"))
        self.assertFalse([c for c in self.fake.calls if c[:2] == ["EVAL", "run"]])

    def test_a_stored_table_in_the_target_is_refused(self):
        self.served[TARGET]["m.malloy"] += "\nsource: k is store.table('opt_golden__x_seed')"
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn("m.malloy: opt_golden__x_seed", self.refused("measure"))

    def test_a_column_that_only_starts_opt_is_fine(self):
        self.served[TARGET]["m.malloy"] += "\n  dimension: o is opt_in"
        self.published[TARGET]["m.malloy"] = self.served[TARGET]["m.malloy"]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertEqual(self.R("measure")[0], 0)

    def test_every_measure_is_guarded(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.served[TARGET]["m.malloy"] += "\nsource: k is store.table('opt_case__x_k1')"
        self.assertIn("opt_case__x_k1", self.refused("measure"))

    def test_a_keyed_table_in_the_target_is_refused(self):
        self.served[TARGET]["m.malloy"] += "\nsource: k is store.table('opt.golden')"
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn("m.malloy: opt.golden", self.refused("measure"))

    def on_published(self):
        with (self.set / "eval.toml").open("a") as f:
            f.write('[published]\npublisher = "https://data"\nenvironment = "demo"\n')

    def test_a_baseline_on_an_unpublished_draft_is_refused(self):
        self.on_published()
        self.served[TARGET]["m.malloy"] += "\n// someone else's edit"
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        msg = self.refused("measure")
        self.assertIn("not its published version: m.malloy differ", msg)
        self.assertIn("open a candidate", msg)

    def test_a_baseline_on_the_published_model_measures(self):
        self.on_published()
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertEqual(self.R("measure")[0], 0)

    def test_a_candidate_may_differ_from_the_published_model(self):
        self.on_published()
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.served[TARGET]["m.malloy"] += "\n// the candidate's edit"
        self.assertEqual(self.R("measure")[0], 0)

    def test_no_eval_toml_skips_the_guards(self):
        (self.set / "eval.toml").unlink()
        self.served["other"] = {"x.malloy": "source: x is d.table('y')"}
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertEqual(self.R("measure")[0], 0)


class SetRowsTest(Base):
    def test_a_set_directory_is_stored_whole(self):
        d = self.tmp / "s"
        (d / "gold").mkdir(parents=True)
        (d / "set.json").write_text(json.dumps({"targetPackage": TARGET, "conventions": ["c"]}))
        (d / "cases.jsonl").write_text(json.dumps({"qid": "a", "question": "q", "split": "dev",
                                                   "golden": {"kind": "scalar", "value": {"n": 1},
                                                              "status": "verified"}}) + "\n")
        self.assertEqual(self.R("set-rows", "--from", str(d))[0], 0)
        names = self.tables()
        self.assertEqual([n.rsplit("_", 1)[0] for n in names],
                         [f"opt_{t}__{record.slug(TARGET)}_seed" for t in ("case", "golden", "set_meta")])
        self.assertEqual(len({n.rsplit("_", 1)[1] for n in names}), 1)  # one batch, named by its content
        (g,) = self.rows("opt_golden__")
        self.assertEqual((g["key"].rsplit("|", 1)[0], g["revision"], g["status"]), (f"{TARGET}|a", "1", "verified"))
        self.assertEqual(g["key"].rsplit("|", 1)[1], g["content_sha"][:16])  # the content is in the key

    def a_set(self, status="provisional", value=1):
        d = self.tmp / "s"
        (d / "gold").mkdir(parents=True, exist_ok=True)
        (d / "set.json").write_text(json.dumps({"targetPackage": TARGET}))
        (d / "cases.jsonl").write_text(json.dumps({"qid": "a", "question": "q", "split": "dev",
                                                   "golden": {"kind": "scalar", "value": {"n": value},
                                                              "status": status}}) + "\n")
        return d

    def test_storing_a_changed_set_again_is_a_new_batch_and_a_new_revision(self):
        # Seen on a run: a key's status changed by hand (provisional to
        # verified) kept its revision, and a second set-rows wrote the same
        # batch name, so push loaded nothing new.
        d = self.a_set()
        self.R("set-rows", "--from", str(d))
        first = self.tables()
        self.a_set(status="verified")
        self.assertEqual(self.R("set-rows", "--from", str(d))[0], 0)
        second = sorted(set(self.tables()) - set(first))
        self.assertEqual(len(second), 1)                  # only the golden changed
        self.assertTrue(second[0].startswith("opt_golden__"))
        newest = [g for g in self.rows("opt_golden__") if g["status"] == "verified"]
        self.assertEqual(newest[0]["revision"], "2")
        self.assertIn("stored as the next revision: a", self.err)

    def test_storing_the_same_set_again_writes_nothing(self):
        d = self.a_set()
        self.R("set-rows", "--from", str(d))
        first = self.tables()
        self.R("set-rows", "--from", str(d))
        self.assertEqual(self.tables(), first)
        self.assertIn("nothing changed", self.err)

    def test_push_refuses_a_loaded_batch_whose_rows_changed_and_names_it(self):
        (self.set / "eval.toml").write_text(f'[storage]\nkind = "local"\ndir = "{self.tmp / "store"}"\n')
        d = self.a_set()
        self.R("set-rows", "--from", str(d), "--batch", "fixed")
        self.assertEqual(self.R("push")[0], 0)
        self.a_set(value=2)
        (self.out / "opt_golden__fixed.csv").unlink()
        self.R("set-rows", "--from", str(d), "--batch", "fixed")
        msg = self.refused("push")
        self.assertIn("opt_golden__fixed.csv", msg)
        self.assertIn("still holds the old rows", msg)


class RepairTest(Base):
    """A key an agent repaired during a run: scored at once, a new golden
    revision, the question untouched, and at most MAX_REPAIRS a run."""

    def setUp(self):
        super().setUp()
        cases = [{"qid": q, "question": f"q{q}", "split": "dev", "goldenRevision": 1,
                  "golden": {"kind": "scalar", "status": "verified", "value": {"n": 1}, "rubric": "old"}}
                 for q in "abc"]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        self.R("begin", "--task", "improve-quality", "--target", TARGET)

    REASON = "The judge doubted the key; the rubric contradicted it, so the rubric now matches the key."

    def repair(self, qid, golden, record=None, reason=REASON):
        g = self.tmp / f"g_{qid}.json"
        g.write_text(json.dumps(golden))
        argv = ["repair", "--qid", qid, "--golden", str(g), "--reason", reason]
        if record is not None:
            (self.tmp / f"r_{qid}.json").write_text(json.dumps(record))
            argv += ["--record", str(self.tmp / f"r_{qid}.json")]
        return argv

    def cases(self):
        return {c["qid"]: c for c in map(json.loads, (self.set / "cases.jsonl").read_text().splitlines())}

    def test_a_rubric_repair_is_the_next_golden_revision_scored_at_once(self):
        self.assertEqual(self.R(*self.repair("a", {"kind": "scalar", "value": {"n": 1}, "rubric": "new"}))[0], 0)
        (row,) = self.rows("opt_golden__")
        self.assertEqual((row["revision"], row["status"]), ("2", "repaired"))
        c = self.cases()["a"]
        self.assertEqual((c["question"], c["goldenRevision"], c["golden"]["status"], c["golden"]["rubric"]),
                         ("qa", 2, "repaired", "new"))
        self.assertEqual(c["golden"]["repair"]["changed"], "rubric")
        self.assertNotIn('"n"', self.err)

    def test_a_new_value_needs_two_derivations_that_agree(self):
        new = {"kind": "scalar", "value": {"n": 2}}
        self.assertIn("two derivations agreeing", self.refused(*self.repair("a", new)))
        self.assertIn("two derivations agreeing",
                      self.refused(*self.repair("a", new, {"agreement": {"agree": False}})))
        self.assertEqual(self.R(*self.repair("a", new, {"agreement": {"agree": True}}))[0], 0)
        self.assertEqual(self.cases()["a"]["golden"]["repair"]["changed"], "key")

    def test_the_golden_file_never_carries_the_question(self):
        self.assertIn("the wording changes with --question",
                      self.refused(*self.repair("a", {"question": "easier?", "value": {"n": 1}})))

    def test_a_reworded_question_is_a_new_case_and_golden_revision(self):
        self.assertEqual(self.R("repair", "--qid", "a", "--question", "How many real users, leaving out tests?",
                                "--reason", self.REASON)[0], 0)
        (case,) = self.rows("opt_case__")
        self.assertEqual((case["revision"], case["question"]), ("2", "How many real users, leaving out tests?"))
        (g,) = self.rows("opt_golden__")
        self.assertEqual((g["revision"], g["status"]), ("2", "repaired"))
        c = self.cases()["a"]
        self.assertEqual((c["caseRevision"], c["golden"]["repair"]["changed"], c["golden"]["value"]),
                         (2, "question", {"n": 1}))
        self.assertNotIn("questionSha", c)  # an unsealed set stays unsealed

    def test_a_reworded_sealed_question_moves_its_seal(self):
        import hashlib
        cases = self.cases()
        cases["b"]["questionSha"] = hashlib.sha256(b"qb").hexdigest()[:16]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases.values()))
        wording = "How many real users, leaving out tests?"
        self.R("repair", "--qid", "b", "--question", wording, "--reason", self.REASON)
        c = self.cases()["b"]
        self.assertEqual(c["questionSha"], hashlib.sha256(wording.encode()).hexdigest()[:16])
        self.assertEqual(c["repair"]["fromQuestionSha"], hashlib.sha256(b"qb").hexdigest()[:16])
        self.assertIn("differs from the old", self.refused("repair", "--qid", "c", "--question", "qc       ",
                                                           "--reason", self.REASON))

    def test_a_hold_stops_scoring_and_ends_the_run_incomplete(self):
        self.assertEqual(self.R("repair", "--qid", "a", "--hold", "--reason", self.REASON)[0], 0)
        (g,) = self.rows("opt_golden__")
        self.assertEqual((g["revision"], g["status"]), ("2", "needs_review"))
        self.assertTrue(self.cases()["a"]["golden"]["repair"]["held"])
        self.assertIn("already held", self.refused("repair", "--qid", "a", "--hold", "--reason", self.REASON))
        # A hold is not a repair: two more questions can still be repaired.
        g2 = {"kind": "scalar", "value": {"n": 1}, "rubric": "new"}
        self.R(*self.repair("b", g2))
        self.assertEqual(self.R(*self.repair("c", g2))[0], 0)
        self.R("end", "--status", "done")
        self.assertIn("Incomplete: needs a person: a", self.err)
        ended = [r for r in self.rows("opt_step__") if r["event"] == "ended"]
        self.assertEqual(ended[-1]["reason"], "needs_person")

    def test_only_a_held_question_is_decided_by_an_agent(self):
        self.assertIn("not held for a person",
                      self.refused("repair", "--qid", "a", "--retire", "--decide", "--reason", self.REASON))
        self.assertIn("a person's call", self.refused("repair", "--qid", "a", "--retire", "--reason", self.REASON))
        self.R("repair", "--qid", "a", "--hold", "--reason", self.REASON)
        self.assertEqual(self.R("repair", "--qid", "a", "--retire", "--decide", "--reason", self.REASON)[0], 0)
        retired = [r for r in self.rows("opt_case__") if r["qid"] == "a"]
        self.assertEqual(retired[-1]["state"], "retired")
        self.assertEqual(json.loads(retired[-1]["extra_json"])["repair"]["decidedBy"], "agent")
        self.assertNotIn("a", self.cases())
        self.assertIn('"qid": "a"', (self.set / "not_selected.jsonl").read_text())
        self.assertEqual(self.state().get("held"), [])

    def test_one_thing_at_a_time(self):
        self.assertIn("together", self.refused("repair", "--qid", "a", "--hold", "--question", "Some new wording?",
                                               "--reason", self.REASON))
        self.assertIn("nothing to store", self.refused("repair", "--qid", "a", "--reason", self.REASON))

    def test_a_run_repairs_at_most_two_keys_and_each_once(self):
        g = {"kind": "scalar", "value": {"n": 1}, "rubric": "new"}
        self.R(*self.repair("a", g))
        self.assertIn("already repaired in this workflow run", self.refused(*self.repair("a", g)))
        self.R(*self.repair("b", g))
        self.assertIn("already repaired 2 keys", self.refused(*self.repair("c", g)))

    def test_a_repair_says_why(self):
        self.assertIn("says what was wrong", self.refused(*self.repair("a", {"value": {"n": 1}}, reason="fixed")))


class ReviewTest(Base):
    """A person's decisions on the set: the only writer of a review and of a
    case's state."""

    def setUp(self):
        super().setUp()
        cases = [{"qid": "a", "question": "qa", "split": "dev", "caseRevision": 1, "goldenRevision": 2,
                  "golden": {"kind": "scalar", "status": "needs_review", "value": {"n": 1}}},
                 {"qid": "b", "question": "qb", "split": "test", "caseRevision": 3, "tags": ["t"],
                  "golden": {"kind": "scalar", "status": "verified", "value": {"n": 2}}},
                 {"qid": "c", "question": "qc", "split": "dev", "goldenRevision": 1,
                  "golden": {"kind": "scalar", "status": "invalid", "value": {"n": 3}}}]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        (self.set / "not_selected.jsonl").write_text(json.dumps(
            {"qid": "r", "question": "qr", "split": "holdout", "state": "retired", "caseRevision": 2}) + "\n")

    def review(self, *argv):
        self.R("begin", "--task", "review-set", "--target", TARGET)
        return self.R("review", *argv)

    def test_review_is_a_step_of_the_review_set_task(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn("not review-set", self.refused("review", "--retire", "b"))

    def test_accept_and_reject_write_reviews_of_the_goldens_revision(self):
        self.assertEqual(self.review("--accept", "a", "--reject", "c", "--reviewer", "pat")[0], 0)
        got = {r["qid"]: r for r in self.rows("opt_review__")}
        self.assertEqual((got["a"]["key"], got["a"]["decision"], got["a"]["reviewer"]), (f"{TARGET}|a|2", "accept", "pat"))
        self.assertEqual(got["a"]["workflow_run_id"], self.state()["workflow"])
        self.assertIn(f"opt_review__{self.state()['workflow']}_rv1", self.tables())
        self.assertEqual((got["c"]["revision"], got["c"]["decision"]), ("1", "reject"))
        self.assertEqual(self.rows("opt_case__"), [])
        self.assertNotIn('"n"', "".join(f.read_text() for f in self.out.glob("opt_review__*.csv")))

    def test_a_golden_that_does_not_wait_is_refused(self):
        self.R("begin", "--task", "review-set", "--target", TARGET)
        self.assertIn("b is not waiting for a review (its golden is verified)",
                      self.refused("review", "--accept", "b", "--reviewer", "pat"))
        self.assertEqual(self.rows("opt_review__") + self.rows("opt_case__"), [])

    def test_a_review_names_who_decided(self):
        self.R("begin", "--task", "review-set", "--target", TARGET)
        self.assertIn("names who decided", self.refused("review", "--accept", "a"))

    def test_retire_and_select_write_the_next_case_revision(self):
        self.assertEqual(self.review("--retire", "b", "--select", "r")[0], 0)
        got = {r["qid"]: r for r in self.rows("opt_case__")}
        self.assertEqual((got["b"]["state"], got["b"]["revision"], got["b"]["split"]), ("retired", "4", "test"))
        self.assertEqual(json.loads(got["b"]["extra_json"]), {"tags": ["t"]})  # the case is kept whole, no golden
        self.assertEqual((got["r"]["state"], got["r"]["revision"], got["r"]["split"]), ("selected", "3", "holdout"))

    def test_a_question_the_set_does_not_hold_is_refused(self):
        self.R("begin", "--task", "review-set", "--target", TARGET)
        msg = self.refused("review", "--retire", "nope", "--select", "a")
        self.assertIn("nope is not a measured question", msg)
        self.assertIn("a is not a retired question", msg)

    def test_one_decision_per_question(self):
        self.R("begin", "--task", "review-set", "--target", TARGET)
        self.assertIn("a named more than once",
                      self.refused("review", "--accept", "a", "--retire", "a", "--reviewer", "p"))

    def test_the_rows_read_back_as_the_decisions(self):
        """What review writes is what the next pull reads: a is scored, b is not measured."""
        import set_store
        rows = set_store.rows_from_set(self.set, TARGET, "", "2026-12-01T00:00:00+00:00", only=["a", "b"],
                                       meta=False)
        rows["set_meta"] = [{"target": TARGET, "revision": 1, "set_json": "{}"}]
        self.review("--accept", "a", "--retire", "b", "--reviewer", "pat")
        rows["review"] = self.rows("opt_review__")
        rows["case"] += self.rows("opt_case__")
        dst = self.tmp / "again"
        set_store.write_set(TARGET, rows, dst)
        cases = {c["qid"]: c for c in set_store.read_jsonl(dst / "cases.jsonl")}
        self.assertEqual(set(cases), {"a"})
        self.assertEqual(cases["a"]["golden"]["status"], "verified")
        (held,) = set_store.read_jsonl(dst / set_store.NOT_SELECTED)
        self.assertEqual((held["qid"], held["state"], "golden" in held), ("b", "retired", False))


class WriteAgainTest(unittest.TestCase):
    """A batch written again after it shipped goes out under a new name, so its rows reach storage."""

    def setUp(self):
        self.out = pathlib.Path(tempfile.mkdtemp())
        self.row = {"candidate_id": "w_c1", "workflow_run_id": "w", "target": "t", "event": "undecided",
                    "at": "2026-12-04T01:00:00+00:00", "reason": "replay_aborted"}

    def tearDown(self):
        shutil.rmtree(self.out, ignore_errors=True)

    def ship(self, name):
        with (self.out / record.FLUSHED).open("a") as f:
            f.write(name + "\n")

    def test_changed_rows_after_shipping_get_the_next_name(self):
        with contextlib.redirect_stdout(io.StringIO()):
            record.write(self.out, "candidate_event", "w_c1_ud", [self.row])
            self.ship("opt_candidate_event__w_c1_ud.csv")
            record.write(self.out, "candidate_event", "w_c1_ud", [{**self.row, "at": "2026-12-04T02:00:00+00:00",
                                                                 "reason": "rows_moved"}])
        names = sorted(f.name for f in self.out.glob("opt_*.csv"))
        self.assertEqual(names, ["opt_candidate_event__w_c1_ud.csv", "opt_candidate_event__w_c1_ud_w2.csv"])
        self.assertIn("replay_aborted", (self.out / names[0]).read_text())  # the shipped file is kept as loaded
        self.assertIn("rows_moved", (self.out / names[1]).read_text())

    def test_the_same_rows_again_write_nothing_new(self):
        with contextlib.redirect_stdout(io.StringIO()):
            record.write(self.out, "candidate_event", "w_c1_ud", [self.row])
            self.ship("opt_candidate_event__w_c1_ud.csv")
            record.write(self.out, "candidate_event", "w_c1_ud", [self.row])
        self.assertEqual(len(list(self.out.glob("opt_*.csv"))), 1)

    def test_not_yet_shipped_is_overwritten_in_place(self):
        with contextlib.redirect_stdout(io.StringIO()):
            record.write(self.out, "candidate_event", "w_c1_ud", [self.row])
            record.write(self.out, "candidate_event", "w_c1_ud", [{**self.row, "reason": "rows_moved"}])
        self.assertEqual(len(list(self.out.glob("opt_*.csv"))), 1)

    def test_resume_reads_a_written_again_name_as_its_batch(self):
        self.assertEqual(record.AGAIN.sub("", "w_c1_ud_w2"), "w_c1_ud")


class PushTest(Base):
    """Loading with the set's [storage]: local files, or the host's commands,
    which a fake loader stands in for here, recording what it was given."""

    def setUp(self):
        super().setUp()
        self.cmds = []
        self._run, self._pq = record.subprocess.run, record.to_parquet
        record.to_parquet = lambda f: f.with_suffix(".parquet")
        self.append_rc = 0

        def run(cmd, **kw):
            if not kw.get("shell"):
                return self._run(cmd, **kw)
            self.cmds.append(shlex.split(cmd))
            rc = self.append_rc if cmd.startswith("fake-append") else 0
            return mock_result(rc)
        record.subprocess.run = run

    def tearDown(self):
        record.subprocess.run, record.to_parquet = self._run, self._pq
        super().tearDown()

    def storage(self, text: str):
        (self.set / "eval.toml").write_text(text)

    COMMAND = ('[storage]\nkind = "command"\ndatabase = "my db"\n'
               'append = "fake-append {database} {table} {parquet} --key {key}"\n'
               'create = "fake-create {database} {name} {csv}"\n')

    def push(self, *extra):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        return self.R("push", *extra)[0]

    def test_no_storage_is_refused_and_says_to_ask(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn("no [storage]", self.err)  # said at the start of the run
        msg = self.refused("push")
        self.assertIn("ask the person", msg)
        self.assertIn('kind = "local"', msg)

    def test_a_command_loader_gets_each_batch_with_its_keyed_table(self):
        self.storage(self.COMMAND)
        self.assertEqual(self.push(), 0)
        appends = [c for c in self.cmds if c[0] == "fake-append"]
        self.assertEqual([c[2] for c in appends], ["opt.step", "opt.workflow"])
        db, table, pq, flag, key = appends[0][1:]
        self.assertEqual((db, table, flag, key), ("my db", "opt.step", "--key", "key"))
        self.assertTrue(pq.endswith(".parquet") and pathlib.Path(pq).name.startswith("opt_step__"))
        self.assertEqual((self.out / "tables.txt").read_text().split(), ["opt.step", "opt.workflow"])
        self.assertIn("--tables", self.err)

    def test_a_failed_append_falls_back_to_create(self):
        self.storage(self.COMMAND)
        self.append_rc = 1
        self.assertEqual(self.push(), 0)
        creates = [c for c in self.cmds if c[0] == "fake-create"]
        self.assertEqual(len(creates), 2)
        self.assertEqual(creates[0][1], "my db")
        self.assertTrue(creates[0][2].startswith("opt_step__"))
        self.assertTrue(creates[0][3].endswith(".csv"))
        names = (self.out / "tables.txt").read_text().split()
        self.assertTrue(all(n.startswith("opt_") and "__" in n for n in names))

    def test_per_batch_never_appends_and_database_can_be_named(self):
        self.storage(self.COMMAND)
        self.assertEqual(self.push("--per-batch", "--database", "other"), 0)
        self.assertEqual({c[0] for c in self.cmds}, {"fake-create"})
        self.assertEqual({c[1] for c in self.cmds}, {"other"})

    def test_a_loaded_batch_is_not_loaded_again(self):
        self.storage(self.COMMAND)
        self.push()
        n = len(self.cmds)
        self.assertEqual(self.R("push")[0], 0)
        self.assertEqual(len(self.cmds), n)

    def test_a_placeholder_the_command_may_not_use_is_refused(self):
        self.storage('[storage]\nkind = "command"\ndatabase = "d"\ncreate = "x {table}"\n')
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn("{table}", self.refused("push"))

    def test_manual_storage_leaves_loading_to_the_host(self):
        self.storage('[storage]\nkind = "manual"\n')
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn("your host loads", self.refused("push"))

    def test_local_storage_copies_each_batch_into_its_table_folder_in_order(self):
        store = self.tmp / "opt-pkg" / "rows"
        self.storage(f'[storage]\nkind = "local"\ndir = "{store}"\n')
        self.assertEqual(self.push(), 0)
        self.assertEqual(self.cmds, [])
        for t in record.SCHEMA:  # every table has a folder the model's glob matches
            self.assertTrue((store / t / f"{0:016d}__empty.csv").is_file(), t)
        steps = sorted(f.name for f in (store / "step").glob("*.csv"))
        self.assertEqual(len(steps), 2)
        self.assertRegex(steps[1], r"^\d{16}__")
        self.assertIn("--local", self.err)
        self.R("begin", "--task", "measure-quality")  # a second step: one more batch
        self.R("push")
        later = sorted(f.name for f in (store / "step").glob("*.csv"))
        self.assertGreater(len(later), len(steps))
        self.assertEqual(later[:len(steps)], steps)  # loaded later, sorted after the first push

    def test_local_storage_defaults_to_the_opt_package_data_folder(self):
        pkg = self.tmp / "t-opt"
        pkg.mkdir()
        self.storage(f'[truth]\npackage_dir = "{pkg}"\n[storage]\nkind = "local"\n')
        self.assertEqual(self.push(), 0)
        self.assertTrue(any((pkg / "rows" / "workflow").glob("*__*.csv")))

    def test_flush_loads_with_a_local_store_and_confirms(self):
        store = self.tmp / "store"
        self.storage(f'[storage]\nkind = "local"\ndir = "{store}"\n')
        self.R("begin", "--task", "measure-quality", "--target", TARGET, "--origin", "hosted")
        rc, out = self.R("flush")
        self.assertEqual(rc, 0)
        self.assertEqual(out, "")  # nothing left for a host to load
        self.assertTrue(any((store / "step").glob("*__*_l001*.csv")))
        self.assertEqual(self.R("flush")[0], 0)  # nothing printed, nothing to retry

    def test_pull_set_reads_local_storage(self):
        import pull_set
        store = self.tmp / "store"
        src = self.tmp / "batches"
        with contextlib.redirect_stdout(io.StringIO()):
            record.write(src, "case", "s", [{"target": TARGET, "qid": "a", "revision": 1, "split": "dev",
                                             "state": "selected", "question": "how many?"}])
        record.local_load(store, src / "opt_case__s.csv")
        rows = pull_set.from_csv([store])
        self.assertEqual([r["qid"] for r in rows["case"]], ["a"])

    def test_a_revision_and_then_the_later_file_win_in_duckdb(self):
        import shutil as sh
        if not sh.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        store = self.tmp / "store"
        src = self.tmp / "batches"
        rows = [("b0", 1, "one"), ("b1", 3, "three"), ("b2", 2, "two"), ("b3", 3, "three again")]
        with contextlib.redirect_stdout(io.StringIO()):
            for batch, rev, v in rows:
                record.write(src, "golden", batch, [{"target": "t", "qid": "a", "revision": rev,
                                                     "workflow_run_id": "w", "kind": "scalar",
                                                     "status": "verified", "value_json": v}])
        for batch, _, _ in rows:
            record.local_load(store, src / f"opt_golden__{batch}.csv")
        sql = history_model.raw_sql("golden", [history_model.local_part(store / "golden")], "t")
        r = subprocess.run(["duckdb", "-csv", "-noheader", "-c", f"select value_json from ({sql})"],
                           capture_output=True, text=True)
        self.assertEqual(r.stdout.strip(), "three again", r.stderr)


def mock_result(rc: int):
    import subprocess
    return subprocess.CompletedProcess([], rc, stdout="", stderr="" if rc == 0 else "Unknown key")


class NamesTest(unittest.TestCase):
    def test_every_name_fits_for_the_longest_target(self):
        wf = record.workflow_id(TARGET, datetime.datetime(2026, 12, 31, 23, 59))
        cid = record.candidate_id(wf, 3)
        labels = [record.quality_label(wf, 12, "b", "half-a"), record.latency_label(wf, 99)]
        names = [record.table_name("workflow", wf)]
        for seq in (99,):
            names += [record.table_name("step", record.step_batch(wf, seq, "started", t, c))
                      for t in record.TASK_KIND for c in (True, False)]
            names.append(record.table_name("step", record.step_batch(wf, seq, "ended")))
        for lab in labels:
            for t in ("answer", "timing", "issue"):
                names.append(record.table_name(t, lab))
            names.append(record.table_name("issue", f"{lab}_d"))
            for role, k in (("baseline", None), ("candidate", 3), ("confirm", 3), ("", None)):
                names.append(record.table_name("measurement", record.measurement_batch(lab, role, k)))
            names.append(record.table_name("candidate_run", f"{lab}_f3"))
        for role, k in (("baseline", None), ("candidate", 3), ("confirm", 3), ("", None)):
            for v in record.CHECK_VERDICTS:
                names.append(record.table_name("check", record.check_batch(wf, 12, role, k, v)))
                names.append(record.table_name("check_split", record.check_batch(wf, 12, role, k, v)))
        names += [record.table_name("flip", f"{wf}_12_fl_half-a"), record.table_name("candidate", cid),
                  record.table_name("candidate_run", f"{cid}_b"), record.table_name("option", f"{wf}_o9"),
                  record.table_name("option_query", f"{wf}_oq9"),
                  record.table_name("log_sample", f"{wf}_ask_20261231")]
        names += [record.table_name("judge_check", lab) for lab in labels]
        names += [record.table_name("candidate_event", f"{cid}_{record.EVENT_CODE[e]}") for e in record.EVENTS]
        names += [record.table_name(t, f"{wf}_k99") for t in ("case", "golden", "case_ask", "review")]
        names += [record.table_name(t, f"{record.slug(TARGET)}_seed_0123abcd") for t in ("case", "golden", "set_meta")]
        for n in names:
            self.assertLessEqual(len(n), 63, n)
        self.assertEqual({n.split("__")[0][4:] for n in names}, set(record.SCHEMA))


class CandidateOutcomeTest(unittest.TestCase):
    """A candidate's status in the history model: among a confirm's outcomes
    (confirmed, answers_changed, undecided) the latest wins; the lifecycle
    events rank before them."""

    def status(self, events):
        import shutil as sh
        if not sh.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        cid = "t_2612040721_c1"
        with contextlib.redirect_stdout(io.StringIO()):
            record.write(d, "candidate", cid, [{"candidate_id": cid, "workflow_run_id": "t_2612040721",
                                                "target": "t", "kind": "latency", "title": "x"}])
            for i, (ev, at, reason) in enumerate(events):
                record.write(d, "candidate_event", f"{cid}_{i}", [{
                    "candidate_id": cid, "workflow_run_id": "t_2612040721", "target": "t",
                    "at": f"2026-12-04T{at}:00+00:00", "event": ev, "reason": reason}])
        parts = {t: [f"read_csv('{f}', all_varchar = true)" for f in sorted(d.glob(f"{record.PREFIX}{t}__*.csv"))]
                 for t in record.SCHEMA}
        body = history_model.sources(parts, "t")["candidate_status"]
        r = subprocess.run(["duckdb", "-csv", "-noheader", "-c", f"select status, status_label from ({body})"],
                           capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        return r.stdout.strip()

    def test_a_later_confirm_replaces_an_earlier_refusal(self):
        got = self.status([("open", "07:23", ""), ("predicted", "07:23", ""), ("answers_changed", "07:46", ""),
                           ("confirmed", "08:37", "")])
        self.assertEqual(got, "confirmed,confirmed")

    def test_a_later_refusal_replaces_an_earlier_confirm(self):
        got = self.status([("open", "07:23", ""), ("confirmed", "07:46", ""), ("answers_changed", "08:37", "")])
        self.assertTrue(got.startswith("answers_changed,"), got)

    def test_a_later_undecided_replay_replaces_an_earlier_outcome(self):
        got = self.status([("open", "07:23", ""), ("answers_changed", "07:46", ""),
                           ("undecided", "08:37", "none_from_storage")])
        self.assertEqual(got, '"undecided","undecided: no stored table answered its confirm replay"'
                         .replace('"', ''))

    def test_the_lifecycle_ranks_without_an_outcome(self):
        self.assertTrue(self.status([("open", "07:23", ""), ("predicted", "07:24", ""),
                                     ("published", "07:30", "")]).startswith("published,"))
        # A lifecycle event after an outcome does not hide it.
        self.assertTrue(self.status([("open", "07:23", ""), ("confirmed", "07:40", ""),
                                     ("merged", "09:00", "")]).startswith("confirmed,"))


class LatencyEffectTest(unittest.TestCase):
    """A latency candidate's measured effect: its latest valid confirm replay
    (not aborted, some query answered from storage), against the baseline
    replayed beside it (the same label with `b`), else its own baseline."""

    def test_the_latest_valid_confirm_and_its_side_by_side_baseline(self):
        import shutil as sh
        if not sh.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        wf, cid = "t_2612040721", "t_2612040721_c1"
        runs = [  # run_id, role, status, started, ms of each query, served_from
            ("l-old", "baseline", "complete", "07:18", 900, "none"),
            ("l-1", "confirm", "aborted", "07:46", None, ""),
            ("l-2b", "baseline", "complete", "08:29", 800, "none"),
            ("l-2", "confirm", "complete", "08:30", 790, "none"),
            ("l-3b", "baseline", "complete", "08:35", 700, "none"),
            ("l-3", "confirm", "complete", "08:36", 100, "storage"),
            ("l-4", "confirm", "complete", "08:50", 650, "none")]
        with contextlib.redirect_stdout(io.StringIO()):
            record.write(d, "candidate", cid, [{"candidate_id": cid, "workflow_run_id": wf, "target": "t",
                                                "kind": "latency", "title": "x"}])
            record.write(d, "candidate_event", f"{cid}_op", [{"candidate_id": cid, "workflow_run_id": wf,
                                                              "target": "t", "at": "2026-12-04T07:23:00+00:00",
                                                              "event": "open"}])
            for rid, role, status, at, ms, served in runs:
                record.write(d, "measurement", rid, [{
                    "run_id": rid, "workflow_run_id": wf, "target": "t", "seq": 1, "kind": "latency",
                    "role": role, "candidate_id": cid if role == "confirm" else "", "status": status,
                    "started_at": f"2026-12-04T{at}:00+00:00"}])
                record.write(d, "timing", rid, [{
                    "run_id": rid, "workflow_run_id": wf, "target": "t", "query_id": f"w{i}",
                    "median_ms": ms, "served_from": served, "error": "" if ms else "HTTP 500"} for i in range(3)])
                if rid in ("l-old",) or role == "confirm":
                    record.write(d, "candidate_run", f"{rid}_x", [{"candidate_id": cid, "run_id": rid,
                                                                   "workflow_run_id": wf, "target": "t",
                                                                   "role": role}])
        parts = {t: [f"read_csv('{f}', all_varchar = true)" for f in sorted(d.glob(f"{record.PREFIX}{t}__*.csv"))]
                 for t in record.SCHEMA}
        body = history_model.sources(parts, "t")["candidate_status"]
        r = subprocess.run(["duckdb", "-csv", "-noheader", "-c",
                            f"select confirm_run_id, side_baseline_run_id, effect_kind, effect_before, effect_after "
                            f"from ({body})"], capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(r.stdout.strip(), "l-3,l-3b,measured,2100.0,300.0")
        # Each baseline replayed beside a confirm is listed with the candidate, paired with that confirm.
        body = history_model.sources(parts, "t")["candidate_runs_all"]
        r = subprocess.run(["duckdb", "-list", "-noheader", "-c",
                            f"select run_id, role, coalesce(paired_with, '') from ({body}) order by run_id"],
                           capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(r.stdout.splitlines(), ["l-1|confirm|", "l-2|confirm|", "l-2b|beside_confirm|l-2",
                                                 "l-3|confirm|", "l-3b|beside_confirm|l-3", "l-4|confirm|",
                                                 "l-old|baseline|"])


class RunLatencyTest(unittest.TestCase):
    def test_a_run_takes_its_latest_replay_that_measured_something(self):
        import shutil as sh
        if not sh.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        wf = "t_2612040718"
        with contextlib.redirect_stdout(io.StringIO()):
            record.write(d, "workflow", wf, [{"workflow_run_id": wf, "target": "t", "origin": "local"}])
            # r1 measured every query; r2, later, had 19 of 20 fail.
            for rid, at, host, errs in (("l-1", "07:18", "localhost:4000", 0), ("l-2", "07:30", "stg.example", 19)):
                record.write(d, "measurement", rid, [{"run_id": rid, "workflow_run_id": wf, "target": "t", "seq": 1,
                                                      "kind": "latency", "status": "complete", "host": host,
                                                      "started_at": f"2026-12-04T{at}:00+00:00"}])
                record.write(d, "timing", rid, [{"run_id": rid, "workflow_run_id": wf, "target": "t", "query_id": f"w{i}",
                                                 "median_ms": 900 + i, "error": "HTTP 500" if i < errs else ""}
                                                for i in range(20)])
        parts = {t: [f"read_csv('{f}', all_varchar = true)" for f in sorted(d.glob(f"{record.PREFIX}{t}__*.csv"))]
                 for t in record.SCHEMA}
        body = history_model.sources(parts, "t")["run_facts"]
        r = subprocess.run(["duckdb", "-list", "-noheader", "-c",
                            f"select latency_run_id, latency_p50_ms, measured_hosts from ({body})"],
                           capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(r.stdout.strip(), "l-1|909.0|localhost:4000|stg.example")


class MeasurementLabelTest(unittest.TestCase):
    """What a measurement is called: a test package by its name, a local
    package as not published, an older row without saying published."""

    def test_labels(self):
        import shutil as sh
        if not sh.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        wf, cid = "t_2612040721", "t_2612040721_c1"
        rows = [("l-1", "baseline", "", "t", "0.2.4", "false"),
                ("l-2", "confirm", cid, "t_test", "0.2.5", "true"),
                ("l-3", "confirm", cid, "t", "0.2.5", "true"),
                ("l-4", "baseline", "", "", "0.2.4", "")]
        with contextlib.redirect_stdout(io.StringIO()):
            record.write(d, "workflow", wf, [{"workflow_run_id": wf, "target": "t", "origin": "local"}])
            for rid, role, c, pkg, ver, pub in rows:
                record.write(d, "measurement", rid, [{
                    "run_id": rid, "workflow_run_id": wf, "target": "t", "seq": 1, "kind": "latency", "role": role,
                    "candidate_id": c, "base_version": ver, "package": pkg, "published": pub}])
        parts = {t: [f"read_csv('{f}', all_varchar = true)" for f in sorted(d.glob(f"{record.PREFIX}{t}__*.csv"))]
                 for t in record.SCHEMA}
        body = history_model.sources(parts, "t")["measurement_labelled"]
        r = subprocess.run(["duckdb", "-list", "-noheader", "-c", f"select label from ({body}) order by run_id"],
                           capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(r.stdout.splitlines(), [
            "local 0.2.4, not published (before any edit) · replay",
            "candidate 1, published as test package t_test 0.2.5 · replay",
            "candidate 1, published 0.2.5 · replay",
            "version 0.2.4 (before any edit) · replay"])


class ReasonWordsTest(unittest.TestCase):
    def test_no_reason_label_holds_a_comma(self):
        # history_model.words_sql reads a comma as the gap between two codes.
        self.assertEqual([k for k, v in record.REASON_LABEL.items() if "," in v], [])


class RunOnlyQuestionTest(unittest.TestCase):
    def test_a_question_the_runs_answered_without_a_set_row_is_in_the_set(self):
        import shutil as sh
        if not sh.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        with contextlib.redirect_stdout(io.StringIO()):
            record.write(d, "case", "s", [{"target": "t", "qid": "q1", "question": "one?", "split": "dev",
                                           "state": "selected"}])
            record.write(d, "answer", "r1", [{"run_id": "r1", "workflow_run_id": "w", "target": "t", "qid": q,
                                              "attempt": 0, "split": "dev", "passed": True} for q in ("q1", "q2")])
        parts = {t: [f"read_csv('{f}', all_varchar = true)" for f in sorted(d.glob(f"{record.PREFIX}{t}__*.csv"))]
                 for t in record.SCHEMA}
        body = history_model.sources(parts, "t")["question_status"]
        r = subprocess.run(["duckdb", "-list", "-noheader", "-c",
                            f"select qid, split, state, key_status, answers_scored from ({body}) order by qid"],
                           capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(r.stdout.splitlines(), ["q1|dev|selected|no_key|1", "q2|dev|selected|from_runs|1"])


class HistoryModelTest(unittest.TestCase):
    """Both kinds of stored table are read, and one row per key survives:
    the highest revision, then the batch read last."""

    def test_keyed_and_batch_tables_are_read_together(self):
        import tempfile
        d = pathlib.Path(tempfile.mkdtemp())
        (d / "tables.txt").write_text("opt_case__t_seed\nopt.case\nopt.answer\nopt.nothing\nother.case\n")
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            history_model.main(["--tables", str(d / "tables.txt"), "--database", "store", "--out",
                                str(d / "h.malloy")])
        model = (d / "h.malloy").read_text()
        case_sql = history_model.raw_sql("case", ["opt_case__t_seed", "opt.case"], None)
        self.assertIn(case_sql, model)
        self.assertLess(case_sql.index("from opt_case__t_seed"), case_sql.index("from opt.case"))
        self.assertNotIn("opt.nothing", model)
        self.assertNotIn("other.case", model)
        self.assertIn("static no", out.getvalue())

    def test_only_keyed_tables_is_static(self):
        self.assertTrue(history_model.is_static({"case": ["opt.case"], "answer": ["opt.answer"]}))
        self.assertFalse(history_model.is_static({"case": ["opt.case"], "answer": ["opt_answer__x"]}))
        self.assertFalse(history_model.is_static({}))

    def test_the_highest_revision_wins_then_the_last_batch(self):
        sql = history_model.raw_sql("golden", ["a", "b"], None)
        self.assertIn('partition by "target", "qid" order by try_cast("revision" as integer) desc nulls last, '
                      'try_cast("at" as timestamp) desc nulls last, "__part" desc', sql)
        sql = history_model.raw_sql("answer", ["a", "b"], None)
        self.assertIn('partition by "run_id", "qid", "attempt" order by "__part" desc', sql)

    def test_two_contents_at_one_revision_are_decided_by_when_written_not_load_order(self):
        """The demo held one key twice at revision 1, in two batches: the later write must win whichever
        batch is read last."""
        import shutil as sh
        import subprocess
        import tempfile
        if not sh.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        old = {"target": "t", "qid": "a", "revision": 1, "workflow_run_id": "w", "at": "2026-12-02T10:00:00+00:00",
               "kind": "scalar", "status": "provisional", "value_json": "1"}
        new = {**old, "at": "2026-12-03T10:00:00+00:00", "status": "verified"}
        for name, r in (("seed", old), ("d2", new)):
            record.write(d, "golden", name, [r])
        for order in (["d2", "seed"], ["seed", "d2"]):
            parts = [f"read_csv('{d}/opt_golden__{b}.csv', all_varchar = true)" for b in order]
            sql = history_model.raw_sql("golden", parts, None)
            out = subprocess.run(["duckdb", "-json", "-c", f"select status from ({sql})"], capture_output=True, text=True)
            self.assertEqual(json.loads(out.stdout), [{"status": "verified"}], (order, out.stderr))

    def test_the_dedupe_runs_in_duckdb(self):
        import shutil as sh
        import subprocess
        import tempfile
        if not sh.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        rows = [{"target": "t", "qid": "a", "revision": r, "workflow_run_id": "w", "kind": "scalar",
                 "status": "verified", "value_json": str(r)} for r in (1, 3, 2)]
        for i, r in enumerate(rows):
            record.write(d, "golden", f"b{i}", [r])
        parts = [f"read_csv('{f}', all_varchar = true)" for f in sorted(d.glob("opt_golden__*.csv"))]
        sql = history_model.raw_sql("golden", parts, "t")
        r = subprocess.run(["duckdb", "-csv", "-c", f"select qid, revision, value_json from ({sql})"],
                           capture_output=True, text=True)
        self.assertEqual(r.stdout.split(), ["qid,revision,value_json", "a,3,3"], r.stderr)

    def test_a_step_the_run_went_past_is_not_running(self):
        """Seen on two runs: a sample-logs step with no stored end read as
        "Measure quality: running" after the run had gone on and finished."""
        import shutil as sh
        import subprocess
        import tempfile
        if not sh.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        at = record.now()
        def step(wf, seq, task, event, command=None, status=""):
            record.write(d, "step", f"{wf}_{seq}_{event[0]}", [{
                "workflow_run_id": wf, "target": "t", "seq": seq, "task": task, "kind": record.TASK_KIND[task],
                "event": event, "at": at, "status": status, "command": command}])
        with contextlib.redirect_stdout(io.StringIO()):
            # The run's first step never ended; the next task began (rows from
            # before `command` was stored, so it is null).
            step("a", 1, "sample-logs", "started")
            step("a", 2, "improve-quality", "started")
            step("a", 2, "improve-quality", "ended", status="done")
            # A command left open (exit 3) and run again later in the step.
            step("b", 1, "improve-quality", "started")
            step("b", 2, "improve-quality", "started", command=True)
            step("b", 3, "improve-quality", "started", command=True)
            step("b", 3, "improve-quality", "ended", command=True, status="done")
            # A run still going: its step and its command are running.
            step("c", 1, "measure-quality", "started")
            step("c", 2, "measure-quality", "started", command=True)
        parts = [f"read_csv('{f}', all_varchar = true)" for f in sorted(d.glob("opt_step__*.csv"))]
        sql = history_model.STEPS.format(step=history_model.raw_sql("step", parts, "t"))
        r = subprocess.run(["duckdb", "-csv", "-noheader", "-c",
                            f"select workflow_run_id || seq || '=' || status from ({sql}) order by 1"],
                           capture_output=True, text=True)
        self.assertEqual(r.stdout.split(), ["a1=done", "a2=done", "b1=running", "b2=done", "b3=done",
                                            "c1=running", "c2=running"], r.stderr)

    def test_a_command_that_failed_and_then_passed_is_retried_not_stopped(self):
        """Seen in the app: a measure that failed (exit 1) and passed when it
        was run again read as "Improve quality: stopped: its command failed
        (exit 1)" in the run's story, though the workflow went on and ended
        done."""
        import shutil as sh
        import subprocess
        import tempfile
        if not sh.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        at = record.now()
        def step(wf, seq, task, event, command=False, status="", reason="", label="", run_id=""):
            record.write(d, "step", f"{wf}_{seq}_{event[0]}", [{
                "workflow_run_id": wf, "target": "t", "seq": seq, "task": task, "kind": record.TASK_KIND[task],
                "event": event, "at": at, "status": status, "reason": reason, "command": command, "label": label,
                "run_id": run_id}])
        def command(wf, seq, status, reason="", label="", run_id=""):
            step(wf, seq, "improve-quality", "started", True, label=label, run_id=run_id)
            step(wf, seq, "improve-quality", "ended", True, status, reason, label=label, run_id=run_id)
        with contextlib.redirect_stdout(io.StringIO()):
            # r: the same command failed, then passed; the workflow ended done.
            step("r", 1, "improve-quality", "started")
            command("r", 2, "stopped", "exit 1", "Baseline, run a of check 1", "q-r-1a")
            command("r", 3, "done", "", "Baseline, run a of check 1", "q-r-1a")
            command("r", 4, "done", "", "Diagnose the failures", "q-r-1a")
            step("r", 1, "improve-quality", "ended", status="done")
            # o: an older run, which stored no label: the same measurement, run again.
            step("o", 1, "improve-quality", "started")
            command("o", 2, "stopped", "exit 2", run_id="q-o-1a")
            command("o", 3, "done", run_id="q-o-1a")
            step("o", 1, "improve-quality", "ended", status="done")
            # f: a command failed and nothing ran it again, and the workflow went on and ended done.
            step("f", 1, "improve-quality", "started")
            command("f", 2, "stopped", "exit 1", "Check the setup")
            step("f", 1, "improve-quality", "ended", status="done")
            # s: the workflow itself was ended stopped, with its reason.
            step("s", 1, "improve-quality", "started")
            command("s", 2, "stopped", "exit 1", "Check the setup")
            step("s", 1, "improve-quality", "ended", status="stopped", reason="budget_reached")
            # b: the workflow step stopped, then the same task began again and finished: done.
            step("b", 1, "improve-quality", "started")
            step("b", 1, "improve-quality", "ended", status="stopped", reason="too_few_targets")
            step("b", 2, "improve-quality", "started")
            step("b", 2, "improve-quality", "ended", status="done")
        parts = {t: [] for t in record.SCHEMA}
        parts["step"] = [f"read_csv('{f}', all_varchar = true)" for f in sorted(d.glob("opt_step__*.csv"))]
        src = history_model.sources(parts, "t")
        run = lambda sql: subprocess.run(["duckdb", "-csv", "-noheader", "-c", sql], capture_output=True, text=True)  # noqa: E731
        r = run(f"select workflow_run_id || seq || '=' || status from ({src['steps']}) order by 1")
        self.assertEqual(r.stdout.split(), ["b1=stopped", "b2=done", "f1=done", "f2=stopped", "o1=done", "o2=retried", "o3=done",
                                            "r1=done", "r2=retried", "r3=done", "r4=done",
                                            "s1=stopped", "s2=stopped"], r.stderr)
        # A kind takes its workflow step's status: a command that failed inside a workflow that ended done is
        # not a stop, whether it was run again or not.
        r = run("select workflow_run_id || '=' || status || ':' || coalesce(reason_label, '') "
                f"from ({src['kind_status_labelled']}) order by 1")
        self.assertEqual(r.stdout.splitlines(), ["b=done:", "f=done:", "o=done:", "r=done:", "s=stopped:the budget was reached"],
                         r.stderr)
        # The timeline says which try measured, which was the first attempt, and keeps a diagnosis its own label.
        r = run(f"select seq || '=' || label || '|' || status from ({src['timeline']}) "
                "where workflow_run_id = 'r' order by seq")
        self.assertEqual([l.split("=", 1)[1].strip('"') for l in r.stdout.splitlines()],
                         ["Improve quality|done", "Baseline, run a of check 1|retried",
                          "Baseline, run a of check 1|done", "Diagnose the failures|done"], r.stderr)
        self.assertEqual(record.STATUS_LABEL["retried"], "failed once, then passed when it was run again")
        # Only a workflow that stopped needs a person.
        r = run(f"select n from ({src['attention']}) where what = 'stopped'")
        self.assertEqual(r.stdout.strip(), "1", r.stderr)

    def test_a_model_reads_only_its_targets_batches(self):
        """One database holds every target's batches, and each table read is
        a round trip: a model that read them all asked for three times the
        tables it used. A batch is named after its workflow run, whose id
        starts with its target."""
        wf = record.workflow_id("f1_racing", datetime.datetime(2026, 12, 3, 5, 42))
        other = record.workflow_id("feederwatch", datetime.datetime(2026, 12, 3, 4, 27))
        mine = [record.table_name("step", record.step_batch(wf, 3, "started", "improve-quality", True)),
                record.table_name("answer", record.quality_label(wf, 1, "a", None)),
                record.table_name("timing", record.latency_label(wf, 1)), "opt.case", "opt_case__f1_racing_seed"]
        theirs = [record.table_name("answer", record.quality_label(other, 1, "a", None)),
                  record.table_name("step", f"{other}_l003_s12_iq")]
        for t in mine:
            self.assertTrue(history_model.of_target(t, "f1_racing"), t)
        for t in theirs:
            self.assertFalse(history_model.of_target(t, "f1_racing"), t)
            self.assertTrue(history_model.of_target(t, "feederwatch"), t)
            self.assertTrue(history_model.of_target(t, None), t)   # no target: every batch
        d = pathlib.Path(tempfile.mkdtemp())
        (d / "tables.txt").write_text("\n".join(mine + theirs) + "\n")
        with contextlib.redirect_stdout(io.StringIO()):
            history_model.main(["--tables", str(d / "tables.txt"), "--database", "store", "--target", "f1_racing",
                                "--out", str(d / "history.malloy")])
        model = (d / "history.malloy").read_text()
        self.assertIn(mine[1], model)
        for t in theirs:
            self.assertNotIn(t, model)

    def test_every_source_runs_and_reads_each_stored_table_once(self):
        """Each source is one statement whose parts are named once and read
        once. A source used to carry a copy of a part's SQL for every place
        that read it: a candidate's status read the answers four times."""
        import shutil as sh
        import subprocess
        src = history_model.sources({t: [f"opt_{t}__only"] for t in record.SCHEMA}, "t")
        for name, sql in src.items():
            for t in record.SCHEMA:
                self.assertLessEqual(len(re.findall(rf"\bfrom opt_{t}__only\b", sql)), 2 if t in ("case", "golden") else 1,
                                     f"{name} reads {t} more than once")
        self.assertIn("h_answer as materialized", src["candidate_status"])
        if not sh.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        empty = history_model.sources({t: [] for t in record.SCHEMA}, "t")
        for name, sql in empty.items():
            r = subprocess.run(["duckdb", "-c", f"select count(*) from ({sql}) x"], capture_output=True, text=True)
            self.assertEqual(r.returncode, 0, f"{name}: {r.stderr[:400]}")


class RepoGuardTest(Base):
    def test_a_model_repo_that_does_not_exist_is_refused_at_begin(self):
        (self.set / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "p"\nrepo = "../gone"\n')
        msg = self.refused("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn("[model] repo", msg)
        self.assertFalse((self.out / "state.json").exists())
        (self.tmp / "here").mkdir()
        (self.set / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "p"\nrepo = "../here"\n')
        self.assertEqual(self.R("begin", "--task", "measure-quality", "--target", TARGET)[0], 0)


class WilsonTest(unittest.TestCase):
    """The 95% Wilson score interval, against published values."""

    def test_none_passed(self):
        low, high = record.wilson(0, 10)
        self.assertEqual(low, 0.0)
        self.assertAlmostEqual(high, 0.2775, places=4)

    def test_all_passed(self):
        low, high = record.wilson(10, 10)
        self.assertAlmostEqual(low, 0.7225, places=4)
        self.assertEqual(high, 1.0)

    def test_middle(self):
        low, high = record.wilson(5, 10)
        self.assertAlmostEqual(low, 0.2366, places=4)
        self.assertAlmostEqual(high, 0.7634, places=4)
        low, high = record.wilson(6, 7)
        self.assertAlmostEqual(low, 0.4869, places=4)
        self.assertAlmostEqual(high, 0.9743, places=4)

    def test_nothing_scored_has_no_range(self):
        self.assertIsNone(record.wilson(0, 0))


class StoredTextTest(Base):
    """What the app's drill-down reads: per answer, measurement, candidate and step."""

    def test_an_answer_stores_what_the_answerer_did(self):
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {"qid": q, "split": "dev", "expectedEntities": {"required": ["measure:s:total", "dimension:s:year"]}})
            + "\n" for q in QIDS))
        self.fake.attempt = {"final_query": "run: s -> { aggregate: total }", "answer_text": "It is 42.\n" * 400,
                             "num_turns": 5, "wall_seconds": 15.5, "host_tool_uses": 4, "cost_usd": 0.2,
                             "input_tokens": 224, "cache_read_tokens": 90000, "cache_write_tokens": 10000,
                             "output_tokens": 1500}
        self.fake.score = {"reason": "The answer states 42,\n  as the rows do.", "judge_cost_usd": 0.1,
                           "model_gap": ["summer, on orders", "active user, on users"]}
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        a = self.rows("opt_answer__")[0]
        self.assertEqual(a["final_query"], "run: s -> { aggregate: total }")
        self.assertEqual(a["judge_reason"], "The answer states 42, as the rows do.")  # one line
        self.assertEqual(a["model_gap"], "summer, on orders; active user, on users")
        self.assertLessEqual(len(a["answer_text"]), 2000)                            # cut, and says so
        self.assertTrue(a["answer_text"].endswith(record.CUT))
        self.assertEqual((a["seconds"], a["turns"], a["tool_calls"]), ("15.5", "5", "4"))
        self.assertAlmostEqual(float(a["cost_usd"]), 0.3)
        # What it read is every token it was sent, cache reads and writes included; not the few after the cache.
        self.assertEqual((a["input_tokens"], a["output_tokens"]), ("100224", "1500"))
        self.assertEqual(a["entities_required"], "dimension:s:year,measure:s:total")
        self.assertEqual(a["entities_delivered"], "measure:s:total")
        (m,) = self.rows("opt_measurement__")
        self.assertEqual((m["answerer_model"], m["judge_model"], m["max_turns"]), ("sonnet", "opus", "30"))
        self.assertAlmostEqual(float(m["cost_usd"]), 2.0)
        self.assertTrue(m["ended_at"])

    def test_an_old_ledger_stores_empty_columns(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        a = self.rows("opt_answer__")[0]
        for c in ("final_query", "answer_text", "judge_reason", "seconds", "turns", "tool_calls", "cost_usd",
                  "entities_required", "entities_delivered", "model_gap"):
            self.assertEqual(a[c], "", c)

    def test_every_step_says_what_it_did(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure")
        run = f"q-{self.state()['workflow']}-1a"
        self.R("exec", "--", "EVAL", "diagnose", "--run", run, "--secret", "never stored")
        labels = [r["label"] for r in self.rows("opt_step__") if r["event"] == "started"]
        self.assertEqual(labels, ["Improve quality", "Baseline, run a of check 1", "Baseline, run b of check 1",
                                  "Candidate 1, run a of check 2", "Diagnose the failures"])
        self.assertTrue(all(r["label"] for r in self.rows("opt_step__") if r["command"] == "true"))
        diag = [r for r in self.rows("opt_step__") if r["label"] == "Diagnose the failures"]
        self.assertEqual({r["run_id"] for r in diag}, {run})
        for f in self.out.glob("opt_step__*.csv"):
            self.assertNotIn("never stored", f.read_text())

    def test_a_replay_stores_each_querys_band_and_text(self):
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.R("measure")
        t = self.rows("opt_timing__")[0]
        self.assertEqual((t["min_ms"], t["max_ms"], t["query_text"], t["times_run"]),
                         ("90.0", "120.0", "run: s -> v", "4"))
        self.assertEqual(self.rows("opt_step__")[1]["label"], "Replay")

    def test_a_replay_stores_the_bytes_each_row_read(self):
        """What a replayed row cost the warehouse: the bytes Publisher's timed
        call reported (queryCostBytes). A row the warehouse reported none for
        stays empty: the app says "not recorded", never zero."""
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.R("measure")
        rows = sorted(self.rows("opt_timing__"), key=lambda t: t["query_id"])
        self.assertEqual([t["bytes"] for t in rows], ["5000", "10000", ""])
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        parts = {t: [f"read_csv('{f}', all_varchar = true)" for f in sorted(self.out.glob(f"{record.PREFIX}{t}__*.csv"))]
                 for t in record.SCHEMA}
        src = history_model.sources(parts, TARGET)
        # One run of each (bytes_once), a day of the workload (each as often as it runs), and how many reported any.
        r = subprocess.run(["duckdb", "-json", "-c", "select bytes_once, bytes_weighted, bytes_recorded, queries "
                            f"from ({src['measurement_totals']}) x"], capture_output=True, text=True)
        self.assertEqual(json.loads(r.stdout), [{"bytes_once": 15000.0, "bytes_weighted": 60000.0,
                                                 "bytes_recorded": 2, "queries": 3}], r.stderr)
        r = subprocess.run(["duckdb", "-json", "-c", "select query_id, weighted_bytes, in_latest_replay "
                            f"from ({src['timing_detail']}) x order by 1"], capture_output=True, text=True)
        self.assertEqual([(t["weighted_bytes"], str(t["in_latest_replay"]).lower() == "true") for t in json.loads(r.stdout)],
                         [(20000.0, True), (40000.0, True), (None, True)], r.stderr)


class SchemaTest(unittest.TestCase):
    def test_no_forbidden_column(self):
        for t, (_, cols) in record.SCHEMA.items():
            if t not in record.SET_TABLES:
                self.assertFalse({c for c, _, _ in cols} & FORBIDDEN, t)
        self.assertTrue(set(record.SET_TABLES) <= set(record.SCHEMA))

    def test_every_stored_text_column_is_declared_with_a_limit(self):
        """A run's table may hold free text only in a column STORED_TEXT names."""
        text = {"final_query", "answer_text", "judge_reason", "query_text", "title", "summary", "label"}
        have = {(t, c) for t, (_, cols) in record.SCHEMA.items() if t not in record.SET_TABLES
                for c, _, _ in cols if c in text and (t, c) != ("log_sample", "label")}
        self.assertEqual(have, set(record.STORED_TEXT))
        # A judge's reason is stored whole: a long one is not cut at a few lines.
        self.assertEqual(record.clip("answer", "judge_reason", "x" * 999), "x" * 999)
        self.assertEqual(record.clip("answer", "judge_reason", "x" * 9999)[-len(record.CUT):], record.CUT)
        self.assertEqual(len(record.clip("answer", "judge_reason", "x" * 9999)), 4000)
        self.assertIsNone(record.clip("answer", "answer_text", ""))

    def test_no_column_is_value_indexed(self):
        """No question or golden text goes to a value index."""
        model = history_model.build({t: [] for t in record.SCHEMA}, "duckdb", TARGET)
        self.assertNotIn("#(index", model)
        app = (HERE.parent / "templates" / "history-package" / "public" / "app.js").read_text()
        self.assertNotIn("run: goldens", app)  # the app never queries the golden source

    def test_every_row_has_workflow_and_target_and_keys_are_columns(self):
        for t, (keys, cols) in record.SCHEMA.items():
            names = {c for c, _, _ in cols}
            self.assertTrue({"workflow_run_id", "target"} <= names, t)
            self.assertTrue(set(keys) <= names, t)

    def test_every_column_reaches_the_model(self):
        model = history_model.build({t: [] for t in record.SCHEMA}, "duckdb", TARGET)
        for t, (_, cols) in record.SCHEMA.items():
            for c, _, _ in cols:
                self.assertIn(f'"{c}"', model, f"{t}.{c} is not read by the model")
        self.assertIn(f"where \"target\" = '{TARGET}'", model)

    def app_views(self, filtered: bool = False) -> set[tuple[str, str]]:
        """The views the app runs whole, or (`filtered`) only filtered to one
        run, measurement, answer, question, candidate or query."""
        app = (HERE.parent / "templates" / "history-package" / "public" / "app.js").read_text()
        return set(re.findall(r"one\('(\w+)', '(\w+)'," if filtered else r"'run: (\w+) -> (\w+)'", app))

    def test_the_app_views_exist(self):
        model = history_model.build({t: [] for t in record.SCHEMA}, "duckdb")
        views = self.app_views() | self.app_views(filtered=True)
        self.assertIn(("answers", "one"), views)
        self.assertIn(("timeline", "by_time"), views)
        self.assertIn(("questions", "by_question"), views)
        for source, view in views:
            body = model.split(f"source: {source} is", 1)[1].split("\nsource:", 1)[0]
            self.assertIn(f"view: {view} is", body, f"{source} -> {view}")

    def test_the_app_build_runs_every_page_view(self):
        """The build's step that runs each view the page runs names them all."""
        doc = (HERE.parent / "workflows" / "build-history-app.md").read_text()
        named = set(re.findall(r"`(\w+) ->\s+(\w+)`", doc))
        self.assertEqual(self.app_views() - named, set())
        self.assertTrue(self.app_views(filtered=True))

    def test_the_app_shows_a_key_in_one_place(self):
        """The app shows answer keys to the person: `-opt` is readable by
        modelers only. One view returns a key's value and its derivation
        queries, `key_history -> revisions`, which a question's page and an
        answer's page run filtered to one question. No list the app loads
        whole carries one, so a key is never fetched for a page that does
        not show it."""
        model = history_model.build({t: [] for t in record.SCHEMA}, "duckdb", TARGET)
        key_cols = ("value_json", "canonical_query", "verify_query", "golden_json", "record_json", "agreement_note")
        shows = set()
        for source, view in self.app_views() | self.app_views(filtered=True):
            body = self.view_body(model, source, view)
            if any(col in body for col in key_cols):
                shows.add((source, view))
        self.assertEqual(shows, {("key_history", "revisions")})
        self.assertNotIn(("key_history", "revisions"), self.app_views())  # only ever filtered to one question
        body = self.view_body(model, "key_history", "revisions")
        for col in ("value_json", "canonical_query", "verify_query", "record_json"):
            self.assertIn(col, body)

    def test_no_sql_says_the_word_a_managed_database_refuses(self):
        """Publisher refuses raw SQL on a managed database that holds the word
        "query" anywhere, a comment or a string included, and the whole model
        then fails to load. Column names such as query_id are fine."""
        model = history_model.build({t: [] for t in record.SCHEMA}, "store", TARGET)
        for block in re.findall(r'sql\("""(.*?)"""\)', model, flags=re.S):
            self.assertIsNone(re.search(r"\bquery\b", block, flags=re.I), re.search(r".{0,60}\bquery\b.{0,20}", block, flags=re.I | re.S))

    def view_body(self, model: str, source: str, view: str) -> str:
        body = model.split(f"source: {source} is", 1)[1].split("\nsource:", 1)[0]
        return body.split(f"view: {view} is", 1)[1].split("\n  view:", 1)[0]

    def test_the_app_shows_what_a_hosted_quality_run_records(self):
        model = history_model.build({t: [] for t in record.SCHEMA}, "duckdb", TARGET)
        detail = self.view_body(model, "workflows", "run_detail")
        row = self.view_body(model, "workflows", "run_row")
        # A rerun is told from a run of the set; flips are counted by class.
        self.assertIn("measurements.rerun", detail)
        self.assertIn("nest: flip_classes", detail)
        self.assertIn("check_splits.low, check_splits.high", detail)
        # Which kept candidate each one was built on, in the runs table too.
        self.assertIn("candidates.base_candidate_id", row)
        self.assertIn("base_candidate_id", self.view_body(model, "candidates", "candidate_row"))
        # An improve run's baseline check, shown even when it is INVALID.
        for m in ("baseline_low", "baseline_high", "baseline_out_of", "baseline_valid", "baseline_checks"):
            self.assertIn(m, row)
        self.assertIn("count(*) filter (where role = 'baseline' and verdict = 'VALID') as baseline_valid", model)
        # The run's numbers are computed once a run, in a source of their own that the runs table joins.
        self.assertIn("join_one: facts is run_facts on workflow_run_id = facts.workflow_run_id", model)
        self.assertIn("group_by: workflow_run_id, check_n, cause, owner",
                      self.view_body(model, "flips", "by_class"))
        # Inconclusive is a status of its own, with its words.
        self.assertIn("when 'inconclusive' then 'inconclusive'", model)

    def test_the_app_appends_nested_nodes_not_their_text(self):
        """A list of links in one cell printed each link's full URL: h() must flatten fully."""
        app = (HERE.parent / "templates" / "history-package" / "public" / "app.js").read_text()
        self.assertIn("kids.flat(Infinity)", app)
        self.assertNotIn("innerHTML =", app)  # DOM calls only: a model value is always text

    def test_every_task_name_is_known(self):
        tasks = {f.stem for f in (HERE.parent / "workflows").glob("*.md")} - {"concepts"}
        self.assertEqual(tasks, set(record.TASK_KIND) | set(record.CHAINS))
        for chain, parts in record.CHAINS.items():
            # A chain is recorded as its tasks: each is one, and each after the
            # first stays in the first one's workflow run.
            self.assertNotIn(chain, record.TASK_KIND)
            self.assertTrue(set(parts) <= set(record.TASK_KIND))
            self.assertTrue(set(parts[1:]) <= set(record.LEADS_INTO.get(parts[0], ())))
        tasks |= {f.stem for f in (HERE.parent / "workflows").glob("*.md")} - {"concepts"}
        tasks -= set(record.CHAINS)
        self.assertEqual(tasks - set(record.TASK_KIND), set())
        self.assertTrue(set(record.TASK_KIND.values()) <= set(record.KINDS))
        self.assertEqual(set(record.TASK_CODE), set(record.TASK_KIND))

    def test_unknown_value_is_refused(self):
        with self.assertRaises(SystemExit) as e:
            record.check_row("candidate_event", {"candidate_id": "c", "event": "drafted"})
        self.assertIn("Invalid candidate_event.event", str(e.exception))

    def test_eval_word_sources_the_env_file(self):
        argv = record.expand(["EVAL", "diagnose", "--set", "/tmp/set"], pathlib.Path("/tmp/eval-env.sh"))
        self.assertEqual(argv[:2], ["sh", "-c"])
        self.assertIn(". /tmp/eval-env.sh", argv[2])
        self.assertIn("eval.py diagnose --set /tmp/set", argv[2])
        self.assertEqual(record.expand(["true"], pathlib.Path("/x")), ["true"])

    def test_served_from_list_is_flattened(self):
        self.assertEqual(record.served('["none", "fw_rollup"]'), "none,fw_rollup")
        self.assertEqual(record.served(None), "")


class HistoryAppTest(unittest.TestCase):
    """history_model.py --package: the model, the page, the run page and the next version, in one call."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.copy = self.tmp / f"{TARGET}-opt"
        self.copy.mkdir()
        (self.tmp / "tables.txt").write_text(f"opt_workflow__{TARGET.replace('-', '_')}_x\n")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def build(self, *extra):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            history_model.main(["--tables", str(self.tmp / "tables.txt"), "--database", "store",
                                "--target", TARGET, "--package", str(self.copy), *extra])
        return out.getvalue()

    def version(self):
        return json.loads((self.copy / "publisher.json").read_text())["version"]

    def test_every_rebuild_is_a_new_version(self):
        (self.copy / "publisher.json").write_text(json.dumps({"name": f"{TARGET}-opt", "version": "0.1.0",
                                                              "description": "kept"}))
        self.assertIn("version 0.1.1", self.build("--run", "w_1"))
        self.build("--run", "w_2")
        meta = json.loads((self.copy / "publisher.json").read_text())
        self.assertEqual((meta["version"], meta["description"]), ("0.1.2", "kept"))

    def test_a_new_copy_starts_at_0_1_0(self):
        (self.copy / "publisher.json").write_text(json.dumps({"name": f"{TARGET}-opt"}))
        self.build("--new-package")
        self.assertEqual(self.version(), "0.1.0")

    def test_a_copy_with_no_version_goes_above_the_highest_published(self):
        """Seen on a run: the draft's publisher.json named no version, so the
        rebuild printed 0.1.0 while 0.1.2 was already published."""
        (self.copy / "publisher.json").write_text(json.dumps({"name": f"{TARGET}-opt"}))
        with self.assertRaises(SystemExit) as e:
            self.build()
        self.assertIn("--published-version", str(e.exception))
        self.assertIn("version 0.1.3", self.build("--published-version", "0.1.2"))
        # The copy's own version counts too: the higher of the two is bumped.
        (self.copy / "publisher.json").write_text(json.dumps({"name": "x", "version": "0.2.0"}))
        self.assertIn("version 0.2.1", self.build("--published-version", "0.1.2"))

    def test_the_highest_published_version_is_read_past_latest(self):
        import urllib.error
        from unittest import mock
        sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
        import publisher_rest
        held = {"": {"versionId": "0.1.0"}, "?versionId=0.1.1": {}, "?versionId=0.1.2": {}}

        def get_json(base, path):
            q = path[path.index("?"):] if "?" in path else ""
            if q not in held:
                raise urllib.error.HTTPError(path, 404, "nf", {}, io.BytesIO(b"{}"))
            return held[q]
        (self.copy / "publisher.json").write_text(json.dumps({"name": f"{TARGET}-opt"}))
        with mock.patch.object(publisher_rest, "get_json", get_json):
            out = self.build("--publisher", "https://d", "--environment", "demo")
        self.assertIn("highest published 0.1.2", out)
        self.assertEqual(self.version(), "0.1.3")
        # A package never published (latest is 404) starts at 0.1.0.
        held.clear()
        (self.copy / "publisher.json").write_text(json.dumps({"name": f"{TARGET}-opt"}))
        with mock.patch.object(publisher_rest, "get_json", get_json):
            self.build("--publisher", "https://d", "--environment", "demo")
        self.assertEqual(self.version(), "0.1.0")

    def test_a_listing_that_drops_tables_the_model_read_is_refused(self):
        """Seen on a run: only the `main` schema was listed, so the rebuilt
        model lost opt.case and opt.golden, and the next set pull would fail."""
        (self.copy / "publisher.json").write_text(json.dumps({"name": "x", "version": "0.1.2"}))
        (self.tmp / "tables.txt").write_text("opt_workflow__w_1\nopt.case\nopt.golden\nopt.set_meta\n")
        self.build()
        (self.tmp / "tables.txt").write_text("opt_workflow__w_1\nopt_workflow__w_2\n")
        before = (self.copy / "history.malloy").read_text()
        with self.assertRaises(SystemExit) as e:
            self.build()
        self.assertIn("opt.case, opt.golden, opt.set_meta", str(e.exception))
        self.assertIn("`opt` schema", str(e.exception))
        self.assertEqual((self.copy / "history.malloy").read_text(), before)
        self.assertEqual(self.version(), "0.1.3")  # nothing was bumped either

    def test_a_set_with_questions_needs_its_tables(self):
        d = self.tmp / "set"
        d.mkdir()
        (d / "cases.jsonl").write_text('{"qid": "q1"}\n')
        (self.copy / "publisher.json").write_text(json.dumps({"name": "x", "version": "0.1.2"}))
        with self.assertRaises(SystemExit) as e:
            self.build("--set", str(d))
        self.assertIn("names no case table", str(e.exception))
        (self.tmp / "tables.txt").write_text("opt_workflow__w_1\nopt.case\nopt.golden\n")
        self.assertIn("version 0.1.3", self.build("--set", str(d)))

    def test_the_app_is_one_page_that_names_the_run_it_was_built_after(self):
        """A console lists every .html file under public/ as a data app, so a
        second page for the run showed as a second app. The one page names the
        run, and the Overview links to it."""
        out = self.build("--run", "ev_registrations_2026_20261202_0710", "--new-package")
        self.assertIn("page index.html#/run/ev_registrations_2026_20261202_0710", out)
        self.assertTrue((self.copy / "history.malloy").is_file())
        index = (self.copy / "public" / "index.html").read_text()
        template = (HERE.parent / "templates" / "history-package" / "public" / "index.html").read_text()
        # It names the target too, so the app shows whose history it is before it asks the model anything.
        self.assertEqual(index, template.replace(
            '<html lang="en">',
            f'<html lang="en" data-run="ev_registrations_2026_20261202_0710" data-target="{TARGET}">'))
        self.assertEqual(sorted(f.name for f in (self.copy / "public").rglob("*.html")), ["index.html"])
        app = (self.copy / "public" / "app.js").read_text()
        self.assertIn("dataset.run", app)
        self.assertIn("dataset.target", app)

    def test_the_app_is_whole_in_the_copy(self):
        """The page, its own script, words and styles, and the data app kit it
        imports: a page whose kit is missing loads blank."""
        self.build("--new-package")
        public = self.copy / "public"
        for f in ("index.html", "app.js", "app.css", "words.js", "kit/kit.js", "kit/kit.css", "kit/themes.css",
                  "kit/vendor/d3.min.js"):
            self.assertTrue((public / f).is_file(), f)
        self.assertFalse((public / "words.test.mjs").exists())
        html = (public / "index.html").read_text()
        for ref in re.findall(r'(?:href|src)="\./([^"]+)"', html):
            self.assertTrue((public / ref).is_file(), ref)
        # A package draft refuses binary files: the kit holds none.
        for f in public.rglob("*"):
            if f.is_file():
                f.read_text()

    def test_an_older_versions_run_page_is_removed(self):
        self.build("--new-package")
        (self.copy / "public" / "run.html").write_text("<html data-run='w_0'>")  # what 0.0.32 wrote
        self.assertIn("page index.html#/run/w_1", self.build("--run", "w_1"))
        self.assertFalse((self.copy / "public" / "run.html").exists())
        # Built again with no run, the page names none.
        self.assertIn("page index.html\n", self.build() + "\n")
        self.assertNotIn("data-run", (self.copy / "public" / "index.html").read_text())

    def test_a_run_id_that_is_not_an_id_is_refused_before_writing(self):
        with self.assertRaises(SystemExit) as e:
            self.build("--run", '"><script>')
        self.assertIn("Invalid --run", str(e.exception))
        self.assertFalse((self.copy / "history.malloy").exists())


# Words retired by the cleanup. Spelled in pieces so this file passes its own check.
OLD_WORDS = ["sp" + "eed", "fla" + "ke", "change" + "_id", "optimize" + "_quality"]
# Host-specific names that never appear under skills/.
HOST_WORDS = ["agent " + "computer", "create_database" + "_table", "stage" + "_work", "cred" + "ible",
              "cred " + "add", "cred " + "token"]
# The files the optimize workflows added under skills/eval-loop. Older files
# still use some of the old words.
OWNED = ["record.py", "record_test.py", "history_model.py", "flip_triage.py", "sample_logs.py",
         "sample_logs_test.py", "derive_keys.py", "derive_keys_test.py", "logs_rows.py", "set_store.py",
         "set_store_test.py", "pull_set.py", "pull_set_test.py", "truth_query.py"]


class VocabularyTest(unittest.TestCase):
    def owned_files(self):
        files = [HERE / f for f in OWNED]
        files += sorted((HERE.parent / "templates" / "history-package" / "public").glob("*"))
        files += sorted(p for p in (PKG / "skill_sets").rglob("*") if p.is_file() and p.suffix != ".md")
        return files

    def test_no_retired_word_in_code(self):
        for f in self.owned_files():
            text = f.read_text().lower()
            for w in OLD_WORDS:
                self.assertFalse(w in text, f"{f.relative_to(PKG)} says {w!r}")

    def test_no_host_name_under_skills(self):
        for f in ([HERE / x for x in OWNED] + sorted((HERE.parent / "templates" / "history-package").rglob("*.*"))
                  + sorted((HERE.parent / "workflows").glob("*.md"))):
            text = f.read_text().lower()
            for w in HOST_WORDS:
                self.assertFalse(w in text, f"{f.relative_to(PKG)} says {w!r}")

    def test_no_doc_puts_a_flag_before_the_verb(self):
        # record.py takes its verb first: `record.py --set S set-rows` fails
        # with "invalid choice". A doc that defines R that way breaks every
        # command a reader builds from it.
        docs = sorted((HERE.parent).rglob("*.md"))
        for f in docs:
            for n, line in enumerate(f.read_text().splitlines(), 1):
                self.assertNotRegex(line, r"record\.py --(set|out|workdir|env-file)\b",
                                    f"{f.relative_to(PKG)}:{n} puts a flag before record.py's verb")

    def test_every_R_verb_in_markdown_exists(self):
        verbs = set(record.VERBS)
        docs = [*(PKG / "workflows").rglob("*.md"), *(PKG / "skill_sets").rglob("*.md"),
                *(HERE.parent / "workflows").glob("*.md")]
        unknown = set()
        for f in docs:
            for m in re.finditer(r"`R ([a-z][a-z-]*)", f.read_text()):
                if m[1] not in verbs:
                    unknown.add(f"{f.relative_to(PKG)}: R {m[1]}")
        self.assertEqual(unknown, set())


class FlipDefinition(unittest.TestCase):
    """A flip is pass <-> fail only; near_match and a missing verdict are not flips."""

    def test_flips(self):
        import record
        self.assertTrue(record.is_flip("match", "no_match"))
        self.assertTrue(record.is_flip("wrong", "match"))
        self.assertFalse(record.is_flip("match", "near_match"))
        self.assertFalse(record.is_flip("near_match", "no_match"))
        self.assertFalse(record.is_flip("match", None))
        self.assertFalse(record.is_flip("match", "match"))


class JudgeCheckTest(Base):
    """R judge-check: once per set version, counts only."""

    def fake_check(self, words, env_file, capture=False):
        if words[:2] == ["SCRIPT", "check_judge.py"]:
            out = pathlib.Path(words[words.index("--out") + 1])
            self.checked.append(words[words.index("--from-run") + 1])
            out.write_text(json.dumps({"judgeModel": "sonnet", "repeat": 3, "sampled": 10, "sure": 8,
                                       "sureChanged": 1, "changed": 2, "unstable": 1}))
            return 0, ""
        return self.fake(words, env_file, capture)

    def test_once_per_set_version(self):
        self.checked = []
        record.call = self.fake_check
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        label = self.state()["last_quality_run"]
        self.R("judge-check")
        rows = self.rows("opt_judge_check__")
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0]["run_id"], rows[0]["sure"], rows[0]["sure_changed"]), (label, "8", "1"))
        self.assertTrue(self.checked[0].endswith(label))
        # The same set version again: nothing runs.
        self.R("judge-check")
        self.assertEqual(len(self.checked), 1)
        self.R("judge-check", "--again")
        self.assertEqual(len(self.checked), 2)

    def test_refused_before_any_quality_run(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.refused("judge-check")


if __name__ == "__main__":
    unittest.main()
