"""`eval.py optimize` end to end on fixture runs, with no model call.

  cd skills/eval-loop/scripts && python3 -m unittest optimize_test

The whole improve-quality flow runs: R's verbs, the real keep rule
(accept.py), the golden audit and the lock. `record.call` is FakeEval (it writes
the run folders an eval run would), `record.run_agent` is a fake conductor
and repair agent, and `record.serve_model` records which model is served.
Every stop the paid runs hit (RUNLOG, 2026-12-10) is planted, and the run
must reach a decision with nobody watching.
"""
import argparse
import contextlib
from unittest import mock
import datetime
import io
import json
import os
import pathlib
import subprocess
import sys
import time
import unittest

sys.dont_write_bytecode = True
HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import record_test  # noqa: E402  (sets the test environment: lock in out, no session transcript)
from record_test import QIDS, TARGET, FakeEval  # noqa: E402
import optimize  # noqa: E402
import read_model  # noqa: E402
import record  # noqa: E402
import record_io  # noqa: E402
import refusals  # noqa: E402
from boxes import fixtures  # noqa: E402,F401  (quiet_git)

GOLD = {"authority": "data", "kind": "scalar", "status": "verified", "value": {"n": 1}, "canonicalQuery": "run: t -> n"}


class World(FakeEval):
    """FakeEval whose answers depend on the model served: the base fails q1;
    the edit fixes q1 and fails q7, where the judge doubts the golden. Under the
    repaired golden q7 passes. Run a of the baseline voids q4 once."""

    def __init__(self, work):
        super().__init__(work)
        self.serving = "baseline"
        self.repaired: set[str] = set()
        self.void_once = {"q4"}
        self.attempt = {"cost_usd": 0.1}
        self.real_accept = True
        # A planted stop: what the base and the edit answer instead of the
        # default (base fails q1; the edit fixes it and fails q7, whose golden
        # the judge doubts).
        self.base_verdicts: dict[str, str] = {}
        self.edit_verdicts: dict[str, str] | None = None
        self.models: dict[int, str] = {}  # candidate number -> the model its edit made (the serve command's)
        self.by_run: dict[str, dict[str, str]] = {}  # a run label's ending ("-1b") -> verdicts that run alone gives

    def model(self):
        v = {q: "match" for q in QIDS}
        if self.serving == "baseline":
            v["q1"] = "no_match"
            v.update(self.base_verdicts)
        elif self.edit_verdicts is not None:
            v.update(self.edit_verdicts)
        elif "q7" not in self.repaired:
            v["q7"] = "no_match"
        return v

    def __call__(self, words, env_file, capture=False):
        def flag(f):
            return words[words.index(f) + 1] if f in words else None
        if words[:2] == ["sh", "-c"] and words[2].startswith("serve "):
            # The serve command R runs ([optimize] serve): `serve <side> <candidate>`. A candidate's edit is
            # the model the conductor made for it (`models`, by candidate number); the base is the model
            # before any edit of this workflow run.
            _, side, cid = words[2].split()
            self.serving = self.models.get(int(cid.rsplit("_c", 1)[1]), "candidate") if side == "candidate" \
                else "baseline"
            self.calls.append(list(words))
            return 0, ""
        if words[:2] == ["EVAL", "run"]:
            label = flag("--label")
            d = pathlib.Path(flag("--out")) if flag("--out") else self.work / "runs" / label
            if "--rejudge" in words:
                # Judged again under today's key: only the named questions' verdicts move.
                only = set(flag("--only").split(","))
                evs = [json.loads(x) for x in (d / "events.jsonl").read_text().splitlines() if x.strip()]
                from boxes import answer_fixtures
                for e in evs:
                    if e.get("kind") == "score" and e["qid"] in only and e["qid"] in self.repaired:
                        e["verdict"] = "match"
                        # The judge's new reply, which Score reads.
                        (d / "artifacts" / e["qid"] / "judge.md").write_text(answer_fixtures.reply("match"))
                (d / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in evs))
                meta = json.loads((d / "run.json").read_text())
                meta["doubtedGoldens"] = [x for x in meta.get("doubtedGoldens") or [] if x["qid"] not in only]
                (d / "run.json").write_text(json.dumps(meta))
                self.calls.append(list(words))
                return 0, ""
            if "--rebuild" in words and "--recover" in words:
                voided = [q for q, why in self.reasons.get(label, {}).items() if why]
                self.reasons[label] = {}
                self.recovered[label] = voided
                self.verdicts[label] = {**self.verdicts[label], **{q: "match" for q in voided}}
            elif not (d / "run.json").is_file():
                self.verdicts[label] = {**self.model(), **next((v for end, v in self.by_run.items()
                                                                if label.endswith(end)), {})}
                self.run_meta[label] = {"modelSha": self.serving, "modelGitSha": self.serving}
                if self.serving == "candidate" and "q7" not in self.repaired and self.edit_verdicts is None:
                    self.doubted[label] = ["q7"]
                if label.endswith("-1a") and self.void_once:
                    q = self.void_once.pop()
                    self.verdicts[label] = {**self.verdicts[label], q: None}
                    self.reasons[label] = {q: "answerer_truncated"}
        return super().__call__(words, env_file, capture)


class OptimizeBase(record_test.Base):
    def setUp(self):
        super().setUp()
        self.fake = World(self.work)
        self.fake.finding_code = "AMBIGUOUS"  # what the conductor's edit below fixes: a doc that names the default
        record.call = self.fake
        (self.set / "cases.jsonl").write_text("".join(
            json.dumps({"qid": q, "question": f"question {q}?", "split": "dev", "golden": GOLD}) + "\n" for q in QIDS))
        self.agent_calls: list[dict] = []
        self.read_held_out = False
        self._agent, self._serve = record.run_agent, (record.serve_as, record.serve_command)
        record.run_agent = self.agent
        record.serve_as, record.serve_command = self.serve, lambda a: "serve"
        # The model reader is an agent call too: no test here may start a real one.
        self.reader_calls: list[dict] = []
        self._spawn = read_model.SPAWN
        read_model.SPAWN = self.reader
        os.environ["R_AGENT"] = "fake-agent"
        os.environ["R_HOLDER"] = "conductor-1"

    def reader(self, prompt, **kw):
        """The fake model reader: its reply, its cost, and when it was called."""
        self.reader_calls.append({"answer_runs": sum(1 for c in self.fake.calls if c[:2] == ["EVAL", "run"]),
                                  "candidates": sum(1 for r in self.agent_calls if r.get("task") == "candidate"), **kw})
        if kw.get("save_transcript"):
            kw["save_transcript"].parent.mkdir(parents=True, exist_ok=True)
            kw["save_transcript"].write_text('{"type": "result"}\n')
        reply = {"findings": [{"code": "AMBIGUOUS", "fields": ["measure:s:total"], "what": "no word on which rows",
                               "claim": {"kind": "quote", "text": "measure: total is amount.sum()"}}]}
        return record_test.argparse.Namespace(text=json.dumps(reply), cost_usd=0.8, num_turns=7, events=[])

    def tearDown(self):
        read_model.SPAWN = self._spawn
        record.run_agent, (record.serve_as, record.serve_command) = self._agent, self._serve
        os.environ.pop("R_AGENT", None)
        os.environ.pop("R_HOLDER", None)
        super().tearDown()

    def serve(self, a, st, side, who, tree):
        self.fake.serving = side
        return True

    def seal_a_holdout(self):
        """One sealed holdout golden for the conductor to read: a set of working
        questions only has no held-out golden (golden_audit.holds_held_out)."""
        (self.set / "held-out").mkdir(exist_ok=True)
        (self.set / "held-out" / "cases.jsonl").write_text(
            json.dumps({"qid": "h1", "split": "holdout", "golden": GOLD}) + "\n")

    def agent(self, words):
        def flag(f):
            return words[words.index(f) + 1]
        req = json.loads(pathlib.Path(flag("--request")).read_text())
        self.agent_calls.append(req)
        role, tr = flag("--role"), pathlib.Path(flag("--transcript"))
        calls = []
        if role == "conductor" and req.get("task") == "candidate":
            if self.read_held_out:
                self.seal_a_holdout()
                calls.append({"type": "tool_use", "id": "toolu_h", "name": "Read",
                              "input": {"file_path": str(self.set / "held-out" / "cases.jsonl")}})
            n = sum(1 for r in self.agent_calls if r.get("task") == "candidate")
            if n == 1:
                self.fake.serving = "candidate"  # the conductor edits the model
                resp = {"action": "edit", "targets": ["q1"], "title": "say what q1 counts", "kind": "describe",
                        "what": "a doc that names the default", "cost_usd": 0.5}
            else:
                resp = {"action": "stop", "why": "nothing else is worth trying", "cost_usd": 0.1}
        elif role == "repair":
            self.fake.repaired.add(req["qid"])
            rows = [{"n": 2}]
            resp = {"outcome": "repaired", "golden": {**GOLD, "value": {"n": 2}, "canonicalQuery": "run: t -> n2"},
                    "record": {"truthRows": rows, "independent": {"saw": ["question", "tables"], "rows": rows},
                               "direct": {"rows": [{"n": 2}]}},
                    "reason": "The golden summed the wrong grain; three derivations agree on the full total.",
                    "cost_usd": 0.4}
        else:
            # A reason that defends the lost question by its id (q3 is the one the planted edits lose).
            resp = {"explain": "the edit fixes the targets; q3 lost on a cut-off answer, not the edit", "cost_usd": 0.1}
        tr.write_text("".join(json.dumps({"type": "assistant", "message": {"content": [c]}}) + "\n" for c in calls))
        pathlib.Path(flag("--response")).write_text(json.dumps(resp))
        return 0

    def optimize(self, *extra):
        err = io.StringIO()
        try:
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err):
                rc = optimize.main(["--set", str(self.set), "--out", str(self.out), "--workdir", str(self.work),
                                    "--target", TARGET, "--budget-usd", "100", *extra])
        finally:
            self.err = err.getvalue()
        return rc


class RefusalIsNoVerdictTest(OptimizeBase):
    """Only a decision R stored drops or keeps a candidate: a refusal ends the run with the candidate undecided."""

    def not_dropped(self, candidate="1"):
        self.assertEqual(self.state()["candidates"][candidate]["last"], "undecided")
        self.assertNotIn("dropped", [e["event"] for e in record_io.read_rows(self.out, "candidate_event")])

    def r(self, *argv, **env):
        """A real `python3 record.py` on this run, by another command than the one that holds it."""
        return subprocess.run([sys.executable, "-B", str(HERE / "record.py"), argv[0], "--out", str(self.out), "--set",
                               str(self.set), "--workdir", str(self.work), *argv[1:]], capture_output=True, text=True,
                              env={**{k: v for k, v in os.environ.items() if k != "R_HELD"}, **env})

    def test_a_command_running_as_r_decide_starts_decides_nothing(self):
        for argv in (("begin", "--task", "improve-quality", "--target", TARGET), ("measure",), ("measure",), ("check",)):
            self.R(*argv)
        self.R("candidate", "--targets", "q1", "--title", "t", "--why", "a second command beside optimize")
        self.fake.serving = "candidate"
        self.R("measure"), self.R("measure"), self.R("check")
        before = self.state()["candidates"]["1"]
        run = optimize.Run(argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work,
                                              env_file=pathlib.Path("/dev/null"), budget_usd=50))
        held = self.tmp / "held"
        p = subprocess.Popen([sys.executable, "-B", str(HERE / "record.py"), "exec", "--out", str(self.out), "--set",
                              str(self.set), "--", sys.executable, "-c",
                              f"import pathlib, sys; pathlib.Path({str(held)!r}).touch(); sys.stdin.read()"],
                             stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.addCleanup(p.communicate)
        for _ in range(400):
            if held.exists() or p.poll() is not None:
                break
            time.sleep(.05)
        self.assertTrue(held.exists(), "the other command did not start")
        end = lambda line: p.poll() is None and p.communicate()  # the other command ends as optimize says anything
        for step in (optimize.decide, optimize.after_search):
            with mock.patch.object(run, "say", end), self.assertRaises(refusals.Refused) as e, \
                    contextlib.redirect_stderr(io.StringIO()):
                step(run, before["id"])
            self.assertIn("R exec is running on this run", str(e.exception))
            self.assertEqual(self.state()["candidates"]["1"], before)

    def test_optimize_holds_the_run_from_its_first_command_to_its_last(self):
        said, agent = {}, record.run_agent

        def between(words):
            if not said:
                for verb in (("caveat", "--text", "x"), ("judge-check",), ("end",)):
                    said[verb[0]] = self.r(*verb)
                said["child"] = self.r("caveat", "--text", "by its own child", R_HELD=os.environ["R_HELD"])
                said["show"] = self.r("show")
            return agent(words)
        record.run_agent = between
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        for verb in ("caveat", "judge-check", "end"):
            self.assertEqual(said[verb].returncode, 1, said[verb].stderr)
            self.assertIn(f"eval.py optimize is running on this run (process {os.getpid()}, since ", said[verb].stderr)
        self.assertEqual([said[k].returncode for k in ("child", "show")], [0, 0], said)
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")
        self.assertEqual(self.r("caveat", "--text", "after it").returncode, 0)  # and lets it go
        with record.hold_all(self.out, "R measure"):
            os.environ.pop("R_HELD")
            self.assertEqual(self.optimize(), optimize.EXIT_CANNOT)
            os.environ["R_HELD"] = "x"
        self.assertIn("could not start: R measure is running on this run", self.err)

    def refuse(self, *verb):
        real = optimize.Run.R

        def R(run, *argv):
            if argv[:len(verb)] == verb and run.st().open_candidate():
                raise refusals.Refused("eval.py accept could not check (exit 3); nothing recorded.", "read it")
            return real(run, *argv)
        return mock.patch.object(optimize.Run, "R", R)

    def test_a_refused_r_decide_ends_the_run(self):
        with self.refuse("decide"):
            self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        self.assertIn("stopped on a refusal: Refused: eval.py accept could not check (exit 3)", self.err)
        self.not_dropped()

    def test_a_conductor_that_says_nothing_rejects_nothing(self):
        self.fake.base_verdicts, self.fake.edit_verdicts = {"q2": "no_match"}, {"q3": "no_match"}
        agent = record.run_agent
        for reply, last in (({}, "undecided"), ({"reject": True, "why": "it moves the misses"}, "dropped")):
            with self.subTest(last), mock.patch.object(record, "run_agent", lambda words: agent(words) if json.loads(
                    pathlib.Path(words[words.index("--request") + 1]).read_text()).get("task") != "explain" else
                    pathlib.Path(words[words.index("--response") + 1]).write_text(json.dumps(reply)) and 0):
                self.agent_calls.clear()
                self.fake.serving = "baseline"
                self.optimize()
                self.assertEqual(self.state()["candidates"]["1"]["last"], last, self.err)


class SearchOptimizeBase(OptimizeBase):
    """An unattended run with a search check: the conductor's edits come from `edits`."""
    TOTAL, REGION, CITY = "measure:s:total", "dimension:s:region", "dimension:s:city"
    NEED = {"q1": [REGION], "q2": [REGION, CITY]}

    def setUp(self):
        super().setUp()
        from boxes import pin, values
        import run_baseline
        need = self.NEED
        (self.set / "cases.jsonl").write_text("".join(json.dumps({
            "qid": q, "question": f"question {q}?", "split": "dev", "golden": GOLD,
            "expectedEntities": {"required": need.get(q, [self.TOTAL])}}) + "\n" for q in QIDS))
        # Golden's routes on every model the fake serves: one route per question, reading what it needs.
        record_test.write_routes(self.set, {q: need.get(q, [self.TOTAL]) for q in QIDS},
                                 ["baseline", "bad", "region", "good", "candidate", "held"])
        # The answerer asks for each field it needs: what search misses, search can test.
        self.fake.searches = lambda q: [{"target_type": "measure", "search_text": f"total {q}"}] + [
            {"target_type": "dimension", "search_text": f"{e.rsplit(':', 1)[1]} {q}"} for e in need.get(q, [])]
        # The base fails q1 and q2; the edits fix q1 only, so q2 is left for the answer phase.
        self.fake.base_verdicts = {"q2": "no_match"}
        self.fake.edit_verdicts = {"q2": "no_match"}
        self.saved = [(record, "served_guards", record.served_guards), (record, "wait_for_index", record.wait_for_index),
                      (pin, "server_of", pin.server_of), (pin, "subject", pin.subject), (pin, "fields", pin.fields),
                      (run_baseline, "mcp_call", run_baseline.mcp_call), (record, "serve_command", record.serve_command)]
        # R serves each model through a serve command, as an unattended run with no [model] repo does.
        record.serve_as = self._serve[0]
        record.serve_command = lambda a: "serve {side} {candidate}"
        record.served_guards = lambda a, st, role: None
        record.wait_for_index = lambda a, st: None
        pin.server_of = lambda d: record_test.argparse.Namespace(
            mcp_url="http://m/mcp", publisher="http://p", environment="e", package=TARGET, model_path="", model_repo=None)
        pin.subject = lambda server: values.Subject(
            content_hash=self.fake.serving, environment="e", package=TARGET, model_path="",
            mcp_url="http://m/mcp", publisher="http://p", search_mode="lexical", gate="")
        pin.fields = lambda server: (None, None)
        found = {"baseline": [self.TOTAL], "bad": [], "region": [self.TOTAL, self.REGION]}
        run_baseline.mcp_call = lambda url, tool, args, timeout=None, headers=None: record_test.search_response(
            found.get(self.fake.serving, [self.TOTAL, self.REGION, self.CITY]), args)
        # (model served, targets, extra reply fields), one per conductor call that edits. The bad edit tries the
        # region's finding; the city's is still untried, so the search phase goes on.
        self.edits = [("held", ["q2"], {"search": False, "why_no_search": "the agent never asked"}),
                      ("bad", ["q1"], {}), ("good", ["q1", "q2"], {}), ("candidate", ["q2"], {})]
        self.answer_runs_at: list[int] = []

    def tearDown(self):
        for mod, name, fn in self.saved:
            setattr(mod, name, fn)
        super().tearDown()

    def agent(self, words):
        req = json.loads(pathlib.Path(words[words.index("--request") + 1]).read_text())
        if req.get("task") != "candidate":
            return super().agent(words)
        self.agent_calls.append(req)
        self.answer_runs_at.append(sum(1 for c in self.fake.calls if c[:2] == ["EVAL", "run"]))
        edit = self.edits.pop(0) if self.edits else None  # None: it says stop
        if edit:
            self.fake.serving, targets, extra = edit
            if extra.get("search", True) is not False:  # opened: the next candidate number is this edit's
                self.fake.models[len(self.fake.models) + 1] = self.fake.serving
            resp = {"action": "edit", "targets": targets, "title": self.fake.serving, "what": "w", "kind": "describe", "cost_usd": 0.1,
                    **extra}
        else:
            resp = {"action": "stop", "why": "nothing else", "cost_usd": 0.1}
        pathlib.Path(words[words.index("--transcript") + 1]).write_text("")
        pathlib.Path(words[words.index("--response") + 1]).write_text(json.dumps(resp))
        return 0


class SearchFirstOptimizeTest(SearchOptimizeBase):
    """Unattended, in the run's order: the base check and its free search
    check; edits search can test first, an edit dropped by search undone
    with no answer run; then diagnose, and the edits that need an answer run
    (the one the conductor marked as not testable by search among them),
    stacked on the edits kept at search, with one answer check over all of
    them. No paid check of the search edits alone comes between."""

    def test_search_edits_first_then_one_answer_check_over_them_and_the_answer_edit(self):
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        st = self.state()
        wf = st["workflow"]
        calls = [r for r in self.agent_calls if r.get("task") == "candidate"]
        self.assertEqual([r["phase"] for r in calls][:4], ["search", "search", "search", "answer"])
        # The edit search cannot test was held, not opened, and offered again in the answer phase.
        self.assertIn("held for the answer phase, as search cannot test it: held", self.err)
        self.assertEqual(calls[3]["held"], [{"targets": ["q2"], "title": "held", "what": "w",
                                             "why_no_search": "the agent never asked", "kind": "describe"}])
        c1, c2, c3 = (st["candidates"][n] for n in ("1", "2", "3"))
        self.assertEqual((c1["last"], c1["search"]["result"]), ("dropped", "dropped"))
        self.assertEqual(c2["search"]["result"], "kept")
        # The kind of edit the conductor stated is kept with each candidate.
        self.assertEqual({c["edit_kind"] for c in (c1, c2, c3)}, {"describe"})
        # No answer run until the answer phase: the held edit, the dropped one and the kept one cost nothing,
        # and no answer check of the search edit alone ran before the answer edit.
        self.assertEqual(len(set(self.answer_runs_at[:4])), 1)
        self.assertEqual(list(self.work.glob(f"runs/q-{wf}-*-k")), [])
        # No paid diagnose of the base check: the search edit kept there aimed at both questions it got wrong.
        # Once the answer edit was kept, its check's runs were diagnosed, for the one question still wrong.
        diagnosed = [w for w in self.fake.calls if w[:2] == ["EVAL", "diagnose"]]
        self.assertEqual([(pathlib.Path(w[w.index("--run") + 1]).name, w[w.index("--only") + 1]) for w in diagnosed],
                         [(f"q-{wf}-2a", "q2")])
        # The answer edit stands on the search edit, and its one answer check covered it: both kept.
        self.assertEqual((c3["base_candidate"], c3["covers"]), (c2["id"], [c2["id"]]))
        self.assertEqual((c2["last"], c3["last"], st["confirmed"]), ("kept", "kept", [f"{wf}_c2"]))
        self.assertIn(f"the edits kept at search ({wf}_c2) lost no question on {wf}_c3's answer check", self.err)
        # Its keep rule compared with the base check: its base reruns served the model before any edit.
        base_reruns = sorted(self.work.glob(f"runs/q-{wf}-c3r*b*/run.json"))
        self.assertTrue(base_reruns)
        self.assertEqual({json.loads(r.read_text())["modelSha"] for r in base_reruns}, {"baseline"})
        self.assertNotIn("R decide refused", self.err)
        self.assertNotIn("search", c3)
        self.assertIsNone(st["search"])
        self.assertEqual(st["search_n"], 1)


    # ---- the objective: right answers and the questions the first search did not find ----

    def two_listed(self):
        """Every answer is right on every try, and q1 and q2 got their fields only by listing the source: the
        base's first search returned the total alone. One edit makes the first search find both."""
        import run_baseline
        self.fake.base_verdicts, self.fake.edit_verdicts = {"q1": "match"}, {}
        self.fake.lists = ("q1", "q2")
        ranked = run_baseline.mcp_call
        run_baseline.mcp_call = lambda url, tool, args, timeout=None, headers=None: ranked(
            url, tool, args) if args.get("search_targets") else record_test.search_response(
                [self.TOTAL, self.REGION, self.CITY], args)
        self.edits = [("candidate", ["q1", "q2"], {})]

    def both_paths(self, *extra):
        """(R show's next steps, the same from a resume of the run's rows, the calls that asked the unattended
        conductor for an edit): both paths read one recorded state, the run's after its base search check."""
        seen, real = {}, optimize.candidates

        def candidates(run, why_gate):
            a, st = run.ns, run.st()
            seen["show"] = record.next_steps(a, st, record.loop_phase(a, st))
            kept = self.out / "state.json"
            was = kept.read_text()
            self.resume()
            st = run.st()
            seen["resumed"] = record.next_steps(a, st, record.loop_phase(a, st))
            kept.write_text(was)
            return real(run, why_gate)
        with mock.patch.object(optimize, "candidates", candidates):
            self.assertEqual(self.optimize(*extra), optimize.EXIT_DONE, self.err)
        return seen["show"], seen["resumed"], [r for r in self.agent_calls if r.get("task") == "candidate"]

    def test_right_answers_do_not_end_a_first_search_run_and_both_paths_propose_the_same_edit(self):
        self.two_listed()
        show, resumed, calls = self.both_paths()  # first_search is the default: search is fixed before answers
        (call,) = calls
        self.assertTrue(call["show"]["standing"]["all_right"])
        self.assertEqual([(x["qid"], x["outcome"]) for x in call["not_found_first"]],
                         [("q1", "listing"), ("q2", "listing")])
        # The unattended conductor's aim is the edit R show puts first, also after a resume.
        self.assertEqual((call["phase"], call["aim"]["qids"]), ("search", ["q1", "q2"]))
        self.assertIn(f"by cause: {call['aim']['cause']} ", show[0])
        self.assertIn("R candidate --targets q1,q2 ", show[0])
        self.assertIn(f"--edit-kind {call['aim']['kinds']} ", show[0])
        self.assertEqual(resumed, show)
        self.assertNotIn("right on every try", " ".join(show))
        # The edit raised no score, since every answer was right before it: it is confirmed because it lost none.
        st = self.state()
        self.assertEqual((st["confirmed"], st["candidates"]["1"]["last"]), ([f"{st['workflow']}_c1"], "kept"))
        self.assertEqual(json.loads((self.out / "optimize.json").read_text())["objective"], "first_search")
        self.assertIn("the first search finds every working question that has a route", self.err)

    def test_right_answers_end_an_answer_quality_run_as_before(self):
        self.two_listed()
        show, resumed, calls = self.both_paths("--objective", "answer_quality")
        self.assertEqual((calls, self.state()["candidates"]), ([], {}))
        self.assertIn(f"stop: {optimize.loop_rules.STOP_WORDS['all_right']}\n", self.err)
        # R show names the search edit first, then the way to end, as it did.
        self.assertIn("R candidate --targets q1,q2 ", show[0])
        self.assertTrue(show[1].startswith("or, to end the search phase now, every working question is right on every "
                                           "try of check 1, the newest of the current model: R end"), show[1])
        self.assertEqual(resumed, show)

    def test_a_first_search_edit_that_loses_an_answer_is_dropped_and_the_model_put_back(self):
        self.two_listed()
        self.fake.edit_verdicts = {"q5": "no_match"}
        self.assertEqual(self.optimize("--objective", "first_search"), optimize.EXIT_DONE, self.err)
        self.assertEqual(self.state()["candidates"]["1"]["last"], "dropped")
        # Not confirmed, so the model served is the one before it: R decide itself serves nothing here.
        self.assertEqual((self.state().get("confirmed") or [], self.fake.serving), ([], "baseline"))
        # And the run's report counts what the first search finds on that model, not on the dropped edit's.
        search = json.loads((self.out / "optimize.json").read_text())["headline"]["search"]
        self.assertEqual((search["start"]["found"], search["now"]["found"]), (8, 8))

    def test_a_first_search_run_stops_when_no_model_edit_acts_on_what_is_left_and_names_it(self):
        self.two_listed()
        # No search asked for the region or the city: the agent's to fix. q3, held out, is the same.
        self.NEED = {**self.NEED, "q3": [self.CITY]}
        cases = [json.loads(x) for x in (self.set / "cases.jsonl").read_text().splitlines()]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {**c, **({"split": "holdout"} if c["qid"] == "q3" else {}),
             "expectedEntities": {"required": self.NEED.get(c["qid"], [self.TOTAL])}}) + "\n" for c in cases))
        record_test.write_routes(self.set, {q: self.NEED.get(q, [self.TOTAL]) for q in QIDS}, ["baseline"])
        self.fake.lists = ("q1", "q2", "q3")
        self.fake.searches = lambda q: [{"target_type": "measure", "search_text": f"total {q}"}]
        show, _, calls = self.both_paths("--objective", "first_search")
        self.assertEqual(calls, [])
        left = ("the first search still does not find: q1 (never_asked, owner agent-skill), q2 (never_asked, owner "
                "agent-skill); and it does not find 1 held-out question(s)")
        self.assertIn(left, next(x for x in self.err.splitlines() if "# optimize: stop:" in x))
        self.assertIn(left, show[0])
        self.assertTrue(show[0].endswith(": R end"), show[0])
        self.assertNotIn("q3", show[0])


class SearchBeforeAnswersOptimizeTest(SearchOptimizeBase):
    """Unattended, with nobody to give a reason: an edit R measure stops before its answer run, because the
    searches already sent do not reach a field it added, is undone with no answer run, and the stop is its note."""

    def test_an_edit_the_stored_searches_do_not_reach_is_undone_and_the_run_goes_on(self):
        from boxes import propose_rules
        real, raised = optimize.check, []

        def check(run, *select):
            if not raised and run.st().open_candidate():  # the answer edit's check, not the base's
                raised.append(len([c for c in self.fake.calls if c[:2] == ["EVAL", "run"]]))
                # As R measure's gate raises it (record.past_gate): read by its reason code, not its words.
                raise refusals.Refused(f"c, before its answer run: {propose_rules.UNREACHED_WORDS}. q2: "
                                     f"dimension:s:season did not come back.", "make those words reach the field",
                                     reason=propose_rules.SEARCH_REACH_GATE)
            return real(run, *select)
        with mock.patch.object(optimize, "check", check):
            self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        st = self.state()
        self.assertIn("stopped before its answer run, with none paid for", self.err)
        # The answer edit was rejected, with the stop as its note, and no answer run was paid for it.
        c3 = st["candidates"]["3"]
        self.assertEqual(c3["last"], "dropped")
        note = (self.out / "notes" / f"{c3['id']}.md").read_text()
        self.assertIn("dimension:s:season did not come back", note)
        self.assertEqual(list(self.work.glob(f"runs/q-{st['workflow']}-*r*c*")), [])

    def test_another_refusal_of_the_answer_check_still_stops_the_run(self):
        real = optimize.check

        def check(run, *select):
            if run.st().open_candidate():
                raise refusals.Refused("something else went wrong.", "fix it")
            return real(run, *select)
        with mock.patch.object(optimize, "check", check):
            self.assertNotEqual(self.optimize(), optimize.EXIT_DONE)
        self.assertIn("stopped on a refusal: Refused: something else went wrong.", self.err)
        self.assertNotIn("stopped before its answer run, with none paid for", self.err)


class ModelReadingOptimizeTest(SearchOptimizeBase):
    """Unattended, the model is read once: on the model the run starts from, before the base check, and
    never again after a kept edit. Its cost and transcript are kept in the reading's note."""

    def setUp(self):
        super().setUp()
        import types
        repo = self.tmp / "pkg"
        repo.mkdir()
        (repo / "m.malloy").write_text("source: s is duckdb.table('t') extend { measure: total is amount.sum() }\n")
        server = types.SimpleNamespace(repo=repo, environment="e", package=TARGET, publisher="http://p",
                                       model_path="m.malloy")
        self.saved += [(read_model, "SERVER", read_model.SERVER), (read_model, "COMPILE", read_model.COMPILE),
                       (read_model, "QUERY", read_model.QUERY)]
        read_model.SERVER = lambda set_dir, publisher=None: server
        read_model.COMPILE = lambda *a: ("select 1", None)
        read_model.QUERY = lambda *a: {"rows": [{"n": 1}]}

    def test_the_model_is_read_once_before_the_base_check_and_its_cost_is_kept(self):
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        wf = self.state()["workflow"]
        # One call: before any answer run and before the conductor was asked for an edit. Edits were kept
        # after it (the search edit and the answer edit), and the model was not read again.
        self.assertEqual([(c["answer_runs"], c["candidates"]) for c in self.reader_calls], [(0, 0)])
        self.assertIn("kept", [c["last"] for c in self.state()["candidates"].values()])
        # It held its own tools and no shell.
        call = self.reader_calls[0]
        self.assertEqual(call["builtins"], read_model.BUILTINS)
        self.assertIn("Bash", call["blocked"])
        [note] = read_model.read_in(self.out, wf)
        self.assertEqual((note["cost_usd"], note["turns"], note["subject"] != ""), (0.8, 7, True))
        self.assertTrue((self.out / note["transcript"]).is_file())
        self.assertEqual(len(note["stored"]), 1)
        self.assertIn("# optimize: model reader: 1 finding(s) stored, 0 claim(s) refuted; $0.80, 7 turns", self.err)
        self.assertIn("X3 AMBIGUOUS: measure:s:total: no word on which rows (not checked by a script)", self.err)

    def test_a_budget_too_small_for_the_reading_stops_before_it_is_paid_for(self):
        self.assertEqual(self.optimize("--budget-usd", "0.5"), optimize.EXIT_BUDGET)
        self.assertEqual(self.reader_calls, [])
        self.assertIn("the model reading would cost about $0.65", self.err)


class SearchRetryBase(SearchOptimizeBase):
    """Two fields for search to find, and an edit for each that is dropped once before one is kept."""
    NEED = {"q1": [SearchOptimizeBase.REGION], "q2": [SearchOptimizeBase.REGION], "q3": [SearchOptimizeBase.CITY]}

    def setUp(self):
        super().setUp()
        self.fake.base_verdicts = {"q2": "no_match"}
        self.fake.edit_verdicts = {}
        # The region's edit reaches the bar (7 -> 9 of 10); the city's (q3, in no answer finding) is tried twice.
        self.edits = [("bad", ["q1"], {}), ("region", ["q1", "q2"], {}), ("bad", ["q3"], {}), ("candidate", ["q3"], {})]


class SearchRetryOptimizeTest(SearchRetryBase):
    """Unattended, the search phase runs past the bar while a finding is open,
    a dropped finding is tried again with no reason, and a question in no
    answer finding is a target of a search candidate."""

    def test_the_search_phase_runs_on_past_the_bar_and_tries_a_finding_again(self):
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        st = self.state()
        wf = st["workflow"]
        calls = [r for r in self.agent_calls if r.get("task") == "candidate"]
        # The third call came after the bar was reached, still in the search phase. The fifth asks for an
        # answer edit to stack on the edits kept at search; with none, their answer check runs alone.
        self.assertEqual([r["phase"] for r in calls], ["search"] * 4 + ["answer"])
        # A question is open while the first search does not find it and no change still to be decided
        # aims at it: the kept region edit made the first search find q1 and q2, and q3 stayed open.
        self.assertEqual([r["show"]["phase"]["open"] for r in calls[:4]], [["q1", "q2", "q3"]] * 2 + [["q3"]] * 2)
        self.assertIn("gain reached", calls[2]["show"]["search"])
        self.assertEqual([st["candidates"][n]["search"]["result"] for n in "1234"],
                         ["dropped", "kept", "dropped", "kept"])
        # No candidate went past a gate: no --why, no --target-ok.
        self.assertEqual({r["gates"] for r in self.rows("opt_candidate__")}, {""})
        self.assertEqual(st["candidates"]["4"]["targets"], ["q3"])
        self.assertNotIn("candidate not opened", self.err)
        self.assertEqual(st["confirmed"], [f"{wf}_c2", f"{wf}_c4"])

    def test_a_confirm_check_that_loses_a_question_says_how_to_find_the_edit_at_fault(self):
        self.fake.edit_verdicts = {"q5": "no_match"}  # the kept edits together lose q5, which the base passed
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        st = self.state()
        wf = st["workflow"]
        self.assertEqual((st["candidates"]["2"]["last"], st["candidates"]["4"]["last"]), ("dropped", "dropped"))
        self.assertIn(f"Nothing finds which of {wf}_c2, {wf}_c4 lost q5. They are not confirmed: to find it, "
                      f"confirm them again one at a time or in halves, each with its own answer check", self.err)
        self.assertIn(f"the answer check dropped {wf}_c2, {wf}_c4 together and nothing finds the one at fault",
                      self.err)

    def test_the_conductor_ends_the_search_phase_with_a_finding_open_and_its_reason_is_stored(self):
        self.edits = [("region", ["q1", "q2"], {})]
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        wf = self.state()["workflow"]
        self.assertIn("the conductor ends the search phase: nothing else", self.err)
        # R measure's answer check of the kept edit went past the gate with the conductor's reason.
        row = next(r for r in self.rows("opt_candidate__") if r["candidate_id"] == f"{wf}_c1")
        self.assertEqual((row["gates"], row["why"]), ("search_open", "nothing else"))
        self.assertEqual(self.state()["confirmed"], [f"{wf}_c1"])


class SearchClimbOptimizeTest(SearchRetryBase):
    """Unattended, the search phase is driven over the questions the first search did not find, by cause:
    each call hands the conductor the questions that share a cause, the cause and the kinds of edit that
    act on it. It goes on until every such question is found, the phase is stalled, or the budget is
    reached, and only then is the answer phase started."""

    def test_each_search_call_names_the_questions_their_cause_and_the_kinds_of_edit(self):
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        calls = [r for r in self.agent_calls if r.get("task") == "candidate"]
        first = calls[0]
        self.assertEqual(first["phase"], "search")
        self.assertEqual((first["aim"]["cause"], first["aim"]["qids"], first["aim"]["kinds"]),
                         ("no_trace", ["q1", "q2", "q3"], "describe|index"))
        self.assertIn("the words people search with", first["aim"]["moves"])
        self.assertEqual([(x["qid"], x["outcome"], x["state"]) for x in first["not_found_first"]],
                         [("q1", "never", "open"), ("q2", "never", "open"), ("q3", "never", "open")])
        self.assertEqual(first["not_found_first"][0]["causes"][0]["cause"], "no_trace")
        # After the region's edit was kept, only the city's question is left to aim at.
        # The second call puts q1, which the dropped edit aimed at, behind the two nobody tried.
        self.assertEqual([r["aim"]["qids"] for r in calls[:4]],
                         [["q1", "q2", "q3"], ["q2", "q3", "q1"], ["q3"], ["q3"]])
        # The answer phase's call names no search aim.
        self.assertIsNone(calls[4].get("aim"))
        # The run's summary holds both headline numbers, at the start and at the end.
        got = json.loads((self.out / "optimize.json").read_text())
        self.assertEqual((got["headline"]["search"]["start"]["found"], got["headline"]["search"]["now"]["found"],
                          got["headline"]["search"]["now"]["of"]), (7, 10, 10))
        self.assertEqual(got["headline"]["answers"]["start"]["of"], 10)

    def test_a_wrong_answer_no_change_aimed_at_goes_past_the_stall_and_is_aimed_at_first(self):
        # Two edits at q3 (right on every try), dropped: q1 and q2 are wrong, and nobody tried their field.
        self.edits = [("bad", ["q3"], {}), ("bad", ["q3"], {}), ("region", ["q1", "q2"], {})]
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        calls = [r for r in self.agent_calls if r.get("task") == "candidate"]
        self.assertEqual([r["phase"] for r in calls][:3], ["search"] * 3)
        self.assertEqual([r["untried_wrong"] for r in calls[:3]], [["q1", "q2"]] * 3)
        self.assertEqual(calls[2]["aim"]["qids"], ["q1", "q2", "q3"])
        self.assertEqual([c["last"] for c in self.state()["candidates"].values()], ["dropped", "dropped", "kept"])

    def test_a_conductor_that_ends_it_with_a_wrong_answer_untried_is_asked_once_more_and_the_reason_names_it(self):
        self.edits = [("bad", ["q3"], {})]  # q1 and q2 are answered wrongly
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        calls = [r for r in self.agent_calls if r.get("task") == "candidate"]
        self.assertEqual([(r["phase"], r["untried_wrong"]) for r in calls[:3]], [("search", ["q1", "q2"])] * 3)
        self.assertEqual([r["phase"] for r in calls[3:]], ["answer"])
        self.assertIn("the conductor ends the search phase: nothing else. Answered wrongly and left with no search "
                      "change tried: q1, q2", self.err)

    def test_an_answer_edit_opens_past_both_the_judge_check_and_the_open_search_phase(self):
        # The judge check gave mixed verdicts, and the conductor ends the search phase with q1 and q2 answered
        # wrongly and never aimed at. R takes one --why for a command: it must hold the reason for each gate.
        self.edits = [None, None, ("candidate", ["q1", "q2"], {"why_no_search": "an answer decides it"})]
        with mock.patch.object(record, "judge_check_refusal", lambda a, st: (
                "judge_mixed", "the judge check gave mixed verdicts on 3 of 10 answers.", "fix their rubrics")):
            self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        self.assertNotIn("candidate not opened", self.err)
        [row] = [r for r in self.rows("opt_candidate__")]
        self.assertEqual(set(row["gates"].split(",")), {"judge_mixed", "search_first"})
        self.assertIn("optimize goes past judge_mixed", row["why"])
        self.assertIn("Answered wrongly and left with no search change tried: q1, q2", row["why"])
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")

    def test_the_same_refusal_twice_running_ends_the_run_and_says_nothing_was_opened(self):
        self.edits = [("bad", ["q1"], {})] * 9

        def refuse(a):
            raise record.Refused("no candidate may start today.", "start tomorrow")
        with mock.patch.dict(record.VERBS, {"candidate": refuse}):
            self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        calls = [r for r in self.agent_calls if r.get("task") == "candidate"]
        self.assertEqual(len(calls), 2)
        # The second call was told why the first edit was not opened.
        self.assertIn("no candidate may start today", calls[1]["refused"])
        self.assertIn("stopped: R refused to open 2 edits running, so no more were asked for. It last said: Refused: no "
                      "candidate may start today. This run opened no edit at all.", self.err)

    def refusing(self, after, say=lambda n: "no more today."):
        """R opens the first `after` candidates and refuses every later one, with say(its number)."""
        real, seen = record.VERBS["candidate"], []

        def candidate(a):
            seen.append(a)
            if len(seen) > after:
                raise record.Refused(say(len(seen)), "wait")
            return real(a)
        return mock.patch.dict(record.VERBS, {"candidate": candidate})

    def test_refusals_that_differ_end_the_run_too_and_a_run_that_opened_nothing_never_ends_well(self):
        self.edits = [("bad", ["q1"], {})] * 9
        with self.refusing(0, lambda n: f"reason {n}."):
            self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        self.assertEqual(len([r for r in self.agent_calls if r.get("task") == "candidate"]), 4)
        self.assertIn("R refused to open 4 edits running", self.err)

    def test_one_refusal_and_nothing_opened_ends_non_zero(self):
        self.edits = [("bad", ["q1"], {})]
        with self.refusing(0):
            self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        self.assertIn("R refused to open 1 edit(s). It last said: Refused: no more today. This run opened no edit at "
                      "all.", self.err)

    def test_an_edit_refused_and_another_only_held_are_told_apart(self):
        self.edits = [("bad", ["q1"], {}), ("held", ["q3"], {"search": False, "why_no_search": "an answer decides it"})]
        with self.refusing(0):
            self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        self.assertIn("R refused to open 1 edit(s). It last said: Refused: no more today. This run opened no edit at all: "
                      "1 more, held for the answer phase, had no candidate opened for them.", self.err)

    def kept_and_checked(self, why):
        """The region's edit, kept at search, got its answer check past the search gate, for the reason `why`."""
        c1 = f"{self.state()['workflow']}_c1"
        self.assertEqual((self.state()["confirmed"], self.state()["candidates"]["1"]["last"]), ([c1], "kept"))
        self.assertNotIn("not confirmed, so the model is back", self.err)
        [row] = [r for r in self.rows("opt_candidate__") if r["candidate_id"] == c1 and r["gates"]]
        self.assertEqual(row["gates"], "search_open")
        self.assertIn(why, row["why"])
        self.assertEqual(json.loads((self.out / "optimize.json").read_text())["unchecked"], [])

    def test_an_edit_kept_at_search_gets_its_answer_check_when_later_edits_are_refused(self):
        self.edits = [("region", ["q1", "q2"], {}), ("bad", ["q3"], {}), ("bad", ["q3"], {})]
        with self.refusing(1):
            # It leaves a kept, confirmed edit, so it ends well; what was refused is still said.
            self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        self.kept_and_checked("R refused to open 2 edits running")
        self.assertIn("R refused to open 2 edits running", self.err)
        self.assertIn("The run still leaves 1 kept edit(s) and 0 proposed definition(s).", self.err)
        self.assertIn("R refused to open 2 edits running", json.loads((self.out / "optimize.json").read_text())["refused"])

    def test_a_run_whose_only_opened_edit_was_dropped_and_the_rest_refused_leaves_nothing_and_stops(self):
        self.edits = [("bad", ["q1"], {}), ("bad", ["q3"], {}), ("bad", ["q3"], {})]
        with self.refusing(1):
            self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        self.assertNotEqual(self.state()["candidates"]["1"]["last"], "kept")
        self.assertIn("stopped: R refused to open 2 edits running", self.err)

    def test_an_edit_kept_at_search_gets_its_answer_check_at_the_limit_of_calls(self):
        held = ("held", ["q3"], {"search": False, "why_no_search": "an answer decides it"})
        self.edits = [("region", ["q1", "q2"], {})] + [held] * 30
        self.assertEqual(self.optimize("--max-candidates", "1"), optimize.EXIT_DONE, self.err)
        self.kept_and_checked("the run's limit was reached (0 candidate(s) with an answer check, 21 calls")

    def test_an_edit_kept_at_search_is_reported_unchecked_when_the_run_is_cut_short(self):
        """The budget, an error and an interrupt leave no room for the answer check: the edit is taken out of the
        model, and the run says so."""
        real = optimize.Run.conductor
        for cut, code in ((optimize.Stop(optimize.EXIT_BUDGET, "budget_reached", "spent"), optimize.EXIT_BUDGET),
                          (RuntimeError("boom"), optimize.EXIT_REFUSED), (KeyboardInterrupt(), None)):
            with self.subTest(type(cut).__name__):
                self.tearDown()
                self.setUp()
                self.edits = [("region", ["q1", "q2"], {})]

                def conductor(run, task, *args):
                    if not self.edits:
                        raise cut
                    return real(run, task, *args)
                with mock.patch.object(optimize.Run, "conductor", conductor):
                    if code is None:
                        with self.assertRaises(KeyboardInterrupt):
                            self.optimize()
                    else:
                        self.assertEqual(self.optimize(), code, self.err)
                c1 = f"{self.state()['workflow']}_c1"
                self.assertEqual(record.confirm_due(self.state()), [c1])
                if code is not None:
                    self.assertIn(f"{c1}: not confirmed, so the model is back to the one before them", self.err)
                    self.assertEqual(json.loads((self.out / "optimize.json").read_text())["unchecked"], [c1])

    def test_two_changes_in_a_row_that_helped_no_question_stall_the_phase_and_the_answer_phase_starts(self):
        # Between them they aim at both wrong answers (q1 and q2).
        self.edits = [("bad", ["q1"], {}), ("bad", ["q2", "q3"], {})]
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        calls = [r for r in self.agent_calls if r.get("task") == "candidate"]
        self.assertEqual([r["phase"] for r in calls], ["search", "search", "answer"])
        self.assertIn("the search phase ended: stalled: 2 changes in a row gave no question a better search outcome",
                      self.err)
        self.assertIn("what is left, by cause: no_trace 3 (q1, q2, q3)", self.err)
        # Nothing was kept at search, and no reason was asked of anyone to leave it.
        self.assertEqual([c["last"] for c in self.state()["candidates"].values()], ["dropped", "dropped"])
        self.assertEqual({r["gates"] for r in self.rows("opt_candidate__")}, {""})

    def test_the_search_phase_stops_when_the_budget_is_reached(self):
        import optimize as opt
        spent = record.spent_usd
        calls = {"n": 0}

        def over_after_the_first_search_call(a, st):
            done = sum(1 for r in self.agent_calls if r.get("task") == "candidate")
            return 1000.0 if done >= 1 else spent(a, st)
        record.spent_usd = over_after_the_first_search_call
        try:
            self.assertEqual(self.optimize(), opt.EXIT_BUDGET, self.err)
        finally:
            record.spent_usd = spent
        self.assertEqual(sum(1 for r in self.agent_calls if r.get("task") == "candidate"), 1)
        self.assertIn("the budget is reached, so no more search changes are tried", self.err)


class OptimizeTest(OptimizeBase):
    def test_the_whole_flow_reaches_a_decision_unattended(self):
        # The eval run writes where it is told (--out), or else under eval.toml's
        # workdir, which here is not the one --workdir names.
        self.fake.work = self.tmp / "toml-workdir"
        # A second conductor holds the lock: refused, and told who.
        self.out.mkdir(parents=True)
        lock = {"holder": "conductor-2", "workflow": "261210000000_aaaaaa", "out": str(self.out), "at": record_io.now()}
        (self.out / record.LOCK_NAME).write_text(json.dumps(lock))
        self.assertEqual(self.optimize(), optimize.EXIT_SAFETY)
        self.assertIn("conductor-2", self.err)
        self.assertFalse((self.out / "state.json").exists())
        # Gone for three hours: the lock is stale, taken over, and the run goes on.
        old = (record_io.utcnow() - datetime.timedelta(hours=3)).isoformat()
        (self.out / record.LOCK_NAME).write_text(json.dumps({**lock, "at": old}))
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        self.assertIn("took over a stale lock of conductor-2", self.err)
        st = self.state()
        wf = st["workflow"]
        # The voided answer was answered again by R measure itself: the baseline check is VALID.
        self.assertIn(f"q-{wf}-1a: answering 1 voided answer(s) once more", self.err)
        self.assertEqual(st["checks"]["1"]["verdict"], "VALID")
        # Too few tries: R decide ran the reruns, serving each model itself.
        c = st["candidates"]["1"]
        self.assertEqual(len(c["reruns"]["candidate"]), 3)
        self.assertEqual(len(c["reruns"]["baseline"]), 3)
        # The golden doubted only on the candidate left the first decision
        # undecided (reason doubted_golden), not dropped;
        # the repair agent repaired it with three derivations, and the
        # candidate was reopened on the repaired golden and kept.
        rounds = [(r["round"], r["result"], r["reason"]) for r in self.rows("opt_decision__")]
        self.assertEqual(rounds[-1][1], "kept")
        self.assertEqual(c["last"], "kept")
        events = {e["event"]: e for e in self.rows("opt_candidate_event__")}
        self.assertEqual(sorted(events), ["kept", "open", "reopened", "undecided"])
        self.assertEqual(events["undecided"]["reason"], "doubted_golden")
        self.assertEqual([x[1:] for x in sorted(rounds)], [("undecided", "more_runs"), ("undecided", "doubted_golden"),
                                                          ("kept", "keep_rule_held")])
        self.assertIn("repaired", [r["status"] for r in self.rows("opt_golden__") if r["qid"] == "q7"])
        # The repair judged only q7's stored answers again, and answered nothing.
        rj = [w for w in self.fake.calls if w[:2] == ["EVAL", "run"] and "--rejudge" in w]
        self.assertTrue(rj and all(w[w.index("--only") + 1] == "q7" for w in rj))
        # It decided with nobody watching: one conductor call and one repair. Then every working question was
        # right on every try of the kept model's check, so the loop stopped without asking again.
        roles = [(r["role"], r.get("task")) for r in self.agent_calls]
        self.assertEqual(roles, [("conductor", "candidate"), ("repair", None)])
        self.assertIn(f"stop: {optimize.loop_rules.STOP_WORDS['all_right']}", self.err)
        # Ended, pushed, the lock given back, and a summary written.
        self.assertIsNone(st.get("step"))
        self.assertFalse((self.out / record.LOCK_NAME).exists())
        summary = json.loads((self.out / "optimize.json").read_text())
        self.assertEqual((summary["exit"], summary["candidates"]), (0, {f"{wf}_c1": "kept"}))
        self.assertLess(summary["spent_usd"], 100)
        # Every run landed in the workdir it was given.
        self.assertFalse((self.fake.work / "runs").exists())
        diagnose = [w for w in self.fake.calls if w[:2] == ["EVAL", "diagnose"]]
        self.assertTrue(diagnose and pathlib.Path(diagnose[0][diagnose[0].index("--run") + 1]).parent
                        == self.work / "runs")

    def test_an_unstable_question_is_handed_to_the_conductor_as_a_target(self):
        # q2 is right in run a of the base and wrong in run b: a failure with a finding, not noise.
        self.fake.by_run["-1b"] = {"q2": "no_match"}
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        first = next(r for r in self.agent_calls if r.get("task") == "candidate")
        (u,) = first["show"]["unstable"]
        self.assertEqual((u["qid"], u["right"], u["tries"]), ("q2", 1, 2))
        self.assertTrue(u["finding"].startswith("fd-"))
        self.assertEqual(first["show"]["standing"]["questions"]["q2"]["reading"], "some_tries")
        self.assertFalse(first["show"]["standing"]["all_right"])
        # The closing summary counts whole questions on the newest check of the model the run ends with.
        summary = json.loads((self.out / "optimize.json").read_text())
        self.assertIn("right on every try", summary["standing"]["line"])
        self.assertNotIn("on average", json.dumps(summary))

    def test_reruns_nobody_can_serve_leave_the_candidate_undecided_and_say_what_to_set(self):
        # No [optimize] serve, no $R_SERVE and no [model] repo: R decide
        # cannot serve each model for the reruns the keep rule asks for. With
        # nobody to run them, the candidate is undecided, with a reason that
        # names what to set; it used to be rejected as "other".
        record.serve_as, record.serve_command = lambda *_: False, lambda a: None
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        st = self.state()
        c = st["candidates"]["1"]
        self.assertEqual(c["last"], "undecided")
        events = {e["event"]: e for e in self.rows("opt_candidate_event__")}
        self.assertNotIn("dropped", events)
        self.assertEqual(events["undecided"]["reason"], "reruns_not_served")
        self.assertIn("set [optimize] serve or [model] repo in eval.toml", self.err)

    def test_a_trigger_asks_the_conductor_for_its_reason_and_the_edit_is_kept_with_it(self):
        # Planted: the base fails q1 and q2; the edit fixes both and loses q3,
        # which passed every try before. Net +1, but a lost stable pass and a
        # lot of movement: R decide asks for a written reason, and optimize
        # asks the conductor for it. With it, the edit is kept.
        self.fake.base_verdicts = {"q2": "no_match"}
        self.fake.edit_verdicts = {"q3": "no_match"}
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        self.assertIn(("conductor", "explain"), [(r["role"], r.get("task")) for r in self.agent_calls])
        d = [r for r in self.rows("opt_decision__") if r["result"] == "kept"]
        self.assertEqual((len(d), d[0]["explain_triggers"]), (1, "movement,easy_lost"))
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")

    def test_an_edit_that_loses_two_questions_the_base_passed_is_dropped(self):
        # Planted: the edit fixes q1 and fails q3 and q4, which the base passed
        # on its two tries. Too few tries to call them lost, so the base is
        # rerun first; they pass there too, and net -1 drops the edit.
        self.fake.edit_verdicts = {"q3": "no_match", "q4": "no_match"}
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        c = self.state()["candidates"]["1"]
        self.assertEqual(c["last"], "dropped")
        self.assertTrue(c.get("reruns"))
        self.assertEqual([(r["result"], r["reason"]) for r in self.rows("opt_decision__")],
                         [("undecided", "more_runs"), ("dropped", "score_rises")])
        (ev,) = [e for e in self.rows("opt_candidate_event__") if e["event"] == "dropped"]
        self.assertEqual(ev["reason"], "score_rises")

    def test_a_held_out_read_before_the_decision_voids_the_run(self):
        self.read_held_out = True
        self.assertEqual(self.optimize(), optimize.EXIT_SAFETY, self.err)
        st = self.state()
        # The read is caught when the conductor's edit is put forward
        # (propose_rules.check_candidate, in R candidate): no candidate opens.
        self.assertEqual(st.get("candidates") or {}, {})
        self.assertIn("this run is void: a Read call of the conductor named the sealed held-out goldens", self.err)
        [ended] = [r for r in self.rows("opt_step__") if r["event"] == "ended" and r["command"] != "True" and r["seq"] == "1"]
        self.assertEqual((ended["status"], ended["reason"]), ("stopped", "golden_read"))
        self.assertNotIn("kept", [r["result"] for r in self.rows("opt_decision__")])

    def test_a_model_that_cannot_be_read_is_said_and_the_run_goes_on(self):
        # This set names no model repo or server: the reader cannot start, and no score waits on it.
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        self.assertEqual(self.reader_calls, [])
        self.assertIn("# optimize: the model was not read (", self.err)
        self.assertIn("the run goes on without the reader's findings", self.err)

    def test_a_damaged_state_is_no_new_run_and_pays_nothing(self):
        self.out.mkdir()
        (self.out / "state.json").write_text('{"workflow": "2612')
        self.assertEqual(self.optimize(), optimize.EXIT_CANNOT)
        self.assertIn("is not valid JSON", self.err)
        self.assertEqual((self.fake.calls, self.agent_calls, self.reader_calls), ([], [], []))
        self.assertEqual((self.out / "state.json").read_text(), '{"workflow": "2612')

    def test_a_state_damaged_during_the_run_stops_it_as_a_refusal_not_a_safety_breach(self):
        def damage(*_):
            (self.out / "state.json").write_text('{"workflow": "2612')
        self.fake.after_run = damage
        with mock.patch.object(optimize, "read_the_model", damage):
            self.assertEqual(self.optimize(), optimize.EXIT_REFUSED)
        self.assertIn("is not valid JSON", self.err)
        self.assertEqual(self.fake.calls, [])
        self.assertEqual((self.out / "state.json").read_text(), '{"workflow": "2612')

    def test_a_resume_of_an_unattended_run_keeps_its_budget_its_agent_spend_and_whose_calls_to_audit(self):
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        before = self.state()
        self.assertTrue(before["agent_usd"] > 0 and before["optimize"] and before["budget_usd"] == 100)
        (wf,) = self.rows("opt_workflow__")[-1:]
        self.assertEqual((wf["conductor"], wf["budget_usd"]), ("optimize", "100.0"))
        self.assertAlmostEqual(sum(float(r["usd"]) for r in self.rows("opt_spend__") if r["what"] == "agent_call"),
                               before["agent_usd"])
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", before["workflow"], "--rows", str(self.out), "--target", TARGET)
        after = self.state()
        for k in ("agent_usd", "optimize", "budget_usd"):
            self.assertEqual(after.get(k), before.get(k), k)
        a = record_test.argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work, env_file=None)
        self.assertAlmostEqual(record.spent_usd(a, record.State.load(self.out)),
                               json.loads((self.out / "optimize.json").read_text())["spent_usd"])
        # The golden audit still reads the conductor's own calls, one file a call.
        self.assertTrue(record.conductor_agent_files(a, record.State.load(self.out)))

    def test_the_budget_stops_the_run_before_it_spends(self):
        self.assertEqual(self.optimize("--budget-usd", "0.5"), optimize.EXIT_BUDGET)
        self.assertFalse([w for w in self.fake.calls if w[:2] == ["EVAL", "run"]])
        self.assertEqual(self.reader_calls, [])
        [ended] = [r for r in self.rows("opt_step__") if r["event"] == "ended" and r["command"] != "True" and r["seq"] == "1"]
        self.assertEqual((ended["status"], ended["reason"]), ("stopped", "budget_reached"))


    def test_a_candidate_whose_check_is_not_valid_is_undecided_never_dropped(self):
        # A measurement that is not valid decides nothing. The scheduled routine recorded such an edit as
        # undecided (check_invalid) and this command dropped it (other): one evidence, two outcomes.
        world = self.fake

        def call(words, env_file, capture=False):
            rc, out = world(words, env_file, capture)
            if words[:2] == ["SCRIPT", "flip_triage.py"]:
                b = pathlib.Path(words[words.index("--b") + 1])
                if not b.name.endswith("-1b"):  # every check but the baseline's: its flips cannot be classified
                    (b / "flips.jsonl").write_text(json.dumps({
                        "run_a": "x", "run_b": "y", "qid": "q2", "split": "dev", "verdict_a": "match",
                        "verdict_b": "no_match", "class": ""}) + "\n")
            return rc, out
        record.call = call
        self.optimize()
        events = [(e["event"], e["reason"]) for e in self.rows("opt_candidate_event__") if e["event"] != "open"]
        self.assertIn(("undecided", "check_invalid"), events, self.err[-2000:])
        self.assertNotIn(("dropped", "other"), events)
        stated = [(d["result"], d["reason"]) for d in self.rows("opt_decision__") if d["rule"] == "stated"]
        self.assertIn(("undecided", "check_invalid"), stated)

    def test_an_unverified_baseline_check_ends_the_run_and_gives_back_the_lock(self):
        # The flip classifier answered nothing usable: the check is unverified.
        world = self.fake

        def call(words, env_file, capture=False):
            rc, out = world(words, env_file, capture)
            if words[:2] == ["SCRIPT", "flip_triage.py"]:
                b = pathlib.Path(words[words.index("--b") + 1])
                (b / "flips.jsonl").write_text(json.dumps({"run_a": "x", "run_b": "y", "qid": "q2", "split": "dev",
                                                           "verdict_a": "match",
                                                           "verdict_b": "no_match", "class": ""}) + "\n")
            return rc, out
        record.call = call
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        self.assertEqual(json.loads((self.out / "optimize.json").read_text())["reason"], "check_unverified")
        self.assertIsNone(self.state().get("step"))
        self.assertFalse((self.out / record.LOCK_NAME).exists())

    def test_a_key_read_found_when_the_run_ends_exits_as_a_safety_breach(self):
        # The conductor reads a held-out golden and stops: no candidate, so only R end audits it.
        def agent(words):
            req = json.loads(pathlib.Path(words[words.index("--request") + 1]).read_text())
            if req.get("task") != "candidate":
                return self.agent(words)
            self.seal_a_holdout()
            read = {"type": "tool_use", "id": "toolu_h", "name": "Read",
                    "input": {"file_path": str(self.set / "held-out" / "cases.jsonl")}}
            pathlib.Path(words[words.index("--transcript") + 1]).write_text(
                json.dumps({"type": "assistant", "message": {"content": [read]}}) + "\n")
            pathlib.Path(words[words.index("--response") + 1]).write_text(json.dumps({"action": "stop"}))
            return 0
        record.run_agent = agent
        self.assertEqual(self.optimize(), optimize.EXIT_SAFETY, self.err)
        summary = json.loads((self.out / "optimize.json").read_text())
        self.assertEqual((summary["exit"], summary["reason"]), (optimize.EXIT_SAFETY, "golden_read"))

    def test_an_optimize_calls_transcript_is_audited_whole(self):
        # A conductor call that runs a deciding verb, then reads a golden: optimize
        # decides, never the call, so its read still counts.
        def agent(words):
            req = json.loads(pathlib.Path(words[words.index("--request") + 1]).read_text())
            if req.get("task") != "candidate":
                return self.agent(words)
            self.seal_a_holdout()
            calls = [{"type": "tool_use", "id": "toolu_d", "name": "Bash", "input": {"command": "R decide"}},
                     {"type": "tool_use", "id": "toolu_h", "name": "Read",
                      "input": {"file_path": str(self.set / "held-out" / "cases.jsonl")}}]
            pathlib.Path(words[words.index("--transcript") + 1]).write_text("".join(
                json.dumps({"type": "assistant", "message": {"content": [c]}}) + "\n" for c in calls))
            pathlib.Path(words[words.index("--response") + 1]).write_text(json.dumps({"action": "stop"}))
            return 0
        record.run_agent = agent
        self.assertEqual(self.optimize(), optimize.EXIT_SAFETY, self.err)
        summary = json.loads((self.out / "optimize.json").read_text())
        self.assertEqual((summary["exit"], summary["reason"]), (optimize.EXIT_SAFETY, "golden_read"))

    def test_a_missing_duckdb_stops_the_run_and_is_no_safety_stop(self):
        with mock.patch.object(record, "standing_now", side_effect=refusals.NoDuckDB("no DuckDB.", "install it")):
            self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        self.assertIn("install it", self.err)

    def test_a_refused_begin_cannot_start_and_leaves_no_lock(self):
        def gaps(a):
            raise refusals.Refused("the set audit found gaps.", "fix each gap")
        record.run_set_audit = gaps
        self.assertEqual(self.optimize(), optimize.EXIT_CANNOT, self.err)
        self.assertIn("could not start", self.err)
        self.assertFalse((self.out / record.LOCK_NAME).exists())

    def test_a_failed_push_is_said_and_exits_nonzero(self):
        self.fake.base_verdicts = {"q1": "match"}  # nothing to fix: the run ends after its base check
        old = record.local_load, record.storage
        record.storage = lambda a: {"kind": "local", "dir": self.tmp / "store"}

        def fails(*a, **k):
            raise OSError("DuckDB failed: disk full")  # every store fails
        record.local_load = fails
        try:
            # The run reached its end, but its rows are not all pushed: the caller is told, so it retries.
            self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        finally:
            record.local_load, record.storage = old
        summary = json.loads((self.out / "optimize.json").read_text())
        self.assertIn("R push: exit 1", summary["log"])
        self.assertEqual((summary["exit"], summary["reason"]), (optimize.EXIT_REFUSED, "push_failed"))

    def test_a_set_audit_skip_reason_is_passed_to_begin(self):
        self.fake.base_verdicts = {"q1": "match"}  # nothing to fix: the run ends after its base check
        seen = []

        def gaps(a):
            seen.append(a.skip_set_audit)
            if not a.skip_set_audit:
                raise refusals.Refused("the set audit found gaps.", "fix each gap")
            return None
        record.run_set_audit = gaps
        self.assertEqual(self.optimize("--skip-set-audit", "a pilot on a small set"), optimize.EXIT_DONE, self.err)
        self.assertEqual(seen, ["a pilot on a small set"])

    def test_a_failed_diagnose_stops_before_the_conductor_is_asked(self):
        world = self.fake

        def call(words, env_file, capture=False):
            if words[:2] == ["EVAL", "diagnose"]:
                return 2, ""
            return world(words, env_file, capture)
        record.call = call
        self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        summary = json.loads((self.out / "optimize.json").read_text())
        self.assertEqual(summary["reason"], "diagnose_failed")
        self.assertFalse([r for r in self.agent_calls if r.get("task") == "candidate"])

    def test_a_run_stopped_for_the_turn_is_measured_again(self):
        world, stopped = self.fake, []

        def call(words, env_file, capture=False):
            if words[:2] == ["EVAL", "run"] and words[words.index("--label") + 1].endswith("-1a") and not stopped:
                stopped.append(1)
                return 3, ""  # no run.json: the eval stopped for the turn
            return world(words, env_file, capture)
        record.call = call
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        self.assertEqual(self.state()["checks"]["1"]["verdict"], "VALID")


class UnconfirmedEditsTest(SearchRetryBase):
    """P1-5, for the edits kept at search: their answer check runs inside the same lifecycle. Left any way
    but confirmed (dropped, undecided, the budget, an error), the model served is the one before them."""

    def served(self) -> list[str]:
        return [w[2].split()[1] for w in self.fake.calls if w[:2] == ["sh", "-c"] and w[2].startswith("serve ")]

    def test_a_confirm_check_that_stays_undecided_serves_the_model_before_the_edits(self):
        """An unread held-out condition leaves the confirm check undecided (decide_rules.confirm_quality): R
        reruns the question on the base for its two rounds, it is still unread, and nothing is decided. Only
        the keep rule's reading is planted here, as accept.py writes it; R decides with its own code."""
        self.fake.real_accept = False
        self.fake.accept_rules = {"score rises": {"ok": True, "detail": "net +1"},
                                  "no held-out question broke": {"ok": None, "detail": "undecided: too few base tries: q5"}}
        self.fake.accept_extra = {"heldOutShort": {"q5": 1}}
        self.fake.accept_score = {"rise": 0.1, "gained": ["q1", "q2"], "lost": [], "net": 2}
        world = self.fake

        def call(words, env_file, capture=False):
            got = world(words, env_file, capture)
            if words[:2] == ["EVAL", "run"] and words[words.index("--label") + 1].endswith("-k"):
                # A run says when it started, which the fake leaves out: the confirm check came after the keeps.
                run = pathlib.Path(words[words.index("--out") + 1]) / "run.json"
                later = (record_io.utcnow() + datetime.timedelta(hours=1)).isoformat(timespec="seconds")
                run.write_text(json.dumps({**json.loads(run.read_text()), "started": later}))
            return got
        record.call = call
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        st = self.state()
        wf, cf = st["workflow"], st["confirm"]
        n = cf["check"]
        self.assertEqual((cf["decided"], cf["undecided"]["reason"], cf["rounds"], cf["reruns"]),
                         (None, "held_out_short", 2, [f"q-{wf}-k{n}r1b1", f"q-{wf}-k{n}r2b1"]))
        self.assertIn(f"confirm check {n}: undecided", self.err)
        self.assertEqual(st.get("confirmed") or [], [])
        self.assertEqual((self.fake.serving, self.served()[-1]), ("baseline", "baseline"), self.err)
        self.assertIn("not confirmed, so the model is back to the one before them", self.err)
        # The edits are still the record's, with their own files, so R can serve them again to confirm them.
        self.assertEqual([st["candidates"][k]["last"] for k in "24"], ["kept", "kept"])
        # The rerun rows are the ones a resume reads: the same reruns and rounds come back, and nothing is paid again.
        runs = len([c for c in self.fake.calls if c[:2] == ["EVAL", "run"]])
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", wf, "--rows", str(self.out), "--target", TARGET)
        again = self.state()["confirm"]
        self.assertEqual((again["check"], again["decided"], again["rounds"], again["reruns"]),
                         (n, None, 2, cf["reruns"]))
        self.assertEqual(len([c for c in self.fake.calls if c[:2] == ["EVAL", "run"]]), runs)

    def test_a_budget_stop_at_the_confirm_check_serves_the_model_before_the_edits(self):
        real = optimize.Run.afford

        def afford(run, questions, runs, what):
            if record.confirm_due(run.st()) and what == "a check":
                raise optimize.Stop(optimize.EXIT_BUDGET, "budget_reached", "the confirm check would cost too much")
            return real(run, questions, runs, what)
        with mock.patch.object(optimize.Run, "afford", afford):
            self.assertEqual(self.optimize(), optimize.EXIT_BUDGET, self.err)
        self.assertEqual((self.fake.serving, self.served()[-1]), ("baseline", "baseline"), self.err)

    def test_confirmed_edits_stay_served(self):
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        self.assertEqual(len(self.state()["confirmed"]), 2)
        self.assertNotEqual(self.fake.serving, "baseline")
        self.assertNotIn("not confirmed, so the model is back", self.err)


class UnconfirmedBase(SearchRetryBase):
    """An edit kept at search is served and not yet confirmed until its answer check decides. Whichever way
    the run is left in between, the model served is the one before the first such edit."""

    def served(self) -> list[str]:
        return [w[2].split()[1] for w in self.fake.calls if w[:2] == ["sh", "-c"] and w[2].startswith("serve ")]

    def kept_at_search(self, run) -> bool:
        return bool(record.confirm_due(run.st()))

    def no_unconfirmed_edit_is_served(self):
        st = record.State.load(self.out)
        due = record.confirm_due(st)
        self.assertTrue(due, f"the case planted no kept and unconfirmed edit: {self.err}")
        self.assertEqual((self.fake.serving, self.last_served()), ("baseline", "baseline"),
                         f"{', '.join(due)} kept at search, not confirmed, and still served:\n{self.err}")

    def last_served(self) -> str:
        return self.served()[-1]

    def fail_the_restore(self):
        """The serve command fails once an edit is kept and not confirmed."""
        world = self.fake

        def call(words, env_file, capture=False):
            if words[:2] == ["sh", "-c"] and words[2].startswith("serve baseline") \
                    and record.confirm_due(record.State.load(self.out)):
                return 1, ""
            return world(words, env_file, capture)
        record.call = call

    def confirmed_and_served(self):
        st = record.State.load(self.out)
        kept = [c["id"] for c in st["candidates"].values() if c["last"] == "kept"]
        self.assertTrue(kept, self.err)
        self.assertEqual(st.get("confirmed"), kept, self.err)
        self.assertEqual(record.confirm_due(st), [])
        self.assertNotEqual(self.fake.serving, "baseline")


class UnconfirmedEitherRestore:
    """The ways out that leave different things to put back, so each is run with both ways of putting a model
    back: the serve command, and R writing the model's files."""

    def test_the_budget_runs_out_in_the_search_phase_after_an_edit_was_kept(self):
        """The reviewer's case: the region's edit is kept at search, and the budget is reached at the top
        of the next pass. The run exits 2 with no confirm check; the edited model was still served."""
        spent = record.spent_usd

        def over_once_an_edit_is_kept(a, st):
            return 1000.0 if record.confirm_due(st) else spent(a, st)
        with mock.patch.object(record, "spent_usd", over_once_an_edit_is_kept):
            self.assertEqual(self.optimize(), optimize.EXIT_BUDGET, self.err)
        self.assertIn("the budget is reached, so no more search changes are tried", self.err)
        self.no_unconfirmed_edit_is_served()

    def test_the_budget_runs_out_inside_an_answer_candidate_s_check(self):
        """The answer candidate is undone to its own base, which holds the edits kept at search: they must
        go too, since the run ends with no answer check of them."""
        self.edits.append(("candidate", ["q2"], {}))
        real = optimize.Run.afford

        def afford(run, questions, runs, what):
            if run.st().open_candidate() and what == "a check":
                raise optimize.Stop(optimize.EXIT_BUDGET, "budget_reached", f"{what} would cost too much")
            return real(run, questions, runs, what)
        with mock.patch.object(optimize.Run, "afford", afford):
            self.assertEqual(self.optimize(), optimize.EXIT_BUDGET, self.err)
        self.no_unconfirmed_edit_is_served()
        # The answer candidate was still open when the run stopped: it ends undecided because the run ended,
        # never "open" with no decision (paid run 10's c3).
        st = record.State.load(self.out)
        self.assertEqual([c["id"] for c in st.cands().values() if c.get("last") == "open"], [])
        ended = [e for e in record_io.read_rows(self.out, "candidate_event") if e.get("reason") == "run_ended"]
        self.assertEqual([e["event"] for e in ended], ["undecided"])
        self.assertTrue([d for d in record_io.read_rows(self.out, "decision")
                         if d["candidate_id"] == ended[0]["candidate_id"] and d["reason"] == "run_ended"])

    def test_the_conductor_s_next_call_raises(self):
        real = record.run_agent

        def agent(words):
            req = json.loads(pathlib.Path(words[words.index("--request") + 1]).read_text())
            if req.get("task") == "candidate" and record.confirm_due(record.State.load(self.out)):
                self.fake.serving = "bad"  # it edits, then its session is killed
                raise OSError("the agent's session was killed")
            return real(words)
        record.run_agent = agent
        self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        self.assertEqual(json.loads((self.out / "optimize.json").read_text())["reason"], "crashed")
        self.no_unconfirmed_edit_is_served()

    def test_the_search_check_of_the_next_edit_stops_the_run(self):
        real = optimize.Run.R

        def R(run, verb, *argv):
            if (verb, *argv) == ("measure", "--search") and run.st().open_candidate() and self.kept_at_search(run):
                raise optimize.Stop(optimize.EXIT_BUDGET, "budget_reached", "planted")
            return real(run, verb, *argv)
        with mock.patch.object(optimize.Run, "R", R):
            self.assertEqual(self.optimize(), optimize.EXIT_BUDGET, self.err)
        self.no_unconfirmed_edit_is_served()

    def test_the_gate_refuses_the_confirm_check_itself(self):
        from boxes import propose_rules
        real = optimize.check

        def check(run, *select):
            if self.kept_at_search(run) and not run.st().open_candidate():
                raise refusals.Refused("the searches do not reach the field.", "say why",
                                     reason=propose_rules.SEARCH_REACH_GATE)
            return real(run, *select)
        with mock.patch.object(optimize, "check", check):
            self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        self.no_unconfirmed_edit_is_served()

    def test_the_restore_at_the_end_of_the_run_fails_and_is_the_stop_the_run_reports(self):
        spent = record.spent_usd
        self.fail_the_restore()
        with mock.patch.object(record, "spent_usd", lambda a, st: 1000.0 if record.confirm_due(st) else spent(a, st)):
            self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        self.assertEqual(json.loads((self.out / "optimize.json").read_text())["reason"], "blocked")
        self.assertIn("could not be put back", self.err)

    def test_the_stall_rule_ends_the_search_phase_and_the_kept_edit_gets_its_answer_check(self):
        self.edits = [("region", ["q1", "q2"], {}), ("bad", ["q3"], {}), ("bad", ["q3"], {})]
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        self.assertIn("the search phase ended: stalled", self.err)
        self.confirmed_and_served()

    def test_the_gate_refuses_an_answer_candidate_and_the_kept_edit_still_gets_its_answer_check(self):
        from boxes import propose_rules
        self.edits.append(("candidate", ["q2"], {}))
        real = optimize.check

        def check(run, *select):
            if run.st().open_candidate():
                raise refusals.Refused("the searches do not reach the field.", "say why",
                                     reason=propose_rules.SEARCH_REACH_GATE)
            return real(run, *select)
        with mock.patch.object(optimize, "check", check):
            self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        self.assertIn("stopped before its answer run", self.err)
        self.confirmed_and_served()


class UnconfirmedAtEveryExitTest(UnconfirmedEitherRestore, UnconfirmedBase):
    """The serve command puts the model back. The rest of the ways out of optimize.candidates are here only:
    each leaves the same edits kept and no candidate open, and how the run stopped does not choose how the
    model is put back."""

    def test_the_budget_runs_out_before_an_answer_candidate_s_check(self):
        real = optimize.Run.afford

        def afford(run, questions, runs, what):
            if self.kept_at_search(run) and what.startswith("candidate"):
                raise optimize.Stop(optimize.EXIT_BUDGET, "budget_reached", f"{what} would cost too much")
            return real(run, questions, runs, what)
        with mock.patch.object(optimize.Run, "afford", afford):
            self.assertEqual(self.optimize(), optimize.EXIT_BUDGET, self.err)
        self.no_unconfirmed_edit_is_served()

    def test_a_refusal_between_two_candidates(self):
        real = record.show_report

        def show_report(a, st, *args, **kw):
            if record.confirm_due(st):
                raise refusals.Refused("the model server is not the one the run began on.", "serve it again")
            return real(a, st, *args, **kw)
        with mock.patch.object(record, "show_report", show_report):
            self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        self.no_unconfirmed_edit_is_served()

    def test_a_safety_refusal_between_two_candidates(self):
        real = record.loop_phase

        def loop_phase(a, st):
            if record.confirm_due(st):
                raise optimize.Stop(optimize.EXIT_SAFETY, "golden_read", "a held-out golden was read")
            return real(a, st)
        with mock.patch.object(record, "loop_phase", loop_phase):
            self.assertEqual(self.optimize(), optimize.EXIT_SAFETY, self.err)
        self.no_unconfirmed_edit_is_served()

    def test_an_error_in_the_diagnose_step(self):
        with mock.patch.object(optimize, "diagnose", side_effect=RuntimeError("a bug in the loop")), \
                mock.patch.object(record, "undiagnosed_check", lambda a, st: 1):
            self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        self.assertIn("a bug in the loop", self.err)
        self.no_unconfirmed_edit_is_served()

    def test_a_keyboard_interrupt_between_two_candidates(self):
        real = record.loop_phase

        def loop_phase(a, st):
            if record.confirm_due(st):
                raise KeyboardInterrupt()
            return real(a, st)
        with mock.patch.object(record, "loop_phase", loop_phase):
            with self.assertRaises(KeyboardInterrupt):
                self.optimize()
        self.no_unconfirmed_edit_is_served()

    def test_the_most_candidates_were_tried_and_the_kept_edit_gets_its_answer_check(self):
        from boxes import loop_rules
        # Two calls in all: the bad edit and the region's, kept. The loop ends with the search phase open.
        with mock.patch.dict(loop_rules.SEARCH, {"max_candidates": 0.5}):
            self.optimize("--max-candidates", "1")
        st = record.State.load(self.out)
        self.assertEqual(sum(1 for r in self.agent_calls if r.get("task") == "candidate"), 2)
        if record.confirm_due(st):
            self.no_unconfirmed_edit_is_served()
        else:
            self.confirmed_and_served()


class UnconfirmedAtEveryExitFilesTest(UnconfirmedEitherRestore, UnconfirmedBase):
    """With no serve command, R writes each model's files back itself, from the trees it
    recorded ([model] repo). The fake's files are one word, the model they hold, and a tree is that word."""

    def setUp(self):
        super().setUp()
        self.saved += [(record, "snapshot_tree", record.snapshot_tree), (record, "write_tree", record.write_tree),
                       (record, "reload_target", record.reload_target)]
        record.serve_command = lambda a: None
        record.snapshot_tree = lambda a: self.fake.serving
        record.reload_target = lambda *_: None
        self.written: list[str] = []

        def write_tree(a, tree):
            self.fake.serving = tree
            self.written.append(tree)
            return True
        record.write_tree = write_tree

    def last_served(self) -> str:
        return self.fake.serving

    def fail_the_restore(self):
        def write_tree(a, tree):
            if tree == "baseline" and record.confirm_due(record.State.load(self.out)):
                raise PermissionError("read-only")
            self.fake.serving = tree
            return True
        record.write_tree = write_tree


class SafetyStopTest(OptimizeBase):
    """P2-e: the unattended run stops for safety by a refusal's code, never its words. Each refusal of
    refusals.SAFETY_REFUSALS is raised here through R's own code, and the run returns its safety exit."""

    def stopped_for(self, code: str, started: bool = True):
        self.assertEqual(self.rc, optimize.EXIT_SAFETY, self.err)
        if started:
            summary = json.loads((self.out / "optimize.json").read_text())
            self.assertEqual((summary["exit"], summary["reason"]), (optimize.EXIT_SAFETY, code))
        self.seen.add(code)

    def another_conductor(self):
        (self.out / record.LOCK_NAME).write_text(json.dumps(
            {"holder": "conductor-2", "workflow": "w", "out": str(self.out), "at": record_io.now(), "pid": 1}))

    def no_audit(self, verbs: tuple[str, ...]):
        """The golden audit cannot find the conductor's transcript, at each of these verbs."""
        from boxes import propose_rules
        real = record.golden_audit_gate

        def gate(a, st):
            if a.command in verbs:
                raise propose_rules.AuditUnavailable("the conductor's transcript is not among those searched.",
                                                     "pass --transcript")
            return real(a, st)
        return mock.patch.object(record, "golden_audit_gate", gate)

    def test_every_safety_refusal_stops_the_run_with_the_safety_exit(self):
        self.seen: set[str] = set()
        # A held-out golden was read: the audit at R candidate finds the conductor's call.
        self.read_held_out = True
        self.rc = self.optimize()
        self.stopped_for("golden_read")
        self.read_held_out = False
        # The audit could not run, before anything is paid for.
        self.fake.calls.clear()
        with self.no_audit(("measure",)):
            self.rc = self.optimize()
        self.stopped_for("golden_audit_failed")
        self.assertFalse([w for w in self.fake.calls if w[:2] == ["EVAL", "run"]])
        # Another conductor holds the lock when the run begins: it cannot start.
        self.out.mkdir(parents=True, exist_ok=True)
        self.another_conductor()
        self.rc = self.optimize()
        self.stopped_for("lock_held", started=False)
        self.assertIn("another conductor holds this run's lock: conductor-2", self.err)
        (self.out / record.LOCK_NAME).unlink()
        # The lock cannot be written: nothing keeps a second conductor out.
        (self.out / record.LOCK_NAME).mkdir()
        self.rc = self.optimize()
        self.stopped_for("lock_unwritable", started=False)
        (self.out / record.LOCK_NAME).rmdir()
        # Every code of the list was raised here: a new one needs its case above.
        self.assertEqual(self.seen, set(refusals.SAFETY_REFUSALS))

    def test_an_audit_that_cannot_run_when_the_run_ends_is_a_safety_stop(self):
        """The reviewer's case: only the final audit fails. The run matched words R no longer printed
        ("golden audit could not run"), so it exited 0."""
        self.seen = set()
        with self.no_audit(("end",)):
            self.rc = self.optimize()
        self.stopped_for("golden_audit_failed")
        self.assertIn("the golden audit could not run", self.err)

    def test_another_conductor_taking_the_lock_mid_run_is_a_safety_stop(self):
        self.seen = set()
        real = self.agent

        def agent(words):
            self.another_conductor()  # while the conductor's call runs
            return real(words)
        record.run_agent = agent
        self.rc = self.optimize()
        self.stopped_for("lock_held")

    def test_the_budget_and_the_judgement_are_read_by_code_too(self):
        st = record.State()
        st.update(budget_usd=1.0)
        a = record_test.argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work, env_file=None)
        with self.assertRaises(refusals.Refused) as e:
            record.budget_refusal(a, st, 5.0, "a check")
        self.assertEqual(e.exception.reason, "budget_reached")
        self.assertIn("Reason code: budget_reached", str(e.exception))
        run = optimize.Run(record_test.argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work,
                                                          env_file=None, budget_usd=1.0))
        with mock.patch.object(record, "r_verb", side_effect=e.exception):
            with self.assertRaises(optimize.Stop) as stop:
                run.R("measure")
        self.assertEqual((stop.exception.code, stop.exception.reason), (optimize.EXIT_BUDGET, "budget_reached"))
        # Words alone stop nothing: a refusal that only talks like a safety stop is an ordinary refusal.
        talk = refusals.Refused("another conductor holds this run's lock, read a held-out golden, budget "
                              "budget_reached, asks for your judgement.", "nothing")
        with mock.patch.object(record, "r_verb", side_effect=talk):
            got = run.try_R("decide")
        self.assertEqual(got.reason, "")


class GitOptimizeBase(OptimizeBase):
    """The same flow on a git repository: R and optimize serve each model by
    writing the model's files, as a run with [model] repo does."""

    def setUp(self):
        super().setUp()
        import subprocess
        self.repo = self.tmp / "repo"
        self.repo.mkdir()
        g = lambda *x: subprocess.run(["git", "-C", str(self.repo), *x], capture_output=True, check=True)  # noqa: E731
        g("init", "-q")
        g("config", "user.email", "t@example.com")
        g("config", "user.name", "t")
        (self.repo / "m.malloy").write_text("base\n")
        g("add", "-A")
        g("commit", "-qm", "base")
        (self.set / "eval.toml").write_text(f'[model]\nrepo = "{self.repo}"\n')
        record.serve_as, record.serve_command = self._serve
        # No model server here: nothing to reload, check or wait for.
        self._server = (record.reload_target, record.watch_guard, record.served_guards, record.wait_for_index,
                        record.served_load)
        record.reload_target = lambda *_: None
        record.served_load = lambda a, st: None
        record.watch_guard = lambda a: None
        record.served_guards = lambda *a, **k: None
        record.wait_for_index = lambda *a, **k: None
        repo = self.repo
        type(self.fake).serving = property(
            lambda w: "candidate" if (repo / "m.malloy").read_text() == "edit\n" else "baseline",
            lambda w, v: None)
        self.edit_targets, self.edit_text = ["q1"], "edit\n"

    def tearDown(self):
        del type(self.fake).serving
        (record.reload_target, record.watch_guard, record.served_guards, record.wait_for_index,
         record.served_load) = self._server
        super().tearDown()

    def agent(self, words):
        req = json.loads(pathlib.Path(words[words.index("--request") + 1]).read_text())
        if req.get("task") == "candidate" and not any(r.get("task") == "candidate" for r in self.agent_calls):
            (self.repo / "m.malloy").write_text(self.edit_text)  # the conductor edits the model
            self.agent_calls.append(req)
            pathlib.Path(words[words.index("--transcript") + 1]).write_text("")
            pathlib.Path(words[words.index("--response") + 1]).write_text(json.dumps(
                {"action": "edit", "targets": self.edit_targets, "title": "say what q1 counts", "kind": "describe"}))
            return 0
        return super().agent(words)


class GitOptimizeTest(GitOptimizeBase):
    def test_the_stored_edit_is_the_candidates_after_reruns_on_the_base(self):
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")
        [edit] = self.rows("opt_model_edit__")
        self.assertIn("+edit", edit["diff"])
        self.assertEqual((self.repo / "m.malloy").read_text(), "edit\n")

    def test_a_reworded_question_is_answered_on_the_model_each_run_measured(self):
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        st = self.state()
        origin = st["origin"]["a"] + st["origin"]["b"]  # c1 was kept: the base is its check now
        os.environ["R_HOLDER"] = "conductor-1"
        self.R("repair", "--qid", "q3", "--question", "how many in the whole of 2024?",
               "--reason", "The question named a period the data does not hold; reworded to the one it does.",
               "--needs-unchanged")
        # Each base run answered it alone (<run>-rq<k>a), on the model that run measured.
        served = {d.name: json.loads((d / "run.json").read_text())["modelSha"]
                  for d in (self.work / "runs").glob("*-rq*a")}
        self.assertEqual(len(served), 7)
        self.assertEqual({n: m for n, m in served.items() if m == "baseline"},
                         {n: "baseline" for n in served if any(n.startswith(f"{o}-") for o in origin)})
        self.assertEqual((self.repo / "m.malloy").read_text(), "edit\n")  # the kept edit is served again

    def test_an_edit_that_is_not_kept_is_undone(self):
        self.edit_targets = ["no-such-question"]  # R candidate refuses it: never opened
        self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)  # the run opened no edit at all
        self.assertIn("candidate not opened", self.err)
        self.assertEqual((self.repo / "m.malloy").read_text(), "base\n")

    def test_an_edit_that_defines_an_undefined_term_is_undone_and_the_run_goes_on(self):
        # The diagnosis says q1 rests on a definition the model lacks, no convention gives it, and the edit adds a field.
        self.edit_text = "dimension: best is a > 3\n"
        self.fake.finding_code = "MISSING"
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        self.assertIn("stopped before its answer run, with none paid for", self.err)
        c = self.state()["candidates"]["1"]
        self.assertEqual(c["last"], "dropped")
        self.assertIn("rests on a term nobody defines", (self.out / "notes" / f"{c['id']}.md").read_text())
        self.assertGreater(sum(r.get("task") == "candidate" for r in self.agent_calls), 1)  # asked for another
        self.assertEqual((self.repo / "m.malloy").read_text(), "base\n")

    def test_a_restore_that_cannot_write_the_files_stops_the_run_cleanly(self):
        # Writing the base back fails on disk (a read-only file, a full disk):
        # the run stops, ends its step and releases its lock, rather than
        # raising out of optimize.
        from unittest import mock
        self.edit_targets = ["no-such-question"]  # R candidate refuses it: never opened
        with mock.patch.object(record, "write_tree", side_effect=PermissionError("read-only")):
            self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        self.assertIn("could not be put back to its base", self.err)
        self.assertFalse((self.out / record.LOCK_NAME).exists())
        self.assertEqual(json.loads((self.out / "optimize.json").read_text())["reason"], "blocked")


class HeldDescriptionOptimizeTest(SearchOptimizeBase):
    """Unattended: an edit held at its search check is handed to the conductor in the answer phase, as one it
    marked itself is, and it is not one of the three candidates."""

    def run_held(self, *edits):
        """A run whose search phase keeps one edit and holds the next, for q2, then the answer phase's `edits`."""
        self.edits = [("region", ["q1"], {}), ("baseline2", ["q2"], {}), *edits]
        import run_baseline
        ranked = run_baseline.mcp_call
        run_baseline.mcp_call = lambda url, tool, args, timeout=None, headers=None: record_test.search_response(
            [self.TOTAL, self.REGION], args) if self.fake.serving == "baseline2" else ranked(url, tool, args)
        record_test.write_routes(self.set, {q: self.NEED.get(q, [self.TOTAL]) for q in QIDS},
                                 ["baseline", "region", "baseline2", "candidate"])
        with mock.patch.object(record, "describes_only", lambda a, c: True):
            self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        return [r for r in self.agent_calls if r.get("task") == "candidate" and r["phase"] == "answer"]

    def test_a_held_description_is_offered_again_in_the_answer_phase(self):
        first, *_ = self.run_held(("candidate", ["q2"], {}))
        c1, c2, c3 = (self.state()["candidates"][n] for n in ("1", "2", "3"))
        self.assertEqual((c1["search"]["result"], c2["last"], c2["search"]["result"]), ("kept", "undecided", "undecided"))
        (held,) = first["held"]
        self.assertEqual((held["candidate"], held["targets"], held["title"], held["what"], held["kind"]),
                         (c2["id"], ["q2"], "baseline2", "w", "describe"))
        self.assertIn("held for the answer phase", self.err)
        self.assertNotIn("search", c3)

    def test_a_conductor_that_stops_with_a_held_edit_untried_is_asked_once_more(self):
        asked = self.run_held()
        c2 = self.state()["candidates"]["2"]["id"]
        self.assertEqual([r.get("untried") for r in asked], [None, [c2]])
        self.assertIn(f"asked once more: no answer run measured {c2}", self.err)
        self.assertIn(f"# held at the search check, and no answer run measured it: {c2} (baseline2, aimed at q2)", self.err)

    def test_findings_no_edit_can_close_do_not_end_a_run_with_a_held_edit_untried(self):
        real = record.show_report

        def shown(a, st):
            rep = real(a, st)
            return {**rep, "clusters": [{**c, "owner": "answering_skill"} for c in rep.get("clusters") or []],
                    "unstable": []} if record.loop_phase(a, st)["phase"] != "search" else rep
        with mock.patch.object(record, "show_report", shown):
            asked = self.run_held()
        self.assertEqual([len(r["held"]) for r in asked], [1, 1])

    def test_a_held_edit_an_answer_check_measured_is_not_offered_again(self):
        real = record.held_edits
        with mock.patch.object(record, "held_edits", lambda a, st: [{**h, "waits": False} for h in real(a, st)]):
            asked = self.run_held()
        self.assertEqual([r["held"] for r in asked], [[]])

    def test_every_answer_right_ends_the_run_with_the_held_edit_said(self):
        real = record.standing_report

        def right(a, st, labels, n):
            sd = real(a, st, labels, n)
            if (st.cands().get("2") or {}).get("last") != "undecided":
                return sd   # until the edit is held
            return {**sd, "all_right": True, "questions": {q: {**x, "right": x["tries"]} for q, x in sd["questions"].items()}}
        with mock.patch.object(record, "standing_report", right):
            self.assertEqual(self.run_held(), [])
        self.assertIn("aimed at q2, right on every try without it", self.err)


class UnkeptEditTest(GitOptimizeBase):
    """P1-5: an edit that was not kept never stays in the model's files, whichever way its candidate ended.
    The conductor writes "edit" into the model; after each exit below the files are the last kept tree
    ("base") again, and the model server was told to load them."""

    def setUp(self):
        super().setUp()
        self.reloads: list[str] = []  # the model's files each time the server was asked to load them
        record.reload_target = lambda *_: self.reloads.append((self.repo / "m.malloy").read_text())

    def back_at_base(self):
        self.assertTrue([r for r in self.agent_calls if r.get("task") == "candidate"], "the conductor never edited")
        self.assertEqual((self.repo / "m.malloy").read_text(), "base\n", self.err)
        self.assertEqual(self.reloads[-1:], ["base\n"], "the served model is not the base")

    def after_the_candidate_opened(self, name: str, exc: BaseException):
        """`optimize.<name>` raises `exc` the first time it is called once the candidate is open."""
        real = getattr(optimize, name)

        def fn(run, *args, **kw):
            if run.st().open_candidate():
                raise exc
            return real(run, *args, **kw)
        return mock.patch.object(optimize, name, fn)

    def test_a_budget_stop_after_the_candidate_opened(self):
        """The reviewer's case: the budget runs out at the candidate's check, once the agent has edited."""
        real = optimize.Run.afford

        def afford(run, questions, runs, what):
            if run.st().open_candidate():
                raise optimize.Stop(optimize.EXIT_BUDGET, "budget_reached", f"{what} would cost too much")
            return real(run, questions, runs, what)
        with mock.patch.object(optimize.Run, "afford", afford):
            self.assertEqual(self.optimize(), optimize.EXIT_BUDGET, self.err)
        self.back_at_base()
        self.assertFalse((self.out / record.LOCK_NAME).exists())

    def test_a_refusal_the_loop_did_not_expect(self):
        with self.after_the_candidate_opened("check", refusals.Refused("the model server is not the one the run "
                                                                     "began on.", "serve it again")):
            self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        self.back_at_base()

    def test_an_agent_that_edits_and_then_fails(self):
        def agent(words):
            req = json.loads(pathlib.Path(words[words.index("--request") + 1]).read_text())
            if req.get("task") != "candidate":
                return OptimizeBase.agent(self, words)
            self.agent_calls.append(req)
            (self.repo / "m.malloy").write_text("edit\n")  # it edits, then dies before it replies
            pathlib.Path(words[words.index("--transcript") + 1]).write_text("")
            return 1
        record.run_agent = agent
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        self.assertEqual(self.state()["candidates"], {})
        self.back_at_base()

    def test_an_agent_call_that_raises(self):
        def agent(words):
            req = json.loads(pathlib.Path(words[words.index("--request") + 1]).read_text())
            if req.get("task") != "candidate":
                return OptimizeBase.agent(self, words)
            self.agent_calls.append(req)
            (self.repo / "m.malloy").write_text("edit\n")
            raise OSError("the agent's session was killed")
        record.run_agent = agent
        self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        self.back_at_base()
        self.assertEqual(json.loads((self.out / "optimize.json").read_text())["reason"], "crashed")
        self.assertFalse((self.out / record.LOCK_NAME).exists())

    def test_a_rerun_that_fails(self):
        """R decide asks for reruns, and serving or running one fails: a stop out of the middle of the decision."""
        boom = optimize.Stop(optimize.EXIT_BUDGET, "budget_reached", "the reruns would pass the budget")
        with self.after_the_candidate_opened("decide", boom):
            self.assertEqual(self.optimize(), optimize.EXIT_BUDGET, self.err)
        self.back_at_base()
        with mock.patch.object(record, "fill_reruns", side_effect=OSError("the rerun's run folder could not be written")):
            self.agent_calls.clear()
            (self.repo / "m.malloy").write_text("base\n")
            self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        self.back_at_base()

    def test_an_exception(self):
        with self.after_the_candidate_opened("decide", RuntimeError("a bug in the loop")):
            self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        self.back_at_base()
        self.assertIn("a bug in the loop", self.err)

    def test_a_keyboard_interrupt(self):
        with self.after_the_candidate_opened("check", KeyboardInterrupt()):
            with self.assertRaises(KeyboardInterrupt):
                self.optimize()
        self.back_at_base()

    def test_a_kept_edit_stays(self):
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")
        self.assertEqual((self.repo / "m.malloy").read_text(), "edit\n")

    def test_a_restore_that_fails_is_the_stop_the_run_reports(self):
        """The budget stops the run and the files cannot be put back: the run says the model is not at its base."""
        boom = optimize.Stop(optimize.EXIT_BUDGET, "budget_reached", "too much")
        with self.after_the_candidate_opened("check", boom), \
                mock.patch.object(record, "write_tree", side_effect=PermissionError("read-only")):
            self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        self.assertIn("could not be put back to its base", self.err)
        self.assertEqual(json.loads((self.out / "optimize.json").read_text())["reason"], "blocked")


class UnkeptSearchEditTest(SearchOptimizeBase):
    """P1-5 with a serve command and no model repository: the model served is the base again when an edit's
    search check stops the run."""

    def test_a_stop_at_the_search_check_serves_the_base_again(self):
        real = optimize.Run.R

        def R(run, verb, *argv):
            if (verb, *argv) == ("measure", "--search") and run.st().open_candidate():
                raise optimize.Stop(optimize.EXIT_BUDGET, "budget_reached", "planted")
            return real(run, verb, *argv)
        with mock.patch.object(optimize.Run, "R", R):
            self.assertEqual(self.optimize(), optimize.EXIT_BUDGET, self.err)
        self.assertEqual(self.fake.serving, "baseline", self.err)
        served = [w[2].split()[1] for w in self.fake.calls if w[:2] == ["sh", "-c"] and w[2].startswith("serve ")]
        self.assertEqual(served[-1], "baseline")


class PiecesTest(record_test.Base):
    """Each autonomy piece on its own: R show, the lock, publish-recording,
    the cost cap, a reworded question, a repair's three derivations, serving
    by tree, and the default agent's reply parsing."""

    def setUp(self):
        super().setUp()
        (self.set / "cases.jsonl").write_text("".join(
            json.dumps({"qid": q, "question": f"question {q}?", "split": "holdout" if q == "q9" else "dev",
                        "golden": GOLD}) + "\n" for q in QIDS))

    def test_a_temp_folder_s_random_name_is_not_read_as_a_question_s_id(self):
        """R show prints the temp folder's path, and its random name was `tmpq9an_gwe` once: the check below
        that no held-out id is printed then failed, with nothing wrong."""
        said = "rows in /var/folders/g2/T/tmpq9an_gwe/out\nq2: check 1 fail fail"
        self.assertIn("q9", said)
        self.assertNotIn("q9", record_test.no_temp_names(said))
        # An id that is printed is still seen.
        self.assertIn("q9: check 1", record_test.no_temp_names("rows in /T/tmpab12cd_9/out\nq9: check 1 fail"))

    def test_show_gives_scores_verdicts_clusters_and_what_is_next_and_no_held_out_name(self):
        self.fake.verdicts = {}
        self.fake.default = {**{q: "match" for q in QIDS}, "q2": "no_match", "q9": "no_match"}
        self.baseline()
        wf = self.state()["workflow"]
        self.R("exec", "--", "EVAL", "diagnose", "--set", str(self.set), "--run", f"q-{wf}-1a")
        self.R("show")
        rc, out = self.R("show")
        self.assertIn("check 1 (baseline, the base): VALID", out)
        self.assertIn("holdout 0 of 1", out)
        self.assertIn("q2: check 1 fail fail", out)
        self.assertNotIn("q9", record_test.no_temp_names(out))
        self.assertIn("i1 MISSING (X7) owner model: q1, q2", out)
        # The workflow's next step after the baseline check (a judge check is stored here): the search check.
        self.assertIn("waiting for: the search check of the base: R measure --search", out)
        self.R("candidate", "--targets", "q2", "--title", "t", "--edit-kind", "describe")
        rep = json.loads(self.R("show", "--json")[1])
        self.assertEqual(rep["waiting_for"], [f"{wf}_c1: its check (R measure, R measure, R check)"])
        self.assertNotIn("q9", record_test.no_temp_names(json.dumps(rep["working"])))

    def test_publish_recording_waits_for_the_end_and_builds_in_a_subprocess(self):
        self.baseline(task="measure-quality")
        self.assertIn("still open", self.refused("publish-recording", "--package", str(self.tmp / "app")))
        self.R("end")
        self.R("publish-recording", "--package", str(self.tmp / "app"), "--recording")
        [w] = [c for c in self.fake.calls if c[:2] == ["SCRIPT", "history_model.py"]]
        self.assertIn("--recording", w)
        self.assertEqual(w[w.index("--run") + 1], self.state()["workflow"])

    def test_publish_recording_builds_into_the_history_package_that_holds_the_rows(self):
        # The demo set's layout: local rows inside a copy of the truth package, outside the repository.
        copy = self.tmp / "work" / "storefront-tour-truth"
        copy.mkdir(parents=True)
        (copy / "publisher.json").write_text('{"name": "storefront-tour-truth"}')
        (self.set / "eval.toml").write_text(f'[storage]\nkind = "local"\ndir = "{copy / "rows"}"\n')
        with mock.patch.object(record, "watch_guard", lambda a: None), \
                mock.patch.object(record, "served_guards", lambda a, st, role: None), \
                mock.patch.object(record, "wait_for_index", lambda a, st: None):
            self.baseline(task="measure-quality")
        self.R("end")
        # R end names the command that works as typed: no flag, since the rows sit inside the package.
        self.assertIn("Next: R push (R flush where your host loads once a turn), then R publish-recording, then your "
                      "reply.", self.err)
        self.R("publish-recording")
        [w] = [c for c in self.fake.calls if c[:2] == ["SCRIPT", "history_model.py"]]
        # history_model.py chooses the record file from the set's [storage] kind.
        self.assertEqual((w[w.index("--package") + 1], w[w.index("--set") + 1]),
                         (str(copy.resolve()), str(self.set)))
        self.assertNotIn("--local", w)
        # With no rows folder inside a package, it says which package to name.
        (self.set / "eval.toml").write_text(f'[storage]\nkind = "local"\ndir = "{self.tmp / "rows"}"\n')
        said = self.refused("publish-recording")
        self.assertIn("set.json's truthPackage", said)
        self.assertNotIn("[recording]", said)

    def test_a_second_conductor_is_refused_by_name_until_the_lock_is_cleared(self):
        os.environ["R_HOLDER"] = "first"
        try:
            self.R("begin", "--task", "improve-quality", "--target", TARGET)
            os.environ["R_HOLDER"] = "second"
            msg = self.refused("measure")
            self.assertIn("another conductor holds this run's lock: first", msg)
            self.assertIn("R unlock --force", msg)
            self.assertIn("first", self.refused("begin", "--task", "improve-quality", "--target", TARGET, "--new"))
            self.R("show")  # reading is allowed
            self.R("unlock")
            self.assertTrue((self.out / record.LOCK_NAME).exists())  # not this conductor's
            self.R("unlock", "--force")
            self.assertEqual(self.R("measure")[0], 0)
            self.assertEqual(json.loads((self.out / record.LOCK_NAME).read_text())["holder"], "second")
            self.R("measure"), self.R("check"), self.R("end")
            self.assertFalse((self.out / record.LOCK_NAME).exists())
        finally:
            os.environ.pop("R_HOLDER", None)

    def test_a_repair_agent_writes_under_the_conductors_holder_name(self):
        # The repair agent is started by the conductor and writes for it. Under
        # its own name R refuses, and the refusal says how to run it.
        os.environ["R_HOLDER"] = "conductor"
        try:
            self.R("begin", "--task", "improve-quality", "--target", TARGET)
            os.environ["R_HOLDER"] = "repair agent"
            msg = self.refused("repair", "--qid", "q1", "--clear", "--reason", "the doubt was the model's")
            self.assertIn("R_HOLDER=conductor R repair", msg)
            os.environ["R_HOLDER"] = "conductor"
            self.assertNotIn("another conductor", self.refused("repair", "--qid", "q1", "--clear",
                                                               "--reason", "the doubt was the model's"))
        finally:
            os.environ.pop("R_HOLDER", None)

    def test_a_repair_agent_in_the_conductors_session_runs_r_repair_as_it_is(self):
        # Paid run 5: the repair agent ran R repair with no R_HOLDER, in the conductor's session, and the lock
        # let it: the lock names the session (repair-agent.md, step 4).
        old = os.environ.get("CLAUDE_CODE_SESSION_ID")
        os.environ.pop("R_HOLDER", None)
        os.environ["CLAUDE_CODE_SESSION_ID"] = "s-paid-5"
        try:
            self.R("begin", "--task", "improve-quality", "--target", TARGET)
            self.assertNotIn("another conductor", self.refused("repair", "--qid", "q1", "--clear",
                                                               "--reason", "the doubt was the model's"))
        finally:
            os.environ.pop("CLAUDE_CODE_SESSION_ID", None)
            if old is not None:
                os.environ["CLAUDE_CODE_SESSION_ID"] = old

    def test_a_lock_another_conductor_creates_after_the_check_still_refuses(self):
        # Both begins found no lock (three reads: held before, held by another, this
        # place); the other one wrote its lock first.
        self.out.mkdir(parents=True)
        (self.out / record.LOCK_NAME).write_text(json.dumps({"holder": "other", "at": record_io.now()}))
        old, seen = record.read_lock, []
        record.read_lock = lambda place, name=record.LOCK_NAME: seen.append(place) or (
            old(place, name) if len(seen) > 3 else None)
        os.environ["R_HOLDER"] = "me"
        try:
            self.assertIn("another conductor holds this run's lock: other",
                          self.refused("begin", "--task", "improve-quality", "--target", TARGET))
        finally:
            record.read_lock = old
            os.environ.pop("R_HOLDER", None)
        self.assertEqual(json.loads((self.out / record.LOCK_NAME).read_text())["holder"], "other")

    def test_the_cap_is_the_sets_size_times_the_measured_cost_with_a_margin(self):
        self.fake.attempt = {"cost_usd": 0.4}
        self.baseline()
        runs = [c for c in self.fake.calls if c[:2] == ["EVAL", "run"]]
        # No run measured yet: the default cost of an answer; then the measured one.
        self.assertEqual(runs[0][runs[0].index("--max-cost-usd") + 1], f"{10 * 0.25 * 1.5:g}")
        self.assertEqual(runs[1][runs[1].index("--max-cost-usd") + 1], f"{10 * 0.4 * 1.5:g}")
        st = self.state()
        st["budget_usd"] = 3
        (self.out / "state.json").write_text(json.dumps(st))
        self.R("candidate", "--targets", "q1", "--title", "t", "--edit-kind", "describe")
        self.assertIn("budget_reached", self.refused("measure"))

    def test_a_reworded_question_is_answered_again_alone_and_a_key_only_judged_again(self):
        self.baseline()
        wf = self.state()["workflow"]
        n = len(self.fake.calls)
        self.R("repair", "--qid", "q3", "--question", "how many in the whole of 2024?",
               "--reason", "The question named a period the data does not hold; reworded to the one it does.",
               "--needs-unchanged")
        fresh = [c for c in self.fake.calls[n:] if c[:2] == ["EVAL", "run"]]
        self.assertEqual(sorted(c[c.index("--label") + 1] for c in fresh), [f"q-{wf}-1a-rq1a", f"q-{wf}-1b-rq1a"])
        self.assertTrue(all(c[c.index("--only") + 1] == "q3" and "--rejudge" not in c for c in fresh))
        evs = [json.loads(x) for x in (self.work / "runs" / f"q-{wf}-1a-rq1" / "events.jsonl").read_text().splitlines()]
        self.assertEqual(sorted({e["qid"] for e in evs}), QIDS)  # every other answer kept
        self.assertEqual(self.state()["rejudged"][f"q-{wf}-1a"], f"q-{wf}-1a-rq1")

    def test_an_automatic_repair_needs_three_derivations_that_agree(self):
        self.baseline()
        rows = [{"n": 2}]
        calls = []

        def agent(words):
            calls.append(words)
            pathlib.Path(words[words.index("--response") + 1]).write_text(json.dumps(
                {"outcome": "repaired", "golden": {**GOLD, "value": {"n": 2}},
                 "record": {"truthRows": rows, "independent": {"rows": rows}, "direct": {"rows": [{"n": 3}]}},
                 "reason": "The golden counted subspecies apart; the full species total is the answer."}))
            return 0
        old = record.run_agent
        record.run_agent = agent
        os.environ["R_AGENT"] = "fake"
        try:
            a = record.parser().parse_args(["show", "--out", str(self.out), "--set", str(self.set),
                                            "--workdir", str(self.work)])
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(record.auto_repair(a, record.State.load(self.out), "q5", "doubted"), "held")
            self.assertIn("did not all agree", (self.set / "cases.jsonl").read_text())
            self.assertEqual(len(calls), 1)
            # Its cost names the repair agent, which R decide starts too: no command that may not have run.
            self.assertEqual(record.spend_by_step(a, record.State.load(self.out))[-1][0],
                             "the repair agent for doubted goldens")
            self.assertTrue(any(w.endswith(".jsonl") and "repair-" in w for w in calls[0]))
        finally:
            record.run_agent = old
            os.environ.pop("R_AGENT", None)

    def test_an_automatic_repair_counts_against_the_runs_repair_limit(self):
        # It used to pass --why on its own, so the per-run limit never stopped it.
        from boxes.golden_rules import MAX_REPAIRS_PER_RUN
        self.baseline()
        calls = []
        old = record.run_agent
        record.run_agent = lambda words: calls.append(words) or 0
        os.environ["R_AGENT"] = "fake"
        try:
            st = record.State.load(self.out)
            st.update(repaired=[f"x{i}" for i in range(MAX_REPAIRS_PER_RUN)], repair_n=MAX_REPAIRS_PER_RUN)
            st.save()
            a = record.parser().parse_args(["show", "--out", str(self.out), "--set", str(self.set),
                                            "--workdir", str(self.work)])
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(record.auto_repair(a, record.State.load(self.out), "q5", "doubted"), "held")
            self.assertEqual(calls, [])   # no agent started
            self.assertIn("its limit, so a person decides this one", (self.set / "cases.jsonl").read_text())
        finally:
            record.run_agent = old
            os.environ.pop("R_AGENT", None)

    def test_r_serves_each_model_from_the_trees_it_recorded(self):
        import subprocess
        repo = self.tmp / "repo"
        repo.mkdir()
        g = lambda *x: subprocess.run(["git", "-C", str(repo), *x], capture_output=True, check=True)  # noqa: E731
        g("init", "-q")
        g("config", "user.email", "t@example.com")
        g("config", "user.name", "t")
        (repo / "m.malloy").write_text("base\n")
        (repo / "caf\u00e9.malloy").write_text("base\n")  # a name git quotes unless asked not to
        g("add", "-A")
        g("commit", "-qm", "base")
        # Port 9, which nothing answers: the default port (4811) may be a person's own server. A server that
        # does not answer cannot confirm what it serves, so serving fails there; this test is of the files, and
        # the server is taken as having read them.
        (self.set / "eval.toml").write_text(f'[model]\nrepo = "{repo}"\nport = 9\nmcp_port = 9\n')
        a = record.parser().parse_args(["show", "--out", str(self.out), "--set", str(self.set),
                                        "--workdir", str(self.work)])
        base = record.snapshot_tree(a)
        (repo / "m.malloy").write_text("edit\n")
        (repo / "caf\u00e9.malloy").write_text("edit\n")
        (repo / "new.malloy").write_text("added\n")
        c = {"id": "w_c1", "base_tree": base}
        st = record.State.load(self.out)
        with contextlib.redirect_stderr(io.StringIO()), mock.patch.object(record, "reload_target", lambda *_: None):
            self.assertTrue(record.serve_model(a, st, c, "candidate"))  # records the edit's tree
            self.assertTrue(record.serve_model(a, st, c, "baseline"))
            self.assertEqual(((repo / "m.malloy").read_text(), (repo / "new.malloy").exists()), ("base\n", False))
            self.assertEqual((repo / "caf\u00e9.malloy").read_text(), "base\n")
            self.assertTrue(record.serve_model(a, st, c, "candidate"))
        self.assertEqual((repo / "new.malloy").read_text(), "added\n")

    def test_r_serves_each_model_when_the_model_is_a_folder_inside_the_repository(self):
        import subprocess
        repo = self.tmp / "repo"
        model = repo / "pkg"
        model.mkdir(parents=True)
        g = lambda *x: subprocess.run(["git", "-C", str(repo), *x], capture_output=True, check=True)  # noqa: E731
        g("init", "-q")
        g("config", "user.email", "t@example.com")
        g("config", "user.name", "t")
        (model / "m.malloy").write_text("base\n")
        g("add", "-A")
        g("commit", "-qm", "base")
        # Port 9, which nothing answers: the default port (4811) may be a person's own server. A server that
        # does not answer cannot confirm what it serves, so serving fails there; this test is of the files, and
        # the server is taken as having read them.
        (self.set / "eval.toml").write_text(f'[model]\nrepo = "{model}"\nport = 9\nmcp_port = 9\n')
        a = record.parser().parse_args(["show", "--out", str(self.out), "--set", str(self.set),
                                        "--workdir", str(self.work)])
        base = record.snapshot_tree(a)
        (model / "m.malloy").write_text("edit\n")
        c = {"id": "w_c1", "base_tree": base}
        st = record.State.load(self.out)
        with contextlib.redirect_stderr(io.StringIO()), mock.patch.object(record, "reload_target", lambda *_: None):
            self.assertTrue(record.serve_model(a, st, c, "candidate"))
            self.assertTrue(record.serve_model(a, st, c, "baseline"))
        # The base is written over the model's own file, not into a copy of the folder inside it.
        self.assertEqual((model / "m.malloy").read_text(), "base\n")
        self.assertFalse((model / "pkg").exists())

    def test_an_agent_that_writes_no_response_is_not_given_an_old_one(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        (self.out / record.AGENT_DIR).mkdir(parents=True)
        # An earlier workflow in this out folder left a response at the same name.
        (self.out / record.AGENT_DIR / "conductor-001-c1.response.json").write_text(
            json.dumps({"action": "edit", "targets": ["q1"], "title": "OLD", "kind": "describe"}))
        old = record.run_agent
        record.run_agent = lambda words: 1  # exits without writing a response
        os.environ["R_AGENT"] = "fake"
        try:
            a = record.parser().parse_args(["show", "--out", str(self.out), "--set", str(self.set),
                                            "--workdir", str(self.work)])
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(record.agent_call(a, record.State.load(self.out), "conductor", {}, "c1"), {})
        finally:
            record.run_agent = old
            os.environ.pop("R_AGENT", None)

    def test_the_default_agent_starts_each_role_through_spawn_agent(self):
        # Before: a bare `claude -p`, which inherited whatever skills, MCP
        # servers and model the folder and the CLI held.
        import agent_harness
        repo = self.work / "repo"
        repo.mkdir(parents=True, exist_ok=True)
        (self.set / "eval.toml").write_text('[model]\nmcp_url = "http://model:4040/mcp"\n')
        seen = []

        def spawn(prompt, **kw):
            seen.append((prompt, kw))
            kw["save_transcript"].write_text("{}\n")
            return agent_harness.AgentResult(text='done {"action": "stop", "why": "w"}',
                                             json={"action": "stop", "why": "w"}, cost_usd=0.5)
        cases = (("conductor", {"task": "candidate", "repo": str(repo)}),
                 ("conductor", {"task": "explain", "candidate": "c1", "message": "m"}),
                 ("repair", {"qid": "q1", "why": "doubted"}))
        with mock.patch.object(agent_harness, "spawn_agent", spawn), \
                mock.patch.dict(os.environ, {"OPTIMIZE_CLAUDE_FLAGS": "--model sonnet"}):
            for n, (role, req) in enumerate(cases):
                d = self.work / f"agent{n}"
                d.mkdir()
                (d / "req.json").write_text(json.dumps({"set": str(self.set), "workdir": str(self.work), **req}))
                rc = optimize.agent_main(["--role", role, "--request", str(d / "req.json"),
                                          "--response", str(d / "resp.json"), "--transcript", str(d / "t.jsonl")])
                self.assertEqual(rc, 0)
                self.assertEqual(json.loads((d / "resp.json").read_text()),
                                 {"action": "stop", "why": "w", "cost_usd": 0.5, "cost_estimated_usd": 0.0})
        (edit, ek), (explain, xk), (repair, rk) = seen
        for kw, role in ((ek, "conductor-edit"), (xk, "conductor-explain"), (rk, "repair")):
            self.assertEqual((list(kw["skills"]), kw["files"], kw["model"]), ([], agent_harness.role_files(role), "sonnet"))
        self.assertIn(f"{agent_harness.SKILLS_DIR}/eval-loop/workflows/improve-quality.md", edit)
        self.assertEqual((ek["cwd"], ek["mcp_url"]), (repo, "http://model:4040/mcp"))
        self.assertIn("Edit", ek["tools"])
        self.assertIn("Bash", ek["blocked"])
        self.assertEqual((xk["mcp_url"], list(xk["tools"])), (None, []))
        self.assertIsNone(rk["mcp_url"])
        self.assertTrue(rk["subagents"])
        self.assertIn(f"Bash(python3 {optimize.HERE / 'truth_query.py'}:*)", rk["tools"])
        self.assertIn(f"python3 {optimize.HERE / 'truth_query.py'}", repair)
        self.assertEqual(set(rk["add_dirs"]), {self.set, self.work})

    def test_the_definition_agent_reads_a_copy_and_changes_nothing(self):
        import agent_harness
        import read_model
        (self.set / "eval.toml").write_text('[model]\nmcp_url = "http://model:4040/mcp"\n')
        req = {"task": "define", "set": str(self.set), "workdir": str(self.work), "out": "/o", "files": "/copy",
               "terms": [{"term": "active user", "questions": [], "queries": []}]}
        with mock.patch.object(agent_harness, "mcp_tool_names", lambda url: ()):
            kw = optimize.agent_spec("conductor-define", req)
        self.assertEqual((str(kw["cwd"]), kw["builtins"], kw["mcp_url"]),
                         ("/copy", ("Read", "Grep", "Glob"), "http://model:4040/mcp"))
        # Read needs a permission it does not have outside that folder; nothing here can change a thing.
        self.assertNotIn("Read", kw["tools"])
        for tool in ("Edit", "Write", "Bash", "mcp__publisher__reload_package"):
            self.assertIn(tool, kw["blocked"])
        text = optimize.prompt("conductor", req)
        self.assertIn('eval-improve/SKILL.md, "Propose a definition for a person"', text)
        self.assertIn("### Propose a definition for a person",
                      (optimize.HERE.parent.parent / "eval-improve" / "SKILL.md").read_text())
        for folder in (str(self.set), str(self.work)):
            self.assertNotIn(folder, text)

    def test_flags_other_than_the_model_are_named_and_not_used(self):
        self.assertEqual(optimize.agent_model("--model sonnet --permission-mode acceptEdits"),
                         ("sonnet", ["--permission-mode", "acceptEdits"]))
        self.assertEqual(optimize.agent_model(""), (optimize.AGENT_MODEL, []))

    def test_the_conductor_prompt_names_its_rules(self):
        text = optimize.prompt("conductor", {"task": "candidate", "show": {"working": {}}})
        self.assertIn("R show", text)

    def test_each_conductor_prompt_points_at_its_rules_and_states_none(self):
        skill = str(optimize.SKILL)
        edit = optimize.prompt("conductor", {"task": "candidate"})
        self.assertIn(f"Do steps 2.1 and 2.3 of {skill}/workflows/improve-quality.md", edit)
        self.assertIn("Reply with this JSON object, last, and not eval-improve's report", edit)
        for rule in ("Check every claim", "Never write an answer", "owned by"):
            self.assertNotIn(rule, edit)
        explain = optimize.prompt("conductor", {"task": "explain", "candidate": "c1", "message": "m"})
        self.assertIn(f'Decide as {skill}/reference/keep-rule.md, section "When it asks for your judgement"',
                      explain)
        self.assertNotIn("reshuffles", explain)
        for text in (edit, explain):
            self.assertIn(f'{skill}/workflows/concepts.md, "Who reads which golden"', text)
            self.assertIn("the golden audit voids the run if you open one", text)

    def test_the_repair_prompt_points_at_its_rules_and_states_none(self):
        text = optimize.prompt("repair", {"qid": "q1", "why": "x", "set": "s"})
        self.assertIn("R started you. Do not run R repair yourself.", text)
        self.assertNotIn("three derivations", text)
        self.assertNotIn("changed key", text)

    def test_the_repair_reply_names_the_needs(self):
        """R decide passes the reply's `needs` on to R repair; an example
        that left it out let a changed key keep its old needs."""
        text = optimize.prompt("repair", {"qid": "q1", "why": "x", "set": "s"})
        reply = text.split("Reply with one JSON object, last: ")[1].split(", or {")[0]
        self.assertIn('"needs": ', reply)
        self.assertIn("none", reply)


if __name__ == "__main__":
    unittest.main()
