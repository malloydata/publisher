"""One set of evidence through every entry point. No model call, no server.

A decision is reached four ways: `box.py` (the boxes, one at a time), `R`
(`R decide`, `R measure --confirm`, `R measure --search`), `eval.py optimize`
(optimize.py, which drives R) and the scheduled routine (improve_mode.py).
boxes/homes_test.py checks that they share the rules by name. This file checks
what they do: the same evidence, sent through each, gives the same decision,
the same reason code and the same stored decision row.

HOW "THE SAME EVIDENCE" IS HELD. An entry point gathers its own runs (R
measures a check of two runs and its reruns; the routine pools the night's
run and its reruns; box.py is handed scorecards). So each case is one pattern
of answers, or one set of replay rows, and:

  1. every entry point that can express the case is driven with that pattern,
     and each must reach the same result and the same reason code;
  2. box.py is then run over the very run folders an entry point gathered,
     and the decision row it stores must be the row that entry point stored,
     apart from the ids, the time, the round and what only a workflow adds
     (WORKFLOW_ONLY).

An entry point that cannot express a case is named in the case's `cannot`,
with why, and the test fails when that list and what was run do not cover
all four.
"""
from __future__ import annotations

import argparse
import contextlib
import dataclasses
import datetime
import io
import json
import os
import pathlib
import shutil
import sys
import unittest

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import record_test  # noqa: E402  (sets the test environment: lock in out, no session transcript)
from record_test import QIDS, TARGET, Base  # noqa: E402
import box  # noqa: E402
import improve_mode as im  # noqa: E402
import improve_mode_test  # noqa: E402
import optimize  # noqa: E402
import record  # noqa: E402
from boxes import answer_fixtures, decide, decide_rules, measure_replay, pin, pin_replay, values  # noqa: E402
from boxes.store import Store  # noqa: E402

ENTRY_POINTS = ("box.py", "R", "eval.py optimize", "scheduled routine")

# What a decision row holds that is not the decision: its ids, when and in which round it was made, who
# stored it, and what only a workflow adds beside it (the round of reruns it asks for, the search loop's
# standing, a flip's title and an unstable question's finding inside questions_json).
WORKFLOW_ONLY = ("decision_id", "comparison_id", "candidate_id", "workflow_run_id", "target", "at", "round", "key",
                 "rerun_plan_json", "loop_base_found", "loop_base_items", "loop_lost", "bar_reached")


def same_row(row: dict) -> dict:
    """A stored decision row as two entry points must agree on it: every column but WORKFLOW_ONLY, each
    as text, with the JSON columns parsed so key order and spacing do not count."""
    out = {}
    for k, v in row.items():
        if k in WORKFLOW_ONLY:
            continue
        v = "" if v is None else v
        if k.endswith("_json") and v not in ("", None):
            v = json.loads(v) if isinstance(v, str) else v
        elif isinstance(v, bool):
            v = "true" if v else "false"
        elif isinstance(v, float) and v == int(v):
            v = str(int(v)) if k in ("round", "gained", "lost", "net", "rule_version", "base_failed", "base_attempts",
                                     "candidate_failed", "candidate_attempts") else str(v)
        else:
            v = str(v)
        out[k] = v
    # A candidate's id is in the Decision's aims and conditions only as words; the rule holds none.
    return out


def said(row: dict) -> tuple[str, str]:
    return str(row["result"]), str(row["reason"])


def box_cli(rec: pathlib.Path, *args: str) -> tuple[str, str]:
    """One box.py command on record `rec`: (the id it printed, everything it printed)."""
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        code = box.main([args[0], "--record", str(rec), *args[1:]])
    if code != 0:
        raise AssertionError(f"box.py {args[0]} exited {code}: {out.getvalue()}")
    return out.getvalue().split(" ", 2)[1].rstrip(":"), out.getvalue()


# --------------------------------------------------------------------------- quality: the answer run
class Quality:
    """One pattern of answers: what the model before the edit answers, what the edit answers, the questions
    held out, and what the edit aimed at. `rule` is `keep` (a candidate's answer check) or `confirm` (the
    confirm check of the kept edits)."""

    def __init__(self, name: str, base: dict[str, str], edit: dict[str, str], targets: list[str],
                 want: tuple[str, str], holdout: tuple[str, ...] = (), rule: str = "keep",
                 cannot: dict[str, str] | None = None, unpicked: tuple[str, ...] = ()):
        self.name, self.targets, self.want, self.holdout, self.rule = name, targets, want, holdout, rule
        # The questions whose fields the server's picking step did not answer for, in the first run of the
        # edit. With any, the server of every run is one set to pick.
        self.unpicked = unpicked
        self.base = {**{q: "match" for q in QIDS}, **base}
        self.edit = {**{q: "match" for q in QIDS}, **edit}
        self.cannot = cannot or {}


ONE_UNSURE = "needs_human"  # the judges were not sure: neither a pass nor a fail

QUALITY = [
    Quality("a plain keep", {"q1": "no_match", "q2": "no_match"}, {}, ["q1", "q2"], ("kept", "keep_rule_held")),
    Quality("a plain drop", {"q1": "no_match", "q2": "no_match"}, {"q1": "no_match", "q2": "no_match"},
            ["q1", "q2"], ("dropped", "score_rises")),
    # The reviewer's P2-a: a question that passes on one try and leaves the judges unsure on the other has
    # one pass rate, 1 of 1, in every reader. So q3 is no loss and the edit is kept on every path.
    Quality("one pass and one unsure", {"q1": "no_match", "q2": "no_match"}, {"q3": ONE_UNSURE}, ["q1", "q2"],
            ("kept", "keep_rule_held")),
    # The paid proof run (review 2, item 8): the server's picking step did not answer for one try of the edit's
    # first run, so that answer's fields were top hits, and it was wrong. Read as it stands, q3 passed every
    # try before and fails twice with the edit: a loss, and the edit is dropped. That try was measured another
    # way than its pair, so q3 is set aside and the rest decides: the edit is kept, on every path.
    Quality("a try served unpicked", {"q1": "no_match", "q2": "no_match"}, {"q3": "no_match"}, ["q1", "q2"],
            ("kept", "keep_rule_held"), unpicked=("q3",)),
]


class QualityEntryPoints(Base):
    """The answer run's decisions: `R decide`, `eval.py optimize`, the routine and `box.py decide`."""

    maxDiff = None

    def setUp(self):
        super().setUp()
        # R runs the reruns the keep rule asks for itself when it can serve each model: the fake takes the
        # serve command, so R and optimize.py both gather the same runs.
        self._serve = os.environ.get("R_SERVE")
        os.environ["R_SERVE"] = "serve {side} {candidate}"
        self.fake.real_accept = True

    def tearDown(self):
        if self._serve is None:
            os.environ.pop("R_SERVE", None)
        else:
            os.environ["R_SERVE"] = self._serve
        super().tearDown()

    # ----- the evidence
    def write_cases(self, set_dir: pathlib.Path, case: Quality) -> None:
        golden = {"kind": "rubric", "rubric": "anything", "status": "verified"}
        (set_dir / "cases.jsonl").write_text("".join(json.dumps(
            {"qid": q, "question": f"question {q}?", "split": "holdout" if q in case.holdout else "dev",
             "golden": golden}) + "\n" for q in QIDS))

    def answers(self, case: Quality, label: str, edit: bool) -> None:
        """What the run `label` answers: the base's pattern, or the edit's. One try of an unsure question
        passes and the next leaves the judges unsure."""
        pattern = dict(case.edit if edit else case.base)
        for q, v in list(pattern.items()):
            if v == ONE_UNSURE:
                self._unsure = getattr(self, "_unsure", 0) + 1
                pattern[q] = "match" if self._unsure % 2 else "needs_human"
        self.fake.verdicts[label] = pattern
        self.fake.run_meta[label] = {"modelSha": "edit" if edit else "base", "modelGitSha": "edit" if edit else "base"}
        if case.unpicked:
            self.fake.picker = "vertex/a-model"
            if edit and not getattr(self, "_unpicked_in", None):
                self._unpicked_in = label
                self.fake.unpicked[label] = set(case.unpicked)

    def plant(self, case: Quality, wf: str) -> None:
        for lab in ("1a", "1b", *(f"c1r{r}b{i}" for r in (1, 2) for i in (1, 2, 3))):
            self.answers(case, f"q-{wf}-{lab}", edit=False)
        for lab in ("2a", "2b", *(f"c1r{r}c{i}" for r in (1, 2) for i in (1, 2, 3))):
            self.answers(case, f"q-{wf}-{lab}", edit=True)

    # ----- R, and optimize.py over R
    def through_r(self, case: Quality, by: str) -> tuple[dict, dict]:
        """The case through R (`by` "R"), or through optimize.py's own decide step (`by` "eval.py optimize"):
        the decision row it stored, and the accept call that names the runs it decided on."""
        self.write_cases(self.set, case)
        self._unpicked_in = None
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.plant(case, wf)
        self.R("measure"), self.R("measure"), self.R("check")
        cid = f"{wf}_c1"
        run = optimize.Run(argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work, env_file=None,
                                              budget_usd=1000.0))
        if True:
            self.R("candidate", "--targets", ",".join(case.targets), "--title", "t")
            self.R("measure"), self.R("measure"), self.R("check")
            if by == "R":
                self.R("decide")
            else:
                with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
                    optimize.decide(run, cid)
            rows = [r for r in self.rows("opt_decision__") if r["rule"] == decide.ANSWER_RULE_NAME]
        row = max(rows, key=lambda r: int(r["round"]))
        acc = [c for c in self.fake.calls if c[:2] == ["EVAL", "accept"]][-1]
        return row, {"base": [acc[i + 1] for i, w in enumerate(acc) if w == "--baseline"],
                     "cand": [acc[i + 1] for i, w in enumerate(acc) if w == "--run"],
                     "final": "--final" in acc, "set": self.set,
                     "targets": acc[acc.index("--targets") + 1].split(",") if "--targets" in acc else []}

    # ----- box.py over the run folders an entry point gathered
    def through_box(self, case: Quality, ev: dict, name: str) -> dict:
        rec = self.tmp / f"box-{name}"
        st = Store(rec, "p")
        w = pin.workload(ev["set"])
        st.write_workload(w)

        def scored(run: str) -> str:
            s = pin.subject_of_run(json.loads((pathlib.Path(run) / "run.json").read_text()))
            if not st.rows("subject", subject_id=s.id):
                st.write_subject(s)
            mid, _ = box_cli(rec, "measure", "--instrument", "answer", "--workload", w.id, "--subject", s.id,
                             "--run", str(run))
            return box_cli(rec, "score", "--set", str(ev["set"]), "--measurement", mid)[0], s.id
        bases, cands = [scored(r) for r in ev["base"]], [scored(r) for r in ev["cand"]]
        comp, _ = box_cli(rec, "compare", *[x for sc, _ in bases for x in ("--base", sc)],
                          *[x for sc, _ in cands for x in ("--candidate", sc)])
        diff = self.tmp / f"edit-{name}.diff"
        diff.write_text("+ a change\n")
        cand, _ = box_cli(rec, "candidate", "--subject", bases[0][1], "--diff", str(diff), "--edit-kind", "describe",
                          *[x for q in ev["targets"] for x in ("--aim", q)])
        did, _ = box_cli(rec, "decide", "--comparison", comp, "--candidate", cand,
                         *(["--final"] if ev["final"] and case.rule != "confirm" else []),
                         *(["--confirm"] if case.rule == "confirm" else []))
        return st.rows("decision", decision_id=did)[0]

    # ----- the scheduled routine
    def through_routine(self, case: Quality) -> tuple[dict, dict]:
        """The case through improve_mode.one_edit: the routine's own runs (the night's run, two runs of the
        edit, and the reruns the keep rule asks for), the real keep rule, and its record."""
        mode = improve_mode_test.Mode("test_nothing_to_fix_says_so")
        mode.setUp()
        self.addCleanup(mode.tearDown)
        set_dir = mode.cfg.set_dir
        self._unpicked_in = None
        self.write_cases(set_dir, case)
        improve_mode_test.sh(mode.repo, "add", ".")
        improve_mode_test.sh(mode.repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "the set")
        mode.issue([{"id": "night:c1", "qids": case.targets, "owner": "model"}])
        work, fake = mode.root / "w", self.fake
        fake_calls = len(fake.calls)

        def run(*args):
            def flag(f):
                return args[args.index(f) + 1] if f in args else None
            label = flag("--label")
            self.answers(case, label, edit=flag("--experiment") == "night-c1")
            fake.work = work
            fake(["EVAL", "run", "--set", str(set_dir), "--label", label, "--out", str(work / "runs" / label),
                  *(["--only", flag("--only")] if flag("--only") else [])], None)
            return 0

        def accept_step(*args):
            import accept
            import config
            from unittest import mock
            err = io.StringIO()
            try:
                with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err), \
                        mock.patch.object(config.Config, "workdir", lambda _: work):
                    return accept.main(list(args[1:]))  # args[0] is eval.py's verb
            except SystemExit as exc:
                raise AssertionError(f"accept.py could not start ({exc.code}): {err.getvalue()}") from exc
        steps = mode.steps()
        # The night's run: every question, on the model before the edit.
        self.answers(case, "night", edit=False)
        fake.work = work
        fake(["EVAL", "run", "--set", str(set_dir), "--label", "night", "--out", str(work / "runs" / "night")], None)
        fake.work = self.work
        R = improve_mode_test.FakeRoutine(mode.cfg, "night", {"improve": steps["improve"], "run": run,
                                                              "accept": accept_step})
        from unittest import mock
        import config
        with mock.patch.object(config.Config, "workdir", lambda _: work):
            got = im.improve_quality(R)
        fake.work = self.work
        del fake.calls[fake_calls:]
        self.assertTrue(got.get("edits"), got)
        edit = got["edits"][0]
        self.assertTrue(edit.get("decisions"), edit)
        st = Store(work / "routines" / "night.record", "p")
        (row,) = st.rows("decision", decision_id=edit["decisions"][-1])
        acc = [a for n, a in R.ran if n.split()[0] == "accept"][-1]
        return row, {"base": [str(work / "runs" / acc[i + 1]) for i, w in enumerate(acc) if w == "--baseline"],
                     "cand": [str(work / "runs" / acc[i + 1]) for i, w in enumerate(acc) if w == "--run"],
                     "final": "--final" in acc, "set": set_dir, "targets": case.targets, "outcome": edit["outcome"]}

    # ----- the cases
    def check(self, case: Quality) -> None:
        ran: dict[str, tuple[str, str]] = {}
        row_r, ev_r = self.through_r(case, "R")
        ran["R"] = said(row_r)
        row_box = self.through_box(case, ev_r, "r")
        ran["box.py"] = said(row_box)
        # box.py over the runs R gathered stores the row R stored.
        self.assertEqual(same_row(row_box), same_row({k: v for k, v in row_r.items()}), f"{case.name}: box.py and R")
        # optimize.py, on a fresh run of the same pattern.
        self.tearDown(), self.setUp()
        row_o, ev_o = self.through_r(case, "eval.py optimize")
        ran["eval.py optimize"] = said(row_o)
        self.assertEqual(same_row(row_o), same_row(row_r), f"{case.name}: eval.py optimize and R")
        if "scheduled routine" not in case.cannot:
            row_t, ev_t = self.through_routine(case)
            ran["scheduled routine"] = said(row_t)
            self.assertEqual(ev_t["outcome"], row_t["result"], f"{case.name}: the routine acts on its Decision")
            # The routine pools the night's one run where R pools a check of two, so its tallies are its
            # own: box.py over the routine's own runs stores the row the routine stored.
            self.assertEqual(same_row(self.through_box(case, ev_t, "routine")), same_row(row_t),
                             f"{case.name}: box.py and the routine")
        self.assertEqual(sorted({*ran, *case.cannot}), sorted(ENTRY_POINTS), f"{case.name}: every entry point")
        self.assertEqual(set(ran.values()), {case.want}, f"{case.name}: {ran}")

    def test_a_plain_keep(self):
        self.check(QUALITY[0])

    def test_a_plain_drop(self):
        self.check(QUALITY[1])

    def test_a_try_served_unpicked_sets_its_question_aside_on_every_path(self):
        case = QUALITY[3]
        self.check(case)
        # Unmarked, the same answers are a loss: the mark is what sets q3 aside.
        self.tearDown(), self.setUp()
        plain = Quality("the same answers, every try picked", {"q1": "no_match", "q2": "no_match"}, {"q3": "no_match"},
                        ["q1", "q2"], ("", ""))
        with self.assertRaises(SystemExit) as e:
            self.through_r(plain, "R")
        self.assertIn("lost q3; it lost a question that passed every try before: q3", str(e.exception))

    def test_one_pass_and_one_unsure_is_one_pass_rate_for_every_reader(self):
        self.check(QUALITY[2])
        # The pass rate itself, in each reader of the same tries: Score's totals, Compare's pooled totals,
        # and the keep rule's statistic. One pass and one unsure is 1 of 1.
        from boxes import compare_rules, score_rules
        self.assertEqual(score_rules.rate(1, 0), 1.0)
        self.assertEqual(compare_rules.share((1, 0, 2)), 1.0)



class ConfirmEntryPoints(record_test.SelectionBase):
    """The reviewer's P1-1, through every entry point that has a confirm check. The working questions go
    0 of 2 to 2 of 2, and a held-out question that passed both tries before fails both with the edits. A
    stable pass needs three tries before, so nothing says yet that it broke: the confirm check is undecided
    until the tries that would settle it are run. It was read as kept."""

    maxDiff = None
    WANT = ("undecided", "held_out_short")
    CANNOT = {"scheduled routine": "it has no confirm check: each edit is decided by its own answer check and "
                                   "left on a branch"}

    def measured(self, with_edits: dict | None = None) -> str:
        """An edit kept on a focus check, then the confirm check of every question measured: the three
        aimed-at questions pass with the edits, and held-out s25 fails both tries (or `with_edits`, what
        the confirm check's runs answer besides a pass)."""
        wf = self.kept_on_focus()
        for lab in ("3a-k", "3b-k"):  # R's names for the two runs of the confirm check (check 3)
            self.fake.verdicts[f"q-{wf}-{lab}"] = {**self.fake.default, **({"s25": "no_match"} if with_edits is None
                                                                             else with_edits)}
            self.fake.run_meta[f"q-{wf}-{lab}"] = {"modelSha": "edit", "modelGitSha": "edit"}
        self.R("measure"), self.R("measure"), self.R("check")
        self.assertEqual(self.state()["confirm"]["verdict"], "VALID")
        self.fake.real_accept = True  # the confirm check is decided by the real keep rule over these runs
        return wf

    def decided(self, wf: str) -> tuple[dict, dict]:
        (row,) = [r for r in self.rows("opt_decision__") if r["rule"] == decide.CONFIRM_RULE_NAME]
        acc = [c for c in self.fake.calls if c[:2] == ["EVAL", "accept"]][-1]
        self.assertEqual(row["candidate_id"], f"{wf}_c1")
        return row, {"base": [acc[i + 1] for i, w in enumerate(acc) if w == "--baseline"],
                     "cand": [acc[i + 1] for i, w in enumerate(acc) if w == "--run"], "final": True,
                     "set": self.set, "targets": acc[acc.index("--targets") + 1].split(",")}

    def test_a_held_out_question_passing_2_of_2_before_and_failing_2_of_2_after_is_undecided_on_every_path(self):
        ran: dict[str, tuple[str, str]] = {}
        wf = self.measured()
        self.R("decide", "--no-auto")
        row_r, ev = self.decided(wf)
        ran["R"] = said(row_r)
        # Nothing is decided: the kept edit stays kept and not confirmed.
        self.assertIsNone(self.state()["confirm"].get("decided"))
        self.assertEqual(self.state()["confirm"]["undecided"]["reason"], "held_out_short")
        # box.py over the very runs R read, deciding by the confirm rule.
        row_box = QualityEntryPoints.through_box(self, Quality("confirm", {}, {}, ev["targets"], self.WANT,
                                                               rule="confirm"), ev, "confirm")
        ran["box.py"] = said(row_box)
        self.assertEqual(same_row(row_box), same_row(row_r))
        # eval.py optimize reaches the confirm check's decision through R's own verb (optimize.Run): it has
        # no decision code of its own to send the evidence through.
        self.tearDown(), self.setUp()
        wf = self.measured()
        run = optimize.Run(argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work, env_file=None,
                                              budget_usd=1000.0))
        with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
            self.assertIsNone(run.try_R("decide", "--no-auto"))
        row_o, _ = self.decided(wf)
        ran["eval.py optimize"] = said(row_o)
        self.assertEqual(same_row(row_o), same_row(row_r))
        self.assertEqual(sorted({*ran, *self.CANNOT}), sorted(ENTRY_POINTS))
        self.assertEqual(set(ran.values()), {self.WANT}, ran)


    def test_an_aimed_question_with_no_verdict_at_the_confirm_check_is_undecided_on_every_path(self):
        # The second review, finding 3, on the quality side. The edit aimed at s00, s01 and s02. In its confirm
        # check s00 got no verdict on either try with the edits: nothing says how the edits answer it. The
        # score rose on the other two and no held-out question broke, so it was read as confirmed.
        want = ("undecided", "aimed_unmeasured")
        ran: dict[str, tuple[str, str]] = {}
        wf = self.measured({"s00": None})
        self.R("decide", "--no-auto")
        row_r, ev = self.decided(wf)
        ran["R"] = said(row_r)
        self.assertEqual(ev["targets"], ["s00", "s01", "s02"])
        self.assertIsNone(self.state()["confirm"].get("decided"))
        self.assertIn("1 question the edits aimed at got no verdict on any try with them", row_r["detail"])
        row_box = QualityEntryPoints.through_box(self, Quality("confirm", {}, {}, ev["targets"], want, rule="confirm"),
                                                 ev, "confirm")
        ran["box.py"] = said(row_box)
        self.assertEqual(same_row(row_box), same_row(row_r))
        self.tearDown(), self.setUp()
        wf = self.measured({"s00": None})
        run = optimize.Run(argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work, env_file=None,
                                              budget_usd=1000.0))
        with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
            self.assertIsNone(run.try_R("decide", "--no-auto"))
        row_o, _ = self.decided(wf)
        ran["eval.py optimize"] = said(row_o)
        self.assertEqual(same_row(row_o), same_row(row_r))
        self.assertEqual(sorted({*ran, *self.CANNOT}), sorted(ENTRY_POINTS))
        self.assertEqual(set(ran.values()), {want}, ran)


# --------------------------------------------------------------------------- latency: the replay
def box_replay(tmp: pathlib.Path, name: str, base_dir: pathlib.Path, cand_dir: pathlib.Path, aims: list[str],
               band: float, floor: float, against_itself: bool = False,
               noise: list[pathlib.Path] | None = None) -> tuple[pathlib.Path, list[str]]:
    """box.py over finished replay folders: each Measured from its folder, then `box.py score` (the
    candidate against the base's rows, or against its own when `against_itself`), `compare` (with `noise`,
    the other replays of the base's unchanged model), `candidate` and `decide`. Returns the record and the
    commands' ids (base scorecard, candidate scorecard, and, when Compare took the pair, the comparison and
    the decision)."""
    rec = tmp / f"box-{name}"
    st = Store(rec, "p")

    def measured(folder: pathlib.Path):
        w = pin_replay.workload_of_run(folder)
        s = pin_replay.subject_of_run(json.loads((folder / "run.json").read_text()))
        m = measure_replay.measure_run(folder, w, s)
        if not st.rows("workload", workload_id=w.id):
            st.write_workload(w)
        if not st.rows("subject", subject_id=s.id):
            st.write_subject(s)
        st.write_measurement(m, s, w)
        return m, s
    (bm, bs), (cm, _) = measured(base_dir), measured(cand_dir)
    bsc, _ = box_cli(rec, "score", "--measurement", bm.id, "--goldens-from", bm.id)
    csc, _ = box_cli(rec, "score", "--measurement", cm.id, "--goldens-from", cm.id if against_itself else bm.id)
    others = []
    for folder in noise or []:
        nm, _ = measured(folder)
        others.append(box_cli(rec, "score", "--measurement", nm.id, "--goldens-from", nm.id)[0])
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        code = box.main(["compare", "--record", str(rec), "--base", bsc, "--candidate", csc,
                         *[x for o in others for x in ("--noise", o)]])
    if code != 0:
        return rec, [bsc, csc, out.getvalue()]
    comp = out.getvalue().split(" ", 2)[1].rstrip(":")
    diff = tmp / f"edit-{name}.diff"
    diff.write_text("+ #(materialize)\n")
    cand, _ = box_cli(rec, "candidate", "--subject", bs.id, "--diff", str(diff), "--edit-kind", "describe",
                      *[x for q in aims for x in ("--aim", q)])
    did, _ = box_cli(rec, "decide", "--comparison", comp, "--candidate", cand, "--latency-band", str(band),
                     "--min-delta-ms", str(floor))
    return rec, [bsc, csc, comp, did]


class LatencyEntryPoints(unittest.TestCase):
    """The latency keep rule's decisions: `R measure --confirm`, the routine, and `box.py decide`."""

    maxDiff = None
    CANNOT = {"eval.py optimize": "it runs improve-quality only: it has no latency step, so no latency decision"}
    # Each query's SQL, the same on every replay: a query answered live on both sides is then the control.
    SAME_SQL = {q: {"sql_sha": f"sql-{q}"} for q in ("a", "b", "c")}
    # name -> (the decision every entry point must reach, how R's fixture makes it, the rows each replay of
    # the routine's edit returns, and what only this case has: the entry points that cannot express it
    # (`cannot`), the routine's base rows (`night`) and what the routine's edit aims at (`aims`)).
    CASES = {
        "a plain keep": (("kept", "latency_rule_held"),
                         dict(served={"w0": "materialized"}),
                         lambda sp: sp.faster(), {}),
        "a plain drop": (("dropped", "rows_changed"),
                         dict(patch={"w1": {"rows_sha": "other"}}, served={"w0": "materialized"}),
                         lambda sp: sp.faster(b={"rows_sha": "other", "rows": [{"n": 2}]}), {}),
        # The reviewer's P1-3 and the owner's ruling U6: no table exists under simulated materialization.
        "a simulated replay": (("undecided", "simulated"),
                               dict(served={"w0": "rollup"}, simulated=True),
                               lambda sp: sp.replay_rows(ms={"a": 400.0},
                                                         served={"a": {"kind": "rollup", "mode": "simulated"}}), {}),
        # The owner's choice 1 (rule version 3 on): the same answers from a stored table, nothing slower, and
        # nothing measurably faster where it aimed: no harm and no gain, and a change is kept for a gain.
        "the same answers and no measured gain": (
            ("undecided", "no_measured_gain"),
            dict(served={"w0": "materialized"}, patch={"w0": {"median_ms": 100.0, "min_ms": 100.0, "max_ms": 100.0}}),
            lambda sp: sp.replay_rows(served=sp.TABLE), {}),
        # The second review, finding 3: aimed at two queries and confirmed on a replay narrowed to one of
        # them. The query left out was never measured with the tables: undecided, where it was kept.
        "a replay narrowed past an aimed query": (
            ("undecided", "aim_not_measured"),
            dict(served={"w0": "materialized"}, covers=("w0", "w1"), only=["w0"]), None,
            {"cannot": {"scheduled routine": "it replays the night's whole stored workload each time "
                                             "(query-replay --from <the night's run>): nothing of its narrows "
                                             "a replay"}}),
        # The second review, finding 4: no query named, the query a table answers no faster, and two
        # queries the change cannot have touched (live on both sides, the same SQL) much faster. Their move
        # is the machine's noise and is in no number the rule reads: undecided, where the typical query
        # read the control's gain and it was kept.
        "a control supplies the gain": (
            ("undecided", "no_measured_gain"), None,
            lambda sp: sp.replay_rows(ms={"b": 10.0, "c": 10.0}, served=sp.TABLE, over=LatencyEntryPoints.SAME_SQL),
            {"aims": [], "night": lambda sp: sp.replay_rows(over=LatencyEntryPoints.SAME_SQL),
             "cannot": {"R": "R candidate refuses a latency candidate that names no query "
                             "(propose_rules.latency_aims), so every confirm it decides has aims, and a query "
                             "the change cannot have touched is never an aimed query's gain"}}),
    }

    def through_r(self, how: dict) -> tuple:
        """`R measure --confirm` over the fixture replays (record_test.LatencyTest.confirm): its stored
        decision row, the base and confirm replay folders it read, and the band and floor it decided by."""
        lat = record_test.LatencyTest("confirm")  # used for its fixture and its `confirm` step, not as a test
        lat.setUp()
        self.addCleanup(lat.tearDown)
        lat.confirm(**how)
        (row,) = [r for r in lat.rows("opt_decision__") if r["instrument"] == "replay"]
        call = [c for c in lat.fake.calls if c[:2] == ["EVAL", "query-replay"]][-1]
        base, cand = pathlib.Path(call[call.index("--baseline") + 1]), pathlib.Path(call[call.index("--out") + 1])
        rule = json.loads(row["rule_json"])["conditions"][0]
        # The other replays of the unchanged model R measured the noise over (the Comparison's base totals).
        # A decision made with no Comparison (Compare refused the pair) has none to read.
        c = Store(lat.out, TARGET).comparison(row["comparison_id"]) if row["comparison_id"] else None
        noise = [base.parent / r for r in c.base_totals["noise"]["runs"] if r != base.name] if c else []
        return row, base, cand, (rule["band"], rule["min_delta_ms"]), lat.tmp, noise

    def through_routine(self, rows, aims=None, night=None) -> tuple[list[dict], str, object]:
        sp = improve_mode_test.Speed("test_the_costliest_source_an_edit_can_help_is_first")
        sp.setUp()
        self.addCleanup(sp.tearDown)
        if aims is not None:
            # What the finding its edit closes names: the queries the edit aims at.
            f = sp.run / "findings.jsonl"
            ev = [json.loads(x) for x in f.read_text().splitlines()]
            f.write_text("".join(json.dumps({**e, "qids": aims} if e.get("issue_id") == "perf-hot-orders"
                                            and e["kind"] == "issue" else e) + "\n" for e in ev))
        got, _ = sp.routine([(rows(sp), None), (rows(sp), None)], **({"night": night(sp)} if night else {}))
        return sp.decisions(), got["edits"][0]["outcome"], sp

    def check(self, name: str) -> None:
        want, how, rows, more = self.CASES[name]
        cannot = {**self.CANNOT, **more.get("cannot", {})}
        ran: dict[str, tuple[str, str]] = {}
        if "R" not in cannot:
            row_r, base, cand, (band, floor), tmp, noise = self.through_r(how)
            ran["R"] = said(row_r)
            # R measured each query's noise over the other replay of the unchanged model too: box.py is handed it.
            rec, ids = box_replay(tmp, "r", base, cand, json.loads(row_r["aims_json"]), band, floor, noise=noise)
            row_box = Store(rec, "p").rows("decision", decision_id=ids[3])[0]
            ran["box.py"] = said(row_box)
            self.assertEqual(same_row(row_box), same_row(row_r), f"{name}: box.py and R")
        if "scheduled routine" not in cannot:
            aims = more.get("aims", ["a"])
            decisions, outcome, sp = self.through_routine(rows, more.get("aims"), more.get("night"))
            self.assertEqual({said(d) for d in decisions}, {want}, f"{name}: each replay of the routine")
            ran["scheduled routine"] = said(decisions[0])
            self.assertEqual(outcome, want[0], f"{name}: the routine acts on its Decisions")
            # box.py over the routine's own replay folders stores the row the routine stored, words and all.
            runs = sp.root / "w" / "runs"
            for n, d in enumerate(decisions[:1], 1):
                rule = json.loads(d["rule_json"])["conditions"][0] if isinstance(d["rule_json"], str) \
                    else d["rule_json"]["conditions"][0]
                rec, ids = box_replay(sp.root, f"routine-{n}", runs / "night", runs / f"night-c1-{n}", aims,
                                      rule["band"], rule["min_delta_ms"])
                row_box = Store(rec, "p").rows("decision", decision_id=ids[3])[0]
                ran.setdefault("box.py", said(row_box))
                self.assertEqual(same_row(row_box), same_row(d), f"{name}: box.py and the routine")
        self.assertEqual(sorted({*ran, *cannot}), sorted(ENTRY_POINTS), f"{name}: every entry point")
        self.assertEqual(set(ran.values()), {want}, f"{name}: {ran}")

    def test_a_plain_keep(self):
        self.check("a plain keep")

    def test_a_plain_drop(self):
        self.check("a plain drop")

    def test_a_simulated_replay_is_undecided_on_every_path(self):
        self.check("a simulated replay")

    def test_the_same_answers_and_no_measured_gain_is_undecided(self):
        self.check("the same answers and no measured gain")
        self.assertEqual(decide_rules.LATENCY_RULE_VERSION, 4)

    def test_a_replay_narrowed_past_an_aimed_query_is_undecided_on_every_path(self):
        self.check("a replay narrowed past an aimed query")

    def test_a_query_the_change_cannot_have_touched_never_supplies_the_gain_on_any_path(self):
        self.check("a control supplies the gain")

    def test_a_latency_decision_r_recorded_can_be_made_again_from_the_record(self):
        # The record holds what it takes: the confirm's Scorecard, its base's and the replays its noise was
        # measured over. box.py redo, under the same rule, gives the decision R stored: same result, same
        # reason, same words (the noise is read again from the record).
        row_r, base, cand, (band, floor), tmp, noise = self.through_r(dict(served={"w0": "materialized"}))
        st = Store(tmp / "opt", TARGET)
        c = st.comparison(row_r["comparison_id"])
        for sid in (c.base_scorecard_id, c.candidate_scorecard_id, *c.base_totals["noise"]["scorecard_ids"]):
            self.assertTrue(st.rows("scorecard", scorecard_id=sid), sid)
        _, out = box_cli(tmp / "opt", "redo", "--scorecard", c.candidate_scorecard_id, "--latency-band", str(band),
                         "--min-delta-ms", str(floor))
        made = [line.split(" ", 2)[1].rstrip(":") for line in out.splitlines() if line.startswith("decided ")]
        (new,) = [st.rows("decision", decision_id=d)[0] for d in made]
        self.assertEqual(same_row(new), same_row(row_r))
        self.assertIn(("decision", new["decision_id"]), st.lineage(row_r["candidate_id"]))

    def test_a_cold_baseline_and_a_warm_candidate_are_never_compared_on_any_path(self):
        # The second review, finding 6. The direct replay command refused a cold base beside a warm replay;
        # the shared comparison took the pair, so box.py kept a candidate on it. Compare now refuses it for
        # every caller: box.py stores nothing, and R and the routine, which decide through one function
        # (chain.confirm_replay), store an undecided Decision that says why. Nothing is kept.
        want = ("undecided", "compare_unreadable")
        ran: dict[str, tuple[str, str]] = {}
        row_r, base, cand, (band, floor), tmp, noise = self.through_r(
            dict(served={"w0": "materialized"}, settings=({"cold": True}, {"cold": False})))
        ran["R"] = said(row_r)
        self.assertIn("cold (base True, candidate False", row_r["detail"])
        rec, got = box_replay(tmp, "r", base, cand, ["w0"], band, floor)
        self.assertEqual(len(got), 3, "box.py compare took a cold baseline and a warm candidate")
        self.assertIn("Refused: these scorecards were not measured the same way", got[2])
        st = Store(rec, "p")
        self.assertEqual((st.rows("comparison"), st.rows("decision")), ([], []))
        ran["box.py"] = want  # refused before any decision: what it stores is nothing, and never a keep
        sp = improve_mode_test.Speed("test_the_costliest_source_an_edit_can_help_is_first")
        sp.setUp()
        self.addCleanup(sp.tearDown)
        warm = (sp.faster(), {"cold": False})
        out, _ = sp.routine([warm, warm], night_meta={"cold": True})
        decisions = sp.decisions()
        self.assertEqual({said(d) for d in decisions}, {want})
        self.assertEqual(out["edits"][0]["outcome"], "undecided")
        ran["scheduled routine"] = said(decisions[0])
        self.assertEqual(sorted({*ran, *self.CANNOT}), sorted(ENTRY_POINTS))
        self.assertEqual(set(ran.values()), {want}, ran)
        # The same replays, both cold: compared, and the faster aimed query keeps it on every path.
        self.check("a plain keep")

    def test_a_forecast_made_for_another_candidate_decides_nothing_on_any_path(self):
        # The second review, finding 5. Only box.py decides a simulation's Scorecard, so only it could be
        # handed candidate A's forecast for candidate B: Decide refuses it (decide_rules.candidate_refusal,
        # on the one path every caller decides through), and nothing is stored. R, the routine and eval.py
        # optimize decide through the same function, and none of them is handed a Scorecard another
        # candidate was scored for: each scores the runs it measured for the candidate it decides.
        from boxes import score_simulation_test
        cannot = {**self.CANNOT,
                  "R": "it decides no simulation: R predict records the forecast its conductor read off the dry "
                       "run of the candidate's own files, and no rule keeps a candidate on it",
                  "scheduled routine": "it runs no simulation: each speed edit is built and replayed"}
        got = unittest.TestResult()
        score_simulation_test.KeepRule("test_the_cli_refuses_another_candidates_forecast_and_stores_nothing").run(got)
        self.assertTrue(got.wasSuccessful(), [x[1] for x in got.failures + got.errors])
        self.assertEqual(sorted({"box.py", *cannot}), sorted(ENTRY_POINTS))
        # The gate is on the path all four take: a Comparison stored for one candidate (as R stores a
        # confirm's) does not decide another, whoever asks.
        row_r, base, cand, (band, floor), tmp, noise = self.through_r(dict(served={"w0": "materialized"}))
        st = Store(tmp / "opt", TARGET)
        c = st.comparison(row_r["comparison_id"])
        self.assertEqual(c.candidate_id, row_r["candidate_id"])
        with self.assertRaisesRegex(ValueError, f"this comparison is of candidate {row_r['candidate_id']}, so it "
                                                f"does not decide candidate cd-other"):
            decide.decide(c, decide.replay_rule(band, floor), ["w0"], "cd-other")
        self.assertEqual(decide.decide(c, decide.replay_rule(band, floor), ["w0"], row_r["candidate_id"]).result, "kept")

    def test_a_candidate_replay_scored_against_itself_is_refused(self):
        # The reviewer's P1-2. A candidate scored against its own rows agrees with itself, so a changed
        # answer would not show. Only box.py can be handed that pairing: Compare refuses it, and nothing is
        # decided. R and the routine never make it: both score a confirm against its base's rows in one
        # function (boxes/chain.replay_run), and both decide through chain.confirm_replay, which stores an
        # undecided Decision when Compare refuses a pair. It is never kept.
        cannot = {**self.CANNOT,
                  "R": "R measure --confirm scores the confirm against its base's rows itself (chain.replay_run): "
                       "no flag scores it against its own",
                  "scheduled routine": "it scores each replay of the edit against the night's rows itself "
                                       "(chain.replay_run): nothing scores one against its own"}
        sp = improve_mode_test.Speed("test_the_costliest_source_an_edit_can_help_is_first")
        sp.setUp()
        self.addCleanup(sp.tearDown)
        sp.write_replay("night", sp.replay_rows())
        changed = sp.faster(b={"rows_sha": "other", "rows": [{"n": 2}]})
        sp.write_replay("night-c1-1", changed, base="night")
        runs = sp.root / "w" / "runs"
        rec, got = box_replay(sp.root, "itself", runs / "night", runs / "night-c1-1", ["a"], 0.2, 5.0,
                              against_itself=True)
        self.assertEqual(len(got), 3, "box.py compare took a candidate scored against itself")
        self.assertIn("Refused", got[2])
        st = Store(rec, "p")
        self.assertEqual((st.rows("comparison"), st.rows("decision")), ([], []))
        # The function R and the routine decide through, handed the same Scorecard: undecided, and stored.
        from boxes import chain
        sc = st.scorecard(got[1])
        cand = values.Candidate(base_subject_id=sc.subject_id, diff="+ #(materialize)\n", aims=["a"], title="t")
        st.write_candidate(cand)
        c, d, lists, why = chain.confirm_replay(st, runs / "night-c1-1", "night", sc, ["a"], cand.id, 0.2, 5.0)
        self.assertEqual((c, lists, d.result, decide.reason_code(d)), (None, None, "undecided", "compare_unreadable"))
        self.assertIn("Refused", why)
        (row,) = st.rows("decision")
        self.assertEqual((row["result"], row["reason"], row["comparison_id"]), ("undecided", "compare_unreadable", ""))
        # Scored against the base's rows, as every entry point scores it, the changed answer drops it.
        rec, got = box_replay(sp.root, "base", runs / "night", runs / "night-c1-1", ["a"], 0.2, 5.0)
        self.assertEqual(said(Store(rec, "p").rows("decision", decision_id=got[3])[0]), ("dropped", "rows_changed"))
        self.assertEqual(sorted({"box.py", *cannot}), sorted(ENTRY_POINTS))


# --------------------------------------------------------------------------- quality, quick: the search check
class SearchEntryPoints(unittest.TestCase):
    """The reviewer's P2-b, through every entry point that has a search check, in the search outcome's terms. An
    edit makes search return the field three questions were aimed at, and stops returning the field six
    other questions got from their first search: each of those drops from `first_search` to `never`. Search
    cannot claim it lost nothing: the rule must not keep it."""

    maxDiff = None
    WANT = ("dropped", "no_question_got_worse")
    CANNOT = {"scheduled routine": "it has no search check: each edit gets an answer run"}

    def through_r(self, by: str):
        """`R measure --search` on an edit (`by` "R"), or optimize.py's own step for it
        (optimize.after_search): the decision row, and the harness."""
        import run_baseline
        h = record_test.SearchFirstTest("test_search_first_drops_for_free_keeps_tries_again_and_asks_for_the_answer_check")
        h.setUp()
        self.addCleanup(h.tearDown)
        # The edited model, "lost": its routes are the base's, and search returns the region and no longer
        # the total.
        lines = [json.loads(x) for x in (h.set / "routes.jsonl").read_text().splitlines()]
        lines += [{**x, "model": "hash-lost"} for x in lines if x["model"] == "hash-good"]
        (h.set / "routes.jsonl").write_text("".join(json.dumps(x) + "\n" for x in lines))

        def mcp_call(url, tool, args, timeout=None, headers=None):
            h.sent.append(args)
            return record_test.search_response({"base": [h.TOTAL], "lost": [h.REGION]}[h.served], args)
        run_baseline.mcp_call = mcp_call
        h.baseline()
        wf = h.state()["workflow"]
        h.R("measure", "--search")
        h.R("candidate", "--targets", "q0,q1,q2", "--title", "find the region")
        h.served = "lost"
        if by == "R":
            h.R("measure", "--search")
        else:
            run = optimize.Run(argparse.Namespace(out=h.out, set_dir=h.set, workdir=h.work, env_file=None,
                                                  budget_usd=1000.0))
            with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
                optimize.after_search(run, f"{wf}_c1")
        (row,) = [r for r in h.rows("opt_decision__") if r["instrument"] == "search"]
        self.assertEqual(h.state()["candidates"]["1"]["last"], row["result"])
        (ev,) = [e for e in h.rows("opt_candidate_event__") if e["event"] == row["result"]]
        self.assertEqual(ev["reason"], row["reason"], "the candidate's event carries the Decision's reason")
        return row, h

    def test_a_question_that_drops_from_its_first_search_to_never_is_a_loss_on_every_path(self):
        from boxes import score_rules
        ran: dict[str, tuple[str, str]] = {}
        row_r, h = self.through_r("R")
        ran["R"] = said(row_r)
        lost = json.loads(row_r["lost_json"])
        self.assertTrue(lost, "the Decision names the questions that got worse")
        # box.py over the two Scorecards R stored, in a copy of R's record.
        rec = h.tmp / "box"
        shutil.copytree(h.out, rec)
        st = Store(rec, TARGET)
        c = st.comparison(row_r["comparison_id"])
        before = {v["qid"]: v["status"] for v in st.scorecard(c.base_scorecard_id).items}
        after = {v["qid"]: v["status"] for v in st.scorecard(c.candidate_scorecard_id).items}
        self.assertEqual({(before[q], after[q]) for q in lost}, {("first_search", "never")})
        self.assertIn("first_search", score_rules.SEARCH_OUTCOMES)
        comp, _ = box_cli(rec, "compare", "--base", c.base_scorecard_id, "--candidate", c.candidate_scorecard_id)
        diff = h.tmp / "edit.diff"
        diff.write_text("+ a change\n")
        cand, _ = box_cli(rec, "candidate", "--subject", c.base_subject_id, "--diff", str(diff), "--edit-kind",
                          "describe", "--aim", "q0", "--aim", "q1", "--aim", "q2")
        did, _ = box_cli(rec, "decide", "--comparison", comp, "--candidate", cand)
        row_box = st.rows("decision", decision_id=did)[0]
        ran["box.py"] = said(row_box)
        self.assertEqual(same_row(row_box), same_row(row_r))
        row_o, _ = self.through_r("eval.py optimize")
        ran["eval.py optimize"] = said(row_o)
        self.assertEqual(same_row(row_o), same_row(row_r))
        self.assertEqual(sorted({*ran, *self.CANNOT}), sorted(ENTRY_POINTS))
        self.assertEqual(set(ran.values()), {self.WANT}, ran)

    # ----- review 2, item 8: a call the server's picking step did not answer for
    def unpicked_through_r(self, by: str, mark: bool = True):
        """An edit that makes search return the region three questions were aimed at. In its check, the first
        search of q5 comes back without the field q5 reads, as top hits do. With `mark`, that answer says the
        server's picking step did not answer for it."""
        import run_baseline
        from boxes import pin
        h = record_test.SearchFirstTest("test_search_first_drops_for_free_keeps_tries_again_and_asks_for_the_answer_check")
        h.setUp()
        self.addCleanup(h.tearDown)
        # A server set to have its model pick the fields: every answer names the model.
        subject = pin.subject
        pin.subject = lambda server: values.Subject(**{**dataclasses.asdict(subject(server)),
                                                       "search_mode": "lexical+model"})
        seen = {"q5": 0}

        def mcp_call(url, tool, args, timeout=None, headers=None):
            h.sent.append(args)
            ids = {"base": [h.TOTAL], "good": [h.TOTAL, h.REGION]}[h.served]
            texts = " ".join(t["search_text"] for t in args["search_targets"])
            off = h.served == "good" and "q5" in texts and not seen["q5"]
            if off:
                seen["q5"] += 1
                ids = [h.REGION]
            return {**record_test.search_response(ids, args), "judge_model": "vertex/a-model",
                    **(answer_fixtures.PICK_FAILED if off and mark else {})}
        run_baseline.mcp_call = mcp_call
        h.baseline()
        wf = h.state()["workflow"]
        h.R("measure", "--search")
        h.R("candidate", "--targets", "q0,q1,q2", "--title", "find the region")
        h.served = "good"
        if by == "R":
            h.R("measure", "--search")
        else:
            run = optimize.Run(argparse.Namespace(out=h.out, set_dir=h.set, workdir=h.work, env_file=None,
                                                  budget_usd=1000.0))
            with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
                optimize.after_search(run, f"{wf}_c1")
        (row,) = [r for r in h.rows("opt_decision__") if r["instrument"] == "search"]
        return row, h

    def test_a_search_the_picking_step_did_not_answer_for_is_not_judged_on_any_path(self):
        from boxes import compare_rules
        ran: dict[str, tuple[str, str]] = {}
        # Unmarked, the same answers are a question that got worse: the edit is dropped.
        plain, _ = self.unpicked_through_r("R", mark=False)
        self.assertEqual((said(plain), json.loads(plain["lost_json"])), (self.WANT, ["q5"]))
        row_r, h = self.unpicked_through_r("R")
        ran["R"] = said(row_r)
        self.assertEqual(json.loads(row_r["lost_json"]), [])
        self.assertIn("the server's picking step did not answer for 1 of 60 tries, so their fields were served "
                      "unpicked (q5)", h.err)
        rec = h.tmp / "box"
        shutil.copytree(h.out, rec)
        st = Store(rec, TARGET)
        c = st.comparison(row_r["comparison_id"])
        card = st.scorecard(c.candidate_scorecard_id)
        (q5,) = [v for v in card.items if v["qid"] == "q5"]
        # Not judged, never "never got it"; one mode for the whole check; and the count is on the Scorecard.
        self.assertEqual((q5["status"], q5["unpicked"], card.search_mode), ("undecided", 1, "lexical+model"))
        self.assertEqual((card.totals["unpicked_tries"], card.totals["unpicked"], card.totals["try_count"]),
                         (1, ["q5"], 60))  # 20 stored tries, each sent 3 times
        (item,) = [i for i in c.items if i["qid"] == "q5"]
        self.assertEqual(item["moved"], "set_aside")
        self.assertIn(compare_rules.UNPICKED_TRY, item["why"])
        comp, _ = box_cli(rec, "compare", "--base", c.base_scorecard_id, "--candidate", c.candidate_scorecard_id)
        diff = h.tmp / "edit.diff"
        diff.write_text("+ a change\n")
        cand, _ = box_cli(rec, "candidate", "--subject", c.base_subject_id, "--diff", str(diff), "--edit-kind",
                          "describe", "--aim", "q0", "--aim", "q1", "--aim", "q2")
        did, _ = box_cli(rec, "decide", "--comparison", comp, "--candidate", cand)
        row_box = st.rows("decision", decision_id=did)[0]
        ran["box.py"] = said(row_box)
        self.assertEqual(same_row(row_box), same_row(row_r))
        row_o, _ = self.unpicked_through_r("eval.py optimize")
        ran["eval.py optimize"] = said(row_o)
        self.assertEqual(same_row(row_o), same_row(row_r))
        self.assertEqual(sorted({*ran, *self.CANNOT}), sorted(ENTRY_POINTS))
        self.assertEqual({r[0] for r in ran.values()}, {"kept"}, ran)
        self.assertEqual(len(set(ran.values())), 1, ran)


if __name__ == "__main__":
    unittest.main()
