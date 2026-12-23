"""The answer run's referee, and the pooled Compare it needs. No model call.

The referee runs one fixture the two ways a quality Decision is reached. As R
decide and the scheduled routine reach it: run_baseline.py --rebuild, then
accept.check, then Decide over the Comparison accept read, with accept's
reading of it. And as box.py reaches it: Measure, Score, compare.pool, Decide.
It checks, case by case, that they reach the same result, the same reason
code, the same conditions and the same lost questions.
"""
import contextlib
import dataclasses
import io
import pathlib
import shutil
import tempfile
import unittest
from unittest import mock

import boxes  # noqa: F401
from boxes import answer_fixtures as F
from boxes import compare, decide, decide_rules, keep_answer, measure_answer, pin, score_answer, values
from boxes.store import Store, decision_reason

import accept  # noqa: E402
import box as box_cli  # noqa: E402
import config  # noqa: E402
import agent_harness  # noqa: E402
import run_baseline as rb  # noqa: E402

NO_MODEL = mock.patch.object(agent_harness, "claude", side_effect=AssertionError("a model was called"))


def as_r_decides(old, rule):
    """The Decision as R decide and the scheduled routine make it: Decide over the Comparison accept.check
    read (it is in accept's result), with accept's own reading of it."""
    return decide.decide(values.Comparison(**old["comparison"]), rule, [], "cd-1", keep=old)


def chain(set_dir, runs, model):
    """Measure and Score each run of one model: one scorecard per run."""
    w = pin.workload(set_dir)
    k = score_answer.goldens(set_dir, w.id)
    with NO_MODEL:
        return [score_answer.score(measure_answer.measure_run(d, w.items, F.subject(model), w.id, set_dir), k, w)
                for d in runs]


class Referee(unittest.TestCase):
    """One fixture, two paths. Old: run_baseline.py --rebuild then accept.check.
    New: Measure, Score, compare.pool, Decide."""

    BASE = {"fix": "no_match", "fix2": "no_match", "keep": "match", "held": "match"}
    ALL = {"fix": "match", "fix2": "match", "keep": "match", "held": "match"}

    @classmethod
    def setUpClass(cls):
        cls.root = pathlib.Path(tempfile.mkdtemp())
        cls.set = F.write_set(cls.root)
        cls.cfg = config.load(cls.set)
        runs = cls.root / "w" / "runs"
        cls.patterns = patterns = {"b": cls.BASE, "kept": cls.ALL, "holdout": {**cls.ALL, "held": "no_match"},
                    "reason": {**cls.ALL, "keep": "no_match"},
                    "doubt": {**cls.ALL, "fix2": "no_match", "keep": ("no_match", "suspect")}}
        cls.runs = {k: [F.finish(F.make_run(runs / f"{k}{i}", v), cls.set, "m-base" if k == "b" else "m-cand")
                        for i in range(1, 6)] for k, v in patterns.items()}
        cls.cards = {k: chain(cls.set, rs, "m-base" if k == "b" else "m-cand") for k, rs in cls.runs.items()}

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.root, ignore_errors=True)

    def both(self, kind, n_base=5, n_cand=5, final=False, explanation=""):
        """Both paths on one case, and the equalities every case holds: the
        result and reason code R decide records, and the lost questions."""
        old = accept.check(self.cfg, self.runs["b"][:n_base], self.runs[kind][:n_cand], None, None, final=final)
        c = compare.pool(self.cards["b"][:n_base], self.cards[kind][:n_cand])
        rule = decide.answer_rule(final=final, explanation=explanation)
        d = decide.decide(c, rule, [], "cd-1")
        r = as_r_decides(old, rule)
        self.assertEqual((d.result, decision_reason(d)), (r.result, decision_reason(r)))
        self.assertEqual([(x["name"], x["held"], x["detail"]) for x in d.conditions],
                         [(x["name"], x["held"], x["detail"]) for x in r.conditions])
        self.assertEqual(d.lost, r.lost)
        self.assertEqual(d.lost, old["score"]["lost"] + old["heldOutBroke"])
        return old, c, d

    def same_reasons(self, old, d):
        """Each accept rule and its condition: the same outcome and the same words."""
        conds = {x["name"]: x for x in d.conditions}
        for name, rule in keep_answer.RULE_NAMES:
            if rule in old["rules"]:
                self.assertEqual(conds[name]["held"], old["rules"][rule]["ok"], name)
                self.assertTrue(conds[name]["detail"].startswith(old["rules"][rule]["detail"]), name)

    def moved(self, c, way):
        return [i["qid"] for i in c.items if i["moved"] == way and (i["split"] or "dev") == "dev"]

    def test_kept(self):
        old, c, d = self.both("kept")
        self.assertEqual((old["result"], d.result), ("kept", "kept"))
        self.assertEqual((self.moved(c, "gained"), self.moved(c, "lost")), (old["score"]["gained"], old["score"]["lost"]))
        self.assertEqual(old["score"]["gained"], ["fix", "fix2"])
        self.same_reasons(old, d)

    def test_dropped_on_a_held_out_regression(self):
        old, c, d = self.both("holdout")
        self.assertEqual((old["result"], d.result), ("dropped", "dropped"))
        self.assertEqual([k for k, r in old["rules"].items() if r["ok"] is False], ["no held-out question broke"])
        self.assertEqual([x["name"] for x in d.conditions if x["held"] is False], ["no_held_out_question_broke"])
        self.assertIn("a held-out question broke: 1 held out; items lost (1): 1 held out", d.reason)
        self.assertEqual(decision_reason(d), "no_held_out_question_broke")
        self.same_reasons(old, d)
        # The reason counts the held-out question, which the agent conducting the run reads; the stored
        # `lost` names it. The score's own lost list stays the working questions'.
        self.assertEqual((d.lost, old["score"]["lost"]), (["held"], []))

    def test_dropped_with_one_candidate_run(self):
        old, c, d = self.both("kept", n_cand=1)
        self.assertEqual((d.result, decision_reason(d)), ("dropped", "twice"))

    def test_undecided_until_more_tries(self):
        old, c, d = self.both("kept", n_base=1, n_cand=2)
        self.assertEqual((old["reason"], d.result), ("more_runs", "undecided"))
        self.assertEqual(old["rerunTries"], {"baseline": {"fix": 2, "fix2": 2}, "candidate": {"fix": 1, "fix2": 1}})
        self.assertIn("rerun fix 2 more times, fix2 2 more times on the base and fix 1 more time, fix2 1 more "
                      "time on the candidate", d.reason)
        self.same_reasons(old, d)
        self.assertEqual(decision_reason(d), "more_runs")
        # With no more reruns allowed, both say it cannot be decided, and which rule is short.
        old, c, d = self.both("kept", n_base=1, n_cand=2, final=True)
        self.assertEqual((d.result, decision_reason(d)), ("undecided", "targets_tried"))

    def test_a_trigger_needs_a_written_reason(self):
        old, c, d = self.both("reason")
        self.assertEqual(old["explain"], {"movement": ["keep"], "easy_lost": ["keep"]})
        self.assertEqual((self.moved(c, "gained"), self.moved(c, "lost")), (["fix", "fix2"], ["keep"]))
        self.same_reasons(old, d)
        # accept.check alone says kept; R decide and box.py decide both say
        # undecided until the reason is written.
        self.assertEqual((old["result"], d.result, decision_reason(d)), ("kept", "undecided", "needs_reason"))
        self.assertEqual(d.reason, "undecided: needs a written reason of at least 20 characters before it is "
                                   "kept (movement: keep; easy_lost: keep)")
        _, _, d = self.both("reason", explanation="keep's old reading was wrong")
        self.assertEqual(d.result, "kept")

    def test_a_doubted_key_that_decides_it_leaves_it_undecided(self):
        old, c, d = self.both("doubt")
        # Undecided, not dropped: a person repairs the golden first.
        self.assertEqual((old["reason"], old["doubtedGoldens"], d.result), ("doubted_golden", ["keep"], "undecided"))
        self.assertEqual(old["haltWhy"], "net would be above 0 without the doubted question(s), and is not "
                                         "with them counted as the edit's losses")
        self.assertEqual([x["name"] for x in d.conditions if x["held"] is None],
                         ["score_rises", "doubt_does_not_decide"])
        self.assertEqual([x["name"] for x in d.conditions if x["held"] is False], [])
        self.assertEqual(decision_reason(d), "doubted_golden")
        self.same_reasons(old, d)
        # The doubted golden is flagged on each candidate verdict, and counted.
        self.assertTrue(all(v["doubted"] for s in self.cards["doubt"] for v in s.items if v["qid"] == "keep"))
        self.assertEqual(self.cards["doubt"][0].totals["working_tries"], 3)

    def test_a_question_whose_golden_changed_is_set_aside_on_both_paths(self):
        # The golden of `keep` changes between the base's runs and the
        # candidate's. Each side is scored against the workload pinned when it
        # was measured, so the box sees the change as accept.check does.
        root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, ignore_errors=True)
        cases = [{**c, "goldenRevision": 1} for c in F.CASES]
        s = F.write_set(root, cases)
        b = [F.finish(F.make_run(root / "w" / "runs" / f"b{i}", self.BASE), s, "m-base") for i in range(5)]
        base_cards = chain(s, b, "m-base")
        F.write_set(root, [{**c, "goldenRevision": 2, "golden": {**c["golden"], "rubric": "another"}}
                           if c["qid"] == "keep" else c for c in cases])
        k = [F.finish(F.make_run(root / "w" / "runs" / f"k{i}", self.patterns["reason"]), s, "m-cand")
             for i in range(5)]
        old = accept.check(config.load(s), b, k, None, None)
        c = compare.pool(base_cards, chain(s, k, "m-cand"))
        d = decide.decide(c, decide.answer_rule(), [], "cd-1")
        r = as_r_decides(old, decide.answer_rule())
        self.assertEqual(old["setAside"], ["keep"])
        self.assertEqual([i["qid"] for i in c.items if i["moved"] == "set_aside"], ["keep"])
        # Without it, keep is no loss and fires no trigger: kept on both paths.
        self.assertEqual((d.result, decision_reason(d), d.lost), (r.result, decision_reason(r), []))
        self.assertEqual(d.result, "kept")

    def test_box_py_runs_the_chain_through_the_record(self):
        rec = self.root / "record"
        st = Store(rec, "p")
        w = pin.workload(self.set)
        st.write_workload(w)
        subjects = {m: st.write_subject(F.subject(m)) for m in ("m-base", "m-cand")}

        def box(*args):
            out = io.StringIO()
            with contextlib.redirect_stdout(out), NO_MODEL:
                code = box_cli.main([args[0], "--record", str(rec), *args[1:]])
            self.assertEqual(code, 0, out.getvalue())
            return out.getvalue().split(" ", 2)[1].rstrip(":"), out.getvalue()

        def scored(run, model):
            mid, _ = box("measure", "--instrument", "answer", "--workload", w.id, "--subject", subjects[model],
                         "--run", str(run))
            return box("score", "--set", str(self.set), "--measurement", mid)[0]
        bases = [scored(r, "m-base") for r in self.runs["b"]]
        cands = [scored(r, "m-cand") for r in self.runs["reason"]]
        cid, _ = box("compare", *[x for b in bases for x in ("--base", b)],
                     *[x for c in cands for x in ("--candidate", c)])
        diff = self.root / "edit.diff"
        diff.write_text("+ a change\n")
        cand, _ = box("candidate", "--subject", subjects["m-base"], "--diff", str(diff), "--edit-kind", "describe")
        _, said = box("decide", "--comparison", cid, "--candidate", cand)
        self.assertIn("undecided: needs a written reason of at least 20 characters before it is kept (movement: "
                      "keep; easy_lost: keep)", said)
        _, said = box("decide", "--comparison", cid, "--candidate", cand, "--explanation", "too short")
        self.assertIn("undecided: needs a written reason of at least 20 characters", said)
        # The owner's ruling Q1: a lot of movement wants each lost question defended by its id.
        _, said = box("decide", "--comparison", cid, "--candidate", cand, "--explanation",
                      "the judge misread the lost question on every try")
        self.assertIn("name each lost question by its id: keep; not named: keep", said)
        _, said = box("decide", "--comparison", cid, "--candidate", cand, "--explanation",
                      "keep was misread by the judge on every try")
        self.assertIn(": kept: ", said)
        self.assertEqual({r["round"]: r["result"] for r in st.rows("decision", candidate_id=cand)},
                         {1: "undecided", 2: "undecided", 3: "undecided", 4: "kept"})
        # A new judge prompt needs new votes, which are paid: redo says so and writes nothing.
        out = io.StringIO()
        with contextlib.redirect_stdout(out), NO_MODEL:
            code = box_cli.main(["redo", "--record", str(rec), "--scorecard", bases[0],
                                 "--scorer-setting", 'judgePromptSha="new"'])
        self.assertEqual(code, 1)
        self.assertEqual(out.getvalue(), f"Refused: scorecard {bases[0]} needs a judge run: judgePromptSha changed, "
                         "and only tally and veto can be made again from the saved judge replies. Fix: run the judge "
                         "with run_baseline.py, then measure and score that run.\n")
        # Another tally of the saved replies is free: ten Scorecards, one Comparison, four Decisions made again.
        _, said = box("redo", "--scorecard", bases[0], "--tally", "first")
        self.assertEqual([x.split()[0] for x in said.splitlines()], ["scored"] * 10 + ["compared"] + ["decided"] * 4)

    def test_two_sides_scored_with_another_tally_or_veto_are_never_compared(self):
        """The Scorer's `tally` and `veto` only re-read the saved judge replies, so one side can be scored
        with another reading than its pair. That pair is two ways of scoring, not a change to the model:
        Compare refuses it, whichever side differs, and says how to score both alike."""
        w, k = pin.workload(self.set), score_answer.goldens(self.set, pin.workload(self.set).id)

        def scored(run, model, **how):
            m = measure_answer.measure_run(run, w.items, F.subject(model), w.id, self.set)
            return score_answer.score(m, k, w, score_answer.scorer(m, **how))
        base = scored(self.runs["b"][0], "m-base")
        self.assertEqual((base.totals["settings"]["tally"], base.totals["settings"]["veto"]), ("majority", True))
        for how, said in (({"tally": "first"}, "tally (base 'majority', candidate 'first'"),
                          ({"veto": False}, "veto (base True, candidate False")):
            other = scored(self.runs["kept"][0], "m-cand", **how)
            with self.assertRaises(compare.CompareRefused) as e:
                compare.pool([base], [other])
            self.assertIn(said, str(e.exception))
            self.assertIn("Fix: score both sides the same way (box.py redo", str(e.exception))
            # Within one side too: the second base Scorecard is refused against the first. The candidate is
            # scored as the first base is, so only the check within the side can refuse this pool.
            alike = scored(self.runs["kept"][0], "m-cand")
            compare.pool([base, scored(self.runs["b"][1], "m-base")], [alike])
            with self.assertRaises(compare.CompareRefused) as e:
                compare.pool([base, scored(self.runs["b"][1], "m-base", **how)], [alike])
            self.assertIn(said, str(e.exception))
        # Scored alike, with either reading, the pair compares, and the keep rule sees no setting moved.
        first = compare.pool([scored(self.runs["b"][0], "m-base", tally="first")],
                             [scored(self.runs["kept"][0], "m-cand", tally="first")])
        self.assertEqual(keep_answer.settings_moved(first), [])
        # A Scorecard stored before the reading was kept says neither: the pair is not refused for it, and
        # the keep rule does not count it as a setting that moved.
        import dataclasses
        old = dataclasses.replace(base, totals={**base.totals, "settings": {
            x: v for x, v in base.totals["settings"].items() if x not in ("tally", "veto")}})
        self.assertEqual(keep_answer.settings_moved(compare.pool([old], [scored(self.runs["kept"][0], "m-cand")])), [])

    def test_a_redo_reads_the_judges_replies_and_cost_from_the_stored_verdicts(self):
        rec, run = self.root / "record-replies", self.root / "replies-run"
        shutil.copytree(self.runs["doubt"][0], run)
        st = Store(rec, "p")
        w = pin.workload(self.set)
        st.write_workload(w)
        subject = st.write_subject(F.subject("m-cand"))
        out = io.StringIO()
        with contextlib.redirect_stdout(out), NO_MODEL:
            box_cli.main(["measure", "--record", str(rec), "--instrument", "answer", "--workload", w.id,
                          "--subject", subject, "--run", str(run)])
            mid = out.getvalue().split(" ", 2)[1].rstrip(":")
            box_cli.main(["score", "--record", str(rec), "--set", str(self.set), "--measurement", mid])
        sid = out.getvalue().splitlines()[-1].split(" ", 2)[1].rstrip(":")
        old = st.scorecard(sid)
        replies = {v["qid"]: v.get("replies") for v in old.items}
        self.assertEqual(replies, {q: score_answer.reply_texts(run / "artifacts" / q) for q in replies})
        self.assertTrue(all(replies.values()))
        # The run folder's replies and score events are gone: the redo reads the stored ones.
        for f in [*run.glob("artifacts/*/judge*.md"), run / "events.jsonl"]:
            f.unlink()
        with contextlib.redirect_stdout(io.StringIO()), NO_MODEL:
            self.assertEqual(box_cli.main(["redo", "--record", str(rec), "--scorecard", sid, "--no-veto"]), 0)
        new = next(st.scorecard(r["scorecard_id"]) for r in st.rows("scorecard") if r["scorecard_id"] != sid)
        keep = ("qid", "status", "verdict", "judge_doubt", "replies", "golden_revision")
        self.assertEqual([{k: v.get(k) for k in keep} for v in new.items],
                         [{k: v.get(k) for k in keep} for v in old.items])
        self.assertEqual([v["judge"].get("judge_cost_usd") for v in new.items],
                         [v["judge"].get("judge_cost_usd") for v in old.items])

class Pool(unittest.TestCase):
    def test_a_pooled_comparison_reads_back_from_the_record_as_written(self):
        root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, ignore_errors=True)
        st = Store(root, "p")
        c = compare.pool([self.card("sb-a", ("q", "pass"), ("r", "fail"))], [self.card("sb-b", ("q", "near"))])
        st.write_comparison(c)
        self.assertEqual(st.comparison(c.id), c)

    def card(self, subject, *items):
        return values.Scorecard(instrument="answer", measurement_id="ms", golden_id="ky", workload_id="wl",
                                workload_version="v1", subject_id=subject, search_mode="lexical",
                                statuses=["pass", "near", "fail"],
                                items=[{"qid": q, "status": s, "score": None, "split": "dev"} for q, s in items],
                                totals={"settings": {"judgeModel": "sonnet"}})

    def test_a_comparison_read_back_tells_neither_from_fail(self):
        # Base: three tries of q, each a pass. Candidate: three near matches,
        # neither right nor wrong, so q is not lost (compare_rules.moved).
        root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, ignore_errors=True)
        st = Store(root, "p")
        tries = lambda sb, st: [dataclasses.replace(self.card(sb, ("q", st)), measurement_id=f"ms{n}")  # noqa: E731
                                for n in range(3)]
        c = compare.pool(tries("sb-a", "pass"), tries("sb-b", "near"))
        (q,) = c.items
        self.assertEqual((q["base_fails"], q["candidate_fails"], q["candidate_passes"], q["moved"]),
                         (0, 0, 0, "same"))
        st.write_comparison(c)
        back = st.comparison(c.id)
        self.assertEqual(back.items[0]["candidate_fails"], 0)
        # The answer rule reads the fails back: three neither is no regression.
        r = keep_answer.from_comparison(back, ["q"])
        self.assertEqual(r["regressions"], [])

    def test_each_item_carries_n_of_m_tries_a_side(self):
        b = [self.card("sb-a", ("q", "pass"), ("r", "undecided")), self.card("sb-a", ("q", "fail"), ("r", "pass"))]
        k = [self.card("sb-b", ("q", "pass"), ("r", "undecided")), self.card("sb-b", ("q", "pass"))]
        c = compare.pool(b, k)
        q, r = c.items
        self.assertEqual((q["base_passes"], q["base_tries"], q["candidate_passes"], q["candidate_tries"], q["moved"]),
                         (1, 2, 2, 2, "gained"))
        self.assertEqual((r["base_tries"], r["candidate_tries"], r["candidate_measured"], r["moved"]),
                         (1, 0, 1, "undecided"))
        self.assertEqual(c.candidate_totals["measurements"], 2)
        self.assertEqual((c.base_scorecard_ids, c.candidate_scorecard_ids, c.base_scorecard_id),
                         ([x.id for x in b], [x.id for x in k], b[0].id))
        self.assertEqual(c.parents(), [*[x.id for x in b], *[x.id for x in k]])

    def test_a_pair_lists_no_scorecards_and_a_comma_joined_row_keeps_its_id(self):
        a, b = self.card("sb-a", ("q", "pass")), self.card("sb-b", ("q", "fail"))
        pair = compare.compare(a, b)
        self.assertEqual((pair.base_scorecard_ids, pair.parents()), ([], [a.id, b.id]))
        # A pooled comparison stored before the lists existed joined the ids with commas.
        old = dataclasses.replace(compare.pool([a], [b]), base_scorecard_id=f"{a.id},x", base_scorecard_ids=[],
                                  candidate_scorecard_ids=[])
        root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, ignore_errors=True)
        st = Store(root, "p")
        for c in (pair, old):
            st.write_comparison(c)
            self.assertEqual(st.comparison(c.id).id, c.id)

    def test_refuses_two_models_on_one_side_and_a_scorecard_named_twice(self):
        a = self.card("sb-a", ("q", "pass"))
        with self.assertRaises(compare.CompareRefused) as e:
            compare.pool([a, self.card("sb-x", ("q", "fail"))], [self.card("sb-b", ("q", "pass"))])
        self.assertIn("the base scorecards measured 2 subjects", str(e.exception))
        with self.assertRaises(compare.CompareRefused) as e:
            compare.pool([a], [a])
        self.assertIn("is named twice", str(e.exception))


if __name__ == "__main__":
    unittest.main()
