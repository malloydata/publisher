"""The stored facts: boxes/facts.derive and record.fill_facts, on made rows.

The three real records prove each fact against the history model (boxes/history_facts_test.py). They hold
no void, no override, no review, no second revision, no try in parts and no question a person asked: these
fixtures do."""
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import contextlib
import csv
import io
import json
import pathlib
import tempfile
import unittest

import fill_facts
import record
import record_io
import record_schema
from boxes import facts, golden_rules, pin_rules

WF, T = "wf1", "t"
AT = "2026-03-10T00:00:00+00:00"


def rows() -> dict[str, list[dict]]:
    """One quality run: a baseline check of two tries, try b measured in two parts; a third, voided run."""
    def m(run, side, **more):
        return {"run_id": run, "measurement_id": f"ms-{run}", "workflow_run_id": WF, "target": T, "kind": "quality",
                "instrument": "answer", "role": "baseline", "check_n": 1, "side": side, "status": "complete",
                "selection": "all", "started_at": "2026-03-09T10:00:00+00:00", "candidate_id": "", **more}

    def card(run):
        return {"scorecard_id": f"sc-{run}", "measurement_id": f"ms-{run}", "instrument": "answer", "target": T,
                "at": "2026-03-09T11:00:00+00:00", "workflow_run_id": WF}

    def v(run, qid, outcome, split="dev", group="found_right"):
        return {"scorecard_id": f"sc-{run}", "qid": qid, "instrument": "answer", "outcome": outcome, "split": split,
                "search_group": group, "retrieval": "complete", "target": T,
                "try_outcome": "right" if outcome == "pass" else "wrong"}
    return {
        "workflow": [{"workflow_run_id": WF, "target": T, "started_at": "2026-03-09T09:00:00+00:00"}],
        "step": [{"workflow_run_id": WF, "seq": 1, "event": "started", "at": "2026-03-09T09:00:00+00:00",
                  "task": "measure-quality", "kind": "measure_quality", "target": T},
                 {"workflow_run_id": WF, "seq": 1, "event": "ended", "at": "2026-03-09T12:00:00+00:00",
                  "task": "measure-quality", "kind": "measure_quality", "status": "done", "target": T}],
        "measurement": [m("a", "a"), m("b1", "b", slice="s1"), m("b2", "b", slice="s2"), m("x", "a", check_n=2)],
        "measurement_void": [{"run_id": "x", "workflow_run_id": WF, "target": T, "at": AT, "by": "ana", "why": "wrong model"}],
        "scorecard": [card("a"), card("b1"), card("b2"), card("x")],
        "verdict": [v("a", "q1", "pass", "holdout"), v("a", "q2", "fail"), v("a", "q3", "pass"),
                    v("b1", "q1", "pass", "holdout"), v("b1", "q2", "fail"), v("b2", "q3", "fail"),
                    v("x", "q1", "pass", "holdout")],
        # A person overrode q2 on try a: the judges said fail.
        "answer_override": [{"run_id": "a", "qid": "q2", "attempt": 0, "workflow_run_id": WF, "target": T, "at": AT,
                             "outcome": "pass", "reviewer": "ana", "reason": "the golden allows it",
                             "search_group": "found_right"}],
        "check": [{"workflow_run_id": WF, "target": T, "check_n": 1, "role": "baseline", "result": "valid", "cases": 3,
                   "passed_a": 3, "passed_b": 1, "at": AT}],
        # A golden at its second revision, waiting for review, and the review that accepted that revision.
        "golden": [{"target": T, "qid": "q1", "revision": 2, "status": "needs_review", "content_sha": "g2"},
                   {"target": T, "qid": "q2", "revision": 1, "status": "verified", "content_sha": "g1"}],
        "review": [{"target": T, "qid": "q1", "revision": 2, "decision": "accept", "reviewer": "ana", "at": AT,
                    "golden_sha": "g2"},
                   {"target": T, "qid": "q1", "revision": 1, "decision": "reject", "reviewer": "ana",
                    "at": "2026-03-01T00:00:00+00:00", "golden_sha": "g1"}],
        # People asked q1 in the week before the check.
        "case_ask": [{"target": T, "qid": "q1", "sample_id": "ls1", "first_seen": "2026-03-05T00:00:00+00:00",
                      "last_seen": "2026-03-08T00:00:00+00:00", "asks": 4, "users": 3}],
        "log_sample": [{"sample_id": "ls1", "target": T, "log_kind": "questions", "window_start": "2026-03-01T00:00:00+00:00",
                        "window_end": "2026-03-09T00:00:00+00:00", "asks": 40}],
    }


def derive(stored: dict[str, list[dict]]) -> dict:
    return facts.derive(lambda t: [{k: ("" if v is None else str(v).lower() if isinstance(v, bool) else str(v))
                                    for k, v in r.items()} for r in stored.get(t, [])], AT)


class TheRulesTheRecordsNeverExercise(unittest.TestCase):
    def setUp(self):
        self.got = derive(rows())

    def test_a_voided_measurement_is_marked_and_is_in_no_number(self):
        m = self.got["measurement"]
        self.assertEqual({k[0]: v["voided"] for k, v in m.items()}, {"a": False, "b1": False, "b2": False, "x": True})
        # Its check has no item: the voided run was its only try.
        self.assertEqual({k[0] for k in self.got["check_item"]}, {f"{WF}|1"})

    def test_an_override_replaces_the_judges_outcome_in_every_count(self):
        v = self.got["verdict"]
        self.assertEqual(v[("sc-a", "q2")], {"outcome_now": "pass", "overridden_by": "ana"})
        self.assertEqual(v[("sc-b1", "q2")], {"outcome_now": "fail", "overridden_by": None})
        self.assertEqual(self.got["scorecard"][("sc-a",)]["passed"], 3)  # q1, q3, and q2 as the person decided

    def test_a_try_in_parts_is_one_try(self):
        m = self.got["measurement"]
        self.assertEqual(m[("b1",)]["try_key"], m[("b2",)]["try_key"])
        items = {k[1]: (v["tries"], v["right_tries"], v["reading"]) for k, v in self.got["check_item"].items()}
        # q1 right on both tries; q2 right on a (overridden) and wrong on b; q3 right on a and wrong on b's part 2.
        self.assertEqual(items, {"q1": (2, 2, "every"), "q2": (2, 1, "some"), "q3": (2, 1, "some")})
        self.assertEqual({c: self.got["check"][(WF, "1")][c] for c in ("right_every", "right_some", "right_none", "no_reading")},
                         {"right_every": 1, "right_some": 2, "right_none": 0, "no_reading": 0})
        w = self.got["workflow"][(WF,)]
        self.assertEqual((w["quality_right_every"], w["quality_right_some"], w["quality_low"], w["quality_high"],
                          w["checks_valid"], w["workflows_done"]), (1, 2, 1, 3, 1, 1))

    def test_a_review_settles_the_revision_it_saw(self):
        """A golden row holds no stored fact (the set seals it by its content): its status after review is
        the rule, read where it is needed."""
        stored = rows()
        g = {r["qid"]: r for r in stored["golden"]}
        self.assertEqual(golden_rules.effective_status(g["q1"], stored["review"]), "verified")
        self.assertEqual(golden_rules.effective_status(g["q2"], stored["review"]), "verified")
        # Without the review of revision 2, the older review of revision 1 does not settle it.
        self.assertEqual(golden_rules.effective_status(g["q1"], stored["review"][1:]), "needs_review")
        self.assertNotIn("golden", self.got)
        self.assertNotIn("case", self.got)

    def test_a_question_a_person_asked(self):
        c = self.got["check"][(WF, "1")]
        self.assertEqual((c["recent_n"], c["recent_passed"]), (1, 1))  # q1, held out, right on every try
        self.assertEqual((c["recent_low"], c["recent_high"]), facts.score_rules.wilson(1, 1))

    def test_a_check_with_no_check_row_still_has_its_questions(self):
        """A run can stop after a check's tries and before the check is written (FeederWatch paid run 10,
        check 2). The model groups a check from its tries (quality_try_rows), not from the check row, and
        shows it, so its items are stored too. Its counts have no row to go on."""
        stored = rows()
        stored["measurement"] += [{**stored["measurement"][0], "run_id": f"c{s}", "measurement_id": f"ms-c{s}",
                                   "check_n": 3, "side": s, "role": "candidate"} for s in "ab"]
        stored["scorecard"] += [{"scorecard_id": f"sc-c{s}", "measurement_id": f"ms-c{s}", "instrument": "answer",
                                 "at": "2026-03-09T11:00:00+00:00", "workflow_run_id": WF} for s in "ab"]
        stored["verdict"] += [{"scorecard_id": f"sc-c{s}", "qid": "q3", "instrument": "answer", "outcome": "pass",
                               "split": "dev"} for s in "ab"]
        got = derive(stored)
        self.assertEqual({k[1]: v["reading"] for k, v in got["check_item"].items() if k[0] == f"{WF}|3"}, {"q3": "every"})
        self.assertNotIn((WF, "3"), got["check"])

    def test_a_measurement_stored_after_the_run_ended_is_not_the_runs(self):
        stored = rows()
        stored["measurement"].append({**stored["measurement"][0], "run_id": "late", "measurement_id": "ms-late",
                                      "started_at": "2026-03-11T00:00:00+00:00", "check_n": 1, "side": "a"})
        stored["scorecard"].append({"scorecard_id": "sc-late", "measurement_id": "ms-late", "instrument": "answer",
                                    "at": "2026-03-11T01:00:00+00:00"})
        stored["verdict"].append({"scorecard_id": "sc-late", "qid": "q1", "instrument": "answer", "outcome": "fail"})
        got = derive(stored)
        self.assertEqual(got["measurement"][("late",)]["made_by"], "after_run")
        self.assertEqual(got["check_item"][(f"{WF}|1", "q1")]["reading"], "every")  # it is no try of the check


class Fill(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.out = pathlib.Path(self.tmp.name) / "opt"
        with contextlib.redirect_stdout(io.StringIO()):
            for table, stored in rows().items():
                record_io.write(self.out, table, "one", stored)

    def fill(self, *args: str) -> tuple[int, str]:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(buf):
            rc = fill_facts.main([str(self.out), *args])
        return rc, buf.getvalue()

    def test_the_facts_are_written_on_the_rows_that_own_them_with_the_rules_that_made_them(self):
        rc, said = self.fill()
        self.assertEqual(rc, 0, said)
        (check,) = record_io.read_rows(self.out, "check")
        self.assertEqual((check["right_every"], check["right_some"], check["passed_a"]), ("1", "2", "3"))
        self.assertEqual(check["fact_rules"], "compare_rules.check_reading=1,score_rules.recently_asked=1")
        m = {r["run_id"]: r for r in record_io.read_rows(self.out, "measurement")}
        self.assertEqual((m["x"]["voided"], m["a"]["voided"], m["a"]["scorecard_id"], m["a"]["made_by"]),
                         ("true", "false", "sc-a", "run"))
        self.assertEqual(len(record_io.read_rows(self.out, "check_item")), 3)
        # The row's own batch was written again: no second batch shadows a later write by its writer.
        self.assertEqual(sorted(f.name for f in self.out.glob("opt_measurement__*")), ["opt_measurement__one.csv"])
        # A second fill changes nothing.
        self.assertIn("nothing to change", self.fill()[1])

    def test_a_rule_that_changed_is_run_again(self):
        self.fill()
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(self.out, "review", "one", [r for r in rows()["review"] if r["revision"] == 1])
            record_io.write(self.out, "answer_override", "one", [{**rows()["answer_override"][0], "outcome": "fail"}])
        rc, said = self.fill()
        self.assertIn("check row", said)
        (check,) = record_io.read_rows(self.out, "check")
        self.assertEqual((check["right_every"], check["right_some"], check["right_none"]), ("1", "1", "1"))

    def test_a_whole_record_is_written_to_another_folder(self):
        to = pathlib.Path(self.tmp.name) / "rebuilt"
        rc, said = self.fill("--to", str(to))
        self.assertEqual(rc, 0, said)
        self.assertEqual(record_io.read_rows(self.out, "check")[0]["right_every"], "")  # the record itself is untouched
        self.assertEqual(record_io.read_rows(to, "check")[0]["right_every"], "1")
        self.assertEqual({t: len(record_io.read_rows(to, t)) for t in ("verdict", "golden", "step")},
                         {"verdict": 7, "golden": 2, "step": 2})
        self.assertEqual(record_io.read_rows(to, "golden"), record_io.read_rows(self.out, "golden"))  # the set is as it was
        rc, said = self.fill("--to", str(to))
        self.assertEqual(rc, 2)
        self.assertIn("Fix: name a new folder", said)

    def test_a_folder_that_is_not_there_is_refused(self):
        buf = io.StringIO()
        with contextlib.redirect_stderr(buf):
            self.assertEqual(fill_facts.main([str(self.out / "nothing")]), 2)
        self.assertIn("Fix:", buf.getvalue())


if __name__ == "__main__":
    unittest.main()


class FactsThatSpanRuns(unittest.TestCase):
    """The coordinator's ruling (2026-12-17): a fact that spans runs is never worked out from a folder that holds
    only one run of its target. A hosted run's out folder holds its own run; its change number is left for the
    whole record, said so, and never written wrong."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def kept(self, out: pathlib.Path, n: int, origin: str) -> None:
        wf, at = f"w{n}", f"2026-03-0{n}T10:00:00+00:00"
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(out, "workflow", wf, [{"workflow_run_id": wf, "target": T, "origin": origin, "started_at": at}])
            record_io.write(out, "candidate", wf, [{"candidate_id": f"{wf}_c1", "workflow_run_id": wf, "target": T,
                                                 "kind": "quality", "n": 1}])
            record_io.write(out, "candidate_event", wf, [{"candidate_id": f"{wf}_c1", "workflow_run_id": wf, "target": T,
                                                       "at": at, "event": "kept", "reason": "keep_rule_held"}])

    def test_a_folder_holding_one_run_of_two_writes_no_change_number_and_says_so(self):
        whole, one = (pathlib.Path(self.tmp.name) / x for x in ("whole", "one"))
        for n in (1, 2):
            self.kept(whole, n, "hosted")
        self.kept(one, 2, "hosted")   # the second run's own folder: the first run's kept change is not in it
        with contextlib.redirect_stdout(io.StringIO()):
            record.fill_facts(whole)
            record.write_facts(type("A", (), {"out": one})())
        (c,) = record_io.read_rows(one, "candidate")
        # Its own facts are written; its change number, which needs the first run, is not: it would read 1, not 2.
        self.assertEqual((c["status"], c["kept"], c["change_n"]), ("kept", "true", ""))
        self.assertIn("decide_rules.kept_changes=pending", c["fact_rules"])
        (w,) = record_io.read_rows(one, "workflow")
        self.assertEqual(w["facts_pending"], "true")
        # Over the whole record the same change is number 2, and nothing is pending.
        got = {r["candidate_id"]: r for r in record_io.read_rows(whole, "candidate")}
        self.assertEqual((got["w1_c1"]["change_n"], got["w2_c1"]["change_n"]), ("1", "2"))
        self.assertNotIn("pending", got["w2_c1"]["fact_rules"])
        self.assertEqual({r["facts_pending"] for r in record_io.read_rows(whole, "workflow")}, {"false"})


class ReviewedRules(unittest.TestCase):
    """What a review of the facts found (PR #2686): each case a record can hold and the three real ones do not."""

    def change(self, **more) -> dict[str, list[dict]]:
        """A quality change: a baseline try (run a) and the change's own try (run k), both right on q1."""
        def m(run, role, cid, n):
            return {"run_id": run, "measurement_id": f"ms-{run}", "workflow_run_id": WF, "target": T, "kind": "quality",
                    "instrument": "answer", "role": role, "check_n": n, "side": "a", "status": "complete",
                    "selection": "all", "started_at": f"2026-03-09T1{n}:00:00+00:00", "candidate_id": cid}
        got = {
            "workflow": [{"workflow_run_id": WF, "target": T, "started_at": "2026-03-09T09:00:00+00:00"}],
            "measurement": [m("a", "baseline", "", 1), m("k", "candidate", f"{WF}_c1", 2)],
            "scorecard": [{"scorecard_id": f"sc-{r}", "measurement_id": f"ms-{r}", "instrument": "answer", "target": T,
                           "at": AT, "workflow_run_id": WF} for r in ("a", "k")],
            "verdict": [{"scorecard_id": f"sc-{r}", "qid": "q1", "instrument": "answer", "outcome": "pass",
                         "split": "dev", "target": T, "try_outcome": "right"} for r in ("a", "k")],
            "candidate": [{"candidate_id": f"{WF}_c1", "workflow_run_id": WF, "target": T, "kind": "quality", "n": 1}],
            "candidate_run": [{"candidate_id": f"{WF}_c1", "role": role, "run_id": r, "workflow_run_id": WF, "target": T}
                              for role, r in (("baseline", "a"), ("candidate", "k"))],
        }
        return {**got, **more}

    def candidate(self, stored: dict) -> dict:
        return derive(stored)["candidate"][(f"{WF}_c1",)]

    def test_a_changes_written_routes_are_stored_by_the_one_rule_and_a_same_second_tie_takes_the_smallest_id(self):
        """pin_rules.change_routes, stored as a candidate_route row (the check_item table): the newest Routes value the
        change's own run stored for a model version the change was measured on, per question it wrote routes for. Two Subjects' routes stored in
        the same second (one written with Z, one with +00:00) tie: the smallest routes_id wins, in the rule and in
        what is stored. The baseline's model version is never the change's."""
        stored = self.change()
        stored["candidate"] = [{**stored["candidate"][0], "routes_written": "q1,q2"}]
        subject = {"a": "s-base", "k": "s1"}
        stored["measurement"] = [{**m, "subject_id": subject[m["run_id"]]} for m in stored["measurement"]] + [
            {**stored["measurement"][1], "run_id": "k2", "measurement_id": "ms-k2", "role": "confirm",
             "subject_id": "s2"}]
        own = {"workflow_run_id": WF}
        stored["routes"] = [{"routes_id": "rt-b", "subject_id": "s1", "at": "2026-03-10T05:00:00+00:00", **own},
                            {"routes_id": "rt-a", "subject_id": "s2", "at": "2026-03-10T05:00:00Z", **own},
                            {"routes_id": "rt-old", "subject_id": "s1", "at": "2026-03-01T00:00:00+00:00", **own},
                            {"routes_id": "rt-base", "subject_id": "s-base", "at": "2026-03-11T00:00:00+00:00", **own},
                            # A later run wrote routes for the change's own model version: not the ones written for
                            # its edit, and never its fact, though they are the newest.
                            {"routes_id": "rt-later", "subject_id": "s1", "at": "2026-03-20T00:00:00+00:00",
                             "workflow_run_id": "wf-later"}]
        stored["route"] = [{"routes_id": r, "qid": q, "seq": 1} for r, q in (
            ("rt-b", "q1"), ("rt-b", "q2"), ("rt-a", "q1"), ("rt-old", "q2"), ("rt-base", "q1"), ("rt-base", "q2"),
            ("rt-later", "q1"), ("rt-later", "q2"))]
        rule = pin_rules.change_routes(stored["candidate"], stored["measurement"], stored["routes"], stored["route"])
        self.assertEqual(rule, {(f"{WF}_c1", "q1"): "rt-a", (f"{WF}_c1", "q2"): "rt-b"})
        got = derive(stored)[facts.CANDIDATE_ROUTE[0]]
        self.assertEqual({k: r["routes_id"] for k, r in got.items()}, rule)
        # Filled into a folder, the rows are stored as their own kind of the check_item table, with their rule.
        out = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(lambda: __import__("shutil").rmtree(out, ignore_errors=True))
        with contextlib.redirect_stdout(io.StringIO()):
            for t, rows_ in stored.items():
                record_io.write(out, t, "fx", rows_)
            record.fill_facts(out)
        rows_ = record_io.read_rows(out, facts.CANDIDATE_ROUTE[0])
        self.assertEqual({(r["candidate_id"], r["qid"]): r["routes_id"] for r in rows_}, rule)
        self.assertEqual({r["fact_rules"] for r in rows_}, {f"pin_rules.change_routes={pin_rules.CHANGE_ROUTES_VERSION}"})

    def test_routes_equal_to_an_earlier_runs_are_read_not_stored_and_still_the_changes(self):
        """R stores no Routes value the record already holds under the same id: a change whose routes equal an earlier
        run's stores none, and its Scorecard reads that one. That is the change's routes, from its run's own rows."""
        stored = self.change()
        stored["candidate"] = [{**stored["candidate"][0], "routes_written": "q1"}]
        stored["measurement"] = [{**m, "subject_id": "s1"} for m in stored["measurement"]]
        stored["scorecard"] = [{**sc, "routes_id": "rt-x" if sc["scorecard_id"] == "sc-k" else None}
                               for sc in stored["scorecard"]]
        stored["routes"] = [{"routes_id": "rt-x", "subject_id": "s1", "at": "2026-03-01T00:00:00+00:00",
                             "workflow_run_id": "wf-earlier"}]
        stored["route"] = [{"routes_id": "rt-x", "qid": "q1", "seq": 1, "workflow_run_id": "wf-earlier"}]
        rule = pin_rules.change_routes(stored["candidate"], stored["measurement"], stored["routes"], stored["route"],
                                       stored["scorecard"])
        self.assertEqual(rule, {(f"{WF}_c1", "q1"): "rt-x"})
        self.assertEqual({k: r["routes_id"] for k, r in derive(stored)[facts.CANDIDATE_ROUTE[0]].items()}, rule)

    def test_routes_stand_in_only_for_the_same_question_with_the_same_golden(self):
        """A Scorecard whose Routes value is not stored read the newest of its model version: another set's under the
        same id, or ones checked against a golden repaired since. The Quality page then showed them as its own."""
        def read(question="How many?", golden="g1", scored="g1", workloads=("wl-set", "wl-one")):
            stored = self.change()
            stored["scorecard"] = [{**c, "routes_id": "rt-gone", "subject_id": "s1", "workload_id": "wl-one"}
                                   for c in stored["scorecard"]]
            stored["verdict"] = [{**v, "golden_sha": scored} for v in stored["verdict"]]
            stored["routes"] = [{"routes_id": "rt-a", "subject_id": "s1", "workload_id": "wl-set", "at": AT}]
            stored["route"] = [{"routes_id": "rt-a", "qid": q, "seq": 1, "golden_sha": golden} for q in ("q1", "q2")]
            asks = {"wl-set": [("q1", question, ["a"]), ("q2", "Which?", [])], "wl-one": [("q1", "How many?", [])]}
            stored["workload_item"] = [{"workload_id": w, "qid": q, "item_json": json.dumps(
                {"qid": q, "question": text, "split": "dev", "tags": tags})} for w in workloads for q, text, tags in asks[w]]
            return derive(stored)["measurement"][("k",)]["routes_id"]
        # The run asked one question of the set the routes were written for: they are its routes.
        self.assertEqual(read(), "rt-a")
        self.assertIsNone(read(question="Another set's q1?"))
        self.assertIsNone(read(golden="g0"))
        self.assertIsNone(read(golden="", scored=""))
        self.assertIsNone(read(workloads=("wl-one",)))

    def test_a_hosted_fill_writes_the_routes_its_own_scorecard_read(self):
        """A run's own folder holds the Routes value its Scorecard read: that routes_id needs no other run and is
        written. Only the fallback to the Subject's newest routes, which may be another run's, waits for the whole
        record."""
        stored = self.change(
            scorecard=[{"scorecard_id": "sc-a", "measurement_id": "ms-a", "instrument": "answer", "target": T,
                        "at": AT, "workflow_run_id": WF, "routes_id": "rt-a", "subject_id": "s1"},
                       {"scorecard_id": "sc-k", "measurement_id": "ms-k", "instrument": "answer", "target": T,
                        "at": AT, "workflow_run_id": WF, "routes_id": "rt-gone", "subject_id": "s1"}],
            routes=[{"routes_id": "rt-a", "subject_id": "s1", "at": AT}])
        got = facts.within_run(derive(stored))
        self.assertEqual(got["measurement"][("a",)].get("routes_id"), "rt-a")
        # Run k's own routes are not stored: the Subject's newest stand in, and that spans runs.
        self.assertNotIn("routes_id", got["measurement"][("k",)])
        self.assertTrue(got["measurement"][("k",)]["facts_pending"])
        self.assertNotIn(facts.OWN_ROUTES, got)
        # Filled from that folder, the row says the routes rule's version where it wrote the routes, and pending
        # only where it left the fallback for a fill over the whole record.
        out = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(lambda: __import__("shutil").rmtree(out, ignore_errors=True))
        with contextlib.redirect_stdout(io.StringIO()):
            for t, rows_ in stored.items():
                record_io.write(out, t, "fx", rows_)
            record.fill_facts(out, whole=False)
        rules = {r["run_id"]: r["fact_rules"].split(",") for r in record_io.read_rows(out, "measurement")}
        self.assertIn(f"pin_rules.routes_read={pin_rules.ROUTES_OF_VERSION}", rules["a"])
        self.assertIn("pin_rules.routes_read=pending", rules["k"])
        self.assertIn("decide_rules.measured_change=pending", rules["a"])

    def test_a_persons_override_of_a_right_answer_counts_in_the_changes_effect(self):
        self.assertEqual(self.candidate(self.change())["effect_after"], 1)
        over = {"run_id": "k", "qid": "q1", "workflow_run_id": WF, "target": T, "at": AT, "outcome": "fail",
                "try_outcome": "wrong", "reviewer": "ana", "reason": "the golden says otherwise"}
        self.assertEqual(self.candidate(self.change(answer_override=[{**over, "attempt": 0}]))["effect_after"], 0)
        # An override of another attempt is not the verdict's, which is attempt 0.
        got = derive(self.change(answer_override=[{**over, "attempt": 1}]))
        self.assertEqual((got["candidate"][(f"{WF}_c1",)]["effect_after"], got["verdict"][("sc-k", "q1")]["outcome_now"]),
                         (1, "pass"))

    def test_a_keep_and_a_drop_in_one_second_are_read_in_one_order(self):
        e = {"candidate_id": f"{WF}_c1", "workflow_run_id": WF, "target": T, "at": AT}
        # The drop is stored (and read) first: the keep at search and the drop at the answer check share a second.
        got = self.candidate(self.change(candidate_event=[{**e, "event": "dropped", "reason": "answer_check_lost"},
                                                          {**e, "event": "kept", "reason": "search_gain_held"}]))
        self.assertEqual((got["status"], got["last_event"], got["kept"]), ("dropped", "dropped", False))

    def test_a_fact_the_rules_no_longer_give_is_emptied(self):
        with tempfile.TemporaryDirectory() as d:
            out = pathlib.Path(d)
            with contextlib.redirect_stdout(io.StringIO()):
                for table, stored in self.change().items():
                    record_io.write(out, table, "one", stored)
                record.fill_facts(out)
                self.assertEqual(record_io.read_rows(out, "candidate")[0]["effect_after"], "1")
                # Every try of the change is voided: it has no effect any more, not the one an earlier fill wrote.
                record_io.write(out, "measurement_void", "one", [{"run_id": "k", "workflow_run_id": WF, "target": T,
                                                               "at": AT, "by": "ana", "why": "wrong model"}])
                record.fill_facts(out)
            (c,) = record_io.read_rows(out, "candidate")
            self.assertEqual((c["effect_kind"], c["effect_after"], c["candidate_out_of"]), ("", "", ""))

    def test_only_the_row_a_key_is_read_from_is_filled(self):
        with tempfile.TemporaryDirectory() as d:
            out = pathlib.Path(d)
            with contextlib.redirect_stdout(io.StringIO()):
                for table, stored in self.change().items():
                    record_io.write(out, table, "one", stored)
                w = self.change()["workflow"][0]
                record_io.write(out, "workflow", f"{WF}_row1", [{**w, "caveat": "old"}])
                record_io.write(out, "workflow", f"{WF}_row2", [{**w, "caveat": "new"}])
                older = {f.name: f.read_bytes() for f in out.glob("opt_workflow__*.csv") if "row2" not in f.name}
                record.fill_facts(out)
            # The older batches are as they were; the newest holds the facts and the newest caveat.
            self.assertEqual({f.name: f.read_bytes() for f in out.glob("opt_workflow__*.csv") if f.name in older}, older)
            (row,) = record_io.read_rows(out, "workflow")
            self.assertEqual((row["caveat"], row["facts_pending"]), ("new", "false"))


class LatencyBase(unittest.TestCase):
    """A latency change whose confirm was compared with its own baseline (no side base): its effect's `before` is a
    baseline replay that counts, the newest by its start."""

    def change(self, baselines: list[tuple[str, str, float]], voided: tuple[str, ...] = ()) -> dict:
        """Baseline replays (label, start, total ms), then the confirm `l-wf1-99`, compared with the first baseline."""
        def m(run, role, at, cid=""):
            return {"run_id": run, "measurement_id": f"ms-{run}", "workflow_run_id": WF, "target": T, "kind": "latency",
                    "instrument": "replay", "role": role, "status": "complete", "started_at": at, "candidate_id": cid}

        def card(run, total):
            return {"scorecard_id": f"sc-{run}", "measurement_id": f"ms-{run}", "instrument": "replay", "target": T,
                    "at": AT, "workflow_run_id": WF,
                    "totals_json": f'{{"p50_ms": {total / 4}, "p95_ms": {total / 2}, "total_ms": {total}}}'}
        cid, confirm = f"{WF}_c1", "l-wf1-99"
        runs = [(r, "baseline", at, total) for r, at, total in baselines] + [(confirm, "confirm", "2026-03-09T23:00:00+00:00", 300.0)]
        return {
            "workflow": [{"workflow_run_id": WF, "target": T, "started_at": "2026-03-09T09:00:00+00:00"}],
            "measurement": [m(r, role, at, cid if role == "confirm" else "") for r, role, at, _ in runs],
            "scorecard": [card(r, total) for r, _, _, total in runs],
            "measurement_item": [{"run_id": confirm, "qid": "w1", "median_ms": 300, "served_from": "storage"}],
            "measurement_void": [{"run_id": r, "workflow_run_id": WF, "target": T, "at": AT, "by": "ana",
                                  "why": "wrong model"} for r in voided],
            "candidate": [{"candidate_id": cid, "workflow_run_id": WF, "target": T, "kind": "latency", "n": 1}],
            "candidate_run": [{"candidate_id": cid, "role": role, "run_id": r, "workflow_run_id": WF, "target": T}
                              for r, role, _, _ in runs],
            "comparison": [{"comparison_id": "cp1", "instrument": "replay", "workflow_run_id": WF, "candidate_run_id": confirm,
                            "base_run_id": baselines[0][0], "base_kind": "baseline", "at": AT}],
        }

    def before(self, stored: dict) -> tuple:
        c = derive(stored)["candidate"][(f"{WF}_c1",)]
        return c["effect_before"], c["effect_after"], c["baseline_run_id"]

    def test_a_voided_baseline_is_not_the_before(self):
        got = self.before(self.change([("l-wf1-1", "2026-03-09T10:00:00+00:00", 500.0),
                                       ("l-wf1-2", "2026-03-09T11:00:00+00:00", 900.0)], voided=("l-wf1-2",)))
        self.assertEqual(got, (500.0, 300.0, None))

    def test_the_newest_baseline_is_read_by_its_start_not_its_label(self):
        got = self.before(self.change([("l-wf1-9", "2026-03-09T10:00:00+00:00", 500.0),
                                       ("l-wf1-10", "2026-03-09T11:00:00+00:00", 700.0)]))
        self.assertEqual(got, (700.0, 300.0, None))

    def test_a_voided_side_base_is_not_the_before(self):
        """The confirm was compared with a replay beside it, which a person then voided: the comparison still names
        it, and the before is the change's own baseline that counts."""
        stored = self.change([("l-wf1-1", "2026-03-09T10:00:00+00:00", 500.0),
                              ("l-wf1-2", "2026-03-09T22:00:00+00:00", 900.0)], voided=("l-wf1-2",))
        stored["comparison"][0].update(base_run_id="l-wf1-2", base_kind="beside")
        self.assertEqual(self.before(stored), (500.0, 300.0, "l-wf1-2"))


class PartOfTheRecord(unittest.TestCase):
    """A folder that holds part of the target's record (PR #2686 review)."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def test_the_command_fills_a_runs_own_folder_with_its_cross_run_facts_pending(self):
        one = pathlib.Path(self.tmp.name) / "one"
        FactsThatSpanRuns.kept(None, one, 2, "hosted")
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(fill_facts.main([str(one), "--run-only"]), 0)
        (c,) = record_io.read_rows(one, "candidate")
        self.assertEqual((c["kept"], c["change_n"]), ("true", ""))
        self.assertEqual(record_io.read_rows(one, "workflow")[0]["facts_pending"], "true")

    def test_two_local_runs_written_to_two_folders_are_numbered_across_the_store(self):
        import shutil
        if not (shutil.which("duckdb") or shutil.which("uv")):
            self.skipTest("no DuckDB CLI or uv: the local store is Parquet")
        store = pathlib.Path(self.tmp.name) / "store"
        for n in (1, 2):
            out = pathlib.Path(self.tmp.name) / f"out{n}"
            FactsThatSpanRuns.kept(None, out, n, "local")
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                record.write_facts(type("A", (), {"out": out})())   # the run's own folder: its change is number 1
                record.local_load(store, sorted(out.glob(f"{record_schema.PREFIX}*.csv"), key=record_io.name_order), out)
        got = {r["candidate_id"]: r["change_n"] for r in record_io.read_rows(store, "candidate")}
        self.assertEqual(got, {"w1_c1": "1", "w2_c1": "2"})

    def test_a_hosted_run_reads_no_stored_record_when_its_step_ends(self):
        """A hosted run fills its own rows only. With its step ended and a [truth] server named, R still reads no
        stored record (that read copied other runs' rows, verdicts included, into the out folder and wrote them
        back), and the facts that span runs stay pending (PR #2758 review)."""
        import json
        from unittest import mock
        root = pathlib.Path(self.tmp.name)
        out, sset = root / "out", root / "set"
        FactsThatSpanRuns.kept(None, out, 2, "hosted")
        (out / "state.json").write_text(json.dumps({"workflow": "w2", "target": T, "step": None}))
        sset.mkdir()
        (sset / "eval.toml").write_text('[truth]\nenvironment = "e"\npublisher = "http://127.0.0.1:9"\n')
        queries: list[str] = []
        with mock.patch.object(record.publisher_rest, "query", lambda *q, **k: queries.append(q) or []), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            record.write_facts(type("A", (), {"out": out, "set_dir": sset})())
        self.assertEqual(queries, [])
        (c,) = record_io.read_rows(out, "candidate")
        self.assertEqual((c["kept"], c["change_n"]), ("true", ""))
        self.assertEqual(record_io.read_rows(out, "workflow")[0]["facts_pending"], "true")

    def test_a_resumed_run_writes_the_facts_of_the_rows_its_resume_fetched(self):
        """A run resumed on a new computer holds the rows it stored before only as the rows its resume fetched.
        Its row's facts change when its step ends there, so the row is written again (found 2026-12-18: the run
        read back with no end, no checks and facts pending). The rows are fetched into the out folder
        (`<out>/rows`, as a host's fetch puts them, as JSONL or as R's CSV batches) or into the folder
        `R begin --resume --rows` named. A row of another run among them is never written: its run owns it."""
        import json
        import shutil
        for layout in ("jsonl in out", "csv in out", "own folder"):
            with self.subTest(fetched=layout):
                root = pathlib.Path(self.tmp.name) / layout.replace(" ", "_")
                before, out = root / "before", root / "out"
                fetched = root / "rows" if layout == "own folder" else out / "rows"
                started = {"workflow_run_id": "w1", "target": T, "seq": 1, "task": "measure-quality",
                           "kind": "measure_quality", "command": False}
                with contextlib.redirect_stdout(io.StringIO()):
                    for wf in ("w0", "w1"):
                        record_io.write(before, "workflow", wf, [{"workflow_run_id": wf, "target": T, "origin": "hosted",
                                                               "started_at": "2026-03-01T10:00:00+00:00"}])
                    record_io.write(before, "step", "w1_1_b", [{**started, "event": "started", "at": "2026-03-01T10:00:00+00:00"}])
                fetched.mkdir(parents=True)
                if layout == "csv in out":
                    for f in before.glob(f"{record_schema.PREFIX}*.csv"):
                        shutil.copy2(f, fetched / f.name)
                else:
                    for t in ("workflow", "workflow_event"):
                        (fetched / f"{t}.jsonl").write_text("".join(json.dumps(r) + "\n" for r in record_io.stored_rows_of(before, t)))
                out.mkdir(parents=True, exist_ok=True)
                (out / "state.json").write_text(json.dumps({"workflow": "w1", "target": T, "rows_dir": str(fetched)}))
                printed = io.StringIO()
                with contextlib.redirect_stdout(printed):
                    record_io.write(out, "step", "w1_1_e", [{**started, "event": "ended", "status": "done",
                                                         "at": "2026-03-01T11:00:00+00:00"}])
                    record.write_facts(type("A", (), {"out": out})())
                w = {r["workflow_run_id"]: r for r in record_io.read_rows(out, "workflow")}["w1"]
                self.assertEqual((w["ended_at"], w["workflows_done"], w["steps_running"], w["facts_pending"]),
                                 ("2026-03-01T11:00:00+00:00", "1", "0", "true"))
                # In a batch of its own, printed to load, holding this run's row and no other run's.
                name = record_io.table_name("workflow", record.FACTS_BATCH + "1")
                self.assertIn(name, printed.getvalue())
                with (out / f"{name}.csv").open(newline="") as fh:
                    self.assertEqual([r["workflow_run_id"] for r in csv.DictReader(fh)], ["w1"])
                # It sorts before every other batch of its table: the run's next write of its row is read after it.
                with contextlib.redirect_stdout(io.StringIO()):
                    record_io.write(out, "workflow", "w1", [{"workflow_run_id": "w1", "target": T, "origin": "hosted",
                                                          "started_at": "2026-03-01T10:00:00+00:00",
                                                          "caveat": "written after the fill"}])
                self.assertEqual(sorted(out.glob(f"{record_schema.PREFIX}workflow__*.csv"), key=record_io.name_order)[0].stem, name)
                w = {r["workflow_run_id"]: r for r in record_io.read_rows(out, "workflow")}["w1"]
                self.assertEqual(w["caveat"], "written after the fill")
