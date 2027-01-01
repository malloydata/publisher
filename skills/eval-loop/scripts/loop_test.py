#!/usr/bin/env python3
"""The rules of the evaluation loop, its honesty guards, and that it goes on from saved rows. Stdlib only, no server and no
agent. What an agent does with it is not tested here: that takes a real run.

  python3 -m unittest loop_test
"""
from __future__ import annotations

import ast
import hashlib
import io
import json
import math
import os
import pathlib
import random
import shutil
import sys
import subprocess
import tempfile
import time
import tokenize
import unittest
from typing import Any
from unittest import mock

import loop
import loop_agents
import loop_golden
import loop_host_local
import loop_judge
import loop_core as core

WHY_MISSED = loop_judge.why_missed


def setUpModule() -> None:
    """The judge step asks an agent why a field is missing. No test here starts one."""
    patch = mock.patch.object(loop_judge, "why_missed", lambda q, fields, *a: (", ".join(f"{x}: NOT-RETURNED" for x in fields), 0.0, ""))
    patch.start()
    unittest.addModuleCleanup(patch.stop)


R3, W3, R2, N3 = (3, 0, 3), (0, 3, 3), (2, 1, 3), (0, 0, 3)


def split(*qids: str, holdout: tuple[str, ...] = ()) -> dict[str, str]:
    return {**{q: "working" for q in qids}, **{q: "holdout" for q in holdout}}


def golden(value: Any = None, query: str | None = None, **notes: Any) -> dict[str, Any]:
    return {"golden_value": json.dumps(value), "golden_query": query, "scoring_notes": json.dumps(notes), "version": 1}


class OldPython(unittest.TestCase):
    FILES = ("loop.py", "loop_core.py", "loop_agents.py", "loop_judge.py", "loop_golden.py", "loop_host_local.py", "publisher_client.py",
             "loop_speed.py", "loop_tables.py", "boxes/same_rows.py")

    @unittest.skipIf(sys.version_info < (3, 12), "an older Python that got this far parsed them all")
    def test_it_runs_on_python_3_11(self):
        """The newer ways to write an f-string (its own quote, a backslash or a new line inside the braces) do not
        parse on 3.11, and nothing in a newer Python objects to them."""
        for name in self.FILES:
            text = (pathlib.Path(loop.__file__).parent / name).read_text()
            ast.parse(text, name, feature_version=(3, 11))
            open_quotes: list[str] = []
            for t in tokenize.generate_tokens(io.StringIO(text).readline):
                quote = t.string.lstrip("rRbBfFuU")
                if open_quotes and t.type in (tokenize.STRING, tokenize.FSTRING_START, tokenize.NL, tokenize.COMMENT):
                    bad = "\\" in t.string or t.type == tokenize.COMMENT or (
                        len(open_quotes[-1]) == 1 if t.type == tokenize.NL else any(quote.startswith(q[0]) for q in open_quotes))
                    self.assertFalse(bad, f"{name}:{t.start[0]}: {t.string!r} inside an f-string")
                if t.type == tokenize.FSTRING_START:
                    open_quotes.append(quote)
                elif t.type == tokenize.FSTRING_END:
                    open_quotes.pop()


class Schema(unittest.TestCase):
    def test_every_table_is_read_with_its_key(self):
        s = core.schema()
        self.assertEqual((len(s), sum(len(t["columns"]) for t in s.values())), (14, 153))
        for name, t in s.items():
            self.assertLessEqual(set(t["key"]), set(t["columns"]), name)

    def test_a_question_has_one_golden_in_force(self):
        def g(version, status):
            return {"question_id": "a", "version": version, "status": status}
        self.assertEqual(core.current_goldens([g(1, "replaced"), g(2, "approved")])["a"]["version"], 2)
        with self.assertRaisesRegex(core.Stop, "two goldens in force"):
            core.current_goldens([g(1, "approved"), g(2, "approved")])


class DecideAnswers(unittest.TestCase):
    def decide(self, base, cand, aims=("a",), holdout=(), doubted=()):
        return core.decide_answers(split(*(q for q in base if q not in holdout), holdout=holdout), base, cand, list(aims), doubted)

    def test_how_one_question_counts(self):
        """Two tries of three either way. One is noise."""
        for before, after, way in ((R3, W3, "lost"), (R3, (1, 2, 3), "lost"), (R3, R2, "same"), (R2, W3, "lost"), (R2, R3, "same"),
                                   (W3, (1, 2, 3), "same"), (W3, R2, "gained"), ((1, 2, 3), R3, "gained"), (R3, N3, ""), (core.NONE, R3, "")):
            self.assertEqual(core.counted(before, after), way, (before, after))

    def test_a_try_with_no_right_or_wrong_makes_neither_a_gain_nor_a_loss(self):
        self.assertEqual(core.counted(R3, (1, 1, 2)), "same")
        self.assertEqual(core.counted((0, 2, 3), (2, 1, 3)), "same")
        self.assertEqual(core.tally([{"outcome": x} for x in ("right", None, "not_sure", "wrong")]), (1, 1, 3))

    def test_a_gain_with_nothing_lost_is_kept(self):
        got = self.decide({"a": W3, "b": R3}, {"a": R3, "b": R3})
        self.assertEqual((got["result"], got["gained"], got["lost"]), ("kept", 1, 0))

    def test_search_edits_stay_unless_the_answers_got_worse(self):
        """They gained on search already. The same tries drop an edit of the answer stage, which has to gain."""
        def both(base, cand, **more):
            given = split(*(q for q in base if q != "held"), holdout=("held",) if "held" in base else ())
            return [core.decide_answers(given, base, cand, ["a"], searched=x, **more)["result"] for x in (True, False)]
        self.assertEqual(both({"a": W3, "b": R3}, {"a": W3, "b": R3}), ["kept", "dropped"])                    # flat
        self.assertEqual(both({"a": W3, "b": R3}, {"a": R3, "b": W3}), ["kept", "dropped"])                    # one up, one down
        self.assertEqual(both({"a": W3, "b": R3}, {"a": W3, "b": W3}), ["dropped", "dropped"])
        for before, now, result in ((R2, N3, "waits"), (R2, core.NONE, "waits"), (W3, core.NONE, "kept"), (R2, (1, 0, 1), "kept")):
            self.assertEqual(both({"a": W3, "held": before}, {"a": W3, "held": now})[0], result, (before, now))      # no verdict is not flat
        self.assertEqual(both({"a": W3, "held": R3}, {"a": R3, "held": W3}), ["dropped", "dropped"])
        self.assertEqual(both({"a": W3, "b": R3}, {"a": W3, "b": R2}, again={"b": (2, 1, 3)}), ["dropped", "dropped"])      # a slip, asked again
        self.assertEqual(both({"a": W3, "b": R3}, {"a": W3, "b": R2}, again={"b": R3}), ["kept", "dropped"])

    def test_a_tie_is_dropped(self):
        self.assertEqual(self.decide({"a": W3, "b": R3}, {"a": R3, "b": W3})["result"], "dropped")

    def test_five_questions_that_fall_outweigh_one_that_rises(self):
        base, cand = {"a": W3, **{q: R2 for q in "bcdef"}}, {"a": R3, **{q: W3 for q in "bcdef"}}
        self.assertEqual(self.decide(base, cand)["result"], "dropped")

    def test_the_right_tries_must_rise_in_all(self):
        base, cand = {"a": (1, 2, 3), **{q: R3 for q in "bcd"}}, {"a": R3, **{q: R2 for q in "bcd"}}
        self.assertEqual(self.decide(base, cand)["result"], "dropped")

    def test_a_gain_only_where_it_did_not_aim_is_dropped(self):
        got = self.decide({"a": W3, "b": W3}, {"a": W3, "b": R3})
        self.assertEqual(got["result"], "dropped")
        self.assertIn("only 0 of the 1 it aimed at gained", got["reason"])

    def test_aiming_at_everything_does_not_help(self):
        base, cand = {q: W3 for q in "abc"}, {"a": R3, "b": W3, "c": W3}
        self.assertEqual(self.decide(base, cand, aims="abc")["result"], "dropped")
        self.assertEqual(self.decide(base, cand, aims="ab")["result"], "kept")

    def test_a_held_out_question_that_broke_drops_it_and_is_not_named(self):
        got = self.decide({"a": W3, "secret": R3}, {"a": R3, "secret": W3}, holdout=("secret",))
        self.assertEqual(got["result"], "dropped")
        self.assertNotIn("secret", got["reason"])

    def test_a_question_that_was_right_and_got_no_verdict_waits(self):
        for held in ((), ("b",)):
            for after in (core.NONE, N3, (1, 0, 1)):
                got = self.decide({"a": W3, "b": R3}, {"a": R3, "b": after}, holdout=held)
                self.assertEqual(got["result"], "waits", after)
        self.assertEqual(self.decide({"a": W3, "b": W3}, {"a": core.NONE, "b": R3})["result"], "waits")

    def test_doubts_that_do_not_change_the_result_stop_nothing(self):
        base, cand = {q: W3 for q in "abcde"}, {q: R3 for q in "abcde"}
        self.assertEqual(self.decide(base, cand, doubted=["b", "c", "d", "e"])["result"], "kept")

    def test_a_result_that_rests_on_a_doubted_golden_waits_for_a_person(self):
        got = self.decide({"a": W3, "b": W3, "c": R3}, {"a": R3, "b": R3, "c": W3}, aims=("b",), doubted=["a"])
        self.assertEqual(got["result"], "waits")
        self.assertIn("Leaving them out, it would be dropped", got["reason"])
        self.assertEqual(self.decide({"a": W3, "b": R3}, {"a": W3, "b": R3}, doubted=["a"])["result"], "dropped")
        self.assertEqual(self.decide({"a": W3, "b": R3}, {"a": R3, "b": R3}, doubted=["a"])["result"], "waits")


class SlippedQuestions(unittest.TestCase):
    """Two recorded runs, stopped where their last edit has been answered and judged and nothing has decided it."""
    causes: dict[tuple[str, str, int], str | None] = {}
    RUNS = json.loads((pathlib.Path(loop.__file__).parent / "testdata/loop_slips.json").read_text())

    def run_of(self, name: str, tries: dict[str, str] | None = None, edits: int | None = None) -> loop.State:
        got = self.RUNS[name]
        tries, words = {**got["tries"], **(tries or {})}, {"R": "right", "W": "wrong", "N": "not_sure", "-": None}
        edits = len(got["aims"]) if edits is None else edits
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        top = pathlib.Path(tmp.name).resolve()
        a_model(top, {"m.malloy": "orders total\n"})
        host = PlainHost(top, loop_host_local.open_host(top, core.schema()).settings, core.schema())
        host.load("question", [{"question_id": q, "target": "x", "question_text": q, "status": "active",
                                "split": "holdout" if q.startswith("held") else "working"} for q in tries])
        host.load("golden", [{"question_id": q, **golden(1), "status": "approved"} for q in tries])
        host.load("run", [{"run_id": "r", "target": "x", "kind": "improve_quality", "status": "running", "started_at": "2026-01-01", "answerer": "a on b",
                           "base_model_version": "v0", "set_version": loop.State(host).set_version(), "server_version": host.server_version()}])
        host.load("candidate", [{"run_id": "r", "candidate_n": n, "stage": "answer", "base_model_version": f"v{n - 1}", "model_version": f"v{n}",
                                 "title": "t", "diff": "d", "aims": ", ".join(got["aims"][n - 1])} for n in range(1, edits + 1)])
        host.load("decision", [{"run_id": "r", "candidate_n": n, "result": "kept"} for n in range(1, edits)])
        for q, on in tries.items():
            for v, outcomes in enumerate(on.split()[:edits + 1]):
                self.add(host, f"v{v}", {q: outcomes}, 1, words, {q for q in tries if f"{q}@{v}" in got["doubted"]})
        return loop.State(host)

    @staticmethod
    def add(host, version, outcomes, first, words, doubted=()):
        for q, said_ in outcomes.items():
            for n, x in enumerate(said_, first):
                key = {"run_id": "r", "model_version": version, "question_id": q, "try_n": n}
                host.load_all({"answer": [{**key, "status": "ok"}], "verdict": [{**key, "outcome": words[x], "doubt": q in doubted}]})

    def after(self, s: loop.State, **outcomes: str) -> dict[str, Any]:
        """What is decided when the extra tries of the questions that slipped went like this."""
        version = s.open["model_version"]
        self.add(s.host, version, outcomes, 4, {"R": "right", "W": "wrong", "N": "not_sure"})
        self.say_why(s)
        now = loop.State(s.host)
        self.assertEqual(loop.step(now, served=version)[0], "compare")
        loop.compare(now, now.open)
        moves = {r["question_id"]: r["move"] for r in s.host.rows("question_change")}
        return {**loop.result_of(now, now.open), "moves": moves, "right": now.right(version), "was": s.right(version)}

    def asked(self, s: loop.State) -> dict[str, Any]:
        return loop.step(s, served=s.open["model_version"])[1]

    def test_the_customer_edit_that_cost_a_held_out_question_a_try_is_asked_again(self):
        s = self.run_of("storefront")
        held, = s.slips(s.open)
        self.assertIn(held, s.hidden)
        self.assertEqual(self.asked(s), {"version": "v3", "tries": [(held, 4), (held, 5), (held, 6)]})
        got = self.after(s, **{held: "RWR"})
        self.assertEqual((got["result"], got["moves"][held]), ("dropped", "lost"))
        self.assertIn("a held-out question got worse", got["reason"])
        self.assertNotIn(held, got["reason"])
        self.assertEqual(got["right"], got["was"])     # the score of the model is its first three tries

    def test_two_that_slipped_after_the_last_edit_are_kept_only_when_both_were_bad_luck(self):
        for outcomes, result in ((("RRR", "RRR"), "kept"), (("RRR", "RRW"), "dropped"), (("RRR", "RNR"), "waits")):
            s = self.run_of("feederwatch")
            slips = s.slips(s.open)
            self.assertEqual((len(slips), set(slips) <= s.hidden), (2, True))
            got = self.after(s, **dict(zip(slips, outcomes)))
            self.assertEqual(got["result"], result, got["reason"])
            self.assertEqual(got["right"], got["was"])

    def with_searches(self, found: dict[str, str], extra: str = "", b: str = "RRR", a: str = "WWW RRR") -> loop.State:
        """An edit that mends question a. `found` says for each model on which tries of b its agent's searches returned its field: y, n (one asked for
        it), u (none asked for it) or ? (nobody can say)."""
        self.causes = {("v1", "b", n): {"n": "s.g: NOT-RETURNED", "u": "s.g: NEVER-ASKED"}.get(x) for n, x in enumerate(found.get("v1", "") + extra, 1)}
        own = {"tries": {"a": a, "b": f"RRR {b}", "held-c": "RRR RRR"}, "aims": [["a"]], "doubted": []}
        with mock.patch.dict(self.RUNS, own=own):
            s = self.run_of("own")
        for q in ("b", "held-c"):
            for v, on in found.items():
                s.host.load("search_result", [{"run_id": "r", "model_version": v, "question_id": q, "try_n": n, "search_n": 1, "sent_by": "agent", "targets": "{}",
                                               "returned": "[]", "found": "s.f, s.g" if x == "y" else "s.f", "missing": None if x == "y" else "s.g"}
                                              for n, x in enumerate(on + (extra if v == "v1" else ""), 1) if q == "b" or v == "v0" or x == "y"])
        self.say_why(s)
        return loop.State(s.host)

    def say_why(self, s: loop.State) -> None:
        s.host.load("verdict", [{**v, "missed": self.causes[k]} for v in s.host.rows("verdict") if (k := (v["model_version"], v["question_id"], v["try_n"])) in self.causes])

    def test_an_answer_edit_that_loses_what_search_found_waits_for_a_person(self):
        s = self.with_searches({"v0": "yyy", "v1": "ynn"})
        self.assertEqual(self.asked(s), {"candidate": s.open})      # lost on two tries: nothing to ask again
        got = loop.result_of(s, s.open)
        self.assertEqual((got["result"], got["gained"], got["lost"]), ("waits", 1, 0))
        self.assertIn("search no longer returns every field that 1 question(s) need, as it did on every try before: b (s.g)", got["reason"])

    def test_the_kept_search_edits_together_come_out_only_when_answers_got_worse(self):
        """Search improved, so flat answers keep them. A field that the agents' own searches now miss is named, and asks for no extra try."""
        for answers, found, result in (("RRR RRR", "ynn", "kept"), ("RRR RRR", "yyn", "kept"), ("RRR WWW", "ynn", "dropped"), ("RRR WWW", "yyy", "dropped"), ("RRR RRR", "yyy", "kept")):
            with mock.patch.object(loop.State, "is_together", lambda s, c: True):
                s = self.with_searches({"v0": "yyy", "v1": found}, a="WWW WWW", b=answers.split()[1])
                got = loop.result_of(s, s.open)
                self.assertEqual(got["result"], result, (answers, found, got["reason"]))
                self.assertEqual("no longer returned, on every try, every field that 1 question(s) need, as they did before: b (s.g). The answers are no worse" in got["reason"],
                                 result == "kept" and found != "yyy", got["reason"])
                self.assertEqual(self.asked(s), {"candidate": s.open})

    def test_a_field_lost_on_one_try_is_asked_again_and_only_then_counts(self):
        s = self.with_searches({"v0": "yyy", "v1": "yyn"})
        self.assertEqual(self.asked(s), {"version": "v1", "tries": [("b", 4), ("b", 5), ("b", 6)]})
        for extra, result in (("yyy", "kept"), ("yny", "waits"), ("yuy", "kept"), ("uu?", "kept")):
            s = self.with_searches({"v0": "yyy", "v1": "yyn"}, extra)
            self.assertEqual(self.after(s, b="RRR")["result"], result, extra)

    def test_a_field_that_no_search_asked_for_holds_no_edit_back(self):
        """The agents searched for "total spend / revenue" and "customer name". Before the edit the same words had also returned the customer's id."""
        for found, result, said in (("uuu", "kept", "because no search asked for it: b (s.g)"), ("???", "kept", "and why is not known: b (s.g)"),
                                    ("nnu", "waits", "every field that 1 question(s) need, as it did on every try before: b (s.g)")):
            s = self.with_searches({"v0": "yyy", "v1": found})
            self.assertEqual(self.asked(s), {"candidate": s.open}, found)       # nothing to ask again
            got = loop.result_of(s, s.open)
            self.assertEqual((got["result"], got["gained"], got["lost"]), (result, 1, 0), got["reason"])
            self.assertIn(said, got["reason"])
        s = self.with_searches({"v0": "yyy", "v1": "nuy"})       # one try that asked for it: that one is asked again
        self.assertEqual(self.asked(s), {"version": "v1", "tries": [("b", 4), ("b", 5), ("b", 6)]})
        s = self.with_searches({"v0": "yyy", "v1": "uuu"})
        s.hidden = s.hidden | {"b"}
        self.assertIn("no search asked for it: 1 held out. ", loop.result_of(s, s.open)["reason"])

    def test_an_edit_with_no_search_loss_is_decided_as_before(self):
        for found in ({}, {"v0": "yyy", "v1": "yyy"}, {"v0": "yyn", "v1": "ynn"}):     # not found on every try before: nothing to lose
            s = self.with_searches(found)
            self.assertEqual((self.asked(s), loop.result_of(s, s.open)["result"]), ({"candidate": s.open}, "kept"), found)
        s = self.with_searches({"v0": "yyy", "v1": "ynn"}, b="WWW")      # the answers drop it, whatever search does
        self.assertEqual(loop.result_of(s, s.open)["result"], "dropped")

    def test_the_summary_says_which_answers_the_search_misses_came_with(self):
        s = self.with_searches({"v0": "yyn"})
        s.host.load("verdict", [{**v, "outcome": "wrong"} for v in s.host.rows("verdict") if (v["question_id"], v["model_version"], v["try_n"]) == ("b", "v0", 3)])
        said = loop.about_search(loop.State(s.host), "v0")
        self.assertEqual(said, ["Search: every needed field came back on every try for 0 of 2 questions. field_recall of each try's first search: 0.833 (10 of 12).",
                                "Why a field is missing is not known: b and 1 held out."])

    def test_the_two_ways_to_miss_a_field_are_counted_apart_and_only_one_is_the_search_stages(self):
        s = self.with_searches({"v0": "ynn"})
        why = {("b", 2): "s.g: NEVER-ASKED", ("b", 3): "s.g: NEVER-ASKED", ("held-c", 2): "s.g: NOT-RETURNED", ("held-c", 3): "s.g: NEVER-ASKED"}
        def said(why):
            s.host.load("verdict", [{**v, "missed": why.get((v["question_id"], v["try_n"]))} for v in s.host.rows("verdict") if v["model_version"] == "v0"])
            return loop.State(s.host)
        now = said(why)
        self.assertEqual(loop.about_misses(now, "v0"), [
            "Needed fields missing from a try, NOT-RETURNED (asked for, and search did not return it): 1, with a right answer: 1 held out.",
            "Needed fields missing from a try, NEVER-ASKED (no search asked for it, so the search guidance is what mends it, not the model): 3, with a right answer: b and 1 held out."])
        self.assertEqual(now.not_returned(), {"held-c": {"s.g": 1}})       # no edit can mend b by sending its searches again
        self.assertEqual(said(why | {("b", 3): "s.g: NOT-RETURNED"}).not_returned(), {"b": {"s.g": 1}, "held-c": {"s.g": 1}})

    def test_the_search_stage_scores_the_fields_that_were_asked_for(self):
        """b's every try lacks f, which it asked for, and g, which it did not. Its h came back."""
        s = self.with_searches({"v0": "yyy"})
        s.host.load("verdict", [{**v, "missed": "s.f: NOT-RETURNED, s.g: NEVER-ASKED" if v["question_id"] == "b" else None} for v in s.host.rows("verdict") if v["model_version"] == "v0"])
        def sent(version, by, found, missing):
            s.host.load("search_result", [{"run_id": "r", "model_version": version, "question_id": "b", "try_n": n, "search_n": 1, "sent_by": by, "targets": "{}",
                                           "returned": "[]", "found": found, "missing": missing,
                                           "causes": "s.h: NOT-RETURNED" if by == "loop" and "s.h" in missing else None} for n in (1, 2, 3)])
            return loop.State(s.host)
        now = sent("v0", "agent", "s.h", "s.f, s.g")
        self.assertEqual((now.not_returned()["b"], now.search_tallies("v0")["b"]), ({"s.f": 3}, (3, 3, 6)))
        self.assertIn("b", now.not_found())
        with mock.patch.object(s.host, "settings", {"repo": "."}, create=True):
            for stage, place in (("search", "in the answer stage: here"), ("answer", "never a question of the set")):
                said = loop.ask_propose(now, stage, ["b"])
                # What was asked for is for the model, and what was not is for the search guidance.
                self.assertRegex(said, r"(?s)Do not edit the model for them\. What mends them is the search guidance.*- b: s\.g \(on 3 of 3 tries\)\n.*" + place)
                self.assertEqual("asked for, and not returned: s.f (on 3 of 3 tries)" in said, stage == "search")
        for v in s.host.rows("verdict"):        # why f did not come back is not known: it is not scored, and not listed as asked for
            if v["model_version"] == "v0" and v["question_id"] == "b":
                s.host.load("verdict", [{**v, "missed": "s.g: NEVER-ASKED"}])
        self.assertEqual((loop.State(s.host).not_returned().get("b"), loop.State(s.host).search_tallies("v0")["b"]), (None, (3, 0, 3)))
        for v in s.host.rows("verdict"):
            if v["model_version"] == "v0" and v["question_id"] == "b":
                s.host.load("verdict", [{**v, "missed": "s.f: NOT-RETURNED, s.g: NEVER-ASKED"}])
        for found, missing, move in (("s.f, s.h", "s.g", "gained"), ("s.g, s.h", "s.f", "same"), ("s.f, s.g", "s.h", "same"), ("s.g", "s.f, s.h", "lost")):
            after = sent("v1", "loop", found, missing)
            self.assertEqual(core.moved(after.search_tallies("v0", "v1")["b"], after.search_tallies("v1", "v0")["b"]), move, found)
            self.assertEqual(after.less_often("v0", "v1"), {"b": ["s.h"]} if "s.h" in missing else {})

    def test_two_models_are_compared_on_the_same_tries_and_fields(self):
        def moved(old, new, base=None, causes=None):
            """What came back of s.f and s.g for b, by try, before an edit and with it: `-` for a search that failed. With the judge's causes on each side."""
            s, tries = self.with_searches({"v0": "yyyyyy"[:len(old)]}), range(1, len(old) + 1)
            s.host.load("verdict", [{"run_id": "r", "model_version": "v0", "question_id": "b", "try_n": n, "outcome": "right", "doubt": False, "missed": (base or {}).get(n)} for n in tries])
            s.host.load("search_result", [{"run_id": "r", "model_version": v, "question_id": "b", "try_n": n, "search_n": 1, "sent_by": by, "targets": "{}", "returned": None if x == "-" else "[]",
                                           "found": {"g": "s.g", "f": "s.f"}.get(x, "s.f, s.g"), "missing": {"g": "s.f", "f": "s.g"}.get(x), "causes": (causes or {}).get(n) if by == "loop" else None}
                                          for v, by, on in (("v0", "agent", old), ("v1", "loop", new)) for n, x in zip(tries, on)])
            now = loop.State(s.host)
            return core.moved(now.search_tallies("v0", "v1")["b"], now.search_tallies("v1", "v0")["b"]), now
        lost, asked = {1: "s.g: NOT-RETURNED"}, {1: "s.g: NOT-RETURNED", 2: "s.g: NOT-RETURNED"}
        # A search of try 1 failed before the edit, and try 1 lacks s.g with it: only tries 2 and 3 can be compared.
        self.assertEqual(moved("-22", "f22", causes=lost)[0], "same")
        # The judge said why an extra try of the first measurement lacked s.g, so an edit that brings it back has gained.
        self.assertEqual(moved("222f", "2222", base={4: "s.g: NOT-RETURNED"})[0], "gained")
        # Lost on try 1, back on try 2, where nobody can say whether a search asked for it: nothing is known.
        way, now = moved("2f2", "f22", causes=lost)
        self.assertEqual((way, now.to_ask("v0", "v1"), now.less_often("v0", "v1"), now.not_settled("v0", "v1")), ("same", {}, {}, {("b", "s.g"): [1, 2]}))
        self.assertEqual(moved("2f2", "f22", base={2: "s.g: NOT-RETURNED"}, causes=lost)[0], "same")
        self.assertEqual(moved("22f", "ff2", causes=asked)[0], "lost")      # lost for sure on two tries: one that may be gained does not make up for it
        self.assertEqual(moved("222", "f2f", causes=lost)[0], "lost")

    def test_small_losses_do_not_add_up_over_edits(self):
        """Its best on any kept model is the measure, not the model just before."""
        held = next(q for q in self.RUNS["storefront"]["tries"] if q.startswith("held"))
        s = self.run_of("storefront", {held: "RRR RRW RRW RRW"})
        self.assertIn(held, s.slips(s.open))

    def test_a_working_question_that_slipped_and_is_wrong_again_counts_as_lost(self):
        s = self.run_of("feederwatch", edits=1)
        slips = s.slips(s.open)
        self.assertEqual((len(slips), set(slips) & s.hidden), (3, set()))
        got = self.after(s, **{slips[0]: "WRR", slips[1]: "RRR", slips[2]: "RRR"})
        self.assertEqual(got["moves"][slips[0]], "lost")
        self.assertIn(f"({', '.join([q for q, m in got['moves'].items() if m == 'lost' and q not in s.hidden])})", got["reason"])
        self.assertEqual(got["result"], "kept")

    def test_one_that_slipped_counts_with_too_few_verdicts_to_be_compared(self):
        for tries in ("RRW RN- RN- RWW", "RRW R-- R-- WWR", "RRR RRW RRW W--", "RRR RRW RRW WN-"):
            for again, result in (("WWW", "dropped"), ("RRR", "kept"), ("RNR", "waits")):
                with self.subTest(tries=tries, again=again):
                    held = {q: "RRR RRR RRR RRR" for q in self.RUNS["feederwatch"]["tries"] if q.startswith("held")}
                    one = max(held)      # its golden is not doubted
                    s = self.run_of("feederwatch", {**held, one: tries})
                    self.assertEqual(s.slips(s.open), [one])
                    got = self.after(s, **{one: again})
                    self.assertEqual((got["result"], got["moves"][one] == "lost"), (result, again == "WWW"), got["reason"])

    def test_a_doubt_from_an_extra_try_waits_for_a_person_too(self):
        s = self.run_of("storefront")
        one, = s.slips(s.open)
        self.add(s.host, "v3", {one: "RRR"}, 4, {"R": "right"}, {one})
        now = loop.State(s.host)
        self.assertEqual((now.slips(now.open), one in now.doubts("v3"), one in now.doubts("v3", extra=False)), ([one], True, False))

    def test_a_cut_off_run_asks_only_for_the_extra_tries_it_lacks(self):
        s = self.run_of("feederwatch")
        a, b = s.slips(s.open)
        self.add(s.host, "v3", {a: "R"}, 4, {"R": "right"})
        self.assertEqual(self.asked(loop.State(s.host)), {"version": "v3", "tries": [(a, 5), (a, 6), (b, 4), (b, 5), (b, 6)]})

    def test_the_extra_tries_that_end_together_are_saved_in_one_load(self):
        s = self.run_of("feederwatch")
        slips = s.slips(s.open)

        def answers(questions, *_):
            yield {q: {"status": "ok", "answer_text": "1", "final_query": None, "answer_seconds": 1.0, "usd": 0.0, "steps": [], "why": ""} for q in questions}
        s.host.served, s.run["search_mode"] = lambda: "v3", s.host.mode
        with mock.patch.object(loop_agents, "answer_all", answers), mock.patch.object(s.host, "load_all", wraps=s.host.load_all) as load:
            self.assertIn("Asked 6 extra tries", loop.answer(s, **self.asked(s)))
        self.assertEqual([[(r["question_id"], r["try_n"]) for r in c.args[0]["answer"]] for c in load.call_args_list if c.args[0].get("answer")],
                         [[(q, n) for q in slips for n in (4, 5, 6)]])

    def test_nothing_is_asked_again_of_an_edit_that_is_not_kept(self):
        s = self.run_of("storefront", {q: "RRR RRR RRR RRR" for q in self.RUNS["storefront"]["aims"][2]})
        self.assertEqual((s.slips(s.open), loop.step(s, served="v3")[0]), ([], "compare"))

    def edit(self, **tries: str) -> loop.State:
        """One edit that aims at `aim`, measured. Each question: its tries before and after."""
        self.RUNS = {"one": {"tries": tries, "aims": [["aim"]], "doubted": []}}
        return self.run_of("one")

    def test_slips_that_alone_would_drop_an_edit_are_asked_again_too(self):
        for again, result, more in ((("RRR", "RRR"), "kept", "+3"), (("RRR", "RRW"), "dropped", "+2")):
            s = self.edit(aim="WWW RRR", a="RRR RRW", b="RRR RWR", c="RRR RRR")
            self.assertEqual(loop.result_of(s, s.open)["result"], "dropped")      # +1 right tries in all: today's drop
            self.assertEqual(s.slips(s.open), ["a", "b"])
            got = self.after(s, a=again[0], b=again[1])
            self.assertEqual(got["result"], result, got["reason"])
            self.assertIn(f"{more} right tries in all", got["reason"])

    def test_a_question_that_could_not_gain_does_not_count_against_the_edit(self):
        self.RUNS = {"one": {"tries": {"aim": "WWW RRR", "other": "RRW RRR"}, "aims": [["aim", "other"]], "doubted": []}}
        s = self.run_of("one")
        self.assertEqual((s.can_gain("v0"), loop.result_of(s, s.open)["result"]), ({"aim"}, "kept"))

    def test_a_question_that_is_only_sometimes_wrong_is_settled_by_nine_tries_on_each_side(self):
        for before, after, result in (("RWRWRR", "RRRRRR", "kept"), ("RWRWRR", "RRRWRR", "dropped"), ("RRRRRR", "RRRRRR", "waits")):
            s = self.edit(aim="RRW RRR", a="RRR RRR")
            s.host.load("candidate", [{**s.open, "diff": self.DIFF}])      # edit still open: the tries before it are asked first
            s = loop.State(s.host)
            self.assertEqual(s.missing_before("v0", ["aim", "a"])[:6], [("aim", n) for n in range(4, 10)])
            self.add(s.host, "v0", {"aim": before}, 4, {"R": "right", "W": "wrong"})
            s = loop.State(s.host)
            self.assertEqual(s.missing_before("v0", ["aim"]), [])
            s.host.load("search_result", [{"run_id": "r", "model_version": "v1", "question_id": "aim", "try_n": n, "search_n": 1, "sent_by": "agent",
                                           "returned": '["orders.total"]', "missing": ""} for n in range(1, 10)])
            s.host.load("transcript_step", [{"run_id": "r", "model_version": "v1", "question_id": "aim", "try_n": 1, "step_n": 1, "kind": "tool_result",
                                             "tool": "mcp__x__get_context", "text": "Orders that were sent back to us are left out"}])
            self.assertEqual(self.asked(loop.State(s.host)), {"version": "v1", "tries": [("aim", n) for n in range(4, 10)]})
            got = self.after(loop.State(s.host), aim=after)
            self.assertEqual((got["result"], got["moves"]["aim"] == "gained", got["right"]), (result, result == "kept", {"aim", "a"}), got["reason"])
            s.host.saved["transcript_step"].clear()      # nothing it wrote was sent to them: right by luck
            now = loop.State(s.host)
            self.assertEqual(loop.result_of(now, now.open)["result"], "dropped")

    def test_a_slip_of_a_question_that_was_wrong_at_times_before_leaves_the_edit_to_a_person(self):
        for flaky, result in (("RRW RWW", "waits"), ("RRR RRW", "dropped")):      # one that was never wrong before still drops it
            s = self.edit(aim="WWW RRR", other=flaky)
            got = self.after(s, other="RRW")
            self.assertEqual(got["result"], result, got["reason"])
        self.assertNotIn("a person decides", got["reason"])
        s = self.edit(aim="WWW RRR", other="RRW RWW")
        self.assertRegex(self.after(s, other="RRW")["reason"], r"gained 1 \(aim\).*other: right on 2 of 3 tries before, 3 of 6 with the edit")
        s = self.edit(aim="WWW WWW", other="RRW RWW")
        self.assertEqual(loop.result_of(s, s.open)["result"], "dropped")           # it did not gain what it aims at

    def test_tries_of_a_recent_run_on_the_same_model_are_not_asked_again(self):
        s = self.edit(aim="RRW RRR")
        s.host.load("run", [{**s.last, "run_id": "old", "status": "ended", "started_at": "2025-01-01", "final_model_version": "v0"}])
        s.host.load("verdict", [{"run_id": "old", "model_version": "v0", "question_id": "aim", "try_n": n, "outcome": "wrong"} for n in (1, 2, 3)])
        s = loop.State(s.host)
        self.assertEqual((s.missing_before("v0", ["aim"]), core.tally(s.on_model("v0")["aim"])), ([("aim", n) for n in (4, 5, 6)], (2, 4, 6)))

    def stage(self, *results: str, working: int = 9) -> loop.State:
        s = self.edit(**{"aim": "WWW WWW", **{f"q{n}": "WWW WWW" for n in range(working - 1)}})
        s.host.load("candidate", [{"run_id": "r", "candidate_n": n, "stage": "answer", "base_model_version": "v0", "model_version": f"v{n}", "title": "t",
                                   "diff": "d", "aims": "aim"} for n in range(1, len(results) + 1)])
        s.host.load("decision", [{"run_id": "r", "candidate_n": n, "result": r} for n, r in enumerate(results, 1)])
        return loop.State(s.host)

    def test_a_stage_ends_after_three_in_a_row_that_were_not_kept_and_always_ends(self):
        for results, left in ((["dropped"] * 2, 1), (["dropped"] * 3, 0), (["dropped", "dropped", "kept"], 3), (["dropped", "kept", "waits", "dropped"], 1)):
            self.assertEqual(self.stage(*results).edits_left("answer"), left, results)
        s = self.stage(*["dropped"] * 3)
        self.assertIn("the last 3 answer edits were not kept", loop.step(s, served="v0")[1]["why"])
        self.assertEqual(self.stage(*["kept"] * 4, working=4).edits_left("answer"), 0)      # one kept edit a question is the most

    def test_what_went_wrong_in_recent_runs_of_the_same_set_is_looked_at(self):
        s = self.edit(aim="RRR RRR", often="RRR RRR", mended="RRR RRR", fine="RRR RRR")
        old = {"target": "x", "kind": "improve_quality", "status": "ended", "answerer": "a on an older b", "set_version": s.last["set_version"]}
        s.host.load("run", [{**old, "run_id": "old", "started_at": "2025-01-01", "base_model_version": "o", "final_model_version": "p"},
                            {**old, "run_id": "other", "started_at": "2025-01-02", "base_model_version": "o", "final_model_version": "o", "set_version": "another"}])
        for run, version, tries in (("old", "o", {"aim": "RRW", "often": "WWR", "mended": "WWW"}), ("old", "p", {"aim": "RRR", "often": "RWR", "mended": "RRR"}),
                                    ("other", "o", {"fine": "WWW"})):
            s.host.load("verdict", [{"run_id": run, "model_version": version, "question_id": q, "try_n": n, "outcome": {"R": "right", "W": "wrong"}[x]}
                                    for q, on in tries.items() for n, x in enumerate(on, 1)])
        s = loop.State(s.host)
        self.assertEqual((s.wrong_now("v0"), s.not_right("v0"), s.undiagnosed("v0")), ([], ["often", "aim"], ["often", "aim"]))
        self.assertIn("right on 3 of 3 tries, and on 3 of 6 before", loop.ask_diagnose(s, "v0", ["often"]))
        self.assertIn("- try 2 of an earlier measurement: wrong", loop.ask_diagnose(s, "v0", ["often"]))

    def test_a_miss_is_the_agents_only_when_the_field_came_back(self):
        s = self.edit(aim="WWW WWW")
        for came, ok in ((["orders.total"], False), (["orders.total", "orders.net"], True)):
            s.host.load("search_result", [{"run_id": "r", "model_version": "v0", "question_id": "aim", "try_n": n, "search_n": 1, "sent_by": "agent",
                                           "returned": json.dumps(came), "found": "orders.net" if ok else None, "missing": "" if ok else "orders.net"} for n in (1, 2, 3)])
            one = {"question_id": "aim", "cause": "WRONG-PICK", "owner": "agent", "evidence": "e"}
            if ok:
                loop.take_findings(loop.State(s.host), "v0", ["aim"], [one])
            else:
                with self.assertRaisesRegex(core.Stop, "search did not return orders.net"):
                    loop.take_findings(loop.State(s.host), "v0", ["aim"], [one])
                # A field no search asked for is the agent's to ask for.
                asked = loop.State(self.with_missed(s.host, "aim", "orders.net: NEVER-ASKED"))
                loop.take_findings(asked, "v0", ["aim"], [one | {"cause": "NEVER-ASKED"}])
                self.with_missed(s.host, "aim", None)

    @staticmethod
    def with_missed(host, question, missed):
        host.load("verdict", [{**v, "missed": missed} for v in host.rows("verdict") if v["question_id"] == question])
        return host

    DIFF = """diff --git a/m.malloy b/m.malloy
--- a/m.malloy
+++ b/m.malloy
@@ -1,3 +1,4 @@
   #(doc) The total of an order before tax.
+  #(doc) Orders that were sent back to us are left out of this figure.
   measure: total is amount.sum() { where: not returned }
"""

    def test_whether_agents_were_sent_what_an_edit_wrote(self):
        new = "The total of an order before tax.\\nOrders that were sent back to us are left out of this figure."
        self.assertEqual([core.came_back(self.DIFF, [x], ["orders.total"]) for x in (new, "The total of an order before tax.")], [True, False])
        field = self.DIFF + "+  measure: net_total is total { where: paid }\n"
        self.assertEqual([core.came_back(field, ["x"], [x]) for x in ("orders.net_total", "orders.total")], [True, False])
        self.assertIsNone(core.came_back(self.DIFF.replace("+  #(doc) Orders", "-  #(doc) Orders") + "+    where: paid\n", ["x"], []))

    def test_a_description_in_a_block_is_read_as_one(self):
        """The text lines of a block are the description: "the value is" names no field, and the same words laid out in another way are nothing new."""
        text = [f"Line {n} says what the value is for case {n}." for n in range(20)]

        def edit(was, now):
            return loop.diff_of([("m.malloy", f"source: s is t extend {{\n{was}  measure: total is a.sum()\n}}\n", f"source: s is t extend {{\n{now}  measure: total is a.sum()\n}}\n")])

        def block(lines):
            return "".join(["  #|(doc)\n", *(f"  {x}\n" for x in lines), "  |#\n"])
        stacked = "".join(f"  #(doc) {x}\n" for x in text)
        added = edit(block(text[:2]), block([text[0], "Orders that were sent back to us are left out.", text[1]]))
        self.assertEqual([core.came_back(added, [x], []) for x in ("orders that were sent back to us are left out", " ".join(text))], [True, False])
        self.assertEqual(core.written(added)[1], set())
        # In the middle of a long block the opening line is out of the diff's sight: the hunk's heading has it.
        middle = edit(block(text), block([*text[:10], "The new figure is net of returns and of cancelled orders.", *text[10:]]))
        self.assertNotIn(" #|(doc)\n", middle.replace("@@ #|(doc)\n", ""))
        self.assertRegex(middle, r"(?m)^@@ .* @@ #\|\(doc\)$")
        self.assertEqual((core.came_back(middle, ["the new figure is net of returns and of cancelled orders"], []), core.written(middle)[1]), (True, set()))
        plain = edit(stacked, stacked.replace("total", "x") + "  dimension: d is 1\n")
        self.assertNotIn("@@ #", plain)
        self.assertEqual(core.written(plain), ([], {"d"}))
        for same in (edit(stacked, block(text)), edit(block(text), stacked), edit(stacked, block([" ".join(text)]))):
            self.assertIsNone(core.came_back(same, [" ".join(text)], []))
        self.assertEqual([core.came_back(edit(stacked, block([*text, "Orders that were sent back to us are left out."])), [x], []) for x in
                          ("orders that were sent back to us are left out", " ".join(text))], [True, False])
        other = edit("", "  #|(authorize)\n  the value is not a description at all here\n  |#\n")
        self.assertIsNone(core.came_back(other, ["the value is not a description at all here"], []))
        with tempfile.TemporaryDirectory() as tmp:      # git takes a diff with the heading
            (pathlib.Path(tmp) / "m.malloy").write_text(f"source: s is t extend {{\n{block(text)}  measure: total is a.sum()\n}}\n")
            subprocess.run(["git", "apply", "-"], input=middle, text=True, cwd=tmp, check=True)
            self.assertIn("net of returns", (pathlib.Path(tmp) / "m.malloy").read_text())

    def test_an_edit_no_agent_was_sent_says_so_and_names_where_to_put_it(self):
        s = self.edit(aim="WWW WWW")
        s.host.load("candidate", [{**s.open, "diff": self.DIFF}])
        s.host.load("search_result", [{"run_id": "r", "model_version": "v1", "question_id": "aim", "try_n": n, "search_n": 1, "sent_by": "agent",
                                       "returned": '["orders.day"]', "missing": ""} for n in (1, 2, 3)])
        s = loop.State(s.host)
        self.assertIn("did not come back to the agents that answered aim (0 of 3 tries)", loop.not_seen(s, s.open))
        self.assertIn("aim: orders.day", loop.not_seen(s, s.open))
        s.host.load("transcript_step", [{"run_id": "r", "model_version": "v1", "question_id": "aim", "try_n": n, "step_n": 1, "kind": "tool_result",
                                         "tool": "mcp__x__get_context", "text": "Orders that were sent back to us are left out"} for n in (1, 2, 3)])
        self.assertEqual(loop.not_seen(s, s.open), "")


class DecideSearch(unittest.TestCase):
    def test_more_gained_than_lost_is_kept(self):
        got = core.decide_search(split("a", "b", "c"), {"a": W3, "b": W3, "c": R3}, {"a": R3, "b": (1, 2, 3), "c": R2})
        self.assertEqual((got["result"], got["gained"], got["lost"]), ("kept", 2, 1))
        self.assertEqual(core.decide_search(split("a"), {"a": W3}, {"a": W3})["result"], "dropped")


def found(*sources: tuple[str, list[str], list[str]], **more: Any) -> dict[str, Any]:
    """A get_context answer: (source, its fields that came back, the joins its card lists)."""
    return {"sources": [{"source_info": {"resource_id": {"source": s}, "joins": [{"name": j} for j in joins]},
                         "entities": [{"name": f} for f in fields]} for s, fields, joins in sources], **more}


def served(*fields: tuple[str, str, str, str]) -> loop_golden.Fields:
    """The server's list of a model's fields: (source, name, kind, its text or, for a join, the source it reads). All over one table."""
    return loop_golden.Fields([{"fields": [{"source": s, "name": n, "kind": kind, "table": {"name": "t"}, **({"join": {"sourceName": x}} if kind == "join" else {"code": x})}
                                           for s, n, kind, x in fields]}])


class Goldens(unittest.TestCase):
    FIELDS = served(("orders", "total", "measure", "total is price.sum()"), ("orders", "n", "measure", "n is count()"), ("orders", "price", "column", ""),
                    ("orders", "each", "measure", "each is total / n"), ("orders", "by_day", "view", "by_day is { group_by: day; aggregate: total }"),
                    ("big", "total", "measure", "#(doc) sales\ntotal is price.sum()"), ("orders", "buyer", "join", "people"), ("people", "heads", "measure", "heads is count()"))

    def test_a_query_that_builds_what_the_model_should_have_is_refused(self):
        for query, what in (("run: a extend { join_one: b on x = b.x } -> { aggregate: n }", "a join and an extend"), ("source: s is a\nrun: s -> v", "a new source"),
                            ("run: duckdb.table('x.csv') -> { select: * }", "a raw table"), ("import 'x.malloy'\nrun: a -> v", "an import"),
                            ("// extend it\nrun: a -> { where: x = 'join_one', `extend` > 1; aggregate: n }", "")):
            self.assertEqual(loop_golden.refused(query), what)

    def test_logic_is_what_the_model_does_not_define(self):
        for inside, logic in (
                ("aggregate: total, revenue is total, west is total { where: region = 'a is b, c' }", []),
                ("group_by: m is day.month, d is day::date; aggregate: total; order_by: m; limit: 3", []),
                ("aggregate: least is min(price)", ["least is min(price)"]),
                ("aggregate:\n each is total\n   / n\n total // x is y\n lines is count()", ["each is total / n", "lines is count()"]),
                ("group_by: size is pick 'big' when price > 5\n else 'small'\n aggregate: total", ["size is pick 'big' when price > 5 else 'small'"]),
                ("where: a is not null, b is null; nest: x is { group_by: day; aggregate: r is n / 2 }", ["r is n / 2"]),
                ("group_by: day; aggregate: total } -> { aggregate: typical is avg(total)", ["typical is avg(total)"])):
            self.assertEqual(loop_golden.logic(f"run: orders -> {{ {inside} }}"), logic)
        self.assertEqual(loop_golden.undecided("run: a -> { aggregate: x is min(p), y is max(p) }", [{"part": "min(p)", "home": "query"}]), ["y is max(p)"])

    def test_a_value_is_the_same_by_what_it_holds(self):
        for value, rows, same in ((5, [{"n": 5}], True), (488970.54, [{"n": 488970.53999999806}], True), (5, [{"n": 6}], False), (5, [], False), ("Rural", [{"x": "rural"}], True),
                                  ([{"day": "a", "n": 1}, {"day": "b", "n": 2}], [{"d": "b", "c": 2}, {"d": "a", "c": 1}], True), ({"n": True}, [{"n": 1}], True),
                                  ([{"day": "a", "n": 1}], [{"day": "a", "n": 1}, {"day": "b", "n": 2}], False), ({"a": 1, "b": 2}, [{"b": 1, "a": 2}], False)):
            self.assertEqual(loop_golden.other_value(value, rows) is None, same, (value, rows))

    def test_the_audit_tells_its_outcomes_apart(self):
        def run(query):
            return ([], {}, "'x' is not defined") if " x " in query else ([{"n": 5}], {"sourceName": "orders", "filteredBy": ["day"], "measures": ["n"]}, None)
        got = [loop_golden.audit(q, 5, run) for q in ("run: orders -> { aggregate: n }", "run: orders -> { aggregate: x }", "run: orders extend {} -> { aggregate: n }")]
        got.append(loop_golden.audit("run: orders -> { aggregate: n }", 6, run))
        self.assertEqual([(g["result"], g["needs"]) for g in got], [
            ("the approved value", "orders.day, orders.n"), ("nothing: it does not run", None), ("nothing: it was not run", None), ("another value", "orders.day, orders.n")])
        self.assertEqual(loop_golden.gives(got[1]), "nothing: it does not run: 'x' is not defined")

    def test_whether_a_try_used_the_goldens_measures(self):
        for query, missing, says in (
                ("run: orders -> { aggregate: r is total }", [], "all used"), ("run: big -> { aggregate: total }", [], "all used"), ("run: orders -> by_day", [], "all used"),
                ("run: orders -> { aggregate: each }", [], "all used"),
                ("run: orders -> { aggregate: total is price.sum() }", ["orders.total"], "orders.total: not returned"),
                ("run: orders -> { aggregate: t is price.sum() }", [], "orders.total: returned"), ("run: orders -> { aggregate: t is price.sum() }", None, "orders.total: not known"),
                ("run: unknown -> { aggregate: total }", [], None), (None, [], None)):
            self.assertEqual(loop_golden.measures_used("orders.price, orders.total", query, missing, self.FIELDS), says, query)
        self.assertEqual(loop_golden.measures_used("orders.buyer.heads", "run: people -> { aggregate: heads }", [], self.FIELDS), "all used")
        self.assertIsNone(loop_golden.measures_used("orders.price", "run: orders -> { select: price }", [], self.FIELDS))


class Searches(unittest.TestCase):
    def rows(self, needs, *payloads, fields=loop_golden.Fields(), mode="lexical"):
        return core.search_rows({}, [{"n": n} for n in range(len(payloads))], list(payloads), needs, fields, mode, "agent")

    def test_missing_is_what_the_try_still_lacked_after_each_search(self):
        got = self.rows("orders.total, orders.day", found(("orders", ["total"], [])), found(("orders", ["day", "by_day"], [])))
        self.assertEqual([(r["found"], r["missing"]) for r in got], [("orders.total", "orders.day"), ("orders.day", None)])
        self.assertEqual(json.loads(got[1]["returned"]), ["orders", "orders.day", "orders.by_day"])
        self.assertIn("on a later search", core.search_said(got, "orders.total, orders.day", {}))

    def test_the_same_name_on_another_source_does_not_count(self):
        (got,) = self.rows("orders.total", found(("returns", ["total"], [])))
        self.assertEqual((got["found"], got["missing"]), (None, "orders.total"))

    def test_a_joined_field_counts_from_the_joined_sources_own_card(self):
        answer, fields = found(("orders", [], ["buyer"]), ("customers", ["state"], [])), served(("orders", "buyer", "join", "customers"))
        self.assertIsNone(self.rows("orders.buyer.state", answer, fields=fields)[0]["missing"])
        self.assertEqual(self.rows("orders.buyer.state", answer)[0]["missing"], "orders.buyer.state")
        self.assertIsNotNone(self.rows("orders.buyer.state", found(("customers", ["state"], [])), fields=fields)[0]["missing"])

    def test_the_same_field_on_a_source_that_extends_the_goldens_counts(self):
        answer = found(("big_orders", ["total"], []))
        self.assertIsNone(self.rows("orders.total", answer, fields=served(("orders", "total", "measure", "total is sum(x)"),
                                                                          ("big_orders", "total", "measure", "total is sum(x)")))[0]["missing"])
        self.assertIsNotNone(self.rows("orders.total", answer, fields=served(("orders", "total", "measure", "total is sum(x)"),
                                                                             ("big_orders", "total", "measure", "total is count()")))[0]["missing"])

    def test_a_field_that_came_back_under_another_name_counts_by_its_alias(self):
        answer = found(("orders", [], []))
        answer["sources"][0]["entities"] = [{"name": "cust_region", "aliases": ["region"]}]
        self.assertIsNone(self.rows("orders.region", answer)[0]["missing"])

    def test_an_answer_that_ranked_nothing_or_another_way_is_not_known(self):
        self.assertIsNone(self.rows("orders.total", None)[0]["returned"])
        self.assertIsNone(self.rows("orders.total", found(retrieval="lexical"), mode="semantic")[0]["returned"])
        self.assertEqual(self.rows("orders.total", found(retrieval="semantic"), mode="semantic")[0]["returned"], "[]")


def said(who: str, *blocks: dict[str, Any]) -> dict[str, Any]:
    return {"type": who, "message": {"content": list(blocks)}}


def use(i: str, tool: str, **sent: Any) -> dict[str, Any]:
    return {"type": "tool_use", "id": i, "name": tool if tool == "Read" else f"mcp__publisher__{tool}", "input": sent}


def result(i: str, text: str, is_error: bool = False) -> dict[str, Any]:
    return {"type": "tool_result", "tool_use_id": i, "is_error": is_error, "content": [{"type": "text", "text": text}]}


class Transcript(unittest.TestCase):
    def test_results_of_calls_made_together_go_with_their_calls(self):
        steps = loop_agents.steps_of([
            said("assistant", {"type": "text", "text": "looking"}, use("1", "execute_query", query="a"), use("2", "execute_query", query="b")),
            said("user", result("2", "rows of b")), said("user", result("1", "rows of a")), said("assistant", {"type": "text", "text": "done"})])
        self.assertEqual([(r["step_n"], r["kind"], r["text"]) for r in steps][3:],
                         [(4, "tool_result", "rows of a"), (5, "tool_result", "rows of b"), (6, "said", "done")])
        self.assertEqual([(a["query"], b["text"]) for a, b in loop_agents.calls_to(steps, "execute_query")], [("a", "rows of a"), ("b", "rows of b")])

    def test_the_final_query_is_the_printed_one_that_ran(self):
        steps = loop_agents.steps_of([said("assistant", use("1", "execute_query", query="run: a -> { x; y }")), said("user", result("1", "{}")),
                                      said("assistant", use("2", "execute_query", query="run: probe")), said("user", result("2", "{}")),
                                      said("assistant", {"type": "text", "text": "42\n```malloy\nrun: a -> {\n  x\n  y }\n```"})])
        self.assertEqual(loop_agents.final_query(steps), "run: a -> { x; y }")

    def test_the_judge_sees_the_rows_the_server_sent(self):
        steps = loop_agents.steps_of([said("assistant", use("1", "execute_query", query="run: a", givens={"REGION": "West"})),
                                      said("user", result("1", '[Resource from publisher at malloy://x] {"rows": [{"n": 7}], "_limit_hit": true}'))])
        text = loop_judge.evidence(steps)
        for part in ("[1] run: a", '"REGION": "West"', '[{"n": 7}]', "cut these rows"):
            self.assertIn(part, text)


class Judging(unittest.TestCase):
    def judge(self, *replies):
        with mock.patch.object(loop_judge, "ask_judge", side_effect=[(r, 0.1, "said") for r in replies]) as asked:
            got = loop_judge.judge("q", golden(1), {"answer_text": "1", "final_query": None}, [], {}, "m")
        return got["outcome"], asked.call_count

    def test_an_unsure_judge_is_joined_by_others_and_an_unread_reply_is_no_verdict(self):
        def v(outcome, confidence=9):
            return {"outcome": outcome, "confidence": confidence}
        self.assertEqual(self.judge(v("wrong")), ("wrong", 1))
        self.assertEqual(self.judge(v("wrong", 5), v("right"), v("right")), ("right", 3))
        self.assertEqual(self.judge(v("wrong", 5), v("right"), v("not_sure")), ("not_sure", 3))
        self.assertEqual(self.judge(None), (None, 1))
        with mock.patch.object(loop_judge, "ask_judge", side_effect=[(v("wrong", 5), 0.1, ""), (None, 0.1, "You've hit your limit")]):
            self.assertIsNone(loop_judge.judge("q", golden(1), {"answer_text": "1", "final_query": None}, [], {}, "m")["outcome"])

    def test_why_a_field_is_missing_is_the_judges_to_say(self):
        def why(sent, reply=None):
            rows = [{"targets": json.dumps({"search_targets": [{"target_type": "dimension", "search_text": x} for x in sent]})}] if sent else []
            said = [{"type": "assistant", "message": {"content": [{"type": "text", "text": json.dumps(reply)}]}}, {"total_cost_usd": 0.1}]
            with mock.patch.object(loop_agents, "run_claude", return_value=(said, 1.0)) as asked:
                return WHY_MISSED("q", ["s.f", "s.g"], rows, {}, "m")[0], asked.call_count
        said = {"fields": {"s.f": {"why": "", "asked": True}, "s.g": {"why": "", "asked": False}}}
        self.assertEqual(why([]), ("s.f: NEVER-ASKED, s.g: NEVER-ASKED", 0))        # it sent no search: nothing to judge
        self.assertEqual(why(["order date"], said), ("s.f: NOT-RETURNED, s.g: NEVER-ASKED", 1))
        for unread in (None, {"fields": {"s.f": {"asked": True}}}, {"fields": True}):
            self.assertEqual(why(["order date"], unread), (None, 1))

    def test_a_long_model_is_cut_to_what_the_question_is_about_and_says_so(self):
        files = {"a.malloy": "".join(f"source: s{n} is x extend {{ {'y' * 9000} }}\n" for n in range(9)) + "source: orders is s3 extend {}\n"}
        text = loop_judge.model_text(files, "run: orders -> {}")
        self.assertIn("source: s3 is", text)
        self.assertNotIn("source: s4 is", text)
        self.assertIn("not the whole model", text)


# ------------------------------------------------------------------ the guards

class NoAnswerInTheModel(unittest.TestCase):
    def test_every_way_an_answer_can_be_written(self):
        gs = {"sales": golden({"n": 488970.54}), "rate": golden(0.1234), "rows": golden([{"c": "a", "n": 1200}, {"c": "b", "n": 1322}]),
              "small": golden(25), "asked": golden(None, readings=[{"value": 7711}], mustState="about 9,443 lines"),
              "query": golden(None, "run: orders -> { aggregate: total_sales; where: status != 'Cancelled' and status != 'Returned' }")}
        for line, hit in (("sales were $489K", ["sales"]), ("488,971", ["sales"]), ("0.49 million", ["sales"]), ("12.34%", ["rate"]), ("2,522 in all", ["rows"]),
                          ("7711", ["asked"]), ("9443", ["asked"]), ("at $25.00 each, since 2024, over 365 days", []), ("orders over 500", []),
                          ("run: orders -> {\n+  aggregate: total_sales\n+  where: status != 'Cancelled' and status != 'Returned'\n+}", ["query"])):
            self.assertEqual(core.holds_answer(f"+++ b/m.malloy\n+{line}\n", gs), hit, line)
        self.assertEqual(core.holds_answer("--- a/m\n-sales were $489K\n", gs), [])

    def test_what_is_printed_holds_nothing_of_a_held_out_question(self):
        held = {"q1": golden(5, "run: orders -> total")}
        self.assertEqual(core.hide("q1: from run: orders -> total. q12 and my-q1 are others", held),
                         "[held out]: from [held out]. q12 and my-q1 are others")


BOTH = ["mcp__publisher__get_context", "mcp__publisher__execute_query"]


class AnsweringAgent(unittest.TestCase):
    def status(self, tools, *events, end=None):
        events = [{"type": "system", "subtype": "init", "tools": tools}, *events, said("assistant", {"type": "text", "text": "it cannot be told:\n```\nrun: a\n```"}),
                  end or {"type": "result", "subtype": "success"}]
        with mock.patch.object(loop_agents, "run_claude", side_effect=lambda *a: (events, 1.0)) as asked:
            return loop_agents.answer("q", {"environment": "e", "package": "p", "mcp_url": "u"}, "m", ())["status"], asked.call_count

    def test_an_outage_is_an_error_and_not_an_answer(self):
        # As the CLI hands them over: plain text, not the server's JSON.
        failed = "Error during executeQuery for resource 'e/p/m.malloy': Query execution failed: the warehouse is away\n\nSuggestions:"
        typo = "Error during executeQuery for resource 'e/p/m.malloy': line 1:34 'nope' is not defined\n\nSuggestions:"

        def ran(i, text, bad=True):
            return said("assistant", use(i, "execute_query", query="run: a")), said("user", result(i, text, bad))
        self.assertEqual(self.status(BOTH), ("ok", 1))
        self.assertEqual(self.status(BOTH[:1]), ("error", 2))
        self.assertEqual(self.status(BOTH, *ran("1", failed), *ran("2", typo)), ("error", 2))
        self.assertEqual(self.status(BOTH, *ran("1", typo)), ("ok", 1))
        self.assertEqual(self.status(BOTH, *ran("1", failed), *ran("2", '{"rows": []}', False)), ("ok", 1))

    def test_one_that_ran_out_of_time_is_cut_off_and_not_asked_again(self):
        self.assertEqual(self.status(BOTH, end={"type": "result", "subtype": "timeout", "is_error": True}), ("cut_off", 1))
        with mock.patch.object(loop_agents.subprocess, "run", side_effect=loop_agents.subprocess.TimeoutExpired("claude", 1)):
            self.assertEqual(loop_agents.run_claude("p", "m", 1, 1)[0][-1]["subtype"], "timeout")

    def test_a_claude_without_the_option_is_named_and_stops_the_step(self):
        with tempfile.TemporaryDirectory() as d:
            old = pathlib.Path(d) / "claude"
            old.write_text("#!/bin/sh\n[ \"$1\" = --version ] && echo '2.1.27 (Claude Code)' && exit\necho \"error: unknown option '--restricted'\" >&2\nexit 1\n")
            old.chmod(0o755)
            with mock.patch.dict(loop_agents.os.environ, PATH=f"{d}:/usr/bin:/bin"), self.assertRaises(core.Stop) as stop:
                loop_agents.run_claude("p", "m", 5, 1)
        self.assertIn(f"{old} is claude 2.1.27, which has no option --restricted, so no agent can start. Update it to 2.1.295 or newer", str(stop.exception))

    def test_one_that_ends_without_its_query_is_asked_once_for_its_final_answer(self):
        """Whatever it says then stands, with a query or without one. When asking fails, what it said before stands."""
        def turn(text, bad=False, **end):
            return [{"type": "system", "subtype": "init", "tools": BOTH}, said("assistant", use("1", "execute_query", query="run: a")),
                    said("user", result("1", "'a' is not defined" if bad else '{"rows": []}', bad)), *([said("assistant", {"type": "text", "text": text})] if text else []),
                    {"type": "result", "subtype": "success", "session_id": "s1", "total_cost_usd": 1.0, **end}], 2.0
        final = "42\n```\nrun: a\n```"
        for then, text, failed in ((turn(final, total_cost_usd=1.5), f"Writing it up.\n\n{final}", False), (turn("It is 42.", total_cost_usd=1.5), "Writing it up.\n\nIt is 42.", False),
                                   (turn("no such session", is_error=True, total_cost_usd=1.5), "Writing it up.", True), (turn("", total_cost_usd=1.5), "Writing it up.", True)):
            with mock.patch.object(loop_agents, "run_claude", side_effect=[turn("Writing it up."), then]) as ran:
                got = loop_agents.answer("q", {"environment": "e", "package": "p", "mcp_url": "u"}, "m", ())
            first, second = (c.args for c in ran.call_args_list)
            self.assertEqual((got["status"], got["answer_text"], got["usd"], got["answer_seconds"]), ("ok", text, 1.5, 4.0))
            self.assertEqual([(r["text"], r["is_error"]) for r in got["steps"] if r["kind"] == "asked"], [(loop_agents.FINISH, failed)])
            # The same model, folder and conversation, in the time that is left, with no server to work with.
            self.assertEqual(second, (loop_agents.FINISH, first[1], loop_agents.SECONDS - 2, 1, None, (), (), first[7], "s1"))
        # One that printed its query had finished, and so had one that no query worked for: it has none to print.
        for done in (turn(final), turn("The model cannot answer: it has no such field. Final query: none.", bad=True)):
            with mock.patch.object(loop_agents, "run_claude", side_effect=[done]) as ran:
                got = loop_agents.answer("q", {"environment": "e", "package": "p", "mcp_url": "u"}, "m", ())
            self.assertEqual((ran.call_count, got["status"], [r for r in got["steps"] if r["kind"] == "asked"]), (1, "ok", []))

    def test_what_it_is_started_with(self):
        """The real command line and prompt, taken from a stand-in `claude` on the path."""
        with tempfile.TemporaryDirectory() as tmp:
            fake = pathlib.Path(tmp) / "claude"
            fake.write_text("#!/usr/bin/env python3\nimport json, os, sys\n"
                            f"open({tmp + '/seen'!r}, 'w').write(json.dumps([sys.argv[1:], sys.stdin.read(), os.listdir('.')]))\n"
                            "print(json.dumps({'type': 'result', 'is_error': True, 'result': 'a usage limit'}))\n")
            fake.chmod(0o755)
            with mock.patch.dict(os.environ, {"PATH": f"{tmp}:{os.environ['PATH']}"}), \
                    mock.patch.object(loop_agents, "mcp_tools", lambda url: ["get_context", "search_database_schema", "list_packages"]):
                (got,) = loop_agents.answer_all({"q1": ("how many?", None)}, {"environment": "e", "package": "p", "mcp_url": "http://x/mcp"}, "sonnet", 1,
                                                mock.Mock(save_s=0.0, left=lambda: math.inf))
            argv, prompt, files = json.loads((pathlib.Path(tmp) / "seen").read_text())
        self.assertEqual((got["q1"]["status"], got["q1"]["why"], files), ("error", "a usage limit", []))
        self.assertEqual(prompt, loop_agents.PROMPT.format(question="how many?", environment="e", package="p"))
        self.assertEqual(argv[argv.index("--tools") + 1], "")
        self.assertIn("--restricted", argv)
        self.assertIn("--strict-mcp-config", argv)
        self.assertEqual(argv[argv.index("--disallowedTools") + 1:], ["mcp__publisher__search_database_schema", "mcp__publisher__list_packages"])
        # No tool is allowed outright: the hook on every call of the server allows those that name this package and no other.
        self.assertNotIn("--allowedTools", argv)
        (on,) = json.loads(argv[argv.index("--settings") + 1])["hooks"]["PreToolUse"]
        self.assertEqual(on["matcher"], "mcp__publisher__.*")
        for call, says in (({"scopes": [{"environment": "e", "package": "p"}]}, "allow"), ({"scopes": [{"package": "results"}]}, "deny"), ({}, "deny")):
            got = subprocess.run(on["hooks"][0]["command"], shell=True, capture_output=True, text=True,
                                 input=json.dumps({"tool_name": "mcp__publisher__get_context", "tool_input": call}))
            self.assertEqual(json.loads(got.stdout)["hookSpecificOutput"]["permissionDecision"], says, call)
            self.assertNotIn("updatedInput", got.stdout)

    def test_the_givens_of_who_asks_go_with_every_search_and_query(self):
        """The hook puts them in, over what the agent wrote, and the transcript holds what was sent."""
        west = {"REGION": "West"}

        def hook(tool, **sent):
            said_ = loop_agents.check_call({"tool_name": f"mcp__publisher__{tool}", "tool_input": sent}, "e", "p", json.dumps(west))
            return said_["hookSpecificOutput"].get("updatedInput")
        self.assertEqual(hook("execute_query", packageName="p", query="run: a"), {"packageName": "p", "query": "run: a", "givens": west})
        self.assertEqual(hook("execute_query", packageName="p", givens={"REGION": "East", "TOP": 3})["givens"], {"REGION": "West", "TOP": 3})
        self.assertEqual(hook("get_context", scopes=[{"package": "p"}])["givens"], west)
        self.assertIsNone(hook("get_skill", skill_name="malloy-analysis"))
        self.assertIsNone(hook("execute_query", packageName="other", query="run: a"))      # refused, so there is nothing to send
        began = []

        def cli(prompt, model, seconds, turns, url=None, fence=(), *_):
            began.append((prompt, fence))
            return [{"type": "system", "subtype": "init", "tools": BOTH}, said("assistant", use("1", "execute_query", packageName="p", query="run: a")),
                    said("user", result("1", "[]")), said("assistant", {"type": "text", "text": "```\nrun: a\n```"}), {"type": "result", "subtype": "success"}], 1.0
        with mock.patch.object(loop_agents, "run_claude", cli):
            at = {"environment": "e", "package": "p", "mcp_url": "u"}
            asked, plain = loop_agents.answer("q", at, "m", (), west), loop_agents.answer("q", at, "m", ())
        self.assertEqual([[x.get("givens") for x, _ in loop_agents.calls_to(a["steps"], "execute_query")] for a in (asked, plain)], [[west], [None]])
        self.assertEqual(began[0][0], began[1][0] + loop_agents.CALLER)      # no name, no value: a model may hide them from agents
        self.assertNotRegex(began[0][0], "REGION|West")
        self.assertEqual(began[1], (loop_agents.PROMPT.format(question="q", environment="e", package="p"), ("e", "p")))

    def test_one_that_left_its_fence_is_not_counted(self):
        read = [{"type": "system", "subtype": "init", "tools": ["Read", *BOTH]}, said("assistant", {"type": "text", "text": "42"}), {"type": "result", "subtype": "success"}]
        with mock.patch.object(loop_agents, "run_claude", lambda *a: (read, 1.0)):
            self.assertEqual(loop_agents.answer("q", {"environment": "e", "package": "shop", "mcp_url": "u"}, "m", ())["status"], "not_counted")

        def why(tools, *uses):
            return loop_agents.strayed([{"type": "system", "subtype": "init", "tools": tools}, said("assistant", *uses)], "shops", "shop")
        mine = ["mcp__publisher__get_context"]
        self.assertEqual(why(mine, use("1", "get_context", scopes=[{"package": "shop"}])), [])
        self.assertEqual(why([*mine, "Bash"]), ["it held Bash"])
        self.assertEqual(why(mine, use("1", "Read", path="x")), ["it called Read"])
        self.assertEqual(why(mine, use("1", "get_context", scopes=[{"package": "results"}])), ["it named package results"])
        self.assertEqual(why(mine, use("1", "execute_query", environmentName="other", packageName="shop")), ["it named environment other"])
        self.assertEqual(loop_agents.strayed([], "shops", "shop"), ["it did not say what tools it held"])


# ------------------------------------------------------------------ the host's rows and files

class Batches(unittest.TestCase):
    """What ended is handed over in batches. A save here takes as long as the test says, and an item its own seconds."""

    def batches(self, items, save_s, left=math.inf, parallel=2):
        end, asked, out = time.monotonic() + left, [], []

        def do(x):
            asked.append(x)
            time.sleep(x[1])
            return x[0]
        host = mock.Mock(save_s=save_s, left=lambda: end - time.monotonic())
        for got in loop_agents.as_they_end(do, items, parallel, host):
            self.assertEqual(got, {x: x[0] for x in got})
            time.sleep(save_s)
            out.append((sorted(x[0] for x in got), time.monotonic() < end))
        return out, asked

    def test_the_agents_go_on_while_a_batch_is_saved(self):
        """A save each would be 12 of 0.2 s. The first waits for 0.4 s of answers."""
        began = time.monotonic()
        out, _ = self.batches([(n, 0.1) for n in range(12)], 0.2)
        self.assertEqual(sorted(x for got, _ in out for x in got), list(range(12)))
        self.assertLessEqual(len(out), 2)
        self.assertLess(time.monotonic() - began, 1.8)

    def test_with_quick_saves_each_is_saved_as_it_ends(self):
        self.assertEqual([got for got, _ in self.batches([("a", 0), ("b", 0.2), ("c", 0.4)], 0.0)[0]], [["a"], ["b"], ["c"]])

    def test_the_last_save_ends_before_the_time_is_up_and_holds_all_that_ended(self):
        out, asked = self.batches([(n, 0.1) for n in range(80)], 0.4, left=2.0)
        self.assertTrue(all(in_time for _, in_time in out))
        kept = sum(len(got) for got, _ in out)
        self.assertGreaterEqual(kept, 10)
        self.assertLess(kept, 80)
        self.assertLessEqual(len({x[0] for x in asked}) - kept, 2 * 6)     # what ran during the last save, and was at work before it

    def test_one_that_breaks_loses_none_that_ended(self):
        def do(x):
            if x == 1:
                raise core.Stop("broke")
            return x
        got = []
        with self.assertRaisesRegex(core.Stop, "broke"):
            for ended in loop_agents.as_they_end(do, [0, 1], 1, mock.Mock(save_s=0.2, left=lambda: math.inf)):
                got.append(ended)
        self.assertEqual(got, [{0: 0}])


class Host(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.top = pathlib.Path(tmp.name).resolve()
        self.repo = a_model(self.top, {"m.malloy": "one\ntwo\nthree", "old.md": "old\n"})   # no newline at the end
        self.host = loop_host_local.open_host(self.top, core.schema())

    def test_an_edit_over_a_kept_one_is_put_back_alone(self):
        (self.repo / "m.malloy").write_text("one\n2\nthree")
        first = loop.diff_of(self.host.changed([]))
        (self.repo / "m.malloy").write_text("one\n2\nthree\nfour\n")
        (self.repo / "new.malloy").write_text("new\n")
        (self.repo / "old.md").unlink()
        second = loop.diff_of(self.host.changed([first]))
        self.assertNotIn("-two", second)
        self.host.put_back(second)
        self.assertEqual((self.repo / "m.malloy").read_text(), "one\n2\nthree")
        self.assertEqual(sorted(p.name for p in self.repo.iterdir() if p.is_file()), ["m.malloy", "old.md"])
        self.assertEqual(self.host.changed([first]), [])

    def test_a_row_saved_twice_is_one_row(self):
        row = {"question_id": "a", "target": "x", "question_text": "it's \"quoted\"\nand long", "split": "working", "status": "active"}
        self.host.load("question", [row])
        self.host.load("question", [{**row, "status": "retired"}])
        (got,) = self.host.rows("question", target="x")
        self.assertEqual((got["status"], got["question_text"]), ("retired", row["question_text"]))
        self.host.load("verdict", [{"run_id": "r", "model_version": "m", "question_id": "a", "try_n": 1, "doubt": False}])
        self.assertIs(self.host.rows("verdict")[0]["doubt"], False)
        self.assertEqual(self.host.rows("finding"), [])
        with self.assertRaisesRegex(core.Stop, "no column"):
            self.host.load("question", [{"question_id": "b", "colour": "red"}])

    def test_the_results_package_finds_a_page_for_every_table(self):
        self.assertEqual({p.stem for p in self.host.where.glob("*.parquet")}, set(core.schema()))

    def test_parquet_files_copied_without_the_database_are_left_as_they_are(self):
        self.host.load("question", [{"question_id": "a", "target": "x"}])
        self.host.db.unlink()
        before = {p.name: p.read_bytes() for p in self.host.where.iterdir()}
        with self.assertRaisesRegex(core.Stop, r"rows\.duckdb is missing, .* nothing was written"):
            loop_host_local.open_host(self.top, core.schema())
        self.assertEqual({p.name: p.read_bytes() for p in self.host.where.iterdir()}, before)

    def test_a_run_cannot_write_a_golden(self):
        with self.assertRaisesRegex(core.Stop, "does not write goldens"):
            self.host.load("golden", [{"question_id": "a", "version": 1}])

    def test_a_changed_golden_is_a_new_version(self):
        given = self.top / "set"
        given.mkdir()
        for value in (5, 6):
            (given / "cases.jsonl").write_text(json.dumps({"qid": "a", "question": "?", "split": "holdout", "golden": {"value": value, "status": "verified"}}))
            for _ in range(2):   # the same set again changes nothing
                loop_host_local.import_set(self.host, given, "the set's owner")
        self.assertEqual([(g["version"], g["golden_value"], g["status"]) for g in self.host.rows("golden")], [(1, "5", "replaced"), (2, "6", "approved")])
        self.assertEqual(self.host.rows("question")[0]["split"], "holdout")

    def test_two_packages_may_ask_the_same_question(self):
        """The tables are shared, and the ids of a set are its own. In both orders, each is then measured alone."""
        given = self.top / "set"
        given.mkdir()
        right = {"sales": 100, "sales-eu": 7}
        judged = []

        def answers(questions, *_):
            yield {q: {"status": "ok", "answer_text": "a", "final_query": None, "answer_seconds": 1.0, "usd": 0.0, "steps": [], "why": ""}
                   for q in questions}

        def judge(question, g, answer, steps, files, name):
            judged.append(g["golden_value"])
            return {"outcome": "right", "reason": "r", "doubt": False, "doubt_reason": None, "usd": 0.0}
        for order in (list(right), list(right)[::-1]):
            top = self.top / order[0]
            a_model(top, {"m.malloy": "orders total\n"})
            host = PlainHost(top, loop_host_local.open_host(top, core.schema()).settings, core.schema())
            old = {"target": order[0], "question_text": "how many?", "split": "working", "status": "active"}
            host.load("question", [{**old, "question_id": "q1"}])       # from before the package was in the id: the set does not hold it
            for target in order * 2:
                (given / "cases.jsonl").write_text(json.dumps({"qid": "q1", "question": "how many?", "golden": {"value": right[target], "status": "verified"}}))
                host.settings["target"] = target
                loop_host_local.import_set(host, given, "the set's owner")
            self.assertEqual({(q["target"], q["question_id"]) for q in host.rows("question") if q["status"] == "active"},
                             {("sales", "sales:q1"), ("sales-eu", "sales-eu:q1")})      # and no import touches the other package's
            self.assertEqual({(g["question_id"], g["version"], g["golden_value"], g["status"]) for g in host.rows("golden")},
                             {(f"{t}:q1", 1, str(v), "approved") for t, v in right.items()})
            with (mock.patch.object(loop_agents, "version", lambda: "claude 1"), mock.patch.object(loop_agents, "answer_all", answers),
                  mock.patch.object(loop_judge, "judge", judge)):
                for target in order:
                    host.settings["target"], judged[:] = target, []
                    while not loop.cmd_next(host, "measure_quality").startswith("The run is over"):
                        pass
                    s = loop.State(host)
                    self.assertEqual((s.last["status"], s.last["stop_reason"], s.right(s.best())), ("ended", "measured", {f"{target}:q1"}))
                    self.assertEqual(judged, [str(right[target])] * core.TRIES)
                    with self.assertRaisesRegex(core.Stop, f"golden of {target}:q1 waits"):   # named as its set names it
                        loop.golden_is_right(host, "q1", "the owner", lambda shown: True)

    def test_a_question_taken_out_of_the_set_is_retired_and_comes_back_with_it(self):
        given = self.top / "set"
        given.mkdir()

        def put(*cases):
            (given / "cases.jsonl").write_text("\n".join(json.dumps({"question": "how many?", "golden": {"value": 1, "status": "verified"}, **c}) for c in cases))
            return loop_host_local.import_set(self.host, given, "the set's owner")

        def active():
            return {q["question_id"] for q in self.host.rows("question") if q["status"] == "active"}
        target = self.host.settings["target"]
        keep, waits, held = {"qid": "keep"}, {"qid": "waits", "golden": {"value": 2, "status": "proposed"}}, {"qid": "secret", "split": "holdout"}
        self.assertNotIn("retired", put(keep, waits, held))
        with self.assertRaisesRegex(core.Stop, "takes them out of it, and imports the set again"):
            loop.cmd_next(self.host, "measure_quality")
        said = put(keep)
        self.assertIn(f"2 question(s) of this package are not in this file. They are retired, and no run asks them: {target}:waits and 1 held out. Importing the earlier", said)
        self.assertNotIn("secret", said)
        self.assertEqual(active(), {f"{target}:keep"})
        self.assertNotIn("retired", put(keep))                          # said once
        with mock.patch.object(self.host, "problems", lambda: ["reached"]), self.assertRaisesRegex(core.Stop, "reached"):
            loop.cmd_next(self.host, "measure_quality")                 # nothing in the set stops a run now
        put(keep, waits, held)
        self.assertEqual(active(), {f"{target}:{q}" for q in ("keep", "waits", "secret")})
        self.assertEqual(len(self.host.rows("golden")), 3)              # the same goldens, not new versions

    def test_a_set_about_another_package_changes_nothing(self):
        given = self.top / "set"
        given.mkdir()
        self.host.settings.update(target="sales", package="sales-trial")        # a trial copy, served under another name
        (given / "cases.jsonl").write_text(json.dumps({"qid": "q", "question": "how many?", "golden": {"value": 1, "status": "verified"}}))
        self.host.load("question", [{"question_id": "sales:mine", "target": "sales", "question_text": "?", "split": "working", "status": "active"}])
        for wrong, said in (('{"targetPackage": "stock"}', "about the package stock .* this loop is about sales"), ("{", "is not JSON")):
            (given / "set.json").write_text(wrong)
            with self.assertRaisesRegex(core.Stop, said):
                loop_host_local.import_set(self.host, given, "the set's owner")
            self.assertEqual([(q["question_id"], q["status"]) for q in self.host.rows("question")], [("sales:mine", "active")])
        for right in ('{"targetPackage": "sales"}', '{"targetPackage": "sales-trial"}', '{"name": "x"}'):
            (given / "set.json").write_text(right)
            self.assertIn("1 questions", loop_host_local.import_set(self.host, given, "the set's owner"))

    def test_one_question_of_two_callers_has_two_right_answers(self):
        """Each golden is checked, asked and judged as its own caller. A case with no givens is asked as before."""
        given, right = self.top / "set", {"west": 5, "east": 7, "all": 12}
        given.mkdir()
        who = {"west": {"REGION": "West"}, "east": {"REGION": "East"}, "all": None}

        def write(**changed):
            (given / "cases.jsonl").write_text("\n".join(json.dumps({"qid": q, "question": "how many?", **({"givens": g} if g else {}), "golden": {
                "value": right[q], "query": "run: orders -> { aggregate: total }", "status": "verified"}}) for q, g in {**who, **changed}.items()))
        ran, asked, judged = [], {}, {}

        def query(text, givens=None):
            ran.append(givens)
            return [{"total": right[next(q for q, g in who.items() if g == givens)]}], {"sourceName": "orders", "measures": ["total"]}, None

        def answers(questions, *_):
            asked.update({q: x for (q, _), x in questions.items()})
            yield {q: {"status": "ok", "answer_text": "a", "final_query": None, "answer_seconds": 1.0, "usd": 0.0, "steps": [], "why": ""} for q in questions}

        def judge(question, g, *_):
            judged[g["golden_value"]] = question
            return {"outcome": "right", "reason": "r", "doubt": False, "doubt_reason": None, "usd": 0.0}
        a_model(self.top / "model", {"m.malloy": "orders total\n"})
        host = PlainHost(self.top / "model", loop_host_local.open_host(self.top / "model", core.schema()).settings, core.schema())
        host.query = query
        write()
        self.assertEqual(loop_host_local.import_set(host, given, "the set's owner"), "3 questions, 3 new or changed goldens.")
        self.assertCountEqual(ran, who.values())
        with (mock.patch.object(loop_agents, "version", lambda: "claude 1"), mock.patch.object(loop_agents, "answer_all", answers),
              mock.patch.object(loop_judge, "judge", judge)):
            while not loop.cmd_next(host, "measure_quality").startswith("The run is over"):
                pass
        self.assertEqual(asked, {f"x:{q}": ("how many?", g) for q, g in who.items()})
        self.assertEqual(judged["12"], "how many?")
        self.assertIn('{"REGION": "West"}', judged["5"])
        before = loop.State(host).set_version()
        write(all={"REGION": "West"})      # another caller is another question: a new golden, whose query is run as that caller
        ran.clear()
        self.assertIn("x:all: it gives another value", loop_host_local.import_set(host, given, "the set's owner"))
        self.assertEqual(ran, [who["west"]])
        self.assertNotEqual(loop.State(host).set_version(), before)

    def test_the_set_version_is_of_what_the_set_says(self):
        """Not of when it was approved, by whom, or in which order its files are written."""
        def stamp(folder, when="2026-01-01 00:00:00", flip=False, **changed):
            given = self.top / "given"
            given.mkdir(exist_ok=True)
            case = {"qid": "a", "question": "?", "split": "dev", "value": [{"x": 1, "y": 2}], "rubric": {"notes": "r"}, "query": "run: a", **changed}
            golden = {"status": "verified", **{k: case.pop(k) for k in ("value", "rubric", "query")}}
            cases = [{**case, "golden": golden}, {"qid": "b", "question": "?", "golden": {"value": 1, "status": "verified"}}]
            if flip:
                cases.reverse()
                golden.update(value=[{"y": 2, "x": 1}], logic=[{"part": "a", "home": "query"}])
            (given / "cases.jsonl").write_text("\n".join(map(json.dumps, cases)))
            top = self.top / folder
            top.mkdir(exist_ok=True)
            (top / "loop.toml").write_text((self.top / "loop.toml").read_text())
            host = loop_host_local.open_host(top, core.schema())
            with mock.patch.object(loop_host_local.time, "strftime", return_value=when), mock.patch.object(loop_host_local.Host, "query", lambda *a: ([], {}, "no such field")):
                loop_host_local.import_set(host, given, f"approved {when}")
            return loop.State(host).set_version(), len(host.rows("golden"))
        first = stamp("one")
        self.assertEqual(stamp("two", "2026-02-02 00:00:00", flip=True), first)
        self.assertEqual(stamp("one", "2026-02-02 00:00:00", flip=True), (first[0], 2))   # no new golden version either
        changes = ({"question": "!"}, {"split": "holdout"}, {"value": 3}, {"rubric": {"notes": "s"}}, {"query": "run: b"})
        self.assertEqual(len({first[0], *(stamp(f"changed{n}", **c)[0] for n, c in enumerate(changes))}), 6)

    def test_an_import_says_what_a_goldens_query_does_and_refuses_one_that_joins(self):
        given = self.top / "set"
        given.mkdir()

        def import_(query, **more):
            (given / "cases.jsonl").write_text("\n".join(json.dumps({"qid": q, "question": "?", "split": side, "golden": {
                "status": "verified", "value": 5, "query": query, **more}}) for q, side in (("a", "dev"), ("secret-q", "holdout"))))
            with mock.patch.object(loop_host_local.Host, "query", lambda *a: ([{"n": 6}], {"sourceName": "s"}, None)):
                return loop_host_local.import_set(self.host, given, "the set's owner")
        with self.assertRaisesRegex(core.Stop, "nothing was saved.* no join.*: x:a and 1 held out"):
            import_("run: s extend { join_one: t on a = t.a } -> { aggregate: n }")
        self.assertEqual(self.host.rows("golden"), [])
        with self.assertRaisesRegex(core.Stop, "2 golden.s. still have `canonicalQuery`"):
            import_("run: s -> { aggregate: n }", canonicalQuery="run: t -> { aggregate: n }")
        self.assertEqual(self.host.rows("golden"), [])
        said = import_("run: s -> { aggregate: n is count() }", approvedBy="somebody", approvedAt="2026-01-01 00:00:00")
        for part in ("does not give the approved value: x:a and 1 held out", "x:a: it gives another value: value 5 and 6", "Nobody has said in `logic`", "x:a: n is count()"):
            self.assertIn(part, said)
        self.assertNotIn("secret-q", said)
        self.assertEqual({(g["approved_by"], g["approved_at"]) for g in self.host.rows("golden")}, {("somebody", "2026-01-01 00:00:00")})

    def test_it_reads_what_an_older_duckdb_prints(self):
        """Before 1.5 the CLI wrote a list as text, no rows as nothing, and true as true. The stand-in does that to the
        real one's output."""
        old = self.top / "bin" / "duckdb"
        old.parent.mkdir()
        old.write_text(f"#!{sys.executable}\nimport json, subprocess, sys\n"
                       f"p = subprocess.run([{shutil.which('duckdb')!r}, *sys.argv[1:]], input=sys.stdin.read(), capture_output=True, text=True)\n"
                       "out = '' if p.stdout.strip() in ('', '[{]') else json.dumps([{k: '[' + ', '.join(v) + ']' if isinstance(v, list) else\n"
                       "    {'true': True, 'false': False}.get(v, v) for k, v in r.items()} for r in json.loads(p.stdout)])\n"
                       "print(out)\nsys.stderr.write(p.stderr)\nsys.exit(p.returncode)\n")
        old.chmod(0o755)
        with mock.patch.dict(os.environ, {"PATH": f"{old.parent}:{os.environ['PATH']}"}):
            host = loop_host_local.open_host(self.top, core.schema())
            self.assertEqual(host.rows("verdict"), [])
            host.load("verdict", [{"run_id": "r", "model_version": "m", "question_id": "a", "try_n": 1, "doubt": True}])
            self.assertIs(host.rows("verdict")[0]["doubt"], True)

    def test_rows_made_from_another_schema_are_refused(self):
        self.host.sql("alter table question drop column source;")
        with self.assertRaisesRegex(core.Stop, "question .*not as schema.sql has them, and lack question.source. Rows are not converted"):
            loop_host_local.open_host(self.top, core.schema())

    def test_a_saved_column_the_scripts_do_not_know_is_not_read_and_one_they_write_by_mistake_stops(self):
        self.host.load("run", [{"run_id": "r"}])
        read = self.host.rows
        self.host.rows = lambda table, **where: [{**r, "added_later": 1} for r in read(table, **where)]
        host = loop.reads_known(self.host)
        [r] = host.rows("run", run_id="r")
        host.load("run", [{**r, "kind": "measure_quality"}])
        self.assertEqual(host.rows("run")[0]["kind"], "measure_quality")
        with mock.patch.dict(host.schema, own_table={"columns": {"a": "varchar"}, "key": ["a"]}):       # a table only the host has
            host.sql("create table own_table (a varchar); insert into own_table values ('x');")
            self.assertEqual(host.rows("own_table"), [{"a": "x"}])
        # A save cut short after the rows, and before the results page's file: the next command brings the file up to date.
        page, old = host.where / "run.parquet", (host.where / "run.parquet").read_bytes()
        with mock.patch.object(pathlib.Path, "replace", side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            host.load("run", [{**r, "kind": "improve_quality"}])
        self.assertEqual((page.read_bytes(), len(list(host.where.glob("saving-*")))), (old, 1))
        with host.one_at_a_time():
            self.assertEqual(json.loads(host.sql(f"select kind from '{page}'"))[0]["kind"], "improve_quality")
        self.assertEqual(list(host.where.glob("saving-*")), [])
        with self.assertRaisesRegex(core.Stop, "run has no column knid"):
            host.load("run", [{**r, "knid": "x"}])


def a_model(top: pathlib.Path, files: dict[str, str]) -> pathlib.Path:
    """A package in a folder inside a checkout, and the loop.toml that names it."""
    repo = top / "repo" / "pkg"
    repo.mkdir(parents=True)
    for name, text in files.items():
        (repo / name).write_text(text)
    names = {**{k: "x" for k in loop_host_local.NEEDED}, "repo": str(repo)}
    (top / "loop.toml").write_text("".join(f"{k} = {json.dumps(v)}\n" for k, v in names.items()))
    host = loop_host_local.open_host(top, core.schema())
    for words in (["init", "-q"], ["add", "-A"], ["-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qm", "m"]):
        host._git(*words, cwd=repo.parent)
    return repo


# ------------------------------------------------------------------ a whole run, from saved rows

class Stopped(BaseException):
    """What a killed process is to the code: nothing catches it."""


class PlainHost(loop_host_local.Host):
    """The local host with its rows in memory and a server that reads the files as they are. A source here is a line
    `source field field ...`. A search for x returns every field, any other the first two and those it names, and one for boom fails. It dies at the write (or put-back) it is told to."""
    writes_left: int | None = None      # writes still allowed; None is no limit
    stops = 0
    version = "1"

    def __init__(self, *given: Any):
        super().__init__(*given)
        self.saved: dict[str, dict[tuple, dict]] = {t: {} for t in self.schema}

    def rows(self, table, **where):
        got = sorted(self.saved[table].items())
        return [json.loads(json.dumps(r)) for _, r in got if all(r[k] == v for k, v in where.items())]

    def load_all(self, tables, by_a_person=False):
        self.spend()
        for table, rows in tables.items():
            for r in rows:
                row = {**dict.fromkeys(self.schema[table]["columns"]), **r}
                self.saved[table][tuple(row[k] for k in self.schema[table]["key"])] = row

    def spend(self):
        if self.writes_left == 0:
            self.stops += 1
            raise Stopped
        self.writes_left = None if self.writes_left is None else self.writes_left - 1

    def put_back(self, diff):
        self.spend()
        super().put_back(diff)

    def text(self):
        return (self.repo / "m.malloy").read_text()

    def served(self):
        return hashlib.sha256(self.text().encode()).hexdigest()

    def wait_served(self, not_this):
        return self.served()

    def server_version(self):
        return self.version

    mode = "lexical"

    def search_mode(self, want=None):
        return self.mode

    def search(self, args, mode=None):
        said = " ".join(t["search_text"] for t in args.get("search_targets") or [{"search_text": "x"}]).split()
        if "boom" in said:
            return None
        return found(*((x.split()[0], [f for n, f in enumerate(x.split()[1:]) if n < 2 or f in said or "x" in said], []) for x in self.text().splitlines()
                       if not x.startswith("//")))

    def query(self, text, givens=None):
        """Every golden's query gives its value while the model has no line `broken NAME`, whatever fields it names."""
        name = text.split()[-2]
        value = next((json.loads(g["golden_value"]) for g in self.rows("golden") if g["golden_query"] == text), None)
        return [{name: 0 if f"broken {name}" in self.text() else value}], {"sourceName": "orders", "measures": [name]}, None

    def fields(self):
        return loop_golden.Fields()

    problems = model_files = lambda self: {}


class WholeRun(unittest.TestCase):
    """Both stages: a search edit that helps, answered and kept; an answer edit that does not, dropped and put back.
    An answer is right when the fields the question needs are in the model. The test is the conducting agent, and
    reads only what the commands print."""
    NEEDS = {"plain": "total", "summer": "summer", "net": "net", "secret-q": "hidden; aggregate: total"}

    @classmethod
    def setUpClass(cls):
        cls.enterClassContext(mock.patch.object(loop_agents, "version", lambda: "claude 1"))
        cls.plain, cls.said = cls.run_of(stopping=False)
        cls.stopped, _ = cls.run_of(stopping=True)

    @classmethod
    def host(cls) -> PlainHost:
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        top = pathlib.Path(tmp.name).resolve()
        a_model(top, {"m.malloy": "orders total\n"})
        host = PlainHost(top, loop_host_local.open_host(top, core.schema()).settings, core.schema())
        host.load("question", [{"question_id": q, "target": "x", "question_text": f"what is {q}?", "status": "active",
                                "split": "holdout" if q == "secret-q" else "working"} for q in cls.NEEDS])
        host.load("golden", [{"question_id": q, **golden(98765 + 1000 * n, f"run: orders -> {{ aggregate: {need} }}"), "status": "approved"}
                             for n, (q, need) in enumerate(cls.NEEDS.items())])
        return host

    @classmethod
    def run_of(cls, stopping: bool) -> tuple[PlainHost, list[str]]:
        """With `stopping`, every command is first stopped before its first write, then before its second, and so on
        until it gets through."""
        host, printed = cls.host(), []
        model = host.repo / "m.malloy"

        def answers(questions, *_):
            steps = loop_agents.steps_of([said("assistant", use("1", "get_context", search_targets=[{"search_text": "x"}])),
                                          said("user", result("1", json.dumps(host.search({}))))])
            for q in list(questions):       # one a batch, so that it can be stopped between them
                yield {q: {"status": "ok", "answer_text": host.text(), "final_query": None, "answer_seconds": 1.0, "usd": 0.0, "steps": steps, "why": ""}}

        def judge(question, g, answer, steps, files, name):
            return {"outcome": "right" if g["golden_query"].split()[-2] in answer["answer_text"].split() else "wrong", "reason": "r", "doubt": False,
                    "doubt_reason": None, "usd": 0.0}

        def do(submit: dict[str, Any] | None = None) -> str:
            cap = 0
            while True:
                host.writes_left = cap if stopping else None
                try:
                    if submit:
                        (host.where / "in.json").write_text(json.dumps(submit))
                    text = loop.cmd_submit(host, host.where / "in.json") if submit else loop.cmd_next(host, "improve_quality")
                    printed.append(text)
                    return text
                except Stopped:
                    cap += 1
                finally:
                    host.writes_left = None
        with mock.patch.object(loop_agents, "answer_all", answers), mock.patch.object(loop_judge, "judge", judge):
            for _ in range(60):
                text = do()
                if text.startswith("DIAGNOSE"):
                    do({"findings": [{"question_id": x[3:], "cause": "UNDEFINED-TERM", "owner": "model", "evidence": "no such field"}
                                     for x in text.splitlines() if x.startswith("## ")]})
                elif text.startswith("PROPOSE, search"):
                    if "Tried so far" not in text:
                        model.write_text("orders total\n// no help\n")
                        do({"edit": {"title": "no help", "aims": ["summer"]}})
                    elif "summer" in model.read_text():
                        do({"no_edit": "net sales have no meaning here"})
                    else:
                        model.write_text("orders total summer\n")
                        do({"edit": {"title": "summer", "aims": ["summer"]}})
                elif text.startswith("PROPOSE, answer"):
                    if "Tried so far" in text and "a note" in text:
                        do({"no_edit": "nothing else to try"})
                    else:
                        model.write_text(model.read_text() + "// a note\n")
                        do({"edit": {"title": "a note", "aims": ["net"]}})
                elif text.startswith("The run is over"):
                    return host, printed
        raise AssertionError("the run did not end:\n" + "\n".join(printed[-3:]))

    def random_run(self, seed: int) -> tuple[PlainHost, int]:
        """A whole run in which each agent sends its own few searches, answers and verdicts vary, and edits are any. Every command has to
        change a row or a file, or ask for something: one that does neither would be done for ever. Gives how many of the searches sent
        again returned nothing that is needed after an earlier one had found it all, where the agent's own search had returned something."""
        rnd, host = random.Random(seed), self.host()
        model = host.repo / "m.malloy"
        model.write_text("orders total other net summer\n")
        host._git("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qam", "more fields")
        flaky, names = rnd.choice((0, 0.1, 0.3)), ("total", "other", "net", "summer")

        def answers(questions, *_):
            for q in list(questions):
                asked = [{"search_targets": [{"search_text": " ".join(["look", *rnd.sample(names, rnd.choice((0, 0, 1, 2))), *["boom"] * (rnd.random() < 0.05)])}]}
                         for _ in range(rnd.randint(0, 4))]
                steps = loop_agents.steps_of([m for n, a in enumerate(asked) for got in [host.search(a)] for m in (
                    said("assistant", use(str(n), "get_context", **a)), said("user", {**result(str(n), json.dumps(got) if got else "it failed"), "is_error": not got}))])
                yield {q: {"status": "ok", "answer_text": host.text(), "final_query": None, "answer_seconds": 1.0, "usd": 0.0, "steps": steps, "why": ""}}

        def judge(question, g, answer, *_):
            has = g["golden_query"].split()[-2] in answer["answer_text"].split("\n")[0].split()[:3]
            return {"outcome": "right" if has != (rnd.random() < flaky) else "wrong", "reason": "r", "doubt": False, "doubt_reason": None, "usd": 0.0}

        def why_missed(question, fields, *_):
            return ", ".join(f"{x}: {rnd.choice(('NOT-RETURNED', 'NOT-RETURNED', 'NEVER-ASKED'))}" for x in fields), 0.0, ""

        def submit(given):
            (host.where / "in.json").write_text(json.dumps(given))
            loop.cmd_submit(host, host.where / "in.json")
        with mock.patch.object(loop_agents, "answer_all", answers), mock.patch.object(loop_judge, "judge", judge), mock.patch.object(loop_judge, "why_missed", why_missed):
            for n in range(300):
                before = json.dumps([[*x.values()] for x in host.saved.values()]), host.text()
                text = loop.cmd_next(host, "improve_quality")
                listed = loop.step(loop.State(host))[1].get("questions") if text.startswith(("DIAGNOSE", "PROPOSE")) else []
                if text.startswith("DIAGNOSE"):
                    submit({"findings": [{"question_id": q, "cause": "UNDEFINED-TERM", "owner": "model", "evidence": "e"} for q in listed]})
                elif text.startswith("PROPOSE"):
                    first, *rest = before[1].splitlines()
                    fields = first.split()[1:]
                    rnd.shuffle(fields)
                    model.write_text("\n".join([f"orders {' '.join(fields)}", *rest, f"// {n}"]) + "\n")
                    submit({"edit": {"title": f"edit {n}", "aims": [rnd.choice(listed)]}})
                elif text.startswith("The run is over"):
                    rows = host.rows("search_result")
                    full = {(r["question_id"], r["try_n"], r["search_n"]) for r in rows if r["sent_by"] == "agent" and (r["found"] or r["missing"])}
                    return host, sum(r["sent_by"] == "loop" and not r["found"] and not r["missing"] and (r["question_id"], r["try_n"], r["search_n"]) in full for r in rows)
                else:
                    self.assertNotEqual(before, (json.dumps([[*x.values()] for x in host.saved.values()]), host.text()), f"seed {seed}: {text}")
        raise AssertionError(f"seed {seed}: the run did not end: {text}")

    @staticmethod
    def decisions(host) -> list[tuple]:
        got = {d["candidate_n"]: d for d in host.rows("decision")}
        return [(c["stage"], c["title"][:16], *(got[c["candidate_n"]][k] for k in ("result", "gained", "lost"))) for c in host.rows("candidate")]

    def test_search_first_then_answers_decide(self):
        # A dropped search edit leaves its question open for another one.
        self.assertEqual(self.decisions(self.plain), [("search", "no help", "dropped", 0, 0), ("search", "summer", "kept", 1, 0), ("search", "no edit", "dropped", 0, 0),
                                                      ("answer", "summer", "kept", 1, 0), ("answer", "a note", "dropped", 0, 0),
                                                      ("answer", "no edit", "dropped", 0, 0)])
        self.assertEqual(self.plain.text(), "orders total summer\n")
        self.assertIn("Now: 2 of 3 working questions right on every try, 1 of 1 held out.", self.said[-1])

    def test_stopped_at_every_write_it_reaches_the_same_rows(self):
        self.assertGreater(self.stopped.stops, 40)
        self.assertEqual(self.decisions(self.stopped), self.decisions(self.plain))
        self.assertEqual(self.stopped.text(), self.plain.text())
        for table in ("answer", "verdict", "search_result", "transcript_step", "finding", "question_change"):
            a, b = ([{k: v for k, v in r.items() if k != "run_id"} for r in h.rows(table)] for h in (self.plain, self.stopped))
            self.assertEqual(sorted(map(json.dumps, a)), sorted(map(json.dumps, b)), table)

    def test_no_held_out_question_is_ever_printed(self):
        text = "\n".join(self.said)
        for x in ("secret-q", "101765"):
            self.assertNotIn(x, text)
        self.assertIn("99765", text)   # a working question's golden is shown to the conducting agent

    def test_a_set_that_changes_after_a_run_leaves_its_score_alone(self):
        host = self.host()
        host.saved = {t: dict(rows) for t, rows in self.plain.saved.items()}
        before, rows = loop.cmd_status(host), {q["question_id"]: q for q in host.rows("question")}
        self.assertIn("Now: 2 of 3 working questions right on every try, 1 of 1 held out.", before)
        host.load("question", [{**rows[q], "status": "retired"} for q in ("plain", "secret-q")])        # one right, one held out
        self.assertEqual(loop.cmd_status(host), before)
        host.load("question", [{**rows["plain"], "question_id": "later"}])
        host.load("golden", [{**host.rows("golden")[0], "question_id": "later"}])
        self.assertEqual(loop.cmd_status(host), before)
        self.assertEqual(set(loop.State(host).questions), {"summer", "net", "later"})                   # what the next run asks

    def open(self) -> loop.State:
        """The plain run as it stood after its first measurement, still running."""
        host = self.host()
        host.saved = {t: dict(rows) for t, rows in self.plain.saved.items()}
        run = {**host.rows("run")[0], "status": "running"}
        for t in ("finding", "candidate", "decision", "question_change"):
            host.saved[t] = {}
        host.load("run", [run])
        return loop.State(host)

    def sent_again(self, tries: dict[int, list[tuple[str, str | None, str | None]]]) -> PlainHost:
        """A run with an edit to test on search. `tries` holds what the agent sent for `summer` on each try: (text, found, missing)."""
        s = self.open()
        key = next(r for r in s.host.rows("search_result") if r["question_id"] == "summer" and r["model_version"] == s.run["base_model_version"])
        for k in [k for k, r in s.host.saved["search_result"].items() if r["question_id"] == "summer" or r["sent_by"] == "loop"]:
            del s.host.saved["search_result"][k]
        s.host.load("search_result", [{**key, "try_n": t, "search_n": n, "targets": json.dumps({"search_targets": [{"search_text": text}]}), "found": f, "missing": m}
                                      for t, sent in tries.items() for n, (text, f, m) in enumerate(sent, 1)])
        s.host.load("verdict", [{**v, "missed": None} for v in s.host.rows("verdict") if v["question_id"] == "summer" and not tries.get(v["try_n"], [("", "", None)])[-1][2]])
        (s.host.repo / "m.malloy").write_text("orders total net summer\n")
        s = loop.State(s.host)
        loop.take_edit(s, "search", ["summer"], {"title": "t", "aims": ["summer"]})
        return s.host

    def test_a_later_search_that_finds_nothing_more_does_not_send_the_searches_for_ever(self):
        """With the edit the first search finds the field, and the second returns nothing that is needed: its row names no field."""
        host = self.sent_again({n: [("look summer", None, "orders.summer"), ("look", None, "orders.summer")] for n in (1, 2, 3)})
        self.assertRegex(loop.cmd_next(host, "improve_quality"), r"saved searches again \(.*\)\. No question was answered again\.\n")
        self.assertEqual([(r["found"], r["missing"]) for r in host.rows("search_result", sent_by="loop", question_id="summer", try_n=1)], [("orders.summer", None), (None, None)])
        self.assertEqual(loop.step(loop.State(host))[0], "compare")
        self.assertIn("kept: gained 2", [loop.cmd_next(host, "improve_quality") for _ in range(2)][1])

    def test_a_field_that_came_back_unasked_and_no_longer_does_is_no_loss(self):
        """Before the edit the search for "total spend by customer" and "customer name" had also returned a field that `summer` needs. The edit gains net."""
        sent = {n: [("total spend by customer", "orders.summer", None), (name, None, None)] for n, name in ((1, "customer's name"), (2, "customer name"), (3, "customer name"))}
        for why, result, said in (("NEVER-ASKED", "kept: gained 1, lost 0", "came back for net and fewer for none"), ("NOT-RETURNED", "dropped: gained 1, lost 1", "fewer for summer"),
                                  (None, "kept: gained 1, lost 0", "it is not known whether a search asked for it, so those count neither way: summer (orders.summer)")):
            host, asked = self.sent_again(sent), []

            def why_missed(question, fields, searches, *_):
                asked.append((question, fields, [t["search_text"] for r in searches for t in json.loads(r["targets"])["search_targets"]]))
                return (f"{fields[0]}: {why or 'NEVER-ASKED'}", 0.0, "") if why or asked[-1][2][1] == "customer name" else (None, 0.0, "I am not sure")
            with mock.patch.object(loop_judge, "why_missed", why_missed):
                loop.cmd_next(host, "improve_quality")
            # Nothing else changed without a known cause. The one reply that could not be read is asked for once more.
            self.assertCountEqual(asked, [("what is summer?", ["orders.summer"], [w[0] for w in sent[n]]) for n in ((1, 2, 3) if why else (1, 1, 2, 3))])
            self.assertEqual([r["causes"] for r in host.rows("search_result", sent_by="loop", question_id="summer")], 
                             [None, f"orders.summer: {why}" if why else None, *[None, f"orders.summer: {why or 'NEVER-ASKED'}"] * 2])
            self.assertEqual(loop.State(host).not_returned().get("summer"), None)
            told = [loop.cmd_next(host, "improve_quality") for _ in range(2)][1]
            self.assertIn(result, told)
            self.assertIn(said, host.rows("decision")[0]["reason"])
            now, c = loop.State(host), host.rows("candidate")[0]
            now.hidden, now.questions["summer"]["split"] = now.hidden | {"summer"}, "holdout"
            self.assertNotIn("summer", loop.result_of(now, c)["reason"])

    LIMIT = (None, 0.0, "You've hit your usage limit")

    @staticmethod
    def replies(cause: str, limit: Any = None):
        """The judge asked why a field is missing, from the second reply on with `limit` in its place."""
        n = iter(range(1000))
        return lambda prompt, *_: limit if limit and next(n) else (
            {"fields": {x[2:]: {"why": "w", "asked": cause == "NOT-RETURNED"} for x in prompt.split("THE FIELDS:\n")[1].split("\n\n")[0].splitlines()}}, 0.0, "")

    def test_a_limit_while_the_judge_is_asked_why_a_field_went_missing_is_no_cause(self):
        """In the search stage. What was not asked is asked by the next `next`, and the edit is decided as if nothing had stopped it."""
        for cause, result in (("NOT-RETURNED", "dropped: gained 1, lost 1"), ("NEVER-ASKED", "kept: gained 1, lost 0")):
            for limit in (None, self.LIMIT):
                host = self.sent_again({n: [("customer name", "orders.summer", None)] for n in (1, 2, 3)})
                with mock.patch.object(loop_judge, "why_missed", WHY_MISSED):
                    if limit:
                        with mock.patch.object(loop_judge, "ask_judge", self.replies(cause, limit)), self.assertRaisesRegex(core.Stop, "2 of 3 tries got no verdict: .*usage limit"):
                            loop.cmd_next(host, "improve_quality")
                        self.assertEqual(len(host.rows("search_result", sent_by="loop", question_id="summer")), 1)
                    with mock.patch.object(loop_judge, "ask_judge", self.replies(cause)):
                        told = [loop.cmd_next(host, "improve_quality") for _ in range(3)][2]
                self.assertIn(result, told, (cause, limit))

    def test_a_limit_while_a_verdict_is_given_its_causes_saves_no_verdict_without_them(self):
        """In the answer stage. The edit makes net right, and with it no search returns the field that `plain` got back on every try before."""
        def answers(questions, *_):
            steps = loop_agents.steps_of([said("assistant", use("1", "get_context", search_targets=[{"search_text": "look"}])),
                                          said("user", result("1", json.dumps(host.search({"search_targets": [{"search_text": "look"}]}))))])
            yield {q: {"status": "ok", "answer_text": host.text(), "final_query": None, "answer_seconds": 1.0, "usd": 0.0, "steps": steps, "why": ""} for q in questions}

        def judge(question, g, answer, *_):
            return {"outcome": "right" if g["golden_query"].split()[-2] in answer["answer_text"].split() else "wrong", "reason": "r", "doubt": False, "doubt_reason": None, "usd": 0.0}
        for cause, result_ in (("NOT-RETURNED", "waits"), ("NEVER-ASKED", "kept")):
            ended = []
            for limit in (None, self.LIMIT):
                s = self.open()
                host = s.host
                (host.repo / "m.malloy").write_text("orders net other total\n")
                loop.take_edit(s, "answer", ["net"], {"title": "t", "aims": ["net"]})
                with mock.patch.object(loop_agents, "answer_all", answers), mock.patch.object(loop_judge, "judge", judge), mock.patch.object(loop_judge, "why_missed", WHY_MISSED):
                    if limit:
                        with mock.patch.object(loop_judge, "ask_judge", self.replies(cause, limit)), self.assertRaisesRegex(core.Stop, "of 12 answers got no verdict: .*usage limit"):
                            for _ in range(5):
                                loop.cmd_next(host, "improve_quality")
                        saved = host.rows("verdict", model_version=host.served())
                        self.assertEqual((sum(not v["missed"] for v in saved if v["question_id"] == "plain"), host.rows("decision")), (0, []))
                    with mock.patch.object(loop_judge, "ask_judge", self.replies(cause)):
                        while not host.rows("decision"):
                            loop.cmd_next(host, "improve_quality")
                self.assertEqual(host.rows("decision")[0]["result"], result_, host.rows("decision")[0]["reason"])
                ended.append((host.rows("verdict"), host.rows("decision")[0]["reason"]))
            self.assertEqual(ended[0], ended[1])

    def no_verdict(self, said_: dict[str, str], why: bool = False) -> str:
        """What is printed when the judge can be read on no try of these questions and says this instead: in place of a verdict or, with `why`,
        of why a field is missing."""
        s = self.open()
        s.host.saved["verdict"] = {k: v for k, v in s.host.saved["verdict"].items() if v["question_id"] not in said_}
        v = {"outcome": "wrong" if why else None, "doubt": None, "doubt_reason": None, "usd": 0.0}

        def says(asked, *_):
            return next(x for q, x in said_.items() if q in asked)
        with mock.patch.object(loop_judge, "judge", lambda *a: {**v, "reason": says(*a)}), mock.patch.object(loop_judge, "why_missed", lambda *a: (None, 0.0, says(*a))), \
                mock.patch.object(loop.State, "sent", lambda *_: [{"search_n": 1, "returned": "[]", "missing": "orders.hidden"}]), self.assertRaises(core.Stop) as stop:
            loop.judge(loop.State(s.host), s.host.served())
        return str(stop.exception)

    def test_what_the_judge_says_of_a_held_out_question_is_printed_only_when_it_is_a_limit(self):
        for why in (False, True):
            self.assertIn("got no verdict: a reply that could not be read\n", self.no_verdict({"secret-q": "No search asked for orders.hidden"}, why))
            self.assertIn("got no verdict: You've hit your usage limit\n", self.no_verdict({"secret-q": "You've hit your usage limit"}, why))
            self.assertIn("got no verdict: No search asked for orders.total\n", self.no_verdict({"plain": "No search asked for orders.total"}, why))

    def test_a_limit_is_quoted_before_any_other_reply(self):
        for one, other in (("plain", "secret-q"), ("secret-q", "plain")):
            self.assertIn("6 of 6 answers got no verdict: You've hit your usage limit\n", self.no_verdict({one: "I am not sure", other: "You've hit your usage limit"}))

    def test_one_reply_that_cannot_be_read_leaves_a_cause_not_known_and_loses_no_verdict(self):
        s, n = self.open(), iter(range(1000))
        v = next(v for v in s.host.rows("verdict") if v["missed"] and v["model_version"] == s.host.served())
        del s.host.saved["verdict"][tuple(v[k] for k in s.host.schema["verdict"]["key"])]
        with mock.patch.object(loop_judge, "judge", lambda *_: {k: v[k] for k in ("outcome", "reason", "doubt", "doubt_reason", "usd")}), \
                mock.patch.object(loop_judge, "why_missed", lambda *_: (next(n), (None, 0.0, "I am not sure"))[1]):
            loop.judge(loop.State(s.host), v["model_version"])
        got = next(x for x in s.host.rows("verdict") if all(x[k] == v[k] for k in s.host.schema["verdict"]["key"]))
        self.assertEqual((got, next(n)), ({**v, "missed": None}, 2))

    def test_searches_that_were_sent_and_not_yet_judged_are_sent_again(self):
        """The time was up while the judge was asked about two of three tries: those two are not saved, and the next `next` does them."""
        host = self.sent_again({n: [("customer name", "orders.summer", None)] for n in (1, 2, 3)})
        with mock.patch.object(loop_agents, "as_they_end", lambda do, items, *_: iter([{x: do(x) for x in list(items)[:1]}])), self.assertRaisesRegex(core.Stop, "2 not searched again yet"):
            loop.cmd_next(host, "improve_quality")
        self.assertEqual(loop.step(loop.State(host))[1]["tries"], [("summer", 2), ("summer", 3)])
        loop.cmd_next(host, "improve_quality")
        self.assertEqual(loop.step(loop.State(host))[0], "compare")

    def test_a_run_that_lacks_a_search_row_sends_that_try_again_once(self):
        """As older code left it: the agent's second search was not sent again, so the third was saved as the second."""
        had = ("look summer", "orders.summer", None)
        host = self.sent_again({1: [had, ("look", None, None), had], 2: [had], 3: [had]})
        loop.cmd_next(host, "improve_quality")
        rows = host.saved["search_result"]
        whole = {k: dict(r) for k, r in rows.items()}
        second, third = (next(k for k, r in rows.items() if (r["question_id"], r["try_n"], r["search_n"], r["sent_by"]) == ("summer", 1, n, "loop")) for n in (2, 3))
        rows[second] = {**rows.pop(third), "search_n": 2}
        self.assertEqual(loop.step(loop.State(host)), ("search", {"version": host.served(), "tries": [("summer", 1)]}))
        loop.cmd_next(host, "improve_quality")
        self.assertEqual((host.saved["search_result"], loop.step(loop.State(host))[0]), (whole, "compare"))

    def test_a_try_with_a_search_that_failed_is_not_known_though_the_others_found_it_all(self):
        """The results page says so too. A failed search after one that found everything names no field either."""
        s = self.open()
        base = s.run["base_model_version"]
        self.assertEqual(s.agents_found(base)["plain"], R3)
        row = next(r for r in s.host.rows("search_result") if (r["question_id"], r["try_n"], r["model_version"]) == ("plain", 1, base))
        s.host.load("search_result", [{**row, "search_n": 2, "returned": None, "found": None, "missing": None}])
        s = loop.State(s.host)
        self.assertEqual((s.agents_found(base)["plain"], s.search_tallies(base)["plain"]), ((2, 0, 2), (2, 0, 2)))

    def test_kept_search_edits_that_were_committed_stop_the_run_rather_than_be_tested_for_ever(self):
        host = self.sent_again({n: [("look", None, "orders.summer")] for n in (1, 2, 3)})
        host.load("decision", [{"run_id": host.rows("run")[0]["run_id"], "candidate_n": 1, "result": "kept", "reason": "r"}])
        with mock.patch.object(loop.State, "undiagnosed", lambda *_: []), mock.patch.object(loop.State, "not_found", lambda _: []):
            self.assertEqual(loop.step(loop.State(host))[0], "together")
            host._git("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qam", "by hand")
            with self.assertRaisesRegex(core.Stop, "Undo the commit and keep the files"):
                loop.cmd_next(host, "improve_quality")
        self.assertEqual(len(host.rows("candidate")), 1)

    def test_random_runs_end_and_no_command_is_done_for_ever(self):
        """Real agents send several searches a try, and each returns only a part of the fields. The last seed asked for tries on a model that was not served any more."""
        self.assertGreater(sum(self.random_run(seed)[1] for seed in (0, 1, 2, 34)), 3)

    def test_a_run_ends_rather_than_compare_across_a_change(self):
        s = self.open()
        self.assertEqual(loop.step(s)[0], "diagnose")
        s.host.version = "2"
        self.assertIn("server was upgraded", loop.step(s)[1]["why"])
        s.host.version = "1"
        with mock.patch.object(loop, "loop_version", lambda: "another"), mock.patch.object(loop_agents, "version", lambda: "claude 2"):
            self.assertEqual(loop.step(s)[0], "diagnose")   # these are recorded, and stop nothing
            self.assertIn("Changed since the run started: the claude CLI and the loop's own files.", loop.cmd_status(s.host))
        s.goldens["plain"]["golden_value"] = "1"
        self.assertIn("goldens changed", loop.step(s)[1]["why"])

    def test_agents_that_could_not_run_leave_no_row(self):
        s = self.open()
        fine = {"status": "ok", "answer_text": "42", "final_query": None, "answer_seconds": 1.0, "usd": 0.0, "steps": [], "why": ""}
        got = {(q, 1): {**fine, "status": "error", "why": "a usage limit"} if n < 2 else fine for n, q in enumerate(s.questions)}
        s.host.saved["answer"], s.host.saved["verdict"] = {}, {}
        with mock.patch.object(loop_agents, "answer_all", lambda *a: iter([got])), self.assertRaisesRegex(core.Stop, "2 of 4 agents .*a usage limit"):
            loop.answer(s, s.host.served(), [(q, 1) for q in s.questions])
        self.assertEqual({r["question_id"] for r in s.host.rows("answer")}, set(list(s.questions)[2:]))
        none = {"outcome": None, "reason": "a usage limit", "doubt": None, "doubt_reason": None, "usd": 0.0}
        s = loop.State(s.host)
        with mock.patch.object(loop_judge, "judge", lambda *a: none), self.assertRaisesRegex(core.Stop, "2 of 2 answers got no verdict: a usage limit"):
            loop.judge(s, s.host.served())
        self.assertEqual(s.host.rows("verdict"), [])

    def test_a_try_that_was_killed_is_asked_again_and_is_never_taken_for_right(self):
        """One try of all of them: too few to look like an outage. `plain` was right on every try before."""
        limit = "You've hit your individual spend limit, run /usage-credits. Your 5-hour limit resets 10:10am (UTC)"
        events = [{"type": "system", "subtype": "init", "tools": BOTH}, said("assistant", {"type": "text", "text": limit}),
                  {"type": "result", "subtype": "success", "is_error": True, "result": limit}]
        with mock.patch.object(loop_agents, "run_claude", lambda *a: (events, 1.0)):
            refused = loop_agents.answer("q", {"environment": "e", "package": "p", "mcp_url": "u"}, "m", ())
        killed = {**refused, "why": "it ended without a word", "refused": False}
        fine = {**killed, "status": "ok", "answer_text": "orders total"}
        right = {"outcome": "right", "reason": "r", "doubt": False, "doubt_reason": None, "usd": 0.0}
        unread = {**right, "outcome": None, "reason": "the judge's reply could not be read: hm"}

        def run(agents, judges=(right,)):
            """Commands until the try is settled or one stops, from a run that lacks try 2 of `plain`."""
            s, asked, stop = self.open(), [], None
            host, base, agents, judges = s.host, s.run["base_model_version"], iter(agents), iter(judges)
            for t in ("answer", "verdict"):
                host.saved[t] = {k: r for k, r in host.saved[t].items() if (r["question_id"], r["try_n"], r["model_version"]) != ("plain", 2, base)}

            def answers(questions, *a):
                asked.append(list(questions))
                return [{q: next(agents) for q in questions}]
            with mock.patch.object(loop_agents, "answer_all", answers), mock.patch.object(loop_judge, "judge", lambda *a: next(judges)):
                while not stop and loop.step(loop.State(host))[0] in ("answer", "judge"):
                    try:
                        loop.cmd_next(host, "improve_quality")
                    except core.Stop as e:
                        stop = str(e)
            s = loop.State(host)
            return s, asked, stop, "plain" in s.right(base), loop.summary(s)
        s, asked, stop, right_, _ = run([refused, refused])
        self.assertIn("1 of 1 agents could not run: You've hit your", stop)
        self.assertEqual((asked, right_, s.missing(s.run["base_model_version"], {"plain": core.TRIES})), ([[("plain", 2)]] * 2, False, [("plain", 2)]))
        _, asked, stop, right_, text = run([killed, fine])
        self.assertEqual((asked, stop, right_, "not scored" in text), ([[("plain", 2)]] * 2, None, True, False))
        for given in (([killed, killed],), ([fine], [unread, unread])):
            s, _, stop, right_, text = run(*given)
            self.assertEqual((stop, right_), (None, False))
            self.assertIn("0 of 3 working questions right on every try, 1 of 1 held out, 1 not scored on every try (plain).", text)
            self.assertNotIn("plain", loop.step(s)[1]["questions"])     # it has no wrong answer to find the cause of
        s, _, stop, _, _ = run([fine], [{**unread, "reason": limit}] * 2)
        self.assertIn("1 of 1 answers got no verdict", stop)
        self.assertEqual(len(s.unjudged(s.run["base_model_version"])), 1)

    def test_a_step_that_is_cut_off_keeps_every_answer_that_ended(self):
        s, asked = self.open(), []
        s.host.saved["answer"] = {}

        def answers(questions, *_):
            asked.append(list(questions))
            for n, q in enumerate(list(questions)):
                if len(asked) == 1 and n == 2:
                    raise Stopped
                yield {q: {"status": "ok", "answer_text": "42", "final_query": None, "answer_seconds": 1.0, "usd": 0.0, "steps": [], "why": ""}}
        with mock.patch.object(loop_agents, "answer_all", answers):
            with self.assertRaises(Stopped):
                loop.cmd_next(s.host, "improve_quality")
            self.assertEqual(loop.step(loop.State(s.host))[0], "answer")   # half a try is compared with nothing
            loop.cmd_next(s.host, "improve_quality")
        self.assertEqual(asked, [[(q, 1) for q in s.questions], [(q, 1) for q in s.questions][2:]])

    def test_what_a_turn_had_no_time_for_is_asked_by_the_next(self):
        """Answers, then verdicts: the time is up soon after the first of each. Every command saves some, and none is lost."""
        s = self.open()
        s.host.saved["answer"], s.host.saved["verdict"], left = {}, {}, [1.0]
        fine = {"status": "ok", "answer_text": "42", "final_query": None, "answer_seconds": 1.0, "usd": 0.0, "steps": [], "why": ""}

        def answer(question, *_):
            time.sleep(0.02)
            left[0] = 0.0
            return fine

        def judge(question, *_):
            time.sleep(0.02)
            left[0] = 0.0
            return {"outcome": "right", "reason": "r", "doubt": False, "doubt_reason": None, "usd": 0.0}
        s.host.settings["parallel"], s.host.left = 1, lambda: left[0]
        with mock.patch.object(loop_agents, "answer", answer), mock.patch.object(loop_agents, "mcp_tools", lambda url: []), \
                mock.patch.object(loop_judge, "judge", judge):
            for table, step_ in (("answer", "answer"), ("verdict", "judge")):
                stops = 0
                while loop.step(loop.State(s.host))[0] == step_:
                    left[0], before = 1.0, len(s.host.rows(table))
                    try:
                        loop.cmd_next(s.host, "improve_quality")
                    except core.Stop as e:
                        stops += 1
                        self.assertRegex(str(e), "time was nearly up. What had ended is saved, and \\d+ not (answered|judged) yet")
                    self.assertGreater(len(s.host.rows(table)), before)
                self.assertGreater(stops, 0)
        self.assertEqual((len(s.host.rows("answer")), len(s.host.rows("verdict"))), (12, 12))
        # Every answer is right, and what its searches lacked is said all the same.
        self.assertEqual({v["missed"] for v in s.host.rows("verdict")}, {None, "orders.summer: NOT-RETURNED", "orders.net: NOT-RETURNED"})

    def test_no_agent_is_asked_when_search_ranks_another_way(self):
        s = self.open()
        s.host.mode = "semantic"
        with mock.patch.object(loop_agents, "answer_all") as asked, self.assertRaisesRegex(core.Stop, "Nothing was asked"):
            loop.answer(s, s.host.served(), [("plain", 1)])
        asked.assert_not_called()

    def test_a_run_that_ends_puts_an_undecided_edit_back(self):
        s = self.open()
        before = s.host.text()
        (s.host.repo / "m.malloy").write_text("orders total summer\n")
        loop.take_edit(s, "search", ["summer"], {"title": "t", "aims": ["summer"]})
        s.host.version = "2"
        self.assertIn("server was upgraded", loop.cmd_next(s.host, "improve_quality"))
        self.assertEqual(s.host.text(), before)
        self.assertEqual([d["result"] for d in s.host.rows("decision")], ["dropped"])

    def test_an_edit_the_search_stage_dropped_may_be_tried_once_on_answers(self):
        s = self.open()
        host, model = s.host, s.host.repo / "m.malloy"
        host.load("finding", [{"run_id": s.run["run_id"], "model_version": host.served(), "question_id": q, "cause": "UNDEFINED-TERM",
                               "owner": "model", "evidence": "e"} for q in ("summer", "net")])
        text = "orders total\n// what summer is\n"

        def hand_in(given):
            (host.where / "in.json").write_text(json.dumps(given))
            return loop.cmd_submit(host, host.where / "in.json")
        edit = {"edit": {"title": "say what summer is", "aims": ["summer"]}}
        model.write_text(text)
        hand_in(edit)
        while (now := loop.step(loop.State(host)))[0] not in ("propose", "put_back"):
            loop.cmd_next(host, "improve_quality")
        self.assertEqual((now[0], now[1]["stage"], host.text()), ("propose", "search", "orders total\n"))
        hand_in({"no_edit": "search cannot show it"})
        self.assertIn("may be handed in once more here", loop.cmd_next(host, "improve_quality"))
        model.write_text(text)
        hand_in(edit)
        self.assertEqual([c["stage"] for c in host.rows("candidate")], ["search", "search", "answer"])
        c = host.rows("candidate")[-1]
        host.load("decision", [{"run_id": c["run_id"], "candidate_n": c["candidate_n"], "result": "dropped"}])
        with self.assertRaisesRegex(core.Stop, "same model as an earlier candidate of this stage"):
            hand_in(edit)

    def test_one_question_may_go_without_a_verdict(self):
        s = self.open()
        s.verdicts = [v for v in s.verdicts if v["question_id"] != "plain"]
        self.assertIsNone(s.unusable(s.run["base_model_version"]))
        s.verdicts = [v for v in s.verdicts if v["question_id"] != "net"]
        self.assertIn("2 of 4", s.unusable(s.run["base_model_version"]))

    def test_diagnose_shows_what_was_searched_for(self):
        self.assertIn("it searched for: x", next(x for x in self.said if x.startswith("DIAGNOSE")))

    def test_goldens_that_name_no_field_skip_the_search_stage_and_it_says_so(self):
        s = self.open()
        for g in s.goldens.values():
            g["query_gives"] = None
        s.search_results = []
        self.assertEqual(s.not_found(), [])
        self.assertIn("The search stage is skipped", loop.summary(s))
        first, *rest = s.goldens.values()                  # a golden with only a rubric has no query to run, and is not called broken
        first.update(golden_value=None, golden_query=None)
        for g in rest:
            g.update(golden_query="run: x", query_gives="nothing: it does not run")
        self.assertIn(f"skipped, by their goldens: 1 with only a rubric, {len(rest)} with no query that runs on this model.", loop.summary(s))
        rest[0]["query_gives"] = loop_golden.GIVES
        self.assertIn(f"leaves out {len(rest)} of {len(rest) + 1} questions, by their goldens: 1 with only a rubric", loop.without_fields(s))

    def test_a_search_that_is_no_longer_answered_is_not_a_loss(self):
        s = self.open()
        with mock.patch.object(s.host, "search", lambda *a: None), self.assertRaisesRegex(core.Stop, "says nothing about the model"):
            loop.search(s, s.host.served(), [("plain", 1)])

    def test_only_a_doubt_that_is_left_with_the_edit_in_the_model_counts(self):
        s, c = self.open(), {"base_model_version": "old", "model_version": "new", "stage": "answer", "aims": "net"}
        s.verdicts = [{"question_id": q, "model_version": v, "try_n": 1, "outcome": "right", "doubt": True} for q, v in (("plain", "old"), ("net", "new"))]
        self.assertEqual(loop.doubted(s, c), {"net"})

    def test_a_run_with_a_doubted_golden_always_waits_for_a_person(self):
        """However its last edit was handed in, and with a held-out question counted and not named."""
        for who, named in (("plain", "the golden of plain, which"), ("secret-q", "the golden of 1 held out, which")):
            for hand_in in ({"no_edit": "nothing to try"}, {"needs_person": "what net is", "aims": ["net"]}, None):
                with self.subTest(who=who, hand_in=hand_in):
                    s = self.open()
                    v = next(v for v in s.verdicts if v["question_id"] == who and v["model_version"] == s.run["base_model_version"])
                    s.host.load("verdict", [{**v, "doubt": True}])
                    if hand_in:
                        loop.take_no_edit(loop.State(s.host), "answer", ["net"], "why", hand_in.get("aims"))
                    loop.end(loop.State(s.host), "done")
                    r = loop.State(s.host).last
                    self.assertEqual(r["status"], "waiting_for_person")
                    self.assertIn(f"a person has to check {named} the judge doubts", r["stop_reason"])

    def test_an_agent_cannot_say_that_a_golden_is_right(self):
        """Its commands have no terminal. It is told so before a row is read: the folder here does not exist."""
        with mock.patch.object(sys, "stdin", io.StringIO("right\n")), mock.patch.object(sys, "stdout", io.StringIO()) as said:
            code = loop_host_local.main(["golden-is-right", "--loop", "/nowhere", "--question", "x", "--approved-by", "the set's owner"])
        self.assertEqual(code, 1)
        self.assertIn("An agent must not run this", said.getvalue())

    def test_a_person_can_say_that_a_doubted_golden_is_right(self):
        s = self.open()
        best = s.run["base_model_version"]
        s.host.load("verdict", [{**v, "doubt": True, "doubt_reason": f"{v['question_id']} looks wrong"} for v in s.verdicts
                                if v["question_id"] in ("plain", "secret-q") and v["model_version"] == best])
        with self.assertRaisesRegex(core.Stop, "a run is going on"):
            loop.golden_is_right(s.host, "plain", "the owner", lambda shown: True)
        with mock.patch.object(loop, "now", lambda: "2026-01-01 00:00:00"):
            loop.end(loop.State(s.host), "done")
        s.host.load("run", [{"run_id": "later", "kind": "measure_latency", "target": "x", "status": "ended", "started_at": "2027-01-01 00:00:00"}])
        stamp, before = s.set_version(), s.host.rows("golden")
        with self.assertRaisesRegex(core.Stop, "no doubt about the golden of net waits. Those that wait: plain, secret-q"):
            loop.golden_is_right(s.host, "net", "the owner", lambda shown: True)
        self.assertIn("Nothing was saved", loop.golden_is_right(s.host, "plain", "the owner", lambda shown: False))
        self.assertEqual(s.host.rows("golden"), before)
        (plain,) = [g for g in before if g["question_id"] == "plain"]
        for status, why in (("proposed", "is proposed, not approved yet"), ("retired", "no doubt about the golden of plain waits. Those that wait: secret-q")):
            s.host.load("golden", [{**plain, "status": status}], by_a_person=True)
            with self.assertRaisesRegex(core.Stop, why):
                loop.golden_is_right(s.host, "plain", "the owner", lambda shown: True)
        s.host.load("golden", [plain], by_a_person=True)
        for q, left, status in (("plain", {"secret-q"}, "waiting_for_person"), ("secret-q", set(), "ended")):
            shown = []
            with mock.patch.object(loop, "now", lambda: "2026-01-02 00:00:00"):
                loop.golden_is_right(s.host, q, "the owner", lambda text: not shown.append(text))
            self.assertIn(f"- {q} looks wrong", shown[0])
            after = loop.State(s.host, "_quality")
            self.assertEqual((after.doubts(best), after.last["status"], after.set_version()), (left, status, stamp))
            self.assertEqual({k: v for k, v in after.goldens[q].items() if k[:9] != "approved_"},
                             {k: v for k, v in s.goldens[q].items() if k[:9] != "approved_"})
            self.assertEqual((after.goldens[q]["approved_by"], after.goldens[q]["approved_at"]), ("the owner", "2026-01-02 00:00:00"))
        self.assertNotIn("doubted", loop.summary(after))

    def test_status_tells_a_doubt_that_stands_from_one_a_kept_edit_ended(self):
        s = self.open()
        best = s.answered_best()
        s.verdicts = [{"question_id": q, "try_n": 1, "outcome": "wrong", "model_version": v, "doubt": True}
                      for q, v in (("plain", best), ("summer", "another"))]
        self.assertNotIn("had to be asked for", loop.summary(s))
        s.host.load("transcript_step", [{"run_id": s.last["run_id"], "model_version": best, "question_id": "plain", "try_n": 1, "step_n": 9, "kind": "asked",
                                         "tool": None, "is_error": False, "text": loop_agents.FINISH}])
        said = loop.summary(s)
        self.assertRegex(said, r"\n1 of \d+ answers had to be asked for")
        self.assertIn("doubts the golden of plain. A person", said)
        self.assertIn("not with this one, it doubted the golden of summer.", said)

    def test_a_waiting_edit_that_was_made_again_and_kept_asks_a_person_nothing(self):
        def diff(*lines):
            return "diff --git a/m b/m\n--- a/m\n+++ b/m\n@@ -1 +1 @@\n" + "".join(f"{x}\n" for x in lines)
        for later, result, status in ((diff("-private x", "+public x", "+more"), "dropped", "ended"),
                                      (diff("+more"), "waits", "waiting_for_person")):
            with self.subTest(result):
                s = self.open()
                for n, (d, got) in enumerate(((diff("-private x", "+public x"), "waits"), (later, "kept")), 1):
                    loop.save_candidate(s, "answer", f"t{n}", d, ["plain"], f"m{n}", s.run["base_model_version"])
                    loop.save_decision(s, n, {"result": got, "reason": "why"}, None, "script")
                    s = loop.State(s.host)
                loop.end(s, "done")
                s = loop.State(s.host)
                self.assertEqual((s.decided[1]["result"], s.last["status"]), (result, status))

    def test_a_waiting_edit_whose_question_a_later_one_mended_is_not_needed_any_more(self):
        """`summer` is wrong at the start, and right with the edit kept later. `net` stays wrong."""
        for aims, result, status in ((["summer"], "dropped", "ended"), (["summer", "net"], "waits", "waiting_for_person")):
            s = self.open()
            for n, (version, got) in enumerate((("m1", "waits"), (self.plain.served(), "kept")), 1):
                loop.save_candidate(s, "answer", f"t{n}", f"diff --git a/m b/m\n+{n}\n", aims, version, s.run["base_model_version"])
                loop.save_decision(s, n, {"result": got, "reason": "why"}, None, "script")
                s = loop.State(s.host)
            said = loop.end(s, "done")
            s = loop.State(s.host)
            self.assertEqual((s.decided[1]["result"], s.last["status"]), (result, status))
            self.assertEqual("not needed any more: the questions it was to mend are right on every try" in said, result == "dropped")
            self.assertEqual("and candidate_n = 1\" | git apply" in said, result == "waits")       # what the person does with it

    def test_search_edits_together_and_an_edit_of_a_question_that_is_seldom_wrong_wait_on(self):
        """Three right tries later say nothing of either."""
        for together, tries in ((True, 3), (False, 1)):
            s = self.open()
            base, best = s.run["base_model_version"], self.plain.served()
            for v in s.host.rows("verdict"):
                if (v["model_version"], v["question_id"]) == (base, "summer") and v["try_n"] > tries:
                    s.host.load("verdict", [{**v, "outcome": "right"}])
            edits = [("search", "m1", "kept")] * together + [("answer", "m1", "waits"), ("answer", best, "kept")]
            for n, (stage, version, got) in enumerate(edits, 1):
                loop.save_candidate(s, stage, f"t{n}", f"diff --git a/m b/m\n+{n}\n", ["summer"], version, base)
                loop.save_decision(s, n, {"result": got, "reason": "why"}, None, "script")
                s = loop.State(s.host)
            loop.settle(s)
            self.assertEqual(loop.State(s.host).decided[1 + together]["result"], "waits", together)

    def test_undoing_an_edit_that_waited_leaves_the_kept_ones(self):
        """The printed steps, run in a model's folder inside a checkout. Both edits make a new file too."""
        with tempfile.TemporaryDirectory() as d:
            top = pathlib.Path(d).resolve()
            repo = a_model(top, {"m.malloy": "".join(f"line {n}\n" for n in range(20))})
            host, git = loop_host_local.open_host(top, core.schema()), {**os.environ, **{f"GIT_{w}_{k}": "t@example.com" for w in ("AUTHOR", "COMMITTER") for k in ("NAME", "EMAIL")}}
            m = repo / "m.malloy"
            def run(command):
                subprocess.run(command, shell=True, check=True, cwd=repo, env=git, capture_output=True)
            m.write_text(m.read_text().replace("line 2\n", "kept\n"))
            (repo / "kept.malloy").write_text("k\n")
            kept = loop.diff_of(host.changed([]))
            m.write_text(m.read_text().replace("line 15\n", "it's \"waited\"\n"))
            (repo / "waited.malloy").write_text("w\n")
            host.load("candidate", [{"run_id": "r", "candidate_n": 7, "stage": "answer", "diff": loop.diff_of(host.changed([kept]))}])
            host.put_back(host.rows("candidate")[0]["diff"])
            before = {p.name: p.read_text() for p in repo.glob("*.malloy")}
            add, put = (x.strip() for x in host.how_to_take("r", [7]).splitlines() if x.startswith("     "))
            run(add)
            run(put)
            self.assertIn('it\'s "waited"', m.read_text())
            self.assertTrue((repo / "waited.malloy").exists())
            run("git revert --no-edit HEAD")
            self.assertEqual({p.name: p.read_text() for p in repo.glob("*.malloy")}, before)
            self.assertIn("kept\n", before["m.malloy"])

    def test_a_wrong_answer_is_shown_for_a_question_that_an_edit_broke_and_never_for_a_held_out_one(self):
        s = self.open()
        n = loop.save_candidate(s, "answer", "t", "d", ["net"], "m1", s.run["base_model_version"])
        for q in ("plain", "secret-q"):
            key = {"run_id": s.run["run_id"], "model_version": "m1", "question_id": q, "try_n": 1}
            s.host.load_all({"answer": [{**key, "status": "ok", "answer_text": f"said of {q}", "final_query": f"run: {q}"}],
                             "verdict": [{**key, "outcome": "wrong", "reason": f"judged {q}"}],
                             "question_change": [{"run_id": key["run_id"], "candidate_n": n, "question_id": q, "move": "lost"}]})
        s = loop.State(s.host)
        said = loop.broken(s, s.open)
        for x in ("plain got worse: what is plain?", "said of plain", "judged plain", "run: plain"):
            self.assertIn(x, said)
        self.assertNotIn("secret-q", said)

    def take(self, s: loop.State, model: str, **edit: Any) -> str:
        (s.host.repo / "m.malloy").write_text(model)
        return loop.take_edit(s, "answer", ["summer"], {"title": "t", "aims": ["summer"], **edit})

    def test_an_edit_that_moves_a_golden_is_refused_and_one_that_brings_it_back_is_not(self):
        s = self.open()
        with self.assertRaisesRegex(core.Stop, r"(?s)changes what a golden's query gives.*not give the approved value: plain and 1 held out") as e:
            self.take(s, "orders total summer\n// broken total\n")
        self.assertNotIn("secret-q", str(e.exception))
        for g in s.goldens.values():
            g["query_gives"] = "another value: 1 and 2"       # as if none had given its value when the run started
        for text in ("orders total summer\n// broken total\n", "orders total summer\n"):
            self.assertIn("is saved and served", self.take(s, text))

    def test_a_query_that_does_not_give_its_value_at_the_start_is_said_and_stops_nothing(self):
        host = self.host()
        (host.repo / "m.malloy").write_text("orders total\n// broken total\n")
        with mock.patch.object(host, "changed", lambda kept: []):
            said = loop.cmd_next(host, "improve_quality")
        self.assertIn("does not give the approved value: plain and 1 held out", said)
        self.assertRegex(said, r"What the queries of \d+ goldens give on this model: .* Another value: 2\.")
        s = loop.State(host)
        self.assertEqual((loop.step(s)[0], s.goldens["plain"]["query_gives"], s.goldens["net"]["query_gives"]), ("answer", "another value: value 98765 and 0", "the approved value"))

    def test_a_shorter_query_is_taken_when_it_gives_the_value_with_less_logic_of_its_own(self):
        s = self.open()
        long, short = "run: orders -> { aggregate: x is a.sum() / b.sum() }", "run: orders -> { aggregate: summer }"
        s.goldens["summer"]["golden_query"] = long
        value = json.loads(s.goldens["summer"]["golden_value"])
        answers = {long: value, short: value, "run: orders -> { aggregate: other }": 1, "run: orders -> { aggregate: y is a.sum() / c.sum() }": value}
        plain = s.host.query
        s.host.query = lambda q, givens=None: ([{"x": answers[q]}], {"sourceName": "orders", "measures": [q.split()[-2]]}, None) if q in answers else plain(q)
        for given, why in (({"summer": "run: orders -> { aggregate: other }"}, "summer: it gives another value"), ({"secret-q": short}, "only working questions"),
                           ({"summer": "run: orders -> { aggregate: y is a.sum() / c.sum() }"}, "writes as much logic itself")):
            with self.assertRaisesRegex(core.Stop, f"(?s){why}"):
                self.take(s, "orders total summer\n", queries=given)
        answers[long] = 1       # the shorter one does not excuse an edit that moves the golden's own query
        with self.assertRaisesRegex(core.Stop, "(?s)changes what a golden's query gives.*summer"):
            self.take(s, "orders total summer\n", queries={"summer": short})
        answers[long] = value
        self.take(s, "orders total summer\n", queries={"summer": short})
        c = loop.State(s.host).open
        s = loop.State(s.host)
        self.assertEqual((s.query_of("summer", c["model_version"]), s.shorter(c["base_model_version"])), (short, {}))
        self.assertNotIn(short, loop.summary(s))        # not before the edit is kept
        loop.save_decision(s, c["candidate_n"], {"result": "kept", "reason": "r"}, None, "script")
        self.assertIn(f"summer: {short}", loop.summary(loop.State(s.host)))
        self.assertEqual(s.host.rows("golden"), self.plain.rows("golden"))

    def test_a_golden_that_a_kept_edit_mended_is_guarded_from_then_on(self):
        s = self.open()
        s.host.load("golden", [{**g, "query_gives": "another value: 1 and 2"} for g in s.goldens.values()], by_a_person=True)
        self.take(loop.State(s.host), "orders total summer\n")
        s = loop.State(s.host)
        with mock.patch.object(loop, "result_of", lambda *a: {"result": "kept", "reason": "r", "gained": 1, "lost": 0}), mock.patch.object(loop, "not_seen", lambda *a: ""):
            loop.decide(s, s.open)
        s = loop.State(s.host)
        self.assertEqual({g["query_gives"] for g in s.goldens.values()}, {"the approved value"})
        with self.assertRaisesRegex(core.Stop, "changes what a golden's query gives"):
            self.take(s, "orders total summer\n// broken total\n")

    def test_the_needed_fields_of_a_model_are_read_once(self):
        s = self.open()
        with mock.patch.object(s.host, "query", side_effect=AssertionError("a golden's query ran again")):
            self.assertEqual(s.needed(s.run["base_model_version"], ["plain"]), {"plain": s.needs("plain")})

    def test_a_query_is_shorter_when_it_leaves_out_a_filter_that_belongs_in_the_model(self):
        before = "run: orders -> { where: status = 'Done', year = 2025; aggregate: buyers }"
        said = [{"part": "status = 'Done'", "home": "model"}, {"part": "year = 2025", "home": "query"}]
        for new, less in (("run: orders -> { where: year = 2025; aggregate: done_buyers }", True), ("run: orders -> { where: status='Done'; aggregate: buyers }", False),
                          ("run: orders -> { where: year = 2025; aggregate: n is buyers + 0 }", False)):
            self.assertEqual(loop_golden.drops_logic(new, before, said), less, new)

    def test_a_right_answer_that_rebuilt_a_measure_search_did_not_return_is_a_search_problem(self):
        s = self.open()
        base = s.run["base_model_version"]
        s.host.load("finding", [{"run_id": s.run["run_id"], "model_version": base, "question_id": q, "cause": "OTHER", "owner": "set", "evidence": "e"} for q in ("summer", "net")])
        for way, listed in (("returned", False), ("not returned", True)):
            s.host.load("answer", [{**a, "measures": f"orders.total: {way}"} for a in s.host.rows("answer") if a["question_id"] == "plain" and a["model_version"] == base])
            s.host.load("search_result", [{**r, "missing": "orders.total" if listed else None} for r in s.host.rows("search_result") if r["question_id"] == "plain" and r["model_version"] == base])
            s.host.load("verdict", [{**r, "missed": "orders.total: NOT-RETURNED" if listed else None} for r in s.host.rows("verdict") if r["question_id"] == "plain" and r["model_version"] == base])
            s = loop.State(s.host)
            self.assertEqual("plain" in s.not_found(), listed)
            self.assertIn(f"- plain, try 1: orders.total: {way}", loop.ask_diagnose(s, base, ["net"]))
        self.assertIn("did not use the measure of the golden's query, and search did not return it", loop.ask_propose(s, "search", ["plain"]))
        self.assertIn("plain (3 of 3 tries)", loop.summary(s))
        # An edit after which they use it is a gain, though every answer was right before.
        s.host.load("candidate", [{"run_id": s.run["run_id"], "candidate_n": 1, "stage": "answer", "base_model_version": base, "model_version": "v", "title": "t", "diff": "d", "aims": "plain"}])
        for table in ("answer", "verdict"):
            s.host.load(table, [{**r, "model_version": "v", **({"measures": "all used"} if table == "answer" else {})} for r in s.host.rows(table) if r["model_version"] == base])
        s = loop.State(s.host)
        got = loop.result_of(s, s.open)
        self.assertEqual((got["result"], got["gained"]), ("kept", 1))
        self.assertIn("now use the model's measure", got["reason"])

    def test_an_edit_that_holds_an_answer_is_refused(self):
        s = self.open()
        for value, name in ((99765, "summer"), (101765, "1 held out")):
            (s.host.repo / "m.malloy").write_text(f"orders total\n// it was {value}\n")
            with self.assertRaisesRegex(core.Stop, f"holds the answer to {name}"):
                loop.take_edit(s, "answer", ["summer"], {"title": "t", "aims": ["summer"]})


if __name__ == "__main__":
    unittest.main()
