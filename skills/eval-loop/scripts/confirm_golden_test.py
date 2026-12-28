#!/usr/bin/env python3
"""confirm_golden.py: what the confirming agent is given, and what of its reply a golden is verified on. No agent
and no server: both are stand-ins."""
import argparse
import concurrent.futures
import contextlib
import io
import json
import pathlib
import re
import shlex
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

sys.dont_write_bytecode = True
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import agent_harness  # noqa: E402
import confirm_golden as cg  # noqa: E402
import derive_keys  # noqa: E402
import golden_routes as gr  # noqa: E402
import history_server  # noqa: E402
import ledger  # noqa: E402
from boxes import golden_rules, propose_rules  # noqa: E402
from golden_routes_test import Base  # noqa: E402

Q = "run: order_items -> { aggregate: revenue is total_sales }"
MONTHS = "run: order_items -> { group_by: m; aggregate: revenue is total_sales }"
LINES = "run: order_items -> { aggregate: lines is count(), ids is count(id) }"
NOTE = "PRIVATE-REASONING"
CASES = [
    {"qid": "rev", "question": "Revenue?", "split": "dev", "goldenRevision": 3, "goldenSha": "stamp",
     "golden": {"authority": "model_definition", "kind": "scalar", "value": {"revenue": 10.0}, "status": "provisional",
                "canonicalQuery": f"// {NOTE}\n# {NOTE}\n{Q} -- {NOTE}", "rubric": {"notes": NOTE},
                "definitions": [{"term": "revenue", "source": "attested", "convention": "rev", "why": NOTE}],
                "verification": {"verifyQuery": "run: raw", "method": NOTE}, "evidence": [{"result": NOTE}]}},
    {"qid": "months", "question": "Revenue by month?", "split": "dev",
     "golden": {"authority": "data", "kind": "rows", "status": "provisional", "canonicalQuery": MONTHS,
                "value": [{"m": 1, "revenue": 4.0}, {"m": 2, "revenue": 6.0}]}},
    {"qid": "held", "question": "Orders?", "split": "holdout",
     "golden": {"authority": "data", "kind": "scalar", "value": {"revenue": 10.0}, "status": "provisional",
                "canonicalQuery": Q}},
    {"qid": "done", "question": "Done?", "split": "dev",
     "golden": {"authority": "data", "kind": "scalar", "value": {"n": 1}, "status": "verified", "canonicalQuery": Q}},
    {"qid": "gap", "question": "Before 1990?", "split": "dev",
     "golden": {"authority": "data", "kind": "unanswerable", "status": "provisional"}},
]


def ok(rows, **more):
    return {"rows": rows, "error": None, **more}


class Confirm(Base):
    def setUp(self):
        super().setUp()
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in CASES))
        meta = json.loads((self.set / "set.json").read_text())
        (self.set / "set.json").write_text(json.dumps({**meta, "conventions": [
            {"id": "rev", "term": "revenue", "means": "price paid", "source": {"by": NOTE, "when": NOTE}},
            {"id": "other", "term": "x", "means": "not this golden's"}]}))
        ledger.seal_set(self.set)
        self.answers = {Q: ok([{"revenue": 10.0}]), LINES: ok([{"lines": 7, "ids": 7}]),
                        MONTHS: ok([{"m": 1, "revenue": 4.0}, {"m": 2, "revenue": 6.0}])}
        self.said = {"verdict": "confirmed", "why": "nothing is counted twice", "checks": [{"n": 1, "shows": "one line an id"}]}
        self.runs, self.prompts, self.calls, self.partial = [LINES], [], [], None
        self.after = lambda: None
        # The truth package, when a test gives the set one: what each query gives there.
        self.raw, self.on_raw = None, {}
        for patch in (mock.patch.object(cg, "SPAWN", self.agent),
                      mock.patch.object(gr, "SEND", lambda *a, **kw: self.answers[cg.bare_query(a[4])]),
                      mock.patch.object(cg.publisher_rest, "timed_query",
                                        lambda *a, **kw: (self.on_raw if a[2] == "truth" else self.answers)[a[4]]),
                      mock.patch.object(cg.verify_goldens, "truth_rows", lambda a, q, givens=None: (
                          self.on_raw[cg.bare_query(q)]["rows"], self.on_raw[cg.bare_query(q)].get("error"))),
                      mock.patch.object(derive_keys, "fetch_truth", self.fetch_truth),
                      mock.patch.object(cg.publisher_rest, "givens_taken", lambda *a: a[4]),
                      mock.patch.object(cg.publisher_rest, "served_model_files",
                                        lambda *a: ({"m.malloy": "source: order_items"}, self.partial))):
            patch.start()
            self.addCleanup(patch.stop)

    YEARS = "run: order_items -> { aggregate: last is max(year) }"

    def refusal(self, result, rows, **golden):
        """The set with one refusal, whose query gives `rows` now."""
        (self.set / "cases.jsonl").write_text(json.dumps({**CASES[0], "golden": {
            "authority": "data", "kind": "unanswerable", "status": "provisional", "rubric": {"notes": NOTE},
            "evidence": [{"query": self.YEARS, "result": result}], **golden}}) + "\n")
        self.answers[self.YEARS] = ok(rows)
        self.forget()

    def test_a_refusal_whose_query_finds_rows_is_decided_by_the_agent(self):
        for verdict, outcome, status in (("confirmed", "verified", "verified"), ("wrong", "wrong", "needs_review"),
                                         ("cannot_tell", "cannot_tell", "needs_review")):
            with self.subTest(verdict=verdict):
                self.refusal("One row: last 2017", [{"last": 2017}])
                self.said = {**self.said, "verdict": verdict, "missing": "a person's word"}
                n = len(self.prompts)
                self.assertEqual(self.confirm()["rev"]["outcome"], outcome)
                self.assertEqual((self.golden()["status"], len(self.prompts)), (status, n + 1))
        self.assertEqual(self.golden()["needsReviewBecause"], "unchecked")
        item = json.loads(self.prompts[0][self.prompts[0].rindex('\n{\n "question"'):])
        self.assertEqual(item, {"question": "Revenue?", "evidence": [
            {"query": self.YEARS, "said": "One row: last 2017", "rowsNow": [{"last": 2017}]}]})
        self.assertIn("this data cannot answer the question", self.prompts[0])
        self.assertNotIn(NOTE, self.prompts[0])

    def test_a_refusal_s_verdict_is_kept_until_its_rows_change_and_its_own_query_is_no_check(self):
        self.refusal("One row: last 2017", [{"last": 2017}])
        self.confirm()
        self.assertEqual(self.golden()["verifiedBy"], golden_rules.VERIFIED_BY_CRITERIA)
        case = gr.cases_by_qid(self.set)["rev"]
        case["golden"]["status"] = "provisional"
        (self.set / "cases.jsonl").write_text(json.dumps(case) + "\n")
        self.confirm()
        self.assertEqual((len(self.prompts), self.golden()["status"]), (1, "verified"))
        (self.set / "cases.jsonl").write_text(json.dumps(case) + "\n")
        self.answers[self.YEARS] = ok([{"last": 2019}])
        self.runs = [self.YEARS]
        self.assertEqual((self.confirm()["rev"]["outcome"], len(self.prompts)), ("no_check", 2))

    def test_a_refusal_the_data_settles_or_no_server_answers_asks_nobody(self):
        self.refusal('[{"last": 2017}]', [{"last": 2017}])
        self.assertEqual((self.confirm()["rev"]["outcome"], self.golden()["status"]), ("verified", "verified"))
        self.refusal("One row", [{"last": 2017}])
        self.answers[self.YEARS] = {"rows": None, "error": "timed out"}
        self.assertEqual((self.confirm()["rev"]["outcome"], self.golden()["status"]), ("unknown", "provisional"))
        self.refusal("One row", [{"last": 2017}], rubric={})
        self.assertEqual((self.confirm()["rev"]["outcome"], self.golden()["status"]), ("not_settled", "provisional"))
        self.assertEqual(self.prompts, [])

    def test_a_refusal_with_no_merged_model_is_looked_at_on_the_raw_data(self):
        self.refusal("One row: last 2017", [{"last": 2017}])
        self.with_raw(ok([]))
        self.on_raw[self.YEARS] = ok([{"last": 2017}])
        with mock.patch.object(gr, "unmerged", return_value="the eval loop made the model served"):
            self.assertEqual(self.confirm()["rev"]["outcome"], "verified")
        self.assertEqual(self.model_files, "source: raw_orders")

    def test_a_convention_written_as_plain_text_is_refused_before_any_call(self):
        meta = json.loads((self.set / "set.json").read_text())
        (self.set / "set.json").write_text(json.dumps({**meta, "conventions": ["revenue is the price paid"]}))
        with self.assertRaises(SystemExit) as e:
            cg.confirm(self.set)
        self.assertIn("conventions[0] is str, expected an object", str(e.exception))
        self.assertIn("Fix: ", str(e.exception))
        self.assertEqual(self.calls, [])

    def agent(self, prompt, **kw):
        self.prompts.append(prompt)
        self.calls.append(kw)
        [self.model_files] = [(kw["cwd"] / "model" / "m.malloy").read_text()]
        for q in self.runs:
            cg.run_query(q, kw["cwd"] / "model")
        self.after()
        text = self.said if isinstance(self.said, str) else json.dumps(self.said)
        return mock.Mock(text=text, cost_usd=0.2, cost_estimated_usd=0.0, wall_seconds=9, error=None)

    @staticmethod
    def fetch_truth(a, into):
        (into / "m.malloy").write_text("source: raw_orders")
        return ["m.malloy"]

    def with_raw(self, got):
        self.raw = argparse.Namespace(publisher="http://truth", environment="e", truth_package="truth",
                                      truth_model="m.malloy", truth_version=None, rewrite=True)
        self.on_raw = {Q: got, LINES: ok([{"lines": 7, "ids": 7}])}

    def authority(self, name):
        (self.set / "cases.jsonl").write_text(
            json.dumps({**CASES[0], "golden": {**CASES[0]["golden"], "authority": name}}) + "\n")

    def confirm(self, *qids, **kw):
        return cg.confirm(self.set, self.server, list(qids) or ["rev"], parallel=1, raw=self.raw, **kw)

    def forget(self, qid="rev"):
        """No record, so nothing said before is used."""
        (self.set / "gold" / f"{qid}.json").unlink(missing_ok=True)

    def edit(self, golden=None, **case):
        """The set as `rev` reads after an edit by hand, which leaves it provisional."""
        now = gr.cases_by_qid(self.set)["rev"]
        now = {**now, **case, "golden": {**now["golden"], "status": "provisional", **(golden or {})}}
        now["golden"].pop("needsReviewBecause", None)
        (self.set / "cases.jsonl").write_text(json.dumps(now) + "\n")

    def golden(self, qid="rev"):
        return gr.cases_by_qid(self.set)[qid]["golden"]

    def test_the_agent_is_told_that_a_tie_at_a_limit_loses_its_check(self):
        """3 of 52 confirmed goldens stayed unverified: a check's `limit` cut between tied rows (2026-12-23)."""
        self.confirm()
        self.assertIn("order by enough fields that no two rows tie at the cut", self.prompts[0])

    def test_a_confirmed_golden_with_a_check_that_holds_is_verified(self):
        done = self.confirm()["rev"]
        g = self.golden()
        self.assertEqual((done["outcome"], g["status"], golden_rules.rests_on(g)), ("verified", "verified", "model"))
        self.assertTrue(golden_rules.rests_on_model_alone(g))
        case = gr.cases_by_qid(self.set)["rev"]
        # It says what it said, and is not the stored row its stamp named.
        self.assertEqual((case["goldenRevision"], "goldenSha" in case), (3, False))
        kept = json.loads((self.set / "gold" / "rev.json").read_text())["confirmation"]
        self.assertEqual(kept["checks"], [{"query": LINES, "shows": "one line an id",
                                           "rows": [{"lines": 7, "ids": 7}], "again": "holds"}])
        self.assertEqual((kept["model"], kept["approval"], kept["costUsd"]), ("hash-1", "unknown", 0.2))

    def test_the_agent_is_told_nothing_of_what_the_writer_reasoned(self):
        self.confirm()
        [prompt] = self.prompts
        self.assertNotIn(NOTE, prompt)
        item = json.loads(prompt[prompt.rindex('\n{\n "question"'):])
        self.assertEqual(item, {"question": "Revenue?", "value": {"revenue": 10.0}, "query": Q,
                                "definitions": [{"term": "revenue", "means": "price paid"}]})
        [kw] = self.calls
        self.assertFalse(kw["cwd"].exists())   # it held a golden's value
        self.assertEqual(kw["builtins"], ("Read", "Grep", "Glob", "Bash"))
        [tool] = kw["tools"]   # no file tool is allowed beyond its own folder, so the CLI refuses the rest
        self.assertTrue(tool.startswith("Bash(python3 ") and tool.endswith(" query:*)"))
        self.assertIn(f"Read(/{self.set.resolve()}/**)", kw["blocked"])
        self.assertEqual((kw["max_usd"], kw["retries"]), (golden_rules.CONFIRM_USD, 0))

    def test_a_comment_mark_inside_quotes_stays_in_the_query(self):
        q = "run: a -> { where: u = 'http://x', v = \"--y\", w = '#z' }"
        self.assertEqual(cg.bare_query(f"/* {NOTE}\n */{q} // {NOTE}\n  # {NOTE}"), q)

    def test_no_check_of_its_own_verifies_nothing(self):
        self.runs = [LINES, Q, "bad"]
        self.answers["bad"] = {"rows": None, "error": "HTTP 400: no", "httpStatus": 400}
        for checks in ([], None, "x", [{"n": 9, "shows": "never ran"}], [{"n": 1, "shows": " "}],
                       [{"n": 2, "shows": "the golden's own query"}], [{"n": 3, "shows": "it failed"}]):
            with self.subTest(checks=checks):
                self.forget()
                self.said = {**self.said, "checks": checks}
                self.assertEqual(self.confirm()["rev"]["outcome"], "no_check")
                self.assertEqual(self.golden()["status"], "provisional")

    def test_a_check_that_reads_nothing_or_repeats_the_query_is_none(self):
        for q in ("run: order_items -> { select: one is 1; limit: 1 }", "run: order_items -> { select: t is true, d is @2025-Q1 }",
                  "run: order_items -> { aggregate: revenue is total_sales limit: 1 }",
                  "run: order_items -> { aggregate: total_sales; order_by: total_sales desc }",
                  "run: order_items -> {\n  # currency\n  aggregate: x is total_sales, }"):
            with self.subTest(q=q):
                self.forget()
                self.answers[q] = self.answers[cg.bare_query(q)] = ok([{"revenue": 10.0}])
                self.runs = [q]
                self.assertEqual((self.confirm()["rev"]["outcome"], self.golden()["status"]), ("no_check", "provisional"))
        for q in ("run: order_items -> by_month", "run: total", "run: order_items -> { select: *; limit: 3 }",
                  "run: order_items -> { aggregate: n is count() }",
                  "run: order_items -> { where: id is null; aggregate: total_sales }"):
            self.assertTrue(cg.reads_data(q) and cg.asks(q) != cg.asks(Q), q)

    def test_the_same_query_with_a_larger_limit_checks_a_golden_of_the_top_rows(self):
        self.answers[f"{MONTHS[:-2]}; limit: 2 }}"] = self.answers[MONTHS]
        case = {**CASES[1], "golden": {**CASES[1]["golden"], "canonicalQuery": f"{MONTHS[:-2]}; limit: 2 }}"}}
        three = [*CASES[1]["golden"]["value"], {"m": 3, "revenue": 4.0}]
        for rows, outcome in ((three, "verified"), (three[:2], "no_check"), (three[:1], "no_check")):
            with self.subTest(rows=len(rows)):
                (self.set / "cases.jsonl").write_text(json.dumps(case) + "\n")
                self.forget("months")
                self.runs = [f"{MONTHS[:-2]}; limit: 9 }}"]
                self.answers[self.runs[0]] = ok(rows)
                self.assertEqual(self.confirm("months")["months"]["outcome"], outcome)

    def killed_before_the_status(self):
        """A stop between keeping the verdict and writing the golden's status."""
        with mock.patch.object(gr, "rewrite_cases", side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            self.confirm()
        self.assertEqual(self.golden()["status"], "provisional")

    def test_a_kept_verdict_whose_status_was_never_written_is_applied_free(self):
        for said, status in (({}, "verified"), ({"verdict": "wrong"}, "needs_review"),
                             ({"verdict": "cannot_tell", "missing": "m"}, "needs_review")):
            with self.subTest(said=said):
                Confirm.setUp(self)
                self.said = {**self.said, **said}
                self.killed_before_the_status()
                kept = cg.confirmation(self.set, "rev")
                done = self.confirm()
                self.assertEqual((self.golden()["status"], len(self.prompts)), (status, 1))
                self.assertEqual(cg.confirmation(self.set, "rev"), kept)   # `n` too: a run is charged by it
                self.assertIn("0 agent call(s), $0.00; 1 kept verdict(s) used, free (to ask again: --promote --qid <q>)",
                              cg.outcome_lines(done, set()))

    def test_a_kept_verdict_is_not_applied_once_a_person_must_settle_something(self):
        self.killed_before_the_status()
        meta = json.loads((self.set / "set.json").read_text())
        (self.set / "set.json").write_text(json.dumps({**meta, "conventions": [{"id": "rev", "means": "price paid"}]}))
        self.assertEqual((self.confirm()["rev"]["outcome"], self.golden()["status"]), ("not_settled", "provisional"))

    def test_a_kept_verdict_survives_a_pass_that_could_not_ask_the_server(self):
        self.killed_before_the_status()
        good, self.answers[Q] = self.answers[Q], {"rows": None, "error": "timed out"}
        self.assertEqual((self.confirm()["rev"]["outcome"], self.golden()["status"]), ("unknown", "provisional"))
        self.answers[Q] = ok([{"revenue": 11.0}])
        self.assertNotEqual(self.confirm()["rev"]["outcome"], "verified")   # its value is checked first, free
        Confirm.setUp(self)
        self.killed_before_the_status()
        self.answers[Q] = {"rows": None, "error": "timed out"}
        self.confirm()
        self.answers[Q] = good
        self.assertEqual((self.confirm()["rev"]["outcome"], self.golden()["status"], len(self.prompts)),
                         ("verified", "verified", 1))

    def test_a_kept_verdict_is_used_only_while_the_agent_would_be_told_the_same(self):
        other = Q.replace("total_sales", "other_sales")
        meta = json.loads((self.set / "set.json").read_text())

        def convention():
            means = [{**meta["conventions"][0], "means": "price before discount"}, meta["conventions"][1]]
            (self.set / "set.json").write_text(json.dumps({**meta, "conventions": means}))
            self.edit()

        def model():
            self.server.content_hash = lambda: "hash-2"
            self.edit()
        for name, change, calls in (
                ("nothing", self.edit, 1),
                ("a note the agent is not shown", lambda: self.edit({"rubric": {"notes": "x"}}), 1),
                ("query, same value", lambda: self.edit({"canonicalQuery": other}), 2),
                ("question", lambda: self.edit(question="Revenue in 2020?"), 2),
                ("givens", lambda: self.edit(givens={"STORE": "a"}), 2),
                ("convention", convention, 2), ("model", model, 2)):
            for before in ("confirmed", "wrong"):
                with self.subTest(change=name, before=before), mock.patch.object(
                        cg.publisher_rest, "model_doc", lambda *a: {"givens": [{"name": "STORE"}]}):
                    Confirm.setUp(self)
                    self.answers[other] = ok([{"revenue": 10.0}])
                    self.said["verdict"] = before
                    self.confirm()
                    self.said["verdict"] = "wrong" if before == "confirmed" else "confirmed"
                    change()
                    self.confirm()
                    says = before if calls == 1 else self.said["verdict"]
                    self.assertEqual((len(self.prompts), self.golden()["status"]),
                                     (calls, "verified" if says == "confirmed" else "needs_review"))

    def test_a_verdict_on_raw_data_is_kept_while_its_files_are_the_same(self):
        self.authority("data")
        self.with_raw(ok([{"revenue": 10.0}]))
        self.answers[Q] = {"rows": None, "error": "HTTP 400: no source", "httpStatus": 400}
        text = "source: raw_orders"

        def files(a, into):
            (into / "m.malloy").write_text(text)
            return ["m.malloy"]
        with mock.patch.object(derive_keys, "fetch_truth", files):
            for text, calls in ((text, 1), (text, 1), ("source: other", 2)):
                self.edit()
                self.assertEqual((self.confirm()["rev"]["outcome"], len(self.prompts)), ("verified", calls))

    def test_a_named_golden_is_asked_about_again_whatever_was_kept(self):
        self.confirm()
        self.assertEqual(self.confirm(), {})   # verified: nothing waits
        self.said["verdict"] = "wrong"
        self.confirm(again=True)
        self.assertEqual((len(self.prompts), self.golden()["status"]), (2, "needs_review"))
        self.said["verdict"] = "confirmed"
        self.confirm(again=True)
        self.assertEqual((len(self.prompts), self.golden()["status"]), (3, "verified"))
        self.assertNotIn("needsReviewBecause", self.golden())
        for other in ({"status": "invalid"}, {"status": "needs_review", "needsReviewBecause": "held"},
                      {"status": "verified", "verifiedBy": "attested: jane"}):   # a person's word, not an agent's
            self.edit(other if "needsReviewBecause" not in other else {"status": "needs_review"})
            self.assertEqual(self.confirm(again=True), {})

    def test_no_more_calls_than_allowed_and_a_kept_verdict_is_none(self):
        self.confirm("months")
        cases = [{**c, "golden": {**c["golden"], "status": "provisional"}} for c in CASES[:3]]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        qids = ["rev", "months", "held"]
        self.assertEqual(sorted(self.confirm(*qids, calls=0)), ["months"])
        self.assertEqual(sorted(self.confirm(*qids, calls=1)), ["rev"])
        self.assertEqual(sorted(self.confirm(*qids, calls=1)), ["held"])
        self.assertEqual(len(self.prompts), 3)

    def test_the_calls_go_to_the_goldens_in_order_however_long_each_takes_to_look_at(self):
        slow = lambda *a, **kw: (time.sleep(0.1 if cg.bare_query(a[4]) == Q else 0), self.answers[cg.bare_query(a[4])])[1]
        with mock.patch.object(gr, "SEND", slow):
            self.assertEqual(list(cg.confirm(self.set, self.server, ["rev", "months"], parallel=2, calls=1)), ["rev"])

    def test_a_damaged_record_is_refused_by_name_and_never_read_as_none(self):
        self.confirm()
        f = self.set / "gold" / "rev.json"
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in CASES))
        for text in (f.read_text()[:40], "[]", ""):
            f.write_text(text)
            with self.subTest(text=text), self.assertRaises(SystemExit) as stop:
                self.confirm()
            self.assertIn("Refused: " + str(f), str(stop.exception))
            self.assertIn("Fix: ", str(stop.exception))
            self.assertEqual((f.read_text(), len(self.prompts)), (text, 1))
        sealed = self.set / "held-out" / "gold" / "held.json"
        sealed.parent.mkdir(parents=True, exist_ok=True)
        sealed.write_text("{")
        with self.assertRaises(SystemExit) as stop:
            cg.confirmation(self.set, "held")
        self.assertNotIn("held.json", str(stop.exception))

    def test_a_kill_while_a_record_is_written_leaves_the_one_before(self):
        cg.keep(self.set, "rev", {"outcome": "unknown", "costUsd": 1.0})
        before = cg.confirmation(self.set, "rev")
        with mock.patch.object(ledger.os, "replace", side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            cg.keep(self.set, "rev", {"outcome": "verified"})
        self.assertEqual(cg.confirmation(self.set, "rev"), before)
        self.assertEqual([p.name for p in (self.set / "gold").iterdir()], ["rev.json"])

    def test_a_golden_that_states_only_a_unit_is_never_verified(self):
        for kind, value in (("scalar", {}), ("scalar", {"currency": "USD"}), ("scalar", {"round": 2, "unit": "days"}),
                            ("rows", [{}]), ("rows", [{"revenue": 1}, {"currency": "USD"}])):
            with self.subTest(value=value):
                case = {**CASES[0], "golden": {**CASES[0]["golden"], "kind": kind, "value": value}}
                (self.set / "cases.jsonl").write_text(json.dumps(case) + "\n")
                done = self.confirm()["rev"]
                self.assertEqual((done["outcome"], self.golden()["status"]), ("not_settled", "provisional"))
                self.assertIn("states no value", done["why"])
        self.assertEqual(self.prompts, [])

    def test_a_stop_starts_no_more_calls_and_keeps_and_counts_those_made(self):
        (self.set / "cases.jsonl").write_text("".join(json.dumps({**CASES[2], "qid": f"q{i}", "split": "dev"}) + "\n"
                                                      for i in range(8)))
        stopped, started, real = threading.Event(), [], concurrent.futures.as_completed

        def agent(prompt, **kw):
            started.append(1)
            if len(started) == 1:
                return self.agent(prompt, **kw)
            stopped.wait(10)   # in progress when the stop comes; it prints nothing
            return mock.Mock(text="", cost_usd=0.0, cost_estimated_usd=0.0, wall_seconds=1, error="killed")

        def interrupted(futures):
            yield next(real(futures))
            threading.Timer(0.2, stopped.set).start()
            raise KeyboardInterrupt
        with mock.patch.object(cg, "SPAWN", agent), mock.patch.object(cg.concurrent.futures, "as_completed", interrupted), \
                self.assertRaises(KeyboardInterrupt):
            cg.confirm(self.set, self.server, parallel=2)
        kept = [c for i in range(8) if (c := cg.confirmation(self.set, f"q{i}"))]
        self.assertLessEqual(len(started), 3)
        self.assertEqual(sorted(c["costUsd"] for c in kept), [0.2] + [golden_rules.CONFIRM_USD] * (len(started) - 1))
        self.assertEqual([c["golden"]["status"] for c in gr.cases_by_qid(self.set).values()].count("verified"), 1)

    def test_a_call_is_on_disk_as_spent_before_it_is_made(self):
        """So a kill, which runs no code here, loses no charge."""
        seen = []
        self.after = lambda: seen.append(cg.confirmation(self.set, "rev"))
        self.confirm()
        self.assertEqual([(c["outcome"], c["costUsd"], c["costEstimatedUsd"]) for c in seen], [("unknown", 1.0, 1.0)])
        self.assertEqual(cg.confirmation(self.set, "rev")["costUsd"], 0.2)

    def test_the_limit_is_for_the_golden_and_not_for_each_try(self):
        def replies(*costs):
            calls = iter(costs)
            return lambda prompt, **kw: made.append(kw) or mock.Mock(
                text="", cost_usd=next(calls), cost_estimated_usd=0.0, wall_seconds=1, error="empty reply")
        for costs, calls, cost in (((1.02, 1.02, 1.02), 1, 1.02), ((0.0, 0.3, 0.3), 2, 0.3), ((0.0, 0.0, 0.0), 3, 0.0),
                                   ((None, 1), 1, 1.0)):
            with self.subTest(costs=costs):
                made = []
                with mock.patch.object(cg, "SPAWN", replies(*costs)):
                    done = cg.confirm(self.set, self.server, ["rev"], backoff=0)["rev"]
                self.assertEqual((len(made), done["costUsd"], done["outcome"]), (calls, cost, "unreadable"))

    def test_a_half_written_query_file_is_no_check_and_the_cost_is_kept(self):
        for text in ('{"query": "ru', "[]", '{"query": "x"}'):
            self.after = lambda: (self.calls[-1]["cwd"] / cg.RAN_DIR / "1.json").write_text(text)
            done = self.confirm()["rev"]
            self.assertEqual((done["outcome"], done["costUsd"]), ("no_check", 0.2), text)

    def test_what_fails_after_the_reply_keeps_the_cost(self):
        def gone(*a):
            raise OSError("gone")
        real = gr.SEND
        self.addCleanup(setattr, gr, "SEND", real)
        self.after = lambda: setattr(gr, "SEND", gone)
        done = self.confirm()["rev"]
        self.assertEqual((done["outcome"], done["costUsd"], done["error"]), ("unknown", 0.2, "gone"))

    def test_a_check_run_again_with_no_usable_answer_is_unknown(self):
        for got in ({"rows": None, "error": "timed out"}, {"rows": None, "error": "HTTP 403: no", "httpStatus": 403},
                    {"rows": None, "error": "HTTP 400: no", "httpStatus": 400},
                    ok([{"lines": 7, "ids": 7}], rowsCapped=1)):
            for verdict in ("confirmed", "wrong"):
                with self.subTest(got=got, verdict=verdict):
                    self.said = {**self.said, "verdict": verdict}
                    self.answers[LINES] = ok([{"lines": 7, "ids": 7}])
                    self.after = lambda: self.answers.update({LINES: got})
                    self.assertEqual(self.confirm()["rev"]["outcome"], "unknown")
                    self.assertEqual(self.golden()["status"], "provisional")

    def test_other_rows_mean_check_again_and_never_wrong(self):
        self.after = lambda: self.answers.update({LINES: ok([{"lines": 8, "ids": 8}])})
        self.said = {**self.said, "verdict": "wrong"}
        self.assertEqual(self.confirm()["rev"]["outcome"], "check_again")
        self.assertEqual(self.golden()["status"], "provisional")

    def test_a_value_that_changed_while_the_agent_read_is_checked_again(self):
        self.after = lambda: self.answers.update({Q: ok([{"revenue": 11.0}])})
        self.assertEqual(self.confirm()["rev"]["outcome"], "check_again")
        self.assertEqual(self.golden()["status"], "provisional")

    def test_wrong_and_cannot_tell_leave_it_for_a_person_with_the_reason(self):
        for said, outcome in (({**self.said, "verdict": "wrong", "why": "counts lines"}, "wrong"),
                              ({"verdict": "cannot_tell", "missing": "what active means"}, "cannot_tell")):
            with self.subTest(outcome=outcome):
                Confirm.setUp(self)
                self.said = {**said, "modelFinding": {"field": "order_items.n", "what": "counts lines"}}
                self.assertEqual(self.confirm()["rev"]["outcome"], outcome)
                g = self.golden()
                self.assertEqual((g["status"], g["needsReviewBecause"], g["value"]),
                                 ("needs_review", "unchecked", {"revenue": 10.0}))
                kept = json.loads((self.set / "gold" / "rev.json").read_text())["confirmation"]
                self.assertEqual(kept["modelFinding"]["what"], "counts lines")
                self.assertIn(kept.get("why") or kept.get("missing"), ("counts lines", "what active means"))

    def test_a_model_finding_does_not_stop_a_confirmed_golden(self):
        self.said["modelFinding"] = {"field": "f", "what": "w"}
        self.assertEqual(self.confirm()["rev"]["outcome"], "verified")

    def test_a_reply_that_says_nothing_readable_is_asked_again(self):
        for said in ("I think it is fine", {"verdict": "yes", "why": "x"}, {**self.said, "why": ""}, {"verdict": "cannot_tell"}):
            with self.subTest(said=said):
                self.said = said
                self.assertEqual(self.confirm()["rev"]["outcome"], "unreadable")
                self.assertEqual(self.golden()["status"], "provisional")

    def test_no_agent_is_asked_when_the_query_does_not_give_the_value(self):
        two = [{"m": 1, "revenue": 4.0}, {"m": 2, "revenue": 6.0}]
        for qid, q, got, outcome in (("rev", Q, ok([{"revenue": 11.0}]), "not_its_value"),
                                     ("rev", Q, ok([{"revenue": 10.0}] * 2), "not_its_value"),
                                     ("rev", Q, {"rows": None, "error": "timed out"}, "unknown"),
                                     ("rev", Q, {"rows": None, "error": "HTTP 400: undefined", "httpStatus": 400},
                                      "no_query"),
                                     ("months", MONTHS, ok([{"m": 1}, {"m": 2}]), "not_its_value"),
                                     ("months", MONTHS, ok([*two, {"m": 3, "revenue": 1.0}]), "not_its_value")):
            with self.subTest(got=got):
                self.answers[q] = got
                self.assertEqual(self.confirm(qid)[qid]["outcome"], outcome)
        self.assertEqual(self.prompts, [])

    def test_no_agent_is_asked_what_only_a_person_can_settle(self):
        for part, why in (({"authority": None}, "authority"),
                          ({"definitions": [{"term": "active", "source": "nobody"}]}, "nobody defines active"),
                          ({"definitions": [{"term": "x", "source": "attested", "convention": "none"}]}, "convention")):
            with self.subTest(part=part):
                (self.set / "cases.jsonl").write_text(
                    json.dumps({**CASES[0], "golden": {**CASES[0]["golden"], **part}}) + "\n")
                done = self.confirm()["rev"]
                self.assertEqual((done["outcome"], self.golden()["status"]), ("not_settled", "provisional"))
                self.assertIn(why, done["why"])
        self.assertEqual(self.prompts, [])

    def test_a_value_only_a_person_attests_is_no_agent_s(self):
        self.authority("attested_value")
        self.assertEqual((self.confirm(), self.prompts), ({}, []))

    def test_a_stored_route_stands_in_for_a_query_written_on_raw_tables(self):
        self.answers[Q] = {"rows": None, "error": "HTTP 400: no source", "httpStatus": 400}
        route = "run: order_items -> total"
        self.answers[route] = ok([{"revenue": 10.0}])
        case = gr.cases_by_qid(self.set)["rev"]
        gr.write_line(self.set, case, {"qid": "rev", "model": "an older version", "state": "reproduces",
                                       "goldenSha": gr.golden_sha(self.set, case),
                                       "routes": [{"query": route, "state": "reproduces"}]})
        self.assertEqual(self.confirm()["rev"]["query"], route)

    def test_raw_data_that_agrees_or_says_nothing_only_changes_the_label(self):
        for got, label in ((ok([{"revenue": 10.0}]), "both"), ({"rows": None, "error": "timed out"}, "model"),
                           ({"rows": None, "error": "HTTP 400: no source", "httpStatus": 400}, "model")):
            with self.subTest(got=got):
                Confirm.setUp(self)
                self.with_raw(got)
                self.confirm()
                self.assertEqual((self.golden()["status"], golden_rules.rests_on(self.golden())), ("verified", label))
                self.assertEqual(self.model_files, "source: order_items")   # the agent still checks it on the model

    def test_a_raw_value_that_differs_goes_to_a_person_with_both_and_no_agent_is_asked(self):
        self.with_raw(ok([{"revenue": 12.0}]))
        self.assertEqual(self.confirm()["rev"]["outcome"], "disagreed")
        g = self.golden()
        self.assertEqual((g["status"], g["needsReviewBecause"]), ("needs_review", "disagreed"))
        self.assertEqual((g["disagreement"]["modelValue"], g["disagreement"]["rawValue"]),
                         ({"revenue": 10.0}, [{"revenue": 12.0}]))
        # And the other way round: the golden came from the raw data.
        Confirm.setUp(self)
        self.with_raw(ok([{"revenue": 10.0}]))
        self.answers[Q] = ok([{"revenue": 12.0}])
        self.assertEqual(self.confirm()["rev"]["outcome"], "disagreed")
        self.assertEqual(self.golden()["disagreement"]["modelValue"], [{"revenue": 12.0}])
        self.assertEqual(self.prompts, [])
        said = " ".join(gr.disagreements(self.set, gr.cases_by_qid(self.set), {"held"}))
        self.assertIn("rev", said)

    def test_raw_data_stands_in_where_the_model_has_no_query_for_it(self):
        self.authority("data")
        self.with_raw(ok([{"revenue": 10.0}]))
        self.answers[Q] = {"rows": None, "error": "HTTP 400: no source", "httpStatus": 400}
        self.confirm()
        self.assertEqual((self.golden()["status"], golden_rules.rests_on(self.golden())), ("verified", "raw"))
        self.assertEqual(self.model_files, "source: raw_orders")
        # Never for a golden the model defines: only the model says what its words mean.
        Confirm.setUp(self)
        self.with_raw(ok([{"revenue": 10.0}]))
        self.answers[Q] = {"rows": None, "error": "HTTP 400: no source", "httpStatus": 400}
        self.assertEqual((self.confirm()["rev"]["outcome"], self.prompts), ("no_query", []))

    def test_a_model_nobody_let_in_is_refused_before_any_call(self):
        """An edit the loop made never approves itself."""
        gr.note_version(self.set, "hash-1", madeBy="loop")
        with self.assertRaisesRegex(SystemExit, "person let"):
            self.confirm()
        self.assertEqual(self.prompts, [])
        # With raw data a golden the model does not define may still rest on that, and never on this model.
        self.with_raw(ok([{"revenue": 10.0}]))
        self.assertEqual(self.confirm()["rev"]["outcome"], "not_merged")
        self.authority("data")
        done = self.confirm()["rev"]
        self.assertEqual((done["outcome"], done["restsOn"], "approval" in done), ("verified", "raw", False))

    def test_no_call_starts_after_the_minutes_and_the_next_run_takes_the_rest(self):
        first = cg.confirm(self.set, self.server, parallel=1, minutes=0)
        self.assertEqual((list(first), len(self.prompts)), (["rev"], 1))
        self.assertEqual(sorted(cg.confirm(self.set, self.server, parallel=1)), ["gap", "held", "months"])

    def test_an_agent_is_never_shown_part_of_the_model(self):
        self.partial = "1 of the package's files could not be read"
        with self.assertRaisesRegex(SystemExit, "part of a model.*Fix: "):
            self.confirm()
        self.assertEqual(self.prompts, [])

    def test_by_default_every_provisional_golden_with_a_value_and_no_other(self):
        self.said["modelFinding"] = {"field": "f", "what": "w"}
        done = cg.confirm(self.set, self.server)
        said = "\n".join(cg.outcome_lines(done, {"held"}))
        self.assertEqual(len(self.prompts), 3)
        self.assertIn("verified: 3 (rev, months, 1 held out)", said)
        self.assertNotRegex(said, r"\bheld\b(?! out)|10\.0|order_items")
        # A held-out question's confirmation holds its query, so it is sealed with the golden.
        self.assertFalse((self.set / "gold" / "held.json").exists())
        self.assertTrue((self.set / ledger.SEALED / "gold" / "held.json").is_file())

    def test_a_check_s_query_is_a_golden_query_to_the_leak_scan(self):
        self.confirm()
        self.assertIn(LINES, propose_rules.golden_keys(gr.cases_by_qid(self.set), self.set)[1]["rev"])

    def test_the_query_command_marks_a_long_result_cut_and_numbers_each(self):
        folder = self.root / "agent"
        folder.mkdir()
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(cg.run_query(LINES, folder), 2)   # no query.json: nowhere to send it
            (folder / cg.TARGET_FILE).write_text(json.dumps(
                {"publisher": "p", "environment": "e", "package": "k", "path": "m.malloy", "givens": None}))
            self.answers["long"] = ok([{"i": i} for i in range(cg.MAX_ROWS + 1)])
            self.assertEqual([cg.run_query(q, folder) for q in (LINES, "long")], [0, 0])
        self.assertEqual(re.findall(r"check \d+: .*", out.getvalue()),
                         ["check 1: 1 row(s)", "check 2: 201 row(s), cut, so this cannot be a check"])
        self.assertEqual(json.loads((folder / cg.RAN_DIR / "2.json").read_text())["outcome"], "cut")

    def test_a_call_s_dollar_limit_reaches_the_cli(self):
        cmds = []
        with mock.patch.object(agent_harness, "run_cli",
                               side_effect=lambda cmd, **kw: cmds.append(cmd) or ([], "", "", 1, 0.0)):
            for usd in (0.75, None):
                agent_harness.spawn_agent("p", skills=[], files=(), skills_root=agent_harness.skills_roots(),
                                          model="opus", max_usd=usd)
        self.assertEqual(cmds[0][cmds[0].index("--max-budget-usd") + 1], "0.75")
        self.assertNotIn("--max-budget-usd", cmds[1])


class OnAServer(unittest.TestCase):
    """The whole path on a real Publisher, with a stand-in agent that runs the real query command."""

    def test_a_golden_is_verified_and_one_on_a_double_loaded_table_is_not(self):
        history_server.need_server(self)
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        root = pathlib.Path(t.name).resolve()
        package, set_dir = root / "shop", root / "set"
        (package / "data").mkdir(parents=True)
        (package / "data" / "payments.csv").write_text("id,paid\n1,10\n2,20\n2,20\n")
        (package / "publisher.json").write_text('{"name": "shop", "version": "1.0.0"}')
        (package / "shop.malloy").write_text("source: payments is duckdb.table('data/payments.csv') extend {\n"
                                             "  measure: total is paid.sum()\n}\n")
        set_dir.mkdir()
        (set_dir / "set.json").write_text('{"name": "s", "targetModelPath": "shop.malloy"}')
        (set_dir / "eval.toml").write_text('[model]\nenvironment = "default"\npackage = "shop"\nrepo = "../shop"\n')
        (set_dir / "cases.jsonl").write_text("".join(json.dumps(
            {"qid": q, "question": q, "split": "dev", "golden": {
                "authority": "data", "kind": "scalar", "value": value, "status": "provisional",
                "canonicalQuery": f"run: payments -> {{ aggregate: {what} }}"}}) + "\n" for q, value, what in (
                    ("largest", {"top": 20}, "top is max(paid)"), ("total", {"total": 50}, "total"),
                    ("raw", {"n": 1}, "n is count(no_such_column)"))))
        served = history_server.Served(root / "server", package=package)
        self.addCleanup(served.stop)

        def agent(prompt, tools=(), cwd=None, **kw):
            item = json.loads(prompt[prompt.rindex('\n{\n "question"'):])
            self.assertIn("payments", (cwd / "model" / "shop.malloy").read_text())
            command = shlex.split(tools[-1][len("Bash("):-len(":*)")])
            shown = subprocess.run([sys.executable, *command[1:], "run: payments -> { aggregate: n is count(), ids is count(id) }"],
                                   cwd=cwd, capture_output=True, text=True)
            self.assertIn('check 1: 1 row(s)\n[{"n": 3, "ids": 2}]', shown.stdout, shown.stderr)
            return mock.Mock(cost_usd=0.1, cost_estimated_usd=0.0, wall_seconds=1, error=None, text=json.dumps({
                "verdict": "wrong" if item["question"] == "total" else "confirmed", "why": "payment 2 is there twice",
                "checks": [{"n": 1, "shows": "3 rows, 2 payments"}]}))
        with mock.patch.object(cg, "SPAWN", agent):
            done = cg.confirm(set_dir, gr.Server(set_dir, f"http://127.0.0.1:{served.port}"))
        self.assertEqual({q: d["outcome"] for q, d in done.items()},
                         {"largest": "verified", "total": "wrong", "raw": "no_query"})
        self.assertEqual({q: c["golden"]["status"] for q, c in gr.cases_by_qid(set_dir).items()},
                         {"largest": "verified", "total": "needs_review", "raw": "provisional"})


if __name__ == "__main__":
    unittest.main(verbosity=1)
