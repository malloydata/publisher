#!/usr/bin/env python3
"""confirm_golden.py: what the confirming agent is given, and what of its reply a golden is verified on. No agent
and no server: both are stand-ins."""
import contextlib
import io
import json
import pathlib
import re
import sys
import unittest
from unittest import mock

sys.dont_write_bytecode = True
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import agent_harness  # noqa: E402
import confirm_golden as cg  # noqa: E402
import golden_routes as gr  # noqa: E402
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
        self.runs, self.prompts, self.calls = [LINES], [], []
        self.after = lambda: None
        for patch in (mock.patch.object(cg, "SPAWN", self.agent),
                      mock.patch.object(gr, "SEND", lambda *a: self.answers[cg.bare_query(a[4])]),
                      mock.patch.object(cg.publisher_rest, "timed_query", lambda *a, **kw: self.answers[a[4]]),
                      mock.patch.object(cg.publisher_rest, "package_models",
                                        lambda *a, **kw: {"m.malloy": "source: order_items", "hidden.malloy": ""})):
            patch.start()
            self.addCleanup(patch.stop)

    def agent(self, prompt, **kw):
        self.prompts.append(prompt)
        self.calls.append(kw)
        self.assertEqual((kw["cwd"] / "model" / "m.malloy").read_text(), "source: order_items")
        for q in self.runs:
            cg.run_query(q, kw["cwd"] / "model")
        self.after()
        text = self.said if isinstance(self.said, str) else json.dumps(self.said)
        return mock.Mock(text=text, cost_usd=0.2, wall_seconds=9, error=None)

    def confirm(self, *qids):
        with contextlib.redirect_stdout(io.StringIO()):
            return cg.confirm(self.set, self.server, list(qids) or ["rev"], parallel=1)

    def golden(self, qid="rev"):
        return gr.cases_by_qid(self.set)[qid]["golden"]

    def test_a_confirmed_golden_with_a_check_that_holds_is_verified(self):
        done = self.confirm()["rev"]
        g = self.golden()
        self.assertEqual((done["outcome"], g["status"], golden_rules.rests_on(g)), ("verified", "verified", "model"))
        self.assertTrue(golden_rules.rests_on_model_alone(g))
        case = gr.cases_by_qid(self.set)["rev"]
        self.assertEqual((case["goldenRevision"], case["goldenSha"]), (3, "stamp"))   # it says what it said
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
        self.assertTrue(kw["tools"][-1].startswith("Bash(python3 ") and kw["tools"][-1].endswith(" query:*)"))
        self.assertEqual(kw["max_usd"], cg.CALL_USD)

    def test_a_comment_mark_inside_quotes_stays_in_the_query(self):
        q = "run: a -> { where: u = 'http://x', v = \"--y\", w = '#z' }"
        self.assertEqual(cg.bare_query(f"/* {NOTE}\n */{q} // {NOTE}\n  # {NOTE}"), q)

    def test_no_check_of_its_own_verifies_nothing(self):
        self.runs = [LINES, Q, "bad"]
        self.answers["bad"] = {"rows": None, "error": "HTTP 400: no", "httpStatus": 400}
        for checks in ([], None, "x", [{"n": 9, "shows": "never ran"}], [{"n": 1, "shows": " "}],
                       [{"n": 2, "shows": "the golden's own query"}], [{"n": 3, "shows": "it failed"}]):
            with self.subTest(checks=checks):
                self.said = {**self.said, "checks": checks}
                self.assertEqual(self.confirm()["rev"]["outcome"], "no_check")
                self.assertEqual(self.golden()["status"], "provisional")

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
                                     ("months", MONTHS, ok([{"m": 1}, {"m": 2}]), "not_its_value"),
                                     ("months", MONTHS, ok([*two, {"m": 3, "revenue": 1.0}]), "not_its_value")):
            with self.subTest(got=got):
                self.answers[q] = got
                self.assertEqual(self.confirm(qid)[qid]["outcome"], outcome)
        self.assertEqual(self.prompts, [])

    def test_no_agent_is_asked_what_only_a_person_can_settle(self):
        for part, why in (({"authority": None}, "authority"), ({"authority": "attested_value"}, "attested"),
                          ({"definitions": [{"term": "active", "source": "nobody"}]}, "nobody defines active"),
                          ({"definitions": [{"term": "x", "source": "attested", "convention": "none"}]}, "convention")):
            with self.subTest(part=part):
                (self.set / "cases.jsonl").write_text(
                    json.dumps({**CASES[0], "golden": {**CASES[0]["golden"], **part}}) + "\n")
                done = self.confirm()["rev"]
                self.assertEqual((done["outcome"], self.golden()["status"]), ("not_settled", "provisional"))
                self.assertIn(why, done["why"])
        self.assertEqual(self.prompts, [])

    def test_a_stored_route_stands_in_for_a_query_written_on_raw_tables(self):
        self.answers[Q] = {"rows": None, "error": "HTTP 400: no source", "httpStatus": 400}
        route = "run: order_items -> total"
        self.answers[route] = ok([{"revenue": 10.0}])
        case = gr.cases_by_qid(self.set)["rev"]
        gr.write_line(self.set, case, {"qid": "rev", "model": "hash-1", "state": "reproduces",
                                       "goldenSha": gr.golden_sha(self.set, case),
                                       "routes": [{"query": route, "state": "reproduces"}]})
        self.assertEqual(self.confirm()["rev"]["query"], route)

    def test_a_raw_query_only_changes_the_label_or_sends_it_to_a_person(self):
        for raw, status, label in ((True, "verified", "both"), (None, "verified", "model"), (False, "needs_review", None)):
            with self.subTest(raw=raw):
                Confirm.setUp(self)
                with mock.patch.object(cg, "raw_says", return_value=raw):
                    self.confirm()
                self.assertEqual((self.golden()["status"], golden_rules.rests_on(self.golden())), (status, label))

    def test_a_model_nobody_let_in_is_refused_before_any_call(self):
        gr.note_version(self.set, "hash-1", madeBy="loop")
        with self.assertRaisesRegex(SystemExit, "person let"):
            self.confirm()
        self.assertEqual(self.prompts, [])

    def test_by_default_every_provisional_golden_with_a_value_and_no_other(self):
        out = io.StringIO()
        self.said["modelFinding"] = {"field": "f", "what": "w"}
        with contextlib.redirect_stdout(out):
            rc = cg.main(["confirm", "--set", str(self.set), "--publisher", "http://model"])
        self.assertEqual((rc, len(self.prompts)), (0, 3))
        self.assertIn("verified: 3 (rev, months, 1 held out)", out.getvalue())
        self.assertNotRegex(out.getvalue(), r"\bheld\b(?! out)|10\.0|order_items")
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


if __name__ == "__main__":
    unittest.main(verbosity=1)
