"""golden_routes.py: the golden agent's routes, checked on the served model and
kept per model version (GO6), re-run after a model change (GO7), and a
disagreement settled with a reason (GO2). The server is faked; what it
returns is the path report a real Publisher sends (`path.query`)."""
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import unittest
import urllib.error
from unittest import mock

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))

import golden_routes as gr  # noqa: E402
import ledger  # noqa: E402
from boxes import fixtures, pin, store, values  # noqa: E402,F401  (fixtures: quiet_git)

CASES = [
    {"qid": "count", "question": "How many customers?", "split": "dev",
     "golden": {"authority": "business_definition", "kind": "scalar", "value": {"n": 943}, "status": "verified",
                "definitions": [{"term": "customer", "source": "attested", "convention": "customer"}]}},
    {"qid": "rev", "question": "Revenue?", "split": "dev",
     "golden": {"authority": "model_definition", "kind": "scalar", "value": {"revenue": 10.0}, "status": "verified"}},
    {"qid": "held", "question": "Orders?", "split": "holdout",
     "golden": {"authority": "data", "kind": "scalar", "value": {"orders": 5}, "status": "verified"}},
    # The data starts in 2020: the golden holds no value, and a right answer says what the data holds.
    {"qid": "since", "question": "How many orders since 1990?", "split": "dev",
     "golden": {"authority": "data", "kind": "unanswerable", "status": "verified",
                "mustState": "the data does not include years before 2020"}},
]
ENTITIES = {"order_items": {"dimension:status", "dimension:customers.customer_id", "measure:total_sales",
                            "measure:order_count"}}


def answer(rows, source="order_items", grouped=(), filtered=(), measures=()):
    return {"rows": rows, "error": None, "path": {"query": {
        "sourceName": source, "groupedBy": list(grouped), "filteredBy": list(filtered), "measures": list(measures)}}}



def searched(item, ids):
    """The search measure over one ranked call that returned `ids` (score_rules.search_outcome)."""
    from boxes import score_rules
    return score_rules.search_outcome([{"mode": "ranked", "ids": list(ids)}], item)


class Base(unittest.TestCase):
    def setUp(self):
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.root = pathlib.Path(t.name)
        self.set = self.root / "set"
        repo = self.root / "model"
        repo.mkdir()
        (repo / "m.malloy").write_text("source: order_items is duckdb.table('x') extend {}\n")
        self.set.mkdir()
        (self.set / "set.json").write_text(json.dumps({"name": "s", "datasetVersion": 1,
                                                       "targetModelPath": "m.malloy"}))
        (self.set / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "p"\nrepo = "../model"\n')
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in CASES))
        ledger.seal_set(self.set)
        self.hash = "hash-1"
        self.answers: dict[str, dict] = {}
        for patch in (mock.patch.object(gr, "SEND", side_effect=lambda *a: self.answers[a[-1]]),
                      mock.patch.object(gr, "ENTITIES", lambda *a: ENTITIES),
                      mock.patch.object(gr.publisher_rest, "package_identity",
                                        side_effect=lambda *a: {"sourceContentSha": self.hash})):
            patch.start()
            self.addCleanup(patch.stop)
        self.server = gr.Server(self.set, "http://model")

    def reply(self, **routes):
        return {"questions": [{"qid": q, "routes": [{"query": x} for x in r] if isinstance(r, list) else [],
                               **({"missing": r["missing"]} if isinstance(r, dict) else {})}
                              for q, r in routes.items()]}


class Check(Base):
    def test_a_route_that_reproduces_is_kept_with_what_it_reads(self):
        q = "run: order_items -> { where: status = 'Complete'; aggregate: n is count(customers.customer_id) }"
        self.answers[q] = answer([{"n": 943}], filtered=["status"], measures=["customers.customer_id"])
        res = gr.check(self.set, self.reply(count=[q]), self.server)
        self.assertEqual(res["flagged"], [])
        [line] = ledger.read_jsonl(self.set / "routes.jsonl")
        self.assertEqual((line["qid"], line["model"], line["state"]), ("count", "hash-1", "reproduces"))
        r = line["routes"][0]
        self.assertEqual((r["source"], r["fields"], r["joins"]), ("order_items", ["status", "customers.customer_id"],
                                                                 ["customers"]))
        self.assertEqual(r["needs"], ["dimension:order_items:status", "dimension:order_items:customers.customer_id"])
        self.assertEqual(line["goldenSha"], values.sha(gr.golden_rules.fixed_part(CASES[0])))

    def test_a_missing_definition_is_nothing_to_find(self):
        gr.check(self.set, self.reply(count={"missing": [{"term": "customer", "why": "no delivered field"}]}),
                 self.server)
        [line] = ledger.read_jsonl(self.set / "routes.jsonl")
        self.assertEqual((line["state"], line["routes"]), ("nothing_to_find", []))

    def test_the_command_prints_nothing_of_a_held_out_questions_route(self):
        import contextlib
        import io
        f = self.root / "reply.json"
        f.write_text(json.dumps(self.reply(held=["run: order_items -> secret"])))
        self.answers["run: order_items -> secret"] = {"rows": None, "error": "secret is not defined", "path": None}
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = gr.main(["check", "--set", str(self.set), "--publisher", "http://model", "--reply", str(f)])
        self.assertEqual(rc, 1)
        self.assertIn("! 1 held out: something to act on", out.getvalue())
        self.assertNotIn("held:", out.getvalue())
        self.assertNotIn("secret", out.getvalue())

    def test_the_held_out_questions_with_no_route_are_asked_for_without_being_named(self):
        import contextlib
        import io
        asked = []

        def agent(text, **kw):
            asked.append([q["qid"] for q in json.loads((kw["cwd"] / "questions.json").read_text())["questions"]])
            return mock.Mock(text='{"questions": []}', cost_usd=0.1, cost_estimated_usd=0.0, error=None)
        out = io.StringIO()
        words = ["ask", "--set", str(self.set), "--publisher", "http://model", "--held-out", "--out", str(self.root / "w")]
        with mock.patch.object(gr, "SPAWN", agent), contextlib.redirect_stdout(out):
            gr.main(words)
            [held] = asked[0]
            case = gr.cases_by_qid(self.set)[held]
            gr.write_line(self.set, case, {"qid": held, "model": gr.Server(self.set, "http://model").content_hash(),
                                           "goldenSha": gr.golden_sha(self.set, case), "state": "reproduces", "missing": [],
                                           "routes": [{"query": "run: x", "state": "reproduces"}]})
            self.assertEqual(gr.main(words), 0)
        self.assertTrue(gr.ledger.is_held_out(case))
        self.assertEqual(len(asked), 1)
        self.assertIn("every held-out question has its routes", out.getvalue())
        self.assertNotRegex(out.getvalue(), rf"(?m)^\W*{held}\b")

    HAND_BUILT = "run: order_items -> { where: status = 'Complete'; aggregate: n is count(customers.customer_id) }"
    LACKS = [{"term": "customer", "why": "no delivered field"}]

    def no_route(self, **more):
        return {"questions": [{"qid": "count", "routes": [], "missing": self.LACKS, **more}]}

    def test_a_route_beside_a_missing_definition_is_refused_and_nothing_is_kept(self):
        # Paid run 7: the base lines of summer sales and customer count held a hand-built route beside
        # `missing`, so a wrong answer over the same fields read "route expected". One or the other.
        self.answers[self.HAND_BUILT] = answer([{"n": 943}], filtered=["status"], measures=["customers.customer_id"])
        res = gr.check(self.set, {"questions": [{"qid": "count", "routes": [{"query": self.HAND_BUILT}],
                                                 "missing": self.LACKS}]}, self.server)
        self.assertFalse((self.set / "routes.jsonl").exists())
        [q] = res["questions"]
        self.assertEqual((q["state"], q["kept"]), ("refused", False))
        self.assertEqual(res["flagged"], [
            "count: Invalid reply: 1 route(s) beside `missing` (customer). A question the model cannot answer as "
            "its authority asks has no route. Fix: move the query that gives the golden's value to `derivation` "
            "and leave `routes` empty; or, when the model does define the term, drop `missing`"])
        import contextlib
        import io
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(gr.print_result(res, set()), 1)

    def test_the_query_that_gives_the_value_is_kept_as_its_derivation_and_is_no_route(self):
        self.answers[self.HAND_BUILT] = answer([{"n": 943}], filtered=["status"], measures=["customers.customer_id"])
        res = gr.check(self.set, self.no_route(derivation=[{"query": self.HAND_BUILT, "why": "a status filter"}]),
                       self.server)
        self.assertEqual(res["flagged"], [])
        [line] = ledger.read_jsonl(self.set / "routes.jsonl")
        self.assertEqual((line["state"], line["routes"]), ("nothing_to_find", []))
        # Run and checked like a route; kept without a source, fields or needs, so nothing reads it as one.
        self.assertEqual(line["derivation"], [{"query": self.HAND_BUILT, "reading": 0, "why": "a status filter",
                                               "state": "reproduces", "note": ""}])
        w = pin.workload(self.set)
        s = values.Subject(content_hash="hash-1", environment="e", package="p", model_path="m.malloy",
                           mcp_url="", publisher="", search_mode="lexical")
        [item] = pin.routes(self.set, w, s).items
        self.assertEqual((item["routes"], [m["term"] for m in item["missing"]]), ([], ["customer"]))
        self.assertNotIn("derivation", item)
        # A wrong answer over the very fields of the derivation: no route to check, and nothing to find.
        from boxes import score_rules
        final = {"source": "order_items", "fields": ["status", "customers.customer_id"]}
        self.assertEqual(score_rules.route_check(final, item),
                         ("no_route", None, "no route to check: the model lacks customer"))
        got = searched(item, ["dimension:order_items:status"])
        self.assertEqual((got["search_outcome"], got["needs"]), ("no_route", []))

    def test_a_derivation_that_gives_another_value_is_reported_and_no_golden_is_marked(self):
        self.answers[self.HAND_BUILT] = answer([{"n": 974}], measures=["customers.customer_id"])
        before = (self.set / "cases.jsonl").read_text()
        res = gr.check(self.set, self.no_route(derivation=[{"query": self.HAND_BUILT}]), self.server)
        self.assertEqual(len(res["flagged"]), 1)
        self.assertEqual(res["flagged"], ["count: its derivation over the model's fields gives another value than "
                                          "the golden's on this model version (n differ): check the query, or "
                                          "the fields it reads"])
        self.assertEqual((self.set / "cases.jsonl").read_text(), before)
        self.assertEqual(ledger.read_jsonl(self.set / "routes.jsonl")[0]["state"], "nothing_to_find")

    def test_a_derivation_beside_routes_is_not_kept(self):
        q = "run: order_items -> { aggregate: revenue is total_sales }"
        self.answers[q] = answer([{"revenue": 10.0}], measures=["total_sales"])
        res = gr.check(self.set, {"questions": [{"qid": "rev", "routes": [{"query": q}],
                                                 "derivation": [{"query": q}]}]}, self.server)
        self.assertIn("`derivation` is only for a question with no route", res["flagged"][0])
        self.assertNotIn("derivation", ledger.read_jsonl(self.set / "routes.jsonl")[0])

    def test_a_route_that_differs_puts_the_golden_up_for_review_with_both_values(self):
        q = "run: order_items -> { aggregate: revenue is total_sales }"
        self.answers[q] = answer([{"revenue": 12.0}], measures=["total_sales"])
        res = gr.check(self.set, self.reply(rev=[q]), self.server)
        self.assertIn("needs review", res["flagged"][-1])
        g = {c["qid"]: c for c in ledger.read_cases(self.set)}["rev"]["golden"]
        self.assertEqual((g["status"], g["needsReviewBecause"]), ("needs_review", "disagreed"))
        self.assertEqual((g["disagreement"]["rawValue"], g["disagreement"]["modelValue"]),
                         ({"revenue": 10.0}, [{"revenue": 12.0}]))

    def test_a_route_that_only_names_a_column_otherwise_leaves_a_verified_golden_alone(self):
        """Wrong figures, and figures under each other's names or rows, still go to review."""
        for value, rows, want in (({"revenue": 10.0}, [{"rev": 10.0}], "verified"),
                                  ({"revenue": 10.0}, [{"rev": 12.0}], "needs_review"),
                                  ([{"m": "a", "r": 1.5}, {"m": "b", "r": 2.5}], [{"mon": "a", "r": 1.5}, {"mon": "b", "r": 2.5}], "verified"),
                                  ([{"m": "a", "r": 1.5}, {"m": "b", "r": 2.5}], [{"mon": "b", "r": 1.5}, {"mon": "a", "r": 2.5}], "needs_review"),
                                  ([{"m": "a", "r": 1.5}, {"m": "b", "r": 2.5}], [{"m": "a", "r": 2.5}, {"m": "b", "r": 1.5}], "needs_review")):
            with self.subTest(rows=rows):
                cases = [json.loads(line) for line in (self.set / "cases.jsonl").read_text().splitlines()]
                cases[1]["golden"].update(kind="rows" if isinstance(value, list) else "scalar", value=value, status="verified")
                (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
                self.answers[self.MONTHS] = answer(rows, measures=["total_sales"])
                gr.check(self.set, self.reply(rev=[self.MONTHS]), self.server)
                self.assertEqual({c["qid"]: c for c in ledger.read_cases(self.set)}["rev"]["golden"]["status"], want)

    MONTHS = "run: order_items -> { group_by: m; aggregate: revenue is total_sales }"

    def settled_with_the_model(self, rows, value, kind="rows", **more):
        """The golden of `rev`, holding `value`, once a person says the model, which gave `rows`, is right."""
        cases = [json.loads(line) for line in (self.set / "cases.jsonl").read_text().splitlines()]
        cases[1]["golden"].update(kind=kind, value=value)
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        self.answers[self.MONTHS] = {**answer(rows, measures=["total_sales"]), **more}
        gr.check(self.set, self.reply(rev=[self.MONTHS]), self.server)
        return gr.resolve(self.set, "rev", "model", "ann", "the raw derivation summed only shipped lines")

    def test_the_model_s_whole_value_is_kept_when_a_person_says_it_is_right(self):
        rows = [{"m": i, "revenue": i + 0.5} for i in range(1, 31)]
        g = self.settled_with_the_model(rows, [{**r, "revenue": 1.5} for r in rows])
        self.assertEqual(g["value"], rows)
        # The routes file still keeps only the first rows, for a person to read.
        self.assertEqual(len(ledger.read_jsonl(self.set / "routes.jsonl")[0]["routes"][0]["rows"]), 20)

    def test_a_single_value_stays_an_object_when_a_person_says_the_model_is_right(self):
        g = self.settled_with_the_model([{"revenue": 12.0}], {"revenue": 10.0}, kind="scalar")
        self.assertEqual((g["kind"], g["value"]), ("scalar", {"revenue": 12.0}))

    def test_a_model_value_not_kept_whole_is_refused_and_the_golden_stays(self):
        rows = [{"m": i, "revenue": i + 0.5} for i in range(1, 31)]
        for sent, more in ((rows * 10, {}), (rows, {"rowsCapped": 30})):
            with self.subTest(more=more), self.assertRaisesRegex(SystemExit, "not kept whole"):
                self.settled_with_the_model(sent, [{"m": 1, "revenue": 1.5}], **more)
            g = gr.cases_by_qid(self.set)["rev"]["golden"]
            self.assertEqual((g["status"], g["value"]), ("needs_review", [{"m": 1, "revenue": 1.5}]))
            self.setUp()

    def test_a_disagreement_shows_a_person_both_queries_and_shapes_and_no_value(self):
        q = "run: order_items -> { aggregate: revenue is total_sales }"
        self.answers[q] = answer([{"revenue": 12.75}], measures=["total_sales"])
        gr.check(self.set, self.reply(rev=[q]), self.server)
        raw = {c["qid"]: c for c in ledger.read_cases(self.set)}["rev"]["golden"].get("canonicalQuery")
        said = gr.disagreements(self.set)
        self.assertEqual(said[:5], [
            "rev: the raw data and the model give its golden different values",
            f"  the golden's query, on the raw data: {raw or 'no query kept'}", "    gave 1 row: revenue",
            f"  the model's query: {q}", "    gave 1 row: revenue"])
        self.assertIn("Which one is wrong?", said[5])
        self.assertIn("resolve --set", said[5])
        self.assertNotIn("12.75", " ".join(said))
        self.assertIn('    {"revenue": 12.75}', gr.disagreements(self.set, values=True))
        # A held-out golden is counted, never shown.
        self.assertEqual(len(gr.disagreements(self.set, held=["rev"])), 1)
        self.assertNotIn(q, gr.disagreements(self.set, held=["rev"])[0])
        # Settled, there is nothing to ask.
        gr.resolve(self.set, "rev", "model", "ann", "the raw derivation summed only shipped lines")
        self.assertEqual(gr.disagreements(self.set), [])

    def test_a_route_that_does_not_run_beside_one_that_differs_marks_nothing(self):
        q = "run: order_items -> { aggregate: revenue is total_sales }"
        self.answers[q] = answer([{"revenue": 12.0}], measures=["total_sales"])
        before = (self.set / "cases.jsonl").read_text()
        res = gr.check(self.set, self.reply(rev=[q, "run: duckdb.table('x') -> { aggregate: revenue is sum(p) }"]), self.server)
        self.assertEqual(sorted(r["state"] for r in ledger.read_jsonl(self.set / "routes.jsonl")[0]["routes"]), ["differs", "fails"])
        self.assertNotIn("needs review", " ".join(res["flagged"]))
        self.assertEqual((self.set / "cases.jsonl").read_text(), before)

    def test_a_run_stopped_as_it_writes_the_line_has_marked_the_golden_already(self):
        q = "run: order_items -> { aggregate: revenue is total_sales }"
        self.answers[q] = answer([{"revenue": 12.0}], measures=["total_sales"])
        with mock.patch.object(gr, "write_line", side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            gr.check(self.set, self.reply(rev=[q]), self.server)
        g = {c["qid"]: c for c in ledger.read_cases(self.set)}["rev"]["golden"]
        self.assertEqual((g["status"], g["needsReviewBecause"]), ("needs_review", "disagreed"))

    def test_a_held_out_questions_routes_are_sealed_and_its_golden_stays_sealed(self):
        q = "run: order_items -> { aggregate: orders is order_count }"
        self.answers[q] = answer([{"orders": 5}], measures=["order_count"])
        gr.check(self.set, self.reply(held=[q]), self.server)
        self.assertFalse((self.set / "routes.jsonl").exists())
        self.assertEqual(ledger.read_jsonl(self.set / "held-out" / "routes.jsonl")[0]["state"], "reproduces")
        self.assertNotIn('"orders": 5', (self.set / "cases.jsonl").read_text())

    def test_a_route_around_the_model_fails_without_running(self):
        res = gr.check(self.set, self.reply(rev=["run: duckdb.table('x') -> { aggregate: revenue is sum(p) }"]),
                       self.server)
        self.assertIn("no route runs on this model", res["flagged"][0])
        self.assertIn(".table(", ledger.read_jsonl(self.set / "routes.jsonl")[0]["routes"][0]["note"])

    def test_a_join_built_inside_the_query_runs_and_is_noted(self):
        q = "run: order_items extend { join_one: c2 is customers on customer_id = c2.id } -> { aggregate: revenue is total_sales }"
        self.answers[q] = answer([{"revenue": 10.0}], measures=["total_sales"])
        gr.check(self.set, self.reply(rev=[q]), self.server)
        r = ledger.read_jsonl(self.set / "routes.jsonl")[0]["routes"][0]
        self.assertEqual(r["state"], "reproduces")
        self.assertIn("which the model does not publish", r["note"])

    def test_an_authority_the_agent_reads_otherwise_is_reported_never_written(self):
        reply = {"questions": [{"qid": "rev", "authority": "data", "missing": [{"term": "x", "why": "y"}]}]}
        res = gr.check(self.set, reply, self.server)
        self.assertIn("reads the authority as 'data'", res["flagged"][0])
        g = {c["qid"]: c for c in ledger.read_cases(self.set)}["rev"]["golden"]
        self.assertEqual(g["authority"], "model_definition")


class Settled(Base):
    """What the golden agent says a question's words mean, and what follows for the golden (GO1, C5, T5)."""
    SALES = "run: order_items -> { aggregate: revenue is total_sales }"
    COUNT = "run: order_items -> { aggregate: revenue is order_count }"

    def setUp(self):
        super().setUp()
        self.answers[self.SALES] = answer([{"revenue": 10.0}], measures=["total_sales"])
        self.answers[self.COUNT] = answer([{"revenue": 3}], measures=["order_count"])

    def status(self, status):
        (self.set / "cases.jsonl").write_text(json.dumps(
            {**CASES[1], "golden": {**CASES[1]["golden"], "status": status}}) + "\n")

    def said(self, field="measure:order_items:total_sales", **more):
        return {"questions": [{"qid": "rev", "routes": [{"query": self.SALES}],
                               "settled": [{"term": "revenue", "field": field, **more}]}]}

    def also(self, query=None):
        return self.said(alsoFits=[{"field": "measure:order_items:order_count", "query": query or self.COUNT}])

    def golden(self):
        return {c["qid"]: c for c in ledger.read_cases(self.set)}["rev"]["golden"]

    def line(self):
        return ledger.read_jsonl(self.set / "routes.jsonl")[-1]

    def test_the_words_are_settled_only_by_a_field_the_model_publishes(self):
        gr.check(self.set, self.said(), self.server)
        self.assertEqual(self.line()["settled"],
                         [{"term": "revenue", "field": "measure:order_items:total_sales", "alsoFits": []}])
        res = gr.check(self.set, self.said(field="measure:order_items:made_up"), self.server)
        self.assertNotIn("settled", self.line())
        self.assertIn("does not publish", res["flagged"][0])

    def test_another_field_that_gives_another_value_leaves_an_unverified_golden_with_both_readings(self):
        self.status("provisional")
        res = gr.check(self.set, self.also(), self.server)
        g = self.golden()
        self.assertEqual((res["undefined"], g["authority"], g["kind"], g["status"], "value" in g),
                         (["rev"], "nobody", "criteria", "provisional", False))
        self.assertEqual([r["value"] for r in g["rubric"]["readings"]], [{"revenue": 10.0}, {"revenue": 3}])
        line = self.line()
        self.assertEqual((line["routes"], [m["term"] for m in line["missing"]], [d["state"] for d in line["derivation"]]),
                         ([], ["revenue"], ["reproduces", "reproduces"]))
        self.assertEqual(line["goldenSha"], gr.golden_sha(self.set, {"golden": g}))

    def test_a_verified_golden_is_only_flagged_and_the_same_value_is_no_other_reading(self):
        before = (self.set / "cases.jsonl").read_text()
        res = gr.check(self.set, self.also(), self.server)
        self.assertIn("a person decides whether its term is defined", res["flagged"][0])
        self.assertEqual((self.set / "cases.jsonl").read_text(), before)
        self.status("provisional")
        res = gr.check(self.set, self.also(self.SALES), self.server)   # the same figure by another name
        self.assertEqual((res["undefined"], res["flagged"], self.line()["settled"][0]["alsoFits"]), ([], [], []))

    def test_what_was_settled_is_not_carried_to_another_model(self):
        gr.check(self.set, self.said(), self.server)
        self.hash = "hash-2"
        gr.rerun(self.set, self.server, changed_by="person")
        line = gr.routes_for(self.set, "hash-2")["rev"]
        self.assertEqual((line["action"], "settled" in line), ("carry", False))


class UndefinedBase(Base):
    """A golden that calls a term undefined, and a model that may define it (the act `defined`)."""
    BEST = "run: order_items -> { aggregate: best is total_sales }"

    def setUp(self):
        super().setUp()
        self.answers[self.BEST] = answer([{"best": 7}], measures=["total_sales"])
        self.publish("order_count")
        self.write("verified")

    def write(self, status):
        g = {**gr.golden_rules.undefined_golden([{"term": "best", "source": "nobody"}], [{"reading": "a"}, {"reading": "b"}]),
             "status": status}
        (self.set / "cases.jsonl").write_text(json.dumps({"qid": "best", "question": "the best?", "split": "dev",
                                                          "golden": g}) + "\n")

    def publish(self, *measures):
        p = mock.patch.object(gr, "ENTITIES", lambda *a: {"order_items": {f"measure:{m}" for m in measures}})
        p.start()
        self.addCleanup(p.stop)

    def look(self, field="measure:order_items:total_sales"):
        return gr.check(self.set, {"questions": [{"qid": "best", "routes": [{"query": self.BEST}],
                                                  "settled": [{"term": "best", "field": field}]}]}, self.server)

    def lacks(self):
        return gr.check(self.set, self.reply(best={"missing": [{"term": "best", "why": "no field"}]}), self.server)

    def golden(self):
        return ledger.read_cases(self.set)[0]["golden"]


class Undefined(UndefinedBase):
    def test_a_field_that_is_new_since_the_model_lacked_it_moves_the_golden(self):
        self.lacks()
        self.assertIn("stillUndefined", gr.routes_for(self.set, "hash-1")["best"])
        self.hash = "hash-2"
        self.publish("order_count", "total_sales")
        self.assertEqual(self.look()["review"], [])
        self.assertEqual((self.golden()["status"], self.golden()["value"]), ("provisional", {"best": 7}))

    def test_a_field_that_was_there_already_moves_nothing(self):
        self.publish("order_count", "total_sales")
        self.lacks()
        before = self.golden()
        self.hash = "hash-2"   # a comment changed
        res = self.look()
        self.assertEqual((res["moved"], self.golden()), ([], before))
        self.assertIn("was published already when the model was said to lack 'best'", res["flagged"][0])
        # A version nobody looked at, carried over free, does not count as one that lacked it.
        self.hash = "hash-3"
        gr.rerun(self.set, self.server, changed_by="person")
        self.look()
        self.assertEqual(self.golden(), before)

    def test_a_look_the_server_did_not_answer_is_no_look(self):
        """It was kept as "still undefined on this version", so nobody looked again."""
        self.publish("total_sales")
        good, self.answers[self.BEST] = self.answers[self.BEST], {"rows": [], "error": "timed out", "path": None}
        before = self.golden()
        res = self.look()
        self.assertEqual((res["moved"], res["questions"][0]["state"], self.golden()), ([], "unchecked", before))
        self.assertEqual(gr.routes_for(self.set, "hash-1"), {})
        self.answers[self.BEST] = good
        self.assertEqual(self.look()["moved"], ["best"])

    def test_what_cannot_be_known_new_needs_a_person(self):
        self.lacks()
        (self.set / gr.VERSIONS_FILE).unlink()   # pulled from a record that holds no fields
        self.hash = "hash-2"
        self.publish("total_sales")
        for why in ("nobody kept the fields", "nobody was asked before"):
            res = self.look()
            g = self.golden()
            self.assertEqual((res["review"], g["status"], g["needsReviewBecause"], g["repair"]["signs"]),
                             (["best"], "needs_review", "unchecked", "person"), why)
            self.write("verified")
            (self.set / "routes.jsonl").unlink()

    def test_a_new_golden_nobody_asked_the_model_about_moves_on_its_first_look(self):
        self.write("provisional")
        self.publish("total_sales")
        self.assertEqual((self.look()["review"], self.golden()["authority"]), ([], "model_definition"))


class Unmerged(UndefinedBase):
    """The one rule for a golden that rests on the model alone: which model may say what it means (unmerged)."""

    def setUp(self):
        super().setUp()
        self.lacks()
        self.hash = "hash-2"
        self.publish("total_sales")
        self.served = {"m.malloy": "as merged\n"}
        p = mock.patch.object(gr.publisher_rest, "package_models", lambda *a, **k: self.served)
        p.start()
        self.addCleanup(p.stop)

    def refused(self, *words):
        """Not merged, for a reason that names `words`; and no golden moves on it."""
        why = gr.unmerged(self.set, self.server)
        for w in ("Fix: ", *words):
            self.assertIn(w, why or "")
        before = self.golden()
        self.assertEqual((self.look()["moved"], self.golden()), ([], before))

    def git(self, at, *w):
        subprocess.run(["git", "-C", str(at), "-c", "user.name=t", "-c", "user.email=t@t", *w], check=True,
                       capture_output=True)

    def test_with_a_published_server_only_its_own_content_is_merged(self):
        live = {"sha": "hash-1"}
        with open(self.set / "eval.toml", "a") as f:
            f.write('[published]\npublisher = "http://live"\n')
        with mock.patch.object(gr.publisher_rest, "package_identity", lambda base, *a: {
                "sourceContentSha": live["sha"] if base == "http://live" else self.hash}):
            self.refused("not the one http://live serves", "publish it there")
            live["sha"] = "hash-2"
            self.assertIsNone(gr.unmerged(self.set, self.server))
            # A server that does not say its hash: the texts are compared, and a hidden file it does not show is unknown.
            live["sha"] = None
            published = {"m.malloy": "as merged\n", "hidden.malloy": "off the surface\n"}
            shows_hidden = True

            def models(base, *a, hidden=False, **k):
                if base != "http://live":
                    return self.served
                if hidden and not shows_hidden:
                    raise urllib.error.HTTPError("u", 403, "Forbidden", {}, None)
                return {p: t for p, t in published.items() if hidden or p != "hidden.malloy"}
            with mock.patch.object(gr.publisher_rest, "package_models", models):
                repo = self.root / "model"
                (repo / "m.malloy").write_text("as merged\n")
                (repo / "hidden.malloy").write_text("an edit\n")
                self.refused("not the one http://live serves")
                shows_hidden = False
                self.refused("does not say what it serves", "check [published]")
                shows_hidden = True
                (repo / "hidden.malloy").write_text("off the surface\n")
                self.assertEqual((gr.unmerged(self.set, self.server), self.look()["moved"]), (None, ["best"]))

    def test_with_a_remote_only_what_its_default_branch_holds_is_merged(self):
        up, repo = self.root / "up", self.root / "model"
        up.mkdir()
        (up / "m.malloy").write_text("as merged\n")
        (up / "hidden.malloy").write_text("off the surface\n")
        self.git(up, "init", "-q", "-b", "main")
        self.git(up, "add", "-A")
        self.git(up, "commit", "-qm", "x")
        (repo / "m.malloy").unlink()
        repo.rmdir()
        self.git(self.root, "clone", "-q", "-o", "up", str(up), str(repo))
        self.assertIsNone(gr.unmerged(self.set, self.server))
        self.git(repo, "remote", "set-head", "up", "-d")
        self.refused("which branch of up is its default", f"git -C {repo.resolve()} remote set-head up -a")
        self.git(repo, "remote", "set-head", "up", "-a")
        self.served = {"m.malloy": "an edit\n"}
        self.refused("is not what up/main holds", "merge it there")
        # A file the package's surface hides is not in what the server lists.
        self.served = {"m.malloy": "as merged\n"}
        (repo / "hidden.malloy").write_text("an edit\n")
        self.refused("is not what up/main holds")
        self.git(repo, "commit", "-qam", "an edit")
        self.refused("is not what up/main holds")
        self.git(repo, "reset", "-q", "--hard", "up/main")
        (repo / "new.malloy").write_text("an edit\n")
        self.refused("is not what up/main holds")
        (repo / "new.malloy").unlink()
        self.assertEqual(self.look()["moved"], ["best"])

    def test_what_tests_the_model_in_its_own_folder_is_not_the_model(self):
        """The set may sit in the model's repository, with the golden agent's copy of the model in it."""
        repo = self.root / "model"
        (repo / "m.malloy").write_text("as merged\n")
        self.git(repo, "init", "-q", "-b", "main")
        self.git(repo, "add", "-A")
        self.git(repo, "commit", "-qm", "x")
        self.git(repo, "remote", "add", "origin", str(repo))
        self.git(repo, "fetch", "-q")
        self.git(repo, "remote", "set-head", "origin", "-a")
        inside = repo / "goldens"
        self.set.rename(inside)
        self.set = inside
        (inside / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "p"\nrepo = ".."\n')
        self.server = gr.Server(inside, "http://model")
        gr.request(inside, self.server, ["best"], inside / ".golden-agent")
        self.assertEqual([p.name for p in (inside / ".golden-agent" / "model").iterdir()], ["m.malloy"])
        for f in ("goldens/x.malloy", "truth/raw.malloy", "truth/publisher.json", "evals/raw.malloy"):
            (repo / f).parent.mkdir(exist_ok=True)
            (repo / f).write_text("{}")
        self.served = {"m.malloy": "as merged\n", "truth/raw.malloy": "{}"}   # a server lists what is under it
        self.assertIsNone(gr.unmerged(self.set, self.server))
        (repo / "sub").mkdir()
        (repo / "sub" / "new.malloy").write_text("an edit\n")
        self.refused("is not what origin/main holds (sub/new.malloy)")

    def test_with_neither_only_a_version_the_loop_made_is_refused(self):
        gr.note_version(self.set, "hash-2", madeBy="w_c1")
        self.refused("the eval loop made the model served (w_c1)", "[published] in eval.toml", "a git remote")
        gr.note_version(self.set, "hash-2", madeBy=None)
        self.assertEqual(self.look()["moved"], ["best"])


class NotAnsweredInFull(Base):
    """The three cases a question the model cannot answer in full is one of (golden_rules.NOT_ANSWERED_IN_FULL):
    each has its own place on the routes line, and search has nothing to find only for two of them."""
    Q = "run: order_items -> { group_by: status; aggregate: orders is order_count }"

    def since(self, **more):
        return {"questions": [{"qid": "since", **more}]}

    def test_a_missing_entry_that_names_a_period_is_refused_and_nothing_is_kept(self):
        """What the shipped FeederWatch lines did: "seasons before 2020-21" as a definition the model lacks."""
        res = gr.check(self.set, self.since(missing=[{"term": "years before 2020", "why": "the data does not hold it"}]),
                       self.server)
        self.assertEqual(res["questions"][0]["state"], "refused")
        self.assertIn("`missing` names a period (years before 2020)", res["flagged"][0])
        self.assertIn("dataHolds", res["flagged"][0])
        self.assertFalse((self.set / "routes.jsonl").exists())

    def test_a_question_the_data_does_not_cover_in_full_has_a_route_that_runs_and_search_is_judged_on_it(self):
        from boxes import score_rules
        self.answers[self.Q] = answer([{"status": "Complete", "orders": 4}], grouped=["status"], measures=["order_count"])
        res = gr.check(self.set, self.since(routes=[{"query": self.Q}], dataHolds="the years 2020 to 2024"), self.server)
        self.assertEqual(res["flagged"], [])
        [line] = ledger.read_jsonl(self.set / "routes.jsonl")
        self.assertEqual((line["state"], line["dataHolds"], line["missing"]), ("runs", "the years 2020 to 2024", []))
        [route] = line["routes"]
        self.assertEqual(route["state"], "runs")
        self.assertIn("the data holds: the years 2020 to 2024", route["note"])
        self.assertEqual(route["needs"], ["dimension:order_items:status", "measure:order_items:order_count"])
        # Search is judged on the route's fields like any other question: found, or missed.
        item = {"routes": line["routes"], "missing": []}
        self.assertEqual(searched(item, route["needs"])["search_outcome"], "first_search")
        got = searched(item, ["dimension:order_items:status"])
        self.assertEqual((got["search_outcome"], got["missing"]), ("never", ["measure:order_items:order_count"]))

    def test_data_holds_needs_a_route_and_a_golden_with_no_value(self):
        res = gr.check(self.set, self.since(dataHolds="the years 2020 to 2024"), self.server)
        self.assertIn("`dataHolds` with no route", res["flagged"][0])
        self.answers[self.Q] = answer([{"n": 943}])
        res = gr.check(self.set, {"questions": [{"qid": "count", "routes": [{"query": self.Q}], "dataHolds": "x"}]},
                       self.server)
        self.assertIn("on a golden that holds a value", res["flagged"][0])
        self.assertFalse((self.set / "routes.jsonl").exists())

    def test_a_route_that_runs_carries_over_a_model_change(self):
        self.answers[self.Q] = answer([{"status": "Complete", "orders": 4}], grouped=["status"], measures=["order_count"])
        gr.check(self.set, self.since(routes=[{"query": self.Q}], dataHolds="the years 2020 to 2024"), self.server)
        self.hash = "hash-2"
        res = gr.rerun(self.set, self.server)
        self.assertEqual((res["carried"], res["ask"]), (["since"], []))
        line = gr.routes_for(self.set, "hash-2")["since"]
        self.assertEqual((line["state"], line["dataHolds"]), ("runs", "the years 2020 to 2024"))

    def test_the_data_has_no_such_thing_is_told_apart_from_a_definition_the_model_lacks(self):
        from boxes import golden_rules, score_rules
        res = gr.check(self.set, self.since(missing=[{"term": "sales regions", "lacks": "data",
                                                      "why": "no table holds a region"}]), self.server)
        self.assertEqual(res["flagged"], [])
        [line] = ledger.read_jsonl(self.set / "routes.jsonl")
        self.assertEqual((line["state"], line["missing"][0]["lacks"]), ("nothing_to_find", "data"))
        data = searched({"routes": [], "missing": line["missing"]}, [])
        lacked = searched({"routes": [], "missing": [{"term": "customer", "why": "w"}]}, [])
        self.assertEqual((data["search_outcome"], lacked["search_outcome"], data["lacks"], lacked["lacks"]),
                         ("no_route", "no_route", "data", "definition"))
        self.assertEqual(data["note"], "the data has no such thing: sales regions")
        self.assertEqual(lacked["note"], "the model lacks a definition the question rests on: customer")
        self.assertEqual(golden_rules.lacks_of({"term": "customer"}), "definition")
        # A right try makes a finding only where a definition is lacking: where the data has no such thing, a
        # right answer says so, and needs no route.
        self.assertTrue(score_rules.right_with_no_route({"missing": [{"term": "customer"}]}, "right"))
        self.assertFalse(score_rules.right_with_no_route({"missing": line["missing"]}, "right"))
        self.assertFalse(score_rules.right_with_no_route({"missing": [{"term": "customer"}]}, "wrong"))
        self.assertFalse(score_rules.right_with_no_route({"routes": [{"state": "reproduces"}], "missing": []}, "right"))

    def test_a_value_beside_the_data_has_no_such_thing_is_flagged(self):
        res = gr.check(self.set, {"questions": [{"qid": "count", "missing": [{"term": "customer", "lacks": "data",
                                                                                "why": "w"}]}]}, self.server)
        self.assertTrue(any("the golden holds a value: the data does hold it" in f for f in res["flagged"]), res["flagged"])


class RightWithNoRoute(unittest.TestCase):
    """Diagnose makes a Finding of a try that was right although its routes say the model lacks a definition."""

    def test_a_right_try_whose_routes_lack_a_definition_is_a_finding_against_the_set(self):
        from boxes import diagnose_answer
        sc = values.Scorecard(instrument="answer", measurement_id="m-1", golden_id="ky-1", workload_id="w-1",
                              workload_version="v1", subject_id="sb-1", search_mode="lexical",
                              statuses=["pass", "unsure", "fail"], totals={"items": 3}, at="2026-12-14T00:00:00+00:00",
                              items=[{"qid": "lacks", "status": "pass", "try_outcome": "right"},
                                     {"qid": "nodata", "status": "pass", "try_outcome": "followed_policy"},
                                     {"qid": "wrong", "status": "fail", "try_outcome": "wrong"}])
        m = values.Measurement(instrument="answer", workload_id="w-1", subject_id="sb-1", search_mode="lexical",
                               started_at="2026-12-14T00:00:00+00:00", ended_at="2026-12-14T00:01:00+00:00",
                               finished=True, items=[{"qid": "lacks", "event": {"final_query": "run: s -> { aggregate: n }"}}])
        routes = values.Routes(workload_id="w-1", subject_id="sb-1", content_hash="h", items=[
            {"qid": "lacks", "routes": [], "missing": [{"term": "woodpecker", "why": "no family"}]},
            {"qid": "nodata", "routes": [], "missing": [{"term": "bird families", "lacks": "data", "why": "w"}]},
            {"qid": "wrong", "routes": [], "missing": [{"term": "full species name", "why": "w"}]}])
        self.assertEqual(diagnose_answer.diagnose(sc, m), [])
        [f] = diagnose_answer.diagnose(sc, m, routes=routes)
        self.assertEqual((f.cause, f.code, f.owner, f.failure_group), ("right with no route", "STALE-ROUTES", "dataset", "X13"))
        [item] = f.items
        self.assertEqual(item["qid"], "lacks")
        self.assertIn("its routes say the model lacks a definition (woodpecker)", item["why"])
        self.assertIn("Its query: run: s -> { aggregate: n }", item["why"])
        self.assertIn("have the golden agent write a route from what the answers read", item["fix"])

    def test_a_held_out_question_s_finding_item_holds_no_route_and_no_query(self):
        """Paid run 10: the run's page in the history app printed held-out questions' text beside the queries
        of their right answers, from these items. What Diagnose stores of a held-out question says that it is
        in the finding, and nothing of its routes or of an answer's query: every reader of the record then
        holds to it (the app, R show, box.py, a query of the model)."""
        from boxes import diagnose_answer
        why = "route 1 (run: a -> { aggregate: secret_measure }) no longer gives the golden's value"
        verdict = lambda q, split, **more: {"qid": q, "status": "pass", "try_outcome": "right", "split": split,  # noqa: E731
                                            **more}
        sc = values.Scorecard(instrument="answer", measurement_id="m-1", golden_id="ky-1", workload_id="w-1",
                              workload_version="v1", subject_id="sb-1", search_mode="lexical",
                              statuses=["pass", "unsure", "fail"], totals={"items": 4}, at="2026-12-15T00:00:00+00:00",
                              items=[verdict("dev-lacks", "dev"), verdict("held-lacks", "holdout"),
                                     verdict("dev-stale", "dev", search={"stale_routes": True, "stale_why": why}),
                                     verdict("held-stale", "test", search={"stale_routes": True, "stale_why": why})])
        m = values.Measurement(instrument="answer", workload_id="w-1", subject_id="sb-1", search_mode="lexical",
                               started_at="2026-12-15T00:00:00+00:00", ended_at="2026-12-15T00:01:00+00:00",
                               finished=True, items=[{"qid": q, "event": {"final_query": f"run: s -> {{ aggregate: {q} }}"}}
                                                     for q in ("dev-lacks", "held-lacks")])
        routes = values.Routes(workload_id="w-1", subject_id="sb-1", content_hash="h", items=[
            {"qid": q, "routes": [], "missing": [{"term": "woodpecker", "why": "no family"}]}
            for q in ("dev-lacks", "held-lacks")])
        stale, right = diagnose_answer.diagnose(sc, m, routes=routes)
        for f in (stale, right):
            by = {i["qid"]: i for i in f.items}
            (held,) = [i for q, i in by.items() if q.startswith("held-")]
            (dev,) = [i for q, i in by.items() if q.startswith("dev-")]
            # The working question keeps its reason; the held-out one is in the finding, flagged, with none.
            self.assertTrue(dev["why"])
            self.assertNotIn("held_out", dev)
            self.assertEqual((held["why"], held["held_out"]), ("", True))
            text = json.dumps(held)
            for leak in ("run:", "secret_measure", "woodpecker", "aggregate"):
                self.assertNotIn(leak, text)


class Checked(Base):
    """Two questions whose routes were checked on the first model version; the server now serves the second."""

    def setUp(self):
        super().setUp()
        self.q_count = "run: order_items -> { where: status = 'Complete'; aggregate: n is count(customers.customer_id) }"
        self.q_rev = "run: order_items -> { aggregate: revenue is total_sales }"
        self.answers[self.q_count] = answer([{"n": 943}], filtered=["status"], measures=["customers.customer_id"])
        self.answers[self.q_rev] = answer([{"revenue": 10.0}], measures=["total_sales"])
        gr.check(self.set, self.reply(count=[self.q_count], rev=[self.q_rev]), self.server)
        self.hash = "hash-2"



class Rerun(Checked):
    def test_routes_that_still_give_their_value_carry_over(self):
        res = gr.rerun(self.set, self.server)
        self.assertEqual((sorted(res["carried"]), res["ask"], res["flagged"]), (["count", "rev"], [], []))
        self.assertEqual({x["model"] for x in gr.read_routes(self.set)}, {"hash-1", "hash-2"})

    def test_a_rename_asks_the_golden_agent_again_and_nobody_waits(self):
        self.answers[self.q_rev] = {"rows": [], "error": "HTTP 400: 'total_sales' is not defined", "path": None}
        res = gr.rerun(self.set, self.server)
        self.assertEqual((res["ask"], res["actions"]["rev"]), (["rev"], "rewrite"))

    def test_a_change_of_value_goes_by_authority(self):
        self.answers[self.q_rev] = answer([{"revenue": 11.0}], measures=["total_sales"])
        self.answers[self.q_count] = answer([{"n": 974}], measures=["customers.customer_id"])
        res = gr.rerun(self.set, self.server, changed_by="loop")
        self.assertEqual(res["actions"], {"count": "wait_for_person", "rev": "needs_source"})
        res = gr.rerun(self.set, self.server, changed_by="person", from_model="hash-1")
        self.assertEqual(res["actions"]["rev"], "rederive_and_report")

    def test_a_repaired_golden_has_its_routes_run_again_on_the_same_model_version(self):
        # The old value's route read as checked against the new golden: search was judged on a wrong answer.
        self.hash = "hash-1"
        cases = ledger.read_jsonl(self.set / "cases.jsonl")
        next(c for c in cases if c["qid"] == "rev")["golden"].update(value={"revenue": 12.0}, status="repaired")
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        served = values.Subject(content_hash="hash-1", environment="e", package="p", model_path="m.malloy",
                                mcp_url="", publisher="", search_mode="lexical")
        self.assertEqual([i["qid"] for i in pin.routes(self.set, pin.workload(self.set), served).items], ["count"])
        res = gr.rerun(self.set, self.server, changed_by="person")
        self.assertEqual((res["actions"], res["ask"], res["carried"]), ({"rev": "rewrite"}, ["rev"], []))
        self.assertEqual([i["qid"] for i in pin.routes(self.set, pin.workload(self.set), served).items], ["count"])
        # A route that gives the new value is kept, stamped with the golden it was run against, and run once.
        self.answers[self.q_rev] = answer([{"revenue": 12.0}], measures=["total_sales"])
        gr.check(self.set, {"questions": [{"qid": "rev", "routes": [{"query": self.q_rev}]}]}, self.server)
        self.assertEqual(gr.routes_for(self.set, "hash-1")["rev"]["state"], "reproduces")
        self.assertEqual(gr.rerun(self.set, self.server)["actions"], {})

    def test_an_aimed_question_with_no_route_that_carries_is_asked_again(self):
        res = gr.rerun(self.set, self.server, aims=["held"])
        self.assertEqual(res["ask"], ["held"])

    def test_an_aimed_question_is_asked_again_though_its_old_routes_still_give_the_value(self):
        # Paid run 6: the old routes of the two fixed questions still reproduced on the edit, so they were
        # "carried over" and went on saying the model lacks the term the edit had just defined.
        res = gr.rerun(self.set, self.server, aims=["count"])
        self.assertEqual((res["carried"], res["ask"], res["actions"]["count"]), (["rev"], ["count"], "rewrite"))
        # Until the agent writes them, the question has no routes on the new version: nothing stale is read.
        w = pin.workload(self.set)
        edit = values.Subject(content_hash="hash-2", environment="e", package="p", model_path="m.malloy",
                              mcp_url="", publisher="", search_mode="lexical")
        self.assertEqual([i["qid"] for i in pin.routes(self.set, w, edit).items], ["rev"])
        # Run again, nothing settled is run twice, and the waiting question is asked again.
        res = gr.rerun(self.set, self.server, aims=["count"], from_model="hash-1")
        self.assertEqual((res["carried"], res["settled"], res["ask"]), ([], ["rev"], ["count"]))

    def lacking(self, derivation=True):
        """`count` as the model lacks its definition on hash-1, with or without a derivation; then hash-2."""
        self.hash = "hash-1"
        gr.check(self.set, {"questions": [{"qid": "count", "routes": [],
                                           "missing": [{"term": "customer", "why": "no delivered field"}],
                                           **({"derivation": [{"query": self.q_count}]} if derivation else {})}]},
                 self.server)
        self.hash = "hash-2"

    def edit_items(self):
        edit = values.Subject(content_hash="hash-2", environment="e", package="p", model_path="m.malloy",
                              mcp_url="", publisher="", search_mode="lexical")
        return {i["qid"]: i for i in pin.routes(self.set, pin.workload(self.set), edit).items}

    def test_a_question_with_no_route_carries_over_and_is_read_on_the_new_version(self):
        # With no route there is nothing to run. Before, such a line waited for the golden agent on every
        # new version and nobody asked, so the question read "not checked" on every edit.
        for derivation in (False, True):
            with self.subTest(derivation=derivation):
                self.lacking(derivation)
                res = gr.rerun(self.set, self.server, from_model="hash-1")
                self.assertEqual((sorted(res["carried"]), res["ask"], res["flagged"]), (["count", "rev"], [], []))
                line = gr.routes_for(self.set, "hash-2")["count"]
                self.assertEqual((line["state"], line["routes"], line["action"]), ("nothing_to_find", [], "carry"))
                self.assertEqual([d["state"] for d in line.get("derivation") or []],
                                 ["reproduces"] if derivation else [])
                self.assertEqual([m["term"] for m in self.edit_items()["count"]["missing"]], ["customer"])
                (self.set / "routes.jsonl").write_text("".join(
                    json.dumps(x) + "\n" for x in gr.read_routes(self.set) if x["model"] == "hash-1"))

    def test_an_aimed_question_with_no_route_is_asked_whether_the_model_now_defines_the_term(self):
        self.lacking()
        res = gr.rerun(self.set, self.server, aims=["count"], from_model="hash-1")
        self.assertEqual((res["ask"], res["actions"]["count"]), (["count"], "rewrite"))
        self.assertNotIn("count", self.edit_items())

    def test_a_derivation_that_moved_goes_by_authority_and_one_that_stopped_running_is_reported(self):
        self.lacking()
        self.answers[self.q_count] = answer([{"n": 974}], measures=["customers.customer_id"])
        res = gr.rerun(self.set, self.server, from_model="hash-1")
        self.assertEqual(res["actions"]["count"], "wait_for_person")
        self.assertIn("count: its derivation over the model's fields gives another value on this model version. "
                      "The authority is a person or a document", res["flagged"][0])
        (self.set / "routes.jsonl").write_text("".join(
            json.dumps(x) + "\n" for x in gr.read_routes(self.set) if x["model"] == "hash-1"))
        self.answers[self.q_count] = {"rows": [], "error": "HTTP 400: 'status' is not defined", "path": None}
        res = gr.rerun(self.set, self.server, from_model="hash-1")
        # The question still has no route, so nothing waits: the line is read, and the derivation is reported.
        self.assertEqual((res["actions"]["count"], res["ask"]), ("carry", []))
        self.assertIn("count: its derivation over the model's fields does not run on this model version "
                      "(HTTP 400: 'status' is not defined)", res["flagged"][0])
        self.assertIn("count", self.edit_items())

    def test_routes_start_from_the_nearest_version_that_holds_them(self):
        # An edit kept earlier in the run had `rev` written again; the next edit stands on it, not on the base.
        newer = "run: order_items -> { aggregate: revenue is net_sales }"
        self.answers[newer] = answer([{"revenue": 10.0}], measures=["net_sales"])
        gr.check(self.set, self.reply(rev=[newer]), self.server)  # on hash-2
        self.hash = "hash-3"
        res = gr.rerun(self.set, self.server, from_model=["hash-2", "hash-1"])
        self.assertEqual(sorted(res["carried"]), ["count", "rev"])
        lines = gr.routes_for(self.set, "hash-3")
        self.assertEqual((lines["rev"]["routes"][0]["query"], lines["rev"]["by"]), (newer, "rerun from hash-2"))
        self.assertEqual(lines["count"]["by"], "rerun from hash-1")


TIMED_OUT = {"rows": [], "error": "timed out", "path": None}


class NoUsableAnswer(Checked):
    """The server gave no usable answer to a route's query: nothing follows for the golden, the route or who is
    asked, and the route is run again. Read as "does not run" or "gives another value" before."""

    def line(self, qid="rev"):
        return gr.routes_for(self.set, self.hash)[qid]

    def status(self, qid="rev"):
        return gr.cases_by_qid(self.set)[qid]["golden"]["status"]

    def test_a_route_that_timed_out_is_not_written_again_and_runs_free_the_next_time(self):
        good = self.answers[self.q_rev]
        for err in (TIMED_OUT, {"rows": [], "error": "HTTP 503: down", "httpStatus": 503, "path": None},
                    {"rows": [], "error": "HTTP 502: database down", "httpStatus": 502, "path": None}):
            self.answers[self.q_rev] = err
            res = gr.rerun(self.set, self.server)
            self.assertEqual((res["unsettled"], res["ask"], res["actions"].get("rev")), (["rev"], [], None))
            self.assertIn("could not be checked", res["flagged"][0])
            [r] = self.line()["routes"]
            # What it read when it last ran stays, so Score says a try cannot be judged and not that it missed.
            self.assertEqual((r["state"], r["source"], r["fields"]), ("unchecked", "order_items", ["total_sales"]))
            self.assertEqual(self.line()["state"], "none")
        self.answers[self.q_rev] = good
        res = gr.rerun(self.set, self.server)
        self.assertEqual((res["carried"], res["unsettled"], self.line()["state"]), (["rev"], [], "reproduces"))

    def test_a_route_that_differs_beside_one_that_timed_out_settles_nothing(self):
        other = self.q_rev + " // b"
        self.answers[other] = answer([{"revenue": 11.0}], measures=["total_sales"])
        self.answers[self.q_rev] = TIMED_OUT
        res = gr.check(self.set, self.reply(rev=[self.q_rev, other]), self.server)
        self.assertEqual(([q["state"] for q in res["questions"]], self.line()["state"], self.status()),
                         (["unchecked"], "none", "verified"))

    def test_an_answer_from_another_model_is_not_read(self):
        def moved(*a):
            self.hash = "somebody-else"      # its port was taken, or it loaded other files, during the query
            return answer([{"revenue": 11.0}], measures=["total_sales"])
        with mock.patch.object(gr, "SEND", moved):
            res = gr.check(self.set, self.reply(rev=[self.q_rev]), self.server)
        self.assertEqual((res["questions"][0]["state"], self.status()), ("unchecked", "verified"))
        self.assertIn("serves model version somebody-els", res["flagged"][0])

    def cut(self, value, rows):
        cases = [{**c, "golden": {**c["golden"], "kind": "rows", "value": value}} if c["qid"] == "rev" else c
                 for c in CASES]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        self.answers[self.q_rev] = {**answer(rows, measures=["total_sales"]), "rowsCapped": len(rows)}
        return gr.check(self.set, self.reply(rev=[self.q_rev]), self.server)["questions"][0]["state"]

    def test_a_cut_result_does_not_put_the_golden_up_for_review(self):
        three = [{"revenue": float(i)} for i in range(3)]
        self.assertEqual((self.cut(three, three[:2]), self.status()), ("unchecked", "verified"))
        # As many rows as the golden holds, and more may follow: not proven either.
        self.assertEqual((self.cut(three, three), self.status()), ("unchecked", "verified"))
        # More rows than the golden holds is another answer, whatever was left out.
        self.assertEqual((self.cut(three[:1], three), self.status()), ("differs", "needs_review"))

    def test_routes_written_again_that_could_not_be_run_are_kept_and_not_called_written(self):
        self.answers[self.q_rev] = TIMED_OUT
        agent = lambda text, **kw: mock.Mock(text=json.dumps(self.reply(rev=[self.q_rev])),  # noqa: E731
                                             cost_usd=0.2, cost_estimated_usd=0.0, error=None)
        with mock.patch.object(gr, "SPAWN", agent):
            res = gr.rewrite(self.set, self.server, ["rev"], self.root / "w")
        self.assertEqual((res["written"], res["not_written"]), ({}, ["rev"]))
        self.assertTrue(gr.line_unsettled(self.line()))

    def test_verify_counts_a_route_nobody_could_run_apart(self):
        self.hash = "hash-1"
        self.answers[self.q_rev] = TIMED_OUT
        res = gr.verify(self.set, self.server)
        self.assertEqual((res["changed"], len(res["unchecked"])), ([], 1))


class Rewrite(Checked):
    """After an edit that changed the model's fields, the golden agent writes the routes of the questions
    it aims at again, and the script keeps them only when they give the golden's value (GO7). The agent
    is faked: its reply is written by hand."""
    NEW = "run: order_items -> { aggregate: n is delivered_customer_count }"

    def setUp(self):
        super().setUp()
        gr.rerun(self.set, self.server, aims=["count"])
        self.asked = []

        def agent(text, **kw):
            self.asked.append((text, kw))
            kw["save_transcript"].write_text("{}\n")
            return mock.Mock(text=json.dumps(self.said), cost_usd=0.83, cost_estimated_usd=0.0, error=None)
        p = mock.patch.object(gr, "SPAWN", agent)
        p.start()
        self.addCleanup(p.stop)

    def edit_routes(self):
        w = pin.workload(self.set)
        edit = values.Subject(content_hash="hash-2", environment="e", package="p", model_path="m.malloy",
                              mcp_url="", publisher="", search_mode="lexical")
        return {i["qid"]: i for i in pin.routes(self.set, w, edit).items}

    def test_a_rewritten_route_is_kept_because_it_gives_the_goldens_value(self):
        self.said = self.reply(count=[self.NEW])
        self.answers[self.NEW] = answer([{"n": 943}], measures=["delivered_customer_count"])
        got = gr.rewrite(self.set, self.server, ["count"], self.root / "work", by="golden agent, after c2")
        self.assertEqual((got["written"], got["not_written"], got["cost_usd"]), ({"count": "reproduces"}, [], 0.83))
        self.assertTrue(pathlib.Path(got["transcript"]).is_file())
        self.assertEqual(json.loads((self.root / "work" / "reply.json").read_text()), self.said)
        line = gr.routes_for(self.set, "hash-2")["count"]
        self.assertEqual((line["by"], line.get("action"), line["missing"]), ("golden agent, after c2", None, []))
        self.assertEqual(self.edit_routes()["count"]["routes"][0]["fields"], ["delivered_customer_count"])
        # Only the aimed question was sent to the agent.
        self.assertEqual([q["qid"] for q in json.loads((self.root / "work" / "questions.json").read_text())
                          ["questions"]], ["count"])

    def test_a_rewrite_adds_a_way_to_answer_and_takes_none_away(self):
        """Paid run 10: the routes written again for an edit read a field no stored search had asked for, in
        place of the one the question's route read before. The earlier route still gave the golden's value
        on the edit, and the aimed questions read "needed a listing" all the same: the target had moved.
        The route written before still stands while it gives the value on this version."""
        self.said = self.reply(count=[self.NEW])
        self.answers[self.NEW] = answer([{"n": 943}], measures=["delivered_customer_count"])
        gr.rewrite(self.set, self.server, ["count"], self.root / "work")
        line = gr.routes_for(self.set, "hash-2")["count"]
        self.assertEqual([(r["query"], r["origin"], r["state"], r.get("from") or "") for r in line["routes"]],
                         [(self.NEW, "golden_agent", "reproduces", ""),
                          (self.q_count, "golden_agent", "reproduces", "written before this change (hash-1)")])
        item = self.edit_routes()["count"]
        # A search that returns what the earlier route reads is still a search that found a way to answer.
        was = searched(item, ["source:order_items:order_items", "dimension:order_items:status",
                              "dimension:order_items:customers.customer_id"])
        self.assertEqual((was["search_outcome"], was["route"]), ("first_search", 1))
        new = searched(item, ["source:order_items:order_items", "measure:order_items:delivered_customer_count"])
        self.assertEqual((new["search_outcome"], new["route"]), ("first_search", 0))

    def test_a_rewrite_does_not_keep_an_earlier_route_that_no_longer_gives_the_value(self):
        self.answers[self.q_count] = answer([{"n": 974}], filtered=["status"], measures=["customers.customer_id"])
        gr.rerun(self.set, self.server, aims=["count"])
        self.hash = "hash-3"
        gr.rerun(self.set, self.server, aims=["count"], from_model="hash-1")
        self.said = self.reply(count=[self.NEW])
        self.answers[self.NEW] = answer([{"n": 943}], measures=["delivered_customer_count"])
        gr.rewrite(self.set, self.server, ["count"], self.root / "work")
        self.assertEqual([r["query"] for r in gr.routes_for(self.set, "hash-3")["count"]["routes"]], [self.NEW])

    def test_a_rewrite_that_repeats_the_earlier_route_keeps_it_once(self):
        self.said = self.reply(count=[self.q_count])
        gr.rewrite(self.set, self.server, ["count"], self.root / "work")
        self.assertEqual([(r["query"], r.get("from") or "") for r in gr.routes_for(self.set, "hash-2")["count"]["routes"]],
                         [(self.q_count, "")])

    def test_a_rewritten_route_that_gives_another_value_is_not_kept_and_no_golden_changes(self):
        self.said = self.reply(count=[self.NEW])
        self.answers[self.NEW] = answer([{"n": 974}], measures=["delivered_customer_count"])
        before = (self.set / "cases.jsonl").read_text()
        got = gr.rewrite(self.set, self.server, ["count"], self.root / "work")
        self.assertEqual((got["written"], got["not_written"]), ({}, ["count"]))
        self.assertTrue(any("no route gives the golden's value" in f for f in got["flagged"]))
        self.assertTrue(any('its route check reads "not checked"' in f for f in got["flagged"]))
        # The question still waits: no routes on the edit, and the golden is as it was (not sent to review).
        self.assertNotIn("count", self.edit_routes())
        self.assertEqual(gr.routes_for(self.set, "hash-2")["count"]["action"], "rewrite")
        self.assertEqual((self.set / "cases.jsonl").read_text(), before)

    def test_an_agent_that_says_the_model_still_lacks_the_term_is_kept_as_nothing_to_find(self):
        self.said = self.reply(count={"missing": [{"term": "customer", "why": "still no delivered count"}]})
        got = gr.rewrite(self.set, self.server, ["count"], self.root / "work")
        self.assertEqual(got["written"], {"count": "nothing_to_find"})

    def test_an_agent_that_gives_a_route_beside_a_missing_definition_is_not_written(self):
        self.said = {"questions": [{"qid": "count", "routes": [{"query": self.NEW}],
                                    "missing": [{"term": "customer", "why": "still no delivered count"}]}]}
        got = gr.rewrite(self.set, self.server, ["count"], self.root / "work")
        self.assertEqual((got["written"], got["not_written"]), ({}, ["count"]))
        self.assertTrue(any("route(s) beside `missing`" in f for f in got["flagged"]))
        self.assertEqual(gr.routes_for(self.set, "hash-2")["count"]["action"], "rewrite")

    def test_a_question_the_agent_left_out_is_not_written(self):
        self.said = {"questions": []}
        got = gr.rewrite(self.set, self.server, ["count"], self.root / "work")
        self.assertEqual((got["written"], got["not_written"]), ({}, ["count"]))


class AfterAnEditInTheLoop(Checked):
    """R measure on a candidate runs the stored routes on the edit, has the golden agent write again the
    routes of the questions an edit that changed the model's fields aims at, and keeps the edit's Routes
    value (record.golden_routes_after_edit)."""
    NEW = "run: order_items -> { aggregate: n is delivered_customer_count }"
    F = {"model_path": "m.malloy", "source": "order_items", "name": "total_sales", "kind": "measure",
         "described": True, "indexed": False}

    def setUp(self):
        super().setUp()
        self.calls = []

        def agent(text, **kw):
            self.calls.append(kw)
            return mock.Mock(text=json.dumps(self.reply(count=[self.NEW])), cost_usd=0.83, cost_estimated_usd=0.0, error=None)
        p = mock.patch.object(gr, "SPAWN", agent)
        p.start()
        self.addCleanup(p.stop)
        self.answers[self.NEW] = answer([{"n": 943}], measures=["delivered_customer_count"])

    def run_after(self, base_fields, fields, aims, budget=None, kind="define"):
        import argparse
        import contextlib
        import io
        import record
        out = self.root / "record"
        st = store.Store(out, "p")
        mk = lambda h: values.Subject(content_hash=h, environment="e", package="p", model_path="m.malloy",  # noqa: E731
                                      mcp_url="", publisher="http://model", search_mode="lexical")
        base, edit = mk("hash-1"), mk("hash-2")
        st.write_subject(base)
        st.write_subject_fields(base.id, base_fields)
        state = record.State.load(out)
        state.update(workflow="w1", target="p", budget_usd=budget,
                     candidates={"1": {"id": "c1", "kind": "quality", "last": "open", "targets": aims,
                                       "edit_kind": kind}})
        self.state, self.edit = state, edit
        a = argparse.Namespace(set_dir=self.set, out=out, workdir=self.root / "work")
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            res = record.golden_routes_after_edit(a, state, st, base, edit, fields, state["candidates"]["1"])
        return res, st, edit, err.getvalue()

    def test_an_edit_that_changes_no_field_asks_nobody_and_keeps_the_routes(self):
        res, st, edit, err = self.run_after([self.F], [self.F], ["count"])
        self.assertEqual((sorted(res["carried"]), res["ask"], self.calls), (["count", "rev"], [], []))
        rid = st.rows("routes", subject_id=edit.id)[0]["routes_id"]
        self.assertEqual([i["qid"] for i in st.routes(rid).items], ["count", "rev"])
        self.assertIn("golden routes on the edit: 2 carried over", err)
        self.assertNotIn("routes", self.state["candidates"]["1"])

    def test_an_edit_that_changes_fields_has_the_aimed_routes_written_again_before_it_is_scored(self):
        new = {**self.F, "name": "delivered_customer_count"}
        res, st, edit, err = self.run_after([self.F], [self.F, new], ["count"])
        self.assertEqual((res["carried"], res["ask"], len(self.calls)), (["rev"], ["count"], 1))
        self.assertIn("1 carried over; the edit changed the model's fields", err)
        self.assertIn("the golden agent wrote the routes of 1 of 1 aimed question(s) again ($0.83), each "
                      "checked to give its golden's value: count (reproduces)", err)
        # The record's Routes for the edit read the new route, and the agent's cost is in the run's spend.
        routes = {i["qid"]: i for i in st.routes_of(None, edit.id).items}
        self.assertEqual(routes["count"]["routes"][0]["fields"], ["delivered_customer_count"])
        self.assertEqual(self.state["extra_usd"], 0.83)
        c = self.state["candidates"]["1"]
        self.assertEqual((c["routes"]["written"], c["routes"]["not_written"], c["model"], c["subject"]),
                         ({"count": "reproduces"}, [], "hash-2", edit.id))
        self.assertEqual(st.subject_fields(edit.id)[1]["name"], "delivered_customer_count")
        # The same model version again (the second answer run, a rerun): nobody is asked twice.
        import argparse
        import contextlib
        import io
        import record
        a = argparse.Namespace(set_dir=self.set, out=self.root / "record", workdir=self.root / "work")
        with contextlib.redirect_stderr(io.StringIO()):
            record.golden_routes_after_edit(a, self.state, st, st.subject(st.rows("subject")[0]["subject_id"])
                                            if False else values.Subject(
                                                content_hash="hash-1", environment="e", package="p",
                                                model_path="m.malloy", mcp_url="", publisher="http://model",
                                                search_mode="lexical"), edit, [self.F, new], c)
        self.assertEqual(len(self.calls), 1)

    def test_a_route_the_agent_gets_wrong_leaves_the_question_unchecked_and_says_so(self):
        self.answers[self.NEW] = answer([{"n": 974}], measures=["delivered_customer_count"])
        res, st, edit, err = self.run_after([self.F], [self.F, {**self.F, "name": "delivered_customer_count"}],
                                            ["count"])
        self.assertIn("NOT written again: count", err)
        self.assertIn("golden_routes.py rewrite --set", err)
        self.assertEqual([i["qid"] for i in st.routes_of(None, edit.id).items], ["rev"])
        self.assertEqual(self.state["candidates"]["1"]["routes"]["not_written"], ["count"])
        import argparse
        import record
        said = record.routes_words(argparse.Namespace(set_dir=self.set), self.state["candidates"]["1"]["routes"])
        self.assertIn("wrote the routes of 0 aimed question(s) again, and NOT those of count (route check "
                      "\"not checked\"", said)

    def test_the_agent_call_is_inside_the_budget(self):
        import refusals
        with self.assertRaises(refusals.Refused) as e:
            self.run_after([self.F], [self.F, {**self.F, "name": "delivered_customer_count"}], ["count"],
                           budget=0.1)
        # Paid run 7 measured the call at $0.22, where the estimate was $1.
        self.assertIn("the golden agent's rewrite of the routes of 1 question(s) on the edit would cost about "
                      "$0.25", str(e.exception))
        self.assertEqual(self.calls, [])

    def test_with_no_stored_fields_of_the_base_the_kind_of_edit_says_whether_fields_changed(self):
        res, _, _, _ = self.run_after([], [self.F], ["count"], kind="describe")
        self.assertEqual((res["changed"], res["ask"]), (False, []))


class Resolve(Base):
    def setUp(self):
        super().setUp()
        q = "run: order_items -> { aggregate: revenue is total_sales }"
        self.answers[q] = answer([{"revenue": 12.0}], measures=["total_sales"])
        gr.check(self.set, self.reply(rev=[q]), self.server)

    def test_a_person_settles_it_with_a_reason(self):
        g = gr.resolve(self.set, "rev", "model", "Ana", "the raw derivation summed only shipped lines")
        self.assertEqual((g["status"], g["value"]), ("verified", {"revenue": 12.0}))
        self.assertEqual(g["disagreement"]["resolved"]["why"], "the raw derivation summed only shipped lines")

    def test_the_review_agent_settles_nothing_the_set_did_not_turn_it_on_for(self):
        with self.assertRaises(SystemExit) as e:
            gr.resolve(self.set, "rev", "raw", "review_agent", "the model sums a column the data lacks")
        self.assertIn("does not turn the review agent on", str(e.exception))
        with open(self.set / "eval.toml", "a") as f:
            f.write('\n[signoff]\nby = "review_agent"\nturned_on_by = "Ana"\n')
        g = gr.resolve(self.set, "rev", "raw", "review_agent", "the model sums a column the data lacks")
        self.assertEqual(g["value"], {"revenue": 10.0})

    def test_the_review_agent_turned_on_during_a_run_settles_nothing_until_the_run_ends(self):
        """Who signs is what the open run began with (R keeps it), not what the set says now."""
        out = self.root / "opt"
        out.mkdir()
        with open(self.set / "eval.toml", "a") as f:
            f.write('\n[signoff]\nby = "review_agent"\nturned_on_by = "Ana"\n')
        state = {"workflow": "w1", "step": {"seq": 1, "task": "improve-quality"},
                 "signoff": {"by": "person", "turnedOnBy": ""}}
        (out / "state.json").write_text(json.dumps(state))
        why = "the model sums a column the data lacks"
        for kw, env in (({"out": out}, {}), ({}, {"R_OUT": str(out)})):  # named, or R's own out folder
            with mock.patch.dict(os.environ, env), self.assertRaises(SystemExit) as e:
                gr.resolve(self.set, "rev", "raw", "review_agent", why, **kw)
            self.assertIn("does not turn the review agent on", str(e.exception))
            self.assertIn("the run that is open began with a person signing", str(e.exception))
        # A run that pinned nothing reads the strictest too; a person still settles it.
        (out / "state.json").write_text(json.dumps({**state, "signoff": None}))
        with self.assertRaises(SystemExit):
            gr.resolve(self.set, "rev", "raw", "review_agent", why, out=out)
        # Once the run has ended, the set's setting is the one in force.
        (out / "state.json").write_text(json.dumps({**state, "step": None}))
        self.assertEqual(gr.resolve(self.set, "rev", "raw", "review_agent", why, out=out)["value"], {"revenue": 10.0})

    def test_a_state_that_cannot_be_read_settles_nothing(self):
        """Read as no open run, the set's setting as it is now would be in force."""
        out = self.root / "opt"
        out.mkdir()
        with open(self.set / "eval.toml", "a") as f:
            f.write('\n[signoff]\nby = "review_agent"\nturned_on_by = "Ana"\n')
        (out / "state.json").write_text('{"workflow": "w1", "st')
        before = (self.set / "cases.jsonl").read_bytes()
        with self.assertRaises(SystemExit) as e:
            gr.resolve(self.set, "rev", "raw", "review_agent", "the model sums a column the data lacks", out=out)
        self.assertIn("is not valid JSON", str(e.exception))
        self.assertEqual((self.set / "cases.jsonl").read_bytes(), before)

    def test_a_run_that_began_with_the_review_agent_on_lets_it_settle(self):
        out = self.root / "opt"
        out.mkdir()
        on = {"by": "review_agent", "turnedOnBy": "Ana"}
        with open(self.set / "eval.toml", "a") as f:
            f.write('\n[signoff]\nby = "review_agent"\nturned_on_by = "Ana"\n')
        (out / "state.json").write_text(json.dumps({"workflow": "w1", "step": {"seq": 1, "task": "t"}, "signoff": on}))
        from boxes import pin
        self.assertEqual(pin.run_signoff({"by": "review_agent", "turned_on_by": "Ana"}, out)[0], on)
        # Turned off during the run: off at once, since only turning it on waits for the next run.
        self.assertEqual(pin.run_signoff({}, out)[0], {"by": "person", "turnedOnBy": ""})
        g = gr.resolve(self.set, "rev", "raw", "review_agent", "the model sums a column the data lacks", out=out)
        self.assertEqual(g["value"], {"revenue": 10.0})


class Request(Base):
    def test_the_agent_gets_the_whole_model_and_each_goldens_fixed_part(self):
        out = self.root / "work"
        text = gr.request(self.set, self.server, ["count"], out)
        self.assertIn("model/m.malloy", text)
        self.assertIn("data, model_definition, business_definition, attested_value, nobody", text)
        q = json.loads((out / "questions.json").read_text())
        self.assertEqual(q["questions"][0]["golden"]["authority"], "business_definition")
        self.assertNotIn("status", q["questions"][0]["golden"])


class PinKeepsTheRoutes(Base):
    def test_pin_builds_the_routes_of_its_model_version_and_the_record_keeps_them(self):
        q = "run: order_items -> { aggregate: revenue is total_sales }"
        self.answers[q] = answer([{"revenue": 10.0}], measures=["total_sales"])
        gr.check(self.set, self.reply(rev=[q], count={"missing": [{"term": "customer", "why": "w"}]}), self.server)
        w = pin.workload(self.set)
        s = values.Subject(content_hash="hash-1", environment="e", package="p", model_path="m.malloy",
                           mcp_url="", publisher="", search_mode="lexical")
        r = pin.routes(self.set, w, s)
        self.assertEqual([i["qid"] for i in r.items], ["count", "rev"])
        self.assertEqual(r.parents(), [w.id, s.id])
        st = store.Store(self.root / "record", "p")
        st.write_routes(r)
        self.assertEqual(st.routes(r.id), r)
        self.assertEqual(pin.routes(self.set, w, values.Subject(**{**s.__dict__, "content_hash": "other"})).items, [])


class TheFileARouteIsSentTo(Base):
    """A package with an index.malloy answers a query only through that file."""
    Q = "run: order_items -> { aggregate: revenue is total_sales }"

    def sent_to(self, listed):
        sent = []

        def send(*a):
            sent.append(a[3])
            return answer([{"revenue": 10.0}], measures=["total_sales"])
        with mock.patch.object(gr, "SEND", side_effect=send), mock.patch.object(gr, "MODEL_PATHS", listed):
            gr.check(self.set, self.reply(rev=[self.Q]), gr.Server(self.set, "http://model"))
        return sent

    def test_the_set_s_model_file_while_the_package_serves_it(self):
        self.assertEqual(self.sent_to(lambda *a: ["m.malloy", "report.malloy"]), ["m.malloy"])

    def test_the_surface_file_once_a_curate_edit_hides_the_set_s_model_file(self):
        self.assertEqual(self.sent_to(lambda *a: ["index.malloy", "report.malloy"]), ["index.malloy"])

    def test_a_list_that_cannot_be_read_leaves_the_set_s_path(self):
        def down(*a):
            raise OSError("connection refused")
        self.assertEqual(self.sent_to(down), ["m.malloy"])
        self.assertEqual(self.sent_to(lambda *a: ["other.malloy"]), ["m.malloy"])


class Copies(Base):
    """A route keeps what its own query gives on each published source built on its source."""
    Q = "run: order_items -> { aggregate: revenue is total_sales }"
    DEFS = {"order_items": {"parent": None, "file": "m.malloy", "where": False},
            "overview": {"parent": "order_items", "file": "overview.malloy", "where": False},
            "scoped": {"parent": "order_items", "file": "app.malloy", "where": True,
                       "filters": ["region = 'north'"]},
            "hidden": {"parent": "order_items", "file": "internal.malloy", "where": False}}

    def setUp(self):
        super().setUp()
        self.sent: list[tuple] = []
        published = {**ENTITIES, "overview": {"measure:total_sales"}, "scoped": {"measure:total_sales"}}

        def send(*a):
            self.sent.append(a)
            return self.answers[a[-1]]
        for patch in (mock.patch.object(gr, "SEND", side_effect=send),
                      mock.patch.object(gr, "ENTITIES", lambda *a: published),
                      mock.patch.object(gr, "SOURCES", lambda repo: self.DEFS)):
            patch.start()
            self.addCleanup(patch.stop)
        self.answers[self.Q] = answer([{"revenue": 10.0}], measures=["total_sales"])
        self.answers[self.Q.replace("order_items", "overview")] = answer([{"revenue": 10.0}], source="overview")
        # The data app's source filters, so the same query gives another value there.
        self.answers[self.Q.replace("order_items", "scoped")] = answer([{"revenue": 7.5}], source="scoped")

    def copies(self, line=None):
        """The copy routes of the one stored line (or of `line`)."""
        line = line or ledger.read_jsonl(self.set / "routes.jsonl")[0]
        return gr.copies_of(line["routes"])

    def test_check_runs_a_reproducing_route_on_each_published_copy_in_the_file_that_declares_it(self):
        gr.check(self.set, self.reply(rev=[self.Q]), self.server)
        [line] = ledger.read_jsonl(self.set / "routes.jsonl")
        # A copy is a route of its own, after the golden agent's, and says where it came from.
        self.assertEqual([(r["source"], r["origin"]) for r in line["routes"]],
                         [("order_items", "golden_agent"), ("overview", "copy"), ("scoped", "copy")])
        copies = self.copies(line)
        # `hidden` is built on order_items too, and the served model does not publish it: not a copy.
        self.assertEqual([(c["source"], c["model_path"], c["state"], c["from"]) for c in copies],
                         [("overview", "overview.malloy", "reproduces", "order_items"),
                          ("scoped", "app.malloy", "differs", "order_items")])
        self.assertEqual(copies[0]["query"], "run: overview -> { aggregate: revenue is total_sales }")
        self.assertEqual((copies[0]["fields"], copies[0]["needs"]), (["total_sales"], ["measure:overview:total_sales"]))
        self.assertEqual([a[3] for a in self.sent], ["m.malloy", "overview.malloy", "app.malloy"])
        # The question's state is the golden agent's route's: a copy that gives another value says nothing of it.
        self.assertEqual(line["state"], "reproduces")

    def test_a_package_that_publishes_no_copy_keeps_one_route_and_runs_nothing_more(self):
        with mock.patch.object(gr, "SOURCES", lambda repo: {"order_items": self.DEFS["order_items"]}):
            gr.check(self.set, self.reply(rev=[self.Q]), self.server)
        [line] = ledger.read_jsonl(self.set / "routes.jsonl")
        self.assertEqual([r["origin"] for r in line["routes"]], ["golden_agent"])
        self.assertEqual(len(self.sent), 1)

    def test_routes_stored_before_copies_were_kept_are_filled_in_once_and_free(self):
        with mock.patch.object(gr, "SOURCES", lambda repo: {}):
            gr.check(self.set, self.reply(rev=[self.Q], count={"missing": [{"term": "customer", "why": "w"}]}),
                     self.server)
        self.sent.clear()
        res = gr.fill_copies(self.set, self.server)
        self.assertEqual((res["checked"], res["sources"]), (["rev"], {"order_items": ["overview", "scoped"]}))
        self.assertEqual(res["differs"], [
            'rev: on scoped (it gives {"revenue": 7.5}, and the golden holds {"revenue": 10.0}. scoped is filtered '
            "to region = 'north'; order_items has no filter)"])
        self.assertEqual((res["reproduces"], res["unchecked"], res["holds_nothing"], res["skipped"]),
                         (["rev: on overview"], [], [], []))
        line = gr.routes_for(self.set, "hash-1")["rev"]
        self.assertEqual([c["state"] for c in self.copies(line)], ["reproduces", "differs"])
        self.assertEqual(len(self.sent), 2)
        # Asked again, it runs nothing: the copies are on the line.
        self.sent.clear()
        self.assertEqual(gr.fill_copies(self.set, self.server)["checked"], [])
        self.assertEqual(self.sent, [])

    def test_two_routes_that_read_the_same_fields_have_one_copy_and_it_is_not_run_again(self):
        """Two of the golden agent's routes read the same source and fields and both give the value (the
        second is the first written out again with another layout, as a rewrite after a model change keeps
        an earlier route beside the new one). Their copies are the same route, so one is kept (assemble).
        The stale check counted two, so every later check ran the copies' queries again and wrote the
        unchanged line again."""
        again = self.Q.replace("{ aggregate", "{\n  aggregate")
        for source, rows in (("order_items", 10.0), ("overview", 10.0), ("scoped", 7.5)):
            self.answers[again.replace("order_items", source)] = self.answers[self.Q.replace("order_items", source)]
        gr.check(self.set, self.reply(rev=[self.Q, again]), self.server)
        [line] = ledger.read_jsonl(self.set / "routes.jsonl")
        self.assertEqual([(r["source"], r["origin"], r["state"]) for r in line["routes"]],
                         [("order_items", "golden_agent", "reproduces"), ("order_items", "golden_agent", "reproduces"),
                          ("overview", "copy", "reproduces"), ("scoped", "copy", "differs")])
        wrote = (self.set / "routes.jsonl").read_text()
        self.sent.clear()
        self.assertEqual(gr.fill_copies(self.set, self.server)["checked"], [])
        self.assertEqual(self.sent, [])
        self.assertEqual((self.set / "routes.jsonl").read_text(), wrote)
        # A route on another field still gets its own copies: nothing is merged that reads something else.
        other = "run: order_items -> { aggregate: revenue is total_sales; where: status = 'Complete' }"
        self.answers[other] = answer([{"revenue": 10.0}], measures=["total_sales"], filtered=["status"])
        self.answers[other.replace("order_items", "overview")] = answer([{"revenue": 10.0}], source="overview")
        self.answers[other.replace("order_items", "scoped")] = answer([{"revenue": 7.5}], source="scoped")
        gr.check(self.set, self.reply(rev=[self.Q, other]), self.server)
        [line] = ledger.read_jsonl(self.set / "routes.jsonl")
        self.assertEqual(len(self.copies(line)), 4)
        self.sent.clear()
        self.assertEqual(gr.fill_copies(self.set, self.server)["checked"], [])
        self.assertEqual(self.sent, [])

    # ---- paid run 9: on a package with an index.malloy the copy's query went to the file that declares
    # the copy, which answers 404, and the 404 was kept as "the route fails" and read as another answer.

    def curated(self):
        """The package publishes through index.malloy: order_items and, a query over it, overview."""
        defs = {"order_items": self.DEFS["order_items"],
                "overview": {"parent": "order_items", "file": "m.malloy", "where": False, "by": "query"}}
        for patch in (mock.patch.object(gr, "MODEL_PATHS", lambda *a: ["index.malloy"]),
                      mock.patch.object(gr, "SOURCES", lambda repo: defs)):
            patch.start()
            self.addCleanup(patch.stop)
        return gr.Server(self.set, "http://model")

    def test_on_a_package_with_an_index_file_a_copy_s_query_goes_through_that_file(self):
        server = self.curated()
        gr.check(self.set, self.reply(rev=[self.Q]), server)
        [line] = ledger.read_jsonl(self.set / "routes.jsonl")
        [c] = self.copies(line)
        self.assertEqual((c["source"], c["model_path"], c["state"], c["built"]),
                         ("overview", "index.malloy", "reproduces", "query"))
        # The route and its copy were both sent to the file the package publishes, never to m.malloy.
        self.assertEqual([a[3] for a in self.sent], ["index.malloy", "index.malloy"])

    def test_an_http_error_is_could_not_be_checked_never_another_answer(self):
        server = self.curated()
        self.answers[self.Q.replace("order_items", "overview")] = {
            "rows": [], "error": 'HTTP 404: {"code":404,"message":"No queryable model"}', "httpStatus": 404}
        gr.check(self.set, self.reply(rev=[self.Q]), server)
        [c] = self.copies()
        self.assertEqual(c["state"], "unchecked")
        self.assertIn("HTTP 404", c["note"])
        for err in ({"error": "timed out"}, {"error": "HTTP 503: down", "httpStatus": 503}):
            self.assertEqual(gr.golden_rules.copy_state({"revenue": 10.0}, [], err["error"])[0], "unchecked")

    def test_a_copy_that_lacks_a_field_is_skipped_with_one_line_and_not_asked_again(self):
        server = self.curated()
        self.answers[self.Q.replace("order_items", "overview")] = {
            "rows": [], "error": "HTTP 400: 'total_sales' is not defined", "httpStatus": 400}
        gr.check(self.set, self.reply(rev=[self.Q]), server)
        self.assertEqual(self.copies(), [])
        [line] = ledger.read_jsonl(self.set / "routes.jsonl")
        self.assertEqual(line["routes"][0]["skipped"], {"overview": "it has no field total_sales"})
        self.sent.clear()
        self.assertEqual(gr.fill_copies(self.set, server)["checked"], [])
        self.assertEqual(self.sent, [])
        # Filled in on a line without copies, it is said in one line and is no error.
        line["routes"][0].pop("skipped")
        (self.set / "routes.jsonl").write_text(json.dumps(line) + "\n")
        res = gr.fill_copies(self.set, server)
        self.assertEqual(res["skipped"], ["rev: on overview (it has no field total_sales)"])
        self.assertIn("skipped: rev: on overview (it has no field total_sales)", " ".join(gr.copies_words(res)))
        # A refusal for another reason is not a missing field: it could not be checked.
        self.answers[self.Q.replace("order_items", "overview")] = {
            "rows": [], "error": "HTTP 400: a given is required", "httpStatus": 400}
        gr.check(self.set, self.reply(rev=[self.Q]), server)
        self.assertEqual([c["state"] for c in self.copies()], ["unchecked"])

    def scoped(self, rows, held=None):
        """The copy `scoped`, once its query returned `rows` and a count of the rows it read gave `held`."""
        q = self.Q.replace("order_items", "scoped")
        self.answers[q] = answer(rows, source="scoped")
        self.answers[q + " + { aggregate: rows__ is count() }"] = (
            {"rows": [], "error": "timed out"} if held is None else answer([{"revenue": 0, "rows__": held}]))
        self.sent.clear()
        gr.check(self.set, self.reply(rev=[self.Q]), self.server)
        return next(c for c in self.copies() if c["source"] == "scoped")

    def test_a_copy_with_no_rows_for_the_question_holds_nothing_and_is_no_other_answer(self):
        """The golden asks for one medium and the copy is filtered to another. It was kept as "gives
        another value", and a person was told the model disagrees with itself."""
        for rows, held in (([], None), ([{"revenue": None}], None), ([{"revenue": 0}], 0)):
            with self.subTest(rows=rows):
                c = self.scoped(rows, held)
                self.assertEqual(c["state"], "holds_nothing")
                self.assertIn("scoped is filtered to region = 'north'", c["note"])
        [line] = ledger.read_jsonl(self.set / "routes.jsonl")
        self.assertEqual(line["state"], "reproduces")
        case = next(c for c in ledger.read_cases(self.set) if c["qid"] == "rev")
        self.assertEqual(case["golden"]["status"], "verified")
        # No hazard: a field that came back only there is not one that gives another answer.
        from boxes import score_search
        calls = [{"ids": ["measure:scoped:total_sales"]}]
        need = "measure:order_items:total_sales"
        self.assertEqual(score_search.hazards([need], calls, line), {})
        self.scoped([{"revenue": 7.5}])
        [line] = ledger.read_jsonl(self.set / "routes.jsonl")
        self.assertEqual(score_search.hazards([need], calls, line), {need: "measure:scoped:total_sales"})

    def test_a_zero_over_rows_that_exist_is_another_value(self):
        for held, said in ((4, "a zero over 4 rows"), (None, "could not be counted")):
            with self.subTest(held=held):
                c = self.scoped([{"revenue": 0}], held)
                self.assertEqual(c["state"], "differs")
                self.assertIn('it gives {"revenue": 0}, and the golden holds {"revenue": 10.0}', c["note"])
                self.assertIn(said, c["note"])

    def test_the_rows_a_query_reads_are_counted_under_its_own_filters(self):
        n = "aggregate: rows__ is count()"
        for q, want in (
                ("run: a -> { where: m = '}->x'; aggregate: t }", "run: a -> { where: m = '}->x'; aggregate: t } + { %s }" % n),
                ("run: a -> { group_by: r; aggregate: t } -> { select: t }",
                 "run: a -> { group_by: r; aggregate: t } + { %s }" % n),
                ("run: a -> { aggregate: t is s.sum() { where: m = 'X' } }",
                 "run: a -> { aggregate: t is s.sum() { where: m = 'X' } } + { %s { where: (m = 'X') } }" % n),
                ("run: a", None)):
            with self.subTest(q=q):
                self.assertEqual(gr.golden_rules.count_query(q), want)

    def test_the_copies_command_never_stops_a_run(self):
        with mock.patch.object(gr, "SOURCES", lambda repo: {}):
            gr.check(self.set, self.reply(rev=[self.Q]), self.server)
        self.assertEqual(gr.main(["copies", "--set", str(self.set)]), 0)
        self.assertEqual([c["state"] for c in self.copies()], ["reproduces", "differs"])

    def test_copies_the_404_bug_wrote_are_run_again_and_one_not_checked_is_asked_again(self):
        server = self.curated()
        gr.check(self.set, self.reply(rev=[self.Q]), server)
        lines = ledger.read_jsonl(self.set / "routes.jsonl")
        good = dict(lines[0]["routes"][1])
        # As the bug wrote it: sent to the declaring file, the 404 kept as "fails".
        lines[0]["routes"][1] = {**good, "model_path": "m.malloy", "state": "fails",
                                 "note": "HTTP 404: No queryable model"}
        (self.set / "routes.jsonl").write_text("".join(json.dumps(x) + "\n" for x in lines))
        self.sent.clear()
        res = gr.fill_copies(self.set, server)
        self.assertEqual((res["checked"], res["surface"], res["built"]), (["rev"], "index.malloy", {"overview": "query"}))
        self.assertEqual(self.copies(), [good])
        self.assertEqual([a[3] for a in self.sent], ["index.malloy"])
        said = " ".join(gr.copies_words(res))
        self.assertIn("overview is built on it (it is a query over the source", said)
        self.assertIn("The package publishes both through index.malloy", said)
        self.assertIn("1 give the golden's value there", said)
        self.assertIn("0 could not be checked", said)
        # Checked and current: nothing runs again. One not checked is asked again next time.
        self.sent.clear()
        self.assertEqual(gr.fill_copies(self.set, server)["checked"], [])
        lines = ledger.read_jsonl(self.set / "routes.jsonl")
        lines[0]["routes"][1].update(state="unchecked", note="timed out")
        (self.set / "routes.jsonl").write_text("".join(json.dumps(x) + "\n" for x in lines))
        self.assertEqual(gr.fill_copies(self.set, server)["checked"], ["rev"])

    def test_working_only_leaves_the_held_out_routes_file_alone(self):
        q = "run: order_items -> { aggregate: orders is order_count }"
        self.answers[q] = answer([{"orders": 5}], measures=["order_count"])
        with mock.patch.object(gr, "SOURCES", lambda repo: {}):
            gr.check(self.set, self.reply(rev=[self.Q], held=[q]), self.server)
        sealed = self.set / "held-out" / "routes.jsonl"
        before = sealed.read_bytes()
        self.answers[q.replace("order_items", "overview")] = answer([{"orders": 5}], source="overview")
        self.answers[q.replace("order_items", "scoped")] = answer([{"orders": 5}], source="scoped")
        res = gr.fill_copies(self.set, self.server, working_only=True)
        self.assertEqual(res["checked"], ["rev"])
        self.assertEqual(sealed.read_bytes(), before)
        self.assertEqual(gr.fill_copies(self.set, self.server)["checked"], ["held"])

    def test_pin_and_the_record_keep_a_copy_as_a_route_with_where_it_came_from(self):
        gr.check(self.set, self.reply(rev=[self.Q]), self.server)
        w = pin.workload(self.set)
        s = values.Subject(content_hash="hash-1", environment="e", package="p", model_path="m.malloy",
                           mcp_url="", publisher="", search_mode="lexical")
        r = pin.routes(self.set, w, s)
        self.assertEqual([(x["source"], x["origin"], x.get("from")) for x in r.items[0]["routes"]],
                         [("order_items", "golden_agent", None), ("overview", "copy", "order_items"),
                          ("scoped", "copy", "order_items")])
        st = store.Store(self.root / "record", "p")
        st.write_routes(r)
        self.assertEqual(st.routes(r.id), r)
        rows = st.rows("route", routes_id=r.id)
        self.assertEqual([(x["origin"], x["origin_from"], x["sent_to"], x["state"]) for x in rows],
                         [("golden_agent", "", "", "reproduces"), ("copy", "order_items", "overview.malloy", "reproduces"),
                          ("copy", "order_items", "app.malloy", "differs")])

    def test_after_a_model_change_the_copies_are_made_again_from_the_golden_agent_s_routes(self):
        gr.check(self.set, self.reply(rev=[self.Q]), self.server)
        self.hash = "hash-2"
        # On the new version the data app's source gives the golden's value too.
        self.answers[self.Q.replace("order_items", "scoped")] = answer([{"revenue": 10.0}], source="scoped")
        res = gr.rerun(self.set, self.server)
        self.assertEqual(res["carried"], ["rev"])
        line = gr.routes_for(self.set, "hash-2")["rev"]
        self.assertEqual([(r["source"], r["origin"], r["state"]) for r in line["routes"]],
                         [("order_items", "golden_agent", "reproduces"), ("overview", "copy", "reproduces"),
                          ("scoped", "copy", "reproduces")])


class RoutesFromRightAnswers(Base):
    """A right answer's final query read a source and fields: kept as a route when its rows hold the value."""
    GOLDEN = "run: order_items -> { aggregate: revenue is total_sales }"
    # The answerer names its column its own way and groups by a field the golden agent did not.
    ANSWER = "run: order_items -> { group_by: status; aggregate: total_sales }"

    def setUp(self):
        super().setUp()
        self.answers[self.GOLDEN] = answer([{"revenue": 10.0}], measures=["total_sales"])
        self.answers[self.ANSWER] = answer([{"status": "Complete", "total_sales": 10.0}, {"status": "Open", "total_sales": 2}],
                                           grouped=["status"], measures=["total_sales"])
        gr.check(self.set, self.reply(rev=[self.GOLDEN]), self.server)

    def add(self, *answers):
        return gr.add_answer_routes(self.set, self.server, [{"qid": q, "query": x, "from": "run-a"} for q, x in answers])

    def test_a_new_source_and_fields_whose_query_gives_the_value_is_added_with_where_it_came_from(self):
        res = self.add(("rev", self.ANSWER))
        self.assertEqual((res["added"], res["known"], res["not_proven"]), ({"rev": ["order_items"]}, 0, []))
        line = gr.routes_for(self.set, "hash-1")["rev"]
        self.assertEqual([(r["origin"], r.get("from"), r["fields"], r["state"]) for r in line["routes"]],
                         [("golden_agent", None, ["total_sales"], "reproduces"),
                          ("answer", "run-a", ["status", "total_sales"], "reproduces")])
        # The fields are kept as the query read them: nothing proves the value does not depend on `status`.
        self.assertEqual(line["routes"][1]["needs"], ["dimension:order_items:status", "measure:order_items:total_sales"])
        # Asked again, the pair is a route already.
        again = self.add(("rev", self.ANSWER))
        self.assertEqual((again["added"], again["known"]), ({}, 1))
        self.assertIn("1 question(s) gained a route from a right answer", gr.answers_words(res)[0])

    def test_the_golden_agent_s_own_pair_is_not_added_twice(self):
        mine = "run: order_items -> { aggregate: r is total_sales }"
        self.answers[mine] = answer([{"r": 10.0}], measures=["total_sales"])
        res = self.add(("rev", mine))
        self.assertEqual((res["added"], res["known"]), ({}, 1))

    def test_a_right_answer_whose_value_a_script_cannot_find_is_kept_as_resting_on_the_judges(self):
        """The judges called it right, so what it read is enough to answer. The script flags it, and does
        not refuse it: the route is kept in state `runs`, marked as attested by the judges, for a person."""
        other = "run: order_items -> { group_by: status; aggregate: order_count }"
        self.answers[other] = answer([{"status": "Complete", "order_count": 3}], grouped=["status"], measures=["order_count"])
        res = self.add(("rev", other))
        self.assertEqual((res["added"], res["attested"], res["not_proven"]), ({}, {"rev": ["order_items"]}, []))
        kept = gr.routes_for(self.set, "hash-1")["rev"]["routes"][1]
        self.assertEqual((kept["origin"], kept["state"], kept["attested_by"], kept["fields"]),
                         ("answer", "runs", "judges", ["status", "order_count"]))
        self.assertNotIn("rows", kept)
        self.assertIn("taken from a right answer, value not checked by a script: rev", gr.answers_words(res)[0])
        # Search reads it like any other route.
        got = searched(gr.routes_for(self.set, "hash-1")["rev"], ["source:order_items:order_items",
                                                                   "dimension:order_items:status",
                                                                   "measure:order_items:order_count"])
        self.assertEqual((got["search_outcome"], got["route"]), ("first_search", 1))
        # Asked again it is a route already. It carries to the next model version while its query runs.
        self.assertEqual(self.add(("rev", other))["known"], 1)
        self.hash = "hash-2"
        gr.rerun(self.set, self.server)
        self.assertEqual([(r["origin"], r["state"], r.get("attested_by")) for r in gr.routes_for(self.set, "hash-2")["rev"]["routes"]],
                         [("golden_agent", "reproduces", None), ("answer", "runs", "judges")])
        # A query that does not run is no route at all.
        broken = "run: order_items -> { aggregate: nope }"
        self.answers[broken] = {"rows": None, "error": "'nope' is not defined", "path": None}
        res = self.add(("rev", broken))
        self.assertEqual((res["added"], res["attested"], len(res["not_proven"])), ({}, {}, 1))

    def test_a_script_that_later_finds_the_value_takes_the_judges_mark_off(self):
        other = "run: order_items -> { group_by: status; aggregate: order_count }"
        self.answers[other] = answer([{"status": "Complete", "order_count": 3}], grouped=["status"], measures=["order_count"])
        self.add(("rev", other))
        self.answers[other] = answer([{"status": "Complete", "order_count": 10.0}], grouped=["status"], measures=["order_count"])
        res = self.add(("rev", other))
        self.assertEqual(res["added"], {"rev": ["order_items"]})
        routes = gr.routes_for(self.set, "hash-1")["rev"]["routes"]
        self.assertEqual([(r["origin"], r["state"], r.get("attested_by")) for r in routes],
                         [("golden_agent", "reproduces", None), ("answer", "reproduces", None)])

    def test_an_answer_that_builds_its_own_join_has_no_one_source(self):
        q = "run: order_items extend { join_one: c is customers on customer_id = c.id } -> { aggregate: total_sales }"
        res = self.add(("rev", q))
        self.assertEqual(res["not_proven"], ["rev: it builds its own join, so no one source holds what it reads"])

    def test_a_right_answer_gives_a_route_to_a_question_whose_routes_say_the_model_lacks_a_definition(self):
        """The owner's ruling: a question is not "no field to search for" when the model's fields answer
        it. The `missing` entry stays on the line, as a finding about the model."""
        from boxes import score_rules
        gr.check(self.set, self.reply(count={"missing": [{"term": "customer", "why": "w"}]}), self.server)
        self.assertEqual(score_rules.no_route(gr.routes_for(self.set, "hash-1")["count"]), "definition")
        q = "run: order_items -> { aggregate: n is count(customers.customer_id) }"
        self.answers[q] = answer([{"n": 4}], measures=["customer_count"])
        res = self.add(("count", q))
        self.assertEqual((res["added"], res["attested"], res["no_route"]), ({}, {"count": ["order_items"]}, []))
        line = gr.routes_for(self.set, "hash-1")["count"]
        self.assertEqual(([m["term"] for m in line["missing"]], [r["origin"] for r in line["routes"]]),
                         (["customer"], ["answer"]))
        self.assertEqual(score_rules.no_route(line), "")
        # It stays through a check of the golden agent's reply, and on the next model version.
        gr.check(self.set, self.reply(count={"missing": [{"term": "customer", "why": "w"}]}), self.server)
        self.assertEqual([r["origin"] for r in gr.routes_for(self.set, "hash-1")["count"]["routes"]], ["answer"])
        self.hash = "hash-2"
        gr.rerun(self.set, self.server)
        self.assertEqual([r["origin"] for r in gr.routes_for(self.set, "hash-2")["count"]["routes"]], ["answer"])

    def test_a_question_the_data_has_nothing_for_gets_no_route(self):
        gr.check(self.set, self.reply(count={"missing": [{"term": "family", "why": "w", "lacks": "data"}]}), self.server)
        q = "run: order_items -> { aggregate: n is count(customers.customer_id) }"
        self.answers[q] = answer([{"n": 4}], measures=["customer_count"])
        res = self.add(("count", q))
        self.assertEqual((res["added"], res["attested"], res["no_route"]), ({}, {}, ["count"]))
        self.assertIn("the data has no such thing", gr.answers_words(res)[0])

    def test_a_question_with_no_routes_on_this_version_waits_for_the_golden_agent(self):
        self.assertEqual(self.add(("held", "run: order_items -> { aggregate: order_count }"))["no_line"], ["held"])

    def test_the_route_check_reads_the_golden_agent_s_routes_alone(self):
        from boxes import score_rules
        self.add(("rev", self.ANSWER))
        routes = gr.routes_for(self.set, "hash-1")["rev"]
        final = {"source": "order_items", "fields": ["status", "total_sales"]}
        # It reads the golden agent's field too, so it took the expected route.
        self.assertEqual(score_rules.route_check(final, routes)[0], "expected")
        other = {"source": "order_items", "fields": ["status", "order_count"]}
        self.assertEqual(score_rules.route_check(other, routes)[0], "other")

    def test_after_a_model_change_it_carries_over_only_while_its_query_still_gives_the_value(self):
        self.add(("rev", self.ANSWER))
        self.hash = "hash-2"
        res = gr.rerun(self.set, self.server)
        self.assertEqual(res["carried"], ["rev"])
        self.assertEqual([r["origin"] for r in gr.routes_for(self.set, "hash-2")["rev"]["routes"]],
                         ["golden_agent", "answer"])
        self.hash = "hash-3"
        self.answers[self.ANSWER] = answer([{"status": "Complete", "total_sales": 4.0}], grouped=["status"],
                                           measures=["total_sales"])
        gr.rerun(self.set, self.server)
        line = gr.routes_for(self.set, "hash-3")["rev"]
        # Dropped, and never stale: nobody wrote it as the way to answer the question.
        self.assertEqual([r["origin"] for r in line["routes"]], ["golden_agent"])
        self.assertEqual(score_rules_stale(line), [])

    def test_the_right_answers_of_a_run_are_read_from_its_events(self):
        run = self.root / "run-a"
        run.mkdir()
        ev = [{"kind": "attempt", "qid": "rev", "final_query": self.ANSWER},
              {"kind": "score", "qid": "rev", "verdict": "match"},
              {"kind": "attempt", "qid": "count", "final_query": "run: x -> { aggregate: n }"},
              {"kind": "score", "qid": "count", "verdict": "no_match"}]
        (run / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in ev))
        self.assertEqual(gr.right_answers(run), [{"qid": "rev", "query": self.ANSWER, "from": "run-a"}])

    def test_verify_runs_every_stored_route_again_and_writes_nothing(self):
        self.add(("rev", self.ANSWER))
        before = (self.set / "routes.jsonl").read_bytes()
        self.assertEqual(gr.verify(self.set, self.server)["changed"], [])
        self.answers[self.ANSWER] = answer([{"status": "Complete", "total_sales": 4.0}], grouped=["status"],
                                           measures=["total_sales"])
        res = gr.verify(self.set, self.server)
        self.assertEqual((res["routes"], res["changed"]),
                         (2, ["rev: route 2 on order_items (answer) was reproduces, is differs"]))
        self.assertEqual((self.set / "routes.jsonl").read_bytes(), before)


def score_rules_stale(line):
    from boxes import score_rules
    return score_rules.stale_routes(line)


class TheValueWhateverTheColumnsAreNamed(unittest.TestCase):
    held = staticmethod(gr.golden_rules.value_held)

    def test_one_row(self):
        self.assertTrue(self.held({"sites": 5819}, [{"has_cats": True, "site_count": 5819}, {"has_cats": False, "site_count": 9}]))
        self.assertFalse(self.held({"sites": 5819}, [{"has_cats": True, "site_count": 6899}]))
        # To the places the golden states.
        self.assertTrue(self.held({"share": 0.3502}, [{"share_of_all": 0.35022275}]))
        self.assertFalse(self.held({"share": 0.3502}, [{"share_of_all": 0.3512}]))
        self.assertFalse(self.held({"sites": 5819}, []))

    def test_several_rows_each_with_a_row_of_its_own(self):
        want = [{"season": "2020-21", "n": 10}, {"season": "2021-22", "n": 12}]
        # The answerer wrote the season its own way: the figures pin each row.
        self.assertTrue(self.held(want, [{"s": 2021, "c": 12}, {"s": 2020, "c": 10}, {"s": 2022, "c": 9}]))
        self.assertFalse(self.held(want, [{"s": 2021, "c": 12}, {"s": 2020, "c": 11}]))
        self.assertFalse(self.held([{"n": 10}, {"n": 10}], [{"c": 10}]))

    def test_a_row_with_no_figure_is_its_text(self):
        self.assertTrue(self.held({"top": "Dark-eyed Junco"}, [{"name": "Dark-eyed Junco", "n": 4}]))
        self.assertFalse(self.held({"top": "Dark-eyed Junco"}, [{"name": "Junco", "n": 4}]))
        self.assertTrue(self.held({"first": "2020-11-14", "last": "2024-04-30"},
                                  [{"a": "2020-11-14T00:00:00.000Z", "b": "2024-04-30T00:00:00.000Z"}]))

    def test_labels_with_no_figure_are_compared_as_a_set(self):
        """A golden whose rows are labels and no figure (the seasons a dataset covers). The answerer wrote
        each season by its first year. A label is held by a cell that is its leading part, when the query
        returns exactly as many rows: a script check, not a judgement."""
        want = [{"name": "2020-21"}, {"name": "2021-22"}, {"name": "2022-23"}, {"name": "2023-24"}]
        self.assertTrue(self.held(want, [{"season": 2020}, {"season": 2021}, {"season": 2022}, {"season": 2023}]))
        self.assertTrue(self.held(want, [{"season": 2021, "rows": 9}, {"season": 2020, "rows": 7},
                                         {"season": 2023, "rows": 1}, {"season": 2022, "rows": 3}]))
        # Another set, a row too many, or a cell that is only the start of a longer word: not held.
        self.assertFalse(self.held(want, [{"season": 2019}, {"season": 2020}, {"season": 2021}, {"season": 2022}]))
        self.assertFalse(self.held(want, [{"season": y} for y in (2019, 2020, 2021, 2022, 2023)]))
        self.assertFalse(self.held([{"name": "Northern Cardinal"}, {"name": "Blue Jay"}], [{"n": "North"}, {"n": "Blue"}]))
        self.assertTrue(self.held([{"name": "Blue Jay"}, {"name": "Mallard"}], [{"n": "Mallard"}, {"n": "Blue Jay"}]))

    def test_one_whole_number_is_held_by_that_many_rows(self):
        # The answer listed the provinces and counted them.
        self.assertTrue(self.held({"value": 3}, [{"p": "ON"}, {"p": "QC"}, {"p": "BC"}]))
        self.assertFalse(self.held({"value": 3}, [{"p": "ON"}, {"p": "QC"}]))
        self.assertFalse(self.held({"value": 1}, [{"p": "ON"}]))
        self.assertFalse(self.held({"value": 2.5}, [{"p": "ON"}, {"p": "QC"}]))


class Givens(Base):
    """A question's `givens` (the case field get_context already sends) go with every query run for it."""
    Q = "run: order_items -> { aggregate: revenue is total_sales }"
    COPY = Q.replace("order_items", "overview")
    OTHER = "run: order_items -> { aggregate: revenue is order_count }"
    G = {"STORES": ["north"]}

    def setUp(self):
        super().setUp()
        cases = [{**c, "givens": self.G} if c["qid"] in ("rev", "count") else c for c in CASES]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        self.sent: list[tuple] = []

        def gated(*a, givens=None):
            """A gated server: refused without the given, as Publisher says it (it names the source alone)."""
            self.sent.append((a[-1], givens))
            if givens != self.G:
                return {"rows": [], "path": None, "httpStatus": 403,
                        "error": 'HTTP 403: {"code":403,"message":"Access denied for source \\"order_items\\".",'
                                 '"reason":"ACCESS_DENIED"}'}
            return answer([{"revenue": 3.0 if "order_count" in a[-1] else 10.0}],
                          source="overview" if "overview" in a[-1] else "order_items", measures=["total_sales"])
        doc = {"sources": [{"name": "order_items", "authorize": ["'north' in $STORES"]}]}
        for patch in (mock.patch.object(gr, "SEND", side_effect=gated),
                      mock.patch.object(gr, "ENTITIES", lambda *a: {**ENTITIES, "overview": {"measure:total_sales"}}),
                      mock.patch.object(gr, "SOURCES", lambda repo: {
                          "order_items": {"parent": None, "file": "m.malloy"},
                          "overview": {"parent": "order_items", "file": "o.malloy"}}),
                      mock.patch.object(gr.publisher_rest, "model_doc", lambda *a, **k: doc)):
            patch.start()
            self.addCleanup(patch.stop)

    def test_every_query_run_for_a_question_carries_its_givens(self):
        reply = {"questions": [
            {"qid": "rev", "routes": [{"query": self.Q}], "settled": [
                {"term": "revenue", "field": "measure:order_items:total_sales",
                 "alsoFits": [{"field": "measure:order_items:order_count", "query": self.OTHER}]}]},
            {"qid": "count", "routes": [], "missing": [{"term": "customer", "why": "no field"}],
             "derivation": [{"query": self.Q + " // by hand"}]}]}
        res = gr.check(self.set, reply, self.server)
        self.assertEqual([q["state"] for q in res["questions"]], ["reproduces", "nothing_to_find"])
        gr.verify(self.set, self.server)
        gr.add_answer_routes(self.set, self.server, [{"qid": "rev", "query": self.OTHER, "from": "r1"}])
        self.hash = "hash-2"
        gr.rerun(self.set, self.server)
        self.assertEqual({q for q, _ in self.sent}, {self.Q, self.COPY, self.OTHER, self.Q + " // by hand"})
        self.assertEqual([x for x in self.sent if x[1] != self.G], [])

    def test_a_route_refused_for_a_missing_given_names_it_and_is_no_disagreement(self):
        cases = ledger.read_jsonl(self.set / "cases.jsonl")
        (self.set / "cases.jsonl").write_text("".join(
            json.dumps({k: v for k, v in c.items() if k != "givens"}) + "\n" for c in cases))
        res = gr.check(self.set, self.reply(rev=[self.Q]), self.server)
        [said] = res["flagged"]
        self.assertIn("rev: its routes could not be checked, which says nothing of them or of the golden: access to the "
                      "source order_items was refused, so this says nothing of the value: the question sends no value "
                      "for the given STORES.", said)
        self.assertEqual(gr.cases_by_qid(self.set)["rev"]["golden"]["status"], "verified")

    def test_a_changed_given_makes_a_stored_route_stale(self):
        """The value is right for one caller: its hash covers which."""
        c = gr.cases_by_qid(self.set)["rev"]
        self.assertNotEqual(gr.golden_sha(self.set, c), gr.golden_sha(self.set, {**c, "givens": {"STORES": ["south"]}}))


if __name__ == "__main__":
    unittest.main()
