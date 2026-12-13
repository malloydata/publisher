"""golden_routes.py: the golden agent's routes, checked on the served model and
kept per model version (GO6), re-run after a model change (GO7), and a
disagreement settled with a reason (GO2). The server is faked; what it
returns is the path report a real Publisher sends (`path.query`)."""
import json
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))

import golden_routes as gr  # noqa: E402
import ledger  # noqa: E402
from boxes import pin, store, values  # noqa: E402

CASES = [
    {"qid": "count", "question": "How many customers?", "split": "dev",
     "golden": {"authority": "business_definition", "kind": "scalar", "value": {"n": 943}, "status": "verified",
                "definitions": [{"term": "customer", "source": "attested", "convention": "customer"}]}},
    {"qid": "rev", "question": "Revenue?", "split": "dev",
     "golden": {"authority": "model_definition", "kind": "scalar", "value": {"revenue": 10.0}, "status": "verified"}},
    {"qid": "held", "question": "Orders?", "split": "holdout",
     "golden": {"authority": "data", "kind": "scalar", "value": {"orders": 5}, "status": "verified"}},
]
ENTITIES = {"order_items": {"dimension:status", "dimension:customers.customer_id", "measure:total_sales",
                            "measure:order_count"}}


def answer(rows, source="order_items", grouped=(), filtered=(), measures=()):
    return {"rows": rows, "error": None, "path": {"query": {
        "sourceName": source, "groupedBy": list(grouped), "filteredBy": list(filtered), "measures": list(measures)}}}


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

    def test_a_route_that_differs_puts_the_golden_up_for_review_with_both_values(self):
        q = "run: order_items -> { aggregate: revenue is total_sales }"
        self.answers[q] = answer([{"revenue": 12.0}], measures=["total_sales"])
        res = gr.check(self.set, self.reply(rev=[q]), self.server)
        self.assertIn("needs review", res["flagged"][-1])
        g = {c["qid"]: c for c in ledger.read_cases(self.set)}["rev"]["golden"]
        self.assertEqual((g["status"], g["needsReviewBecause"]), ("needs_review", "disagreed"))
        self.assertEqual((g["disagreement"]["rawValue"], g["disagreement"]["modelValue"]),
                         ({"revenue": 10.0}, [{"revenue": 12.0}]))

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


class Rerun(Base):
    def setUp(self):
        super().setUp()
        self.q_count = "run: order_items -> { where: status = 'Complete'; aggregate: n is count(customers.customer_id) }"
        self.q_rev = "run: order_items -> { aggregate: revenue is total_sales }"
        self.answers[self.q_count] = answer([{"n": 943}], filtered=["status"], measures=["customers.customer_id"])
        self.answers[self.q_rev] = answer([{"revenue": 10.0}], measures=["total_sales"])
        gr.check(self.set, self.reply(count=[self.q_count], rev=[self.q_rev]), self.server)
        self.hash = "hash-2"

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

    def test_an_aimed_question_with_no_route_that_carries_is_asked_again(self):
        res = gr.rerun(self.set, self.server, aims=["held"])
        self.assertEqual(res["ask"], ["held"])


class AfterAnEditInTheLoop(Rerun):
    """R measure --search on a candidate runs the stored routes on the edit
    and keeps the edit's Routes value (record.golden_routes_after_edit)."""

    def run_after(self, base_fields, fields, aims):
        import argparse
        import contextlib
        import io
        import record
        st = store.Store(self.root / "record", "p")
        mk = lambda h: values.Subject(content_hash=h, environment="e", package="p", model_path="m.malloy",  # noqa: E731
                                      mcp_url="", publisher="http://model", search_mode="lexical")
        base, edit = mk("hash-1"), mk("hash-2")
        st.write_subject(base)
        st.write_subject_fields(base.id, base_fields)
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            res = record.golden_routes_after_edit(argparse.Namespace(set_dir=self.set), st, base, edit, fields, aims)
        return res, st, edit, err.getvalue()

    F = {"model_path": "m.malloy", "source": "order_items", "name": "total_sales", "kind": "measure",
         "described": True, "indexed": False}

    def test_an_edit_that_changes_no_field_asks_nobody_and_keeps_the_routes(self):
        res, st, edit, err = self.run_after([self.F], [self.F], ["held"])
        self.assertEqual((sorted(res["carried"]), res["ask"]), (["count", "rev"], []))
        rid = st.rows("route", subject_id=edit.id)[0]["routes_id"]
        self.assertEqual([i["qid"] for i in st.routes(rid).items], ["count", "rev"])
        self.assertIn("golden routes on the edit: 2 carried over", err)

    def test_an_edit_that_changes_fields_asks_for_the_questions_it_aims_at(self):
        res, _, _, err = self.run_after([self.F], [{**self.F, "name": "revenue"}], ["held"])
        self.assertEqual(res["ask"], ["held"])
        self.assertIn("the edit changed the model's fields; ask the golden agent again for held", err)


class Resolve(Base):
    def setUp(self):
        super().setUp()
        q = "run: order_items -> { aggregate: revenue is total_sales }"
        self.answers[q] = answer([{"revenue": 12.0}], measures=["total_sales"])
        gr.check(self.set, self.reply(rev=[q]), self.server)

    def test_a_person_settles_it_with_a_reason(self):
        g = gr.resolve(self.set, "rev", "model", "Ana", "the raw derivation summed only shipped lines")
        self.assertEqual((g["status"], g["value"]), ("verified", [{"revenue": 12.0}]))
        self.assertEqual(g["disagreement"]["resolved"]["why"], "the raw derivation summed only shipped lines")

    def test_the_review_agent_settles_nothing_the_set_did_not_turn_it_on_for(self):
        with self.assertRaises(SystemExit) as e:
            gr.resolve(self.set, "rev", "raw", "review_agent", "the model sums a column the data lacks")
        self.assertIn("does not turn the review agent on", str(e.exception))
        with open(self.set / "eval.toml", "a") as f:
            f.write('\n[signoff]\nby = "review_agent"\nturned_on_by = "Ana"\n')
        g = gr.resolve(self.set, "rev", "raw", "review_agent", "the model sums a column the data lacks")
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


if __name__ == "__main__":
    unittest.main()
