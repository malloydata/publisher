"""Diagnose for the search check: what a Finding says, from the record alone."""
import json
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import diagnose_search, fixtures, measure_search, pin, score_search

SPEND = fixtures.SPEND  # measure:customers:total_spend
OTHER_SPEND = "measure:order_items:total_spend"


class Findings(unittest.TestCase):
    def test_one_cause_per_need(self):
        """Live: one question listed for the same field as AMBIGUOUS (only under a
        sibling source) and as LOW-RANK (first hit not needed)."""
        need = "measure:order_items:customer_count"
        v = {"need_rows": [{"need": need, "found": False, "delivery": "missing"}], "missed_needs": [need],
             "targets": [{"index": 1, "best_pick_ok": False, "found": [], "missing": [need]}]}
        item = {"qid": "q", "request": {"search_targets": [{"target_type": "measure", "search_text": "customers"}]},
                "event": {"rankedSummary": {"entityIds": ["measure:customers:customer_count"]}}}
        self.assertEqual([c for c, _, _ in diagnose_search.causes(v, item)], ["only under a sibling source"])

    def test_a_miss_names_the_field_the_search_and_what_came_back_instead(self):
        with tempfile.TemporaryDirectory() as t:
            _, m, _, sc = fixtures.chain(pathlib.Path(t))
        # Its one search also put a field not needed first; "not returned" already says so, once.
        [f] = diagnose_search.diagnose(sc, m)
        self.assertEqual((f.need, f.cause, f.code, f.owner), (SPEND, "not returned", "NOT-RETURNED", "model"))
        self.assertEqual(f.items, [{"qid": "missed", "status": "miss", "siblings": [], "searches": [
            {"target_type": "measure", "search_text": "spend", "first_hits": [fixtures.SALES]}]}])
        # No search in the measurement returned it, so whether it is published is not known.
        self.assertEqual(f.model["published"],
                         "unknown: no search in this measurement returned it, so the record cannot say")
        self.assertEqual(f.model["description"], diagnose_search.UNKNOWN_DESCRIPTION)

    def test_the_fields_pin_stored_say_whether_the_field_is_described_and_indexed(self):
        with tempfile.TemporaryDirectory() as t:
            _, m, _, sc = fixtures.chain(pathlib.Path(t))
        row = {"model_path": "m.malloy", "source": "customers", "name": "total_spend", "kind": "measure"}
        [f] = diagnose_search.diagnose(sc, m, fields=[{**row, "described": False, "indexed": False}])
        self.assertEqual((f.model["description"], f.model["value_index"]),
                         ("no #(doc) of its own (an alias's or the database's description is not in the record)",
                          "no: a measure has no values to index"))
        [f] = diagnose_search.diagnose(sc, m, fields=[{**row, "described": True, "indexed": False}])
        self.assertEqual(f.model["description"], "yes, its own #(doc)")
        [f] = diagnose_search.diagnose(sc, m, fields=[{**row, "name": "other", "described": True, "indexed": False}])
        self.assertEqual(f.model["description"], "not in the served model Pin read")
        self.assertEqual(diagnose_search.indexed(["dimension:c:state"], [
            {"source": "c", "name": "state", "kind": "dimension", "described": True, "indexed": True}]),
            "yes, #(index)")

    def test_items_sharing_a_field_and_a_cause_are_one_finding(self):
        """Two items get the field only under a sibling source, below a field not
        needed: one Finding, with one cause for the field (only under a sibling source)."""
        cases = [{"qid": q, "question": "Who spent most?", "split": "dev",
                  "searchTargets": [{"target_type": "measure", "search_text": "spend",
                                     "expectedEntities": {"required": [SPEND]}}]} for q in ("a", "b")]
        with tempfile.TemporaryDirectory() as t:
            d = pathlib.Path(t)
            (d / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
            (d / "set.json").write_text("{}")
            w = pin.workload(d)
            m = measure_search.measure(w.items, fixtures.SUBJECT, w.id,
                                       lambda args: fixtures.response(fixtures.SALES, OTHER_SPEND, text="spend"))
            sc = score_search.score(m, score_search.goldens(d, w.id), w,
                                    routes=fixtures.routes(w, {"a": [SPEND], "b": [SPEND]}))
        # SC2: the same name on another source is a miss, not a shaky find.
        self.assertEqual([v["status"] for v in sc.items], ["miss", "miss"])
        found = diagnose_search.diagnose(sc, m)
        self.assertEqual([(f.cause, f.need, f.code, f.failure_group, [i["qid"] for i in f.items]) for f in found], [
            ("only under a sibling source", SPEND, "SCOPE", "X15", ["a", "b"])])
        self.assertEqual(found[0].items[0]["siblings"], [OTHER_SPEND])
        self.assertEqual(found[0].items[0]["searches"][0]["first_hits"], [fixtures.SALES, OTHER_SPEND])
        # A joined path names the field on the source it joins.
        self.assertTrue(diagnose_search.sibling_field("dimension:order_items:customers.customer_id",
                                                   "dimension:customers:customer_id"))


class NeverAskedOwner(unittest.TestCase):
    """A need nobody searched for: who fixes it follows where the searches came from."""

    def never_asked(self, searches_from):
        cases = [{"qid": "a", "question": "Who spent most?", "split": "dev",
                  "expectedEntities": {"required": [SPEND]},
                  "searchTargets": [{"target_type": "dimension", "search_text": "customer name"}]}]
        with tempfile.TemporaryDirectory() as t:
            d = pathlib.Path(t)
            (d / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
            (d / "set.json").write_text("{}")
            w = pin.workload(d)
            items = [{**it, "searchesFrom": searches_from} if searches_from else it for it in w.items]
            m = measure_search.measure(items, fixtures.SUBJECT, w.id,
                                       lambda args: fixtures.response(fixtures.SALES, text="x"))
            sc = score_search.score(m, score_search.goldens(d, w.id), w, routes=fixtures.routes(w, {"a": [SPEND]}))
        return [(f.cause, f.code, f.owner) for f in diagnose_search.diagnose(sc, m)]

    def test_searches_an_answerer_sent_make_it_the_agents_skills(self):
        self.assertEqual(self.never_asked("run"), [("never asked", "NEVER-ASKED", "agent-skill")])

    def test_searches_authored_in_the_set_make_it_the_sets(self):
        self.assertEqual(self.never_asked("set"), [("never asked", "NEVER-ASKED", "dataset")])
        self.assertEqual(self.never_asked(None), [("never asked", "NEVER-ASKED", "dataset")])


class Copies(unittest.TestCase):
    """A field that came back only on a published source built on the route's source: found on a copy,
    for the question; one Finding about the package."""
    SALES, DATE = "measure:order_items:total_sales", "dimension:order_items:created_at"

    def check(self, returned, copies):
        """Three questions that each need total_sales and created_at on order_items; search returned
        `returned[qid]` for each. The route's copies are `copies` (source -> state)."""
        from boxes import values
        cases = [{"qid": q, "question": q, "split": "dev",
                  "searchTargets": [{"target_type": "measure", "search_text": "sales"}]} for q in returned]
        with tempfile.TemporaryDirectory() as t:
            d = pathlib.Path(t)
            (d / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
            (d / "set.json").write_text('{"name": "tiny"}')
            w = pin.workload(d)
            # The request carries the question, which here is the qid.
            m = measure_search.measure(w.items, fixtures.SUBJECT, w.id, lambda args: fixtures.response(
                *returned[args["user_prompt"]], text="sales"))
            items = [{"qid": q, "golden_sha": "", "state": "reproduces", "missing": [], "routes": [{
                "query": "run: order_items -> { aggregate: total_sales }", "reading": 0, "source": "order_items",
                "view": "", "joins": [], "fields": ["total_sales", "created_at"], "needs": [self.SALES, self.DATE],
                "state": "reproduces", "note": "",
                "copies": [{"source": s, "state": state} for s, state in copies.items()]}]} for q in returned]
            routes = values.Routes(workload_id=w.id, subject_id=fixtures.SUBJECT.id,
                                   content_hash=fixtures.SUBJECT.content_hash, items=items)
            sc = score_search.score(m, score_search.goldens(d, w.id), w, routes=routes)
        return m, sc

    def test_found_on_a_copy_is_no_question_s_miss_and_one_finding_about_the_package(self):
        on_overview = ["measure:overview:total_sales", self.DATE]
        m, sc = self.check({"a": on_overview}, {"overview": "reproduces", "scoped_orders": "reproduces"})
        [v] = sc.items
        self.assertEqual((v["status"], v["recall"], v["missed_needs"]), ("copy", 1.0, []))
        self.assertEqual(v["why"], "every need of one route returned, 1 only on a copy that gives the golden's "
                                   "value: measure:order_items:total_sales as measure:overview:total_sales")
        self.assertEqual([(n["need"], n["found"], n["delivery"]) for n in v["need_rows"]],
                         [(self.SALES, True, "copy"), (self.DATE, True, "exact")])
        self.assertEqual((sc.totals["copy"], sc.totals["miss"]), (1, 0))
        [f] = diagnose_search.diagnose(sc, m)
        self.assertEqual((f.cause, f.code, f.owner, f.failure_group, f.need),
                         ("copies of a published source", "REACHABLE-WRONG-ROUTE", "model", "X9", "order_items"))
        # Every published source built on it is named, whether or not search returned its copy this time.
        self.assertEqual(f.model["said"], "these published sources are built on order_items and return copies of "
                                          "its fields in search: overview, scoped_orders; 1 question's fields "
                                          "came back only as copies")
        self.assertEqual((f.model["returned_in_search"], f.model["give_another_answer"]), ("overview", "none"))
        self.assertEqual([(i["qid"], i["status"], i["on_copy"]) for i in f.items],
                         [("a", "copy", {self.SALES: "measure:overview:total_sales"})])

    def test_a_copy_that_gives_another_answer_is_a_miss_and_a_hazard(self):
        m, sc = self.check({"a": ["measure:scoped_orders:total_sales", self.DATE]}, {"scoped_orders": "differs"})
        [v] = sc.items
        self.assertEqual(v["status"], "miss")
        self.assertIn("returned on a copy that does not give the golden's value: measure:order_items:total_sales as "
                      "measure:scoped_orders:total_sales (differs)", v["why"])
        package, hazard = diagnose_search.diagnose(sc, m)
        self.assertEqual((package.cause, package.model["give_another_answer"]),
                         ("copies of a published source", "scoped_orders"))
        self.assertEqual((hazard.cause, hazard.code, hazard.owner, hazard.failure_group, hazard.need),
                         ("only on a copy that gives another answer", "SCOPE", "model", "X15", self.SALES))
        self.assertEqual(hazard.items[0]["siblings"], ["measure:scoped_orders:total_sales"])

    def test_the_package_s_finding_is_one_for_every_question_and_comes_first(self):
        on_overview = ["measure:overview:total_sales", self.DATE]
        m, sc = self.check({"a": on_overview, "b": on_overview, "c": [self.SALES]}, {"overview": "reproduces"})
        found = diagnose_search.diagnose(sc, m)
        self.assertEqual([(f.cause, [i["qid"] for i in f.items]) for f in found],
                         [("copies of a published source", ["a", "b"]), ("never asked", ["c"])])
        self.assertIn("2 questions' fields came back only as copies", found[0].model["said"])


class WhatMovesACopy(unittest.TestCase):
    def test_the_package_s_finding_is_aimed_at_first_and_moved_by_one_curate_edit(self):
        from boxes import diagnose_rules as dr
        package, hazard = dr.SEARCH_PACKAGE_CAUSE, dr.SEARCH_HAZARD_CAUSE
        self.assertTrue(dr.search_testable(package) and dr.search_testable(hazard))
        self.assertEqual(dr.search_fixable(package, [{"qid": "a", "searches": []}]), "")
        self.assertLess(dr.search_edit_order(package), dr.search_edit_order("not returned", True, True))
        self.assertFalse(dr.description_moves(package))
        words = dr.search_edit_words(package)
        self.assertIn("one curate edit moves every question on this line", words)
        self.assertIn("`index.malloy`", words)
        self.assertIn("--edit-kind curate", words)
        self.assertIn("a hazard to the model's owner", dr.search_edit_words(hazard))
        self.assertEqual(diagnose_search.CAUSES[package], ("REACHABLE-WRONG-ROUTE", "model"))
        self.assertEqual(dr.group_of("REACHABLE-WRONG-ROUTE"), "X9")
        self.assertEqual(dr.FAILURE_GROUPS["X9"]["kinds"], ["K4"])   # a curate edit


if __name__ == "__main__":
    unittest.main()
