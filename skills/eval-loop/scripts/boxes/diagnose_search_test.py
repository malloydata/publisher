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
        v = {"need_rows": [{"need": need, "found": True, "delivery": "alias"}], "missed_needs": [],
             "targets": [{"index": 1, "best_pick_ok": False, "found": [need], "missing": []}]}
        item = {"qid": "q", "request": {"search_targets": [{"target_type": "measure", "search_text": "customers"}]},
                "event": None}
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
            sc = score_search.score(m, score_search.goldens(d, w.id), w)
        self.assertEqual([v["status"] for v in sc.items], ["shaky", "shaky"])
        found = diagnose_search.diagnose(sc, m)
        self.assertEqual([(f.cause, f.need, f.code, [i["qid"] for i in f.items]) for f in found], [
            ("only under a sibling source", SPEND, "AMBIGUOUS", ["a", "b"])])
        self.assertEqual(found[0].items[0]["siblings"], [OTHER_SPEND])
        self.assertEqual(found[0].items[0]["searches"][0]["first_hits"], [fixtures.SALES, OTHER_SPEND])
        # A joined path names the field on the source it joins.
        self.assertTrue(diagnose_search.same_field("dimension:order_items:customers.customer_id",
                                                   "dimension:customers:customer_id"))


if __name__ == "__main__":
    unittest.main()
