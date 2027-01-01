"""search_check.py on made-up replies whose scores are worked out by hand."""
import json
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import loop_core  # noqa: E402
import loop_golden  # noqa: E402
import search_check as sc  # noqa: E402

SALES, STATE, OWN_STATE = "measure:orders:sales", "dimension:orders:buyer.state", "dimension:customers:state"


def target(kind, text, **labels):
    return {"target_type": kind, "search_text": text, **({"expectedEntities": labels} if labels else {})}


def card(source, *fields, joins=()):
    """A source card. A field is (kind, name, the search text it came back for)."""
    return {"source_info": {"resource_id": {"source": source}, "joins": [{"name": j} for j in joins]},
            "entities": [{"entity_type": k, "name": n, "matched_targets": [{"search_text": t}]} for k, n, t in fields]}


def reply(*cards, **more):
    return {"retrieval": "semantic", "sources": list(cards), "warnings": [], **more}


CASE = {"qid": "by-state", "question": "Sales by state?", "searchTargets": [target("measure", "sales", required=[SALES]),
                                                                          target("dimension", "state", requiredAnyOf=[[STATE, OWN_STATE]], acceptable=["dimension:orders:region"])]}


class Score(unittest.TestCase):
    def of(self, payload, case=CASE):
        got = sc.score(case, payload)
        return {k: tuple(got[k]) for k in sc.METRICS}, got

    def test_every_field_on_the_first_card(self):
        got, _ = self.of(reply(card("orders", ("measure", "sales", "sales"), ("dimension", "buyer.state", "state"), ("dimension", "region", "state"),
                                    ("dimension", "day", "state"))))
        self.assertEqual(got, {"field_recall": (2, 2), "first_complete": (1, 1), "source_top3": (1, 1), "precision": (3, 4)})

    def test_a_field_on_a_later_card_is_found_and_the_first_is_not_complete(self):
        got, _ = self.of(reply(card("customers", ("dimension", "state", "state")), card("orders", ("measure", "sales", "sales"))))
        self.assertEqual(got, {"field_recall": (2, 2), "first_complete": (0, 1), "source_top3": (1, 1), "precision": (2, 2)})
        far = [card(f"s{n}") for n in range(3)]
        self.assertEqual(self.of(reply(*far, card("orders", ("measure", "sales", "sales"))))[0]["source_top3"], (0, 1))

    def test_a_field_counts_only_for_the_target_it_belongs_to(self):
        """And anywhere, when only the case names it. The first reply has the field, for another target's text."""
        other = reply(card("orders", ("measure", "sales", "state")))
        self.assertEqual(self.of(other)[0]["field_recall"], (0, 2))
        loose = {"qid": "q", "searchTargets": [target("measure", "sales"), target("dimension", "state")], "expectedEntities": {"required": [SALES]}}
        self.assertEqual(self.of(other, loose)[0]["field_recall"], (1, 1))

    def test_a_field_reached_through_a_join_needs_its_alternative_written_down(self):
        """The loop works the alternative out from the model. A case names it: the same reply, with and without."""
        seen = card("orders", ("measure", "sales", "sales"), joins=["buyer"]), card("customers", ("dimension", "state", "state"))
        model = loop_golden.Fields([{"fields": [{"source": "orders", "name": "buyer", "kind": "join", "join": {"sourceName": "customers"}},
                                                {"source": "customers", "name": "state", "kind": "dimension"}]}])
        self.assertEqual(loop_core.lacking(["orders.buyer.state"], [loop_core.read_search(reply(*seen), "semantic")], model), [])
        exact = {**CASE, "searchTargets": [CASE["searchTargets"][0], target("dimension", "state", required=[STATE])]}
        self.assertEqual(self.of(reply(*seen), exact)[0]["field_recall"], (1, 2))
        self.assertEqual(self.of(reply(*seen))[0]["field_recall"], (2, 2))

    def test_a_view_counts_for_the_first_card_and_not_for_field_recall(self):
        case = {"qid": "q", "searchTargets": [target("view", "trend", required=["view:orders:by_day"])]}
        self.assertEqual(self.of(reply(card("orders", ("view", "by_day", "trend"))), case)[0],
                         {"field_recall": (0, 0), "first_complete": (1, 1), "source_top3": (1, 1), "precision": (1, 1)})

    def test_a_failed_search_finds_nothing_and_keeps_what_it_had_to_find(self):
        for payload in (None, reply(retrieval="error"), {"message": "no"}):
            got, row = self.of(payload)
            self.assertTrue(row["failed"])
            self.assertEqual(got, {"field_recall": (0, 2), "first_complete": (0, 1), "source_top3": (0, 1), "precision": (0, 0)})

    def test_an_answer_that_says_a_part_was_not_done_is_degraded_and_still_scored(self):
        full = card("orders", ("measure", "sales", "sales"), ("dimension", "buyer.state", "state"))
        for more in ({"warnings": ["The final ranking step was unavailable, so these are the top matches."]}, {"warnings": ["The search for one target did not finish."]},
                     {"retrieval": "lexical", "retrieval_reason": "provider-error"}):
            got, row = self.of(reply(full, **more))
            self.assertEqual((row["failed"], row["degraded"], got["field_recall"]), (False, True, (2, 2)), more)
        for more in ({"warnings": ['No field matched "failed orders". Try other words.']}, {"warnings": ["No ranking model checked these results."]},
                     {"retrieval": "lexical", "retrieval_reason": "no-credential"}):
            self.assertFalse(self.of(reply(full, **more))[1]["degraded"], more)


class Runs(unittest.TestCase):
    NOTHING = {"qid": "nothing", "searchTargets": [target("measure", "shipping", absent=True)]}

    def run_of(self, *payloads, cases=None):
        cases = cases or [{**CASE, "qid": f"q{n}"} for n in range(len(payloads))]
        left = dict(zip((c["qid"] for c in cases), payloads))
        with mock.patch.object(sc.publisher_client, "mcp_call", lambda url, tool, sent: left[sent["user_prompt"]]):
            return sc.run([{**c, "question": c["qid"]} for c in cases], {"environment": "e", "package": "p"}, "http://x/mcp", 1)

    ALL, HALF = (reply(card("orders", ("measure", "sales", "sales"), *more)) for more in ([("dimension", "buyer.state", "state")], []))

    def test_two_runs_are_compared_search_by_search(self):
        said = sc.compare(self.run_of(self.ALL, self.HALF, self.HALF), self.run_of(self.HALF, self.ALL, self.HALF))
        for part in ("1 gained, 1 lost, 1 same", f"lost: q0, no longer found: {OWN_STATE} or {STATE}", f"gained: q1, now found: {OWN_STATE} or {STATE}",
                     "field_recall   0.667 (4 of 6) then 0.667 (4 of 6)"):
            self.assertIn(part, said)
        with self.assertRaisesRegex(loop_core.Stop, "did not send the same searches.*: q1"):
            sc.compare(self.run_of(self.ALL), self.run_of(self.ALL, self.ALL))

    def test_there_is_no_score_when_more_than_one_in_twenty_failed(self):
        few, many = self.run_of(*[self.ALL] * 19, {}), self.run_of(*[self.ALL] * 18, {}, {})
        self.assertIn("20 searches, 1 failed", sc.told(few))
        self.assertIn("field_recall   0.950 (38 of 40)", sc.told(few))
        self.assertIn("No score", sc.told(many))
        self.assertNotIn("field_recall", sc.told(many))
        with self.assertRaisesRegex(loop_core.Stop, "nothing to compare"):
            sc.compare(few, many)

    def test_a_case_that_should_bring_back_nothing_is_counted_apart(self):
        said = sc.told(self.run_of(self.ALL, self.HALF, cases=[CASE, self.NOTHING]))
        self.assertIn("field_recall   1.000 (2 of 2)", said)
        self.assertIn("1 searches ask for something the model does not hold. 1 brought back fields: nothing", said)

    def test_a_case_that_names_no_field_is_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            file = pathlib.Path(tmp) / "cases.jsonl"
            for case, why in (({"qid": "q", "searchTargets": [target("measure", "sales")]}, "names no field"),
                              ({"qid": "q", "searchTargets": [target("measure", "sales", required=["orders.sales"])]}, "kind:source:field, got orders.sales")):
                file.write_text(json.dumps(case))
                with self.assertRaisesRegex(loop_core.Stop, why):
                    sc.read_cases(file)
            file.write_text(json.dumps(CASE) + "\n" + json.dumps(self.NOTHING))
            self.assertEqual(len(sc.read_cases(file)), 2)


if __name__ == "__main__":
    unittest.main()
