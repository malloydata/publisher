"""A field on a joined source's own card counts as found (score_rules, "A FIELD ON A JOINED SOURCE'S OWN
CARD"), from the response to the stored rows: the stored call keeps each card's join names, Pin's stored
fields say which source a join reads, Score reads both, and the rows say which card held each field. The
rule's boundary cases are in search_outcome_test.py."""
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import compare, fixtures, measure_search, pin, score_rules, score_search, values
from boxes.store import Store

NAME = "dimension:observations:species.common_name"
COUNT = "measure:observations:birds_counted"
CASES = [{"qid": "names", "question": "Which species were counted most?", "split": "dev",
          "searchTargets": [{"target_type": "dimension", "search_text": "species name"},
                            {"target_type": "measure", "search_text": "birds counted"}]}]
# The served model's fields as Pin stores them: a field reached through a join says which source the join reads.
FIELDS = [{"model_path": "m.malloy", "source": "observations", "name": "birds_counted", "kind": "measure",
           "described": True, "indexed": False, "joined_source": ""},
          {"model_path": "m.malloy", "source": "observations", "name": "species.common_name", "kind": "dimension",
           "described": True, "indexed": False, "joined_source": "species"},
          {"model_path": "m.malloy", "source": "species", "name": "common_name", "kind": "dimension",
           "described": True, "indexed": False, "joined_source": ""}]


def response(listed=("species", "sites")) -> dict:
    """What get_context sent: the `observations` card with its measure and its join list, and the `species`
    source's own card with the name."""
    def card(source, joins, *ids):
        return {"source_info": {"resource_id": {"source": source, "package": "p", "model_path": "m.malloy"},
                                "joins": [{"name": j, "relationship": "one"} for j in joins]},
                "entities": [{"entity_id": x, "matched_targets": [{"search_text": "x"}]} for x in ids]}
    return {"retrieval": "lexical", "sources": [card("observations", listed, COUNT),
                                                card("species", (), "dimension:species:common_name")]}


def routes(w: values.Workload) -> values.Routes:
    return fixtures.routes(w, {"names": [NAME, COUNT]})


class FromTheResponseToTheStoredRows(unittest.TestCase):
    def setUp(self):
        self.t = tempfile.TemporaryDirectory()
        self.addCleanup(self.t.cleanup)
        root = pathlib.Path(self.t.name)
        (root / "set").mkdir()
        import json
        (root / "set" / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in CASES))
        (root / "set" / "set.json").write_text(json.dumps({"name": "joined"}))
        self.set = root / "set"
        self.w = pin.workload(self.set)
        self.k = score_search.goldens(self.set, self.w.id)
        self.st = Store(root / "record", "p")

    def measured(self, listed=("species", "sites")) -> values.Measurement:
        return measure_search.measure(self.w.items, fixtures.SUBJECT, self.w.id, lambda args: response(listed))

    def test_the_stored_call_keeps_each_card_s_join_names(self):
        event = measure_search.events_of(self.measured().items[0])[0]
        self.assertEqual(event["rankedSummary"]["cards"],
                         [["observations", "p", "m.malloy", ["species", "sites"]], ["species", "p", "m.malloy", []]])
        self.assertEqual(score_search.calls_of([event])[0]["joins"], {"observations": ["species", "sites"], "species": []})

    def test_score_counts_it_as_found_and_the_rows_say_which_card_held_each_field(self):
        m = self.measured()
        sc = score_search.score(m, self.k, self.w, routes=routes(self.w), joins=score_rules.joins_of(FIELDS))
        v = sc.items[0]
        self.assertEqual((v["status"], v["source"], v["rank"], v["tries"][0]["by_join"]),
                         ("first_search", "observations", 1, [NAME]))
        self.assertIn("species.common_name on the card of a source it joins", v["why"])
        self.assertEqual({r["need"]: (r["found"], r["delivery"], r["found_on"]) for r in v["need_rows"]},
                         {NAME: (True, "first_search", "joined_source"), COUNT: (True, "first_search", "route_source")})
        self.assertEqual(sc.totals["tries"][0]["every"]["by_join"], 1)
        self.assertIn("For 1 of the 1, a field was on the card of a source the route joins", score_search.line(sc))
        self.assertEqual(sc.totals["settings"], {"joins": "known"})
        self.st.write_scorecard(sc)
        self.assertEqual(self.st.scorecard(sc.id), sc)
        self.assertEqual({r["need"]: r["found_on"] for r in self.st.rows("search_need", scorecard_id=sc.id)},
                         {NAME: "joined_source", COUNT: "route_source"})
        self.assertEqual([r["by_join"] for r in self.st.rows("search_try", scorecard_id=sc.id)], [NAME])

    def test_with_no_stored_fields_nothing_is_found_that_way_and_the_scorecard_says_so(self):
        sc = score_search.score(self.measured(), self.k, self.w, routes=routes(self.w))
        v = sc.items[0]
        self.assertEqual((v["status"], v["missed_needs"], v["tries"][0]["by_join"]), ("never", [NAME], []))
        self.assertEqual(sc.totals["settings"], {"joins": "not_known"})
        self.assertEqual({r["need"]: r["found_on"] for r in v["need_rows"]}, {NAME: "", COUNT: "route_source"})

    def test_the_join_must_be_on_the_route_s_source_s_card(self):
        sc = score_search.score(self.measured(listed=("sites",)), self.k, self.w, routes=routes(self.w),
                                joins=score_rules.joins_of(FIELDS))
        self.assertEqual((sc.items[0]["status"], sc.items[0]["missed_needs"]), ("never", [NAME]))

    def test_compare_refuses_a_pair_of_which_one_side_had_the_model_s_joins(self):
        """One side read with the model's joins and one without would show a gain no edit made."""
        m = self.measured()
        without = score_search.score(m, self.k, self.w, routes=routes(self.w))
        known = score_search.score(m, self.k, self.w, routes=routes(self.w), joins=score_rules.joins_of(FIELDS))
        with self.assertRaises(compare.CompareRefused) as e:
            compare.compare(without, known)
        self.assertIn("joins (base 'not_known', candidate 'known'", str(e.exception))
        self.assertEqual(compare.moves(compare.compare(known, known), "gained"), [])

    def test_the_store_keeps_what_each_join_reads_with_the_subject_s_fields(self):
        s = fixtures.SUBJECT
        self.st.write_subject(s)
        self.st.write_subject_fields(s.id, FIELDS)
        self.assertEqual(score_rules.joins_of(self.st.subject_fields(s.id)), {"observations": {"species": "species"}})
        # An answer run's Subject of the same model version has no fields of its own: the version's are read.
        import dataclasses
        other = dataclasses.replace(s, mcp_url="http://localhost:9/mcp")
        self.assertNotEqual(other.id, s.id)
        self.st.write_subject(other)
        self.assertIsNone(self.st.subject_fields(other.id))
        self.assertEqual(score_rules.joins_of(self.st.fields_of_version(other.id)), {"observations": {"species": "species"}})
        self.assertIsNone(self.st.fields_of_version("sb-none"))


if __name__ == "__main__":
    unittest.main()
