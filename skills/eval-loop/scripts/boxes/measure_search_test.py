"""Measure is handed no golden, and sends none."""
import json
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import fixtures, measure_search, pin
from boxes.answer_fixtures import PICK_FAILED


def keys_in(x) -> list[str]:
    if isinstance(x, dict):
        return [k for k in x if k in ("expectedEntities", "coverage")] + [y for v in x.values() for y in keys_in(v)]
    if isinstance(x, list):
        return [y for v in x for y in keys_in(v)]
    return []


class NoKeys(unittest.TestCase):
    def test_the_workload_items_and_every_request_sent_carry_no_key(self):
        with tempfile.TemporaryDirectory() as t:
            w = pin.workload(fixtures.write_set(pathlib.Path(t)))
            self.assertTrue(keys_in(fixtures.CASES))  # the set itself has keys
            self.assertEqual(keys_in(w.items), [])
            fixtures.SENT.clear()
            m = measure_search.measure(w.items, fixtures.SUBJECT, w.id, fixtures.send)
            self.assertEqual(len(fixtures.SENT), 4)
            self.assertEqual(keys_in(fixtures.SENT), [])
            self.assertEqual(keys_in(json.loads(json.dumps(m.items))), [])
            self.assertEqual([i["error"] for i in m.items], [None, None, None, "OSError: connection refused"])
            self.assertFalse(m.finished)

    def test_an_item_with_no_search_targets_is_skipped_not_an_error(self):
        # Live: a set whose questions carry no search targets was recorded as "88 errors (not finished)".
        from boxes import measure_rules, score_search
        item = {"qid": "q1", "question": "how many?"}
        m = measure_search.measure([item], fixtures.SUBJECT, "wl-1", fixtures.send)
        self.assertEqual(([i["error"] for i in m.items], m.finished), ([measure_rules.NO_SEARCH_TARGETS], True))
        self.assertEqual(measure_rules.NO_SEARCH_TARGETS, "no search targets")
        v = score_search.verdict(m.items[0], {"qid": "q1"}, None)
        self.assertEqual((v["status"], v["why"], v["error"]), ("undecided", "the question has no search targets", None))
        self.assertEqual(measure_search.said(m.items), "0 measured, 1 skipped (no search targets), 0 errors")

    def test_an_item_carrying_a_key_is_refused(self):
        item = {**fixtures.CASES[0]}
        with self.assertRaises(ValueError) as e:
            measure_search.measure([item], fixtures.SUBJECT, "wl-1", fixtures.send)
        self.assertEqual(str(e.exception),
                         "Refused: Measure was handed a golden. Item found carries expectedEntities, coverage, "
                         "searchTargets[1].expectedEntities. Fix: build the items with pin.workload, which "
                         "keeps only workload fields.")

    def test_a_follow_up_keeps_its_earlier_questions_and_nothing_else_of_its_context(self):
        case = {"qid": "f", "question": "and last year?", "expectedEntities": [],
                "context": {"priorQuestions": ["sales this year?"], "nextMessage": "that is wrong"}}
        item = pin.item_of(case)
        self.assertEqual(item, {"qid": "f", "question": "and last year?",
                                "context": {"priorQuestions": ["sales this year?"]}})
        self.assertEqual(measure_search.key_fields_in(item), [])
        self.assertEqual(pin.item_of({"qid": "g", "context": {"nextMessage": "no"}}), {"qid": "g"})
        self.assertEqual(measure_search.key_fields_in({**item, "context": case["context"]}), ["context.nextMessage"])




class SendsWhatTheAgentSent(unittest.TestCase):
    def test_a_dimension_targets_example_values_are_sent(self):
        # The searches taken from an answer run carry the values the agent named; the search check
        # must ask search the same question. Publisher's get_context takes them on a dimension
        # target only, so they are not sent on any other type.
        case = {"qid": "q", "searchTargets": [
            {"target_type": "dimension", "search_text": "product category", "example_values": ["Jeans"]},
            {"target_type": "measure", "search_text": "revenue", "example_values": ["10"]},
            {"target_type": "dimension", "search_text": "brand", "example_values": []}]}
        got = measure_search.request_for(case, {"environment": "e", "package": "p"})
        self.assertEqual(got["search_targets"], [
            {"target_type": "dimension", "search_text": "product category", "example_values": ["Jeans"]},
            {"target_type": "measure", "search_text": "revenue"},
            {"target_type": "dimension", "search_text": "brand"}])


# A response as the server's own specs give it (retrieval/search/format.spec.ts, "a dimension target's example
# values" and "nests matched values under their dimension").
FLIGHTS = {"retrieval": "lexical", "warnings": [
    'flights.origin.airport_name was picked for "airport name", but its values are not indexed for search, so the '
    'example value "Denver" was not checked against it. Check with execute_query.'],
    "sources": [{"source_info": {"resource_id": {"source": "flights"}}, "entities": [
        {"entity_id": "dimension:flights:arrives_at", "name": "arrives_at", "docs": "Where it lands",
         "matched_targets": [{"search_text": "where the flight lands"}],
         "values": [{"value": "Chicago O'Hare (ORD)", "search_text": "Chicago"},
                    {"value": "Denver International (DIA)", "search_text": "Denver"}]},
        {"entity_id": "dimension:flights:origin.airport_name", "name": "origin.airport_name",
         "matched_targets": [{"search_text": "airport name"}]}]}]}


class TheStoredValuesOfACall(unittest.TestCase):
    def test_a_stored_call_keeps_the_values_each_field_came_with_and_the_example_each_matched(self):
        from boxes import measure_rules
        kept = measure_search.call_event("q", {}, FLIGHTS, None)["rankedSummary"]
        self.assertEqual(kept["values"], {"dimension:flights:arrives_at": [
            ["Chicago O'Hare (ORD)", "Chicago"], ["Denver International (DIA)", "Denver"]]})
        self.assertEqual(kept["values_not_checked"], ["dimension:flights:origin.airport_name"])
        # Bounded, and it says how many it left out.
        many = [{"value": "x" * 300 + str(n), "search_text": str(n)} for n in range(measure_rules.MAX_VALUES_KEPT + 2)]
        [card] = FLIGHTS["sources"]
        got = measure_rules.values_of({"sources": [{**card, "entities": [{**card["entities"][0], "values": many}]}]})
        [values] = got["values"].values()
        self.assertEqual((len(values), len(values[0][0]), got["values_cut"]),
                         (measure_rules.MAX_VALUES_KEPT, measure_rules.MAX_VALUE_CHARS, 2))
        self.assertEqual(got["values_clipped"], ["dimension:flights:arrives_at"])
        self.assertNotIn("values_clipped", kept)


class TheModeIsWhatTheAnswersSaid(unittest.TestCase):
    """Every number so far was measured with no chat model configured, and nothing said so. A check's
    search mode is read from its answers: how they were ranked, and whether the server's model picked the
    fields. Compare refuses two checks of different modes, so one is never set against the other."""
    ITEMS = [{"qid": q, "searchTargets": [{"target_type": "measure", "search_text": "revenue"}]} for q in "ab"]

    def answer(self, **kw):
        return lambda args: {**fixtures.response(fixtures.SALES, text="revenue"), "ranking": "relevance", **kw}

    def test_an_answer_that_names_no_model_records_none_not_off(self):
        # A hosted answer names no judge model; "off" would say the server ran none.
        m = measure_search.measure(self.ITEMS, fixtures.SUBJECT, "wl-1", self.answer())
        call = m.items[0]["event"]["tries"][0]["calls"][0]
        self.assertIsNone(call["judge_model"])
        self.assertNotIn("retrieval_model", call)
        m = measure_search.measure(self.ITEMS, fixtures.SUBJECT, "wl-1",
                                   self.answer(judge_model="off", retrieval_model="e@512"))
        call = m.items[0]["event"]["tries"][0]["calls"][0]
        self.assertEqual((call["judge_model"], call["retrieval_model"]), ("off", "e@512"))

    def test_a_check_s_mode_and_each_call_say_who_picked(self):
        none = measure_search.measure(self.ITEMS, fixtures.SUBJECT, "wl-1", self.answer(judge_model="off"))
        self.assertEqual(none.search_mode, "lexical")
        picked = measure_search.measure(self.ITEMS, fixtures.SUBJECT, "wl-1", self.answer(judge_model="anthropic/haiku"))
        self.assertEqual(picked.search_mode, "lexical+model")
        call = picked.items[0]["event"]["tries"][0]["calls"][0]
        self.assertEqual((call["judge_model"], call["ranking"], call["picked"]), ("anthropic/haiku", "relevance", "model"))
        self.assertEqual(none.items[0]["event"]["tries"][0]["calls"][0]["picked"], "none")
        # Its ranking step failed on one answer: the check's mode is still what the server is set to, and
        # the call says it was not picked for (Score reads that try as not judged).
        replies = iter([{"judge_model": "anthropic/haiku"}, {"judge_model": "anthropic/haiku", **PICK_FAILED}])
        part = measure_search.measure(self.ITEMS, fixtures.SUBJECT, "wl-1", lambda args: self.answer(**next(replies))(args))
        self.assertEqual(part.search_mode, "lexical+model")
        self.assertEqual([i["event"]["tries"][0]["calls"][0]["picked"] for i in part.items[:2]], ["model", "degraded"])

    def test_compare_refuses_a_check_with_the_model_picking_against_one_without(self):
        import dataclasses
        from boxes import compare, score_search
        with tempfile.TemporaryDirectory() as t:
            w, _, k, sc = fixtures.chain(pathlib.Path(t))
            other = dataclasses.replace(sc, search_mode="lexical+model")
            with self.assertRaises(compare.CompareRefused) as e:
                compare.compare(sc, other)
            self.assertIn("search mode (base 'lexical', candidate 'lexical+model')", str(e.exception))


class WaitsForTheIndex(unittest.TestCase):
    """Right after a load or a reload the server answers `retrieval: indexing` with nothing ranked. Sent
    then, a check read every call as an error (live: 0 measured, 88 errors). So the check waits first."""
    ITEM = {"qid": "q", "searchTargets": [{"target_type": "measure", "search_text": "revenue"}]}
    GOOD = {"retrieval": "lexical", "sources": []}

    def test_the_check_waits_while_the_server_answers_indexing_then_sends_every_call(self):
        answers = [{"retrieval": "indexing"}, {"retrieval": "indexing"}, self.GOOD]
        said, slept = [], []
        m = measure_search.measure([self.ITEM], fixtures.SUBJECT, "wl-1", lambda args: answers.pop(0),
                                   say=said.append, sleep=slept.append)
        # Two answers said indexing. The third was ranked, and is kept as the call's answer: sent once.
        self.assertEqual(([i["error"] for i in m.items], m.finished, answers), ([None], True, []))
        self.assertEqual(slept, [measure_search.READY_EVERY_S] * 2)
        self.assertEqual(len(said), 2)
        self.assertIn("waiting for retrieval on e/p: the server answers `indexing`", said[0])
        self.assertIn("retrieval on e/p is ready", said[1])

    def test_a_subject_ranked_by_embeddings_waits_until_an_answer_says_embeddings(self):
        """With an embedding provider, the first calls to a package answer `indexing`, or fall back to
        `lexical`, while its vectors are built. A check sent then would mix two rankings under one name. So
        for a Subject pinned as semantic the wait ends only on an answer that says it was ranked with
        embeddings."""
        import dataclasses
        semantic = dataclasses.replace(fixtures.SUBJECT, search_mode="semantic")
        good = {"retrieval": "semantic", "sources": []}
        answers = [{"retrieval": "indexing"}, {"retrieval": "lexical", "sources": []}, good]
        said, slept = [], []
        m = measure_search.measure([self.ITEM], semantic, "wl-1", lambda args: answers.pop(0), say=said.append,
                                   sleep=slept.append)
        self.assertEqual(([i["error"] for i in m.items], answers, len(slept)), ([None], [], 2))
        self.assertEqual(m.items[0]["event"]["tries"][0]["calls"][0]["retrieval_mode"], "semantic")
        self.assertIn("waiting for retrieval on e/p: the server answers `indexing`", said[0])
        self.assertIn("ranked with embeddings", said[0])
        # It never does: nothing is measured, and the stop says what the server answered instead.
        clock = iter(range(0, 10_000, 100))
        with self.assertRaises(measure_search.NotReady) as e:
            measure_search.measure([self.ITEM], semantic, "wl-1", lambda args: {"retrieval": "lexical", "sources": []},
                                   say=lambda _: None, sleep=lambda _: None, clock=lambda: next(clock))
        self.assertIn("still answered `lexical`", str(e.exception))
        self.assertIn("pinned as ranked with embeddings", str(e.exception))
        # A lexical Subject takes a lexical answer at once, as before.
        measure_search.measure([self.ITEM], fixtures.SUBJECT, "wl-1", lambda args: self.GOOD, say=said.append,
                               sleep=lambda _: self.fail("it slept"))

    def test_past_the_bound_it_stops_and_nothing_is_measured(self):
        clock = iter(range(0, 10_000, 100))
        with self.assertRaises(measure_search.NotReady) as e:
            measure_search.measure([self.ITEM], fixtures.SUBJECT, "wl-1", lambda args: {"retrieval": "indexing"},
                                   say=lambda _: None, sleep=lambda _: None, clock=lambda: next(clock))
        self.assertIn(f"still answered `indexing` after {measure_search.READY_WAIT_S} s", str(e.exception))
        self.assertIn("No search was sent and nothing is recorded", str(e.exception))
        self.assertIn("then run the check again", e.exception.fix)

    def test_a_server_that_ranks_at_once_is_not_made_to_wait(self):
        said = []
        measure_search.measure([self.ITEM], fixtures.SUBJECT, "wl-1", lambda args: self.GOOD, say=said.append,
                               sleep=lambda _: self.fail("it slept"))
        self.assertEqual(said, [])

    def test_a_call_that_errors_later_is_not_judged_and_is_counted(self):
        from boxes import score_search
        answers = [self.GOOD, {"retrieval": "indexing", "retrieval_reason": "a reload"}]
        two = [self.ITEM, {**self.ITEM, "qid": "r"}]
        m = measure_search.measure(two, fixtures.SUBJECT, "wl-1", lambda args: answers.pop(0), say=lambda _: None)
        self.assertEqual([i["error"] for i in m.items], [None, "retrieval indexing mid-run (a reload)"])
        self.assertEqual(measure_search.said(m.items), "1 measured, 0 skipped (no search targets), 1 errors")
        self.assertFalse(m.finished)
        # Not judged: an errored call is never read as "never returned".
        route = {"qid": "r", "missing": [], "routes": [{"source": "s", "fields": ["revenue"], "state": "reproduces",
                                                         "needs": ["measure:s:revenue"]}]}
        v = score_search.verdict(m.items[1], {"qid": "r"}, route)
        self.assertEqual(v["status"], "undecided")


if __name__ == "__main__":
    unittest.main()
