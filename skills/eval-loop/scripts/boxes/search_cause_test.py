"""The cause of a search miss (diagnose_rules.search_cause), on the real cases.

`search_cause_cases.json` holds the first search of each FeederWatch working question the first search did
not find, on the base model, with hybrid ranking and the server's model picking the fields: the try that
decides the question, the search's targets, the trace's rows about the fields the route needs and the
fields the response held, and the route. Read through the history model served by Publisher
(`search_tries`, `search_candidates`, `question_routes`) from a converted copy of the paid run's record.
"""
import json
import pathlib
import unittest

from boxes import diagnose_rules as d, propose_rules

CASES = json.loads((pathlib.Path(__file__).parent / "search_cause_cases.json").read_text())
BY_QID = {c["qid"]: c for c in CASES["cases"]}


def causes(qid: str) -> dict[str, dict]:
    """need -> search_cause's answer, for each field the case's first search lacked."""
    c = BY_QID[qid]
    targets = [{**t, "kinds": [t["type"]]} for t in c["targets"]]
    rows = [dict(zip(CASES["columns"], r)) for r in c["candidates"]]
    return {need: d.search_cause(need, targets=targets, candidates=rows, route=c["route"], picking=c["picking"],
                                 rule_sentences=c["rule_sentences"].get(need, ""))
            for need in c["first_missing"]}


def cause(qid: str, field: str) -> dict:
    return next(v for k, v in causes(qid).items() if k.endswith(":" + field))


class TheRealCases(unittest.TestCase):
    def test_the_fixture_holds_every_question_the_first_search_did_not_find(self):
        self.assertEqual(len(BY_QID), 15)
        self.assertEqual({c["picking"] for c in BY_QID.values()}, {"judged"})

    def test_a_measure_was_asked_for_and_the_model_has_only_a_dimension(self):
        # "largest count on one checklist": the searches sent a measure target, and bird_count is a dimension.
        for qid, words in (("max-amecro-2023", "count of birds observed on a checklist"),
                           ("biggest-count-2023", "number of birds counted"),
                           ("max-pinsis-2020", "Pine Siskin count")):
            got = cause(qid, "bird_count")
            self.assertEqual(got["cause"], "asked_other_kind", qid)
            self.assertEqual(got["target"], f'measure "{words}"')
            self.assertIn("the field is a dimension", got["said"])

    def test_a_field_nobody_asked_for_goes_with_the_one_the_search_returned(self):
        for qid in ("mallard-2022", "rocpig-2023", "yerwar-by-season", "species-10k-checklists-2023",
                    "foxspa-top-places-2022"):
            got = cause(qid, "species.species_level_code")
            self.assertEqual(got["cause"], "never_asked", qid)
            # Asked "species name" (or "Fox Sparrow species observed"), got the species' names.
            self.assertRegex(got["with"], r"^dimension:observations:species\.(common|latin)_name$", qid)
            self.assertIn("not picked by the server's model", got["said"])
        for qid in ("states-count-2023", "provinces-2022", "us-states-by-season"):
            got = cause(qid, "country")
            self.assertEqual((got["cause"], got["with"]), ("never_asked", "dimension:observations:state_province"), qid)

    def test_the_evidence_quotes_the_trace_row(self):
        got = cause("states-count-2023", "country")
        self.assertEqual(got["rows"][0], 'ranked 4 for dimension "state or province" (cosine rank 4, keyword rank 4): '
                                         "not picked by the server's model")

    def test_a_field_the_model_picked_and_the_response_left_out_is_the_server_s(self):
        got = cause("density-birds-2020", "season")
        self.assertEqual(got["cause"], "server_cut")
        self.assertEqual(got["said"], 'ranked 3 for dimension "season" (cosine rank 4, keyword rank 2): picked, then '
                                      "left out: a source after the first keeps two fields a target")
        self.assertEqual(d.search_owner("server_cut"), "retrieval")
        self.assertIn("not the model's to fix", d.search_fixable("server_cut"))

    def test_a_route_that_tests_for_no_match_through_a_join(self):
        got = causes("undescribed-checklists-2021")
        self.assertEqual(got["dimension:observations:sites.site_id"]["cause"], "needs_absence")
        self.assertEqual(got["dimension:observations:sites.site_id"]["test"], "sites.site_id is null")
        # The trace's row is quoted with a route's cause too: search had offered the field, and it was not picked.
        self.assertEqual(got["dimension:observations:sites.site_id"]["said"],
                         'the route tests `sites.site_id is null`; in the trace it ranked 8 for dimension "site '
                         'description for the season" (cosine rank 4, keyword rank 15): not picked by the server\'s model')
        # The other field it lacked was asked for by name, and the same name on another source was served.
        season = got["dimension:observations:season"]
        self.assertEqual(season["cause"], "sibling_won")
        self.assertIn("dimension:sites:season", season["siblings"])

    def test_a_question_past_what_the_data_holds_whose_search_never_looked(self):
        got = cause("sites-all-time", "season")
        self.assertEqual(got["cause"], "outside_data")
        # The search check sends the stored searches again, and they never ask for the season.
        self.assertIn("cannot see its fix", d.search_fixable("outside_data"))

    def test_a_field_no_target_could_return_and_nothing_served_goes_with(self):
        # The species was written into a measure target: no dimension target asked for its name.
        got = cause("blujay-pct-2023", "species.common_name")
        self.assertEqual((got["cause"], got["with"]), ("never_asked", ""))
        self.assertEqual(d.search_owner("never_asked", "run", got["with"]), "agent-skill")
        self.assertEqual(d.search_owner("never_asked", "run", "dimension:observations:state_province"), "model")


class TheRule(unittest.TestCase):
    T = [{"index": 0, "type": "measure", "text": "number of checklists", "kinds": ["measure"]}]
    NEED = "measure:observations:checklist_count"

    def row(self, **more):
        return {"target_index": 0, "rank": 5, "id": self.NEED, "cosine_rank": 5, "keyword_rank": 5, "served": False,
                "picked_by_model": None, "cut_by": "top_hits", **more}

    def test_search_found_it_and_the_top_hits_cut_it(self):
        got = d.search_cause(self.NEED, targets=self.T, candidates=[self.row()], picking="unjudged")
        self.assertEqual(got["cause"], "ranked_below_cut")
        self.assertIn("below the top hits a server with no model serves", got["said"])

    def test_the_same_name_on_another_source_was_served_in_its_place(self):
        other = self.row(id="measure:checklists:checklist_count", rank=2, served=True, cut_by="")
        got = d.search_cause(self.NEED, targets=self.T, candidates=[other, self.row()], picking="unjudged")
        self.assertEqual((got["cause"], got["siblings"]), ("sibling_won", ["measure:checklists:checklist_count"]))

    def test_a_sentence_filed_as_a_rule_is_not_indexed_when_no_model_is_configured(self):
        said = "Number of distinct checklists, valid rows only."
        got = d.search_cause(self.NEED, targets=self.T, candidates=[self.row()], picking="unjudged", rule_sentences=said)
        self.assertEqual((got["cause"], got["sentences"]), ("not_indexed", said))
        # With a model configured the server's model splits the doc, and the sentence is indexed.
        got = d.search_cause(self.NEED, targets=self.T, candidates=[self.row(cut_by="not_picked")], picking="judged",
                             rule_sentences=said)
        self.assertEqual(got["cause"], "ranked_below_cut")

    def test_a_field_the_response_holds_for_another_target_did_not_answer_this_one(self):
        """`served` says the response holds a field; `for_target` that this target put it there. A field of the
        route's source that is in the response for another target is not what this target returned."""
        need = "dimension:observations:country"
        t = [{"index": 0, "type": "dimension", "text": "season", "kinds": ["dimension"]}]
        other = {"target_index": 0, "rank": 2, "id": "dimension:observations:state_province", "served": True,
                 "for_target": False, "cut_by": ""}
        mine = {"target_index": 0, "rank": 4, "id": need, "served": False, "for_target": False, "cut_by": "not_picked"}
        got = d.search_cause(need, targets=t, candidates=[other, mine], picking="judged")
        # Nothing of its source was served for this target above it, and it ranked in the top ten.
        self.assertEqual(got["cause"], "ranked_below_cut")
        got = d.search_cause(need, targets=t, candidates=[{**other, "for_target": True}, mine], picking="judged")
        self.assertEqual((got["cause"], got["with"]), ("never_asked", "dimension:observations:state_province"))

    def test_the_server_s_own_report_of_its_index_stands_whoever_picks(self):
        said = "Number of distinct checklists, valid rows only."
        got = d.search_cause(self.NEED, targets=self.T, candidates=[self.row(cut_by="not_picked")], picking="judged",
                             rule_sentences=said, index_reported=True)
        self.assertEqual(got["cause"], "not_indexed")
        self.assertIn("the server reports it is not in the index", got["said"])

    def test_a_warning_is_quoted_and_never_decides_the_cause(self):
        """A warning's wording is not a contract (it changed once in a day), so no cause is read from it. One
        that holds the words of a target of the field's kind is quoted in the evidence."""
        warned = ['No ranking model is configured, so only the top 2 of 9 search matches for the measure target '
                  '"number of checklists" were considered, by search rank.',
                  'Only the top 5 of 30 search matches for the dimension target "season" were considered.']
        for rows, cause in ((None, "no_trace"), ([self.row()], "ranked_below_cut")):
            got = d.search_cause(self.NEED, targets=self.T, candidates=rows, picking="unjudged", warnings=warned)
            self.assertEqual((got["cause"], got["warnings"]), (cause, warned[:1]))
            self.assertIn('the response says: "No ranking model is configured', got["said"])
            # The same call with no warning, or with other words: the same cause.
            for other in ([], ["something else entirely"], ["number of checklists: all fine"]):
                self.assertEqual(d.search_cause(self.NEED, targets=self.T, candidates=rows, picking="unjudged",
                                                warnings=other)["cause"], cause)
        # A cause read from the route quotes none.
        got = d.search_cause(self.NEED, targets=self.T, candidates=[self.row()], warnings=warned,
                             route={"state": "runs"})
        self.assertEqual((got["cause"], got["warnings"]), ("outside_data", []))

    def test_the_response_s_own_cut_is_the_server_s(self):
        for cut in d.RESPONSE_CUTS:
            got = d.search_cause(self.NEED, targets=self.T, candidates=[self.row(cut_by=cut, picked_by_model=True)],
                                 picking="judged")
            self.assertEqual(got["cause"], "server_cut", cut)

    def test_with_no_trace_it_says_so_and_reads_what_the_calls_show(self):
        got = d.search_cause(self.NEED, targets=self.T, candidates=None)
        self.assertEqual(got["cause"], "no_trace")
        got = d.search_cause(self.NEED, targets=self.T, candidates=None, returned=["measure:checklists:checklist_count"])
        self.assertEqual(got["cause"], "sibling_won")
        got = d.search_cause("dimension:observations:season", targets=self.T, candidates=None)
        self.assertEqual(got["cause"], "never_asked")
        got = d.search_cause(self.NEED, candidates=None, searched=False)
        self.assertEqual(got["cause"], "never_asked")

    def test_a_copy_that_gives_another_answer_is_read_from_the_reading(self):
        got = d.search_cause(self.NEED, targets=self.T, candidates=[self.row()], hazard="measure:tiles:checklist_count")
        self.assertEqual(got["cause"], d.SEARCH_HAZARD_CAUSE)

    def test_a_joined_field_served_only_under_its_own_source(self):
        need = "dimension:order_items:customers.customer_id"
        t = [{"index": 0, "type": "dimension", "text": "customer id", "kinds": ["dimension"]}]
        rows = [{"target_index": 0, "rank": 1, "id": "dimension:customers:customer_id", "served": True, "cut_by": ""},
                {"target_index": 0, "rank": 2, "id": need, "served": False, "cut_by": "not_offered"}]
        got = d.search_cause(need, targets=t, candidates=rows, picking="unjudged")
        self.assertEqual((got["cause"], got["siblings"]), ("sibling_won", ["dimension:customers:customer_id"]))


class TheList(unittest.TestCase):
    def test_each_cause_names_its_owner_its_edits_and_a_code_of_the_skill(self):
        kinds = {k["name"] for k in propose_rules.KINDS_OF_EDIT.values()}
        for name, c in d.SEARCH_CAUSES.items():
            self.assertIn(c["owner"], d.OWNERS, name)
            self.assertLessEqual(set(c["edits"]), kinds, name)
            self.assertIn(c["code"], d.CODES, name)
            for k in ("words", "when", "fix"):
                self.assertTrue(c[k].strip(), (name, k))
            self.assertIsInstance(c["search_check"], bool, name)
        self.assertGreaterEqual(set(d.SEARCH_CAUSES), {
            "asked_other_kind", "never_asked", "ranked_below_cut", "sibling_won", "not_indexed", "needs_absence",
            "outside_data", "server_cut", "no_trace"})

    def test_only_the_server_s_cause_has_no_edit(self):
        self.assertEqual([n for n, c in d.SEARCH_CAUSES.items() if not c["edits"]], ["server_cut"])
        self.assertEqual({c["owner"] for n, c in d.SEARCH_CAUSES.items() if n != "server_cut"}, {"model"})

    def test_a_search_edit_acts_on_a_cause_the_model_owns_and_the_check_can_see(self):
        ok = [n for n in d.SEARCH_CAUSES if not d.search_fixable(n)]
        self.assertEqual(sorted(ok), sorted(set(d.SEARCH_CAUSES) - {"server_cut", "outside_data"}))
        self.assertIn("no cause of the list", d.search_fixable("ranked low"))
        # A field no search asked for, with nothing served that it goes with, is the agent's or the set's.
        self.assertIn("not the model's to fix", d.search_fixable("never_asked", "agent-skill"))
        self.assertEqual(d.search_fixable("never_asked", "model"), "")

    def test_the_model_s_owners_are_propose_s(self):
        self.assertEqual(d._MODEL_OWNERS, tuple(propose_rules.ACTIONABLE_OWNERS))

    def test_what_moves_each_cause_names_its_kinds_of_edit(self):
        self.assertIn("--edit-kind structure", d.search_edit_words("asked_other_kind"))
        self.assertIn("--edit-kind structure or describe", d.search_edit_words("never_asked"))
        self.assertEqual(d.search_edit_words("sibling_won", joined=True), d.SEARCH_EDIT_JOINED)
        self.assertEqual(d.search_edit_words("sibling_won", joined=False), d.SEARCH_EDIT_COPY)
        self.assertEqual(d.search_edit_words("ranked_below_cut", described=False, declared=False),
                         d.SEARCH_EDIT_UNDESCRIBED["column"])
        # The kinds named are the ones the words name, by the same facts.
        self.assertEqual(d.search_edit_kinds("ranked_below_cut", True, True), ("describe", "index"))
        self.assertEqual(d.search_edit_kinds("ranked_below_cut", False, False), ("structure",))
        self.assertEqual(d.search_edit_kinds("sibling_won", joined=True), ("structure",))
        self.assertEqual(d.search_edit_kinds("sibling_won", joined=False), ("describe", "curate"))
        self.assertEqual(d.search_edit_kinds("server_cut"), ())
        self.assertTrue(d.description_moves("ranked_below_cut", True, True))
        self.assertFalse(d.description_moves("never_asked", True, True))
        self.assertLess(d.search_edit_order("ranked_below_cut", True, True), d.search_edit_order("never_asked", True, True))


if __name__ == "__main__":
    unittest.main()
