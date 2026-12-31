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
        self.assertEqual(got["said"], 'ranked 3 for dimension "season" (cosine rank 4, keyword rank 2): picked, and the '
                                      "response did not hold it")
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
        # A cause read from the route quotes none. (The field ranked 20: no target asked for it.)
        got = d.search_cause(self.NEED, targets=self.T, candidates=[self.row(rank=20)], warnings=warned,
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


def target(index, kind, text):
    return {"index": index, "type": kind, "text": text, "kinds": [kind]}


def row(index, rank, fid, cut="", **more):
    """One row of a made-up trace: served unless a cut is named, and then held for its own target."""
    served = not cut
    return {"target_index": index, "rank": rank, "id": fid, "cosine_rank": rank, "keyword_rank": rank,
            "served": served, "for_target": served, "picked_by_model": None, "cut_by": cut, **more}


class Boundaries(unittest.TestCase):
    """Each cause's edge, from a made-up trace the simplest wrong rule would read wrongly. The rule was
    written before these: where one found a fault, its comment says so."""
    S = "observations"
    COUNT, SEASON, STATE = f"dimension:{S}:bird_count", f"dimension:{S}:season", f"dimension:{S}:state_province"
    BIRDS = f"measure:{S}:birds_counted"

    def cause(self, need, targets, rows, **kw):
        return d.search_cause(need, targets=targets, candidates=rows, **{"picking": "judged", **kw})

    def test_a_key_nobody_asked_for_goes_with_the_figure_grouped_by_it(self):
        """"Average items per order": the search asks for the measure and gets it, and no search asks for the order's
        id the answer groups by. A dimension is never a candidate of a measure target, so the trace holds no row of
        the key; the shared word and the route tie the two. It is the model's to fix: a figure that already groups
        by the order. Read as nobody's before, it was never offered to a search change."""
        key, items = "dimension:orders:order_id", "measure:orders:item_count"
        t = [target(0, "measure", "items per order"), target(1, "dimension", "order status")]
        rows = [row(0, 1, items), row(1, 1, "dimension:orders:status")]
        by = "run: orders -> { group_by: order_id aggregate: item_count } -> { aggregate: a is item_count.avg() }"
        got = self.cause(key, t, rows, route={"needs": [items, key], "state": "reproduces", "query": by})
        self.assertEqual((got["cause"], got["with"]), ("never_asked", items))
        self.assertIn('measure "items per order" returned measure:orders:item_count, which the route reads beside '
                      "this field", got["said"])
        owner = d.search_owner("never_asked", "run", got["with"])
        self.assertEqual((owner, d.search_fixable("never_asked", owner)), ("model", ""))
        # Not when the words share only "id", when the target returned nothing the route reads, or when what it
        # returned is on another source.
        got = self.cause(key, [target(0, "measure", "number of ids")], rows[:1], route={"needs": [items, key], "query": by})
        self.assertEqual((got["cause"], got["with"]), ("never_asked", ""))
        got = self.cause(key, t, rows, route={"needs": [key], "query": by})
        self.assertEqual(got["cause"], "asked_other_kind")
        other = "measure:shipments:item_count"
        got = self.cause(key, t, [row(0, 1, other)], route={"needs": [other, key], "query": by})
        self.assertEqual((got["cause"], got["with"]), ("never_asked", ""))

    def test_a_field_that_only_shares_a_word_with_a_figure_does_not_go_with_it(self):
        """The key rule is for a field the answer groups by and the target names whole. Each of these shares a common
        word and was read as the figure's grouping key, so a search change was aimed at a field nobody named."""
        def goes_with(need, target_type, text, came, query):
            return self.cause(need, [target(0, target_type, text)], [row(0, 1, came)],
                              route={"needs": [came, need], "query": query})["with"]
        count, sales = "measure:orders:order_count", "measure:orders:total_sales"
        for field, text, came in (("order_date", "order count", count), ("order_status", "total order revenue", sales),
                                  ("total_type", "total sales", sales)):
            by = f"run: orders -> {{ group_by: {field} aggregate: {came.split(':')[2]} }}"
            self.assertEqual(goes_with(f"dimension:orders:{field}", "measure", text, came, by), "", field)
        # A missing measure is nobody's grouping key.
        self.assertEqual(goes_with(count, "dimension", "order status", "dimension:orders:status",
                                   "run: orders -> { group_by: status aggregate: order_count }"), "")
        # Named whole, and read by the query without grouping by it, or with no query to read.
        for query in ("run: orders -> { where: order_id > 5 aggregate: order_count }", None,
                      "run: orders -> { group_by: big is order_id > 5 aggregate: order_count }",
                      "run: orders -> { group_by: order_id is region aggregate: order_count }"):
            self.assertEqual(goes_with("dimension:orders:order_id", "measure", "order count", count, query), "")
        for by in ("order_id", "region, order_id", "region order_id", "o is order_id", "`order_id`"):
            query = f"run: orders -> {{ group_by: {by} aggregate: order_count }}"
            self.assertEqual(goes_with("dimension:orders:order_id", "measure", "order count", count, query), count, by)

    def test_server_cut_is_a_pick_the_response_dropped_whatever_another_target_says(self):
        """Wrong rule: read the field's best row. Here its best row says "not picked" for one target, and
        another target picked it and the response left it out."""
        t = [target(0, "dimension", "season"), target(1, "dimension", "year of the count")]
        rows = [row(0, 1, self.SEASON, "not_picked", picked_by_model=False),
                row(1, 9, self.SEASON, "left_out", picked_by_model=True)]
        got = self.cause(self.SEASON, t, rows)
        self.assertEqual(got["cause"], "server_cut")
        self.assertIn('ranked 9 for dimension "year of the count"', got["said"])
        self.assertIn("picked, and the response did not hold it", got["said"])
        # With no model a top hit has no pick to read: the cut's own name says the response dropped it.
        got = self.cause(self.SEASON, t[:1], [row(0, 2, self.SEASON, "left_out")], picking="unjudged")
        self.assertEqual(got["cause"], "server_cut")
        # Not picked, and cut by nothing of the response's: not the server's.
        got = self.cause(self.SEASON, t[:1], [row(0, 2, self.SEASON, "not_picked", picked_by_model=False)])
        self.assertEqual(got["cause"], "ranked_below_cut")

    def test_outside_data_is_a_route_past_the_data_whose_field_no_search_asked_for(self):
        """Wrong rule: the route only runs, so the data is short, so that is the cause. Found a fault: the
        rule read the route first, so it said "the search never looked" of a field the search did ask for."""
        short = {"source": self.S, "needs": [self.SEASON, f"measure:{self.S}:site_count"], "state": "runs"}
        sites = [target(0, "measure", "count of distinct sites")]
        got = self.cause(self.SEASON, sites, [row(0, 1, f"measure:{self.S}:site_count")], route=short)
        self.assertEqual(got["cause"], "outside_data")
        # The search looked, and the response dropped what it found: the server's, whatever the route says.
        asked = [*sites, target(1, "dimension", "season")]
        rows = [row(0, 1, f"measure:{self.S}:site_count"), row(1, 1, self.SEASON, "left_out", picked_by_model=True)]
        self.assertEqual(self.cause(self.SEASON, asked, rows, route=short)["cause"], "server_cut")
        # It looked, and the field ranked below the cut: that is the cause, and a description moves it.
        rows[1] = row(1, 4, self.SEASON, "not_picked", picked_by_model=False)
        self.assertEqual(self.cause(self.SEASON, asked, rows, route=short)["cause"], "ranked_below_cut")
        # A dimension target that did not ask for it (it does not name it, and the field ranked low for it)
        # is not a look.
        about = [*sites, target(1, "dimension", "housing density")]
        rows[1] = row(1, 22, self.SEASON, "not_picked", picked_by_model=False)
        got = self.cause(self.SEASON, about, rows, route=short)
        self.assertEqual(got["cause"], "outside_data")
        self.assertIn("no target of the first search asked for this field; in the trace it ranked 22", got["said"])
        # A route that only runs because the judges vouch for it says nothing of the data.
        vouched = {**short, "attested_by": "judges"}
        self.assertEqual(self.cause(self.SEASON, sites, [row(0, 1, f"measure:{self.S}:site_count")], route=vouched)["cause"],
                         "never_asked")
        # With no trace the route speaks first, unless a target names the field: that search looked.
        self.assertEqual(d.search_cause(self.SEASON, targets=sites, candidates=None, route=short)["cause"], "outside_data")
        self.assertEqual(d.search_cause(self.SEASON, targets=about, candidates=None, route=short)["cause"], "outside_data")
        self.assertEqual(d.search_cause(self.SEASON, targets=asked, candidates=None, route=short)["cause"], "no_trace")

    def test_needs_absence_is_a_null_test_on_the_joined_field_itself(self):
        """Wrong rule: the route's query holds "is null". The test must be on this field, through a join,
        and for no match."""
        site = f"dimension:{self.S}:sites.site_id"
        t = [target(0, "dimension", "site")]
        rows = [row(0, 6, site, "not_picked", picked_by_model=False)]
        q = "run: observations -> {{ where: {} ; aggregate: n is count() }}"
        for where, cause in (("sites.site_id is null", "needs_absence"), ("sites.site_id = null", "needs_absence"),
                             ("sites.site_id is not null", "ranked_below_cut"),      # presence, not absence
                             ("other_sites.site_id is null", "ranked_below_cut"),    # another join
                             ("sites.site_id_old is null", "ranked_below_cut"),      # another field
                             ("species.code is null", "ranked_below_cut")):          # a null test, not on this field
            got = self.cause(site, t, rows, route={"source": self.S, "query": q.format(where)})
            self.assertEqual(got["cause"], cause, where)
        # A field read with no join is no match through a join, whatever is tested.
        got = self.cause(self.SEASON, [target(0, "dimension", "season")], [row(0, 3, self.SEASON, "not_picked")],
                         route={"source": self.S, "query": q.format("season is null")})
        self.assertEqual(got["cause"], "ranked_below_cut")
        # The model picked the joined field and the response dropped it: the search did its part, and the
        # server owns the miss. Found a fault: the rule read the route first and never looked at the pick.
        picked = [row(0, 2, site, "left_out", picked_by_model=True)]
        got = self.cause(site, t, picked, route={"source": self.S, "query": q.format("sites.site_id is null")})
        self.assertEqual(got["cause"], "server_cut")

    def test_not_indexed_needs_a_target_that_asked_and_an_index_that_lacks_the_sentence(self):
        """Wrong rule: the field's doc holds a rule word. A target must have asked for the field, and the
        index must lack the sentence: by the server's word, or because no model is configured."""
        said = "Total birds counted, valid rows only."
        t = [target(0, "measure", "total birds counted")]
        low = [row(0, 1, f"measure:{self.S}:birds_per_checklist"), row(0, 3, self.BIRDS, "top_hits")]
        self.assertEqual(self.cause(self.BIRDS, t, low, picking="unjudged", rule_sentences=said)["cause"], "not_indexed")
        # No target asked for it: another field of its source answered the only target, which does not name it.
        other = [target(0, "measure", "checklists per site")]
        rows = [row(0, 1, f"measure:{self.S}:checklist_count"), row(0, 14, self.BIRDS, "top_hits")]
        got = self.cause(self.BIRDS, other, rows, picking="unjudged", rule_sentences=said)
        self.assertEqual((got["cause"], got["with"]), ("never_asked", f"measure:{self.S}:checklist_count"))
        # A target names it and it is not even among the candidates the server kept: the sentence that
        # says what it is, is the reason. Found a fault: with no row to read, the rule said "never asked".
        absent = [row(0, 1, f"measure:{self.S}:birds_per_checklist")]
        got = self.cause(self.BIRDS, t, absent, picking="unjudged", rule_sentences=said)
        self.assertEqual(got["cause"], "not_indexed")
        self.assertIn('not among the candidates the server kept for measure "total birds counted"', got["said"])
        # The same with every sentence indexed: asked for, and ranked below all the server kept.
        got = self.cause(self.BIRDS, t, absent, picking="unjudged")
        self.assertEqual(got["cause"], "ranked_below_cut")
        self.assertEqual(d.search_owner(got["cause"], "set"), "model")
        # A target the trace holds no row for says nothing of what the server kept for it.
        untraced = [target(0, "measure", "birds per checklist"), target(1, "measure", "total birds counted")]
        got = self.cause(self.BIRDS, untraced, absent, picking="unjudged", rule_sentences=said)
        self.assertEqual(got["cause"], "never_asked")
        self.assertNotIn("not among the candidates", got["said"])
        # The same field on another source was served too: the index comes first, and the other is named.
        both = [row(0, 1, "measure:checklists:birds_counted"), row(0, 3, self.BIRDS, "top_hits")]
        got = self.cause(self.BIRDS, t, both, picking="unjudged", rule_sentences=said)
        self.assertEqual((got["cause"], got["siblings"]), ("not_indexed", ["measure:checklists:birds_counted"]))

    def test_sibling_won_is_the_same_field_on_another_source_for_the_target_that_asked(self):
        """Wrong rule: a field with the same last name was served somewhere."""
        t = [target(0, "dimension", "season"), target(1, "dimension", "site season")]
        mine = row(0, 3, self.SEASON, "not_picked", picked_by_model=False)
        self.assertEqual(self.cause(self.SEASON, t, [row(0, 1, "dimension:sites:season"), mine])["cause"], "sibling_won")
        # Served for another target of the call, not for the one that asked.
        self.assertEqual(self.cause(self.SEASON, t, [row(1, 1, "dimension:sites:season"), mine])["cause"],
                         "ranked_below_cut")
        # In the response because another target put it there: this target did not serve it.
        held = row(0, 1, "dimension:sites:season", for_target=False)
        self.assertEqual(self.cause(self.SEASON, t, [held, mine])["cause"], "ranked_below_cut")
        # The same name and another kind is another field.
        self.assertEqual(self.cause(self.SEASON, t, [row(0, 1, "measure:sites:season"), mine])["cause"],
                         "ranked_below_cut")
        # The same name through a join of its own source is a field of that source, not another source's.
        self.assertEqual(self.cause(self.SEASON, t, [row(0, 1, f"dimension:{self.S}:sites.season"), mine])["cause"],
                         "ranked_below_cut")
        # A joined field's sibling is the field of that name on another source, whatever the join is
        # called there: a join's name need not be its source's (`origin.code` is `airports:code`).
        code = "dimension:flights:origin.code"
        codes = [target(0, "dimension", "airport code")]
        cut = row(0, 4, code, "not_picked", picked_by_model=False)
        self.assertEqual(self.cause(code, codes, [row(0, 1, "dimension:airports:code"), cut])["cause"], "sibling_won")
        self.assertEqual(self.cause(code, codes, [row(0, 1, "dimension:airports:origin.code"), cut])["cause"],
                         "sibling_won")
        self.assertEqual(self.cause(code, codes, [row(0, 1, "dimension:airports:city"), cut])["cause"],
                         "ranked_below_cut")

    def test_ranked_below_cut_needs_a_target_that_asked_by_name_or_by_place(self):
        """Wrong rule: the field was a candidate and was not served. Nearly every field is a candidate of
        every target of its kind."""
        about = [target(0, "dimension", "weather on the day")]
        for rank, cause in ((10, "ranked_below_cut"), (11, "never_asked"), (28, "never_asked")):
            got = self.cause(self.COUNT, about, [row(0, rank, self.COUNT, "not_picked")])
            self.assertEqual(got["cause"], cause, rank)
        self.assertEqual(d.SEARCH_TOP_RANKS, 10)
        # In the first ten, with a field of its source served above it: that field answered the target.
        got = self.cause(self.COUNT, about, [row(0, 2, self.SEASON), row(0, 5, self.COUNT, "not_picked")])
        self.assertEqual((got["cause"], got["with"]), ("never_asked", self.SEASON))
        # Named by the target, however low and whatever was served above: it was asked for and cut.
        named = [target(0, "dimension", "bird counts on one checklist")]
        got = self.cause(self.COUNT, named, [row(0, 2, self.SEASON), row(0, 25, self.COUNT, "source_not_kept")])
        self.assertEqual(got["cause"], "ranked_below_cut")
        self.assertIn("its source was not kept", got["said"])
        # A word inside another word names nothing ("accounts" is not "count").
        got = self.cause(self.COUNT, [target(0, "dimension", "bird accounts")],
                         [row(0, 2, self.SEASON), row(0, 25, self.COUNT, "not_picked")])
        self.assertEqual(got["cause"], "never_asked")
        # The plural of a two-letter word names it. Found a fault: "ids" did not name `customer_id`, so a
        # target that asked for it by name read as one that did not.
        self.assertTrue(d.names_field("customer ids", "dimension:orders:customer_id"))
        self.assertFalse(d.names_field("customers", "dimension:orders:customer_id"))

    def test_asked_other_kind_needs_a_target_of_the_other_kind_that_found_nothing_the_route_reads(self):
        """Wrong rule: the field is a dimension and the search sent a measure target."""
        route = {"source": self.S, "needs": [self.COUNT, self.BIRDS, self.SEASON]}
        orphan = [target(0, "measure", "count of birds on a checklist"), target(1, "dimension", "season")]
        low = row(1, 14, self.COUNT, "not_picked", picked_by_model=False)
        rows = [row(1, 1, self.SEASON), low]
        self.assertEqual(self.cause(self.COUNT, orphan, rows, route=route)["cause"], "asked_other_kind")
        # The measure target returned a field the route reads: it asked for that, and got it.
        got = self.cause(self.COUNT, orphan, [row(0, 1, self.BIRDS), *rows], route=route)
        self.assertEqual((got["cause"], got["with"]), ("never_asked", self.SEASON))
        # A measure target that shares no word with the field asked for something else.
        sites = [target(0, "measure", "number of sites"), target(1, "dimension", "season")]
        self.assertEqual(self.cause(self.COUNT, sites, rows, route=route)["cause"], "never_asked")
        # Ranked low AND of another kind: a target of its own kind names it, so it was asked for as what
        # it is, and cut. The measure target changes nothing.
        both = [target(0, "measure", "count of birds on a checklist"), target(1, "dimension", "bird count per row")]
        self.assertEqual(self.cause(self.COUNT, both, rows, route=route)["cause"], "ranked_below_cut")

    def test_never_asked_goes_with_the_field_of_its_own_source_that_answered_the_target(self):
        """Wrong rule: no target of the field's kind was sent (the rule before the trace)."""
        country = f"dimension:{self.S}:country"
        t = [target(0, "dimension", "state or province"), target(1, "dimension", "season")]
        mine = row(0, 4, country, "not_picked", picked_by_model=False)
        # The best hit is another source's: the field it goes with is the one on the route's own source.
        got = self.cause(country, t, [row(0, 1, "dimension:checklists:state_province"), row(0, 2, self.STATE), mine])
        self.assertEqual((got["cause"], got["with"]), ("never_asked", self.STATE))
        self.assertEqual(d.search_owner("never_asked", "run", got["with"]), "model")
        # The field of its source is in the response for another target: nothing answered this one above it.
        got = self.cause(country, t, [row(0, 2, self.STATE, for_target=False), mine])
        self.assertEqual(got["cause"], "ranked_below_cut")
        # Two targets: the one whose words matched it (a keyword rank) says what it goes with, before the
        # one that only ranked it higher by meaning.
        rows = [row(0, 1, self.STATE), {**row(0, 3, country, "not_picked"), "keyword_rank": None},
                row(1, 1, self.SEASON), row(1, 12, country, "not_picked")]
        self.assertEqual(self.cause(country, t, rows)["with"], self.SEASON)
        # Low, and nothing of its source served: it goes with nothing, and whoever chose the searches owns it.
        got = self.cause(country, t, [row(0, 1, "dimension:checklists:state_province"), row(0, 15, country, "not_picked")])
        self.assertEqual((got["cause"], got["with"]), ("never_asked", ""))
        self.assertEqual(d.search_owner("never_asked", "set", got["with"]), "dataset")

    def test_no_trace_is_only_what_the_calls_alone_cannot_tell(self):
        """Wrong rule: the check holds no trace, so that is the cause. The calls alone still tell some."""
        t = [target(0, "dimension", "season")]
        self.assertEqual(d.search_cause(self.SEASON, targets=t, candidates=None)["cause"], "no_trace")
        self.assertEqual(d.search_cause(self.BIRDS, targets=t, candidates=None)["cause"], "never_asked")
        self.assertEqual(d.search_cause(self.SEASON, targets=t, candidates=None,
                                        returned=["dimension:sites:season"])["cause"], "sibling_won")
        self.assertEqual(d.search_cause(self.SEASON, targets=t, candidates=None,
                                        returned=[f"dimension:{self.S}:sites.season"])["cause"], "no_trace")
        site = f"dimension:{self.S}:sites.site_id"
        self.assertEqual(d.search_cause(site, targets=[target(0, "dimension", "site")], candidates=None,
                                        route={"query": "where: sites.site_id is null"})["cause"], "needs_absence")
        # A trace that holds no row for the field is a trace: it says the search did not rank the field.
        self.assertEqual(d.search_cause(self.SEASON, targets=[target(0, "dimension", "weather")],
                                        candidates=[])["cause"], "never_asked")

    def test_a_copy_that_gives_another_answer_is_the_reading_s_and_comes_first(self):
        """Wrong rule: the same name came back on another source, so it is a copy that misleads. Only the
        reading says so: the route's own query ran on that source and gave another value."""
        t = [target(0, "measure", "total birds counted")]
        rows = [row(0, 1, "measure:tiles:birds_counted"), row(0, 2, self.BIRDS, "left_out", picked_by_model=True)]
        got = self.cause(self.BIRDS, t, rows, hazard="measure:tiles:birds_counted")
        self.assertEqual((got["cause"], got["siblings"]), (d.SEARCH_HAZARD_CAUSE, ["measure:tiles:birds_counted"]))
        # The same trace with no such reading: the field was picked and dropped.
        self.assertEqual(self.cause(self.BIRDS, t, rows)["cause"], "server_cut")
        # And when it was not picked: the same field on another source was served in its place.
        rows[1] = row(0, 2, self.BIRDS, "not_picked", picked_by_model=False)
        self.assertEqual(self.cause(self.BIRDS, t, rows)["cause"], "sibling_won")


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
        self.assertEqual(sorted(ok), sorted(set(d.SEARCH_CAUSES) - {"server_cut", "outside_data", "value_not_returned"}))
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
